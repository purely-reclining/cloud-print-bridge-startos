#!/usr/bin/env python3

import base64
import concurrent.futures
import contextlib
import errno
import http.client
import io
import ipaddress
import json
import math
import os
import re
import selectors
import signal
import socket
import sqlite3
import stat
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import timezone
from email.utils import parsedate_to_datetime

from PIL import Image, ImageSequence

CONFIG_FILE = "/data/config.json"
READY_FILE = "/tmp/cloud-print-bridge.ready"

# Resource safety limits.
MAX_SOURCE_BYTES = 100 * 1024 * 1024
MAX_DAV_LIST_BYTES = 16 * 1024 * 1024
MAX_PDF_PAGES = 200
# Intermediate PDF and per-converter process limits. These do not replace
# container-wide memory/disk limits or a separate converter security boundary.
MAX_INTERMEDIATE_PDF_BYTES = 256 * 1024 * 1024
MAX_CONVERSION_ADDRESS_SPACE = 1536 * 1024 * 1024
MAX_CONVERSION_LOG_BYTES = 64 * 1024
# One 600-dpi sRGB Letter page is ~100 MB before PWG's line encoding, so an
# unbounded raster fills the disk long before the page limit bites.
MAX_PWG_BYTES = 2 * 1024 * 1024 * 1024
DOWNLOAD_CHUNK_BYTES = 1024 * 1024

DAV_NS = "{DAV:}"

QUEUE_ROOT = "Cloud Print"
INBOX_FOLDER = "Inbox"
PROCESSING_FOLDER = "Processing"
PRINTED_FOLDER = "Printed"
FAILED_FOLDER = "Failed"
QUEUE_FOLDERS = (
    INBOX_FOLDER,
    PROCESSING_FOLDER,
    PRINTED_FOLDER,
    FAILED_FOLDER,
)

IMAGE_EXTENSIONS = (
    ".jpg",
    ".jpeg",
    ".png",
    ".bmp",
    ".tif",
    ".tiff",
    ".webp",
)

OFFICE_EXTENSIONS = (
    ".doc",
    ".docx",
    ".odt",
    ".rtf",
    ".xls",
    ".xlsx",
    ".ods",
    ".ppt",
    ".pptx",
    ".odp",
)

SUPPORTED_EXTENSIONS = (
    (".pdf", ".txt")
    + IMAGE_EXTENSIONS
    + OFFICE_EXTENSIONS
)

DEFAULT_MEDIA = "na_letter_8.5x11in"

# PDF points per configurable paper size.
MEDIA_SPECS = {
    "na_letter_8.5x11in": (612, 792),
    "iso_a4_210x297mm": (595.276, 841.890),
    "na_legal_8.5x14in": (612, 1008),
    "na_executive_7.25x10.5in": (522, 756),
    "iso_a5_148x210mm": (419.528, 595.276),
    "iso_a6_105x148mm": (297.638, 419.528),
    "iso_b5_176x250mm": (498.898, 708.661),
}


class PermanentJobError(Exception):
    """A definite job failure that is safe to move to Failed."""


# Bound a corrupt or wildly skewed server hint, not just the local schedule.
MAX_RETRY_AFTER = 24 * 60 * 60


def retry_after_seconds(value):
    """Retry-After is either decimal seconds or an HTTP date in UTC."""
    if not isinstance(value, str):
        return 0
    value = value.strip()
    if not value:
        return 0
    if re.fullmatch(r"[0-9]+", value):
        digits = value.lstrip("0") or "0"
        if len(digits) > len(str(MAX_RETRY_AFTER)):
            return MAX_RETRY_AFTER
        return min(int(digits), MAX_RETRY_AFTER)
    if len(value) > 128:
        return 0
    try:
        until = parsedate_to_datetime(value)
        if until.tzinfo is None:  # obsolete asctime format is also UTC
            until = until.replace(tzinfo=timezone.utc)
        return min(MAX_RETRY_AFTER, max(0, math.ceil(until.timestamp() - time.time())))
    except (TypeError, ValueError, OverflowError, OSError, IndexError):
        return 0


class QueueUnavailable(Exception):
    """Abort one poll, never replay the interrupted request."""

    def __init__(self, message, code=None, retry_after=0):
        super().__init__(message)
        self.code = code
        self.retry_after = retry_after

    @classmethod
    def from_error(cls, operation, exc):
        # Do not log request URLs, headers, response text or credentials.
        if isinstance(exc, urllib.error.HTTPError):
            code = exc.code
            delay = retry_after_seconds((exc.headers or {}).get("Retry-After"))
            exc.close()
            detail = {
                401: "Authentication failed. Check the Nextcloud username and dedicated "
                     "app password in Configure, not the website login password.",
                403: "Access denied. Check the account's WebDAV, file and folder permissions.",
                429: "Nextcloud is rate limiting requests. Wait for automatic recovery.",
            }.get(code, "Nextcloud could not complete the request.")
            return cls(f"{operation}: HTTP {code}. {detail}", code, delay)
        return cls(f"{operation}: {type(exc).__name__}.")


class QueueBackoff:
    """One running worker, one WebDAV cooldown, including queue maintenance."""

    def __init__(self):
        self.delay = 0
        self.until = 0
        self.failed_identity = None
        self.allow_correction = False

    def pause(self, error, identity, interval):
        if error.code == 429:
            initial, limit = 60, 1800
        elif error.code in (401, 403):
            initial, limit = 300, 1800
        else:
            initial, limit = 15, 300
        self.delay = min(limit, max(initial, self.delay * 2))
        wait = max(interval, self.delay, error.retry_after)
        self.until = time.monotonic() + wait
        self.failed_identity = identity
        self.allow_correction = error.code in (401, 403) and not error.retry_after
        hint = f" (Retry-After: {error.retry_after} s)" if error.retry_after else ""
        log(f"{error} Nextcloud queue paused; rechecking in {wait} s{hint}.")

    def remaining(self, identity):
        # A corrected credential can unlock an auth pause, never a rate limit.
        if self.allow_correction and identity != self.failed_identity:
            return 0
        return max(0, self.until - time.monotonic())


def raise_for_queue_outage(operation, exc, *, maintenance=False):
    """Promote service-wide failures, leaving file-specific statuses to callers."""
    if isinstance(exc, urllib.error.HTTPError):
        if exc.code in (401, 408, 429) or exc.code >= 500 or (exc.code == 403 and not maintenance):
            raise QueueUnavailable.from_error(operation, exc) from None
        exc.close()
    elif not maintenance and isinstance(exc, (OSError, http.client.HTTPException)):
        raise QueueUnavailable.from_error(operation, exc) from None


def log(message):
    print(message, flush=True)


def job_display_name(href):
    """Return only the decoded filename for safe, concise logging."""
    path = urllib.parse.urlsplit(href).path
    name = path.rstrip("/").rsplit("/", 1)[-1]
    name = urllib.parse.unquote(name)

    return name or "(unnamed job)"


def human_size(byte_count):
    """Format a byte count for human-readable logs."""
    size = float(byte_count)

    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024 or unit == "GiB":
            if unit == "B":
                return f"{int(size)} {unit}"

            return f"{size:.1f} {unit}"

        size /= 1024

    return f"{byte_count} B"


def configured_media(config):
    media = config.get("media", DEFAULT_MEDIA)

    return media if isinstance(media, str) and media in MEDIA_SPECS else DEFAULT_MEDIA


def print_settings_summary(config):
    """Return the active print settings without exposing addresses."""
    media_labels = {
        "na_letter_8.5x11in": "Letter",
        "iso_a4_210x297mm": "A4",
        "na_legal_8.5x14in": "Legal",
        "na_executive_7.25x10.5in": "Executive",
        "iso_a5_148x210mm": "A5",
        "iso_a6_105x148mm": "A6",
        "iso_b5_176x250mm": "B5",
    }

    sides_labels = {
        "one-sided": "one-sided",
        "two-sided-long-edge": "duplex long-edge",
        "two-sided-short-edge": "duplex short-edge",
    }

    media = media_labels.get(configured_media(config), "Letter")

    color = config.get(
        "colorMode",
        "color",
    )

    sides_value = config.get(
        "sides",
        "one-sided",
    )

    sides = sides_labels.get(sides_value, "one-sided") if isinstance(sides_value, str) else "one-sided"

    copies = config.get(
        "copies",
        1,
    )

    copy_word = (
        "copy"
        if copies == 1
        else "copies"
    )

    return (
        f"{media}, {color}, {sides}, "
        f"{copies} {copy_word}"
    )




_last_config_error = None


def load_config():
    global _last_config_error

    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            config = json.load(f)
        if not isinstance(config, dict):
            raise ValueError("Configuration must be a JSON object")
        if not isinstance(config.get("printedRetentionEpoch", ""), str):
            raise ValueError("Invalid retention generation")
    except (OSError, ValueError, UnicodeError) as exc:
        # The poll loop calls this every few seconds; log each fault once.
        if str(exc) != _last_config_error:
            _last_config_error = str(exc)
            log(f"Configuration unavailable: {exc}")
        return {}

    _last_config_error = None
    return config


def configured(config):
    base_required = (
        "nextcloudUsername",
        "nextcloudAppPassword",
    )

    if not all(
        isinstance(config.get(key), str) and config[key].strip()
        for key in base_required
    ):
        return False

    mode = str(
        config.get(
            "printerMode",
            "manual",
        )
    ).strip()

    if mode == "uuid-discovery":
        return all(
            isinstance(config.get(key), str) and config[key].strip()
            for key in (
                "printerDiscoveryCidr",
                "printerUuid",
            )
        )

    printer_url = config.get("printerUrl")
    if not isinstance(printer_url, str) or not printer_url.strip():
        return False
    try:
        printer_http_url(printer_url.strip())
    except (ValueError, TypeError):
        return False
    return True


def auth_header(username, password):
    raw = f"{username}:{password}".encode("utf-8")
    return "Basic " + base64.b64encode(raw).decode("ascii")


def nextcloud_base_url():
    address = os.environ.get(
        "NEXTCLOUD_BRIDGE_ADDRESS",
        "",
    ).strip()

    if not address:
        raise RuntimeError(
            "StartOS did not provide the Nextcloud bridge address."
        )

    # StartOS normally supplies host:port.
    # Accept a complete URL defensively as well.
    if address.startswith("http://") or address.startswith("https://"):
        return address.rstrip("/")

    return "http://" + address.rstrip("/")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """Never forward an authenticated DAV request to a different resource."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


# Service-to-service and printer traffic must stay direct, not use an
# ambient HTTP proxy or follow a redirect with credentials or print metadata.
_direct_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def dav_request(config, method, url, headers=None, data=None, timeout=30):
    host_header = os.environ.get(
        "NEXTCLOUD_HOST_HEADER",
        "",
    ).strip()

    if not host_header:
        raise RuntimeError(
            "StartOS did not provide the Nextcloud HTTP host identity."
        )

    request_headers = {
        "Authorization": auth_header(
            config["nextcloudUsername"],
            config["nextcloudAppPassword"],
        ),
        "Host": host_header,
    }

    if headers:
        request_headers.update(headers)

    request = urllib.request.Request(
        url,
        data=data,
        headers=request_headers,
        method=method,
    )

    return _direct_opener.open(
        request,
        timeout=timeout,
    )


def dav_root(config):
    base = nextcloud_base_url()

    user = urllib.parse.quote(
        config["nextcloudUsername"],
        safe="",
    )

    return f"{base}/remote.php/dav/files/{user}"


def queue_url(config, folder):
    root = urllib.parse.quote(QUEUE_ROOT, safe="")
    name = urllib.parse.quote(folder, safe="")

    return f"{dav_root(config)}/{root}/{name}/"


def inbox_url(config):
    return queue_url(config, INBOX_FOLDER)


def processing_url(config):
    return queue_url(config, PROCESSING_FOLDER)


def ensure_queue_folders(config):
    """Create the Cloud Print queue tree, which the bridge owns."""
    root = urllib.parse.quote(QUEUE_ROOT, safe="")

    targets = [(QUEUE_ROOT, f"{dav_root(config)}/{root}/")]
    targets += [
        (f"{QUEUE_ROOT}/{name}", queue_url(config, name))
        for name in QUEUE_FOLDERS
    ]

    for label, url in targets:
        try:
            with dav_request(config, "MKCOL", url):
                pass
        except Exception as exc:
            # 405 is "already a collection", the steady state after first run.
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 405:
                exc.close()
                continue
            raise QueueUnavailable.from_error(f"Unable to create {label}", exc) from None

    return True


def absolute_dav_url(config, href):
    base = nextcloud_base_url()

    # Nextcloud may return absolute WebDAV hrefs containing
    # its externally visible hostname. Preserve only the path
    # and route the request back through the StartOS bridge.
    parsed = urllib.parse.urlsplit(href)

    if parsed.scheme or parsed.netloc:
        path = parsed.path or "/"

        if parsed.query:
            path += "?" + parsed.query
    else:
        path = href

    if not path.startswith("/"):
        path = "/" + path

    return base + path


def direct_queue_filename(config, folder, href):
    """Validate the exact account/folder and one decoded filename component."""
    try:
        if not isinstance(href, str) or any(ord(c) < 32 or ord(c) == 127 for c in href):
            return None
        parsed = urllib.parse.urlsplit(href)
        if parsed.query or parsed.fragment or not parsed.path.startswith("/"):
            return None
        root = urllib.parse.urlsplit(queue_url(config, folder)).path
        parts = [urllib.parse.unquote(part, errors="strict") for part in parsed.path.split("/")]
        expected = [urllib.parse.unquote(part, errors="strict") for part in root.rstrip("/").split("/")]
        name = parts[-1]
        if parts[:-1] != expected or not name or name in (".", ".."):
            return None
        if any(c in "/\\" or ord(c) < 32 or ord(c) == 127 for c in name):
            return None
        return name
    except (ValueError, KeyError, RuntimeError, UnicodeError):
        return None


def queue_file_href(config, folder, name):
    return urllib.parse.urlsplit(queue_url(config, folder)).path + urllib.parse.quote(name, safe="")


def list_queue_files(config, folder):
    """Read only direct files in the exact queue collection, or fail closed."""
    url = queue_url(config, folder)
    request = b'<d:propfind xmlns:d="DAV:"><d:prop><d:resourcetype/></d:prop></d:propfind>'
    try:
        with dav_request(config, "PROPFIND", url,
                         headers={"Depth": "1", "Content-Type": "application/xml"},
                         data=request) as response:
            if response.status != 207:
                raise QueueUnavailable(f"Unexpected WebDAV status {response.status}")
            data = response.read(MAX_DAV_LIST_BYTES + 1)
        if len(data) > MAX_DAV_LIST_BYTES:
            raise QueueUnavailable("WebDAV queue listing exceeds its size limit")
        root = ET.fromstring(data)
        if root.tag != f"{DAV_NS}multistatus":
            raise QueueUnavailable("Invalid WebDAV queue listing")
        folder_path = urllib.parse.unquote(urllib.parse.urlsplit(url).path, errors="strict").rstrip("/")
        found_collection = False
        files = []
        for response in root.findall(f"{DAV_NS}response"):
            href = response.findtext(f"{DAV_NS}href", "")
            try:
                parsed = urllib.parse.urlsplit(href)
                path = urllib.parse.unquote(parsed.path, errors="strict").rstrip("/")
            except (ValueError, UnicodeError):
                continue
            resource_types = []
            for propstat in response.findall(f"{DAV_NS}propstat"):
                status = propstat.findtext(f"{DAV_NS}status", "").split()
                if len(status) < 2 or status[1] != "200":
                    continue
                node = propstat.find(f"{DAV_NS}prop/{DAV_NS}resourcetype")
                if node is not None:
                    resource_types.append(node)
            if len(resource_types) != 1:
                continue
            resource = resource_types[0]
            if path == folder_path and not parsed.query and not parsed.fragment:
                found_collection = resource.find(f"{DAV_NS}collection") is not None
                continue
            if len(resource) or (resource.text or "").strip():
                continue
            name = direct_queue_filename(config, folder, href)
            if name:
                files.append(queue_file_href(config, folder, name))
        if not found_collection:
            raise QueueUnavailable("WebDAV queue collection not confirmed")
        return files
    except QueueUnavailable:
        raise
    except Exception as exc:
        raise QueueUnavailable.from_error(f"Unable to check {folder}", exc) from None


def find_supported_job(config):
    for href in list_queue_files(config, INBOX_FOLDER):
        if source_extension(href) in SUPPORTED_EXTENSIONS:
            return href
    return None


def find_processing_jobs(config):
    return list_queue_files(config, PROCESSING_FOLDER)


def split_queue_href(href):
    """Split a queue file href into (leading path parts, folder, filename)."""
    parts = urllib.parse.urlsplit(href).path.split("/")

    if len(parts) < 3 or not parts[-1]:
        raise ValueError(f"Not a queue file path: {href}")

    return parts[:-2], parts[-2], parts[-1]


def replace_queue_folder(href, old_folder, new_folder):
    prefix, folder, filename = split_queue_href(href)

    if urllib.parse.unquote(folder) != old_folder:
        raise ValueError(
            f"Expected {old_folder} folder in WebDAV path: {href}"
        )

    return "/".join(
        prefix
        + [
            urllib.parse.quote(new_folder, safe=""),
            filename,
        ]
    )


def suffix_queue_href(href, attempt):
    """Return the href with a disambiguating suffix on its filename."""
    prefix, folder, filename = split_queue_href(href)

    stem, extension = os.path.splitext(
        urllib.parse.unquote(filename)
    )

    stamp = time.strftime("%Y-%m-%d %H%M%S")
    suffix = stamp if attempt == 1 else f"{stamp} {attempt}"

    return "/".join(
        prefix
        + [
            folder,
            urllib.parse.quote(
                f"{stem} ({suffix}){extension}",
                safe="",
            ),
        ]
    )


def move_succeeded(status):
    return status in (201, 204)


def move_dav_file(config, source_href, destination_href, move_headers=None):
    """Return a file-level status or abort the poll on a queue outage."""
    source_url = absolute_dav_url(config, source_href)
    destination_url = absolute_dav_url(config, destination_href)

    try:
        with dav_request(
            config,
            "MOVE",
            source_url,
            headers={
                "Destination": destination_url,
                "Overwrite": "F",
            },
        ) as response:
            if move_headers is not None and move_succeeded(response.status):
                move_headers.update(file_id=response.headers.get("OC-FileId"),
                                    etag=response.headers.get("OC-ETag"))
            return response.status

    except Exception as exc:
        # Only label known folders, never user-supplied paths.
        target = split_queue_href(destination_href)[1]
        operation = {
            PROCESSING_FOLDER: "Claiming the Inbox job",
            PRINTED_FOLDER: "Archiving an accepted print job",
            FAILED_FOLDER: "Moving an interrupted or failed job",
        }.get(target, "Nextcloud MOVE")
        raise_for_queue_outage(operation, exc)
        if isinstance(exc, urllib.error.HTTPError):
            log(f"MOVE failed with HTTP {exc.code}")
            return exc.code
        log(f"MOVE failed: {type(exc).__name__}.")
        return None


def claim_job(config, inbox_href, move_headers=None):
    processing_href = replace_queue_folder(
        inbox_href,
        INBOX_FOLDER,
        PROCESSING_FOLDER,
    )

    log(f"Claiming: {job_display_name(inbox_href)}")

    status = move_dav_file(config, inbox_href, processing_href, move_headers)
    if not move_succeeded(status):
        if move_headers is not None and (status is None or status >= 500):
            move_headers["uncertain"] = True
        return None

    log(
        f"Claimed: {job_display_name(processing_href)} "
        "-> Processing"
    )
    log(
        "Print settings: "
        + print_settings_summary(config)
    )
    return processing_href


def ipp_attribute(tag, name, value):
    name_bytes = name.encode("utf-8")
    value_bytes = value.encode("utf-8")

    return (
        bytes([tag])
        + struct.pack("!H", len(name_bytes))
        + name_bytes
        + struct.pack("!H", len(value_bytes))
        + value_bytes
    )


def printer_http_url(printer_uri):
    parsed = urllib.parse.urlsplit(printer_uri)

    if parsed.scheme == "ipp":
        scheme = "http"
    elif parsed.scheme == "ipps":
        scheme = "https"
    else:
        raise ValueError(
            "Printer URL must begin with ipp:// or ipps://"
        )

    hostname = parsed.hostname

    if not hostname:
        raise ValueError("Printer URL has no hostname")

    if parsed.username is not None or parsed.password is not None or parsed.fragment:
        raise ValueError("Printer URL must not contain credentials or a fragment")
    port = parsed.port if parsed.port is not None else 631
    if not 1 <= port <= 65535:
        raise ValueError("Printer port is invalid")
    if ":" in hostname:
        hostname = f"[{hostname}]"
    path = parsed.path or "/ipp"

    return urllib.parse.urlunsplit(
        (
            scheme,
            f"{hostname}:{port}",
            path,
            parsed.query,
            "",
        )
    )



MAX_IPP_RESPONSE_BYTES = 1024 * 1024
PRINTER_DISCOVERY_PORT = 631
PRINTER_DISCOVERY_WORKERS = 64
PRINTER_CONNECT_TIMEOUT = 0.75
PRINTER_QUERY_TIMEOUT = 3
MAX_DISCOVERY_HOSTS = 4096

_printer_uri_cache = {}


def build_ipp_get_printer_attributes(printer_uri):
    request_id = (
        int(time.time() * 1000)
        & 0x7FFFFFFF
    )

    body = bytearray()

    # IPP/1.1
    body += b"\x01\x01"

    # Get-Printer-Attributes operation
    body += b"\x00\x0b"

    body += struct.pack(
        "!I",
        request_id,
    )

    # Operation attributes
    body += b"\x01"

    body += ipp_attribute(
        0x47,
        "attributes-charset",
        "utf-8",
    )

    body += ipp_attribute(
        0x48,
        "attributes-natural-language",
        "en",
    )

    body += ipp_attribute(
        0x45,
        "printer-uri",
        printer_uri,
    )

    body += ipp_multi_attribute(0x44, "requested-attributes", (
        "printer-uuid", "printer-name", "printer-info", "printer-make-and-model",
    ))
    body += b"\x03"

    return bytes(body)


def parse_ipp_attributes(data, expected_request_id=None):
    status, attributes = parse_ipp_typed_attributes(data, expected_request_id)
    return attributes if status is not None and status < 0x0100 else {}


def query_printer_identity(printer_uri):
    target_url = printer_http_url(
        printer_uri
    )

    body = build_ipp_get_printer_attributes(printer_uri)
    request = urllib.request.Request(
        target_url,
        data=body,
        headers={
            "Content-Type": "application/ipp",
            "Accept": "application/ipp",
        },
        method="POST",
    )

    with _direct_opener.open(request, timeout=PRINTER_QUERY_TIMEOUT) as response:
        response_data = read_ipp_response(response)

    attributes = parse_ipp_attributes(response_data, body[4:8])
    if not attributes:
        return None

    def first(name):
        values = attributes.get(
            name,
            [],
        )

        return (
            values[0].strip()
            if values and isinstance(values[0], str)
            else ""
        )

    identity = {
        "uuid": first("printer-uuid"),
        "name": first("printer-name"),
        "info": first("printer-info"),
        "model": first("printer-make-and-model"),
    }
    return identity if any(identity.values()) else None


def printer_uuid_matches(
    printer_uri,
    target_uuid,
):
    try:
        identity = query_printer_identity(
            printer_uri
        )

    except Exception:
        return False

    return bool(identity) and (
        identity.get(
            "uuid",
            "",
        ).strip().lower()
        == target_uuid.strip().lower()
    )


def parse_printer_discovery_networks(value):
    if isinstance(value, (list, tuple)):
        raw_items = []
        for item in value:
            raw_items.extend(
                str(item).replace(",", " ").replace(";", " ").split()
            )
    else:
        raw_items = (
            str(value or "")
            .replace(",", " ")
            .replace(";", " ")
            .split()
        )

    networks = []
    seen = set()

    for item in raw_items:
        try:
            network = ipaddress.ip_network(item, strict=False)
        except ValueError as exc:
            raise ValueError(
                f"Invalid printer discovery network: {item}"
            ) from exc

        if network.version != 4:
            raise ValueError(
                "Printer discovery currently supports IPv4 only."
            )

        normalized = str(network)
        if normalized not in seen:
            seen.add(normalized)
            networks.append(network)

    if not networks:
        raise ValueError(
            "No printer discovery network was configured."
        )

    return networks


def scan_ipp_hosts(discovery_networks):
    networks = parse_printer_discovery_networks(discovery_networks)

    hosts = []
    seen_hosts = set()

    for network in networks:
        for address in network.hosts():
            host = str(address)

            if host in seen_hosts:
                continue

            if len(hosts) >= MAX_DISCOVERY_HOSTS:
                raise ValueError(
                    "Printer discovery networks contain more than "
                    f"{MAX_DISCOVERY_HOSTS} unique hosts. "
                    "Use smaller CIDR ranges."
                )

            seen_hosts.add(host)
            hosts.append(host)

    if not hosts:
        raise ValueError(
            "Printer discovery networks contain no usable hosts."
        )

    def probe(host):
        try:
            with socket.create_connection(
                (host, PRINTER_DISCOVERY_PORT),
                timeout=PRINTER_CONNECT_TIMEOUT,
            ):
                return host
        except OSError:
            return None

    workers = min(PRINTER_DISCOVERY_WORKERS, len(hosts))

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=workers
    ) as executor:
        results = executor.map(probe, hosts)
        return [host for host in results if host is not None]




def discover_printer_by_uuid(discovery_networks, target_uuid):
    target_uuid = str(target_uuid).strip().lower()

    if not target_uuid:
        raise ValueError("Printer UUID is empty.")

    ipp_hosts = scan_ipp_hosts(discovery_networks)

    for host in ipp_hosts:
        for path in ("/ipp/print", "/ipp"):
            printer_uri = (
                f"ipp://{host}:{PRINTER_DISCOVERY_PORT}{path}"
            )

            try:
                identity = query_printer_identity(printer_uri)
            except Exception:
                continue

            if not identity:
                continue

            discovered_uuid = str(
                identity.get("uuid", "")
            ).strip().lower()

            if discovered_uuid == target_uuid:
                log(
                    "Printer UUID match found through discovery."
                )
                return printer_uri

    return None





def discover_all_printers(discovery_networks):
    """
    Discover IPP printers on the configured IPv4 network(s).

    Unlike discover_printer_by_uuid(), this does not require a known UUID.
    It probes IPP hosts, queries printer identity attributes, and returns
    one entry per discovered physical printer.
    """
    ipp_hosts = scan_ipp_hosts(discovery_networks)

    printers = []
    seen_printers = set()

    for host in ipp_hosts:
        for path in ("/ipp/print", "/ipp"):
            printer_uri = (
                f"ipp://{host}:{PRINTER_DISCOVERY_PORT}{path}"
            )

            try:
                identity = query_printer_identity(printer_uri)
            except Exception:
                continue

            if not identity:
                continue

            printer_uuid = str(
                identity.get("uuid", "") or ""
            ).strip()

            printer_name = str(
                identity.get("name", "") or ""
            ).strip()

            printer_info = str(
                identity.get("info", "") or ""
            ).strip()

            printer_model = str(
                identity.get("model", "") or ""
            ).strip()

            # Prefer UUID as the persistent identity. If a printer does
            # not advertise one, use the host so /ipp/print and /ipp
            # do not produce duplicate entries for the same device.
            if printer_uuid:
                dedupe_key = (
                    "uuid",
                    printer_uuid.lower(),
                )
            else:
                dedupe_key = (
                    "host",
                    host,
                )

            if dedupe_key in seen_printers:
                break

            seen_printers.add(dedupe_key)

            display_name = (
                printer_name
                or printer_info
                or printer_model
                or host
            )

            printers.append(
                {
                    "name": display_name,
                    "model": printer_model,
                    "info": printer_info,
                    "uuid": printer_uuid,
                    "uri": printer_uri,
                    "host": host,
                }
            )

            # The first responding IPP path is preferred. /ipp/print
            # is tested before /ipp to match the existing runtime
            # discovery behavior.
            break

    printers.sort(
        key=lambda printer: (
            printer["name"].lower(),
            printer["uri"],
        )
    )

    return printers

def resolve_printer_uri(config):
    mode = str(
        config.get("printerMode", "manual")
    ).strip()

    configured_uri = str(
        config.get("printerUrl", "") or ""
    ).strip()

    if mode != "uuid-discovery":
        if not configured_uri:
            raise ValueError(
                "Printer IPP URL is not configured."
            )
        return configured_uri

    discovery_networks = str(
        config.get("printerDiscoveryCidr", "") or ""
    ).strip()

    target_uuid = str(
        config.get("printerUuid", "") or ""
    ).strip()

    if not discovery_networks:
        raise ValueError(
            "Printer discovery network(s) are not configured."
        )

    if not target_uuid:
        raise ValueError(
            "Printer UUID is not configured."
        )

    normalized_networks = ",".join(
        str(network)
        for network in parse_printer_discovery_networks(
            discovery_networks
        )
    )

    cache_key = (
        normalized_networks,
        target_uuid.lower(),
    )

    cached_uri = _printer_uri_cache.get(cache_key)

    if cached_uri:
        try:
            if printer_uuid_matches(
                cached_uri,
                target_uuid,
            ):
                return cached_uri
        except Exception:
            pass

        _printer_uri_cache.pop(cache_key, None)

    # Optional URL acts as a last-known/fast-path address,
    # but only after its UUID is verified.
    if configured_uri:
        try:
            if printer_uuid_matches(
                configured_uri,
                target_uuid,
            ):
                _printer_uri_cache[cache_key] = configured_uri
                return configured_uri
        except Exception:
            pass

    log(
        "Searching configured printer discovery network(s)..."
    )

    discovered_uri = discover_printer_by_uuid(
        normalized_networks,
        target_uuid,
    )

    if not discovered_uri:
        raise RuntimeError(
            "Configured printer UUID was not found in the "
            "configured discovery network(s)."
        )

    _printer_uri_cache[cache_key] = discovered_uri
    return discovered_uri



def finalize_job(config, processing_href, folder, retention_source=None):
    destination_href = replace_queue_folder(
        processing_href,
        PROCESSING_FOLDER,
        folder,
    )

    candidate = destination_href

    # Overwrite: F is what makes the Inbox claim atomic, so a name already
    # present in the destination fails the move (412). Reprinting the same
    # filename is ordinary, so land it beside the earlier copy under the time
    # it finished; a counter would run out on a weekly report. The retries
    # only cover a collision within one second, which one job per cycle
    # cannot produce.
    for attempt in range(1, 12):
        move_headers = {} if folder == PRINTED_FOLDER else None
        status = move_dav_file(
            config,
            processing_href,
            candidate,
            move_headers,
        )

        if move_succeeded(status):
            log(
                f"Completed: "
                f"{job_display_name(candidate)} "
                f"-> {folder}"
            )
            if folder == PRINTED_FOLDER:
                remember_printed(config, candidate, retention_source, move_headers)
            return True

        if status != 412:
            break

        candidate = suffix_queue_href(
            destination_href,
            attempt,
        )

    log(
        f"WARNING: Could not move job to {folder}; "
        "it remains in Processing."
    )
    return False

def cleanup_orphaned_processing_jobs(config):
    jobs = find_processing_jobs(config)

    if jobs is None:
        return False

    if not jobs:
        return True

    count = len(jobs)

    log(
        f"Found {count} orphaned Processing "
        f"job{'s' if count != 1 else ''}."
    )

    all_moved = True

    for processing_href in jobs:
        log(
            "Unconfirmed orphaned job: "
            f"{job_display_name(processing_href)}. "
            "Moving to Failed without automatic retry."
        )

        if not finalize_job(
            config,
            processing_href,
            FAILED_FOLDER,
        ):
            all_moved = False

    return all_moved


def fail_unconfirmed_print_job(
    config,
    processing_href,
    detail,
):
    log(
        f"Unconfirmed print outcome: {detail}"
    )
    log(
        "Some pages or copies may already have printed. "
        "The job will not be retried automatically."
    )

    finalize_job(
        config,
        processing_href,
        FAILED_FOLDER,
    )





def download_source(config, href, source_metadata=None):
    url = absolute_dav_url(
        config,
        href,
    )

    try:
        with dav_request(
            config,
            "GET",
            url,
            timeout=120,
        ) as response:

            if response.status != 200 or response.headers.get("Content-Range") is not None:
                raise PermanentJobError("Source download was not a complete HTTP 200 response.")
            if source_metadata is not None:
                source_metadata["etag"] = response.headers.get("ETag")

            declared_length = (
                response.headers.get(
                    "Content-Length"
                )
            )

            declared_bytes = None
            if declared_length is not None:
                try:
                    declared_bytes = int(
                        declared_length
                    )
                except ValueError:
                    declared_bytes = None

                if (
                    declared_bytes is not None
                    and declared_bytes
                    > MAX_SOURCE_BYTES
                ):
                    raise PermanentJobError(
                        "Source file exceeds the "
                        f"{MAX_SOURCE_BYTES // (1024 * 1024)} MiB "
                        "print-job limit."
                    )

            data = bytearray()

            while True:
                chunk = response.read(
                    DOWNLOAD_CHUNK_BYTES
                )

                if not chunk:
                    break

                data.extend(chunk)

                if len(data) > MAX_SOURCE_BYTES:
                    raise PermanentJobError(
                        "Source file exceeds the "
                        f"{MAX_SOURCE_BYTES // (1024 * 1024)} MiB "
                        "print-job limit."
                    )

    except PermanentJobError:
        raise

    except Exception as exc:
        raise_for_queue_outage("Nextcloud download", exc)
        log(f"Unable to download claimed job: {type(exc).__name__}.")
        return None

    if declared_length is not None and (declared_bytes is None or declared_bytes != len(data)):
        raise PermanentJobError("Source download length does not match Content-Length.")

    if len(data) < 10:
        raise PermanentJobError(
            "Downloaded source file is empty "
            "or unexpectedly small."
        )

    log(
        "Downloaded source file: "
        + human_size(len(data))
    )

    if source_metadata is not None:
        source_metadata["size"] = len(data)
    return data



def source_extension(href):
    path = urllib.parse.urlsplit(href).path
    return os.path.splitext(path)[1].lower()


class ConversionLimitError(Exception):
    """The converter exceeded a bounded output or execution resource."""


def conversion_limited_command(command, file_limit):
    # Apply limits in a fresh child before exec, never in the worker itself.
    # Do not raise a lower limit inherited from the operating environment.
    code = """
import os, resource, signal, sys
for key, requested in ((resource.RLIMIT_FSIZE, int(sys.argv[1])),
                       (resource.RLIMIT_AS, int(sys.argv[2])),
                       (resource.RLIMIT_CORE, 0)):
    soft, hard = resource.getrlimit(key)
    limit = min([requested] + [n for n in (soft, hard) if n != resource.RLIM_INFINITY])
    resource.setrlimit(key, (limit, limit))
signal.signal(signal.SIGXFSZ, signal.SIG_DFL)
os.execvp(sys.argv[3], sys.argv[3:])
"""
    return [sys.executable, "-c", code, str(file_limit),
            str(MAX_CONVERSION_ADDRESS_SPACE), *command]


def run_conversion(command, workdir, timeout=180, file_limit=None, extra_env=None):
    """Run a converter with bounded diagnostics and kill its process group on failure.

    This is resource containment, not a credential/security sandbox: a converter
    still runs under the worker's UID and can access files that UID can read.
    """
    if file_limit is None:
        file_limit = MAX_INTERMEDIATE_PDF_BYTES
    # Keep only environment required by the local converters. Do not copy the
    # worker's Nextcloud environment or other inherited variables.
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8",
        "HOME": workdir, "TMPDIR": workdir,
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    if extra_env:
        env.update(extra_env)
    deadline = time.monotonic() + timeout
    with subprocess.Popen(
        conversion_limited_command(command, file_limit),
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        cwd=workdir, env=env, start_new_session=True,
    ) as child:
        output = [bytearray(), bytearray()]
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ, 0)
                selector.register(child.stderr, selectors.EVENT_READ, 1)
                while selector.get_map():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise subprocess.TimeoutExpired(command, timeout)
                    for key, _ in selector.select(remaining):
                        chunk = os.read(key.fd, 8192)
                        if not chunk:
                            selector.unregister(key.fileobj)
                            continue
                        buf = output[key.data]
                        if len(buf) + len(chunk) > MAX_CONVERSION_LOG_BYTES:
                            raise ConversionLimitError("Converter diagnostic output limit exceeded.")
                        buf.extend(chunk)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(command, timeout)
            # Both streams have closed; enforce the remaining time on exit too.
            # Linux waitid with WNOWAIT lets us clean up any remaining members
            # of the conversion session before reaping (and recycling) its PID.
            # Keep the deadline while waiting for a child that closed its pipes.
            while os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(command, timeout)
                time.sleep(min(0.01, remaining))
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            result = child.wait()
            return subprocess.CompletedProcess(command, result, bytes(output[0]), bytes(output[1]))
        except BaseException:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait()
            raise


def read_generated_pdf(path):
    """Never allocate an unbounded generated PDF or follow an output symlink."""
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        info = os.fstat(f.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size >= MAX_INTERMEDIATE_PDF_BYTES:
            raise ConversionLimitError("Generated PDF is not a regular file or exceeds the size limit.")
        data = f.read(info.st_size + 1)
    if len(data) != info.st_size:
        raise ConversionLimitError("Generated PDF changed while it was read.")
    if len(data) < 100 or not data.startswith(b"%PDF-") or not data[-4096:].rstrip().endswith(b"%%EOF"):
        raise ConversionLimitError("Generated PDF is incomplete or invalid.")
    return data


def render_local_pdf(source_data, extension, config):
    """Run Pillow/ReportLab in a disposable, resource-limited Python process."""
    try:
        with tempfile.TemporaryDirectory(prefix="cloud-print-render-") as workdir:
            source = os.path.join(workdir, "source" + extension)
            output = os.path.join(workdir, "rendered.pdf")
            with open(source, "wb") as f:
                f.write(source_data)
            result = run_conversion([
                sys.executable, os.path.abspath(__file__), "--render-pdf",
                extension, configured_media(config), source, output,
            ], workdir)
            if result.stdout:
                log(result.stdout.decode("utf-8", errors="replace").strip())
            if result.returncode:
                log("Local PDF renderer failed or exceeded its resource limits.")
                return None
            return read_generated_pdf(output)
    except (OSError, ValueError, ConversionLimitError, subprocess.TimeoutExpired) as exc:
        log(f"Local PDF rendering failed: {exc}")
        return None


def render_pdf_child(args):
    extension, media, source, output = args
    if extension not in (".txt",) + IMAGE_EXTENSIONS or media not in MEDIA_SPECS:
        return 2
    with open(source, "rb") as f:
        data = f.read(MAX_SOURCE_BYTES + 1)
    if len(data) > MAX_SOURCE_BYTES:
        return 2
    config = {"media": media}
    pdf = text_to_pdf(data, config) if extension == ".txt" else image_to_pdf(data, extension, config)
    if pdf is None or len(pdf) >= MAX_INTERMEDIATE_PDF_BYTES:
        return 1
    with open(output, "xb") as f:
        f.write(pdf)
    return 0


def image_to_pdf(source_data, extension, config):
    """Lay an image (every frame of a multi-page TIFF) onto PDF pages."""
    try:
        from reportlab.lib.utils import ImageReader
        from reportlab.pdfgen import canvas

        page_width, page_height = MEDIA_SPECS[
            configured_media(config)
        ]

        margin = 18.0
        max_width = page_width - 2 * margin
        max_height = page_height - 2 * margin

        image = Image.open(io.BytesIO(source_data))

        if extension in (".tif", ".tiff"):
            frames = ImageSequence.Iterator(image)
        else:
            frames = [image]

        output = io.BytesIO()

        pdf = canvas.Canvas(
            output,
            pagesize=(page_width, page_height),
            pageCompression=1,
        )

        page_count = 0

        for frame in frames:
            if page_count >= MAX_PDF_PAGES:
                log(
                    f"Image contains more than {MAX_PDF_PAGES} "
                    "printable pages."
                )
                return None

            frame.load()
            rgb = frame.convert("RGB")

            scale = min(
                max_width / rgb.width,
                max_height / rgb.height,
            )

            width = rgb.width * scale
            height = rgb.height * scale

            pdf.drawImage(
                ImageReader(rgb),
                (page_width - width) / 2,
                (page_height - height) / 2,
                width=width,
                height=height,
            )

            pdf.showPage()
            page_count += 1

        image.close()

        if not page_count:
            log("Image contains no printable pages.")
            return None

        pdf.save()

        pdf_data = output.getvalue()

        if len(pdf_data) < 100 or not pdf_data.startswith(b"%PDF-"):
            log("Image renderer produced an invalid PDF.")
            return None

        log(
            f"Rendered {extension.lstrip('.').upper()} to "
            f"{page_count} PDF page(s)."
        )

        return pdf_data

    except Exception as exc:
        log(f"Image conversion failed: {exc}")
        return None


def text_to_pdf(source_data, config):
    try:
        try:
            text = source_data.decode(
                "utf-8-sig"
            )

            encoding = "UTF-8"

        except UnicodeDecodeError:
            text = source_data.decode(
                "cp1252"
            )

            encoding = "Windows-1252"

        from reportlab.pdfgen import canvas
        from reportlab.pdfbase import pdfmetrics
        from reportlab.pdfbase.ttfonts import TTFont

        page_width, page_height = MEDIA_SPECS[
            configured_media(config)
        ]

        font_path = (
            "/usr/share/fonts/truetype/"
            "dejavu/DejaVuSansMono.ttf"
        )

        if not os.path.exists(font_path):
            log(
                "TXT renderer font is missing."
            )
            return None

        font_name = "CloudPrintMono"
        font_size = 10.0
        line_height = 12.0

        margin_left = 36.0
        margin_right = 36.0
        margin_top = 36.0
        margin_bottom = 36.0

        usable_width = (
            page_width
            - margin_left
            - margin_right
        )

        pdfmetrics.registerFont(
            TTFont(
                font_name,
                font_path,
            )
        )

        character_width = (
            pdfmetrics.stringWidth(
                "M",
                font_name,
                font_size,
            )
        )

        max_characters = max(
            1,
            int(
                usable_width
                / character_width
            ),
        )

        output = io.BytesIO()

        pdf = canvas.Canvas(
            output,
            pagesize=(
                page_width,
                page_height,
            ),
            pageCompression=1,
        )

        y = (
            page_height
            - margin_top
            - font_size
        )

        page_number = 1
        lines_on_page = 0

        def begin_page():
            nonlocal y
            nonlocal lines_on_page

            pdf.setFont(
                font_name,
                font_size,
            )

            y = (
                page_height
                - margin_top
                - font_size
            )

            lines_on_page = 0

        def next_page():
            nonlocal page_number
            if page_number >= MAX_PDF_PAGES:
                raise PermanentJobError(f"TXT exceeds {MAX_PDF_PAGES} pages.")

            pdf.showPage()
            page_number += 1
            begin_page()

        def draw_line(line):
            nonlocal y
            nonlocal lines_on_page

            if (
                y
                < margin_bottom
                + line_height
            ):
                next_page()

            pdf.drawString(
                margin_left,
                y,
                line,
            )

            y -= line_height
            lines_on_page += 1

        begin_page()

        # Normalize Windows and old-Mac
        # newline conventions.
        text = (
            text
            .replace("\r\n", "\n")
            .replace("\r", "\n")
        )

        # A form-feed in a plain-text file
        # becomes an explicit page break.
        sections = text.split("\f")

        for section_number, section in enumerate(
            sections
        ):
            if section_number > 0:
                next_page()

            logical_lines = section.split("\n")

            for logical_line in logical_lines:
                line = logical_line.expandtabs(4)

                if not line:
                    draw_line("")
                    continue

                # DejaVu Sans Mono is fixed-width,
                # so character-based wrapping keeps
                # indentation and whitespace intact.
                for offset in range(
                    0,
                    len(line),
                    max_characters,
                ):
                    draw_line(
                        line[
                            offset:
                            offset + max_characters
                        ]
                    )

        pdf.save()

        pdf_data = output.getvalue()

        if (
            len(pdf_data) < 100
            or not pdf_data.startswith(
                b"%PDF-"
            )
        ):
            log(
                "TXT renderer produced an "
                "invalid PDF."
            )
            return None

        log(
            f"Rendered TXT using {encoding}: "
            f"{page_number} page(s), "
            f"{len(pdf_data)} PDF bytes."
        )

        return pdf_data

    except Exception as exc:
        log(
            f"TXT rendering failed: {exc}"
        )
        return None


def office_to_pdf(href, source_data):
    extension = source_extension(href)

    supported = (
        ".doc",
        ".docx",
        ".odt",
        ".rtf",
        ".xls",
        ".xlsx",
        ".ods",
        ".ppt",
        ".pptx",
        ".odp",
    )

    if extension not in supported:
        log(
            f"Unsupported Office document type: "
            f"{extension}"
        )
        return None

    try:
        with tempfile.TemporaryDirectory(
            prefix="cloud-print-office-"
        ) as workdir:

            input_dir = os.path.join(
                workdir,
                "input",
            )

            output_dir = os.path.join(
                workdir,
                "output",
            )

            profile_dir = os.path.join(
                workdir,
                "profile",
            )

            home_dir = os.path.join(
                workdir,
                "home",
            )

            tmp_dir = os.path.join(
                workdir,
                "tmp",
            )

            os.makedirs(input_dir)
            os.makedirs(output_dir)
            os.makedirs(profile_dir)
            os.makedirs(home_dir)
            os.makedirs(tmp_dir)

            source_path = os.path.join(
                input_dir,
                "document" + extension,
            )

            with open(source_path, "wb") as f:
                f.write(source_data)

            profile_uri = (
                "file://" + profile_dir
            )

            command = [
                "soffice",
                (
                    "-env:UserInstallation="
                    + profile_uri
                ),
                "--headless",
                "--nologo",
                "--nodefault",
                "--nofirststartwizard",
                "--norestore",
                "--convert-to",
                "pdf",
                "--outdir",
                output_dir,
                source_path,
            ]


            log(
                f"Converting {extension} "
                "document to PDF..."
            )

            result = run_conversion(command, workdir, extra_env={
                "HOME": home_dir, "TMPDIR": tmp_dir,
            })

            stdout = result.stdout.decode(
                "utf-8",
                errors="replace",
            ).strip()

            stderr = result.stderr.decode(
                "utf-8",
                errors="replace",
            ).strip()

            if result.returncode != 0:
                details = (
                    stderr
                    or stdout
                    or "unknown conversion error"
                )

                log(
                    "LibreOffice conversion failed: "
                    f"{details}"
                )
                return None

            pdf_files = sorted(
                name
                for name in os.listdir(
                    output_dir
                )
                if name.lower().endswith(
                    ".pdf"
                )
            )

            if len(pdf_files) != 1:
                details = (
                    stdout
                    or stderr
                    or "no diagnostic output"
                )

                log(
                    "LibreOffice did not produce "
                    "exactly one PDF: "
                    f"{details}"
                )
                return None

            pdf_path = os.path.join(
                output_dir,
                pdf_files[0],
            )

            pdf_data = read_generated_pdf(pdf_path)

            log(
                f"Converted {extension} to "
                f"{len(pdf_data)} bytes of PDF."
            )

            return pdf_data

    except subprocess.TimeoutExpired:
        log(
            "LibreOffice conversion timed out. "
            "Job will not be printed."
        )
        return None

    except Exception as exc:
        log(
            "LibreOffice conversion failed: "
            f"{exc}"
        )
        return None


def pdf_page_selection_from_href(href):
    path = urllib.parse.urlparse(href).path
    filename = urllib.parse.unquote(
        os.path.basename(path)
    )

    matches = list(
        re.finditer(
            r"\[pages\s*=\s*([^\]]*)\]",
            filename,
            flags=re.IGNORECASE,
        )
    )

    if not matches:
        # Catch an attempted but malformed/unclosed
        # directive rather than silently printing
        # the entire PDF.
        if re.search(
            r"\[pages\s*=",
            filename,
            flags=re.IGNORECASE,
        ):
            raise PermanentJobError(
                "Invalid PDF page-selection directive. "
                "Use forms such as [pages=3-4] or "
                "[pages=1-3,8,12-15]."
            )

        return None

    if len(matches) != 1:
        raise PermanentJobError(
            "Only one PDF page-selection directive is "
            "supported per filename."
        )

    expression = matches[0].group(1).strip()

    if not expression:
        raise PermanentJobError(
            "PDF page-selection directive is empty."
        )

    selections = []
    previous_end = 0

    for raw_part in expression.split(","):
        part = raw_part.strip()

        match = re.fullmatch(
            r"(\d+)(?:\s*-\s*(\d+))?",
            part,
        )

        if match is None:
            raise PermanentJobError(
                "Invalid PDF page-selection directive. "
                "Use page numbers and ascending ranges, "
                "for example [pages=1-3,8,12-15]."
            )

        first_page = int(match.group(1))
        last_page = (
            int(match.group(2))
            if match.group(2) is not None
            else first_page
        )

        if first_page < 1:
            raise PermanentJobError(
                "PDF page selections must start at "
                "page 1 or later."
            )

        if last_page < first_page:
            raise PermanentJobError(
                "PDF page ranges must be ascending."
            )

        if first_page <= previous_end:
            raise PermanentJobError(
                "PDF page selections must be ascending "
                "and non-overlapping."
            )

        selections.append(
            (
                first_page,
                last_page,
            )
        )
        previous_end = last_page

    return selections

def pdf_page_count(source_path):
    source_path = os.path.abspath(source_path)
    escaped_path = (
        source_path
        .replace("\\", "\\\\")
        .replace("(", "\\(")
        .replace(")", "\\)")
    )

    program = (
        "<<>> .PDFInit "
        "dup "
        f"({escaped_path}) exch .PDFFile "
        "dup .PDFInfo /NumPages get = "
        ".PDFClose "
        "quit"
    )

    command = [
        "gs",
        "-q",
        "-dSAFER",
        "-dNODISPLAY",
        f"--permit-file-read={source_path}",
        "-c",
        program,
    ]

    try:
        result = run_conversion(command, os.path.dirname(os.path.abspath(source_path)), timeout=30)

    except (subprocess.TimeoutExpired, ConversionLimitError, OSError) as exc:
        log(f"PDF page-count check failed: {exc}")
        return None

    if result.returncode != 0:
        message = result.stderr.decode(
            "utf-8",
            errors="replace",
        ).strip()

        log(
            "Unable to determine PDF page count"
            + (
                f": {message}"
                if message
                else ""
            )
        )
        return None

    output = result.stdout.decode(
        "utf-8",
        errors="replace",
    )

    for line in reversed(
        output.splitlines()
    ):
        line = line.strip()

        try:
            pages = int(line)

            if pages > 0:
                return pages

        except ValueError:
            continue

    log(
        "Ghostscript returned no valid "
        "PDF page count."
    )

    return None


def pdf_extract_selected_pages(
    source_data,
    page_selection,
):
    if page_selection is None:
        return source_data

    try:
        with tempfile.TemporaryDirectory(
            prefix="cloud-print-page-selection-"
        ) as workdir:

            source_path = os.path.join(
                workdir,
                "source.pdf",
            )

            selected_path = os.path.join(
                workdir,
                "selected.pdf",
            )

            with open(source_path, "wb") as f:
                f.write(source_data)

            page_count = pdf_page_count(
                source_path
            )

            if page_count is None:
                log(
                    "PDF validation failed before "
                    "page selection."
                )
                return None

            if page_count > MAX_PDF_PAGES:
                log(
                    f"PDF contains {page_count} pages; "
                    f"maximum is {MAX_PDF_PAGES}."
                )
                return None

            selected_pages = 0
            page_parts = []

            for first_page, last_page in page_selection:
                if last_page > page_count:
                    requested = (
                        str(first_page)
                        if first_page == last_page
                        else f"{first_page}-{last_page}"
                    )

                    log(
                        "Requested PDF page selection "
                        f"{requested} exceeds the document's "
                        f"{page_count} pages."
                    )
                    return None

                selected_pages += (
                    last_page - first_page + 1
                )

                if first_page == last_page:
                    page_parts.append(
                        str(first_page)
                    )
                else:
                    page_parts.append(
                        f"{first_page}-{last_page}"
                    )

            page_list = ",".join(page_parts)

            log(
                f"PDF source page count: {page_count}."
            )

            if len(page_selection) == 1:
                first_page, last_page = page_selection[0]

                if first_page != last_page:
                    log(
                        "PDF page range: "
                        f"{page_list} "
                        f"({selected_pages} page"
                        f"{'s' if selected_pages != 1 else ''})."
                    )
                else:
                    log(
                        "PDF page selection: "
                        f"{page_list} (1 page)."
                    )
            else:
                log(
                    "PDF page selection: "
                    f"{page_list} "
                    f"({selected_pages} pages)."
                )

            command = [
                "gs",
                "-q",
                "-dSAFER",
                "-dBATCH",
                "-dNOPAUSE",
                "-sDEVICE=pdfwrite",
                f"-sPageList={page_list}",
                f"-sOutputFile={selected_path}",
                source_path,
            ]

            result = run_conversion(command, workdir)

            if result.returncode != 0:
                message = result.stderr.decode(
                    "utf-8",
                    errors="replace",
                ).strip()

                log(
                    "Unable to prepare selected-page PDF"
                    + (
                        f": {message}"
                        if message
                        else ""
                    )
                )
                return None

            if not os.path.exists(selected_path):
                log(
                    "Selected-page PDF was not created."
                )
                return None

            selected_count = pdf_page_count(
                selected_path
            )

            if selected_count != selected_pages:
                log(
                    "Selected-page PDF validation failed: "
                    f"expected {selected_pages} pages, "
                    f"found {selected_count}."
                )
                return None

            selected_data = read_generated_pdf(selected_path)

            log(
                "Prepared selected-page PDF: "
                f"{selected_count} page"
                f"{'s' if selected_count != 1 else ''}, "
                f"{len(selected_data)} bytes."
            )

            return selected_data

    except subprocess.TimeoutExpired:
        log(
            "PDF page-selection conversion timed out."
        )
        return None

    except Exception as exc:
        log(
            "PDF page-selection conversion failed: "
            f"{exc}"
        )
        return None


def raster_size_limited_command(command):
    return conversion_limited_command(command, MAX_PWG_BYTES)


def pdf_to_pwg_raster(source_data, config, output_path):
    """Rasterize to output_path; return its byte count, or None on failure."""
    media = configured_media(config)
    width_points, height_points = MEDIA_SPECS[media]

    color_mode = config.get(
        "colorMode",
        "color",
    )

    if color_mode == "monochrome":
        # Brother advertises sgray_8.
        cups_color_space = "18"
    else:
        # Brother advertises srgb_8.
        color_mode = "color"
        cups_color_space = "19"

    sides = config.get(
        "sides",
        "one-sided",
    )

    if sides == "two-sided-long-edge":
        duplex = "true"
        tumble = "false"

    elif sides == "two-sided-short-edge":
        duplex = "true"
        tumble = "true"

    else:
        sides = "one-sided"
        duplex = "false"
        tumble = "false"

    try:
        with tempfile.TemporaryDirectory(
            prefix="cloud-print-pwg-"
        ) as workdir:

            source_path = os.path.join(
                workdir,
                "document.pdf",
            )

            ppd_path = os.path.join(
                workdir,
                "printer.ppd",
            )

            with open(source_path, "wb") as f:
                f.write(source_data)

            page_count = pdf_page_count(
                source_path
            )

            if page_count is None:
                log(
                    "PDF validation failed before "
                    "rasterization."
                )
                return None

            if page_count > MAX_PDF_PAGES:
                log(
                    f"PDF contains {page_count} pages; "
                    f"maximum is {MAX_PDF_PAGES}."
                )
                return None

            log(
                f"PDF page count: {page_count}."
            )

            # The Brother advertises:
            #
            #   pwg-raster-document-sheet-back = rotated
            #
            # The Ghostscript CUPS raster device obtains that
            # backside transformation through the PPD.
            ppd = """*PPD-Adobe: "4.3"
*FormatVersion: "4.3"
*FileVersion: "1.0"
*LanguageVersion: English
*LanguageEncoding: ISOLatin1
*PCFileName: "BROTHER.PPD"
*Manufacturer: "Brother"
*Product: "(Cloud Print Bridge)"
*ModelName: "Cloud Print Bridge PWG Printer"
*NickName: "Cloud Print Bridge PWG Printer"
*ShortNickName: "Cloud Print Bridge"
*ColorDevice: True
*DefaultColorSpace: RGB
*LanguageLevel: "3"
*cupsBackSide: Rotated
"""

            with open(
                ppd_path,
                "w",
                encoding="utf-8",
            ) as f:
                f.write(ppd)

            command = [
                "gs",
                "-q",
                "-dSAFER",
                "-dBATCH",
                "-dNOPAUSE",
                "-dFIXEDMEDIA",
                "-dPDFFitPage",
                "-sDEVICE=cups",
                "-sMediaClass=PwgRaster",
                "-sOutputType=Automatic",
                "-r600x600",
                f"-dDEVICEWIDTHPOINTS={width_points}",
                f"-dDEVICEHEIGHTPOINTS={height_points}",
                "-dcupsBitsPerColor=8",
                "-dcupsColorOrder=0",
                f"-dcupsColorSpace={cups_color_space}",
                "-dcupsCompression=0",
                f"-scupsPageSizeName={media}",
                f"-dDuplex={duplex}",
                f"-dTumble={tumble}",
                f"-sOutputFile={output_path}",
            ]

            command.append(source_path)

            log(
                "Rasterizing PDF: "
                f"media={media}, "
                f"color={color_mode}, "
                f"sides={sides}"
            )

            result = run_conversion(command, workdir, file_limit=MAX_PWG_BYTES,
                                    extra_env={"PPD": ppd_path})

            if result.returncode != 0:
                message = result.stderr.decode(
                    "utf-8",
                    errors="replace",
                ).strip()

                log(
                    "PWG Raster conversion failed"
                    + (
                        f": {message}"
                        if message
                        else ""
                    )
                )
                return None

            if not os.path.exists(output_path):
                log(
                    "PWG Raster conversion "
                    "produced no output."
                )
                return None

            pwg_size = os.path.getsize(output_path)

            # A PWG file starts with a 4-byte sync word and a 1796-byte
            # page header. A header without any pixel data is not a page.
            with open(output_path, "rb") as raster:
                magic = raster.read(4)
            if pwg_size <= 1800 or magic != b"RaS2":
                log("PWG Raster output is incomplete or invalid.")
                return None

            if pwg_size >= MAX_PWG_BYTES:
                log(
                    "PWG Raster output is "
                    f"{human_size(pwg_size)}, over the "
                    f"{human_size(MAX_PWG_BYTES)} print-job limit. "
                    "Reduce the page count, or print in monochrome."
                )
                return None

            log(
                "Converted PDF to "
                f"{human_size(pwg_size)} "
                "of PWG Raster."
            )

            return pwg_size

    except subprocess.TimeoutExpired:
        log("PWG Raster conversion timed out.")
        return None

    except Exception as exc:
        log(
            f"PWG Raster conversion failed: {exc}"
        )
        return None



IPP_JOB_PENDING = 3
IPP_JOB_PENDING_HELD = 4
IPP_JOB_PROCESSING = 5
IPP_JOB_PROCESSING_STOPPED = 6
IPP_JOB_CANCELED = 7
IPP_JOB_ABORTED = 8
IPP_JOB_COMPLETED = 9


def ipp_integer_attribute(name, value):
    name_bytes = name.encode("utf-8")

    return (
        b"\x21"
        + struct.pack("!H", len(name_bytes))
        + name_bytes
        + struct.pack("!H", 4)
        + struct.pack("!i", int(value))
    )


def ipp_boolean_attribute(name, value):
    name_bytes = name.encode("utf-8")

    return (
        b"\x22"
        + struct.pack("!H", len(name_bytes))
        + name_bytes
        + struct.pack("!H", 1)
        + (b"\x01" if value else b"\x00")
    )


def ipp_multi_attribute(tag, name, values):
    values = list(values)

    if not values:
        return b""

    result = bytearray()

    for index, value in enumerate(values):
        name_bytes = (
            name.encode("utf-8")
            if index == 0
            else b""
        )
        value_bytes = str(value).encode("utf-8")

        result += bytes([tag])
        result += struct.pack("!H", len(name_bytes))
        result += name_bytes
        result += struct.pack("!H", len(value_bytes))
        result += value_bytes

    return bytes(result)


def parse_ipp_typed_attributes(data, expected_request_id=None):
    if (len(data) < 9 or data[:2] not in (b"\x01\x00", b"\x01\x01", b"\x02\x00", b"\x02\x01", b"\x02\x02")
            or (expected_request_id is not None and data[4:8] != expected_request_id)):
        return None, {}

    status = struct.unpack(
        "!H",
        data[2:4],
    )[0]

    attributes = {}
    offset = 8
    last_name = None

    while offset < len(data):
        tag = data[offset]
        offset += 1

        if tag == 0x03:
            return (status, attributes) if offset == len(data) else (None, {})

        if tag <= 0x0F:
            last_name = None
            continue

        if offset + 2 > len(data):
            return None, {}

        name_length = struct.unpack(
            "!H",
            data[offset:offset + 2],
        )[0]
        offset += 2

        if offset + name_length > len(data):
            return None, {}

        if name_length:
            last_name = data[
                offset:offset + name_length
            ].decode(
                "utf-8",
                errors="replace",
            )

        offset += name_length

        if offset + 2 > len(data):
            return None, {}

        value_length = struct.unpack(
            "!H",
            data[offset:offset + 2],
        )[0]
        offset += 2

        if offset + value_length > len(data):
            return None, {}

        raw_value = data[
            offset:offset + value_length
        ]
        offset += value_length

        if not last_name:
            continue

        if tag in (0x21, 0x23) and value_length == 4:
            value = struct.unpack(
                "!i",
                raw_value,
            )[0]
        elif tag == 0x22 and value_length == 1:
            value = raw_value != b"\x00"
        else:
            value = raw_value.decode(
                "utf-8",
                errors="replace",
            )

        attributes.setdefault(
            last_name,
            [],
        ).append(value)

    return None, {}


def ipp_first(attributes, name, default=None):
    values = attributes.get(
        name,
        [],
    )

    if not values:
        return default

    return values[0]


def read_ipp_response(response):
    declared = getattr(response, "length", None)
    data = response.read(MAX_IPP_RESPONSE_BYTES + 1)
    if len(data) > MAX_IPP_RESPONSE_BYTES:
        raise ValueError("IPP response exceeds the size limit")
    if type(declared) is int and declared != len(data):
        raise ValueError("IPP response is incomplete")
    return data


def send_ipp_request(printer_uri, body, timeout):
    target_url = printer_http_url(
        printer_uri
    )

    request = urllib.request.Request(
        target_url,
        data=body,
        headers={
            "Content-Type": "application/ipp",
            "Accept": "application/ipp",
        },
        method="POST",
    )

    with _direct_opener.open(request, timeout=timeout) as response:
        return read_ipp_response(response)


def build_create_job_request(
    printer_uri,
    media,
    color_mode,
    sides,
):
    request_id = (
        int(time.time() * 1000)
        & 0x7FFFFFFF
    )

    body = bytearray()

    # IPP/1.1, Create-Job (0x0005)
    body += b"\x01\x01"
    body += b"\x00\x05"
    body += struct.pack("!I", request_id)

    # Operation attributes
    body += b"\x01"

    body += ipp_attribute(
        0x47,
        "attributes-charset",
        "utf-8",
    )

    body += ipp_attribute(
        0x48,
        "attributes-natural-language",
        "en",
    )

    body += ipp_attribute(
        0x45,
        "printer-uri",
        printer_uri,
    )

    body += ipp_attribute(
        0x42,
        "requesting-user-name",
        "cloud-print-bridge",
    )

    body += ipp_attribute(
        0x42,
        "job-name",
        "Cloud Print Bridge PDF",
    )

    body += ipp_boolean_attribute(
        "ipp-attribute-fidelity",
        True,
    )

    # Job template attributes
    body += b"\x02"

    body += ipp_attribute(
        0x44,
        "sides",
        sides,
    )

    body += ipp_attribute(
        0x44,
        "media",
        media,
    )

    body += ipp_attribute(
        0x44,
        "print-color-mode",
        color_mode,
    )

    body += b"\x03"

    return bytes(body)


def build_send_document_prefix(
    printer_uri,
    job_id,
):
    """The Send-Document IPP header the raster stream is appended to."""
    request_id = (
        int(time.time() * 1000)
        & 0x7FFFFFFF
    )

    body = bytearray()

    # IPP/1.1, Send-Document (0x0006)
    body += b"\x01\x01"
    body += b"\x00\x06"
    body += struct.pack("!I", request_id)

    body += b"\x01"

    body += ipp_attribute(
        0x47,
        "attributes-charset",
        "utf-8",
    )

    body += ipp_attribute(
        0x48,
        "attributes-natural-language",
        "en",
    )

    body += ipp_attribute(
        0x45,
        "printer-uri",
        printer_uri,
    )

    body += ipp_integer_attribute(
        "job-id",
        job_id,
    )

    body += ipp_attribute(
        0x42,
        "requesting-user-name",
        "cloud-print-bridge",
    )

    body += ipp_attribute(
        0x49,
        "document-format",
        "image/pwg-raster",
    )

    body += ipp_boolean_attribute(
        "last-document",
        True,
    )

    body += b"\x03"

    return bytes(body)


def build_get_job_attributes_request(
    printer_uri,
    job_id,
):
    request_id = (
        int(time.time() * 1000)
        & 0x7FFFFFFF
    )

    body = bytearray()

    # IPP/1.1, Get-Job-Attributes (0x0009)
    body += b"\x01\x01"
    body += b"\x00\x09"
    body += struct.pack("!I", request_id)

    body += b"\x01"

    body += ipp_attribute(
        0x47,
        "attributes-charset",
        "utf-8",
    )

    body += ipp_attribute(
        0x48,
        "attributes-natural-language",
        "en",
    )

    body += ipp_attribute(
        0x45,
        "printer-uri",
        printer_uri,
    )

    body += ipp_integer_attribute(
        "job-id",
        job_id,
    )

    body += ipp_attribute(
        0x42,
        "requesting-user-name",
        "cloud-print-bridge",
    )

    body += ipp_multi_attribute(
        0x44,
        "requested-attributes",
        (
            "job-id",
            "job-uri",
            "job-state",
            "job-state-reasons",
            "job-impressions-completed",
        ),
    )

    body += b"\x03"

    return bytes(body)


# Retry only connection establishment, before a Create-Job HTTP request can
# reach the printer. A lost reply to Create-Job may leave an empty job behind.
PRINTER_CREATE_TIMEOUT = 30
PRINTER_CONNECT_RETRY_DELAYS = (5, 10)


def retryable_printer_connect_error(exc):
    if isinstance(exc, socket.gaierror):
        return exc.errno == socket.EAI_AGAIN

    return isinstance(exc, (TimeoutError, ConnectionError)) or (
        isinstance(exc, OSError)
        and exc.errno in (
            errno.ETIMEDOUT,
            errno.ECONNREFUSED,
            errno.ECONNRESET,
            errno.ECONNABORTED,
            errno.EHOSTUNREACH,
            errno.ENETUNREACH,
            errno.ENETDOWN,
        )
    )


def create_ipp_job(
    printer_uri,
    media,
    color_mode,
    sides,
):
    body = build_create_job_request(
        printer_uri,
        media,
        color_mode,
        sides,
    )

    try:
        parsed = urllib.parse.urlsplit(printer_http_url(printer_uri))
        connection_class = (
            http.client.HTTPSConnection
            if parsed.scheme == "https"
            else http.client.HTTPConnection
        )
        connection = connection_class(
            parsed.hostname,
            parsed.port,
            timeout=PRINTER_CREATE_TIMEOUT,
        )
        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
    except Exception as exc:
        log(f"Invalid printer connection configuration: {exc}")
        return "failure", None

    try:
        # Explicitly establish TCP (and TLS for IPPS) first. Unlike urlopen,
        # this lets us identify failures before any IPP request was sent.
        try:
            connection.connect()
        except OSError as exc:
            if retryable_printer_connect_error(exc):
                log(
                    "Printer connection failed before Create-Job: "
                    f"{type(exc).__name__} (errno={exc.errno})."
                )
                return "retryable-connect", None
            log(f"Unable to establish printer connection: {exc}")
            return "failure", None
        except Exception as exc:
            log(f"Unable to establish printer connection: {exc}")
            return "failure", None

        try:
            connection.request(
                "POST",
                path,
                body=body,
                headers={
                    "Content-Type": "application/ipp",
                    "Accept": "application/ipp",
                    "Connection": "close",
                },
            )
            with connection.getresponse() as response:
                if not 200 <= response.status < 300:
                    log(f"Create-Job returned HTTP {response.status}.")
                    return "failure", None
                response_data = read_ipp_response(response)
        except Exception as exc:
            # The printer might have created an empty job. Do not send a
            # second Create-Job when the first request may have arrived.
            # No document has been sent, so this copy cannot have printed.
            log(
                "Create-Job response uncertain after connecting: "
                f"{exc}. No document sent; not retrying Create-Job."
            )
            return "failure", None
    finally:
        connection.close()

    status, attributes = parse_ipp_typed_attributes(response_data, body[4:8])

    if status is None:
        log(
            "Create-Job returned an invalid IPP response."
        )
        return "failure", None

    if status >= 0x0100:
        log(
            f"Create-Job rejected. IPP status "
            f"0x{status:04x}."
        )
        return "failure", None

    job_id = ipp_first(
        attributes,
        "job-id",
    )

    if type(job_id) is not int or job_id <= 0:
        log(
            "Create-Job succeeded but returned no valid job-id."
        )
        return "failure", None

    log(
        f"Printer created IPP job {job_id}."
    )

    return "success", job_id


def get_ipp_job_status(
    printer_uri,
    job_id,
):
    body = build_get_job_attributes_request(
        printer_uri,
        job_id,
    )

    try:
        response_data = send_ipp_request(
            printer_uri,
            body,
            15,
        )
    except Exception as exc:
        log(
            f"Unable to query IPP job {job_id}: {exc}"
        )
        return None

    status, attributes = parse_ipp_typed_attributes(response_data, body[4:8])

    returned_id = ipp_first(attributes, "job-id")
    if status is None or status >= 0x0100 or type(returned_id) is not int or returned_id != job_id:
        return None

    state = ipp_first(
        attributes,
        "job-state",
    )

    reasons = [
        str(value)
        for value in attributes.get(
            "job-state-reasons",
            [],
        )
    ]

    impressions = ipp_first(
        attributes,
        "job-impressions-completed",
        0,
    )

    return {
        "state": state,
        "reasons": reasons,
        "impressions": impressions,
    }


def recover_ipp_job_after_send_problem(
    printer_uri,
    job_id,
    upload_complete=True,
):
    # Give the printer a short opportunity to settle after
    # the document connection failed or timed out.
    for attempt in range(6):
        if attempt:
            time.sleep(5)

        info = get_ipp_job_status(
            printer_uri,
            job_id,
        )

        if not info:
            continue

        state = info.get("state")
        reasons = set(
            info.get(
                "reasons",
                [],
            )
        )

        # A printer can complete or process a *partial* document after a
        # broken connection. Only accept recovery when the whole raster was
        # sent and no explicit error/incomplete-data reason is present.
        if not upload_complete or reasons.intersection({
            "job-incoming", "job-data-insufficient", "submission-interrupted",
            "document-format-error", "document-access-error",
            "job-completed-with-errors", "job-completed-with-warnings",
        }):
            if state == IPP_JOB_COMPLETED:
                log(f"IPP job {job_id} ended without reliable full-document confirmation.")
                return "ambiguous"
            if state not in (IPP_JOB_CANCELED, IPP_JOB_ABORTED):
                continue

        if state == IPP_JOB_COMPLETED:
            log(
                f"IPP job {job_id} completed successfully."
            )
            return "success"

        if state in (
            IPP_JOB_CANCELED,
            IPP_JOB_ABORTED,
        ):
            log(
                f"IPP job {job_id} ended in state {state}; pages may have printed."
            )
            return "ambiguous"

        if state in (IPP_JOB_PROCESSING, IPP_JOB_PROCESSING_STOPPED):
            # After a lost Send-Document reply, an active state alone does
            # not prove the full document arrived. Keep checking the same
            # job; only a clean completed state can confirm recovery.
            log(f"IPP job {job_id} is active; waiting for completion confirmation.")
            continue

        # A pending job may be only the empty Create-Job shell,
        # so it is not enough evidence that the document arrived.
        if state in (
            IPP_JOB_PENDING,
            IPP_JOB_PENDING_HELD,
        ):
            continue

    log(
        f"IPP job {job_id} could not be verified after "
        "the Send-Document problem."
    )
    return "ambiguous"


PRINTER_SEND_CHUNK_BYTES = 256 * 1024
PRINTER_SEND_STALL_TIMEOUT = 300
PRINTER_SEND_RESPONSE_TIMEOUT = 300


class DocumentSendError(Exception):
    def __init__(self, cause, upload_complete):
        super().__init__(str(cause))
        self.upload_complete = upload_complete


def stream_ipp_send_document(
    printer_uri,
    prefix,
    pwg_path,
    pwg_size,
):
    target_url = printer_http_url(printer_uri)
    parsed = urllib.parse.urlsplit(target_url)

    host = parsed.hostname
    if not host:
        raise ValueError("Printer URL has no hostname.")

    if parsed.scheme == "https":
        connection_class = http.client.HTTPSConnection
        port = parsed.port or 443
    elif parsed.scheme == "http":
        connection_class = http.client.HTTPConnection
        port = parsed.port or 80
    else:
        raise ValueError("Unsupported printer HTTP scheme.")

    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query

    total_length = len(prefix) + pwg_size

    connection = connection_class(
        host,
        port,
        timeout=PRINTER_SEND_STALL_TIMEOUT,
    )

    upload_complete = False
    try:
        connection.putrequest("POST", path)
        connection.putheader(
            "Content-Type",
            "application/ipp",
        )
        connection.putheader(
            "Accept",
            "application/ipp",
        )
        connection.putheader(
            "Content-Length",
            str(total_length),
        )
        connection.endheaders()

        connection.send(prefix)

        progress_step = 25 * 1024 * 1024
        next_progress = progress_step
        sent = 0

        # Streamed from disk: a 600-dpi raster is far too large to hold in
        # memory alongside the printer's copy of it.
        with open(pwg_path, "rb") as raster:
            while True:
                chunk = raster.read(
                    PRINTER_SEND_CHUNK_BYTES
                )

                if not chunk:
                    break

                if sent + len(chunk) > pwg_size:
                    raise RuntimeError("PWG Raster grew while it was being sent.")
                if connection.sock is not None:
                    connection.sock.settimeout(
                        PRINTER_SEND_STALL_TIMEOUT
                    )

                connection.send(chunk)
                sent += len(chunk)

                if (
                    sent >= next_progress
                    and sent < pwg_size
                ):
                    percent = round(
                        (sent * 100) / pwg_size
                    )

                    log(
                        f"Sent {human_size(sent)} of "
                        f"{human_size(pwg_size)} "
                        f"({percent}%)."
                    )

                    while next_progress <= sent:
                        next_progress += progress_step

        if sent != pwg_size:
            raise RuntimeError(
                "PWG Raster size changed while it was being sent."
            )
        upload_complete = True

        log(
            "PWG upload complete: "
            f"{human_size(pwg_size)}."
        )

        if connection.sock is not None:
            connection.sock.settimeout(
                PRINTER_SEND_RESPONSE_TIMEOUT
            )

        with connection.getresponse() as response:
            if not 200 <= response.status < 300:
                raise RuntimeError(f"Printer returned HTTP {response.status}.")
            return read_ipp_response(response)
    except Exception as exc:
        raise DocumentSendError(exc, upload_complete) from exc
    finally:
        connection.close()



def send_pwg_document(
    printer_uri,
    job_id,
    pwg_path,
    pwg_size,
):
    prefix = build_send_document_prefix(
        printer_uri,
        job_id,
    )

    log(
        "Streaming PWG Raster to IPP job "
        f"{job_id}: {human_size(pwg_size)}."
    )

    try:
        response_data = stream_ipp_send_document(
            printer_uri,
            prefix,
            pwg_path,
            pwg_size,
        )
    except Exception as exc:
        log(
            f"Send-Document result is uncertain: {exc}; "
            f"checking IPP job {job_id}."
        )
        return recover_ipp_job_after_send_problem(
            printer_uri,
            job_id,
            upload_complete=isinstance(exc, DocumentSendError) and exc.upload_complete,
        )

    status, attributes = parse_ipp_typed_attributes(response_data, prefix[4:8])

    returned_id = ipp_first(attributes, "job-id", job_id)
    if status is None or type(returned_id) is not int or returned_id != job_id:
        log(
            f"Send-Document returned an invalid IPP response; "
            f"checking IPP job {job_id}."
        )
        return recover_ipp_job_after_send_problem(
            printer_uri,
            job_id,
        )

    if status < 0x0100:
        state = ipp_first(
            attributes,
            "job-state",
        )

        reasons = set(attributes.get("job-state-reasons", []))
        if state in (IPP_JOB_CANCELED, IPP_JOB_ABORTED) or reasons.intersection({
            "job-data-insufficient", "submission-interrupted", "document-format-error", "document-access-error",
            "job-completed-with-errors", "job-completed-with-warnings",
        }):
            log(f"IPP job {job_id} reports an uncertain or incomplete outcome; pages may have printed.")
            return "ambiguous"
        if state is not None:
            log(
                f"Printer accepted IPP job {job_id}; "
                f"state {state}."
            )
        else:
            log(
                f"Printer accepted IPP job {job_id}."
            )

        return "success"

    log(
        f"Send-Document returned IPP status "
        f"0x{status:04x}; checking IPP job {job_id}."
    )

    return recover_ipp_job_after_send_problem(
        printer_uri,
        job_id,
    )




def submit_pwg_job(config, pwg_path, pwg_size):
    media = configured_media(config)

    color_mode = config.get(
        "colorMode",
        "color",
    )

    if color_mode not in (
        "color",
        "monochrome",
    ):
        color_mode = "color"

    sides = config.get(
        "sides",
        "one-sided",
    )

    if sides not in (
        "one-sided",
        "two-sided-long-edge",
        "two-sided-short-edge",
    ):
        sides = "one-sided"

    attempts = len(PRINTER_CONNECT_RETRY_DELAYS) + 1
    for attempt in range(attempts):
        # In UUID mode this revalidates the cached address and uses the
        # existing rediscovery path if the printer's address has changed.
        # A failed resolution is not retried: avoid repeated network scans.
        try:
            printer_uri = resolve_printer_uri(config)
        except Exception as exc:
            log(f"Unable to resolve printer: {exc}")
            return "failure"

        create_status, job_id = create_ipp_job(
            printer_uri,
            media,
            color_mode,
            sides,
        )

        if create_status == "success":
            # Never loop back after document submission, even when its
            # result is a failure or is ambiguous. Keep the existing
            # job-id recovery and per-copy safety behavior unchanged.
            return send_pwg_document(
                printer_uri,
                job_id,
                pwg_path,
                pwg_size,
            )

        if create_status != "retryable-connect":
            return create_status

        if attempt + 1 == attempts:
            log(f"Printer unreachable after {attempts} connection attempts.")
            return "failure"

        delay = PRINTER_CONNECT_RETRY_DELAYS[attempt]
        log(
            f"Printer connection attempt {attempt + 1} of {attempts} failed; "
            f"retrying in {delay} seconds. No print request sent."
        )
        time.sleep(delay)




def process_job(config, inbox_href):
    # Protect any previous completion record before the remote file can move.
    # A crash or failed ledger update must not leave an old age authoritative.
    guard = begin_retention_archive()
    if guard == "blocked":
        log("Cannot protect existing retention records; job left in Inbox. "
            "Restore retention storage access before printing resumes.")
        return
    try:
        _process_job(config, inbox_href)
    except QueueUnavailable:
        # A controlled stop has accounted for the claim below. An unexpected
        # exception or failed metadata write must still leave the guard intact.
        if guard == "created" and not _retention_write_failed:
            finish_retention_archive()
        raise
    if guard == "created" and not _retention_write_failed:
        finish_retention_archive()


def _process_job(config, inbox_href):
    claim_headers = {}
    try:
        processing_href = claim_job(config, inbox_href, claim_headers)
    except QueueUnavailable as exc:
        # As with a lost response, a server error is not proof the MOVE failed.
        if exc.code is None or exc.code == 408 or exc.code >= 500:
            invalidate_claimed_record(config, None)
        raise

    if processing_href is None:
        if claim_headers.get("uncertain"):
            invalidate_claimed_record(config, None)
        return

    invalidate_claimed_record(config, claim_headers.get("file_id"))
    source_metadata = {"file_id": claim_headers.get("file_id")}

    def fail():
        finalize_job(
            config,
            processing_href,
            FAILED_FOLDER,
        )

    try:
        source_data = download_source(
            config,
            processing_href,
            source_metadata,
        )

    except PermanentJobError as exc:
        log(f"Rejecting print job: {exc}")
        return fail()

    if source_data is None:
        log(
            "Download result was uncertain. "
            "Moving job to Failed without automatic retry."
        )
        return fail()

    # If Nextcloud returned an ETag on claim, it must agree with the GET.
    if claim_headers.get("etag") is not None and claim_headers["etag"] != source_metadata.get("etag"):
        source_metadata["file_id"] = None

    extension = source_extension(processing_href)

    log(
        "Document type: "
        f"{extension.lstrip('.').upper() or 'UNKNOWN'}"
    )

    # Every format converges on the same PDF -> PWG Raster print path, so the
    # configured media, colour, duplex and copies apply to all of them.
    page_selection = None

    if extension == ".pdf":
        try:
            page_selection = pdf_page_selection_from_href(
                processing_href
            )
        except PermanentJobError as exc:
            log(f"Rejecting print job: {exc}")
            return fail()

        pdf_data = source_data

    elif extension in OFFICE_EXTENSIONS:
        pdf_data = office_to_pdf(
            processing_href,
            source_data,
        )

    elif extension == ".txt" or extension in IMAGE_EXTENSIONS:
        pdf_data = render_local_pdf(source_data, extension, config)

    else:
        log(f"Unsupported file type: {extension}")
        return fail()

    if pdf_data is None:
        return fail()

    # The source metadata is retained separately; don't keep the original
    # download in memory during the remaining conversion steps.
    source_data = None

    if page_selection is not None:
        pdf_data = pdf_extract_selected_pages(
            pdf_data,
            page_selection,
        )

        if pdf_data is None:
            return fail()

    try:
        copies = int(config.get("copies", 1))
    except (TypeError, ValueError):
        copies = 1

    copies = max(1, min(copies, 99))

    with tempfile.TemporaryDirectory(
        prefix="cloud-print-job-"
    ) as workdir:

        pwg_path = os.path.join(workdir, "document.pwg")

        pwg_size = pdf_to_pwg_raster(
            pdf_data,
            config,
            pwg_path,
        )

        if pwg_size is None:
            return fail()

        # The raster is on disk from here on; the upload can run for minutes.
        pdf_data = None
        source_data = None

        log(
            f"Printing {copies} "
            f"cop{'y' if copies == 1 else 'ies'}."
        )

        for copy_number in range(1, copies + 1):
            log(
                f"Submitting copy {copy_number} of {copies}."
            )

            print_status = submit_pwg_job(
                config,
                pwg_path,
                pwg_size,
            )

            if print_status == "success":
                continue

            if (
                print_status == "failure"
                and copy_number == 1
            ):
                return fail()

            return fail_unconfirmed_print_job(
                config,
                processing_href,
                "printing stopped before all requested copies "
                "were safely confirmed complete.",
            )

    finalize_job(config, processing_href, PRINTED_FOLDER, source_metadata)


# The ledger is metadata only; documents continue to live in Nextcloud.
# Missing or unverifiable metadata always means KEEP, never infer print age
# from a Nextcloud mtime or a timestamp in a filename.
RETENTION_DB = "/data/retention/printed.sqlite3"
RETENTION_SWEEP_SECONDS = 24 * 60 * 60
RETENTION_BATCH_SIZE = 25
RETENTION_BATCH_SECONDS = 5
RETENTION_DAV_TIMEOUT = 10
RETENTION_XML_LIMIT = 64 * 1024
OC_NS = "{http://owncloud.org/ns}"
RETENTION_PROPFIND = b'''<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns">
  <d:prop><d:resourcetype/><d:getetag/><d:getcontentlength/><oc:id/></d:prop>
</d:propfind>'''


def printed_retention_days(config):
    value = config.get("printedRetentionDays", 0)
    return value if type(value) is int and 1 <= value <= 3650 else 0


def retention_epoch(config):
    value = config.get("printedRetentionEpoch", "")
    if not isinstance(value, str):
        raise ValueError("Invalid retention generation")
    return value


def retention_file_id(value):
    # Nextcloud's OC-FileId header and oc:id property include its instance ID.
    return value if isinstance(value, str) and re.fullmatch(
        r"[0-9]{8,}[A-Za-z][A-Za-z0-9._-]{1,100}", value
    ) else None


def retention_etag(value):
    # Accept only one strong, quoted entity tag. Never accept * or a weak tag.
    return value if isinstance(value, str) and re.fullmatch(
        r'"[A-Za-z0-9._:+/=-]{1,256}"', value
    ) else None


def retention_filename(name):
    return isinstance(name, str) and bool(name) and name not in (".", "..") and not any(
        c in "/\\" or ord(c) < 32 or ord(c) == 127 for c in name
    ) and name.lower().endswith(SUPPORTED_EXTENSIONS)


def printed_filename(config, href):
    """Accept only a supported direct file in this account's Printed folder."""
    name = direct_queue_filename(config, PRINTED_FOLDER, href)
    return name if retention_filename(name) else None


@contextlib.contextmanager
def retention_db(config=None):
    """Transactions survive restarts; storage errors must not stop printing."""
    # Refuse symlinks and other unexpected local objects. The startup oneshot
    # owns only the retention directory, never the configuration file.
    if not stat.S_ISDIR(os.lstat(os.path.dirname(RETENTION_DB)).st_mode):
        raise OSError("Retention directory is not a directory")
    # Create privately; SQLite inherits this mode for its journal.
    try:
        fd = os.open(RETENTION_DB, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        pass
    else:
        os.close(fd)
    if not stat.S_ISREG(os.lstat(RETENTION_DB).st_mode) or not os.access(RETENTION_DB, os.W_OK):
        raise OSError("Retention database is not a writable regular file")
    with contextlib.closing(sqlite3.connect(RETENTION_DB, timeout=2)) as db:
        with db:
            db.execute("""CREATE TABLE IF NOT EXISTS printed (
                account TEXT NOT NULL, filename TEXT NOT NULL,
                file_id TEXT NOT NULL, etag TEXT NOT NULL,
                size INTEGER NOT NULL, completed_at INTEGER NOT NULL,
                PRIMARY KEY (account, filename)
            )""")
            db.execute("CREATE INDEX IF NOT EXISTS printed_age ON printed(account, completed_at, filename)")
            db.execute("CREATE INDEX IF NOT EXISTS printed_identity ON printed(account, file_id)")
            if config is not None:
                epoch = retention_epoch(config)
                db.execute("CREATE TABLE IF NOT EXISTS retention_state (id INTEGER PRIMARY KEY CHECK(id=1), epoch TEXT NOT NULL)")
                row = db.execute("SELECT epoch FROM retention_state WHERE id=1").fetchone()
                if (row[0] if row else "") != epoch:
                    db.execute("DELETE FROM printed")
                    log("Retention history reset after backup restore; existing files preserved.")
                db.execute("INSERT OR REPLACE INTO retention_state VALUES (1, ?)", (epoch,))
            yield db


# If a write to the ledger fails, stop cleanup for this worker lifetime. A
# failed metadata update must not turn an earlier record into deletion authority.
_retention_write_failed = False


def retention_guard_path():
    return RETENTION_DB + ".pending"


def retention_path_exists(path):
    # Unlike exists(), do not treat permission errors as missing files.
    try:
        os.lstat(path)
        return True
    except FileNotFoundError:
        return False


def sync_retention_directory():
    fd = os.open(os.path.dirname(RETENTION_DB), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def begin_retention_archive():
    """Durably mark an in-flight archive before changing an existing ledger's files."""
    global _retention_write_failed
    try:
        guard = retention_guard_path()
        if not retention_path_exists(RETENTION_DB) and not retention_path_exists(guard):
            # With no prior records there is no stale age to protect.
            return "absent"
        if not stat.S_ISDIR(os.lstat(os.path.dirname(RETENTION_DB)).st_mode):
            raise OSError("Retention directory is not a directory")
        try:
            fd = os.open(guard, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        except FileExistsError:
            if not stat.S_ISREG(os.lstat(guard).st_mode):
                raise OSError("Invalid retention guard")
            # An earlier incomplete transaction must stay guarded until reset.
            _retention_write_failed = True
            sync_retention_directory()
            return "pending"
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        sync_retention_directory()
        return "created"
    except OSError as exc:
        _retention_write_failed = True
        log(f"Printed retention guard unavailable ({type(exc).__name__}); cleanup paused.")
        # If previous records might exist and cannot be guarded, do not claim
        # a file. Continuing could make a stale completion time unsafe.
        return "blocked"


def finish_retention_archive():
    global _retention_write_failed
    try:
        os.unlink(retention_guard_path())
        sync_retention_directory()
    except OSError as exc:
        _retention_write_failed = True
        log(f"Printed retention guard could not be cleared ({type(exc).__name__}); cleanup paused.")


def recover_interrupted_retention():
    """Discard only metadata after an interrupted archive, never documents."""
    global _retention_write_failed
    try:
        guard = retention_guard_path()
        if not retention_path_exists(guard):
            return
        if (not stat.S_ISDIR(os.lstat(os.path.dirname(RETENTION_DB)).st_mode)
                or not stat.S_ISREG(os.lstat(guard).st_mode)):
            raise OSError("Invalid retention guard")
        if retention_path_exists(RETENTION_DB):
            with retention_db() as db:
                db.execute("DELETE FROM printed")
        finish_retention_archive()
        if not _retention_write_failed:
            log("Interrupted archive detected; previous retention records retired. "
                "Existing documents are protected from automatic deletion.")
    except (OSError, sqlite3.Error) as exc:
        _retention_write_failed = True
        log(f"Printed retention recovery unavailable ({type(exc).__name__}); cleanup paused.")


def invalidate_claimed_record(config, file_id):
    """Reprinting a previously tracked file must reset its retention age."""
    global _retention_write_failed
    try:
        if not retention_path_exists(RETENTION_DB):
            return
        with retention_db(config) as db:
            if retention_file_id(file_id):
                db.execute("DELETE FROM printed WHERE account=? AND file_id=?",
                           (config["nextcloudUsername"], file_id))
            else:
                # A successful or uncertain claim without an ID might be a
                # reprint of any tracked file. Retire this account's metadata
                # rather than allow an old archive age to authorize deletion.
                db.execute("DELETE FROM printed WHERE account=?", (config["nextcloudUsername"],))
                log("Print claim identity unavailable; previous retention records for this account retired.")
    except (OSError, sqlite3.Error) as exc:
        _retention_write_failed = True
        log(f"Printed retention metadata unavailable ({type(exc).__name__}); cleanup paused.")


def remember_printed(config, href, source, move_headers):
    """Record only an acknowledged archive MOVE of the downloaded file."""
    global _retention_write_failed
    try:
        name = printed_filename(config, href)
    except (ValueError, KeyError, RuntimeError, UnicodeError):
        name = None
    if name is None:
        return
    source = source or {}
    file_id = retention_file_id(source.get("file_id"))
    etag = retention_etag(source.get("etag"))
    size = source.get("size")
    valid = (file_id is not None and etag is not None
             and type(size) is int and 0 < size <= MAX_SOURCE_BYTES
             and file_id == retention_file_id(move_headers.get("file_id")))
    # Some Nextcloud versions also provide OC-ETag on MOVE. If present it
    # must agree. In all cases a fresh PROPFIND is required before deletion.
    if move_headers.get("etag") is not None:
        valid = valid and etag == retention_etag(move_headers["etag"])
    if not valid and not os.path.exists(RETENTION_DB):
        if printed_retention_days(config):
            log("Printed file not tracked for retention: file identity unavailable or changed.")
        return
    try:
        with retention_db(config) as db:
            account = config["nextcloudUsername"]
            db.execute("DELETE FROM printed WHERE account=? AND filename=?", (account, name))
            if valid:
                db.execute("DELETE FROM printed WHERE account=? AND file_id=?", (account, file_id))
                db.execute("INSERT INTO printed VALUES (?, ?, ?, ?, ?, ?)",
                           (account, name, file_id, etag, size, int(time.time())))
        if not valid and printed_retention_days(config):
            log("Printed file not tracked for retention: file identity unavailable or changed.")
    except (OSError, sqlite3.Error) as exc:
        _retention_write_failed = True
        log(f"Printed retention metadata unavailable ({type(exc).__name__}); cleanup paused.")


def parse_retention_properties(config, name, data):
    """Require one matching resource and successful, unambiguous properties."""
    try:
        root = ET.fromstring(data)
        responses = root.findall(f"{DAV_NS}response")
        if root.tag != f"{DAV_NS}multistatus" or len(responses) != 1:
            return None
        response = responses[0]
        if printed_filename(config, response.findtext(f"{DAV_NS}href", "")) != name:
            return None
        props = {}
        for propstat in response.findall(f"{DAV_NS}propstat"):
            status = propstat.findtext(f"{DAV_NS}status", "").split()
            if len(status) < 2 or status[1] != "200":
                continue
            prop = propstat.find(f"{DAV_NS}prop")
            if prop is None:
                continue
            for child in prop:
                if child.tag in props:
                    return None
                props[child.tag] = child
        resource = props[f"{DAV_NS}resourcetype"]
        if len(resource) or (resource.text or "").strip():
            # Never recursively delete a collection or special resource.
            return None
        file_id = retention_file_id(props[f"{OC_NS}id"].text)
        etag = retention_etag(props[f"{DAV_NS}getetag"].text)
        size_text = props[f"{DAV_NS}getcontentlength"].text or ""
        if not file_id or not etag or not re.fullmatch(r"[0-9]{1,12}", size_text):
            return None
        return file_id, etag, int(size_text)
    except (ET.ParseError, KeyError, ValueError, UnicodeError):
        return None


def current_retention_identity(config, name):
    url = queue_url(config, PRINTED_FOLDER) + urllib.parse.quote(name, safe="")
    try:
        with dav_request(config, "PROPFIND", url,
                         headers={"Depth": "0", "Content-Type": "application/xml"},
                         data=RETENTION_PROPFIND, timeout=RETENTION_DAV_TIMEOUT) as response:
            if response.status != 207:
                return "unavailable", None
            data = response.read(RETENTION_XML_LIMIT + 1)
        if len(data) > RETENTION_XML_LIMIT:
            return "unavailable", None
        identity = parse_retention_properties(config, name, data)
        return ("found", identity) if identity else ("protected", None)
    except urllib.error.HTTPError as exc:
        raise_for_queue_outage("Printed retention metadata check", exc, maintenance=True)
        if exc.code in (404, 410):
            return "missing", None
        if exc.code in (403, 423):
            return "protected", None
        log(f"Printed retention metadata check failed: HTTP {exc.code}.")
    except Exception as exc:
        log(f"Printed retention metadata check failed: {type(exc).__name__}.")
    return "unavailable", None


def retention_config_unchanged(config):
    # A user may disable retention or switch accounts while a sweep is running.
    current = load_config()
    return (printed_retention_days(current) == printed_retention_days(config)
            and retention_epoch(current) == retention_epoch(config)
            and queue_identity(current) == queue_identity(config))


def delete_retained_file(config, name, etag):
    """Only a direct file, with an explicit strong server-side precondition."""
    if not retention_filename(name) or not retention_etag(etag):
        return "protected"
    url = queue_url(config, PRINTED_FOLDER) + urllib.parse.quote(name, safe="")
    try:
        with dav_request(config, "DELETE", url, headers={"If-Match": etag},
                         timeout=RETENTION_DAV_TIMEOUT) as response:
            return "deleted" if response.status == 204 else "unavailable"
    except urllib.error.HTTPError as exc:
        raise_for_queue_outage("Printed retention deletion", exc, maintenance=True)
        if exc.code in (404, 410):
            return "missing"
        if exc.code == 412:
            return "changed"
        if exc.code in (403, 423):
            return "protected"
        log(f"Printed retention deletion failed: HTTP {exc.code}.")
    except Exception as exc:
        # A lost DELETE response is not proof of failure. Recheck on the next
        # scheduled sweep instead of blindly resending a destructive request.
        log(f"Printed retention deletion unconfirmed: {type(exc).__name__}.")
    return "unavailable"


def prune_printed_batch(config, cutoff, cursor=None):
    """Process at most one small batch; return (next cursor, count, bytes)."""
    global _retention_write_failed
    if not printed_retention_days(config) or _retention_write_failed or not os.path.exists(RETENTION_DB):
        return None, 0, 0
    removed = removed_bytes = 0
    try:
        if retention_path_exists(retention_guard_path()) or not retention_config_unchanged(config):
            return None, 0, 0
        account = config["nextcloudUsername"]
        with retention_db(config) as db:
            # Keyset pagination prevents a locked file from starving the rest.
            after_time, after_name = cursor if cursor is not None else (-1, "")
            records = db.execute("""SELECT filename, file_id, etag, size, completed_at
                FROM printed WHERE account=? AND completed_at<=?
                AND (completed_at>? OR (completed_at=? AND filename>?))
                ORDER BY completed_at, filename LIMIT ?""",
                (account, cutoff, after_time, after_time, after_name, RETENTION_BATCH_SIZE)).fetchall()
        started = time.monotonic()
        for index, (name, file_id, etag, size, completed_at) in enumerate(records):
            if index and time.monotonic() - started >= RETENTION_BATCH_SECONDS:
                previous = records[index - 1]
                return (previous[4], previous[0]), removed, removed_bytes
            if not retention_config_unchanged(config):
                return None, removed, removed_bytes
            if not (retention_filename(name) and retention_file_id(file_id)
                    and retention_etag(etag) and type(size) is int and 0 < size <= MAX_SOURCE_BYTES):
                outcome = "changed"
            else:
                outcome, actual = current_retention_identity(config, name)
                if outcome == "found":
                    if actual != (file_id, etag, size):
                        outcome = "changed"
                    elif not retention_config_unchanged(config):
                        return None, removed, removed_bytes
                    else:
                        outcome = delete_retained_file(config, name, etag)
            if outcome == "unavailable":
                # Avoid hammering an unavailable Nextcloud. Retry next day.
                return None, removed, removed_bytes
            if outcome == "deleted":
                removed += 1
                removed_bytes += size
            if outcome in ("deleted", "missing", "changed"):
                with retention_db(config) as db:
                    db.execute("DELETE FROM printed WHERE account=? AND filename=? AND file_id=? AND etag=? AND completed_at=?",
                               (account, name, file_id, etag, completed_at))
        if len(records) == RETENTION_BATCH_SIZE:
            return (records[-1][4], records[-1][0]), removed, removed_bytes
    except QueueUnavailable:
        if removed:
            log(f"Printed retention: removed {removed} file(s), {human_size(removed_bytes)} "
                "from Printed before the interruption; Nextcloud trash policy applies.")
        raise
    except (OSError, sqlite3.Error) as exc:
        _retention_write_failed = True
        log(f"Printed retention metadata unavailable ({type(exc).__name__}); cleanup paused.")
    return None, removed, removed_bytes


class PrintedRetention:
    """Run once on startup/settings change and daily, one batch per poll."""
    def __init__(self):
        self.key = None
        self.next_sweep = 0
        self.cutoff = None
        self.cursor = None

    def poll(self, config):
        days = printed_retention_days(config)
        key = (queue_identity(config), days, retention_epoch(config))
        if key != self.key:
            self.key = key
            self.next_sweep = 0
            self.cutoff = self.cursor = None
            if days:
                log(f"Printed retention enabled: {days} day(s); only tracked, unchanged files are eligible.")
        if not days or _retention_write_failed:
            return
        now = time.monotonic()
        if self.cutoff is None:
            if now < self.next_sweep:
                return
            self.next_sweep = now + RETENTION_SWEEP_SECONDS
            self.cutoff = int(time.time()) - days * RETENTION_SWEEP_SECONDS
        try:
            self.cursor, count, size = prune_printed_batch(config, self.cutoff, self.cursor)
        except QueueUnavailable:
            # End this sweep. Never resume at DELETE: a later sweep must
            # recheck configuration, file identity and If-Match from scratch.
            self.cutoff = self.cursor = None
            raise
        if count:
            log(f"Printed retention: removed {count} file(s), {human_size(size)} from Printed; Nextcloud trash policy applies.")
        if self.cursor is None:
            self.cutoff = None


def poll_seconds(config):
    try:
        seconds = int(config.get("pollSeconds", 30))
    except (TypeError, ValueError):
        seconds = 30

    return max(5, min(seconds, 3600))


def set_ready(is_ready):
    if is_ready:
        try:
            with open(READY_FILE, "w", encoding="utf-8") as f:
                f.write("ready\n")
        except OSError:
            pass
    else:
        try:
            os.remove(READY_FILE)
        except FileNotFoundError:
            pass
        except OSError:
            pass


def queue_identity(config):
    """What a prepared queue depends on; a change re-runs preparation."""
    return (
        str(config.get("nextcloudUsername", "")),
        str(config.get("nextcloudAppPassword", "")),
        os.environ.get("NEXTCLOUD_BRIDGE_ADDRESS", ""),
        os.environ.get("NEXTCLOUD_HOST_HEADER", ""),
    )


def run():
    log("Cloud Print Bridge starting.")
    set_ready(False)
    recover_interrupted_retention()

    was_configured = None
    was_bridge_available = None
    was_ready = None
    prepared_identity = None
    backoff = QueueBackoff()
    retention = PrintedRetention()

    while True:
        config = load_config()
        is_configured = configured(config)

        bridge_available = bool(
            os.environ.get(
                "NEXTCLOUD_BRIDGE_ADDRESS",
                "",
            ).strip()
        )

        host_identity_available = bool(
            os.environ.get(
                "NEXTCLOUD_HOST_HEADER",
                "",
            ).strip()
        )

        connected = (
            is_configured
            and bridge_available
            and host_identity_available
        )

        if is_configured != was_configured:
            if is_configured:
                log(
                    "Configuration loaded."
                )
            else:
                log(
                    "Cloud Print Bridge is not configured. "
                    "Use the Configure action in StartOS."
                )

            was_configured = is_configured

        if bridge_available != was_bridge_available:
            if bridge_available:
                log(
                    "Nextcloud StartOS bridge "
                    "address is available."
                )
            else:
                log(
                    "Waiting for the Nextcloud "
                    "StartOS dependency bridge."
                )

            was_bridge_available = bridge_available

        if not connected:
            if was_ready is not False:
                log("Print queue is not active.")
            was_ready = False
            prepared_identity = None
            set_ready(False)
            time.sleep(5)
            continue

        identity = queue_identity(config)
        remaining = backoff.remaining(identity)
        if remaining:
            # Re-read local configuration without making a network request.
            time.sleep(min(5, remaining))
            continue

        try:
            if prepared_identity != identity:
                try:
                    if not ensure_queue_folders(config):
                        raise QueueUnavailable("Unable to prepare the Nextcloud queue.")
                    if not cleanup_orphaned_processing_jobs(config):
                        raise QueueUnavailable("Unable to recover interrupted Processing jobs.")
                except QueueUnavailable:
                    raise
                except Exception as exc:
                    raise QueueUnavailable.from_error("Nextcloud queue preparation", exc) from None
                prepared_identity = identity

            job_href = find_supported_job(config)
            if was_ready is not True:
                log("Print queue is active.")
            was_ready = True
            set_ready(True)

            if job_href:
                log(f"Found print job: {job_display_name(job_href)}")
                try:
                    process_job(config, job_href)
                except QueueUnavailable:
                    log("Queue interrupted. Check Processing, Failed and the printer "
                        "before any manual retry. Claimed jobs are never resubmitted.")
                    raise
                except Exception as exc:
                    log(f"Unexpected worker error: {type(exc).__name__}.")

            # Local maintenance faults must not interfere with printing. A
            # Nextcloud throttle, however, applies to the whole DAV client.
            try:
                retention.poll(config)
            except QueueUnavailable:
                raise
            except Exception as exc:
                log(f"Printed retention check failed: {type(exc).__name__}.")

        except QueueUnavailable as exc:
            set_ready(False)
            was_ready = False
            # Re-list Processing before the next claim. A lost MOVE response
            # may mean it already succeeded; never replay it or the print.
            prepared_identity = None
            backoff.pause(exc, identity, poll_seconds(config))
            continue

        # A successful MKCOL or listing alone must not reset repeated failures
        # later in the same poll (e.g. rate limiting on the claim MOVE).
        if backoff.delay:
            log("Nextcloud queue recovered. Normal polling resumed.")
            backoff = QueueBackoff()
        time.sleep(poll_seconds(config))


if __name__ == "__main__":
    if len(sys.argv) > 1:
        if len(sys.argv) == 6 and sys.argv[1] == "--render-pdf":
            sys.exit(render_pdf_child(sys.argv[2:]))
        sys.exit("Invalid worker command.")
    try:
        run()
    except KeyboardInterrupt:
        set_ready(False)
        log("Cloud Print Bridge stopped.")
