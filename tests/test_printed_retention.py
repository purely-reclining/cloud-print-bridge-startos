"""Toner-free retention tests. Only temporary SQLite files and loopback HTTP."""

import contextlib
import io
import os
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import xml.etree.ElementTree as ET
from email.message import Message
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, patch

from app import worker

DAY = 86400
NOW = 2_000_000_000
ID = "00000007ocinstance123"
ETAG = '"5f8abcd"'
DATA = b"%PDF-1.4 test document"
NAME = "Report [pages=1,3].pdf"
CONFIG = {
    "nextcloudUsername": "test user",
    "nextcloudAppPassword": "test password",
    "printerUrl": "ipp://127.0.0.1:631/ipp/print",
    "printedRetentionDays": 30,
}
ENV = {"NEXTCLOUD_BRIDGE_ADDRESS": "http://127.0.0.1:12345", "NEXTCLOUD_HOST_HEADER": "localhost"}


def href(name=NAME, folder="Printed", account=CONFIG["nextcloudUsername"]):
    return "/remote.php/dav/files/" + urllib.parse.quote(account, safe="") + "/Cloud%20Print/" + folder + "/" + urllib.parse.quote(name, safe="")


def properties(path, file_id=ID, etag=ETAG, size=len(DATA), folder=False, status="200 OK"):
    root = ET.Element("{DAV:}multistatus")
    response = ET.SubElement(root, "{DAV:}response")
    ET.SubElement(response, "{DAV:}href").text = path
    propstat = ET.SubElement(response, "{DAV:}propstat")
    prop = ET.SubElement(propstat, "{DAV:}prop")
    resource = ET.SubElement(prop, "{DAV:}resourcetype")
    if folder:
        ET.SubElement(resource, "{DAV:}collection")
    ET.SubElement(prop, "{http://owncloud.org/ns}id").text = file_id
    ET.SubElement(prop, "{DAV:}getetag").text = etag
    ET.SubElement(prop, "{DAV:}getcontentlength").text = str(size)
    ET.SubElement(propstat, "{DAV:}status").text = "HTTP/1.1 " + status
    return ET.tostring(root, encoding="utf-8")


def reply(status, body=b"", **headers):
    response = Mock()
    response.status = status
    response.headers = Message()
    for key, value in headers.items():
        response.headers[key] = value
    response.read = io.BytesIO(body).read
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    return response


def error(code):
    return urllib.error.HTTPError("http://localhost/", code, "test", {}, None)


class RetentionTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.tmp = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(patch.object(worker, "RETENTION_DB", str(self.tmp / "printed.sqlite3")))
        self.stack.enter_context(patch.object(worker, "_retention_write_failed", False))
        self.stack.enter_context(patch.dict(os.environ, ENV))
        self.stack.enter_context(patch.object(worker, "log"))
        self.config = CONFIG.copy()
        self.load = self.stack.enter_context(patch.object(worker, "load_config", side_effect=lambda: self.config.copy()))

    def record(self, name=NAME, file_id=ID, etag=ETAG, age=31, config=None, size=len(DATA)):
        if config is None:
            config = self.config
        with patch.object(worker.time, "time", return_value=NOW - age * DAY):
            worker.remember_printed(config, href(name, account=config["nextcloudUsername"]),
                                    {"file_id": file_id, "etag": etag, "size": size},
                                    {"file_id": file_id})

    def rows(self):
        if not Path(worker.RETENTION_DB).exists():
            return []
        with worker.retention_db() as db:
            return db.execute("SELECT account, filename, file_id, etag, size, completed_at FROM printed ORDER BY filename").fetchall()

    def sweep(self, cursor=None):
        return worker.prune_printed_batch(self.config.copy(), NOW - 30 * DAY, cursor)

    def test_default_and_invalid_days_disable_cleanup(self):
        for value in (None, "30", True, False, -1, 0, 3651, 30.5):
            with self.subTest(value=value):
                self.assertEqual(worker.printed_retention_days({"printedRetentionDays": value}), 0)
        self.assertEqual(worker.printed_retention_days({}), 0)
        self.assertEqual(worker.printed_retention_days({"printedRetentionDays": 3650}), 3650)
        self.record()
        self.config["printedRetentionDays"] = 0
        with patch.object(worker, "dav_request") as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            dav.assert_not_called()
        self.assertEqual(len(self.rows()), 1)

    def test_tracks_while_disabled_and_persists_without_password(self):
        self.config["printedRetentionDays"] = 0
        self.record()
        self.assertEqual(self.rows(), [(self.config["nextcloudUsername"], NAME, ID, ETAG, len(DATA), NOW - 31 * DAY)])
        self.assertNotIn(self.config["nextcloudAppPassword"].encode(), Path(worker.RETENTION_DB).read_bytes())
        self.assertEqual(os.stat(worker.RETENTION_DB).st_mode & 0o777, 0o600)

    def test_missing_or_changed_move_metadata_does_not_record(self):
        for move in ({}, {"file_id": "00000008ocinstance123"}, {"file_id": ID, "etag": '"changed"'}):
            with self.subTest(move=move):
                worker.remember_printed(self.config, href(), {"file_id": ID, "etag": ETAG, "size": len(DATA)}, move)
                self.assertEqual(self.rows(), [])

    def test_invalid_source_identity_does_not_record(self):
        for etag in (None, "*", 'W/"weak"', '"x", "y"', '"a,b"', '"a\\b"', '"a\nx"'):
            worker.remember_printed(self.config, href(), {"file_id": ID, "etag": etag, "size": len(DATA)}, {"file_id": ID})
            self.assertEqual(self.rows(), [])
        self.record(file_id="7")
        self.assertEqual(self.rows(), [])

    def test_failed_or_unconfirmed_jobs_not_recorded(self):
        for result in ("failure", "ambiguous"):
            with self.subTest(result=result), patch.object(worker, "claim_job", return_value=href(folder="Processing")), patch.object(worker, "download_source", return_value=DATA), patch.object(worker, "pdf_extract_selected_pages", return_value=DATA), patch.object(worker, "pdf_to_pwg_raster", return_value=128), patch.object(worker, "submit_pwg_job", return_value=result), patch.object(worker, "move_dav_file", return_value=201), patch.object(worker, "remember_printed") as remember:
                worker.process_job(self.config, href(folder="Inbox"))
                remember.assert_not_called()
        self.assertEqual(self.rows(), [])

    def test_actual_process_records_successful_archive_and_duplicate(self):
        # The first final MOVE collides; only the timestamped successful
        # destination can be tracked. The original file remains eligible.
        original_id = "00000008ocinstance123"
        self.record(file_id=original_id)
        moves = [reply(201, **{"OC-FileId": ID}), reply(200, DATA, ETag=ETAG, **{"Content-Length": str(len(DATA))}), error(412), reply(201, **{"OC-FileId": ID})]
        with patch.object(worker, "dav_request", side_effect=moves) as dav, patch.object(worker, "pdf_extract_selected_pages", return_value=DATA), patch.object(worker, "pdf_to_pwg_raster", return_value=128), patch.object(worker, "submit_pwg_job", return_value="success"), patch.object(worker.time, "time", return_value=NOW), patch.object(worker.time, "strftime", return_value="2033-05-18 123456"):
            worker.process_job(self.config, href(folder="Inbox"))
        rows = self.rows()
        self.assertEqual(len(rows), 2)
        self.assertIn((self.config["nextcloudUsername"], NAME, original_id, ETAG, len(DATA), NOW - 31 * DAY), rows)
        self.assertIn((self.config["nextcloudUsername"], "Report [pages=1,3] (2033-05-18 123456).pdf", ID, ETAG, len(DATA), NOW), rows)
        for call in dav.call_args_list:
            if call.args[1] == "MOVE":
                self.assertEqual(call.kwargs["headers"]["Overwrite"], "F")

    def test_reprinting_invalidates_original_record_and_resets_age(self):
        self.record()
        worker.invalidate_claimed_record(self.config, ID)
        self.assertEqual(self.rows(), [])
        self.record(age=0)
        with patch.object(worker, "dav_request") as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            dav.assert_not_called()

    def test_missing_metadata_on_successful_archive_retires_stale_name(self):
        self.record()
        worker.remember_printed(self.config, href(), {}, {})
        self.assertEqual(self.rows(), [])

    def test_only_old_matching_record_deleted_not_new_or_other_account(self):
        self.record()
        self.record("new.pdf", "00000009ocinstance123", age=29)
        self.record("other.pdf", "00000010ocinstance123", config={**self.config, "nextcloudUsername": "other"})
        with patch.object(worker, "dav_request", side_effect=[reply(207, properties(href())), reply(204)]) as dav:
            self.assertEqual(self.sweep(), (None, 1, len(DATA)))
        self.assertEqual([x.args[1] for x in dav.call_args_list], ["PROPFIND", "DELETE"])
        self.assertEqual(dav.call_args_list[0].kwargs["headers"]["Depth"], "0")
        self.assertEqual(dav.call_args_list[1].kwargs["headers"], {"If-Match": ETAG})
        self.assertTrue(dav.call_args_list[1].args[2].endswith(href()))
        self.assertEqual({row[1] for row in self.rows()}, {"new.pdf", "other.pdf"})

    def test_cutoff_inclusive(self):
        self.record(age=30)
        with patch.object(worker, "dav_request", side_effect=[reply(207, properties(href())), reply(204)]):
            self.assertEqual(self.sweep(), (None, 1, len(DATA)))

    def test_changed_etag_id_or_size_protects_file(self):
        for values in ({"etag": '"new"'}, {"file_id": "00000007ocotherinstance"}, {"size": len(DATA) + 1}):
            with self.subTest(values=values):
                self.record()
                with patch.object(worker, "dav_request", return_value=reply(207, properties(href(), **values))) as dav:
                    self.assertEqual(self.sweep(), (None, 0, 0))
                    self.assertEqual(dav.call_count, 1)
                self.assertEqual(self.rows(), [])

    def test_missing_file_or_renamed_file_never_follows_it(self):
        self.record()
        with patch.object(worker, "dav_request", side_effect=error(404)) as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            self.assertEqual(dav.call_count, 1)
        self.assertEqual(self.rows(), [])

    def test_folder_bad_path_or_failed_propstat_never_deleted(self):
        for body in (properties(href(), folder=True), properties(href(folder="Failed")), properties(href(account="other")), properties(href(), status="404 Not Found"), b"not XML"):
            with self.subTest(body=body):
                self.record()
                with patch.object(worker, "dav_request", return_value=reply(207, body)) as dav:
                    self.assertEqual(self.sweep(), (None, 0, 0))
                    self.assertEqual(dav.call_count, 1)
                self.assertEqual(len(self.rows()), 1)

    def test_path_escape_rejected(self):
        for path in (href(folder="Failed"), href(folder="Processing"), href(folder="Inbox"), href(folder="Printed/subfolder"), href("../report.pdf"), href("a\\b.pdf"), href() + "?x=1"):
            self.assertIsNone(worker.printed_filename(self.config, path))
            worker.remember_printed(self.config, path, {"file_id": ID, "etag": ETAG, "size": len(DATA)}, {"file_id": ID})
        self.assertEqual(self.rows(), [])
        with patch.object(worker, "dav_request") as dav:
            self.assertEqual(worker.delete_retained_file(self.config, "../report.pdf", ETAG), "protected")
            self.assertEqual(worker.delete_retained_file(self.config, NAME, "*"), "protected")
            dav.assert_not_called()

    def test_etag_change_between_check_and_delete_412(self):
        self.record()
        with patch.object(worker, "dav_request", side_effect=[reply(207, properties(href())), error(412)]) as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            self.assertEqual(dav.call_count, 2)
            self.assertEqual(dav.call_args.kwargs["headers"], {"If-Match": ETAG})
        self.assertEqual(self.rows(), [])

    def test_lost_delete_response_rechecked_not_retried(self):
        self.record()
        with patch.object(worker, "dav_request", side_effect=[reply(207, properties(href())), TimeoutError()]) as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            self.assertEqual(dav.call_count, 2)
        self.assertEqual(len(self.rows()), 1)
        with patch.object(worker, "dav_request", side_effect=error(404)) as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            self.assertEqual(dav.call_count, 1)
        self.assertEqual(self.rows(), [])

    def test_rate_limit_stops_sweep_and_preserves_record(self):
        self.record()
        before = self.rows()
        with patch.object(worker, "dav_request", side_effect=error(429)) as dav:
            # Signal the entire poll loop, not just this individual sweep.
            with self.assertRaises(worker.QueueUnavailable) as failure:
                self.sweep()
            self.assertEqual(failure.exception.code, 429)
            self.assertEqual(dav.call_count, 1)
            self.assertEqual(dav.call_args.args[1], "PROPFIND")
        self.assertEqual(self.rows(), before)

    def test_disable_while_verifying_prevents_delete(self):
        self.record()
        def request(*args, **kwargs):
            self.config["printedRetentionDays"] = 0
            return reply(207, properties(href()))
        with patch.object(worker, "dav_request", side_effect=request) as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            self.assertEqual(dav.call_count, 1)
        self.assertEqual(len(self.rows()), 1)

    def test_switch_account_while_verifying_prevents_delete(self):
        self.record()
        def request(*args, **kwargs):
            self.config["nextcloudUsername"] = "other"
            return reply(207, properties(href()))
        with patch.object(worker, "dav_request", side_effect=request) as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            self.assertEqual(dav.call_count, 1)
        self.assertEqual(len(self.rows()), 1)

    def test_persistent_store_failure_never_authorizes_delete(self):
        self.record()
        Path(worker.RETENTION_DB).write_bytes(b"not a SQLite database")
        with patch.object(worker, "dav_request") as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            dav.assert_not_called()
        self.assertTrue(worker._retention_write_failed)

    def test_missing_directory_does_not_stop_successful_print_finalization(self):
        with patch.object(worker, "RETENTION_DB", str(self.tmp / "missing" / "db.sqlite3")), patch.object(worker, "dav_request", return_value=reply(201, **{"OC-FileId": ID})):
            self.assertTrue(worker.finalize_job(self.config, href(folder="Processing"), worker.PRINTED_FOLDER, {"file_id": ID, "etag": ETAG, "size": len(DATA)}))
        self.assertTrue(worker._retention_write_failed)

    def test_batches_do_not_starve_later_files_when_one_is_locked(self):
        self.record("a.pdf")
        self.record("b.pdf", "00000008ocinstance123")
        with patch.object(worker, "RETENTION_BATCH_SIZE", 1), patch.object(worker, "dav_request", side_effect=[error(423), reply(207, properties(href("b.pdf"), file_id="00000008ocinstance123")), reply(204)]) as dav:
            cursor, count, _ = self.sweep()
            self.assertEqual(count, 0)
            cursor, count, _ = self.sweep(cursor)
            self.assertEqual(count, 1)
            self.assertEqual(self.sweep(cursor), (None, 0, 0))
            self.assertEqual(dav.call_count, 3)
        self.assertEqual([r[1] for r in self.rows()], ["a.pdf"])

    def test_guard_removed_after_normal_archive(self):
        self.record()
        with patch.object(worker, "_process_job") as process:
            worker.process_job(self.config, href(folder="Inbox"))
        process.assert_called_once()
        self.assertFalse(Path(worker.retention_guard_path()).exists())
        self.assertEqual(len(self.rows()), 1)

    def test_interrupted_archive_survives_restart_and_retires_stale_records(self):
        self.record()
        with patch.object(worker, "_process_job", side_effect=RuntimeError("interrupted")):
            with self.assertRaises(RuntimeError):
                worker.process_job(self.config, href(folder="Inbox"))
        self.assertTrue(Path(worker.retention_guard_path()).is_file())
        with patch.object(worker, "dav_request") as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            worker.recover_interrupted_retention()
            self.assertEqual(self.rows(), [])
            self.assertFalse(Path(worker.retention_guard_path()).exists())
            self.assertEqual(self.sweep(), (None, 0, 0))
            dav.assert_not_called()

    def test_archive_ledger_failure_leaves_guard_across_restart(self):
        self.record()
        def failed_write(*args):
            worker._retention_write_failed = True
        with patch.object(worker, "_process_job", side_effect=failed_write):
            worker.process_job(self.config, href(folder="Inbox"))
        self.assertTrue(Path(worker.retention_guard_path()).is_file())
        worker._retention_write_failed = False  # simulate a new worker
        with patch.object(worker, "dav_request") as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            worker.recover_interrupted_retention()
            self.assertEqual(self.rows(), [])
            self.assertFalse(Path(worker.retention_guard_path()).exists())
            dav.assert_not_called()

    def test_existing_ledger_without_writable_guard_leaves_job_in_inbox(self):
        self.record()
        with patch.object(worker.os, "open", side_effect=PermissionError("read-only storage")), patch.object(worker, "_process_job") as process:
            worker.process_job(self.config, href(folder="Inbox"))
        process.assert_not_called()
        self.assertTrue(worker._retention_write_failed)
        self.assertEqual(len(self.rows()), 1)

    def test_unavailable_directory_without_prior_records_does_not_block_printing(self):
        with patch.object(worker, "RETENTION_DB", str(self.tmp / "missing" / "db.sqlite3")), patch.object(worker, "_process_job") as process:
            worker.process_job(self.config, href(folder="Inbox"))
        process.assert_called_once()

    def test_unreadable_guard_recovery_pauses_cleanup(self):
        self.record()
        Path(worker.retention_guard_path()).touch()
        Path(worker.RETENTION_DB).write_bytes(b"not a SQLite database")
        worker.recover_interrupted_retention()
        self.assertTrue(worker._retention_write_failed)
        self.assertTrue(Path(worker.retention_guard_path()).exists())
        with patch.object(worker, "dav_request") as dav:
            self.assertEqual(self.sweep(), (None, 0, 0))
            dav.assert_not_called()

    def test_schedule_start_daily_and_config_change(self):
        retention = worker.PrintedRetention()
        with patch.object(worker, "prune_printed_batch", return_value=(None, 0, 0)) as prune, patch.object(worker.time, "time", return_value=NOW), patch.object(worker.time, "monotonic", side_effect=[100, 101, 100 + DAY, 101 + DAY]):
            retention.poll(self.config)
            self.assertEqual(prune.call_count, 1)
            self.assertEqual(prune.call_args.args[1], NOW - 30 * DAY)
            retention.poll(self.config)
            self.assertEqual(prune.call_count, 1)
            retention.poll(self.config)
            self.assertEqual(prune.call_count, 2)
            self.config["printedRetentionDays"] = 7
            retention.poll(self.config)
            self.assertEqual(prune.call_count, 3)
            self.assertEqual(prune.call_args.args[1], NOW - 7 * DAY)

    def test_real_loopback_webdav_conditional_delete(self):
        self.record()
        requests = []
        target = href()
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_PROPFIND(self):
                requests.append((self.command, self.path, self.headers.get("Depth")))
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                data = properties(target)
                self.send_response(207)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            def do_DELETE(self):
                requests.append((self.command, self.path, self.headers.get("If-Match")))
                self.send_response(204 if self.path == target and self.headers.get("If-Match") == ETAG else 412)
                self.end_headers()
        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
            thread.start()
            try:
                with patch.dict(os.environ, {"NEXTCLOUD_BRIDGE_ADDRESS": f"http://127.0.0.1:{server.server_port}", "NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"}):
                    self.assertEqual(self.sweep(), (None, 1, len(DATA)))
            finally:
                server.shutdown()
                thread.join()
        self.assertEqual(requests, [("PROPFIND", target, "0"), ("DELETE", target, ETAG)])
        self.assertEqual(self.rows(), [])


if __name__ == "__main__":
    unittest.main()
