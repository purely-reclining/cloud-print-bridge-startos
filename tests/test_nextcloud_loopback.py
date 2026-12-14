"""Exercise the actual poll loop, urllib and SQLite without external traffic."""

import contextlib
import os
import tempfile
import threading
import unittest
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch

from app import worker
import test_printed_retention as rt


class Recovered(BaseException):
    """Stop the daemon after a successful post-throttle poll."""


class Clock:
    """Advance the worker's clock only, not the HTTP server's or SQLite's."""

    def __init__(self):
        self.elapsed = 0
        self.sleeps = 0

    def time(self):
        return rt.NOW + self.elapsed

    def monotonic(self):
        return 1000 + self.elapsed

    def sleep(self, seconds):
        self.sleeps += 1
        self.before_sleep()
        self.elapsed += seconds


class NextcloudLoopbackTests(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        tmp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.ready = tmp / "ready"
        self.clock = Clock()
        self.config = dict(rt.CONFIG, pollSeconds=5)
        stack.enter_context(patch.multiple(
            worker, READY_FILE=str(self.ready), RETENTION_DB=str(tmp / "printed.sqlite3"),
            time=self.clock, _retention_write_failed=False,
        ))
        stack.enter_context(patch.dict(os.environ, rt.ENV))
        stack.enter_context(patch.object(worker, "log"))
        # Bound the test even if a regression makes the daemon spin without sleeping.
        stack.enter_context(patch.object(worker, "load_config", side_effect=(
            self.config.copy() for _ in range(500)
        )))

    def exercise(self, throttle_method, status=429, retry_after="120"):
        clock, requests = self.clock, []
        throttled_at = None
        inbox = rt.href("", "Inbox")
        processing = rt.href("", "Processing")

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def respond(self):
                nonlocal throttled_at
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                requests.append((clock.elapsed, self.command, self.path, self.headers.get("If-Match")))
                data = b""
                if self.command == throttle_method and throttled_at is None:
                    throttled_at = len(requests) - 1
                    self.send_response(status)
                    self.send_header("Retry-After", retry_after)
                elif self.command == "MKCOL":
                    self.send_response(405)  # Existing folders are normal.
                elif self.command == "PROPFIND" and self.path in (processing, inbox, rt.href()):
                    data = rt.properties(self.path, folder=self.path != rt.href())
                    self.send_response(207)
                else:
                    self.send_response(400)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                if data:
                    self.wfile.write(data)

            do_MKCOL = do_PROPFIND = do_DELETE = do_MOVE = do_GET = respond

        def before_sleep():
            if throttled_at is not None:
                if len(requests) == throttled_at + 1:
                    self.assertFalse(self.ready.exists(), "queue still ready while throttled")
                elif self.ready.exists() and requests[-1][1:3] == ("PROPFIND", inbox):
                    raise Recovered
            self.assertLess(clock.sleeps, 500, "queue did not recover")

        clock.before_sleep = before_sleep

        with HTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever,
                                      kwargs={"poll_interval": 0.01}, daemon=True)
            thread.start()
            env = dict(rt.ENV, NEXTCLOUD_BRIDGE_ADDRESS=f"http://127.0.0.1:{server.server_port}")
            try:
                with patch.dict(os.environ, env), self.assertRaises(Recovered):
                    worker.run()
            finally:
                server.shutdown()
                thread.join()

        self.assertIsNotNone(throttled_at)
        self.assertGreaterEqual(requests[throttled_at + 1][0] - requests[throttled_at][0], 120)
        self.assertFalse(any(method in ("GET", "MOVE") for _, method, *_ in requests))
        return requests

    def test_folder_throttle_pauses_all_dav_until_retry_after_and_recovers(self):
        requests = self.exercise("MKCOL")
        root = rt.href("", "Inbox").removesuffix("Inbox/")
        self.assertEqual([(method, path) for _, method, path, _ in requests], [
            ("MKCOL", root), ("MKCOL", root),
            *(("MKCOL", root + folder + "/") for folder in worker.QUEUE_FOLDERS),
            ("PROPFIND", rt.href("", "Processing")), ("PROPFIND", rt.href("", "Inbox")),
        ])

    def test_service_unavailable_honors_http_date_on_processing_listing(self):
        requests = self.exercise("PROPFIND", 503, formatdate(rt.NOW + 181, usegmt=True))
        checks = [when for when, method, path, _ in requests
                  if method == "PROPFIND" and path == rt.href("", "Processing")]
        self.assertEqual(checks, [0, 181])
        self.assertEqual({when for when, *_ in requests}, {0, 181})

    def test_throttled_conditional_delete_keeps_ledger_and_pauses_inbox(self):
        self.clock.elapsed = -31 * rt.DAY
        worker.remember_printed(self.config, rt.href(),
                                {"file_id": rt.ID, "etag": rt.ETAG, "size": len(rt.DATA)},
                                {"file_id": rt.ID})
        self.clock.elapsed = 0
        requests = self.exercise("DELETE")
        self.assertEqual([(method, path, tag) for _, method, path, tag in requests
                          if method == "DELETE" or path == rt.href()], [
            ("PROPFIND", rt.href(), None), ("DELETE", rt.href(), rt.ETAG),
        ])
        with worker.retention_db() as db:
            self.assertEqual(db.execute("SELECT filename, etag FROM printed").fetchall(),
                             [(rt.NAME, rt.ETAG)])
