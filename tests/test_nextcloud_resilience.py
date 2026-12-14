"""Simulated WebDAV faults. No external traffic, printing or real queue data."""

import contextlib
import os
import tempfile
import unittest
from email.utils import formatdate
from pathlib import Path
from unittest.mock import patch

from app import worker
import test_printed_retention as rt
from test_nextcloud_loopback import Clock


def failure(code, retry_after=None):
    exc = rt.error(code)
    if retry_after is not None:
        exc.headers["Retry-After"] = retry_after
    return exc


class BackoffTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.enterContext(patch.object(worker, "time", self.clock))
        self.log = self.enterContext(patch.object(worker, "log"))
        self.backoff = worker.QueueBackoff()

    def schedule(self, code, interval=5, hint=None, identity="A"):
        issue = worker.QueueUnavailable.from_error("test", failure(code, hint))
        self.backoff.pause(issue, identity, interval)
        return self.backoff.remaining(identity)

    def test_numeric_and_http_date(self):
        self.assertEqual(worker.retry_after_seconds(" 00120 "), 120)
        self.clock.elapsed = 0.75
        self.assertEqual(worker.retry_after_seconds(formatdate(rt.NOW + 121, usegmt=True)), 121)
        self.assertEqual(worker.retry_after_seconds(formatdate(rt.NOW - 1, usegmt=True)), 0)

    def test_invalid_headers_and_bounded_delay(self):
        for header in (None, "", "-5", "1.5", "+5", "invalid date", "30, 60", "99 days", "☃"):
            with self.subTest(header=header):
                self.assertEqual(worker.retry_after_seconds(header), 0)
        self.assertEqual(worker.retry_after_seconds("9" * 8000), worker.MAX_RETRY_AFTER)
        self.assertEqual(worker.retry_after_seconds(formatdate(rt.NOW + 10 * rt.DAY, usegmt=True)),
                         worker.MAX_RETRY_AFTER)

    def test_repeated_throttles_are_capped_not_a_five_second_loop(self):
        self.assertEqual([self.schedule(429) for _ in range(8)],
                         [60, 120, 240, 480, 960, 1800, 1800, 1800])

    def test_server_wait_and_poll_interval_are_floors(self):
        self.assertEqual(self.schedule(429, interval=600, hint="1"), 600)
        self.assertEqual(self.schedule(503, hint="3600"), 3600)
        self.assertEqual(self.schedule(429, hint="not seconds"), 240)

    def test_auth_correction_does_not_override_server_wait(self):
        self.assertEqual(self.schedule(401), 300)
        self.assertEqual(self.backoff.remaining("B"), 0)
        self.assertEqual(self.schedule(401, hint="900"), 900)
        self.assertEqual(self.backoff.remaining("B"), 900)
        self.assertEqual(self.schedule(429), 1200)
        self.assertEqual(self.backoff.remaining("C"), 1200)

    def test_permission_error_does_not_blame_password(self):
        self.assertEqual(self.schedule(403), 300)
        self.assertIn("permission", str(self.log.call_args).lower())
        self.assertNotIn("password", str(self.log.call_args).lower())

    def test_network_backoff_and_monotonic_deadline(self):
        issue = worker.QueueUnavailable.from_error("Inbox", TimeoutError("private URL"))
        for delay in (15, 30, 60, 120, 240, 300, 300):
            self.backoff.pause(issue, "A", 5)
            self.assertEqual(self.backoff.remaining("A"), delay)
            self.clock.elapsed += delay
        self.assertEqual(self.backoff.remaining("A"), 0)
        self.assertNotIn("private URL", str(self.log.call_args_list))

    def test_no_sensitive_error_details_in_auth_diagnostic(self):
        exc = failure(401, "bad header secret")
        exc.msg = "private response"
        exc.url = "https://example.invalid/private-path"
        exc.headers["Authorization"] = "Basic secret"
        self.backoff.pause(worker.QueueUnavailable.from_error("MKCOL", exc), "private user", 5)
        message = self.log.call_args.args[0]
        self.assertIn("HTTP 401", message)
        self.assertIn("app password", message)
        self.assertNotIn("private", message)
        self.assertNotIn("secret", message)


class StopPoll(BaseException):
    pass


class PollTests(unittest.TestCase):
    def setUp(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.config = dict(rt.CONFIG, pollSeconds=5, printedRetentionDays=0)
        self.clock = Clock()
        self.clock.before_sleep = lambda: None
        self.ready = tmp / "ready"
        self.enterContext(patch.dict(os.environ, rt.ENV))
        self.enterContext(patch.multiple(worker, time=self.clock,
                                         RETENTION_DB=str(tmp / "printed.sqlite3"),
                                         READY_FILE=str(self.ready), _retention_write_failed=False))
        self.enterContext(patch.object(worker, "load_config", side_effect=self.read_config))
        self.log = self.enterContext(patch.object(worker, "log"))
        self.submit = self.enterContext(patch.object(worker, "submit_pwg_job", return_value="success"))
        self.dav = self.enterContext(patch.object(worker, "dav_request"))
        self.config_checks = 0

    def read_config(self):
        self.config_checks += 1
        if self.config_checks > 200:
            raise RuntimeError("poll loop did not stop")
        return self.config.copy()

    def record(self):
        worker.remember_printed(self.config, rt.href(),
                                {"file_id": rt.ID, "etag": rt.ETAG, "size": len(rt.DATA)},
                                {"file_id": rt.ID})

    def rows(self):
        with worker.retention_db() as db:
            return db.execute("SELECT filename FROM printed").fetchall()

    def test_changed_credentials_unblock_401_but_not_429(self):
        events = []
        def request(config, method, *_args, **_kwargs):
            events.append((method, self.clock.elapsed))
            if len(events) == 1:
                self.config["nextcloudAppPassword"] = "corrected"
                raise failure(401)
            if len(events) == 2:
                self.config["nextcloudAppPassword"] = "another correction"
                raise failure(429, "750")
            raise StopPoll
        self.dav.side_effect = request
        with self.assertRaises(StopPoll):
            worker.run()
        self.assertEqual(events, [("MKCOL", 0), ("MKCOL", 0), ("MKCOL", 750)])
        self.assertFalse(self.ready.exists())

    def test_inbox_outage_rechecks_queue_and_resets_after_success(self):
        # A successful MKCOL/Processing prefix is not a successful Inbox check.
        events = []
        outcomes = iter([failure(429), failure(429), None, failure(429), StopPoll()])
        def listing(config):
            events.append(self.clock.elapsed)
            result = next(outcomes)
            if isinstance(result, StopPoll):
                raise result
            if result:
                self.dav.side_effect = result
                return worker.list_queue_files(config, worker.INBOX_FOLDER)
            return None
        with patch.object(worker, "ensure_queue_folders", return_value=True), \
             patch.object(worker, "cleanup_orphaned_processing_jobs", return_value=True), \
             patch.object(worker, "find_supported_job", side_effect=listing), self.assertRaises(StopPoll):
            worker.run()
        self.assertEqual(events, [0, 60, 180, 185, 245])
        self.assertEqual(str(self.log.call_args_list).count("Normal polling resumed"), 1)

    def test_processing_throttle_stops_before_second_orphan_or_inbox(self):
        self.dav.side_effect = failure(429)
        with patch.object(worker, "ensure_queue_folders", return_value=True), \
             patch.object(worker, "find_processing_jobs", return_value=[
                 rt.href("one.pdf", "Processing"), rt.href("two.pdf", "Processing")]), \
             patch.object(worker, "find_supported_job") as inbox, \
             patch.object(self.clock, "sleep", side_effect=StopPoll), self.assertRaises(StopPoll):
            worker.run()
        inbox.assert_not_called()
        self.assertEqual(self.dav.call_count, 1)
        self.assertFalse(self.ready.exists())
        self.submit.assert_not_called()

    def test_confirmed_throttled_claim_does_not_retire_history(self):
        self.record()
        self.dav.side_effect = failure(429)
        with self.assertRaises(worker.QueueUnavailable):
            worker.process_job(self.config, rt.href(folder="Inbox"))
        self.assertEqual(self.dav.call_count, 1)
        self.assertEqual(self.rows(), [(rt.NAME,)])
        self.assertFalse(Path(worker.retention_guard_path()).exists())
        self.submit.assert_not_called()

    def test_ambiguous_claim_retires_stale_history(self):
        for problem in (failure(503), failure(408), TimeoutError()):
            with self.subTest(problem=type(problem)):
                self.record()
                self.dav.side_effect = problem
                with self.assertRaises(worker.QueueUnavailable):
                    worker.process_job(self.config, rt.href(folder="Inbox"))
                self.assertEqual(self.rows(), [])
                self.assertFalse(Path(worker.retention_guard_path()).exists())
        self.submit.assert_not_called()

    def test_download_limit_never_follows_with_failed_move_or_print(self):
        self.record()
        self.dav.side_effect = [rt.reply(201, **{"OC-FileId": rt.ID}), failure(429, "180")]
        with self.assertRaises(worker.QueueUnavailable) as paused:
            worker.process_job(self.config, rt.href(folder="Inbox"))
        self.assertEqual(paused.exception.retry_after, 180)
        self.assertEqual([c.args[1] for c in self.dav.call_args_list], ["MOVE", "GET"])
        self.assertEqual(self.rows(), [])
        self.assertFalse(Path(worker.retention_guard_path()).exists())
        self.submit.assert_not_called()

    def test_blocked_archive_after_print_recovers_as_orphan_without_reprinting(self):
        events = []
        results = iter([rt.reply(201, **{"OC-FileId": rt.ID}), rt.reply(200, rt.DATA, ETag=rt.ETAG),
                        failure(429, "90"), rt.reply(201)])
        def request(config, method, url, headers=None, **_):
            events.append((self.clock.elapsed, method, (headers or {}).get("Destination", "")))
            result = next(results)
            if isinstance(result, Exception):
                raise result
            return result
        self.dav.side_effect = request
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.object(worker, "ensure_queue_folders", return_value=True))
            stack.enter_context(patch.object(worker, "find_processing_jobs",
                                 side_effect=[[], [rt.href("one.pdf", "Processing")]]))
            stack.enter_context(patch.object(worker, "find_supported_job",
                                 side_effect=[rt.href("one.pdf", "Inbox"), None]))
            stack.enter_context(patch.object(worker, "pdf_to_pwg_raster", return_value=123))
            check = stack.enter_context(patch.object(worker.PrintedRetention, "poll", side_effect=StopPoll))
            with self.assertRaises(StopPoll):
                worker.run()
        self.assertEqual([(t, m) for t, m, _ in events], [(0, "MOVE"), (0, "GET"), (0, "MOVE"), (90, "MOVE")])
        self.assertIn("/Printed/", events[2][2])
        self.assertIn("/Failed/", events[3][2])
        self.assertTrue(self.ready.exists())
        self.submit.assert_called_once()
        check.assert_called_once()
        self.assertEqual(self.rows(), [])

    def test_retention_403_is_file_specific(self):
        self.dav.side_effect = failure(403)
        self.assertEqual(worker.current_retention_identity(self.config, rt.NAME), ("protected", None))
        self.assertEqual(worker.delete_retained_file(self.config, rt.NAME, rt.ETAG), "protected")

    def test_throttled_delete_revalidates_edited_file_on_next_sweep(self):
        self.config["printedRetentionDays"] = 1
        self.clock.elapsed = -2 * rt.DAY
        self.record()
        self.clock.elapsed = 0
        retention = worker.PrintedRetention()
        self.dav.side_effect = [
            rt.reply(207, rt.properties(rt.href())),
            failure(429, "120"),
            rt.reply(207, rt.properties(rt.href(), etag='"edited"')),
        ]
        with self.assertRaises(worker.QueueUnavailable):
            retention.poll(self.config)
        self.assertEqual(self.rows(), [(rt.NAME,)])
        self.clock.elapsed = 120
        retention.poll(self.config)
        self.assertEqual(self.dav.call_count, 2)
        self.clock.elapsed = rt.DAY
        retention.poll(self.config)
        self.assertEqual([c.args[1] for c in self.dav.call_args_list],
                         ["PROPFIND", "DELETE", "PROPFIND"])
        self.assertEqual(self.rows(), [])  # Retire the obsolete record, not the edited file.
