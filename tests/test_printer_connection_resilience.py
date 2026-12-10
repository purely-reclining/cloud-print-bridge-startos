"""Toner-free tests for Create-Job connection retries and IPP copy safety."""

import contextlib
import errno
import http.client
import io
import os
import socket
import ssl
import struct
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, call, patch

from app import worker


URI = "ipp://127.0.0.1:631/ipp/print"
CONFIG = {"printerUrl": URI, "copies": 1}
RASTER = b"RaS2" + b"\x00" * 124


def ipp_response(operation_body=None, status=0, job_id=42, state=None):
    request_id = operation_body[4:8] if operation_body else b"\x00\x00\x00\x01"
    body = bytearray(b"\x01\x01" + struct.pack("!H", status) + request_id + b"\x02")
    if job_id is not None:
        body.extend(worker.ipp_integer_attribute("job-id", job_id))
    if state is not None:
        body.extend(worker.ipp_integer_attribute("job-state", state))
    body.extend(b"\x03")
    return bytes(body)


def mock_connection(*, connect_error=None, request_error=None,
                    response_error=None, http_status=200, response_body=None):
    conn = Mock()
    conn.connect.side_effect = connect_error
    conn.request.side_effect = request_error
    conn.getresponse.side_effect = response_error
    response = Mock(status=http_status)
    response.read.side_effect = lambda *args: (
        ipp_response(conn.request.call_args.kwargs["body"]) if response_body is None else response_body
    )
    conn.getresponse.return_value.__enter__ = Mock(return_value=response)
    conn.getresponse.return_value.__exit__ = Mock(return_value=False)
    return conn


class QuietTestCase(unittest.TestCase):
    def setUp(self):
        log = contextlib.redirect_stdout(io.StringIO())
        log.__enter__()
        self.addCleanup(log.__exit__, None, None, None)
        worker._printer_uri_cache.clear()
        self.addCleanup(worker._printer_uri_cache.clear)


class ConnectionRetryTests(QuietTestCase):
    def submit(self, connections, *, config=CONFIG, send_result="success"):
        with (
            patch.object(worker.http.client, "HTTPConnection", side_effect=connections) as factory,
            patch.object(worker.time, "sleep") as sleep,
            patch.object(worker, "send_pwg_document", return_value=send_result) as send,
        ):
            status = worker.submit_pwg_job(config, "/unused/raster.pwg", len(RASTER))
        return status, factory, sleep, send

    def test_normal_success_no_delay(self):
        conn = mock_connection()
        status, factory, sleep, send = self.submit([conn])
        self.assertEqual(status, "success")
        factory.assert_called_once_with("127.0.0.1", 631, timeout=30)
        conn.connect.assert_called_once_with()
        conn.request.assert_called_once()
        self.assertEqual(conn.request.call_args.args, ("POST", "/ipp/print"))
        self.assertEqual(conn.request.call_args.kwargs["body"][2:4], b"\x00\x05")
        conn.close.assert_called_once_with()
        send.assert_called_once_with(URI, 42, "/unused/raster.pwg", len(RASTER))
        sleep.assert_not_called()

    def test_timeout_then_success(self):
        first = mock_connection(connect_error=TimeoutError("connect timeout"))
        second = mock_connection()
        status, factory, sleep, send = self.submit([first, second])
        self.assertEqual(status, "success")
        self.assertEqual(factory.call_count, 2)
        first.request.assert_not_called()
        first.close.assert_called_once_with()
        second.request.assert_called_once()
        send.assert_called_once()
        sleep.assert_called_once_with(5)

    def test_refused_then_timeout_then_success(self):
        first = mock_connection(connect_error=ConnectionRefusedError(errno.ECONNREFUSED, "refused"))
        second = mock_connection(connect_error=TimeoutError("timeout"))
        third = mock_connection()
        status, factory, sleep, send = self.submit([first, second, third])
        self.assertEqual(status, "success")
        self.assertEqual(factory.call_count, 3)
        first.request.assert_not_called()
        second.request.assert_not_called()
        third.request.assert_called_once()
        self.assertEqual(sleep.call_args_list, [call(5), call(10)])
        send.assert_called_once()

    def test_persistent_unreachable_no_request_or_document(self):
        connections = [mock_connection(connect_error=TimeoutError()) for _ in range(3)]
        status, factory, sleep, send = self.submit(connections)
        self.assertEqual(status, "failure")
        self.assertEqual(factory.call_count, 3)
        self.assertEqual(sleep.call_args_list, [call(5), call(10)])
        for conn in connections:
            conn.request.assert_not_called()
            conn.close.assert_called_once_with()
        send.assert_not_called()

    def test_permanent_dns_and_permission_errors_not_retried(self):
        for error in (socket.gaierror(socket.EAI_NONAME, "unknown name"),
                      PermissionError(errno.EACCES, "denied")):
            with self.subTest(error=type(error).__name__):
                conn = mock_connection(connect_error=error)
                status, factory, sleep, send = self.submit([conn])
                self.assertEqual(status, "failure")
                factory.assert_called_once()
                conn.request.assert_not_called()
                sleep.assert_not_called()
                send.assert_not_called()

    def test_temporary_dns_error_retried(self):
        first = mock_connection(connect_error=socket.gaierror(socket.EAI_AGAIN, "temporary DNS failure"))
        second = mock_connection()
        status, factory, sleep, send = self.submit([first, second])
        self.assertEqual(status, "success")
        first.request.assert_not_called()
        self.assertEqual(factory.call_count, 2)
        sleep.assert_called_once_with(5)
        send.assert_called_once()

    def test_tls_certificate_error_not_retried(self):
        conn = mock_connection(connect_error=ssl.SSLCertVerificationError(1, "certificate failure"))
        with (
            patch.object(worker.http.client, "HTTPSConnection", return_value=conn) as factory,
            patch.object(worker.time, "sleep") as sleep,
            patch.object(worker, "send_pwg_document") as send,
        ):
            status = worker.submit_pwg_job({"printerUrl": "ipps://localhost:631/ipp/print"}, "unused", 128)
        self.assertEqual(status, "failure")
        factory.assert_called_once_with("localhost", 631, timeout=30)
        conn.request.assert_not_called()
        sleep.assert_not_called()
        send.assert_not_called()

    def test_post_connect_failures_not_retried(self):
        for kwargs in ({"request_error": BrokenPipeError()},
                       {"response_error": TimeoutError()},
                       {"response_error": http.client.RemoteDisconnected()},
                       {"http_status": 503},
                       {"response_body": b"bad"},
                       {"response_body": ipp_response(status=0x0400)},
                       {"response_body": ipp_response(job_id=None)}):
            with self.subTest(kwargs=kwargs):
                conn = mock_connection(**kwargs)
                status, factory, sleep, send = self.submit([conn])
                self.assertEqual(status, "failure")
                factory.assert_called_once()
                conn.request.assert_called_once()
                conn.close.assert_called_once_with()
                sleep.assert_not_called()
                send.assert_not_called()

    def test_uuid_rediscovery_before_retry(self):
        config = {"printerMode": "uuid-discovery", "printerUrl": URI,
                  "printerDiscoveryCidr": "127.0.0.0/30", "printerUuid": "urn:uuid:example"}
        replacement = "ipp://127.0.0.2:631/ipp/print"
        first = mock_connection(connect_error=TimeoutError())
        second = mock_connection()
        with (
            patch.object(worker, "printer_uuid_matches", side_effect=[True, False, False]) as matches,
            patch.object(worker, "discover_printer_by_uuid", return_value=replacement) as discover,
        ):
            status, factory, sleep, send = self.submit([first, second], config=config)
        self.assertEqual(status, "success")
        self.assertEqual(matches.call_count, 3)
        discover.assert_called_once_with("127.0.0.0/30", "urn:uuid:example")
        self.assertEqual(factory.call_args_list, [call("127.0.0.1", 631, timeout=30), call("127.0.0.2", 631, timeout=30)])
        first.request.assert_not_called()
        send.assert_called_once_with(replacement, 42, "/unused/raster.pwg", len(RASTER))
        sleep.assert_called_once_with(5)

    def test_uuid_not_found_does_not_repeat_network_scan(self):
        config = {"printerMode": "uuid-discovery", "printerDiscoveryCidr": "127.0.0.0/30", "printerUuid": "urn:uuid:example"}
        with patch.object(worker, "discover_printer_by_uuid", return_value=None) as discover:
            status, factory, sleep, send = self.submit([], config=config)
        self.assertEqual(status, "failure")
        discover.assert_called_once()
        factory.assert_not_called()
        sleep.assert_not_called()
        send.assert_not_called()

    def test_no_retry_after_document_submission_result(self):
        for result in ("failure", "ambiguous"):
            with self.subTest(result=result):
                conn = mock_connection()
                status, factory, sleep, send = self.submit([conn], send_result=result)
                self.assertEqual(status, result)
                factory.assert_called_once()
                send.assert_called_once()
                sleep.assert_not_called()


class LoopbackIPPTests(QuietTestCase):
    def run_fake_printer(self, *, drop_create=False, drop_document=False, recover_state=9):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                operation = int.from_bytes(body[2:4], "big")
                requests.append((operation, body))
                if (operation == 5 and drop_create) or (operation == 6 and drop_document):
                    self.close_connection = True
                    return
                response = ipp_response(body, state=recover_state if operation == 9 else 5)
                self.send_response(200)
                self.send_header("Content-Type", "application/ipp")
                self.send_header("Content-Length", str(len(response)))
                self.end_headers()
                self.wfile.write(response)

        # No external network or real printer is used.
        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
            thread.start()
            try:
                with (
                    tempfile.TemporaryDirectory() as workdir,
                    patch.object(worker.time, "sleep"),
                    patch.dict(os.environ, {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"}),
                ):
                    raster = Path(workdir) / "test.pwg"
                    raster.write_bytes(RASTER)
                    config = {"printerUrl": f"ipp://127.0.0.1:{server.server_port}/ipp/print"}
                    result = worker.submit_pwg_job(config, str(raster), len(RASTER))
            finally:
                server.shutdown()
                thread.join()
        return result, requests

    def test_actual_http_create_and_stream(self):
        result, requests = self.run_fake_printer()
        self.assertEqual(result, "success")
        self.assertEqual([op for op, _ in requests], [5, 6])
        self.assertTrue(requests[1][1].endswith(RASTER))
        self.assertNotIn(RASTER, requests[0][1])

    def test_lost_create_reply_never_creates_second_job(self):
        result, requests = self.run_fake_printer(drop_create=True)
        self.assertEqual(result, "failure")
        self.assertEqual([op for op, _ in requests], [5])

    def test_lost_document_reply_recovery_queries_existing_job(self):
        result, requests = self.run_fake_printer(drop_document=True)
        self.assertEqual(result, "success")
        self.assertEqual([op for op, _ in requests], [5, 6, 9])

    def test_uncertain_document_reply_does_not_resend(self):
        result, requests = self.run_fake_printer(drop_document=True, recover_state=worker.IPP_JOB_PENDING)
        self.assertEqual(result, "ambiguous")
        self.assertEqual([op for op, _ in requests], [5, 6] + [9] * 6)


class MultiCopySafetyTests(QuietTestCase):
    def process(self, submission_results):
        config = {**CONFIG, "copies": 3}
        href = "/remote.php/dav/files/test/Cloud%20Print/Inbox/document.pdf"
        claimed = href.replace("/Inbox/", "/Processing/")
        with (
            patch.object(worker, "claim_job", return_value=claimed),
            patch.object(worker, "download_source", return_value=b"%PDF-1.4 dummy"),
            patch.object(worker, "pdf_to_pwg_raster", return_value=128),
            patch.object(worker, "submit_pwg_job", side_effect=submission_results) as submit,
            patch.object(worker, "finalize_job", return_value=True) as finalize,
        ):
            worker.process_job(config, href)
        return submit, finalize, config, claimed

    def test_first_copy_failure_stops_job(self):
        submit, finalize, config, claimed = self.process(["failure"])
        self.assertEqual(submit.call_count, 1)
        finalize.assert_called_once_with(config, claimed, worker.FAILED_FOLDER)

    def test_second_copy_ambiguous_never_restarts_first(self):
        submit, finalize, config, claimed = self.process(["success", "ambiguous"])
        self.assertEqual(submit.call_count, 2)
        finalize.assert_called_once_with(config, claimed, worker.FAILED_FOLDER)

    def test_second_copy_failure_never_restarts_first(self):
        submit, finalize, config, claimed = self.process(["success", "failure"])
        self.assertEqual(submit.call_count, 2)
        finalize.assert_called_once_with(config, claimed, worker.FAILED_FOLDER)

    def test_all_copies_confirmed(self):
        submit, finalize, config, claimed = self.process(["success"] * 3)
        self.assertEqual(submit.call_count, 3)
        finalize.assert_called_once_with(config, claimed, worker.PRINTED_FOLDER, {"file_id": None})


if __name__ == "__main__":
    unittest.main()
