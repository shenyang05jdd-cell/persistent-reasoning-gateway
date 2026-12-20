from __future__ import annotations

import json
import http.client
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import host_proxy


class SequenceHandler(BaseHTTPRequestHandler):
    replies = []
    requests = []

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        type(self).requests.append({"path": self.path, "auth": self.headers.get("Authorization", ""), "body": body})
        status, headers, payload = type(self).replies.pop(0)
        if isinstance(payload, bytes):
            raw = payload
        else:
            raw = json.dumps(payload).encode()
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        if "Content-Type" not in headers:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class StreamHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(length)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(b"event: response.output_text.delta\n\ndata: one\n\n")
        self.wfile.flush()
        self.wfile.write(b"event: response.completed\n\ndata: done\n\n")
        self.wfile.flush()


class NoLengthHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(length)
        raw = b'{"output_text":"without-length"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(raw)


class HostProxyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def proxy_config(self, upstream_port: int, *, data_name: str = "runtime", **changes):
        values = dict(
            config_path=self.base / "host-proxy.json",
            listen_host="127.0.0.1",
            listen_port=0,
            local_base_path="/v1",
            upstream_base_url=f"http://127.0.0.1:{upstream_port}/v1",
            data_dir=self.base / data_name,
            request_timeout_seconds=10,
            max_request_lifetime_seconds=10,
            min_request_interval_seconds=0,
            max_retries_per_request=1,
            retry_base_seconds=1,
            retry_max_seconds=2,
            retry_jitter_seconds=0,
            max_request_body_bytes=1_000_000,
            max_response_bytes=2_000_000,
        )
        values.update(changes)
        return host_proxy.ProxyConfig(**values)

    def test_config_defaults_allow_slow_bounded_recovery(self):
        path = self.base / "host-proxy.json"
        path.write_text(json.dumps({"upstream_base_url": "https://relay.example/v1", "data_dir": "./runtime"}), encoding="utf-8")
        config = host_proxy.load_config(path)
        self.assertEqual(config.max_request_lifetime_seconds, 360)
        self.assertEqual(config.max_event_rows, 1000)

    def start(self, handler, config):
        upstream = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        upstream_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        upstream_thread.start()
        config = replace(config, upstream_base_url=f"http://127.0.0.1:{upstream.server_port}/v1")
        proxy = host_proxy.make_server(config)
        proxy_thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        proxy_thread.start()
        return upstream, upstream_thread, proxy, proxy_thread, config

    def stop(self, upstream, upstream_thread, proxy, proxy_thread):
        proxy.shutdown()
        upstream.shutdown()
        proxy.server_close()
        upstream.server_close()
        proxy_thread.join(timeout=2)
        upstream_thread.join(timeout=2)

    def request(self, port, payload=None, *, stream=False):
        body = json.dumps({"model": "test", "stream": stream, "input": payload or "hello"}).encode()
        req = Request(
            f"http://127.0.0.1:{port}/v1/responses",
            data=body,
            headers={"Authorization": "Bearer host-token", "Content-Type": "application/json", "X-Request-Id": "host-request-1"},
            method="POST",
        )
        return urlopen(req, timeout=10)

    def test_host_proxy_retries_503_and_forwards_auth_without_persisting_body(self):
        SequenceHandler.replies = [
            (503, {"Retry-After": "0"}, {"error": {"message": "temporary"}}),
            (200, {}, {"output_text": "ok"}),
        ]
        SequenceHandler.requests = []
        upstream, upstream_thread, proxy, proxy_thread, config = self.start(SequenceHandler, self.proxy_config(0))
        try:
            with self.request(proxy.server_port) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(json.loads(response.read())["output_text"], "ok")
            self.assertEqual(len(SequenceHandler.requests), 2)
            self.assertEqual(SequenceHandler.requests[0]["path"], "/v1/responses")
            self.assertEqual(SequenceHandler.requests[0]["auth"], "Bearer host-token")
            state = host_proxy.ProxyState(config)
            kinds = [item["kind"] for item in state.recent_events(10)]
            self.assertIn("proxy_retry", kinds)
            self.assertIn("proxy_success", kinds)
            self.assertNotIn(b"host-token", config.database_path.read_bytes())
        finally:
            self.stop(upstream, upstream_thread, proxy, proxy_thread)

    def test_exhausted_retry_leaves_persisted_cooldown_after_restart(self):
        SequenceHandler.replies = [
            (503, {"Retry-After": "2"}, {"error": {"message": "temporary"}}),
        ]
        SequenceHandler.requests = []
        upstream, upstream_thread, proxy, proxy_thread, config = self.start(SequenceHandler, self.proxy_config(0, max_request_lifetime_seconds=1, retry_max_seconds=5))
        try:
            with self.assertRaises(HTTPError) as raised:
                self.request(proxy.server_port).read()
            self.assertEqual(raised.exception.code, 503)
            restarted = host_proxy.ProxyState(config)
            self.assertGreater(restarted.get_float("relay_circuit_until"), time.time())
            self.assertTrue(any(item["kind"] == "proxy_retry_stopped" for item in restarted.recent_events(10)))
        finally:
            self.stop(upstream, upstream_thread, proxy, proxy_thread)

    def test_streaming_response_is_forwarded_without_replay(self):
        upstream, upstream_thread, proxy, proxy_thread, config = self.start(StreamHandler, self.proxy_config(0))
        try:
            with self.request(proxy.server_port, stream=True) as response:
                body = response.read()
            self.assertEqual(response.status, 200)
            self.assertIn(b"response.completed", body)
        finally:
            self.stop(upstream, upstream_thread, proxy, proxy_thread)

    def test_non_stream_response_gets_bounded_content_length(self):
        upstream, upstream_thread, proxy, proxy_thread, config = self.start(NoLengthHandler, self.proxy_config(0))
        try:
            with self.request(proxy.server_port) as response:
                body = response.read()
                self.assertEqual(response.headers.get("Content-Length"), str(len(body)))
            self.assertEqual(json.loads(body)["output_text"], "without-length")
        finally:
            self.stop(upstream, upstream_thread, proxy, proxy_thread)

    def test_partial_stream_is_marked_uncertain(self):
        class FakeResponse:
            status = 200
            headers = {"Content-Type": "text/event-stream"}

            def read(self, _size):
                raise http.client.IncompleteRead(b"partial")

        class FakeWFile:
            def write(self, _body):
                return None

            def flush(self):
                return None

        class FakeHandler:
            close_connection = False

            def __init__(self):
                self.wfile = FakeWFile()

            def send_response(self, _status):
                return None

            def send_header(self, _key, _value):
                return None

            def end_headers(self):
                return None

        config = self.proxy_config(0)
        runtime = host_proxy.ProxyRuntime(config, host_proxy.ProxyState(config))
        with self.assertRaises(host_proxy.ProxyTransportUncertain) as raised:
            runtime._forward_success(FakeHandler(), FakeResponse(), 1, True)
        self.assertTrue(raised.exception.headers_sent)

    def test_event_history_is_capped(self):
        config = self.proxy_config(0, max_event_rows=3)
        state = host_proxy.ProxyState(config)
        for index in range(5):
            state.record("request", "event", {"index": index})
        events = state.recent_events(10)
        self.assertEqual(len(events), 3)
        self.assertEqual([item["data"]["index"] for item in reversed(events)], [2, 3, 4])

    def test_transport_failure_is_marked_uncertain_and_not_retried(self):
        config = self.proxy_config(9, max_retries_per_request=3)
        proxy = host_proxy.make_server(config)
        proxy_thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        proxy_thread.start()
        try:
            with self.assertRaises(HTTPError) as raised:
                self.request(proxy.server_port).read()
            self.assertEqual(raised.exception.code, 502)
            self.assertEqual(raised.exception.headers.get("X-Pwork-Proxy-Uncertain"), "true")
            state = host_proxy.ProxyState(config)
            self.assertTrue(any(item["kind"] == "proxy_uncertain" for item in state.recent_events(10)))
        finally:
            proxy.shutdown()
            proxy.server_close()
            proxy_thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
