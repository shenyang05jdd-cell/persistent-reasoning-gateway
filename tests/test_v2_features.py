"""Unit tests for v2.0.0 relay-proxy resilience, multi-round autonomous tasks, and pwork CLI."""

from __future__ import annotations

import http.client
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import common
import daemon
import host_proxy
import pwork


class MultiFeatureRelayHandler(BaseHTTPRequestHandler):
    replies: list[tuple[int, dict[str, str], bytes | dict]] = []
    requests: list[dict] = []

    def log_message(self, fmt, *args):
        return

    def do_GET(self):
        type(self).requests.append({"method": "GET", "path": self.path, "auth": self.headers.get("Authorization", "")})
        raw = json.dumps({"data": [{"id": "gpt-5.4"}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length else b""
        type(self).requests.append({"method": "POST", "path": self.path, "auth": self.headers.get("Authorization", ""), "body": body})
        status, headers, payload = type(self).replies.pop(0)
        raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        if "Content-Type" not in headers:
            self.send_header("Content-Type", "application/json")
        if "Content-Length" not in headers and headers.get("Content-Type") != "text/event-stream":
            self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        if raw:
            self.wfile.write(raw)
            self.wfile.flush()


class BackupRelayHandler(BaseHTTPRequestHandler):
    requests: list[dict] = []

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(length)
        type(self).requests.append({"path": self.path, "auth": self.headers.get("Authorization", "")})
        raw = json.dumps({"output_text": "served-by-backup"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class SlowParallelHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length))
        delay = float(payload.get("delay", 0))
        time.sleep(delay)
        raw = json.dumps({"tag": payload.get("tag")}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class V2FeaturesTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="pwork-v2-")
        self.base = Path(self.temp.name)
        self.workspace = self.base / "ws"
        self.workspace.mkdir()

    def tearDown(self):
        self.temp.cleanup()

    def _start_proxy(self, handler, **cfg_overrides):
        upstream = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        ut = threading.Thread(target=upstream.serve_forever, daemon=True)
        ut.start()
        defaults = dict(
            config_path=self.base / "host-proxy.json",
            listen_host="127.0.0.1",
            listen_port=0,
            local_base_path="/v1",
            upstream_base_url=f"http://127.0.0.1:{upstream.server_port}/v1",
            data_dir=self.base / f"proxy-rt-{time.time_ns()}",
            request_timeout_seconds=10,
            max_request_lifetime_seconds=15,
            min_request_interval_seconds=0,
            max_retries_per_request=3,
            retry_base_seconds=1,
            retry_max_seconds=2,
            retry_jitter_seconds=0,
            max_request_body_bytes=1_000_000,
            max_response_bytes=2_000_000,
        )
        defaults.update(cfg_overrides)
        cfg = host_proxy.ProxyConfig(**defaults)
        proxy = host_proxy.make_server(cfg)
        pt = threading.Thread(target=proxy.serve_forever, daemon=True)
        pt.start()
        return upstream, ut, proxy, pt, cfg

    def _stop_servers(self, *pairs):
        for server, thread in pairs:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_host_proxy_get_models_and_chunked_post_and_token_shutdown(self):
        MultiFeatureRelayHandler.requests = []
        MultiFeatureRelayHandler.replies = [(200, {}, {"output_text": "chunked-ok"})]
        upstream, ut, proxy, pt, cfg = self._start_proxy(MultiFeatureRelayHandler)
        try:
            # 1) GET /v1/models passthrough
            req = Request(f"http://127.0.0.1:{proxy.server_port}/v1/models", headers={"Authorization": "Bearer k"})
            with urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(json.loads(resp.read())["data"][0]["id"], "gpt-5.4")

            # 2) Transfer-Encoding: chunked POST
            conn = http.client.HTTPConnection("127.0.0.1", proxy.server_port, timeout=5)
            payload = b'{"input":"hello-chunked"}'
            chunked_wire = f"{len(payload):x}\r\n".encode() + payload + b"\r\n0\r\n\r\n"
            conn.putrequest("POST", "/v1/responses")
            conn.putheader("Host", f"127.0.0.1:{proxy.server_port}")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("Transfer-Encoding", "chunked")
            conn.endheaders()
            conn.send(chunked_wire)
            resp = conn.getresponse()
            self.assertEqual(resp.status, 200)
            self.assertEqual(json.loads(resp.read())["output_text"], "chunked-ok")
            conn.close()

            # 3) Shutdown without token must return 403
            bad_shutdown = Request(f"http://127.0.0.1:{proxy.server_port}/__pwork_proxy__/shutdown", data=b"{}", method="POST")
            with self.assertRaises(HTTPError) as raised:
                urlopen(bad_shutdown, timeout=5)
            self.assertEqual(raised.exception.code, 403)
        finally:
            self._stop_servers((proxy, pt), (upstream, ut))

    def test_host_proxy_retries_soft_400_and_fake_200_sse_error_stream(self):
        MultiFeatureRelayHandler.requests = []
        MultiFeatureRelayHandler.replies = [
            (400, {}, {"error": {"message": "当前分组负载已饱和，无可用渠道，请稍后重试"}}),
            (200, {"Content-Type": "text/event-stream"}, b'data: {"error":{"message":"upstream overloaded"}}\n\n'),
            (200, {"Content-Type": "text/event-stream"}, b"event: response.output_text.delta\ndata: ok\n\n"),
        ]
        upstream, ut, proxy, pt, _ = self._start_proxy(MultiFeatureRelayHandler, retry_base_seconds=1, max_retries_per_request=3)
        try:
            req = Request(
                f"http://127.0.0.1:{proxy.server_port}/v1/responses",
                data=json.dumps({"stream": True, "input": "hi"}).encode(),
                headers={"Content-Type": "application/json", "Authorization": "Bearer k"},
                method="POST",
            )
            with urlopen(req, timeout=10) as resp:
                self.assertEqual(resp.status, 200)
                body = resp.read()
                self.assertIn(b"output_text.delta", body)
            self.assertEqual(len(MultiFeatureRelayHandler.requests), 3)
        finally:
            self._stop_servers((proxy, pt), (upstream, ut))

    def test_host_proxy_multi_upstream_failover(self):
        MultiFeatureRelayHandler.requests = []
        BackupRelayHandler.requests = []
        MultiFeatureRelayHandler.replies = [(503, {}, {"error": {"message": "primary down"}})]
        backup = ThreadingHTTPServer(("127.0.0.1", 0), BackupRelayHandler)
        bt = threading.Thread(target=backup.serve_forever, daemon=True)
        bt.start()
        upstream, ut, proxy, pt, _ = self._start_proxy(
            MultiFeatureRelayHandler,
            upstream_fallbacks=(host_proxy.UpstreamTarget(base_url=f"http://127.0.0.1:{backup.server_port}/v1"),),
        )
        try:
            req = Request(
                f"http://127.0.0.1:{proxy.server_port}/v1/responses",
                data=json.dumps({"input": "failover-test"}).encode(),
                headers={"Content-Type": "application/json", "Authorization": "Bearer k"},
                method="POST",
            )
            with urlopen(req, timeout=10) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(json.loads(resp.read())["output_text"], "served-by-backup")
            self.assertEqual(len(MultiFeatureRelayHandler.requests), 1)
            self.assertEqual(len(BackupRelayHandler.requests), 1)
        finally:
            self._stop_servers((proxy, pt), (upstream, ut), (backup, bt))

    def test_host_proxy_forwards_concurrent_requests_in_parallel(self):
        upstream, ut, proxy, pt, _ = self._start_proxy(SlowParallelHandler)
        results: list[str] = []
        try:
            def call(tag: str, delay: float):
                req = Request(
                    f"http://127.0.0.1:{proxy.server_port}/v1/responses",
                    data=json.dumps({"tag": tag, "delay": delay}).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req, timeout=5) as resp:
                    results.append(json.loads(resp.read())["tag"])

            t1 = threading.Thread(target=call, args=("slow", 0.6))
            t2 = threading.Thread(target=call, args=("fast", 0.05))
            t1.start()
            time.sleep(0.05)
            t2.start()
            t1.join(timeout=3)
            t2.join(timeout=3)
            # Fast request finishes BEFORE slow request (proves no global lock blocking)
            self.assertEqual(results[0], "fast")
            self.assertEqual(results[1], "slow")
        finally:
            self._stop_servers((proxy, pt), (upstream, ut))

    def test_host_proxy_rejects_self_loop_config(self):
        cfg_file = self.base / "loop.json"
        cfg_file.write_text(
            json.dumps({"listen_port": 18766, "upstream_base_url": "http://127.0.0.1:18766/v1", "data_dir": "./rt"}),
            encoding="utf-8",
        )
        with self.assertRaisesRegex(ValueError, "infinite request loop"):
            host_proxy.load_config(cfg_file)

    def test_official_subscription_codex_config_loads_without_third_party_provider(self):
        codex_toml = self.base / "official-codex.toml"
        codex_toml.write_text('model = "gpt-5.4"\n', encoding="utf-8")
        cfg_path = self.base / "config.json"
        cfg_path.write_text(
            json.dumps({
                "provider_source": "codex_config",
                "codex_config_path": str(codex_toml),
                "ccswitch_db_path": str(self.base / "no-ccswitch.db"),
                "workspace_root": "*",
                "data_dir": str(self.base / "rt"),
            }),
            encoding="utf-8",
        )
        cfg = common.load_config(cfg_path)
        self.assertEqual(cfg.model, "gpt-5.4")
        self.assertEqual(cfg.api_base_url, "")
        store = daemon.Store(cfg)
        status = daemon.dispatch(cfg, store, {"op": "service_status", "args": {}})
        self.assertEqual(status["service"], "running")
        self.assertIsNone(status["api_base_host"])

    def test_autonomous_codex_task_handles_relay_retry_and_auto_iterate(self):
        cfg = common.Config(
            config_path=self.base / "config.json",
            api_base_url="",
            api_mode="responses",
            model="",
            api_key_env="PWORK_API_KEY",
            workspace_root=None,
            data_dir=self.base / "rt-auto",
            request_timeout_seconds=30,
            min_request_interval_seconds=0,
            auto_retry_transient=True,
            max_auto_retries_per_incident=3,
            max_auto_retries_per_job=10,
            retry_base_seconds=1,
            retry_max_seconds=10,
            retry_jitter_seconds=0,
            default_calls_per_batch=10,
            max_calls_per_batch=50,
            default_total_calls_per_job=60,
            max_total_calls_per_job=200,
            max_actions_per_response=8,
            max_action_output_chars=12000,
            control_host="127.0.0.1",
            control_port=18765,
        )
        store = daemon.Store(cfg)
        sid = "12345678-1234-5678-1234-567812345678"
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="codex.exe"):
            started = daemon.start_codex_task(
                cfg,
                store,
                {"goal": "Optimize project", "workspace": str(self.workspace), "max_resumes": 5, "auto_iterate": True},
            )
        self.assertEqual(started["status"], "queued")
        self.assertEqual(started["phase"], "initial_exec")

        # Turn 1: relay 503 failure -> schedules relay_retry
        row = store.claim_due_codex_resume(time.time() + 1)
        with patch.object(
            daemon.codex_cli,
            "run_exec",
            return_value={
                "session_id": sid,
                "status": "transient_relay_error",
                "exit_code": 1,
                "last_message": "",
                "last_error": "HTTP 503 Bad Gateway",
                "quota_error": False,
                "transient_relay_error": True,
            },
        ):
            daemon.run_scheduled_codex_resume(store, row)
        mid = daemon.get_codex_resume(store, started["resume_id"])
        self.assertEqual(mid["status"], "scheduled")
        self.assertEqual(mid["phase"], "relay_retry")
        self.assertEqual(mid["session_id"], sid)

        # Turn 2: relay_retry succeeds without [TASK_COMPLETE] -> schedules auto_iterate
        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (started["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        with patch.object(
            daemon.codex_cli,
            "run_resume",
            return_value={
                "session_id": sid,
                "status": "needs_review",
                "exit_code": 0,
                "last_message": "Refactored module A, next will test module B",
                "last_error": "",
                "quota_error": False,
                "transient_relay_error": False,
            },
        ):
            daemon.run_scheduled_codex_resume(store, row)
        mid2 = daemon.get_codex_resume(store, started["resume_id"])
        self.assertEqual(mid2["phase"], "auto_iterate")
        self.assertEqual(mid2["resume_count"], 1)

        # Turn 3: auto_iterate emits [TASK_COMPLETE] -> finishes as needs_review
        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (started["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        with patch.object(
            daemon.codex_cli,
            "run_resume",
            return_value={
                "session_id": sid,
                "status": "needs_review",
                "exit_code": 0,
                "last_message": "All tests pass. [TASK_COMPLETE]",
                "last_error": "",
                "quota_error": False,
                "transient_relay_error": False,
            },
        ):
            daemon.run_scheduled_codex_resume(store, row)
        final = daemon.get_codex_resume(store, started["resume_id"])
        self.assertEqual(final["status"], "needs_review")
        self.assertEqual(final["resume_count"], 2)

    def test_edit_file_search_files_and_recent_action_receipts_beyond_1000(self):
        cfg = common.Config(
            config_path=self.base / "config.json",
            api_base_url="https://relay.example/v1",
            api_mode="responses",
            model="m",
            api_key_env="PWORK_API_KEY",
            workspace_root=self.workspace,
            data_dir=self.base / "rt-edit",
            request_timeout_seconds=10,
            min_request_interval_seconds=0,
            auto_retry_transient=True,
            max_auto_retries_per_incident=3,
            max_auto_retries_per_job=10,
            retry_base_seconds=1,
            retry_max_seconds=10,
            retry_jitter_seconds=0,
            default_calls_per_batch=4,
            max_calls_per_batch=10,
            default_total_calls_per_job=20,
            max_total_calls_per_job=50,
            max_actions_per_response=8,
            max_action_output_chars=6000,
            control_host="127.0.0.1",
            control_port=18765,
        )
        (self.workspace / "app.py").write_text("value = 1\n", encoding="utf-8")
        job = {"workspace": str(self.workspace), "allow_writes": 1}
        found = daemon.perform_action(cfg, job, {"name": "search_files", "arguments": {"query": "value = 1"}})
        self.assertEqual(len(found["matches"]), 1)
        edited = daemon.perform_action(cfg, job, {"name": "edit_file", "arguments": {"path": "app.py", "old_text": "value = 1", "new_text": "value = 42"}})
        self.assertTrue(edited["ok"])
        self.assertEqual((self.workspace / "app.py").read_text(encoding="utf-8"), "value = 42\n")

        # Verify action_receipts returns the newest events even after 1050 events
        store = daemon.Store(cfg)
        with store.connect() as conn:
            conn.execute(
                "INSERT INTO jobs(id,goal,success_checks,workspace,allow_writes,status,batch_limit,total_limit,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                ("j1", "g", '["c"]', str(self.workspace), 1, "running", 10, 50, common.utc_now(), common.utc_now()),
            )
            for idx in range(1050):
                conn.execute(
                    "INSERT INTO events(job_id,kind,data_json,created_at) VALUES(?,?,?,?)",
                    ("j1", "action_result", json.dumps({"action": {"name": "list_files"}, "result": {"index": idx}}), common.utc_now()),
                )
        receipts = daemon.action_receipts(store, "j1", cfg)
        self.assertEqual(len(receipts), 8)
        self.assertEqual(receipts[-1]["result"]["index"], 1049)

    def test_pwork_toml_helpers_handle_arbitrary_provider_names_and_mcp_upsert(self):
        sample = '''model = "gpt-5.4"
model_provider = "my-ccswitch-relay"

[model_providers.my-ccswitch-relay]
base_url = "https://old-relay.example/v1"
wire_api = "responses"
'''
        updated = pwork._replace_provider_base_url_in_toml(sample, "my-ccswitch-relay", "http://127.0.0.1:18766/v1")
        self.assertIn('base_url = "http://127.0.0.1:18766/v1"', updated)
        self.assertNotIn("https://old-relay.example/v1", updated)

        snippet = pwork._build_mcp_snippet(self.base / "config.json")
        with_mcp = pwork._upsert_mcp_section_in_toml(updated, snippet)
        self.assertIn("[mcp_servers.persistent_work]", with_mcp)
        # Re-running upsert does not duplicate section
        with_mcp_again = pwork._upsert_mcp_section_in_toml(with_mcp, snippet)
        self.assertEqual(with_mcp_again.count("[mcp_servers.persistent_work]"), 1)

    def test_extract_retry_after_from_json_body(self):
        self.assertEqual(common.extract_retry_after_from_body(b'{"error":{"message":"Rate limit hit, try again in 15s"}}'), 15.0)
        self.assertEqual(common.extract_retry_after_from_body(b'{"retry_after": 7}'), 7.0)

    def test_multi_window_five_hour_quota_auto_resume(self):
        cfg = common.Config(
            config_path=self.base / "config.json",
            api_base_url="",
            api_mode="responses",
            model="",
            api_key_env="PWORK_API_KEY",
            workspace_root=None,
            data_dir=self.base / "rt-multi5h",
            request_timeout_seconds=30,
            min_request_interval_seconds=0,
            auto_retry_transient=True,
            max_auto_retries_per_incident=3,
            max_auto_retries_per_job=10,
            retry_base_seconds=1,
            retry_max_seconds=10,
            retry_jitter_seconds=0,
            default_calls_per_batch=10,
            max_calls_per_batch=50,
            default_total_calls_per_job=60,
            max_total_calls_per_job=200,
            max_actions_per_response=8,
            max_action_output_chars=12000,
            control_host="127.0.0.1",
            control_port=18765,
        )
        store = daemon.Store(cfg)
        sid = "12345678-1234-5678-1234-567812345678"
        future1 = time.time() + 3600
        reset1 = datetime.fromtimestamp(future1, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="codex.exe"), patch.object(
            daemon.codex_cli,
            "read_account_rate_limits",
            return_value={"ordinary_usage_allowed": False, "reset_at": reset1, "reset_epoch": future1, "five_hour_used_percent": 100, "five_hour_reset_at": reset1, "five_hour_reset_epoch": future1},
        ), patch.object(
            daemon.codex_cli,
            "read_thread_status",
            return_value={"status": "failed", "quota_error": True, "last_error": "usage limit reached"},
        ):
            scheduled = daemon.schedule_codex_resume(
                cfg,
                store,
                {"session_id": sid, "workspace": str(self.workspace), "max_resumes": 3},
            )

        # Resume round 1 hits a second 5h quota limit -> automatically reschedules instead of terminating
        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (scheduled["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        future2 = time.time() + 7200
        reset2 = datetime.fromtimestamp(future2, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        with patch.object(
            daemon.codex_cli,
            "read_account_rate_limits",
            side_effect=[
                {"ordinary_usage_allowed": True, "reset_at": None, "reset_epoch": None, "five_hour_used_percent": 10, "five_hour_reset_at": None, "five_hour_reset_epoch": None},
                {"ordinary_usage_allowed": False, "reset_at": reset2, "reset_epoch": future2, "five_hour_used_percent": 100, "five_hour_reset_at": reset2, "five_hour_reset_epoch": future2},
            ],
        ), patch.object(
            daemon.codex_cli,
            "read_thread_status",
            return_value={"status": "failed", "quota_error": True, "last_error": "usage limit reached"},
        ), patch.object(
            daemon.codex_cli,
            "run_resume",
            return_value={"session_id": sid, "status": "quota_still_exhausted", "exit_code": 1, "last_message": "partial", "last_error": "5h usage limit reached", "quota_error": True, "transient_relay_error": False},
        ):
            daemon.run_scheduled_codex_resume(store, row)
        after_round1 = daemon.get_codex_resume(store, scheduled["resume_id"])
        self.assertEqual(after_round1["status"], "scheduled")
        self.assertEqual(after_round1["phase"], "reset_wait")
        self.assertEqual(after_round1["resume_count"], 1)
        self.assertEqual(after_round1["reset_at"], reset2)

    def test_host_proxy_live_reload_and_ccswitch_auto_watcher(self):
        # Start two mock upstream relays: relay A and relay B
        MultiFeatureRelayHandler.requests = []
        MultiFeatureRelayHandler.replies = [(200, {}, {"output_text": "from-relay-A"})]
        BackupRelayHandler.requests = []
        relay_b = ThreadingHTTPServer(("127.0.0.1", 0), BackupRelayHandler)
        bt = threading.Thread(target=relay_b.serve_forever, daemon=True)
        bt.start()
        relay_a, at, proxy, pt, cfg = self._start_proxy(MultiFeatureRelayHandler)
        try:
            # Write proxy config pointing to actual bound proxy port so watcher can hot-reload it
            proxy_cfg_path = self.base / "host-proxy-watch.json"
            proxy_cfg_path.write_text(
                json.dumps({
                    "listen_host": "127.0.0.1",
                    "listen_port": proxy.server_port,
                    "local_base_path": "/v1",
                    "upstream_base_url": f"http://127.0.0.1:{relay_a.server_port}/v1",
                    "data_dir": str(cfg.data_dir),
                }),
                encoding="utf-8",
            )
            proxy.runtime.config = replace(proxy.runtime.config, config_path=proxy_cfg_path, listen_port=proxy.server_port)

            # Simulate CC Switch writing Relay B into ~/.codex/config.toml
            codex_toml = self.base / "watch-codex.toml"
            codex_toml.write_text(
                f'model = "gpt-5.4"\nmodel_provider = "custom"\n\n[model_providers.custom]\nbase_url = "http://127.0.0.1:{relay_b.server_port}/v1"\nwire_api = "responses"\n',
                encoding="utf-8",
            )
            daemon_cfg = common.Config(
                config_path=self.base / "config.json",
                api_base_url="",
                api_mode="responses",
                model="",
                api_key_env="PWORK_API_KEY",
                workspace_root=None,
                data_dir=self.base / "rt-watch",
                request_timeout_seconds=30,
                min_request_interval_seconds=0,
                auto_retry_transient=True,
                max_auto_retries_per_incident=3,
                max_auto_retries_per_job=10,
                retry_base_seconds=1,
                retry_max_seconds=10,
                retry_jitter_seconds=0,
                default_calls_per_batch=10,
                max_calls_per_batch=50,
                default_total_calls_per_job=60,
                max_total_calls_per_job=200,
                max_actions_per_response=8,
                max_action_output_chars=12000,
                control_host="127.0.0.1",
                control_port=18765,
                provider_source="codex_config",
                codex_config_path=codex_toml,
                auto_attach_host_proxy=True,
                host_proxy_config_path=proxy_cfg_path,
            )
            watcher = daemon.CodexProxyWatcher(daemon_cfg)
            synced = watcher.sync_once(debounce=0.0)
            self.assertTrue(synced)
            self.assertEqual(watcher.sync_count, 1)
            self.assertEqual(watcher.last_upstream_url, f"http://127.0.0.1:{relay_b.server_port}/v1")

            # Verify config.toml was automatically re-pointed to proxy AND a one-time backup exists
            self.assertIn(f'base_url = "http://127.0.0.1:{proxy.server_port}/v1"', codex_toml.read_text(encoding="utf-8"))
            self.assertTrue(Path(f"{codex_toml}.pre-proxy.bak").is_file())

            # Calling sync_once again is a clean no-op
            self.assertFalse(watcher.sync_once(debounce=0.0))

            # Verify live traffic through proxy now hits Relay B without restarting proxy!
            req = Request(
                f"http://127.0.0.1:{proxy.server_port}/v1/responses",
                data=json.dumps({"input": "hello-after-switch"}).encode(),
                headers={"Content-Type": "application/json", "Authorization": "Bearer k"},
                method="POST",
            )
            with urlopen(req, timeout=5) as resp:
                self.assertEqual(json.loads(resp.read())["output_text"], "served-by-backup")
            # And persisted host-proxy.json also reflects Relay B
            saved = json.loads(proxy_cfg_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["upstream_base_url"], f"http://127.0.0.1:{relay_b.server_port}/v1")
        finally:
            self._stop_servers((proxy, pt), (relay_a, at), (relay_b, bt))

    def test_windows_autostart_vbs_generation(self):
        vbs = pwork._build_windows_vbs(Path("D:/Miniconda3/python.exe"), self.base / "config.json", self.base / "host-proxy.json")
        self.assertIn("WScript.Shell", vbs)
        self.assertIn(", 0, False", vbs)
        self.assertIn("pwork.py", vbs)

    def test_stagnation_circuit_breaker_and_blocked_and_verify_command(self):
        cfg = common.Config(
            config_path=self.base / "config.json",
            api_base_url="",
            api_mode="responses",
            model="",
            api_key_env="PWORK_API_KEY",
            workspace_root=None,
            data_dir=self.base / "rt-guard",
            request_timeout_seconds=30,
            min_request_interval_seconds=0,
            auto_retry_transient=True,
            max_auto_retries_per_incident=3,
            max_auto_retries_per_job=10,
            retry_base_seconds=1,
            retry_max_seconds=10,
            retry_jitter_seconds=0,
            default_calls_per_batch=10,
            max_calls_per_batch=50,
            default_total_calls_per_job=60,
            max_total_calls_per_job=200,
            max_actions_per_response=8,
            max_action_output_chars=12000,
            control_host="127.0.0.1",
            control_port=18765,
        )
        store = daemon.Store(cfg)
        sid = "12345678-1234-5678-1234-567812345678"

        # 1) Stagnation stop after 2 consecutive zero-change rounds in auto_iterate
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="codex.exe"):
            task = daemon.start_codex_task(
                cfg,
                store,
                {"goal": "Polish feature", "non_goals": ["Do not touch auth.py"], "workspace": str(self.workspace), "max_resumes": 5, "auto_iterate": True},
            )
        row = store.claim_due_codex_resume(time.time() + 1)
        with patch.object(
            daemon.codex_cli,
            "run_exec",
            return_value={"session_id": sid, "status": "needs_review", "exit_code": 0, "last_message": "Looked around", "last_error": "", "quota_error": False, "transient_relay_error": False},
        ):
            daemon.run_scheduled_codex_resume(store, row)
        r1 = daemon.get_codex_resume(store, task["resume_id"])
        self.assertEqual(r1["phase"], "auto_iterate")
        self.assertEqual(r1["stagnant_rounds"], 1)

        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (task["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        seen_prompts: list[str] = []

        def fake_resume(_cli, _sid, _ws, **kwargs):
            seen_prompts.append(kwargs.get("prompt", ""))
            return {"session_id": sid, "status": "needs_review", "exit_code": 0, "last_message": "Still nothing changed", "last_error": "", "quota_error": False, "transient_relay_error": False}

        with patch.object(daemon.codex_cli, "run_resume", side_effect=fake_resume):
            daemon.run_scheduled_codex_resume(store, row)
        r2 = daemon.get_codex_resume(store, task["resume_id"])
        self.assertEqual(r2["status"], "stopped_no_progress")
        self.assertEqual(r2["stagnant_rounds"], 2)
        # Verify original goal and non_goals were re-anchored in the iteration prompt
        self.assertIn("Polish feature", seen_prompts[0])
        self.assertIn("Do not touch auth.py", seen_prompts[0])

        # 2) Explicit [BLOCKED] stops immediately with blocked_needs_human
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="codex.exe"):
            task_b = daemon.start_codex_task(
                cfg, store, {"goal": "Deploy prod", "workspace": str(self.workspace), "max_resumes": 5, "auto_iterate": True}
            )
        row = store.claim_due_codex_resume(time.time() + 1)
        with patch.object(
            daemon.codex_cli,
            "run_exec",
            return_value={"session_id": sid, "status": "needs_review", "exit_code": 0, "last_message": "[BLOCKED] Need API endpoint decision", "last_error": "", "quota_error": False, "transient_relay_error": False},
        ):
            daemon.run_scheduled_codex_resume(store, row)
        self.assertEqual(daemon.get_codex_resume(store, task_b["resume_id"])["status"], "blocked_needs_human")

        # 3) Objective verify_command rejects premature [TASK_COMPLETE] when failing, accepts when passing
        marker = self.workspace / "ok.flag"
        verify_cmd = f'"{Path(__import__("sys").executable)}" -c "import pathlib, sys; sys.exit(0 if pathlib.Path(\'ok.flag\').exists() else 1)"'
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="codex.exe"):
            task_v = daemon.start_codex_task(
                cfg, store, {"goal": "Create ok.flag", "verify_command": verify_cmd, "workspace": str(self.workspace), "max_resumes": 4, "auto_iterate": True}
            )
        row = store.claim_due_codex_resume(time.time() + 1)

        def fake_exec_touch_other(*_a, **_kw):
            (self.workspace / "draft.txt").write_text("wip", encoding="utf-8")
            return {"session_id": sid, "status": "needs_review", "exit_code": 0, "last_message": "[TASK_COMPLETE] done!", "last_error": "", "quota_error": False, "transient_relay_error": False}

        with patch.object(daemon.codex_cli, "run_exec", side_effect=fake_exec_touch_other):
            daemon.run_scheduled_codex_resume(store, row)
        v1 = daemon.get_codex_resume(store, task_v["resume_id"])
        # Premature [TASK_COMPLETE] was intercepted because verify_command failed!
        self.assertEqual(v1["status"], "scheduled")
        self.assertEqual(v1["phase"], "auto_iterate")
        self.assertFalse(v1["last_verify_ok"])

        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (task_v["resume_id"],))
        row = store.claim_due_codex_resume(time.time())

        def fake_resume_create_flag(*_a, **_kw):
            marker.write_text("ready", encoding="utf-8")
            return {"session_id": sid, "status": "needs_review", "exit_code": 0, "last_message": "[TASK_COMPLETE] verified", "last_error": "", "quota_error": False, "transient_relay_error": False}

        with patch.object(daemon.codex_cli, "run_resume", side_effect=fake_resume_create_flag):
            daemon.run_scheduled_codex_resume(store, row)
        v2 = daemon.get_codex_resume(store, task_v["resume_id"])
        self.assertEqual(v2["status"], "needs_review")
        self.assertTrue(v2["last_verify_ok"])

    def test_host_proxy_uses_read1_and_identity_encoding_for_sse(self):
        class Read1FakeResponse:
            def __init__(self):
                self.read1_calls = 0

            def read1(self, _size):
                self.read1_calls += 1
                return b"data: token\n\n" if self.read1_calls == 1 else b""

            def read(self, _size):
                raise AssertionError("Should prefer read1 over blocking read for SSE")

        fake = Read1FakeResponse()
        self.assertEqual(host_proxy._read_stream_chunk(fake, 4096), b"data: token\n\n")
        self.assertEqual(host_proxy._read_stream_chunk(fake, 4096), b"")

        # Verify _build_request_headers strips incoming Accept-Encoding and sets identity
        cfg = host_proxy.ProxyConfig(
            config_path=self.base / "hp.json",
            listen_host="127.0.0.1",
            listen_port=18766,
            local_base_path="/v1",
            upstream_base_url="https://relay.example/v1",
            data_dir=self.base / "hp-rt",
            request_timeout_seconds=10,
            max_request_lifetime_seconds=30,
            min_request_interval_seconds=0,
            max_retries_per_request=2,
            retry_base_seconds=1,
            retry_max_seconds=5,
            retry_jitter_seconds=0,
            max_request_body_bytes=1000000,
            max_response_bytes=1000000,
        )
        runtime = host_proxy.ProxyRuntime(cfg, host_proxy.ProxyState(cfg))
        hdrs = runtime._build_request_headers({"Accept-Encoding": "gzip, br", "Authorization": "Bearer x"}, b"{}", "req-1", host_proxy.UpstreamTarget("https://relay.example/v1"))
        self.assertEqual(hdrs.get("Accept-Encoding"), "identity")

    def test_checkpoint_script_supports_non_goals_and_backward_compat(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location("pwork_checkpoint", common.PACKAGE_DIR / "skills" / "persistent-work" / "scripts" / "checkpoint.py")
        mod = importlib.util.module_from_spec(spec)
        assert spec and spec.loader
        spec.loader.exec_module(mod)
        # Old v1 checkpoint without non_goals still validates
        legacy = {
            "schema_version": 1,
            "goal": "Fix bug",
            "success_checks": ["pytest passes"],
            "constraints": [],
            "stop_conditions": [],
            "status": "active",
            "completed": [],
            "current_state": "started",
            "evidence": [],
            "next_action": "run pytest",
            "open_questions": [],
            "updated_at": common.utc_now(),
        }
        self.assertEqual(mod.validate_data(legacy), [])
        # With valid non_goals
        self.assertEqual(mod.validate_data({**legacy, "non_goals": ["Do not touch UI"]}), [])
        # With invalid non_goals
        self.assertTrue(mod.validate_data({**legacy, "non_goals": [""]}))


if __name__ == "__main__":
    unittest.main()
