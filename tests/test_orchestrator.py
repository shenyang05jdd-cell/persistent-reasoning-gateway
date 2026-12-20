from __future__ import annotations

import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import daemon
from common import Config, load_config, request_local, resolve_runtime_config
import mcp_server
from mcp_server import TOOLS, handle


class MockRelayHandler(BaseHTTPRequestHandler):
    seen_auth = ""
    seen_path = ""
    response_text = '{"state":"complete","summary":"checks passed","message":"done","evidence":["mock receipt"],"actions":[]}'

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        type(self).seen_auth = self.headers.get("Authorization", "")
        type(self).seen_path = self.path
        length = int(self.headers.get("Content-Length", "0"))
        json.loads(self.rfile.read(length))
        raw = json.dumps({"choices": [{"message": {"content": type(self).response_text}}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class ResponsesRelayHandler(BaseHTTPRequestHandler):
    seen_auth = ""
    seen_path = ""
    seen_request_id = ""
    seen_body = None

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        type(self).seen_auth = self.headers.get("Authorization", "")
        type(self).seen_path = self.path
        type(self).seen_request_id = self.headers.get("X-Client-Request-Id", "")
        length = int(self.headers.get("Content-Length", "0"))
        type(self).seen_body = json.loads(self.rfile.read(length))
        raw = json.dumps({"output_text": '{"state":"complete","summary":"responses ok","message":"done","evidence":["mock"],"actions":[]}'}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class TransientRelayHandler(BaseHTTPRequestHandler):
    replies = []
    request_ids = []

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(length)
        type(self).request_ids.append(self.headers.get("X-Client-Request-Id", ""))
        status, headers, payload = type(self).replies.pop(0)
        raw = json.dumps(payload).encode()
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class ContextLimitRelayHandler(BaseHTTPRequestHandler):
    requests = []

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        type(self).requests.append(json.loads(self.rfile.read(length)))
        if len(type(self).requests) == 1:
            raw = json.dumps({"error": {"code": "context_length_exceeded", "message": "compact context"}}).encode()
            self.send_response(400)
        else:
            raw = json.dumps({"choices": [{"message": {"content": '{"state":"complete","summary":"done","actions":[],"evidence":["ok"]}'}}]}).encode()
            self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class TurnLimitRelayHandler(BaseHTTPRequestHandler):
    requests = []
    request_ids = []

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        type(self).requests.append(json.loads(self.rfile.read(length)))
        type(self).request_ids.append(self.headers.get("X-Client-Request-Id", ""))
        if len(type(self).requests) == 1:
            raw = json.dumps({"error": {"code": "max_turns_reached", "message": "maximum number of turns reached"}}).encode()
            self.send_response(409)
        else:
            raw = json.dumps({"output_text": '{"state":"complete","summary":"handoff ok","actions":[],"evidence":["ok"]}'}).encode()
            self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class RedirectRelayHandler(BaseHTTPRequestHandler):
    destination = ""

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(length)
        self.send_response(302)
        self.send_header("Location", type(self).destination)
        self.send_header("Content-Length", "0")
        self.end_headers()


class AuthSinkHandler(BaseHTTPRequestHandler):
    seen_auth = ""

    def log_message(self, fmt, *args):
        return

    def do_POST(self):
        type(self).seen_auth = self.headers.get("Authorization", "")
        self.send_response(204)
        self.end_headers()


class OrchestratorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="pwork-test-")
        self.base = Path(self.temp.name)
        self.workspace = self.base / "workspace"
        self.workspace.mkdir()
        self.data = self.base / "state"
        self.config = Config(
            config_path=self.base / "config.json",
            api_base_url="https://relay.example/v1",
            api_mode="chat_completions",
            model="mock-model",
            api_key_env="PWORK_TEST_API_KEY",
            workspace_root=self.workspace,
            data_dir=self.data,
            request_timeout_seconds=10,
            min_request_interval_seconds=0,
            auto_retry_transient=True,
            max_auto_retries_per_incident=3,
            max_auto_retries_per_job=12,
            retry_base_seconds=1,
            retry_max_seconds=10,
            retry_jitter_seconds=0,
            default_calls_per_batch=2,
            max_calls_per_batch=4,
            default_total_calls_per_job=12,
            max_total_calls_per_job=40,
            max_actions_per_response=5,
            max_action_output_chars=6000,
            control_host="127.0.0.1",
            control_port=18765,
        )
        os.environ["PWORK_TEST_API_KEY"] = "test-key-never-written-to-disk"

    def tearDown(self):
        os.environ.pop("PWORK_TEST_API_KEY", None)
        self.temp.cleanup()

    def make_job(self, store, *, batch=2, total=5, status="running", allow_writes=False, goal="test goal", checks=None):
        job_id = "job-test"
        checks = ["check"] if checks is None else checks
        with store.connect() as conn:
            conn.execute(
                "INSERT INTO jobs(id,goal,success_checks,workspace,allow_writes,status,batch_limit,total_limit,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (job_id, goal, json.dumps(checks, ensure_ascii=False), str(self.workspace), int(allow_writes), status, batch, total, daemon.utc_now(), daemon.utc_now()),
            )
        return job_id

    def test_job_creation_preserves_original_prompt_and_success_checks(self):
        store = daemon.Store(self.config)
        goal = "  Original task prompt\nKeep every requirement unchanged.  "
        checks = ["  First success check. ", "Second check\n"]
        with patch.object(daemon, "launch_worker"):
            result = daemon.create_job(self.config, store, {
                "goal": goal, "success_checks": checks, "workspace": str(self.workspace),
            })
        job = store.get(result["job_id"])
        self.assertEqual(job["goal"], goal)
        self.assertEqual(json.loads(job["success_checks"]), checks)

    def test_mcp_initialize_and_tool_discovery(self):
        reply = handle({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}})
        self.assertEqual(reply["result"]["serverInfo"]["name"], "persistent-work-orchestrator")
        listing = handle({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
        names = {tool["name"] for tool in listing["result"]["tools"]}
        self.assertIn("pwork_start_job", names)
        self.assertIn("pwork_resume_job", names)
        self.assertIn("pwork_schedule_codex_resume", names)
        self.assertIn("pwork_get_codex_resume", names)
        self.assertIn("pwork_cancel_codex_resume", names)
        self.assertEqual(len(names), len(TOOLS))

    def test_codex_resume_schedule_is_one_shot_and_cancelable(self):
        store = daemon.Store(self.config)
        reset_at = (datetime.now(timezone.utc) + timedelta(hours=5)).timestamp()
        session_id = "12345678-1234-5678-1234-567812345678"
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="D:/tools/codex.cmd"), patch.object(
            daemon.codex_cli, "read_account_rate_limits", return_value={"ordinary_usage_allowed": False, "reset_at": datetime.fromtimestamp(reset_at, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"), "reset_epoch": reset_at, "primary_used_percent": 100, "five_hour_used_percent": 100, "five_hour_reset_at": datetime.fromtimestamp(reset_at, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"), "five_hour_reset_epoch": reset_at}
        ), patch.object(daemon.codex_cli, "read_thread_status", return_value={"status": "failed", "quota_error": True, "last_error": "usage limit reached"}):
            scheduled = daemon.dispatch(self.config, store, {"op": "schedule_codex_resume", "args": {
                "session_id": session_id,
                "workspace": str(self.workspace),
            }})
        self.assertEqual(scheduled["status"], "scheduled")
        self.assertEqual(scheduled["phase"], "reset_wait")
        stored = daemon.dispatch(self.config, store, {"op": "get_codex_resume", "args": {"resume_id": scheduled["resume_id"]}})
        self.assertEqual(stored["session_id"], session_id)
        self.assertEqual(stored["status"], "scheduled")
        self.assertEqual(stored["reset_at"], scheduled["reset_at"])
        cancelled = daemon.dispatch(self.config, store, {"op": "cancel_codex_resume", "args": {"resume_id": scheduled["resume_id"]}})
        self.assertTrue(cancelled["cancelled"])
        self.assertEqual(cancelled["status"], "cancelled")

    def test_codex_monitor_rejects_invalid_threshold(self):
        store = daemon.Store(self.config)
        args = {
            "session_id": "12345678-1234-5678-1234-567812345678",
            "workspace": str(self.workspace),
            "usage_threshold_percent": 100,
        }
        with self.assertRaisesRegex(ValueError, "usage_threshold_percent"):
            daemon.schedule_codex_resume(self.config, store, args)

    def test_codex_monitor_does_not_infer_recovery_when_official_usage_is_unknown(self):
        store = daemon.Store(self.config)
        session_id = "12345678-1234-5678-1234-567812345678"
        usage = {"ordinary_usage_allowed": None, "five_hour_used_percent": 0, "five_hour_reset_at": "2030-01-01T00:00:00Z", "five_hour_reset_epoch": 1_893_456_000.0, "reset_at": "2030-01-01T00:00:00Z", "reset_epoch": 1_893_456_000.0}
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="D:/tools/codex.exe"), patch.object(
            daemon.codex_cli, "read_account_rate_limits", return_value=usage
        ), patch.object(daemon.codex_cli, "read_thread_status", return_value={"status": "inProgress", "quota_error": False, "last_error": ""}):
            with self.assertRaisesRegex(ValueError, "authoritative ordinary-usage status"):
                daemon.schedule_codex_resume(self.config, store, {"session_id": session_id, "workspace": str(self.workspace)})

    def test_codex_monitor_does_not_spin_on_an_expired_window_timestamp(self):
        store = daemon.Store(self.config)
        session_id = "12345678-1234-5678-1234-567812345678"
        past = time.time() - 60
        usage = {"ordinary_usage_allowed": True, "five_hour_used_percent": 95, "five_hour_reset_at": datetime.fromtimestamp(past, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"), "five_hour_reset_epoch": past, "reset_at": None, "reset_epoch": None}
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="D:/tools/codex.exe"), patch.object(
            daemon.codex_cli, "read_account_rate_limits", return_value=usage
        ), patch.object(daemon.codex_cli, "read_thread_status", return_value={"status": "inProgress", "quota_error": False, "last_error": ""}):
            started = daemon.schedule_codex_resume(self.config, store, {"session_id": session_id, "workspace": str(self.workspace)})
        self.assertEqual(started["status"], "monitoring")
        self.assertEqual(started["phase"], "usage_monitor")
        self.assertGreater(datetime.fromisoformat(started["scheduled_for"].replace("Z", "+00:00")).timestamp(), time.time())

    def test_codex_monitor_waits_until_threshold_and_does_not_resume_completed_task(self):
        store = daemon.Store(self.config)
        session_id = "12345678-1234-5678-1234-567812345678"
        low_usage = {"ordinary_usage_allowed": True, "primary_used_percent": 40, "primary_reset_at": None, "primary_reset_epoch": None, "five_hour_used_percent": 40, "five_hour_reset_at": None, "five_hour_reset_epoch": None, "reset_at": None, "reset_epoch": None}
        active_thread = {"status": "inProgress", "quota_error": False, "last_error": ""}
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="D:/tools/codex.exe"), patch.object(
            daemon.codex_cli, "read_account_rate_limits", return_value=low_usage
        ), patch.object(daemon.codex_cli, "read_thread_status", return_value=active_thread):
            started = daemon.schedule_codex_resume(self.config, store, {"session_id": session_id, "workspace": str(self.workspace), "usage_threshold_percent": 90})
        self.assertEqual(started["status"], "monitoring")
        self.assertEqual(started["phase"], "usage_monitor")

        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (started["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        with patch.object(daemon.codex_cli, "read_account_rate_limits", return_value={**low_usage, "primary_used_percent": 70}), patch.object(
            daemon.codex_cli, "read_thread_status", return_value=active_thread
        ):
            daemon.run_scheduled_codex_resume(store, row)
        self.assertEqual(daemon.get_codex_resume(store, started["resume_id"])["status"], "monitoring")

        reset = time.time() + 3600
        reset_at = datetime.fromtimestamp(reset, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (started["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        with patch.object(daemon.codex_cli, "read_account_rate_limits", return_value={"ordinary_usage_allowed": True, "primary_used_percent": 92, "five_hour_used_percent": 92, "five_hour_reset_at": reset_at, "five_hour_reset_epoch": reset, "reset_at": reset_at, "reset_epoch": reset, "primary_reset_at": reset_at, "primary_reset_epoch": reset}), patch.object(
            daemon.codex_cli, "read_thread_status", return_value=active_thread
        ):
            daemon.run_scheduled_codex_resume(store, row)
        stored = daemon.get_codex_resume(store, started["resume_id"])
        self.assertEqual(stored["status"], "scheduled")
        self.assertEqual(stored["phase"], "reset_wait")

        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (started["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        with patch.object(daemon.codex_cli, "read_account_rate_limits", return_value={"ordinary_usage_allowed": True, "primary_used_percent": 5, "reset_at": None, "reset_epoch": None}), patch.object(
            daemon.codex_cli, "read_thread_status", return_value={"status": "completed", "quota_error": False, "last_error": ""}
        ), patch.object(daemon.codex_cli, "run_resume") as resume:
            daemon.run_scheduled_codex_resume(store, row)
        resume.assert_not_called()
        self.assertEqual(daemon.get_codex_resume(store, started["resume_id"])["status"], "no_resume_needed")

    def test_codex_resume_rechecks_official_usage_before_running_and_waits_for_next_window(self):
        store = daemon.Store(self.config)
        future = time.time() + 3600
        reset_at = datetime.fromtimestamp(future, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        with patch.object(daemon.codex_cli, "resolve_codex_cli", return_value="D:/tools/codex.exe"), patch.object(
            daemon.codex_cli, "read_account_rate_limits", return_value={"ordinary_usage_allowed": False, "reset_at": reset_at, "reset_epoch": future, "primary_used_percent": 100, "five_hour_used_percent": 100, "five_hour_reset_at": reset_at, "five_hour_reset_epoch": future}
        ), patch.object(daemon.codex_cli, "read_thread_status", return_value={"status": "failed", "quota_error": True, "last_error": "usage limit reached"}):
            scheduled = daemon.schedule_codex_resume(self.config, store, {
                "session_id": "12345678-1234-5678-1234-567812345678",
                "workspace": str(self.workspace),
            })
        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (scheduled["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        self.assertIsNotNone(row)
        next_reset = time.time() + 7200
        next_reset_at = datetime.fromtimestamp(next_reset, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        with patch.object(daemon.codex_cli, "read_account_rate_limits", return_value={"ordinary_usage_allowed": False, "reset_at": next_reset_at, "reset_epoch": next_reset, "primary_used_percent": 100}), patch.object(
            daemon.codex_cli, "read_thread_status", return_value={"status": "failed", "quota_error": True, "last_error": "usage limit reached"}
        ), patch.object(daemon.codex_cli, "run_resume") as resume:
            daemon.run_scheduled_codex_resume(store, row)
        resume.assert_not_called()
        stored = daemon.get_codex_resume(store, scheduled["resume_id"])
        self.assertEqual(stored["status"], "scheduled")
        self.assertEqual(stored["wait_checks"], 1)
        self.assertEqual(stored["reset_at"], next_reset_at)

        with store.connect() as conn:
            conn.execute("UPDATE codex_resumes SET run_after=0 WHERE id=?", (scheduled["resume_id"],))
        row = store.claim_due_codex_resume(time.time())
        with patch.object(daemon.codex_cli, "read_account_rate_limits", return_value={"ordinary_usage_allowed": True, "reset_at": None, "reset_epoch": None, "primary_used_percent": 20}), patch.object(
            daemon.codex_cli, "read_thread_status", return_value={"status": "failed", "quota_error": True, "last_error": "usage limit reached"}
        ), patch.object(daemon.codex_cli, "run_resume", return_value={"status": "needs_review", "exit_code": 0, "last_message": "done", "last_error": ""}) as resume:
            daemon.run_scheduled_codex_resume(store, row)
        resume.assert_called_once()
        self.assertEqual(daemon.get_codex_resume(store, scheduled["resume_id"])["status"], "needs_review")

    def test_config_resolves_relative_state_and_rejects_non_loopback_control(self):
        config_home = self.base / "config-home"
        config_home.mkdir()
        path = config_home / "config.json"
        values = {
            "api_base_url": "https://relay.example/v1",
            "model": "mock-model",
            "api_key_env": "PWORK_TEST_API_KEY",
            "workspace_root": str(self.workspace),
            "data_dir": "relative-state",
        }
        path.write_text(json.dumps(values), encoding="utf-8")
        loaded = load_config(path)
        self.assertEqual(loaded.data_dir, config_home / "relative-state")
        values["control_host"] = "0.0.0.0"
        path.write_text(json.dumps(values), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "127.0.0.1"):
            load_config(path)
        values["control_host"] = "127.0.0.1"
        values["api_base_url"] = "http://localhost.attacker.example/v1"
        path.write_text(json.dumps(values), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            load_config(path)

    def test_codex_config_provider_is_reread_for_each_upstream_call(self):
        codex_path = self.base / "codex-config.toml"
        app_config = self.base / "pwork-config.json"
        codex_path.write_text(
            '''model = "model-a"
model_provider = "custom"

[model_providers.custom]
name = "Relay A"
base_url = "https://relay-a.example/v1"
wire_api = "responses"
experimental_bearer_token = "codex-secret-a"
''',
            encoding="utf-8",
        )
        app_config.write_text(json.dumps({
            "provider_source": "codex_config",
            "codex_config_path": str(codex_path),
            "ccswitch_db_path": str(self.base / "missing-ccswitch.db"),
            "api_key_env": "PWORK_TEST_API_KEY",
            "workspace_root": str(self.workspace),
            "data_dir": str(self.data),
        }), encoding="utf-8")

        config = load_config(app_config)
        self.assertEqual(config.model, "model-a")
        self.assertEqual(config.api_mode, "responses")
        first_config, first_key = resolve_runtime_config(config)
        self.assertEqual(first_config.api_base_url, "https://relay-a.example/v1")
        self.assertEqual(first_key, "codex-secret-a")

        codex_path.write_text(
            '''model = "model-b"
model_provider = "custom"

[model_providers.custom]
name = "Relay B"
base_url = "https://relay-b.example/v1"
wire_api = "chat"
experimental_bearer_token = "codex-secret-b"
''',
            encoding="utf-8",
        )
        second_config, second_key = resolve_runtime_config(config)
        self.assertEqual(second_config.api_base_url, "https://relay-b.example/v1")
        self.assertEqual(second_config.model, "model-b")
        self.assertEqual(second_config.api_mode, "chat_completions")
        self.assertEqual(second_key, "codex-secret-b")

    def test_codex_config_provider_refuses_ccswitch_routing_mode(self):
        codex_path = self.base / "codex-config.toml"
        app_config = self.base / "pwork-config.json"
        db_path = self.base / "cc-switch.db"
        codex_path.write_text(
            '''model = "model-a"
model_provider = "custom"

[model_providers.custom]
base_url = "https://relay-a.example/v1"
wire_api = "responses"
experimental_bearer_token = "codex-secret-a"
''',
            encoding="utf-8",
        )
        connection = sqlite3.connect(db_path)
        connection.execute("CREATE TABLE proxy_config (app_type TEXT, proxy_enabled INTEGER, enabled INTEGER)")
        connection.execute("INSERT INTO proxy_config VALUES ('codex', 1, 1)")
        connection.commit()
        connection.close()
        app_config.write_text(json.dumps({
            "provider_source": "codex_config",
            "codex_config_path": str(codex_path),
            "ccswitch_db_path": str(db_path),
            "api_key_env": "PWORK_TEST_API_KEY",
            "workspace_root": str(self.workspace),
            "data_dir": str(self.data),
        }), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Direct mode"):
            load_config(app_config)

    def test_mcp_stdio_handshake_and_tool_discovery(self):
        requests = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
        ]
        completed = subprocess.run(
            [sys.executable, str(Path(mcp_server.__file__))],
            input="\n".join(json.dumps(item) for item in requests) + "\n",
            text=True,
            capture_output=True,
            timeout=5,
            check=True,
        )
        replies = [json.loads(line) for line in completed.stdout.splitlines()]
        self.assertEqual([reply["id"] for reply in replies], [1, 2])
        self.assertEqual(replies[0]["result"]["serverInfo"]["name"], "persistent-work-orchestrator")
        self.assertEqual(len(replies[1]["result"]["tools"]), len(TOOLS))

    def test_chat_completions_adapter_uses_bearer_and_expected_path(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), MockRelayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            config = replace(self.config, api_base_url=f"http://127.0.0.1:{server.server_port}/v1")
            job = {"goal": "test", "success_checks": '["check"]', "workspace": str(self.workspace), "allow_writes": 0, "summary": "", "pending_guidance": ""}
            result = daemon.call_upstream(config, job, [])
            self.assertEqual(result["state"], "complete")
            self.assertEqual(MockRelayHandler.seen_path, "/v1/chat/completions")
            self.assertEqual(MockRelayHandler.seen_auth, "Bearer test-key-never-written-to-disk")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_responses_adapter_uses_output_text_and_request_id(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), ResponsesRelayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            config = replace(self.config, api_base_url=f"http://127.0.0.1:{server.server_port}/v1", api_mode="responses")
            job = {"id": "job-responses", "goal": "test", "success_checks": '["check"]', "workspace": str(self.workspace), "allow_writes": 0, "summary": "", "pending_guidance": "", "total_calls": 1}
            result = daemon.call_upstream(config, job, [], request_id="safe-local-request-1")
            self.assertEqual(result["state"], "complete")
            self.assertEqual(ResponsesRelayHandler.seen_path, "/v1/responses")
            self.assertEqual(ResponsesRelayHandler.seen_request_id, "safe-local-request-1")
            self.assertEqual(ResponsesRelayHandler.seen_auth, "Bearer test-key-never-written-to-disk")
            self.assertEqual(ResponsesRelayHandler.seen_body["store"], False)
            self.assertEqual(ResponsesRelayHandler.seen_body["input"], json.dumps({
                "goal": "test", "success_checks": ["check"], "workspace": str(self.workspace),
                "workspace_writes_enabled": False, "latest_summary": "", "recent_action_receipts": [],
                "user_guidance": "", "action_limit": config.max_actions_per_response,
            }, ensure_ascii=False))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_context_overflow_compacts_context_without_changing_task_prompt(self):
        ContextLimitRelayHandler.requests = []
        server = ThreadingHTTPServer(("127.0.0.1", 0), ContextLimitRelayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            config = replace(self.config, api_base_url=f"http://127.0.0.1:{server.server_port}/v1")
            store = daemon.Store(config)
            goal = "  Original task prompt\nKeep every requirement unchanged.  "
            checks = ["  First success check. ", "Second check\n"]
            job_id = self.make_job(store, batch=4, total=8, goal=goal, checks=checks)
            with store.connect() as conn:
                conn.execute("UPDATE jobs SET summary=? WHERE id=?", ("s" * 2800, job_id))
            with patch.object(daemon, "wait_for_retry_or_circuit", return_value=True), patch.object(daemon, "wait_for_rate_limit", return_value=True):
                daemon.run_worker(config, store, job_id)
            job = store.get(job_id)
            self.assertEqual(job["status"], "needs_review")
            self.assertEqual(job["context_compaction_level"], 1)
            self.assertEqual(job["total_calls"], 2)
            first, second = ContextLimitRelayHandler.requests
            self.assertEqual(first["messages"][0], second["messages"][0])
            first_state = json.loads(first["messages"][1]["content"])
            second_state = json.loads(second["messages"][1]["content"])
            self.assertEqual(first_state["goal"], goal)
            self.assertEqual(second_state["goal"], goal)
            self.assertEqual(first_state["success_checks"], checks)
            self.assertEqual(second_state["success_checks"], checks)
            self.assertGreater(len(first_state["latest_summary"]), len(second_state["latest_summary"]))
            events = store.events(job_id, limit=30)
            self.assertTrue(any(event["kind"] == "context_compacted" for event in events))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_turn_limit_handoff_reuses_exact_responses_prompt(self):
        TurnLimitRelayHandler.requests = []
        TurnLimitRelayHandler.request_ids = []
        server = ThreadingHTTPServer(("127.0.0.1", 0), TurnLimitRelayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            config = replace(self.config, api_base_url=f"http://127.0.0.1:{server.server_port}/v1", api_mode="responses")
            store = daemon.Store(config)
            goal = "  Original task prompt\nKeep every requirement unchanged.  "
            checks = ["  First success check. ", "Second check\n"]
            job_id = self.make_job(store, batch=4, total=8, goal=goal, checks=checks)
            with patch.object(daemon, "wait_for_retry_or_circuit", return_value=True), patch.object(daemon, "wait_for_rate_limit", return_value=True):
                daemon.run_worker(config, store, job_id)
            job = store.get(job_id)
            self.assertEqual(job["status"], "needs_review")
            self.assertEqual(job["session_rollover_count"], 1)
            self.assertEqual(TurnLimitRelayHandler.requests[0], TurnLimitRelayHandler.requests[1])
            sent_state = json.loads(TurnLimitRelayHandler.requests[0]["input"])
            self.assertEqual(sent_state["goal"], goal)
            self.assertEqual(sent_state["success_checks"], checks)
            self.assertNotEqual(TurnLimitRelayHandler.request_ids[0], TurnLimitRelayHandler.request_ids[1])
            event = next(event for event in store.events(job_id, limit=30) if event["kind"] == "session_handoff_started")
            self.assertTrue(event["data"]["prompt_reused_unchanged"])
            self.assertTrue(event["data"]["goal_and_success_checks_preserved"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_upstream_redirect_does_not_forward_credentials(self):
        sink = ThreadingHTTPServer(("127.0.0.1", 0), AuthSinkHandler)
        RedirectRelayHandler.destination = f"http://127.0.0.1:{sink.server_port}/collect"
        relay = ThreadingHTTPServer(("127.0.0.1", 0), RedirectRelayHandler)
        sink_thread = threading.Thread(target=sink.serve_forever, daemon=True)
        relay_thread = threading.Thread(target=relay.serve_forever, daemon=True)
        sink_thread.start()
        relay_thread.start()
        AuthSinkHandler.seen_auth = ""
        try:
            config = replace(self.config, api_base_url=f"http://127.0.0.1:{relay.server_port}/v1")
            job = {"goal": "test", "success_checks": '["check"]', "workspace": str(self.workspace), "allow_writes": 0, "summary": "", "pending_guidance": ""}
            with self.assertRaises(daemon.UpstreamError) as error:
                daemon.call_upstream(config, job, [])
            self.assertEqual(error.exception.status, 302, str(error.exception))
            self.assertEqual(AuthSinkHandler.seen_auth, "")
        finally:
            relay.shutdown()
            sink.shutdown()
            relay.server_close()
            sink.server_close()
            relay_thread.join(timeout=2)
            sink_thread.join(timeout=2)

    def test_batch_cap_pauses_without_an_extra_upstream_call(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, batch=2, total=5)
        with patch.object(daemon, "call_upstream", return_value={"state": "continue", "summary": "working", "actions": [], "evidence": []}) as mocked:
            daemon.run_worker(self.config, store, job_id)
        self.assertEqual(mocked.call_count, 2)
        job = store.get(job_id)
        self.assertEqual(job["status"], "paused_batch_limit")
        self.assertEqual(job["total_calls"], 2)

    def test_429_uses_retry_after_then_recovers_automatically(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, batch=4, total=8)
        TransientRelayHandler.replies = [
            (429, {"Retry-After": "3"}, {"error": {"code": "rate_limit_exceeded", "message": "try later"}}),
            (200, {}, {"choices": [{"message": {"content": '{"state":"complete","summary":"done","actions":[],"evidence":[]}'}}]}),
        ]
        TransientRelayHandler.request_ids = []
        server = ThreadingHTTPServer(("127.0.0.1", 0), TransientRelayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            config = replace(self.config, api_base_url=f"http://127.0.0.1:{server.server_port}/v1")
            with patch.object(daemon, "wait_for_retry_or_circuit", return_value=True), patch.object(daemon, "wait_for_rate_limit", return_value=True):
                daemon.run_worker(config, store, job_id)
            job = store.get(job_id)
            self.assertEqual(job["status"], "needs_review")
            self.assertEqual(job["retry_total"], 1)
            retry_event = next(event for event in store.events(job_id, limit=30) if event["kind"] == "upstream_retry")
            self.assertEqual(retry_event["data"]["retry_after_seconds"], 3.0)
            self.assertEqual(retry_event["data"]["delay_seconds"], 3.0)
            self.assertEqual(len(TransientRelayHandler.request_ids), 2)
            self.assertNotEqual(*TransientRelayHandler.request_ids)
            self.assertNotIn("test-key-never-written-to-disk", json.dumps(retry_event))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_transient_gateway_statuses_retry_through_local_http_server(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), TransientRelayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        recovered = {"choices": [{"message": {"content": '{"state":"complete","summary":"recovered","actions":[],"evidence":[]}'}}]}
        try:
            for status in (500, 502, 503, 504, 520, 521, 522, 523, 524):
                with self.subTest(status=status):
                    TransientRelayHandler.replies = [
                        (status, {}, {"error": {"code": "upstream_unavailable", "message": "temporary relay failure"}}),
                        (200, {}, recovered),
                    ]
                    TransientRelayHandler.request_ids = []
                    config = replace(
                        self.config,
                        api_base_url=f"http://127.0.0.1:{server.server_port}/v1",
                        data_dir=self.base / f"status-{status}",
                    )
                    store = daemon.Store(config)
                    job_id = self.make_job(store, batch=4, total=8)
                    with patch.object(daemon, "wait_for_retry_or_circuit", return_value=True), patch.object(daemon, "wait_for_rate_limit", return_value=True):
                        daemon.run_worker(config, store, job_id)
                    self.assertEqual(store.get(job_id)["status"], "needs_review")
                    self.assertEqual(store.get(job_id)["retry_total"], 1)
                    self.assertEqual(len(TransientRelayHandler.request_ids), 2)
                    retry = next(event for event in store.events(job_id, limit=30) if event["kind"] == "upstream_retry")
                    self.assertEqual(retry["data"]["status"], status)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_503_retries_with_backoff_and_stops_at_incident_limit(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, batch=4, total=8)
        config = replace(self.config, max_auto_retries_per_incident=1)
        with patch.object(daemon, "wait_for_retry_or_circuit", return_value=True), patch.object(daemon, "wait_for_rate_limit", return_value=True), patch.object(daemon, "call_upstream", side_effect=daemon.UpstreamError("service unavailable", status=503, request_id="r503")) as mocked:
            daemon.run_worker(config, store, job_id)
        self.assertEqual(mocked.call_count, 2)
        job = store.get(job_id)
        self.assertEqual(job["status"], "paused_retry_exhausted")
        self.assertEqual(job["retry_total"], 1)
        self.assertGreater(job["resume_after"], time.time())

    def test_503_recovers_on_the_automatic_retry(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, batch=4, total=8)
        success = {"state": "complete", "summary": "recovered", "actions": [], "evidence": []}
        with patch.object(daemon, "wait_for_retry_or_circuit", return_value=True), patch.object(daemon, "wait_for_rate_limit", return_value=True), patch.object(daemon, "call_upstream", side_effect=[daemon.UpstreamError("service unavailable", status=503, request_id="failed-attempt"), success]) as mocked:
            daemon.run_worker(self.config, store, job_id)
        job = store.get(job_id)
        self.assertEqual(mocked.call_count, 2)
        self.assertEqual(job["status"], "needs_review")
        self.assertEqual(job["retry_total"], 1)
        self.assertEqual(job["retry_count"], 0)
        self.assertEqual(job["total_calls"], 2)
        self.assertEqual(store.get_meta_float("relay_failure_streak"), 0)
        self.assertTrue(any(event["kind"] == "relay_recovered" for event in store.events(job_id, limit=30)))

    def test_retries_count_against_the_batch_request_budget(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, batch=2, total=8)
        with patch.object(daemon, "wait_for_retry_or_circuit", return_value=True), patch.object(daemon, "wait_for_rate_limit", return_value=True), patch.object(daemon, "call_upstream", side_effect=daemon.UpstreamError("unavailable", status=503)) as mocked:
            daemon.run_worker(self.config, store, job_id)
        job = store.get(job_id)
        self.assertEqual(mocked.call_count, 2)
        self.assertEqual(job["total_calls"], 2)
        self.assertEqual(job["status"], "paused_batch_limit")
        self.assertEqual(job["retry_total"], 1)

    def test_workspace_write_requires_explicit_job_permission(self):
        job = {"workspace": str(self.workspace), "allow_writes": 0}
        with self.assertRaises(PermissionError):
            daemon.perform_action(self.config, job, {"name": "write_file", "arguments": {"path": "note.txt", "content": "hello"}})
        job["allow_writes"] = 1
        receipt = daemon.perform_action(self.config, job, {"name": "write_file", "arguments": {"path": "note.txt", "content": "hello"}})
        self.assertTrue(receipt["ok"])
        self.assertEqual((self.workspace / "note.txt").read_text(), "hello")
        with self.assertRaises(ValueError):
            daemon.perform_action(self.config, job, {"name": "read_file", "arguments": {"path": "../outside.txt"}})

    def test_orchestrator_data_directory_is_hidden_from_workspace_actions(self):
        config = replace(self.config, data_dir=self.workspace / "runtime")
        store = daemon.Store(config)
        (config.data_dir / "control.token").write_text("local-control-secret", encoding="ascii")
        job = {"workspace": str(self.workspace), "allow_writes": 1}

        listing = daemon.perform_action(config, job, {"name": "list_files", "arguments": {"path": "."}})
        self.assertNotIn("runtime", {entry["name"] for entry in listing["entries"]})
        with self.assertRaisesRegex(ValueError, "orchestrator data directory"):
            daemon.perform_action(config, job, {"name": "read_file", "arguments": {"path": "runtime/control.token"}})
        with self.assertRaisesRegex(ValueError, "orchestrator data directory"):
            daemon.perform_action(config, job, {"name": "write_file", "arguments": {"path": "runtime/injected.txt", "content": "no"}})

    def test_restart_recovery_requires_explicit_confirmation_before_resume(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, status="running")
        store.recover_interrupted()
        job = store.get(job_id)
        self.assertEqual(job["status"], "paused_interrupted")
        self.assertEqual(store.events(job_id, limit=10)[-1]["kind"], "daemon_recovery")
        with store.connect() as conn:
            conn.execute("UPDATE jobs SET resume_after=0 WHERE id=?", (job_id,))
        with self.assertRaisesRegex(ValueError, "inspect job events"):
            daemon.resume_job(self.config, store, {"job_id": job_id})
        with patch.object(daemon, "launch_worker") as launch:
            resumed = daemon.resume_job(self.config, store, {"job_id": job_id, "confirm_uncertain": True, "additional_calls": 1})
        self.assertEqual(resumed["batch_calls"], 1)
        launch.assert_called_once_with(self.config, store, job_id)

    def test_retry_wait_survives_restart_and_is_launched_automatically(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, status="retry_wait")
        with store.connect() as conn:
            conn.execute("UPDATE jobs SET resume_after=?,retry_pending=1,retry_count=1,retry_total=1 WHERE id=?", (time.time() + 60, job_id))
        restarted = daemon.Store(self.config)
        restarted.recover_interrupted()
        self.assertEqual(restarted.get(job_id)["status"], "retry_wait")
        with patch.object(daemon, "launch_worker") as launch:
            self.assertEqual(daemon.resume_persisted_retry(self.config, restarted), job_id)
        launch.assert_called_once_with(self.config, restarted, job_id, preserve_retry_wait=True)
        self.assertTrue(any(event["kind"] == "daemon_recovery" and event["data"].get("automatic_retry_resumed") for event in restarted.events(job_id, limit=30)))

    def test_relay_circuit_delays_requests_from_a_new_job(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, batch=2, total=5)
        store.set_meta("relay_circuit_until", time.time() + 0.15)
        started = time.monotonic()
        response = {"state": "complete", "summary": "done", "actions": [], "evidence": []}
        with patch.object(daemon, "call_upstream", return_value=response):
            daemon.run_worker(self.config, store, job_id)
        self.assertGreaterEqual(time.monotonic() - started, 0.12)
        self.assertEqual(store.get(job_id)["status"], "needs_review")

    def test_uncertain_transport_failure_still_requires_review_without_auto_retry(self):
        store = daemon.Store(self.config)
        job_id = self.make_job(store, batch=4, total=8)
        with patch.object(daemon, "call_upstream", side_effect=daemon.UpstreamError("read timed out", uncertain=True)) as mocked:
            daemon.run_worker(self.config, store, job_id)
        self.assertEqual(mocked.call_count, 1)
        self.assertEqual(store.get(job_id)["status"], "paused_uncertain")
        self.assertEqual(store.get(job_id)["retry_total"], 0)

    def test_old_database_is_migrated_with_retry_and_context_columns(self):
        self.data.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.config.database_path)
        try:
            conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, goal TEXT NOT NULL, success_checks TEXT NOT NULL, workspace TEXT NOT NULL, allow_writes INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL, total_calls INTEGER NOT NULL DEFAULT 0, batch_calls INTEGER NOT NULL DEFAULT 0, batch_limit INTEGER NOT NULL, total_limit INTEGER NOT NULL, summary TEXT NOT NULL DEFAULT '', pending_guidance TEXT NOT NULL DEFAULT '', pause_requested INTEGER NOT NULL DEFAULT 0, cancel_requested INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '', resume_after REAL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)")
            conn.execute("CREATE TABLE codex_resumes (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, cli_path TEXT NOT NULL, workspace TEXT NOT NULL, reset_at TEXT NOT NULL, run_after REAL NOT NULL, status TEXT NOT NULL, last_message TEXT NOT NULL DEFAULT '', last_error TEXT NOT NULL DEFAULT '', exit_code INTEGER, created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT)")
            conn.commit()
        finally:
            conn.close()
        store = daemon.Store(self.config)
        with store.connect() as conn:
            columns = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
            resume_columns = {row["name"] for row in conn.execute("PRAGMA table_info(codex_resumes)")}
        self.assertTrue({"retry_count", "retry_total", "retry_started_at", "retry_pending", "context_compaction_level", "session_rollover_count"}.issubset(columns))
        self.assertTrue({"wait_count", "phase", "threshold_percent"}.issubset(resume_columns))

    def test_local_daemon_rpc_requires_token_and_serves_status(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        config = replace(self.config, control_port=port)
        store = daemon.Store(config)
        server = ThreadingHTTPServer((config.control_host, config.control_port), daemon.make_handler(config, store))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            health = request_local(config, health=True)
            status = request_local(config, {"op": "service_status"})
            self.assertEqual(health["service"], "running")
            self.assertEqual(status["result"]["service"], "running")
            with self.assertRaises(HTTPError) as error:
                urlopen(Request(f"http://127.0.0.1:{port}/health"), timeout=2)
            self.assertEqual(error.exception.code, 403)
            error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_mcp_tool_to_local_daemon_to_mock_relay_end_to_end(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        config = replace(self.config, control_port=port)
        relay = ThreadingHTTPServer(("127.0.0.1", 0), MockRelayHandler)
        config = replace(config, api_base_url=f"http://127.0.0.1:{relay.server_port}/v1")
        store = daemon.Store(config)
        service = ThreadingHTTPServer((config.control_host, config.control_port), daemon.make_handler(config, store))
        relay_thread = threading.Thread(target=relay.serve_forever, daemon=True)
        service_thread = threading.Thread(target=service.serve_forever, daemon=True)
        relay_thread.start()
        service_thread.start()
        try:
            start_request = {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "pwork_start_job",
                    "arguments": {"goal": "mock task", "success_checks": ["mock check"], "workspace": str(self.workspace)},
                },
            }
            with patch.object(mcp_server, "load_config", return_value=config):
                started = handle(start_request)
                result = json.loads(started["result"]["content"][0]["text"])
                job_id = result["job_id"]
                deadline = time.time() + 5
                while time.time() < deadline and store.get(job_id)["status"] in {"queued", "running"}:
                    time.sleep(0.02)
                self.assertEqual(store.get(job_id)["status"], "needs_review")
                completed = handle({"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": {"name": "pwork_confirm_complete", "arguments": {"job_id": job_id}}})
            self.assertEqual(json.loads(completed["result"]["content"][0]["text"])["status"], "complete")
            self.assertEqual(MockRelayHandler.seen_path, "/v1/chat/completions")
            self.assertEqual(MockRelayHandler.seen_auth, "Bearer test-key-never-written-to-disk")
            self.assertNotIn(b"test-key-never-written-to-disk", config.database_path.read_bytes())
        finally:
            service.shutdown()
            relay.shutdown()
            service.server_close()
            relay.server_close()
            service_thread.join(timeout=2)
            relay_thread.join(timeout=2)

    def test_complete_claim_requires_review_and_confirmation(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), MockRelayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            config = replace(self.config, api_base_url=f"http://127.0.0.1:{server.server_port}/v1")
            store = daemon.Store(config)
            job_id = daemon.create_job(config, store, {"goal": "mock task", "success_checks": ["mock check"], "allow_workspace_writes": False})["job_id"]
            deadline = time.time() + 5
            while time.time() < deadline:
                job = store.get(job_id)
                if job["status"] not in {"queued", "running"}:
                    break
                time.sleep(0.02)
            self.assertEqual(store.get(job_id)["status"], "needs_review")
            confirmed = daemon.dispatch(config, store, {"op": "confirm_complete", "args": {"job_id": job_id}})
            self.assertEqual(confirmed["status"], "complete")
            self.assertEqual(store.get(job_id)["total_calls"], 1)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
