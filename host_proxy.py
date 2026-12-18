"""Loopback proxy for host model traffic that bypasses the pwork worker.

The proxy forwards the request body and authorization headers to an upstream
OpenAI-compatible Responses endpoint. It retries only HTTP failures that are
safe enough to retry before any successful response bytes reach the client.
Transport failures and partial streams remain uncertain and are returned to the
host without an automatic replay.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import email.utils
import http.client
import http.server
import json
import math
import os
import random
import secrets
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator


PACKAGE_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = PACKAGE_DIR / "host-proxy.json"
TRANSIENT_HTTP_STATUSES = {429, 500, 502, 503, 504, 520, 521, 522, 523, 524}
HOP_BY_HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
}


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        seconds = float(value.strip())
        return max(0.0, seconds) if math.isfinite(seconds) else None
    except ValueError:
        try:
            parsed = email.utils.parsedate_to_datetime(value.strip())
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=dt.timezone.utc)
            return max(0.0, (parsed - dt.datetime.now(dt.timezone.utc)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return None


@dataclass(frozen=True)
class ProxyConfig:
    config_path: Path
    listen_host: str
    listen_port: int
    local_base_path: str
    upstream_base_url: str
    data_dir: Path
    request_timeout_seconds: int
    max_request_lifetime_seconds: int
    min_request_interval_seconds: int
    max_retries_per_request: int
    retry_base_seconds: int
    retry_max_seconds: int
    retry_jitter_seconds: int
    max_request_body_bytes: int
    max_response_bytes: int
    max_event_rows: int = 1000

    @property
    def database_path(self) -> Path:
        return self.data_dir / "host-proxy.sqlite3"

    @property
    def pid_path(self) -> Path:
        return self.data_dir / "host-proxy.pid"


def load_config(path: str | Path | None = None) -> ProxyConfig:
    config_path = Path(path or os.environ.get("PWORK_HOST_PROXY_CONFIG", DEFAULT_CONFIG)).expanduser().resolve()
    if not config_path.is_file():
        example = config_path.with_name("host-proxy.example.json")
        raise ValueError(f"Config not found: {config_path}. Copy {example} to host-proxy.json and edit it.")
    try:
        raw = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot read config {config_path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError("Proxy config root must be a JSON object")

    def string(name: str, default: str | None = None) -> str:
        value = raw.get(name, default)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be a non-empty string")
        return value.strip()

    def integer(name: str, default: int, low: int, high: int) -> int:
        value = raw.get(name, default)
        if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
            raise ValueError(f"{name} must be an integer from {low} to {high}")
        return value

    listen_host = string("listen_host", "127.0.0.1")
    if listen_host != "127.0.0.1":
        raise ValueError("listen_host must remain 127.0.0.1")
    local_base_path = string("local_base_path", "/v1").rstrip("/") or "/"
    if not local_base_path.startswith("/"):
        raise ValueError("local_base_path must start with '/'")
    upstream_base_url = string("upstream_base_url").rstrip("/")
    parsed = urllib.parse.urlsplit(upstream_base_url)
    try:
        parsed.port
    except ValueError as exc:
        raise ValueError("upstream_base_url must contain a valid port") from exc
    local_upstream = parsed.scheme == "http" and parsed.hostname in {"localhost", "127.0.0.1", "::1"}
    if not ((parsed.scheme == "https" and parsed.hostname) or local_upstream):
        raise ValueError("upstream_base_url must use HTTPS (HTTP is allowed only for loopback test servers)")
    if parsed.query or parsed.fragment or "@" in parsed.netloc:
        raise ValueError("upstream_base_url must not contain query parameters, fragments, or embedded credentials")
    data_value = Path(string("data_dir", "./host-proxy-runtime")).expanduser()
    data_dir = (config_path.parent / data_value).resolve() if not data_value.is_absolute() else data_value.resolve()
    config = ProxyConfig(
        config_path=config_path,
        listen_host=listen_host,
        listen_port=integer("listen_port", 18766, 1024, 65535),
        local_base_path=local_base_path,
        upstream_base_url=upstream_base_url,
        data_dir=data_dir,
        request_timeout_seconds=integer("request_timeout_seconds", 120, 10, 900),
        max_request_lifetime_seconds=integer("max_request_lifetime_seconds", 300, 10, 900),
        min_request_interval_seconds=integer("min_request_interval_seconds", 2, 0, 3600),
        max_retries_per_request=integer("max_retries_per_request", 3, 0, 6),
        retry_base_seconds=integer("retry_base_seconds", 3, 1, 120),
        retry_max_seconds=integer("retry_max_seconds", 30, 1, 600),
        retry_jitter_seconds=integer("retry_jitter_seconds", 1, 0, 30),
        max_request_body_bytes=integer("max_request_body_bytes", 50_000_000, 100_000, 200_000_000),
        max_response_bytes=integer("max_response_bytes", 100_000_000, 1_000_000, 500_000_000),
        max_event_rows=integer("max_event_rows", 1000, 100, 100_000),
    )
    if config.retry_max_seconds < config.retry_base_seconds:
        raise ValueError("retry_max_seconds cannot be below retry_base_seconds")
    return config


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ProxyTransportUncertain(Exception):
    def __init__(self, message: str, *, headers_sent: bool):
        super().__init__(message)
        self.headers_sent = headers_sent


class ProxyState:
    def __init__(self, config: ProxyConfig):
        self.config = config
        config.data_dir.mkdir(parents=True, exist_ok=True)
        with self.connect() as conn:
            conn.executescript(
                """
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    data_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    @contextlib.contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.config.database_path, timeout=20)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def get_float(self, key: str, default: float = 0.0) -> float:
        with self.connect() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        try:
            return float(row[0]) if row else default
        except (TypeError, ValueError):
            return default

    def set_value(self, key: str, value: str | float | int) -> None:
        with self.connect() as conn:
            conn.execute("INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

    def record(self, request_id: str, kind: str, data: dict[str, Any]) -> None:
        clean = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        if len(clean) > 20_000:
            clean = json.dumps({"truncated": True, "preview": clean[:18_000]}, ensure_ascii=False)
        with self.connect() as conn:
            conn.execute("INSERT INTO events(request_id,kind,data_json,created_at) VALUES(?,?,?,?)", (request_id, kind, clean, utc_now()))
            conn.execute(
                "DELETE FROM events WHERE seq NOT IN (SELECT seq FROM events ORDER BY seq DESC LIMIT ?)",
                (self.config.max_event_rows,),
            )

    def recent_events(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute("SELECT seq,request_id,kind,data_json,created_at FROM events ORDER BY seq DESC LIMIT ?", (limit,)).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            item["data"] = json.loads(item.pop("data_json"))
            result.append(item)
        return result


def retry_delay(config: ProxyConfig, retry_number: int, failure_streak: int, retry_after: float | None) -> float:
    if retry_after is not None:
        return max(1.0, retry_after)
    exponent = min(max(retry_number, failure_streak) - 1, 16)
    base = min(float(config.retry_max_seconds), float(config.retry_base_seconds) * (2 ** max(0, exponent)))
    jitter = random.uniform(0.0, float(config.retry_jitter_seconds)) if config.retry_jitter_seconds else 0.0
    return min(float(config.retry_max_seconds), base + jitter)


def upstream_url(config: ProxyConfig, path: str) -> str:
    parsed = urllib.parse.urlsplit(path)
    prefix = config.local_base_path
    if parsed.path == prefix:
        suffix = ""
    elif parsed.path.startswith(prefix + "/"):
        suffix = parsed.path[len(prefix):]
    else:
        raise ValueError(f"request path must stay under {prefix}")
    return config.upstream_base_url + suffix + (("?" + parsed.query) if parsed.query else "")


def request_id_from_headers(headers: Any) -> str:
    for name in ("X-Client-Request-Id", "X-Request-Id", "Request-Id"):
        value = headers.get(name)
        if value and len(value) <= 200:
            return value
    return "pwork-host-" + secrets.token_hex(10)


def response_request_id(headers: Any) -> str | None:
    for name in ("x-request-id", "request-id", "cf-ray"):
        value = headers.get(name)
        if value and len(value) <= 200:
            return value
    return None


class ProxyRuntime:
    def __init__(self, config: ProxyConfig, state: ProxyState):
        self.config = config
        self.state = state
        self.lock = threading.Lock()

    def _wait_for_window(self, deadline: float) -> bool:
        while True:
            now = time.time()
            wait = max(
                self.state.get_float("last_request_epoch") + self.config.min_request_interval_seconds,
                self.state.get_float("relay_circuit_until"),
            ) - now
            if wait <= 0:
                return True
            if now + wait > deadline:
                return False
            time.sleep(min(wait, 1.0))

    def _mark_attempt(self) -> None:
        self.state.set_value("last_request_epoch", time.time())

    def _send_error(self, handler: http.server.BaseHTTPRequestHandler, status: int, body: bytes, headers: Any, attempts: int, uncertain: bool = False) -> None:
        handler.send_response(status)
        for key, value in headers.items():
            lower = key.lower()
            if lower in HOP_BY_HOP_HEADERS or lower == "content-length":
                continue
            if lower in {"set-cookie", "server", "date"}:
                continue
            handler.send_header(key, value)
        handler.send_header("Content-Length", str(len(body)))
        handler.send_header("X-Pwork-Proxy-Attempts", str(attempts))
        if uncertain:
            handler.send_header("X-Pwork-Proxy-Uncertain", "true")
        handler.end_headers()
        handler.wfile.write(body)

    def _forward_success(self, handler: http.server.BaseHTTPRequestHandler, response: Any, attempts: int, stream: bool) -> None:
        if not stream:
            try:
                body = response.read(self.config.max_response_bytes + 1)
            except (urllib.error.URLError, OSError, TimeoutError, http.client.HTTPException) as exc:
                raise ProxyTransportUncertain(str(exc), headers_sent=False) from exc
            if len(body) > self.config.max_response_bytes:
                raise ValueError("upstream response exceeded the configured proxy limit")
            handler.send_response(response.status)
            for key, value in response.headers.items():
                lower = key.lower()
                if lower in HOP_BY_HOP_HEADERS or lower == "content-length":
                    continue
                handler.send_header(key, value)
            handler.send_header("Content-Length", str(len(body)))
            handler.send_header("X-Pwork-Proxy-Attempts", str(attempts))
            handler.end_headers()
            handler.wfile.write(body)
            return

        handler.send_response(response.status)
        has_length = False
        for key, value in response.headers.items():
            lower = key.lower()
            if lower in HOP_BY_HOP_HEADERS:
                continue
            if lower == "content-length":
                has_length = True
            handler.send_header(key, value)
        handler.send_header("X-Pwork-Proxy-Attempts", str(attempts))
        if not has_length:
            handler.send_header("Connection", "close")
            handler.close_connection = True
        handler.end_headers()
        while True:
            try:
                chunk = response.read(64 * 1024)
            except (urllib.error.URLError, OSError, TimeoutError, http.client.HTTPException) as exc:
                raise ProxyTransportUncertain(str(exc), headers_sent=True) from exc
            if not chunk:
                break
            handler.wfile.write(chunk)
            handler.wfile.flush()

    def forward(self, handler: http.server.BaseHTTPRequestHandler, path: str, body: bytes, incoming_headers: Any) -> None:
        request_id = request_id_from_headers(incoming_headers)
        try:
            target = upstream_url(self.config, path)
        except ValueError as exc:
            self._send_error(handler, 404, json.dumps({"error": {"message": str(exc)}}).encode(), {"Content-Type": "application/json"}, 0)
            return
        try:
            decoded = json.loads(body.decode("utf-8")) if body else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            decoded = {}
        stream = bool(isinstance(decoded, dict) and decoded.get("stream"))
        deadline = time.time() + self.config.max_request_lifetime_seconds
        with self.lock:
            failure_streak = int(self.state.get_float("relay_failure_streak"))
            last_error_status = 503
            last_error_headers: Any = {"Content-Type": "application/json"}
            last_error_body = b'{"error":{"message":"upstream unavailable after bounded retries"}}'
            for attempt in range(1, self.config.max_retries_per_request + 2):
                if not self._wait_for_window(deadline):
                    self.state.record(request_id, "proxy_retry_stopped", {"reason": "cooldown or request lifetime exceeded", "attempt": attempt})
                    self._send_error(handler, 503, last_error_body, last_error_headers, attempt - 1)
                    return
                self._mark_attempt()
                request_headers = {}
                for key, value in incoming_headers.items():
                    if key.lower() in HOP_BY_HOP_HEADERS or key.lower() in {"host", "content-length"}:
                        continue
                    request_headers[key] = value
                request_headers["Content-Length"] = str(len(body))
                request_headers["Connection"] = "close"
                request_headers["X-Pwork-Proxy-Request-Id"] = request_id
                request = urllib.request.Request(target, data=body, headers=request_headers, method="POST")
                try:
                    opener = urllib.request.build_opener(NoRedirectHandler())
                    remaining = max(1.0, min(float(self.config.request_timeout_seconds), deadline - time.time()))
                    response = opener.open(request, timeout=remaining)
                except urllib.error.HTTPError as exc:
                    status = int(exc.code)
                    retry_after = parse_retry_after(exc.headers.get("Retry-After"))
                    try:
                        error_body = exc.read(16_384)
                    except OSError:
                        error_body = b''
                    request_response_id = response_request_id(exc.headers)
                    last_error_status, last_error_headers, last_error_body = status, exc.headers, error_body or last_error_body
                    if status not in TRANSIENT_HTTP_STATUSES or attempt > self.config.max_retries_per_request:
                        self.state.record(request_id, "proxy_retry_stopped", {"status": status, "attempt": attempt, "upstream_request_id": request_response_id, "reason": "non-transient or retry limit reached"})
                        self._send_error(handler, status, last_error_body, exc.headers, attempt)
                        exc.close()
                        return
                    failure_streak += 1
                    delay = retry_delay(self.config, attempt, failure_streak, retry_after)
                    circuit_until = time.time() + delay
                    self.state.set_value("relay_failure_streak", failure_streak)
                    self.state.set_value("relay_circuit_until", circuit_until)
                    self.state.record(request_id, "proxy_retry", {"status": status, "attempt": attempt, "delay_seconds": delay, "retry_after_seconds": retry_after, "resume_after": circuit_until, "upstream_request_id": request_response_id})
                    exc.close()
                    if delay > self.config.retry_max_seconds or time.time() + delay >= deadline:
                        self.state.record(request_id, "proxy_retry_stopped", {"status": status, "attempt": attempt, "reason": "Retry-After or request lifetime exceeded"})
                        self._send_error(handler, status, last_error_body, last_error_headers, attempt)
                        return
                    time.sleep(delay)
                    continue
                except (urllib.error.URLError, TimeoutError, OSError) as exc:
                    self.state.record(request_id, "proxy_uncertain", {"attempt": attempt, "error_type": type(exc).__name__, "reason": "transport outcome may be uncertain; request was not replayed"})
                    body_out = json.dumps({"error": {"message": "host proxy could not determine whether the upstream request completed; inspect proxy events before retrying", "type": "uncertain_transport"}}, ensure_ascii=False).encode()
                    self._send_error(handler, 502, body_out, {"Content-Type": "application/json"}, attempt, uncertain=True)
                    return

                try:
                    self.state.set_value("relay_failure_streak", 0)
                    self.state.set_value("relay_circuit_until", 0)
                    self.state.record(request_id, "proxy_success", {"status": int(response.status), "attempt": attempt, "upstream_request_id": response_request_id(response.headers), "stream": stream})
                    self._forward_success(handler, response, attempt, stream)
                except ProxyTransportUncertain as exc:
                    self.state.record(request_id, "proxy_uncertain", {"attempt": attempt, "error_type": type(exc).__name__, "reason": "response transport ended before the proxy could verify completion; request was not replayed", "headers_sent": exc.headers_sent})
                    if not exc.headers_sent:
                        body_out = json.dumps({"error": {"message": "host proxy could not determine whether the upstream response completed; inspect proxy events before retrying", "type": "uncertain_transport"}}, ensure_ascii=False).encode()
                        self._send_error(handler, 502, body_out, {"Content-Type": "application/json"}, attempt, uncertain=True)
                    else:
                        handler.close_connection = True
                except (BrokenPipeError, ConnectionResetError):
                    self.state.record(request_id, "client_disconnected", {"attempt": attempt, "stream": stream})
                except (OSError, ValueError) as exc:
                    self.state.record(request_id, "proxy_response_error", {"attempt": attempt, "error_type": type(exc).__name__, "message": str(exc)[:500], "replay": False})
                finally:
                    response.close()
                return

    def status(self) -> dict[str, Any]:
        return {
            "service": "persistent-work-host-proxy",
            "version": 1,
            "listen": f"{self.config.listen_host}:{self.config.listen_port}{self.config.local_base_path}",
            "upstream_host": urllib.parse.urlsplit(self.config.upstream_base_url).hostname,
            "cooldown_seconds": max(0, int(self.state.get_float("relay_circuit_until") - time.time())),
            "failure_streak": int(self.state.get_float("relay_failure_streak")),
            "max_retries_per_request": self.config.max_retries_per_request,
            "recent_events": self.state.recent_events(10),
        }


class ProxyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    @property
    def runtime(self) -> ProxyRuntime:
        return self.server.runtime  # type: ignore[attr-defined]

    def _json(self, status: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        if self.path == "/health":
            self._json(200, self.runtime.status())
            return
        self._json(404, {"error": "not found"})

    def do_POST(self) -> None:
        if self.path == "/__pwork_proxy__/shutdown":
            self._json(200, {"status": "stopping"})
            threading.Thread(target=self.server.shutdown, daemon=True).start()
            return
        length_header = self.headers.get("Content-Length")
        try:
            length = int(length_header or "-1")
        except ValueError:
            length = -1
        if length < 0 or length > self.runtime.config.max_request_body_bytes:
            self._json(413, {"error": "request body must include a bounded Content-Length"})
            return
        body = self.rfile.read(length)
        if len(body) != length:
            self._json(400, {"error": "request body ended before Content-Length"})
            return
        self.runtime.forward(self, self.path, body, self.headers)


def make_server(config: ProxyConfig, state: ProxyState | None = None) -> http.server.ThreadingHTTPServer:
    runtime = ProxyRuntime(config, state or ProxyState(config))
    server = http.server.ThreadingHTTPServer((config.listen_host, config.listen_port), ProxyHandler)
    server.daemon_threads = True
    server.runtime = runtime  # type: ignore[attr-defined]
    return server


def serve(config: ProxyConfig) -> int:
    config.data_dir.mkdir(parents=True, exist_ok=True)
    server = make_server(config)
    config.pid_path.write_text(str(os.getpid()), encoding="ascii")
    try:
        print(f"persistent-work host proxy listening on {config.listen_host}:{config.listen_port}", flush=True)
        server.serve_forever(poll_interval=0.5)
    finally:
        with contextlib.suppress(FileNotFoundError):
            config.pid_path.unlink()
        server.server_close()
    return 0


def status(config: ProxyConfig) -> int:
    try:
        request = urllib.request.Request(f"http://{config.listen_host}:{config.listen_port}/health")
        with urllib.request.urlopen(request, timeout=3) as response:
            payload = json.loads(response.read().decode("utf-8"))
        if payload.get("service") != "persistent-work-host-proxy":
            raise RuntimeError("the loopback port is occupied by another service")
        print(json.dumps(payload, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"host proxy not reachable: {exc}")
        return 1


def stop(config: ProxyConfig) -> int:
    try:
        request = urllib.request.Request(f"http://{config.listen_host}:{config.listen_port}/__pwork_proxy__/shutdown", data=b"{}", method="POST", headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=3) as response:
            print(response.read().decode("utf-8"))
        return 0
    except Exception as exc:
        print(f"host proxy not reachable: {exc}")
        return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="persistent-work loopback proxy for host Responses traffic")
    parser.add_argument("command", choices=["serve", "status", "stop"])
    parser.add_argument("--config", default=None)
    args = parser.parse_args(argv)
    config = load_config(args.config)
    if args.command == "serve":
        return serve(config)
    if args.command == "status":
        return status(config)
    return stop(config)


if __name__ == "__main__":
    raise SystemExit(main())
