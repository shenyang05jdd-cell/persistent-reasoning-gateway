"""Loopback fault-tolerant gateway for Codex host traffic to third-party API relays.

Forwards requests (GET/POST/PUT/PATCH/DELETE/OPTIONS, streaming SSE & non-streaming)
to the configured upstream relay with:
- Parallel request forwarding (no global lock blocking concurrent streams)
- Automatic retry on 408/429/5xx/520-525/529, relay soft-errors ("no available channel"),
  and connection resets / empty SSE streams before headers are flushed to the client
- Optional multi-upstream failover (`upstream_fallbacks`)
- Persisted cooldown & bounded event log (never persists API keys or request bodies)
"""

from __future__ import annotations

import argparse
import contextlib
import http.client
import http.server
import json
import os
import secrets
import socket
import sqlite3
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Iterator

from common import (
    DEFAULT_DATA_DIR,
    PACKAGE_DIR,
    TRANSIENT_HTTP_STATUSES,
    VERSION,
    NoRedirectHandler,
    atomic_write_text,
    compute_retry_delay,
    extract_retry_after_from_body,
    is_transient_error_text,
    parse_retry_after,
    utc_now,
    validate_api_base_url,
)

DEFAULT_CONFIG = PACKAGE_DIR / "host-proxy.json"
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


@dataclass(frozen=True)
class UpstreamTarget:
    base_url: str
    api_key_env: str | None = None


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
    retry_transport_errors: bool = True
    upstream_fallbacks: tuple[UpstreamTarget, ...] = ()

    @property
    def database_path(self) -> Path:
        return self.data_dir / "host-proxy.sqlite3"

    @property
    def pid_path(self) -> Path:
        return self.data_dir / "host-proxy.pid"

    @property
    def token_path(self) -> Path:
        return self.data_dir / "proxy.token"

    def all_upstreams(self) -> list[UpstreamTarget]:
        return [UpstreamTarget(self.upstream_base_url), *self.upstream_fallbacks]


def _check_no_self_loop(listen_host: str, listen_port: int, upstream_url_value: str) -> None:
    parsed = urllib.parse.urlsplit(upstream_url_value)
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if parsed.hostname in {listen_host, "127.0.0.1", "localhost", "::1"} and listen_port and port == listen_port:
        raise ValueError(
            f"upstream_base_url ({upstream_url_value}) points to the proxy itself ({listen_host}:{listen_port}); "
            "this would cause an infinite request loop."
        )


def _parse_fallbacks(raw_fallbacks: Any, listen_host: str, listen_port: int) -> tuple[UpstreamTarget, ...]:
    if raw_fallbacks is None:
        return ()
    if not isinstance(raw_fallbacks, list):
        raise ValueError("upstream_fallbacks must be a list")
    targets: list[UpstreamTarget] = []
    for item in raw_fallbacks:
        if isinstance(item, str) and item.strip():
            base = validate_api_base_url(item)
            _check_no_self_loop(listen_host, listen_port, base)
            targets.append(UpstreamTarget(base_url=base))
        elif isinstance(item, dict) and isinstance(item.get("base_url"), str):
            base = validate_api_base_url(item["base_url"])
            _check_no_self_loop(listen_host, listen_port, base)
            key_env = item.get("api_key_env")
            if key_env is not None and (not isinstance(key_env, str) or not key_env.strip()):
                raise ValueError("upstream_fallbacks[].api_key_env must be a non-empty string when provided")
            targets.append(UpstreamTarget(base_url=base, api_key_env=key_env.strip() if key_env else None))
        else:
            raise ValueError("Each upstream_fallbacks entry must be a URL string or {base_url, api_key_env?}")
    return tuple(targets)


def load_config(path: str | Path | None = None) -> ProxyConfig:
    config_path = Path(path or os.environ.get("PWORK_HOST_PROXY_CONFIG", DEFAULT_CONFIG)).expanduser().resolve()
    if not config_path.is_file():
        example = config_path.with_name("host-proxy.example.json")
        raise ValueError(
            f"Config not found: {config_path}. Run `python pwork.py proxy-setup` or copy {example} to host-proxy.json."
        )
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
    listen_port = integer("listen_port", 18766, 1024, 65535)
    local_base_path = string("local_base_path", "/v1").rstrip("/") or "/"
    if not local_base_path.startswith("/"):
        raise ValueError("local_base_path must start with '/'")

    upstream_base_url = validate_api_base_url(string("upstream_base_url"))
    _check_no_self_loop(listen_host, listen_port, upstream_base_url)
    fallbacks = _parse_fallbacks(raw.get("upstream_fallbacks"), listen_host, listen_port)

    data_value = Path(string("data_dir", str(DEFAULT_DATA_DIR.parent / "host-proxy-runtime"))).expanduser()
    data_dir = (config_path.parent / data_value).resolve() if not data_value.is_absolute() else data_value.resolve()

    retry_transport_errors = raw.get("retry_transport_errors", True)
    if not isinstance(retry_transport_errors, bool):
        raise ValueError("retry_transport_errors must be a boolean")

    config = ProxyConfig(
        config_path=config_path,
        listen_host=listen_host,
        listen_port=listen_port,
        local_base_path=local_base_path,
        upstream_base_url=upstream_base_url,
        data_dir=data_dir,
        request_timeout_seconds=integer("request_timeout_seconds", 180, 10, 900),
        max_request_lifetime_seconds=integer("max_request_lifetime_seconds", 360, 10, 1800),
        min_request_interval_seconds=integer("min_request_interval_seconds", 0, 0, 3600),
        max_retries_per_request=integer("max_retries_per_request", 5, 0, 15),
        retry_base_seconds=integer("retry_base_seconds", 2, 1, 120),
        retry_max_seconds=integer("retry_max_seconds", 45, 1, 600),
        retry_jitter_seconds=integer("retry_jitter_seconds", 1, 0, 30),
        max_request_body_bytes=integer("max_request_body_bytes", 50_000_000, 100_000, 200_000_000),
        max_response_bytes=integer("max_response_bytes", 100_000_000, 1_000_000, 500_000_000),
        max_event_rows=integer("max_event_rows", 1000, 100, 100_000),
        retry_transport_errors=retry_transport_errors,
        upstream_fallbacks=fallbacks,
    )
    if config.retry_max_seconds < config.retry_base_seconds:
        raise ValueError("retry_max_seconds cannot be below retry_base_seconds")
    return config


def get_proxy_token(config: ProxyConfig) -> str:
    config.data_dir.mkdir(parents=True, exist_ok=True)
    try:
        token = config.token_path.read_text(encoding="ascii").strip()
        if token:
            return token
    except FileNotFoundError:
        pass
    token = secrets.token_urlsafe(32)
    try:
        with config.token_path.open("x", encoding="ascii") as stream:
            stream.write(token)
    except FileExistsError:
        return config.token_path.read_text(encoding="ascii").strip()
    with contextlib.suppress(OSError):
        os.chmod(config.token_path, 0o600)
    return token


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
                PRAGMA synchronous=NORMAL;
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
            conn.execute(
                "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )

    def record(self, request_id: str, kind: str, data: dict[str, Any]) -> None:
        clean = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        if len(clean) > 20_000:
            clean = json.dumps({"truncated": True, "preview": clean[:18_000]}, ensure_ascii=False)
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO events(request_id,kind,data_json,created_at) VALUES(?,?,?,?)",
                (request_id, kind, clean, utc_now()),
            )
            conn.execute(
                "DELETE FROM events WHERE seq NOT IN (SELECT seq FROM events ORDER BY seq DESC LIMIT ?)",
                (self.config.max_event_rows,),
            )

    def recent_events(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT seq,request_id,kind,data_json,created_at FROM events ORDER BY seq DESC LIMIT ?",
                (limit,),
            ).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            item["data"] = json.loads(item.pop("data_json"))
            result.append(item)
        return result


def retry_delay(config: ProxyConfig, retry_number: int, failure_streak: int, retry_after: float | None) -> float:
    return compute_retry_delay(
        retry_number,
        failure_streak,
        config.retry_base_seconds,
        config.retry_max_seconds,
        config.retry_jitter_seconds,
        retry_after,
    )


def upstream_url(base_url: str, local_base_path: str, path: str) -> str:
    parsed = urllib.parse.urlsplit(path)
    prefix = local_base_path
    if parsed.path == prefix:
        suffix = ""
    elif parsed.path.startswith(prefix + "/"):
        suffix = parsed.path[len(prefix):]
    else:
        raise ValueError(f"request path must stay under {prefix}")
    return base_url + suffix + (("?" + parsed.query) if parsed.query else "")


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


def _is_soft_transient_http_error(status: int, error_body: bytes) -> bool:
    """识别中转站把渠道过载/限流包装成 400/403/500 的瞬时错误。"""
    if status in TRANSIENT_HTTP_STATUSES:
        return True
    if status in {400, 403} and error_body:
        text = error_body[:4096].decode("utf-8", errors="ignore")
        return is_transient_error_text(text)
    return False


def _read_stream_chunk(response: Any, size: int = 4096) -> bytes:
    """优先使用 read1 实现 SSE 零缓冲逐包透传，避免 read(64KB) 攒包导致打字机卡顿。"""
    read1 = getattr(response, "read1", None)
    if callable(read1):
        return read1(size)
    return response.read(size)


def _is_transient_stream_first_chunk(chunk: bytes) -> bool:
    """判断 SSE 首包是否为中转站“假 200 瞬时报错”（未产生任何正常输出前可直接重放）。"""
    if not chunk:
        return True
    text = chunk[:4096].decode("utf-8", errors="ignore").strip()
    if not text:
        return False
    lowered = text.lower()
    if any(ok_marker in lowered for ok_marker in ("output_text.delta", "response.created", "response.in_progress", '"choices"', '"delta"')):
        return False
    if '"error"' in lowered or "event: error" in lowered:
        return is_transient_error_text(lowered)
    return False


class ProxyRuntime:
    def __init__(self, config: ProxyConfig, state: ProxyState):
        self.config = config
        self.state = state
        self.lock = threading.Lock()
        self.token = get_proxy_token(config)

    def _wait_for_window(self, deadline: float) -> bool:
        while True:
            now = time.time()
            with self.lock:
                last_epoch = self.state.get_float("last_request_epoch")
                circuit_until = self.state.get_float("relay_circuit_until")
            wait = max(last_epoch + self.config.min_request_interval_seconds, circuit_until) - now
            if wait <= 0:
                return True
            if now + wait > deadline:
                return False
            time.sleep(min(wait, 1.0))

    def _mark_attempt(self) -> None:
        with self.lock:
            self.state.set_value("last_request_epoch", time.time())

    def _record_failure_backoff(self, attempt: int, retry_after: float | None) -> tuple[int, float, float]:
        with self.lock:
            streak = int(self.state.get_float("relay_failure_streak")) + 1
            delay = retry_delay(self.config, attempt, streak, retry_after)
            circuit_until = time.time() + delay
            self.state.set_value("relay_failure_streak", streak)
            self.state.set_value("relay_circuit_until", circuit_until)
        return streak, delay, circuit_until

    def _record_success_clear(self) -> None:
        with self.lock:
            self.state.set_value("relay_failure_streak", 0)
            self.state.set_value("relay_circuit_until", 0)

    def _send_error(
        self,
        handler: http.server.BaseHTTPRequestHandler,
        status: int,
        body: bytes,
        headers: Any,
        attempts: int,
        uncertain: bool = False,
    ) -> None:
        handler.send_response(status)
        for key, value in headers.items():
            lower = key.lower()
            if lower in HOP_BY_HOP_HEADERS or lower in {"content-length", "set-cookie", "server", "date"}:
                continue
            handler.send_header(key, value)
        handler.send_header("Content-Length", str(len(body)))
        handler.send_header("X-Pwork-Proxy-Attempts", str(attempts))
        if uncertain:
            handler.send_header("X-Pwork-Proxy-Uncertain", "true")
        handler.end_headers()
        handler.wfile.write(body)

    def _forward_success(
        self,
        handler: http.server.BaseHTTPRequestHandler,
        response: Any,
        attempts: int,
        stream: bool,
        *,
        first_chunk: bytes | None = None,
    ) -> None:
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
        handler.send_header("Cache-Control", "no-cache")
        handler.send_header("X-Accel-Buffering", "no")
        if not has_length:
            handler.send_header("Connection", "close")
            handler.close_connection = True
        handler.end_headers()
        if first_chunk:
            handler.wfile.write(first_chunk)
            handler.wfile.flush()
        while True:
            try:
                chunk = _read_stream_chunk(response, 4096)
            except (urllib.error.URLError, OSError, TimeoutError, http.client.HTTPException) as exc:
                raise ProxyTransportUncertain(str(exc), headers_sent=True) from exc
            if not chunk:
                break
            handler.wfile.write(chunk)
            handler.wfile.flush()

    def _build_request_headers(self, incoming_headers: Any, body: bytes | None, request_id: str, upstream: UpstreamTarget) -> dict[str, str]:
        request_headers: dict[str, str] = {}
        for key, value in incoming_headers.items():
            lower = key.lower()
            if lower in HOP_BY_HOP_HEADERS or lower in {"host", "content-length", "accept-encoding"}:
                continue
            request_headers[key] = value
        # 使用 identity 防止中转站/Cloudflare 对 SSE 攒包压缩，同时保证软报错文本与 retry_after 能被正确解析
        request_headers["Accept-Encoding"] = "identity"
        if upstream.api_key_env:
            override_key = os.environ.get(upstream.api_key_env, "").strip()
            if override_key:
                request_headers["Authorization"] = f"Bearer {override_key}"
        if body is not None:
            request_headers["Content-Length"] = str(len(body))
        request_headers["Connection"] = "close"
        request_headers["X-Pwork-Proxy-Request-Id"] = request_id
        return request_headers

    def forward(
        self,
        handler: http.server.BaseHTTPRequestHandler,
        path: str,
        body: bytes | None,
        incoming_headers: Any,
        *,
        method: str = "POST",
    ) -> None:
        request_id = request_id_from_headers(incoming_headers)
        upstreams = self.config.all_upstreams()
        try:
            upstream_url(upstreams[0].base_url, self.config.local_base_path, path)
        except ValueError as exc:
            self._send_error(
                handler,
                404,
                json.dumps({"error": {"message": str(exc)}}).encode(),
                {"Content-Type": "application/json"},
                0,
            )
            return

        stream = False
        if body:
            try:
                decoded = json.loads(body.decode("utf-8"))
                stream = bool(isinstance(decoded, dict) and decoded.get("stream"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                stream = False

        deadline = time.time() + self.config.max_request_lifetime_seconds
        last_error_status = 503
        last_error_headers: Any = {"Content-Type": "application/json"}
        last_error_body = b'{"error":{"message":"upstream unavailable after bounded retries"}}'
        max_attempts = self.config.max_retries_per_request + 1

        for attempt in range(1, max_attempts + 1):
            # 第 1 次走主中转站；若配置了 upstream_fallbacks，重试时自动轮换备用中转站
            upstream = upstreams[(attempt - 1) % len(upstreams)]
            target = upstream_url(upstream.base_url, self.config.local_base_path, path)
            upstream_host = urllib.parse.urlsplit(upstream.base_url).hostname

            if not self._wait_for_window(deadline):
                self.state.record(request_id, "proxy_retry_stopped", {"reason": "cooldown or request lifetime exceeded", "attempt": attempt})
                self._send_error(handler, last_error_status, last_error_body, last_error_headers, attempt - 1)
                return

            self._mark_attempt()
            request_headers = self._build_request_headers(incoming_headers, body, request_id, upstream)
            request = urllib.request.Request(target, data=body, headers=request_headers, method=method)

            try:
                opener = urllib.request.build_opener(NoRedirectHandler())
                remaining = max(1.0, min(float(self.config.request_timeout_seconds), deadline - time.time()))
                response = opener.open(request, timeout=remaining)
            except urllib.error.HTTPError as exc:
                status = int(exc.code)
                try:
                    error_body = exc.read(16_384)
                except OSError:
                    error_body = b""
                retry_after = parse_retry_after(exc.headers.get("Retry-After"))
                if retry_after is None:
                    retry_after = extract_retry_after_from_body(error_body)
                request_response_id = response_request_id(exc.headers)
                last_error_status = status
                last_error_headers = exc.headers
                last_error_body = error_body or last_error_body
                exc.close()

                retryable = _is_soft_transient_http_error(status, error_body)
                if not retryable or attempt >= max_attempts:
                    self.state.record(
                        request_id,
                        "proxy_retry_stopped",
                        {
                            "status": status,
                            "attempt": attempt,
                            "upstream_host": upstream_host,
                            "upstream_request_id": request_response_id,
                            "reason": "non-transient or retry limit reached",
                        },
                    )
                    self._send_error(handler, status, last_error_body, last_error_headers, attempt)
                    return

                # 如果有备用上游且当前刚失败，立即短退避切换到下一个备用站
                has_fallback = len(upstreams) > 1
                effective_retry_after = min(retry_after, 2.0) if (has_fallback and retry_after is not None) else retry_after
                _, delay, circuit_until = self._record_failure_backoff(attempt, effective_retry_after)
                if has_fallback and attempt < len(upstreams):
                    delay = min(delay, 2.0)
                self.state.record(
                    request_id,
                    "proxy_retry",
                    {
                        "status": status,
                        "attempt": attempt,
                        "upstream_host": upstream_host,
                        "delay_seconds": delay,
                        "retry_after_seconds": retry_after,
                        "resume_after": circuit_until,
                        "upstream_request_id": request_response_id,
                    },
                )
                if delay > self.config.retry_max_seconds or time.time() + delay >= deadline:
                    self.state.record(
                        request_id,
                        "proxy_retry_stopped",
                        {"status": status, "attempt": attempt, "reason": "Retry-After or request lifetime exceeded"},
                    )
                    self._send_error(handler, status, last_error_body, last_error_headers, attempt)
                    return
                time.sleep(delay)
                continue
            except (urllib.error.URLError, TimeoutError, OSError, ssl.SSLError, http.client.HTTPException) as exc:
                # 建连阶段失败、TLS 抖动、或启用了传输层瞬断重试时允许有界重试；耗尽后仍标 uncertain
                reason_obj = getattr(exc, "reason", exc)
                definite_pre_send = isinstance(reason_obj, (ConnectionRefusedError, socket.gaierror, ssl.SSLError))
                can_retry_transport = (self.config.retry_transport_errors or definite_pre_send) and attempt < max_attempts
                if can_retry_transport:
                    _, delay, circuit_until = self._record_failure_backoff(attempt, None)
                    if len(upstreams) > 1 and attempt < len(upstreams):
                        delay = min(delay, 1.5)
                    if time.time() + delay < deadline:
                        self.state.record(
                            request_id,
                            "proxy_retry",
                            {
                                "attempt": attempt,
                                "upstream_host": upstream_host,
                                "error_type": type(exc).__name__,
                                "delay_seconds": delay,
                                "resume_after": circuit_until,
                                "reason": "transient transport/connect error before response headers",
                            },
                        )
                        time.sleep(delay)
                        continue

                self.state.record(
                    request_id,
                    "proxy_uncertain",
                    {
                        "attempt": attempt,
                        "upstream_host": upstream_host,
                        "error_type": type(exc).__name__,
                        "reason": "transport outcome may be uncertain or retries exhausted",
                    },
                )
                body_out = json.dumps(
                    {
                        "error": {
                            "message": f"host proxy upstream transport failure ({type(exc).__name__}); inspect proxy events",
                            "type": "uncertain_transport",
                        }
                    },
                    ensure_ascii=False,
                ).encode()
                self._send_error(handler, 502, body_out, {"Content-Type": "application/json"}, attempt, uncertain=True)
                return

            # 收到上游 2xx 响应：若是流式响应，先偷看第一帧，拦截中转站“假 200 空流/通道过载错误帧”
            content_type = (response.headers.get("Content-Type") or "").lower()
            is_stream_response = stream or ("text/event-stream" in content_type)
            first_chunk: bytes | None = None
            if is_stream_response:
                try:
                    first_chunk = _read_stream_chunk(response, 4096)
                except (urllib.error.URLError, OSError, TimeoutError, http.client.HTTPException) as exc:
                    response.close()
                    if self.config.retry_transport_errors and attempt < max_attempts:
                        _, delay, circuit_until = self._record_failure_backoff(attempt, None)
                        if time.time() + delay < deadline:
                            self.state.record(
                                request_id,
                                "proxy_retry",
                                {
                                    "attempt": attempt,
                                    "upstream_host": upstream_host,
                                    "error_type": type(exc).__name__,
                                    "delay_seconds": delay,
                                    "reason": "stream disconnected before first byte",
                                },
                            )
                            time.sleep(delay)
                            continue
                    self.state.record(request_id, "proxy_uncertain", {"attempt": attempt, "error_type": type(exc).__name__, "headers_sent": False})
                    body_out = json.dumps({"error": {"message": "upstream stream closed before first byte", "type": "uncertain_transport"}}).encode()
                    self._send_error(handler, 502, body_out, {"Content-Type": "application/json"}, attempt, uncertain=True)
                    return

                if _is_transient_stream_first_chunk(first_chunk) and attempt < max_attempts:
                    response.close()
                    retry_after = extract_retry_after_from_body(first_chunk)
                    _, delay, circuit_until = self._record_failure_backoff(attempt, retry_after)
                    if time.time() + delay < deadline:
                        self.state.record(
                            request_id,
                            "proxy_retry",
                            {
                                "status": int(response.status),
                                "attempt": attempt,
                                "upstream_host": upstream_host,
                                "delay_seconds": delay,
                                "reason": "empty or transient error SSE first chunk intercepted before headers sent",
                            },
                        )
                        time.sleep(delay)
                        continue
                    # 重试耗尽：把最后收到的内容原样透传回去
                    self._send_error(handler, 503, first_chunk or last_error_body, {"Content-Type": "application/json"}, attempt)
                    return

            try:
                self._record_success_clear()
                self.state.record(
                    request_id,
                    "proxy_success",
                    {
                        "status": int(response.status),
                        "attempt": attempt,
                        "upstream_host": upstream_host,
                        "upstream_request_id": response_request_id(response.headers),
                        "stream": is_stream_response,
                    },
                )
                self._forward_success(handler, response, attempt, is_stream_response, first_chunk=first_chunk)
            except ProxyTransportUncertain as exc:
                self.state.record(
                    request_id,
                    "proxy_uncertain",
                    {
                        "attempt": attempt,
                        "upstream_host": upstream_host,
                        "error_type": type(exc).__name__,
                        "reason": "response transport ended before completion; not replayed",
                        "headers_sent": exc.headers_sent,
                    },
                )
                if not exc.headers_sent:
                    body_out = json.dumps(
                        {
                            "error": {
                                "message": "host proxy could not determine whether the upstream response completed",
                                "type": "uncertain_transport",
                            }
                        },
                        ensure_ascii=False,
                    ).encode()
                    self._send_error(handler, 502, body_out, {"Content-Type": "application/json"}, attempt, uncertain=True)
                else:
                    handler.close_connection = True
            except (BrokenPipeError, ConnectionResetError):
                self.state.record(request_id, "client_disconnected", {"attempt": attempt, "stream": is_stream_response})
            except (OSError, ValueError) as exc:
                self.state.record(
                    request_id,
                    "proxy_response_error",
                    {"attempt": attempt, "error_type": type(exc).__name__, "message": str(exc)[:500], "replay": False},
                )
            finally:
                response.close()
            return

    def reload_upstream(self, new_upstream_base_url: str, *, persist: bool = True) -> dict[str, Any]:
        """热更新上游中转站地址（零重启、立即清除旧站熔断冷却，并可选持久化到 host-proxy.json）。"""
        validated = validate_api_base_url(new_upstream_base_url)
        with self.lock:
            _check_no_self_loop(self.config.listen_host, self.config.listen_port, validated)
            previous = self.config.upstream_base_url
            if previous != validated:
                self.config = replace(self.config, upstream_base_url=validated)
                self.state.set_value("relay_failure_streak", 0)
                self.state.set_value("relay_circuit_until", 0)
                self.state.record(
                    "pwork-reload",
                    "proxy_upstream_reloaded",
                    {
                        "previous_host": urllib.parse.urlsplit(previous).hostname,
                        "new_host": urllib.parse.urlsplit(validated).hostname,
                    },
                )
            cfg_path = self.config.config_path
        if persist and previous != validated and cfg_path.is_file():
            try:
                raw = json.loads(cfg_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    raw["upstream_base_url"] = validated
                    atomic_write_text(cfg_path, json.dumps(raw, ensure_ascii=False, indent=2) + "\n")
            except (OSError, json.JSONDecodeError):
                pass
        return {
            "reloaded": previous != validated,
            "previous_upstream": previous,
            "upstream_base_url": validated,
        }

    def status(self) -> dict[str, Any]:
        with self.lock:
            cfg = self.config
        return {
            "service": "persistent-work-host-proxy",
            "version": VERSION,
            "listen": f"{cfg.listen_host}:{cfg.listen_port}{cfg.local_base_path}",
            "upstream_base_url": cfg.upstream_base_url,
            "upstream_host": urllib.parse.urlsplit(cfg.upstream_base_url).hostname,
            "fallback_count": len(cfg.upstream_fallbacks),
            "cooldown_seconds": max(0, int(self.state.get_float("relay_circuit_until") - time.time())),
            "failure_streak": int(self.state.get_float("relay_failure_streak")),
            "max_retries_per_request": cfg.max_retries_per_request,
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

    def _read_chunked_body(self, max_bytes: int) -> bytes:
        chunks: list[bytes] = []
        total = 0
        while True:
            size_line = self.rfile.readline(1024)
            if not size_line:
                raise ValueError("chunked request ended unexpectedly")
            size_str = size_line.split(b";", 1)[0].strip()
            try:
                chunk_size = int(size_str, 16)
            except ValueError as exc:
                raise ValueError("invalid chunk size header") from exc
            if chunk_size == 0:
                while True:
                    trailer = self.rfile.readline(1024)
                    if not trailer or trailer in (b"\r\n", b"\n"):
                        break
                break
            total += chunk_size
            if total > max_bytes:
                raise OverflowError("chunked request body exceeded configured limit")
            data = self.rfile.read(chunk_size)
            if len(data) != chunk_size:
                raise ValueError("chunked request body truncated")
            chunks.append(data)
            self.rfile.read(2)  # trailing CRLF
        return b"".join(chunks)

    def _read_body(self) -> bytes | None:
        transfer_encoding = (self.headers.get("Transfer-Encoding") or "").lower()
        if "chunked" in transfer_encoding:
            return self._read_chunked_body(self.runtime.config.max_request_body_bytes)
        length_header = self.headers.get("Content-Length")
        if length_header is None:
            return None
        try:
            length = int(length_header)
        except ValueError as exc:
            raise ValueError("invalid Content-Length header") from exc
        if length < 0 or length > self.runtime.config.max_request_body_bytes:
            raise OverflowError("request body exceeds configured max_request_body_bytes")
        body = self.rfile.read(length)
        if len(body) != length:
            raise ValueError("request body ended before Content-Length")
        return body

    def _proxy(self, method: str) -> None:
        try:
            body = self._read_body()
        except OverflowError as exc:
            self._json(413, {"error": str(exc)})
            return
        except ValueError as exc:
            self._json(400, {"error": str(exc)})
            return
        self.runtime.forward(self, self.path, body, self.headers, method=method)

    def do_GET(self) -> None:
        if self.path == "/health":
            self._json(200, self.runtime.status())
            return
        self._proxy("GET")

    def do_POST(self) -> None:
        if self.path == "/__pwork_proxy__/shutdown":
            token = self.headers.get("X-Pwork-Proxy-Token", "")
            if not secrets.compare_digest(token, self.runtime.token):
                self._json(403, {"error": "forbidden"})
                return
            self._json(200, {"status": "stopping"})
            threading.Thread(target=self.server.shutdown, daemon=True).start()
            return
        if self.path == "/__pwork_proxy__/reload":
            token = self.headers.get("X-Pwork-Proxy-Token", "")
            if not secrets.compare_digest(token, self.runtime.token):
                self._json(403, {"error": "forbidden"})
                return
            try:
                body = self._read_body() or b"{}"
                payload = json.loads(body.decode("utf-8"))
                new_upstream = payload.get("upstream_base_url")
                if not isinstance(new_upstream, str) or not new_upstream.strip():
                    raise ValueError("upstream_base_url must be a non-empty string")
                persist = bool(payload.get("persist", True))
                result = self.runtime.reload_upstream(new_upstream, persist=persist)
                self._json(200, {"ok": True, **result})
            except Exception as exc:
                self._json(400, {"ok": False, "error": f"{type(exc).__name__}: {str(exc)[:500]}"})
            return
        self._proxy("POST")

    def do_PUT(self) -> None:
        self._proxy("PUT")

    def do_PATCH(self) -> None:
        self._proxy("PATCH")

    def do_DELETE(self) -> None:
        self._proxy("DELETE")

    def do_OPTIONS(self) -> None:
        self._proxy("OPTIONS")


def make_server(config: ProxyConfig, state: ProxyState | None = None) -> http.server.ThreadingHTTPServer:
    runtime = ProxyRuntime(config, state or ProxyState(config))
    server = http.server.ThreadingHTTPServer((config.listen_host, config.listen_port), ProxyHandler)
    server.daemon_threads = True
    server.runtime = runtime  # type: ignore[attr-defined]
    return server


def serve(config: ProxyConfig) -> int:
    config.data_dir.mkdir(parents=True, exist_ok=True)
    get_proxy_token(config)
    server = make_server(config)
    config.pid_path.write_text(str(os.getpid()), encoding="ascii")
    try:
        print(f"persistent-work host proxy v{VERSION} listening on {config.listen_host}:{config.listen_port}", flush=True)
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
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        print(f"host proxy not reachable: {exc}")
        return 1


def reload_running_proxy(config: ProxyConfig, new_upstream_base_url: str, *, persist: bool = True, timeout: float = 3.0) -> dict[str, Any]:
    """向正在运行的 host_proxy 发送热更新请求，零中断切换上游中转站。"""
    token = get_proxy_token(config)
    body = json.dumps({"upstream_base_url": new_upstream_base_url, "persist": persist}).encode("utf-8")
    request = urllib.request.Request(
        f"http://{config.listen_host}:{config.listen_port}/__pwork_proxy__/reload",
        data=body,
        method="POST",
        headers={"Content-Type": "application/json", "X-Pwork-Proxy-Token": token},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def stop(config: ProxyConfig) -> int:
    try:
        token = get_proxy_token(config)
        request = urllib.request.Request(
            f"http://{config.listen_host}:{config.listen_port}/__pwork_proxy__/shutdown",
            data=b"{}",
            method="POST",
            headers={"Content-Type": "application/json", "X-Pwork-Proxy-Token": token},
        )
        with urllib.request.urlopen(request, timeout=3) as response:
            print(response.read().decode("utf-8"))
        return 0
    except Exception as exc:
        print(f"host proxy not reachable: {exc}")
        return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="persistent-work loopback gateway for Codex relay traffic")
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
