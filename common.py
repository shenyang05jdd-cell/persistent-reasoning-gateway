"""Shared configuration, retry helpers, local control auth, and Codex config parsing."""

from __future__ import annotations

import datetime as dt
import email.utils
import json
import math
import os
import random
import re
import secrets
import socket
import sqlite3
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10 fallback via optional tomli package.
    try:
        import tomli as tomllib  # type: ignore[no-redef]
    except ModuleNotFoundError:
        tomllib = None  # type: ignore[assignment]


VERSION = "2.2.0"
PACKAGE_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = PACKAGE_DIR / "config.json"
DEFAULT_PROXY_CONFIG = PACKAGE_DIR / "host-proxy.json"
DEFAULT_DATA_DIR = Path.home() / ".persistent-work" / "runtime"

# 覆盖中转站常见瞬时故障：408 超时、429 限流、5xx 网关/服务端错误、Cloudflare 520-525、529 过载
TRANSIENT_HTTP_STATUSES = {408, 429, 500, 502, 503, 504, 520, 521, 522, 523, 524, 525, 529}

# 中转站常把上游通道故障包装成 HTTP 400/500/200 错误文本
TRANSIENT_ERROR_TOKENS = (
    "no available channel",
    "no available distributor",
    "channel is not available",
    "upstream_error",
    "upstream error",
    "bad gateway",
    "service unavailable",
    "gateway timeout",
    "temporarily unavailable",
    "overloaded",
    "server is busy",
    "rate limit",
    "too many requests",
    "try again later",
    "please retry",
    "connection reset",
    "eof",
    "当前分组负载已饱和",
    "无可用渠道",
    "上游负载",
    "请求过于频繁",
    "请稍后重试",
)

_RETRY_AFTER_RE = re.compile(
    r"(?:retry[_\s-]*after|try again in|wait|请在|等待)\s*[:=]?\s*(\d+(?:\.\d+)?)\s*(?:s|sec|secs|second|seconds|秒)?",
    re.IGNORECASE,
)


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


def extract_retry_after_from_body(body: bytes | str | None) -> float | None:
    """从中转站 JSON 或文本错误体里提取建议重试秒数（很多中转站不返回 Retry-After Header）。"""
    if not body:
        return None
    text = body.decode("utf-8", errors="ignore") if isinstance(body, (bytes, bytearray)) else str(body)
    text = text[:8192]
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict):
        for container in (payload, payload.get("error") if isinstance(payload.get("error"), dict) else {}):
            for key in ("retry_after", "retryAfter", "retry_after_seconds"):
                val = container.get(key)
                if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val)):
                    return max(0.0, float(val))
                if isinstance(val, str):
                    parsed = parse_retry_after(val)
                    if parsed is not None:
                        return parsed
            msg = container.get("message")
            if isinstance(msg, str):
                match = _RETRY_AFTER_RE.search(msg)
                if match:
                    try:
                        return max(0.0, float(match.group(1)))
                    except ValueError:
                        pass
    match = _RETRY_AFTER_RE.search(text)
    if match:
        try:
            return max(0.0, float(match.group(1)))
        except ValueError:
            pass
    return None


def is_transient_error_text(text: str) -> bool:
    candidates = [text]
    if "\\u" in text or text.lstrip().startswith("{"):
        try:
            parsed = json.loads(text)
            candidates.append(json.dumps(parsed, ensure_ascii=False))
        except (json.JSONDecodeError, TypeError):
            pass
    for item in candidates:
        lowered = item.lower()
        if any(token in lowered for token in TRANSIENT_ERROR_TOKENS):
            return True
    return False


def compute_retry_delay(
    retry_number: int,
    failure_streak: int,
    retry_base: int | float,
    retry_max: int | float,
    retry_jitter: int | float,
    retry_after: float | None,
) -> float:
    if retry_after is not None:
        return max(1.0, retry_after)
    exponent = min(max(retry_number, failure_streak) - 1, 16)
    delay = min(float(retry_max), float(retry_base) * (2 ** max(0, exponent)))
    jitter = random.uniform(0.0, float(retry_jitter)) if retry_jitter else 0.0
    return min(float(retry_max), delay + jitter)


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class Config:
    config_path: Path
    api_base_url: str
    api_mode: str
    model: str
    api_key_env: str
    workspace_root: Path | None
    data_dir: Path
    request_timeout_seconds: int
    min_request_interval_seconds: int
    auto_retry_transient: bool
    max_auto_retries_per_incident: int
    max_auto_retries_per_job: int
    retry_base_seconds: int
    retry_max_seconds: int
    retry_jitter_seconds: int
    default_calls_per_batch: int
    max_calls_per_batch: int
    default_total_calls_per_job: int
    max_total_calls_per_job: int
    max_actions_per_response: int
    max_action_output_chars: int
    control_host: str
    control_port: int
    provider_source: str = "manual"
    codex_config_path: Path | None = None
    ccswitch_db_path: Path | None = None
    auto_attach_host_proxy: bool = False
    host_proxy_config_path: Path | None = None

    @property
    def database_path(self) -> Path:
        return self.data_dir / "jobs.sqlite3"

    @property
    def token_path(self) -> Path:
        return self.data_dir / "control.token"

    @property
    def log_path(self) -> Path:
        return self.data_dir / "daemon.log"


def default_config_dict() -> dict[str, Any]:
    return {
        "provider_source": "codex_config",
        "codex_config_path": "~/.codex/config.toml",
        "ccswitch_db_path": "~/.cc-switch/cc-switch.db",
        "api_key_env": "PWORK_API_KEY",
        "workspace_root": "*",
        "data_dir": str(DEFAULT_DATA_DIR),
        "request_timeout_seconds": 180,
        "min_request_interval_seconds": 3,
        "auto_retry_transient": True,
        "max_auto_retries_per_incident": 6,
        "max_auto_retries_per_job": 30,
        "retry_base_seconds": 5,
        "retry_max_seconds": 180,
        "retry_jitter_seconds": 3,
        "default_calls_per_batch": 12,
        "max_calls_per_batch": 50,
        "default_total_calls_per_job": 60,
        "max_total_calls_per_job": 200,
        "max_actions_per_response": 8,
        "max_action_output_chars": 12000,
        "control_host": "127.0.0.1",
        "control_port": 18765,
        "auto_attach_host_proxy": True,
        "host_proxy_config_path": str(DEFAULT_PROXY_CONFIG.as_posix()),
    }


def load_config(path: str | Path | None = None) -> Config:
    explicit = path is not None or bool(os.environ.get("PWORK_CONFIG"))
    config_path = Path(path or os.environ.get("PWORK_CONFIG", DEFAULT_CONFIG)).expanduser().resolve()
    if config_path.is_file():
        try:
            raw = json.loads(config_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"Cannot read config {config_path}: {exc}") from exc
        if not isinstance(raw, dict):
            raise ValueError("Config root must be a JSON object")
    elif not explicit:
        # 零配置开箱即用：未创建 config.json 时自动使用默认配置
        raw = default_config_dict()
    else:
        example = config_path.with_name("config.example.json")
        raise ValueError(f"Config not found: {config_path}. Copy {example} to config.json or run `python pwork.py init`.")

    provider_source = raw.get("provider_source", "manual" if raw.get("api_base_url") else "codex_config")
    if not isinstance(provider_source, str) or provider_source not in {"manual", "codex_config"}:
        raise ValueError("provider_source must be 'manual' or 'codex_config'")

    api_key_env = str(raw.get("api_key_env", "PWORK_API_KEY")).strip()
    if not api_key_env or not api_key_env.replace("_", "").isalnum() or api_key_env[0].isdigit():
        raise ValueError("api_key_env must be a valid environment variable name")

    base = str(raw.get("api_base_url", "")).strip().rstrip("/")
    model = str(raw.get("model", "")).strip()
    if provider_source == "manual":
        if not base or not model:
            raise ValueError("Config fields 'api_base_url' and 'model' must be non-empty strings in manual mode")
        validate_api_base_url(base)

    api_mode = raw.get("api_mode", "responses" if provider_source == "codex_config" else "chat_completions")
    if not isinstance(api_mode, str) or api_mode not in {"chat_completions", "responses"}:
        raise ValueError("api_mode must be 'chat_completions' or 'responses'")

    codex_config_path = None
    ccswitch_db_path = None
    if provider_source == "codex_config":
        config_value = raw.get("codex_config_path", "~/.codex/config.toml")
        if not isinstance(config_value, str) or not config_value.strip():
            raise ValueError("codex_config_path must be a non-empty path")
        candidate = Path(config_value).expanduser()
        codex_config_path = (config_path.parent / candidate).resolve() if not candidate.is_absolute() else candidate.resolve()
        db_value = raw.get("ccswitch_db_path", "~/.cc-switch/cc-switch.db")
        if not isinstance(db_value, str) or not db_value.strip():
            raise ValueError("ccswitch_db_path must be a non-empty path")
        db_candidate = Path(db_value).expanduser()
        ccswitch_db_path = (config_path.parent / db_candidate).resolve() if not db_candidate.is_absolute() else db_candidate.resolve()

    ws_raw = raw.get("workspace_root", "*")
    if not isinstance(ws_raw, str) or not ws_raw.strip():
        raise ValueError("Config field 'workspace_root' must be a non-empty string or '*'")
    workspace_root = None if ws_raw.strip() == "*" else Path(ws_raw).expanduser().resolve()

    data_raw = raw.get("data_dir", str(DEFAULT_DATA_DIR))
    if not isinstance(data_raw, str) or not data_raw.strip():
        raise ValueError("data_dir must be a non-empty path")
    data_value = Path(data_raw).expanduser()
    data_dir = (config_path.parent / data_value).resolve() if not data_value.is_absolute() else data_value.resolve()

    def integer(key: str, default: int, minimum: int, maximum: int) -> int:
        value = raw.get(key, default)
        if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
            raise ValueError(f"{key} must be an integer from {minimum} to {maximum}")
        return value

    auto_retry_transient = raw.get("auto_retry_transient", True)
    if not isinstance(auto_retry_transient, bool):
        raise ValueError("auto_retry_transient must be a boolean")

    if raw.get("control_host", "127.0.0.1") != "127.0.0.1":
        raise ValueError("control_host must remain 127.0.0.1; the control API is local-only")

    max_calls_per_batch = integer("max_calls_per_batch", 50, 1, 100)
    default_calls_per_batch = integer("default_calls_per_batch", min(12, max_calls_per_batch), 1, 100)
    max_total_calls_per_job = integer("max_total_calls_per_job", 200, 1, 500)
    default_total_calls_per_job = integer("default_total_calls_per_job", min(60, max_total_calls_per_job), 1, 500)

    auto_attach_host_proxy = raw.get("auto_attach_host_proxy", True if provider_source == "codex_config" and DEFAULT_PROXY_CONFIG.is_file() else False)
    if not isinstance(auto_attach_host_proxy, bool):
        raise ValueError("auto_attach_host_proxy must be a boolean")

    proxy_cfg_raw = raw.get("host_proxy_config_path")
    if isinstance(proxy_cfg_raw, str) and proxy_cfg_raw.strip():
        p_cand = Path(proxy_cfg_raw).expanduser()
        host_proxy_config_path = (config_path.parent / p_cand).resolve() if not p_cand.is_absolute() else p_cand.resolve()
    else:
        host_proxy_config_path = DEFAULT_PROXY_CONFIG

    config = Config(
        config_path=config_path,
        api_base_url=base,
        api_mode=api_mode,
        model=model,
        api_key_env=api_key_env,
        workspace_root=workspace_root,
        data_dir=data_dir,
        request_timeout_seconds=integer("request_timeout_seconds", 180, 10, 900),
        min_request_interval_seconds=integer("min_request_interval_seconds", 3, 0, 3600),
        auto_retry_transient=auto_retry_transient,
        max_auto_retries_per_incident=integer("max_auto_retries_per_incident", 6, 0, 20),
        max_auto_retries_per_job=integer("max_auto_retries_per_job", 30, 0, 100),
        retry_base_seconds=integer("retry_base_seconds", 5, 1, 3600),
        retry_max_seconds=integer("retry_max_seconds", 180, 1, 86400),
        retry_jitter_seconds=integer("retry_jitter_seconds", 3, 0, 60),
        default_calls_per_batch=default_calls_per_batch,
        max_calls_per_batch=max_calls_per_batch,
        default_total_calls_per_job=default_total_calls_per_job,
        max_total_calls_per_job=max_total_calls_per_job,
        max_actions_per_response=integer("max_actions_per_response", 8, 1, 20),
        max_action_output_chars=integer("max_action_output_chars", 12000, 500, 50000),
        control_host="127.0.0.1",
        control_port=integer("control_port", 18765, 1024, 65535),
        provider_source=provider_source,
        codex_config_path=codex_config_path,
        ccswitch_db_path=ccswitch_db_path,
        auto_attach_host_proxy=auto_attach_host_proxy,
        host_proxy_config_path=host_proxy_config_path,
    )
    if config.default_calls_per_batch > config.max_calls_per_batch:
        raise ValueError("default_calls_per_batch cannot exceed max_calls_per_batch")
    if config.default_total_calls_per_job < config.default_calls_per_batch:
        raise ValueError("default_total_calls_per_job cannot be below default_calls_per_batch")
    if config.default_total_calls_per_job > config.max_total_calls_per_job:
        raise ValueError("default_total_calls_per_job cannot exceed max_total_calls_per_job")
    if config.retry_max_seconds < config.retry_base_seconds:
        raise ValueError("retry_max_seconds cannot be below retry_base_seconds")

    if config.provider_source == "codex_config":
        try:
            runtime_config, _ = resolve_runtime_config(config, allow_official_fallback=True)
            return runtime_config
        except ValueError as exc:
            # 只有明确检测到 CC Switch 过期直连冲突时才立即报错；官方订阅或未配置第三方 provider 允许正常启动
            if "Direct mode" in str(exc):
                raise
            return config
    return config


def is_loopback_url(value: str) -> bool:
    try:
        parsed = urlsplit(value.strip())
    except ValueError:
        return False
    return parsed.hostname in {"localhost", "127.0.0.1", "::1"}


def validate_api_base_url(value: str) -> str:
    base = value.strip().rstrip("/")
    try:
        parsed_url = urlsplit(base)
        parsed_url.port
    except ValueError as exc:
        raise ValueError("api_base_url must be a valid URL with a valid port") from exc
    if not base or parsed_url.query or parsed_url.fragment or "?" in base or "#" in base or "@" in parsed_url.netloc:
        raise ValueError("api_base_url must not contain query parameters, fragments, or embedded credentials")
    is_https = parsed_url.scheme == "https" and bool(parsed_url.hostname)
    is_local_http = parsed_url.scheme == "http" and parsed_url.hostname in {"localhost", "127.0.0.1", "::1"}
    if not (is_https or is_local_http):
        raise ValueError("api_base_url must use HTTPS (HTTP is allowed only for loopback servers)")
    return base


def read_codex_toml(config_path: Path | None = None) -> dict[str, Any]:
    if tomllib is None:
        raise ValueError("Reading Codex config.toml requires Python 3.11+ or the 'tomli' package on Python 3.10")
    target = (config_path or (Path.home() / ".codex" / "config.toml")).expanduser().resolve()
    try:
        return tomllib.loads(target.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ValueError(f"Codex provider config was not found: {target}") from exc
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as exc:
        raise ValueError(f"Could not read the Codex provider config: {target}") from exc


def find_active_codex_provider(config_path: Path | None = None) -> tuple[str | None, dict[str, Any] | None, dict[str, Any]]:
    """读取 ~/.codex/config.toml 中当前激活的 model_provider 及配置字典。"""
    document = read_codex_toml(config_path)
    provider_id = document.get("model_provider")
    providers = document.get("model_providers", {})
    if isinstance(provider_id, str) and isinstance(providers, dict):
        provider = providers.get(provider_id)
        if isinstance(provider, dict):
            return provider_id, provider, document
    return None, None, document


def pick_codex_provider(config_path: Path | None = None, explicit_name: str | None = None) -> tuple[str | None, dict[str, Any] | None]:
    """选择要挂载代理的 Codex provider：优先使用显式名称 -> 当前激活 model_provider -> 唯一的 model_providers 条目。"""
    provider_id, provider, doc = find_active_codex_provider(config_path)
    providers = doc.get("model_providers", {}) if isinstance(doc, dict) else {}
    if explicit_name:
        target = providers.get(explicit_name) if isinstance(providers, dict) else None
        return (explicit_name, target) if isinstance(target, dict) else (None, None)
    if provider_id and provider:
        return provider_id, provider
    if isinstance(providers, dict) and len(providers) == 1:
        sole_name, sole_val = next(iter(providers.items()))
        if isinstance(sole_val, dict):
            return sole_name, sole_val
    return None, None


def replace_provider_base_url_in_toml(raw_toml: str, provider_id: str, new_base_url: str) -> str:
    """精确替换 `[model_providers.<provider_id>]` 区块下的 `base_url`，支持带引号或不带引号的 provider 名。"""
    escaped = re.escape(provider_id)
    header_pattern = rf'(?ms)(^\[model_providers\.(?:{escaped}|"{escaped}"|\'{escaped}\')\]\s*\r?\n)(.*?)(?=\r?\n\[|\Z)'
    match = re.search(header_pattern, raw_toml)
    if not match:
        raise ValueError(f"Could not find [model_providers.{provider_id}] section in Codex config.toml")
    section = match.group(2)
    if re.search(r"(?m)^\s*base_url\s*=", section):
        updated_section = re.sub(r"(?m)^\s*base_url\s*=.*$", f'base_url = "{new_base_url}"', section, count=1)
    else:
        updated_section = f'base_url = "{new_base_url}"\n' + section
    return raw_toml[: match.start()] + match.group(1) + updated_section + raw_toml[match.end() :]


def atomic_write_text(target: Path, content: str, *, encoding: str = "utf-8") -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
    try:
        with os.fdopen(fd, "w", encoding=encoding, newline="\n") as stream:
            stream.write(content)
        os.replace(temp_name, target)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise


def _ccswitch_routing_enabled(db_path: Path | None) -> bool:
    target = db_path or (Path.home() / ".cc-switch" / "cc-switch.db")
    if not target.is_file():
        return False
    connection = None
    try:
        connection = sqlite3.connect(target.as_uri() + "?mode=ro", uri=True, timeout=1.0)
        table = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='proxy_config'").fetchone()
        if not table:
            return False
        columns = {row[1] for row in connection.execute("PRAGMA table_info(proxy_config)")}
        if "app_type" not in columns:
            return False
        flag_columns = [name for name in ("enabled", "proxy_enabled") if name in columns]
        if not flag_columns:
            return False
        selected = ", ".join(flag_columns)
        row = connection.execute(f"SELECT {selected} FROM proxy_config WHERE app_type=?", ("codex",)).fetchone()
        return bool(row and any(bool(value) for value in row))
    except sqlite3.Error:
        return False
    finally:
        if connection is not None:
            connection.close()


def resolve_runtime_config(config: Config, *, allow_official_fallback: bool = False) -> tuple[Config, str]:
    """解析当前上游模型配置；永远不将密钥落盘。"""
    if config.provider_source == "manual":
        return config, os.environ.get(config.api_key_env, "").strip()

    provider_id, provider, document = find_active_codex_provider(config.codex_config_path)
    if provider is None:
        if allow_official_fallback:
            model = str(document.get("model") or "").strip()
            return replace(config, api_base_url="", api_mode="responses", model=model), ""
        raise ValueError("No custom model_provider is configured in ~/.codex/config.toml (official subscription mode does not expose a relay URL).")

    base = validate_api_base_url(str(provider.get("base_url", "")))
    # 如果 CC Switch 开启了本地代理模式，但 config.toml 里残留的是远程直连 URL，拒绝使用过期的直连配置；
    # 如果 config.toml 已经指向本地代理（如 CC Switch 本地网关或 host_proxy），则无缝兼容！
    if _ccswitch_routing_enabled(config.ccswitch_db_path) and not is_loopback_url(base):
        raise ValueError(
            "CC Switch local routing is enabled for Codex while config.toml still points to a remote URL. "
            "Switch CC Switch to Direct mode, point Codex to the local proxy, or use manual provider settings."
        )

    model = document.get("model") or provider.get("model")
    if not isinstance(model, str) or not model.strip():
        raise ValueError("The selected Codex provider has no model configured in config.toml")

    wire_api = provider.get("wire_api", "responses")
    api_modes = {"responses": "responses", "chat": "chat_completions", "chat_completions": "chat_completions"}
    if not isinstance(wire_api, str) or wire_api not in api_modes:
        raise ValueError("The selected Codex provider has an unsupported wire_api; use responses or chat")

    credential = provider.get("experimental_bearer_token")
    env_key_name = provider.get("env_key") if isinstance(provider.get("env_key"), str) else None
    if isinstance(credential, str) and credential.strip():
        token_text = credential.strip()
        if token_text.upper() in {"PROXY_MANAGED", "MANAGED_BY_CCSWITCH"}:
            # 指向本机代理（如 CC Switch 代理或 host_proxy）时保留占位 token 透传；直连远端则回退读取环境变量
            if is_loopback_url(base):
                resolved_key = token_text
            else:
                resolved_key = os.environ.get(env_key_name or config.api_key_env, "").strip() or os.environ.get(config.api_key_env, "").strip()
        else:
            resolved_key = token_text
    else:
        resolved_key = (
            (os.environ.get(env_key_name, "").strip() if env_key_name else "")
            or os.environ.get(config.api_key_env, "").strip()
            or os.environ.get("OPENAI_API_KEY", "").strip()
        )

    return replace(config, api_base_url=base, api_mode=api_modes[wire_api], model=model.strip()), resolved_key


def read_api_key(config: Config) -> str:
    return resolve_runtime_config(config)[1]


def get_control_token(config: Config) -> str:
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
    try:
        os.chmod(config.token_path, 0o600)
    except OSError:
        pass
    return token


def request_local(config: Config, payload: dict[str, Any] | None = None, *, health: bool = False, timeout: float = 5.0) -> dict[str, Any]:
    token = get_control_token(config)
    url = f"http://{config.control_host}:{config.control_port}/health" if health else f"http://{config.control_host}:{config.control_port}/rpc"
    data = None if health else json.dumps(payload or {}).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=data,
        headers={"X-Pwork-Token": token, "Content-Type": "application/json"},
        method="GET" if health else "POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            content = response.read(1_000_001)
            if len(content) > 1_000_000:
                raise ValueError("Local daemon response exceeded the 1 MB limit")
            result = json.loads(content.decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read(4096).decode("utf-8", errors="replace")
        raise RuntimeError(f"Local daemon returned HTTP {exc.code}: {body}") from exc
    except (urllib.error.URLError, socket.timeout, TimeoutError) as exc:
        raise ConnectionError(str(exc)) from exc
    if not isinstance(result, dict):
        raise ValueError("Local daemon returned a non-object response")
    return result


def wait_for_daemon(config: Config, seconds: float = 8.0) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            request_local(config, health=True, timeout=0.5)
            return True
        except Exception:
            time.sleep(0.2)
    return False
