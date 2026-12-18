"""Shared configuration, local control authentication, and HTTP helpers."""

from __future__ import annotations

import json
import os
import secrets
import socket
import sqlite3
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10 can use the optional tomli backport.
    try:
        import tomli as tomllib  # type: ignore[no-redef]
    except ModuleNotFoundError:
        tomllib = None  # type: ignore[assignment]


PACKAGE_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = PACKAGE_DIR / "config.json"


@dataclass(frozen=True)
class Config:
    config_path: Path
    api_base_url: str
    api_mode: str
    model: str
    api_key_env: str
    workspace_root: Path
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

    @property
    def database_path(self) -> Path:
        return self.data_dir / "jobs.sqlite3"

    @property
    def token_path(self) -> Path:
        return self.data_dir / "control.token"

    @property
    def log_path(self) -> Path:
        return self.data_dir / "daemon.log"


def load_config(path: str | Path | None = None) -> Config:
    config_path = Path(path or os.environ.get("PWORK_CONFIG", DEFAULT_CONFIG)).expanduser().resolve()
    if not config_path.is_file():
        example = config_path.with_name("config.example.json")
        raise ValueError(f"Config not found: {config_path}. Copy {example} to config.json and edit the non-secret settings.")
    try:
        raw = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot read config {config_path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError("Config root must be a JSON object")

    provider_source = raw.get("provider_source", "manual")
    if not isinstance(provider_source, str) or provider_source not in {"manual", "codex_config"}:
        raise ValueError("provider_source must be 'manual' or 'codex_config'")

    required = ("api_key_env", "workspace_root")
    if provider_source == "manual":
        required += ("api_base_url", "model")
    for key in required:
        if not isinstance(raw.get(key), str) or not raw[key].strip():
            raise ValueError(f"Config field '{key}' must be a non-empty string")
    api_key_env = raw["api_key_env"].strip()
    if not api_key_env.replace("_", "").isalnum() or api_key_env[0].isdigit():
        raise ValueError("api_key_env must be a valid environment variable name")

    base = str(raw.get("api_base_url", "")).strip().rstrip("/")
    model = str(raw.get("model", "")).strip()
    if provider_source == "manual":
        validate_api_base_url(base)
    api_mode = raw.get("api_mode", "chat_completions")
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

    workspace_root = Path(raw["workspace_root"]).expanduser().resolve()
    data_value = Path(raw.get("data_dir", "./runtime")).expanduser()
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

    config = Config(
        config_path=config_path,
        api_base_url=base,
        api_mode=api_mode,
        model=model,
        api_key_env=api_key_env,
        workspace_root=workspace_root,
        data_dir=data_dir,
        request_timeout_seconds=integer("request_timeout_seconds", 120, 10, 900),
        min_request_interval_seconds=integer("min_request_interval_seconds", 20, 0, 3600),
        auto_retry_transient=auto_retry_transient,
        max_auto_retries_per_incident=integer("max_auto_retries_per_incident", 3, 0, 12),
        max_auto_retries_per_job=integer("max_auto_retries_per_job", 12, 0, 40),
        retry_base_seconds=integer("retry_base_seconds", 30, 1, 3600),
        retry_max_seconds=integer("retry_max_seconds", 900, 1, 86400),
        retry_jitter_seconds=integer("retry_jitter_seconds", 5, 0, 60),
        default_calls_per_batch=integer("default_calls_per_batch", 2, 1, 4),
        max_calls_per_batch=integer("max_calls_per_batch", 4, 1, 4),
        default_total_calls_per_job=integer("default_total_calls_per_job", 12, 1, 40),
        max_total_calls_per_job=integer("max_total_calls_per_job", 40, 1, 40),
        max_actions_per_response=integer("max_actions_per_response", 5, 1, 10),
        max_action_output_chars=integer("max_action_output_chars", 6000, 500, 20000),
        control_host="127.0.0.1",
        control_port=integer("control_port", 18765, 1024, 65535),
        provider_source=provider_source,
        codex_config_path=codex_config_path,
        ccswitch_db_path=ccswitch_db_path,
    )
    if config.default_calls_per_batch > config.max_calls_per_batch:
        raise ValueError("default_calls_per_batch cannot exceed max_calls_per_batch")
    if config.default_total_calls_per_job < config.default_calls_per_batch:
        raise ValueError("default_total_calls_per_job cannot be below default_calls_per_batch")
    if config.retry_max_seconds < config.retry_base_seconds:
        raise ValueError("retry_max_seconds cannot be below retry_base_seconds")
    if config.provider_source == "codex_config":
        runtime_config, _ = resolve_runtime_config(config)
        return runtime_config
    return config


def validate_api_base_url(value: str) -> str:
    base = value.strip().rstrip("/")
    try:
        parsed_url = urlsplit(base)
        parsed_url.port  # Validate malformed and out-of-range ports before making requests.
    except ValueError as exc:
        raise ValueError("api_base_url must be a valid URL with a valid port") from exc
    if not base or parsed_url.query or parsed_url.fragment or "?" in base or "#" in base or "@" in parsed_url.netloc:
        raise ValueError("api_base_url must not contain query parameters, fragments, or embedded credentials")
    is_https = parsed_url.scheme == "https" and bool(parsed_url.hostname)
    is_local_http = parsed_url.scheme == "http" and parsed_url.hostname in {"localhost", "127.0.0.1", "::1"}
    if not (is_https or is_local_http):
        raise ValueError("api_base_url must use HTTPS (HTTP is allowed only for loopback test servers)")
    return base


def resolve_runtime_config(config: Config) -> tuple[Config, str]:
    """Resolve the provider for this call; never persist the bearer token."""
    if config.provider_source == "manual":
        return config, os.environ.get(config.api_key_env, "").strip()

    if tomllib is None:
        raise ValueError("Reading Codex config.toml requires Python 3.11+ or the 'tomli' package on Python 3.10")
    _ensure_ccswitch_direct_mode(config)
    config_path = config.codex_config_path or (Path.home() / ".codex" / "config.toml")
    try:
        document = tomllib.loads(config_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ValueError(f"Codex provider config was not found: {config_path}") from exc
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as exc:
        raise ValueError(f"Could not read the Codex provider config: {config_path}") from exc

    provider_id = document.get("model_provider")
    providers = document.get("model_providers", {})
    provider = providers.get(provider_id) if isinstance(providers, dict) and isinstance(provider_id, str) else None
    if not isinstance(provider, dict):
        raise ValueError("The selected Codex provider is missing from model_providers in config.toml")
    base = validate_api_base_url(str(provider.get("base_url", "")))
    model = document.get("model") or provider.get("model")
    if not isinstance(model, str) or not model.strip():
        raise ValueError("The selected Codex provider has no model configured in config.toml")

    wire_api = provider.get("wire_api", "responses")
    api_modes = {"responses": "responses", "chat": "chat_completions", "chat_completions": "chat_completions"}
    if not isinstance(wire_api, str) or wire_api not in api_modes:
        raise ValueError("The selected Codex provider has an unsupported wire_api; use responses or chat")

    credential = provider.get("experimental_bearer_token")
    if not isinstance(credential, str) or not credential.strip() or credential.strip().upper() in {"PROXY_MANAGED", "MANAGED_BY_CCSWITCH"}:
        credential = os.environ.get(config.api_key_env, "").strip()
    else:
        credential = credential.strip()

    return replace(config, api_base_url=base, api_mode=api_modes[wire_api], model=model.strip()), credential


def _ensure_ccswitch_direct_mode(config: Config) -> None:
    db_path = config.ccswitch_db_path or (Path.home() / ".cc-switch" / "cc-switch.db")
    if not db_path.is_file():
        return
    connection = None
    try:
        connection = sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True, timeout=1.0)
        table = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='proxy_config'").fetchone()
        if not table:
            raise ValueError("CC Switch database has no proxy_config table; automatic provider following cannot verify Direct mode")
        columns = {row[1] for row in connection.execute("PRAGMA table_info(proxy_config)")}
        if "app_type" not in columns:
            raise ValueError("CC Switch database uses an unsupported proxy_config schema; automatic provider following cannot verify Direct mode")
        flag_columns = [name for name in ("enabled", "proxy_enabled") if name in columns]
        if not flag_columns:
            raise ValueError("CC Switch database has no proxy mode flag; automatic provider following cannot verify Direct mode")
        selected = ", ".join(flag_columns)
        row = connection.execute(f"SELECT {selected} FROM proxy_config WHERE app_type=?", ("codex",)).fetchone()
    except sqlite3.Error as exc:
        raise ValueError(f"Could not verify CC Switch mode from {db_path}; check ccswitch_db_path or use manual provider settings") from exc
    finally:
        if connection is not None:
            connection.close()
    if row and any(bool(value) for value in row):
        raise ValueError("CC Switch local routing is enabled for Codex. Automatic following supports Direct mode; switch to Direct or configure manual provider settings")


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


def request_local(config: Config, payload: dict[str, Any] | None = None, *, health: bool = False, timeout: float = 2.0) -> dict[str, Any]:
    token = get_control_token(config)
    url = f"http://{config.control_host}:{config.control_port}/health" if health else f"http://{config.control_host}:{config.control_port}/rpc"
    data = None if health else json.dumps(payload or {}).encode("utf-8")
    request = urllib.request.Request(url, data=data, headers={"X-Pwork-Token": token, "Content-Type": "application/json"}, method="GET" if health else "POST")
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
