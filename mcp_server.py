"""MCP stdio bridge to the resident local persistent-work daemon."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from typing import Any

from common import DEFAULT_CONFIG, PACKAGE_DIR, VERSION, get_control_token, load_config, read_api_key, request_local, wait_for_daemon


TOOLS: list[dict[str, Any]] = [
    {
        "name": "pwork_run_codex_task",
        "description": (
            "Launch an autonomous background Codex CLI task (`codex exec --json`) in a workspace. "
            "Automatically captures the session UUID and handles unattended recovery: retries after transient third-party relay "
            "interruptions (429/5xx/disconnects), waits through official 5-hour subscription quota resets across multiple windows, "
            "and optionally continues iterating (`auto_iterate=true`) until `[TASK_COMPLETE]` or `max_resumes` is reached."
        ),
        "inputSchema": {
            "type": "object",
            "required": ["goal"],
            "properties": {
                "goal": {"type": "string", "minLength": 1, "maxLength": 16000, "description": "Full task objective and verification criteria."},
                "non_goals": {"type": "array", "items": {"type": "string"}, "maxItems": 20, "description": "Optional explicit boundaries / files / APIs that must NOT be changed (prevents scope drift)."},
                "verify_command": {"type": "string", "maxLength": 1000, "description": "Optional shell command run objectively after each turn (e.g. `pytest` or `npm test`). Blocks premature completion if failing."},
                "workspace": {"type": "string", "description": "Project directory path; defaults to configured workspace_root or current directory."},
                "sandbox": {"type": "string", "enum": ["read-only", "workspace-write", "danger-full-access"], "default": "workspace-write"},
                "model": {"type": "string", "description": "Optional model override passed to `codex exec -m`."},
                "max_resumes": {"type": "integer", "minimum": 1, "maximum": 50, "default": 10, "description": "Maximum automatic recovery/iteration rounds."},
                "auto_iterate": {"type": "boolean", "default": False, "description": "If true, re-anchors the original goal each round and stops automatically on `[TASK_COMPLETE]`, `[BLOCKED]`, or 2 consecutive no-progress rounds."},
                "usage_threshold_percent": {"type": "integer", "minimum": 50, "maximum": 99, "default": 90},
                "continue_prompt": {"type": "string", "maxLength": 4000, "description": "Optional custom continuation prompt used on auto-resume."},
                "skip_git_repo_check": {"type": "boolean", "default": True},
                "codex_path": {"type": "string", "description": "Optional path to `codex` binary if not on PATH."},
            },
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": True},
    },
    {
        "name": "pwork_schedule_codex_resume",
        "description": (
            "Monitor official Codex CLI account usage and a saved CLI session UUID. "
            "Near the 5-hour window threshold or when usage is blocked, waits for Codex's reported reset and `ordinaryUsageAllowed=true`, "
            "then runs `codex exec resume` automatically (supports multi-window continuation via `max_resumes`)."
        ),
        "inputSchema": {
            "type": "object",
            "required": ["session_id", "workspace"],
            "properties": {
                "session_id": {"type": "string", "description": "UUID from `thread.started` emitted by `codex exec --json`."},
                "workspace": {"type": "string", "description": "Existing project directory used by the CLI session."},
                "usage_threshold_percent": {"type": "integer", "minimum": 50, "maximum": 99, "default": 90},
                "max_resumes": {"type": "integer", "minimum": 1, "maximum": 50, "default": 1, "description": "How many times to automatically resume across quota windows (1 = one-shot, >1 = multi-window)."},
                "auto_iterate": {"type": "boolean", "default": False},
                "continue_prompt": {"type": "string", "maxLength": 4000},
                "skip_git_repo_check": {"type": "boolean", "default": False},
                "model": {"type": "string"},
                "codex_path": {"type": "string"},
            },
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False},
    },
    {
        "name": "pwork_get_codex_resume",
        "description": "Inspect the status of an autonomous Codex CLI task or 5h-quota resume monitor without contacting the model.",
        "inputSchema": {"type": "object", "required": ["resume_id"], "properties": {"resume_id": {"type": "string"}}},
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "pwork_list_codex_tasks",
        "description": "List recent autonomous Codex CLI tasks and 5h-quota resume monitors.",
        "inputSchema": {"type": "object", "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 100}}},
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "pwork_cancel_codex_resume",
        "description": "Cancel a queued, monitoring, or scheduled Codex CLI task/monitor before its next run.",
        "inputSchema": {"type": "object", "required": ["resume_id"], "properties": {"resume_id": {"type": "string"}}},
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False},
    },
    {
        "name": "pwork_start_job",
        "description": "Start a lightweight relay-backed file-worker job (list/search/read/edit/write files) with persisted bounded retries and context compaction.",
        "inputSchema": {
            "type": "object",
            "required": ["goal", "success_checks"],
            "properties": {
                "goal": {"type": "string", "minLength": 1, "maxLength": 8000},
                "success_checks": {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 12},
                "workspace": {"type": "string", "description": "Workspace directory; omit to use configured workspace_root or cwd."},
                "allow_workspace_writes": {"type": "boolean", "default": False},
                "max_calls_per_batch": {"type": "integer", "minimum": 1, "maximum": 100},
                "max_total_calls": {"type": "integer", "minimum": 1, "maximum": 500},
            },
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": False},
    },
    {
        "name": "pwork_get_job",
        "description": "Read relay worker job status, call budgets, retry counts, and compaction level.",
        "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}}},
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "pwork_list_jobs",
        "description": "List recent relay worker jobs.",
        "inputSchema": {"type": "object", "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 100}}},
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "pwork_get_events",
        "description": "Read a relay worker job's action receipts, model summaries, retries, and errors.",
        "inputSchema": {
            "type": "object",
            "required": ["job_id"],
            "properties": {
                "job_id": {"type": "string"},
                "after": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            },
        },
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
    {
        "name": "pwork_pause_job",
        "description": "Pause a running relay worker job before its next model call.",
        "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}}},
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False},
    },
    {
        "name": "pwork_resume_job",
        "description": "Resume a paused relay worker job for another bounded batch, optionally with steering guidance.",
        "inputSchema": {
            "type": "object",
            "required": ["job_id"],
            "properties": {
                "job_id": {"type": "string"},
                "guidance": {"type": "string", "maxLength": 4000},
                "additional_calls": {"type": "integer", "minimum": 1, "maximum": 100},
                "confirm_uncertain": {"type": "boolean", "default": False},
            },
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False},
    },
    {
        "name": "pwork_cancel_job",
        "description": "Cancel a running or paused relay worker job.",
        "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}}},
        "annotations": {"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False},
    },
    {
        "name": "pwork_confirm_complete",
        "description": "Confirm a relay worker job's completion claim after reviewing its evidence.",
        "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}}},
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False},
    },
    {
        "name": "pwork_service_status",
        "description": "Inspect local daemon status, active provider/model, cooldowns, and running tasks without contacting any model.",
        "inputSchema": {"type": "object", "properties": {}},
        "annotations": {"readOnlyHint": True, "openWorldHint": False},
    },
]


OPS = {
    "pwork_run_codex_task": "start_codex_task",
    "pwork_schedule_codex_resume": "schedule_codex_resume",
    "pwork_get_codex_resume": "get_codex_resume",
    "pwork_list_codex_tasks": "list_codex_resumes",
    "pwork_cancel_codex_resume": "cancel_codex_resume",
    "pwork_start_job": "start_job",
    "pwork_get_job": "get_job",
    "pwork_list_jobs": "list_jobs",
    "pwork_get_events": "get_events",
    "pwork_pause_job": "pause_job",
    "pwork_resume_job": "resume_job",
    "pwork_cancel_job": "cancel_job",
    "pwork_confirm_complete": "confirm_complete",
    "pwork_service_status": "service_status",
}

SLOW_TOOLS = {"pwork_schedule_codex_resume", "pwork_run_codex_task"}
RELAY_KEY_TOOLS = {"pwork_start_job", "pwork_resume_job"}


def ensure_daemon(*, require_api_key: bool = False) -> Any:
    config = load_config()
    if wait_for_daemon(config, seconds=0.3):
        return config
    if require_api_key and config.provider_source != "codex_config" and not read_api_key(config):
        raise RuntimeError(
            f"Local daemon is not running and {config.api_key_env} is not set. "
            "Start it with `python pwork.py start` or set the environment variable first."
        )
    config.data_dir.mkdir(parents=True, exist_ok=True)
    get_control_token(config)
    env = os.environ.copy()
    if config.config_path.is_file():
        env["PWORK_CONFIG"] = str(config.config_path)
    log = config.log_path.open("a", encoding="utf-8")
    kwargs: dict[str, Any] = {"cwd": str(PACKAGE_DIR), "env": env, "stdin": subprocess.DEVNULL, "stdout": log, "stderr": log, "close_fds": True}
    if os.name == "nt":
        flags = (
            getattr(subprocess, "DETACHED_PROCESS", 0)
            | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
            | getattr(subprocess, "CREATE_NO_WINDOW", 0)
        )
        kwargs["creationflags"] = flags
    else:
        kwargs["start_new_session"] = True
    try:
        subprocess.Popen([sys.executable, str(PACKAGE_DIR / "daemon.py"), "serve"], **kwargs)
    finally:
        log.close()
    if not wait_for_daemon(config, seconds=8.0):
        raise RuntimeError(f"Could not start the local daemon. Inspect {config.log_path} for startup errors.")
    return config


def call_tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    config = ensure_daemon(require_api_key=(name in RELAY_KEY_TOOLS))
    timeout = 60.0 if name in SLOW_TOOLS else 15.0
    result = request_local(config, {"op": OPS[name], "args": arguments}, timeout=timeout)
    if not result.get("ok"):
        raise RuntimeError(result.get("error", "local daemon tool call failed"))
    return result.get("result", {})


def result_text(value: Any, is_error: bool = False) -> dict[str, Any]:
    return {"content": [{"type": "text", "text": json.dumps(value, ensure_ascii=False, indent=2)}], "isError": is_error}


def handle(request: dict[str, Any]) -> dict[str, Any] | None:
    method = request.get("method")
    request_id = request.get("id")
    params = request.get("params") or {}
    if not isinstance(params, dict):
        return {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32602, "message": "params must be an object"}}
    if method == "notifications/initialized" or (method and method.startswith("notifications/")):
        return None
    if method == "initialize":
        requested = params.get("protocolVersion", "2025-11-25")
        supported = {"2025-11-25", "2025-06-18", "2024-11-05"}
        version = requested if requested in supported else "2025-11-25"
        instructions = (
            "Persistent-work orchestrator: run long-horizon Codex CLI tasks (`pwork_run_codex_task`) with automatic "
            "recovery from third-party relay errors and official 5h-quota resets (including multi-round `auto_iterate`), "
            "monitor existing CLI sessions (`pwork_schedule_codex_resume`), or run lightweight relay file-worker jobs (`pwork_start_job`)."
        )
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "protocolVersion": version,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "persistent-work-orchestrator", "version": VERSION},
                "instructions": instructions,
            },
        }
    if method == "ping":
        return {"jsonrpc": "2.0", "id": request_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": request_id, "result": {"tools": TOOLS}}
    if method == "tools/call":
        name = params.get("name")
        arguments = params.get("arguments") or {}
        if name not in OPS or not isinstance(arguments, dict):
            return {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32602, "message": "unknown tool or invalid arguments"}}
        try:
            return {"jsonrpc": "2.0", "id": request_id, "result": result_text(call_tool(name, arguments))}
        except Exception as exc:
            return {"jsonrpc": "2.0", "id": request_id, "result": result_text({"error": f"{type(exc).__name__}: {str(exc)}"}, is_error=True)}
    if method == "resources/list":
        return {"jsonrpc": "2.0", "id": request_id, "result": {"resources": []}}
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32601, "message": f"method not found: {method}"}}


def _maybe_boot_daemon_async() -> None:
    """Codex 启动 MCP 时在后台静默拉起 daemon（并由 daemon 自动守护 host_proxy 与 CC Switch 监听）。"""
    if os.environ.get("PWORK_DISABLE_EAGER_DAEMON") == "1":
        return
    if not os.environ.get("PWORK_CONFIG") and not DEFAULT_CONFIG.is_file():
        return

    def _boot() -> None:
        try:
            ensure_daemon(require_api_key=False)
        except Exception:
            pass

    threading.Thread(target=_boot, name="pwork-eager-daemon-boot", daemon=True).start()


def main() -> int:
    _maybe_boot_daemon_async()
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            request = json.loads(line)
            if not isinstance(request, dict) or request.get("jsonrpc") != "2.0":
                response = {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "invalid JSON-RPC request"}}
            else:
                response = handle(request)
            if response is not None:
                sys.stdout.write(json.dumps(response, ensure_ascii=False, separators=(",", ":")) + "\n")
                sys.stdout.flush()
        except Exception as exc:
            sys.stderr.write(f"MCP request error: {type(exc).__name__}: {str(exc)[:500]}\n")
            sys.stderr.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
