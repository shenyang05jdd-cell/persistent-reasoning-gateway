"""MCP stdio bridge to the separately resident local orchestrator daemon."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from common import PACKAGE_DIR, get_control_token, load_config, read_api_key, request_local, wait_for_daemon


TOOLS: list[dict[str, Any]] = [
    {
        "name": "pwork_start_job",
        "description": "Start a durable background task. Transient relay errors use persisted bounded retries; every retry consumes request budgets. Context compaction or one turn-limit handoff keeps the same task goal and success checks. Workspace writes are disabled unless explicitly enabled here.",
        "inputSchema": {
            "type": "object", "required": ["goal", "success_checks"],
            "properties": {
                "goal": {"type": "string", "minLength": 1, "maxLength": 8000},
                "success_checks": {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 12},
                "workspace": {"type": "string", "description": "Absolute path under configured workspace_root; omit to use the configured root."},
                "allow_workspace_writes": {"type": "boolean", "default": False},
                "max_calls_per_batch": {"type": "integer", "minimum": 1, "maximum": 4},
                "max_total_calls": {"type": "integer", "minimum": 1, "maximum": 40}
            }
        },
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "idempotentHint": False, "openWorldHint": False}
    },
    {"name": "pwork_get_job", "description": "Read current durable job status, request counters, retry counters, and context compaction level; this does not call the upstream model.", "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}}}, "annotations": {"readOnlyHint": True, "openWorldHint": False}},
    {"name": "pwork_list_jobs", "description": "List recent jobs and their state; this does not call the upstream model.", "inputSchema": {"type": "object", "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 100}}}, "annotations": {"readOnlyHint": True, "openWorldHint": False}},
    {"name": "pwork_get_events", "description": "Read a job's local action receipts, model-cycle summaries, pauses, and errors. This does not call the upstream model.", "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}, "after": {"type": "integer", "minimum": 0}, "limit": {"type": "integer", "minimum": 1, "maximum": 100}}}, "annotations": {"readOnlyHint": True, "openWorldHint": False}},
    {"name": "pwork_pause_job", "description": "Pause a running job after any current upstream request returns. No further model request is sent after the pause is observed.", "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}}}, "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
    {"name": "pwork_resume_job", "description": "Resume a paused job for a bounded number of additional upstream requests, optionally steering it. Inspect events after retry exhaustion or context limits. Uncertain prior requests require confirm_uncertain=true.", "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}, "guidance": {"type": "string", "maxLength": 4000}, "additional_calls": {"type": "integer", "minimum": 1, "maximum": 4}, "confirm_uncertain": {"type": "boolean", "default": False}}}, "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
    {"name": "pwork_cancel_job", "description": "Cancel a running or paused job. A current upstream request cannot be recalled; its response is saved and no resulting actions are run.", "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}}}, "annotations": {"readOnlyHint": False, "destructiveHint": True, "openWorldHint": False}},
    {"name": "pwork_confirm_complete", "description": "Confirm a model-claimed completion after reviewing its evidence and local artifacts.", "inputSchema": {"type": "object", "required": ["job_id"], "properties": {"job_id": {"type": "string"}}}, "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False}},
    {"name": "pwork_service_status", "description": "Inspect local service configuration and status without contacting the upstream model.", "inputSchema": {"type": "object", "properties": {}}, "annotations": {"readOnlyHint": True, "openWorldHint": False}}
]


OPS = {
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


def ensure_daemon() -> Any:
    config = load_config()
    if wait_for_daemon(config, seconds=0.3):
        return config
    if not read_api_key(config) and config.provider_source != "codex_config":
        raise RuntimeError(f"Local daemon is not running. Start it with start-daemon.ps1 or set {config.api_key_env} before launching this MCP server.")
    config.data_dir.mkdir(parents=True, exist_ok=True)
    get_control_token(config)
    env = os.environ.copy()
    env["PWORK_CONFIG"] = str(config.config_path)
    log = config.log_path.open("a", encoding="utf-8")
    kwargs: dict[str, Any] = {"cwd": str(PACKAGE_DIR), "env": env, "stdin": subprocess.DEVNULL, "stdout": log, "stderr": log, "close_fds": True}
    if os.name == "nt":
        flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(subprocess, "CREATE_NO_WINDOW", 0)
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
    config = ensure_daemon()
    result = request_local(config, {"op": OPS[name], "args": arguments}, timeout=5.0)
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
        instructions = "Persistent-work daemon: bounded background jobs for explicitly requested tasks. Start with a workspace and success checks; enable writes only when authorized. Transient HTTP failures use finite persistent backoff; every retry counts against request budgets. Context-limit errors compact old receipts while preserving the original goal and checks. A detected upstream turn limit may trigger one stateless handoff using the exact same task prompt. Status/events do not call upstream. Inspect retry exhaustion and uncertain outcomes before resuming; confirm_uncertain=true is required for uncertain requests. Review completion claims before confirming."
        return {"jsonrpc": "2.0", "id": request_id, "result": {"protocolVersion": version, "capabilities": {"tools": {"listChanged": False}}, "serverInfo": {"name": "persistent-work-orchestrator", "version": "1.1.0"}, "instructions": instructions}}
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


def main() -> int:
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
