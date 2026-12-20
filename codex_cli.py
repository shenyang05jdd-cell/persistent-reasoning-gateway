"""Codex CLI task runner, session resume, and official account-usage status helpers."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import os
import queue
import re
import shutil
import subprocess
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from common import VERSION, is_transient_error_text


CONTINUE_PROMPT = (
    "Continue the saved task. Check the current workspace and recent changes first to avoid repeating completed actions, "
    "and keep making concrete progress until all goals pass verification."
)
ITERATE_PROMPT = (
    "Re-check the original goal and current workspace before editing. "
    "Fix only remaining real defects or unmet requirements. Do NOT make cosmetic churn, speculative abstractions, or out-of-scope changes. "
    "If all requirements and checks pass, stop immediately and output `[TASK_COMPLETE]`. "
    "If blocked by ambiguity, missing credentials, or a repeated failure with no progress, stop immediately and output `[BLOCKED]` with the reason."
)


def build_initial_task_prompt(
    goal: str,
    *,
    non_goals: list[str] | None = None,
    verify_command: str | None = None,
    auto_iterate: bool = False,
) -> str:
    parts = [goal.strip()]
    clean_non_goals = [item.strip() for item in (non_goals or []) if isinstance(item, str) and item.strip()]
    if clean_non_goals:
        bullets = "\n".join(f"- {item}" for item in clean_non_goals)
        parts.append(f"[Non-Goals / Do NOT Touch]:\n{bullets}")
    if verify_command and verify_command.strip():
        parts.append(f"[Objective Verification Command]: `{verify_command.strip()}` (must pass before claiming completion).")
    if auto_iterate:
        parts.append(
            "[Autonomous Convergence Rules]:\n"
            "- Stay strictly anchored to the original goal above; do not expand scope or refactor unrelated files.\n"
            "- Prioritize real bugs and unmet requirements only; stop as soon as all requirements & verification pass.\n"
            "- Output `[TASK_COMPLETE]` ONLY when everything is verified; do NOT keep polishing for marginal gains.\n"
            "- Output `[BLOCKED]` immediately if you hit a human decision point or repeat the same failure twice."
        )
    return "\n\n".join(parts)


def build_iteration_prompt(
    goal: str,
    *,
    round_num: int,
    max_rounds: int,
    non_goals: list[str] | None = None,
    verify_command: str | None = None,
    verify_result: dict[str, Any] | None = None,
) -> str:
    parts = [f"[Round {round_num}/{max_rounds} — Original Goal Anchor (unchanged)]:\n{goal.strip()}"]
    clean_non_goals = [item.strip() for item in (non_goals or []) if isinstance(item, str) and item.strip()]
    if clean_non_goals:
        bullets = "\n".join(f"- {item}" for item in clean_non_goals)
        parts.append(f"[Non-Goals / Do NOT Touch]:\n{bullets}")
    if verify_result is not None and verify_command:
        if verify_result.get("ok"):
            parts.append(
                f"[Objective Verification PASSED]: `{verify_command}` exited 0.\n"
                "If all original goal requirements are now met and no real defects remain, output `[TASK_COMPLETE]` right now instead of doing marginal tweaks."
            )
        else:
            snippet = str(verify_result.get("output") or "")[-1800:]
            parts.append(
                f"[Objective Verification FAILED]: `{verify_command}` exited {verify_result.get('exit_code')}.\n"
                f"Output tail:\n{snippet}\n"
                "Fix the root cause of this failure first (or revert a breaking edit) before doing anything else."
            )
    parts.append(ITERATE_PROMPT)
    return "\n\n".join(parts)


def workspace_fingerprint(workspace: str | Path) -> str:
    """生成轻量工作区状态指纹，用于客观检测 auto_iterate 是否出现连续零进展空转。"""
    root = Path(workspace).resolve()
    if not root.is_dir():
        return ""
    hasher = hashlib.sha256()
    git_bin = shutil.which("git")
    if git_bin and (root / ".git").exists():
        try:
            head = subprocess.run([git_bin, "rev-parse", "HEAD"], cwd=str(root), capture_output=True, text=True, timeout=5)
            status = subprocess.run([git_bin, "status", "--porcelain=v1"], cwd=str(root), capture_output=True, text=True, timeout=5)
            diff = subprocess.run([git_bin, "diff"], cwd=str(root), capture_output=True, timeout=8)
            if status.returncode == 0:
                hasher.update((head.stdout or "").encode("utf-8", errors="ignore"))
                hasher.update(b"\x00")
                hasher.update((status.stdout or "").encode("utf-8", errors="ignore"))
                hasher.update(b"\x00")
                hasher.update(diff.stdout or b"")
                # 未跟踪文件也纳入 size+mtime，避免新建文件被误判为无变化
                for line in (status.stdout or "").splitlines():
                    if line.startswith("?? "):
                        rel = line[3:].strip().strip('"')
                        fpath = root / rel
                        if fpath.is_file():
                            st = fpath.stat()
                            hasher.update(f"{rel}:{st.st_size}:{st.st_mtime_ns}\n".encode("utf-8", errors="ignore"))
                return hasher.hexdigest()
        except (OSError, subprocess.SubprocessError):
            pass

    # 非 Git 目录回退：扫描最多 5000 个普通文件的相对路径 + size + mtime
    ignored = {".git", ".venv", "node_modules", "__pycache__", ".pytest_cache", ".mypy_cache", "dist", "build"}
    count = 0
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in ignored and not d.startswith("."))
        for fname in sorted(filenames):
            if fname.endswith((".pyc", ".pyo", ".tmp")):
                continue
            fpath = Path(dirpath) / fname
            try:
                st = fpath.stat()
            except OSError:
                continue
            rel = str(fpath.relative_to(root))
            hasher.update(f"{rel}:{st.st_size}:{st.st_mtime_ns}\n".encode("utf-8", errors="ignore"))
            count += 1
            if count >= 5000:
                return hasher.hexdigest()
    return hasher.hexdigest()


def run_verify_command(command: str, workspace: str | Path, *, timeout: float = 180.0) -> dict[str, Any]:
    """在工作区中独立执行客观验收命令，返回真实退出码与截断输出。"""
    root = Path(workspace).resolve()
    if not root.is_dir():
        raise ValueError("workspace must be an existing directory")
    try:
        completed = subprocess.run(
            command,
            cwd=str(root),
            shell=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        output = (completed.stdout or "")[-2500:]
        return {"ok": completed.returncode == 0, "exit_code": completed.returncode, "output": output}
    except subprocess.TimeoutExpired as exc:
        partial = exc.stdout if isinstance(exc.stdout, str) else ""
        return {"ok": False, "exit_code": -1, "output": f"Verification command timed out after {int(timeout)}s.\n{partial[-1500:]}"}
    except OSError as exc:
        return {"ok": False, "exit_code": -1, "output": f"Could not run verification command: {exc}"}
DEFAULT_QUOTA_GRACE_SECONDS = 60
DEFAULT_USAGE_POLL_SECONDS = 300
MAX_QUOTA_RESET_CHECKS = 4
_SESSION_ID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")


def normalize_session_id(value: Any) -> str:
    if not isinstance(value, str) or not _SESSION_ID.fullmatch(value.strip()):
        raise ValueError("session_id must be the UUID reported by `codex exec --json`")
    return str(uuid.UUID(value.strip()))


def quota_notice_kind(value: Any) -> str | None:
    """识别官方订阅 5h/周额度耗尽提示，与普通中转站 HTTP 429 区分开。"""
    if not isinstance(value, str):
        return None
    text = " ".join(value.lower().replace("_", " ").replace("-", " ").split())
    explicit_codes = (
        "usagelimitexceeded",
        "usage limit exceeded",
        "subscription usage limit",
        "plan usage limit",
        "quota exhausted",
        "usage exhausted",
    )
    if any(code in text for code in explicit_codes):
        return "subscription_usage_limit"
    scope = (
        "usage limit",
        "plan limit",
        "subscription limit",
        "usage allowance",
        "quota",
        "codex usage",
        "five hour",
        "5 hour",
        "5h limit",
        "使用额度",
        "额度",
        "限额",
        "订阅用量",
        "五小时",
    )
    exhausted = (
        "reached",
        "hit",
        "exceeded",
        "exhausted",
        "used up",
        "runs out",
        "reset",
        "try again at",
        "重置",
        "耗尽",
        "用完",
        "达到",
        "已到",
    )
    return "subscription_usage_limit" if any(term in text for term in scope) and any(term in text for term in exhausted) else None


def is_transient_relay_cli_error(value: Any) -> bool:
    """识别中转站 429/5xx/断流/超时导致的 CLI turn 失败（可退避自动续跑）。"""
    if not isinstance(value, str) or not value.strip():
        return False
    if quota_notice_kind(value) is not None:
        return False
    lowered = value.lower()
    if is_transient_error_text(lowered):
        return True
    status_markers = ("429", "500", "502", "503", "504", "520", "521", "522", "523", "524", "525", "529", "timed out", "timeout", "stream closed", "unexpected eof", "broken pipe", "network error")
    return any(marker in lowered for marker in status_markers)


def normalize_usage_reset(value: Any) -> tuple[str, float] | None:
    """Normalize an app-server Unix timestamp (seconds) to UTC ISO-8601."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    timestamp = float(value)
    if not math.isfinite(timestamp) or timestamp <= 0:
        return None
    normalized = dt.datetime.fromtimestamp(timestamp, dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    return normalized, timestamp


def parse_rate_limit_response(payload: Any, *, now: float | None = None) -> dict[str, Any]:
    """Read Codex's authoritative ordinary-usage flag and its next reset window."""
    if not isinstance(payload, dict):
        raise ValueError("Codex app-server returned an invalid account rate-limit response")
    allowed = payload.get("ordinaryUsageAllowed")
    if allowed is not None and not isinstance(allowed, bool):
        raise ValueError("Codex app-server returned an invalid ordinaryUsageAllowed value")

    by_id = payload.get("rateLimitsByLimitId")
    snapshot = by_id.get("codex") if isinstance(by_id, dict) else None
    if not isinstance(snapshot, dict):
        snapshot = payload.get("rateLimits")
    windows = []
    if isinstance(snapshot, dict):
        for name in ("primary", "secondary"):
            window = snapshot.get(name)
            if not isinstance(window, dict):
                continue
            reset = normalize_usage_reset(window.get("resetsAt"))
            percent = window.get("usedPercent")
            if isinstance(percent, bool) or not isinstance(percent, (int, float)) or not math.isfinite(float(percent)):
                percent = None
            duration = window.get("windowDurationMins")
            if isinstance(duration, bool) or not isinstance(duration, int) or duration <= 0:
                duration = None
            windows.append(
                {
                    "name": name,
                    "reset_at": reset[0] if reset else None,
                    "reset_epoch": reset[1] if reset else None,
                    "used_percent": float(percent) if percent is not None else None,
                    "window_duration_mins": duration,
                }
            )

    current_time = time.time() if now is None else now
    future = [window for window in windows if isinstance(window["reset_epoch"], float) and window["reset_epoch"] > current_time]
    exhausted = [window for window in future if window["used_percent"] is not None and window["used_percent"] >= 100]
    candidates = exhausted or future
    next_window = (
        max(candidates, key=lambda item: item["reset_epoch"])
        if exhausted
        else min(candidates, key=lambda item: item["reset_epoch"])
        if candidates
        else None
    )
    primary = next((window for window in windows if window["name"] == "primary"), None)
    five_hour = next((window for window in windows if window["window_duration_mins"] == 300), None)
    if five_hour is None and windows and all(window["window_duration_mins"] is None for window in windows):
        five_hour = primary
    return {
        "ordinary_usage_allowed": allowed,
        "reset_at": next_window["reset_at"] if next_window else None,
        "reset_epoch": next_window["reset_epoch"] if next_window else None,
        "primary_used_percent": primary["used_percent"] if primary else None,
        "primary_reset_at": primary["reset_at"] if primary else None,
        "primary_reset_epoch": primary["reset_epoch"] if primary else None,
        "five_hour_used_percent": five_hour["used_percent"] if five_hour else None,
        "five_hour_reset_at": five_hour["reset_at"] if five_hour else None,
        "five_hour_reset_epoch": five_hour["reset_epoch"] if five_hour else None,
        "five_hour_window_found": five_hour is not None,
    }


def resolve_codex_cli(value: str | None = None) -> str:
    if value is not None:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("codex_path must be a non-empty command or executable path")
        candidate = Path(value).expanduser()
        if candidate.is_file():
            return str(candidate.resolve())
        found = shutil.which(value.strip())
    else:
        found = shutil.which("codex")
    if not found:
        raise ValueError("Codex CLI was not found on PATH; install `codex` or pass `codex_path`.")
    return str(Path(found).resolve())


def build_exec_args(
    cli_path: str,
    prompt: str,
    *,
    sandbox: str = "workspace-write",
    skip_git_repo_check: bool = True,
    model: str | None = None,
) -> list[str]:
    if not isinstance(prompt, str) or not prompt.strip():
        raise ValueError("prompt must be a non-empty string")
    if sandbox not in {"read-only", "workspace-write", "danger-full-access"}:
        raise ValueError("sandbox must be 'read-only', 'workspace-write', or 'danger-full-access'")
    args = [cli_path, "exec", "--json", "-s", sandbox]
    if skip_git_repo_check:
        args.append("--skip-git-repo-check")
    if model and model.strip():
        args.extend(["-m", model.strip()])
    args.append(prompt)
    return args


def build_resume_args(
    cli_path: str,
    session_id: str,
    *,
    prompt: str | None = None,
    skip_git_repo_check: bool = False,
    model: str | None = None,
) -> list[str]:
    args = [cli_path, "exec", "--json", "resume"]
    if skip_git_repo_check:
        args.append("--skip-git-repo-check")
    if model and model.strip():
        args.extend(["-m", model.strip()])
    args.extend([normalize_session_id(session_id), prompt.strip() if (isinstance(prompt, str) and prompt.strip()) else CONTINUE_PROMPT])
    return args


def _start_process(args: list[str], *, cwd: str | Path | None = None, rpc: bool = False) -> subprocess.Popen[str]:
    if os.name == "nt" and Path(args[0]).suffix.lower() in {".cmd", ".bat"}:
        command: Any = subprocess.list2cmdline(args)
        use_shell = True
    else:
        command = args
        use_shell = False
    return subprocess.Popen(
        command,
        cwd=str(cwd) if cwd is not None else None,
        shell=use_shell,
        stdin=subprocess.PIPE if rpc else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE if not rpc else subprocess.DEVNULL,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )


def _read_jsonl_process(process: subprocess.Popen[str], session_id: str = "") -> dict[str, Any]:
    """Read CLI JSONL events and summarize one turn without retaining secrets."""
    last_message = ""
    error_message = ""
    quota_error = False
    transient_relay_error = False
    saw_turn_completed = False
    stderr_lines: list[str] = []

    def drain_stderr() -> None:
        stderr = getattr(process, "stderr", None)
        if stderr is None:
            return
        for line in stderr:
            if len(stderr_lines) < 30:
                stderr_lines.append(line.rstrip())

    stderr_thread = threading.Thread(target=drain_stderr, daemon=True)
    stderr_thread.start()

    if process.stdout is not None:
        for line in process.stdout:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(event, dict):
                continue
            event_type = event.get("type")
            if event_type == "thread.started" and isinstance(event.get("thread_id"), str):
                try:
                    session_id = normalize_session_id(event["thread_id"])
                except ValueError:
                    pass
            elif event_type == "turn.completed":
                saw_turn_completed = True
            elif event_type in {"turn.failed", "error"}:
                error_message = _event_error(event)
                quota_error = quota_notice_kind(error_message) is not None
                transient_relay_error = is_transient_relay_cli_error(error_message)
            elif event_type == "item.completed":
                item = event.get("item")
                if isinstance(item, dict) and item.get("type") == "agent_message" and isinstance(item.get("text"), str):
                    last_message = item["text"][-2000:]

    return_code = process.wait()
    stderr_thread.join(timeout=1.0)
    if not error_message and stderr_lines and return_code != 0:
        error_message = " | ".join(stderr_lines[-5:])[:2000]
        quota_error = quota_notice_kind(error_message) is not None
        transient_relay_error = is_transient_relay_cli_error(error_message)

    if return_code == 0 and saw_turn_completed:
        status = "needs_review"
    elif quota_error:
        status = "quota_still_exhausted"
    elif transient_relay_error:
        status = "transient_relay_error"
    else:
        status = "failed"
    if return_code == 0 and not saw_turn_completed:
        error_message = error_message or "Codex CLI exited successfully without a turn.completed event."

    return {
        "session_id": session_id,
        "status": status,
        "exit_code": return_code,
        "last_message": last_message,
        "last_error": error_message[:2000],
        "quota_error": quota_error,
        "transient_relay_error": transient_relay_error,
    }


def run_exec(
    cli_path: str,
    prompt: str,
    workspace: str | Path,
    *,
    sandbox: str = "workspace-write",
    skip_git_repo_check: bool = True,
    model: str | None = None,
) -> dict[str, Any]:
    """启动一次非交互式 `codex exec --json`，自动捕获 thread_id 并返回摘要。"""
    root = Path(workspace).resolve()
    if not root.is_dir():
        raise ValueError("workspace must be an existing directory")
    args = build_exec_args(cli_path, prompt, sandbox=sandbox, skip_git_repo_check=skip_git_repo_check, model=model)
    process = _start_process(args, cwd=root)
    return _read_jsonl_process(process, "")


def run_resume(
    cli_path: str,
    session_id: str,
    workspace: str | Path,
    *,
    prompt: str | None = None,
    skip_git_repo_check: bool = False,
    model: str | None = None,
) -> dict[str, Any]:
    """Run one non-interactive resume and return a small, secret-free summary."""
    session_id = normalize_session_id(session_id)
    root = Path(workspace).resolve()
    if not root.is_dir():
        raise ValueError("workspace must be an existing directory")
    args = build_resume_args(cli_path, session_id, prompt=prompt, skip_git_repo_check=skip_git_repo_check, model=model)
    process = _start_process(args, cwd=root)
    return _read_jsonl_process(process, session_id)


def _send_rpc(process: subprocess.Popen[str], payload: dict[str, Any]) -> None:
    if process.stdin is None:
        raise RuntimeError("Codex app-server stdin is unavailable")
    process.stdin.write(json.dumps(payload, separators=(",", ":")) + "\n")
    process.stdin.flush()


def _wait_rpc_response(messages: queue.Queue[str | None], expected_id: int, timeout: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Codex app-server did not return a response in time")
        try:
            line = messages.get(timeout=remaining)
        except queue.Empty as exc:
            raise TimeoutError("Codex app-server did not return a response in time") from exc
        if line is None:
            raise RuntimeError("Codex app-server exited before returning a response")
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(message, dict):
            continue
        if message.get("method") == "error" and isinstance(message.get("params"), dict):
            params = message["params"]
            detail = str(params.get("message") or params.get("error") or "Codex app-server reported an error")[:500]
            if expected_id == 2:
                raise RuntimeError(f"Codex app-server request failed: {detail}")
            continue
        if message.get("id") != expected_id:
            continue
        if isinstance(message.get("error"), dict):
            error = message["error"]
            detail = str(error.get("message") or error.get("code") or "request failed")[:500]
            raise RuntimeError(f"Codex app-server request failed: {detail}")
        result = message.get("result")
        if not isinstance(result, dict):
            raise RuntimeError("Codex app-server returned an invalid response")
        return result


def read_account_rate_limits(cli_path: str, workspace: str | Path | None = None, *, timeout: float = 20.0) -> dict[str, Any]:
    """Query the official Codex account state through app-server's read-only RPC."""
    response = _app_server_request(
        cli_path,
        "account/rateLimits/read",
        {"excludeResetCreditDetails": True},
        workspace,
        timeout=timeout,
    )
    return parse_rate_limit_response(response)


def read_thread_status(cli_path: str, session_id: str, workspace: str | Path, *, timeout: float = 20.0) -> dict[str, Any]:
    """Read the newest saved turn so a completed task is never restarted needlessly."""
    response = _app_server_request(
        cli_path,
        "thread/turns/list",
        {"threadId": normalize_session_id(session_id), "limit": 1, "sortDirection": "desc", "itemsView": "notLoaded"},
        workspace,
        timeout=timeout,
    )
    turns = response.get("data") if isinstance(response, dict) else None
    if not isinstance(turns, list):
        raise ValueError("Codex app-server did not return the saved thread turns")
    if not turns:
        return {"status": "unknown", "quota_error": False, "transient_relay_error": False, "last_error": "The saved CLI thread has no readable turns."}
    # sortDirection="desc" 返回最新 turn 在下标 0
    latest = turns[0]
    if not isinstance(latest, dict):
        raise ValueError("Codex app-server returned an invalid saved thread turn")
    status = str(latest.get("status") or "unknown")
    error = latest.get("error")
    error_text = _event_error({"error": error}) if error else ""
    return {
        "status": status,
        "quota_error": quota_notice_kind(error_text) is not None,
        "transient_relay_error": is_transient_relay_cli_error(error_text),
        "last_error": error_text[:2000],
    }


def _app_server_request(
    cli_path: str,
    method: str,
    params: dict[str, Any],
    workspace: str | Path | None,
    *,
    timeout: float,
) -> dict[str, Any]:
    cwd = Path(workspace).resolve() if workspace is not None else None
    if cwd is not None and not cwd.is_dir():
        raise ValueError("workspace must be an existing directory")
    process = _start_process([cli_path, "app-server", "--listen", "stdio://"], cwd=cwd, rpc=True)
    messages: queue.Queue[str | None] = queue.Queue()

    def collect_output() -> None:
        try:
            if process.stdout is not None:
                for line in process.stdout:
                    messages.put(line)
        finally:
            messages.put(None)

    reader = threading.Thread(target=collect_output, name="pwork-codex-app-server-reader", daemon=True)
    reader.start()
    try:
        _send_rpc(
            process,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"clientInfo": {"name": "persistent-work-orchestrator", "version": VERSION}, "capabilities": {"experimentalApi": True}},
            },
        )
        _wait_rpc_response(messages, 1, timeout)
        _send_rpc(process, {"jsonrpc": "2.0", "method": "initialized", "params": {}})
        _send_rpc(process, {"jsonrpc": "2.0", "id": 2, "method": method, "params": params})
        return _wait_rpc_response(messages, 2, timeout)
    finally:
        if process.stdin is not None:
            try:
                process.stdin.close()
            except OSError:
                pass
        try:
            process.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=2.0)


def _event_error(event: dict[str, Any]) -> str:
    error = event.get("error")
    if isinstance(error, dict):
        details = [str(error.get(key)) for key in ("codexErrorInfo", "code", "message") if error.get(key)]
        return " ".join(details)[:2000] if details else "Codex CLI reported a failed turn"
    if isinstance(error, str):
        return error[:2000]
    return str(event.get("message") or "Codex CLI reported a failed turn")[:2000]
