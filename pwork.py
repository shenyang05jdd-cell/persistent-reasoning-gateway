#!/usr/bin/env python3
"""Unified cross-platform CLI for Persistent Work Orchestrator.

Quickest onboarding (one command):
  python pwork.py setup

All commands:
  setup         One-click setup: proxy-setup + install-mcp + autostart + start
  init          Create default config.json / host-proxy.json
  install-mcp   Register MCP server in ~/.codex/config.toml & sync $persistent-work skill
  proxy-setup   Attach fault-tolerant relay proxy & enable automatic CC Switch syncing
  proxy-restore Disable auto-proxy, restore Codex base_url, and stop host-proxy
  autostart     Install / remove / check OS login autostart (Windows/macOS/Linux)
  start         Start local daemon (with CC Switch auto-watcher) and host-proxy
  stop          Stop local daemon and host-proxy
  status        Check health, auto-watcher state, and running tasks
  run           Start an unattended long-running Codex CLI task
  tasks         List recent autonomous Codex tasks
  task          Show details of one Codex task
  cancel        Cancel a queued/monitoring/scheduled Codex task
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any

import host_proxy
from common import (
    DEFAULT_CONFIG,
    DEFAULT_DATA_DIR,
    PACKAGE_DIR,
    VERSION,
    atomic_write_text,
    default_config_dict,
    find_active_codex_provider,
    get_control_token,
    is_loopback_url,
    load_config,
    pick_codex_provider,
    replace_provider_base_url_in_toml,
    request_local,
    validate_api_base_url,
    wait_for_daemon,
)

# 向后兼容别名（供单元测试及外部脚本引用）
_replace_provider_base_url_in_toml = replace_provider_base_url_in_toml

AUTOSTART_NAME = "PersistentWorkGateway"


def _spawn_detached(cmd: list[str], *, log_path: Path, env: dict[str, str] | None = None) -> int:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_handle = log_path.open("a", encoding="utf-8")
    kwargs: dict[str, Any] = {
        "cwd": str(PACKAGE_DIR),
        "env": env or os.environ.copy(),
        "stdin": subprocess.DEVNULL,
        "stdout": log_handle,
        "stderr": log_handle,
        "close_fds": True,
    }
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
        proc = subprocess.Popen(cmd, **kwargs)
        return proc.pid
    finally:
        log_handle.close()


def _wait_proxy(cfg: host_proxy.ProxyConfig, seconds: float = 6.0) -> bool:
    deadline = time.monotonic() + seconds
    url = f"http://{cfg.listen_host}:{cfg.listen_port}/health"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=0.8) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                if data.get("service") == "persistent-work-host-proxy":
                    return True
        except Exception:
            time.sleep(0.2)
    return False


def _backup_file(path: Path) -> Path:
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    backup = Path(f"{path}.{stamp}.bak")
    shutil.copy2(path, backup)
    return backup


def _upsert_mcp_section_in_toml(raw_toml: str, snippet: str) -> str:
    """替换或追加 `[mcp_servers.persistent_work]` 及其子工具配置段。"""
    pattern = r"(?ms)^\[mcp_servers\.persistent_work(?:\.[^\]]+)?\].*?(?=^\[(?!mcp_servers\.persistent_work)|\Z)"
    cleaned = re.sub(pattern, "", raw_toml).rstrip()
    return (cleaned + "\n\n" if cleaned else "") + snippet.strip() + "\n"


def _build_mcp_snippet(config_path: Path) -> str:
    py_exe = Path(sys.executable).resolve().as_posix()
    server_py = (PACKAGE_DIR / "mcp_server.py").resolve().as_posix()
    pkg_dir = PACKAGE_DIR.resolve().as_posix()
    cfg_str = config_path.resolve().as_posix()
    return f"""[mcp_servers.persistent_work]
command = "{py_exe}"
args = ["{server_py}"]
cwd = "{pkg_dir}"
env = {{ PWORK_CONFIG = "{cfg_str}" }}
startup_timeout_sec = 15
tool_timeout_sec = 75
"""


def _sync_skill_to_codex_home() -> Path | None:
    src = PACKAGE_DIR / "skills" / "persistent-work"
    if not src.is_dir():
        return None
    dest = Path.home() / ".codex" / "skills" / "persistent-work"
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(src, dest, dirs_exist_ok=True)
    return dest


def _set_config_auto_proxy(config_path: Path, proxy_path: Path, enabled: bool) -> None:
    if config_path.is_file():
        data = json.loads(config_path.read_text(encoding="utf-8"))
    else:
        data = default_config_dict()
    data["auto_attach_host_proxy"] = enabled
    data["host_proxy_config_path"] = str(proxy_path.resolve().as_posix())
    atomic_write_text(config_path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    try:
        cfg = load_config(config_path)
        request_local(cfg, {"op": "set_auto_proxy", "args": {"enabled": enabled}}, timeout=2.0)
    except Exception:
        pass


def _ensure_daemon_running(config_path: Path | None = None) -> Any:
    config = load_config(config_path if (config_path and config_path.is_file()) else None)
    if wait_for_daemon(config, seconds=0.3):
        return config
    config.data_dir.mkdir(parents=True, exist_ok=True)
    get_control_token(config)
    env = os.environ.copy()
    if config.config_path.is_file():
        env["PWORK_CONFIG"] = str(config.config_path)
    cmd = [sys.executable, str(PACKAGE_DIR / "daemon.py"), "serve"]
    if config.config_path.is_file():
        cmd.extend(["--config", str(config.config_path)])
    pid = _spawn_detached(cmd, log_path=config.log_path, env=env)
    if not wait_for_daemon(config, seconds=8.0):
        raise RuntimeError(f"Daemon failed to start (PID {pid}). Check log: {config.log_path}")
    return config


def _start_proxy_if_configured(proxy_config_path: Path) -> tuple[bool, str]:
    if not proxy_config_path.is_file():
        return False, f"skipped ({proxy_config_path.name} not found)"
    cfg = host_proxy.load_config(proxy_config_path)
    if _wait_proxy(cfg, seconds=0.4):
        return True, f"already running on http://{cfg.listen_host}:{cfg.listen_port}{cfg.local_base_path}"
    log_path = cfg.data_dir / "host-proxy.log"
    pid = _spawn_detached([sys.executable, str(PACKAGE_DIR / "host_proxy.py"), "serve", "--config", str(proxy_config_path)], log_path=log_path)
    if not _wait_proxy(cfg, seconds=6.0):
        raise RuntimeError(f"Host proxy failed to start (PID {pid}). Check log: {log_path}")
    return True, f"started (PID {pid}) on http://{cfg.listen_host}:{cfg.listen_port}{cfg.local_base_path} -> {cfg.upstream_base_url}"


# ---------------------------------------------------------------------------
# 跨平台开机自启（无需管理员权限，Windows 下无黑框）
# ---------------------------------------------------------------------------


def _windows_autostart_vbs_path() -> Path:
    return DEFAULT_DATA_DIR.parent / "autostart-launch.vbs"


def _build_windows_vbs(python_exe: Path, config_path: Path, proxy_path: Path) -> str:
    pwork_py = (PACKAGE_DIR / "pwork.py").resolve()
    py_str = str(python_exe.resolve()).replace('"', '""')
    cmd_str = f'""{py_str}"" ""{pwork_py}"" --config ""{config_path.resolve()}"" --proxy-config ""{proxy_path.resolve()}"" start'
    return f'Set WshShell = CreateObject("WScript.Shell")\nWshShell.Run "{cmd_str}", 0, False\n'


def _autostart_install(config_path: Path, proxy_path: Path) -> str:
    py_exe = Path(sys.executable).resolve()
    if os.name == "nt":
        import winreg

        vbs_path = _windows_autostart_vbs_path()
        atomic_write_text(vbs_path, _build_windows_vbs(py_exe, config_path, proxy_path))
        reg_val = f'wscript.exe "{vbs_path}"'
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, r"Software\Microsoft\Windows\CurrentVersion\Run", 0, winreg.KEY_SET_VALUE) as key:
            winreg.SetValueEx(key, AUTOSTART_NAME, 0, winreg.REG_SZ, reg_val)
        return f"Windows HKCU Run registered ({AUTOSTART_NAME} -> {vbs_path})"

    if sys.platform == "darwin":
        plist_path = Path.home() / "Library" / "LaunchAgents" / "com.persistentwork.gateway.plist"
        plist_path.parent.mkdir(parents=True, exist_ok=True)
        plist = f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.persistentwork.gateway</string>
  <key>ProgramArguments</key>
  <array>
    <string>{py_exe}</string>
    <string>{(PACKAGE_DIR / "pwork.py").resolve()}</string>
    <string>--config</string><string>{config_path.resolve()}</string>
    <string>--proxy-config</string><string>{proxy_path.resolve()}</string>
    <string>start</string>
  </array>
  <key>RunAtLoad</key><true/>
</dict>
</plist>
"""
        atomic_write_text(plist_path, plist)
        return f"macOS LaunchAgent written to {plist_path}"

    desktop_path = Path.home() / ".config" / "autostart" / "persistent-work-gateway.desktop"
    desktop_path.parent.mkdir(parents=True, exist_ok=True)
    desktop = (
        "[Desktop Entry]\n"
        "Type=Application\n"
        "Name=Persistent Work Gateway\n"
        f'Exec="{py_exe}" "{(PACKAGE_DIR / "pwork.py").resolve()}" --config "{config_path.resolve()}" --proxy-config "{proxy_path.resolve()}" start\n'
        "Hidden=false\n"
        "NoDisplay=true\n"
        "X-GNOME-Autostart-enabled=true\n"
    )
    atomic_write_text(desktop_path, desktop)
    return f"Linux autostart entry written to {desktop_path}"


def _autostart_remove() -> str:
    if os.name == "nt":
        import winreg

        removed = False
        try:
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, r"Software\Microsoft\Windows\CurrentVersion\Run", 0, winreg.KEY_SET_VALUE) as key:
                winreg.DeleteValue(key, AUTOSTART_NAME)
                removed = True
        except FileNotFoundError:
            pass
        vbs_path = _windows_autostart_vbs_path()
        if vbs_path.exists():
            vbs_path.unlink()
        return "Windows autostart removed" if removed else "Windows autostart was not installed"

    if sys.platform == "darwin":
        plist_path = Path.home() / "Library" / "LaunchAgents" / "com.persistentwork.gateway.plist"
        if plist_path.exists():
            plist_path.unlink()
            return f"Removed {plist_path}"
        return "macOS LaunchAgent was not installed"

    desktop_path = Path.home() / ".config" / "autostart" / "persistent-work-gateway.desktop"
    if desktop_path.exists():
        desktop_path.unlink()
        return f"Removed {desktop_path}"
    return "Linux autostart entry was not installed"


def _autostart_status() -> dict[str, Any]:
    if os.name == "nt":
        import winreg

        try:
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, r"Software\Microsoft\Windows\CurrentVersion\Run", 0, winreg.KEY_READ) as key:
                val, _ = winreg.QueryValueEx(key, AUTOSTART_NAME)
                return {"installed": True, "platform": "windows", "entry": val}
        except FileNotFoundError:
            return {"installed": False, "platform": "windows"}

    if sys.platform == "darwin":
        plist_path = Path.home() / "Library" / "LaunchAgents" / "com.persistentwork.gateway.plist"
        return {"installed": plist_path.exists(), "platform": "macos", "entry": str(plist_path) if plist_path.exists() else None}

    desktop_path = Path.home() / ".config" / "autostart" / "persistent-work-gateway.desktop"
    return {"installed": desktop_path.exists(), "platform": "linux", "entry": str(desktop_path) if desktop_path.exists() else None}


# ---------------------------------------------------------------------------
# CLI 子命令实现
# ---------------------------------------------------------------------------


def cmd_init(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()
    codex_cfg_path = Path(args.codex_config).expanduser().resolve()

    if config_path.is_file() and not args.force:
        print(f"[ok] {config_path} already exists (use --force to overwrite)")
    else:
        data = default_config_dict()
        data["host_proxy_config_path"] = str(proxy_path.as_posix())
        if args.workspace:
            data["workspace_root"] = str(Path(args.workspace).expanduser().resolve())
        atomic_write_text(config_path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        print(f"[created] {config_path}")

    detected_upstream = args.upstream
    if not detected_upstream and codex_cfg_path.is_file():
        try:
            _, provider = pick_codex_provider(codex_cfg_path)
            if provider and isinstance(provider.get("base_url"), str):
                candidate = provider["base_url"].strip().rstrip("/")
                if candidate and candidate != f"http://127.0.0.1:{args.port}/v1":
                    detected_upstream = candidate
        except Exception:
            pass

    if detected_upstream:
        validate_api_base_url(detected_upstream)
        if proxy_path.is_file() and not args.force:
            print(f"[ok] {proxy_path} already exists (use --force to overwrite)")
        else:
            proxy_data: dict[str, Any] = {
                "listen_host": "127.0.0.1",
                "listen_port": args.port,
                "local_base_path": "/v1",
                "upstream_base_url": detected_upstream.rstrip("/"),
                "upstream_fallbacks": [u.strip().rstrip("/") for u in (args.fallback or []) if u.strip()],
                "data_dir": str((DEFAULT_DATA_DIR.parent / "host-proxy-runtime").as_posix()),
                "request_timeout_seconds": 180,
                "max_request_lifetime_seconds": 360,
                "min_request_interval_seconds": 0,
                "max_retries_per_request": 5,
                "retry_base_seconds": 2,
                "retry_max_seconds": 45,
                "retry_jitter_seconds": 1,
                "retry_transport_errors": True,
                "max_event_rows": 1000,
            }
            atomic_write_text(proxy_path, json.dumps(proxy_data, ensure_ascii=False, indent=2) + "\n")
            print(f"[created] {proxy_path} (upstream: {detected_upstream})")
    else:
        print("[info] No third-party relay URL detected in ~/.codex/config.toml (official subscription mode ready).")
    return 0


def cmd_install_mcp(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()
    if not config_path.is_file():
        data = default_config_dict()
        data["host_proxy_config_path"] = str(proxy_path.as_posix())
        atomic_write_text(config_path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        print(f"[created] {config_path}")

    snippet = _build_mcp_snippet(config_path)
    if args.print_only:
        print(snippet)
        return 0

    codex_cfg_path = Path(args.codex_config).expanduser().resolve()
    codex_cfg_path.parent.mkdir(parents=True, exist_ok=True)
    if codex_cfg_path.is_file():
        backup = _backup_file(codex_cfg_path)
        raw = codex_cfg_path.read_text(encoding="utf-8")
        print(f"[backup] {backup}")
    else:
        raw = ""
    updated = _upsert_mcp_section_in_toml(raw, snippet)
    atomic_write_text(codex_cfg_path, updated)
    print(f"[ok] Registered [mcp_servers.persistent_work] in {codex_cfg_path}")
    synced = _sync_skill_to_codex_home()
    if synced:
        print(f"[ok] Synced $persistent-work skill to {synced}")
    print("Restart Codex (desktop app or CLI) to load the persistent_work MCP tools.")
    return 0


def cmd_proxy_setup(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    codex_cfg_path = Path(args.codex_config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()
    if not codex_cfg_path.is_file():
        raise ValueError(f"Codex config not found: {codex_cfg_path}")

    provider_id, provider = pick_codex_provider(codex_cfg_path, getattr(args, "provider", None))
    if not provider_id or not provider:
        raise ValueError(
            f"No custom model_provider found in {codex_cfg_path}. "
            "Configure your relay in CC Switch / Codex first, or pass --provider <name> --upstream <url>."
        )

    current_base = str(provider.get("base_url") or "").strip().rstrip("/")
    proxy_base_url = f"http://127.0.0.1:{args.port}/v1"

    upstream = args.upstream.strip().rstrip("/") if args.upstream else ""
    if not upstream:
        if current_base and current_base != proxy_base_url:
            upstream = current_base
        elif proxy_path.is_file():
            existing = json.loads(proxy_path.read_text(encoding="utf-8"))
            upstream = str(existing.get("upstream_base_url") or "").strip().rstrip("/")
    if not upstream:
        raise ValueError("Could not determine upstream relay URL. Pass --upstream https://your-relay.example/v1")
    validate_api_base_url(upstream)

    existing_fallbacks: list[Any] = []
    if proxy_path.is_file():
        try:
            existing_fallbacks = json.loads(proxy_path.read_text(encoding="utf-8")).get("upstream_fallbacks", [])
        except Exception:
            existing_fallbacks = []
    fallbacks = [u.strip().rstrip("/") for u in args.fallback if u.strip()] if args.fallback else existing_fallbacks

    proxy_data: dict[str, Any] = {
        "listen_host": "127.0.0.1",
        "listen_port": args.port,
        "local_base_path": "/v1",
        "upstream_base_url": upstream,
        "upstream_fallbacks": fallbacks,
        "data_dir": str((DEFAULT_DATA_DIR.parent / "host-proxy-runtime").as_posix()),
        "request_timeout_seconds": 180,
        "max_request_lifetime_seconds": 360,
        "min_request_interval_seconds": 0,
        "max_retries_per_request": 5,
        "retry_base_seconds": 2,
        "retry_max_seconds": 45,
        "retry_jitter_seconds": 1,
        "retry_transport_errors": True,
        "max_event_rows": 1000,
    }

    reloaded_live = False
    if proxy_path.is_file():
        try:
            old_cfg = host_proxy.load_config(proxy_path)
            if old_cfg.listen_port == args.port and list(old_cfg.upstream_fallbacks) == [] and not fallbacks and _wait_proxy(old_cfg, seconds=0.3):
                host_proxy.reload_running_proxy(old_cfg, upstream, persist=True)
                reloaded_live = True
            elif old_cfg.upstream_base_url != upstream or old_cfg.listen_port != args.port or fallbacks:
                host_proxy.stop(old_cfg)
                time.sleep(0.4)
        except Exception:
            pass

    if not reloaded_live:
        atomic_write_text(proxy_path, json.dumps(proxy_data, ensure_ascii=False, indent=2) + "\n")
        _, msg = _start_proxy_if_configured(proxy_path)
        print(f"[proxy] {msg}")
    else:
        print(f"[proxy] live-reloaded on {proxy_base_url} -> {upstream}")

    if current_base != proxy_base_url:
        raw = codex_cfg_path.read_text(encoding="utf-8")
        updated = replace_provider_base_url_in_toml(raw, provider_id, proxy_base_url)
        backup = _backup_file(codex_cfg_path)
        atomic_write_text(codex_cfg_path, updated)
        print(f"[codex] Updated [model_providers.{provider_id}].base_url -> {proxy_base_url}")
        print(f"[backup] {backup}")
    else:
        print(f"[codex] [model_providers.{provider_id}].base_url already points to {proxy_base_url}")

    _set_config_auto_proxy(config_path, proxy_path, True)
    print("[watcher] Auto-sync enabled: future CC Switch provider changes will auto-update host-proxy & re-attach.")
    return 0


def cmd_proxy_restore(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    codex_cfg_path = Path(args.codex_config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()
    _set_config_auto_proxy(config_path, proxy_path, False)
    if not proxy_path.is_file():
        raise ValueError(f"Host proxy config not found: {proxy_path}")
    cfg = host_proxy.load_config(proxy_path)
    host_proxy.stop(cfg)

    if codex_cfg_path.is_file():
        provider_id, _ = pick_codex_provider(codex_cfg_path, getattr(args, "provider", None))
        if provider_id:
            raw = codex_cfg_path.read_text(encoding="utf-8")
            updated = replace_provider_base_url_in_toml(raw, provider_id, cfg.upstream_base_url)
            backup = _backup_file(codex_cfg_path)
            atomic_write_text(codex_cfg_path, updated)
            print(f"[codex] Restored [model_providers.{provider_id}].base_url -> {cfg.upstream_base_url}")
            print(f"[backup] {backup}")
    return 0


def cmd_autostart(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()
    if args.action == "install":
        print(f"[autostart] {_autostart_install(config_path, proxy_path)}")
        return 0
    if args.action == "remove":
        print(f"[autostart] {_autostart_remove()}")
        return 0
    print(json.dumps(_autostart_status(), ensure_ascii=False, indent=2))
    return 0


def cmd_setup(args: argparse.Namespace) -> int:
    """真正的一键丝滑配置：挂代理 + 开 CC Switch 自动跟随 + 装 MCP/Skill + 配开机自启 + 启动服务。"""
    codex_cfg_path = Path(args.codex_config).expanduser().resolve()
    config_path = Path(args.config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()

    if not args.no_proxy and codex_cfg_path.is_file():
        provider_id, provider = pick_codex_provider(codex_cfg_path, args.provider)
        if provider_id and provider and provider.get("base_url"):
            proxy_ns = argparse.Namespace(
                config=str(config_path),
                proxy_config=str(proxy_path),
                codex_config=str(codex_cfg_path),
                provider=args.provider,
                upstream=args.upstream,
                fallback=args.fallback,
                port=args.port,
            )
            cmd_proxy_setup(proxy_ns)
        else:
            print("[proxy] No third-party provider detected in Codex config.toml; skipping proxy-setup (official mode ready).")

    mcp_ns = argparse.Namespace(
        config=str(config_path),
        proxy_config=str(proxy_path),
        codex_config=str(codex_cfg_path),
        print_only=False,
    )
    cmd_install_mcp(mcp_ns)

    if not args.no_autostart:
        print(f"[autostart] {_autostart_install(config_path, proxy_path)}")

    # 若旧 daemon 正在运行，重启以加载最新 config.json / watcher 设置
    try:
        cfg = load_config(config_path if config_path.is_file() else None)
        request_local(cfg, {"op": "shutdown"}, timeout=2.0)
        time.sleep(0.4)
    except Exception:
        pass

    start_ns = argparse.Namespace(config=str(config_path), proxy_config=str(proxy_path), no_proxy=args.no_proxy)
    cmd_start(start_ns)
    print("\nAll set! Restart Codex once; CC Switch switches and OS reboots are now handled automatically.")
    return 0


def cmd_start(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()
    config = _ensure_daemon_running(config_path)
    status = request_local(config, {"op": "service_status"}, timeout=5.0)
    print(f"[daemon] ready on http://{config.control_host}:{config.control_port}")
    print(json.dumps(status.get("result", status), ensure_ascii=False, indent=2))
    if not args.no_proxy:
        _, msg = _start_proxy_if_configured(proxy_path)
        print(f"[proxy] {msg}")
    return 0


def cmd_stop(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()
    config = load_config(config_path if config_path.is_file() else None)
    try:
        request_local(config, {"op": "shutdown"}, timeout=3.0)
        print("[daemon] stopped")
    except Exception:
        print("[daemon] not running")
    if proxy_path.is_file():
        cfg = host_proxy.load_config(proxy_path)
        host_proxy.stop(cfg)
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    proxy_path = Path(args.proxy_config).expanduser().resolve()
    config = load_config(config_path if config_path.is_file() else None)
    print("=== Daemon ===")
    try:
        res = request_local(config, {"op": "service_status"}, timeout=5.0)
        print(json.dumps(res.get("result", res), ensure_ascii=False, indent=2))
    except Exception as exc:
        print(f"not running ({exc})")

    print("\n=== Host Proxy ===")
    if proxy_path.is_file():
        host_proxy.status(host_proxy.load_config(proxy_path))
    else:
        print("not configured (run `python pwork.py proxy-setup` if you use a third-party API relay)")

    print("\n=== Autostart ===")
    print(json.dumps(_autostart_status(), ensure_ascii=False, indent=2))
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    config = _ensure_daemon_running(config_path)
    payload: dict[str, Any] = {
        "goal": args.goal,
        "workspace": str(Path(args.workspace).expanduser().resolve()),
        "sandbox": args.sandbox,
        "max_resumes": args.max_resumes,
        "auto_iterate": args.auto_iterate,
        "usage_threshold_percent": args.threshold,
        "skip_git_repo_check": not args.require_git,
    }
    if args.non_goal:
        payload["non_goals"] = [item.strip() for item in args.non_goal if item.strip()]
    if args.verify:
        payload["verify_command"] = args.verify.strip()
    if args.model:
        payload["model"] = args.model
    if args.continue_prompt:
        payload["continue_prompt"] = args.continue_prompt
    res = request_local(config, {"op": "start_codex_task", "args": payload}, timeout=30.0)
    if not res.get("ok"):
        raise RuntimeError(res.get("error", "failed to start codex task"))
    task = res["result"]
    print(json.dumps(task, ensure_ascii=False, indent=2))
    print(f"\nTask queued! Track progress anytime with: python pwork.py task {task['resume_id']}")
    return 0


def cmd_tasks(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    config = load_config(config_path if config_path.is_file() else None)
    res = request_local(config, {"op": "list_codex_resumes", "args": {"limit": args.limit}}, timeout=10.0)
    print(json.dumps(res.get("result", res), ensure_ascii=False, indent=2))
    return 0


def cmd_task(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    config = load_config(config_path if config_path.is_file() else None)
    res = request_local(config, {"op": "get_codex_resume", "args": {"resume_id": args.resume_id}}, timeout=10.0)
    print(json.dumps(res.get("result", res), ensure_ascii=False, indent=2))
    return 0


def cmd_cancel(args: argparse.Namespace) -> int:
    config_path = Path(args.config).expanduser().resolve()
    config = load_config(config_path if config_path.is_file() else None)
    res = request_local(config, {"op": "cancel_codex_resume", "args": {"resume_id": args.resume_id}}, timeout=10.0)
    print(json.dumps(res.get("result", res), ensure_ascii=False, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pwork.py", description=f"Persistent Work Orchestrator CLI v{VERSION}")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG), help="Path to config.json")
    parser.add_argument("--proxy-config", default=str(host_proxy.DEFAULT_CONFIG), help="Path to host-proxy.json")
    parser.add_argument("--codex-config", default=str(Path.home() / ".codex" / "config.toml"), help="Path to Codex config.toml")

    sub = parser.add_subparsers(dest="command", required=True)

    p_setup = sub.add_parser("setup", help="One-click setup: proxy + CC Switch auto-sync + MCP/skill + autostart + start")
    p_setup.add_argument("--provider", default=None, help="Target provider name under [model_providers.*]")
    p_setup.add_argument("--upstream", default=None, help="Override upstream relay URL")
    p_setup.add_argument("--fallback", action="append", default=[], help="Optional backup relay URL (repeatable)")
    p_setup.add_argument("--port", type=int, default=18766, help="Local proxy port (default: 18766)")
    p_setup.add_argument("--no-proxy", action="store_true", help="Skip host-proxy setup (official subscription only)")
    p_setup.add_argument("--no-autostart", action="store_true", help="Skip OS login autostart registration")
    p_setup.set_defaults(func=cmd_setup)

    p_init = sub.add_parser("init", help="Generate default config.json and optional host-proxy.json")
    p_init.add_argument("--workspace", default=None, help="Optional workspace root restriction (default: '*' any directory)")
    p_init.add_argument("--upstream", default=None, help="Third-party relay base URL, e.g. https://your-relay.example/v1")
    p_init.add_argument("--fallback", action="append", default=[], help="Optional backup relay URL (repeatable)")
    p_init.add_argument("--port", type=int, default=18766, help="Host proxy loopback port (default: 18766)")
    p_init.add_argument("--force", action="store_true", help="Overwrite existing config files")
    p_init.set_defaults(func=cmd_init)

    p_mcp = sub.add_parser("install-mcp", help="Register persistent_work MCP server in ~/.codex/config.toml & sync skill")
    p_mcp.add_argument("--print-only", action="store_true", help="Print TOML snippet without editing config.toml")
    p_mcp.set_defaults(func=cmd_install_mcp)

    p_ps = sub.add_parser("proxy-setup", help="Attach fault-tolerant relay proxy & enable automatic CC Switch syncing")
    p_ps.add_argument("--provider", default=None, help="Target provider name under [model_providers.*] (auto-detected if omitted)")
    p_ps.add_argument("--upstream", default=None, help="Override upstream relay URL (auto-read from config.toml if omitted)")
    p_ps.add_argument("--fallback", action="append", default=[], help="Optional backup relay URL (repeatable)")
    p_ps.add_argument("--port", type=int, default=18766, help="Local proxy port (default: 18766)")
    p_ps.set_defaults(func=cmd_proxy_setup)

    p_pr = sub.add_parser("proxy-restore", help="Disable auto-proxy, restore Codex base_url, and stop proxy")
    p_pr.add_argument("--provider", default=None, help="Target provider name under [model_providers.*]")
    p_pr.set_defaults(func=cmd_proxy_restore)

    p_auto = sub.add_parser("autostart", help="Manage OS login autostart (install / remove / status)")
    p_auto.add_argument("action", choices=["install", "remove", "status"])
    p_auto.set_defaults(func=cmd_autostart)

    p_start = sub.add_parser("start", help="Start daemon (and host-proxy if configured)")
    p_start.add_argument("--no-proxy", action="store_true", help="Only start the daemon")
    p_start.set_defaults(func=cmd_start)

    p_stop = sub.add_parser("stop", help="Stop daemon and host-proxy")
    p_stop.set_defaults(func=cmd_stop)

    p_status = sub.add_parser("status", help="Show daemon, host-proxy, and autostart status")
    p_status.set_defaults(func=cmd_status)

    p_run = sub.add_parser("run", help="Launch an autonomous long-running Codex CLI task")
    p_run.add_argument("goal", help="Task prompt / objective")
    p_run.add_argument("--non-goal", action="append", default=[], help="Explicit out-of-scope boundary to prevent drift (repeatable)")
    p_run.add_argument("--verify", default=None, help="Optional objective verification command run after each turn (e.g. 'pytest')")
    p_run.add_argument("--workspace", default=".", help="Target project directory (default: current directory)")
    p_run.add_argument("--sandbox", default="workspace-write", choices=["read-only", "workspace-write", "danger-full-access"])
    p_run.add_argument("--model", default=None, help="Optional model override")
    p_run.add_argument("--max-resumes", type=int, default=10, help="Max auto-recovery / iteration rounds (1-50, default: 10)")
    p_run.add_argument("--auto-iterate", action="store_true", help="Keep optimizing across turns until `[TASK_COMPLETE]` or max-resumes")
    p_run.add_argument("--threshold", type=int, default=90, help="5h quota monitor threshold percent (50-99, default: 90)")
    p_run.add_argument("--continue-prompt", default=None, help="Custom continuation prompt")
    p_run.add_argument("--require-git", action="store_true", help="Enforce Codex git-repo check")
    p_run.set_defaults(func=cmd_run)

    p_tasks = sub.add_parser("tasks", help="List recent autonomous Codex tasks")
    p_tasks.add_argument("--limit", type=int, default=20)
    p_tasks.set_defaults(func=cmd_tasks)

    p_task = sub.add_parser("task", help="Inspect one autonomous Codex task")
    p_task.add_argument("resume_id")
    p_task.set_defaults(func=cmd_task)

    p_cancel = sub.add_parser("cancel", help="Cancel a queued/monitoring/scheduled Codex task")
    p_cancel.add_argument("resume_id")
    p_cancel.set_defaults(func=cmd_cancel)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
