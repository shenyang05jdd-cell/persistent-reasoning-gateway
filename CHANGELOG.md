# Changelog

## 2.2.0 — 2026-12-20

- **Zero-buffer SSE streaming & compressed-error fix (`host_proxy.py`)**: switched SSE forwarding and first-chunk peeking to `read1(4096)` to eliminate 16KB–64KB token buffering lag, and forced `Accept-Encoding: identity` on proxied relay requests so compressed Chinese/JSON transient errors and `retry_after` fields are always parsed accurately.
- **Anti-drift & diminishing-returns protection (`codex_cli.py`, `daemon.py`, `mcp_server.py`, `pwork.py`)**:
  - Every `auto_iterate` round now re-anchors the exact original `goal` and optional `non_goals` (`--non-goal`).
  - Added workspace-fingerprint stagnation detection: 2 consecutive rounds with zero workspace changes automatically stop as `stopped_no_progress` instead of burning API budget.
  - Added explicit `[BLOCKED]` handoff (`blocked_needs_human`) when human decisions are required.
  - Added optional objective `verify_command` (`--verify`) run by the daemon after each turn; failing verification blocks premature `[TASK_COMPLETE]` and pins the failure tail to the next round's prompt.
- **Tighter `$persistent-work` skill (`SKILL.md`, `checkpoint.py`)**: added scope-lock rules, three anti-drift/anti-busywork principles, and backward-compatible `non_goals` (`--non-goal`) support in checkpoints.

## 2.1.0 — 2026-12-20

- Added one-click `python pwork.py setup` onboarding (attaches relay proxy, enables CC Switch auto-watcher, registers MCP + `$persistent-work` skill, installs login autostart, and starts services).
- Added live `CodexProxyWatcher` in `daemon.py` + `POST /__pwork_proxy__/reload` in `host_proxy.py`: switching providers in CC Switch now automatically hot-reloads the proxy upstream with zero downtime, clears old relay cooldowns, and seamlessly re-attaches `~/.codex/config.toml`.
- Added eager non-blocking daemon bootstrap on MCP server launch (`mcp_server.py`) plus cross-platform OS login autostart (`python pwork.py autostart install|remove|status`, hidden VBS launcher on Windows with zero console flash).

## 2.0.0 — 2026-12-20

- Added unified cross-platform CLI `pwork.py` (`init`, `install-mcp`, `proxy-setup`, `proxy-restore`, `start`, `stop`, `status`, `run`, `tasks`, `task`, `cancel`).
- Major `host_proxy.py` upgrade for CC Switch and third-party API relays:
  - Removed the global forwarding lock so concurrent Codex requests and SSE streams run in parallel.
  - Added full HTTP method pass-through (`GET/POST/PUT/PATCH/DELETE/OPTIONS`) and `Transfer-Encoding: chunked` request body support.
  - Added multi-upstream automatic failover (`upstream_fallbacks`), soft-error detection (e.g. "no available channel" / "无可用渠道"), JSON body `retry_after` parsing, SSE first-chunk error/empty-stream interception, transport-error retries, self-loop protection, and token-authenticated shutdown.
- Major autonomous iteration & 5h-quota auto-resume upgrade (`codex_cli.py`, `daemon.py`, `mcp_server.py`):
  - Added `pwork_run_codex_task` and `pwork_list_codex_tasks` to launch and monitor `codex exec --json` without manual UUID copying.
  - Added multi-window 5h-quota continuation (`max_resumes`), relay-error automatic turn resume, and `auto_iterate` continuous optimization mode.
  - Fixed MCP 5-second timeout bug when calling `codex app-server` (raised to 60s).
  - Fixed official subscription startup crash when `~/.codex/config.toml` has no third-party `model_provider`.
  - Fixed `action_receipts` 1000-event truncation bug; added `edit_file` and `search_files` to relay worker; removed hardcoded personal paths and relay domains.

## 1.1.2 — 2026-12-20

- Replaced manual quota reset-time entry with official Codex account usage monitoring through `codex app-server`.
- Added bounded five-minute usage monitoring and one-shot resume on recognized quota failure.

## 1.1.1 — 2026-12-20

- Added one-shot MCP scheduler for resuming a saved Codex CLI session after a plan usage-limit reset.
