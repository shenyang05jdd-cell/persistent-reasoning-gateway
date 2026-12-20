---
name: persistent-work
description: Run multi-step, long-horizon coding tasks with strict scope lock, anti-drift convergence rules, workspace checkpoints, fault-tolerant relay recovery, and official 5h-quota auto-resume.
metadata:
  short-description: Keep complex work moving without drifting or over-engineering
---

# Persistent Work

Use this workflow when invoked via `$persistent-work` or asked for sustained, multi-turn, or unattended project execution.

## 1. Lock Scope Before Acting (Anti-Drift)

Before making edits, establish four concrete anchors:
1. **Goal**: the exact outcome requested by the user.
2. **Success checks**: objective verification commands or observable artifacts (tests, build, lint, concrete behavior).
3. **Non-goals (Out of Scope)**: files, modules, public APIs, dependencies, or refactoring areas you must **not** touch unless explicitly required.
4. **Baseline**: inspect existing code and run the relevant check/test first so you know what already passes.

Never silently expand scope, introduce unrequested dependencies, or break public interfaces.

## 2. Convergence Discipline (No Busywork, No Thrashing)

Follow these three hard rules on every iteration:

1. **Stay anchored to the original goal**: Before every edit, re-check the original Goal and Non-Goals. If an idea does not directly move a failing check or unmet requirement forward, drop it.
2. **Stop at diminishing returns**: Prioritize in strict order: *blocking bugs -> unmet core requirements -> test/verification coverage*. Once all success checks pass and no material defects remain, **stop immediately** (and emit `[TASK_COMPLETE]` in autonomous mode). Never do cosmetic churn, speculative abstraction, comment padding, or style-only rewrites just to keep iterating.
3. **Break oscillation loops fast**: Make small, verifiable edits. If a change breaks previously passing checks, fix it immediately or revert it before moving on. If the same blocker fails twice without measurable progress, or requires a human product/architecture decision or credentials, **stop immediately** (emit `[BLOCKED]` with the blocker and 2-3 concrete options) instead of guessing.

## 3. Pick the Right Execution Path

1. **Interactive in-thread work** (default):
   - Execute small verify-driven loops in the current thread.
   - When work spans turns, keep `.codex/persistent-work.json` via `scripts/checkpoint.py` (`init --goal ... --check ... --non-goal ...`, `touch`, `validate`). Never store secrets in checkpoints.
2. **Unattended background Codex CLI task (`pwork_run_codex_task`)**:
   - Use when the user wants hands-off iteration across relay hiccups or official 5h quota resets.
   - Pass explicit `non_goals` and an objective `verify_command` (e.g. `pytest`, `npm test`) whenever available.
   - With `auto_iterate=true`, the daemon re-anchors the original goal each round, enforces `verify_command`, and auto-stops on `[TASK_COMPLETE]`, `[BLOCKED]`, or 2 consecutive no-progress rounds.
   - Inspect with `pwork_get_codex_resume` / `pwork_list_codex_tasks`; cancel with `pwork_cancel_codex_resume`.
3. **Existing CLI session 5h-quota monitor (`pwork_schedule_codex_resume`)**:
   - Monitors a saved `codex exec --json` session UUID via `codex app-server` and resumes automatically across official 5h resets (`max_resumes >= 1`).
4. **Lightweight relay file-worker (`pwork_start_job`)**:
   - Use only when a minimal sandboxed file-only loop (no shell access) is specifically desired.

## 4. Relay Fault Tolerance & Finish

- For third-party / CC Switch relay errors (`429/5xx/520-529/disconnects`), the local loopback gateway (`python pwork.py setup`) automatically handles retries and live CC Switch provider syncing.
- Finish only with real verification evidence: report what changed, exact commands/results checked, and any remaining limitations or open decisions.
