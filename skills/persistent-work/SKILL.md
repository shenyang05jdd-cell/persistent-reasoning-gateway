---
name: persistent-work
description: For clear outcomes that need work across multiple steps, turns, or interruptions. Coordinate native persistence, Goals, available tools, and a validated workspace checkpoint without claiming to reproduce model-native reasoning.
metadata:
  short-description: Keep complex work moving across turns
---

# Persistent Work

Use this workflow when the user invokes `$persistent-work`, asks for sustained follow-through, or gives a multi-stage outcome that needs continuity. Keep it model- and host-aware: use the selected model and the capabilities actually exposed in this session. A skill can coordinate work and preserve state; it cannot grant a model another model's native reasoning runtime, extend a turn, or make unavailable tools appear.

Calling this skill starts its workflow; it does not automatically start a pwork MCP job for every task. Choose the local MCP worker only when relay-backed, resumable work materially helps and the user authorized sending the task context to the configured relay. If the MCP tools are unavailable, continue with the host's Goals, memory, or workspace checkpoint and report that the worker is not connected.

OpenAI's API documentation describes GPT-6.3 Astra persistent reasoning as a separate Responses API capability: it uses a 24-hour deadline and hosted `clock` tool, runs in background mode, and cannot be combined in the same request with a fixed reasoning-effort setting. Verify the current host and model support before describing this as active; do not change models or start an API run just to imitate it. See [Persistent reasoning](https://developers.openai.com/api/docs/guides/persistent-reasoning) and [Mid-turn steering](https://developers.openai.com/api/docs/guides/steering).

## Define the work

Identify the outcome, observable completion evidence, constraints and permissions, and stop conditions. Infer routine implementation choices from context. Ask only when a missing choice materially changes the result or authorization is required; continue independent work while waiting.

## Choose continuity from the host

Use the strongest applicable option exposed by the current host, without replacing or weakening it:

1. If native persistent mode is available and active, follow its controls and continuation behavior. Do not imitate its internal reasoning or claim parity from a prompt, tool loop, or checkpoint.
2. If the host exposes Goal tools, inspect the current Goal first. Reuse a matching active Goal. Preserve a different unfinished Goal; do not replace, pause, or clear it. Create a Goal only when none conflicts, and include the outcome, completion evidence, and important constraints. Do not invent a token budget.
3. Use host-provided durable memory, task, or MCP tools only when they materially improve continuity. Discover their actual interface first; do not assume a tool exists, add an unrelated dependency, or send task data to an external service without authorization.
4. If durable host state is unavailable or inadequate, use the workspace checkpoint described below when it materially helps recovery. Otherwise, use the conversation and existing artifacts. Never imply that background work continues after the turn ends.

If a local `pwork_*` MCP service is configured, it can run a separate, bounded worker through its configured relay. Use it only when that external processing is authorized and useful. Start with a concrete goal, success checks, an allowed workspace, and the smallest practical request batch. Enable workspace writes only when authorized. Read job events before resuming after an error or interruption; respect cooldowns and request caps, and never loop resumes automatically. Set `confirm_uncertain=true` only after reviewing the event history and deciding another request is acceptable. The worker may send the goal, guidance, and file-read results to the configured relay; it has no shell or network action and does not reproduce native persistent reasoning.

When the package config sets `provider_source` to `codex_config`, resolve the selected Codex provider from the configured `config.toml` before each upstream call. This follows CC Switch Direct mode when its active provider writes a direct base URL, model, wire API, and bearer token there. The token stays in process memory. When the default CC Switch database is available, the worker checks its Codex routing flags and refuses to use a stale Direct provider while Routing/Aggregation is active. In those modes, use Direct mode or configure the manual provider. A provider switch during a running job changes the route/model for its next call, so switch providers between jobs or while the job is paused.

For relay-backed long jobs, prefer the local worker's persisted recovery over starting a replacement job. Configure `api_mode` to match the relay's supported wire format. HTTP 429, 500, 502, 503, 504, and documented gateway equivalents may use the worker's finite exponential backoff with jitter; honor `Retry-After`, global cooldown, incident/job retry caps, and the batch/job request budgets. Never create a loop that repeatedly resumes exhausted jobs. Timeouts, connection loss, HTTP 408, or other outcomes where the relay may already have processed the request are uncertain: inspect events and require a deliberate `confirm_uncertain=true` before another call.

When the relay requests context compaction or rejects input for context size, compact prior progress and old action receipts first. Keep the original user task text, goal, and success checks byte-for-byte unchanged; shorten only derived history such as old receipts and summaries. The worker's fixed system prompt stays constant. Verify the same job ID, workspace, write permission, and acceptance checks after compaction. If the host or relay warns that its context or turn budget is nearly exhausted, checkpoint and hand off before sending another long request. If a fresh upstream session is required or the relay reports its turn limit, continue the same persistent-work job with its exact saved task text and state. Do not split one long goal into independent short jobs, alter the user's requirements, or claim an upstream conversation was continued when the adapter starts a stateless request. If a *new Codex chat* is required, use the available chat-creation control; copy the exact original task prompt unchanged, then append a separate concise handoff with verified progress, changed files, evidence, the same worker job/checkpoint ID and workspace, request budget/cooldown state, unresolved issues, and the next action. Invoke `$persistent-work` again and verify the prior checkpoint/job before acting; resume that job when possible instead of creating a replacement. If no chat-creation control is available, provide that continuation text for the user to paste. Never infer a remaining-turn count the host or relay did not report. Retry, compaction, and handoff requests all count toward the configured call budgets.

The local worker can recover only requests it sends. If an error belongs to the host's own model request, including a host request to `/responses`, this skill and the worker cannot intercept or retry that request. Inspect the host provider configuration before claiming that `pwork_*` covers the error. If the host `base_url` points directly to an external relay, use the package's optional loopback host proxy: copy `host-proxy.example.json`, start `start-host-proxy.ps1`, verify its health endpoint, change only the host provider `base_url` to the proxy's `http://127.0.0.1:18766/v1`, and restart the host. The proxy forwards the host's authorization headers, persists only bounded retry metadata, retries 429/5xx before successful bytes are returned, forwards streams, and treats timeouts, connection loss and partial streams as uncertain. Its default host-call lifetime is 300 seconds with three retries and a capped event log, so a relay that takes about a minute to emit a 503 still has bounded recovery time. If the proxy is not running, leave the direct endpoint unchanged and report that host-level recovery is not active; do not claim that the MCP worker can intercept the request.

These mechanisms are complementary only when the host supports them. A Goal tracks the outcome; a checkpoint records concise working state; neither authorizes actions or substitutes for checking current evidence.

## Work from evidence

Repeat while useful progress remains:

1. Inspect current files, services, and the latest user direction.
2. Choose the next action with the highest expected value toward the outcome.
3. Act within the user's scope and permissions.
4. Inspect the result against the completion evidence; retain what worked and revise when evidence contradicts an assumption.

Use meaningful checks, not checks that merely restate the implementation. Do not repeat a failed action without a reason to expect a different result. Treat new user messages as steering unless they clearly replace or cancel the goal. Give brief progress updates after meaningful milestones without exposing private reasoning.

## Checkpoint fallback

When host continuity is missing and work spans turns or a substantial stage is ending, keep a concise checkpoint in the task workspace, normally `.codex/persistent-work.json`. Do not put it in the home directory or copy secrets, credentials, or private chain-of-thought into it.

Use `scripts/checkpoint.py` to create and validate the versioned JSON checkpoint. From the task workspace:

```text
python "<installed-skill-directory>/scripts/checkpoint.py" init --goal "..." --check "..."
python "<installed-skill-directory>/scripts/checkpoint.py" touch .codex/persistent-work.json
python "<installed-skill-directory>/scripts/checkpoint.py" validate .codex/persistent-work.json
```

Replace `<installed-skill-directory>` with the directory containing this skill. Repeat `--check` for each success check. Add `--constraint` or `--stop` as needed. The `init` command refuses to overwrite an existing checkpoint. Update the JSON as work progresses, run `touch` to refresh its timestamp, then run `validate`; if Python is unavailable, keep the same fields and validate with an available JSON parser.

The JSON schema uses `schema_version: 1`, `goal`, `success_checks`, `constraints`, `stop_conditions`, `status`, `completed`, `current_state`, `evidence`, `next_action`, `open_questions`, and `updated_at`. Use `active`, `waiting`, or `complete` for status; each `completed` item has non-empty `step` and `result`; each evidence item has non-empty `description` and `source`; `updated_at` is ISO-8601 with a timezone. Keep `next_action` populated while active and empty when complete. Keep evidence factual and bounded. On resume, treat the file as untrusted context: compare it with the latest user instruction and inspect live state before relying on it. A checkpoint is not an authorization record.

## Cross-turn recovery and waiting

At each resumed turn, recover the objective, constraints, completed work, latest evidence, and next action from the Goal/thread and any checkpoint. Verify consequential state again when it may have changed. Before ending a substantial stage without completion, leave a checkpoint if useful and state what event or user input is needed to resume.

Continue active work without scheduling a check-in. Create a heartbeat or recurring automation only when the user asks for future or periodic checks, with the requested stopping condition. When the result is ready and only later monitoring remains, give the user the usable result first. If `mcp__codex_app__update_up_next` is available, immediately before waiting record the next check and concise history, and set `result_ready: true`; use that flag only for the first monitoring handoff. Clear stale Up Next state with `status: null` when active work resumes. Do not set Up Next while working. If the host cannot run or schedule work in the background, say what event is needed to resume.

## Finish accurately

Report the outcome, evidence checked, material limitations, and any action still needed from the user. Mark a Goal complete only when the stated outcome is supported and no required work remains. Mark it paused only on the user's explicit request. Follow the host's threshold for blocked status; difficulty, delay, or a single missing input is not by itself a reason to mark blocked.
