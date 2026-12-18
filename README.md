# Persistent Work Orchestrator

A local MCP server and resident daemon for bounded, resumable work through OpenAI-compatible **Chat Completions** or **Responses** relays. The daemon survives Codex/MCP stdio restarts, stores job state and action receipts in SQLite, retries selected transient errors with durable backoff, and stops at explicit request limits. It does not reproduce GPT-6.3 Astra's native persistent reasoning.

Requirements: Python 3.10 or later. Python 3.11+ uses only the standard library; Python 3.10 needs the optional `tomli` package for Codex config mode.

## What runs where

- `daemon.py serve` is the resident loopback-only service. It owns the SQLite queue and runs one model job at a time.
- `mcp_server.py` is the MCP stdio bridge. Codex starts it as a normal local MCP process; it talks to the daemon over authenticated `127.0.0.1` HTTP.
- `common.py` loads non-secret configuration and creates a random local control token. In CC Switch mode, the daemon reads the active Codex provider's bearer token from `config.toml` into process memory for each request. In manual mode, it reads the key from an environment variable. Neither mode writes the upstream key to plugin config, the job database, or logs.
- Jobs use one bounded upstream request per model cycle. Each cycle may return several local file actions, whose receipts are included in the next cycle. Workspace tools are `list_files`, `read_file`, and opt-in `write_file`; there is no shell, delete, or network action.

## Codex plugin and bundled skill

This repository is also packaged as a local Codex plugin. The persistent-work skill is in skills/persistent-work/; it guides the model through durable goals, resumable worker jobs, safe handoffs, and workspace checkpoints. Its scripts/checkpoint.py creates and validates checkpoint JSON. The skill guides the workflow; it does not grant a model Astra's native persistent reasoning or make the relay see the full Codex conversation.

The package exposes nine MCP tools: pwork_start_job, pwork_get_job, pwork_list_jobs, pwork_get_events, pwork_pause_job, pwork_resume_job, pwork_cancel_job, pwork_confirm_complete, and pwork_service_status. The local marketplace catalog is at .agents/plugins/marketplace.json.

### Install from a local checkout

1. Open PowerShell at this repository root and create a private config beside the plugin files. The example follows the active Codex provider in `~/.codex/config.toml`; edit `workspace_root` to the folder tree the worker may access. The example keeps the database, logs, and local control token under D:/ai/persistent-work/runtime.

    Copy-Item ./config.example.json ./config.json
    notepad ./config.json

2. Start the daemon. In CC Switch mode it reads the active direct provider from Codex config and does not prompt for a key. Manual mode securely prompts for the relay API key and keeps it in process memory:

    ./start-daemon.ps1

3. Register this repository's local marketplace and confirm Codex can read it:

    codex plugin marketplace add .
    codex plugin marketplace list

4. List and install the plugin with Codex CLI, then restart the Codex desktop app:

    codex plugin list --json --marketplace persistent-work-local --available
    codex plugin add persistent-work-orchestrator@persistent-work-local
    codex plugin list

The plugin's MCP entry launches mcp_server.py with Python. It reads config.json from the installed plugin folder and connects to the resident daemon. Ensure Python 3.11+ is available as python; Python 3.10 also works for CC Switch mode when the tomli package is installed. Keep API keys out of config.json, source control, and logs. Install the plugin after creating config.json so the local plugin cache receives the private non-secret settings file. Runtime state remains under D:/ai/persistent-work/runtime. After editing the source, reinstall the local plugin so Codex refreshes the cached copy.

## Configure

If you install the Codex plugin from the local marketplace above, its plugin manifest registers the MCP server for you. Skip the manual MCP TOML setup in step 3 below. Use this section for a direct MCP setup without installing the plugin.

1. Copy `config.example.json` to `config.json`. The example uses `provider_source: "codex_config"` and follows the selected Codex provider in `~/.codex/config.toml`. Set `workspace_root` to the directory tree this worker may access. Relative `data_dir` paths are resolved from the directory containing `config.json`.
2. On Windows, run `start-daemon.ps1`. In Codex config mode, the daemon reads the selected provider's bearer token into memory and follows the current model, base URL, and wire API before each upstream request. In manual mode, the script securely prompts for the key and passes it to the hidden daemon process through its environment. The daemon remains resident until stopped. No key is written to a file by the worker.
3. Merge the contents of `mcp-config.example.toml` into the Codex `config.toml` MCP section. If your package is in another directory, replace the example absolute paths. Restart/reload the MCP connection. If the daemon is already running, the MCP process does not need the API key. In Codex config mode the bridge can start the daemon so you can inspect status; starting a model job still requires a direct provider credential. In manual mode, provide the configured environment variable before starting the bridge. The example approval mode prompts for state-changing tools such as start/resume; status and event reads remain read-only.

For example, from this package directory in PowerShell:

```powershell
Copy-Item .\config.example.json .\config.json
notepad .\config.json
.\start-daemon.ps1
```

The example MCP block points at this output directory. Keep `config.json` private and outside source control; `.gitignore` excludes it and the default runtime directory.

The example allows at most four upstream calls per batch and forty per job, with a 20-second minimum between requests. Every retry counts against these budgets. After a batch cap, the worker pauses for review before a new bounded batch. Increase the job limit only when the relay account permits it. `pwork_*` status and event tools do not use the relay.

If another local application already owns the default control port 18765, leave it running and set `control_port` in `config.json` to a free loopback port, such as 18767. Restart the daemon and reload the MCP connection.

## Calling the skill and the MCP worker

Typing `$persistent-work` invokes the bundled skill. The skill decides whether host Goals, checkpoints, or the MCP worker fit the task; it does not start an MCP job for every ordinary task. Ask for a relay-backed background job when you want the worker, for example: “Use the persistent-work MCP worker for this task and keep the workspace read-only.” The model should call `pwork_start_job` only when the MCP tools are visible, the task is appropriate for a separate relay request, and sending its context to that relay is authorized.

The worker runs only after `config.json` exists and the daemon can start. If the MCP tools do not appear in Codex, reload or restart the client after installing/enabling this plugin. Use `pwork_service_status` to confirm the current provider, model, wire format, and whether a credential is available. Worker request counters and job state are separate from the Codex chat; invoking the skill alone does not start the worker loop.

## CC Switch automatic provider following

The example config follows the active provider from `~/.codex/config.toml`. Automatic following is supported when CC Switch is in Direct mode and the selected Codex provider has a `base_url`, `wire_api`, the active `model`, and `experimental_bearer_token` in that file. The daemon rereads these values before each upstream request, so a provider switch takes effect without restarting the daemon. The bearer token stays in process memory and is not copied into plugin config or SQLite.

Use CC Switch Direct mode for this automatic path. The adapter checks `~/.cc-switch/cc-switch.db` when present and refuses to use a stale Direct provider if CC Switch reports local Routing/Aggregation mode for Codex. Those modes may route through a local gateway and managed credential, which does not expose the selected upstream relay URL/key to this worker. If your CC Switch database is stored elsewhere, set `ccswitch_db_path` in `config.json`. When the adapter reports that Routing/Aggregation is active or no direct credential is available, switch to Direct mode or use manual configuration with a relay URL, model, API mode, and `PWORK_API_KEY` environment variable. Never put a key value in `config.json`.

Switch providers between jobs, or pause the current job first. Each new model request follows the currently selected provider, so switching CC Switch during a job changes where its next call goes. Provider cooldowns are shared by this local worker, so switching relays immediately after a retry event may still wait for the recorded cooldown.

For manual settings, set `provider_source` to `manual` in `config.json`, then fill the relay URL and exact model ID. For example:

```json
{
  "provider_source": "manual",
  "api_base_url": "https://relay.example/v1",
  "api_mode": "responses",
  "model": "your-relay-model-id",
  "api_key_env": "PWORK_API_KEY",
  "workspace_root": "C:/Users/your-name/Documents/Codex",
  "data_dir": "D:/ai/persistent-work/runtime"
}
```

On Windows, `start-daemon.ps1` securely prompts for the API key. If you start the daemon directly, set `PWORK_API_KEY` in that process first. Manual mode does not follow CC Switch model, URL, or key changes.


## Use the MCP tools

- `pwork_start_job`: provide the original task text and success checks exactly as given when they must carry across retries or handoffs; the service stores those strings verbatim. Choose a workspace under the configured root. Set `allow_workspace_writes=true` only when the task is authorized to modify that workspace. Set `max_calls_per_batch` and `max_total_calls` within the configured limits.
- `pwork_get_job`, `pwork_list_jobs`, and `pwork_get_events`: inspect status and receipts without spending upstream requests.
- `pwork_pause_job` and `pwork_cancel_job`: stop before another model request. An in-flight HTTP request cannot be recalled; if pause arrives during it, the response is saved and resulting file actions are skipped.
- `pwork_resume_job`: start a new bounded batch, optionally with user guidance. It refuses to resume before the recorded cooldown. A timeout, connection loss, or daemon restart during an in-flight request can leave an uncertain request; inspect its events and pass `confirm_uncertain=true` only when you want to risk another call.
- `pwork_confirm_complete`: the model's completion claim remains `needs_review` until a person reviews the evidence/artifacts and confirms it.

HTTP 429, 500, 502, 503, 504, and Cloudflare 520–524 responses use persisted exponential backoff with jitter. Defaults allow three retries per failure incident and twelve per job. The service honors `Retry-After` and applies a shared relay cooldown to block fresh jobs while the relay recovers. Retry events record request IDs, HTTP statuses and wait lengths without recording API keys or upstream response bodies.

Every retry consumes both batch and job request budgets. When a retry or request cap is reached, inspect `pwork_get_job` and `pwork_get_events` for the stopping reason. Timeouts, connection losses, 408 responses and malformed replies are not automatically retried because the relay may already have processed the request; inspect these outcomes before continuing.

An explicit context-length error triggers up to four local compaction steps. The fixed system prompt, original goal text and success checks remain unchanged while old action receipts and the stored summary are shortened. If the minimum context still fails, the job pauses. A relay turn-limit error can trigger one fresh, stateless request with the same prompt, goal and checks. The worker keeps the same SQLite-backed `pwork_*` job and does not attach a relay conversation ID. Handoff still obeys all request limits.

## Relay compatibility and limits

With `api_mode = "responses"`, the adapter sends non-streaming `POST /responses` requests with `model`, `instructions`, `input` and `store: false`. It parses `output_text` and Responses message content. With `api_mode = "chat_completions"`, it sends `POST /chat/completions`. Selecting Responses wire format does not enable Astra-only persistent reasoning, background execution, hosted `clock`, or native compaction. The worker does not open or control Codex chats and cannot intercept Codex's own `/responses` request; use the `persistent-work` skill's pre-limit handoff when the host warns that its context or turn budget is nearly exhausted.

The local SQLite database stores task goals, success checks, summaries, compaction level, retry state and recent file-action receipts; file reads may be sent to the configured relay. It never stores the API key. The random control token is stored under `data_dir`. Workspace actions hide that directory. The daemon runs hidden after manual startup and does not install itself as a Windows service or start automatically after reboot. Persisted `retry_wait` jobs resume after a daemon process restart. A job interrupted during an in-flight request is paused for event review. The control API stays bound to loopback.

## Recover Codex host requests

The `pwork_*` worker cannot see a request that Codex itself sends to the provider. If the Codex provider `base_url` points directly at an external relay such as `https://jarvisai.to/v1`, a 503 from `/responses` can fail before this MCP service is involved. To make host requests retryable, run the optional loopback proxy in this package:

```powershell
Copy-Item .\host-proxy.example.json .\host-proxy.json
notepad .\host-proxy.json
.\start-host-proxy.ps1
python .\host_proxy.py status --config .\host-proxy.json
```

Then change only the custom provider's `base_url` in the Codex configuration to `http://127.0.0.1:18766/v1` and restart Codex. Keep the existing `wire_api = "responses"`, model, authorization token and provider headers. The proxy forwards those headers to the configured upstream, binds only to loopback, does not persist request bodies or bearer tokens, and writes only status, request IDs, cooldowns and retry events to SQLite. The proxy handles 429, 500, 502, 503, 504 and Cloudflare 520–524 before any successful response bytes are returned. It forwards streaming responses. A timeout, connection loss or partial stream is marked uncertain and is never replayed automatically.

To make the one-line host change with a timestamped backup, start the proxy first, then run `configure-host-proxy.ps1`. It checks the proxy health endpoint, edits only `[model_providers.custom].base_url`, refuses non-loopback targets, and prints the backup path. Use `-SkipHealthCheck` only when you have another verified way to keep the proxy ready:

```powershell
.\configure-host-proxy.ps1 -CodexConfigPath "$env:USERPROFILE\.codex\config.toml"
```

The proxy has its own bounded policy: three retries per host request, a 3–30 second exponential delay with jitter, a shared persisted cooldown and a 300-second request lifetime. The longer lifetime accommodates relays that take about a minute to return a gateway error while still bounding one host call. If the relay's `Retry-After` is longer than the remaining lifetime, it returns the last upstream status and keeps the cooldown for the next request. Event history is capped at 1,000 records so an overnight run does not grow the proxy database without bound.

## Stop and verify

Stop the daemon with:

```powershell
python .\daemon.py stop
```

Run the local tests with:

```powershell
python -m unittest discover -s tests -v
```

The tests use only temporary directories and local mock HTTP servers. They do not call `jarvisai.to` or the configured relay.

Run the host-proxy tests together with the worker tests:

```powershell
python -m unittest discover -s tests -v
```

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
