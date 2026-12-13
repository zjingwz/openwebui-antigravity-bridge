# openwebui-antigravity-bridge

[中文文档](./README_zh.md)

Stream **Antigravity CLI (`agy`)** into **Open WebUI** with real-time token streaming, collapsible native tool/workflow cards, live progress status, multi-turn conversation resume, and **zero Open WebUI page freezes**.

---

## Why This Exists

Connecting a CLI agent like `agy -p` to Open WebUI naively has three common pain points:

1. **Open WebUI UI freezes completely during a task** — Open WebUI's `execute_pipe()` invokes synchronous `def pipe()` directly on the FastAPI/uvicorn `asyncio` event loop. A blocking `requests.post()` locks the entire web UI until the agent finishes.
2. **No streaming output** — Waiting minutes in silence until `agy -p` returns the final text feels broken and triggers reverse-proxy timeouts.
3. **Invisible agent workflow** — You can't see which commands, files, MCP tools, or subagents the agent is running until everything finishes.

### How This Project Solves All Three

- **Pure async Open WebUI Pipe (`openwebui/antigravity_pipe.py`)**: Uses `async def pipe()`, `httpx.AsyncClient`, and `starlette.responses.StreamingResponse` so Open WebUI's event loop never blocks while tasks run.
- **Real-time SSE bridge (`bridge/agy_webui_bridge.py`)**: Wraps the official `agy -p --output-format stream-json`, forwards `init`, `step_update`, `text_delta`, `tool_info`, `subagent_info`, and `result` incrementally over SSE, and sends periodic heartbeats to keep proxies alive.
- **Native Open WebUI Responses API workflow rendering**: Translates `agy` stream events directly into Open WebUI's built-in Responses API items (`response.output_text.delta` + paired `function_call`/`function_call_output` collapsible cards) plus `__event_emitter__` live status updates — no frontend forks required.
- **Pluggable execution backends**: Works out of the box with `local` (direct CLI, stdlib only), `docker` (`docker exec`, stdlib only), or `ssh-docker` (remote Docker host over SSH via `paramiko`).

---

## Architecture

```text
Open WebUI Browser
   │  (SSE + WebSocket status, UI stays 100% responsive)
   ▼
Open WebUI Pipe (openwebui/antigravity_pipe.py)
   │  async httpx.AsyncClient -> POST /chat/stream (Bearer auth)
   ▼
Bridge Server (bridge/agy_webui_bridge.py)
   │  Single-flight / configurable concurrency semaphore + chat_id -> conversation_id store
   │  Executor: local | docker | ssh-docker
   ▼
Official Antigravity CLI (`agy -p --output-format stream-json`)
```

---

## Quick Start

### 1. Start the Bridge

#### Option A: Local CLI (`AGY_EXECUTOR=local`, zero external dependencies)

```bash
export AGY_BRIDGE_TOKEN="replace-with-a-random-secret"
export AGY_EXECUTOR="local"
export AGY_WORKDIR="/path/to/workspace"

python3 bridge/agy_webui_bridge.py --host 127.0.0.1 --port 8771
```

#### Option B: Local Docker Container (`AGY_EXECUTOR=docker`, zero external dependencies)

```bash
export AGY_BRIDGE_TOKEN="replace-with-a-random-secret"
export AGY_EXECUTOR="docker"
export AGY_DOCKER_CONTAINER="agy-agent"
export AGY_WORKDIR="/workspace"
export AGY_HOME="/home/nonroot"

python3 bridge/agy_webui_bridge.py --host 0.0.0.0 --port 8771
```

#### Option C: Remote Docker Host via SSH (`AGY_EXECUTOR=ssh-docker`)

```bash
pip install -r requirements.txt  # installs paramiko
cp .env.example .env
# Edit .env with AGY_EXECUTOR=ssh-docker and AGY_SSH_* values
set -a && source .env && set +a

python3 bridge/agy_webui_bridge.py --host 0.0.0.0 --port 8771
```

Verify the bridge is up:

```bash
curl -s http://127.0.0.1:8771/health
```

### 2. Install the Pipe in Open WebUI

1. Open Open WebUI → **Admin Panel → Functions → `+` (Create Function)**.
2. Paste the contents of [`openwebui/antigravity_pipe.py`](./openwebui/antigravity_pipe.py) and save.
3. Enable the function, then click the **Valves (gear icon)** and configure:
   - `base_url`: Bridge URL reachable from the Open WebUI container (e.g., `http://host.docker.internal:8771` or `http://agy-bridge:8771`).
   - `api_key`: The same value as `AGY_BRIDGE_TOKEN`.
   - `models`: Comma-separated model IDs (default: `gemini-4-hydrogen,gemini-4-neon`).
   - `show_workflow`: `true` to show collapsible tool-call cards.
   - `ui_language`: `en` (default) or `zh` for live workflow & status messages.
4. Select one of the Antigravity models in a new chat and send a prompt.

### Slash Commands & Quota Check

- `/usage` or `/quota` — Query 5-hour & weekly quota without entering the agent queue.
- **Universal `agy` slash-command passthrough (`//<cmd>` or `/agy <cmd>`)** — Open WebUI's browser frontend intercepts a few built-in slash commands (such as `/compact`, `/status`, `/fork`). Prefix any `agy` slash command with `//` (e.g., `//compact`, `//status`, `//fork`) or `/agy ` (e.g., `/agy compact`) to bypass Open WebUI's frontend and forward `/<cmd>` directly to `agy`. Commands not intercepted by Open WebUI (e.g., `/plan`, `/grill-me`, custom skills) work directly with a single `/`.

---

## Configuration Reference

| Environment Variable | Default | Description |
| --- | --- | --- |
| `AGY_BRIDGE_TOKEN` | *(required)* | Shared Bearer token for `POST /chat`, `POST /chat/stream`, `DELETE /conversations/<id>` |
| `AGY_TOKEN_FILE` | *(empty)* | Alternative file path containing the Bearer token |
| `AGY_BRIDGE_HOST` | `127.0.0.1` | Listen address |
| `AGY_BRIDGE_PORT` | `8771` | Listen port |
| `AGY_EXECUTOR` | `local` | Execution backend: `local`, `docker`, or `ssh-docker` |
| `AGY_BIN` | `agy` | Path or name of the `agy` binary |
| `AGY_WORKDIR` | `/workspace` | Working directory passed to `agy` |
| `AGY_HOME` | *(empty)* | Optional `HOME` override for `agy` |
| `AGY_DOCKER_CONTAINER` | `agy-agent` | Target container name (`docker` / `ssh-docker` modes) |
| `AGY_MODELS` | `gemini-4-hydrogen,gemini-4-neon` | Allowed model IDs |
| `AGY_DEFAULT_MODEL` | First item in `AGY_MODELS` | Default model if omitted |
| `AGY_PRINT_TIMEOUT` | `0` | `--print-timeout` in seconds (`0` = wait until workflow completes) |
| `AGY_IDLE_TIMEOUT` | `1800` | Inactivity timeout in seconds when no output is received (`0` disables) |
| `AGY_PERMISSION_FLAG` | `--dangerously-skip-permissions` | Permission flag passed to `agy -p` (e.g. `--mode accept-edits`) |
| `AGY_MAX_CONCURRENCY` | `1` | Max simultaneous `agy` runs (`1` = single-flight; see note below) |
| `AGY_LOCK_WAIT` | `120` | Max seconds a queued request waits for a free slot |
| `AGY_HEARTBEAT_INTERVAL` | `5` | SSE heartbeat interval in seconds |
| `AGY_STATE_FILE` | `./data/conversations.json` | JSON file mapping Open WebUI `chat_id` → `agy` `conversation_id` |
| `AGY_LOG_FILE` | *(empty)* | Optional audit log file path |

---

## Concurrency & Responsible Use

- **Single-flight by default (`AGY_MAX_CONCURRENCY=1`)**: If a second chat sends a message while a task is already running, it enters a non-blocking queue (showing a live "Queued..." status) instead of freezing Open WebUI or colliding on the same workspace. You can raise `AGY_MAX_CONCURRENCY`, but be aware that parallel runs share the workspace directory, consume more RAM, and increase rate-limit risk.
- **Self-hosted personal bridge**: This project invokes the official, unmodified `agy` CLI using your own local CLI authentication. It does **not** extract, copy, or proxy OAuth tokens and is **not** intended for multi-tenant resale or public exposure. Always bind the bridge to localhost or a private Docker network with a strong `AGY_BRIDGE_TOKEN`.

---

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

---

## License

[MIT](./LICENSE)
