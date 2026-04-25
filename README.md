# AgentDispatcher

A reactive task dispatch service that routes work items to AI agents (ACP-compatible) or shell commands. It provides reliable delivery with acknowledgement, retry logic, and timeout monitoring.

## Problem It Solves

When multiple AI agents need to delegate work to each other across session boundaries, tasks can be lost if the receiving agent crashes or never acknowledges receipt. AgentDispatcher solves this by:

- Persisting every dispatch in SQLite before any execution attempt
- Requiring agents to call back with ack/done/fail over HTTP
- Automatically retrying failed dispatches
- Marking timed-out dispatches so they can be re-queued

## Architecture

```
Event Sources
  ├── polling_source    — scans SQLite for scheduled rows every 5s
  ├── trigger_subject   — HTTP POST /dispatch pushes immediately into the stream
  └── callback_source   — agent callbacks update state via /dispatch/{id}/ack|done|fail
          |
          v
    RxPY Observable (merged stream)
          |
          v
    group_by(to_agent) → buffer_with_time(5s) → batch dispatch
          |
          v
    Executor Layer
      ├── ShellExecutor      — subprocess.run, marks done/failed
      ├── AcpExecutor        — acpx session ensure + prompt, marks dispatched
      └── CodeReviewExecutor — PR diff cache + run-reviewers, marks done/failed

Side loops (daemon threads):
  TimeoutMonitor  — AGENT_NO_ACK (30s after dispatched), AGENT_NO_REPORT (per timeout_minutes after acked)
  RetryManager    — resets failed → scheduled, up to max_retries (default 2)
```

## Dispatch Lifecycle

```
scheduled
  → pending      (claimed by polling source, being processed)
  → dispatched   (executor launched subprocess / ran command)
  → acknowledged (agent called POST /ack)
  → done         (agent called POST /done, or ShellExecutor succeeded)
  → failed       (no ack within 30s, no report within timeout_minutes, or executor error)
  → blocked      (CALLBACK_FAILED — requires human review, never auto-retried)
```

On service restart, `pending`, `dispatched`, and `acknowledged` records are all reset to `scheduled` (crash recovery). `blocked` and `done` records are never touched.

## Installation

Requires Python 3.10+.

```bash
pip install fastapi uvicorn rxpy requests croniter pytest httpx
```

## Usage

### Start the service

```bash
python3 agent-dispatcher.py serve
# Default: localhost:8765, DB: ~/AgentDispatcher/agent_dispatcher.db

python3 agent-dispatcher.py serve --host 0.0.0.0 --port 9000 --db /var/data/dispatch.db
```

### Trigger a dispatch

```bash
python3 agent-dispatcher.py trigger --json '{
  "from_agent": "sender",
  "to_agent": "receiver",
  "executor": "acp",
  "issue": "ISSUE-123",
  "priority": "high",
  "timeout_minutes": 60,
  "payload": {
    "agent": "receiver",
    "task": "Do the thing described in ISSUE-123."
  }
}'

# From file
python3 agent-dispatcher.py trigger --file dispatch.json
```

If the service is not running, `trigger` falls back to writing directly to the SQLite DB.

### List / inspect dispatches

```bash
python3 agent-dispatcher.py list
python3 agent-dispatcher.py list --status failed
python3 agent-dispatcher.py get <dispatch-id>
```

## Dispatch Schema

| Field | Type | Required | Notes |
|---|---|---|---|
| `executor` | string | yes | `"acp"`, `"shell"`, or `"codeReview"` |
| `payload` | object | yes | executor-specific (see below) |
| `from_agent` | string | no | sender identity |
| `to_agent` | string | no | target agent name |
| `issue` | string | no | issue ID (used for dedup) |
| `when` | string | no | `"now"` (default) or cron expression |
| `priority` | string | no | `"high"`, `"normal"`, etc. |
| `timeout_minutes` | int | no | default 60 |

### ACP payload

For ACP-compatible agents (kiro-cli, claude, etc.). `task` or `description` is required.

```json
{
  "agent": "receiver",
  "task": "Description of what the agent should do."
}
```

### Shell payload

```json
{
  "command": "echo hello",
  "timeout_seconds": 30
}
```

### CodeReview payload

```json
{
  "pr_url": "https://bitbucket.org/<workspace>/<repo>/pull-requests/<id>",
  "issue_id": "ISSUE-XXX"
}
```

Trusted sources are configured via environment variables — see [Configuration](#configuration).

## Deduplication

If a dispatch with the same `issue` + `to_agent` already exists in a non-terminal state, a new dispatch with the same pair is rejected with `DISPATCH_DUPLICATE`.

## HTTP API

| Method | Path | Description |
|---|---|---|
| `POST` | `/dispatch` | Create a new dispatch |
| `GET` | `/dispatch/{id}` | Get a single dispatch |
| `GET` | `/dispatches` | List all dispatches (optional `?status=` filter) |
| `POST` | `/dispatch/{id}/ack` | Agent acknowledges receipt |
| `POST` | `/dispatch/{id}/done` | Agent reports completion |
| `POST` | `/dispatch/{id}/fail` | Agent reports failure |

## Configuration

### Service flags

| Flag | Default | Description |
|---|---|---|
| `--host` | `localhost` | Bind address |
| `--port` | `8765` | HTTP port |
| `--db` | `~/AgentDispatcher/agent_dispatcher.db` | SQLite DB path |

### CodeReview environment variables

| Variable | Description |
|---|---|
| `DISPATCHER_TOOLS_DIR` | Directory containing `get-pr-diff.py` and `run-reviewers.py` |
| `DISPATCHER_TRUSTED_BB_WORKSPACE` | Trusted Bitbucket workspace slug |
| `DISPATCHER_TRUSTED_ORGS` | Comma-separated trusted GitHub org names |

### Pipeline internals (not CLI-configurable)

| Parameter | Default | Description |
|---|---|---|
| `poll_interval_seconds` | 5 | How often SQLite is scanned for scheduled rows |
| `buffer_seconds` | 5.0 | RxPY buffer window for batching per-agent dispatches |
| `ack_timeout_seconds` | 30 | Max wait for agent ack before `AGENT_NO_ACK` |
| `max_retries` | 2 | Max auto-retries for failed dispatches |
| `retry_delay_seconds` | 10 | Delay between retry cycles |

## Running Tests

```bash
# Unit tests
python3 -m pytest test_agent_dispatcher.py -v

# Unit + integration
python3 -m pytest test_agent_dispatcher.py -v -m integration
```

## Systemd Deployment

```bash
# Edit agent-dispatcher.service — set User, WorkingDirectory, ExecStart to match your environment
sudo cp agent-dispatcher.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable agent-dispatcher
sudo systemctl start agent-dispatcher

# Logs
journalctl -u agent-dispatcher -f
```

## Module Reference

| Module | Role |
|---|---|
| `agent-dispatcher.py` | CLI entrypoint: `serve`, `trigger`, `list`, `get` |
| `store.py` | SQLite CRUD, dedup check, crash recovery |
| `server.py` | FastAPI app: callback endpoints + `POST /dispatch` |
| `pipeline.py` | RxPY pipeline: polling + trigger subject + executor routing |
| `executor.py` | `ShellExecutor` (sync) and `AcpExecutor` (acpx session + prompt) |
| `code_review_executor.py` | `CodeReviewExecutor`: PR diff cache + run-reviewers |
| `prompt.py` | Builds merged prompt for ACP agents from dispatch batch |
| `monitor.py` | `AGENT_NO_ACK` and `AGENT_NO_REPORT` timeout detection |
| `retry.py` | Resets `failed` → `scheduled`, respects max retries and no-retry codes |
| `schemas.py` | Validates dispatch JSON before insertion |
