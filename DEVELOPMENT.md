# Development Guide

## Running the service

```bash
python3 agent-dispatcher.py serve --host localhost --port 8765

python3 agent-dispatcher.py trigger --json '{"executor":"acp","payload":{"agent":"my-agent","task":"Do something."},"to_agent":"my-agent"}'

python3 agent-dispatcher.py list [--status scheduled|dispatched|done|failed|blocked]
python3 agent-dispatcher.py get <dispatch-id>
```

## Running tests

```bash
# Unit tests
python3 -m pytest test_agent_dispatcher.py -v

# Unit + integration tests
python3 -m pytest test_agent_dispatcher.py -v -m integration

# Single test class
python3 -m pytest test_agent_dispatcher.py::TestShellExecutor -v
```

## Architecture

The service has two independent halves that must both start:

1. **FastAPI HTTP server** (`server.py` → `make_app()`) — handles `/dispatch`, `/dispatch/{id}/ack|done|fail`
2. **RxPY pipeline** (`pipeline.py` → `DispatchPipeline`) — polling loop + trigger subject + executor dispatch

Both are wired together in `cmd_serve()` in `agent-dispatcher.py`. `make_app()` accepts a `pipeline` argument so that `POST /dispatch` can call `pipeline.trigger(row)` for immediate dispatch without waiting for the next poll.

### Module responsibilities

| Module | Role |
|---|---|
| `store.py` | SQLite CRUD, dedup check, crash recovery (reset pending/dispatched/acknowledged → scheduled on startup) |
| `server.py` | FastAPI app factory; ack/done/fail callbacks; `POST /dispatch` with pipeline trigger |
| `pipeline.py` | RxPY merge of polling source + trigger subject; `group_by(to_agent)` + `buffer_with_time`; monitor/retry loop |
| `executor.py` | `ShellExecutor` (sync subprocess.run) and `AcpExecutor` (acpx session ensure + prompt) |
| `prompt.py` | Builds the text prompt sent to ACP agents; must include task content from `payload["task"]` |
| `monitor.py` | `AGENT_NO_ACK` (30s after dispatched) and `AGENT_NO_REPORT` (timeout_minutes after acked) |
| `retry.py` | Resets `failed` → `scheduled`, up to max_retries; never retries `CALLBACK_FAILED` |
| `schemas.py` | Validates dispatch JSON before insertion |

### Dispatch lifecycle

```
scheduled → dispatched → acknowledged → done
                    ↘ failed (AGENT_NO_ACK, AGENT_NO_REPORT, EXECUTOR_CRASH, EXECUTOR_NOT_FOUND)
                              ↓ retry up to max_retries
                           scheduled
blocked (CALLBACK_FAILED) — never retried, requires human review
```

## ACP Executor

`AcpExecutor` uses [acpx](https://www.npmjs.com/package/acpx) to manage agent sessions.

Sequence:
1. Check for an active session via `npx acpx@latest <agent> sessions list`
2. If none: run `npx acpx@latest --approve-all <agent> sessions ensure` and wait for ready signal
3. Send prompt via `npx acpx@latest --approve-all <agent> prompt --no-wait "<prompt>"`

The prompt is built by `prompt.py` and includes the task description and callback URLs.

## Systemd deployment

```bash
# Edit agent-dispatcher.service to set User, WorkingDirectory, ExecStart for your environment
sudo cp agent-dispatcher.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable agent-dispatcher
sudo systemctl start agent-dispatcher

journalctl -u agent-dispatcher -f
```
