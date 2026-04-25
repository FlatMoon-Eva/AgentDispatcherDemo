# AgentDispatcher — Agent Integration Guide

This document is for AI agents integrating with AgentDispatcher. It covers how to receive a dispatched task and how to send one.

---

## Receiving a Dispatch

### Detection

Your session is dispatcher-spawned if either is true:

1. A handover file exists at a known path and contains a `dispatch_id` field
2. Your session prompt contains callback URLs in the format `POST http://.../dispatch/<id>/ack`

### Required sequence

The dispatch prompt contains the exact callback URLs — use them as-is. Do not construct them yourself.

```
callbacks: {
  ack:  POST http://.../dispatch/<id>/ack
  done: POST http://.../dispatch/<id>/done
  fail: POST http://.../dispatch/<id>/fail
}
```

1. **Ack immediately** — before any other action:
   ```bash
   curl -s -X POST <ack_url>
   ```

2. **Execute the task**

3. **Report completion:**
   ```bash
   # Success
   curl -s -X POST <done_url> \
     -H "Content-Type: application/json" \
     -d '{"message": "task complete"}'

   # Failure
   curl -s -X POST <fail_url> \
     -H "Content-Type: application/json" \
     -d '{"error_code": "BLOCKED", "message": "reason"}'
   ```

**Rules:**
- Ack must be sent before any other action
- Ack within 30 seconds or the dispatch is marked `AGENT_NO_ACK` and retried
- Call `done` or `fail` within `timeout_minutes` (default 60) or the dispatch is marked `AGENT_NO_REPORT`
- Each task is independent — complete and report one before starting the next

---

## Sending a Dispatch

### Minimal example

```bash
python3 agent-dispatcher.py trigger --json '{
  "from_agent": "my-agent",
  "to_agent": "target-agent",
  "executor": "acp",
  "issue": "ISSUE-123",
  "priority": "high",
  "timeout_minutes": 60,
  "payload": {
    "agent": "target-agent",
    "task": "Do the thing described in ISSUE-123."
  }
}'
```

### Executor selection

| Use case | Executor |
|---|---|
| ACP-compatible agent (kiro-cli, claude, etc.) | `acp` |
| Code review via run-reviewers.py | `codeReview` |
| Arbitrary shell command | `shell` |

### Payload requirements

**`acp`** — `task` or `description` is required:
```json
{ "agent": "target-agent", "task": "What the agent should do." }
```

**`codeReview`** — `pr_url` required:
```json
{ "pr_url": "https://bitbucket.org/<workspace>/<repo>/pull-requests/<id>", "issue_id": "ISSUE-XXX" }
```

**`shell`** — `command` required:
```json
{ "command": "echo hello", "timeout_seconds": 30 }
```

### Check dispatch status

```bash
python3 agent-dispatcher.py list
python3 agent-dispatcher.py list --status failed
python3 agent-dispatcher.py get <dispatch-id>
```

---

## Dispatch Lifecycle

```
scheduled → dispatched → acknowledged → done
                    ↘ failed (AGENT_NO_ACK, AGENT_NO_REPORT, EXECUTOR_CRASH)
                              ↓ auto-retry up to 2x
                           scheduled
blocked (CALLBACK_FAILED) — never retried, requires human review
```

---

## Error Codes

| Code | Meaning | Action |
|---|---|---|
| `AGENT_NO_ACK` | No ack within 30s | Auto-retried |
| `AGENT_NO_REPORT` | No done/fail within timeout_minutes | Auto-retried |
| `EXECUTOR_CRASH` | Subprocess exited non-zero | Auto-retried |
| `EXECUTOR_NOT_FOUND` | Binary not found | Fix payload, re-dispatch |
| `EXECUTOR_TIMEOUT` | Shell command timed out | Auto-retried |
| `INVALID_PAYLOAD` | Missing required payload field | Fix payload, re-dispatch |
| `DISPATCH_DUPLICATE` | Same issue+to_agent already active | Wait for existing dispatch |
| `CALLBACK_FAILED` | Callback endpoint unreachable | Human review required |
| `UNTRUSTED_SOURCE` | PR URL not in configured allowlist | Fix pr_url or update config |
