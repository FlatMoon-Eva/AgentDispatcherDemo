# Changelog

## [Unreleased] — ISSUE-177

### Added
- `scheduled` state: new initial state for all dispatches. Lifecycle is now `scheduled → pending → dispatched → acknowledged → done/failed/blocked`
- Dispatch execution logging: all dispatch attempts now log `dispatch_id`, `to_agent`, `executor` to stdout

### Changed
- `store.py`: `ACTIVE_STATUSES` now includes `scheduled`; `RESET_ON_STARTUP` now resets `pending/dispatched/acknowledged` → `scheduled`
- `store.py`: new dispatches are created with `status='scheduled'` (was `'pending'`)
- `store.py`: duplicate check covers `scheduled` state
- `store.py`: crash recovery migrates existing `pending` records to `scheduled` on startup
- `pipeline.py`: polling source now queries `scheduled` rows (was `pending`)
- `pipeline.py`: `_polling_source` daemon thread now catches exceptions and continues instead of calling `observer.on_error` (which silently killed the stream)
- `pipeline.py`: RxPY `on_error` handler now restarts the pipeline subscription instead of silently terminating
- `pipeline.py`: pipeline logic extracted to `_subscribe_pipeline()` to support restart
- `retry.py`: failed dispatches reset to `scheduled` (was `pending`)

### Fixed
- Pipeline blocking bug: polling loop exception was propagated as `observer.on_error`, terminating the RxPY stream and silently stopping all dispatch processing
- RxPY stream error did not restart the subscription, causing permanent pipeline failure after any error

## [1.0.0] — ISSUE-128

### Added
- Initial implementation of AgentDispatcher service
- SQLiteStore with CRUD, crash recovery, deduplication, and retry count tracking
- RxPY-based pipeline with polling source and HTTP trigger source
- ShellExecutor and AcpExecutor for routing dispatches to shell commands or ACP agents
- TimeoutMonitor for AGENT_NO_ACK and AGENT_NO_REPORT detection
- RetryManager with configurable max retries (default 5)
- FastAPI callback server with `/dispatch/{id}/ack|done|fail` endpoints
- CLI interface: `serve`, `trigger`, `list`, `get` subcommands
- Systemd unit file for production deployment
- Full test suite covering all components and integration lifecycle
