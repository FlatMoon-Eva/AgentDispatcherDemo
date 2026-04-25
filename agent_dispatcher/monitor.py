"""Timeout monitor for AgentDispatcher.

Checks:
  - dispatched records with no ack within 30s → AGENT_NO_ACK
  - acknowledged records with no done/fail within timeout_minutes → AGENT_NO_REPORT
"""

from datetime import datetime, timezone, timedelta

from .store import DispatchStore


class TimeoutMonitor:
    def __init__(self, store: DispatchStore, ack_timeout_seconds: int = 30):
        self.store = store
        self.ack_timeout_seconds = ack_timeout_seconds

    def _parse_ts(self, ts_str: str) -> datetime:
        if ts_str is None:
            return None
        # Handle both +00:00 and Z suffixes
        ts_str = ts_str.replace("Z", "+00:00")
        return datetime.fromisoformat(ts_str)

    def check_ack_timeouts(self):
        """Mark dispatched records as AGENT_NO_ACK if ack not received within timeout."""
        now = datetime.now(timezone.utc)
        dispatched = self.store.list_by_status("dispatched")
        for row in dispatched:
            updated = self._parse_ts(row.get("updated_at"))
            if updated is None:
                continue
            elapsed = (now - updated).total_seconds()
            if elapsed >= self.ack_timeout_seconds:
                self.store.update_status(
                    row["id"], "failed",
                    error_code="AGENT_NO_ACK",
                    error_detail=f"no ack received within {self.ack_timeout_seconds}s",
                )

    def check_report_timeouts(self):
        """Mark acknowledged records as AGENT_NO_REPORT if done/fail not received within timeout_minutes."""
        now = datetime.now(timezone.utc)
        acknowledged = self.store.list_by_status("acknowledged")
        for row in acknowledged:
            acked_at = self._parse_ts(row.get("acked_at"))
            if acked_at is None:
                continue
            timeout_minutes = row.get("timeout_minutes", 60)
            elapsed_minutes = (now - acked_at).total_seconds() / 60
            if elapsed_minutes >= timeout_minutes:
                self.store.update_status(
                    row["id"], "failed",
                    error_code="AGENT_NO_REPORT",
                    error_detail=f"no done/fail received within {timeout_minutes} minutes",
                )
