"""Retry manager for AgentDispatcher.

Rules:
  - Max 5 retries, 10s delay between
  - CALLBACK_FAILED → never retry (Blocked, human review required)
  - After max retries → leave as failed
"""

from .store import DispatchStore

NO_RETRY_CODES = {"CALLBACK_FAILED"}


class RetryManager:
    def __init__(self, store: DispatchStore, max_retries: int = 5, retry_delay_seconds: int = 10):
        self.store = store
        self.max_retries = max_retries
        self.retry_delay_seconds = retry_delay_seconds

    def maybe_retry(self, dispatch_id: str) -> bool:
        """Attempt to retry a failed dispatch.

        Returns True if reset to pending, False if not retried.
        """
        row = self.store.get(dispatch_id)
        if row is None:
            return False

        status = row["status"]
        error_code = row.get("error_code")

        # Never retry CALLBACK_FAILED
        if error_code in NO_RETRY_CODES:
            return False

        # Only retry from failed state (not blocked or done)
        if status not in ("failed",):
            return False

        retry_count = row.get("retry_count", 0)
        if retry_count >= self.max_retries:
            return False

        # Increment retry count and reset to scheduled
        self.store.increment_retry(dispatch_id)
        self.store.update_status(dispatch_id, "scheduled",
                                 error_code=None, error_detail=None)
        return True
