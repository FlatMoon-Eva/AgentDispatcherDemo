"""SQLite-backed dispatch store for AgentDispatcher."""

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Optional


TERMINAL_STATUSES = {"done", "failed", "blocked"}
ACTIVE_STATUSES = {"scheduled", "pending", "dispatched", "acknowledged"}
# Statuses that should be reset to scheduled on startup
RESET_ON_STARTUP = {"pending", "dispatched", "acknowledged"}


class DuplicateDispatch(Exception):
    """Raised when a dispatch with the same issue+to_agent already exists in active state."""


class DispatchStore:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._create_schema()
        self._crash_recovery()

    def _create_schema(self):
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS dispatches (
                id              TEXT PRIMARY KEY,
                from_agent      TEXT,
                to_agent        TEXT,
                executor        TEXT,
                issue           TEXT,
                payload         TEXT,
                schedule        TEXT,
                status          TEXT DEFAULT 'pending',
                retry_count     INTEGER DEFAULT 0,
                error_code      TEXT,
                error_detail    TEXT,
                timeout_minutes INTEGER DEFAULT 60,
                created_at      TEXT,
                updated_at      TEXT,
                acked_at        TEXT,
                done_at         TEXT
            )
        """)
        self._conn.commit()

    def _crash_recovery(self):
        """Reset pending/dispatched/acknowledged → scheduled on startup.
        CALLBACK_FAILED (blocked) is left as-is — requires human review.
        Also migrates legacy 'pending' records that predate the scheduled state.
        """
        now = self._now()
        self._conn.execute("""
            UPDATE dispatches
            SET status='scheduled', updated_at=?
            WHERE status IN ('pending', 'dispatched', 'acknowledged')
        """, (now,))
        self._conn.commit()

    def _now(self) -> str:
        return datetime.now(timezone.utc).isoformat()

    def _row_to_dict(self, row) -> Optional[dict]:
        if row is None:
            return None
        return dict(row)

    def create(self, dispatch: dict) -> str:
        """Create a new dispatch record. Returns dispatch ID.
        Raises DuplicateDispatch if same issue+to_agent is active.
        """
        issue = dispatch.get("issue")
        to_agent = dispatch.get("to_agent")

        # Duplicate check: same issue + to_agent in non-terminal state
        if issue and to_agent:
            existing = self._conn.execute("""
                SELECT id FROM dispatches
                WHERE issue=? AND to_agent=? AND status NOT IN ('done','failed','blocked')
            """, (issue, to_agent)).fetchone()
            if existing:
                raise DuplicateDispatch(
                    f"Dispatch already active for issue={issue} to_agent={to_agent} (existing={existing[0]})"
                )

        did = str(uuid.uuid4())
        now = self._now()
        self._conn.execute("""
            INSERT INTO dispatches
                (id, from_agent, to_agent, executor, issue, payload, schedule,
                 status, retry_count, timeout_minutes, created_at, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            did,
            dispatch.get("from_agent"),
            to_agent,
            dispatch.get("executor"),
            issue,
            json.dumps(dispatch.get("payload", {})),
            dispatch.get("when", "now"),
            "scheduled",
            0,
            dispatch.get("timeout_minutes", 60),
            now,
            now,
        ))
        self._conn.commit()
        return did

    def get(self, dispatch_id: str) -> Optional[dict]:
        row = self._conn.execute(
            "SELECT * FROM dispatches WHERE id=?", (dispatch_id,)
        ).fetchone()
        return self._row_to_dict(row)

    def update_status(self, dispatch_id: str, status: str,
                      error_code: str = None, error_detail: str = None):
        now = self._now()
        self._conn.execute("""
            UPDATE dispatches
            SET status=?, error_code=?, error_detail=?, updated_at=?
            WHERE id=?
        """, (status, error_code, error_detail, now, dispatch_id))
        self._conn.commit()

    def set_acked(self, dispatch_id: str):
        now = self._now()
        self._conn.execute("""
            UPDATE dispatches
            SET status='acknowledged', acked_at=?, updated_at=?
            WHERE id=?
        """, (now, now, dispatch_id))
        self._conn.commit()

    def set_done(self, dispatch_id: str):
        now = self._now()
        self._conn.execute("""
            UPDATE dispatches
            SET status='done', done_at=?, updated_at=?
            WHERE id=?
        """, (now, now, dispatch_id))
        self._conn.commit()

    def claim_pending(self, dispatch_id: str) -> bool:
        """Atomically move a dispatch from scheduled → pending.
        Returns True if claimed, False if already claimed by another thread.
        """
        now = self._now()
        cursor = self._conn.execute("""
            UPDATE dispatches SET status='pending', updated_at=?
            WHERE id=? AND status='scheduled'
        """, (now, dispatch_id))
        self._conn.commit()
        return cursor.rowcount == 1

    def list_by_status(self, status: str) -> list:
        rows = self._conn.execute(
            "SELECT * FROM dispatches WHERE status=?", (status,)
        ).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def increment_retry(self, dispatch_id: str):
        now = self._now()
        self._conn.execute("""
            UPDATE dispatches
            SET retry_count=retry_count+1, updated_at=?
            WHERE id=?
        """, (now, dispatch_id))
        self._conn.commit()

    def close(self):
        self._conn.close()
