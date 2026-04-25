#!/usr/bin/env python3
"""Test suite for AgentDispatcher — TDD (ISSUE-128).

Run:
    cd ~/AgentDispatcher
    python3 -m pytest test_agent_dispatcher.py -v

Integration tests (real subprocess):
    python3 -m pytest test_agent_dispatcher.py -v -m integration
"""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import threading
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch, MagicMock, AsyncMock
import pytest
import asyncio

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def utcnow():
    return datetime.now(timezone.utc).isoformat()


def make_acp_dispatch(**overrides):
    base = {
        "from_agent": "SenderAgent",
        "to_agent": "ReceiverAgent",
        "executor": "acp",
        "issue": "ISSUE-99",
        "when": "now",
        "priority": "normal",
        "timeout_minutes": 60,
        "payload": {
            "command": "kiro-cli",
            "args": ["acp", "--trust-all-tools"],
            "agent": "ReceiverAgent",
        },
    }
    base.update(overrides)
    return base


def make_shell_dispatch(**overrides):
    base = {
        "from_agent": "SenderAgent",
        "to_agent": "shell",
        "executor": "shell",
        "issue": None,
        "when": "now",
        "payload": {
            "command": "echo hello",
            "timeout_seconds": 10,
        },
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# 1. SQLite Store
# ---------------------------------------------------------------------------

class TestSQLiteStore:
    def setup_method(self):
        from agent_dispatcher.store import DispatchStore
        self.db_path = tempfile.mktemp(suffix=".db")
        self.store = DispatchStore(self.db_path)

    def teardown_method(self):
        self.store.close()
        if os.path.exists(self.db_path):
            os.unlink(self.db_path)

    def test_schema_created(self):
        conn = sqlite3.connect(self.db_path)
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        conn.close()
        assert "dispatches" in tables

    def test_create_dispatch(self):
        dispatch = make_acp_dispatch()
        did = self.store.create(dispatch)
        assert did is not None
        assert len(did) > 0

    def test_get_dispatch(self):
        dispatch = make_acp_dispatch()
        did = self.store.create(dispatch)
        row = self.store.get(did)
        assert row is not None
        assert row["id"] == did
        assert row["status"] == "scheduled"
        assert row["to_agent"] == "ReceiverAgent"

    def test_update_status(self):
        did = self.store.create(make_acp_dispatch())
        self.store.update_status(did, "dispatched")
        row = self.store.get(did)
        assert row["status"] == "dispatched"

    def test_update_status_with_error(self):
        did = self.store.create(make_acp_dispatch())
        self.store.update_status(did, "failed", error_code="AGENT_NO_ACK", error_detail="timeout")
        row = self.store.get(did)
        assert row["status"] == "failed"
        assert row["error_code"] == "AGENT_NO_ACK"
        assert row["error_detail"] == "timeout"

    def test_list_pending(self):
        import uuid
        for i in range(3):
            self.store.create(make_acp_dispatch(issue=f"ISSUE-PEND-{i}"))
        did_dispatched = self.store.create(make_acp_dispatch(issue="ISSUE-PEND-DISP"))
        self.store.update_status(did_dispatched, "dispatched")
        scheduled = self.store.list_by_status("scheduled")
        assert len(scheduled) == 3
        assert all(r["status"] == "scheduled" for r in scheduled)

    def test_crash_recovery_resets_to_pending(self):
        """On startup, pending/dispatched/acknowledged → scheduled."""
        from agent_dispatcher.store import DispatchStore
        d1 = self.store.create(make_acp_dispatch(issue="ISSUE-CR-1"))
        d2 = self.store.create(make_acp_dispatch(issue="ISSUE-CR-2"))
        d3 = self.store.create(make_acp_dispatch(issue="ISSUE-CR-3"))
        self.store.update_status(d1, "dispatched")
        self.store.update_status(d2, "acknowledged")
        self.store.update_status(d3, "done")
        self.store.close()

        # Re-open simulates crash recovery
        store2 = DispatchStore(self.db_path)
        assert store2.get(d1)["status"] == "scheduled"
        assert store2.get(d2)["status"] == "scheduled"
        assert store2.get(d3)["status"] == "done"  # terminal state unchanged
        store2.close()

    def test_callback_failed_not_reset(self):
        """CALLBACK_FAILED is terminal Blocked — not reset on startup."""
        from agent_dispatcher.store import DispatchStore
        did = self.store.create(make_acp_dispatch())
        self.store.update_status(did, "blocked", error_code="CALLBACK_FAILED")
        self.store.close()
        store2 = DispatchStore(self.db_path)
        assert store2.get(did)["status"] == "blocked"
        store2.close()

    def test_duplicate_rejected(self):
        """Same issue + to_agent with pending status → raises DuplicateDispatch."""
        from agent_dispatcher.store import DuplicateDispatch
        dispatch = make_acp_dispatch(issue="ISSUE-99", to_agent="ReceiverAgent")
        self.store.create(dispatch)
        with pytest.raises(DuplicateDispatch):
            self.store.create(dispatch)

    def test_duplicate_ok_when_done(self):
        """Same issue + to_agent is OK when prior is done/failed."""
        dispatch = make_acp_dispatch(issue="ISSUE-99", to_agent="ReceiverAgent")
        did = self.store.create(dispatch)
        self.store.update_status(did, "done")
        did2 = self.store.create(dispatch)  # should not raise
        assert did2 != did

    def test_ack_timestamp(self):
        did = self.store.create(make_acp_dispatch())
        self.store.set_acked(did)
        row = self.store.get(did)
        assert row["acked_at"] is not None
        assert row["status"] == "acknowledged"

    def test_done_timestamp(self):
        did = self.store.create(make_acp_dispatch())
        self.store.set_done(did)
        row = self.store.get(did)
        assert row["done_at"] is not None
        assert row["status"] == "done"

    def test_increment_retry_count(self):
        did = self.store.create(make_acp_dispatch())
        self.store.increment_retry(did)
        self.store.increment_retry(did)
        row = self.store.get(did)
        assert row["retry_count"] == 2


# ---------------------------------------------------------------------------
# 2. Schema Validation
# ---------------------------------------------------------------------------

class TestSchemaValidation:
    def setup_method(self):
        from agent_dispatcher.schemas import validate_dispatch
        self.validate = validate_dispatch

    def test_valid_acp_dispatch(self):
        d = make_acp_dispatch()
        result = self.validate(d)
        assert result["valid"] is True

    def test_valid_shell_dispatch(self):
        d = make_shell_dispatch()
        result = self.validate(d)
        assert result["valid"] is True

    def test_invalid_executor(self):
        d = make_acp_dispatch(executor="unknown")
        result = self.validate(d)
        assert result["valid"] is False
        assert "executor" in result["error"].lower()

    def test_acp_missing_command(self):
        # acp executor does not require 'command' in payload — prompt is built by pipeline
        d = make_acp_dispatch()
        del d["payload"]["command"]
        result = self.validate(d)
        assert result["valid"] is True

    def test_shell_missing_command(self):
        d = make_shell_dispatch()
        del d["payload"]["command"]
        result = self.validate(d)
        assert result["valid"] is False

    def test_missing_executor_field(self):
        d = make_acp_dispatch()
        del d["executor"]
        result = self.validate(d)
        assert result["valid"] is False

    def test_missing_payload_field(self):
        d = make_acp_dispatch()
        del d["payload"]
        result = self.validate(d)
        assert result["valid"] is False

    def test_cron_when_accepted(self):
        d = make_shell_dispatch(when="0 9 * * *")
        result = self.validate(d)
        assert result["valid"] is True

    def test_invalid_cron_rejected(self):
        d = make_shell_dispatch(when="not-a-cron")
        result = self.validate(d)
        assert result["valid"] is False


# ---------------------------------------------------------------------------
# 3. Callback HTTP Server
# ---------------------------------------------------------------------------

class TestCallbackServer:
    """Test FastAPI callback endpoints using TestClient."""

    def setup_method(self):
        import tempfile
        from agent_dispatcher.store import DispatchStore
        self.db_path = tempfile.mktemp(suffix=".db")
        self.store = DispatchStore(self.db_path)
        did = self.store.create(make_acp_dispatch())
        self.dispatch_id = did

    def teardown_method(self):
        self.store.close()
        if os.path.exists(self.db_path):
            os.unlink(self.db_path)

    def _make_client(self):
        from fastapi.testclient import TestClient
        from agent_dispatcher.server import make_app
        app = make_app(self.store)
        return TestClient(app)

    def test_ack_endpoint_returns_ok(self):
        client = self._make_client()
        resp = client.post(f"/dispatch/{self.dispatch_id}/ack")
        assert resp.status_code == 200
        assert resp.json()["ok"] is True

    def test_ack_sets_acknowledged_status(self):
        client = self._make_client()
        client.post(f"/dispatch/{self.dispatch_id}/ack")
        row = self.store.get(self.dispatch_id)
        assert row["status"] == "acknowledged"
        assert row["acked_at"] is not None

    def test_done_endpoint_returns_ok(self):
        client = self._make_client()
        resp = client.post(f"/dispatch/{self.dispatch_id}/done",
                          json={"message": "all done"})
        assert resp.status_code == 200
        assert resp.json()["ok"] is True

    def test_done_sets_done_status(self):
        client = self._make_client()
        client.post(f"/dispatch/{self.dispatch_id}/done")
        row = self.store.get(self.dispatch_id)
        assert row["status"] == "done"
        assert row["done_at"] is not None

    def test_fail_endpoint_returns_ok(self):
        client = self._make_client()
        resp = client.post(f"/dispatch/{self.dispatch_id}/fail",
                          json={"error_code": "BLOCKED", "message": "stuck"})
        assert resp.status_code == 200
        assert resp.json()["ok"] is True

    def test_fail_sets_failed_status(self):
        client = self._make_client()
        client.post(f"/dispatch/{self.dispatch_id}/fail",
                   json={"error_code": "BLOCKED", "message": "stuck"})
        row = self.store.get(self.dispatch_id)
        assert row["status"] == "failed"

    def test_ack_unknown_id_returns_404(self):
        client = self._make_client()
        resp = client.post("/dispatch/nonexistent-id/ack")
        assert resp.status_code == 404

    def test_done_unknown_id_returns_404(self):
        client = self._make_client()
        resp = client.post("/dispatch/nonexistent-id/done")
        assert resp.status_code == 404

    def test_fail_unknown_id_returns_404(self):
        client = self._make_client()
        resp = client.post("/dispatch/nonexistent-id/fail")
        assert resp.status_code == 404

    def test_done_on_already_done_returns_409(self):
        client = self._make_client()
        client.post(f"/dispatch/{self.dispatch_id}/done")
        resp = client.post(f"/dispatch/{self.dispatch_id}/done")
        assert resp.status_code == 409

    def test_fail_on_already_done_returns_409(self):
        client = self._make_client()
        client.post(f"/dispatch/{self.dispatch_id}/done")
        resp = client.post(f"/dispatch/{self.dispatch_id}/fail",
                          json={"error_code": "BLOCKED", "message": "x"})
        assert resp.status_code == 409

    def test_create_dispatch_endpoint(self):
        client = self._make_client()
        d = make_acp_dispatch(issue="ISSUE-200")
        resp = client.post("/dispatch", json=d)
        assert resp.status_code == 200
        body = resp.json()
        assert "id" in body

    def test_create_dispatch_invalid_returns_400(self):
        client = self._make_client()
        resp = client.post("/dispatch", json={"executor": "invalid"})
        assert resp.status_code == 400

    def test_create_dispatch_duplicate_returns_409(self):
        client = self._make_client()
        # dispatch_id was created in setup with issue=ISSUE-99, to_agent=ReceiverAgent
        d = make_acp_dispatch(issue="ISSUE-99", to_agent="ReceiverAgent")
        resp = client.post("/dispatch", json=d)
        assert resp.status_code == 409


# ---------------------------------------------------------------------------
# 4. Prompt Builder
# ---------------------------------------------------------------------------

class TestPromptBuilder:
    def setup_method(self):
        from agent_dispatcher.prompt import build_merged_prompt
        self.build = build_merged_prompt

    def test_single_task_prompt(self):
        dispatches = [
            {
                "id": "abc123",
                "issue": "ISSUE-126",
                "priority": "high",
                "to_agent": "ReceiverAgent",
            }
        ]
        prompt = self.build(dispatches, callback_base="http://localhost:8765")
        assert "ISSUE-126" in prompt
        assert "abc123" in prompt
        assert "http://localhost:8765/dispatch/abc123/ack" in prompt
        assert "http://localhost:8765/dispatch/abc123/done" in prompt
        assert "http://localhost:8765/dispatch/abc123/fail" in prompt

    def test_multi_task_prompt_numbered(self):
        dispatches = [
            {"id": "d1", "issue": "ISSUE-1", "priority": "high", "to_agent": "ReceiverAgent"},
            {"id": "d2", "issue": "ISSUE-2", "priority": "normal", "to_agent": "ReceiverAgent"},
        ]
        prompt = self.build(dispatches, callback_base="http://localhost:8765")
        assert "1." in prompt or "1)" in prompt
        assert "2." in prompt or "2)" in prompt
        assert "ISSUE-1" in prompt
        assert "ISSUE-2" in prompt

    def test_prompt_contains_ack_instruction(self):
        dispatches = [{"id": "x1", "issue": "ISSUE-10", "priority": "normal", "to_agent": "ReceiverAgent"}]
        prompt = self.build(dispatches, callback_base="http://localhost:8765")
        # Should instruct agent to ack immediately
        assert "ack" in prompt.lower()

    def test_prompt_is_string(self):
        dispatches = [{"id": "x1", "issue": "ISSUE-10", "priority": "normal", "to_agent": "ReceiverAgent"}]
        result = self.build(dispatches, callback_base="http://localhost:8765")
        assert isinstance(result, str)
        assert len(result) > 0


# ---------------------------------------------------------------------------
# 5. Executor
# ---------------------------------------------------------------------------

class TestShellExecutor:
    def setup_method(self):
        from agent_dispatcher.executor import ShellExecutor
        import tempfile
        self.db_path = tempfile.mktemp(suffix=".db")
        from agent_dispatcher.store import DispatchStore
        self.store = DispatchStore(self.db_path)
        self.executor = ShellExecutor(self.store)

    def teardown_method(self):
        self.store.close()
        if os.path.exists(self.db_path):
            os.unlink(self.db_path)

    def test_shell_success(self):
        did = self.store.create(make_shell_dispatch())
        result = self.executor.run(did, {"command": "echo hello", "timeout_seconds": 10})
        assert result["success"] is True
        assert "hello" in result.get("output", "")

    def test_shell_failure_nonzero(self):
        did = self.store.create(make_shell_dispatch())
        result = self.executor.run(did, {"command": "exit 1", "timeout_seconds": 10})
        assert result["success"] is False
        assert result.get("error_code") == "EXECUTOR_CRASH"

    def test_shell_timeout(self):
        did = self.store.create(make_shell_dispatch())
        result = self.executor.run(did, {"command": "sleep 60", "timeout_seconds": 1})
        assert result["success"] is False
        assert result.get("error_code") == "EXECUTOR_TIMEOUT"

    def test_command_not_found(self):
        did = self.store.create(make_shell_dispatch())
        result = self.executor.run(did, {"command": "nonexistent_binary_xyz_abc", "timeout_seconds": 5})
        assert result["success"] is False
        assert result.get("error_code") in ("EXECUTOR_CRASH", "EXECUTOR_NOT_FOUND")


class TestAcpExecutor:
    def setup_method(self):
        from agent_dispatcher.executor import AcpExecutor
        import tempfile
        self.db_path = tempfile.mktemp(suffix=".db")
        from agent_dispatcher.store import DispatchStore
        self.store = DispatchStore(self.db_path)
        self.executor = AcpExecutor(self.store, callback_base="http://localhost:8765")

    def teardown_method(self):
        self.store.close()
        if os.path.exists(self.db_path):
            os.unlink(self.db_path)

    def _mock_list_result(self, stdout: str) -> MagicMock:
        m = MagicMock()
        m.stdout = stdout
        return m

    def test_acp_launches_subprocess(self):
        """No active session → sessions ensure is called, then prompt."""
        did = self.store.create(make_acp_dispatch())
        payload = {"command": "kiro-cli", "args": ["acp", "--agent", "ReceiverAgent"], "agent": "ReceiverAgent"}
        with patch("subprocess.run") as mock_run, patch("subprocess.Popen") as mock_popen:
            # sessions list returns empty (no active session)
            mock_run.return_value = self._mock_list_result("")
            mock_popen.return_value = MagicMock(stdout=iter([]))
            result = self.executor.launch(did, payload, prompt="test prompt")
        assert result["success"] is True
        # sessions list called
        assert mock_run.called
        list_args = mock_run.call_args[0][0]
        assert "sessions" in list_args and "list" in list_args
        # sessions ensure + prompt both via Popen
        assert mock_popen.call_count == 2
        ensure_args = mock_popen.call_args_list[0][0][0]
        assert "sessions" in ensure_args and "ensure" in ensure_args
        prompt_args = mock_popen.call_args_list[1][0][0]
        assert "prompt" in prompt_args

    def test_acp_stdin_receives_prompt(self):
        did = self.store.create(make_acp_dispatch())
        payload = {"command": "kiro-cli", "args": ["acp", "--agent", "ReceiverAgent"], "agent": "ReceiverAgent"}
        with patch("subprocess.run") as mock_run, patch("subprocess.Popen") as mock_popen:
            mock_run.return_value = self._mock_list_result("")
            mock_popen.return_value = MagicMock(stdout=iter([]))
            self.executor.launch(did, payload, prompt="my test prompt")
        prompt_args = mock_popen.call_args_list[1][0][0]
        assert "my test prompt" in prompt_args

    def test_acp_active_session_skips_ensure(self):
        """Active session exists → sessions ensure NOT called, prompt sent directly."""
        did = self.store.create(make_acp_dispatch())
        payload = {"command": "kiro-cli", "args": ["acp", "--agent", "ReceiverAgent"], "agent": "ReceiverAgent"}
        with patch("subprocess.run") as mock_run, patch("subprocess.Popen") as mock_popen:
            # sessions list returns an active session (no [closed])
            mock_run.return_value = self._mock_list_result("sess_abc123  vin  [active]")
            mock_popen.return_value = MagicMock(stdout=iter([]))
            result = self.executor.launch(did, payload, prompt="retry prompt")
        assert result["success"] is True
        # sessions ensure must NOT be called
        popen_calls = [call[0][0] for call in mock_popen.call_args_list]
        for args in popen_calls:
            assert not ("sessions" in args and "ensure" in args), \
                "sessions ensure should not be called when active session exists"
        # prompt must be sent
        assert any("prompt" in args for args in popen_calls)

    def test_acp_closed_session_calls_ensure(self):
        """Closed session → treated as no active session → ensure is called."""
        did = self.store.create(make_acp_dispatch())
        payload = {"command": "kiro-cli", "args": ["acp", "--agent", "ReceiverAgent"], "agent": "ReceiverAgent"}
        with patch("subprocess.run") as mock_run, patch("subprocess.Popen") as mock_popen:
            mock_run.return_value = self._mock_list_result("sess_abc123  vin  [closed]")
            mock_popen.return_value = MagicMock(stdout=iter([]))
            result = self.executor.launch(did, payload, prompt="prompt")
        assert result["success"] is True
        popen_calls = [call[0][0] for call in mock_popen.call_args_list]
        assert any("sessions" in args and "ensure" in args for args in popen_calls)

    def test_acp_command_not_found(self):
        did = self.store.create(make_acp_dispatch())
        payload = {"command": "kiro-cli", "args": [], "agent": "ReceiverAgent"}
        with patch("shutil.which", return_value=None):
            result = self.executor.launch(did, payload, prompt="prompt")
        assert result["success"] is False
        assert result["error_code"] == "EXECUTOR_NOT_FOUND"


# ---------------------------------------------------------------------------
# 6. Timeout Monitor
# ---------------------------------------------------------------------------

class TestTimeoutMonitor:
    def setup_method(self):
        import tempfile
        from agent_dispatcher.store import DispatchStore
        from agent_dispatcher.monitor import TimeoutMonitor
        self.db_path = tempfile.mktemp(suffix=".db")
        self.store = DispatchStore(self.db_path)
        self.monitor = TimeoutMonitor(self.store, ack_timeout_seconds=30)

    def teardown_method(self):
        self.store.close()
        if os.path.exists(self.db_path):
            os.unlink(self.db_path)

    def test_no_ack_timeout_sets_agent_no_ack(self):
        did = self.store.create(make_acp_dispatch())
        # Simulate dispatch sent 35 seconds ago
        self.store.update_status(did, "dispatched")
        conn = sqlite3.connect(self.db_path)
        ts = (datetime.now(timezone.utc).timestamp() - 35)
        from datetime import datetime as dt
        past = dt.fromtimestamp(ts, tz=timezone.utc).isoformat()
        conn.execute("UPDATE dispatches SET updated_at=? WHERE id=?", (past, did))
        conn.commit()
        conn.close()

        self.monitor.check_ack_timeouts()
        row = self.store.get(did)
        assert row["error_code"] == "AGENT_NO_ACK"

    def test_no_report_timeout_sets_agent_no_report(self):
        # timeout_minutes=1 dispatch acknowledged 70 seconds ago
        dispatch = make_acp_dispatch()
        dispatch["timeout_minutes"] = 1
        did = self.store.create(dispatch)
        self.store.set_acked(did)
        conn = sqlite3.connect(self.db_path)
        ts = (datetime.now(timezone.utc).timestamp() - 70)
        from datetime import datetime as dt
        past = dt.fromtimestamp(ts, tz=timezone.utc).isoformat()
        conn.execute("UPDATE dispatches SET acked_at=? WHERE id=?", (past, did))
        conn.commit()
        conn.close()

        self.monitor.check_report_timeouts()
        row = self.store.get(did)
        assert row["error_code"] == "AGENT_NO_REPORT"

    def test_done_dispatch_not_flagged_as_timeout(self):
        did = self.store.create(make_acp_dispatch())
        self.store.set_done(did)
        conn = sqlite3.connect(self.db_path)
        past = "2020-01-01T00:00:00+00:00"
        conn.execute("UPDATE dispatches SET updated_at=? WHERE id=?", (past, did))
        conn.commit()
        conn.close()

        self.monitor.check_ack_timeouts()
        row = self.store.get(did)
        assert row["status"] == "done"  # unchanged


# ---------------------------------------------------------------------------
# 7. Retry Logic
# ---------------------------------------------------------------------------

class TestRetryLogic:
    def setup_method(self):
        import tempfile
        from agent_dispatcher.store import DispatchStore
        from agent_dispatcher.retry import RetryManager
        self.db_path = tempfile.mktemp(suffix=".db")
        self.store = DispatchStore(self.db_path)
        self.retry = RetryManager(self.store, max_retries=5, retry_delay_seconds=10)

    def teardown_method(self):
        self.store.close()
        if os.path.exists(self.db_path):
            os.unlink(self.db_path)

    def test_retry_resets_to_pending_within_limit(self):
        did = self.store.create(make_acp_dispatch())
        self.store.update_status(did, "failed", error_code="AGENT_NO_ACK")
        self.retry.maybe_retry(did)
        row = self.store.get(did)
        assert row["status"] == "scheduled"
        assert row["retry_count"] == 1

    def test_retry_exceeds_limit_stays_failed(self):
        did = self.store.create(make_acp_dispatch())
        # Exhaust retries
        for _ in range(5):
            self.store.increment_retry(did)
        self.store.update_status(did, "failed", error_code="AGENT_NO_ACK")
        self.retry.maybe_retry(did)
        row = self.store.get(did)
        assert row["status"] == "failed"

    def test_callback_failed_never_retried(self):
        """CALLBACK_FAILED is Blocked — no auto-retry."""
        did = self.store.create(make_acp_dispatch())
        self.store.update_status(did, "blocked", error_code="CALLBACK_FAILED")
        self.retry.maybe_retry(did)
        row = self.store.get(did)
        assert row["status"] == "blocked"


# ---------------------------------------------------------------------------
# 8. Trigger CLI
# ---------------------------------------------------------------------------

class TestTriggerCLI:
    """Test the agent-dispatcher.py trigger CLI entrypoint."""

    def test_trigger_help_exits_zero(self):
        result = subprocess.run(
            [sys.executable, "agent-dispatcher.py", "--help"],
            capture_output=True, text=True, timeout=10
        )
        assert result.returncode == 0

    def test_trigger_requires_subcommand(self):
        result = subprocess.run(
            [sys.executable, "agent-dispatcher.py"],
            capture_output=True, text=True, timeout=10
        )
        # Should show usage / error
        assert result.returncode != 0 or "usage" in result.stdout.lower() or "usage" in result.stderr.lower()

    def test_trigger_dispatch_invalid_json(self):
        result = subprocess.run(
            [sys.executable, "agent-dispatcher.py",
             "trigger", "--json", "not-valid-json"],
            capture_output=True, text=True, timeout=10
        )
        assert result.returncode != 0

    def test_trigger_dispatch_invalid_schema(self):
        bad = json.dumps({"executor": "bad", "payload": {}})
        result = subprocess.run(
            [sys.executable, "agent-dispatcher.py",
             "trigger", "--json", bad],
            capture_output=True, text=True, timeout=10
        )
        assert result.returncode != 0


# ---------------------------------------------------------------------------
# 9. Systemd unit file exists
# ---------------------------------------------------------------------------

class TestSystemdUnit:
    def test_unit_file_exists(self):
        unit = Path(__file__).parent / "agent-dispatcher.service"
        assert unit.exists(), "systemd unit file not found"

    def test_unit_has_restart_always(self):
        unit = Path(__file__).parent / "agent-dispatcher.service"
        content = unit.read_text()
        assert "Restart=always" in content

    def test_unit_has_exec_start(self):
        unit = Path(__file__).parent / "agent-dispatcher.service"
        content = unit.read_text()
        assert "ExecStart" in content


# ---------------------------------------------------------------------------
# 10. Integration: Full lifecycle ack → done
# ---------------------------------------------------------------------------

@pytest.mark.integration
class TestFullLifecycle:
    """Spins up the HTTP server in a thread, runs a real dispatch lifecycle."""

    def setup_method(self):
        import tempfile
        from agent_dispatcher.store import DispatchStore
        from agent_dispatcher.server import make_app
        import uvicorn
        self.db_path = tempfile.mktemp(suffix=".db")
        self.store = DispatchStore(self.db_path)
        app = make_app(self.store)
        from fastapi.testclient import TestClient
        self.client = TestClient(app)

    def teardown_method(self):
        self.store.close()
        if os.path.exists(self.db_path):
            os.unlink(self.db_path)

    def test_full_lifecycle(self):
        import requests as req_lib
        # Create dispatch
        d = make_acp_dispatch(issue="ISSUE-LIFECYCLE")
        resp = self.client.post("/dispatch", json=d)
        assert resp.status_code == 200
        did = resp.json()["id"]

        # Ack
        resp = self.client.post(f"/dispatch/{did}/ack")
        assert resp.status_code == 200
        assert self.store.get(did)["status"] == "acknowledged"

        # Done
        resp = self.client.post(f"/dispatch/{did}/done", json={"message": "finished"})
        assert resp.status_code == 200
        row = self.store.get(did)
        assert row["status"] == "done"
        assert row["done_at"] is not None


if __name__ == "__main__":
    result = subprocess.run(
        [sys.executable, "-m", "pytest", __file__, "-v", "--tb=short",
         "-m", "not integration"],
        capture_output=False
    )
    sys.exit(result.returncode)


def test_pipeline_default_parameters():
    """Test that DispatchPipeline uses correct default values for poll_interval and buffer_seconds."""
    from agent_dispatcher.pipeline import DispatchPipeline
    from agent_dispatcher.store import DispatchStore
    
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    
    try:
        store = DispatchStore(db_path)
        pipeline = DispatchPipeline(store)
        
        assert pipeline.poll_interval_seconds == 5, "poll_interval_seconds should default to 5"
        assert pipeline.buffer_seconds == 5.0, "buffer_seconds should default to 5.0"
        
        store.close()
    finally:
        os.unlink(db_path)
