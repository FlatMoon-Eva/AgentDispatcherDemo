"""Executor implementations for AgentDispatcher: ShellExecutor and AcpExecutor."""

import subprocess
import shlex
import shutil
from pathlib import Path
from typing import Optional

from .store import DispatchStore


class ShellExecutor:
    """Run arbitrary shell commands."""

    def __init__(self, store: DispatchStore):
        self.store = store

    def run(self, dispatch_id: str, payload: dict) -> dict:
        command = payload.get("command", "")
        timeout = payload.get("timeout_seconds", 30)

        # Check for command existence
        cmd_parts = shlex.split(command) if command else []
        if not cmd_parts:
            self.store.update_status(dispatch_id, "failed",
                                     error_code="EXECUTOR_CRASH",
                                     error_detail="empty command")
            return {"success": False, "error_code": "EXECUTOR_CRASH"}

        binary = cmd_parts[0]
        # For simple builtins (like exit), use shell=True
        use_shell = binary in ("exit", "cd", "export", "source")
        if not use_shell and shutil.which(binary) is None:
            self.store.update_status(dispatch_id, "failed",
                                     error_code="EXECUTOR_NOT_FOUND",
                                     error_detail=f"command not found: {binary}")
            return {"success": False, "error_code": "EXECUTOR_NOT_FOUND"}

        try:
            result = subprocess.run(
                command if use_shell else cmd_parts,
                shell=use_shell,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
            if result.returncode != 0:
                self.store.update_status(dispatch_id, "failed",
                                         error_code="EXECUTOR_CRASH",
                                         error_detail=f"exit code {result.returncode}: {result.stderr[:200]}")
                return {"success": False, "error_code": "EXECUTOR_CRASH",
                        "output": result.stdout, "stderr": result.stderr}
            self.store.set_done(dispatch_id)
            return {"success": True, "output": result.stdout}

        except subprocess.TimeoutExpired:
            self.store.update_status(dispatch_id, "failed",
                                     error_code="EXECUTOR_TIMEOUT",
                                     error_detail=f"timed out after {timeout}s")
            return {"success": False, "error_code": "EXECUTOR_TIMEOUT"}

        except FileNotFoundError:
            self.store.update_status(dispatch_id, "failed",
                                     error_code="EXECUTOR_NOT_FOUND",
                                     error_detail=f"command not found: {binary}")
            return {"success": False, "error_code": "EXECUTOR_NOT_FOUND"}


class AcpExecutor:
    """Launch an ACP-compatible CLI session (kiro-cli, claude, etc.)."""

    def __init__(self, store: DispatchStore, callback_base: str = "http://localhost:8765"):
        self.store = store
        self.callback_base = callback_base

    def launch(self, dispatch_id: str, payload: dict, prompt: str) -> dict:
        """Launch ACP session via acpx (handles JSON-RPC handshake, permissions, reconnect)."""
        if shutil.which("npx") is None:
            self.store.update_status(dispatch_id, "failed",
                                     error_code="EXECUTOR_NOT_FOUND",
                                     error_detail="npx not found")
            return {"success": False, "error_code": "EXECUTOR_NOT_FOUND"}

        cwd = str(Path.home())
        agent = payload.get("to_agent", "kiro").lower()
        import threading

        # get_or_create: reuse active session if one exists (prevents queue overflow on retry)
        list_result = subprocess.run(
            ["npx", "acpx@latest", agent, "sessions", "list"],
            cwd=cwd, capture_output=True, text=True, timeout=10,
        )
        first_line = list_result.stdout.strip().split("\n")[0] if list_result.stdout.strip() else ""
        has_active_session = bool(first_line) and "[closed]" not in first_line

        if not has_active_session:
            # No active session — create one and wait until ready
            ensure_proc = subprocess.Popen(
                ["npx", "acpx@latest", "--approve-all", agent, "sessions", "ensure"],
                cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
            )
            ready = threading.Event()
            def _watch_ensure():
                for line in ensure_proc.stdout:
                    if line.strip() and not line.startswith("Error"):
                        ready.set()
            threading.Thread(target=_watch_ensure, daemon=True).start()
            ready.wait(timeout=30)

        # Send prompt (non-blocking, queued by acpx)
        subprocess.Popen(
            ["npx", "acpx@latest", "--approve-all", agent, "prompt", "--no-wait", prompt],
            cwd=cwd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

        self.store.update_status(dispatch_id, "dispatched")
        return {"success": True}
