"""RxPY reactive pipeline for AgentDispatcher.

Architecture:
    Event Sources (merged into one RxPY stream)
      ├── polling_source    — SQLite pending records (every 30s)
      ├── trigger_source    — HTTP POST /dispatch creates events
      └── callback_source   — HTTP callbacks from agents (localhost:8765)
            ↓
    RxPY Pipeline
      ├── Group by to_agent
      ├── Different agents → merge (parallel)
      └── Same agent → buffer_with_time(3s) → merge into single structured prompt
            ↓
    Executor Layer
      ├── acp   → AcpExecutor
      └── shell → ShellExecutor
"""

import threading
import time
from typing import Callable

from rx import create, merge
from rx.core import Observable
from rx.subject import Subject
from rx.operators import group_by, flat_map, buffer_with_time

from .store import DispatchStore
from .executor import ShellExecutor, AcpExecutor
from .code_review_executor import CodeReviewExecutor
from .prompt import build_merged_prompt
from .monitor import TimeoutMonitor
from .retry import RetryManager


class DispatchPipeline:
    """Main reactive pipeline for processing dispatches."""

    def __init__(
        self,
        store: DispatchStore,
        callback_base: str = "http://localhost:8765",
        poll_interval_seconds: int = 5,
        buffer_seconds: float = 5.0,
        ack_timeout_seconds: int = 30,
        max_retries: int = 2,
        retry_delay_seconds: int = 10,
    ):
        self.store = store
        self.callback_base = callback_base
        self.poll_interval_seconds = poll_interval_seconds
        self.buffer_seconds = buffer_seconds

        self.shell_executor = ShellExecutor(store)
        self.acp_executor = AcpExecutor(store, callback_base=callback_base)
        self.code_review_executor = CodeReviewExecutor(store, callback_base=callback_base)
        self.monitor = TimeoutMonitor(store, ack_timeout_seconds=ack_timeout_seconds)
        self.retry_manager = RetryManager(store, max_retries=max_retries,
                                          retry_delay_seconds=retry_delay_seconds)

        # Subject for externally triggered dispatches (from HTTP /dispatch endpoint)
        self.trigger_subject: Subject = Subject()

        self._running = False
        self._threads = []

    def _polling_source(self) -> Observable:
        """Emit scheduled dispatch IDs from SQLite every poll_interval_seconds."""
        def subscribe(observer, scheduler=None):
            def poll():
                while self._running:
                    try:
                        scheduled = self.store.list_by_status("scheduled")
                        for row in scheduled:
                            # Claim atomically: only emit if we successfully moved to pending
                            if self.store.claim_pending(row["id"]):
                                observer.on_next(row)
                    except Exception as e:
                        print(f"[Pipeline] polling error (continuing): {e}")
                    time.sleep(self.poll_interval_seconds)
            t = threading.Thread(target=poll, daemon=True, name="polling_source")
            t.start()
            self._threads.append(t)
        return create(subscribe)

    def _dispatch_row(self, row: dict):
        """Process a single dispatch row."""
        did = row["id"]
        to_agent = row.get("to_agent", "unknown")
        executor = row.get("executor", "shell")
        print(f"[Pipeline] dispatching id={did} to_agent={to_agent} executor={executor}")

        if executor == "shell":
            import json
            payload = json.loads(row.get("payload", "{}"))
            self.shell_executor.run(did, payload)

        elif executor == "acp":
            import json
            payload = json.loads(row.get("payload", "{}"))
            try:
                prompt = build_merged_prompt([row], callback_base=self.callback_base)
            except ValueError as e:
                self.store.update_status(did, "failed",
                                        error_code="INVALID_PAYLOAD",
                                        error_detail=str(e))
                print(f"[Pipeline] dispatch {did} failed: {e}")
                return
            self.acp_executor.launch(did, payload, prompt=prompt)

        elif executor == "codeReview":
            import json
            payload = json.loads(row.get("payload", "{}"))
            self.code_review_executor.launch(did, payload)

    def _dispatch_batch(self, rows: list):
        """Process a batch of dispatches for the same agent."""
        if not rows:
            return
        executor = rows[0].get("executor", "shell")
        to_agent = rows[0].get("to_agent", "unknown")
        print(f"[Pipeline] batch size={len(rows)} to_agent={to_agent} executor={executor}")
        if executor == "acp":
            import json
            # Build merged prompt for all rows
            try:
                prompt = build_merged_prompt(rows, callback_base=self.callback_base)
            except ValueError as e:
                # Mark all dispatches in this batch as failed
                for row in rows:
                    did = row["id"]
                    self.store.update_status(did, "failed",
                                            error_code="INVALID_PAYLOAD",
                                            error_detail=str(e))
                    print(f"[Pipeline] dispatch {did} failed: {e}")
                return
            
            for row in rows:
                import json as _json
                did = row["id"]
                print(f"[Pipeline] dispatching id={did} to_agent={to_agent} executor={executor}")
                payload = _json.loads(row.get("payload", "{}"))
                payload["to_agent"] = row.get("to_agent", "kiro")
                self.acp_executor.launch(did, payload, prompt=prompt)
        else:
            for row in rows:
                self._dispatch_row(row)

    def _subscribe_pipeline(self):
        """Build and subscribe the RxPY pipeline. Called on start and on error restart."""
        # Merge event sources
        sources = merge(
            self._polling_source(),
            self.trigger_subject,
        )

        # Group by to_agent → buffer_with_time per agent → dispatch batch
        def on_batch(rows: list):
            if not rows:
                return
            try:
                self._dispatch_batch(rows)
            except Exception as e:
                print(f"[Pipeline] ERROR dispatching batch: {e}")

        def on_error(e):
            print(f"[Pipeline] stream error (will restart): {e}")
            if self._running:
                time.sleep(1)
                self._subscribe_pipeline()

        def process_group(group_obs):
            return group_obs.pipe(
                buffer_with_time(self.buffer_seconds),
            )

        pipeline = sources.pipe(
            group_by(lambda row: row.get("to_agent", "")),
            flat_map(process_group),
        )

        pipeline.subscribe(
            on_next=on_batch,
            on_error=on_error,
        )

    def start(self):
        """Start the pipeline."""
        self._running = True

        self._subscribe_pipeline()

        # Timeout monitor thread
        def monitor_loop():
            while self._running:
                try:
                    self.monitor.check_ack_timeouts()
                    self.monitor.check_report_timeouts()
                    # Retry eligible failures
                    for status in ["failed"]:
                        for row in self.store.list_by_status(status):
                            if self.retry_manager.maybe_retry(row["id"]):
                                print(f"[Pipeline] Retrying dispatch {row['id']}")
                except Exception as e:
                    print(f"[Pipeline] monitor error: {e}")
                time.sleep(10)

        t = threading.Thread(target=monitor_loop, daemon=True)
        t.start()
        self._threads.append(t)

    def stop(self):
        """Stop the pipeline."""
        self._running = False
        self.trigger_subject.on_completed()

    def trigger(self, row: dict):
        """Push a dispatch into the pipeline immediately (from HTTP trigger)."""
        if self.store.claim_pending(row["id"]):
            self.trigger_subject.on_next(row)
