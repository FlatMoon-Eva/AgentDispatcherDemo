"""FastAPI callback + dispatch HTTP server for AgentDispatcher."""

from __future__ import annotations

from typing import TYPE_CHECKING, Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .store import DispatchStore, DuplicateDispatch
from .schemas import validate_dispatch

if TYPE_CHECKING:
    from .pipeline import DispatchPipeline

TERMINAL_STATUSES = {"done", "failed", "blocked"}


class AckBody(BaseModel):
    message: Optional[str] = None


class DoneBody(BaseModel):
    message: Optional[str] = None


class FailBody(BaseModel):
    error_code: Optional[str] = None
    message: Optional[str] = None


def make_app(store: DispatchStore, callback_base: str = "http://localhost:8765", pipeline: Optional["DispatchPipeline"] = None) -> FastAPI:
    app = FastAPI(title="AgentDispatcher")

    @app.post("/dispatch/{dispatch_id}/ack")
    def ack(dispatch_id: str, body: AckBody = AckBody()):
        row = store.get(dispatch_id)
        if row is None:
            raise HTTPException(status_code=404, detail="dispatch not found")
        if row["status"] in TERMINAL_STATUSES:
            raise HTTPException(status_code=409, detail=f"dispatch already in terminal state: {row['status']}")
        store.set_acked(dispatch_id)
        return {"ok": True}

    @app.post("/dispatch/{dispatch_id}/done")
    def done(dispatch_id: str, body: DoneBody = DoneBody()):
        row = store.get(dispatch_id)
        if row is None:
            raise HTTPException(status_code=404, detail="dispatch not found")
        if row["status"] in TERMINAL_STATUSES:
            raise HTTPException(status_code=409, detail=f"dispatch already in terminal state: {row['status']}")
        store.set_done(dispatch_id)
        return {"ok": True}

    @app.post("/dispatch/{dispatch_id}/fail")
    def fail(dispatch_id: str, body: FailBody = FailBody()):
        row = store.get(dispatch_id)
        if row is None:
            raise HTTPException(status_code=404, detail="dispatch not found")
        if row["status"] in TERMINAL_STATUSES:
            raise HTTPException(status_code=409, detail=f"dispatch already in terminal state: {row['status']}")
        store.update_status(
            dispatch_id, "failed",
            error_code=body.error_code,
            error_detail=body.message,
        )
        return {"ok": True}

    @app.post("/dispatch")
    def create_dispatch(dispatch: dict):
        validation = validate_dispatch(dispatch)
        if not validation["valid"]:
            raise HTTPException(status_code=400, detail=validation["error"])
        try:
            did = store.create(dispatch)
        except DuplicateDispatch as e:
            raise HTTPException(status_code=409, detail=str(e))
        # 立即通知 pipeline（不等 poll）
        if pipeline is not None:
            row = store.get(did)
            if row:
                pipeline.trigger(row)
        return {"id": did}

    @app.get("/dispatch/{dispatch_id}")
    def get_dispatch(dispatch_id: str):
        row = store.get(dispatch_id)
        if row is None:
            raise HTTPException(status_code=404, detail="dispatch not found")
        return row

    @app.get("/dispatches")
    def list_dispatches(status: Optional[str] = None):
        from .store import ACTIVE_STATUSES, TERMINAL_STATUSES
        if status:
            return store.list_by_status(status)
        rows = []
        for s in ["scheduled", "pending", "dispatched", "acknowledged", "failed", "blocked", "done"]:
            rows.extend(store.list_by_status(s))
        return rows

    return app
