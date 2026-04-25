#!/usr/bin/env python3
"""AgentDispatcher CLI and main service entrypoint.

Usage:
    # Start the dispatcher service
    python3 agent-dispatcher.py serve [--host HOST] [--port PORT] [--db DB_PATH]

    # Trigger a single dispatch (send JSON inline)
    python3 agent-dispatcher.py trigger --json '{"executor":"shell",...}'

    # Trigger from file
    python3 agent-dispatcher.py trigger --file dispatch.json

    # List dispatches
    python3 agent-dispatcher.py list [--status STATUS]

    # Show single dispatch
    python3 agent-dispatcher.py get <dispatch-id>
"""

import argparse
import json
import sys
import os
import threading
import time
import requests
from pathlib import Path

# Ensure package is importable from this directory
sys.path.insert(0, str(Path(__file__).parent))

from agent_dispatcher.schemas import validate_dispatch


DEFAULT_DB = os.path.expanduser("~/AgentDispatcher/agent_dispatcher.db")
DEFAULT_HOST = "localhost"
DEFAULT_PORT = 8765


def cmd_serve(args):
    """Start the full AgentDispatcher service."""
    from agent_dispatcher.store import DispatchStore
    from agent_dispatcher.server import make_app
    from agent_dispatcher.pipeline import DispatchPipeline
    import uvicorn

    db_path = args.db or DEFAULT_DB
    host = args.host or DEFAULT_HOST
    port = args.port or DEFAULT_PORT

    store = DispatchStore(db_path)
    pipeline = DispatchPipeline(store, callback_base=f"http://{host}:{port}")
    pipeline.start()

    app = make_app(store, callback_base=f"http://{host}:{port}", pipeline=pipeline)

    print(f"[AgentDispatcher] Starting on http://{host}:{port} | DB: {db_path}")
    uvicorn.run(app, host=host, port=port, log_level="info")


def cmd_trigger(args):
    """Create a dispatch via JSON input or file."""
    if args.file:
        try:
            with open(args.file) as f:
                dispatch = json.load(f)
        except (json.JSONDecodeError, FileNotFoundError) as e:
            print(f"ERROR: {e}", file=sys.stderr)
            sys.exit(1)
    elif args.json:
        try:
            dispatch = json.loads(args.json)
        except json.JSONDecodeError as e:
            print(f"ERROR: invalid JSON: {e}", file=sys.stderr)
            sys.exit(1)
    else:
        print("ERROR: must provide --json or --file", file=sys.stderr)
        sys.exit(1)

    validation = validate_dispatch(dispatch)
    if not validation["valid"]:
        print(f"ERROR: DISPATCH_INVALID: {validation['error']}", file=sys.stderr)
        sys.exit(1)

    # If a server is running, POST to it; otherwise, write directly to DB
    host = args.host or DEFAULT_HOST
    port = args.port or DEFAULT_PORT
    base_url = f"http://{host}:{port}"

    try:
        resp = requests.post(f"{base_url}/dispatch", json=dispatch, timeout=5)
        if resp.status_code == 200:
            did = resp.json()["id"]
            print(f"OK dispatch_id={did}")
        elif resp.status_code == 409:
            print(f"ERROR: DISPATCH_DUPLICATE: {resp.json().get('detail')}", file=sys.stderr)
            sys.exit(1)
        else:
            print(f"ERROR: {resp.status_code}: {resp.text}", file=sys.stderr)
            sys.exit(1)
    except requests.ConnectionError:
        # Server not running — write directly to DB
        db_path = args.db or DEFAULT_DB
        from agent_dispatcher.store import DispatchStore, DuplicateDispatch
        store = DispatchStore(db_path)
        try:
            did = store.create(dispatch)
            print(f"OK dispatch_id={did} (written directly to DB — server not running)")
        except DuplicateDispatch as e:
            print(f"ERROR: DISPATCH_DUPLICATE: {e}", file=sys.stderr)
            sys.exit(1)
        finally:
            store.close()


def cmd_list(args):
    """List dispatches, optionally filtered by status."""
    host = args.host or DEFAULT_HOST
    port = args.port or DEFAULT_PORT
    base_url = f"http://{host}:{port}"

    try:
        # Try server first, fallback to direct DB
        params = {"status": args.status} if args.status else {}
        resp = requests.get(f"{base_url}/dispatches", params=params, timeout=5)
        if resp.status_code == 200:
            rows = resp.json()
        else:
            raise Exception(f"server returned {resp.status_code}")
    except Exception:
        db_path = args.db or DEFAULT_DB
        from agent_dispatcher.store import DispatchStore
        store = DispatchStore(db_path)
        status = args.status or None
        if status:
            rows = store.list_by_status(status)
        else:
            rows = []
            for s in ["scheduled", "pending", "dispatched", "acknowledged", "done", "failed", "blocked"]:
                rows.extend(store.list_by_status(s))
        store.close()

    for row in rows:
        if args.status and row.get("status") != args.status:
            continue
        print(f"{row['id'][:8]}  {row['status']:12}  {(row.get('to_agent') or ''):10}  {row.get('issue') or ''}")


def cmd_get(args):
    """Show a single dispatch by ID."""
    host = args.host or DEFAULT_HOST
    port = args.port or DEFAULT_PORT
    base_url = f"http://{host}:{port}"

    try:
        resp = requests.get(f"{base_url}/dispatch/{args.dispatch_id}", timeout=5)
        print(json.dumps(resp.json(), indent=2))
    except Exception:
        db_path = args.db or DEFAULT_DB
        from agent_dispatcher.store import DispatchStore
        store = DispatchStore(db_path)
        row = store.get(args.dispatch_id)
        store.close()
        if row:
            print(json.dumps(dict(row), indent=2))
        else:
            print(f"ERROR: dispatch {args.dispatch_id} not found", file=sys.stderr)
            sys.exit(1)


def main():
    parser = argparse.ArgumentParser(
        prog="agent-dispatcher.py",
        description="AgentDispatcher — deliver tasks to AI agents",
    )
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--db", default=DEFAULT_DB, help="SQLite DB path")

    subparsers = parser.add_subparsers(dest="command")
    subparsers.required = True

    # serve
    subparsers.add_parser("serve", help="Start the dispatcher service")

    # trigger
    trigger_p = subparsers.add_parser("trigger", help="Create a dispatch")
    trigger_p.add_argument("--json", help="Dispatch JSON string")
    trigger_p.add_argument("--file", help="Path to dispatch JSON file")

    # list
    list_p = subparsers.add_parser("list", help="List dispatches")
    list_p.add_argument("--status", help="Filter by status")

    # get
    get_p = subparsers.add_parser("get", help="Show a dispatch")
    get_p.add_argument("dispatch_id")

    args = parser.parse_args()

    if args.command == "serve":
        cmd_serve(args)
    elif args.command == "trigger":
        cmd_trigger(args)
    elif args.command == "list":
        cmd_list(args)
    elif args.command == "get":
        cmd_get(args)


if __name__ == "__main__":
    main()
