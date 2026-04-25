"""CodeReview executor for AgentDispatcher.

Triggers a code review by running run-reviewers.py locally.

Configuration (environment variables):
    DISPATCHER_TOOLS_DIR   — directory containing get-pr-diff.py and run-reviewers.py
                             (default: ~/tools/shared)
    DISPATCHER_TRUSTED_ORGS — comma-separated list of trusted GitHub orgs
                              (default: none — all GitHub PRs rejected unless configured)
    DISPATCHER_TRUSTED_BB_WORKSPACE — trusted Bitbucket workspace slug
                                      (default: none — all Bitbucket PRs rejected unless configured)
"""

import os
import subprocess
import json
import re
from pathlib import Path
from urllib.parse import urlparse


def _tools_dir() -> Path:
    return Path(os.environ.get("DISPATCHER_TOOLS_DIR", Path.home() / "tools" / "shared"))


def _trusted_bb_workspace() -> str:
    return os.environ.get("DISPATCHER_TRUSTED_BB_WORKSPACE", "")


def _trusted_github_orgs() -> list[str]:
    raw = os.environ.get("DISPATCHER_TRUSTED_ORGS", "")
    return [o.strip() for o in raw.split(",") if o.strip()]


def _is_trusted_pr_url(pr_url: str) -> tuple[bool, str]:
    """Return (trusted, reason).

    Trusted sources are configured via environment variables:
    - Bitbucket: DISPATCHER_TRUSTED_BB_WORKSPACE
    - GitHub: DISPATCHER_TRUSTED_ORGS
    """
    try:
        parsed = urlparse(pr_url)
        host = parsed.netloc.lower()

        if host == "bitbucket.org":
            workspace = _trusted_bb_workspace()
            if not workspace:
                return False, "Bitbucket PRs not configured (set DISPATCHER_TRUSTED_BB_WORKSPACE)"
            match = re.match(rf"^/{re.escape(workspace)}/[^/]+/pull-requests/\d+", parsed.path)
            if match:
                return True, ""
            return False, f"Bitbucket PR must be under bitbucket.org/{workspace}/ — got: {pr_url}"

        if host == "github.com":
            trusted_orgs = _trusted_github_orgs()
            if not trusted_orgs:
                return False, "GitHub PRs not configured (set DISPATCHER_TRUSTED_ORGS)"
            match = re.match(r"^/([^/]+)/([^/]+)/pull/\d+", parsed.path)
            if not match:
                return False, f"Invalid GitHub PR URL format: {pr_url}"
            org = match.group(1)
            if org in trusted_orgs:
                return True, ""
            return False, f"GitHub org '{org}' is not in DISPATCHER_TRUSTED_ORGS"

        return False, f"Unsupported host '{host}'. Only bitbucket.org and github.com are allowed."
    except Exception as e:
        return False, f"Could not parse PR URL: {e}"


class CodeReviewExecutor:
    """Execute code review locally via run-reviewers.py."""

    def __init__(self, store, callback_base: str = "http://localhost:8765"):
        self.store = store
        self.callback_base = callback_base

    def launch(self, dispatch_id: str, payload: dict) -> dict:
        """Launch code review.

        Payload schema:
        {
            "pr_url": "https://bitbucket.org/<workspace>/<repo>/pull-requests/<id>",
            "issue_id": "ISSUE-XXX"  # optional
        }
        """
        pr_url = payload.get("pr_url", "").strip()
        issue_id = payload.get("issue_id", "")

        if not pr_url:
            self.store.update_status(
                dispatch_id, "failed",
                error_code="INVALID_PAYLOAD",
                error_detail="Missing pr_url"
            )
            return {"success": False, "error_code": "INVALID_PAYLOAD"}

        trusted, reason = _is_trusted_pr_url(pr_url)
        if not trusted:
            self.store.update_status(
                dispatch_id, "failed",
                error_code="UNTRUSTED_SOURCE",
                error_detail=reason
            )
            return {"success": False, "error_code": "UNTRUSTED_SOURCE", "detail": reason}

        self.store.update_status(dispatch_id, "dispatched")
        self.store.update_status(dispatch_id, "acknowledged")

        tools = _tools_dir()

        cache_result = subprocess.run(
            ["python3", str(tools / "get-pr-diff.py"), pr_url, "--cache-only"],
            capture_output=True, text=True, timeout=60,
        )
        if cache_result.returncode != 0:
            self.store.update_status(
                dispatch_id, "failed",
                error_code="CACHE_FAILED",
                error_detail=cache_result.stderr
            )
            return {"success": False, "error_code": "CACHE_FAILED"}

        try:
            result = subprocess.run(
                ["python3", str(tools / "run-reviewers.py"), pr_url, issue_id],
                capture_output=True, text=True, timeout=600,
            )
            if result.returncode == 0:
                try:
                    output = json.loads(result.stdout)
                except json.JSONDecodeError:
                    output = result.stdout
                self.store.update_status(dispatch_id, "done")
                return {"success": True, "result": output}
            else:
                self.store.update_status(
                    dispatch_id, "failed",
                    error_code="REVIEW_FAILED",
                    error_detail=result.stderr
                )
                return {"success": False, "error_code": "REVIEW_FAILED"}

        except subprocess.TimeoutExpired:
            self.store.update_status(
                dispatch_id, "failed",
                error_code="TIMEOUT",
                error_detail="Review exceeded 10 minutes"
            )
            return {"success": False, "error_code": "TIMEOUT"}
        except Exception as e:
            self.store.update_status(
                dispatch_id, "failed",
                error_code="EXECUTION_ERROR",
                error_detail=str(e)
            )
            return {"success": False, "error_code": "EXECUTION_ERROR"}
