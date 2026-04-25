"""Schema validation for AgentDispatcher dispatch records."""

from typing import Any


def _is_valid_cron(expr: str) -> bool:
    """Validate cron expression using croniter."""
    try:
        from croniter import croniter
        return croniter.is_valid(expr)
    except ImportError:
        # croniter not available — basic field count check
        parts = expr.strip().split()
        return len(parts) == 5


def validate_dispatch(dispatch: dict) -> dict:
    """Validate a dispatch record.

    Returns:
        {"valid": True} on success
        {"valid": False, "error": "<message>"} on failure
    """
    # Required top-level fields
    if "executor" not in dispatch:
        return {"valid": False, "error": "missing required field: executor"}
    if "payload" not in dispatch:
        return {"valid": False, "error": "missing required field: payload"}

    executor = dispatch["executor"]
    payload = dispatch["payload"]

    if executor not in ("acp", "shell", "codeReview"):
        return {"valid": False, "error": f"unknown executor: {executor!r}; must be 'acp', 'shell', or 'codeReview'"}

    # Validate executor + to_agent combination
    to_agent = dispatch.get("to_agent", "").lower()
    reviewer_agent = dispatch.get("reviewer_agent", "").lower()
    if executor == "codeReview" and not reviewer_agent and not to_agent:
        return {"valid": False, "error": "codeReview executor requires 'reviewer_agent' field"}

    # Validate 'when' field
    when = dispatch.get("when", "now")
    if when != "now" and not _is_valid_cron(when):
        return {"valid": False, "error": f"invalid 'when' value: {when!r}; must be 'now' or valid cron expression"}

    # Executor-specific payload validation
    if executor == "shell":
        if "command" not in payload:
            return {"valid": False, "error": "shell payload missing required field: command"}
    
    elif executor == "codeReview":
        if "repo" not in payload:
            return {"valid": False, "error": "codeReview payload missing required field: repo"}
        if "pr_id" not in payload:
            return {"valid": False, "error": "codeReview payload missing required field: pr_id"}

    return {"valid": True}
