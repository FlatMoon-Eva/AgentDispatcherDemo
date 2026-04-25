"""Prompt builder for AgentDispatcher — merges multiple dispatches into one ACP prompt."""

from typing import List


def build_merged_prompt(dispatches: List[dict], callback_base: str) -> str:
    """Build a structured Chinese prompt for an ACP agent with multiple tasks.

    Args:
        dispatches: list of dispatch row dicts (must have id, issue, priority, to_agent)
        callback_base: base URL for callbacks e.g. "http://localhost:8765"

    Returns:
        Formatted prompt string.
    
    Raises:
        ValueError: if any dispatch has no task or description in payload
    """
    if not dispatches:
        return ""

    lines = [
        "你收到以下任務，請根據優先級和依賴關係自行排序，每個任務獨立處理、獨立回報：",
        "",
    ]

    for i, d in enumerate(dispatches, 1):
        did = d["id"]
        issue = d.get("issue", "")
        priority = d.get("priority", "normal")
        title = d.get("title", "")

        cb_base = f"{callback_base}/dispatch/{did}"
        task_line = f"{i}. [{priority}] {issue}"
        if title:
            task_line += f" — {title}"

        lines.append(task_line)
        if d.get("url"):
            lines.append(f"   {d['url']}")

        # Include task description from payload if present
        try:
            import json as _json
            payload = _json.loads(d.get("payload", "{}")) if isinstance(d.get("payload"), str) else (d.get("payload") or {})
            task_desc = payload.get("task") or payload.get("description")
            
            # Validate task exists
            if not task_desc:
                raise ValueError(f"dispatch {did}: payload must contain 'task' or 'description' field")
            
            lines.append(f"   任務：{task_desc}")
        except ValueError:
            raise  # Re-raise validation errors
        except Exception:
            # If payload parsing fails, also raise
            raise ValueError(f"dispatch {did}: invalid payload format")
        lines.append(f"   callbacks: {{")
        lines.append(f"     ack:  POST {cb_base}/ack")
        lines.append(f"     done: POST {cb_base}/done")
        lines.append(f"     fail: POST {cb_base}/fail")
        lines.append(f"   }}")
        lines.append("")

    lines.append("收到後立即打 ack callback。每個任務完成後打 done callback，再處理下一個。")

    return "\n".join(lines)
