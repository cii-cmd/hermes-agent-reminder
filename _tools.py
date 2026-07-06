"""Model-facing ``reminder`` management tool.

Symmetric to cron's ``cronjob`` tool: a single compressed tool whose
``action`` dispatches to create/list/update/pause/resume/run/remove.
Reference resolution accepts an ID or an exact name and surfaces ambiguity
rather than guessing.

Unlike cron jobs, reminders carry a single ``message`` (the trigger text) and
a ``target`` captured at creation time via ``_origin_from_env`` (the session
that will receive the injected turn) — no prompt/skills/model/deliver fields.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict, Optional

from utils import env_var_enabled

from ._deliver import deliver_reminder
from ._scan import scan_reminder_message
from ._store import (
    AmbiguousReminderReference,
    claim_reminder_for_fire,
    create_reminder,
    get_reminder,
    list_reminders,
    mark_reminder_run,
    pause_reminder,
    remove_reminder,
    resolve_reminder_ref,
    resume_reminder,
    update_reminder,
)

logger = logging.getLogger(__name__)

# CLI L1 protection: total reminder cap when the creating session is not a
# gateway session (gateway sessions get the full runtime recursion guard
# instead — see _deliver.pre_tool_call_hook).
MAX_PENDING = int(os.environ.get("HERMES_REMINDER_MAX_PENDING", "50"))

REMINDER_SCHEMA: Dict[str, Any] = {
    "name": "reminder",
    "description": (
        "Schedule reminders that fire a NORMAL agent turn inside the chat where they "
        "were created. At fire time the reminder's trigger message is injected into the "
        "originating session and that session runs one ordinary turn — so the turn "
        "inherits full conversation context and the reply lands in the same session for "
        "follow-up. Use this for things like 'summarize this chat every morning and "
        "suggest improvements'.\n\n"
        "Use action='create' to schedule a new reminder (requires 'schedule' and "
        "'message'). Use action='list' to inspect reminders. Use action='update', "
        "'pause', 'resume', 'remove', or 'run' on an existing reminder.\n\n"
        "To stop a reminder: first action='list' to find its reminder_id, then "
        "action='remove' with that ID. Never guess IDs — always list first.\n\n"
        "The trigger message becomes a user turn in the target session at fire time, so "
        "write it as a self-contained instruction the agent can act on without extra "
        "context."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "action": {
                "type": "string",
                "description": (
                    "One of: create, list, update, pause, resume, remove, run. "
                    "When action=create, 'schedule' and 'message' are REQUIRED."
                ),
            },
            "reminder_id": {
                "type": "string",
                "description": (
                    "Required for update/pause/resume/remove/run. Accepts a reminder ID "
                    "or an exact name."
                ),
            },
            "message": {
                "type": "string",
                "description": (
                    "The trigger message injected into the originating session at fire "
                    "time. It becomes a user turn there, so make it self-contained. "
                    "Required for create."
                ),
            },
            "schedule": {
                "type": "string",
                "description": (
                    "When to fire. One of: a relative delay ('30m', '2h', '1d'), an "
                    "interval ('every 30m', 'every 2h'), a cron expression "
                    "('0 9 * * *'), or an ISO timestamp ('2026-07-01T09:00'). Required "
                    "for create."
                ),
            },
            "name": {
                "type": "string",
                "description": "Optional human-friendly label. If omitted, derived from the message.",
            },
            "repeat": {
                "type": "integer",
                "description": (
                    "How many times to fire. Omit or null = repeat forever (for "
                    "interval/cron) or fire once (for a one-shot timestamp). 1 = fire "
                    "once then auto-delete."
                ),
            },
            "reason": {
                "type": "string",
                "description": "Optional reason recorded when pausing.",
            },
        },
        "required": ["action"],
    },
}


def check_reminder_requirements() -> bool:
    """Whether the reminder tool is visible to the model.

    Available in interactive CLI mode and gateway/messaging platforms — the
    same gating as cron's tool, so reminders can be created wherever cron jobs
    can.
    """
    return (
        env_var_enabled("HERMES_INTERACTIVE")
        or env_var_enabled("HERMES_GATEWAY_SESSION")
        or env_var_enabled("HERMES_EXEC_ASK")
    )


# ---------------------------------------------------------------------------
# Session-origin capture (decides target.kind + delivery backend).
# ---------------------------------------------------------------------------

def _origin_from_env() -> Optional[Dict[str, Any]]:
    """Capture the current session identity. dict => gateway; None => CLI.

    Same logic as cron's _origin_from_env, replicated locally so this plugin
    depends only on the public ``get_session_env`` helper.
    """
    from gateway.session_context import get_session_env

    platform = get_session_env("HERMES_SESSION_PLATFORM")
    chat_id = get_session_env("HERMES_SESSION_CHAT_ID")
    if platform and chat_id:
        return {
            "platform": platform,
            "chat_id": chat_id,
            "chat_name": get_session_env("HERMES_SESSION_CHAT_NAME") or None,
            "thread_id": get_session_env("HERMES_SESSION_THREAD_ID") or None,
            "user_id": get_session_env("HERMES_SESSION_USER_ID") or None,
        }
    return None


def _capture_target() -> Dict[str, Any]:
    origin = _origin_from_env()
    if origin:
        return {"kind": "gateway", **origin}
    return {"kind": "CLI"}


# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------

def _repeat_display(job: Dict[str, Any]) -> str:
    repeat = job.get("repeat") or {}
    times = repeat.get("times")
    completed = repeat.get("completed", 0)
    if times is None:
        return "forever"
    if times == 1:
        return "once"
    return f"{completed}/{times}"


def _format_reminder(job: Dict[str, Any]) -> Dict[str, Any]:
    message = str(job.get("message") or "")
    rid = str(job.get("id") or "unknown")
    name = str(job.get("name") or message[:50] or rid or "reminder")
    return {
        "reminder_id": rid,
        "name": name,
        "message_preview": (message[:100] + "...") if len(message) > 100 else message,
        "schedule": job.get("schedule_display") or "?",
        "repeat": _repeat_display(job),
        "target_kind": (job.get("target") or {}).get("kind"),
        "next_run_at": job.get("next_run_at"),
        "last_run_at": job.get("last_run_at"),
        "last_status": job.get("last_status"),
        "enabled": job.get("enabled", True),
        "state": job.get("state", "scheduled" if job.get("enabled", True) else "paused"),
        "paused_at": job.get("paused_at"),
        "paused_reason": job.get("paused_reason"),
    }


def _tool_error(message: str, **extra: Any) -> str:
    result = {"error": str(message), "success": False}
    if extra:
        result.update(extra)
    return json.dumps(result, ensure_ascii=False)


def _matches_payload(matches):
    return [
        {
            "id": m["id"],
            "name": m.get("name"),
            "schedule": m.get("schedule_display"),
            "next_run_at": m.get("next_run_at"),
        }
        for m in matches
    ]


# ---------------------------------------------------------------------------
# Action handlers
# ---------------------------------------------------------------------------

def _action_create(args: Dict[str, Any]) -> str:
    schedule = args.get("schedule")
    message = args.get("message")
    if not schedule:
        return _tool_error("schedule is required for action='create'")
    if not message:
        return _tool_error("message is required for action='create'")

    # Create-time injection scan (decision D7).
    scan_err = scan_reminder_message(message)
    if scan_err:
        return _tool_error(scan_err)

    target = _capture_target()

    # CLI L1 protection (decision D6): cap total reminders when not a gateway
    # session. Gateway sessions get the runtime contextvar guard instead.
    if target.get("kind") != "gateway":
        if len(list_reminders()) >= MAX_PENDING:
            return _tool_error(
                f"Maximum of {MAX_PENDING} reminders reached (CLI limit). "
                f"Remove some before creating more."
            )

    job = create_reminder(
        message=message,
        schedule=schedule,
        name=args.get("name"),
        repeat=args.get("repeat"),
        target=target,
    )
    return json.dumps({
        "success": True,
        "reminder_id": job["id"],
        "name": job["name"],
        "schedule": job.get("schedule_display"),
        "repeat": _repeat_display(job),
        "target_kind": (job.get("target") or {}).get("kind"),
        "next_run_at": job.get("next_run_at"),
        "message": (
            f"Reminder '{job['name']}' created. At fire time its trigger message is "
            f"injected into this session and runs one ordinary agent turn (the reply "
            f"stays in this session for follow-up)."
        ),
        "reminder": _format_reminder(job),
    }, indent=2)


def _action_update(rid: str, args: Dict[str, Any]) -> str:
    updates: Dict[str, Any] = {}
    message = args.get("message")
    if message is not None:
        scan_err = scan_reminder_message(message)
        if scan_err:
            return _tool_error(scan_err)
        updates["message"] = message
    if args.get("schedule") is not None:
        updates["schedule"] = args["schedule"]
    if args.get("name") is not None:
        updates["name"] = args["name"]
    if args.get("repeat") is not None:
        updates["repeat"] = args["repeat"]
    if not updates:
        return _tool_error("No updates provided.")
    updated = update_reminder(rid, updates)
    if not updated:
        return _tool_error(f"Reminder '{rid}' not found.")
    return json.dumps({"success": True, "reminder": _format_reminder(updated)}, indent=2)


def _action_run(job: Dict[str, Any], rid: str) -> str:
    # At-most-once claim, then immediate delivery (mirrors cron's
    # _execute_job_now / claim_job_for_fire).
    if not claim_reminder_for_fire(rid):
        return json.dumps({
            "success": True,
            "executed": False,
            "execution_skipped": "Already being fired; not run again.",
            "reminder": _format_reminder(get_reminder(rid) or {"id": rid}),
        }, indent=2)
    try:
        # deliver_reminder owns mark_reminder_run (fire-and-forget for gateway
        # turns; the actual turn outcome is recorded asynchronously).
        dispatched = deliver_reminder(job)
        err = None if dispatched else "dispatch failed"
    except Exception as exc:  # noqa: BLE001 — surface to the caller
        logger.error("Reminder %s manual run raised: %s", rid, exc, exc_info=True)
        mark_reminder_run(rid, success=False, error=str(exc))
        dispatched = False
        err = str(exc)
    refreshed = _format_reminder(get_reminder(rid) or {"id": rid})
    refreshed["executed"] = dispatched
    refreshed["execution_success"] = dispatched
    if not dispatched:
        refreshed["execution_error"] = err
    return json.dumps({"success": True, "reminder": refreshed}, indent=2)


# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------

def reminder_handler(args: Dict[str, Any], **_kw: Any) -> str:
    action = str(args.get("action") or "").strip().lower()
    try:
        return _dispatch(action, args)
    except Exception as exc:  # noqa: BLE001 — tool must return JSON, never raise
        logger.error("reminder tool error: %s", exc, exc_info=True)
        return _tool_error(str(exc))


def _dispatch(action: str, args: Dict[str, Any]) -> str:
    if action == "create":
        return _action_create(args)

    if action == "list":
        jobs = [_format_reminder(j) for j in list_reminders()]
        return json.dumps({"success": True, "count": len(jobs), "reminders": jobs}, indent=2)

    if action in {"update", "pause", "resume", "remove", "run"}:
        reminder_id = args.get("reminder_id")
        if not reminder_id:
            return _tool_error(f"reminder_id is required for action='{action}'")

        try:
            job = resolve_reminder_ref(reminder_id)
        except AmbiguousReminderReference as exc:
            return json.dumps({
                "success": False,
                "error": str(exc),
                "matches": _matches_payload(exc.matches),
            }, indent=2)
        if not job:
            return json.dumps({
                "success": False,
                "error": (
                    f"Reminder with ID or name '{reminder_id}' not found. "
                    f"Use reminder(action='list') to inspect reminders."
                ),
            }, indent=2)
        rid = job["id"]

        if action == "update":
            return _action_update(rid, args)
        if action == "pause":
            updated = pause_reminder(rid, reason=args.get("reason"))
            return json.dumps({"success": True, "reminder": _format_reminder(updated)}, indent=2)
        if action == "resume":
            updated = resume_reminder(rid)
            if not updated:
                return _tool_error(f"Reminder '{rid}' not found or cannot resume.")
            return json.dumps({"success": True, "reminder": _format_reminder(updated)}, indent=2)
        if action == "remove":
            removed = remove_reminder(rid)
            if not removed:
                return _tool_error(f"Reminder '{rid}' not found.")
            return json.dumps({
                "success": True,
                "message": f"Reminder '{job.get('name')}' removed.",
                "removed_reminder": {
                    "id": rid,
                    "name": job.get("name"),
                    "schedule": job.get("schedule_display"),
                },
            }, indent=2)
        if action == "run":
            return _action_run(job, rid)

    return _tool_error(
        f"Unknown action '{action}'. Valid: create, list, update, pause, resume, remove, run."
    )
