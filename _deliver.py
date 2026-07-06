"""Delivery backends + recursion guard.

At fire time a reminder injects its trigger message into the session where
it was created, then lets that session run one ordinary agent turn — routed
through the same adapter inbound path a real user message takes
(``base.py:handle_message`` → ``_process_message_background``):

* **gateway** target: ``adapter.handle_message(MessageEvent(text, source,
  internal=True))`` scheduled onto the gateway loop via
  ``safe_schedule_threadsafe``. Routing through the adapter (NOT the runner
  directly) keeps the full inbound pipeline: ``_process_message_background``
  runs the turn AND delivers the reply via ``_send_with_retry`` (retry /
  reply-anchor / metadata / TTS / media), and a busy session queues the event
  instead of interrupting the user. ``internal=True`` bypasses auth.
* **CLI** target: ``ctx.inject_message(text)`` (best-effort; only works
  while the creating CLI process is alive and on the same session).

Recursion guard (decision D6): the injected turn runs in the *user's own*
session with the full tool set, so an agent could re-create reminders and
self-reproduce. Because the agent was constructed for the user's session we
cannot strip the tool at build time the way cron does. Instead a
``_REMINDER_TURN`` ContextVar is set for the duration of the injected turn
(token-based reset so it never leaks), it propagates to the executor via
``copy_context`` (``_run_in_executor_with_context``), and a ``pre_tool_call``
hook blocks any ``reminder`` call made while the marker is set. CLI has no
``copy_context`` bridge, so it degrades to L1 (scan + MAX_PENDING in the tool).
"""

from __future__ import annotations

import logging
import os
from contextvars import ContextVar
from typing import Any, Dict, Optional, Tuple

from agent.async_utils import safe_schedule_threadsafe

from ._scan import scan_reminder_message

logger = logging.getLogger(__name__)

# How long to block the ticker thread waiting for a single injected turn to
# complete (a turn may run many tool calls). Single turn → generous but bounded.
DELIVER_TIMEOUT_SECONDS = float(os.environ.get("HERMES_REMINDER_DELIVER_TIMEOUT", "300"))

# ---------------------------------------------------------------------------
# Recursion-guard marker (gateway runtime guard, decision D6).
# ---------------------------------------------------------------------------

_REMINDER_TURN: ContextVar[bool] = ContextVar("reminder_turn_active", default=False)


def pre_tool_call_hook(tool_name: str = "", args: Any = None, **_: Any) -> Optional[Dict[str, str]]:
    """Block ``reminder`` tool calls inside an injected turn.

    Returns a block directive when the marker is set; None otherwise (allow).
    The turn is not interrupted — the agent receives the block as an error
    and can continue.
    """
    if tool_name == "reminder" and _REMINDER_TURN.get():
        return {
            "action": "block",
            "message": "注入触发的 turn 内禁止创建定时任务(递归保护)",
        }
    return None


# ---------------------------------------------------------------------------
# Plugin context reference (set by register(); used for CLI delivery).
# ---------------------------------------------------------------------------

_plugin_ctx: Any = None


def set_plugin_context(ctx: Any) -> None:
    global _plugin_ctx
    _plugin_ctx = ctx


# ---------------------------------------------------------------------------
# Gateway handle resolution — fetched fresh each fire (loop may not be up at
# register time; runner is a weakref that turns None on shutdown).
# ---------------------------------------------------------------------------

def _resolve_gateway() -> Tuple[Any, Any]:
    """Return (runner, loop); either may be None if the gateway is down."""
    try:
        from gateway.run import _gateway_runner_ref
        runner = _gateway_runner_ref()
    except Exception:
        runner = None
    if runner is None:
        return None, None
    loop = getattr(runner, "_gateway_loop", None)
    if loop is None or loop.is_closed():
        return runner, None
    return runner, loop


def get_gateway_handle() -> Tuple[Any, Any]:
    """Public accessor for the ticker: (runner, loop), either may be None."""
    return _resolve_gateway()


async def _deliver_with_marker(runner: Any, event: Any) -> None:
    """Dispatch the synthetic event through the adapter's standard inbound path.

    We deliberately do NOT call ``runner._handle_message`` directly. That call
    only *runs the agent turn* and returns the reply — it never sends it. The
    actual outbound delivery (``adapter.send`` via ``_send_with_retry``, with
    reply-anchor / thread-metadata / TTS / media / footer / post-delivery
    callbacks) lives in ``base.py:_process_message_background``, which a direct
    runner call bypasses. Re-implementing that send ourselves is fragile:

      * ``_handle_message`` may return a ``dict`` (``final_response`` /
        ``already_sent``) OR a ``str`` — treating it as a string breaks on dict;
      * on non-streaming platforms (WeChat/WeCom/Signal/BlueBubbles/DingTalk —
        ``SUPPORTS_MESSAGE_EDITING=False``) we'd lose retry + reply-anchor +
        thread metadata, which is exactly the "turn ran, nothing was delivered"
        failure we hit before.

    Routing through ``adapter.handle_message`` reuses the *full* inbound
    pipeline, identical to a real user message:

      * idle  → ``_start_session_processing`` spawns ``_process_message_background``
        which runs the turn AND delivers the reply through ``_send_with_retry``;
      * busy  → the event is queued in ``_pending_messages`` and cascades after
        the current turn — the reminder never interrupts the user, and the user
        can always reclaim the session with ``/stop`` (which bypasses the guard).

    The ``_REMINDER_TURN`` ContextVar is set for the duration of this dispatch.
    It propagates into the ``_process_message_background`` task via
    ``asyncio.create_task``'s context copy, and from there into the agent
    executor thread (``_run_in_executor_with_context`` → ``copy_context``), so
    the ``pre_tool_call`` recursion guard still blocks nested ``reminder``
    calls inside the injected turn.

    Note: ``mark_reminder_run`` therefore records "dispatched into the standard
    inbound pipeline" rather than "turn finished replying" — the fire-and-forget
    ``handle_message`` returns before the (possibly queued) turn completes.
    That is acceptable: delivery reliability is now the pipeline's job, and
    failures surface in the gateway log.
    """
    rid = getattr(event, "message_id", None) or "?"
    source = getattr(event, "source", None)
    adapter = (
        getattr(runner, "adapters", {}).get(getattr(source, "platform", None))
        if source is not None else None
    )
    if adapter is None:
        logger.warning(
            "Reminder %s: no adapter for platform %s, cannot deliver",
            rid, getattr(getattr(source, "platform", None), "value", None),
        )
        return

    logger.info(
        "Reminder %s: dispatching via adapter.handle_message (text=%r)",
        rid, (getattr(event, "text", "") or "")[:40],
    )
    tok = _REMINDER_TURN.set(True)
    try:
        await adapter.handle_message(event)
    finally:
        _REMINDER_TURN.reset(tok)


def _build_event(message: str, target: Dict[str, Any]) -> Any:
    """Construct the synthetic MessageEvent from a persisted gateway target."""
    from gateway.platforms.base import MessageEvent
    from gateway.session import SessionSource

    source_dict = {k: v for k, v in target.items() if k != "kind" and v is not None}
    # from_dict requires platform + chat_id; both are present for gateway targets.
    source = SessionSource.from_dict(source_dict)
    return MessageEvent(text=message, source=source, internal=True)


def _deliver_gateway(job: Dict[str, Any], message: str, target: Dict[str, Any]) -> bool:
    from ._store import mark_reminder_run
    rid = job.get("id")
    runner, loop = _resolve_gateway()
    logger.info("Reminder %s deliver: resolve_gateway runner=%s loop=%s", rid, runner is not None, loop is not None)
    if runner is None or loop is None:
        logger.info("Reminder %s: gateway runner/loop unavailable, marking run error", rid)
        mark_reminder_run(rid, success=False, error="gateway runner/loop unavailable")
        return False
    try:
        event = _build_event(message, target)
        logger.info("Reminder %s deliver: event built source=%s", rid, event.source)
    except Exception as exc:
        logger.warning("Reminder %s: cannot build MessageEvent: %s", rid, exc)
        mark_reminder_run(rid, success=False, error=f"cannot build event: {exc}")
        return False
    fut = safe_schedule_threadsafe(
        _deliver_with_marker(runner, event),
        loop,
        logger=logger,
        log_message="reminder gateway delivery failed to schedule",
    )
    logger.info("Reminder %s deliver: scheduled fut=%s (fire-and-forget)", rid, fut is not None)
    if fut is None:
        mark_reminder_run(rid, success=False, error="failed to schedule on loop")
        return False
    # Fire-and-forget: do NOT block the ticker thread on fut.result(). The
    # agent turn may be slow or stall (e.g. on provider issues); blocking here
    # would freeze the entire ticker until the timeout. Mark the run from a
    # done-callback when the turn actually finishes.
    def _on_done(fut_: Any, _rid: Any = rid) -> None:
        try:
            fut_.result()
            logger.info("Reminder %s deliver: turn completed OK", _rid)
            mark_reminder_run(_rid, success=True)
        except Exception as exc:
            logger.warning("Reminder %s gateway delivery error: %s", _rid, exc)
            mark_reminder_run(_rid, success=False, error=str(exc)[:500])

    fut.add_done_callback(_on_done)
    return True


def _deliver_cli(job: Dict[str, Any], message: str) -> bool:
    """Best-effort CLI inject.

    ``inject_message`` returns False in gateway mode (_cli_ref is None) and
    is not directional across processes; CLI delivery only works while the
    creating CLI process is alive and parked on the same session.
    """
    inject = getattr(_plugin_ctx, "inject_message", None)
    if inject is None:
        logger.debug("Reminder %s: no CLI inject_message available, skipping", job.get("id"))
        return False
    try:
        ok = bool(inject(message))
    except Exception as exc:
        logger.warning("Reminder %s CLI inject error: %s", job.get("id"), exc)
        return False
    if not ok:
        logger.debug("Reminder %s: CLI inject returned False (gateway mode or no CLI)", job.get("id"))
    return ok


# ---------------------------------------------------------------------------
# Public entry — dispatch by target.kind, with a fire-time injection scan.
# ---------------------------------------------------------------------------

def deliver_reminder(job: Dict[str, Any]) -> bool:
    """Deliver a reminder's trigger message to its target session, and record
    the run outcome (``mark_reminder_run``) — synchronously for CLI / blocked /
    schedule-failure paths, and via a done-callback for the gateway turn (which
    is fire-and-forget so a slow/stalled turn cannot freeze the ticker).

    Returns True if the delivery was dispatched (gateway: scheduled on the
    loop; CLI: injected), False if it was blocked or could not be dispatched.
    The actual turn-success for gateway turns is recorded asynchronously.
    """
    from ._store import mark_reminder_run
    rid = job.get("id")
    message = str(job.get("message") or "")
    target = job.get("target") or {}
    kind = str(target.get("kind") or "").lower()
    logger.info("Reminder %s deliver_reminder ENTER kind=%s msg=%r", rid, kind, message[:40])

    # Fire-time injection scan (decision D7, double-tap with create-time scan).
    scan_err = scan_reminder_message(message)
    if scan_err:
        logger.warning("Reminder %s blocked at fire time by injection scanner: %s", rid, scan_err)
        mark_reminder_run(rid, success=False, error=f"blocked by scanner: {scan_err}")
        return False

    if kind == "gateway":
        # _deliver_gateway owns mark_reminder_run (fire-and-forget + callback).
        return _deliver_gateway(job, message, target)

    # CLI: synchronous inject, mark immediately.
    ok = _deliver_cli(job, message)
    mark_reminder_run(rid, success=ok, error=None if ok else "CLI delivery failed")
    return ok
