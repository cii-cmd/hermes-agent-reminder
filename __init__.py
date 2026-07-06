"""reminder plugin — schedule reminders that fire a normal agent turn inside
the chat where they were created.

``register(ctx)`` wires three things:

* the model-facing ``reminder`` tool (create/list/update/pause/resume/run/remove);
* a ``pre_tool_call`` recursion guard that blocks reminder creation inside an
  injected turn (gateway runtime guard; CLI degrades to scan + MAX_PENDING);
* a daemon ticker thread that detects due reminders and injects their trigger
  message into the originating session.

See proposal/design/specs under ``openspec/changes/add-reminder/``.
"""

from __future__ import annotations

import atexit
import logging

from . import _deliver, _ticker, _tools

logger = logging.getLogger(__name__)

_started = False


def register(ctx) -> None:
    """Plugin entry point — called by the Hermes plugin loader."""
    global _started

    # CLI delivery backend needs the plugin context (inject_message).
    _deliver.set_plugin_context(ctx)

    # Model-facing management tool.
    ctx.register_tool(
        "reminder",
        "reminder",
        _tools.REMINDER_SCHEMA,
        _tools.reminder_handler,
        check_fn=_tools.check_reminder_requirements,
        emoji="🔔",
    )

    # Recursion guard: block `reminder` calls inside an injected turn.
    ctx.register_hook("pre_tool_call", _deliver.pre_tool_call_hook)

    # Daemon ticker: detect due reminders and deliver them. Starts once per
    # process; a second register() is a no-op (is_alive guard in start_ticker).
    if not _started:
        _ticker.start_ticker()
        # Best-effort clean shutdown — the daemon flag already means it won't
        # block process exit, but join on the way out if we get the chance.
        atexit.register(_ticker.stop_ticker)
        _started = True
        logger.info("reminder plugin registered (ticker started)")
