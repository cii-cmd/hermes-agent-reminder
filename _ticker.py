"""Daemon ticker thread — drives due-reminder detection and delivery.

Mirrors the memory_monitor / cron scheduler_provider daemon pattern:
``threading.Event`` + ``while not stop_event.wait(interval)`` for responsive
shutdown, ``daemon=True`` so it never blocks process exit, a module-level
lock guarding the single instance.

Two world-specific behaviors:

* **gateway process**: owns a gateway runner. Fires ``target.kind=gateway``
  reminders. The gateway runner is a module-level weakref that turns None on
  shutdown — that is the ticker's exit signal (but only once we have *ever*
  seen a runner, so a CLI process — which never has one — does not exit
  immediately; tasks 2.6's literal rule is gateway-only).
* **CLI process**: owns no runner. Fires ``target.kind=CLI`` reminders.
  Stops when the process exits (daemon thread) — inject_message is not
  cross-process, so CLI delivery is inherently best-effort.

Each process only fires reminders whose ``target.kind`` matches it, so a
simultaneous gateway + CLI pair never double-fires the same reminder (the
collections are disjoint).
"""

from __future__ import annotations

import logging
import os
import threading
from typing import Optional

from . import _deliver
from ._deliver import deliver_reminder, get_gateway_handle
from ._store import (
    advance_next_run,
    ensure_dirs,
    get_due_reminders,
    mark_reminder_run,
    record_ticker_heartbeat,
    tick_lock_file,
)

try:
    import fcntl  # type: ignore
except ImportError:  # Windows
    fcntl = None  # type: ignore
try:
    import msvcrt  # type: ignore
except ImportError:
    msvcrt = None  # type: ignore

logger = logging.getLogger(__name__)

DEFAULT_INTERVAL = float(os.environ.get("HERMES_REMINDER_TICK_INTERVAL", "60"))

_ticker_thread: Optional[threading.Thread] = None
_stop_event: Optional[threading.Event] = None
_lock = threading.Lock()
_ever_saw_gateway = False  # distinguishes "gateway shut down" from "never a gateway"


# ---------------------------------------------------------------------------
# One tick — non-blocking lock, fire due reminders owned by this process.
# ---------------------------------------------------------------------------

def _process_owns(kind: str, gateway_proc: bool) -> bool:
    """Whether this process fires reminders of the given target kind."""
    kind = (kind or "").lower()
    if kind == "gateway":
        return gateway_proc
    return not gateway_proc  # CLI / unknown → CLI process


def _tick_once() -> None:
    # Non-blocking tick lock — if another instance holds it, skip this round.
    ensure_dirs()
    lock_fd = None
    try:
        lock_fd = open(tick_lock_file(), "w", encoding="utf-8")
        if fcntl is not None:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        elif msvcrt is not None:
            msvcrt.locking(lock_fd.fileno(), msvcrt.LK_NBLCK, 1)
    except (OSError, IOError):
        logger.debug("Reminder tick skipped — another instance holds the lock")
        if lock_fd is not None:
            try:
                lock_fd.close()
            except OSError:
                pass
        return

    try:
        gateway_proc = get_gateway_handle()[0] is not None
        due = get_due_reminders()
        for job in due:
            kind = (job.get("target") or {}).get("kind")
            if not _process_owns(kind, gateway_proc):
                # Owned by the other process — leave untouched for it.
                continue
            rid = job["id"]
            # At-most-once: advance recurring next_run before fire so a slow
            # delivery (spanning the next tick) can't double-fire.
            advance_next_run(rid)
            try:
                # deliver_reminder owns mark_reminder_run (fire-and-forget for
                # gateway so a stalled turn cannot freeze this ticker thread).
                deliver_reminder(job)
            except Exception as exc:
                logger.error("Reminder %s delivery raised: %s", rid, exc, exc_info=True)
                mark_reminder_run(rid, success=False, error=f"delivery raised: {exc}")
    finally:
        try:
            if fcntl is not None:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            elif msvcrt is not None:
                msvcrt.locking(lock_fd.fileno(), msvcrt.LK_UNLCK, 1)
        except (OSError, IOError):
            pass
        finally:
            try:
                lock_fd.close()
            except OSError:
                pass


def _ticker_loop(stop_event: threading.Event, interval: float) -> None:
    global _ever_saw_gateway
    logger.info("Reminder ticker started (interval=%ds)", int(interval))
    # Heartbeat once before the first sleep so liveness is visible immediately.
    record_ticker_heartbeat()
    while not stop_event.wait(interval):
        ok = False
        try:
            runner = get_gateway_handle()[0]
            if runner is not None:
                _ever_saw_gateway = True
            elif _ever_saw_gateway:
                # We were a gateway and the runner weakref is gone → shutdown.
                logger.info("Reminder ticker: gateway runner gone, exiting")
                stop_event.set()
                break
            _tick_once()
            ok = True
        except BaseException as exc:
            # Catch BaseException so SystemExit/KeyboardInterrupt during a tick
            # don't kill the loop; shutdown is driven by stop_event.
            logger.error("Reminder tick error: %s", exc, exc_info=True)
        record_ticker_heartbeat(success=ok)
    logger.info("Reminder ticker stopped")


# ---------------------------------------------------------------------------
# Lifecycle — single instance, daemon, responsive shutdown.
# ---------------------------------------------------------------------------

def start_ticker(interval: float = DEFAULT_INTERVAL) -> bool:
    global _ticker_thread, _stop_event
    with _lock:
        if _ticker_thread is not None and _ticker_thread.is_alive():
            return False
        _stop_event = threading.Event()
        _ticker_thread = threading.Thread(
            target=_ticker_loop,
            args=(_stop_event, float(interval)),
            name="reminder-ticker",
            daemon=True,
        )
        _ticker_thread.start()
        return True


def stop_ticker(timeout: float = 2.0) -> None:
    global _ticker_thread, _stop_event
    with _lock:
        if _stop_event is None or _ticker_thread is None:
            return
        _stop_event.set()
        thread = _ticker_thread
        _ticker_thread = None
        _stop_event = None
    # Join outside the lock so a stuck iteration can't deadlock shutdown.
    try:
        thread.join(timeout)
    except Exception:
        pass


def is_running() -> bool:
    with _lock:
        return _ticker_thread is not None and _ticker_thread.is_alive()
