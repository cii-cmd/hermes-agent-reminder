"""Reminder persistence + scheduling state machine.

Symmetric to ``cron/jobs.py`` (data model, normalization, file locks, atomic
writes, state machine, pause/resume, grace miss-handling, repeat counts,
heartbeat), with the reminder-specific deltas:

* Strips the cron-only fields (prompt/skills/model/provider/script/deliver/
  origin/context_from/enabled_toolsets/...). Reminder has a single ``message``
  trigger and a ``target`` describing where to inject it.
* Resolves every storage path **dynamically** at call time against
  ``get_hermes_home()`` (cron's ``jobs.py`` freezes these at import; we follow
  cron's *scheduler.py* dynamic-resolve pattern instead so profile switches
  and test monkeypatching work — see decision D5).
* Reuses cron's pure scheduling helpers ``parse_schedule`` /
  ``compute_next_run`` by import (no re-implementation).
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import socket
import tempfile
import threading
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

from cron.jobs import compute_next_run, parse_schedule
from hermes_constants import get_hermes_home
from hermes_time import now as _hermes_now
from utils import atomic_replace

try:
    import fcntl  # type: ignore
except ImportError:  # Windows
    fcntl = None  # type: ignore
try:
    import msvcrt  # type: ignore
except ImportError:
    msvcrt = None  # type: ignore

try:
    from croniter import croniter  # type: ignore
    HAS_CRONITER = True
except ImportError:
    HAS_CRONITER = False

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

ONESHOT_GRACE_SECONDS = 120
MIN_GRACE = 120
MAX_GRACE = 7200  # 2 hours
_IMMUTABLE_REMINDER_FIELDS = frozenset({"id"})


class AmbiguousReminderReference(LookupError):
    """Raised when a reminder name matches more than one reminder."""

    def __init__(self, ref: str, matches: List[Dict[str, Any]]):
        self.ref = ref
        self.matches = matches
        ids = ", ".join(m["id"] for m in matches)
        super().__init__(
            f"Reminder name '{ref}' is ambiguous — matches {len(matches)} reminders: {ids}. "
            f"Use the reminder ID instead."
        )


# ---------------------------------------------------------------------------
# Per-profile path resolution — dynamic at call time.
# ---------------------------------------------------------------------------

_hermes_home: Optional[Path] = None  # monkeypatch hook for tests


def _get_hermes_home() -> Path:
    """Resolve the active HERMES_HOME dynamically.

    Not frozen at import so profile/env switches (and tests) are honored —
    the same rationale as cron's scheduler.py ``_get_hermes_home``.
    """
    return _hermes_home or get_hermes_home()


def _reminder_dir() -> Path:
    return _get_hermes_home() / "reminder"


def _jobs_file() -> Path:
    return _reminder_dir() / "reminders.json"


def _jobs_lock_file() -> Path:
    return _reminder_dir() / ".reminders.lock"


def tick_lock_file() -> Path:
    """Non-blocking tick lock path (used by the ticker)."""
    return _reminder_dir() / ".tick.lock"


def _heartbeat_file() -> Path:
    return _reminder_dir() / "ticker_heartbeat"


def _success_file() -> Path:
    return _reminder_dir() / "ticker_last_success"


def ensure_dirs() -> None:
    d = _reminder_dir()
    d.mkdir(parents=True, exist_ok=True)
    _secure_dir(d)


# ---------------------------------------------------------------------------
# File permissions
# ---------------------------------------------------------------------------

def _secure_file(path: Path) -> None:
    try:
        os.chmod(path, 0o600)
    except (OSError, ValueError):
        pass


def _secure_dir(path: Path) -> None:
    try:
        os.chmod(path, 0o700)
    except (OSError, ValueError):
        pass


# ---------------------------------------------------------------------------
# Cross-process + in-process lock for load→modify→save critical sections.
# ---------------------------------------------------------------------------

# Low-level fcntl/msvcrt advisory-lock primitives. Both _reminders_lock (here)
# and _ticker._tick_lock build on these so the platform branch lives in one
# place. Callers catch OSError/IOError to choose their own degradation policy.
def _advisory_lock(fd, *, blocking: bool) -> None:
    """Acquire an exclusive advisory lock on the open file ``fd``.

    ``blocking`` selects flock ``LOCK_EX`` (blocks until free) vs
    ``LOCK_EX | LOCK_NB`` (raises on contention); on Windows it selects
    ``msvcrt.locking`` ``LK_LOCK`` vs ``LK_NBLCK``.
    """
    if fcntl is not None:
        fcntl.flock(fd, fcntl.LOCK_EX if blocking else (fcntl.LOCK_EX | fcntl.LOCK_NB))
    elif msvcrt is not None:
        msvcrt.locking(fd.fileno(), msvcrt.LK_LOCK if blocking else msvcrt.LK_NBLCK, 1)


def _advisory_unlock(fd) -> None:
    """Release the advisory lock on the open file ``fd``."""
    if fcntl is not None:
        fcntl.flock(fd, fcntl.LOCK_UN)
    elif msvcrt is not None:
        msvcrt.locking(fd.fileno(), msvcrt.LK_UNLCK, 1)


_reminders_file_lock = threading.RLock()
_lock_state = threading.local()


@contextlib.contextmanager
def _reminders_lock():
    """Serialize a load_reminders→modify→save_reminders critical section.

    Combines an in-process reentrant lock (cheap mutual exclusion between
    parallel ticker/executor threads) with a cross-process advisory flock on
    ``.reminders.lock`` (mutual exclusion with standalone CLI invocations).
    The flock is blocking; every critical section is short (field updates
    only — no agent execution), so contention resolves in milliseconds.

    Nested calls in the same thread reuse the held lock so legacy callers
    that invoke save_reminders() inside a broader mutation section don't
    deadlock. Falls back to in-process-only locking if fcntl/msvcrt absent.
    """
    depth = getattr(_lock_state, "depth", 0)
    if depth:
        _lock_state.depth = depth + 1
        try:
            yield
        finally:
            _lock_state.depth -= 1
        return

    with _reminders_file_lock:
        _lock_state.depth = 1
        lock_fd = None
        try:
            try:
                ensure_dirs()
                lock_fd = open(_jobs_lock_file(), "a+", encoding="utf-8")
                lock_fd.seek(0)
                _advisory_lock(lock_fd, blocking=True)
            except (OSError, IOError) as e:
                logger.warning(
                    "reminders.json cross-process lock unavailable (%s); "
                    "proceeding with in-process lock only", e,
                )
            try:
                yield
            finally:
                if lock_fd is not None:
                    try:
                        _advisory_unlock(lock_fd)
                    except (OSError, IOError):
                        pass
                    finally:
                        lock_fd.close()
        finally:
            _lock_state.depth = 0


# ---------------------------------------------------------------------------
# Atomic write + load
# ---------------------------------------------------------------------------

def _save_reminders_unlocked(jobs: List[Dict[str, Any]]) -> None:
    """Save all reminders. Caller must hold ``_reminders_lock()`` (which
    already ran ``ensure_dirs()``, so the directory is guaranteed present)."""
    fd, tmp_path = tempfile.mkstemp(dir=str(_jobs_file().parent), suffix=".tmp", prefix=".reminders_")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"jobs": jobs, "updated_at": _hermes_now().isoformat()}, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        atomic_replace(tmp_path, _jobs_file())
        _secure_file(_jobs_file())
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def save_reminders(jobs: List[Dict[str, Any]]) -> None:
    with _reminders_lock():
        _save_reminders_unlocked(jobs)


def load_reminders() -> List[Dict[str, Any]]:
    """Load raw reminder records (no normalization)."""
    try:
        with open(_jobs_file(), "r", encoding="utf-8") as f:
            data = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return []
    if isinstance(data, dict):
        jobs = data.get("jobs")
    else:
        jobs = data
    if not isinstance(jobs, list):
        return []
    return jobs


# ---------------------------------------------------------------------------
# Read-side normalization
# ---------------------------------------------------------------------------

def _coerce_text(value: Any, fallback: str = "") -> str:
    if value is None:
        return fallback
    return str(value)


def _schedule_display_for_job(job: Dict[str, Any]) -> str:
    display = _coerce_text(job.get("schedule_display")).strip()
    if display:
        return display
    schedule = job.get("schedule")
    if isinstance(schedule, dict):
        for key in ("display", "value", "expr", "run_at"):
            text = _coerce_text(schedule.get(key)).strip()
            if text:
                return text
    elif schedule is not None:
        return str(schedule)
    return "?"


def _normalize_target(target: Any) -> Dict[str, Any]:
    """Ensure a reminder's ``target`` has the canonical shape.

    The ``kind`` case is preserved (gateway / CLI) so the stored value matches
    the design contract; consumers compare case-insensitively so hand-edited
    or legacy records stay robust.
    """
    if not isinstance(target, dict):
        return {"kind": None}
    kind = _coerce_text(target.get("kind")).strip() or None
    return {
        "kind": kind,
        "platform": target.get("platform"),
        "chat_id": target.get("chat_id"),
        "chat_name": target.get("chat_name"),
        "thread_id": target.get("thread_id"),
        "user_id": target.get("user_id"),
    }


def _normalize_reminder_record(job: Dict[str, Any]) -> Dict[str, Any]:
    """Return a read-safe reminder shape for UI/API/tool/scheduler consumers.

    Older or hand-edited records can have nullable fields; storage is left
    untouched but consumers never crash while formatting or running them.
    """
    normalized = dict(job)
    reminder_id = _coerce_text(normalized.get("id"), "unknown")
    normalized["id"] = reminder_id

    message = _coerce_text(normalized.get("message"))
    normalized["message"] = message

    name = _coerce_text(normalized.get("name")).strip()
    if not name:
        label_source = message or reminder_id or "reminder"
        name = label_source[:50].strip() or "reminder"
    normalized["name"] = name

    normalized["schedule_display"] = _schedule_display_for_job(normalized)
    normalized["target"] = _normalize_target(normalized.get("target"))

    state = _coerce_text(normalized.get("state")).strip()
    if not state:
        state = "scheduled" if normalized.get("enabled", True) else "paused"
    normalized["state"] = state
    return normalized


# ---------------------------------------------------------------------------
# Reference resolution (ID or name; never guess on ambiguity)
# ---------------------------------------------------------------------------

def resolve_reminder_ref(ref: str) -> Optional[Dict[str, Any]]:
    """Resolve a reminder reference (ID or name) to a normalized record.

    Exact ID match wins. Otherwise case-insensitive name match. A name that
    matches more than one reminder raises ``AmbiguousReminderReference`` so
    the caller surfaces the matching IDs instead of silently picking one.
    """
    if not ref:
        return None
    jobs = load_reminders()
    for job in jobs:
        if job["id"] == ref:
            return _normalize_reminder_record(job)
    ref_lower = ref.lower()
    name_matches = [j for j in jobs if (j.get("name") or "").lower() == ref_lower]
    if not name_matches:
        return None
    if len(name_matches) > 1:
        raise AmbiguousReminderReference(
            ref, [_normalize_reminder_record(j) for j in name_matches]
        )
    return _normalize_reminder_record(name_matches[0])


# ---------------------------------------------------------------------------
# CRUD
# ---------------------------------------------------------------------------

def create_reminder(
    *,
    message: str,
    schedule: str,
    name: Optional[str],
    repeat: Optional[int],
    target: Dict[str, Any],
) -> Dict[str, Any]:
    """Create a new reminder and persist it. Returns the normalized record."""
    parsed_schedule = parse_schedule(schedule)
    reminder_id = uuid.uuid4().hex[:12]
    now = _hermes_now().isoformat()
    normalized_repeat = None if (repeat is None or repeat <= 0) else repeat
    # A one-shot schedule with no explicit repeat runs exactly once.
    if parsed_schedule.get("kind") == "once" and repeat is None:
        normalized_repeat = 1

    job = {
        "id": reminder_id,
        "name": (name or message)[:50].strip() or reminder_id,
        "message": message,
        "schedule": parsed_schedule,
        "schedule_display": parsed_schedule.get("display", schedule),
        "repeat": {"times": normalized_repeat, "completed": 0},
        "enabled": True,
        "state": "scheduled",
        "paused_at": None,
        "paused_reason": None,
        "created_at": now,
        "next_run_at": compute_next_run(parsed_schedule),
        "last_run_at": None,
        "last_status": None,
        "last_error": None,
        "target": _normalize_target(target),
    }
    with _reminders_lock():
        jobs = load_reminders()
        jobs.append(job)
        _save_reminders_unlocked(jobs)
    return _normalize_reminder_record(job)


def list_reminders(include_disabled: bool = True) -> List[Dict[str, Any]]:
    jobs = load_reminders()
    out = [_normalize_reminder_record(j) for j in jobs]
    if include_disabled:
        return out
    return [j for j in out if j.get("enabled", True) and j.get("state") != "completed"]


def get_reminder(reminder_id: str) -> Optional[Dict[str, Any]]:
    for job in load_reminders():
        if job["id"] == reminder_id:
            return _normalize_reminder_record(job)
    return None


def update_reminder(reminder_id: str, updates: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    with _reminders_lock():
        jobs = load_reminders()
        for job in jobs:
            if job["id"] != reminder_id:
                continue
            for key, value in updates.items():
                if key in _IMMUTABLE_REMINDER_FIELDS:
                    continue
                if value is None:
                    continue
                if key == "schedule":
                    parsed = parse_schedule(value)
                    job["schedule"] = parsed
                    job["schedule_display"] = parsed.get("display", value)
                    job["next_run_at"] = compute_next_run(parsed)
                elif key == "repeat":
                    job["repeat"] = {"times": None if value <= 0 else value,
                                     "completed": job.get("repeat", {}).get("completed", 0)}
                else:
                    job[key] = value
            # Re-derive state when toggling enabled directly.
            if "enabled" in updates and updates["enabled"] is not None and not job.get("state") == "paused":
                job["state"] = "scheduled" if job.get("enabled", True) else "paused"
            _save_reminders_unlocked(jobs)
            return _normalize_reminder_record(job)
        return None


def pause_reminder(reminder_id: str, reason: Optional[str] = None) -> Optional[Dict[str, Any]]:
    return update_reminder(
        reminder_id,
        {
            "enabled": False,
            "state": "paused",
            "paused_at": _hermes_now().isoformat(),
            "paused_reason": reason,
        },
    )


def resume_reminder(reminder_id: str) -> Optional[Dict[str, Any]]:
    """Resume a paused reminder and compute the next future run from now
    (no catch-up of periods missed while paused)."""
    job = resolve_reminder_ref(reminder_id)
    if not job:
        return None
    return update_reminder(
        job["id"],
        {
            "enabled": True,
            "state": "scheduled",
            "paused_at": None,
            "paused_reason": None,
            "next_run_at": compute_next_run(job["schedule"]),
        },
    )


def remove_reminder(reminder_id: str) -> bool:
    with _reminders_lock():
        jobs = load_reminders()
        for i, job in enumerate(jobs):
            if job["id"] == reminder_id:
                jobs.pop(i)
                _save_reminders_unlocked(jobs)
                return True
        return False


def trigger_reminder(reminder_id: str) -> bool:
    """Force the next tick to fire this reminder immediately."""
    with _reminders_lock():
        jobs = load_reminders()
        for job in jobs:
            if job["id"] != reminder_id:
                continue
            job["next_run_at"] = _hermes_now().isoformat()
            job["state"] = "scheduled"
            job["paused_at"] = None
            _save_reminders_unlocked(jobs)
            return True
        return False


# ---------------------------------------------------------------------------
# Grace / miss-handling helpers
# ---------------------------------------------------------------------------

def _ensure_aware(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=_hermes_now().tzinfo)
    return dt


def _compute_grace_seconds(schedule: dict) -> int:
    """How late a recurring reminder can be before fast-forwarding.

    Half the schedule period, clamped to [120s, 2h]. Once-only schedules get
    the minimum grace (handled separately via ``_recoverable_oneshot_run_at``).
    """
    kind = schedule.get("kind")
    if kind == "interval":
        period_seconds = schedule.get("minutes", 1) * 60
        grace = period_seconds // 2
        return max(MIN_GRACE, min(grace, MAX_GRACE))
    if kind == "cron" and HAS_CRONITER:
        try:
            now = _hermes_now()
            cron = croniter(schedule["expr"], now)
            first = cron.get_next(datetime)
            second = cron.get_next(datetime)
            period_seconds = int((second - first).total_seconds())
            grace = period_seconds // 2
            return max(MIN_GRACE, min(grace, MAX_GRACE))
        except Exception:
            pass
    return MIN_GRACE


def _recoverable_oneshot_run_at(
    schedule: Dict[str, Any],
    now: datetime,
    *,
    last_run_at: Optional[str] = None,
) -> Optional[str]:
    """Return a one-shot run time if it is still eligible to fire, else None.

    A once-reminder that already ran is never eligible again. One that missed
    its window by more than ``ONESHOT_GRACE_SECONDS`` is silently dropped.
    """
    if schedule.get("kind") != "once":
        return None
    if last_run_at:
        return None
    run_at = schedule.get("run_at")
    if not run_at:
        return None
    run_at_dt = _ensure_aware(datetime.fromisoformat(run_at))
    if run_at_dt >= now - timedelta(seconds=ONESHOT_GRACE_SECONDS):
        return run_at
    return None


def get_due_reminders() -> List[Dict[str, Any]]:
    """Return reminders whose next_run is due now, applying grace/fast-forward.

    Recurring reminders missed beyond grace get their next_run fast-forwarded
    to the next future time but still fire once now (no catch-up backlog,
    one execution to honor the alarm). Once-reminders missed beyond the
    one-shot grace window are silently dropped (no catch-up).
    """
    due: List[Dict[str, Any]] = []
    with _reminders_lock():
        jobs = load_reminders()
        now = _hermes_now()
        changed = False
        for job in jobs:
            if not job.get("enabled", True):
                continue
            if job.get("state") == "paused":
                continue
            next_at = job.get("next_run_at")
            if not next_at:
                continue
            try:
                next_dt = _ensure_aware(datetime.fromisoformat(next_at))
            except Exception:
                continue
            if next_dt > now:
                continue

            kind = job.get("schedule", {}).get("kind")
            grace = _compute_grace_seconds(job.get("schedule", {}))
            late_seconds = (now - next_dt).total_seconds()
            if late_seconds > grace:
                if kind in {"cron", "interval"}:
                    new_next = compute_next_run(job["schedule"], now.isoformat())
                    if new_next:
                        job["next_run_at"] = new_next
                        changed = True
                    due.append(job)
                else:  # once
                    recoverable = _recoverable_oneshot_run_at(
                        job.get("schedule", {}), now, last_run_at=job.get("last_run_at"),
                    )
                    if recoverable is not None:
                        due.append(job)
                    # else: missed one-shot window — silently drop
            else:
                due.append(job)
        if changed:
            _save_reminders_unlocked(jobs)
    return [_normalize_reminder_record(j) for j in due]


# ---------------------------------------------------------------------------
# State machine: mark_run / advance_next_run / claim_for_fire
# ---------------------------------------------------------------------------

def _machine_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}"


def mark_reminder_run(reminder_id: str, success: bool, error: Optional[str] = None) -> None:
    """Record that a reminder fired, advance repeat/next_run, and possibly delete.

    Mirrors cron's ``mark_job_run``: repeat exhaustion deletes the record;
    recurring schedules that fail to compute a next run enter ``error``;
    one-shots with no next run complete and disable.
    """
    with _reminders_lock():
        jobs = load_reminders()
        for i, job in enumerate(jobs):
            if job["id"] != reminder_id:
                continue
            now = _hermes_now().isoformat()
            job["last_run_at"] = now
            job["last_status"] = "ok" if success else "error"
            job["last_error"] = error if not success else None
            job["fire_claim"] = None

            if job.get("repeat"):
                job["repeat"]["completed"] = job["repeat"].get("completed", 0) + 1
                times = job["repeat"].get("times")
                completed = job["repeat"]["completed"]
                if times is not None and times > 0 and completed >= times:
                    jobs.pop(i)
                    _save_reminders_unlocked(jobs)
                    return

            job["next_run_at"] = compute_next_run(job["schedule"], now)
            if job["next_run_at"] is None:
                kind = job.get("schedule", {}).get("kind")
                if kind in {"cron", "interval"}:
                    job["state"] = "error"
                    if not job.get("last_error"):
                        job["last_error"] = (
                            "Failed to compute next run for recurring schedule "
                            "(is the 'croniter' package installed in the runtime env?)"
                        )
                    logger.error(
                        "Reminder '%s' (%s): recurring schedule has no next run",
                        job.get("name"), reminder_id,
                    )
                else:
                    job["enabled"] = False
                    job["state"] = "completed"
            elif job.get("state") != "paused":
                job["state"] = "scheduled"

            _save_reminders_unlocked(jobs)
            return
        logger.warning("mark_reminder_run: reminder %s not found, skipping save", reminder_id)


def advance_next_run(reminder_id: str) -> bool:
    """Pre-emptively advance next_run for a recurring reminder before fire.

    At-most-once guard: the tick advances next_run past now so a concurrent
    fire path can't double-fire. One-shots return False (nothing to advance).
    """
    with _reminders_lock():
        jobs = load_reminders()
        for job in jobs:
            if job["id"] != reminder_id:
                continue
            kind = job.get("schedule", {}).get("kind")
            if kind not in {"cron", "interval"}:
                return False
            now = _hermes_now().isoformat()
            new_next = compute_next_run(job["schedule"], now)
            if new_next and new_next != job.get("next_run_at"):
                job["next_run_at"] = new_next
                _save_reminders_unlocked(jobs)
                return True
            return False
        return False


def claim_reminder_for_fire(reminder_id: str, *, claim_ttl_seconds: int = 300) -> bool:
    """Atomically claim a reminder for a single external 'run' fire.

    Multi-machine at-most-once: marks ``fire_claim={at, by}`` and, for
    recurring schedules, advances next_run so a concurrent tick can't
    double-fire. Stale claims older than ``claim_ttl_seconds`` are overwritable.
    """
    with _reminders_lock():
        jobs = load_reminders()
        for job in jobs:
            if job["id"] != reminder_id:
                continue
            if not job.get("enabled", True) or job.get("state") == "paused":
                return False
            now = _hermes_now()
            existing = job.get("fire_claim")
            if existing:
                try:
                    claimed_at = _ensure_aware(datetime.fromisoformat(existing["at"]))
                    if (now - claimed_at).total_seconds() < claim_ttl_seconds:
                        return False
                except Exception:
                    pass  # malformed claim → overwrite
            job["fire_claim"] = {"at": now.isoformat(), "by": _machine_id()}
            kind = job.get("schedule", {}).get("kind")
            if kind in {"cron", "interval"}:
                nxt = compute_next_run(job["schedule"], now.isoformat())
                if nxt:
                    job["next_run_at"] = nxt
            _save_reminders_unlocked(jobs)
            return True
        return False


# ---------------------------------------------------------------------------
# Heartbeat files (ticker liveness / success probes)
# ---------------------------------------------------------------------------

def _atomic_write_epoch(path: Path) -> None:
    ensure_dirs()
    fd, tmp_path = tempfile.mkstemp(dir=str(_reminder_dir()), suffix=".tmp", prefix=".hb_")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(str(time.time()))
            f.flush()
            os.fsync(f.fileno())
        atomic_replace(tmp_path, path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def record_ticker_heartbeat(success: bool = False) -> None:
    """Record a ticker liveness signal; bump the success marker on clean ticks.

    Best-effort: a write failure must never disrupt the tick loop.
    """
    try:
        _atomic_write_epoch(_heartbeat_file())
    except Exception:
        pass
    if success:
        try:
            _atomic_write_epoch(_success_file())
        except Exception:
            pass


def _epoch_file_age(path: Path) -> Optional[float]:
    try:
        raw = path.read_text(encoding="utf-8").strip()
        return max(0.0, time.time() - float(raw))
    except Exception:
        return None


def get_ticker_heartbeat_age() -> Optional[float]:
    """Seconds since the ticker loop last iterated, or None if unknown."""
    return _epoch_file_age(_heartbeat_file())


def get_ticker_success_age() -> Optional[float]:
    """Seconds since the ticker last completed a tick without raising."""
    return _epoch_file_age(_success_file())
