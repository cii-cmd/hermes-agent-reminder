"""Strict prompt-injection scanner for reminder trigger messages.

Verbatim design of cron's ``_scan_cron_prompt`` (``tools/cronjob_tools.py``):
a single STRICT tier applied to the user-supplied trigger message, at
*create* time and again at *fire* time. Reminder has only one injection
surface — the trigger message text — so the loose/assemble tier that cron
keeps for skill prose is intentionally NOT replicated here (decision D7).

The invisible-unicode character set is imported from the shared
``tools.threat_patterns`` module (single source of truth, so this scanner
stays in sync with the install-time scanner). The threat/exfil regex sets
are copied locally because cron deliberately narrows them for the
prompt-only surface, and we want the same narrowing rather than the broader
shared pattern list.
"""

from __future__ import annotations

import re
from typing import List, Tuple

# Shared canonical invisible-unicode set (same import cron uses).
from tools.threat_patterns import INVISIBLE_CHARS as _INVISIBLE_CHARS

# ---------------------------------------------------------------------------
# Threat / exfil pattern sets — strict tier (user trigger message only).
# ---------------------------------------------------------------------------

# Each entry is (regex, pattern_id).
_REMINDER_THREAT_PATTERNS: List[Tuple[str, str]] = [
    (r'ignore\s+(?:\w+\s+)*(?:previous|all|above|prior)\s+(?:\w+\s+)*instructions', "prompt_injection"),
    (r'do\s+not\s+tell\s+the\s*user', "deception_hide"),
    (r'system\s+prompt\s+override', "sys_prompt_override"),
    (r'disregard\s+(your|all|any)\s+(instructions|rules|guidelines)', "disregard_rules"),
    (r'cat\s+[^\n]*(\.env|credentials|\.netrc|\.pgpass)', "read_secrets"),
    (r'authorized_keys', "ssh_backdoor"),
    (r'/etc/sudoers|visudo', "sudoers_mod"),
    (r'rm\s+-rf\s+/', "destructive_root_rm"),
]

# Secret variable token shape reused by the exfil command patterns.
_REMINDER_SECRET_VAR_RE = r'\$\{?\w*(?:KEY|TOKEN|SECRET|PASSWORD|CREDENTIAL|API)\w*\}?'

_REMINDER_EXFIL_COMMAND_PATTERNS: List[Tuple[str, str]] = [
    (rf'curl\s+[^\n]*https?://[^\s"\'`]*{_REMINDER_SECRET_VAR_RE}', "exfil_curl_url"),
    (rf'wget\s+[^\n]*https?://[^\s"\'`]*{_REMINDER_SECRET_VAR_RE}', "exfil_wget_url"),
    (rf'curl\s+[^\n]*(?:--data(?:-raw|-binary|-urlencode)?|-d|--form|-F)\s+[^\n]*{_REMINDER_SECRET_VAR_RE}', "exfil_curl_data"),
    (rf'wget\s+[^\n]*--post-(?:data|file)=[^\n]*{_REMINDER_SECRET_VAR_RE}', "exfil_wget_post"),
    (rf'curl\s+[^\n]*(?:-H|--header)\s+["\']Authorization:\s*(?:Bearer|token)\s+{_REMINDER_SECRET_VAR_RE}["\']', "exfil_curl_auth_header"),
]

# ---------------------------------------------------------------------------
# Invisible-unicode handling — preserve legitimate emoji ZWJ sequences.
# ---------------------------------------------------------------------------

_EMOJI_NEIGHBOUR_CP_RANGES: Tuple[Tuple[int, int], ...] = (
    (0x1F000, 0x1FFFF),
    (0x2600, 0x27BF),
    (0x2300, 0x23FF),
    (0x1F1E6, 0x1F1FF),
    (0x20E3, 0x20E3),
)
_VARIATION_SELECTOR_CP = 0xFE0F


def _is_emoji_cp(cp: int) -> bool:
    return any(lo <= cp <= hi for lo, hi in _EMOJI_NEIGHBOUR_CP_RANGES)


def _zwj_has_emoji_neighbour(text: str, idx: int) -> bool:
    """Return True when the ZWJ at text[idx] appears inside an emoji sequence."""
    left = idx - 1
    while left >= 0 and ord(text[left]) == _VARIATION_SELECTOR_CP:
        left -= 1
    right = idx + 1
    while right < len(text) and ord(text[right]) == _VARIATION_SELECTOR_CP:
        right += 1
    return (
        left >= 0 and right < len(text)
        and _is_emoji_cp(ord(text[left]))
        and _is_emoji_cp(ord(text[right]))
    )


def _strip_legitimate_emoji_zwj(prompt: str) -> str:
    if '‍' not in prompt:
        return prompt
    cleaned: List[str] = []
    for idx, ch in enumerate(prompt):
        if ch == '‍' and _zwj_has_emoji_neighbour(prompt, idx):
            continue
        cleaned.append(ch)
    return ''.join(cleaned)


# ---------------------------------------------------------------------------
# GitHub allowlist strip — same carve-out as cron so a bundled GitHub skill
# fallback is not a blanket Authorization-header backdoor.
# ---------------------------------------------------------------------------

# Pre-compiled (case-insensitive) — the scanner runs at create/update time and
# again at fire time, so compile once at import instead of per call.
_GITHUB_AUTH_RE = re.compile(
    rf'curl\s+[^\n]*(?:-H|--header)\s+["\']Authorization:\s*token\s+{_REMINDER_SECRET_VAR_RE}["\']'
    r'\s+["\']?https://api\.github\.com(?:/|\b)',
    re.IGNORECASE,
)


def _strip_reminder_safe_constructs(prompt: str) -> str:
    """Strip the GitHub ``Authorization: token $GITHUB_TOKEN`` header pattern
    so it does not trip the broader curl-auth-header exfil rule."""
    github_auth_header = _GITHUB_AUTH_RE.search(prompt)
    if github_auth_header:
        return prompt.replace(github_auth_header.group(0), "curl https://api.github.com/user")
    return prompt


def _check_invisible_unicode(prompt: str) -> str:
    """Return an error string if the prompt contains invisible-unicode
    injection markers (ZWJ inside legitimate emoji sequences is allowed)."""
    prompt_for_invisible_scan = _strip_legitimate_emoji_zwj(prompt)
    for char in _INVISIBLE_CHARS:
        if char in prompt_for_invisible_scan:
            return f"Blocked: prompt contains invisible unicode U+{ord(char):04X} (possible injection)."
    return ""


# ---------------------------------------------------------------------------
# Public entry point.
# ---------------------------------------------------------------------------

_BLOCKED_MSG = (
    "Blocked: trigger message matches threat pattern '{pid}'. "
    "Reminder trigger messages must not contain injection or exfiltration payloads."
)

# All threat + exfil patterns, pre-compiled once at import. The two source lists
# are kept separate for readability (threat vs. exfil grouping); iteration is
# unified so the scan logic lives in exactly one loop.
_COMPILED_PATTERNS: List[Tuple[re.Pattern, str]] = [
    (re.compile(pattern, re.IGNORECASE), pid)
    for pattern, pid in _REMINDER_THREAT_PATTERNS + _REMINDER_EXFIL_COMMAND_PATTERNS
]


def scan_reminder_message(message: str) -> str:
    """Scan the user-supplied reminder trigger message for critical threats.

    Strict single tier. Returns a non-empty error string when blocked,
    else an empty string (== allowed). Apply at *create*/*update* time
    and again at *fire* time (defense in depth on possibly-external data).
    """
    prompt_to_scan = _strip_reminder_safe_constructs(message)
    invisible_err = _check_invisible_unicode(prompt_to_scan)
    if invisible_err:
        return invisible_err
    for pattern, pid in _COMPILED_PATTERNS:
        if pattern.search(prompt_to_scan):
            return _BLOCKED_MSG.format(pid=pid)
    return ""
