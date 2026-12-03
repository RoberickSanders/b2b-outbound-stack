"""Shared defaults for the outbound ops added on top of Forge.

Override with environment variables. Nothing here sends mail or calls a network.
"""

import os

# How many decision makers to keep at one company. 3 to 5 is the working range.
DM_CAP = 5
DM_CAP_MAX = 25

# Quiet contacts last touched inside this window are queued for a fresh angle.
RECONTACT_MIN_DAYS = 30
RECONTACT_MAX_DAYS = 60

# Out-of-office replies with no return date come back after this many days.
OOO_REQUEUE_DAYS = 7

# Call-list rows carry a booking target this many days after the export date.
BOOKING_TARGET_DAYS = 2

# Monthly inbox review flags this share of sending inboxes. Report only.
INBOX_WEAK_FRACTION = 0.20

# Closed outcomes. These leads are never mailed, queued, called, or reopened.
EXCLUDED_STATUSES = frozenset({"unsubscribed", "bounced", "bounce"})

SEGMENTS = ("owner", "operations", "finance")


def _int_env(name, default):
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _float_env(name, default):
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def dm_cap():
    return resolve_cap(_int_env("FORGE_DM_CAP", DM_CAP))


def recontact_window():
    lo = _int_env("FORGE_RECONTACT_MIN_DAYS", RECONTACT_MIN_DAYS)
    hi = _int_env("FORGE_RECONTACT_MAX_DAYS", RECONTACT_MAX_DAYS)
    if lo < 0 or hi < lo:
        raise ValueError("recontact window must satisfy 0 <= min_days <= max_days")
    return lo, hi


def ooo_requeue_days():
    days = _int_env("FORGE_OOO_REQUEUE_DAYS", OOO_REQUEUE_DAYS)
    if days < 1:
        raise ValueError("OOO requeue days must be at least 1")
    return days


def booking_days():
    days = _int_env("FORGE_BOOKING_DAYS", BOOKING_TARGET_DAYS)
    if days < 0:
        raise ValueError("booking target days cannot be negative")
    return days


def weak_fraction():
    frac = _float_env("FORGE_INBOX_WEAK_FRACTION", INBOX_WEAK_FRACTION)
    if frac <= 0 or frac > 1:
        raise ValueError("inbox weak fraction must be between 0 and 1")
    return frac


def resolve_cap(cap):
    """Cap is configurable. The working range is 3 to 5. Hard bounds are 1 to 25."""
    try:
        cap = int(cap)
    except (TypeError, ValueError) as exc:
        raise ValueError("cap must be an integer") from exc
    if cap < 1 or cap > DM_CAP_MAX:
        raise ValueError(f"cap must be between 1 and {DM_CAP_MAX}")
    return cap


def truthy(value):
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


def exclusion_reason(lead):
    """Why this lead must stay out of sends, queues, and call lists.

    Returns None when the lead is still eligible. Unsubscribes and bounces
    always win, including when a later reply would otherwise reopen them.
    """
    if not isinstance(lead, dict):
        return None
    status = str(lead.get("status") or "").strip().lower()
    if status in EXCLUDED_STATUSES or status == "unsubscribe":
        return "unsubscribed" if "unsub" in status else "bounced"
    if truthy(lead.get("unsubscribed")):
        return "unsubscribed"
    if truthy(lead.get("bounced")):
        return "bounced"
    mv = str(lead.get("mv_result") or "").strip().lower().replace("-", "_")
    if mv in {"invalid", "bounce", "bounced", "undeliverable"}:
        return "bounced"
    return None
