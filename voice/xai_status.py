"""Remember a recent xAI HTTP 402 so health and alerts stay honest.

Render keeps one process for this service. A billing failure on the realtime
socket is recorded here. `/health` reads it. The SMS to David is sent at most
once per cooldown, so a run of failed calls does not text him on every one.
"""

from __future__ import annotations

import re
import threading
import time

# How long a 402 keeps calls_ready false after the last failure.
OUTAGE_SECONDS = 30 * 60
# How often an ongoing outage may text David. Not once per call.
ALERT_COOLDOWN_SECONDS = 30 * 60

BILLING_ALERT = (
    "xAI billing alert: HTTP 402, credits depleted. "
    "The receptionist can't start calls until that's fixed."
)

_HTTP_STATUS = re.compile(r"\bHTTP\s+(\d{3})\b", re.IGNORECASE)
_LOCK = threading.Lock()
_billing_until = 0.0
_last_alert_at = 0.0


def http_status_from_error(exc: BaseException) -> int:
    """Status code from an xAI client error, or 0 when it is not an HTTP failure."""

    for attr in ("status_code", "status"):
        value = getattr(exc, attr, None)
        if isinstance(value, int) and 100 <= value <= 599:
            return value
    response = getattr(exc, "response", None)
    if response is not None:
        code = getattr(response, "status_code", None)
        if isinstance(code, int) and 100 <= code <= 599:
            return code
    match = _HTTP_STATUS.search(str(exc))
    if match:
        return int(match.group(1))
    return 0


def note_http_status(status: int, *, now: float | None = None) -> bool:
    """Record an xAI HTTP status. True only when David should get one billing text."""

    global _billing_until, _last_alert_at
    moment = time.time() if now is None else now
    with _LOCK:
        if status == 402:
            _billing_until = moment + OUTAGE_SECONDS
            if moment - _last_alert_at < ALERT_COOLDOWN_SECONDS:
                return False
            _last_alert_at = moment
            return True
        if 200 <= status < 300:
            _billing_until = 0.0
        return False


def xai_ok(now: float | None = None) -> bool:
    """False after a recent HTTP 402. A quiet half hour clears it."""

    moment = time.time() if now is None else now
    with _LOCK:
        return moment >= _billing_until


def clear_xai_status() -> None:
    """Reset process state. Tests call this so one case cannot leak into the next."""

    global _billing_until, _last_alert_at
    with _LOCK:
        _billing_until = 0.0
        _last_alert_at = 0.0
