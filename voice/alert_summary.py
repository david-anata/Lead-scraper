"""One-sentence reason for David's missed-call text.

The text itself is assembled in `voice.notify`. This module asks xAI for a
short summary of the whole call, then falls back to the transcript when the
API key is missing or the request fails. The fallback never quotes filler.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Callable

from voice.session import CallSession

logger = logging.getLogger(__name__)

_UNCLEAR = "didn't say why, hung up"
_SYSTEM = (
    "You write the one sentence David reads after a missed call to Anata. "
    "Use the whole transcript. Include the company, event, item, time, and "
    "what they want done, when the caller gave any of those. "
    "Write one or two short sentences, no labels, no phone numbers, no "
    "internal codes, and no quotation marks. "
    "Do not start with the caller's name. Do not write 'called about'. "
    "Start with the thing they need, such as 'A pallet drop-off for RQ Construction'. "
    "If they never said why they called, reply with exactly: "
    f"{_UNCLEAR}"
)


def david_alert_text(
    session: CallSession,
    *,
    api_key: str,
    model: str,
    post: Callable[..., Any] | None = None,
) -> str:
    """The full missed-call text, with a model summary when one is available."""

    from voice.notify import call_summary_text

    detail = alert_detail(session, api_key=api_key, model=model, post=post)
    return call_summary_text(session, detail=detail or None)


def alert_detail(
    session: CallSession,
    *,
    api_key: str,
    model: str,
    post: Callable[..., Any] | None = None,
) -> str:
    """Return the reason clause. Never raises."""

    transcript = session.transcript().strip()
    # Real xAI keys start with "xai-". Test fixtures use short placeholders,
    # and those must not wait on a network call. A test can pass `post`.
    if transcript and (post is not None or api_key.startswith("xai-")):
        try:
            text = _ask_model(session, api_key=api_key, model=model, transcript=transcript, post=post)
        except Exception:
            logger.warning("Call summary model failed; using the transcript")
            text = ""
        cleaned = _clean_model_text(text)
        if cleaned:
            return cleaned
    return ""


def _ask_model(
    session: CallSession,
    *,
    api_key: str,
    model: str,
    transcript: str,
    post: Callable[..., Any] | None,
) -> str:
    facts = {
        "name": session.known_caller_name or session.caller_name,
        "company": session.company or session.known_caller_company,
        "event": session.event_or_interest_type,
        "event_date": session.event_date,
        "guest_count": session.guest_count,
        "time": session.time_window,
        "saved_summary": session.summary,
        "saved_reason": session.reason,
    }
    user = (
        "Facts already saved:\n"
        + json.dumps({key: value for key, value in facts.items() if value}, ensure_ascii=True)
        + "\n\nTranscript:\n"
        + transcript[:8000]
    )
    payload = {
        "model": model or "grok-4-1-fast-non-reasoning",
        "temperature": 0,
        "messages": [
            {"role": "system", "content": _SYSTEM},
            {"role": "user", "content": user},
        ],
    }
    sender = post or _post_json
    response = sender(api_key, payload)
    body = response if isinstance(response, dict) else _json(response)
    choices = body.get("choices") if isinstance(body, dict) else None
    if not isinstance(choices, list) or not choices:
        return ""
    message = choices[0].get("message") if isinstance(choices[0], dict) else None
    if not isinstance(message, dict):
        return ""
    return str(message.get("content") or "")


def _post_json(api_key: str, payload: dict[str, Any]) -> Any:
    import requests

    response = requests.post(
        "https://api.x.ai/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
        json=payload,
        timeout=8,
    )
    response.raise_for_status()
    return response


def _json(response: Any) -> dict[str, Any]:
    try:
        payload = response.json()
    except Exception:
        return {}
    return payload if isinstance(payload, dict) else {}


def _clean_model_text(text: str) -> str:
    cleaned = " ".join((text or "").split())
    for prefix in ("Missed call:", "Summary:", "Reason:", "Notes:"):
        if cleaned.lower().startswith(prefix.lower()):
            cleaned = cleaned[len(prefix) :].strip()
    cleaned = cleaned.strip(" \"'")
    if not cleaned:
        return ""
    if cleaned.casefold().rstrip(".") == _UNCLEAR:
        return _UNCLEAR
    return cleaned[:500]
