"""Twilio REST calls: live-call update and the after-call text.

SMS to the notify number is attempted for every non-spam call. Delivery can
still fail until the Twilio number has A2P 10DLC registration. The failure is
logged as a status code and the call record keeps `sms_notified` false.
"""

from __future__ import annotations

import logging
import re
from typing import Any, Protocol

from voice.lines import normalize_phone
from voice.session import CallSession
from voice.settings import Settings

logger = logging.getLogger(__name__)


class HttpClient(Protocol):
    def post(self, url: str, *, data: dict[str, str], auth: tuple[str, str], timeout: int) -> Any: ...


class TwilioRest:
    def __init__(self, settings: Settings, http: HttpClient | None = None) -> None:
        self.settings = settings
        self.http = http
        self._requests: Any = None

    @property
    def configured(self) -> bool:
        return bool(self.settings.twilio_account_sid and self.settings.twilio_auth_token)

    def update_call(self, call_sid: str, twiml: str) -> bool:
        if not self.configured or not call_sid:
            return False
        url = (
            "https://api.twilio.com/2010-04-01/Accounts/"
            f"{self.settings.twilio_account_sid}/Calls/{call_sid}.json"
        )
        response = self._post(url, {"Twiml": twiml})
        return response is not None and int(getattr(response, "status_code", 0)) < 300

    def send_sms(
        self,
        *,
        from_number: str,
        to_number: str,
        body: str,
        status_callback: str = "",
        pin_from: bool = False,
    ) -> str:
        """Return the MessageSid when Twilio accepts the message.

        A 2xx only means the message was queued. It is not delivery.
        The status callback is what may later set `sms_notified`.
        """

        if not self.configured or not to_number or not body.strip():
            return ""
        url = (
            "https://api.twilio.com/2010-04-01/Accounts/"
            f"{self.settings.twilio_account_sid}/Messages.json"
        )
        data: dict[str, str] = {"To": to_number, "Body": body[:1400]}
        if status_callback:
            data["StatusCallback"] = status_callback
            data["StatusCallbackMethod"] = "POST"
        service = self.settings.twilio_messaging_service_sid
        if pin_from and from_number and service:
            # Keep the reply on the number they texted, and on the A2P service
            # that is allowed to send. Omitting From lets the service pick.
            data["MessagingServiceSid"] = service
            data["From"] = from_number
        elif service and not pin_from:
            data["MessagingServiceSid"] = service
        elif from_number:
            data["From"] = from_number
        else:
            return ""
        response = self._post(url, data)
        if response is None or int(getattr(response, "status_code", 0)) >= 300:
            return ""
        payload = _json_dict(response)
        return str(payload.get("sid") or payload.get("Sid") or "accepted")

    def create_call(
        self,
        *,
        to_number: str,
        from_number: str,
        url: str,
        status_callback: str,
        amd_status_callback: str,
        timeout: int,
    ) -> str:
        """Dial the on-call phone. The caller is already waiting in a conference."""

        if not self.configured or not to_number or not from_number or not url:
            return ""
        endpoint = (
            "https://api.twilio.com/2010-04-01/Accounts/"
            f"{self.settings.twilio_account_sid}/Calls.json"
        )
        response = self._post(
            endpoint,
            {
                "To": to_number,
                "From": from_number,
                "Url": url,
                "Method": "POST",
                "Timeout": str(timeout),
                "StatusCallback": status_callback,
                "StatusCallbackMethod": "POST",
                "MachineDetection": "Enable",
                "AsyncAmd": "true",
                "AsyncAmdStatusCallback": amd_status_callback,
                "AsyncAmdStatusCallbackMethod": "POST",
            },
        )
        if response is None or int(getattr(response, "status_code", 0)) >= 300:
            return ""
        payload = _json_dict(response)
        return str(payload.get("sid") or payload.get("Sid") or "")

    def complete_call(self, call_sid: str) -> bool:
        """Hang up one leg. Used when voicemail answers or the caller gives up."""

        if not self.configured or not call_sid:
            return False
        url = (
            "https://api.twilio.com/2010-04-01/Accounts/"
            f"{self.settings.twilio_account_sid}/Calls/{call_sid}.json"
        )
        response = self._post(url, {"Status": "completed"})
        return response is not None and int(getattr(response, "status_code", 0)) < 300

    def _post(self, url: str, data: dict[str, str]) -> Any:
        client = self.http or self._client()
        try:
            response = client.post(
                url,
                data=data,
                auth=(self.settings.twilio_account_sid, self.settings.twilio_auth_token),
                timeout=15,
            )
        except Exception:
            logger.exception("Twilio request failed")
            return None
        status = int(getattr(response, "status_code", 0))
        if status >= 300:
            code = str(_json_dict(response).get("code") or "")
            logger.warning("Twilio returned status %s error %s", status, code)
        return response

    def _client(self) -> Any:
        if self._requests is None:
            import requests

            self._requests = requests
        return self._requests


def _json_dict(response: Any) -> dict[str, Any]:
    try:
        payload = response.json()
    except Exception:
        return {}
    return payload if isinstance(payload, dict) else {}


def should_text_about_call(category: str) -> bool:
    return category != "spam"


def should_send_call_summary(session: CallSession) -> bool:
    """False when David already took the call, and for spam.

    A "Handled." text after he pressed 1 only repeats a call he just finished.
    """

    if not should_text_about_call(session.category):
        return False
    if session.transfer_accepted and session.action in {"transferred", "transfer"}:
        return False
    outcome = (session.transfer_outcome or "").strip().casefold()
    if session.transfer_accepted and outcome in {"answered", "accepted"}:
        return False
    return True


# One GSM segment. Inbound forwards stay in one segment.
SMS_SEGMENT = 160
# Missed-call texts stay one message, with room for the reason, company, and event.
ALERT_LIMIT = 320
_UNCLEAR_REASON = "didn't say why, hung up"
_PLACEHOLDER_REASON = re.compile(r"^known [a-z0-9_ ]+ caller$")
_LABEL_PREFIX = re.compile(r"^(message|notes|reason|summary)\s*:\s*", re.IGNORECASE)
_FILLER = frozenset(
    {
        "uh",
        "um",
        "er",
        "hm",
        "hmm",
        "hello",
        "hi",
        "hey",
        "yeah",
        "yep",
        "yes",
        "no",
        "ok",
        "okay",
        "thanks",
        "thank you",
        "bye",
        "goodbye",
    }
)


def _us_digits(value: str) -> str:
    digits = "".join(character for character in (value or "") if character.isdigit())
    if len(digits) == 11 and digits.startswith("1"):
        return digits[1:]
    if len(digits) == 10:
        return digits
    return ""


def format_phone(value: str) -> str:
    """Format a US number as 801-319-3675. Other numbers stay readable."""

    digits = _us_digits(value)
    if digits:
        return f"{digits[:3]}-{digits[3:6]}-{digits[6:]}"
    cleaned = " ".join((value or "").split())
    return cleaned or "unknown number"


def alert_phone(value: str) -> str:
    """Format a US number the way David's missed-call text shows it."""

    digits = _us_digits(value)
    if digits:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"
    return format_phone(value)


def _who(name: str, number: str, *, phone_format: Any = format_phone) -> str:
    display = phone_format(number)
    cleaned = " ".join((name or "").split())
    if not cleaned:
        return display
    if display.startswith("("):
        return f"{cleaned} {display}"
    return f"{cleaned} ({display})"


def _sentences(text: str) -> list[str]:
    parts = re.split(r"[\n;]+|(?<=[.!?])\s+", text or "")
    found: list[str] = []
    for part in parts:
        cleaned = _LABEL_PREFIX.sub("", " ".join(part.split())).strip(" .")
        if cleaned:
            found.append(cleaned)
    return found


def _noise(sentence: str, name: str) -> bool:
    low = sentence.casefold().strip(" .")
    if not low or _PLACEHOLDER_REASON.match(low):
        return True
    if low in {"vip caller", "vip", "callback", "personal message"} or low.startswith("vip caller"):
        return True
    if "callback number" in low:
        return True
    if name and low in {name.casefold(), f"vip caller, {name.casefold()}"}:
        return True
    digits = "".join(character for character in sentence if character.isdigit())
    if digits and len(digits) >= 10 and len(sentence) <= len(digits) + 4:
        return True
    return False


def plain_reason(session: CallSession) -> str:
    """One spoken reason, without labels, ids, or the caller's name repeated."""

    detail = alert_reason(session)
    if detail == _UNCLEAR_REASON:
        return "No details were captured"
    return detail


def _filler(sentence: str) -> bool:
    words = [word.strip(" .,!?;:'\"") for word in sentence.casefold().split()]
    words = [word for word in words if word]
    if not words:
        return True
    return all(word in _FILLER for word in words)


def alert_reason(session: CallSession, detail: str | None = None) -> str:
    """Concrete call detail for David's text. Filler becomes an honest gap."""

    name = session.known_caller_name or session.caller_name
    provided = " ".join((detail or "").split()).strip()
    if provided:
        if provided.casefold().rstrip(".") == _UNCLEAR_REASON:
            return _UNCLEAR_REASON
        if not _filler(provided) and not _noise(provided, name):
            return provided[:1].upper() + provided[1:]
    sentences: list[str] = []
    sources = (session.summary, session.notes, session.reason)
    for raw in sources:
        for sentence in _sentences(raw):
            if _noise(sentence, name) or _filler(sentence):
                continue
            if any(
                sentence.casefold() in item.casefold() or item.casefold() in sentence.casefold()
                for item in sentences
            ):
                continue
            sentences.append(sentence[:1].upper() + sentence[1:])
    extras: list[str] = []
    company = " ".join((session.company or session.known_caller_company or "").split())
    joined = " ".join(sentences).casefold()
    if company and company.casefold() not in joined:
        extras.append(company)
    event = " ".join((session.event_or_interest_type or "").split())
    if event and event.casefold() not in joined and event.casefold() not in {"event", "other"}:
        extras.append(event)
    if session.event_date and session.event_date not in joined:
        extras.append(session.event_date)
    if session.guest_count and session.guest_count not in joined:
        extras.append(f"{session.guest_count} guests")
    if session.time_window and session.time_window.casefold() not in joined:
        extras.append(session.time_window)
    if not sentences and not extras:
        if session.ai_fallback:
            return "The assistant was down"
        return _UNCLEAR_REASON
    text = ". ".join(sentences)
    if extras:
        tail = ", ".join(extras)
        text = f"{text}. {tail}" if text else tail
    return text


def line_phrase(session: CallSession) -> str:
    """Spoken line name. Internal ids and tracking codes stay out of the text."""

    from voice.marketplace import MARKETPLACE_NUMBER, is_marketplace_buyer

    if is_marketplace_buyer(session):
        return "marketplace line"
    number = normalize_phone(session.dialed_number)
    line_id = (session.line.id or "").strip()
    if number == "+13853363562" or line_id in {"main", "anata", "test"} or line_id.startswith("track_inc"):
        return "main line"
    if (
        number == MARKETPLACE_NUMBER
        or line_id in {"front_desk", "anata_services"}
        or line_id.startswith("track_")
    ):
        return "building line"
    label = " ".join((session.line.label or "").replace("·", " ").split()).casefold()
    if "front desk" in label or "building" in label:
        return "building line"
    if label in {"anata", "anata inc"}:
        return "main line"
    return "phone line"


def _needs_callback(session: CallSession) -> bool:
    if session.transfer_accepted or session.action == "transferred" or session.transfer_outcome == "answered":
        return bool(session.callback_needed)
    return session.callback_needed or session.action in {"needs_callback", "message", "transfer_no_answer_message"}


def _fit(who_part: str, reason: str, tail: str, limit: int = SMS_SEGMENT) -> str:
    reason = reason.rstrip(".")
    text = f"{who_part}{reason}. {tail}"
    if len(text) <= limit:
        return text
    overhead = len(who_part) + len(tail) + 2
    room = limit - overhead
    if room < 12:
        clipped = text[: limit - 1].rstrip()
        return clipped + "…"
    short = reason[:room].rstrip(" ,;:-")
    if " " in short:
        short = short.rsplit(" ", 1)[0]
    fitted = f"{who_part}{short}. {tail}"
    if len(fitted) <= limit:
        return fitted
    return fitted[: limit - 1].rstrip() + "…"


def ai_down_callback_text(session: CallSession, detail: str | None = None) -> str:
    """One plain sentence when the assistant is down and David did not pick up."""

    return call_summary_text(session, detail=detail)


_CALLED_ABOUT = re.compile(r"^(?P<head>.*?)\bcalled about\s+(?P<tail>.+)$", re.IGNORECASE)
_POSSESSIVE = re.compile(r"^(?P<co>.+?)['’]s\b")
_GLUED_ARTICLE = re.compile(r"\ba(?=[A-Z]{2})")


def _lower_sentence(text: str) -> str:
    """Lowercase a sentence start. Leave RQ, UPS, and other acronyms alone."""

    cleaned = text.strip()
    if len(cleaned) > 1 and cleaned[0].isupper() and cleaned[1].isupper():
        return cleaned
    if cleaned[:1].isupper():
        return cleaned[0].lower() + cleaned[1:]
    return cleaned


def _company_tail(head: str, tail: str, name: str, company: str) -> str:
    candidates: list[str] = []
    if company.strip():
        candidates.append(company.strip())
    possessive = _POSSESSIVE.match(head.strip())
    if possessive:
        candidates.append(possessive.group("co").strip())
    tail_fold = tail.casefold()
    name_fold = name.casefold()
    for candidate in candidates:
        folded = candidate.casefold()
        if not folded or folded in tail_fold or folded == name_fold:
            continue
        return f" for {candidate}"
    return ""


def flatten_called_about(reason: str, name: str = "", company: str = "") -> str:
    """Drop a second 'called about' and a glued 'a' in front of an acronym.

    A summary like "aRQ Construction's Paulette called about a pallet" was
    wrapped again as "called about aRQ Construction's Paulette called about".
    """

    text = _GLUED_ARTICLE.sub("", " ".join((reason or "").split())).strip().rstrip(".")
    text = " ".join(text.split())
    if name.strip():
        text = re.sub(rf"^{re.escape(name.strip())}(?:['’]s)?\s+", "", text, count=1, flags=re.IGNORECASE)
    match = _CALLED_ABOUT.match(text)
    if not match:
        return text
    tail = match.group("tail").strip().rstrip(".")
    head = match.group("head").strip()
    if not tail:
        return text
    if not head:
        return tail
    extra = _company_tail(head, tail, name, company)
    return f"{tail}{extra}".strip()


def call_summary_text(session: CallSession, detail: str | None = None) -> str:
    """One short line for David. No labels, source codes, or internal ids.

    `detail` is an LLM summary of the whole call when one was produced.
    """

    name = session.known_caller_name or session.caller_name
    company = session.company or session.known_caller_company
    number = session.phone or session.caller_number
    who = _who(name, number, phone_format=alert_phone)
    reason = flatten_called_about(alert_reason(session, detail), name, company)
    line = line_phrase(session)
    if _needs_callback(session):
        return _fit(f"Missed call: {who} on the {line}. ", reason, "Call back.", ALERT_LIMIT)
    handled = _lower_sentence(reason)
    return _fit(f"{who} on the {line} called about ", handled, "Handled.", ALERT_LIMIT)


def sms_attention_text(session: CallSession) -> str:
    """One plain sentence for David about a text. Who, their number, and why."""

    name = session.known_caller_name or session.caller_name
    number = session.caller_number or session.phone
    reason = plain_reason(session).rstrip(".")
    text = f"Text from {_who(name, number)}: {reason}."
    if len(text) <= SMS_SEGMENT:
        return text
    return text[: SMS_SEGMENT - 1].rstrip() + "…"


def sms_forward_text(
    *,
    from_number: str,
    to_number: str,
    body: str,
    reply_sent: bool,
    category: str,
    source: str = "",
) -> str:
    """One plain sentence for an inbound text. The source code is not included."""

    del to_number, reply_sent, source
    number = format_phone(from_number)
    if category == "spam":
        return f"Sales text from {number}."
    message = " ".join((body or "").split()) or "Empty text"
    text = f"Text from {number}: {message}"
    if len(text) <= SMS_SEGMENT:
        return text
    return text[: SMS_SEGMENT - 1].rstrip() + "…"
