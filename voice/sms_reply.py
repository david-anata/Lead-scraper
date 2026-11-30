"""Published-fact snippets for a text that asks a narrow question.

The live inbound conversation is `voice.sms_conversation`. These snippets stay
here so a price or hours answer can be checked on its own. They never confirm
a date, invent a price, or say a booking is reserved.
"""

from __future__ import annotations

from voice.knowledge import ADDRESS, PUBLISHED_EMAIL, SATURDAY_PAST_MIDNIGHT_LINE
from voice.screening import looks_like_solicitation


RATES = (
    "Weekend and party Arena rental, plus 7.45% Utah tax: half day up to 6 hours $1,500; "
    "full day over 6 hours $2,000; full day plus a half day $3,000 for multi-day uses such as markets; "
    "two full days $3,500. Weekday business events are priced by the team. "
    "A Saturday Arena event that runs past midnight is within hours. "
    f"{SATURDAY_PAST_MIDNIGHT_LINE} "
    "50% reserves the date after the agreement is signed "
    "and the payment clears. 50% is due before the event. No security deposit. "
    "You set up and reset the room inside the booked time. "
    "There is no free teardown after Saturday midnight or Sunday 10:00 p.m. "
    "This text does not reserve a date."
)

LATE_SATURDAY = (
    "A Saturday Arena event can run past midnight. That is within hours, not outside hours. "
    f"{SATURDAY_PAST_MIDNIGHT_LINE} "
    "This text does not reserve a date."
)

HOURS = (
    "Front desk and visitors: 9:00 a.m. to 4:00 p.m. "
    "Weekdays are for business events. "
    "Large events and parties are weekends only. "
    "Saturday events may run 8:00 a.m. to midnight, and a Saturday Arena event can run past midnight. "
    "That is within hours, not outside hours. "
    f"{SATURDAY_PAST_MIDNIGHT_LINE} "
    "Sunday events may run 8:00 a.m. to 10:00 p.m. "
    "The building is closed on New Year's Eve. "
    "You set up and clean up inside the booked time. "
    "There are no complimentary hours and no free teardown after close."
)

SECURITY = (
    "Security is never required. For a large party or a late night we really recommend it, "
    "because it helps us approve the event. It's the provider's rate plus a 20% coordination fee. "
    "Reply yes, no, or undecided. This text does not reserve a date."
)

PLACE = (
    f"Anata Building, {ADDRESS}. Shared on-site parking. "
    f"Tours are scheduled; email {PUBLISHED_EMAIL} with a time that works and the team will confirm."
)

DATE = (
    "I can't confirm a date by text. Send the date, event type, and guest count "
    "and the team will confirm. A text does not reserve the Arena."
)

DEFAULT = (
    f"Thanks for texting Anata Building. Tell us your name and what you need. "
    f"We are at {ADDRESS}. Email {PUBLISHED_EMAIL}. "
    "Event rates are the published Arena rates only, and nothing is reserved by text."
)


def mentions_past_midnight(body: str) -> bool:
    """True when a text is about an event continuing past midnight."""

    folded = " ".join((body or "").casefold().replace("-", " ").split())
    return any(
        phrase in folded
        for phrase in ("past midnight", "after midnight", "beyond midnight", "through midnight")
    )


def classify_sms(body: str) -> str:
    if looks_like_solicitation(body):
        return "spam"
    return "other"


def reply_to_sms(body: str) -> str:
    text = (body or "").casefold()
    if looks_like_solicitation(text):
        return (
            "Thanks. Anata isn't looking for that. "
            f"For the building, email {PUBLISHED_EMAIL}."
        )
    if ("security" in text and "deposit" not in text) or any(
        word in text for word in ("guard", "bouncer")
    ):
        return SECURITY
    if mentions_past_midnight(text) and any(
        word in text for word in ("price", "cost", "rate", "how much", "pricing", "quote", "charge")
    ):
        return LATE_SATURDAY
    if any(word in text for word in ("price", "cost", "rate", "how much", "pricing")):
        return RATES
    if mentions_past_midnight(text):
        return LATE_SATURDAY
    if any(word in text for word in ("hour", "open", "close", "what time")):
        return HOURS
    if any(word in text for word in ("address", "where", "parking", "located")):
        return PLACE
    if any(word in text for word in ("available", "availability", "book", "date")):
        return DATE
    return DEFAULT
