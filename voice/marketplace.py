"""Facebook Marketplace buyers who are calling about an item for sale.

They often dial the (385) 336-3455 tracking line about a generator or a power
bank. When David does not pick up, the receptionist says he will text them,
takes a name and the number to text, and does not send them to the front desk.
"""

from __future__ import annotations

from voice.lines import normalize_phone
from voice.session import CallSession


MARKETPLACE_NUMBER = "+13853363455"
MARKETPLACE_TEXTBACK_LINE = (
    "David will text you back. What's your name, and what's the best number for him to text?"
)

_BUYER_PHRASES = (
    "facebook marketplace",
    "fb marketplace",
    "marketplace listing",
    "power bank",
    "power banks",
    "powerbank",
    "powerbanks",
    "generator",
    "generators",
    "solar generator",
    "portable power",
)
_BUY_ON_TRACKING_LINE = (
    "buy",
    "buying",
    "for sale",
    "still available",
    "pick up",
    "pickup",
    "come get",
)
_AGENCY_PHRASES = (
    "amazon ads",
    "seller central",
    "tiktok shop",
    "fulfillment",
    "fba",
    "ppc",
)


def _blob(session: CallSession) -> str:
    return " ".join(
        (
            session.transcript(),
            session.reason,
            session.notes,
            session.summary,
            session.event_or_interest_type,
        )
    ).casefold()


def is_marketplace_buyer(session: CallSession) -> bool:
    """True for an item buyer, not for a brand talking about Amazon marketplaces."""

    blob = _blob(session)
    if any(phrase in blob for phrase in _AGENCY_PHRASES) and not any(
        phrase in blob for phrase in ("generator", "power bank", "powerbank", "facebook")
    ):
        return False
    if any(phrase in blob for phrase in _BUYER_PHRASES):
        return True
    if normalize_phone(session.dialed_number) == MARKETPLACE_NUMBER and any(
        phrase in blob for phrase in _BUY_ON_TRACKING_LINE
    ):
        return True
    return False
