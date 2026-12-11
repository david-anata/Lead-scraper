"""Decide whether a live call may be forwarded.

The model can ask. This module decides. Solicitors, robocalls, and vendor
pitches are never forwarded, even when the model marks them urgent or qualified.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from voice.known_callers import looks_like_tenant_urgent


SOLICITATION_PHRASES = (
    "seo",
    "search engine",
    "rank on google",
    "ranking on google",
    "backlink",
    "marketing agency",
    "marketing services",
    "lead generation",
    "merchant services",
    "credit card processing",
    "business loan",
    "merchant cash advance",
    "cash advance",
    "working capital",
    "capital offer",
    "funding offer",
    "business funding",
    "business capital",
    "loan offer",
    "unsecured loan",
    "unsecured funding",
    "revenue based financing",
    "revenue-based financing",
    "we can fund",
    "fund your business",
    "we help businesses",
    "google listing",
    "google business profile",
    "review management",
    "web design",
    "website redesign",
    "social media management",
    "solar panel",
    "press 1",
    "warranty extension",
    "llc formation",
    "payroll services",
    "increase your revenue",
    "increase your sales",
    "robocall",
    "robo call",
    "final expense",
    "insurance quote",
    # Employment verification is spam (David, November 20, 2026: "Truework is
    # now spam - ignore them all"). Never ring or text David for it.
    "truework",
    "employment verification",
    "verification of employment",
    "verify employment",
    "verifying employment",
    "employment verif",
    # Bulk promo texts (e.g. Station Pizza, November 20, 2026).
    "reply stop to opt out",
    "reply stop to opt-out",
    "join our text club",
    "reply stop to unsubscribe",
    "text stop to opt out",
    "promo code",
    "usecode",
)

# Words an Amazon or ecommerce brand also uses when it asks anata Inc. for
# help. They only count as a pitch when the call is not an agency lead.
AGENCY_SHARED_PHRASES = frozenset(
    {
        "marketing agency",
        "marketing services",
        "lead generation",
        "increase your revenue",
        "increase your sales",
        "social media management",
    }
)
AGENCY_LINES = frozenset({"agency", "fulfillment", "software"})

# A caller who asks for a person is not a pitch. Spam is still checked first.
PERSON_PHRASES = (
    "david",
    "the owner",
    "your owner",
    "a person",
    "real person",
    "live person",
    "talk to someone",
    "speak to someone",
    "speak with someone",
    "transfer me",
    "transfer us",
    "connect me",
)

# Questions this line should hand to a person instead of improvising.
HANDOFF_PHRASES = (
    "contract",
    "rental agreement",
    "the agreement",
    "pricing exception",
    "price exception",
    "discount",
    "better rate",
    "better price",
    "legal question",
)

EMERGENCY_PHRASES = (
    "fire",
    "flood",
    "flooding",
    "gas leak",
    "smell gas",
    "break-in",
    "break in",
    "broken into",
    "burglar",
    "intruder",
    "alarm",
    "locked out",
    "lockout",
    "can't get in",
    "cannot get in",
    "no access",
    "medical",
    "ambulance",
    "no power",
    "power out",
    "water leak",
    "leaking",
    "sprinkler",
    "smoke",
    "elevator stuck",
    "stuck in the elevator",
    "emergency",
    "security issue",
    "security emergency",
    "need security",
    "broken pipe",
    "ceiling leak",
)

CATEGORIES = frozenset({"lead", "tenant", "vendor", "urgent", "spam", "other"})


@dataclass(frozen=True)
class ScreenInput:
    category: str
    reason: str = ""
    notes: str = ""
    wants_live_person: bool = False
    is_building_emergency: bool = False
    is_current_tenant: bool = False
    is_known_customer: bool = False
    qualified_opportunity: bool = False
    caller_number: str = ""
    caller_name: str = ""
    company: str = ""
    event_date: str = ""
    guest_count: str = ""
    event_or_interest_type: str = ""
    known_numbers: frozenset[str] = frozenset()
    forward_configured: bool = True
    business_line: str = ""
    caller_asked_for_person: bool = False
    ring_policy: str = ""
    known_category: str = ""


DAVID_HOLD_LINE = "Sure, let me see if I can grab him, one moment."
DAVID_CALLBACK_LINE = (
    "Sorry, David couldn't pick up just now. I've left him a message. "
    "Can I grab your name and best number so he can call you back?"
)


@dataclass(frozen=True)
class ScreenDecision:
    allow_transfer: bool
    category: str
    action: str
    speak: str
    asked_for_david: bool = False

    def as_tool_result(self) -> dict[str, object]:
        return {
            "transfer": "approved" if self.allow_transfer else "declined",
            "category": self.category,
            "action": self.action,
            "instruction": self.speak,
        }


def _blob(*parts: str) -> str:
    return " ".join(part.strip().casefold() for part in parts if part and part.strip())


def is_agency_lead(category: str, business_line: str) -> bool:
    return (category or "").strip().casefold() == "lead" and (
        (business_line or "").strip().casefold() in AGENCY_LINES
    )


def looks_like_solicitation(text: str, *, agency_lead: bool = False) -> bool:
    haystack = f" {text.casefold()} "
    if _MCA.search(haystack):
        return True
    phrases = (
        (phrase for phrase in SOLICITATION_PHRASES if phrase not in AGENCY_SHARED_PHRASES)
        if agency_lead
        else SOLICITATION_PHRASES
    )
    return any(phrase in haystack for phrase in phrases)


def looks_like_person_request(text: str) -> bool:
    haystack = f" {text.casefold()} "
    return any(phrase in haystack for phrase in PERSON_PHRASES)


def looks_like_handoff(text: str) -> bool:
    haystack = f" {text.casefold()} "
    return any(phrase in haystack for phrase in HANDOFF_PHRASES)


def looks_like_emergency(text: str) -> bool:
    haystack = f" {text.casefold()} "
    return any(phrase in haystack for phrase in EMERGENCY_PHRASES)


# Carriers and tenant drop-offs are handled on this line. A driver who is
# stuck is a message, not a ring. Safety words still ring even if a package
# is also mentioned.
DROPOFF_PHRASES = (
    "ups",
    "fedex",
    "fed ex",
    "usps",
    "dhl",
    "amazon driver",
    "package",
    "packages",
    "drop off",
    "drop-off",
    "dropping off",
    "delivery driver",
    "delivery",
    "deliveries",
    "courier",
    "freight",
    "pallet",
    "ltl",
    "everly",
    "mail room",
)

_DROPOFF_SAFETY = (
    "fire",
    "flood",
    "flooding",
    "gas leak",
    "smell gas",
    "alarm",
    "no heat",
    "no ac",
    "no a/c",
    "no air",
    "ambulance",
    "smoke",
    "break-in",
    "break in",
    "broken into",
    "intruder",
    "medical",
)

LANDLORD_PHRASES = (
    "fondell",
    "boulder ranch",
    "mckay law",
    "mckay legal",
    "this is mckay",
    "i'm mckay",
    "i am mckay",
    "from mckay",
)

_MCA = re.compile(r"\bmca\b", re.IGNORECASE)


def looks_like_routine_dropoff(text: str) -> bool:
    """UPS, FedEx, a tenant drop-off, and the rest. Not a live transfer."""

    folded = (text or "").casefold()
    if "package deal" in folded or "wedding package" in folded:
        return False
    haystack = f" {folded} "
    if not any(phrase in haystack for phrase in DROPOFF_PHRASES):
        return False
    return not any(phrase in haystack for phrase in _DROPOFF_SAFETY)


def looks_like_landlord_legal(text: str) -> bool:
    haystack = f" {(text or '').casefold()} "
    return any(phrase in haystack for phrase in LANDLORD_PHRASES)


def has_sales_substance(screen: ScreenInput) -> bool:
    """A qualified live transfer needs a name and one concrete interest."""

    if not screen.caller_name.strip():
        return False
    return any(
        value.strip()
        for value in (
            screen.event_date,
            screen.guest_count,
            screen.event_or_interest_type,
            screen.company,
        )
    )


def normalize_category(category: str) -> str:
    cleaned = (category or "").strip().casefold()
    if cleaned in CATEGORIES:
        return cleaned
    return "other"


def decide(screen: ScreenInput) -> ScreenDecision:
    """Return the only transfer decision the bridge is allowed to act on."""

    text = _blob(screen.reason, screen.notes, screen.event_or_interest_type)
    category = normalize_category(screen.category)
    agency_lead = is_agency_lead(category, screen.business_line)
    policy = (screen.ring_policy or "").strip().casefold()
    if policy == "always":
        logged = category if category in {"lead", "tenant", "other", "urgent"} else "other"
        return _approved(logged, asked_for_david=True)
    if looks_like_solicitation(text, agency_lead=agency_lead) or category == "spam":
        return ScreenDecision(
            allow_transfer=False,
            category="spam",
            action="message",
            speak=(
                "Do not transfer. This is a solicitation or an unwanted sales call. "
                "Politely decline, offer to take a short message, and do not collect "
                "a sales pitch. Then call finish_call."
            ),
        )
    if policy == "never":
        return ScreenDecision(
            allow_transfer=False,
            category=category if category in {"lead", "tenant", "vendor", "other"} else "other",
            action="message",
            speak=(
                "Do not transfer. Take a message for David to handle, then call finish_call. "
                "Do not ring."
            ),
        )
    if policy == "urgent_only":
        if looks_like_tenant_urgent(text):
            logged = "tenant" if screen.known_category == "tenant" else "urgent"
            return _approved(logged, asked_for_david=True)
        return ScreenDecision(
            allow_transfer=False,
            category="tenant" if screen.known_category == "tenant" else category,
            action="needs_callback",
            speak=(
                "Do not transfer. This is not an urgent building issue. "
                "Take the details and call finish_call with callback_needed true. "
                "The call is logged as needs_callback."
            ),
        )
    if category == "vendor":
        return ScreenDecision(
            allow_transfer=False,
            category="vendor",
            action="message",
            speak=(
                "Do not transfer. Take a short message and say the team will review it. "
                "Then call finish_call."
            ),
        )

    emergency = screen.is_building_emergency or category == "urgent" or looks_like_emergency(text)
    dropoff = looks_like_routine_dropoff(text)
    # A stuck driver is not a lockout. Safety words (fire, flood, alarm) still ring.
    if dropoff:
        return ScreenDecision(
            allow_transfer=False,
            category="tenant" if screen.is_current_tenant or category == "tenant" else "other",
            action="message",
            speak=(
                "Do not transfer. This is a carrier, package, or drop-off. "
                "Tenant mail and packages go to the mail room. Loading is the side door. "
                "There are no loading docks and no elevators. Amazon delivery drivers go to the warehouse. "
                "Never give a door code. Never say the front desk has someone there. "
                "If they need something specific or they are stuck, take their name, carrier or company, "
                "recipient or tenant, and callback number, read the number back, and call finish_call."
            ),
        )
    if emergency and (screen.is_building_emergency or looks_like_emergency(text) or category == "urgent"):
        # A bare "urgent" category still has to look like a building, security,
        # access, or safety problem, or be explicitly flagged by the model as one.
        real_emergency = screen.is_building_emergency or looks_like_emergency(text)
        tenant_urgent = screen.is_current_tenant and real_emergency
        if real_emergency or tenant_urgent:
            return _approved("urgent" if not screen.is_current_tenant else "tenant")

    if looks_like_landlord_legal(text) or screen.known_category == "landlord_legal":
        return _approved("other", asked_for_david=True)

    if (
        category == "lead"
        and screen.wants_live_person
        and screen.qualified_opportunity
        and has_sales_substance(screen)
    ):
        return _approved("lead", asked_for_david=bool(screen.caller_asked_for_person))

    number = _normalize_known(screen.caller_number)
    known = screen.is_known_customer or (bool(number) and number in screen.known_numbers)
    if known and screen.wants_live_person:
        logged = "tenant" if screen.is_current_tenant else "other"
        return _approved(logged)

    # Asking for a person is not enough. Answer and take a name and number.
    if screen.caller_asked_for_person or looks_like_person_request(text) or looks_like_handoff(text):
        logged = category if category in {"lead", "tenant", "other", "urgent"} else "other"
        return ScreenDecision(
            allow_transfer=False,
            category=logged,
            action="message",
            speak=(
                "Do not transfer. Answer what you can from the knowledge, then take their name "
                "and a callback number, read the number back, and call finish_call. "
                "Ring David only for a true emergency, a VIP or family member, a landlord or "
                "legal caller, or a hot lead who needs him right now."
            ),
        )

    if category == "tenant" and screen.is_current_tenant and looks_like_emergency(text):
        return _approved("tenant")

    return ScreenDecision(
        allow_transfer=False,
        category=category,
        action="message",
        speak=(
            "Do not transfer. Answer what you can, then take a message with their name, number, "
            "and what they need. Say the team will follow up. Then call finish_call."
        ),
    )


def apply_forward_availability(decision: ScreenDecision, forward_configured: bool) -> ScreenDecision:
    if decision.allow_transfer and not forward_configured:
        return ScreenDecision(
            allow_transfer=False,
            category=decision.category,
            action="message",
            speak=(
                "Do not transfer. No on-call number is configured. Take a message and "
                "tell them the team will follow up. Then call finish_call."
            ),
            asked_for_david=decision.asked_for_david,
        )
    return decision


def _approved(category: str, *, asked_for_david: bool = False) -> ScreenDecision:
    if asked_for_david:
        speak = (
            "Transfer approved. Say exactly: "
            + DAVID_HOLD_LINE
            + " Then stop talking. Do not say he is unavailable, busy, or out."
        )
    else:
        speak = (
            "Transfer approved. Say one short sentence that you are connecting them "
            "now, then stop talking. Do not ask another question."
        )
    return ScreenDecision(
        allow_transfer=True,
        category=category,
        action="transfer",
        speak=speak,
        asked_for_david=asked_for_david,
    )


def _normalize_known(value: str) -> str:
    from voice.lines import normalize_phone

    return normalize_phone(value)


def callback_needed(decision: ScreenDecision, explicit: bool | None = None) -> bool:
    if explicit is not None:
        return explicit
    return not decision.allow_transfer and decision.category != "spam"


_WS_RE = re.compile(r"\s+")


def one_line(value: str, limit: int = 180) -> str:
    text = _WS_RE.sub(" ", (value or "").strip())
    if len(text) <= limit:
        return text
    return text[: limit - 1].rstrip() + "…"
