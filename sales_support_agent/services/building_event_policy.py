"""Arena event policy approved December 4, 2026 at 8:35 PM Mountain Time.

David Narayan approved this card. The voice receptionist knowledge in
``voice/data/anata_building.md`` matches it. Pricing, hours, deposits, and
the words a quote or auto-reply uses should come from here.

An event night or a half day, up to 6 hours, is $1,500. A full day is $2,000.
Two full days are $3,500. Each full day after those two is $2,000, and each
extra half day or event night is $1,500. There is no security deposit. Custom
deals may vary. A late Saturday event that runs past midnight is priced hourly
and quoted by staff. No hourly dollar amount is published. Weekday business
events are not auto-quoted. Large parties are weekends only, inside the
posted hours, except New Year's Eve.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo


MOUNTAIN = ZoneInfo("America/Denver")

#: Published venue rental. Amounts are cents. An event night and a half day
#: are the same rate.
HALF_DAY_CENTS = 150_000
EVENT_NIGHT_CENTS = 150_000
FULL_DAY_CENTS = 200_000
#: The first two full days are one stay. Later full days are not discounted.
TWO_FULL_DAYS_CENTS = 350_000

PUBLISHED_CARD_CENTS = {
    "half": HALF_DAY_CENTS,
    "event_night": EVENT_NIGHT_CENTS,
    "full": FULL_DAY_CENTS,
    "two_full": TWO_FULL_DAYS_CENTS,
}

DAY_PORTION_LABELS = {
    "half": "Half day (up to 6 hours)",
    "event_night": "Event night (up to 6 hours)",
    "full": "Full day",
    "two_full": "Two full days",
}

#: Representative hour counts. A real start and end uses calendar days.
#: Twelve hours stands in for one full day when only a length is known.
HOUR_BUCKET_HALF_MAX = 6
HOUR_BUCKET_FULL_MAX = 12

PUBLISHED_PRICE_COPY = (
    "$1,500 for an event night or a half day (up to 6 hours), and $2,000 for "
    "a full day. After the first two full days, each further day is $2,000 "
    "per full day, and an extra half day or event night is $1,500. There is "
    "no security deposit. Custom deals may vary. Late Saturday events that "
    "run past midnight are priced hourly and quoted by staff."
)

SATURDAY_PAST_MIDNIGHT_MESSAGE = (
    "Late Saturday events that run past midnight are priced hourly. "
    "The team will quote that rate."
)

#: A full day plus a half day is no longer its own discounted tier.
_LEGACY_PORTIONS = {
    "full_plus_half": "f1+h1",
}

#: The retired $175 hourly plan. A lead saved at exactly this rate is restated
#: on the day card. A different negotiated hourly rate stays as agreed.
LEGACY_HOURLY_RATE_CENTS = 17_500
LEGACY_CLEANING_FEE_CENTS = 25_000
LEGACY_SECURITY_DEPOSIT_CENTS = 50_000

RESERVATION_PERCENT_BPS = 5_000

CANCELLATION_POLICY = (
    "50% of the venue rental is due to book the date. The remaining 50% is "
    "due before the event. There is no security deposit and no upfront "
    "cleaning fee. If the client cancels within 7 days of a payment, that "
    "payment is refunded in full. If the client cancels more than 7 days "
    "after payment, the paid 50% is forfeited and the unpaid 50% is not owed. "
    "One date transfer may be requested at least 14 days before the event, "
    "to an available date within six months, at pricing current for the "
    "replacement date. If Anata cancels for a reason within its control, "
    "customer payments are refunded."
)

WEEKDAY_BUSINESS_MESSAGE = (
    "Weekdays are for business events. The team will put together pricing "
    "for this event and can offer a tour."
)

PARTY_HOURS_MESSAGE = (
    "Large events and parties are weekends only. Saturday guest hours are "
    "8:00 AM to midnight. Sunday guest hours are 8:00 AM to 10:00 PM. "
    "New Year's Eve is allowed on any day of the week, and the team confirms "
    "those hours."
)

PARTY_REVIEW_QUESTIONS = (
    "How many people are you expecting?",
    "Will there be drinks, and if so who is the licensed bartender or caterer serving them?",
    "What do you have in mind for security?",
    "What time do you hope to wrap up?",
    "Guests bag trash into the building's cans and take their decorations and food with them. Does that work?",
)

_PARTY_WORDS = (
    "party",
    "rager",
    "open bar",
    "wedding",
    "reception",
    "quince",
    "birthday",
    "celebration",
    "nightclub",
    "dance",
)
_BUSINESS_WORDS = (
    "meeting",
    "workshop",
    "bni",
    "corporate",
    "conference",
    "training",
    "seminar",
    "offsite",
    "business",
    "board",
)
_ALCOHOL_YES = {"yes", "y", "true", "alcohol", "bar", "open bar", "open-bar"}


def normalize_portion(portion: str | None) -> str | None:
    """Return the canonical portion key, including retired bundle aliases."""

    key = str(portion or "").strip()
    if not key:
        return None
    return _LEGACY_PORTIONS.get(key, key)


def composition_of(portion: str | None) -> tuple[int, int, int] | None:
    """Return ``(full days, half days, event nights)`` for one portion key."""

    key = normalize_portion(portion)
    if key == "half":
        return (0, 1, 0)
    if key == "event_night":
        return (0, 0, 1)
    if key == "full":
        return (1, 0, 0)
    if key == "two_full":
        return (2, 0, 0)
    if key is None:
        return None
    match = re.fullmatch(r"f(\d+)\+h(\d+)", key)
    if match is None:
        return None
    full_days = int(match.group(1))
    half_days = int(match.group(2))
    if full_days == 0 and half_days == 0:
        return None
    return (full_days, half_days, 0)


def composed_portion(full_days: int, half_days: int) -> str | None:
    """Name a stay built from full days and half days or event nights."""

    if full_days < 0 or half_days < 0:
        return None
    if full_days == 0 and half_days == 1:
        return "half"
    if full_days == 1 and half_days == 0:
        return "full"
    if full_days == 2 and half_days == 0:
        return "two_full"
    if full_days == 0 and half_days == 0:
        return None
    return f"f{full_days}+h{half_days}"


def portion_label(portion: str | None) -> str:
    """Customer-facing name for a portion, including a summed multi-day stay."""

    key = normalize_portion(portion)
    if key in DAY_PORTION_LABELS:
        return DAY_PORTION_LABELS[key]
    counts = composition_of(key)
    if counts is None:
        return "Venue rental"
    full_days, half_days, nights = counts
    parts: list[str] = []
    if full_days:
        parts.append(f"{full_days} full day" + ("s" if full_days != 1 else ""))
    if half_days:
        parts.append(f"{half_days} half day" + ("s" if half_days != 1 else ""))
    if nights:
        parts.append(f"{nights} event night" + ("s" if nights != 1 else ""))
    return " + ".join(parts) or "Venue rental"


def representative_units(portion: str | None) -> int:
    """Hour count add-ons use. A full day counts as 12, a short block as 6."""

    counts = composition_of(portion)
    if counts is None:
        return 0
    full_days, half_days, nights = counts
    return full_days * HOUR_BUCKET_FULL_MAX + (half_days + nights) * HOUR_BUCKET_HALF_MAX


def _positive_cents(value: Any, default: int) -> int:
    try:
        amount = int(value or 0)
    except (TypeError, ValueError):
        return default
    return amount if amount > 0 else default


def cents_for_portion(
    portion: str | None,
    terms: dict[str, Any] | None = None,
) -> int | None:
    """Price one portion from the published day rates.

    The first two full days are $3,500. Each full day after that is the
    full-day rate, and each half day or event night is its own rate. A stored
    plan may still carry the retired full-day-plus-half amount. That key is
    not read. The two-full-day amount is read when the plan sets one.
    """

    counts = composition_of(portion)
    if counts is None:
        return None
    full_days, half_days, nights = counts
    stored = dict(terms or {})
    half = _positive_cents(stored.get("half_day_amount_cents"), HALF_DAY_CENTS)
    full = _positive_cents(stored.get("full_day_amount_cents"), FULL_DAY_CENTS)
    night = _positive_cents(stored.get("event_night_amount_cents"), half)
    two_full = _positive_cents(
        stored.get("two_full_days_amount_cents"), TWO_FULL_DAYS_CENTS
    )
    if full_days >= 2:
        return two_full + (full_days - 2) * full + half_days * half + nights * night
    return full_days * full + half_days * half + nights * night


def portion_for_hours(hours: float | int | None) -> str | None:
    """Map a bare hour count onto the published rates.

    6 hours is a half day. 8 hours, and anything through 12, is a full day.
    Longer stays add full days of 12 hours. A remainder of 6 hours or less is
    one extra half day or event night.
    """

    if hours is None:
        return None
    amount = float(hours)
    if amount <= 0:
        return None
    if amount <= HOUR_BUCKET_HALF_MAX:
        return "half"
    if amount <= HOUR_BUCKET_FULL_MAX:
        return "full"
    full_days = int(amount // HOUR_BUCKET_FULL_MAX)
    remainder = amount - full_days * HOUR_BUCKET_FULL_MAX
    if remainder <= 0:
        return composed_portion(full_days, 0)
    if remainder <= HOUR_BUCKET_HALF_MAX:
        return composed_portion(full_days, 1)
    return composed_portion(full_days + 1, 0)


def portion_for_days(days: float | int | None) -> str | None:
    """Map a day count onto full days plus at most one extra half day."""

    if days is None:
        return None
    amount = float(days)
    if amount <= 0:
        return None
    if amount <= 0.5:
        return "half"
    if amount <= 1:
        return "full"
    full_days = int(amount)
    fraction = amount - full_days
    if fraction <= 1e-9:
        return composed_portion(full_days, 0)
    if fraction <= 0.5 + 1e-9:
        return composed_portion(full_days, 1)
    return composed_portion(full_days + 1, 0)


def quote_duration(
    *,
    hours: float | int | None = None,
    days: float | int | None = None,
    day_portion: str | None = None,
) -> tuple[str | None, int | None]:
    """Return ``(portion, cents)`` for the published rates, or ``(None, None)``."""

    portion = normalize_portion(str(day_portion or "").strip() or None)
    if portion is None and days is not None:
        portion = portion_for_days(days)
    if portion is None and hours is not None:
        portion = portion_for_hours(hours)
    if portion is None:
        return None, None
    amount = cents_for_portion(portion)
    if amount is None:
        return None, None
    counts = composition_of(portion)
    if counts == (1, 0, 0):
        portion = "full"
    elif counts == (2, 0, 0):
        portion = "two_full"
    elif counts == (0, 1, 0):
        portion = "half"
    elif counts == (0, 0, 1):
        portion = "event_night"
    return portion, amount


def is_late_saturday_past_midnight(starts_at: datetime, ends_at: datetime) -> bool:
    """A Saturday evening that only spills past midnight, before Sunday opens.

    A Saturday that starts before 5:00 PM and continues into Sunday morning is
    a multi-day booking. A window that reaches Sunday's 8:00 AM guest open is
    a multi-day booking. Ending at midnight is still inside Saturday.
    """

    start = _aware(starts_at).astimezone(MOUNTAIN)
    end = _aware(ends_at).astimezone(MOUNTAIN)
    if end <= start or start.weekday() != 5 or start.hour < 17:
        return False
    midnight = datetime.combine(
        start.date() + timedelta(days=1), time.min, tzinfo=MOUNTAIN
    )
    if end <= midnight:
        return False
    sunday_open = midnight.replace(hour=8)
    return end <= sunday_open


def portion_for_span(starts_at: datetime, ends_at: datetime) -> str | None:
    """Price a real start and end by the calendar days it occupies.

    One calendar day is an event night or half day up to 6 hours, and a full
    day after that, including a Saturday that ends at midnight. Each later day
    is priced the same way and the days are added. A late Saturday that only
    runs past midnight, and ends before Sunday opens, is not on this card.
    """

    start = _aware(starts_at).astimezone(MOUNTAIN)
    end = _aware(ends_at).astimezone(MOUNTAIN)
    if end <= start or is_late_saturday_past_midnight(start, end):
        return None
    lengths = _hours_per_calendar_day(start, end)
    if not lengths:
        return None
    kinds = ["half" if hours <= HOUR_BUCKET_HALF_MAX else "full" for hours in lengths]
    if len(kinds) == 1:
        if kinds[0] == "half" and start.hour >= 17:
            return "event_night"
        return kinds[0]
    return composed_portion(kinds.count("full"), kinds.count("half"))


def is_new_years_eve(day: date | None) -> bool:
    return day is not None and day.month == 12 and day.day == 31


def guest_hour_bounds(day: date) -> tuple[int, int]:
    """Inclusive picker hours. 24 means midnight at the end of Saturday."""

    if day.weekday() == 5:
        return 8, 24
    if day.weekday() == 6:
        return 8, 22
    return 8, 23


def parse_clock(value: Any) -> time | None:
    """Read ``17:00``, ``5:00 PM``, or ``24:00`` (midnight at the end of the day)."""

    text = str(value or "").strip()
    if not text:
        return None
    if text in {"24:00", "24:00:00"}:
        return time(0, 0)
    lowered = text.lower().replace(".", "")
    for pattern in ("%H:%M", "%H:%M:%S", "%I:%M %p", "%I %p", "%I:%M%p"):
        try:
            return datetime.strptime(lowered, pattern).time()
        except ValueError:
            continue
    try:
        return time.fromisoformat(text)
    except ValueError:
        return None


def classify_event(
    *,
    event_type: str = "",
    attendance: int | None = None,
    alcohol: str = "",
    notes: str = "",
) -> str:
    """Return ``party``, ``business``, or ``easy``.

    A party is a large headcount, alcohol outside a business meeting, an open
    bar, or rager-style wording. Business meetings and small gatherings stay
    easy so they are not run through the party questions.
    """

    text = " ".join(
        part for part in (event_type, notes, alcohol) if str(part or "").strip()
    ).casefold()
    business = any(word in text for word in _BUSINESS_WORDS)
    party_words = any(word in text for word in _PARTY_WORDS) or "rager" in text
    alcohol_yes = _alcohol_yes(alcohol, text)
    headcount = int(attendance or 0)
    if party_words or "open bar" in text:
        return "party"
    if headcount >= 100 and not business:
        return "party"
    if alcohol_yes and not business:
        return "party"
    if business:
        return "business"
    return "easy"


@dataclass(frozen=True)
class EventQuoteDecision:
    """What the estimator, the lead page, and the auto-reply should do."""

    kind: str
    quotable: bool
    rejected: bool
    review_required: bool
    message: str
    questions: tuple[str, ...]
    day_portion: str | None
    venue_cents: int | None

    @property
    def auto_confirm(self) -> bool:
        """Party events are reviewed by the team. Nothing is confirmed here."""

        return False


def evaluate_event_request(
    *,
    event_date: date | None = None,
    guest_start: Any = None,
    guest_end: Any = None,
    event_type: str = "",
    attendance: int | None = None,
    alcohol: str = "",
    notes: str = "",
    hours: float | int | None = None,
    days: float | int | None = None,
    day_portion: str | None = None,
) -> EventQuoteDecision:
    """Apply the December 4, 2026 policy to one request.

    A missing date does not invent a weekday. Hours are still priced from the
    card. A weekday business request produces no price. A party outside the
    posted weekend hours is rejected, except New Year's Eve. A late Saturday
    that runs past midnight is not given a dollar amount.
    """

    kind = classify_event(
        event_type=event_type,
        attendance=attendance,
        alcohol=alcohol,
        notes=notes,
    )
    start_clock = parse_clock(guest_start)
    end_clock = parse_clock(guest_end)
    if (
        event_date is not None
        and start_clock is not None
        and end_clock is not None
    ):
        window_start, window_end = _span(event_date, start_clock, end_clock)
        if is_late_saturday_past_midnight(window_start, window_end):
            return EventQuoteDecision(
                kind=kind,
                quotable=False,
                rejected=False,
                review_required=True,
                message=SATURDAY_PAST_MIDNIGHT_MESSAGE,
                questions=PARTY_REVIEW_QUESTIONS if kind == "party" else (),
                day_portion=None,
                venue_cents=None,
            )
    if event_date is not None and kind == "party" and not is_new_years_eve(event_date):
        problem = _party_schedule_problem(event_date, start_clock, end_clock)
        if problem:
            return EventQuoteDecision(
                kind="party",
                quotable=False,
                rejected=True,
                review_required=True,
                message=problem,
                questions=PARTY_REVIEW_QUESTIONS,
                day_portion=None,
                venue_cents=None,
            )
    if event_date is not None and event_date.weekday() < 5 and not is_new_years_eve(event_date):
        if kind == "party":
            return EventQuoteDecision(
                kind="party",
                quotable=False,
                rejected=True,
                review_required=True,
                message=PARTY_HOURS_MESSAGE,
                questions=PARTY_REVIEW_QUESTIONS,
                day_portion=None,
                venue_cents=None,
            )
        return EventQuoteDecision(
            kind="business" if kind == "business" else "easy",
            quotable=False,
            rejected=False,
            review_required=False,
            message=WEEKDAY_BUSINESS_MESSAGE,
            questions=(),
            day_portion=None,
            venue_cents=None,
        )

    portion, amount = _price_request(
        event_date=event_date,
        start_clock=start_clock,
        end_clock=end_clock,
        hours=hours,
        days=days,
        day_portion=day_portion,
    )
    review = kind == "party"
    if portion is None:
        message = (
            "This length is not on the published card. The team will put "
            "together pricing."
        )
        return EventQuoteDecision(
            kind=kind,
            quotable=False,
            rejected=False,
            review_required=review,
            message=message,
            questions=PARTY_REVIEW_QUESTIONS if review else (),
            day_portion=None,
            venue_cents=None,
        )
    message = ""
    if review:
        message = (
            "This celebration uses the published day rates. The team reviews "
            "headcount, alcohol service, security, end time, and cleanup "
            "before it is confirmed."
        )
    return EventQuoteDecision(
        kind=kind,
        quotable=True,
        rejected=False,
        review_required=review,
        message=message,
        questions=PARTY_REVIEW_QUESTIONS if review else (),
        day_portion=portion,
        venue_cents=amount,
    )


def customer_receipt_note(decision: EventQuoteDecision) -> str:
    """Extra sentences for the inquiry auto-reply. Never says the date is held."""

    if decision.rejected:
        return (
            "Large events and parties run on Saturday from 8:00 a.m. to "
            "midnight, or Sunday from 8:00 a.m. to 10:00 p.m. New Year's Eve "
            "can fall on a weekday. The team will follow up about a weekend "
            "that works. This email does not book the date."
        )
    if decision.message == SATURDAY_PAST_MIDNIGHT_MESSAGE:
        return (
            f"{SATURDAY_PAST_MIDNIGHT_MESSAGE} This email does not book the date."
        )
    if decision.message == WEEKDAY_BUSINESS_MESSAGE:
        return (
            f"{WEEKDAY_BUSINESS_MESSAGE} This email does not book the date."
        )
    if decision.kind == "party":
        return (
            f"{PUBLISHED_PRICE_COPY} The team will ask about headcount, "
            "who serves any alcohol, security, the end time, and cleanup. "
            "This email does not book the date."
        )
    if decision.quotable:
        return (
            f"{PUBLISHED_PRICE_COPY} Half is due to book the date and "
            "the rest is due before the event. There is no upfront cleaning "
            "fee. This email does not book the date."
        )
    return ""


def _price_request(
    *,
    event_date: date | None,
    start_clock: time | None,
    end_clock: time | None,
    hours: float | int | None,
    days: float | int | None,
    day_portion: str | None,
) -> tuple[str | None, int | None]:
    if day_portion:
        return quote_duration(day_portion=day_portion)
    if (
        event_date is not None
        and start_clock is not None
        and end_clock is not None
    ):
        start, end = _span(event_date, start_clock, end_clock)
        if is_late_saturday_past_midnight(start, end):
            return None, None
        portion = portion_for_span(start, end)
        if portion is None:
            return None, None
        amount = cents_for_portion(portion)
        if amount is None:
            return None, None
        return portion, amount
    return quote_duration(hours=hours, days=days)


def _party_schedule_problem(
    day: date,
    start: time | None,
    end: time | None,
) -> str | None:
    if day.weekday() < 5:
        return PARTY_HOURS_MESSAGE
    if start is None or end is None:
        return None
    start_m, end_m = _minutes(start, end)
    open_m = 8 * 60
    close_m = 24 * 60 if day.weekday() == 5 else 22 * 60
    if start_m < open_m or end_m > close_m:
        return PARTY_HOURS_MESSAGE
    return None


def _minutes(start: time, end: time) -> tuple[int, int]:
    start_m = start.hour * 60 + start.minute
    end_m = end.hour * 60 + end.minute
    # Midnight at the end of the day is 24:00, not a zero-length event.
    if end == time(0, 0) and start != time(0, 0):
        end_m = 24 * 60
    elif end_m <= start_m:
        end_m += 24 * 60
    return start_m, end_m


def _span(day: date, start: time, end: time) -> tuple[datetime, datetime]:
    starts_at = datetime.combine(day, start, tzinfo=MOUNTAIN)
    ends_at = datetime.combine(day, end, tzinfo=MOUNTAIN)
    if end == time(0, 0) and start != time(0, 0):
        ends_at += timedelta(days=1)
    elif ends_at <= starts_at:
        ends_at += timedelta(days=1)
    return starts_at, ends_at


def _hours_per_calendar_day(start: datetime, end: datetime) -> list[float]:
    """Hours on each Mountain calendar day, ignoring an exact-midnight boundary."""

    lengths: list[float] = []
    cursor = start
    while cursor < end:
        next_midnight = datetime.combine(
            cursor.date() + timedelta(days=1), time.min, tzinfo=MOUNTAIN
        )
        stop = min(end, next_midnight)
        hours = (stop - cursor).total_seconds() / 3600
        if hours > 0:
            lengths.append(hours)
        cursor = stop
    return lengths


def _aware(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=MOUNTAIN)
    return value


def _alcohol_yes(alcohol: str, text: str) -> bool:
    token = str(alcohol or "").strip().casefold()
    if token in {"no", "n", "false", "none", "no alcohol"}:
        return False
    if "no alcohol" in text or "without alcohol" in text:
        return False
    if token in _ALCOHOL_YES:
        return True
    return "open bar" in text




def plan_uses_day_card(*, booking_unit: str, unit_amount_cents: int) -> bool:
    """True for the published day card and for the retired $175 hourly plan."""

    return booking_unit == "day_portion" or (
        booking_unit == "hour" and int(unit_amount_cents or 0) == LEGACY_HOURLY_RATE_CENTS
    )


def review_base_charge(
    *,
    booking_unit: str,
    unit_amount_cents: int,
    minimum_units: int,
    commercial_terms: dict[str, Any] | None,
    guest_starts_at: datetime,
    guest_ends_at: datetime,
    units: int,
) -> tuple[int, int, str, int]:
    """Return quantity, amount, line name, and the unit count add-ons use.

    A day-card plan stores ``unit_amount_cents`` as 0. Multiplying that by
    the hours produces an empty quote and the hold is refused. The guest
    window is priced from the card instead. Any other plan keeps
    units times its unit amount.
    """

    if not plan_uses_day_card(
        booking_unit=booking_unit, unit_amount_cents=unit_amount_cents
    ):
        billable = max(int(units or 0), int(minimum_units or 1))
        amount = billable * max(0, int(unit_amount_cents or 0))
        return billable, amount, "Venue rental", billable
    if is_late_saturday_past_midnight(guest_starts_at, guest_ends_at):
        raise ValueError(SATURDAY_PAST_MIDNIGHT_MESSAGE)
    portion = portion_for_span(guest_starts_at, guest_ends_at)
    if portion is None:
        portion = portion_for_hours(units)
    if portion is None:
        raise ValueError(
            "This length is not on the published card. The team will put "
            "together pricing."
        )
    amount = cents_for_portion(portion, commercial_terms)
    if amount is None or amount <= 0:
        raise ValueError(
            "This length is not on the published card. The team will put "
            "together pricing."
        )
    return 1, amount, portion_label(portion), representative_units(portion)


def remaining_balance_due(event_day: date, commercial: dict[str, Any] | None) -> date:
    """When the unpaid half is due.

    The approved card says before the event, not seven days before. Older
    snapshots that recorded a day count keep that count. A snapshot that
    recorded neither falls back to seven days, which was the previous rule.
    """

    terms = dict(commercial or {})
    if str(terms.get("balance_due") or "") == "before_the_event":
        return event_day
    raw = terms.get("balance_due_days_before_event")
    if isinstance(raw, bool) or raw is None or raw == "":
        days = 7
    else:
        days = max(0, int(raw))
    return event_day - timedelta(days=days)


def attendance_count(value: Any) -> int | None:
    digits = "".join(ch for ch in str(value or "") if ch.isdigit())
    if not digits:
        return None
    return int(digits)
