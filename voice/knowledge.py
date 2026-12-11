"""Published Anata Building and anata Inc. facts.

Rates and rules in this module are the only numbers the tools may speak.
They were checked against anatabuilding.com and anatainc.com on November 10,
2026, including the Arena policies page effective November 5, 2026. Private
office prices, marketing fees, fulfillment fees, and live availability are not
published, so they are absent on purpose.
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo


DENVER = ZoneInfo("America/Denver")
DATA_DIR = Path(__file__).resolve().parent / "data"
KNOWLEDGE_PATH = DATA_DIR / "anata_building.md"
INC_KNOWLEDGE_PATH = DATA_DIR / "anata_inc.md"
FRONT_DESK_PATH = DATA_DIR / "front_desk.md"
# Order matters: the front desk rules refer to the other two.
KNOWLEDGE_FILES = (FRONT_DESK_PATH, KNOWLEDGE_PATH, INC_KNOWLEDGE_PATH)

PUBLISHED_PHONE = "(385) 336-3562"
PUBLISHED_EMAIL = "hello@anatainc.com"
ADDRESS = "1657 N. State Street, Lehi, Utah 84043"

# Venue rental only. Exactly six hours is the half-day rate.
# The same card applies on weekdays and weekends. $2,000 is a full day,
# not a weekend price. There is no separate day-and-a-half dollar amount.
RENTAL_RATES = {
    "half_day_up_to_6_hours_usd": 1500,
    "event_night_up_to_6_hours_usd": 1500,
    "full_day_more_than_6_hours_usd": 2000,
    "two_full_days_usd": 3500,
    "extra_full_day_usd": 2000,
    "extra_half_day_or_event_night_usd": 1500,
    "security_deposit_usd": 0,
    "upfront_cleaning_fee_usd": 0,
    "reserve_percent": 50,
    "balance_due_before_event_percent": 50,
    "utah_tax_percent": 7.45,
}

# anatabuilding.com/spaces. Private offices are quoted on the tour.
WORKSPACE_RATES = {
    "bullpen_desk_from_usd_per_month": 150,
    # anatabuilding.com/spaces; exact figures, not a range (David, November 20, 2026).
    "warehouse_20x20_400_sq_ft_usd_per_month": 800,
    "warehouse_10x10_100_sq_ft_usd_per_month": 400,
}

# anatainc.com/trial and /platform/anata-intelligence. Software only.
ANATA_INTELLIGENCE_PLANS = {
    "brand_starter_usd_per_month": 99,
    "brand_growth_usd_per_month": 199,
    "brand_pro_usd_per_month": 399,
    "agency_from_usd_per_month": 999,
    "trial_days": 14,
}

RECOMMENDED_SECURITY_LINE = (
    "For a party this size, we really recommend adding security. "
    "It's optional, but it helps us approve the event. "
    "It's the provider's rate plus a 20% coordination fee. Want me to add it?"
)

# David, November 30, 2026. A Saturday Arena event may run past midnight.
# That time is within hours and is priced from the actual hours, with no
# dollar figure on the call. Kept on December 10, 2026.
SATURDAY_PAST_MIDNIGHT_LINE = (
    "We price it by the hours you need, and the team will confirm the exact quote."
)
SATURDAY_PAST_MIDNIGHT = (
    "A Saturday Arena event can run past midnight. That is within hours, not outside hours. "
    "Those events are charged mainly hourly, based on their actual times. "
    "Do not offer the day-and-a-half or second-day half, and do not name a dollar figure. "
    f"Say: {SATURDAY_PAST_MIDNIGHT_LINE} "
    "Multi-day uses such as markets use the same published rates. "
    "Do not say $2,000 is a weekend price."
)

ADDON_RATES = {
    "setup_and_reset_up_to_75_guests_usd": 250,
    "setup_and_reset_76_to_150_guests_usd": 400,
    "setup_and_reset_151_to_200_guests_usd": 550,
    "av_technician_per_hour_usd": 75,
    "av_technician_minimum_hours": 2,
    "event_labor_per_hour_per_person_usd": 125,
    "event_labor_minimum_hours": 2,
    "rush_addon_fee_percent_inside_7_days": 20,
    "security_coordination_fee_percent": 20,
    "insurance_may_be_required_from_usd": 1_000_000,
}


def load_knowledge_text() -> str:
    """Every knowledge file, in prompt order."""

    return "\n\n".join(path.read_text(encoding="utf-8").strip() for path in KNOWLEDGE_FILES) + "\n"


def published_rates() -> dict[str, object]:
    """Venue rental facts. No computed tax-included total."""

    return {
        **RENTAL_RATES,
        "half_day_means": "An event night or a half day, up to 6 hours. Same price on weekdays and weekends.",
        "full_day_means": "A full day. $2,000 is the full-day price every day, not a weekend price.",
        "weekday_events": (
            "Weekday daytime parking is limited. A large daytime event, such as a conference, "
            "can still be a weekday: ask them to tour first, and quote $2,000 for a full day "
            "if it works. Do not say large events are weekends only. Quieter business events "
            "use the same rates. Do not offer a weekday evening party."
        ),
        "security_deposit": "None.",
        "upfront_cleaning_fee": "None. If cleanup rules are missed, Anata bills afterward.",
        "payment": (
            "50% of the venue rental is due to reserve the date. The other 50% is due "
            "before the event. Setup access is not given until that second 50% has cleared."
        ),
        "cancellation": (
            "A payment is refunded in full if the client cancels within 7 days of making "
            "that payment. After that, the paid 50% reservation is forfeited and the unpaid "
            "50% is not owed. If Anata cancels for a reason within its control, customer "
            "payments are refunded."
        ),
        "confirmation": (
            "Nothing is reserved on this call. The date is confirmed only after the agreement "
            "is signed and the 50% reservation payment has cleared."
        ),
        "tax": "Add Utah tax of 7.45%. Do not quote a tax-included total.",
        "cleanup": (
            "Clients bag trash into the building's cans and do not take trash out of the "
            "building. Decorations and food they brought must be thrown away or removed "
            "before they leave."
        ),
        "setup": (
            "Events are self-serve. The renter sets up and cleans up inside the booked time. "
            "There are no complimentary hours and no free teardown after the posted close: "
            "Saturday midnight, Sunday 10:00 p.m. If cleanup rules are missed, Anata bills afterward. "
            + SATURDAY_PAST_MIDNIGHT
        ),
        "day_and_a_half": (
            "There is no separate day-and-a-half price. Multi-day uses such as markets "
            "use the same published rates. Do not offer a day-and-a-half for a Saturday "
            "Arena event that runs past midnight."
        ),
    }


def published_addons() -> dict[str, object]:
    return {
        **ADDON_RATES,
        "included": (
            "Included: tables, chairs, stage, microphones, speakers, projector, screens, "
            "guest Wi-Fi, and the lounge. You set them up and reset them."
        ),
        "optional_addons": (
            "Setup and reset, an A/V technician, and extra labor are optional. Mention them "
            "only when the caller asks or the event clearly needs that help."
        ),
        "not_published": (
            "Linens, decor, event lighting, specialty staging, and extra equipment are quoted "
            "separately. Do not invent those prices."
        ),
        "alcohol": (
            "Alcohol needs written approval and a licensed, insured server. Service ends "
            "30 minutes before the event ends. Security is never required for alcohol."
        ),
        "security": (
            "Security is never required and never mandatory. For a big party or a late night, "
            "recommend it kindly, as something that helps the event get approved. Say: "
            + RECOMMENDED_SECURITY_LINE
            + " If they hesitate, ask once more, gently, then stop. Always save "
            "security_preference as yes, no, or undecided. Do not bring it up for an easy "
            "business event. Do not invent the guard's hourly price."
        ),
        "insurance": (
            "Anata may require a certificate of insurance for higher-risk events, beginning "
            "at $1 million per occurrence, with Anata named as an additional insured. Do not "
            "say every event needs it."
        ),
    }


def building_facts() -> dict[str, object]:
    return {
        "name": "Anata Building",
        "organization": "Anata / anata Inc., headquartered in the building",
        "address": ADDRESS,
        "email": PUBLISHED_EMAIL,
        "published_phone": PUBLISHED_PHONE,
        "arena": {
            "size_square_feet": 6000,
            "capacity": "Up to 200 guests. The final layout can reduce that.",
            "fits": "Gatherings, workshops, talks, celebrations, weddings, and community events.",
            "loading": "Side door. No elevators or loading docks. No prep kitchen. Outside food is allowed; cooking on site is not.",
        },
        "workspace": {
            "options": [
                "Private offices",
                "The Bullpen coworking desks",
                "Conference rooms",
                "Call rooms",
                "Warehouse and storage options",
            ],
            "included": "Secure access for offices, internet, utilities, mail, common areas, and on-site parking.",
            "bullpen_coworking": (
                "$150 per desk per month (published price) in the shared open-plan office. Internet, "
                "utilities, parking, mail room, and shared conference and call rooms included."
            ),
            "private_offices": (
                "The price depends on availability. Do not quote an office price. "
                "Warmly invite them to tour."
            ),
            "warehouse": (
                "Warehouse South: a 20x20 (400 sq ft) is $800 per month ($2 per sq ft). A 10x10 "
                "(100 sq ft) is $400 per month ($4 per sq ft). Bigger spaces get the lower "
                "per-square-foot rate. Quote these exact figures, not a range."
            ),
            "visitor_hours": (
                "The front desk is not staffed. Do not say someone is there, and do not "
                "give visitor hours. For a tour or a visit, offer to book a time."
            ),
            "availability": "No office, desk, or warehouse availability is published. Offer to book a tour time and say the team will confirm.",
            "larger_teams": "A single organization with more than about 20 people needs a more specific conversation.",
            "terms": "Ask about current month-to-month options. Do not promise a term.",
        },
        "also_in_the_building": (
            "Boom Fitness Culture is an independently operated gym. Do not quote gym prices "
            "or sell memberships. A golf simulator is coming soon; it is not bookable yet."
        ),
        "current_tenants": (
            "Tenant mail and packages go to the mail room. Loading is the side door. "
            "There are no loading docks and no elevators. Amazon delivery drivers go to the warehouse. "
            "Never give a door code. Do not tell a caller someone is at the front desk, and do not "
            "transfer a routine carrier or drop-off, including Everly Co. If they are stuck, take "
            "their name, carrier or company, recipient or tenant, and callback number. "
            "Spare lock batteries are in the mail room and tenants swap their own. "
            "Anything else is a message for the team. Do not discuss rent, balances, or billing disputes."
        ),
        "parking": (
            "On-site parking is shared, not exclusive, and not guaranteed. No overnight parking. "
            "The North Lehi park-and-ride can be used for overflow."
        ),
        "tours": (
            "Offer to book a tour or visit time. Take their name, number, email, what they "
            "want to see, and a time that works, and say the team will confirm. Do not say "
            "someone is at the front desk. Do not promise the time is confirmed on this call."
        ),
    }


def anata_inc_facts() -> dict[str, object]:
    """anata Inc. agency, fulfillment, and software facts from anatainc.com."""

    return {
        "who": (
            "anata Inc. is an ecommerce marketing, marketplace operations, and fulfillment "
            "company headquartered in the Anata Building in Lehi. Amazon Ads Verified Partner, "
            "10+ years. Typical marketing client: a brand doing about $1M to $20M a year."
        ),
        "marketing_services": [
            "Amazon advertising: PPC and DSP",
            "Amazon marketing, account, and brand management",
            "Amazon listing optimization",
            "TikTok Shop management and ads",
            "Shopify marketing management",
            "Facebook and Instagram ads",
        ],
        "marketing_pricing": (
            "Not published. It starts with a free market report on anatainc.com; the team "
            "then sends a recommended service mix and an estimated range. Do not quote a fee."
        ),
        "fulfillment": (
            "Full 3PL from the Lehi warehouse: receiving, pick, pack, ship, returns, a named "
            "account manager, Shopify, Amazon, and EDI connections, and carriers USPS, UPS, "
            "FedEx, DHL, GLS, and UniUni. Amazon FBA prep too. Onboarding usually under two "
            "weeks. Fees are not published; quoted after volume and product details."
        ),
        "software": {
            **ANATA_INTELLIGENCE_PLANS,
            "anata_intelligence": (
                "Profit and ad analytics plus Amazon ad automation. Brand Starter $99, Brand "
                "Growth $199, Brand Pro $399 a month after a 14-day trial. The trial requires a "
                "card. Agency plans start at $999 a month. Say Agency plan, never Portfolio."
            ),
            "shipping_os": (
                "Shipping OS is free. The owner controls carrier charges through a "
                "customizable wallet they top up. It does not require sending inventory to Anata."
            ),
        },
        "qualify": (
            "Name, brand and website, marketplaces or stores, rough revenue range, what they "
            "need, timing, email, and callback number. Do not ask for passwords."
        ),
        "contact": "david@anatainc.com, (385) 336-3562, anatainc.com",
    }


_SELF_SERVE = (
    "The renter sets up and cleans up inside the booked time. There are no complimentary "
    "hours and no free teardown after the posted close: Saturday midnight, Sunday "
    "10:00 p.m. If cleanup rules are missed, Anata bills afterward."
)
_WEEKDAY_LARGE = (
    "A large weekday daytime event, such as a 200-person conference, can be on a weekday. "
    "Weekday daytime parking is limited. Ask them to tour first. If it works, quote $2,000 "
    "for a full day. Do not say large events are weekends only. Do not offer a weekday evening party. "
    "The Arena price is $1,500 for an event night or a half day up to 6 hours, $2,000 for a full day, "
    "$3,500 for two full days. Do not say $2,000 is a weekend price. "
    "A late party or a wedding still fits Saturday, 8:00 a.m. to midnight, or Sunday, "
    "8:00 a.m. to 10:00 p.m. Take the lead either way."
)
_BUSINESS_HOURS = (
    "Weekdays suit quieter business events, because coworking runs during "
    "business hours: meetings, workshops, BNI, and corporate events. A large daytime "
    "event, such as a conference, can still be a weekday. Parking is limited. Ask them "
    "to tour first, and quote $2,000 for a full day if it works. Do not say large events "
    "are weekends only. The Arena price is the same every day: $1,500 for an event night "
    "or a half day up to 6 hours, $2,000 for a full day, $3,500 for two full days. "
    "Do not say $2,000 is a weekend price. "
    "The front desk is not staffed. Offer to book a tour time. Do not bring up security."
)


def _new_years_eve(on: date) -> bool:
    return on.month == 12 and on.day == 31


def hours_guidance(on: date, style: str) -> str:
    """Published hours for one date. Style is business, large, party, or unsure."""

    kind = (style or "unsure").strip().casefold()
    weekday = on.weekday()
    if _new_years_eve(on):
        # David, November 23, 2026: the building is closed on New Year's Eve.
        return (
            "The Anata Building is closed on New Year's Eve. Do not offer or confirm this date. "
            "Offer a weekend date with the normal hours and still take their details for the team."
        )
    if kind == "business":
        return _BUSINESS_HOURS
    if kind in {"party", "large"} and weekday < 5:
        return _WEEKDAY_LARGE
    if kind in {"party", "large"}:
        if weekday == 5:
            return (
                "Saturday fits a large event. Guest events may run 8:00 a.m. to midnight. "
                + _SELF_SERVE
                + " "
                + SATURDAY_PAST_MIDNIGHT
                + " Use the published party rates only when the event ends by midnight. "
                "A big party still goes to the team to review. "
                "Security is never required. Recommend it: "
                + RECOMMENDED_SECURITY_LINE
                + " If they hesitate, ask once more, gently. Save security_preference "
                "as yes, no, or undecided."
            )
        if weekday == 6:
            return (
                "Sunday fits a large event. Guest events may run 8:00 a.m. to 10:00 p.m. "
                + _SELF_SERVE
                + " Use the published party rates. A big party still goes to the team to review. "
                "Security is never required. Recommend it: "
                + RECOMMENDED_SECURITY_LINE
                + " If they hesitate, ask once more, gently. Save security_preference "
                "as yes, no, or undecided."
            )
        return _WEEKDAY_LARGE
    if weekday == 5:
        return (
            "Saturday guest events may run 8:00 a.m. to midnight. "
            + _SELF_SERVE
            + " "
            + SATURDAY_PAST_MIDNIGHT
            + " Large daytime conferences can also be on a weekday: parking is limited, "
            "tour first, $2,000 for a full day if it works. Do not say weekends only."
        )
    if weekday == 6:
        return (
            "Sunday guest events may run 8:00 a.m. to 10:00 p.m. "
            + _SELF_SERVE
            + " Large daytime conferences can also be on a weekday: parking is limited, "
            "tour first, $2,000 for a full day if it works. Do not say weekends only."
        )
    return _BUSINESS_HOURS


def parse_iso_date(value: str) -> date | None:
    text = (value or "").strip()
    if not text:
        return None
    try:
        return datetime.strptime(text[:10], "%Y-%m-%d").date()
    except ValueError:
        return None


def denver_today() -> date:
    return datetime.now(DENVER).date()
