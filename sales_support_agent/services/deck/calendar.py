"""Follow-up dates for prospect decks.

A follow-up is three calendar days out, then the next weekday that is not a
US federal holiday. Thanksgiving 2026 is Thursday, November 26, so a deck
generated on Monday, November 23 follows up on Friday, November 27.
"""

from __future__ import annotations

import re
from datetime import date, timedelta


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    """The nth weekday in a month. Monday is 0. n is 1-based."""

    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return date(year, month, 1 + offset + 7 * (n - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    if month == 12:
        probe = date(year + 1, 1, 1) - timedelta(days=1)
    else:
        probe = date(year, month + 1, 1) - timedelta(days=1)
    while probe.weekday() != weekday:
        probe -= timedelta(days=1)
    return probe


def _observed(day: date) -> date:
    """Saturday holidays are observed Friday. Sunday holidays are observed Monday."""

    if day.weekday() == 5:
        return day - timedelta(days=1)
    if day.weekday() == 6:
        return day + timedelta(days=1)
    return day


def us_federal_holidays(year: int) -> set[date]:
    """US federal holidays for one year, with the weekend observance rule."""

    fixed = (
        date(year, 1, 1),
        date(year, 6, 19),
        date(year, 7, 4),
        date(year, 11, 11),
        date(year, 12, 25),
    )
    holidays = {_observed(day) for day in fixed}
    holidays.update(
        {
            _nth_weekday(year, 1, 0, 3),  # Martin Luther King Jr. Day
            _nth_weekday(year, 2, 0, 3),  # Washington's Birthday
            _last_weekday(year, 5, 0),  # Memorial Day
            _nth_weekday(year, 9, 0, 1),  # Labor Day
            _nth_weekday(year, 10, 0, 2),  # Columbus Day
            _nth_weekday(year, 11, 3, 4),  # Thanksgiving
        }
    )
    return holidays


def holidays_covering(start: date, end: date) -> set[date]:
    years = range(start.year, end.year + 1)
    blocked: set[date] = set()
    for year in years:
        blocked.update(us_federal_holidays(year))
    return blocked


_FOLLOW_UP_RE = re.compile(
    r"Follow-up on (?P<weekday>[A-Z][a-z]+), (?P<month>[A-Z][a-z]+) (?P<day>\d{1,2})"
)
_MONTHS = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}


def _parse_follow_up(weekday: str, month_name: str, day: int, today: date) -> date | None:
    month = _MONTHS.get(month_name.casefold())
    if month is None:
        return None
    year = today.year
    try:
        candidate = date(year, month, day)
    except ValueError:
        return None
    if candidate > today + timedelta(days=45):
        try:
            candidate = date(year - 1, month, day)
        except ValueError:
            return None
    if candidate.strftime("%A") != weekday:
        return candidate
    return candidate


def refresh_stale_follow_up(html: str, *, today: date | None = None) -> str:
    """Replace a past, weekend, or holiday follow-up date in already-rendered copy.

    The stored deck is not rewritten. Callers apply this to the response only.
    A date that is still a future weekday and not a federal holiday stays put.
    """

    if not html or "Follow-up on " not in html:
        return html
    current = today or date.today()

    def _replace(match: re.Match[str]) -> str:
        parsed = _parse_follow_up(match.group("weekday"), match.group("month"), int(match.group("day")), current)
        if parsed is None:
            return match.group(0)
        holiday = parsed in holidays_covering(parsed, parsed)
        stale = parsed < current or parsed.weekday() >= 5 or holiday
        if not stale:
            return match.group(0)
        fresh = next_follow_up_date(current)
        return f"Follow-up on {fresh.strftime('%A, %B')} {fresh.day}"

    return _FOLLOW_UP_RE.sub(_replace, html)


def next_follow_up_date(generated: date, *, offset_days: int = 3) -> date:
    """The deck follow-up date: offset calendar days, then skip weekends and US holidays."""

    follow_up = generated + timedelta(days=offset_days)
    blocked = holidays_covering(follow_up, follow_up + timedelta(days=14))
    while follow_up.weekday() >= 5 or follow_up in blocked:
        follow_up += timedelta(days=1)
    return follow_up
