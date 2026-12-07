"""One cash register for the Finance Today page.

Posted bank rows and open planned rows share a single newest-first list.
The running balance walks only certain and likely MACU items, starting from
spendable checking. Maybe items stay visible and do not move the balance.
"""

from __future__ import annotations

import html
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Mapping, Optional, Sequence

from sales_support_agent.services.cashflow.account_keys import (
    FILTER_OPTIONS,
    MANUAL_ACCOUNT_KEYS,
    account_label,
    normalize_account_key,
)
from sales_support_agent.services.cashflow.business_time import FINANCE_TIMEZONE, operator_today
from sales_support_agent.services.cashflow.register_plan import (
    last_week_unmatched,
    read_note_text,
    read_pay_url,
    suggest_repeating_bills,
)
from sales_support_agent.services.cashflow.register_match import (
    LATE_GRACE_DAYS,
    display_category,
    infer_account_key,
    matching_posted_row,
    plaid_account_index,
)
from sales_support_agent.services.cashflow.transfers import is_internal_transfer

logger = logging.getLogger(__name__)

BANK_SOURCES = {"plaid", "csv", "qbo_bank"}
OPEN_PLANNED_STATUSES = {"planned", "pending", "overdue"}
HORIZON_DAYS = 30
STALE_AFTER_DAYS = 3


def _calendar_midnight(moment: datetime) -> bool:
    """True when this timestamp is a calendar date stored at midnight.

    Postgres keeps due_date as a timestamp. A date-only write lands at
    midnight. Converting that midnight from UTC into Denver moves it to
    the previous evening, so the calendar date would come back a day early.
    """
    return (
        moment.hour == 0
        and moment.minute == 0
        and moment.second == 0
        and moment.microsecond == 0
    )


def denver_date(value: Any) -> Optional[date]:
    """Calendar date in America/Denver.

    A date-only value, including one stored at midnight, stays that calendar
    date. A timestamp with a time of day is converted, so a late Sunday
    evening in UTC does not land on Monday in Denver.
    """
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        if _calendar_midnight(value):
            return value.date()
        moment = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return moment.astimezone(FINANCE_TIMEZONE).date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if len(text) >= 19 and ("T" in text[10:] or " " in text[10:]):
        normalized = text.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError:
            parsed = None
        if parsed is not None:
            if _calendar_midnight(parsed):
                return parsed.date()
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(FINANCE_TIMEZONE).date()
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def week_bounds(day: date) -> tuple[date, date]:
    """Monday through Sunday, America/Denver."""
    monday = day - timedelta(days=day.weekday())
    return monday, monday + timedelta(days=6)


def format_signed_cents(cents: int) -> str:
    """+$1,234.56 for money in, −$1,234.56 for money out, $0.00 for zero."""
    amount = int(cents)
    if amount == 0:
        return "$0.00"
    sign = "+" if amount > 0 else "\u2212"
    return f"{sign}${abs(amount) / 100:,.2f}"


def format_balance_cents(cents: int) -> str:
    """Balance text. A negative number keeps a minus sign as well as red."""
    amount = int(cents)
    if amount < 0:
        return f"\u2212${abs(amount) / 100:,.2f}"
    return f"${amount / 100:,.2f}"


def format_plain_cents(cents: int) -> str:
    return f"${abs(int(cents)) / 100:,.2f}"


def _short_date(day: date) -> str:
    return f"{day.strftime('%b')} {day.day}"


def _weekday_date(day: date) -> str:
    return f"{day.strftime('%a')} {_short_date(day)}"


def _as_of_phrase(moment: datetime) -> str:
    local = moment.astimezone(FINANCE_TIMEZONE)
    hour = local.strftime("%I").lstrip("0") or "12"
    return (
        f"{local.strftime('%A')}, {local.strftime('%b')} {local.day}, {local.year} "
        f"at {hour}:{local.strftime('%M')} {local.strftime('%p')} MT"
    )


def _is_stale(balance_as_of: str, today: date) -> bool:
    day = denver_date(balance_as_of)
    if day is None:
        return True
    return (today - day).days > STALE_AFTER_DAYS


def _normalize_account(value: str) -> str:
    text = str(value or "all").strip()
    if text.lower() in {"", "all"}:
        return "all"
    return normalize_account_key(text) or "all"


def _normalize_show(value: str) -> str:
    text = str(value or "all").strip().lower()
    return text if text in {"all", "planned", "posted"} else "all"


def _certainty(raw: Any, confidence: Any) -> str:
    value = str(raw or "").strip().lower()
    if value in {"certain", "likely", "maybe"}:
        return value
    if str(confidence or "").strip().lower() == "confirmed":
        return "certain"
    return "likely"


def _category_label(raw: Any) -> str:
    text = str(raw or "").strip()
    if not text or text.lower() == "uncategorized":
        return "Uncategorized"
    return text.replace("_", " ")


def _is_bank(row: Mapping[str, Any]) -> bool:
    if str(row.get("record_kind") or "").lower() == "transaction":
        return True
    return str(row.get("source") or "").lower() in BANK_SOURCES


def _prepare(row: Mapping[str, Any]) -> Optional[dict[str, Any]]:
    from sales_support_agent.models.database import overlay_stashed_cash_fields

    row = overlay_stashed_cash_fields(row)
    if row.get("archived_at"):
        return None
    status = str(row.get("status") or "").lower()
    if status == "cancelled":
        return None
    if str(row.get("match_status") or "").lower() == "duplicate":
        return None
    if str(row.get("source_status") or "").lower() == "probable_duplicate":
        return None
    when = denver_date(row.get("due_date")) or denver_date(row.get("effective_date"))
    if when is None:
        return None
    event_type = str(row.get("event_type") or "").lower()
    magnitude = abs(int(row.get("amount_cents") or 0))
    signed = magnitude if event_type == "inflow" else -magnitude
    account_key = normalize_account_key(row.get("account_key")) or ""
    counterparty = normalize_account_key(row.get("counterparty_account_key")) or ""
    name = str(row.get("name") or row.get("vendor_or_customer") or "").strip() or "Transaction"
    description = str(row.get("description") or "")
    event_label = "inflow" if event_type == "inflow" else "outflow"
    category = display_category(
        name=name,
        description=description,
        event_type=event_label,
        stored=str(row.get("category") or ""),
    )
    transfer = bool(counterparty) or is_internal_transfer({
        "category": row.get("category"),
        "name": name,
        "vendor_or_customer": row.get("vendor_or_customer"),
        "description": row.get("description"),
        "is_transfer": row.get("is_transfer"),
    })
    is_bank = _is_bank(row)
    if is_bank and status in {"posted", "matched", "pending", "paid"}:
        slice_name = "posted"
    elif status in {"paid", "matched"}:
        return None
    else:
        slice_name = "planned"
    certainty = _certainty(row.get("certainty"), row.get("confidence"))
    balance_raw = row.get("account_balance_cents")
    return {
        "id": str(row.get("id") or ""),
        "date": when,
        "slice": slice_name,
        "status": status,
        "name": name,
        "description": description,
        "source": str(row.get("source") or ""),
        "note": read_note_text(row),
        "pay_url": read_pay_url(row),
        "account_key": account_key,
        "counterparty": counterparty,
        "account_label": account_label(account_key or None, counterparty=counterparty or None),
        "manual": account_key in MANUAL_ACCOUNT_KEYS,
        "category": category,
        "signed_cents": signed,
        "certainty": certainty,
        "is_maybe": certainty == "maybe",
        "is_transfer": transfer,
        "matched_to_id": str(row.get("matched_to_id") or ""),
        "account_balance_cents": int(balance_raw) if balance_raw not in (None, "") else None,
    }


def _passes_account(item: Mapping[str, Any], account: str) -> bool:
    if account == "all":
        return True
    return item["account_key"] == account or item["counterparty"] == account


def _display_state(item: Mapping[str, Any], today: date) -> str:
    if item["slice"] == "posted":
        return "pending" if item["status"] == "pending" else "posted"
    if item["is_maybe"]:
        return "maybe"
    if item["date"] < today - timedelta(days=LATE_GRACE_DAYS):
        return "late"
    if item["date"] < today:
        return "planned"
    if item["date"] == today:
        return "pending"
    return "planned"


def build_cash_register(
    rows: Sequence[Mapping[str, Any]],
    *,
    as_of: Optional[date] = None,
    opening_cents: Optional[int] = None,
    account: str = "all",
    show: str = "all",
    balance_available: bool = True,
    balance_stale: bool = False,
    balance_as_of: str = "",
    sync_error: bool = False,
    load_error: bool = False,
    loading: bool = False,
    generated_at: Optional[datetime] = None,
    plaid_accounts: Optional[Sequence[Mapping[str, Any]]] = None,
    history_rows: Optional[Sequence[Mapping[str, Any]]] = None,
    open_plans: Optional[Sequence[Mapping[str, Any]]] = None,
    dismissed: Optional[set[str]] = None,
    acknowledged: Optional[set[str]] = None,
) -> dict[str, Any]:
    """Union posted and planned rows into the Today register."""
    today = as_of or operator_today()
    account_filter = _normalize_account(account)
    show_filter = _normalize_show(show)
    window_start = today - timedelta(days=HORIZON_DAYS)
    window_end = today + timedelta(days=HORIZON_DAYS)
    week_start, week_end = week_bounds(today)
    show_projection = (not load_error) and opening_cents is not None
    account_index = plaid_account_index(plaid_accounts or [])

    prepared: list[dict[str, Any]] = []
    for row in rows:
        item = _prepare(row)
        if item is None:
            continue
        if item["date"] < window_start or item["date"] > window_end:
            continue
        item["account_key"] = infer_account_key(row, plaid_accounts=account_index) or item["account_key"]
        item["account_label"] = account_label(item["account_key"] or None, counterparty=item["counterparty"] or None)
        item["manual"] = item["account_key"] in MANUAL_ACCOUNT_KEYS
        prepared.append(item)

    posted_rows = [item for item in prepared if item["slice"] == "posted"]
    posted_ids = {item["id"] for item in posted_rows if item["id"]}
    matched_posted_ids = {
        item["matched_to_id"] for item in prepared if item["slice"] == "planned" and item.get("matched_to_id")
    }
    for item in prepared:
        if item["slice"] != "planned":
            continue
        twin = matching_posted_row(item, posted_rows)
        if twin is not None and twin.get("id"):
            matched_posted_ids.add(str(twin["id"]))
    acknowledged_ids = set(acknowledged or [])
    suggestions = suggest_repeating_bills(
        history_rows or [],
        list(open_plans or []) + [item for item in prepared if item["slice"] == "planned"],
        as_of=today,
        dismissed=set(dismissed or []),
    )
    last_week = last_week_unmatched(
        [item for item in prepared if item["slice"] == "planned"],
        posted_rows,
        as_of=today,
    )
    visible: list[dict[str, Any]] = []
    for item in prepared:
        if item["slice"] != "planned":
            visible.append(item)
            continue
        if item["matched_to_id"] and item["matched_to_id"] in posted_ids:
            continue
        if matching_posted_row(item, posted_rows) is not None:
            continue
        visible.append(item)

    account_rows = [item for item in visible if _passes_account(item, account_filter)]
    if show_filter == "all":
        display_items = list(account_rows)
    else:
        display_items = [item for item in account_rows if item["slice"] == show_filter]

    week_in = week_out = 0
    for item in account_rows:
        if item["date"] < week_start or item["date"] > week_end:
            continue
        if item["is_maybe"] or item["is_transfer"]:
            continue
        if item["signed_cents"] >= 0:
            week_in += item["signed_cents"]
        else:
            week_out += -item["signed_cents"]

    projected: dict[str, int] = {}
    first_negative: Optional[dict[str, Any]] = None
    if show_projection:
        running = int(opening_cents or 0)
        macu_planned = [
            item for item in visible
            if item["slice"] == "planned" and item["account_key"] == "MACU"
        ]
        macu_planned.sort(key=lambda item: (
            item["date"],
            0 if item["signed_cents"] < 0 else 1,
            str(item["name"]).lower(),
            item["id"],
        ))
        for item in macu_planned:
            if item["certainty"] in {"certain", "likely"}:
                running += int(item["signed_cents"])
                if running < 0 and first_negative is None:
                    first_negative = {"date": item["date"], "balance_cents": running}
            projected[item["id"]] = running

    due_today_out = 0
    due_today_count = 0
    if show_projection:
        for item in visible:
            if item["slice"] != "planned" or item["date"] != today:
                continue
            if item["account_key"] != "MACU" or item["is_maybe"]:
                continue
            if item["signed_cents"] < 0:
                due_today_count += 1
                due_today_out += -int(item["signed_cents"])
    shortfall = max(0, due_today_out - int(opening_cents or 0)) if show_projection and due_today_count else 0

    posted_balance: dict[str, int] = {}
    if show_projection:
        posted_macu = [
            item for item in visible
            if item["slice"] == "posted" and item["account_key"] == "MACU" and item["date"] <= today
        ]
        posted_macu.sort(key=lambda item: (
            item["date"],
            0 if item["signed_cents"] < 0 else 1,
            str(item["name"]).lower(),
            item["id"],
        ))
        running_posted = int(opening_cents or 0)
        for item in reversed(posted_macu):
            if item["account_balance_cents"] is not None:
                posted_balance[item["id"]] = int(item["account_balance_cents"])
                running_posted = int(item["account_balance_cents"])
            else:
                posted_balance[item["id"]] = running_posted
            running_posted -= int(item["signed_cents"])

    def _sort_key(item: Mapping[str, Any]) -> tuple:
        return (
            -item["date"].toordinal(),
            0 if item["signed_cents"] < 0 else 1,
            str(item["name"]).lower(),
            item["id"],
        )

    planned_display = sorted(
        [item for item in display_items if item["slice"] == "planned"],
        key=_sort_key,
    )
    posted_display = sorted(
        [item for item in display_items if item["slice"] == "posted"],
        key=_sort_key,
    )
    balance_for_macu = account_filter in {"all", "MACU"} and show_projection

    def _item_payload(item: Mapping[str, Any]) -> dict[str, Any]:
        balance_cents = None
        if balance_for_macu and item["account_key"] == "MACU":
            if item["slice"] == "planned":
                balance_cents = projected.get(item["id"])
            else:
                balance_cents = posted_balance.get(item["id"])
        state = _display_state(item, today)
        late_reason = ""
        if state == "late":
            late_reason = f"No matching bank charge since {_short_date(item['date'])}"
        editable = item["slice"] == "planned" and item["source"] in {"finbot", "manual"}
        return {
            "kind": "item",
            "id": item["id"],
            "date": item["date"].isoformat(),
            "slice": item["slice"],
            "display_state": state,
            "late_reason": late_reason,
            "also_late": item["slice"] == "planned" and item["date"] < today and state == "maybe",
            "name": item["name"],
            "note": item["note"],
            "account_key": item["account_key"],
            "account_label": item["account_label"],
            "manual": item["manual"],
            "category": item["category"],
            "signed_cents": int(item["signed_cents"]),
            "balance_cents": balance_cents,
            "is_transfer": bool(item["is_transfer"]),
            "is_maybe": bool(item["is_maybe"]),
            "editable": editable,
            "offer_plan": (
                item["slice"] == "posted"
                and int(item["signed_cents"]) < 0
                and not item["is_transfer"]
                and item["id"] not in matched_posted_ids
                and item["id"] not in acknowledged_ids
            ),
            "pay_url": item.get("pay_url") or "",
            "source": item["source"],
        }

    assembled: list[dict[str, Any]] = []
    flag_placed = False
    negative_day = first_negative["date"] if first_negative and show_projection else None
    for item in planned_display:
        if (
            negative_day is not None
            and not flag_placed
            and item["date"] == negative_day
        ):
            assembled.append({
                "kind": "flag",
                "date": negative_day.isoformat(),
                "balance_cents": int(first_negative["balance_cents"]),
            })
            flag_placed = True
        assembled.append(_item_payload(item))
    if show_filter == "all" and planned_display and posted_display:
        assembled.append({"kind": "today", "date": today.isoformat()})
    assembled.extend(_item_payload(item) for item in posted_display)

    if load_error:
        empty_because = None
    elif not visible:
        empty_because = "no-rows"
    elif not display_items:
        empty_because = "filters"
    else:
        empty_because = None

    moment = generated_at or datetime.now(FINANCE_TIMEZONE)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=FINANCE_TIMEZONE)

    return {
        "as_of": today.isoformat(),
        "generated_label": _as_of_phrase(moment),
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "window_label": f"Showing {_short_date(window_start)} – {_short_date(window_end)}",
        "week_start": week_start.isoformat(),
        "week_end": week_end.isoformat(),
        "week_label": f"Mon {_short_date(week_start)} – Sun {_short_date(week_end)}",
        "week_in_cents": week_in,
        "week_out_cents": week_out,
        "week_net_cents": week_in - week_out,
        "opening_cents": (
            int(opening_cents)
            if balance_available and opening_cents is not None and not load_error
            else None
        ),
        "first_negative_day": negative_day.isoformat() if negative_day else None,
        "first_negative_balance_cents": int(first_negative["balance_cents"]) if negative_day else None,
        "negative_day_unavailable": not show_projection,
        "balance_available": bool(balance_available) and not load_error,
        "balance_stale": bool(balance_stale) or not balance_available or load_error,
        "balance_as_of": balance_as_of,
        "sync_error": bool(sync_error),
        "load_error": bool(load_error),
        "loading": bool(loading),
        "account": account_filter,
        "show": show_filter,
        "due_today_shortfall_cents": shortfall,
        "empty_because": empty_because,
        "row_count": sum(1 for row in assembled if row["kind"] == "item"),
        "rows": assembled,
        "suggestions": suggestions,
        "last_week": last_week,
        "last_week_open": today.weekday() == 0,
    }


def load_cash_register(
    *,
    account: str = "all",
    show: str = "all",
    as_of: Optional[date] = None,
    opening_cents: Optional[int] = None,
    balance_as_of: str = "",
    balance_available: Optional[bool] = None,
) -> dict[str, Any]:
    """Read the ledger and build the register. Never raises to the page."""
    today = as_of or operator_today()
    try:
        from sqlalchemy import text

        from sales_support_agent.models.database import get_engine

        window_start = today - timedelta(days=HORIZON_DAYS)
        window_end = today + timedelta(days=HORIZON_DAYS + 1)
        params = {
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
        }
        where = """
            WHERE COALESCE(due_date, effective_date) >= :window_start
              AND COALESCE(due_date, effective_date) < :window_end
        """
        from sales_support_agent.models.database import select_existing_cash_columns

        with get_engine().connect() as connection:
            register_columns = select_existing_cash_columns(connection, [
                "id", "source", "source_id", "record_kind", "event_type", "category",
                "name", "description", "vendor_or_customer", "amount_cents",
                "due_date", "effective_date", "status", "confidence", "notes",
                "account_balance_cents", "matched_to_id", "match_status",
                "source_status", "archived_at", "account_key",
                "counterparty_account_key", "certainty", "origin", "finbot_note", "pay_url",
            ])
        full_sql = f"""
            SELECT {", ".join(register_columns)}
            FROM cash_events
            {where}
        """
        legacy_sql = f"""
            SELECT id, source, source_id, record_kind, event_type, category,
                   name, description, vendor_or_customer, amount_cents,
                   due_date, effective_date, status, confidence, notes,
                   account_balance_cents, matched_to_id, match_status,
                   source_status, archived_at
            FROM cash_events
            {where}
        """
        with get_engine().connect() as connection:
            try:
                fetched = connection.execute(text(full_sql), params).fetchall()
            except Exception:
                connection.rollback()
                fetched = connection.execute(text(legacy_sql), params).fetchall()
            plaid_accounts: list[dict[str, Any]] = []
            try:
                account_rows = connection.execute(
                    text(
                        """
                        SELECT external_account_id, name, official_name, mask, cash_role, subtype
                        FROM plaid_accounts
                        WHERE active = TRUE
                        """
                    )
                ).fetchall()
                plaid_accounts = [dict(row._mapping) for row in account_rows]
            except Exception:
                connection.rollback()
                plaid_accounts = []
            sync_error = False
            try:
                problem = connection.execute(
                    text(
                        """
                        SELECT 1 FROM plaid_items
                        WHERE disconnected_at IS NULL AND status = 'error'
                        LIMIT 1
                        """
                    )
                ).fetchone()
                sync_error = problem is not None
            except Exception:
                sync_error = False
        resolved_opening = opening_cents
        resolved_as_of = balance_as_of
        resolved_available = balance_available
        if resolved_available is None or resolved_opening is None:
            try:
                from sales_support_agent.services.cashflow.accounts_view import load_accounts_overview

                overview = load_accounts_overview()
                if resolved_opening is None:
                    resolved_opening = int(overview.get("spendable_cents") or 0)
                if not resolved_as_of:
                    resolved_as_of = str(overview.get("as_of") or "")
                if resolved_available is None:
                    resolved_available = int(overview.get("account_count") or 0) > 0
            except Exception:
                resolved_available = False
                resolved_opening = None
        available = bool(resolved_available)
        stale = _is_stale(resolved_as_of, today) if available else True
        from sales_support_agent.services.cashflow.register_plan import load_plan_context

        context = load_plan_context(today)
        return build_cash_register(
            [dict(row._mapping) for row in fetched],
            as_of=today,
            history_rows=context["history"],
            open_plans=context["open_plans"],
            dismissed=context["dismissed"],
            acknowledged=context["acknowledged"],
            opening_cents=int(resolved_opening) if available and resolved_opening is not None else None,
            account=account,
            show=show,
            balance_available=available,
            balance_stale=stale,
            balance_as_of=resolved_as_of,
            sync_error=sync_error and available,
            plaid_accounts=plaid_accounts,
        )
    except Exception:
        logger.error("Could not load the cash register")
        return build_cash_register(
            [],
            as_of=today,
            opening_cents=None,
            account=account,
            show=show,
            balance_available=False,
            balance_stale=True,
            load_error=True,
        )


def _money_class(cents: int) -> str:
    if cents > 0:
        return "cash-register-money is-in"
    if cents < 0:
        return "cash-register-money is-out"
    return "cash-register-money is-zero"


def _status_class(state: str) -> str:
    return {
        "posted": "status-posted",
        "pending": "status-pending",
        "planned": "status-planned",
        "late": "status-overdue",
        "maybe": "status-pending",
    }.get(state, "status-planned")


def render_cash_register_page(register: Mapping[str, Any], *, flash: str = "") -> str:
    """Render the Today page body around the register."""
    from sales_support_agent.services.cashflow.cashflow_helpers import _page_shell
    from sales_support_agent.services.cashflow.finance_nav import render_finance_nav

    nav = render_finance_nav("today", counts={})
    account = str(register.get("account") or "all")
    show = str(register.get("show") or "all")
    loading = bool(register.get("loading"))
    unavailable = bool(register.get("negative_day_unavailable"))
    balance_stale = bool(register.get("balance_stale"))
    notices: list[str] = []
    if register.get("load_error"):
        notices.append(
            '<p class="cash-register-banner" role="alert">'
            "Transactions could not be loaded right now. Refresh this page in a moment."
            "</p>"
        )
    elif register.get("sync_error"):
        when = html.escape(str(register.get("generated_label") or "the last update"))
        notices.append(
            '<p class="cash-register-banner" role="alert">'
            "The bank feed could not be refreshed. Showing the last figures we have, "
            f"as of {when}."
            "</p>"
        )
    elif not register.get("balance_available"):
        notices.append(
            '<p class="cash-register-banner" role="status">'
            "Checking is not connected, so the running balance is unavailable. "
            '<a href="/admin/finances/accounts">Connect a bank in Accounts &amp; setup</a>.'
            "</p>"
        )

    quality = ""
    if (unavailable or balance_stale) and not loading:
        quality = '<p class="cash-register-quality">Balance may be out of date</p>'

    if unavailable:
        negative_value = "Unavailable"
        negative_class = "metric-value cash-register-metric-text"
    elif register.get("first_negative_day"):
        negative_day = date.fromisoformat(str(register["first_negative_day"]))
        negative_value = _weekday_date(negative_day)
        negative_class = "metric-value negative"
    else:
        negative_value = "No negative day in the next 30 days."
        negative_class = "metric-value cash-register-metric-text"

    opening = register.get("opening_cents")
    if opening is None:
        opening_html = '<strong class="metric-value cash-register-metric-text">Unavailable</strong>'
    else:
        opening_class = "metric-value negative" if int(opening) < 0 else "metric-value"
        opening_html = f'<strong class="{opening_class}">{html.escape(format_balance_cents(int(opening)))}</strong>'

    net = int(register.get("week_net_cents") or 0)
    if register.get("load_error"):
        money_in_html = '<strong class="metric-value cash-register-metric-text">Unavailable</strong>'
        money_out_html = money_in_html
        net_html = money_in_html
    else:
        money_in_html = (
            '<strong class="metric-value positive">'
            f"{html.escape(format_plain_cents(int(register.get('week_in_cents') or 0)))}</strong>"
        )
        money_out_html = (
            '<strong class="metric-value negative">'
            f"{html.escape(format_plain_cents(int(register.get('week_out_cents') or 0)))}</strong>"
        )
        net_class = "metric-value positive" if net > 0 else "metric-value negative" if net < 0 else "metric-value"
        net_html = f'<strong class="{net_class}">{html.escape(format_signed_cents(net))}</strong>'
    week_help = (
        f"{html.escape(str(register.get('week_label') or ''))}, posted plus planned. "
        "Transfers between your own accounts are not counted."
    )

    account_options = []
    for value, label in FILTER_OPTIONS:
        selected = " selected" if value == account else ""
        account_options.append(
            f'<option value="{html.escape(value, quote=True)}"{selected}>{html.escape(label)}</option>'
        )
    show_options = []
    for value, label in (("all", "All rows"), ("planned", "Planned"), ("posted", "Posted")):
        selected = " selected" if value == show else ""
        show_options.append(
            f'<option value="{html.escape(value, quote=True)}"{selected}>{html.escape(label)}</option>'
        )

    shortfall = int(register.get("due_today_shortfall_cents") or 0)
    shortfall_html = ""
    if shortfall > 0 and not unavailable:
        amount = html.escape(format_plain_cents(shortfall))
        shortfall_html = (
            f'<p class="cash-register-shortfall">Short by {amount} &mdash; '
            f"move {amount} from savings to cover everything due today.</p>"
        )

    if loading:
        body_rows = _loading_rows()
        range_note = "Loading transactions…"
    else:
        body_rows = _render_rows(register)
        count = int(register.get("row_count") or 0)
        noun = "row" if count == 1 else "rows"
        range_note = f"{html.escape(str(register.get('window_label') or ''))} · {count} {noun}"

    table = f"""
      <div class="cash-register-scroll">
        <table class="cash-register-table">
          <caption class="sr-only">Every dollar in and out, newest first</caption>
          <thead>
            <tr>
              <th scope="col">Date</th>
              <th scope="col">Payee / source</th>
              <th scope="col">Account</th>
              <th scope="col">Category</th>
              <th scope="col" class="is-money">Amount</th>
              <th scope="col" class="is-money">Balance after</th>
            </tr>
          </thead>
          <tbody>
            {body_rows}
          </tbody>
        </table>
      </div>
    """

    empty_html = ""
    if not loading and register.get("empty_because") == "no-rows":
        empty_html = """
          <div class="cash-register-empty">
            <h2>No transactions in this window.</h2>
            <p>Connect a bank in Accounts &amp; setup, or ask Fin Bot to add a planned payment.</p>
            <a class="btn btn-secondary" href="/admin/finances/accounts">Accounts &amp; setup</a>
          </div>
        """
        table = ""
    elif not loading and register.get("empty_because") == "filters":
        empty_html = """
          <div class="cash-register-empty">
            <h2>No rows match these filters.</h2>
            <p>Clear the filters to see every account, planned and posted.</p>
            <a class="btn btn-secondary" href="/admin/finances">Show all accounts and rows</a>
          </div>
        """
        table = ""

    body = f"""
    <div class="money-brief cash-register">
      {nav}
      <header class="money-page-header">
        <div>
          <p class="finance-eyebrow">Finance</p>
          <h1>Finances</h1>
          <p class="money-page-subtitle">Every dollar in and out, newest first.</p>
          <p class="cash-register-asof">Balances as of {html.escape(str(register.get("generated_label") or ""))}
            · <a href="/admin/finances/accounts">Accounts &amp; setup</a></p>
        </div>
        {quality}
      </header>
      {''.join(notices)}
      <section class="cash-register-strip" aria-label="This week">
        <article class="metric-card">
          <span class="metric-label">Spendable checking</span>
          {opening_html}
          <p class="metric-note">MACU checking now</p>
        </article>
        <article class="metric-card">
          <span class="metric-label">Money in this week</span>
          {money_in_html}
          <p class="metric-note">Posted plus planned</p>
        </article>
        <article class="metric-card">
          <span class="metric-label">Money out this week</span>
          {money_out_html}
          <p class="metric-note">Posted plus planned</p>
        </article>
        <article class="metric-card">
          <span class="metric-label">Net this week</span>
          {net_html}
          <p class="metric-note">In minus out</p>
        </article>
        <article class="metric-card">
          <span class="metric-label">First negative day</span>
          <strong class="{negative_class}">{html.escape(negative_value)}</strong>
          <p class="metric-note">Projected MACU checking</p>
        </article>
      </section>
      <p class="cash-register-week-help">{week_help}</p>
      {shortfall_html}
      <form class="cash-register-filters" method="get" action="/admin/finances">
        <label>Account
          <select name="account" aria-label="Account">{''.join(account_options)}</select>
        </label>
        <label>Show
          <select name="show" aria-label="Which rows">{''.join(show_options)}</select>
        </label>
        <button class="btn btn-secondary" type="submit">Apply filters</button>
        <p class="cash-register-range">{range_note}</p>
      </form>
      {empty_html}
      {_render_suggestions(register)}
      {_render_last_week(register)}
      {_render_add_bill(register)}
      {table}
      {_undo_toast(register)}
    </div>
    """
    return _page_shell("Finances", "today", body, flash=flash)


def _hidden_fields(register: Mapping[str, Any]) -> str:
    csrf = html.escape(str(register.get("csrf_token") or ""), quote=True)
    account = html.escape(str(register.get("account") or "all"), quote=True)
    show = html.escape(str(register.get("show") or "all"), quote=True)
    return (
        f'<input type="hidden" name="_csrf_token" value="{csrf}">'
        f'<input type="hidden" name="account" value="{account}">'
        f'<input type="hidden" name="show" value="{show}">'
    )


def _render_suggestions(register: Mapping[str, Any]) -> str:
    suggestions = list(register.get("suggestions") or [])
    if not suggestions:
        return ""
    hidden = _hidden_fields(register)
    items = []
    for row in suggestions:
        key = html.escape(str(row.get("key") or ""), quote=True)
        name = html.escape(str(row.get("name") or ""))
        cadence = html.escape(str(row.get("cadence") or ""))
        amount = html.escape(format_plain_cents(int(row.get("amount_cents") or 0)))
        when = html.escape(str(row.get("next_date") or ""), quote=True)
        items.append(
            "<li>"
            f"<span>{name} · about {amount} · {cadence} · next {html.escape(str(row.get('next_date') or ''))}</span>"
            f'<form method="post" action="/admin/finances/register/{key}">{hidden}'
            '<input type="hidden" name="action" value="suggest_add">'
            f'<input type="hidden" name="payee" value="{html.escape(str(row.get("name") or ""), quote=True)}">'
            f'<input type="hidden" name="amount" value="-{int(row.get("amount_cents") or 0) / 100:.2f}">'
            f'<input type="hidden" name="due_date" value="{when}">'
            f'<input type="hidden" name="cadence" value="{html.escape(str(row.get("cadence") or ""), quote=True)}">'
            '<button type="submit">Add to plan</button></form>'
            f'<form method="post" action="/admin/finances/register/{key}">{hidden}'
            '<input type="hidden" name="action" value="suggest_dismiss">'
            '<button type="submit">Dismiss</button></form>'
            "</li>"
        )
    return (
        '<section class="cash-register-panel" aria-label="Suggested repeating bills">'
        "<h2>Suggested repeating bills</h2>"
        "<p>From the last six months of MACU checking. Nothing is added until you choose.</p>"
        f"<ul>{''.join(items)}</ul></section>"
    )


def _render_last_week(register: Mapping[str, Any]) -> str:
    rows = list(register.get("last_week") or [])
    opened = " open" if register.get("last_week_open") else ""
    if rows:
        body = "".join(
            "<li>"
            f"{html.escape(str(row.get('name') or ''))} · {html.escape(str(row.get('date') or ''))}"
            f" · {html.escape(str(row.get('reason') or ''))}"
            "</li>"
            for row in rows
        )
        body = f"<ul>{body}</ul>"
    else:
        body = "<p>Nothing from last week is still unmatched.</p>"
    return (
        f'<details class="cash-register-panel" id="cash-register-last-week"{opened}>'
        "<summary>Last week</summary>"
        "<p>Planned items from last week that never matched a bank charge.</p>"
        f"{body}</details>"
    )


def _render_add_bill(register: Mapping[str, Any]) -> str:
    hidden = _hidden_fields(register)
    today = html.escape(str(register.get("as_of") or ""), quote=True)
    return f"""
      <details class="cash-register-panel">
        <summary>Add a bill</summary>
        <form method="post" action="/admin/finances/register/new" class="cash-register-add">
          {hidden}
          <input type="hidden" name="action" value="add">
          <label>Payee <input name="payee" required maxlength="255"></label>
          <label>Amount <input name="amount" inputmode="decimal" required placeholder="29.00"></label>
          <label>Date <input type="date" name="due_date" value="{today}" required></label>
          <label>Pay link (optional) <input name="pay_url" type="url" placeholder="https://"></label>
          <button class="btn btn-secondary" type="submit">Add to plan</button>
        </form>
      </details>
    """


def _plan_offer(row: Mapping[str, Any], register: Mapping[str, Any]) -> str:
    if not row.get("offer_plan"):
        return ""
    hidden = _hidden_fields(register)
    event_id = html.escape(str(row.get("id") or ""), quote=True)
    action = f"/admin/finances/register/{event_id}"
    return (
        '<div class="cash-register-plan-offer">'
        f'<form method="post" action="{action}">{hidden}'
        '<input type="hidden" name="action" value="plan_once">'
        '<button type="submit">Add to plan</button></form>'
        f'<form method="post" action="{action}">{hidden}'
        '<input type="hidden" name="action" value="plan_repeat">'
        '<button type="submit">Add as repeating</button></form>'
        "</div>"
    )


def _undo_toast(register: Mapping[str, Any]) -> str:
    token = str(register.get("undo_token") or "").strip()
    if not token:
        return ""
    csrf = html.escape(str(register.get("csrf_token") or ""), quote=True)
    account = html.escape(str(register.get("account") or "all"), quote=True)
    show = html.escape(str(register.get("show") or "all"), quote=True)
    return f"""
      <form class="cash-register-toast" method="post" action="/admin/finances/register-undo">
        <span>Change saved.</span>
        <input type="hidden" name="_csrf_token" value="{csrf}">
        <input type="hidden" name="undo" value="{html.escape(token, quote=True)}">
        <input type="hidden" name="account" value="{account}">
        <input type="hidden" name="show" value="{show}">
        <button type="submit">Undo</button>
      </form>
    """


def _loading_rows() -> str:
    cells = []
    for _ in range(5):
        cells.append(
            '<tr class="cash-register-skeleton" aria-hidden="true">'
            '<td colspan="6"><span></span></td></tr>'
        )
    return "".join(cells)


def _render_rows(register: Mapping[str, Any]) -> str:
    parts: list[str] = []
    for row in register.get("rows") or []:
        kind = row.get("kind")
        if kind == "today":
            day = date.fromisoformat(str(row.get("date")))
            parts.append(
                '<tr class="cash-register-today" id="cash-register-today">'
                '<td colspan="6">TODAY — '
                f'{html.escape(_weekday_date(day))}. '
                "Planned rows above, posted rows below.</td></tr>"
            )
            continue
        if kind == "flag":
            day = date.fromisoformat(str(row.get("date")))
            balance = format_balance_cents(int(row.get("balance_cents") or 0))
            parts.append(
                '<tr class="cash-register-flag" id="cash-register-flag">'
                '<td colspan="6">'
                '<div class="cash-register-flag-inner">'
                '<strong>First day the projected checking balance goes negative: '
                f'{html.escape(_weekday_date(day))}</strong>'
                f'<span class="cash-register-flag-balance">{html.escape(balance)}</span>'
                "</div></td></tr>"
            )
            continue
        parts.append(_render_item(row, register))
    return "".join(parts)


def _action_bar(row: Mapping[str, Any], register: Mapping[str, Any]) -> str:
    if not row.get("editable"):
        return ""
    csrf = html.escape(str(register.get("csrf_token") or ""), quote=True)
    account = html.escape(str(register.get("account") or "all"), quote=True)
    show = html.escape(str(register.get("show") or "all"), quote=True)
    event_id = html.escape(str(row.get("id") or ""), quote=True)
    action = f"/admin/finances/register/{event_id}"
    hidden = (
        f'<input type="hidden" name="_csrf_token" value="{csrf}">'
        f'<input type="hidden" name="account" value="{account}">'
        f'<input type="hidden" name="show" value="{show}">'
    )
    pay_url = str(row.get("pay_url") or "")
    pay_link = (
        f'<a href="{html.escape(pay_url, quote=True)}" rel="noopener noreferrer">Pay early</a>'
        if pay_url else '<span class="cash-register-action-muted">Pay early needs a saved link</span>'
    )
    amount = f"{int(row.get('signed_cents') or 0) / 100:.2f}"
    when = html.escape(str(row.get("date") or ""), quote=True)
    note = html.escape(str(row.get("note") or ""), quote=True)
    link_value = html.escape(pay_url, quote=True)
    return f"""
      <details class="cash-register-actions">
        <summary>Actions</summary>
        <div>
          {pay_link}
          <form method="post" action="{action}">{hidden}<input type="hidden" name="action" value="paid"><button type="submit">Mark paid</button></form>
          <form method="post" action="{action}">{hidden}<input type="hidden" name="action" value="skipped"><button type="submit">Skip</button></form>
          <form method="post" action="{action}">{hidden}<input type="hidden" name="action" value="edit">
            <label>Amount <input name="amount" inputmode="decimal" value="{html.escape(amount, quote=True)}"></label>
            <label>Date <input type="date" name="due_date" value="{when}"></label>
            <label>Pay link (optional) <input name="pay_url" type="url" value="{link_value}" placeholder="https://"></label>
            <button type="submit">Save amount and date</button>
          </form>
          <form method="post" action="{action}">{hidden}<input type="hidden" name="action" value="note">
            <label>Note <input name="note" value="{note}" maxlength="500"></label>
            <button type="submit">Add note</button>
          </form>
        </div>
      </details>
    """


def _render_item(row: Mapping[str, Any], register: Mapping[str, Any] | None = None) -> str:
    if register is None:
        register = {}
    day = date.fromisoformat(str(row.get("date")))
    state = str(row.get("display_state") or "planned")
    state_bits = [state]
    if row.get("also_late"):
        state_bits.append("late")
    late_reason = str(row.get("late_reason") or "")
    status_html = " ".join(
        f'<span class="status-pill {_status_class(bit)}" title="{html.escape(late_reason, quote=True)}">{html.escape(bit)}</span>'
        if bit == "late" and late_reason else
        f'<span class="status-pill {_status_class(bit)}">{html.escape(bit)}</span>'
        for bit in state_bits
    )
    date_html = f'{html.escape(_weekday_date(day))} · {status_html}'
    note = str(row.get("note") or "").strip()
    note_html = f'<span class="cash-register-note">{html.escape(note)}</span>' if note else ""
    transfer_html = (
        '<span class="status-pill status-planned">Transfer (not counted)</span>'
        if row.get("is_transfer") else ""
    )
    manual_html = (
        '<span class="status-pill status-posted">manual</span>'
        if row.get("manual") else ""
    )
    signed = int(row.get("signed_cents") or 0)
    balance = row.get("balance_cents")
    balance_html = "—" if balance is None else format_balance_cents(int(balance))
    balance_class = "cash-register-money is-zero"
    if balance is not None and int(balance) < 0:
        balance_class = "cash-register-money is-out"
    elif balance is not None:
        balance_class = "cash-register-money"
    planned_class = " is-planned" if row.get("slice") == "planned" else ""
    direction = " is-in" if signed > 0 else " is-out" if signed < 0 else ""
    return (
        f'<tr class="cash-register-row{planned_class}{direction}" tabindex="0">'
        f'<td data-label="Date"><span class="cash-register-value">{date_html}</span></td>'
        f'<td data-label="Payee / source"><span class="cash-register-value">'
        f'<span class="cash-register-payee">{html.escape(str(row.get("name") or ""))}</span>'
        f'{note_html}{transfer_html}{_action_bar(row, register)}{_plan_offer(row, register)}</span></td>'
        f'<td data-label="Account"><span class="cash-register-value cash-register-account">'
        f'{html.escape(str(row.get("account_label") or "Other connected"))} {manual_html}</span></td>'
        f'<td data-label="Category"><span class="cash-register-value">{html.escape(str(row.get("category") or ""))}</span></td>'
        f'<td data-label="Amount" class="{_money_class(signed)}"><span class="cash-register-value">{html.escape(format_signed_cents(signed))}</span></td>'
        f'<td data-label="Balance after" class="{balance_class}"><span class="cash-register-value">{html.escape(balance_html)}</span></td>'
        "</tr>"
    )
