"""Suggestions and plan writes for the Today register.

Nothing in this module is added on its own. A person, or Fin Bot, chooses.
Opening the page does not write a planned-to-posted match: that would change
live finance rows just by looking at them. Fin Bot's upsert still links a
match when it saves a planned item.
"""

from __future__ import annotations

import hashlib
import json
import statistics
from datetime import date, datetime, timedelta, timezone
from typing import Any, Mapping, Optional, Sequence
from uuid import uuid4

from sqlalchemy import text

from sales_support_agent.services.cashflow.register_actions import RegisterActionError
from sales_support_agent.services.cashflow.register_match import (
    MATCH_WINDOW_DAYS,
    _amounts_within_tolerance,
    _notes,
    payees_similar,
)
from sales_support_agent.services.cashflow.transfers import is_internal_transfer

LOOKBACK_DAYS = 183
MIN_OCCURRENCES = 3
MIN_SPAN_DAYS = 60
_CADENCES = (
    ("weekly", 7, 2),
    ("biweekly", 14, 3),
    ("monthly", 30, 6),
    ("quarterly", 91, 12),
)
_OPEN_PLAN_STATUSES = {"planned", "pending", "overdue"}
DISMISS_ACTION = "register_suggestion_dismissed"
CHARGE_PLANNED_ACTION = "register_charge_planned"


def encode_notes(existing: Any, text_note: Optional[str], pay_url: Optional[str]) -> str:
    """Keep a pay link in the notes column the ledger already has.

    Plain notes stay plain when there is no link. A link, or notes that are
    already JSON, is stored as JSON with ``text`` and ``pay_url``.
    """
    document = _notes(existing)
    plain = ""
    if not document:
        raw = str(existing or "").strip()
        plain = "" if raw.startswith("{") else raw
    note = plain if text_note is None else str(text_note)
    link = str(document.get("pay_url") or "") if pay_url is None else str(pay_url).strip()
    if link:
        _require_link(link)
    extras = {key: value for key, value in document.items() if key not in {"text", "pay_url"}}
    if link or extras:
        payload = dict(extras)
        payload["text"] = note
        payload["pay_url"] = link
        return json.dumps(payload)
    return note


def read_pay_url(row: Mapping[str, Any] | Any) -> str:
    """The saved pay link, from its column or from notes when that column is absent."""
    if isinstance(row, Mapping):
        direct = str(row.get("pay_url") or "").strip()
        if direct:
            return direct
        notes = row.get("notes")
    else:
        notes = row
    return str(_notes(notes).get("pay_url") or "").strip()


def read_note_text(row: Mapping[str, Any]) -> str:
    """The human note, never the raw JSON wrapper."""
    direct = str(row.get("finbot_note") or "").strip()
    if direct:
        return direct
    document = _notes(row.get("notes"))
    if document:
        return str(document.get("text") or "").strip()
    raw = str(row.get("notes") or "").strip()
    return "" if raw.startswith("{") else raw


def _require_link(value: str) -> str:
    link = str(value or "").strip()
    if not link:
        return ""
    if len(link) > 500 or not link.startswith(("https://", "http://")):
        raise RegisterActionError("Pay link must be an http(s) link.")
    return link


def _as_date(value: Any) -> Optional[date]:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text_value = str(value or "")[:10]
    try:
        return date.fromisoformat(text_value)
    except ValueError:
        return None


def _dollar_gap(cents: int) -> str:
    gap = abs(int(cents))
    if gap % 100 == 0:
        return f"${gap // 100}"
    return f"${gap / 100:.2f}"


def previous_week(today: date) -> tuple[date, date]:
    """Monday through Sunday of the week before ``today``."""
    this_monday = today - timedelta(days=today.weekday())
    start = this_monday - timedelta(days=7)
    return start, this_monday - timedelta(days=1)


def suggest_repeating_bills(
    charges: Sequence[Mapping[str, Any]],
    planned: Sequence[Mapping[str, Any]],
    *,
    as_of: date,
    dismissed: Optional[set[str]] = None,
) -> list[dict[str, Any]]:
    """MACU checking charges from the last six months that look like a bill.

    Same payee, a similar amount, and a regular gap. Already-planned bills and
    dismissed suggestions are left out. Nothing is written.
    """
    start = as_of - timedelta(days=LOOKBACK_DAYS)
    usable: list[dict[str, Any]] = []
    for row in charges:
        when = _as_date(row.get("date") or row.get("due_date"))
        if when is None or when < start or when > as_of:
            continue
        if str(row.get("event_type") or "outflow") != "outflow":
            continue
        if str(row.get("account_key") or "") != "MACU":
            continue
        if is_internal_transfer(row):
            continue
        amount = abs(int(row.get("signed_cents") if row.get("signed_cents") is not None else row.get("amount_cents") or 0))
        if amount <= 0:
            continue
        name = str(row.get("name") or row.get("vendor_or_customer") or "").strip()
        if len(name) < 3:
            continue
        usable.append({"name": name, "amount": amount, "date": when})

    groups: list[list[dict[str, Any]]] = []
    for charge in sorted(usable, key=lambda item: (item["date"], item["name"])):
        placed = False
        for group in groups:
            sample = group[0]
            if payees_similar(charge["name"], sample["name"]) and _amounts_within_tolerance(charge["amount"], sample["amount"]):
                group.append(charge)
                placed = True
                break
        if not placed:
            groups.append([charge])

    skipped = dismissed or set()
    suggestions: list[dict[str, Any]] = []
    for group in groups:
        suggestion = _suggestion_from_group(group, planned, as_of=as_of)
        if suggestion is None or suggestion["key"] in skipped:
            continue
        suggestions.append(suggestion)
    suggestions.sort(key=lambda item: (-item["amount_cents"], item["name"]))
    return suggestions


def _suggestion_from_group(
    group: Sequence[Mapping[str, Any]],
    planned: Sequence[Mapping[str, Any]],
    *,
    as_of: date,
) -> Optional[dict[str, Any]]:
    dates = sorted({row["date"] for row in group})
    if len(dates) < MIN_OCCURRENCES or (dates[-1] - dates[0]).days < MIN_SPAN_DAYS:
        return None
    gaps = [(later - earlier).days for earlier, later in zip(dates, dates[1:])]
    median_gap = statistics.median(gaps)
    cadence = ""
    step = 0
    for name, target, slack in _CADENCES:
        if abs(median_gap - target) > slack:
            continue
        if any(abs(gap - target) > slack * 2 for gap in gaps):
            continue
        cadence = name
        step = target
        break
    if not cadence:
        return None
    amounts = [int(row["amount"]) for row in group]
    amount = int(statistics.median(amounts))
    names = [str(row["name"]) for row in group]
    label = max(set(names), key=names.count)
    if _already_planned(label, amount, planned):
        return None
    next_day = dates[-1] + timedelta(days=step)
    while next_day < as_of:
        next_day += timedelta(days=step)
    key = hashlib.sha256(f"{label.lower()}|{cadence}".encode()).hexdigest()[:16]
    return {
        "key": key,
        "name": label,
        "amount_cents": amount,
        "cadence": cadence,
        "last_date": dates[-1].isoformat(),
        "next_date": next_day.isoformat(),
        "count": len(dates),
    }


def _already_planned(name: str, amount: int, planned: Sequence[Mapping[str, Any]]) -> bool:
    for row in planned:
        status = str(row.get("status") or "planned")
        if status not in _OPEN_PLAN_STATUSES and status not in {"", "planned"}:
            if status in {"cancelled", "paid", "matched", "posted"}:
                continue
        if str(row.get("event_type") or "outflow") not in {"", "outflow"}:
            continue
        planned_amount = abs(int(row.get("signed_cents") if "signed_cents" in row else row.get("amount_cents") or 0))
        planned_name = str(row.get("name") or "")
        if payees_similar(name, planned_name) and _amounts_within_tolerance(amount, planned_amount):
            return True
    return False


def unmatched_reason(
    planned: Mapping[str, Any],
    posted: Sequence[Mapping[str, Any]],
) -> Optional[str]:
    """Why a planned item has no posted twin, or None when one matches."""
    from sales_support_agent.services.cashflow.register_match import matching_posted_row

    if planned.get("matched_to_id"):
        return None
    if matching_posted_row(planned, posted) is not None:
        return None
    planned_day = planned.get("date")
    if not isinstance(planned_day, date):
        return "No matching charge"
    direction = int(planned.get("signed_cents") or 0)
    amount = abs(direction)
    similar = []
    for row in posted:
        posted_day = row.get("date")
        if not isinstance(posted_day, date):
            continue
        if (direction < 0) != (int(row.get("signed_cents") or 0) < 0):
            continue
        if not payees_similar(str(planned.get("name") or ""), str(row.get("name") or "")):
            continue
        similar.append(row)
    if not similar:
        return "No matching charge"
    in_window = [row for row in similar if abs((row["date"] - planned_day).days) <= MATCH_WINDOW_DAYS]
    close_amounts = [row for row in in_window if _amounts_within_tolerance(amount, abs(int(row.get("signed_cents") or 0)))]
    if in_window and not close_amounts:
        closest = min(in_window, key=lambda row: abs(abs(int(row.get("signed_cents") or 0)) - amount))
        gap = abs(abs(int(closest.get("signed_cents") or 0)) - amount)
        return f"Amount differs by {_dollar_gap(gap)}"
    dated = [
        row for row in similar
        if _amounts_within_tolerance(amount, abs(int(row.get("signed_cents") or 0)))
        and abs((row["date"] - planned_day).days) > MATCH_WINDOW_DAYS
    ]
    if dated:
        return "Date outside window"
    return "No matching charge"


def last_week_unmatched(
    planned: Sequence[Mapping[str, Any]],
    posted: Sequence[Mapping[str, Any]],
    *,
    as_of: date,
) -> list[dict[str, Any]]:
    """Last week's planned items that never met a bank charge, with the reason."""
    start, end = previous_week(as_of)
    rows: list[dict[str, Any]] = []
    for item in planned:
        when = item.get("date")
        if not isinstance(when, date) or when < start or when > end:
            continue
        if item.get("slice") not in {None, "planned"}:
            continue
        status = str(item.get("status") or "planned")
        if status in {"cancelled", "paid", "matched"}:
            continue
        reason = unmatched_reason(item, posted)
        if reason is None:
            continue
        rows.append({
            "id": str(item.get("id") or ""),
            "name": str(item.get("name") or ""),
            "date": when.isoformat(),
            "signed_cents": int(item.get("signed_cents") or 0),
            "reason": reason,
        })
    rows.sort(key=lambda item: (item["date"], item["name"]))
    return rows


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _audit(connection: Any, *, action: str, entity_id: str) -> None:
    try:
        nested = connection.begin_nested()
        try:
            connection.execute(
                text(
                    """
                    INSERT INTO finance_action_audit (
                        id, scope_key, action_type, entity_type, entity_id, actor,
                        idempotency_key, evidence_json, created_at
                    ) VALUES (
                        :id, 'default', :action, 'cash_event', :entity_id, 'register',
                        :idempotency_key, :evidence, :now
                    )
                    """
                ),
                {
                    "id": str(uuid4()),
                    "action": action,
                    "entity_id": entity_id,
                    "idempotency_key": f"{action}:{entity_id}"[:128],
                    "evidence": "{}",
                    "now": _now(),
                },
            )
            nested.commit()
        except Exception:
            nested.rollback()
            raise
    except Exception as exc:
        if "unique" not in str(exc).lower():
            raise


def _insert_planned(connection: Any, **kwargs: Any) -> None:
    from sales_support_agent.models.database import insert_cash_event

    notes = encode_notes(kwargs.get("notes"), kwargs.get("finbot_note") or "", kwargs.get("pay_url") or "")
    kwargs["notes"] = notes
    try:
        nested = connection.begin_nested()
        try:
            insert_cash_event(connection, **kwargs)
            nested.commit()
        except Exception:
            nested.rollback()
            raise
    except Exception as exc:
        if "pay_url" not in str(exc).lower():
            raise
        insert_cash_event(connection, include_pay_url=False, **kwargs)


def _save_link(connection: Any, event_id: str, pay_url: str, note: Optional[str] = None) -> None:
    found = connection.execute(
        text("SELECT notes, finbot_note FROM cash_events WHERE id = :id"),
        {"id": event_id},
    ).fetchone()
    if found is None:
        raise RegisterActionError("That row is no longer on the list.")
    current = dict(found._mapping)
    human = read_note_text(current) if note is None else note
    encoded = encode_notes(current.get("notes"), human, pay_url)
    params = {"id": event_id, "notes": encoded, "note": human, "pay_url": pay_url, "now": _now()}
    try:
        nested = connection.begin_nested()
        try:
            connection.execute(
                text(
                    """
                    UPDATE cash_events
                    SET notes = :notes, finbot_note = :note, pay_url = :pay_url, updated_at = :now
                    WHERE id = :id AND source IN ('finbot', 'manual')
                    """
                ),
                params,
            )
            nested.commit()
        except Exception:
            nested.rollback()
            raise
    except Exception as exc:
        if "pay_url" not in str(exc).lower() and "finbot_note" not in str(exc).lower():
            raise
        connection.execute(
            text(
                """
                UPDATE cash_events
                SET notes = :notes, updated_at = :now
                WHERE id = :id AND source IN ('finbot', 'manual')
                """
            ),
            params,
        )


def apply_plan_action(
    event_id: str,
    *,
    action: str,
    payee: str = "",
    amount_cents: Optional[int] = None,
    due_date: str = "",
    pay_url: str = "",
    cadence: str = "",
    note: str = "",
) -> str:
    """Add, dismiss, or attach a pay link. Posted bank rows are not edited."""
    from sales_support_agent.models.database import get_engine

    action = str(action or "").strip().lower()
    link = _require_link(pay_url)
    with get_engine().begin() as connection:
        if action == "suggest_dismiss":
            key = str(event_id or "").strip()
            if not key:
                raise RegisterActionError("That suggestion is no longer listed.")
            _audit(connection, action=DISMISS_ACTION, entity_id=key)
            return key
        if action == "add":
            return _create_bill(
                connection,
                source_id=f"register:manual:{uuid4().hex}",
                payee=payee,
                amount_cents=amount_cents,
                due_date=due_date,
                pay_url=link,
                cadence="",
                origin="manual",
                note=note,
            )
        if action == "suggest_add":
            return _create_bill(
                connection,
                source_id=f"register:suggest:{event_id}",
                payee=payee,
                amount_cents=amount_cents,
                due_date=due_date,
                pay_url=link,
                cadence=cadence or "monthly",
                origin="inferred",
                note=note or "Suggested from MACU checking history.",
            )
        if action in {"plan_once", "plan_repeat"}:
            return _plan_from_charge(connection, event_id, repeating=action == "plan_repeat", pay_url=link)
        if action == "pay_link":
            _save_link(connection, event_id, link, note or None)
            return event_id
    raise RegisterActionError("That action is not available.")


def _create_bill(
    connection: Any,
    *,
    source_id: str,
    payee: str,
    amount_cents: Optional[int],
    due_date: str,
    pay_url: str,
    cadence: str,
    origin: str,
    note: str,
) -> str:
    name = str(payee or "").strip()
    if not name:
        raise RegisterActionError("Payee is required.")
    if amount_cents is None:
        raise RegisterActionError("Amount is required.")
    try:
        when = date.fromisoformat(str(due_date)[:10])
    except ValueError as exc:
        raise RegisterActionError("Use a real date.") from exc
    signed = int(amount_cents)
    if signed == 0:
        raise RegisterActionError("Amount is required.")
    existing = connection.execute(
        text("SELECT id FROM cash_events WHERE source = 'finbot' AND source_id = :source_id"),
        {"source_id": source_id},
    ).fetchone()
    now = _now()
    if existing is not None:
        event_id = str(existing._mapping["id"])
        _save_link(connection, event_id, pay_url, note)
        return event_id
    event_id = str(uuid4())
    _insert_planned(
        connection,
        id=event_id,
        source="finbot",
        source_id=source_id,
        record_kind="obligation",
        event_type="inflow" if signed > 0 else "outflow",
        category="other",
        name=name[:255],
        vendor_or_customer=name[:255],
        amount_cents=abs(signed),
        due_date=when,
        status="planned",
        confidence="estimated",
        notes=note,
        account_key="MACU",
        certainty="likely",
        origin=origin,
        finbot_note=note,
        pay_url=pay_url,
        recurring_rule=cadence[:64],
        created_at=now,
        updated_at=now,
    )
    return event_id


def _plan_from_charge(connection: Any, event_id: str, *, repeating: bool, pay_url: str) -> str:
    from sales_support_agent.models.database import (
        overlay_stashed_cash_fields,
        select_existing_cash_columns,
    )

    columns = select_existing_cash_columns(connection, [
        "id", "source", "record_kind", "event_type", "name", "vendor_or_customer",
        "amount_cents", "due_date", "effective_date", "category", "account_key", "notes",
    ])
    found = connection.execute(
        text(f"SELECT {', '.join(columns)} FROM cash_events WHERE id = :id"),
        {"id": event_id},
    ).fetchone()
    if found is None:
        raise RegisterActionError("That charge is no longer on the list.")
    row = overlay_stashed_cash_fields(dict(found._mapping))
    if str(row.get("record_kind") or "") == "obligation" or str(row.get("source") or "") in {"finbot", "manual"}:
        raise RegisterActionError("That row is already a planned item.")
    if str(row.get("event_type") or "") != "outflow":
        raise RegisterActionError("Only a bank charge can be added to the plan.")
    when = _as_date(row.get("due_date")) or _as_date(row.get("effective_date"))
    if when is None:
        raise RegisterActionError("That charge has no date.")
    name = str(row.get("name") or row.get("vendor_or_customer") or "Bank charge").strip()
    next_day = when + timedelta(days=30)
    kind = "repeat" if repeating else "once"
    source_id = f"register:charge:{event_id}:{kind}"
    created = _create_bill(
        connection,
        source_id=source_id,
        payee=name,
        amount_cents=-abs(int(row.get("amount_cents") or 0)),
        due_date=next_day.isoformat(),
        pay_url=pay_url,
        cadence="monthly" if repeating else "",
        origin="inferred" if repeating else "manual",
        note=f"Added from the {when.isoformat()} bank charge.",
    )
    if str(row.get("account_key") or "") and str(row.get("account_key")) != "MACU":
        try:
            nested = connection.begin_nested()
            connection.execute(
                text("UPDATE cash_events SET account_key = :account_key WHERE id = :id AND source = 'finbot'"),
                {"account_key": row.get("account_key"), "id": created},
            )
            nested.commit()
        except Exception:
            nested.rollback()
    _audit(connection, action=CHARGE_PLANNED_ACTION, entity_id=str(row["id"]))
    return created


def load_plan_context(as_of: date) -> dict[str, Any]:
    """History and dismissals the Today page needs. Empty when the read fails."""
    from sales_support_agent.models.database import get_engine
    from sales_support_agent.services.cashflow.register_match import infer_account_key

    start = (as_of - timedelta(days=LOOKBACK_DAYS)).isoformat()
    try:
        with get_engine().connect() as connection:
            from sales_support_agent.models.database import select_existing_cash_columns

            columns = select_existing_cash_columns(connection, [
                "id", "source", "name", "description", "vendor_or_customer", "category",
                "amount_cents", "due_date", "effective_date", "event_type", "status",
                "account_key", "notes",
            ])
            fetched = connection.execute(
                text(
                    f"""
                    SELECT {", ".join(columns)}
                    FROM cash_events
                    WHERE event_type = 'outflow'
                      AND status IN ('posted', 'matched', 'pending')
                      AND COALESCE(due_date, effective_date) >= :start
                    """
                ),
                {"start": start},
            ).fetchall()
            planned = connection.execute(
                text(
                    """
                    SELECT id, name, amount_cents, event_type, status, source
                    FROM cash_events
                    WHERE source IN ('finbot', 'manual', 'recurring')
                      AND status IN ('planned', 'pending', 'overdue')
                      AND event_type = 'outflow'
                    """
                )
            ).fetchall()
            try:
                dismissed_rows = connection.execute(
                    text(
                        """
                        SELECT entity_id FROM finance_action_audit
                        WHERE action_type = :action
                        """
                    ),
                    {"action": DISMISS_ACTION},
                ).fetchall()
                acknowledged_rows = connection.execute(
                    text(
                        """
                        SELECT entity_id FROM finance_action_audit
                        WHERE action_type = :action
                        """
                    ),
                    {"action": CHARGE_PLANNED_ACTION},
                ).fetchall()
            except Exception:
                dismissed_rows = []
                acknowledged_rows = []
    except Exception:
        return {"history": [], "open_plans": [], "dismissed": set(), "acknowledged": set()}

    history = []
    for row in fetched:
        item = dict(row._mapping)
        item["account_key"] = infer_account_key(item) or str(item.get("account_key") or "")
        item["date"] = _as_date(item.get("due_date")) or _as_date(item.get("effective_date"))
        item["signed_cents"] = -abs(int(item.get("amount_cents") or 0))
        history.append(item)
    return {
        "history": history,
        "open_plans": [dict(row._mapping) for row in planned],
        "dismissed": {str(row._mapping["entity_id"]) for row in dismissed_rows},
        "acknowledged": {str(row._mapping["entity_id"]) for row in acknowledged_rows},
    }
