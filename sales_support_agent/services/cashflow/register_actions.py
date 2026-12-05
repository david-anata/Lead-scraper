"""Edits a person makes from the Today register.

Only planned rows that Fin Bot or an operator entered can change.
Posted bank rows are refused.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any, Optional

from sqlalchemy import text

EDITABLE_SOURCES = frozenset({"finbot", "manual"})


class RegisterActionError(Exception):
    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _previous(row: dict[str, Any]) -> dict[str, str]:
    due = row.get("due_date")
    due_text = due.isoformat()[:10] if hasattr(due, "isoformat") else str(due or "")[:10]
    amount = abs(int(row.get("amount_cents") or 0))
    if str(row.get("event_type") or "") == "outflow":
        amount = -amount
    return {
        "id": str(row["id"]),
        "status": str(row.get("status") or "planned"),
        "amount_cents": str(amount),
        "due_date": due_text,
        "note": str(row.get("finbot_note") or ""),
    }


def apply_register_action(
    event_id: str,
    *,
    action: str,
    amount_cents: Optional[int] = None,
    due_date: Optional[str] = None,
    note: Optional[str] = None,
    status: Optional[str] = None,
    pay_url: Optional[str] = None,
) -> dict[str, str]:
    """Apply one list action and return the previous values for undo."""
    from sales_support_agent.models.database import get_engine

    action = str(action or "").strip().lower()
    if action not in {"paid", "skipped", "edit", "note", "undo"}:
        raise RegisterActionError("That action is not available.")
    with get_engine().begin() as connection:
        from sales_support_agent.models.database import (
            cash_event_columns,
            overlay_stashed_cash_fields,
            select_existing_cash_columns,
        )

        columns = select_existing_cash_columns(connection, [
            "id", "source", "record_kind", "status", "amount_cents", "event_type",
            "due_date", "finbot_note", "notes",
        ])
        found = connection.execute(
            text(f"SELECT {', '.join(columns)} FROM cash_events WHERE id = :id"),
            {"id": event_id},
        ).fetchone()
        if found is None:
            raise RegisterActionError("That row is no longer on the list.")
        row = overlay_stashed_cash_fields(dict(found._mapping))
        present = cash_event_columns(connection)
        source = str(row.get("source") or "")
        if source not in EDITABLE_SOURCES or str(row.get("record_kind") or "") == "transaction":
            raise RegisterActionError("Posted bank rows cannot be changed from this list.")
        previous = _previous(row)
        sets = ["updated_at = :now"]
        params: dict[str, Any] = {"id": event_id, "now": _now()}
        if action == "paid":
            sets.append("status = 'paid'")
        elif action == "skipped":
            sets.append("status = 'cancelled'")
        elif action == "note":
            human = str(note or "")[:2000]
            params["note"] = human
            if "finbot_note" in present:
                sets.append("finbot_note = :note")
                sets.append("notes = :note")
            else:
                from sales_support_agent.models.database import merge_stashed_cash_fields

                params["note"] = merge_stashed_cash_fields(row.get("notes"), {"finbot_note": human})
                sets.append("notes = :note")
        elif action in {"edit", "undo"}:
            if amount_cents is None or not due_date:
                raise RegisterActionError("Amount and date are both required.")
            try:
                when = date.fromisoformat(str(due_date)[:10])
            except ValueError as exc:
                raise RegisterActionError("Use a real date.") from exc
            signed = int(amount_cents)
            sets.extend([
                "amount_cents = :amount_cents",
                "event_type = :event_type",
                "due_date = :due_date",
            ])
            params.update({
                "amount_cents": abs(signed),
                "event_type": "inflow" if signed > 0 else "outflow",
                "due_date": when.isoformat(),
            })
            if action == "undo":
                restored = str(status or "planned")
                if restored not in {"planned", "pending", "paid", "cancelled"}:
                    restored = "planned"
                sets.append("status = :status")
                if "finbot_note" in present:
                    sets.append("finbot_note = :note")
                sets.append("notes = :note")
                params["status"] = restored
                params["note"] = str(note or "")[:2000]
        connection.execute(
            text(
                f"""
                UPDATE cash_events
                SET {", ".join(sets)}
                WHERE id = :id AND source IN ('finbot', 'manual')
                """
            ),
            params,
        )
        if action == "edit" and pay_url is not None:
            from sales_support_agent.services.cashflow.register_plan import _save_link

            _save_link(connection, event_id, str(pay_url or "").strip(), None)
    return previous
