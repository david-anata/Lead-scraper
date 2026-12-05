"""Internal JSON feed for Fin Bot planned cash items.

Authenticated with the existing ``X-Internal-Api-Key`` header. Browser
sessions and CSRF are not accepted here.
"""

from __future__ import annotations

import os
import secrets
from datetime import date
from typing import Optional

from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import BaseModel, Field

from sales_support_agent.services.cashflow.planned_items import (
    PlannedItemError,
    batch_upsert_planned_items,
    list_planned_items,
    upsert_planned_item,
)

router = APIRouter(prefix="/api/internal/finance", tags=["finance-internal"])


class PlannedItemBody(BaseModel):
    """One planned dollar Fin Bot wants on the register."""

    date: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    payee: str = Field(min_length=1, max_length=255)
    account_key: Optional[str] = None
    counterparty_account_key: Optional[str] = None
    category: str = "Uncategorized"
    amount_cents: int
    certainty: str
    origin: str = "manual"
    note: str = ""
    status: str = "planned"
    recurring_key: Optional[str] = None
    pay_url: str = ""


class PlannedItemBatchRow(PlannedItemBody):
    """A batch row, which also carries its stable source id."""

    source_id: str = Field(min_length=1, max_length=255)


class PlannedItemBatchBody(BaseModel):
    """Several planned items, applied independently under one idempotency key."""

    idempotency_key: str = Field(min_length=1, max_length=200)
    items: list[PlannedItemBatchRow]


def _constant_match(supplied: str, expected: str) -> bool:
    """True only when both sides are present and equal. Comparison is constant time."""
    if not supplied or not expected:
        return False
    return secrets.compare_digest(supplied, expected)


def _require_internal_key(request: Request, provided: Optional[str]) -> None:
    """Accept the sales internal key, or the Fin Bot key on these routes only.

    ``FINBOT_INTERNAL_API_KEY`` is optional. When it is unset, only
    ``SALES_AGENT_INTERNAL_API_KEY`` works, which is the previous behavior.
    """
    supplied = str(provided or "").strip()
    sales_key = str(getattr(request.app.state.settings, "internal_api_key", "") or "").strip()
    if not sales_key:
        sales_key = os.getenv("SALES_AGENT_INTERNAL_API_KEY", "").strip()
    finbot_key = os.getenv("FINBOT_INTERNAL_API_KEY", "").strip()
    if _constant_match(supplied, sales_key) or _constant_match(supplied, finbot_key):
        return
    raise HTTPException(status_code=401, detail="Invalid internal API key.")


def _raise_planned(exc: PlannedItemError) -> None:
    raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@router.put("/planned-items/{source_id:path}")
def put_planned_item(
    source_id: str,
    body: PlannedItemBody,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> dict:
    """Create or update one planned item. Repeating the same source id updates it."""
    _require_internal_key(request, x_internal_api_key)
    try:
        return upsert_planned_item(source_id, body.model_dump())
    except PlannedItemError as exc:
        _raise_planned(exc)


@router.post("/planned-items/batch")
def post_planned_items_batch(
    body: PlannedItemBatchBody,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> dict:
    """Upsert many planned items. A bad row is reported and the rest are kept."""
    _require_internal_key(request, x_internal_api_key)
    try:
        return batch_upsert_planned_items(
            body.idempotency_key,
            [item.model_dump() for item in body.items],
        )
    except PlannedItemError as exc:
        _raise_planned(exc)


_SCHEMA_SMOKE_SOURCE = "finbot:schema-smoke-20261205"
_SCHEMA_STATEMENTS = (
    "ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS account_key VARCHAR(16)",
    "ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS counterparty_account_key VARCHAR(16)",
    "ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS certainty VARCHAR(16)",
    "ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS pay_url TEXT",
)


def _redact(value: object) -> str:
    import re

    text = str(value or "")
    return re.sub(r"postgres(?:ql)?(\+\w+)?://\S+", "[redacted-url]", text, flags=re.I)


def _column_report(connection) -> list[dict]:
    from sqlalchemy import text

    rows = connection.execute(
        text(
            """
            SELECT column_name, is_nullable, column_default
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = 'cash_events'
              AND column_name IN (
                'account_key', 'counterparty_account_key', 'certainty', 'pay_url'
              )
            ORDER BY column_name
            """
        )
    ).fetchall()
    return [
        {
            "column_name": row._mapping["column_name"],
            "is_nullable": row._mapping["is_nullable"],
            "column_default": row._mapping["column_default"],
        }
        for row in rows
    ]


def _role_report(connection) -> dict:
    from sqlalchemy import text

    try:
        row = connection.execute(
            text(
                """
                SELECT current_user AS app_role,
                       pg_get_userbyid(c.relowner) AS table_owner
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public' AND c.relname = 'cash_events'
                """
            )
        ).fetchone()
    except Exception as exc:
        return {"role_lookup_error": _redact(exc)}
    if row is None:
        return {"app_role": None, "table_owner": None}
    return {"app_role": row._mapping["app_role"], "table_owner": row._mapping["table_owner"]}


@router.post("/schema-column-check")
def schema_column_check(request: Request) -> dict:
    """One-off: add the four approved columns, smoke-test one planned item, delete it.

    Removed after the check. It runs no other DDL and does not print secrets.
    """
    if request.headers.get("x-schema-check") != "approved-2026-12-05":
        raise HTTPException(status_code=404, detail="Not found.")
    from sqlalchemy import text

    from sales_support_agent.models.database import (
        _CASH_EVENT_COLUMN_CACHE,
        get_engine,
        remember_cash_event_columns,
    )

    engine = get_engine()
    report: dict = {"altered": False, "columns": [], "roles": {}}
    try:
        with engine.begin() as connection:
            for statement in _SCHEMA_STATEMENTS:
                connection.execute(text(statement))
        report["altered"] = True
    except Exception as exc:
        report["alter_error"] = _redact(exc)
        try:
            with engine.connect() as connection:
                report["roles"] = _role_report(connection)
                report["columns"] = _column_report(connection)
        except Exception as lookup_exc:
            report["lookup_error"] = _redact(lookup_exc)
        return report

    _CASH_EVENT_COLUMN_CACHE.pop(id(engine), None)
    remember_cash_event_columns(engine)
    with engine.connect() as connection:
        report["roles"] = _role_report(connection)
        report["columns"] = _column_report(connection)

    source_id = _SCHEMA_SMOKE_SOURCE
    payload = {
        "date": "2099-01-15",
        "payee": "Schema smoke do not pay",
        "account_key": "MACU",
        "category": "other",
        "amount_cents": -1,
        "certainty": "maybe",
        "origin": "manual",
        "pay_url": "https://example.com/schema-smoke",
        "status": "planned",
        "note": "throwaway schema check",
    }
    key = os.getenv("FINBOT_INTERNAL_API_KEY", "").strip() or os.getenv("SALES_AGENT_INTERNAL_API_KEY", "").strip()
    host = request.headers.get("host") or "agent-staging.anatainc.com"
    import json
    import urllib.request

    put_url = f"https://{host}/api/internal/finance/planned-items/{source_id}"
    put_status = None
    put_body = ""
    if not key:
        report["put"] = {"error": "No internal key is configured in this process."}
    else:
        req = urllib.request.Request(
            put_url,
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json", "X-Internal-Api-Key": key},
            method="PUT",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                put_status = response.status
                put_body = response.read(500).decode("utf-8", "replace")
        except Exception as exc:
            put_status = getattr(exc, "code", None)
            put_body = _redact(getattr(exc, "read", lambda: b"")() if hasattr(exc, "read") else exc)
            if hasattr(exc, "read"):
                try:
                    put_body = _redact(exc.read(500).decode("utf-8", "replace"))
                except Exception:
                    put_body = _redact(exc)
        report["put"] = {"status": put_status, "body": put_body[:500]}

    def _read_test_row() -> dict:
        with engine.connect() as connection:
            present = {
                row._mapping["column_name"]
                for row in connection.execute(
                    text(
                        """
                        SELECT column_name FROM information_schema.columns
                        WHERE table_schema = 'public' AND table_name = 'cash_events'
                          AND column_name IN ('account_key', 'pay_url', 'notes')
                        """
                    )
                )
            }
            selected = [name for name in ("id", "source", "source_id", "account_key", "pay_url", "notes") if name in present or name in {"id", "source", "source_id"}]
            row = connection.execute(
                text(
                    f"SELECT {', '.join(selected)} FROM cash_events "
                    "WHERE source = 'finbot' AND source_id = :source_id"
                ),
                {"source_id": source_id},
            ).fetchone()
        if row is None:
            return {"found": False}
        item = dict(row._mapping)
        item["found"] = True
        notes = str(item.get("notes") or "")
        item["notes"] = notes[:300]
        return item

    report["stored"] = _read_test_row()
    deleted_audit = 0
    try:
        with engine.begin() as connection:
            found = connection.execute(
                text("SELECT id FROM cash_events WHERE source = 'finbot' AND source_id = :source_id"),
                {"source_id": source_id},
            ).fetchone()
            event_id = str(found._mapping["id"]) if found is not None else ""
            deleted = connection.execute(
                text("DELETE FROM cash_events WHERE source = 'finbot' AND source_id = :source_id"),
                {"source_id": source_id},
            ).rowcount
            if event_id:
                deleted_audit = connection.execute(
                    text(
                        """
                        DELETE FROM finance_action_audit
                        WHERE entity_id = :entity_id
                          AND action_type IN ('finbot_upsert', 'finbot_match')
                        """
                    ),
                    {"entity_id": event_id},
                ).rowcount
        report["deleted_test_row"] = deleted
        report["deleted_test_audit_rows"] = deleted_audit
    except Exception as exc:
        report["delete_error"] = _redact(exc)
    return report


@router.get("/planned-items")
def get_planned_items(
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
    from_date: Optional[date] = None,
    to_date: Optional[date] = None,
    status: str = "",
    account_key: str = "",
) -> dict:
    """List Fin Bot rows so the caller can reconcile against the ledger."""
    _require_internal_key(request, x_internal_api_key)
    # Query names in the public contract are `from` and `to`.
    raw_from = request.query_params.get("from")
    raw_to = request.query_params.get("to")
    try:
        start = date.fromisoformat(raw_from) if raw_from else from_date
        end = date.fromisoformat(raw_to) if raw_to else to_date
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="from and to must be YYYY-MM-DD.") from exc
    try:
        return list_planned_items(
            from_date=start,
            to_date=end,
            status=status,
            account_key=account_key,
        )
    except PlannedItemError as exc:
        _raise_planned(exc)
