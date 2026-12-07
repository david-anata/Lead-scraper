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
    delete_planned_item,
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


@router.delete("/planned-items/{source_id:path}")
def delete_planned_item_route(
    source_id: str,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> dict:
    """Remove one Fin Bot planned row. The same key as the other planned-item routes."""
    _require_internal_key(request, x_internal_api_key)
    try:
        return delete_planned_item(source_id)
    except PlannedItemError as exc:
        _raise_planned(exc)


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
