"""Fin Bot's planned-item feed.

Rows live in ``cash_events`` with ``source='finbot'``. The upsert key is
``source_id``. Bank and QuickBooks rows are never overwritten from this feed.
"""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional
from uuid import uuid4

from sqlalchemy import text

from sales_support_agent.services.cashflow.account_keys import normalize_account_key
from sales_support_agent.services.cashflow.business_time import FINANCE_TIMEZONE, operator_today
from sales_support_agent.services.cashflow.cash_register import denver_date

logger = logging.getLogger(__name__)

PROTECTED_SOURCES = frozenset({"plaid", "qbo", "qbo_bank"})
CERTAINTIES = frozenset({"certain", "likely", "maybe"})
ORIGINS = frozenset({"recurring", "manual", "inferred", "qbo", "plaid"})
API_STATUSES = frozenset({"planned", "done", "skipped"})


class PlannedItemError(Exception):
    """A single planned-item write the caller can show or skip."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def amounts_within_tolerance(left: int, right: int) -> bool:
    """True when two amounts are within 2% or $1, whichever is greater."""
    left_abs = abs(int(left))
    right_abs = abs(int(right))
    gap = abs(left_abs - right_abs)
    allowance = max(100, int(round(max(left_abs, right_abs) * 0.02)))
    return gap <= allowance


def pick_posted_match(
    planned: dict[str, Any],
    posted_rows: list[dict[str, Any]],
) -> Optional[dict[str, Any]]:
    """Choose one posted row that settles this planned item, if any."""
    if str(planned.get("certainty") or "").lower() == "maybe":
        return None
    account_key = normalize_account_key(planned.get("account_key"))
    if not account_key:
        return None
    planned_day = denver_date(planned.get("due_date"))
    if planned_day is None:
        return None
    direction = str(planned.get("event_type") or "")
    amount = int(planned.get("amount_cents") or 0)
    best: Optional[dict[str, Any]] = None
    best_rank: Optional[tuple[int, int]] = None
    for row in posted_rows:
        if str(row.get("matched_to_id") or ""):
            continue
        if normalize_account_key(row.get("account_key")) != account_key:
            continue
        if str(row.get("event_type") or "") != direction:
            continue
        posted_day = denver_date(row.get("due_date")) or denver_date(row.get("effective_date"))
        if posted_day is None:
            continue
        gap_days = abs((posted_day - planned_day).days)
        if gap_days > 3:
            continue
        posted_amount = abs(int(row.get("amount_cents") or 0))
        if not amounts_within_tolerance(amount, posted_amount):
            continue
        rank = (gap_days, abs(posted_amount - abs(amount)))
        if best_rank is None or rank < best_rank:
            best = row
            best_rank = rank
    return best


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _validate(payload: dict[str, Any]) -> dict[str, Any]:
    try:
        when = date.fromisoformat(str(payload.get("date") or "")[:10])
    except ValueError as exc:
        raise PlannedItemError(422, "date must be YYYY-MM-DD.") from exc
    payee = str(payload.get("payee") or "").strip()
    if not payee:
        raise PlannedItemError(422, "payee is required.")
    if "amount_cents" not in payload:
        raise PlannedItemError(422, "amount_cents is required.")
    try:
        signed = int(payload.get("amount_cents"))
    except (TypeError, ValueError) as exc:
        raise PlannedItemError(422, "amount_cents must be an integer.") from exc
    certainty = str(payload.get("certainty") or "").strip().lower()
    if certainty not in CERTAINTIES:
        raise PlannedItemError(422, "certainty must be certain, likely, or maybe.")
    origin = str(payload.get("origin") or "manual").strip().lower()
    if origin not in ORIGINS:
        raise PlannedItemError(422, "origin must be recurring, manual, inferred, qbo, or plaid.")
    status = str(payload.get("status") or "planned").strip().lower()
    if status not in API_STATUSES:
        raise PlannedItemError(422, "status must be planned, done, or skipped.")
    account_key = payload.get("account_key")
    counterparty = payload.get("counterparty_account_key")
    if account_key not in (None, "") and normalize_account_key(account_key) is None:
        raise PlannedItemError(422, "account_key is not a known account.")
    if counterparty not in (None, "") and normalize_account_key(counterparty) is None:
        raise PlannedItemError(422, "counterparty_account_key is not a known account.")
    return {
        "date": when,
        "payee": payee[:255],
        "account_key": normalize_account_key(account_key),
        "counterparty_account_key": normalize_account_key(counterparty),
        "category": (str(payload.get("category") or "Uncategorized").strip() or "Uncategorized")[:64],
        "signed_cents": signed,
        "amount_cents": abs(signed),
        "event_type": "inflow" if signed > 0 else "outflow",
        "certainty": certainty,
        "origin": origin,
        "note": str(payload.get("note") or "").strip(),
        "status": status,
        "recurring_key": str(payload.get("recurring_key") or "").strip(),
        "pay_url": _pay_url(payload.get("pay_url")),
    }


def _pay_url_from_notes(value: Any) -> str:
    from sales_support_agent.services.cashflow.register_plan import read_pay_url

    return read_pay_url({"notes": value})


def _notes_with_link(note: str, pay_url: str) -> str:
    from sales_support_agent.services.cashflow.register_plan import encode_notes

    return encode_notes("", note, pay_url)


def _pay_url(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    if len(text) > 500 or not text.startswith(("https://", "http://")):
        raise PlannedItemError(422, "pay_url must be an http(s) link.")
    return text


def _stored_status(requested: str, existing: Optional[dict[str, Any]]) -> str:
    matched = bool(existing and (existing.get("matched_to_id") or existing.get("status") == "matched"))
    if requested == "done":
        return "matched" if matched else "paid"
    if requested == "skipped":
        return "cancelled"
    if matched and requested == "planned":
        return "matched"
    return "planned"


def _confidence(certainty: str) -> str:
    return "confirmed" if certainty == "certain" else "estimated"


def _public_row(row: dict[str, Any]) -> dict[str, Any]:
    from sales_support_agent.models.database import overlay_stashed_cash_fields

    row = overlay_stashed_cash_fields(row)
    amount = abs(int(row.get("amount_cents") or 0))
    signed = amount if str(row.get("event_type") or "") == "inflow" else -amount
    status = str(row.get("status") or "")
    api_status = {
        "paid": "done",
        "matched": "done",
        "cancelled": "skipped",
    }.get(status, "planned")
    when = denver_date(row.get("due_date"))
    return {
        "id": str(row.get("id") or ""),
        "source_id": str(row.get("source_id") or ""),
        "date": when.isoformat() if when else "",
        "payee": str(row.get("name") or ""),
        "account_key": row.get("account_key"),
        "counterparty_account_key": row.get("counterparty_account_key"),
        "category": str(row.get("category") or ""),
        "amount_cents": signed,
        "event_type": str(row.get("event_type") or ""),
        "certainty": str(row.get("certainty") or ""),
        "origin": str(row.get("origin") or ""),
        "note": str(row.get("finbot_note") or ""),
        "pay_url": str(row.get("pay_url") or "") or _pay_url_from_notes(row.get("notes")),
        "status": api_status,
        "stored_status": status,
        "recurring_key": str(row.get("recurring_rule") or ""),
    }


def _audit(connection: Any, *, action: str, entity_id: str, evidence: dict[str, Any], idempotency_key: Optional[str] = None) -> None:
    connection.execute(
        text(
            """
            INSERT INTO finance_action_audit (
                id, scope_key, action_type, entity_type, entity_id, actor,
                idempotency_key, evidence_json, created_at
            ) VALUES (
                :id, 'default', :action, 'cash_event', :entity_id, 'finbot',
                :idempotency_key, :evidence, :now
            )
            """
        ),
        {
            "id": str(uuid4()),
            "action": action,
            "entity_id": entity_id,
            "idempotency_key": idempotency_key,
            "evidence": json.dumps(evidence),
            "now": _now(),
        },
    )


def _template_id(connection: Any, recurring_key: str) -> Optional[str]:
    if not recurring_key:
        return None
    row = connection.execute(
        text(
            """
            SELECT id
            FROM recurring_templates
            WHERE is_active = :active
              AND (id = :key OR name = :key OR name = :prefixed)
            LIMIT 1
            """
        ),
        {"active": True, "key": recurring_key, "prefixed": f"finbot:{recurring_key}"},
    ).fetchone()
    if row is None:
        return None
    return str(row._mapping["id"])


def _load_full(connection: Any, event_id: str) -> dict[str, Any]:
    from sales_support_agent.models.database import overlay_stashed_cash_fields

    row = connection.execute(
        text("SELECT * FROM cash_events WHERE id = :id"),
        {"id": event_id},
    ).fetchone()
    if row is None:
        raise PlannedItemError(404, "Planned item disappeared before it could be read back.")
    return overlay_stashed_cash_fields(dict(row._mapping))


def _link_match(connection: Any, planned: dict[str, Any]) -> None:
    if str(planned.get("status") or "") not in {"planned", "pending", "overdue"}:
        return
    from sales_support_agent.models.database import (
        overlay_stashed_cash_fields,
        select_existing_cash_columns,
    )

    columns = select_existing_cash_columns(connection, [
        "id", "amount_cents", "due_date", "effective_date", "event_type",
        "account_key", "matched_to_id", "status", "record_kind", "notes",
    ])
    candidates = connection.execute(
        text(
            f"""
            SELECT {", ".join(columns)}
            FROM cash_events
            WHERE record_kind = 'transaction'
              AND status IN ('posted', 'pending')
              AND event_type = :event_type
              AND (matched_to_id IS NULL OR matched_to_id = '')
            """
        ),
        {"event_type": planned.get("event_type")},
    ).fetchall()
    chosen = pick_posted_match(
        planned,
        [overlay_stashed_cash_fields(dict(row._mapping)) for row in candidates],
    )
    if chosen is None:
        return
    now = _now()
    connection.execute(
        text(
            """
            UPDATE cash_events
            SET status = 'paid', matched_to_id = :posted_id, updated_at = :now
            WHERE id = :id AND source = 'finbot'
            """
        ),
        {"posted_id": chosen["id"], "now": now, "id": planned["id"]},
    )
    connection.execute(
        text(
            """
            UPDATE cash_events
            SET status = 'matched', matched_to_id = :planned_id, updated_at = :now
            WHERE id = :id
            """
        ),
        {"planned_id": planned["id"], "now": now, "id": chosen["id"]},
    )
    _audit(
        connection,
        action="finbot_match",
        entity_id=str(planned["id"]),
        evidence={"posted_id": str(chosen["id"]), "source_id": planned.get("source_id")},
        idempotency_key=f"finbot-match:{planned['id']}:{chosen['id']}"[:128],
    )


def upsert_planned_item(source_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Create or update one Fin Bot planned row. Repeat calls do not duplicate it."""
    source_id = str(source_id or "").strip()
    if not source_id or len(source_id) > 255:
        raise PlannedItemError(422, "source_id is required.")
    clean = _validate(payload)
    from sales_support_agent.models.database import get_engine

    with get_engine().begin() as connection:
        owners = connection.execute(
            text(
                """
                SELECT id, source, status, matched_to_id
                FROM cash_events
                WHERE source_id = :source_id
                """
            ),
            {"source_id": source_id},
        ).fetchall()
        owned = [dict(row._mapping) for row in owners]
        if any(str(row.get("source") or "") in PROTECTED_SOURCES for row in owned):
            raise PlannedItemError(
                409,
                "This id belongs to a bank or accounting feed and cannot be changed here.",
            )
        existing = next((row for row in owned if row.get("source") == "finbot"), None)
        if existing is None and any(row.get("source") not in {"finbot", ""} for row in owned):
            raise PlannedItemError(409, "This id belongs to another record and cannot be changed here.")
        stored_status = _stored_status(clean["status"], existing)
        template_id = _template_id(connection, clean["recurring_key"])
        now = _now()
        fields = {
            "event_type": clean["event_type"],
            "category": clean["category"],
            "name": clean["payee"],
            "vendor_or_customer": clean["payee"],
            "amount_cents": clean["amount_cents"],
            "due_date": clean["date"].isoformat(),
            "status": stored_status,
            "confidence": _confidence(clean["certainty"]),
            "notes": _notes_with_link(clean["note"], clean["pay_url"]),
            "account_key": clean["account_key"],
            "counterparty_account_key": clean["counterparty_account_key"],
            "certainty": clean["certainty"],
            "origin": clean["origin"],
            "finbot_note": clean["note"],
            "pay_url": clean["pay_url"],
            "recurring_rule": clean["recurring_key"],
            "recurring_template_id": template_id,
            "now": now,
            "source_id": source_id,
        }
        if existing is None:
            from sales_support_agent.models.database import insert_cash_event

            event_id = str(uuid4())
            insert_kwargs = dict(
                id=event_id,
                source="finbot",
                source_id=source_id,
                record_kind="obligation",
                event_type=clean["event_type"],
                category=clean["category"],
                name=clean["payee"],
                vendor_or_customer=clean["payee"],
                amount_cents=clean["amount_cents"],
                due_date=clean["date"],
                status=stored_status,
                confidence=_confidence(clean["certainty"]),
                notes=_notes_with_link(clean["note"], clean["pay_url"]),
                account_key=clean["account_key"],
                counterparty_account_key=clean["counterparty_account_key"],
                certainty=clean["certainty"],
                origin=clean["origin"],
                finbot_note=clean["note"],
                pay_url=clean["pay_url"],
                recurring_rule=clean["recurring_key"],
                created_at=now,
                updated_at=now,
            )
            insert_cash_event(connection, **insert_kwargs)
            if template_id:
                connection.execute(
                    text(
                        "UPDATE cash_events SET recurring_template_id = :template_id WHERE id = :id"
                    ),
                    {"template_id": template_id, "id": event_id},
                )
            result = "created"
        else:
            event_id = str(existing["id"])
            from sales_support_agent.models.database import update_cash_event_fields

            update_cash_event_fields(
                connection,
                event_id,
                fields,
                source_limit="finbot",
            )
            result = "updated"
        if clean["status"] == "skipped":
            _audit(
                connection,
                action="finbot_skip",
                entity_id=event_id,
                evidence={"source_id": source_id, "note": clean["note"]},
                idempotency_key=f"finbot-skip:{uuid4().hex}"[:128],
            )
        else:
            _audit(
                connection,
                action="finbot_upsert",
                entity_id=event_id,
                evidence={"source_id": source_id, "result": result, "status": stored_status},
                idempotency_key=f"finbot-upsert:{uuid4().hex}"[:128],
            )
        if stored_status == "planned":
            current = _load_full(connection, event_id)
            _link_match(connection, current)
        saved = _public_row(_load_full(connection, event_id))
    logger.info("finbot planned item %s %s", result, source_id)
    saved["result"] = result
    return saved


def delete_planned_item(source_id: str) -> dict[str, Any]:
    """Remove one Fin Bot planned row. Bank and accounting rows stay."""
    source_id = str(source_id or "").strip()
    if not source_id or len(source_id) > 255:
        raise PlannedItemError(422, "source_id is required.")
    from sales_support_agent.models.database import get_engine

    with get_engine().begin() as connection:
        owners = connection.execute(
            text(
                """
                SELECT id, source
                FROM cash_events
                WHERE source_id = :source_id
                """
            ),
            {"source_id": source_id},
        ).fetchall()
        owned = [dict(row._mapping) for row in owners]
        if any(str(row.get("source") or "") in PROTECTED_SOURCES for row in owned):
            raise PlannedItemError(
                409,
                "This id belongs to a bank or accounting feed and cannot be changed here.",
            )
        existing = next((row for row in owned if row.get("source") == "finbot"), None)
        if existing is None:
            raise PlannedItemError(404, "Planned item not found.")
        event_id = str(existing["id"])
        connection.execute(
            text("DELETE FROM cash_events WHERE id = :id AND source = 'finbot'"),
            {"id": event_id},
        )
        _audit(
            connection,
            action="finbot_delete",
            entity_id=event_id,
            evidence={"source_id": source_id},
            idempotency_key=f"finbot-delete:{uuid4().hex}"[:128],
        )
    logger.info("finbot planned item deleted %s", source_id)
    return {"source_id": source_id, "deleted": True}


def _batch_storage_key(idempotency_key: str) -> str:
    token = f"finbot-batch:{idempotency_key.strip()}"
    if len(token) <= 128:
        return token
    digest = hashlib.sha256(idempotency_key.encode()).hexdigest()
    return f"finbot-batch:{digest}"


def _payload_hash(items: list[dict[str, Any]]) -> str:
    encoded = json.dumps(items, sort_keys=True, default=str)
    return hashlib.sha256(encoded.encode()).hexdigest()


def batch_upsert_planned_items(idempotency_key: str, items: list[dict[str, Any]]) -> dict[str, Any]:
    """Upsert many items. One bad item does not undo the others."""
    key = str(idempotency_key or "").strip()
    if not key:
        raise PlannedItemError(422, "idempotency_key is required.")
    storage_key = _batch_storage_key(key)
    digest = _payload_hash(items)
    from sales_support_agent.models.database import get_engine

    with get_engine().connect() as connection:
        prior = connection.execute(
            text(
                """
                SELECT evidence_json
                FROM finance_action_audit
                WHERE idempotency_key = :key
                LIMIT 1
                """
            ),
            {"key": storage_key},
        ).fetchone()
    if prior is not None:
        raw = prior._mapping.get("evidence_json")
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except json.JSONDecodeError:
                raw = {}
        stored = raw if isinstance(raw, dict) else {}
        if stored.get("payload_hash") != digest:
            raise PlannedItemError(409, "That idempotency key was already used for a different batch.")
        return {
            "idempotency_key": key,
            "replayed": True,
            "results": list(stored.get("results") or []),
        }

    results: list[dict[str, Any]] = []
    for item in items:
        source_id = str((item or {}).get("source_id") or "").strip()
        if not source_id:
            results.append({"source_id": "", "ok": False, "error": "source_id is required."})
            continue
        try:
            saved = upsert_planned_item(source_id, item)
            results.append({"source_id": source_id, "ok": True, "result": saved.get("result"), "item": saved})
        except PlannedItemError as exc:
            results.append({"source_id": source_id, "ok": False, "error": exc.detail})
        except Exception:
            logger.error("finbot batch item failed for %s", source_id)
            results.append({"source_id": source_id, "ok": False, "error": "This item could not be saved."})

    with get_engine().begin() as connection:
        _audit(
            connection,
            action="finbot_batch",
            entity_id=storage_key,
            evidence={"payload_hash": digest, "results": results, "idempotency_key": key},
            idempotency_key=storage_key,
        )
    return {"idempotency_key": key, "replayed": False, "results": results}


def list_planned_items(
    *,
    from_date: Optional[date] = None,
    to_date: Optional[date] = None,
    status: str = "",
    account_key: str = "",
) -> dict[str, Any]:
    """Return Fin Bot rows so the caller can reconcile its own list."""
    today = operator_today()
    start = from_date or (today - timedelta(days=30))
    end = to_date or (today + timedelta(days=30))
    clauses = ["source = 'finbot'", "due_date >= :start", "due_date < :end"]
    params: dict[str, Any] = {
        "start": start.isoformat(),
        "end": (end + timedelta(days=1)).isoformat(),
    }
    requested = str(status or "").strip().lower()
    if requested == "planned":
        clauses.append("status IN ('planned', 'pending', 'overdue')")
    elif requested == "done":
        clauses.append("status IN ('paid', 'matched')")
    elif requested == "skipped":
        clauses.append("status = 'cancelled'")
    elif requested:
        raise PlannedItemError(422, "status must be planned, done, or skipped.")
    key = str(account_key or "").strip()
    if key:
        normalized = normalize_account_key(key)
        if normalized is None:
            raise PlannedItemError(422, "account_key is not a known account.")
        clauses.append("account_key = :account_key")
        params["account_key"] = normalized
    from sales_support_agent.models.database import get_engine

    with get_engine().connect() as connection:
        rows = connection.execute(
            text(
                f"""
                SELECT *
                FROM cash_events
                WHERE {' AND '.join(clauses)}
                ORDER BY due_date DESC, name ASC
                """
            ),
            params,
        ).fetchall()
    return {
        "from": start.isoformat(),
        "to": end.isoformat(),
        "timezone": str(FINANCE_TIMEZONE),
        "items": [_public_row(dict(row._mapping)) for row in rows],
    }
