"""Seed planned rows into the preview finance database only.

Compares SALES_AGENT_DB_URL with PRODUCTION_DB_URL and stops when they match.
Never prints either URL.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sqlalchemy import text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _safe(exc: BaseException) -> str:
    text = str(exc)
    text = re.sub(r"[a-z][a-z0-9+.-]*://\S+", "[database]", text, flags=re.I)
    return text[:240]


def _normalize(url: str) -> str:
    return url.strip().rstrip("/")


def _refuse(message: str) -> None:
    print(message)
    raise SystemExit(2)


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed the preview cash register only.")
    parser.add_argument("--workbook", required=True, help="Path to the Dec 4 forecast workbook.")
    parser.add_argument(
        "--confirm-preview",
        action="store_true",
        help="Required. Confirms this process is aimed at the preview database.",
    )
    args = parser.parse_args()
    if not args.confirm_preview:
        _refuse("Refusing to seed without --confirm-preview.")
    preview = os.environ.get("SALES_AGENT_DB_URL", "").strip()
    production = os.environ.get("PRODUCTION_DB_URL", "").strip()
    if not preview or not production:
        _refuse("Refusing to seed without both SALES_AGENT_DB_URL and PRODUCTION_DB_URL.")
    if _normalize(preview) == _normalize(production):
        _refuse("Refusing to seed because the preview database URL matches production.")

    from sqlalchemy import inspect

    from sales_support_agent.models.database import (
        _ensure_cash_register_columns,
        create_session_factory,
        get_engine,
        init_database,
        insert_cash_event,
    )
    from sales_support_agent.services.cashflow.account_keys import backfill_plaid_account_keys
    from sales_support_agent.services.cashflow.forecast_seed import load_forecast_items
    from sales_support_agent.services.cashflow.planned_items import upsert_planned_item

    try:
        items = load_forecast_items(args.workbook)
        session_factory = create_session_factory(preview)
        engine = session_factory.kw["bind"]
        if "cash_events" not in set(inspect(engine).get_table_names()):
            init_database(session_factory)
            engine = get_engine()
        else:
            _ensure_cash_register_columns(engine)
            backfill_plaid_account_keys(engine)
        with engine.connect() as connection:
            plaid_rows = int(connection.execute(text(
                "SELECT COUNT(*) FROM cash_events WHERE source = 'plaid' AND record_kind = 'transaction'"
            )).scalar_one() or 0)
            account_rows = int(connection.execute(text(
                "SELECT COUNT(*) FROM plaid_accounts WHERE active = TRUE"
            )).scalar_one() or 0)
        created = updated = failed = 0
        for item in items:
            source_id = item.pop("source_id")
            try:
                result = upsert_planned_item(source_id, item)
                if result.get("result") == "created":
                    created += 1
                else:
                    updated += 1
            except Exception as exc:
                failed += 1
                print(f"skipped {source_id}: {_safe(exc)}")
        fixture_posted = 0
        if plaid_rows == 0:
            fixture_posted = _seed_posted_fixtures(engine, insert_cash_event)
        if account_rows == 0:
            _seed_checking_balance(engine)
        print(
            "preview seed complete "
            f"planned_created={created} planned_updated={updated} "
            f"planned_failed={failed} fixture_posted={fixture_posted} "
            f"existing_plaid_rows={plaid_rows}"
        )
    except SystemExit:
        raise
    except Exception as exc:
        _refuse(f"Preview seed failed: {_safe(exc)}")


def _seed_posted_fixtures(engine, insert_cash_event) -> int:
    """Posted-style rows so an empty preview can show the TODAY line."""
    from sales_support_agent.services.cashflow.business_time import operator_today

    now = datetime.now(timezone.utc)
    today = operator_today()
    rows = [
        ("preview-fixture-posted-deposit", "Client payment", "inflow", 150_000, today - timedelta(days=1), "posted", "Income", None, None, 252_463),
        ("preview-fixture-posted-groceries", "Grocery market", "outflow", 8_423, today - timedelta(days=2), "posted", "Food", None, None, None),
        ("preview-fixture-posted-wise", "Wise top-up", "outflow", 50_000, today - timedelta(days=1), "posted", "transfer", "WISE", None, None),
        ("preview-fixture-posted-pending", "Card purchase pending", "outflow", 2_200, today, "pending", "Shopping", None, None, None),
        ("preview-fixture-posted-citi", "Software subscription", "outflow", 2_999, today - timedelta(days=2), "posted", "Software", None, "CITI", None),
    ]
    written = 0
    with engine.begin() as connection:
        existing = {
            str(row[0])
            for row in connection.execute(text(
                "SELECT source_id FROM cash_events WHERE source_id LIKE 'preview-fixture-%'"
            )).fetchall()
        }
        for source_id, name, event_type, amount, when, status, category, counterparty, account, balance in rows:
            if source_id in existing:
                continue
            insert_cash_event(
                connection,
                id=source_id,
                source="csv",
                source_id=source_id,
                record_kind="transaction",
                event_type=event_type,
                category=category,
                name=name,
                vendor_or_customer=name,
                amount_cents=amount,
                due_date=when,
                status=status,
                confidence="confirmed",
                account_key=account or "MACU",
                counterparty_account_key=counterparty,
                origin="manual",
                account_balance_cents=balance,
                created_at=now,
                updated_at=now,
            )
            written += 1
    from sales_support_agent.services.cashflow.planned_items import upsert_planned_item

    extras = [
        {
            "source_id": "finbot:preview:late-check",
            "date": (today - timedelta(days=2)).isoformat(),
            "payee": "Uncleared check",
            "account_key": "MACU",
            "category": "Payroll",
            "amount_cents": -4_000,
            "certainty": "certain",
            "origin": "manual",
            "note": "Preview example of a planned item that is already late.",
            "status": "planned",
        },
        {
            "source_id": "finbot:preview:wise-fee",
            "date": (today + timedelta(days=6)).isoformat(),
            "payee": "Wise account fee",
            "account_key": "WISE",
            "category": "Fees",
            "amount_cents": -1_250,
            "certainty": "likely",
            "origin": "manual",
            "note": "Manual Wise account. Fin Bot keeps this updated.",
            "status": "planned",
        },
    ]
    for item in extras:
        source_id = item.pop("source_id")
        upsert_planned_item(source_id, item)
    return written


def _seed_checking_balance(engine) -> None:
    now = datetime.now(timezone.utc)
    with engine.begin() as connection:
        connection.execute(text("""
            INSERT INTO plaid_items (
                id, scope_key, environment, external_item_id, institution_id, display_name,
                sealed_access_token, status, last_error_code, transactions_cursor,
                created_by, created_at, updated_at
            ) VALUES (
                'preview-fixture-macu-item', 'default', 'sandbox', 'preview-fixture-macu-item',
                '', 'Preview fixture bank', '', 'connected', '', '', 'preview-seed', :now, :now
            )
        """), {"now": now})
        connection.execute(text("""
            INSERT INTO plaid_accounts (
                id, plaid_item_id, external_account_id, name, official_name, mask,
                account_type, subtype, cash_role, currency,
                current_balance_cents, available_balance_cents, balance_as_of,
                active, created_at, updated_at
            ) VALUES (
                'preview-fixture-macu-6297', 'preview-fixture-macu-item', 'preview-fixture-acct',
                'MACU checking', 'MACU checking', '6297',
                'depository', 'checking', 'spendable', 'USD',
                252463, 252463, :now, 1, :now, :now
            )
        """), {"now": now})


if __name__ == "__main__":
    main()
