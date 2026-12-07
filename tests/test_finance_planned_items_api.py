"""The internal planned-item feed Fin Bot uses to keep the register current."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from sales_support_agent.api.finance_planned_items_router import router
from sales_support_agent.models import database
from sales_support_agent.models.database import init_database, insert_cash_event
from sales_support_agent.services.cashflow.account_keys import (
    account_key_for_plaid_account,
    backfill_plaid_account_keys,
)
from sales_support_agent.services.cashflow.planned_items import pick_posted_match

KEY = "test-internal-key"


@pytest.fixture()
def books(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    init_database(sessionmaker(bind=engine, future=True))
    monkeypatch.setattr(database, "engine", engine)
    return engine


def _client():
    app = FastAPI()
    app.state.settings = type("Settings", (), {"internal_api_key": KEY})()
    app.include_router(router)
    return TestClient(app)


def _item(**overrides):
    body = {
        "date": "2026-12-07",
        "payee": "Fora Financial weekly draft",
        "account_key": "MACU",
        "category": "Debt & loans",
        "amount_cents": -123360,
        "certainty": "certain",
        "origin": "manual",
        "note": "Hardship reduced.",
        "status": "planned",
    }
    body.update(overrides)
    return body


def test_missing_or_wrong_key_is_rejected(books) -> None:
    client = _client()
    assert client.put("/api/internal/finance/planned-items/finbot:fora:2026-12-07", json=_item()).status_code == 401
    denied = client.put(
        "/api/internal/finance/planned-items/finbot:fora:2026-12-07",
        json=_item(),
        headers={"X-Internal-Api-Key": "nope"},
    )
    assert denied.status_code == 401


def test_upsert_is_idempotent_and_stores_signed_cents(books) -> None:
    client = _client()
    headers = {"X-Internal-Api-Key": KEY}
    first = client.put(
        "/api/internal/finance/planned-items/finbot:fora:2026-12-07",
        json=_item(),
        headers=headers,
    )
    second = client.put(
        "/api/internal/finance/planned-items/finbot:fora:2026-12-07",
        json=_item(note="Still reduced."),
        headers=headers,
    )
    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["result"] == "created"
    assert second.json()["result"] == "updated"
    assert second.json()["amount_cents"] == -123360
    assert second.json()["id"] == first.json()["id"]
    with books.connect() as connection:
        count = connection.execute(text(
            "SELECT COUNT(*) FROM cash_events WHERE source = 'finbot' AND source_id = :source_id"
        ), {"source_id": "finbot:fora:2026-12-07"}).scalar_one()
    assert count == 1


def test_put_date_comes_back_as_the_same_calendar_day(books) -> None:
    client = _client()
    headers = {"X-Internal-Api-Key": KEY}
    saved = client.put(
        "/api/internal/finance/planned-items/finbot:date-check",
        json=_item(date="2026-12-07", payee="Date check"),
        headers=headers,
    )
    assert saved.status_code == 200
    assert saved.json()["date"] == "2026-12-07"
    with books.begin() as connection:
        stored = connection.execute(text(
            "SELECT due_date FROM cash_events WHERE source = 'finbot' AND source_id = 'finbot:date-check'"
        )).scalar_one()
        assert str(stored)[:10] == "2026-12-07"
        connection.execute(text(
            """
            UPDATE cash_events
            SET due_date = '2026-12-07 00:00:00+00:00'
            WHERE source = 'finbot' AND source_id = 'finbot:date-check'
            """
        ))
    listed = client.get(
        "/api/internal/finance/planned-items",
        params={"from": "2026-12-01", "to": "2026-12-31"},
        headers=headers,
    )
    assert listed.status_code == 200
    match = [item for item in listed.json()["items"] if item["source_id"] == "finbot:date-check"]
    assert match[0]["date"] == "2026-12-07"
    from sales_support_agent.services.cashflow.cash_register import denver_date

    evening = datetime(2026, 12, 7, 6, 30, tzinfo=timezone.utc)
    assert denver_date(evening) == date(2026, 12, 6)


def test_delete_planned_item_requires_the_same_internal_key(books, monkeypatch) -> None:
    client = _client()
    headers = {"X-Internal-Api-Key": KEY}
    assert client.delete("/api/internal/finance/planned-items/finbot:remove-me").status_code == 401
    created = client.put(
        "/api/internal/finance/planned-items/finbot:remove-me",
        json=_item(date="2026-12-07", payee="Remove me"),
        headers=headers,
    )
    assert created.status_code == 200
    removed = client.delete(
        "/api/internal/finance/planned-items/finbot:remove-me",
        headers=headers,
    )
    assert removed.status_code == 200
    assert removed.json()["deleted"] is True
    listed = client.get(
        "/api/internal/finance/planned-items",
        params={"from": "2026-12-01", "to": "2026-12-31"},
        headers=headers,
    )
    assert all(item["source_id"] != "finbot:remove-me" for item in listed.json()["items"])
    assert client.delete(
        "/api/internal/finance/planned-items/finbot:remove-me",
        headers=headers,
    ).status_code == 404
    monkeypatch.setenv("FINBOT_INTERNAL_API_KEY", "finbot-only-key")
    finbot = _client()
    created_again = finbot.put(
        "/api/internal/finance/planned-items/finbot:remove-me",
        json=_item(date="2026-12-07", payee="Remove me"),
        headers={"X-Internal-Api-Key": "finbot-only-key"},
    )
    assert created_again.status_code == 200
    assert finbot.delete(
        "/api/internal/finance/planned-items/finbot:remove-me",
        headers={"X-Internal-Api-Key": "finbot-only-key"},
    ).status_code == 200
    now = datetime.now(timezone.utc)
    with books.begin() as connection:
        insert_cash_event(
            connection,
            id="bank-locked-delete",
            source="plaid",
            source_id="bank-locked-delete",
            record_kind="transaction",
            event_type="outflow",
            category="software",
            name="AWS",
            amount_cents=2900,
            due_date="2026-12-02",
            status="posted",
            confidence="confirmed",
            created_at=now,
            updated_at=now,
        )
    assert client.delete(
        "/api/internal/finance/planned-items/bank-locked-delete",
        headers=headers,
    ).status_code == 409


def test_done_and_skipped_map_to_paid_and_cancelled(books) -> None:
    client = _client()
    headers = {"X-Internal-Api-Key": KEY}
    done = client.put(
        "/api/internal/finance/planned-items/finbot:paid:2026-12-08",
        json=_item(status="done", payee="Paid bill"),
        headers=headers,
    )
    skipped = client.put(
        "/api/internal/finance/planned-items/finbot:skip:2026-12-09",
        json=_item(status="skipped", payee="Skipped bill", date="2026-12-09"),
        headers=headers,
    )
    assert done.status_code == 200
    assert done.json()["stored_status"] == "paid"
    assert skipped.json()["stored_status"] == "cancelled"
    with books.connect() as connection:
        audits = connection.execute(text(
            "SELECT COUNT(*) FROM finance_action_audit WHERE action_type = 'finbot_skip'"
        )).scalar_one()
    assert audits == 1
    listed = client.get(
        "/api/internal/finance/planned-items",
        headers=headers,
        params={"from": "2026-12-01", "to": "2026-12-31", "status": "skipped"},
    )
    assert listed.status_code == 200
    assert [item["payee"] for item in listed.json()["items"]] == ["Skipped bill"]


def test_api_cannot_update_a_plaid_row(books) -> None:
    now = datetime.now(timezone.utc)
    with books.begin() as connection:
        insert_cash_event(
            connection,
            id="plaid-row",
            source="plaid",
            source_id="bank-txn-1",
            record_kind="transaction",
            event_type="outflow",
            category="utilities",
            name="City power",
            amount_cents=4200,
            due_date="2026-12-04",
            status="posted",
            confidence="confirmed",
            created_at=now,
            updated_at=now,
        )
    response = _client().put(
        "/api/internal/finance/planned-items/bank-txn-1",
        json=_item(payee="Should not stick"),
        headers={"X-Internal-Api-Key": KEY},
    )
    assert response.status_code == 409
    with books.connect() as connection:
        name = connection.execute(text(
            "SELECT name FROM cash_events WHERE id = 'plaid-row'"
        )).scalar_one()
    assert name == "City power"


def test_batch_reports_a_bad_item_without_dropping_the_good_one(books) -> None:
    response = _client().post(
        "/api/internal/finance/planned-items/batch",
        headers={"X-Internal-Api-Key": KEY},
        json={
            "idempotency_key": "forecast-2026-12-04",
            "items": [
                {"source_id": "finbot:good:2026-12-10", **_item(date="2026-12-10")},
                {"source_id": "finbot:bad:2026-12-11", **_item(certainty="nope", date="2026-12-11")},
            ],
        },
    )
    assert response.status_code == 200
    results = {row["source_id"]: row for row in response.json()["results"]}
    assert results["finbot:good:2026-12-10"]["ok"] is True
    assert results["finbot:bad:2026-12-11"]["ok"] is False
    replay = _client().post(
        "/api/internal/finance/planned-items/batch",
        headers={"X-Internal-Api-Key": KEY},
        json={
            "idempotency_key": "forecast-2026-12-04",
            "items": [
                {"source_id": "finbot:good:2026-12-10", **_item(date="2026-12-10")},
                {"source_id": "finbot:bad:2026-12-11", **_item(certainty="nope", date="2026-12-11")},
            ],
        },
    )
    assert replay.json()["replayed"] is True


def test_account_backfill_maps_checking_6297_to_macu(books) -> None:
    assert account_key_for_plaid_account(
        name="MACU Tax", mask="6297", cash_role="spendable", subtype="checking",
    ) == "TAX"
    assert account_key_for_plaid_account(
        name="Checking", mask="6297", cash_role="spendable", subtype="checking",
    ) == "MACU"
    assert account_key_for_plaid_account(name="Citi Simplicity", mask="6352", subtype="credit card") == "CITI"
    now = datetime.now(timezone.utc)
    with books.begin() as connection:
        connection.execute(text("""
            INSERT INTO plaid_items (
                id, scope_key, environment, external_item_id, institution_id, display_name,
                sealed_access_token, status, last_error_code, transactions_cursor,
                created_by, created_at, updated_at
            ) VALUES (
                'item', 'default', 'sandbox', 'ext-item', '', 'MACU',
                '', 'connected', '', '', 'test', :now, :now
            )
        """), {"now": now})
        connection.execute(text("""
            INSERT INTO plaid_accounts (
                id, plaid_item_id, external_account_id, name, official_name, mask,
                account_type, subtype, cash_role, currency, active, created_at, updated_at
            ) VALUES (
                'acct', 'item', 'plaid-acct-6297', 'Checking', 'MACU checking', '6297',
                'depository', 'checking', 'spendable', 'USD', 1, :now, :now
            )
        """), {"now": now})
        insert_cash_event(
            connection,
            id="txn",
            source="plaid",
            source_id="txn-1",
            record_kind="transaction",
            event_type="outflow",
            category="utilities",
            name="Power",
            amount_cents=1800,
            due_date="2026-12-03",
            status="posted",
            confidence="confirmed",
            notes=json.dumps({"account_id": "plaid-acct-6297"}),
            created_at=now,
            updated_at=now,
        )
    assert backfill_plaid_account_keys(books) == 1
    with books.connect() as connection:
        key = connection.execute(text("SELECT account_key FROM cash_events WHERE id = 'txn'")).scalar_one()
    assert key == "MACU"


def test_finbot_key_is_accepted_only_on_planned_items(books, monkeypatch) -> None:
    monkeypatch.setenv("FINBOT_INTERNAL_API_KEY", "finbot-only-key")
    from sales_support_agent.api.website_ops_jobs_router import router as website_ops_router

    app = FastAPI()
    app.state.settings = type("Settings", (), {"internal_api_key": KEY})()
    app.include_router(router)
    app.include_router(website_ops_router)
    client = TestClient(app)
    planned = client.put(
        "/api/internal/finance/planned-items/finbot:key-check",
        json=_item(payee="Key check"),
        headers={"X-Internal-Api-Key": "finbot-only-key"},
    )
    assert planned.status_code == 200
    other = client.get(
        "/api/jobs/website-ops/run",
        headers={"X-Internal-Api-Key": "finbot-only-key"},
    )
    assert other.status_code == 401


def test_finbot_key_is_disabled_when_unset(books, monkeypatch) -> None:
    monkeypatch.delenv("FINBOT_INTERNAL_API_KEY", raising=False)
    denied = _client().put(
        "/api/internal/finance/planned-items/finbot:unset-key",
        json=_item(payee="Unset key"),
        headers={"X-Internal-Api-Key": "finbot-only-key"},
    )
    assert denied.status_code == 401
    allowed = _client().put(
        "/api/internal/finance/planned-items/finbot:sales-key",
        json=_item(payee="Sales key"),
        headers={"X-Internal-Api-Key": KEY},
    )
    assert allowed.status_code == 200


def test_register_action_changes_a_planned_row_and_refuses_a_bank_row(books) -> None:
    from sales_support_agent.services.cashflow.register_actions import (
        RegisterActionError,
        apply_register_action,
    )

    saved = _client().put(
        "/api/internal/finance/planned-items/finbot:editable",
        json=_item(payee="Editable bill", amount_cents=-2500),
        headers={"X-Internal-Api-Key": KEY},
    ).json()
    previous = apply_register_action(saved["id"], action="paid")
    assert previous["status"] == "planned"
    with books.connect() as connection:
        status = connection.execute(
            text("SELECT status FROM cash_events WHERE id = :id"),
            {"id": saved["id"]},
        ).scalar_one()
    assert status == "paid"
    apply_register_action(
        saved["id"],
        action="undo",
        amount_cents=int(previous["amount_cents"]),
        due_date=previous["due_date"],
        note=previous["note"],
        status=previous["status"],
    )
    now = datetime.now(timezone.utc)
    with books.begin() as connection:
        insert_cash_event(
            connection,
            id="bank-locked",
            source="plaid",
            source_id="bank-locked",
            record_kind="transaction",
            event_type="outflow",
            category="software",
            name="AWS",
            amount_cents=2900,
            due_date="2026-12-02",
            status="posted",
            confidence="confirmed",
            created_at=now,
            updated_at=now,
        )
    with pytest.raises(RegisterActionError):
        apply_register_action("bank-locked", action="paid")


def test_upsert_keeps_the_item_when_register_columns_are_missing(monkeypatch) -> None:
    engine = create_engine(
        "sqlite://",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE cash_events (
                id TEXT PRIMARY KEY,
                source VARCHAR(32) NOT NULL DEFAULT 'manual',
                source_id VARCHAR(255) NOT NULL DEFAULT '',
                record_kind VARCHAR(16) NOT NULL DEFAULT 'obligation',
                event_type VARCHAR(16) NOT NULL DEFAULT 'outflow',
                category VARCHAR(64) NOT NULL DEFAULT '',
                subcategory VARCHAR(64) NOT NULL DEFAULT '',
                description TEXT NOT NULL DEFAULT '',
                name VARCHAR(255) NOT NULL DEFAULT '',
                vendor_or_customer VARCHAR(255) NOT NULL DEFAULT '',
                amount_cents INTEGER NOT NULL DEFAULT 0,
                due_date TEXT,
                effective_date TEXT,
                status VARCHAR(32) NOT NULL DEFAULT 'planned',
                confidence VARCHAR(16) NOT NULL DEFAULT 'estimated',
                source_status VARCHAR(32) NOT NULL DEFAULT '',
                source_open_amount_cents INTEGER,
                source_updated_at TEXT,
                pay_priority VARCHAR(16) NOT NULL DEFAULT 'review',
                minimum_payment_cents INTEGER,
                flexibility VARCHAR(16) NOT NULL DEFAULT 'unknown',
                account_balance_cents INTEGER,
                bank_transaction_type VARCHAR(32) NOT NULL DEFAULT '',
                bank_reference VARCHAR(128) NOT NULL DEFAULT '',
                match_status VARCHAR(32) NOT NULL DEFAULT '',
                matched_to_id TEXT,
                match_candidates_json TEXT,
                notes TEXT NOT NULL DEFAULT '',
                recurring_rule VARCHAR(64) NOT NULL DEFAULT '',
                clickup_task_id VARCHAR(64) NOT NULL DEFAULT '',
                friendly_name VARCHAR(255),
                created_at TEXT,
                updated_at TEXT
            )
        """))
        connection.execute(text("""
            CREATE TABLE finance_action_audit (
                id TEXT PRIMARY KEY,
                scope_key VARCHAR(255) NOT NULL DEFAULT 'default',
                action_type VARCHAR(64) NOT NULL DEFAULT '',
                entity_type VARCHAR(64) NOT NULL DEFAULT '',
                entity_id VARCHAR(255) NOT NULL DEFAULT '',
                actor VARCHAR(255) NOT NULL DEFAULT 'system',
                idempotency_key VARCHAR(128),
                evidence_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT
            )
        """))
    monkeypatch.setattr(database, "engine", engine)
    from sales_support_agent.services.cashflow.planned_items import upsert_planned_item

    payload = _item(
        account_key="MACU",
        counterparty_account_key="CITI",
        certainty="certain",
        pay_url="https://pay.example/bill",
    )
    created = upsert_planned_item("finbot:missing-columns", payload)
    assert created["result"] == "created"
    assert created["account_key"] == "MACU"
    assert created["counterparty_account_key"] == "CITI"
    assert created["certainty"] == "certain"
    assert created["pay_url"] == "https://pay.example/bill"
    with engine.connect() as connection:
        columns = {row[1] for row in connection.execute(text("PRAGMA table_info(cash_events)"))}
        notes = connection.execute(text("SELECT notes FROM cash_events")).scalar_one()
    assert "account_key" not in columns
    assert "certainty" not in columns
    stored = json.loads(notes)
    assert stored["account_key"] == "MACU"
    assert stored["counterparty_account_key"] == "CITI"
    assert stored["certainty"] == "certain"
    assert stored["pay_url"] == "https://pay.example/bill"
    updated = upsert_planned_item("finbot:missing-columns", {**payload, "amount_cents": -5000})
    assert updated["result"] == "updated"
    assert updated["amount_cents"] == -5000
    assert updated["account_key"] == "MACU"
    assert updated["pay_url"] == "https://pay.example/bill"


def test_pay_link_is_kept_in_notes_and_a_bank_row_is_not_edited(books) -> None:
    import json

    from sales_support_agent.services.cashflow.register_plan import apply_plan_action

    saved = _client().put(
        "/api/internal/finance/planned-items/finbot:pay-link",
        json=_item(payee="Render", pay_url="https://render.com/billing"),
        headers={"X-Internal-Api-Key": KEY},
    )
    assert saved.status_code == 200
    body = saved.json()
    assert body["pay_url"] == "https://render.com/billing"
    with books.connect() as connection:
        notes = connection.execute(
            text("SELECT notes FROM cash_events WHERE id = :id"),
            {"id": body["id"]},
        ).scalar_one()
    assert json.loads(notes)["pay_url"] == "https://render.com/billing"
    now = datetime.now(timezone.utc)
    with books.begin() as connection:
        insert_cash_event(
            connection,
            id="bank-unplanned",
            source="plaid",
            source_id="bank-unplanned",
            record_kind="transaction",
            event_type="outflow",
            category="software",
            name="New software",
            amount_cents=4200,
            due_date="2026-12-01",
            status="posted",
            confidence="confirmed",
            account_key="MACU",
            created_at=now,
            updated_at=now,
        )
    created = apply_plan_action("bank-unplanned", action="plan_once")
    with books.connect() as connection:
        bank = connection.execute(
            text("SELECT status, source, matched_to_id FROM cash_events WHERE id = 'bank-unplanned'")
        ).one()
        planned = connection.execute(
            text("SELECT source, status, amount_cents, notes FROM cash_events WHERE id = :id"),
            {"id": created},
        ).one()
    assert bank.status == "posted"
    assert bank.source == "plaid"
    assert not bank.matched_to_id
    assert planned.source == "finbot"
    assert planned.status == "planned"
    assert planned.amount_cents == 4200
    assert "2026-12-01" in planned.notes


def test_posted_match_links_same_account_direction_and_close_amount() -> None:
    planned = {
        "certainty": "certain",
        "account_key": "MACU",
        "due_date": "2026-12-04",
        "event_type": "outflow",
        "amount_cents": 10_000,
    }
    posted = [
        {"id": "far", "account_key": "MACU", "event_type": "outflow", "amount_cents": 10_000, "due_date": "2026-11-01", "matched_to_id": ""},
        {"id": "close", "account_key": "MACU", "event_type": "outflow", "amount_cents": 10_100, "due_date": "2026-12-05", "matched_to_id": ""},
        {"id": "other", "account_key": "CITI", "event_type": "outflow", "amount_cents": 10_000, "due_date": "2026-12-04", "matched_to_id": ""},
    ]
    assert pick_posted_match(planned, posted)["id"] == "close"
    planned["certainty"] = "maybe"
    assert pick_posted_match(planned, posted) is None


class _PostgresEngine:
    class dialect:
        name = "postgresql"

    def connect(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, *_args, **_kwargs):
        return None


def test_vercel_boot_skips_schema_migrations(monkeypatch) -> None:
    monkeypatch.setenv("VERCEL", "1")
    from sales_support_agent.models import database as db

    monkeypatch.setattr(
        db,
        "_apply_postgres_compat_migrations",
        lambda _engine: (_ for _ in ()).throw(AssertionError("migrated")),
    )
    skipped = {}
    monkeypatch.setattr(db, "_skip_postgres_schema_changes", lambda _engine: skipped.setdefault("yes", True))
    factory = type("Factory", (), {"kw": {"bind": _PostgresEngine()}})()
    db.init_database(factory)
    assert skipped["yes"] is True


def test_permission_denied_does_not_abort_database_boot(monkeypatch) -> None:
    monkeypatch.delenv("VERCEL", raising=False)
    monkeypatch.delenv("VERCEL_ENV", raising=False)
    monkeypatch.delenv("VERCEL_URL", raising=False)
    from sales_support_agent.models import database as db

    monkeypatch.setattr(db, "inspect", lambda _engine: type("Inspector", (), {"get_table_names": lambda self: ["lead_mirrors"]})())
    monkeypatch.setattr(
        db,
        "_apply_postgres_compat_migrations",
        lambda _engine: (_ for _ in ()).throw(
            Exception("(psycopg2.errors.InsufficientPrivilege) permission denied for schema public")
        ),
    )
    skipped = {}
    monkeypatch.setattr(db, "_skip_postgres_schema_changes", lambda _engine: skipped.setdefault("yes", True))
    factory = type("Factory", (), {"kw": {"bind": _PostgresEngine()}})()
    db.init_database(factory)
    assert skipped["yes"] is True
