"""Balance math and Today-page copy for the cash register."""

from __future__ import annotations

from datetime import date, datetime, timezone

from sales_support_agent.services.cashflow.cash_register import (
    build_cash_register,
    render_cash_register_page,
    week_bounds,
)

TODAY = date(2026, 12, 4)  # Friday


def _row(**overrides):
    base = {
        "id": overrides.get("id", "row"),
        "source": "finbot",
        "record_kind": "obligation",
        "event_type": "outflow",
        "category": "Utilities",
        "name": "Bill",
        "amount_cents": 1000,
        "due_date": TODAY.isoformat(),
        "status": "planned",
        "confidence": "estimated",
        "certainty": "certain",
        "account_key": "MACU",
    }
    base.update(overrides)
    return base


def _register(rows, **kwargs):
    defaults = {
        "as_of": TODAY,
        "opening_cents": 100_000,
        "balance_available": True,
        "balance_stale": False,
        "generated_at": datetime(2026, 12, 4, 20, 16, tzinfo=timezone.utc),
    }
    defaults.update(kwargs)
    return build_cash_register(rows, **defaults)


def _items(register):
    return [row for row in register["rows"] if row["kind"] == "item"]


def test_week_is_monday_through_sunday() -> None:
    start, end = week_bounds(TODAY)
    assert start.isoformat() == "2026-11-30"
    assert end.isoformat() == "2026-12-06"
    assert start.weekday() == 0
    assert end.weekday() == 6


def test_newest_first_with_today_line_and_same_day_planned_above_posted() -> None:
    register = _register([
        _row(id="future", name="Future rent", due_date="2026-12-10", amount_cents=5000),
        _row(id="today-plan", name="Today bill", due_date="2026-12-04", amount_cents=2000),
        _row(
            id="today-posted", name="Today deposit", source="plaid", record_kind="transaction",
            event_type="inflow", status="posted", due_date="2026-12-04", amount_cents=8000,
            account_balance_cents=120_000,
        ),
        _row(
            id="older", name="Older charge", source="csv", record_kind="transaction",
            status="posted", due_date="2026-12-02", amount_cents=1500,
        ),
    ])
    kinds = [(row["kind"], row.get("name") or row.get("date")) for row in register["rows"]]
    assert kinds == [
        ("item", "Future rent"),
        ("item", "Today bill"),
        ("today", "2026-12-04"),
        ("item", "Today deposit"),
        ("item", "Older charge"),
    ]
    assert _items(register)[1]["slice"] == "planned"
    assert _items(register)[2]["slice"] == "posted"


def test_outflows_precede_inflows_on_the_same_day() -> None:
    register = _register([
        _row(id="in", name="Refund", event_type="inflow", due_date="2026-12-08", amount_cents=4000),
        _row(id="out", name="Draft", due_date="2026-12-08", amount_cents=9000),
    ])
    names = [row["name"] for row in _items(register)]
    assert names == ["Draft", "Refund"]


def test_week_totals_skip_transfers_and_maybe_and_honor_the_account() -> None:
    rows = [
        _row(id="in", name="Invoice", event_type="inflow", due_date="2026-12-04", amount_cents=20_000, status="posted", source="plaid", record_kind="transaction"),
        _row(id="out", name="Rent", due_date="2026-12-05", amount_cents=5_000),
        _row(id="maybe", name="Disputed", due_date="2026-12-05", amount_cents=9_000, certainty="maybe"),
        _row(id="xfer", name="Wise top-up", due_date="2026-12-03", amount_cents=4_000, category="transfer", counterparty_account_key="WISE", source="csv", record_kind="transaction", status="posted"),
        _row(id="citi", name="Citi fee", due_date="2026-12-04", amount_cents=700, account_key="CITI", source="csv", record_kind="transaction", status="posted"),
        _row(id="next-week", name="Later", due_date="2026-12-10", amount_cents=50_000),
    ]
    all_accounts = _register(rows)
    assert all_accounts["week_in_cents"] == 20_000
    assert all_accounts["week_out_cents"] == 5_700
    assert all_accounts["week_net_cents"] == 14_300
    macu = _register(rows, account="MACU")
    assert macu["week_out_cents"] == 5_000
    assert all(row["account_key"] in {"MACU", ""} or row.get("name") == "Wise top-up" for row in _items(macu))
    assert "Citi fee" not in {row["name"] for row in _items(macu)}


def test_projected_balance_flags_the_first_negative_day_not_the_lowest_later_day() -> None:
    register = _register([
        _row(id="small", name="Small", due_date="2026-12-06", amount_cents=6_000),
        _row(id="cross", name="Crossing", due_date="2026-12-07", amount_cents=95_000),
        _row(id="deeper", name="Deeper", due_date="2026-12-08", amount_cents=40_000),
    ], opening_cents=100_000)
    assert register["first_negative_day"] == "2026-12-07"
    assert register["first_negative_balance_cents"] == -1_000
    balances = {row["name"]: row["balance_cents"] for row in _items(register)}
    assert balances["Small"] == 94_000
    assert balances["Crossing"] == -1_000
    assert balances["Deeper"] == -41_000
    flag = next(row for row in register["rows"] if row["kind"] == "flag")
    assert flag["date"] == "2026-12-07"
    names = [row.get("name") or row["kind"] for row in register["rows"]]
    assert names.index("flag") < names.index("Crossing")


def test_maybe_rows_render_and_do_not_move_the_balance_or_the_week() -> None:
    register = _register([
        _row(id="real", name="Real bill", due_date="2026-12-06", amount_cents=10_000),
        _row(id="maybe", name="Maybe refund", event_type="inflow", due_date="2026-12-06", amount_cents=80_000, certainty="maybe"),
    ], opening_cents=50_000)
    by_name = {row["name"]: row for row in _items(register)}
    assert by_name["Maybe refund"]["display_state"] == "maybe"
    assert by_name["Maybe refund"]["balance_cents"] == by_name["Real bill"]["balance_cents"]
    assert register["week_in_cents"] == 0
    assert register["first_negative_day"] is None
    page = render_cash_register_page(register)
    assert "maybe" in page
    assert "Maybe refund" in page


def test_late_unmatched_rows_stay_in_the_projection() -> None:
    register = _register([
        _row(id="late", name="Uncleared check", due_date="2026-12-01", amount_cents=120_000),
        _row(id="later", name="Next draft", due_date="2026-12-08", amount_cents=1_000),
    ], opening_cents=50_000)
    late = next(row for row in _items(register) if row["name"] == "Uncleared check")
    assert late["display_state"] == "late"
    assert late["balance_cents"] == -70_000
    assert register["first_negative_day"] == "2026-12-01"


def test_matched_planned_row_is_omitted_when_the_posted_twin_is_listed() -> None:
    register = _register([
        _row(id="plan", name="GoDaddy", due_date="2026-12-04", amount_cents=3_998, matched_to_id="bank"),
        _row(
            id="bank", name="GODADDY", source="plaid", record_kind="transaction",
            status="posted", due_date="2026-12-04", amount_cents=3_998,
        ),
    ])
    names = [row["name"] for row in _items(register)]
    assert names == ["GODADDY"]


def test_internal_transfer_is_labeled_and_excluded_from_in_and_out() -> None:
    register = _register([
        _row(
            id="xfer", name="Payment to Citi", due_date="2026-12-04", amount_cents=20_000,
            counterparty_account_key="CITI", category="Debt & loans",
        ),
    ], opening_cents=80_000)
    item = _items(register)[0]
    assert item["is_transfer"] is True
    assert item["balance_cents"] == 60_000
    assert register["week_out_cents"] == 0
    page = render_cash_register_page(register)
    assert "Transfer (not counted)" in page
    assert "MACU ••6297 → Citi ••6352" in page


def test_sunday_utc_timestamp_stays_in_the_denver_week() -> None:
    # 06:30 UTC on Monday is still Sunday evening in Denver (UTC-7 in December).
    register = _register([
        _row(
            id="edge", name="Night deposit", source="plaid", record_kind="transaction",
            event_type="inflow", status="posted", amount_cents=10_000, account_key="MACU",
            due_date=datetime(2026, 12, 7, 6, 30, tzinfo=timezone.utc),
        ),
    ], as_of=date(2026, 12, 7), opening_cents=0)
    assert register["week_start"] == "2026-12-07"
    assert register["week_in_cents"] == 0
    assert _items(register)[0]["date"] == "2026-12-06"


def test_empty_filtered_and_stale_copy() -> None:
    empty = render_cash_register_page(_register([]))
    assert "No transactions in this window." in empty
    assert "Connect a bank in Accounts &amp; setup, or ask Fin Bot to add a planned payment." in empty

    filtered = render_cash_register_page(_register([
        _row(id="citi", name="Card", account_key="CITI"),
    ], account="WISE"))
    assert "No rows match these filters." in filtered
    assert 'href="/admin/finances"' in filtered

    stale = render_cash_register_page(_register([
        _row(id="bill", name="Bill", due_date="2026-12-06", amount_cents=500_000),
    ], balance_stale=True, balance_as_of="2026-11-01"))
    assert "Balance may be out of date" in stale
    assert "First day the projected checking balance goes negative" in stale

    broken = render_cash_register_page(_register(
        [], balance_available=True, sync_error=True, opening_cents=2_500,
    ))
    assert "The bank feed could not be refreshed. Showing the last figures we have, as of" in broken
    assert "MT" in broken


def test_loading_copy_is_not_a_blank_page() -> None:
    page = render_cash_register_page(_register([], loading=True))
    assert "Loading transactions…" in page
    assert "cash-register-skeleton" in page


def test_forecast_workbook_maps_a_certain_macu_draft_and_skips_info_rows() -> None:
    from sales_support_agent.services.cashflow.forecast_seed import (
        accounts_for,
        certainty_for,
        excel_serial_to_date,
        item_from_calendar_row,
    )

    assert excel_serial_to_date(46360).isoformat() == "2026-12-04"
    assert certainty_for("Certain", reliable="Yes", medium="Yes") == "certain"
    assert certainty_for("High", reliable="Yes", medium="Yes") == "likely"
    assert certainty_for("Medium (planned)", reliable="Yes", medium="Yes") == "likely"
    assert certainty_for("Medium", reliable="No", medium="Yes") == "maybe"
    assert accounts_for("Chase Ink minimum", "MACU checking *6297")[1] == "CHASE"
    item = item_from_calendar_row({
        "A": "46363",
        "C": "Fora Financial weekly ACH",
        "D": "-1233.60",
        "E": "MACU outflow",
        "F": "Certain",
        "G": "Yes",
        "I": "Yes",
        "K": "MACU checking *6297 (ACH)",
        "L": "Hardship reduced.",
    })
    assert item is not None
    assert item["amount_cents"] == -123360
    assert item["account_key"] == "MACU"
    assert item["date"] == "2026-12-07"
    assert item_from_calendar_row({
        "A": "46360",
        "C": "INFO: already paid",
        "D": "-18",
        "E": "Already paid — not in running balance",
        "F": "Certain",
        "G": "No",
        "K": "MACU checking *6297",
    }) is None


def test_a_posted_twin_hides_the_planned_row_and_late_waits_out_a_grace_period() -> None:
    register = _register([
        _row(id="aws-plan", name="AWS", due_date="2026-12-02", amount_cents=2900, source="finbot"),
        _row(
            id="aws-bank", name="Amazon web services", source="plaid", record_kind="transaction",
            status="posted", due_date="2026-12-02", amount_cents=2900, account_key="MACU",
        ),
        _row(id="yesterday", name="Brand new bill", due_date="2026-12-03", amount_cents=5000, source="finbot"),
        _row(id="old", name="Unmatched vendor", due_date="2026-11-20", amount_cents=4400, source="recurring"),
    ])
    names = [row["name"] for row in _items(register)]
    assert "AWS" not in names
    assert "Amazon web services" in names
    yesterday = next(row for row in _items(register) if row["name"] == "Brand new bill")
    assert yesterday["display_state"] == "planned"
    old = next(row for row in _items(register) if row["name"] == "Unmatched vendor")
    assert old["display_state"] == "late"
    assert old["late_reason"] == "No matching bank charge since Nov 20"
    page = render_cash_register_page(register)
    assert "No matching bank charge since Nov 20" in page


def test_outflow_venmo_is_not_called_income_and_masks_map_accounts() -> None:
    register = _register([
        _row(
            id="venmo", name="Venmo payment to Alex", event_type="outflow",
            category="revenue", due_date="2026-12-03", amount_cents=4000,
            source="plaid", record_kind="transaction", status="posted",
            account_key="",
        ),
        _row(
            id="macu", name="Grocery", source="plaid", record_kind="transaction",
            status="posted", due_date="2026-12-03", amount_cents=1200,
            description="POS 6297",
        ),
    ], plaid_accounts=[{
        "external_account_id": "acct-6297",
        "name": "Checking",
        "mask": "6297",
        "cash_role": "spendable",
        "subtype": "checking",
    }])
    by_name = {row["name"]: row for row in _items(register)}
    assert by_name["Venmo payment to Alex"]["category"] == "Transfer"
    assert by_name["Venmo payment to Alex"]["account_key"] == "CASH"
    assert by_name["Grocery"]["account_label"] == "MACU ••6297"
    assert by_name["Grocery"]["balance_cents"] is not None


def _charge(name, when, amount=2900):
    return {
        "name": name,
        "account_key": "MACU",
        "event_type": "outflow",
        "amount_cents": amount,
        "date": date.fromisoformat(when),
        "category": "software",
    }


def test_repeating_bills_are_suggested_and_not_added_when_already_planned() -> None:
    from sales_support_agent.services.cashflow.register_plan import suggest_repeating_bills

    charges = [
        _charge("Amazon web services", day)
        for day in ("2026-06-02", "2026-07-02", "2026-08-02", "2026-09-02", "2026-10-02", "2026-11-02")
    ]
    suggestions = suggest_repeating_bills(charges, [], as_of=TODAY)
    assert len(suggestions) == 1
    assert suggestions[0]["cadence"] == "monthly"
    assert suggestions[0]["next_date"] == "2027-01-01"
    skipped = suggest_repeating_bills(
        charges,
        [{"name": "AWS", "amount_cents": 2900, "status": "planned", "event_type": "outflow"}],
        as_of=TODAY,
    )
    assert skipped == []
    dismissed = suggest_repeating_bills(charges, [], as_of=TODAY, dismissed={suggestions[0]["key"]})
    assert dismissed == []
    assert suggest_repeating_bills(charges[:1], [], as_of=TODAY) == []


def test_last_week_explains_why_a_planned_item_did_not_match() -> None:
    register = _register([
        _row(id="none", name="Quiet vendor", due_date="2026-11-25", amount_cents=2200, source="finbot"),
        _row(id="amount-plan", name="Render", due_date="2026-11-26", amount_cents=10000, source="finbot"),
        _row(
            id="amount-bank", name="Render", source="plaid", record_kind="transaction",
            status="posted", due_date="2026-11-26", amount_cents=15000, account_key="MACU",
        ),
        _row(id="date-plan", name="Google", due_date="2026-11-24", amount_cents=5000, source="finbot"),
        _row(
            id="date-bank", name="Google", source="plaid", record_kind="transaction",
            status="posted", due_date="2026-11-10", amount_cents=5000, account_key="MACU",
        ),
        _row(
            id="lonely", name="Brand new software", source="plaid", record_kind="transaction",
            status="posted", due_date="2026-12-03", amount_cents=1800, account_key="MACU",
        ),
    ])
    reasons = {row["name"]: row["reason"] for row in register["last_week"]}
    assert reasons["Quiet vendor"] == "No matching charge"
    assert reasons["Render"] == "Amount differs by $50"
    assert reasons["Google"] == "Date outside window"
    lonely = next(row for row in _items(register) if row["name"] == "Brand new software")
    assert lonely["offer_plan"] is True
    friday = render_cash_register_page(register)
    assert 'id="cash-register-last-week" open' not in friday
    assert "Pay link (optional)" in friday
    assert "Suggested repeating bills" not in friday
    monday = render_cash_register_page(_register([], as_of=date(2026, 12, 7)))
    assert 'id="cash-register-last-week" open' in monday


def test_pay_link_is_read_from_notes_when_the_column_is_empty() -> None:
    import json

    from sales_support_agent.services.cashflow.register_plan import encode_notes, read_pay_url

    encoded = encode_notes("call them", "call them", "https://pay.example/bill")
    register = _register([
        _row(id="linked", name="Fora", due_date="2026-12-08", notes=encoded, pay_url=""),
    ])
    item = next(row for row in _items(register) if row["name"] == "Fora")
    assert item["pay_url"] == "https://pay.example/bill"
    assert item["note"] == "call them"
    assert json.loads(encoded)["pay_url"] == "https://pay.example/bill"
    assert read_pay_url({"notes": encoded}) == "https://pay.example/bill"


def test_income_is_green_and_outflow_is_red_with_signs() -> None:
    page = render_cash_register_page(_register([
        _row(id="in", name="Client", event_type="inflow", due_date="2026-12-08", amount_cents=123456, source="qbo"),
        _row(id="out", name="Payroll", due_date="2026-12-09", amount_cents=100),
    ]))
    assert "+$1,234.56" in page
    assert "−$1.00" in page
    assert "is-in" in page
    assert "is-out" in page
