"""Campaign table, StoreLeads sourcing, and the Monday score.

These never call Instantly. Proposals stay status='proposed'.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text

import outbound_campaign_score as score
import outbound_campaign_source as source
import outbound_campaigns as campaigns
import outbound_enrich as oe
import outbound_instantly_push as push

def _save_product(engine, domain: str, title: str) -> None:
    from sales_support_agent.services.outbound_memory import save_store_profiles

    save_store_profiles(engine, [{
        "domain": domain,
        "store_profile": {
            "description": title,
            "most_recently_published_product": {"title": title},
        },
    }])


DENVER = ZoneInfo("America/Denver")
NOW = datetime(2026, 10, 26, 12, tzinfo=timezone.utc)  # a Monday


@pytest.fixture
def engine():
    return create_engine("sqlite://")


def test_approved_ceilings_are_825_companies_and_396_credits(engine, monkeypatch):
    """Env can lower the company and credit ceilings. It cannot raise them."""

    assert source.COMPANY_CAP == 825
    assert source._CREDITS_PER_300_COMPANIES == 144
    assert source.CREDIT_CAP == 396
    assert source.CREDIT_CAP == source._CREDITS_PER_300_COMPANIES * source.COMPANY_CAP // 300

    monkeypatch.delenv("OUTBOUND_ENRICH_DAILY_COMPANIES", raising=False)
    monkeypatch.delenv("OUTBOUND_ENRICH_DAILY_CREDITS", raising=False)
    assert source.sourcing_company_cap() == 825

    monkeypatch.setenv("OUTBOUND_ENRICH_DAILY_COMPANIES", "900")
    assert source.sourcing_company_cap() == 825
    monkeypatch.setenv("OUTBOUND_ENRICH_DAILY_COMPANIES", "400")
    assert source.sourcing_company_cap() == 400

    monkeypatch.delenv("OUTBOUND_ENRICH_DAILY_COMPANIES", raising=False)
    monkeypatch.setenv("OUTBOUND_ENRICH_DAILY_CREDITS", "1000")
    oe.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO outbound_enriched (domain, status, contacts_found, credits_used) "
            "VALUES ('spent.com', 'found', 1, 400)"
        ))
    room, reason = source.company_room_today(engine, NOW)
    assert room == 0
    assert reason == "daily credit cap reached"


def test_seed_uses_only_confirmed_filters():
    for row in campaigns.SEED_ROWS:
        resolved = campaigns.resolve_filters(row["storeleads_filters"], NOW)
        assert set(resolved) <= campaigns.CONFIRMED_FILTERS
        for key in resolved:
            assert not str(key).startswith("_")


def test_shared_floor_and_the_four_signal_filters():
    by_key = {row["recipe_key"]: row for row in campaigns.SEED_ROWS}
    for key in ("amz_on", "amz_off", "plan_upgrade", "replatform"):
        resolved = campaigns.resolve_filters(by_key[key]["storeleads_filters"], NOW)
        assert resolved["f:p"] == "shopify"
        assert resolved["f:ds"] == "Active"
        assert resolved["f:cc"] == "US"
        assert resolved["f:it"] == "email"
        assert resolved["f:ermin"] == campaigns.MONTHLY_FLOOR_CENTS
        assert resolved["f:ermax"] == campaigns.MONTHLY_CEILING_CENTS
    assert campaigns.resolve_filters(by_key["amz_on"]["storeleads_filters"], NOW)["f:scs"] == "Amazon"
    off = campaigns.resolve_filters(by_key["amz_off"]["storeleads_filters"], NOW)
    assert off["f:scs"] == "Amazon" and off["f:scs:op"] == "not"
    plan = campaigns.resolve_filters(by_key["plan_upgrade"]["storeleads_filters"], NOW)
    assert plan["f:plan"] == "Shopify Plus"
    plan_min = datetime.strptime(plan["f:last_plan_change_at:min"], "%Y-%m-%dT%H:%M:%S.000Z").replace(tzinfo=timezone.utc)
    assert plan_min == NOW - timedelta(days=90)
    moved = campaigns.resolve_filters(by_key["replatform"]["storeleads_filters"], NOW)
    assert moved["f:last_platform"] == "woocommerce,magento,bigcommerce"
    assert moved["f:last_platform:op"] == "or"
    moved_min = datetime.strptime(moved["f:last_platform_change_at:min"], "%Y-%m-%dT%H:%M:%S.000Z").replace(tzinfo=timezone.utc)
    assert moved_min == NOW - timedelta(days=120)
    assert by_key["abby_reengage"]["storeleads_filters"] is None
    assert by_key["replatform"]["recipe_aliases"] == "replatformed"


def test_unconfirmed_filter_keys_are_dropped():
    resolved = campaigns.resolve_filters(
        {"f:p": "shopify", "f:not_real": "x", "_note": "no"}, NOW,
    )
    assert resolved == {"f:p": "shopify", "f:cc": "US", "f:cc:op": "or"}


def test_seed_and_alias_routing(engine):
    campaigns.ensure_tables(engine)
    routing = campaigns.load_routing(engine)
    assert routing.available
    assert routing.by_recipe["amz_on"] == "8e0df427-1f18-43ac-b0c6-e8ea787123d7"
    assert routing.by_recipe["replatformed"] == routing.by_recipe["replatform"]
    assert routing.by_recipe["abby_reengage"] == "907d32fd-d6db-4ce6-8edc-485b78cce120"
    assert "replatformed" not in routing.blocked


def test_empty_table_is_not_a_routing_source(engine):
    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM outbound_campaigns"))
    routing = campaigns.load_routing(engine)
    assert routing.available is False


def test_cut_and_proposed_are_blocked(engine):
    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE outbound_campaigns SET status = 'cut' WHERE recipe_key = 'plan_upgrade'"
        ))
    routing = campaigns.load_routing(engine)
    assert "plan_upgrade" in routing.blocked
    assert "plan_upgrade" not in routing.by_recipe
    assert routing.by_recipe["amz_on"]


def test_push_pending_uses_the_table_and_holds_cut_recipes(engine, monkeypatch):
    monkeypatch.setenv("OUTBOUND_ROUTE_ALL_TO_AGENT_SDR", "false")
    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE outbound_campaigns SET campaign_id = 'table-camp' WHERE recipe_key = 'amz_on'"
        ))
        conn.execute(text(
            "UPDATE outbound_campaigns SET status = 'cut' WHERE recipe_key = 'plan_upgrade'"
        ))
    oe.ensure_tables(engine)
    _save_product(engine, "on.com", "running shoes")
    _save_product(engine, "plan.com", "glass bottle")
    oe._record_person(
        engine,
        SimpleNamespace(email="a@on.com", domain="on.com", first_name="A", last_name="B",
                        title="Founder", linkedin_url="", email_status=""),
        "On sells running shoes.", "test",
        {"brand": "On", "categories": "", "recipe": "amz_on", "tier": "B"},
    )
    oe._record_person(
        engine,
        SimpleNamespace(email="a@plan.com", domain="plan.com", first_name="A", last_name="B",
                        title="Founder", linkedin_url="", email_status=""),
        "Plan sells a glass bottle.", "test",
        {"brand": "Plan", "categories": "", "recipe": "plan_upgrade", "tier": "B"},
    )
    sent = {}

    def record(leads, campaign_id, dry_run=False):
        sent[campaign_id] = [lead["email"] for lead in leads]
        return push.PushOutcome(attempted=len(leads), created=len(leads), dry_run=False)

    out = oe.push_pending(engine, "default-camp", dry_run=False, push=record)
    assert sent == {"table-camp": ["a@on.com"]}
    assert out["held"] == 1
    assert len(oe.unpushed(engine)) == 1


def test_push_pending_falls_back_when_the_table_is_empty(engine, monkeypatch):
    monkeypatch.setenv("OUTBOUND_ROUTE_ALL_TO_AGENT_SDR", "false")
    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM outbound_campaigns"))
    oe.ensure_tables(engine)
    _save_product(engine, "plan.com", "glass bottle")
    oe._record_person(
        engine,
        SimpleNamespace(email="a@plan.com", domain="plan.com", first_name="A", last_name="B",
                        title="Founder", linkedin_url="", email_status=""),
        "Plan sells a glass bottle.", "test",
        {"brand": "Plan", "categories": "", "recipe": "plan_upgrade", "tier": "B"},
    )
    sent = {}

    def record(leads, campaign_id, dry_run=False):
        sent[campaign_id] = [lead["email"] for lead in leads]
        return push.PushOutcome(attempted=len(leads), created=len(leads), dry_run=False)

    oe.push_pending(engine, "default-camp", dry_run=False, push=record)
    assert sent == {push.RECIPE_CAMPAIGN_MAP["plan_upgrade"]: ["a@plan.com"]}


def test_push_pending_falls_back_when_the_table_cannot_be_read(engine, monkeypatch):
    monkeypatch.setenv("OUTBOUND_ROUTE_ALL_TO_AGENT_SDR", "false")

    def explode(_engine):
        raise RuntimeError("database down")

    monkeypatch.setattr(campaigns, "load_routing", explode)
    oe.ensure_tables(engine)
    _save_product(engine, "off.com", "running shoes")
    oe._record_person(
        engine,
        SimpleNamespace(email="a@off.com", domain="off.com", first_name="A", last_name="B",
                        title="Founder", linkedin_url="", email_status=""),
        "Off sells running shoes.", "test",
        {"brand": "Off", "categories": "", "recipe": "amz_off", "tier": "B"},
    )
    sent = {}

    def record(leads, campaign_id, dry_run=False):
        sent[campaign_id] = [lead["email"] for lead in leads]
        return push.PushOutcome(attempted=len(leads), created=len(leads), dry_run=False)

    oe.push_pending(engine, "", dry_run=False, push=record)
    assert sent == {push.RECIPE_CAMPAIGN_MAP["amz_off"]: ["a@off.com"]}


def _fit_store(name, **over):
    row = {
        "name": name,
        "merchant_name": str(name).split(".")[0].title(),
        "country_code": "US",
        "categories": "Beauty & Skincare",
        "estimated_sales_yearly": 5_000_000_00,
        "tags": "",
    }
    row.update(over)
    return row


def test_sourcing_records_the_recipe_and_skips_contacted_domains(engine):
    from sales_support_agent.services.outbound_memory import load_leads, record_leads

    record_leads(engine, [{"domain": "seen.com", "brand": "Seen", "recipe": "old"}])
    calls = []

    def fetch(api_key, **kwargs):
        calls.append(kwargs["extra_params"])
        filters = kwargs["extra_params"]
        if filters.get("f:scs:op") == "not":
            domains = [
                _fit_store("off.com"),
                _fit_store("uk-off.com", country_code="GB"),
                _fit_store("distro.com", tags="distributor"),
                _fit_store("norow.com", estimated_sales_yearly=None),
            ]
        elif filters.get("f:scs") == "Amazon" and "f:plan" not in filters and "f:last_platform" not in filters:
            domains = [
                _fit_store("on.com"),
                _fit_store("seen.com"),
                _fit_store("events.com", merchant_name="City Events", categories="Gifts"),
                _fit_store("app.com", merchant_name="Glow App"),
            ]
        elif filters.get("f:plan") == "Shopify Plus":
            domains = [_fit_store("plus.com"), _fit_store("services.com", categories="Beauty Services")]
        elif "f:last_platform" in filters:
            domains = [_fit_store("moved.com"), _fit_store("multi.com", merchant_name="Multi-Brand Home")]
        else:
            domains = []
        return SimpleNamespace(domains=domains, next_cursor=None, error="")

    out = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=300,
    )
    by_domain = {lead["domain"]: lead["recipe"] for lead in load_leads(engine)}
    assert by_domain["on.com"] == "amz_on"
    assert by_domain["off.com"] == "amz_off"
    assert by_domain["plus.com"] == "plan_upgrade"
    assert by_domain["moved.com"] == "replatform"
    assert by_domain["seen.com"] == "old"
    assert out["skipped_seen"] >= 1
    assert "seen.com" not in {lead["domain"] for lead in out["leads"]}
    blocked = {"uk-off.com", "distro.com", "norow.com", "events.com", "app.com", "services.com", "multi.com"}
    assert blocked.isdisjoint({lead["domain"] for lead in out["leads"]})
    assert out["skipped_unfit"] >= len(blocked)
    sent_keys = set().union(*(call.keys() for call in calls))
    assert sent_keys <= campaigns.CONFIRMED_FILTERS
    assert any(call.get("f:scs:op") == "not" for call in calls)
    platforms = [call.get("f:last_platform") for call in calls if call.get("f:last_platform")]
    assert platforms == ["woocommerce", "magento", "bigcommerce"]
    assert all("," not in platform for platform in platforms)
    assert all(call.get("f:ermin") == campaigns.MONTHLY_FLOOR_CENTS for call in calls)
    assert all(call.get("f:ermax") == campaigns.MONTHLY_CEILING_CENTS for call in calls)
    assert {call.get("f:ermax") for call in calls} == {campaigns.MONTHLY_CEILING_CENTS}


def test_share_company_room_pays_caps_that_fit_and_splits_when_they_do_not():
    assert source.share_company_room([40, 40, 30, 25], 300) == [40, 40, 30, 25]
    assert source.share_company_room([100, 100, 100, 100], 300) == [75, 75, 75, 75]
    assert source.share_company_room([100, 100, 100, 100, 100], 300) == [60, 60, 60, 60, 60]
    assert source.share_company_room([100, 100, 100, 100], 1) == [1, 0, 0, 0]


def test_grant_unused_room_gives_leftover_room_to_recipes_that_can_continue():
    assert source.grant_unused_room([False, True, True, True], 74) == [0, 25, 25, 24]
    assert source.grant_unused_room([True, True, True, True], 0) == [0, 0, 0, 0]
    assert source.grant_unused_room([False, False, False, False], 200) == [0, 0, 0, 0]
    assert source.grant_unused_room([True, True, True, True], 200) == [50, 50, 50, 50]


def _domains_for(filters, count):
    if filters.get("f:scs:op") == "not":
        prefix = "off"
    elif filters.get("f:plan") == "Shopify Plus":
        prefix = "plus"
    elif filters.get("f:last_platform"):
        prefix = "moved"
    elif filters.get("f:scs") == "Amazon":
        prefix = "on"
    else:
        prefix = "other"
    return [_fit_store(f"{prefix}{index}.com") for index in range(count)]


def test_sourcing_pays_each_seed_cap_when_the_room_can_hold_them(engine):
    def fetch(api_key, **kwargs):
        return SimpleNamespace(domains=_domains_for(kwargs["extra_params"], 80), next_cursor=None, error="")

    out = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=300,
    )
    recorded = {item["recipe_key"]: item["recorded"] for item in out["campaigns"]}
    assert recorded["amz_on"] >= 40
    assert recorded["amz_off"] >= 40
    assert recorded["plan_upgrade"] >= 30
    assert recorded["replatform"] >= 25
    assert out["recorded"] == 300


def test_baseline_stays_at_25_when_leftover_room_remains(engine):
    """AGENT SDR takes its cap. Leftover room stays with the signal campaigns."""

    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO outbound_campaigns "
            "(campaign_id, name, recipe_key, recipe_aliases, storeleads_filters, "
            "status, daily_cap, template_ref) VALUES ("
            ":campaign_id, :name, 'icp_baseline', '', :filters, 'active', 25, 'icp_baseline')"
        ), {
            "campaign_id": push.LIVE_CAMPAIGN_ID,
            "name": "icp_baseline|standard|us_shopify_1m_20m",
            "filters": (
                '{"f:p":"shopify","f:ds":"Active","f:cc":"US","f:it":"email",'
                '"f:ermin":8333333,"f:ermax":166666666}'
            ),
        })
    seen = []

    def fetch(api_key, **kwargs):
        seen.append(kwargs["extra_params"])
        return SimpleNamespace(domains=_domains_for(kwargs["extra_params"], 80), next_cursor=None, error="")

    out = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=800,
    )
    recorded = {item["recipe_key"]: item["recorded"] for item in out["campaigns"]}
    assert recorded["icp_baseline"] == 25
    baseline_calls = [call for call in seen if call.get("f:ermin") == 8_333_333]
    assert baseline_calls
    assert baseline_calls[0]["f:ermax"] == 166_666_666
    assert baseline_calls[0]["f:p"] == "shopify"
    assert baseline_calls[0]["f:ds"] == "Active"
    assert baseline_calls[0]["f:it"] == "email"
    assert baseline_calls[0]["f:cc"] == "US"


def test_room_above_the_daily_caps_is_offered_to_recipes_that_can_fill_it(engine):
    """Four caps of 100 are 400. A 600 company ceiling still has 200 left."""

    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text("UPDATE outbound_campaigns SET daily_cap = 100"))

    def fetch(api_key, **kwargs):
        return SimpleNamespace(domains=_domains_for(kwargs["extra_params"], 250), next_cursor=None, error="")

    out = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=600,
    )
    recorded = {item["recipe_key"]: item["recorded"] for item in out["campaigns"]}
    assert recorded == {"amz_on": 150, "amz_off": 150, "plan_upgrade": 150, "replatform": 150}
    assert out["recorded"] == 600


def test_failed_record_retries_the_same_rank(engine):
    calls = {"n": 0}

    def fetch(api_key, **kwargs):
        filters = kwargs["extra_params"]
        if filters.get("f:scs") != "Amazon" or filters.get("f:scs:op") == "not" or filters.get("f:plan") or filters.get("f:last_platform"):
            return SimpleNamespace(domains=[], next_cursor=None, error="")
        calls["n"] += 1
        if filters.get("f:rankmax"):
            return SimpleNamespace(domains=[_fit_store("later.com", rank=9999)], next_cursor=None, error="")
        return SimpleNamespace(domains=[_fit_store("first.com", rank=10000)], next_cursor=None, error="")

    def fail(leads, recipe_key):
        return 0

    missed = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch,
        company_room=1, record=fail,
    )
    assert missed["recorded"] == 0
    saved = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=1,
    )
    assert [lead["domain"] for lead in saved["leads"]] == ["first.com"]


def test_sourcing_at_cap_100_still_gives_replatform_leads(engine):
    """Five live caps of 100 do not fit in the 300 company ceiling.

    abby_reengage has no StoreLeads filters, so it takes none of the room.
    The other four at 100 are 400. A first-come walk would stop before
    replatform. The room is shared instead: 75 each.
    """

    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text("UPDATE outbound_campaigns SET daily_cap = 100"))

    def fetch(api_key, **kwargs):
        return SimpleNamespace(domains=_domains_for(kwargs["extra_params"], 120), next_cursor=None, error="")

    out = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=300,
    )
    recorded = {item["recipe_key"]: item["recorded"] for item in out["campaigns"]}
    assert "abby_reengage" not in recorded
    assert recorded == {"amz_on": 75, "amz_off": 75, "plan_upgrade": 75, "replatform": 75}
    assert out["recorded"] == 300
    assert all(item["recorded"] <= 100 for item in out["campaigns"])


def test_sourcing_gives_unused_share_to_later_recipes(engine):
    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text("UPDATE outbound_campaigns SET daily_cap = 100"))

    def fetch(api_key, **kwargs):
        filters = kwargs["extra_params"]
        count = 1 if (
            filters.get("f:scs") == "Amazon"
            and filters.get("f:scs:op") != "not"
            and "f:plan" not in filters
            and "f:last_platform" not in filters
        ) else 120
        return SimpleNamespace(domains=_domains_for(filters, count), next_cursor=None, error="")

    out = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=300,
    )
    recorded = {item["recipe_key"]: item["recorded"] for item in out["campaigns"]}
    assert recorded["amz_on"] == 1
    assert recorded["amz_off"] == 100
    assert recorded["plan_upgrade"] == 100
    assert recorded["replatform"] == 99
    assert out["recorded"] == 300


def test_sourcing_stops_at_the_company_and_credit_caps(engine):
    def fetch(api_key, **kwargs):
        return SimpleNamespace(
            domains=[_fit_store(f"brand{index}.com") for index in range(10)],
            next_cursor=None, error="",
        )

    out = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=1,
    )
    assert out["recorded"] == 1

    oe.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO outbound_enriched (domain, status, contacts_found, credits_used) "
            "VALUES ('spent.com', 'found', 1, 1100)"
        ))
    calls = []

    def fetch_again(api_key, **kwargs):
        calls.append(1)
        return SimpleNamespace(domains=[], next_cursor=None, error="")

    stopped = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch_again,
    )
    assert stopped["recorded"] == 0
    assert stopped["stopped_reason"] == "daily credit cap reached"
    assert calls == []


def test_amz_off_resumes_past_pages_already_read_and_stops_at_five(engine):
    """A later morning continues after the saved cursor and still requests five pages."""

    calls: dict[str, list] = {}

    def fetch(api_key, **kwargs):
        filters = kwargs["extra_params"]
        if filters.get("f:scs:op") == "not":
            label = "off"
        else:
            label = "other"
        calls.setdefault(label, []).append(kwargs.get("cursor"))
        step = len(calls[label])
        return SimpleNamespace(
            domains=[_fit_store(f"{label}-{step}.example")],
            next_cursor=f"{label}-{step}",
            error="",
        )

    first = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=300,
    )
    assert len(calls["off"]) == source._MAX_PAGES
    assert calls["off"][0] is None
    assert calls["off"][-1] == f"off-{source._MAX_PAGES - 1}"
    assert first["recorded"] > 0

    calls.clear()
    source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=300,
    )
    assert calls["off"][0] == f"off-{source._MAX_PAGES}"
    assert len(calls["off"]) == source._MAX_PAGES


def test_held_recipes_are_not_pulled_unless_explicitly_enabled():
    held = {
        "recipe_key": "churned_tool",
        "recipe_aliases": "",
        "status": "cut",
        "daily_cap": 0,
        "campaign_id": "a04a958c-6546-5ba0-a97d-586446d2b580",
        "name": "churned_tool|hold|no_trial_offer_ingest",
        "storeleads_filters": {"f:p": "shopify"},
    }
    growth = {
        "recipe_key": "new_growth_app",
        "recipe_aliases": "",
        "status": "cut",
        "daily_cap": 0,
        "campaign_id": "593df58d-f073-51c0-9cc9-b475a50a6a79",
        "name": "new_growth_app|hold|no_trial_offer_ingest",
        "storeleads_filters": {"f:p": "shopify"},
    }
    live = {
        "recipe_key": "plan_upgrade",
        "recipe_aliases": "",
        "status": "active",
        "daily_cap": 30,
        "campaign_id": push.RECIPE_CAMPAIGN_MAP["plan_upgrade"],
        "name": "plan_upgrade|standard|us_plus_90d",
        "storeleads_filters": {"f:plan": "Shopify Plus"},
    }
    rows = [held, growth, live]
    assert source.legacy_recipe_pull_reason("churned_tool", rows, {}) == "held recipe has no live campaign"
    assert source.legacy_recipe_pull_reason("new_growth_app", rows, {}) == "held recipe has no live campaign"
    assert source.legacy_recipe_pull_reason(
        "churned_tool", rows, {"churned_tool.enabled": "true"},
    ) == ""
    assert source.legacy_recipe_pull_reason("icp_baseline", rows, {}) == ""
    assert "already sources" in source.legacy_recipe_pull_reason("plan_upgrade", rows, {})
    throttled = {**live, "status": "throttled"}
    assert source.legacy_recipe_pull_reason("plan_upgrade", [throttled], {}) == ""
    assert "already sources" in source.legacy_recipe_pull_reason("replatformed", [{
        **live, "recipe_key": "replatform", "recipe_aliases": "replatformed",
    }], {})
    assert source.legacy_recipe_pull_reason("churned_tool", None, {}) == ""


def test_protected_campaign_ids_do_not_change_the_sourcing_gate(monkeypatch):
    """OUTBOUND_PROTECTED_CAMPAIGN_IDS refuses an Instantly push only.

    An active filtered campaign still counts as already sourced, including
    when its id is on that list. Pausing it here would change who gets pulled.
    """

    campaign_id = push.RECIPE_CAMPAIGN_MAP["plan_upgrade"]
    monkeypatch.setenv("OUTBOUND_PROTECTED_CAMPAIGN_IDS", campaign_id)
    assert campaign_id in push.protected_campaigns()
    live = {
        "recipe_key": "plan_upgrade",
        "recipe_aliases": "",
        "status": "active",
        "daily_cap": 30,
        "campaign_id": campaign_id,
        "name": "plan_upgrade|standard|us_plus_90d",
        "storeleads_filters": {"f:plan": "Shopify Plus"},
    }
    assert source.legacy_recipe_pull_reason("plan_upgrade", [live], {}) == source.ALREADY_SOURCED_REASON
    paused = {**live, "status": "cut", "daily_cap": 0}
    assert source.legacy_recipe_pull_reason("plan_upgrade", [paused], {}) == "held recipe has no live campaign"
    throttled = {**live, "status": "throttled"}
    assert source.legacy_recipe_pull_reason("plan_upgrade", [throttled], {}) == ""


def test_judge_requires_150_contacted_and_does_not_change_volume():
    assert campaigns.judge_metrics(149, 5, 1, 1, 0) == (False, "insufficient")
    assert campaigns.judge_metrics(200, None, 1, 1, 0) == (False, "insufficient")
    assert campaigns.judge_metrics(200, 5, 1, 1, 0) == (True, "boost")
    assert campaigns.judge_metrics(200, 5, 1, 10, 0) == (True, "cut")
    assert campaigns.judge_metrics(200, 1, 0.1, 1, 0) == (True, "throttle")
    assert campaigns.judge_metrics(200, 2, 0.2, 1, 0.2) == (True, "hold")


def _daily(engine, rows):
    with engine.begin() as conn:
        conn.execute(text(
            """
            CREATE TABLE instantly_campaign_daily (
                campaign_id TEXT, day TEXT, contacted INTEGER,
                bounced INTEGER, meetings INTEGER
            )
            """
        ))
        conn.execute(text(
            """
            CREATE TABLE abby_handled (
                email_id TEXT PRIMARY KEY, campaign_id TEXT, category TEXT,
                action TEXT, detail TEXT, created_at TEXT
            )
            """
        ))
        for row in rows:
            conn.execute(text(
                "INSERT INTO instantly_campaign_daily (campaign_id, day, contacted, bounced, meetings) "
                "VALUES (:campaign_id, :day, :contacted, :bounced, :meetings)"
            ), row)


def test_weekly_score_proposes_and_does_not_activate_or_change_caps(engine):
    campaigns.ensure_tables(engine)
    before = {
        row["recipe_key"]: (row["status"], row["daily_cap"])
        for row in campaigns.list_campaigns(engine)
    }
    amz = "8e0df427-1f18-43ac-b0c6-e8ea787123d7"
    _daily(engine, [{
        "campaign_id": amz, "day": "2026-10-20",
        "contacted": 200, "bounced": 2, "meetings": 2,
    }])
    with engine.begin() as conn:
        for index in range(10):
            conn.execute(text(
                "INSERT INTO abby_handled (email_id, campaign_id, category, action, detail, created_at) "
                "VALUES (:id, :campaign, 'interested', 'reply', 'thanks', '2026-10-21 15:00:00')"
            ), {"id": f"email-{index}", "campaign": amz})
    monday = datetime(2026, 10, 26, 7, tzinfo=DENVER)
    result = score.run_weekly_score(engine, now=monday)
    assert result["ran"] is True
    assert result["blocked"] == []
    amz_score = next(item for item in result["scores"] if item["campaign_id"] == amz)
    assert amz_score["contacted"] == 200
    assert amz_score["positive_per_100"] == 5.0
    assert amz_score["meetings_per_100"] == 1.0
    assert amz_score["bounce_pct"] == 1.0
    assert amz_score["opt_out_pct"] == 0.0
    assert amz_score["judged"] == 1
    assert amz_score["action"] == "boost"
    assert result["proposed"]
    assert all(item["action"] == "boost" for item in result["proposed"])
    after = campaigns.list_campaigns(engine)
    for row in after:
        if row["recipe_key"] in before:
            assert (row["status"], row["daily_cap"]) == before[row["recipe_key"]]
        else:
            assert row["status"] == "proposed"
            assert row["daily_cap"] == 0
            assert set(campaigns.resolve_filters(row["storeleads_filters"], monday)) <= campaigns.CONFIRMED_FILTERS
    proposed_ids = {row["campaign_id"] for row in after if row["status"] == "proposed"}
    assert proposed_ids.isdisjoint(set(push.RECIPE_CAMPAIGN_MAP.values()))


def test_weekly_score_reads_the_instantly_daily_columns(engine):
    """The analytics sync stores date, positive, unsubscribed, meetings_booked."""

    campaigns.ensure_tables(engine)
    amz = "8e0df427-1f18-43ac-b0c6-e8ea787123d7"
    with engine.begin() as conn:
        conn.execute(text(
            """
            CREATE TABLE instantly_campaign_daily (
                date TEXT NOT NULL, campaign_id TEXT NOT NULL, contacted INTEGER,
                positive INTEGER, bounced INTEGER, unsubscribed INTEGER,
                meetings_booked INTEGER
            )
            """
        ))
        conn.execute(text(
            "INSERT INTO instantly_campaign_daily "
            "(date, campaign_id, contacted, positive, bounced, unsubscribed, meetings_booked) "
            "VALUES ('2026-10-20', :campaign, 200, 8, 2, 1, 2)"
        ), {"campaign": amz})
        conn.execute(text(
            """
            CREATE TABLE abby_handled (
                email_id TEXT PRIMARY KEY, campaign_id TEXT, category TEXT,
                action TEXT, detail TEXT, created_at TEXT
            )
            """
        ))
        conn.execute(text(
            "INSERT INTO abby_handled (email_id, campaign_id, category, action, detail, created_at) "
            "VALUES ('one', :campaign, 'interested', 'reply', '', '2026-10-21 15:00:00')"
        ), {"campaign": amz})
    result = score.run_weekly_score(engine, now=datetime(2026, 10, 26, 7, tzinfo=DENVER))
    amz_score = next(item for item in result["scores"] if item["campaign_id"] == amz)
    assert amz_score["positive_per_100"] == 0.5
    assert amz_score["meetings_per_100"] == 1.0
    assert amz_score["bounce_pct"] == 1.0
    assert amz_score["opt_out_pct"] == 0.5
    assert "Abby classified positive=1" in amz_score["detail"]
    assert amz_score["action"] == "throttle"


def test_weekly_score_does_not_judge_under_150_or_invent_a_missing_table(engine):
    campaigns.ensure_tables(engine)
    amz = "8e0df427-1f18-43ac-b0c6-e8ea787123d7"
    _daily(engine, [{
        "campaign_id": amz, "day": "2026-10-20",
        "contacted": 149, "bounced": 0, "meetings": 0,
    }])
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO abby_handled (email_id, campaign_id, category, action, detail, created_at) "
            "VALUES ('one', :campaign, 'interested', 'reply', '', '2026-10-21 15:00:00')"
        ), {"campaign": amz})
    result = score.run_weekly_score(engine, now=datetime(2026, 10, 26, 7, tzinfo=DENVER))
    amz_score = next(item for item in result["scores"] if item["campaign_id"] == amz)
    assert amz_score["action"] == "insufficient"
    assert amz_score["judged"] == 0
    assert result["proposed"] == []

    bare = create_engine("sqlite://")
    missing = score.run_weekly_score(bare, now=datetime(2026, 10, 26, 7, tzinfo=DENVER))
    assert missing["ran"] is False
    assert "instantly_campaign_daily" in missing["blocked"]
    assert missing["scores"] == []


def test_weekly_score_notes_a_missing_abby_campaign_column(engine):
    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text(
            """
            CREATE TABLE instantly_campaign_daily (
                campaign_id TEXT, day TEXT, contacted INTEGER, bounced INTEGER, meetings INTEGER
            )
            """
        ))
        conn.execute(text(
            "INSERT INTO instantly_campaign_daily (campaign_id, day, contacted, bounced, meetings) "
            "VALUES ('8e0df427-1f18-43ac-b0c6-e8ea787123d7', '2026-10-20', 200, 2, 2)"
        ))
        conn.execute(text(
            "CREATE TABLE abby_handled (email_id TEXT PRIMARY KEY, category TEXT, created_at TEXT)"
        ))
    result = score.run_weekly_score(engine, now=datetime(2026, 10, 26, 7, tzinfo=DENVER))
    amz_score = next(item for item in result["scores"] if item["campaign_id"].startswith("8e0d"))
    assert "abby_handled.campaign_id" in amz_score["detail"]
    assert amz_score["action"] == "insufficient"
    assert result["proposed"] == []


def test_score_route_waits_for_monday_morning_denver():
    from sales_support_agent.api import outbound_campaign_score_job as job

    app = FastAPI()
    app.state.settings = SimpleNamespace(internal_api_key="internal-test-key")
    app.include_router(job.router)
    client = TestClient(app)

    class Tuesday:
        @classmethod
        def now(cls, tz):
            return datetime(2026, 10, 27, 7, tzinfo=tz)

    class MondayAfternoon:
        @classmethod
        def now(cls, tz):
            return datetime(2026, 10, 26, 15, tzinfo=tz)

    monkey = pytest.MonkeyPatch()
    monkey.setattr(job, "datetime", Tuesday)
    response = client.post(
        "/api/jobs/outbound-campaign-score/at-1300",
        headers={"X-Internal-Api-Key": "internal-test-key"},
    )
    assert response.status_code == 200
    assert response.json()["status"] == "skipped"
    monkey.setattr(job, "datetime", MondayAfternoon)
    response = client.post(
        "/api/jobs/outbound-campaign-score/run",
        headers={"X-Internal-Api-Key": "internal-test-key"},
    )
    assert response.json()["status"] == "skipped"
    monkey.undo()


def test_stale_cursor_continues_from_the_rank_watermark(engine):
    """A dead cursor must not reread the top of -rank."""

    def fetch(api_key, **kwargs):
        filters = kwargs["extra_params"]
        if filters.get("f:scs:op") != "not":
            return SimpleNamespace(domains=[], next_cursor=None, error="")
        if kwargs.get("cursor") == "dead-cursor":
            return SimpleNamespace(domains=[], next_cursor=None, error="cursor expired")
        if filters.get("f:rankmax"):
            return SimpleNamespace(
                domains=[_fit_store("fresh-off.com", rank=7000)],
                next_cursor=None,
                error="",
            )
        return SimpleNamespace(
            domains=[_fit_store("old-off.com", rank=8000)],
            next_cursor=None,
            error="",
        )

    first = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=50,
    )
    assert "old-off.com" in {lead["domain"] for lead in first["leads"]}
    with engine.begin() as conn:
        updated = conn.execute(text(
            "UPDATE outbound_sync_state SET value = 'dead-cursor' "
            "WHERE key LIKE 'storeleads:amz_off:%' AND key NOT LIKE :suffix"
        ), {"suffix": "%:rank"})
    assert updated.rowcount == 1
    second = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=50,
    )
    assert "fresh-off.com" in {lead["domain"] for lead in second["leads"]}
    assert "old-off.com" not in {lead["domain"] for lead in second["leads"]}


def test_revenue_band_experiments_stay_off_and_do_not_create_a_campaign(engine, monkeypatch):
    calls = []

    def fetch(api_key, **kwargs):
        calls.append(kwargs["extra_params"])
        return SimpleNamespace(domains=[_fit_store("band.com")], next_cursor=None, error="")

    quiet = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=20,
    )
    assert all("__" not in str(item["recipe_key"]) for item in quiet["campaigns"])
    assert not any(call.get("f:ermax") == 999_999 for call in calls)

    monkeypatch.setenv("OUTBOUND_REVENUE_BAND_EXPERIMENTS", "true")
    calls.clear()
    loud = source.source_active_campaigns(
        engine, api_key="storeleads-key", now=NOW, fetch=fetch, company_room=300,
    )
    tagged = [item for item in loud["campaigns"] if item["recipe_key"] == "amz_off__under_10k"]
    assert tagged
    assert tagged[0]["campaign_id"] == ""
    under = [call for call in calls if call.get("f:ermax") == 999_999 and call.get("f:ermin") == 100_000]
    assert any(call.get("f:scs:op") == "not" for call in under)
    plan_band = [
        call for call in calls
        if call.get("f:plan") == "Shopify Plus" and call.get("f:ermax") == 999_999
    ]
    assert plan_band
    assert "f:last_plan_change_at:min" in plan_band[0]
    moved_band = [
        call for call in calls
        if call.get("f:last_platform") and call.get("f:ermax") == 999_999
    ]
    assert moved_band
    assert "f:last_platform_change_at:min" in moved_band[0]
    target, status, route = push.resolve_recipe_campaign("amz_off__under_10k", ["amz_off__under_10k", "band:under_10k"])
    assert target == "" and status == "queued" and route == ""
    parent, parent_status, parent_route = push.resolve_recipe_campaign("amz_off", ["route:amz_off"])
    assert parent_status == "routed" and parent_route == "amz_off" and parent


def test_agent_sdr_restart_migration_is_data_only():
    sql = (
        Path(__file__).parents[1] / "sales_support_agent/migrations/20261120_icp_baseline_agent_sdr.sql"
    ).read_text(encoding="utf-8")
    lowered = sql.lower()
    assert "4f118329-c07e-4279-9c08-12059f2a49f4" in sql
    assert "71add6d5-0096-52df-a6e2-66135fbe22e4" in sql
    assert "icp_baseline|hold|no_trial_offer_ingest" in sql
    assert "include_in_daily = 1" in lowered
    assert "8333333" in sql and "166666666" in sql
    assert "daily_cap" in lowered and "25" in sql
    for forbidden in ("create table", "alter table", "drop table", "unpause"):
        assert forbidden not in lowered


def test_migration_seeds_the_five_campaigns_and_locks_down_the_role():
    sql = (
        Path(__file__).parents[1] / "sales_support_agent/migrations/20261030_outbound_campaigns.sql"
    ).read_text(encoding="utf-8")
    for row in campaigns.SEED_ROWS:
        assert row["campaign_id"] in sql
    assert "replatformed" in sql
    assert "f:scs:op" in sql
    assert "Shopify Plus" in sql
    assert "woocommerce,magento,bigcommerce" in sql
    assert "ENABLE ROW LEVEL SECURITY" in sql
    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE outbound_campaigns TO agent_app" in sql
    assert "CREATE POLICY outbound_campaigns_agent_app" in sql
