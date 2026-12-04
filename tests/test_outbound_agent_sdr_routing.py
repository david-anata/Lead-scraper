"""AGENT SDR is the default destination. Issue 629."""

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text

import outbound_campaigns as campaigns
import outbound_contacts as oc
import outbound_enrich as oe
import outbound_instantly_push as push
from sales_support_agent.api import outbound_enrich_job as job
from sales_support_agent.services import outbound_memory as memory

WEEKDAY = datetime(2026, 10, 22, 9, 15, tzinfo=ZoneInfo("America/Denver"))
LIVE = "4f118329-c07e-4279-9c08-12059f2a49f4"


@pytest.fixture
def engine():
    return create_engine("sqlite://")


def _person(engine, email, domain, recipe, *, category="Apparel", opener="Hello there."):
    oe.ensure_tables(engine)
    oe._record_person(
        engine,
        oc.Contact(
            domain=domain, first_name="Ada", last_name="Lee", email=email, title="Founder",
        ),
        opener, "test",
        {
            "brand": domain.split(".")[0].title(),
            "categories": category,
            "recipe": recipe,
            "tier": "B",
        },
    )


def _hold(engine, email):
    oe._set_opener_hold(engine, email, "no shopper-visible opener")


def _capture():
    sent = {}

    def record(payload, campaign_id, dry_run=False, **_kwargs):
        sent.setdefault(campaign_id, []).extend(item["email"] for item in payload)
        sent.setdefault("_bodies", []).extend(payload)
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    return sent, record


def test_blank_category_becomes_ecommerce():
    lead = push.build_lead(
        {"email": "ada@blank.com", "first_name": "Ada", "title": "Founder"},
        {"brand": "Blank", "domain": "blank.com", "categories": "", "niche": "", "recipe": "amz_off"},
        "Hello.",
    )
    assert lead["custom_variables"]["category"] == "ecommerce"
    named = push.build_lead(
        {"email": "ada@blank.com", "first_name": "Ada"},
        {"brand": "Blank", "domain": "blank.com", "categories": "", "niche": "Oral Care"},
        "Hello.",
    )
    assert named["custom_variables"]["category"] == "oral care"


def test_kill_switch_defaults_on_and_only_false_zero_or_off_disable(monkeypatch):
    monkeypatch.delenv(push.ROUTE_ALL_TO_AGENT_SDR_ENV, raising=False)
    assert push.route_all_to_agent_sdr() is True
    for value in ("true", "1", "on", "yes", "no", "FALSE "):
        monkeypatch.setenv(push.ROUTE_ALL_TO_AGENT_SDR_ENV, value)
        if value == "FALSE ":
            assert push.route_all_to_agent_sdr() is False
        else:
            assert push.route_all_to_agent_sdr() is True
    for value in ("false", "0", "off", " OFF "):
        monkeypatch.setenv(push.ROUTE_ALL_TO_AGENT_SDR_ENV, value)
        assert push.route_all_to_agent_sdr() is False


def test_all_routed_recipes_go_to_agent_sdr_and_exclusions_do_not(engine, monkeypatch):
    monkeypatch.delenv(push.ROUTE_ALL_TO_AGENT_SDR_ENV, raising=False)
    monkeypatch.setattr(oe._openers, "opener_hold_reason", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(oe._openers, "angle_hold_reason", lambda *_args, **_kwargs: "")
    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE outbound_campaigns SET status = 'cut', campaign_id = 'table-camp' "
            "WHERE recipe_key = 'plan_upgrade'"
        ))
        conn.execute(text(
            "UPDATE outbound_campaigns SET campaign_id = 'table-amz' WHERE recipe_key = 'amz_on'"
        ))
    routed = {
        "amz_on": "on.com",
        "amz_off": "off.com",
        "plan_upgrade": "plan.com",
        "replatform": "plat.com",
        "replatformed": "moved.com",
        "icp_baseline": "base.com",
        "social_surge": "social.com",
    }
    for recipe, domain in routed.items():
        _person(engine, f"ada@{domain}", domain, recipe, category="" if recipe == "amz_off" else "Apparel")
    _person(engine, "ada@redo.com", "redo.com", "redo_partner")
    _person(engine, "ada@sales.com", "sales.com", "sales_org")
    _person(engine, "ada@abby.com", "abby.com", "abby_reengage")
    _person(engine, "ada@band.com", "band.com", "amz_on__under_10k")
    sent, record = _capture()
    out = oe.push_pending(engine, "default-camp", dry_run=False, push=record)
    live = set(sent.get(LIVE, []))
    assert live == {f"ada@{domain}" for domain in routed.values()}
    assert "ada@redo.com" not in live
    assert "ada@sales.com" not in live
    assert "ada@band.com" not in live
    assert sent.get(push.RECIPE_CAMPAIGN_MAP["abby_reengage"]) == ["ada@abby.com"]
    assert "table-camp" not in sent and "table-amz" not in sent and "default-camp" not in sent
    assert out["excluded_recipes"] == 1
    blank = next(body for body in sent["_bodies"] if body["email"] == "ada@off.com")
    assert blank["custom_variables"]["category"] == "ecommerce"
    assert push.LIVE_CAMPAIGN_ID == LIVE

    monkeypatch.setenv(push.ROUTE_ALL_TO_AGENT_SDR_ENV, "false")
    # The live push already marked the routed rows. Add one fresh amz_on contact.
    _person(engine, "ada@ontwo.com", "ontwo.com", "amz_on")
    sent_off, record_off = _capture()
    oe.push_pending(engine, "default-camp", dry_run=False, push=record_off)
    assert sent_off.get("table-amz") == ["ada@ontwo.com"]
    assert LIVE not in sent_off


def test_held_contacts_release_and_push_in_one_hourly_run_within_daily_max(engine, monkeypatch):
    monkeypatch.delenv(push.ROUTE_ALL_TO_AGENT_SDR_ENV, raising=False)
    monkeypatch.setenv("PROSPEO_API_KEY", "k" * 20)
    monkeypatch.setenv("OUTBOUND_PUSH_ENABLED", "true")
    monkeypatch.setenv("OUTBOUND_AUTO_ENRICH", "true")
    monkeypatch.setattr(push, "AGENT_SDR_DAILY_MAX_LEADS", 400)
    recipes = ("amz_off", "icp_baseline", "plan_upgrade", "amz_on")
    for index, recipe in enumerate(recipes):
        email = f"ada{index}@{recipe}.com"
        _person(engine, email, f"{recipe}.com", recipe, category="" if index == 0 else "Apparel", opener="Held.")
        _hold(engine, email)
        with engine.begin() as conn:
            conn.execute(text(
                "UPDATE outbound_enriched_contacts SET created_at = :t WHERE email = :e"
            ), {"t": f"2026-10-01 08:0{index}:00", "e": email})
    _person(engine, "info@rolebox.com", "rolebox.com", "amz_off", opener="Held.")
    _hold(engine, "info@rolebox.com")
    _person(engine, "optout@gone.com", "gone.com", "amz_on", opener="Held.")
    _hold(engine, "optout@gone.com")
    import outbound_suppression as suppression
    suppression.add(engine, kind="email", value="optout@gone.com", reason="opt_out", source="manual")
    _person(engine, "left@departed.com", "departed.com", "plan_upgrade", opener="Held.")
    _hold(engine, "left@departed.com")
    with engine.begin() as conn:
        conn.execute(text(
            """
            CREATE TABLE abby_handled (
                email_id TEXT PRIMARY KEY, lead TEXT, action TEXT, detail TEXT
            )
            """
        ))
        conn.execute(text(
            "INSERT INTO abby_handled (email_id, lead, action, detail) VALUES "
            "('e1', 'left@departed.com', 'ignore', 'departed employee')"
        ))
    memory.record_leads(engine, [{
        "domain": "foreign.com", "brand": "Foreign", "recipe": "amz_off", "country": "GB",
    }])
    _person(engine, "ada@foreign.com", "foreign.com", "amz_off", opener="Held.")
    _hold(engine, "ada@foreign.com")
    _person(engine, "ada@abby.com", "abbyhold.com", "abby_reengage", opener="Held.")
    _hold(engine, "ada@abby.com")

    sent, record = _capture()
    out = job.run_enrich_job(
        now=WEEKDAY, engine=engine, leads=[], find=lambda *a, **k: None,
        write=lambda *a, **k: ("x", "test"), push=record, in_instantly=lambda _d: False,
    )
    assert out["ran"] is True
    pushed = set(sent.get(LIVE, []))
    assert pushed == {f"ada{index}@{recipe}.com" for index, recipe in enumerate(recipes)}
    assert len(pushed) <= push.AGENT_SDR_DAILY_MAX_LEADS
    assert set(sent) <= {LIVE, "_bodies"}
    blank = next(body for body in sent["_bodies"] if body["email"] == "ada0@amz_off.com")
    assert blank["custom_variables"]["category"] == "ecommerce"
    with engine.connect() as conn:
        reasons = dict(conn.execute(text(
            "SELECT email, COALESCE(skip_reason, '') FROM outbound_enriched_contacts"
        )).fetchall())
    assert reasons["info@rolebox.com"].startswith("suppressed:role:")
    assert reasons["optout@gone.com"].startswith("suppressed:")
    assert reasons["left@departed.com"].startswith("suppressed:departed:")
    assert reasons["ada@foreign.com"].startswith("suppressed:country:")
    assert str(reasons["ada@abby.com"]).startswith("held:opener:")
    assert all(reasons[email] in ("", None) for email in pushed)


def test_daily_max_leads_stops_the_rest_until_the_next_day(engine, monkeypatch):
    monkeypatch.delenv(push.ROUTE_ALL_TO_AGENT_SDR_ENV, raising=False)
    monkeypatch.setattr(push, "AGENT_SDR_DAILY_MAX_LEADS", 2)
    monkeypatch.setattr(oe._openers, "opener_hold_reason", lambda *_a, **_k: "")
    monkeypatch.setattr(oe._openers, "angle_hold_reason", lambda *_a, **_k: "")
    for index in range(3):
        email = f"ada{index}@off.com"
        _person(engine, email, f"off{index}.com", "amz_off")
        with engine.begin() as conn:
            conn.execute(text(
                "UPDATE outbound_enriched_contacts SET created_at = :t WHERE email = :e"
            ), {"t": f"2026-10-01 08:0{index}:00", "e": email})
    sent, record = _capture()
    first = oe.push_pending(engine, "", dry_run=False, push=record)
    assert sent[LIVE] == ["ada0@off.com", "ada1@off.com"]
    assert first["pushed"] == 2
    assert "daily_max_leads" in first["note"]
    sent_again, record_again = _capture()
    second = oe.push_pending(engine, "", dry_run=False, push=record_again)
    assert second["pushed"] == 0
    assert LIVE not in sent_again or sent_again.get(LIVE) == []
    with engine.connect() as conn:
        waiting = conn.execute(text(
            "SELECT email FROM outbound_enriched_contacts WHERE pushed_at IS NULL"
        )).scalar()
    assert waiting == "ada2@off.com"


def test_long_brand_angle_stays_held_on_routes_that_are_not_agent_sdr(engine, monkeypatch):
    monkeypatch.delenv(push.ROUTE_ALL_TO_AGENT_SDR_ENV, raising=False)

    def shopper(_lead):
        return "Emporia sells a battery.", " ".join(["Shoppers"] * 21)

    monkeypatch.setattr(oe._openers, "shopper_lines", shopper)
    monkeypatch.setattr(oe._openers, "opener_hold_reason", lambda *_a, **_k: "")
    _person(engine, "ada@emporiaenergy.com", "emporiaenergy.com", "abby_reengage", opener="Held.")
    _hold(engine, "ada@emporiaenergy.com")
    _person(engine, "ada@off.com", "off.com", "amz_off", opener="Held.")
    _hold(engine, "ada@off.com")
    assert oe.release_held_openers(engine) == 1
    with engine.connect() as conn:
        reasons = dict(conn.execute(text(
            "SELECT email, COALESCE(skip_reason, '') FROM outbound_enriched_contacts"
        )).fetchall())
    assert reasons["ada@off.com"] == ""
    assert str(reasons["ada@emporiaenergy.com"]).startswith("held:opener:")


def test_old_baseline_leads_are_eligible_and_enriched_before_amz_off(engine):
    campaigns.ensure_tables(engine)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO outbound_campaigns "
            "(campaign_id, name, recipe_key, recipe_aliases, storeleads_filters, "
            "status, daily_cap, template_ref) VALUES ("
            ":campaign_id, 'baseline', 'icp_baseline', '', :filters, 'active', 25, 'icp_baseline')"
        ), {"campaign_id": LIVE, "filters": '{"f:p":"shopify"}'})
    memory.record_leads(engine, [
        {"domain": "oldbase.com", "brand": "Old", "recipe": "icp_baseline", "categories": "Apparel"},
        {"domain": "off.com", "brand": "Off", "recipe": "amz_off", "categories": "Apparel"},
    ])
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE outbound_contacted_domains SET first_seen_at = :t WHERE domain = :d"
        ), [
            {"t": "2020-01-01 00:00:00", "d": "oldbase.com"},
            {"t": "2026-11-01 00:00:00", "d": "off.com"},
        ])
    ordered = oe.order_leads_for_enrich(
        engine, memory.load_leads(engine, limit=1000),
        since_utc=datetime(2026, 11, 20, 6, 0, 0),
    )
    domains = [lead["domain"] for lead in ordered]
    assert "oldbase.com" in domains and "off.com" in domains
    assert domains.index("oldbase.com") < domains.index("off.com")
    assert oe.baseline_company_is_new("2020-01-01") is False
