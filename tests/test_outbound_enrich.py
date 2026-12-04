"""Enrichment orchestrator: once per domain, once per email, budget, dry run."""

import pytest
from sqlalchemy import create_engine

import outbound_contacts as oc
import outbound_enrich as oe
import outbound_instantly_push as push


@pytest.fixture
def engine():
    e = create_engine("sqlite://")
    return e


@pytest.fixture(autouse=True)
def _apollo_fallback_off(monkeypatch):
    """A developer Apollo key must not turn the fallback on inside these tests."""

    monkeypatch.delenv("APOLLO_API_KEY", raising=False)
    monkeypatch.delenv("APOLLO_DAILY_CREDITS", raising=False)


def lead(domain, brand=None):
    brand = brand or domain.split(".")[0].title()
    return {
        "domain": domain, "brand": brand, "niche": "oral care",
        "recipe": "amz_on", "tier": "A", "categories": ["Health"],
        "site_product": "toothpaste tabs",
        "store_profile": {
            "merchant_name": brand,
            "description": "Toothpaste tabs",
            "most_recently_published_product": {"title": "Toothpaste Tabs"},
        },
    }


def finder(emails_by_domain, credits=3):
    calls = []

    def find(domain, *, api_key, max_contacts=2, **kw):
        calls.append(domain)
        cs = [oc.Contact(domain=domain, first_name="A", last_name="B", email=e, title="Founder")
              for e in emails_by_domain.get(domain, [])][:max_contacts]
        return oc.FindResult(domain=domain, contacts=cs, credits_used=credits if cs else 1,
                             reason="" if cs else "No decision-maker found at this domain.")
    find.calls = calls
    return find


def opener(l, c=None):
    return f"{l['brand']} sells toothpaste tabs.", "ai"


def test_no_key_does_nothing(engine):
    r = oe.run_enrichment(engine, [lead("a.com")], api_key="")
    assert r.stopped_reason and r.companies_tried == 0


def test_enriches_stores_and_reports(engine):
    f = finder({"a.com": ["x@a.com", "y@a.com"], "b.com": []})
    r = oe.run_enrichment(engine, [lead("a.com"), lead("b.com")], api_key="k", find=f, write=opener)
    assert r.companies_tried == 2 and r.companies_with_contacts == 1
    assert r.contacts_found == 2 and r.credits_used == 4
    assert r.find_rate == 0.5 and r.credits_per_contact == 2.0
    assert r.dry_run and r.pushed == 0
    assert len(r.samples) == 2 and "toothpaste tabs" in r.samples[0]["opener"]


def test_second_run_never_re_spends_on_same_domain(engine):
    f = finder({"a.com": ["x@a.com"]})
    oe.run_enrichment(engine, [lead("a.com")], api_key="k", find=f, write=opener)
    r = oe.run_enrichment(engine, [lead("a.com")], api_key="k", find=f, write=opener)
    assert f.calls == ["a.com"]
    assert r.skipped_already_enriched == 1 and r.companies_tried == 0


def test_same_email_at_two_domains_is_queued_once(engine):
    f = finder({"a.com": ["shared@x.com"], "b.com": ["shared@x.com"]})
    r = oe.run_enrichment(engine, [lead("a.com"), lead("b.com")], api_key="k", find=f, write=opener)
    assert r.contacts_found == 1


def test_credit_budget_stops_run(engine):
    f = finder({f"d{i}.com": [f"x@d{i}.com"] for i in range(10)}, credits=3)
    r = oe.run_enrichment(engine, [lead(f"d{i}.com") for i in range(10)], api_key="k",
                          find=f, write=opener, credit_budget=6, max_companies=10)
    assert r.credits_used == 6 and "budget" in r.stopped_reason.lower()


def test_max_companies_limits_run(engine):
    f = finder({f"d{i}.com": [f"x@d{i}.com"] for i in range(10)})
    r = oe.run_enrichment(engine, [lead(f"d{i}.com") for i in range(10)], api_key="k",
                          find=f, write=opener, max_companies=3)
    assert r.companies_tried == 3


def test_dry_run_never_pushes_even_with_campaign(engine):
    f = finder({"a.com": ["x@a.com"]})
    called = []
    r = oe.run_enrichment(engine, [lead("a.com")], api_key="k", find=f, write=opener,
                          campaign_id="new-campaign", dry_run=True,
                          push=lambda *a, **k: called.append(1))
    assert not called and r.pushed == 0
    assert len(oe.unpushed(engine)) == 1


def test_live_push_marks_pushed_only_on_success(engine):
    f = finder({"a.com": ["x@a.com"]})
    ok = lambda payload, cid, dry_run=False, **k: push.PushOutcome(  # noqa: E731
        attempted=len(payload), created=len(payload), dry_run=False)
    r = oe.run_enrichment(engine, [lead("a.com")], api_key="k", find=f, write=opener,
                          campaign_id="new-campaign", dry_run=False, push=ok)
    assert r.pushed == 1 and oe.unpushed(engine) == []

    f2 = finder({"b.com": ["y@b.com"]})
    bad = lambda payload, cid, dry_run=False, **k: push.PushOutcome(  # noqa: E731
        attempted=len(payload), dry_run=False, errors=["Instantly returned 500"])
    r2 = oe.run_enrichment(engine, [lead("b.com")], api_key="k", find=f2, write=opener,
                           campaign_id="new-campaign", dry_run=False, push=bad)
    assert r2.pushed == 0 and len(oe.unpushed(engine)) == 1


def test_pushed_lead_carries_brand_and_opener(engine):
    f = finder({"a.com": ["x@a.com"]})
    seen = {}

    def ok(payload, cid, dry_run=False, **k):
        seen["lead"] = payload[0]
        return push.PushOutcome(attempted=1, created=1, dry_run=False)

    oe.run_enrichment(engine, [lead("a.com", "Acme")], api_key="k", find=f, write=opener,
                      campaign_id="new-campaign", dry_run=False, push=ok)
    assert seen["lead"]["company_name"] == "Acme"
    assert "Acme sells toothpaste tabs." in seen["lead"]["personalization"]
    assert seen["lead"]["email"] == "x@a.com"


def test_out_of_credits_stops_run(engine):
    def find(domain, *, api_key, max_contacts=2, **kw):
        return oc.FindResult(domain=domain, reason="Out of contact-finder credits.")
    r = oe.run_enrichment(engine, [lead("a.com"), lead("b.com")], api_key="k", find=find, write=opener)
    assert r.companies_tried == 1 and "credits" in r.stopped_reason.lower()


def test_init_database_creates_enrich_tables():
    from sqlalchemy import inspect
    from sales_support_agent.models.database import init_database
    from sqlalchemy.orm import sessionmaker
    e = create_engine("sqlite://")
    init_database(sessionmaker(bind=e))
    names = set(inspect(e).get_table_names())
    assert {"outbound_enriched", "outbound_enriched_contacts"} <= names


def test_vercel_postgres_skips_ddl(monkeypatch):
    monkeypatch.setenv("VERCEL", "1")
    calls = []

    class Eng:
        class dialect:
            name = "postgresql"

        def begin(self):
            calls.append(1)
            raise AssertionError("no DDL on Vercel")

    oe.ensure_tables(Eng())
    assert calls == []


def test_rewrite_openers_updates_unpushed_only(engine):
    f = finder({"a.com": ["x@a.com"]})
    oe.run_enrichment(engine, [lead("a.com")], api_key="k", find=f, write=opener)
    out = oe.rewrite_openers(engine, [lead("a.com", "Acme")], write=lambda l, c=None: ("New line for Acme.", "ai"))
    assert out["rewritten"] == 1 and out["ai"] == 1
    assert oe.unpushed(engine)[0]["opener"] == "New line for Acme."


def test_push_pending_counts_only_leads_instantly_added(engine):
    oe.ensure_tables(engine)
    for email, domain in (("new@brand.com", "brand.com"), ("old@brand.com", "old.com")):
        oe._record_person(
            engine,
            oc.Contact(domain=domain, first_name="Ada", last_name="Lee", email=email, title="Founder"),
            "Ada note.", "test",
            {"brand": domain.split(".")[0].title(), "categories": "Apparel", "recipe": "amz_off", "tier": "B"},
        )

    def push_fn(payload, campaign_id, dry_run=False, **_kwargs):
        assert {item["email"] for item in payload} == {"new@brand.com", "old@brand.com"}
        return push.PushOutcome(
            attempted=2, created=1, skipped=1, dry_run=False,
            created_emails=["new@brand.com"], skipped_emails=["old@brand.com"],
        )

    out = oe.push_pending(engine, "", dry_run=False, push=push_fn)
    assert out["pushed"] == 1
    from sqlalchemy import text
    with engine.connect() as conn:
        rows = dict(conn.execute(text(
            "SELECT email, pushed_at IS NOT NULL FROM outbound_enriched_contacts"
        )).fetchall())
    assert rows == {"new@brand.com": True, "old@brand.com": True}


def test_push_pending_dry_run_marks_nothing(engine):
    f = finder({"a.com": ["x@a.com"]})
    oe.run_enrichment(engine, [lead("a.com", "Acme")], api_key="k", find=f, write=opener)
    out = oe.push_pending(engine, "camp", dry_run=True)
    assert out["pending"] == 1 and out["pushed"] == 0 and out["dry_run"]
    assert out["preview"][0]["company_name"] == "Acme" and "email" not in out["preview"][0]
    assert len(oe.unpushed(engine)) == 1


def test_email_status_is_stored_on_the_contact(engine):
    def find(domain, *, api_key, max_contacts=2, **kw):
        return oc.FindResult(domain=domain, credits_used=2, contacts=[
            oc.Contact(domain=domain, first_name="A", last_name="B", email=f"a@{domain}",
                       title="Founder", email_status="VERIFIED")])
    oe.run_enrichment(engine, [lead("a.com")], api_key="k", find=find, write=opener)
    from sqlalchemy import text
    with engine.connect() as conn:
        status = conn.execute(text("SELECT email_status FROM outbound_enriched_contacts")).scalar()
    assert status == "VERIFIED"


def test_invalid_filters_failure_is_finished_and_a_normal_miss_is_not(engine):
    oe.ensure_tables(engine)
    oe._record_domain(engine, "petlibro.com", "none", 0, 0, "search returned INVALID_FILTERS: bad host")
    oe._record_domain(engine, "russh.com", "none", 0, 0, "No decision-maker found at this domain.")
    calls = []

    def find(domain, *, api_key, max_contacts=2, **kw):
        calls.append(domain)
        return oc.FindResult(domain=domain, credits_used=1, contacts=[
            oc.Contact(domain=domain, first_name="A", last_name="B", email=f"a@{domain}", title="Founder")])

    r = oe.run_enrichment(engine, [lead("petlibro.com"), lead("russh.com")], api_key="k",
                          find=find, write=opener, already_in_instantly=lambda d: False)
    assert calls == []
    assert r.companies_tried == 0 and r.skipped_already_enriched == 2


def test_old_subdomain_failure_does_not_block_the_brand(engine):
    oe.ensure_tables(engine)
    oe._record_domain(engine, "ca.petlibro.com", "none", 0, 0,
                      "search returned INVALID_FILTERS: websites include host was rejected")
    calls = []

    def find(domain, *, api_key, max_contacts=2, **kw):
        calls.append(domain)
        return oc.FindResult(domain=domain, credits_used=2, contacts=[
            oc.Contact(domain=domain, first_name="A", last_name="B", email="a@petlibro.com",
                       title="Founder", email_status="VERIFIED")])

    first = oe.run_enrichment(engine, [lead("ca.petlibro.com"), lead("shop.petlibro.com")],
                              api_key="k", find=find, write=opener, already_in_instantly=lambda d: False)
    assert calls == ["petlibro.com"] and first.companies_tried == 1
    second = oe.run_enrichment(engine, [lead("uk.petlibro.com")], api_key="k", find=find,
                               write=opener, already_in_instantly=lambda d: False)
    assert second.companies_tried == 0 and calls == ["petlibro.com"]
    from sqlalchemy import text
    with engine.connect() as conn:
        old = conn.execute(text("SELECT reason FROM outbound_enriched WHERE domain = 'ca.petlibro.com'")).scalar()
    assert "INVALID_FILTERS" in old


def test_suppressed_contacts_are_not_pushed(engine):
    import outbound_suppression as suppression
    f = finder({"a.com": ["x@a.com"], "b.com": ["y@b.com"], "c.com": ["z@c.com"]})
    oe.run_enrichment(engine, [lead("a.com"), lead("b.com"), lead("c.com")], api_key="k", find=f, write=opener)
    suppression.add(engine, kind="email", value="x@a.com", reason="opt_out", source="manual")
    suppression.add(engine, kind="domain", value="b.com", reason="hard_bounce", source="manual")
    sent = []

    def ok(payload, cid, dry_run=False, **k):
        sent.extend(lead["email"] for lead in payload)
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    out = oe.push_pending(engine, "camp", dry_run=False, push=ok)
    assert sent == ["z@c.com"] and out["pushed"] == 1 and out["suppressed"] == 2
    assert [row["email"] for row in oe.unpushed(engine)] == []


def test_push_pending_live_marks_pushed(engine):
    f = finder({"a.com": ["x@a.com"]})
    oe.run_enrichment(engine, [lead("a.com")], api_key="k", find=f, write=opener)
    ok = lambda payload, cid, dry_run=False, **k: push.PushOutcome(  # noqa: E731
        attempted=len(payload), created=len(payload), dry_run=False)
    out = oe.push_pending(engine, "camp", dry_run=False, push=ok)
    assert out["pushed"] == 1 and oe.unpushed(engine) == []


def test_push_pending_routes_each_recipe_and_holds_redo_partner(engine, monkeypatch):
    monkeypatch.setenv("OUTBOUND_ROUTE_ALL_TO_AGENT_SDR", "false")
    monkeypatch.delenv("OUTBOUND_INSTANTLY_CAMPAIGN_ID", raising=False)
    recipes = {
        "plan.com": "plan_upgrade",
        "plat.com": "replatform",
        "base.com": "icp_baseline",
        "redo.com": "redo_partner",
        "amz.com": "amz_on",
    }
    emails = {domain: [f"a@{domain}"] for domain in recipes}
    f = finder(emails)

    def one(domain):
        row = lead(domain)
        row["recipe"] = recipes[domain]
        return row

    oe.run_enrichment(engine, [one(domain) for domain in recipes], api_key="k", find=f, write=opener)
    sent = {}

    def record(payload, cid, dry_run=False, **k):
        sent[cid] = sorted(item["email"] for item in payload)
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    out = oe.push_pending(engine, "default-camp", dry_run=False, push=record)
    assert sent[push.RECIPE_CAMPAIGN_MAP["plan_upgrade"]] == ["a@plan.com"]
    assert sent[push.RECIPE_CAMPAIGN_MAP["replatform"]] == ["a@plat.com"]
    assert sent[push.RECIPE_CAMPAIGN_MAP["amz_on"]] == ["a@amz.com"]
    assert sent[push.LIVE_CAMPAIGN_ID] == ["a@base.com"]
    assert "default-camp" not in sent
    assert push.LEGACY_TRIAL_CAMPAIGN_ID not in sent
    assert "a@redo.com" not in [email for emails in sent.values() for email in emails]
    assert out["pushed"] == 4 and out["queued"] == 0 and out["excluded_recipes"] == 1
    assert sorted(row["email"] for row in oe.unpushed(engine)) == ["a@redo.com"]
    assert oe.unpushed(engine, exclude_recipes=push.PUSH_EXCLUDED_RECIPES) == []
    from sqlalchemy import text
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT email, campaign_id FROM outbound_enriched_contacts WHERE pushed_at IS NOT NULL"
        )).fetchall()
    marked = {email: campaign for email, campaign in rows}
    assert marked["a@plan.com"] == push.RECIPE_CAMPAIGN_MAP["plan_upgrade"]
    assert marked["a@base.com"] == push.LIVE_CAMPAIGN_ID
    assert "a@redo.com" not in marked


def test_baseline_is_not_sent_to_the_trial_offer_env(engine, monkeypatch):
    monkeypatch.setenv("OUTBOUND_INSTANTLY_CAMPAIGN_ID", push.LEGACY_TRIAL_CAMPAIGN_ID)
    row = lead("a.com")
    row["recipe"] = "icp_baseline"
    f = finder({"a.com": ["x@a.com"]})
    oe.run_enrichment(engine, [row], api_key="k", find=f, write=opener)
    seen = []

    def record(payload, cid, dry_run=False, **k):
        seen.append(cid)
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    out = oe.push_pending(engine, push.LEGACY_TRIAL_CAMPAIGN_ID, dry_run=False, push=record)
    assert seen == [push.LIVE_CAMPAIGN_ID]
    assert out["queued"] == 0 and out["pushed"] == 1
    assert push.LEGACY_TRIAL_CAMPAIGN_ID not in out["note"]
    assert oe.unpushed(engine) == []


def test_baseline_with_a_plan_signal_stays_on_agent_sdr(engine, monkeypatch):
    monkeypatch.setenv("OUTBOUND_INSTANTLY_CAMPAIGN_ID", push.LEGACY_TRIAL_CAMPAIGN_ID)
    from sales_support_agent.services import outbound_memory as memory

    oe.ensure_tables(engine)
    memory.record_leads(engine, [{
        "domain": "plus.example",
        "brand": "Plus",
        "recipe": "icp_baseline",
        "signals": ["Upgraded their store plan recently"],
        "store_profile": {
            "description": "glass bottle",
            "most_recently_published_product": {"title": "glass bottle"},
        },
    }])
    oe._record_person(
        engine,
        oc.Contact(domain="plus.example", first_name="A", last_name="B", email="a@plus.example", title="Founder"),
        "Plus sells a glass bottle.", "test",
        {"brand": "Plus", "categories": "", "recipe": "icp_baseline", "tier": "B"},
    )
    seen = {}

    def record(payload, cid, dry_run=False, **k):
        seen["campaign"] = cid
        seen["signal"] = payload[0]["custom_variables"]["signal"]
        seen["source"] = payload[0]["custom_variables"].get("source_recipe")
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    out = oe.push_pending(engine, push.LEGACY_TRIAL_CAMPAIGN_ID, dry_run=False, push=record)
    assert seen["campaign"] == push.LIVE_CAMPAIGN_ID
    assert seen["signal"] == "icp_baseline"
    assert seen["source"] is None
    assert out["pushed"] == 1 and out["queued"] == 0


def test_mapped_recipe_still_pushes_when_the_default_campaign_is_unset(engine, monkeypatch):
    monkeypatch.setenv("OUTBOUND_ROUTE_ALL_TO_AGENT_SDR", "false")
    monkeypatch.delenv("OUTBOUND_INSTANTLY_CAMPAIGN_ID", raising=False)
    f = finder({"plus.com": ["a@plus.com"], "base.com": ["a@base.com"]})
    plus = lead("plus.com")
    plus["recipe"] = "plan_upgrade"
    base = lead("base.com")
    base["recipe"] = "icp_baseline"
    oe.run_enrichment(engine, [plus, base], api_key="k", find=f, write=opener)
    sent = []

    def record(payload, cid, dry_run=False, **k):
        sent.append((cid, [item["email"] for item in payload]))
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    out = oe.push_pending(engine, "", dry_run=False, push=record)
    assert sorted((cid, tuple(emails)) for cid, emails in sent) == sorted([
        (push.RECIPE_CAMPAIGN_MAP["plan_upgrade"], ("a@plus.com",)),
        (push.LIVE_CAMPAIGN_ID, ("a@base.com",)),
    ])
    assert out["pending"] == 2 and out["pushed"] == 2 and out["queued"] == 0
    assert push.LEGACY_TRIAL_CAMPAIGN_ID not in out["note"]
    assert oe.unpushed(engine) == []


def test_enrich_domain_list_dry_run_does_not_search_or_store(engine):
    calls = []

    def find(domain, *, api_key, max_contacts=2, **kw):
        calls.append(domain)
        return oc.FindResult(domain=domain)

    out = oe.enrich_domain_list(
        engine, ["https://www.Example.com/path", "example.com", "other.com"],
        api_key="k", dry_run=True, find=find,
    )
    assert out["ok"] and out["dry_run"] and out["recipe"] == "redo_partner"
    assert out["domains"] == ["example.com", "other.com"]
    assert calls == []
    from sqlalchemy import inspect
    assert "outbound_enriched_contacts" not in set(inspect(engine).get_table_names())


def test_enrich_domain_list_tags_redo_partner_and_the_regular_push_skips_it(engine):
    from sales_support_agent.services.outbound_memory import save_store_profiles

    save_store_profiles(engine, [{
        "domain": domain,
        "store_profile": {
            "description": "Toothpaste tabs",
            "most_recently_published_product": {"title": "Toothpaste Tabs"},
        },
    } for domain in ("redo.com", "plus.com")])

    def find(domain, *, api_key, max_contacts=2, **kw):
        return oc.FindResult(domain=domain, credits_used=1, contacts=[
            oc.Contact(domain=domain, first_name="A", last_name="B", email=f"a@{domain}", title="Founder")])

    live = oe.enrich_domain_list(engine, "redo.com, plus.com", api_key="k", dry_run=False, find=find, write=opener)
    assert live["ok"] and live["dry_run"] is False and live["contacts_found"] == 2
    from sqlalchemy import text
    with engine.connect() as conn:
        recipes = conn.execute(text(
            "SELECT domain, recipe FROM outbound_enriched_contacts ORDER BY domain"
        )).fetchall()
    assert recipes == [("plus.com", "redo_partner"), ("redo.com", "redo_partner")]
    # A normal sourced contact is still pushed. The partner rows are not.
    normal = lead("base.com")
    normal["recipe"] = "plan_upgrade"
    oe.run_enrichment(engine, [normal], api_key="k", find=finder({"base.com": ["a@base.com"]}), write=opener)
    sent = []

    def record(payload, cid, dry_run=False, **k):
        sent.extend(item["email"] for item in payload)
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    out = oe.push_pending(engine, "camp", dry_run=False, push=record)
    assert sent == ["a@base.com"] and out["excluded_recipes"] == 2 and out["pushed"] == 1


def test_departed_contact_is_left_out_of_future_pushes(engine):
    """A person already classified as having left the company is not pushed again."""
    from sqlalchemy import text

    oe.run_enrichment(
        engine, [lead("a.com", "Acme")], api_key="k",
        find=finder({"a.com": ["gone@a.com", "stay@a.com"]}), write=opener,
    )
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
            "('e1', 'Gone@A.com', 'ignore', "
            "'automatic reply: departed employee | Departed contact gone@a.com. Nothing sent.'), "
            "('e2', 'stay@a.com', 'ignore', "
            "'automatic reply: out of office | Out of office from stay@a.com. Nothing sent.')"
        ))
    seen = {}

    def capture(payload, cid, dry_run=False, **k):
        seen["emails"] = [row["email"] for row in payload]
        assert row_angle_ok(payload)
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    out = oe.push_pending(engine, "camp", dry_run=False, push=capture)
    assert seen["emails"] == ["stay@a.com"]
    assert out["suppressed"] == 1 and out["pushed"] == 1
    with engine.connect() as conn:
        reason = conn.execute(text(
            "SELECT skip_reason FROM outbound_enriched_contacts WHERE email = 'gone@a.com'"
        )).scalar()
    assert str(reason).startswith("suppressed:departed:gone@a.com")


def test_role_mailbox_is_left_out_of_the_push(engine):
    from sqlalchemy import text

    oe.run_enrichment(
        engine, [lead("box.com", "Boxed")], api_key="k",
        find=finder({"box.com": ["info@box.com", "jane.smith@box.com"]}), write=opener,
    )
    seen = {}

    def capture(payload, cid, dry_run=False, **k):
        seen["emails"] = [row["email"] for row in payload]
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    out = oe.push_pending(engine, "camp", dry_run=False, push=capture)
    assert seen["emails"] == ["jane.smith@box.com"]
    assert out["suppressed"] == 1 and out["pushed"] == 1
    with engine.connect() as conn:
        reason = conn.execute(text(
            "SELECT skip_reason FROM outbound_enriched_contacts WHERE email = 'info@box.com'"
        )).scalar()
    assert str(reason).startswith("suppressed:role:info@box.com")


def test_category_filler_is_held_and_retried_when_a_product_fact_exists(engine, monkeypatch):
    """A category slogan is not sent. A later product fact releases the same contact."""
    from sqlalchemy import text

    from sales_support_agent.services import outbound_memory as memory

    monkeypatch.setattr(
        "sales_support_agent.services.llm_client.llm_available",
        lambda **_kwargs: False,
    )
    sent: list[list[str]] = []

    def capture(payload, cid, dry_run=False, **k):
        sent.append([str(row.get("personalization") or "") for row in payload])
        return push.PushOutcome(attempted=len(payload), created=len(payload), dry_run=False)

    food = lead("food.com", "Kalm")
    food["recipe"] = "abby_reengage"
    food["categories"] = "Food & Drink"
    food["niche"] = "food and drink"
    food.pop("site_product", None)
    food.pop("store_profile", None)
    result = oe.run_enrichment(
        engine, [food], api_key="k", find=finder({"food.com": ["ada@food.com"]}),
        dry_run=False, push=capture,
    )
    assert sent == []
    assert result.pushed == 0
    assert "shopper-visible opener" in result.push_note
    assert oe.unpushed(engine) == []
    with engine.connect() as conn:
        reason = conn.execute(text(
            "SELECT skip_reason FROM outbound_enriched_contacts WHERE email = 'ada@food.com'"
        )).scalar()
    assert str(reason).startswith("held:opener:")
    assert "shopper-visible" in str(reason)

    assert memory.save_store_profiles(engine, [{
        "domain": "food.com",
        "store_profile": {
            "merchant_name": "Kalm",
            "most_recently_published_product": {"title": "Green Chile Salsa"},
            "description": "Roasted green chile salsa",
        },
    }]) == 1
    again = oe.push_pending(engine, "camp", dry_run=False, push=capture)
    assert again["pushed"] == 1
    assert sent and "Green Chile Salsa" in sent[-1][0]
    assert "http" not in sent[-1][0].lower() and "www." not in sent[-1][0].lower()
    assert "shopify" not in sent[-1][0].lower()
    with engine.connect() as conn:
        cleared = conn.execute(text(
            "SELECT skip_reason FROM outbound_enriched_contacts WHERE email = 'ada@food.com'"
        )).scalar()
    assert cleared in ("", None)


def test_missing_store_profile_table_keeps_the_lead(engine, monkeypatch):
    from sales_support_agent.services import outbound_memory as memory

    monkeypatch.setattr(memory, "profile_table_ready", lambda *_args, **_kwargs: False)
    saved = memory.record_leads(engine, [{
        "domain": "kept.com", "brand": "Kept", "recipe": "amz_on",
        "store_profile": {"description": "Green chile salsa"},
    }])
    assert saved == 1
    assert memory.load_leads(engine)[0]["domain"] == "kept.com"
    assert memory.load_store_profiles(engine, ["kept.com"]) == {}


def row_angle_ok(payload):
    for row in payload:
        angle = (row.get("custom_variables") or {}).get("brandAngle", "")
        assert "—" not in str(angle)
    return True
