"""Apollo fallback for the hourly enrich job. HTTP is mocked. No live APIs."""

from sqlalchemy import create_engine, text

import outbound_apollo as apollo
import outbound_contacts as oc
import outbound_enrich as oe
from sales_support_agent.api import outbound_enrich_job as job


def no_sleep(_seconds):
    return None


def engine():
    return create_engine("sqlite://")


def lead(domain):
    brand = domain.split(".")[0].title()
    return {
        "domain": domain,
        "brand": brand,
        "niche": "oral care",
        "recipe": "amz_on",
        "tier": "A",
        "categories": ["Health"],
        "site_product": "toothpaste tabs",
        "store_profile": {
            "merchant_name": brand,
            "description": "Toothpaste tabs",
            "most_recently_published_product": {"title": "Toothpaste Tabs"},
        },
    }


def _apollo_person(domain, *, status="verified", email=None):
    return {
        "id": "p1",
        "first_name": "Ann",
        "last_name": "Lee",
        "title": "Founder",
        "linkedin_url": "https://linkedin.com/in/ann",
        "email": email or f"ann@{domain}",
        "email_status": status,
    }


def router(*, prospeo, apollo_search, apollo_match, calls):
    """One fake HTTP client. ``prospeo`` is 'credits', 'none', or 'unverified'."""

    state = {"domain": ""}

    def post(url, *, key, body, timeout=25):
        calls.append((url, body))
        if url == oc.PROSPEO_SEARCH_URL:
            if prospeo == "credits":
                return 402, {"error": True, "error_code": "INSUFFICIENT_CREDITS", "message": "quota exceeded"}
            if prospeo == "unverified":
                return 200, {"error": False, "results": [
                    {"person": {"person_id": "pro-1", "current_job_title": "Founder"}},
                ]}
            return 400, {"error": True, "error_code": "NO_RESULTS"}
        if url == oc.PROSPEO_ENRICH_URL:
            return 200, {
                "error": False,
                "person": {
                    "person_id": "pro-1",
                    "first_name": "Ann",
                    "current_job_title": "Founder",
                    "email": {"email": "ann@brand.com", "status": "UNVERIFIED"},
                },
            }
        if url == apollo.APOLLO_SEARCH_URL:
            state["domain"] = (body.get("q_organization_domains_list") or [""])[0]
            return 200, apollo_search(state["domain"])
        if url == apollo.APOLLO_MATCH_URL:
            assert body["reveal_personal_emails"] is False
            assert body["reveal_phone_number"] is False
            return 200, apollo_match(state["domain"])
        raise AssertionError(url)

    return post


def _verified_search(domain):
    return {"people": [{"id": "p1", "title": "Founder", "has_email": True}]}


def _verified_match(domain):
    return {"person": _apollo_person(domain), "credits_consumed": 1}


def _run(db, post, *, apollo_key="a" * 20, budget=10, domains=("a.com", "b.com")):
    return oe.run_enrichment(
        db,
        [lead(domain) for domain in domains],
        api_key="k" * 20,
        post=post,
        sleep=no_sleep,
        apollo_api_key=apollo_key,
        apollo_credit_budget=budget,
        write=lambda item, _contact=None: (f"{item['brand']} sells toothpaste tabs.", "ai"),
        write_angle=lambda item, _contact=None: ("", "none"),
    )


def test_verified_prospeo_contact_does_not_call_apollo():
    calls = []

    def post(url, *, key, body, timeout=25):
        calls.append(url)
        if url == oc.PROSPEO_SEARCH_URL:
            return 200, {"error": False, "results": [
                {"person": {"person_id": "pro-1", "current_job_title": "Founder"}},
            ]}
        if url == oc.PROSPEO_ENRICH_URL:
            return 200, {
                "error": False,
                "person": {
                    "person_id": "pro-1",
                    "first_name": "Ann",
                    "last_name": "Lee",
                    "current_job_title": "Founder",
                    "linkedin_url": "",
                    "email": {"email": "ann@brand.com", "status": "VERIFIED"},
                },
            }
        raise AssertionError(url)

    db = engine()
    report = _run(db, post, domains=("brand.com",))
    assert report.contacts_prospeo == 1
    assert report.contacts_apollo == 0
    assert report.apollo_domains == 0
    assert not any(url.startswith("https://api.apollo.io") for url in calls)
    with db.connect() as conn:
        provider = conn.execute(text(
            "SELECT provider FROM outbound_enriched_contacts"
        )).scalar()
    assert provider == "prospeo"


def test_prospeo_out_of_credits_uses_apollo_for_the_rest_of_the_run():
    calls = []
    post = router(
        prospeo="credits",
        apollo_search=_verified_search,
        apollo_match=_verified_match,
        calls=calls,
    )
    db = engine()
    report = _run(db, post)
    prospeo_calls = [url for url, _body in calls if url == oc.PROSPEO_SEARCH_URL]
    apollo_calls = [url for url, _body in calls if url == apollo.APOLLO_SEARCH_URL]
    assert prospeo_calls == [oc.PROSPEO_SEARCH_URL]
    assert apollo_calls == [apollo.APOLLO_SEARCH_URL, apollo.APOLLO_SEARCH_URL]
    assert report.contacts_apollo == 2
    assert report.contacts_prospeo == 0
    assert report.apollo_credits_used == 2
    assert report.credits_used == 0
    assert report.prospeo_exhausted
    assert report.stopped_reason == ""
    assert report.skip_reasons["prospeo_out_of_credits"] == 2
    with db.connect() as conn:
        providers = conn.execute(text(
            "SELECT provider FROM outbound_enriched_contacts ORDER BY email"
        )).scalars().all()
    assert providers == ["apollo", "apollo"]
    from datetime import datetime
    from zoneinfo import ZoneInfo
    spent = oe.enriched_since(
        db, datetime(2020, 1, 1, tzinfo=ZoneInfo("America/Denver")),
    )
    assert spent["apollo_credits"] == 2
    assert spent["credits"] == 0


def test_prospeo_rate_limit_uses_apollo_without_skipping_prospeo_later():
    calls = []
    prospeo_calls = {"n": 0}

    def post(url, *, key, body, timeout=25):
        calls.append(url)
        if url == oc.PROSPEO_SEARCH_URL:
            prospeo_calls["n"] += 1
            # The first search is retried through every 429 wait, then gives up.
            if prospeo_calls["n"] <= len(oc.RETRY_WAITS) + 1:
                return 429, {}
            return 400, {"error": True, "error_code": "NO_RESULTS"}
        if url == apollo.APOLLO_SEARCH_URL:
            return 200, _verified_search("")
        if url == apollo.APOLLO_MATCH_URL:
            domain = "a.com" if calls.count(apollo.APOLLO_SEARCH_URL) == 1 else "b.com"
            return 200, _verified_match(domain)
        raise AssertionError(url)

    report = _run(engine(), post)
    assert prospeo_calls["n"] > 1
    assert report.contacts_apollo == 2
    assert not report.prospeo_exhausted
    assert report.skip_reasons["prospeo_rate_limit"] == 1
    assert report.skip_reasons["prospeo_no_person"] == 1


def test_prospeo_no_result_uses_apollo():
    calls = []
    post = router(
        prospeo="none",
        apollo_search=_verified_search,
        apollo_match=_verified_match,
        calls=calls,
    )
    report = _run(engine(), post, domains=("brand.com",))
    assert report.contacts_apollo == 1
    assert report.samples[0]["provider"] == "apollo"
    assert report.samples[0]["email"] == "ann@brand.com"
    assert any(url == apollo.APOLLO_MATCH_URL for url, _body in calls)
    assert report.skip_reasons["prospeo_no_person"] == 1


def test_prospeo_unverified_email_uses_apollo():
    calls = []
    post = router(
        prospeo="unverified",
        apollo_search=_verified_search,
        apollo_match=_verified_match,
        calls=calls,
    )
    report = _run(engine(), post, domains=("brand.com",))
    assert report.contacts_apollo == 1
    assert report.contacts_prospeo == 0
    assert report.skip_reasons["prospeo_no_verified_email"] == 1
    assert [url for url, _body in calls if url == oc.PROSPEO_ENRICH_URL]


def test_apollo_unverified_extrapolated_and_placeholder_emails_are_skipped():
    cases = (
        ("unverified", "ann@brand.com"),
        ("extrapolated", "guessed@brand.com"),
        ("verified", "email_not_unlocked@domain.com"),
    )
    for status, email in cases:
        calls = []

        def match(_domain, status=status, email=email):
            return {"person": _apollo_person("brand.com", status=status, email=email), "credits_consumed": 1}

        post = router(prospeo="none", apollo_search=_verified_search, apollo_match=match, calls=calls)
        report = _run(engine(), post, domains=("brand.com",))
        assert report.contacts_found == 0, status
        assert report.contacts_apollo == 0
        assert report.skipped_apollo_unverified == 1
        assert report.skip_reasons["apollo_unverified"] == 1
        assert report.as_dict()["contacts_found"] == 0


def test_missing_apollo_key_disables_fallback(caplog):
    calls = []
    post = router(
        prospeo="none",
        apollo_search=_verified_search,
        apollo_match=_verified_match,
        calls=calls,
    )
    db = engine()
    with caplog.at_level("INFO"):
        report = _run(db, post, apollo_key="", domains=("brand.com",))
    assert report.contacts_found == 0
    assert report.apollo_domains == 0
    assert not any(url == apollo.APOLLO_SEARCH_URL for url, _body in calls)
    assert "APOLLO_API_KEY" in caplog.text
    assert "disabled" in caplog.text.lower()
    assert report.skip_reasons["apollo_disabled"] == 1
    with db.connect() as conn:
        status = conn.execute(text(
            "SELECT status, reason FROM outbound_enriched WHERE domain = 'brand.com'"
        )).one()
    assert status[0] == "none"
    assert "Apollo unavailable" not in (status[1] or "")


def test_missing_key_still_stops_the_run_when_prospeo_is_out_of_credits():
    calls = []
    post = router(
        prospeo="credits",
        apollo_search=_verified_search,
        apollo_match=_verified_match,
        calls=calls,
    )
    report = _run(engine(), post, apollo_key="")
    assert report.companies_tried == 1
    assert "credits" in report.stopped_reason.lower()
    assert not any(url.startswith("https://api.apollo.io") for url, _body in calls)


def test_apollo_cap_stops_further_matches():
    calls = []
    post = router(
        prospeo="none",
        apollo_search=lambda domain: {
            "people": [
                {"id": "p1", "title": "Founder", "has_email": True},
                {"id": "p2", "title": "CEO", "has_email": True},
            ],
        },
        apollo_match=lambda domain: {
            "person": _apollo_person(domain, email=f"ann@{domain}"),
            "credits_consumed": 1,
        },
        calls=calls,
    )
    db = engine()
    report = _run(db, post, budget=1)
    match_calls = [url for url, _body in calls if url == apollo.APOLLO_MATCH_URL]
    assert match_calls == [apollo.APOLLO_MATCH_URL]
    assert report.contacts_apollo == 1
    assert report.apollo_credits_used == 1
    assert report.skipped_apollo_cap == 1
    assert report.stopped_reason == ""
    with db.connect() as conn:
        statuses = dict(conn.execute(text(
            "SELECT domain, status FROM outbound_enriched"
        )).fetchall())
    assert statuses["a.com"] == "found"
    assert statuses["b.com"] == "none"


def test_apollo_client_obeys_credit_budget_before_the_second_match():
    calls = []

    def post(url, *, key, body, timeout=25):
        calls.append(url)
        if url == apollo.APOLLO_SEARCH_URL:
            return 200, {"people": [
                {"id": "p1", "title": "Founder", "has_email": True},
                {"id": "p2", "title": "CEO", "has_email": True},
            ]}
        return 200, {"person": _apollo_person("brand.com"), "credits_consumed": 1}

    found = apollo.find_contacts(
        "brand.com", api_key="a" * 12, credit_budget=1, post=post, sleep=no_sleep, max_contacts=2,
    )
    assert [url for url in calls if url == apollo.APOLLO_MATCH_URL] == [apollo.APOLLO_MATCH_URL]
    assert [item.email for item in found.contacts] == ["ann@brand.com"]
    assert found.credits_used == 1
    assert found.contacts[0].source == "apollo"


def test_search_request_filters_verified_buyers_and_match_does_not_reveal_phone(monkeypatch):
    captured = []

    class Response:
        def __init__(self, payload):
            self.status_code = 200
            self._payload = payload

        def json(self):
            return self._payload

    def fake_post(url, **kwargs):
        captured.append((url, kwargs))
        if url == apollo.APOLLO_SEARCH_URL:
            return Response({"people": [{"id": "p1", "title": "Founder", "has_email": True}]})
        return Response({"credits_consumed": 1, "person": _apollo_person("brand.com")})

    monkeypatch.setattr(apollo.requests, "post", fake_post)
    found = apollo.find_contacts("https://www.brand.com", api_key="a" * 12, sleep=no_sleep)
    search_params = captured[0][1]["params"]
    titles = [value for key, value in search_params if key == "person_titles[]"]
    domains = [value for key, value in search_params if key == "q_organization_domains_list[]"]
    statuses = [value for key, value in search_params if key == "contact_email_status[]"]
    assert "founder" in titles
    assert domains == ["brand.com"]
    assert statuses == ["verified"]
    assert captured[0][1]["headers"]["x-api-key"] == "a" * 12
    match = captured[1][1]
    assert match["params"]["reveal_personal_emails"] == "false"
    assert match["params"]["reveal_phone_number"] == "false"
    assert match["json"]["id"] == "p1"
    assert found.contacts[0].email == "ann@brand.com"
    assert "a" * 12 not in found.reason


def test_daily_cap_reads_spent_apollo_credits(monkeypatch):
    from datetime import datetime

    monkeypatch.setenv("APOLLO_DAILY_CREDITS", "1")
    monkeypatch.setenv("APOLLO_API_KEY", "a" * 20)
    monkeypatch.setenv("PROSPEO_API_KEY", "k" * 20)
    monkeypatch.setenv("OUTBOUND_AUTO_ENRICH", "true")
    monkeypatch.setenv("OUTBOUND_PUSH_ENABLED", "true")
    now = datetime(2026, 10, 22, 9, 0, tzinfo=job.ZoneInfo("America/Denver"))
    db = engine()
    oe.ensure_tables(db)
    with db.begin() as conn:
        conn.execute(text(
            "INSERT INTO outbound_enriched "
            "(domain, status, contacts_found, credits_used, apollo_credits, reason, enriched_at) "
            "VALUES ('old.com', 'found', 1, 0, 1, '', :t)"
        ), {"t": job._start_of_day_utc(now)})

    def find(domain, *, api_key, max_contacts=2, **_kwargs):
        return oc.FindResult(domain=domain, reason="No decision-maker found at this domain.")

    called = []

    def apollo_find(domain, **_kwargs):
        called.append(domain)
        raise AssertionError("daily cap should block Apollo")

    out, _posts = _job_run(db, now, find, apollo_find)
    assert out["ran"]
    assert called == []
    assert out["report"]["skipped_apollo_cap"] >= 1
    assert out["apollo_credits_today"] == 1


def _job_run(db, now, find, apollo_find):
    from tests.test_outbound_enrich_job import write, ok_push
    posts = []
    out = job.run_enrich_job(
        now=now,
        engine=db,
        leads=[lead("brand.com")],
        find=find,
        apollo_find=apollo_find,
        write=write,
        push=ok_push,
        post_slack=posts.append,
        in_instantly=lambda _domain: False,
    )
    return out, posts


def test_summary_names_both_providers():
    text_out = job.summary_text({
        "credits_today": 4,
        "apollo_credits_today": 2,
        "pushed": 1,
        "push_enabled": True,
        "report": {
            "companies_tried": 3,
            "companies_with_contacts": 2,
            "contacts_found": 2,
            "credits_used": 3,
            "apollo_credits_used": 1,
            "contacts_prospeo": 1,
            "contacts_apollo": 1,
            "skip_reasons": {"prospeo_no_person": 1, "apollo_unverified": 2},
        },
    })
    assert "Prospeo credits: 3" in text_out
    assert "Apollo credits: 1" in text_out
    assert "prospeo 1, apollo 1" in text_out
    assert "prospeo_no_person 1" in text_out
    assert "apollo_unverified 2" in text_out


def test_apollo_server_error_leaves_the_domain_retryable():
    calls = []

    def post(url, *, key, body, timeout=25):
        calls.append(url)
        if url == oc.PROSPEO_SEARCH_URL:
            return 402, {"error": True, "error_code": "INSUFFICIENT_CREDITS"}
        if url == apollo.APOLLO_SEARCH_URL:
            return 500, {"error": "unavailable"}
        raise AssertionError(url)

    db = engine()
    report = _run(db, post, domains=("a.com", "b.com"))
    assert report.contacts_found == 0
    assert report.apollo_domains == 2
    assert oe.enriched_domains(db) == set()
    again = []

    def post_again(url, *, key, body, timeout=25):
        again.append(url)
        if url == oc.PROSPEO_SEARCH_URL:
            return 402, {"error": True, "error_code": "INSUFFICIENT_CREDITS"}
        if url == apollo.APOLLO_SEARCH_URL:
            return 200, _verified_search("")
        if url == apollo.APOLLO_MATCH_URL:
            domain = "a.com" if again.count(apollo.APOLLO_SEARCH_URL) == 1 else "b.com"
            return 200, _verified_match(domain)
        raise AssertionError(url)

    recovered = _run(db, post_again, domains=("a.com", "b.com"))
    assert recovered.contacts_apollo == 2
    assert oe.enriched_domains(db) == {"a.com", "b.com"}


def test_apollo_transport_error_does_not_finish_the_domain():
    def post(url, *, key, body, timeout=25):
        if url == oc.PROSPEO_SEARCH_URL:
            return 400, {"error": True, "error_code": "NO_RESULTS"}
        raise TimeoutError("timed out")

    db = engine()
    report = _run(db, post, domains=("brand.com",))
    assert report.contacts_found == 0
    assert "brand.com" not in oe.enriched_domains(db)


def test_apollo_finder_exception_leaves_the_domain_open():
    db = engine()

    def find(domain, *, api_key, max_contacts=2, **_kwargs):
        return oc.FindResult(
            domain=domain,
            reason="Out of contact-finder credits.",
            credits_exhausted=True,
        )

    def apollo_find(domain, **_kwargs):
        raise RuntimeError("socket timeout")

    report = oe.run_enrichment(
        db,
        [lead("brand.com")],
        api_key="k" * 20,
        find=find,
        apollo_find=apollo_find,
        apollo_api_key="a" * 20,
        apollo_credit_budget=5,
        write=lambda item, _contact=None: (f"{item['brand']} sells toothpaste tabs.", "ai"),
        write_angle=lambda item, _contact=None: ("", "none"),
    )
    assert report.contacts_found == 0
    assert "brand.com" not in oe.enriched_domains(db)


def test_null_credit_column_keeps_the_reason_token_in_the_daily_total():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    db = engine()
    oe.ensure_tables(db)
    since = datetime(2020, 1, 1, tzinfo=ZoneInfo("America/Denver"))
    with db.begin() as conn:
        conn.execute(text(
            "INSERT INTO outbound_enriched "
            "(domain, status, contacts_found, credits_used, apollo_credits, reason, enriched_at) "
            "VALUES ('held.com', 'credit_hold', 0, 1, NULL, 'held apollo_credits=4', :t), "
            "('done.com', 'found', 1, 0, 2, 'already counted apollo_credits=9', :t), "
            "('zero.com', 'found', 0, 0, 0, 'stale apollo_credits=7', :t)"
        ), {"t": since})
    assert oe.enriched_since(db, since)["apollo_credits"] == 6
    oe._record_domain(db, "held.com", oe._CREDIT_HOLD, 0, 0, "still held", apollo_credits=1)
    assert oe.enriched_since(db, since)["apollo_credits"] == 7
    with db.connect() as conn:
        stored = conn.execute(text(
            "SELECT apollo_credits, reason FROM outbound_enriched WHERE domain = 'held.com'"
        )).one()
    assert stored[0] == 5
    assert "apollo_credits=" not in (stored[1] or "")


def test_apollo_credits_survive_when_the_column_is_not_migrated(monkeypatch):
    db = engine()
    oe.ensure_tables(db)
    real = oe._column_names

    def hidden(engine, table):
        names = set(real(engine, table))
        names.discard("apollo_credits")
        names.discard("provider")
        return names

    monkeypatch.setattr(oe, "_column_names", hidden)
    oe._record_domain(db, "brand.com", "found", 1, 2, "Apollo found a buyer.", apollo_credits=3)
    since = oe.enriched_since(db, job._start_of_day_utc(
        __import__("datetime").datetime(2020, 1, 1, tzinfo=job.ZoneInfo("America/Denver")),
    ))
    assert since["credits"] == 2
    assert since["apollo_credits"] == 3
    with db.connect() as conn:
        reason = conn.execute(text("SELECT reason FROM outbound_enriched WHERE domain = 'brand.com'")).scalar()
    assert "apollo_credits=3" in reason


def _fallback(prospeo, *, apollo_find, apollo_stopped=False, apollo_key="a" * 20, stop_reason=""):
    return apollo.decide_fallback(
        prospeo,
        apollo_key=apollo_key,
        apollo_find=apollo_find,
        apollo_credit_budget=5,
        apollo_spent=0,
        prospeo_exhausted=False,
        apollo_stopped=apollo_stopped,
        max_contacts=2,
        apollo_stop_reason=stop_reason,
    )


def test_stopped_apollo_records_finished_misses_and_keeps_retryable_prospeo_open():
    called = []

    def refuse(*_args, **_kwargs):
        called.append("called")
        raise AssertionError("Apollo should not be called once the run is stopped")

    miss = oc.FindResult(domain="a.com", reason="No decision-maker found at this domain.")
    recorded = _fallback(
        miss, apollo_find=refuse, apollo_stopped=True, stop_reason="Out of Apollo credits.",
    )
    assert called == []
    assert recorded.leave_open is False
    assert recorded.stop_run is False
    assert recorded.result.reason == "Prospeo found nobody; Apollo unavailable: Out of Apollo credits."

    unverified = oc.FindResult(
        domain="b.com",
        reason="Candidates found but none had a verified email.",
    )
    also = _fallback(
        unverified, apollo_find=refuse, apollo_stopped=True,
        stop_reason="Apollo API key was rejected.",
    )
    assert also.leave_open is False
    assert "Apollo API key was rejected." in also.result.reason

    limited = oc.FindResult(domain="c.com", reason="Rate limit reached.", rate_limited=True)
    held = _fallback(limited, apollo_find=refuse, apollo_stopped=True, stop_reason="Out of Apollo credits.")
    assert held.leave_open is True
    assert held.stop_run is False

    credits = oc.FindResult(
        domain="d.com", reason="Out of contact-finder credits.", credits_exhausted=True,
    )
    stopped = _fallback(credits, apollo_find=refuse, apollo_stopped=True, stop_reason="Out of Apollo credits.")
    assert stopped.leave_open is True
    assert stopped.stop_run is True


def test_apollo_credit_or_auth_failure_records_a_finished_prospeo_miss():
    def exhausted(domain, **_kwargs):
        return oc.FindResult(domain=domain, reason="Out of Apollo credits.", credits_exhausted=True)

    miss = oc.FindResult(domain="a.com", reason="No decision-maker found at this domain.")
    decision = _fallback(miss, apollo_find=exhausted)
    assert decision.apollo_called is True
    assert decision.leave_open is False
    assert decision.apollo_stopped is True
    assert decision.result.reason == "Prospeo found nobody; Apollo unavailable: Out of Apollo credits."

    def rejected(domain, **_kwargs):
        return oc.FindResult(domain=domain, reason="Apollo API key was rejected.", auth_failed=True)

    auth = _fallback(miss, apollo_find=rejected)
    assert auth.leave_open is False
    assert "Apollo API key was rejected." in auth.result.reason

    def transient(domain, **_kwargs):
        return oc.FindResult(domain=domain, reason="search failed: timeout", transient_failure=True)

    still_open = _fallback(miss, apollo_find=transient)
    assert still_open.leave_open is True
    assert still_open.apollo_stopped is False


def test_seventy_five_prospeo_misses_are_recorded_and_a_later_domain_is_found(caplog):
    misses = [f"miss{index}.com" for index in range(75)]
    domains = [*misses, "fresh.com"]
    apollo_calls = []

    def find(domain, *, api_key, max_contacts=2, **_kwargs):
        if domain == "fresh.com":
            return oc.FindResult(domain=domain, credits_used=1, contacts=[
                oc.Contact(
                    domain=domain, first_name="Ada", last_name="Lee",
                    email="ada@fresh.com", title="Founder",
                ),
            ])
        return oc.FindResult(
            domain=domain, credits_used=1, reason="No decision-maker found at this domain.",
        )

    def apollo_find(domain, **_kwargs):
        apollo_calls.append(domain)
        return oc.FindResult(domain=domain, reason="Out of Apollo credits.", credits_exhausted=True)

    db = engine()
    with caplog.at_level("WARNING"):
        report = oe.run_enrichment(
            db,
            [lead(domain) for domain in domains],
            api_key="k" * 20,
            max_companies=80,
            credit_budget=500,
            find=find,
            apollo_find=apollo_find,
            apollo_api_key="a" * 20,
            apollo_credit_budget=50,
            write=lambda item, _contact=None: (f"{item['brand']} sells toothpaste tabs.", "ai"),
            write_angle=lambda item, _contact=None: ("", "none"),
        )
    with db.connect() as conn:
        rows = {
            domain: (status, reason)
            for domain, status, reason in conn.execute(text(
                "SELECT domain, status, reason FROM outbound_enriched"
            ))
        }
    assert len(misses) == 75
    assert all(rows[domain][0] == "none" for domain in misses)
    assert rows[misses[0]][1] == "Prospeo found nobody; Apollo unavailable: Out of Apollo credits."
    assert rows["fresh.com"][0] == "found"
    assert report.contacts_found == 1
    assert report.skip_reasons["apollo_stopped"] == 75
    assert report.skip_reasons["prospeo_no_person"] == 75
    assert apollo_calls == [misses[0]]
    assert caplog.text.count("Apollo fallback stopped for this run") == 1
    assert "Out of Apollo credits." in caplog.text
    assert "fresh.com" in oe.enriched_domains(db)
    assert misses[0] in oe.enriched_domains(db)
