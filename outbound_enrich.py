"""The Clay replacement, end to end: brands in, ready-to-send leads out.

For each sourced brand that has not been enriched before:
    find up to N verified contacts  ->  write one opening line each  ->  remember
    them  ->  (optionally) push to a NEW Instantly campaign.

Guarantees:
  * A domain is enriched once. Credits are never spent on the same brand twice.
  * An email address is never queued twice.
  * A hard credit budget per run stops spend before it runs away.
  * Dry run by default: contacts are found and stored (that is the point of a
    test) but nothing is pushed to Instantly unless the caller opts in.
  * Fails open: a provider or database problem yields a report with a reason,
    never an exception into the daily job.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Optional
from zoneinfo import ZoneInfo

from sqlalchemy import text

import outbound_contacts as _contacts
import outbound_instantly_push as _push
import outbound_openers as _openers

logger = logging.getLogger(__name__)

_DOMAINS = "outbound_enriched"
_PEOPLE = "outbound_enriched_contacts"

# David approved the AGENT SDR feed on 2026-11-20. Baseline companies already
# in the library stay there. Only a company first seen on or after this date
# is enriched for icp_baseline, and only while that campaign row is active.
BASELINE_NEW_LEAD_FROM = "2026-11-20"
# A paid search that stopped before a verified email. The credits count toward
# today's cap, and the domain stays eligible for a later run to finish.
_CREDIT_HOLD = "credit_hold"

_CREATE = (
    f"""CREATE TABLE IF NOT EXISTS {_DOMAINS} (
        domain TEXT PRIMARY KEY,
        status TEXT,
        contacts_found INTEGER,
        credits_used INTEGER,
        apollo_credits INTEGER,
        reason TEXT,
        enriched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )""",
    f"""CREATE TABLE IF NOT EXISTS {_PEOPLE} (
        email TEXT PRIMARY KEY,
        domain TEXT,
        first_name TEXT,
        last_name TEXT,
        title TEXT,
        linkedin_url TEXT,
        opener TEXT,
        opener_source TEXT,
        brand_angle TEXT,
        brand TEXT,
        category TEXT,
        recipe TEXT,
        tier TEXT,
        campaign_id TEXT,
        pushed_at TIMESTAMP,
        email_status TEXT,
        skip_reason TEXT,
        provider TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )""",
)

_PEOPLE_ALTERS = (
    f"ALTER TABLE {_PEOPLE} ADD COLUMN email_status TEXT",
    f"ALTER TABLE {_PEOPLE} ADD COLUMN skip_reason TEXT",
    f"ALTER TABLE {_PEOPLE} ADD COLUMN brand_angle TEXT",
    f"ALTER TABLE {_PEOPLE} ADD COLUMN provider TEXT",
)
_DOMAINS_ALTERS = (
    f"ALTER TABLE {_DOMAINS} ADD COLUMN apollo_credits INTEGER",
)


def ensure_tables(engine) -> None:
    """Create the two tables. Runs in the Render pre-deploy migration (schema
    owner). Vercel's runtime role cannot run DDL, so it skips this there."""
    import os
    if os.getenv("VERCEL") and engine.dialect.name == "postgresql":
        return
    from sales_support_agent.services.outbound_ddl import create_table_if_absent

    for table, sql in zip((_DOMAINS, _PEOPLE), _CREATE, strict=True):
        create_table_if_absent(engine, sql, table)
    for stmt in (*_PEOPLE_ALTERS, *_DOMAINS_ALTERS):
        try:
            with engine.begin() as conn:
                conn.execute(text(stmt))
        except Exception:  # noqa: BLE001 — column already present
            pass


def enriched_domains(engine) -> set[str]:
    """Domains we will not search again.

    An INVALID_FILTERS row is finished. Prospeo rejected the host, and searching
    it again every hour kept the same companies at the front of the queue.
    A credit hold is not finished: the search was paid for, and a later run
    may still reveal the email.
    """
    with engine.connect() as conn:
        rows = conn.execute(text(
            f"SELECT domain, COALESCE(status, '') FROM {_DOMAINS}"
        )).fetchall()
    return {
        str(domain).lower()
        for domain, status in rows
        if domain and str(status) != _CREDIT_HOLD
    }


def known_emails(engine) -> set[str]:
    with engine.connect() as conn:
        rows = conn.execute(text(f"SELECT email FROM {_PEOPLE}")).fetchall()
    return {str(r[0]).lower() for r in rows}


def _column_names(engine, table: str) -> set[str]:
    """Column names for ``table``. Empty when the table cannot be read."""

    try:
        dialect = str(getattr(getattr(engine, "dialect", None), "name", "") or "")
    except Exception:  # noqa: BLE001
        dialect = ""
    try:
        with engine.connect() as conn:
            if dialect == "sqlite":
                rows = conn.execute(text(f"PRAGMA table_info({table})")).fetchall()
                return {str(row[1]) for row in rows}
            rows = conn.execute(text(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = :t"
            ), {"t": table}).fetchall()
            return {str(row[0]) for row in rows}
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] could not read columns for %s", table)
        return set()


def _apollo_credits_in_text(reason: str) -> int:
    import re
    return sum(int(match) for match in re.findall(r"apollo_credits=(\d+)", reason or ""))


def _record_domain(engine, domain: str, status: str, found: int, credits: int, reason: str,
                   apollo_credits: int = 0) -> None:
    track_apollo = "apollo_credits" in _column_names(engine, _DOMAINS)
    with engine.begin() as conn:
        if track_apollo:
            existing = conn.execute(text(
                f"SELECT status, COALESCE(credits_used, 0), apollo_credits, COALESCE(reason, '') "
                f"FROM {_DOMAINS} WHERE domain = :d"
            ), {"d": domain}).fetchone()
        else:
            existing = conn.execute(text(
                f"SELECT status, COALESCE(credits_used, 0), NULL, COALESCE(reason, '') "
                f"FROM {_DOMAINS} WHERE domain = :d"
            ), {"d": domain}).fetchone()
        stored_credits = int(credits)
        stored_apollo = int(apollo_credits)
        if existing and str(existing[0]) == _CREDIT_HOLD:
            stored_credits += int(existing[1] or 0)
            prior_apollo = existing[2]
            # A row written before the column existed keeps its spend in the
            # reason token. NULL is that case. Zero is a real recorded zero.
            if prior_apollo is None:
                prior_apollo = _apollo_credits_in_text(str(existing[3] or ""))
            stored_apollo += int(prior_apollo or 0)
        stored_reason = (reason or "")[:500]
        if track_apollo:
            import re
            stored_reason = re.sub(r"\s*apollo_credits=\d+", "", stored_reason).strip()
        if not track_apollo and stored_apollo:
            import re
            stored_reason = re.sub(r"\s*apollo_credits=\d+", "", stored_reason).strip()
            stored_reason = f"{stored_reason} apollo_credits={stored_apollo}".strip()[:500]
        if track_apollo:
            conn.execute(text(
                f"INSERT INTO {_DOMAINS} "
                "(domain, status, contacts_found, credits_used, apollo_credits, reason) "
                "VALUES (:d, :s, :f, :c, :a, :r) ON CONFLICT (domain) DO UPDATE SET "
                "status = :s, contacts_found = :f, credits_used = :c, apollo_credits = :a, "
                "reason = :r, enriched_at = CURRENT_TIMESTAMP"),
                {
                    "d": domain, "s": status, "f": found, "c": stored_credits,
                    "a": stored_apollo, "r": stored_reason,
                })
        else:
            conn.execute(text(
                f"INSERT INTO {_DOMAINS} (domain, status, contacts_found, credits_used, reason) "
                "VALUES (:d, :s, :f, :c, :r) ON CONFLICT (domain) DO UPDATE SET "
                "status = :s, contacts_found = :f, credits_used = :c, reason = :r, "
                "enriched_at = CURRENT_TIMESTAMP"),
                {
                    "d": domain, "s": status, "f": found, "c": stored_credits,
                    "r": stored_reason,
                })


def _contact_provider(contact: _contacts.Contact) -> str:
    provider = str(getattr(contact, "source", "") or "prospeo").strip().lower()
    if provider not in {"prospeo", "apollo"}:
        return "prospeo"
    return provider


def _record_person(engine, c: _contacts.Contact, opener: str, source: str,
                   lead: dict[str, Any], brand_angle: str = "") -> None:
    cats = lead.get("categories") or ""
    if isinstance(cats, (list, tuple)):
        cats = ", ".join(str(item) for item in cats)
    provider = _contact_provider(c)
    track_provider = "provider" in _column_names(engine, _PEOPLE)
    if not track_provider and not getattr(_record_person, "_warned_missing_provider", False):
        _record_person._warned_missing_provider = True  # type: ignore[attr-defined]
        logger.info(
            "[outbound-enrich] outbound_enriched_contacts.provider is missing. "
            "Apply sales_support_agent/migrations/20261120_outbound_apollo_provider.sql "
            "to store the provider on each contact. This run still counts providers in the summary."
        )
    columns = (
        "email, domain, first_name, last_name, title, linkedin_url, "
        "opener, opener_source, brand_angle, brand, category, recipe, tier, email_status"
    )
    values = ":e, :d, :f, :l, :t, :u, :o, :s, :angle, :b, :cat, :r, :tier, :status"
    params = {
        "e": c.email, "d": c.domain, "f": c.first_name, "l": c.last_name, "t": c.title,
        "u": c.linkedin_url, "o": opener, "s": source, "angle": brand_angle or "",
        "b": str(lead.get("brand") or c.domain), "cat": str(cats or lead.get("niche") or ""),
        "r": str(lead.get("recipe") or ""), "tier": str(lead.get("tier") or ""),
        "status": c.email_status or "",
    }
    if track_provider:
        columns += ", provider"
        values += ", :provider"
        params["provider"] = provider
    with engine.begin() as conn:
        conn.execute(text(
            f"INSERT INTO {_PEOPLE} ({columns}) VALUES ({values}) ON CONFLICT (email) DO NOTHING"),
            params)


def unpushed(engine, limit: int = 500, *,
             exclude_recipes: Iterable[str] = ()) -> list[dict[str, Any]]:
    """Contacts waiting for a push, oldest first.

    ``exclude_recipes`` keeps those recipe values out of this page so a large
    held batch cannot crowd the limit. They stay unpushed.
    """
    excluded = [str(recipe).strip() for recipe in exclude_recipes if str(recipe).strip()]
    params: dict[str, Any] = {"n": limit}
    sql = (
        "SELECT email, domain, first_name, last_name, title, opener, brand, category, "
        f"recipe, tier, brand_angle, opener_source, email_status FROM {_PEOPLE} "
        "WHERE pushed_at IS NULL "
        "AND COALESCE(skip_reason, '') = '' "
    )
    if excluded:
        holders = []
        for index, recipe in enumerate(excluded):
            key = f"x{index}"
            holders.append(f":{key}")
            params[key] = recipe
        sql += f"AND COALESCE(recipe, '') NOT IN ({', '.join(holders)}) "
    sql += "ORDER BY created_at LIMIT :n"
    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).fetchall()
    return [dict(zip((
        "email", "domain", "first_name", "last_name", "title", "opener", "brand",
        "category", "recipe", "tier", "brand_angle", "opener_source", "email_status",
    ), r)) for r in rows]


def _count_unpushed_recipes(engine, recipes: Iterable[str]) -> int:
    names = [str(recipe).strip() for recipe in recipes if str(recipe).strip()]
    if not names:
        return 0
    params: dict[str, Any] = {}
    holders = []
    for index, recipe in enumerate(names):
        key = f"r{index}"
        holders.append(f":{key}")
        params[key] = recipe
    sql = (
        f"SELECT COUNT(*) FROM {_PEOPLE} WHERE pushed_at IS NULL "
        "AND COALESCE(skip_reason, '') = '' "
        f"AND COALESCE(recipe, '') IN ({', '.join(holders)})"
    )
    with engine.connect() as conn:
        return int(conn.execute(text(sql), params).scalar() or 0)


def _mark_pushed(engine, emails: Iterable[str], campaign_id: str) -> None:
    with engine.begin() as conn:
        for e in emails:
            conn.execute(text(
                f"UPDATE {_PEOPLE} SET pushed_at = CURRENT_TIMESTAMP, campaign_id = :c WHERE email = :e"),
                {"c": campaign_id, "e": e})


@dataclass
class EnrichReport:
    dry_run: bool = True
    companies_tried: int = 0
    companies_with_contacts: int = 0
    contacts_found: int = 0
    credits_used: int = 0
    skipped_already_enriched: int = 0
    skipped_in_instantly: int = 0
    skipped_check_failed: int = 0
    skipped_not_us: int = 0
    skipped_platform: int = 0
    stopped_reason: str = ""
    pushed: int = 0
    suppressed: int = 0
    queued: int = 0
    push_note: str = ""
    samples: list[dict[str, Any]] = field(default_factory=list)
    contacts_prospeo: int = 0
    contacts_apollo: int = 0
    apollo_credits_used: int = 0
    apollo_domains: int = 0
    skipped_apollo_unverified: int = 0
    skipped_apollo_cap: int = 0
    prospeo_exhausted: bool = False
    skip_reasons: dict[str, int] = field(default_factory=dict)

    @property
    def find_rate(self) -> float:
        return round(self.companies_with_contacts / self.companies_tried, 3) if self.companies_tried else 0.0

    @property
    def credits_per_contact(self) -> float:
        return round(self.credits_used / self.contacts_found, 2) if self.contacts_found else 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "dry_run": self.dry_run, "companies_tried": self.companies_tried,
            "companies_with_contacts": self.companies_with_contacts,
            "find_rate": self.find_rate, "contacts_found": self.contacts_found,
            "credits_used": self.credits_used, "credits_per_contact": self.credits_per_contact,
            "skipped_already_enriched": self.skipped_already_enriched,
            "skipped_in_instantly": self.skipped_in_instantly,
            "skipped_check_failed": self.skipped_check_failed,
            "skipped_not_us": self.skipped_not_us,
            "skipped_platform": self.skipped_platform,
            "stopped_reason": self.stopped_reason, "pushed": self.pushed,
            "suppressed": self.suppressed, "queued": self.queued,
            "push_note": self.push_note, "samples": self.samples[:10],
            "contacts_prospeo": self.contacts_prospeo,
            "contacts_apollo": self.contacts_apollo,
            "apollo_credits_used": self.apollo_credits_used,
            "apollo_domains": self.apollo_domains,
            "skipped_apollo_unverified": self.skipped_apollo_unverified,
            "skipped_apollo_cap": self.skipped_apollo_cap,
            "prospeo_exhausted": self.prospeo_exhausted,
            "skip_reasons": dict(self.skip_reasons),
        }


def companies_enriched_by_recipe(engine, since_utc, recipes: Iterable[str]) -> dict[str, int]:
    """Companies enriched since ``since_utc`` whose stored recipe is in ``recipes``.

    Every recorded row counts, including an INVALID_FILTERS result. That result
    is finished, so it is not searched again on the next run.
    """

    wanted = {str(recipe).strip() for recipe in recipes if str(recipe).strip()}
    if engine is None or not wanted:
        return {}
    try:
        ensure_tables(engine)
        with engine.connect() as conn:
            rows = conn.execute(text(
                """
                SELECT d.recipe, COALESCE(e.status, ''), COALESCE(e.reason, '')
                FROM outbound_enriched e
                JOIN outbound_contacted_domains d ON d.domain = e.domain
                WHERE e.enriched_at >= :t
                """
            ), {"t": since_utc}).fetchall()
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] could not count enriched recipes")
        return {}
    counts: dict[str, int] = {}
    for recipe, _status, _reason in rows:
        name = str(recipe or "").strip()
        if name not in wanted:
            continue
        counts[name] = counts.get(name, 0) + 1
    return counts


def baseline_company_is_new(first_seen_at: Any) -> bool:
    """True when an icp_baseline company was first stored on or after the restart."""

    seen = str(first_seen_at or "")[:10]
    return bool(seen) and seen >= BASELINE_NEW_LEAD_FROM


def _recipe_names(row: dict[str, Any]) -> list[str]:
    names = [str(row.get("recipe_key") or "").strip()]
    names.extend(
        part.strip() for part in str(row.get("recipe_aliases") or "").split(",") if part.strip()
    )
    return [name for name in names if name]


def _interleave(buckets: list[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """One lead from each bucket, in turn, until every bucket is empty."""

    rows = [list(bucket) for bucket in buckets if bucket]
    cursors = [0] * len(rows)
    ordered: list[dict[str, Any]] = []
    while True:
        advanced = False
        for index, bucket in enumerate(rows):
            cursor = cursors[index]
            if cursor >= len(bucket):
                continue
            ordered.append(bucket[cursor])
            cursors[index] = cursor + 1
            advanced = True
        if not advanced:
            return ordered


def order_leads_for_enrich(engine, leads: list[dict[str, Any]], *, since_utc) -> list[dict[str, Any]]:
    """Active campaign recipes first, then the rest of ``leads``.

    Each active ``outbound_campaigns`` row with a positive ``daily_cap``
    contributes its oldest not-yet-enriched brands, up to the cap minus
    companies of that recipe (and its aliases) already enriched since
    ``since_utc``. Campaigns are interleaved so one recipe cannot spend
    the whole run. Social and every other non-baseline recipe keep the
    order they arrived in. ``leads`` from ``load_leads`` is newest first.
    ``icp_baseline`` is enriched only while its row is active with a
    positive cap, and only for companies first seen on or after
    ``BASELINE_NEW_LEAD_FROM``. A throttled or zero-cap row does not
    let those companies through the general list.

    Older signal brands are loaded from the lead table. They are not
    limited to the newest page, which is where ``icp_baseline`` and
    ``social_surge`` were crowding them out.

    This does not change which Instantly campaign a recipe is pushed to,
    and it does not update or move a contact already in Instantly.
    """

    import outbound_campaigns as _band_campaigns

    general = [
        lead for lead in (leads or [])
        if not _band_campaigns.is_revenue_band_experiment(lead.get("recipe"))
    ]
    try:
        return _order_leads_for_enrich(engine, general, since_utc=since_utc)
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] could not put campaign recipes first")
        return _without_baseline(general)


def _without_baseline(leads: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Drop icp_baseline. The general list is not a back door into AGENT SDR."""

    return [
        lead for lead in leads
        if str(lead.get("recipe") or "").strip() != "icp_baseline"
    ]


def _order_leads_for_enrich(engine, general: list[dict[str, Any]], *, since_utc) -> list[dict[str, Any]]:
    import outbound_campaign_source as source
    import outbound_campaigns as campaigns

    rows = [
        row for row in campaigns.list_campaigns(engine)
        if row.get("status") == "active" and int(row.get("daily_cap") or 0) > 0
    ]
    if not rows:
        return _without_baseline(general)
    ordered_rows = source._ordered(rows)
    active_baseline = any(
        str(row.get("recipe_key") or "") == "icp_baseline"
        for row in ordered_rows
    )

    def _feeds_today(lead: dict[str, Any]) -> bool:
        """Baseline enters the campaign bucket only while that feed is open.

        The date cutoff applies even when the row is throttled or uncapped.
        Those states are not in ``ordered_rows``, so this only admits a new
        company onto an active, positive-cap baseline row.
        """

        if str(lead.get("recipe") or "").strip() != "icp_baseline":
            return True
        if not active_baseline:
            return False
        return baseline_company_is_new(lead.get("first_seen_at"))

    owner: dict[str, str] = {}
    names_by_campaign: dict[str, list[str]] = {}
    for row in ordered_rows:
        names = _recipe_names(row)
        names_by_campaign[str(row["recipe_key"])] = names
        for name in names:
            owner.setdefault(name, str(row["recipe_key"]))
    if not owner:
        return _without_baseline(general)

    from sales_support_agent.services import outbound_memory

    counts = companies_enriched_by_recipe(engine, since_utc, owner.keys())
    try:
        ensure_tables(engine)
        done = enriched_domains(engine)
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] could not read enriched domains for ordering")
        done = set()
    stored = outbound_memory.load_leads_by_recipe(engine, owner.keys(), oldest_first=True)
    merged: dict[str, dict[str, Any]] = {}
    for lead in stored:
        domain = _contacts.normalize_domain(str(lead.get("domain") or ""))
        if domain:
            merged.setdefault(domain, lead)
    for lead in general:
        domain = _contacts.normalize_domain(str(lead.get("domain") or ""))
        recipe = str(lead.get("recipe") or "").strip()
        if domain and recipe in owner:
            merged.setdefault(domain, lead)

    buckets: dict[str, list[dict[str, Any]]] = {str(row["recipe_key"]): [] for row in ordered_rows}
    candidates = sorted(
        merged.values(),
        key=lambda lead: (str(lead.get("first_seen_at") or "9999"), str(lead.get("domain") or "")),
    )
    for lead in candidates:
        domain = _contacts.normalize_domain(str(lead.get("domain") or ""))
        if not domain or domain in done or not _feeds_today(lead):
            continue
        campaign_key = owner.get(str(lead.get("recipe") or "").strip())
        if campaign_key and campaign_key in buckets:
            buckets[campaign_key].append(lead)
    for row in ordered_rows:
        key = str(row["recipe_key"])
        used = sum(counts.get(name, 0) for name in names_by_campaign.get(key, []))
        remaining = max(0, int(row.get("daily_cap") or 0) - used)
        buckets[key] = buckets[key][:remaining]

    import outbound_campaign_source as _priority_source

    first = [str(row["recipe_key"]) for row in ordered_rows if str(row["recipe_key"]) in _priority_source._ENRICH_FIRST]
    first.sort(key=lambda key: _priority_source._ENRICH_FIRST.index(key))
    later = [str(row["recipe_key"]) for row in ordered_rows if str(row["recipe_key"]) not in _priority_source._ENRICH_FIRST]
    priority = _interleave([buckets[key] for key in first]) + _interleave([buckets[key] for key in later])
    seen: set[str] = set()
    ordered: list[dict[str, Any]] = []
    for lead in priority:
        domain = _contacts.normalize_domain(str(lead.get("domain") or ""))
        if not domain or domain in seen:
            continue
        seen.add(domain)
        ordered.append(lead)
    campaign_count = len(ordered)
    for lead in general:
        # Baseline never uses leftover enrich room. The campaign bucket
        # already took today's cap of new companies, and a throttled or
        # zero-cap row must not fall through to this list.
        if str(lead.get("recipe") or "").strip() == "icp_baseline":
            continue
        domain = _contacts.normalize_domain(str(lead.get("domain") or ""))
        if domain and domain in seen:
            continue
        if domain:
            seen.add(domain)
        ordered.append(lead)
    logger.info(
        "[outbound-enrich] campaign recipes first: %s, then %s other brands",
        campaign_count, len(ordered) - campaign_count,
    )
    return ordered


def run_enrichment(
    engine,
    leads: list[dict[str, Any]],
    *,
    api_key: str,
    max_companies: int = 10,
    max_contacts: int = 2,
    credit_budget: int = 150,
    campaign_id: str = "",
    dry_run: bool = True,
    find: Optional[Callable[..., _contacts.FindResult]] = None,
    write: Optional[Callable[..., tuple[str, str]]] = None,
    write_angle: Optional[Callable[..., tuple[str, str]]] = None,
    push: Optional[Callable[..., _push.PushOutcome]] = None,
    deadline: Optional[float] = None,
    clock: Optional[Callable[[], float]] = None,
    already_in_instantly: Optional[Callable[[str], Optional[bool]]] = None,
    post: Optional[Callable[..., Any]] = None,
    sleep: Optional[Callable[[float], None]] = None,
    apollo_find: Optional[Callable[..., _contacts.FindResult]] = None,
    apollo_api_key: Optional[str] = None,
    apollo_credit_budget: Optional[int] = None,
) -> EnrichReport:
    import time as _time
    import outbound_apollo as _apollo
    clock = clock or _time.monotonic

    def _default_find(domain: str, **kwargs: Any) -> _contacts.FindResult:
        if post is not None:
            kwargs.setdefault("post", post)
        if sleep is not None:
            kwargs.setdefault("sleep", sleep)
        return _contacts.find_contacts(domain, **kwargs)

    def _default_apollo_find(domain: str, **kwargs: Any) -> _contacts.FindResult:
        if post is not None:
            kwargs.setdefault("post", post)
        if sleep is not None:
            kwargs.setdefault("sleep", sleep)
        return _apollo.find_contacts(domain, **kwargs)

    find = find or _default_find
    apollo_find = apollo_find or _default_apollo_find
    write = write or _openers.write_opener
    write_angle = write_angle or _openers.write_brand_angle
    push = push or _push.push_leads
    _openers._OPENERS_BY_DOMAIN.clear()
    _openers._ANGLES_BY_DOMAIN.clear()
    report = EnrichReport(dry_run=dry_run)

    if engine is None:
        report.stopped_reason = "No database."
        return report
    if not api_key:
        report.stopped_reason = "PROSPEO_API_KEY is not set."
        return report
    try:
        ensure_tables(engine)
        done = enriched_domains(engine)
        emails_seen = known_emails(engine)
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] could not read state")
        report.stopped_reason = "Could not read enrichment state."
        return report

    if apollo_api_key is None:
        apollo_api_key = _apollo.load_api_key()
    else:
        apollo_api_key = str(apollo_api_key or "").strip()
    if apollo_credit_budget is None:
        spent_today = int(enriched_since(engine, _apollo.denver_midnight_utc()).get("apollo_credits") or 0)
        apollo_credit_budget = max(0, _apollo.daily_credit_cap() - spent_today)
    if not apollo_api_key:
        logger.info(
            "[outbound-enrich] Apollo fallback disabled: APOLLO_API_KEY is not set. "
            "Prospeo behavior is unchanged."
        )
    else:
        logger.info(
            "[outbound-enrich] Apollo fallback enabled. Credit budget for this run: %s.",
            apollo_credit_budget,
        )
    prospeo_exhausted = False
    apollo_stopped = False

    leads_by_domain: dict[str, dict[str, Any]] = {}
    for lead in leads:
        d = _contacts.normalize_domain(str(lead.get("domain") or ""))
        if not d:
            continue
        if d in done:
            report.skipped_already_enriched += 1
            continue
        leads_by_domain.setdefault(d, lead)

    try:
        from sales_support_agent.services.outbound_memory import save_store_profiles

        save_store_profiles(engine, [
            {"domain": domain, "store_profile": lead.get("store_profile")}
            for domain, lead in leads_by_domain.items()
            if isinstance(lead.get("store_profile"), dict)
        ])
    except Exception:  # noqa: BLE001
        logger.debug("[outbound-enrich] store profiles were not saved for opener checks")

    for domain, lead in list(leads_by_domain.items()):
        if report.companies_tried >= max_companies:
            break
        if report.credits_used >= credit_budget:
            report.stopped_reason = f"Credit budget of {credit_budget} reached."
            break
        if deadline is not None and clock() >= deadline:
            report.stopped_reason = "Time budget for this run reached; the next run continues."
            break
        if already_in_instantly is not None:
            seen = already_in_instantly(domain)
            if seen is None:
                report.skipped_check_failed += 1
                if report.skipped_check_failed >= 5 and report.companies_tried == 0:
                    report.stopped_reason = "Could not check Instantly for existing leads."
                    break
                continue
            if seen:
                report.skipped_in_instantly += 1
                try:
                    _record_domain(engine, domain, "in_instantly", 0, 0,
                                   "Already a lead in Instantly; not contacted again.")
                except Exception:  # noqa: BLE001
                    logger.exception("[outbound-enrich] could not mark %s", domain)
                continue
        country = str(lead.get("country") or lead.get("country_code") or "").strip().upper()
        if country == "UK":
            country = "GB"
        if country and country != "US":
            report.skipped_not_us += 1
            try:
                _record_domain(engine, domain, "not_us", 0, 0, "StoreLeads country is not US.")
            except Exception:  # noqa: BLE001
                logger.exception("[outbound-enrich] could not mark %s", domain)
            continue
        if _contacts.is_platform_subdomain(domain):
            report.skipped_platform += 1
            try:
                _record_domain(
                    engine, domain, "platform", 0, 0,
                    "Platform subdomain is not searchable.",
                )
            except Exception:  # noqa: BLE001
                logger.exception("[outbound-enrich] could not mark %s", domain)
            continue
        report.companies_tried += 1
        find_kwargs = {
            "api_key": api_key,
            "max_contacts": max_contacts,
            "credit_budget": max(0, credit_budget - report.credits_used),
        }
        if str(lead.get("recipe") or "").strip() == "sales_org":
            find_kwargs["rank_title"] = _contacts.sales_title_rank
        if prospeo_exhausted:
            res = _contacts.FindResult(
                domain=domain,
                reason="Out of contact-finder credits.",
                credits_exhausted=True,
            )
        else:
            res = find(domain, **find_kwargs)
        if res.reason == "Credit budget reached." and not res.contacts:
            # Keep the spent search on the row so the next hour's cap sees it.
            # credit_hold is not a finished domain, so a later run can complete it.
            # This is our Prospeo cap, not an Apollo fallback.
            report.credits_used += res.credits_used
            report.stopped_reason = res.reason
            try:
                _record_domain(
                    engine, domain, _CREDIT_HOLD, 0, res.credits_used, res.reason,
                )
            except Exception:  # noqa: BLE001
                logger.exception("[outbound-enrich] could not save credits for %s", domain)
            break
        was_exhausted = prospeo_exhausted
        decision = _apollo.decide_fallback(
            res,
            apollo_key=apollo_api_key,
            apollo_find=apollo_find,
            apollo_credit_budget=int(apollo_credit_budget),
            apollo_spent=report.apollo_credits_used,
            prospeo_exhausted=prospeo_exhausted,
            apollo_stopped=apollo_stopped,
            max_contacts=max_contacts,
            rank_title=find_kwargs.get("rank_title"),
        )
        prospeo_exhausted = decision.prospeo_exhausted
        apollo_stopped = decision.apollo_stopped
        report.prospeo_exhausted = prospeo_exhausted
        if decision.prospeo_exhausted and not was_exhausted:
            logger.info(
                "[outbound-enrich] Prospeo is out of credits; later domains in this run skip Prospeo."
            )
        if decision.fallback_reason:
            report.skip_reasons[decision.fallback_reason] = (
                report.skip_reasons.get(decision.fallback_reason, 0) + 1
            )
        if not apollo_api_key and decision.fallback_reason:
            report.skip_reasons["apollo_disabled"] = report.skip_reasons.get("apollo_disabled", 0) + 1
        if decision.cap_blocked:
            report.skipped_apollo_cap += 1
            report.skip_reasons["apollo_cap"] = report.skip_reasons.get("apollo_cap", 0) + 1
        if decision.unverified_skipped:
            report.skipped_apollo_unverified += decision.unverified_skipped
            report.skip_reasons["apollo_unverified"] = (
                report.skip_reasons.get("apollo_unverified", 0) + decision.unverified_skipped
            )
        if decision.apollo_called:
            report.apollo_domains += 1
        report.apollo_credits_used += decision.apollo_credits
        res = decision.result
        report.credits_used += res.credits_used
        if decision.leave_open:
            # Prospeo could not finish this domain and Apollo did not either.
            # Leave it eligible. A recorded none would never be tried again.
            if res.credits_used or decision.apollo_credits:
                try:
                    _record_domain(
                        engine, domain, _CREDIT_HOLD, 0, res.credits_used,
                        res.reason or decision.stop_reason,
                        apollo_credits=decision.apollo_credits,
                    )
                except Exception:  # noqa: BLE001
                    logger.exception("[outbound-enrich] could not save credits for %s", domain)
            if decision.stop_run:
                report.stopped_reason = decision.stop_reason or res.reason
                break
            continue
        fresh = [c for c in res.contacts if c.email not in emails_seen]
        status = "found" if fresh else ("duplicate" if res.contacts else "none")
        try:
            _record_domain(
                engine, domain, status, len(fresh), res.credits_used, res.reason,
                apollo_credits=decision.apollo_credits,
            )
            for c in fresh:
                profile: dict[str, Any] = {}
                try:
                    from sales_support_agent.services.outbound_memory import load_store_profiles

                    profile = load_store_profiles(engine, [domain]).get(domain) or {}
                except Exception:  # noqa: BLE001
                    profile = {}
                if not profile and isinstance(lead.get("store_profile"), dict):
                    profile = lead["store_profile"]
                opener_lead = {
                    **lead, "domain": domain, "store_profile": profile, "email": c.email,
                    "email_status": getattr(c, "email_status", "") or "",
                }
                if profile and _openers.rich_personalization_enabled():
                    opener_lead["rich_personalization"] = True
                line, src = write(opener_lead, {"title": c.title})
                angle, angle_src = write_angle(opener_lead, {"title": c.title})
                shop_line, shop_angle = _openers.shopper_lines(opener_lead)
                if shop_line and _openers.opener_hold_reason(line, opener_lead):
                    line, src = shop_line, "shopper"
                    angle, angle_src = shop_angle, "shopper" if shop_angle else "none"
                if _openers.angle_is_filler(angle):
                    angle, angle_src = "", "none"
                exclusion = _openers.lead_exclusion_reason(opener_lead)
                if exclusion:
                    logger.info(
                        "[outbound-enrich] excluding %s at %s: %s",
                        c.email, domain, exclusion,
                    )
                else:
                    hold = _openers.opener_hold_reason(line, opener_lead)
                    if hold:
                        general_line, general_src = _openers.general_opener(opener_lead)
                        if general_line and not _openers.opener_hold_reason(
                            general_line, opener_lead, source=general_src,
                        ):
                            line, src = general_line, general_src
                            angle, angle_src = "", "none"
                            logger.info(
                                "[outbound-enrich] general opener for %s at %s (%s)",
                                c.email, domain, general_src,
                            )
                _record_person(engine, c, line, src, lead, brand_angle=angle)
                if exclusion:
                    _set_exclusion(engine, c.email, exclusion)
                emails_seen.add(c.email)
                report.contacts_found += 1
                provider = _contact_provider(c)
                if provider == "apollo":
                    report.contacts_apollo += 1
                else:
                    report.contacts_prospeo += 1
                if len(report.samples) < 10:
                    report.samples.append({"domain": domain, "email": c.email, "title": c.title,
                                           "opener": line, "opener_source": src,
                                           "brand_angle": angle, "brand_angle_source": angle_src,
                                           "provider": provider})
            if fresh:
                report.companies_with_contacts += 1
                try:
                    from sales_support_agent.services import outbound_memory
                    outbound_memory.record_contacts(engine, [
                        {"email": c.email, "linkedin_url": c.linkedin_url, "first_name": c.first_name,
                         "last_name": c.last_name, "company": str(lead.get("brand") or domain)}
                        for c in fresh])
                except Exception:  # noqa: BLE001
                    logger.exception("[outbound-enrich] could not mirror contacts")
        except Exception:  # noqa: BLE001
            logger.exception("[outbound-enrich] could not save %s", domain)
            report.stopped_reason = "Database write failed."
            break
        if decision.stop_run:
            report.stopped_reason = decision.stop_reason or res.reason
            break

    if not dry_run:
        # campaign_id is only the default for recipes that are not in the map.
        # An empty id still pushes mapped recipes.
        out = push_pending(engine, campaign_id, dry_run=False, push=push)
        report.push_note = out["note"]
        report.pushed = out["pushed"]
        report.suppressed = int(out.get("suppressed") or 0)
        report.queued = int(out.get("queued") or 0)
    else:
        report.push_note = "Dry run: nothing sent to Instantly."
    return report


def rewrite_openers(engine, leads: list[dict[str, Any]], *,
                    write: Optional[Callable[..., tuple[str, str]]] = None,
                    limit: int = 200) -> dict[str, Any]:
    """Rewrite openers for contacts not yet pushed (after a prompt change).
    Costs only AI calls, never contact-finder credits."""
    write = write or _openers.write_opener
    by_domain = {_contacts.normalize_domain(str(l.get("domain") or "")): l for l in leads}
    with engine.connect() as conn:
        rows = conn.execute(text(
            f"SELECT email, domain, title, brand, category, recipe, tier FROM {_PEOPLE} "
            "WHERE pushed_at IS NULL ORDER BY created_at LIMIT :n"), {"n": limit}).fetchall()
    done, ai, samples = 0, 0, []
    for email, domain, title, brand, category, recipe, tier in rows:
        lead = by_domain.get(domain) or {"domain": domain, "brand": brand,
                                         "categories": [category], "recipe": recipe, "tier": tier}
        domain_key = str(domain or "").strip().lower()
        _openers._OPENERS_BY_DOMAIN.pop(domain_key, None)
        _openers._ANGLES_BY_DOMAIN.pop(domain_key, None)
        line, src = write(lead, {"title": title})
        angle, _angle_src = _openers.write_brand_angle(lead, {"title": title})
        with engine.begin() as conn:
            conn.execute(text(
                f"UPDATE {_PEOPLE} SET opener = :o, opener_source = :s, brand_angle = :a "
                "WHERE email = :e"),
                {"o": line, "s": src, "a": angle, "e": email})
        done += 1
        ai += src == "ai"
        if len(samples) < 12:
            samples.append({"brand": brand, "title": title, "opener": line, "source": src})
    return {"rewritten": done, "ai": ai, "fallback": done - ai, "samples": samples}


def _count_opener_holds(engine) -> int:
    """Contacts still waiting because the opener is not shopper-visible."""

    if engine is None:
        return 0
    try:
        with engine.connect() as conn:
            found = conn.execute(text(
                f"SELECT COUNT(*) FROM {_PEOPLE} WHERE pushed_at IS NULL "
                "AND COALESCE(skip_reason, '') LIKE :prefix"
            ), {"prefix": _openers.OPENER_HOLD_PREFIX + "%"}).scalar()
    except Exception:  # noqa: BLE001
        return 0
    return int(found or 0)


def _set_opener_hold(engine, email: str, reason: str) -> None:
    """Leave the contact unpushed, with a reason the next run can read."""

    stored = f"{_openers.OPENER_HOLD_PREFIX} {reason}"[:200]
    with engine.begin() as conn:
        conn.execute(text(
            f"UPDATE {_PEOPLE} SET skip_reason = :r WHERE email = :e AND pushed_at IS NULL"
        ), {"r": stored, "e": email})


def _set_exclusion(engine, email: str, reason: str) -> None:
    """Record a disqualifier. The contact is not an opener hold."""

    stored = f"{_openers.EXCLUSION_PREFIX}{reason}"[:200]
    with engine.begin() as conn:
        conn.execute(text(
            f"UPDATE {_PEOPLE} SET skip_reason = :r WHERE email = :e AND pushed_at IS NULL"
        ), {"r": stored, "e": email})


def _store_opener(engine, email: str, opener: str, source: str, angle: str) -> None:
    """Save the line that a live push is about to send."""

    with engine.begin() as conn:
        conn.execute(text(
            f"UPDATE {_PEOPLE} SET opener = :o, opener_source = :s, brand_angle = :a "
            "WHERE email = :e AND pushed_at IS NULL"
        ), {"o": opener, "s": source, "a": angle, "e": email})


def release_held_openers(engine, *, dry_run: bool = False) -> int:
    """Replace a held opener with a shopper fact or a general fallback.

    A disqualifier becomes ``excluded:<reason>`` and stays unpushed. A dry
    run does not write. Nothing is pushed here.
    """

    if engine is None:
        return 0
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                f"SELECT email, domain, brand, category, recipe, tier, email_status "
                f"FROM {_PEOPLE} "
                "WHERE pushed_at IS NULL AND COALESCE(skip_reason, '') LIKE :prefix"
            ), {"prefix": _openers.OPENER_HOLD_PREFIX + "%"}).fetchall()
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] could not read held openers")
        return 0
    if not rows:
        return 0
    profiles: dict[str, dict[str, Any]] = {}
    try:
        from sales_support_agent.services.outbound_memory import load_store_profiles

        profiles = load_store_profiles(engine, [str(row[1] or "") for row in rows])
    except Exception:  # noqa: BLE001
        logger.info("[outbound-enrich] store profiles could not be read; using general openers")
        profiles = {}
    released = 0
    for email, domain, brand, category, recipe, tier, email_status in rows:
        domain_key = str(domain or "").strip().lower()
        profile = profiles.get(domain_key) or {}
        lead = {
            "domain": domain_key, "email": email, "brand": brand, "categories": category,
            "recipe": recipe, "tier": tier, "email_status": email_status or "",
            "store_profile": profile,
            "country_code": profile.get("country_code") or profile.get("country") or "",
            "vendor_count": profile.get("vendor_count"),
        }
        exclusion = _openers.lead_exclusion_reason(lead)
        if exclusion:
            if not dry_run:
                _set_exclusion(engine, email, exclusion)
            logger.info(
                "[outbound-enrich] %s at %s excluded while releasing: %s",
                email, domain_key, exclusion,
            )
            continue
        opener, angle = _openers.shopper_lines(lead)
        source = "shopper"
        if not opener or _openers.opener_hold_reason(opener, lead):
            opener, source = _openers.general_opener(lead)
            angle = ""
        if not opener or _openers.opener_hold_reason(opener, lead, source=source):
            continue
        if _openers.angle_is_filler(angle) or len(str(angle or "").split()) > _openers.ANGLE_MAX_WORDS:
            angle = ""
        if dry_run:
            released += 1
            continue
        with engine.begin() as conn:
            conn.execute(text(
                f"UPDATE {_PEOPLE} SET opener = :o, opener_source = :s, "
                "brand_angle = :a, skip_reason = '' "
                "WHERE email = :e AND pushed_at IS NULL"
            ), {"o": opener, "s": source, "a": angle, "e": email})
        logger.info(
            "[outbound-enrich] %s at %s released with %s",
            email, domain_key, source,
        )
        released += 1
    return released


def _mark_skipped(engine, people: list[dict[str, Any]]) -> None:
    """Keep a blocked contact out of the unpushed queue without deleting it."""
    with engine.begin() as conn:
        for person in people:
            explicit = str(person.get("exclusion_reason") or "").strip()
            if explicit:
                reason = f"{_openers.EXCLUSION_PREFIX}{explicit}"[:200]
            else:
                reason = f"suppressed:{person.get('suppressed_match') or 'match'}"[:200]
            conn.execute(text(
                f"UPDATE {_PEOPLE} SET skip_reason = :r WHERE email = :e AND pushed_at IS NULL"),
                {"r": reason, "e": person.get("email")})


def _empty_push(*, dry_run: bool, suppressed: int = 0, excluded: int = 0,
                held: int = 0, queued: int = 0, note: str = "Nothing to push.",
                errors: Optional[list[str]] = None) -> dict[str, Any]:
    return {
        "pending": 0, "pushed": 0, "created": 0, "skipped": 0,
        "suppressed": suppressed, "excluded_recipes": excluded, "held": held,
        "queued": queued, "dry_run": dry_run, "errors": errors or [], "note": note,
        "preview": [], "campaigns": [],
    }


def _signals_for_domains(engine, domains: Iterable[str]) -> dict[str, list[str]]:
    """Stored lead signals keyed by the contact domain and its registrable root.

    A missing table means there is no evidence. That queues a filler. It does
    not send the contact to the default campaign.
    """

    wanted = {str(domain or "").strip().lower() for domain in domains if str(domain or "").strip()}
    if not wanted or engine is None:
        return {}
    roots = {_contacts.registrable_domain(domain) for domain in wanted}
    roots.discard("")
    keys = wanted | roots
    holders = []
    params: dict[str, Any] = {}
    for index, domain in enumerate(sorted(keys)):
        key = f"d{index}"
        holders.append(f":{key}")
        params[key] = domain
    sql = (
        "SELECT domain, signals FROM outbound_contacted_domains "
        f"WHERE domain IN ({', '.join(holders)})"
    )
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql), params).fetchall()
    except Exception:  # noqa: BLE001
        logger.debug("[outbound-enrich] lead signals could not be read")
        return {}
    found: dict[str, list[str]] = {domain: [] for domain in wanted}
    for domain, raw in rows:
        key = str(domain or "").strip().lower()
        try:
            parsed = json.loads(raw or "[]")
        except (TypeError, ValueError):
            parsed = []
        if not isinstance(parsed, list):
            continue
        tokens = [str(item).strip() for item in parsed if str(item or "").strip()]
        root = _contacts.registrable_domain(key)
        for candidate in wanted:
            if candidate == key or candidate == root or _contacts.registrable_domain(candidate) == root:
                found.setdefault(candidate, []).extend(tokens)
    return found


def _campaign_routing(engine):
    """Table routing, or a fallback marker when the table cannot be used."""

    class _Fallback:
        available = False
        by_recipe: dict[str, str] = {}
        blocked: frozenset[str] = frozenset()

    try:
        import outbound_campaigns as campaigns
        return campaigns.load_routing(engine)
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] campaign table could not be read; using the hardcoded map")
        return _Fallback()


def departed_emails(engine) -> set[str]:
    """Emails Abby already classified as having left, or as a dead inbox.

    A missing table means Abby has not recorded anyone here. That is not a
    reason to stop the push. A read error is the same: callers still apply
    the suppression list, and this set is empty.
    """

    sql = (
        "SELECT lower(lead) FROM abby_handled "
        "WHERE lower(COALESCE(action, '')) IN ('ignore', 'redirect') AND ("
        "lower(COALESCE(detail, '')) LIKE '%departed contact%' "
        "OR lower(COALESCE(detail, '')) LIKE '%departed employee%' "
        "OR lower(COALESCE(detail, '')) LIKE '%dead inbox%'"
        ")"
    )
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql)).fetchall()
    except Exception:  # noqa: BLE001 - table missing, or Abby is not on this database
        logger.debug("[outbound-enrich] departed contacts could not be read")
        return set()
    found: set[str] = set()
    for row in rows:
        email = str(row[0] or "").strip().lower()
        if "@" in email:
            found.add(email)
    return found


def _push_opener_mix(groups: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]]) -> str:
    """Specific versus general counts for the leads in this push."""

    specific = general = 0
    for items in groups.values():
        for _person, body in items:
            kind = str((body.get("custom_variables") or {}).get("opener_type") or "")
            if kind == "general":
                general += 1
            elif kind == "specific":
                specific += 1
    if not specific and not general:
        return ""
    return f"Openers in this push: {specific} specific, {general} general."


def push_pending(engine, campaign_id: str, *, dry_run: bool = True, limit: int = 500,
                 push: Optional[Callable[..., _push.PushOutcome]] = None) -> dict[str, Any]:
    """Add not-yet-pushed contacts to Instantly, one campaign per recipe group.

    A recipe on ``outbound_campaigns`` with status active or throttled goes
    to that campaign when the recipe is mapped. ``icp_baseline`` goes to
    AGENT SDR. ``cut`` and ``proposed`` recipes stay unpushed. Filler
    recipes stay queued unless stored signals prove a v2 recipe.
    ``campaign_id`` and
    ``OUTBOUND_INSTANTLY_CAMPAIGN_ID`` are not used, including when that
    variable still names Trial Offer Oct. ``redo_partner`` is left unpushed.
    Suppressed emails and domains, departed contacts, and role inboxes are left
    unpushed and, on a live push, marked so they do not clog the queue. A
    contact is marked pushed only when
    Instantly accepted that campaign's batch with no errors. If the suppression
    list cannot be read, nothing is pushed.
    """
    push = push or _push.push_leads
    try:
        release_held_openers(engine, dry_run=dry_run)
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] could not retry held openers")
    try:
        excluded = _count_unpushed_recipes(engine, _push.PUSH_EXCLUDED_RECIPES)
        pending = unpushed(engine, limit, exclude_recipes=_push.PUSH_EXCLUDED_RECIPES)
        import outbound_suppression as suppression
        allowed, blocked = suppression.partition(engine, pending)
        for person in blocked:
            match = str(person.get("suppressed_match") or "match")
            person["exclusion_reason"] = f"suppressed:{match}"
        left = departed_emails(engine)
        still: list[dict[str, Any]] = []
        domains = [str(person.get("domain") or "") for person in allowed]
        try:
            from sales_support_agent.services.outbound_memory import countries_for

            countries = countries_for(engine, domains)
        except Exception:  # noqa: BLE001
            logger.exception("[outbound-enrich] country lookup failed")
            countries = {}
        for person in allowed:
            email = str(person.get("email") or "").strip().lower()
            domain = str(person.get("domain") or "").strip().lower()
            quality = _contacts.lead_quality_reason(
                email=email,
                first_name=str(person.get("first_name") or ""),
                title=str(person.get("title") or ""),
                require_title=True,
                recipe=str(person.get("recipe") or ""),
            )
            country = countries.get(domain, "")
            if quality == "role mailbox":
                blocked.append({
                    **person, "suppressed_match": f"role:{email}",
                    "exclusion_reason": "role_mailbox",
                })
            elif quality:
                blocked.append({**person, "suppressed_match": quality})
            elif country and country != "US":
                blocked.append({
                    **person, "suppressed_match": f"country:{country}",
                    "exclusion_reason": "non_us_store",
                })
            elif email and email in left:
                blocked.append({
                    **person, "suppressed_match": f"departed:{email}",
                    "exclusion_reason": "departed",
                })
            else:
                still.append(person)
        allowed = still
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] suppression check failed")
        return _empty_push(
            dry_run=dry_run, errors=["suppression list could not be read"],
            note="Suppression list could not be read; nothing pushed.",
        )
    if blocked and not dry_run:
        _mark_skipped(engine, blocked)
    # The caller's campaign id is intentionally unused. A stale Trial Offer
    # default must not become the destination for whatever is left over.
    del campaign_id
    routing = _campaign_routing(engine)
    campaign_map = routing.by_recipe if routing.available else None
    signals_by_domain = _signals_for_domains(engine, (person.get("domain") for person in allowed))
    groups: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = {}
    profiles: dict[str, dict[str, Any]] = {}
    try:
        from sales_support_agent.services.outbound_memory import load_store_profiles

        profiles = load_store_profiles(
            engine, [str(person.get("domain") or "") for person in allowed],
        )
    except Exception:  # noqa: BLE001
        logger.debug("[outbound-enrich] store profiles were not loaded for company names")
        profiles = {}
    held = 0
    held_copy = 0
    queued = 0
    for person in allowed:
        domain_key = str(person.get("domain") or "").strip().lower()
        profile = profiles.get(domain_key) or {}
        copy_lead = {
            "brand": person.get("brand"),
            "domain": domain_key,
            "email": person.get("email"),
            "email_status": person.get("email_status") or "",
            "categories": person.get("category"),
            "recipe": person.get("recipe"),
            "campaign_id": person.get("campaign_id"),
            "campaign_name": person.get("campaign_name"),
            "store_profile": profile,
            "country_code": profile.get("country_code") or profile.get("country") or "",
            "vendor_count": profile.get("vendor_count"),
        }
        exclusion = _openers.lead_exclusion_reason(copy_lead)
        if exclusion:
            logger.info(
                "[outbound-enrich] excluding %s: %s",
                person.get("email"), exclusion,
            )
            if not dry_run:
                _set_exclusion(engine, str(person.get("email") or ""), exclusion)
            continue
        source = str(person.get("opener_source") or "")
        opener_reason = _openers.opener_hold_reason(
            str(person.get("opener") or ""), copy_lead, source=source,
        )
        angle_reason = _openers.angle_hold_reason(str(person.get("brand_angle") or ""), copy_lead)
        if opener_reason:
            general_line, general_src = _openers.general_opener(copy_lead)
            if general_line and not _openers.opener_hold_reason(
                general_line, copy_lead, source=general_src,
            ):
                person = {
                    **person, "opener": general_line, "opener_source": general_src,
                    "brand_angle": "",
                }
                opener_reason = ""
                angle_reason = ""
                logger.info(
                    "[outbound-enrich] general opener for %s (%s)",
                    person.get("email"), general_src,
                )
                if not dry_run:
                    _store_opener(engine, str(person.get("email") or ""), general_line, general_src, "")
        if angle_reason and "longer than 20 words" in angle_reason:
            person = {**person, "brand_angle": ""}
            angle_reason = ""
            logger.info(
                "[outbound-enrich] cleared long brand angle for %s",
                person.get("email"),
            )
            if not dry_run:
                _store_opener(
                    engine, str(person.get("email") or ""),
                    str(person.get("opener") or ""), str(person.get("opener_source") or ""), "",
                )
        if opener_reason or angle_reason:
            held_copy += 1
            logger.info(
                "[outbound-enrich] holding %s: %s",
                person.get("email"), opener_reason or angle_reason,
            )
            if not dry_run:
                _set_opener_hold(engine, str(person.get("email") or ""), opener_reason or angle_reason)
            continue
        if _openers.angle_is_filler(str(person.get("brand_angle") or "")):
            person = {**person, "brand_angle": ""}
            logger.info(
                "[outbound-enrich] cleared filler brand angle for %s",
                person.get("email"),
            )
        recipe_name = str(person.get("recipe") or "").strip()
        domain_key = str(person.get("domain") or "").strip().lower()
        signals = list(signals_by_domain.get(domain_key) or [])
        extra = person.get("signals") or []
        if isinstance(extra, str):
            extra = [extra]
        signals.extend(str(item) for item in extra if str(item or "").strip())
        target, status, route_name = _push.resolve_recipe_campaign(
            recipe_name, signals, campaign_map=campaign_map, blocked=routing.blocked,
        )
        if status == "blocked":
            held += 1
            continue
        if status != "routed" or not target or _push._closed_to_new_leads(target):
            queued += 1
            continue
        profile = profiles.get(domain_key) or {}
        lead = {"domain": person["domain"], "brand": person["brand"], "categories": person["category"],
                "recipe": route_name or recipe_name, "tier": person["tier"],
                "store_profile": profile, "opener_source": person.get("opener_source") or ""}
        body = _push.build_lead(person, lead, person["opener"])
        if route_name and route_name != recipe_name:
            body["custom_variables"]["source_recipe"] = recipe_name
        groups.setdefault(target, []).append((person, body))
    if not groups:
        bits = []
        if excluded:
            bits.append(f"Excluded {excluded} redo_partner contacts from the regular push.")
        if blocked:
            bits.append(f"Skipped {len(blocked)} suppressed contacts.")
        if queued:
            bits.append(f"Queued {queued} contacts. {_push.QUEUED_NOTE}")
        if held:
            bits.append(f"Held {held} contacts whose campaign is cut or proposed.")
        waiting = held_copy
        if waiting:
            bits.append(f"Held {waiting} contacts.")
        return _empty_push(
            dry_run=dry_run, suppressed=len(blocked), excluded=excluded,
            held=held + waiting,
            queued=queued, note=" ".join(bits) or "Nothing to push.",
        )

    created = skipped = pushed = 0
    errors: list[str] = []
    notes: list[str] = []
    preview: list[dict[str, Any]] = []
    campaigns: list[dict[str, Any]] = []
    stayed_dry = True
    for target, items in groups.items():
        payload = [body for _person, body in items]
        emails = [str(person.get("email") or "") for person, _body in items]
        outcome = push(payload, target, dry_run=dry_run)
        stayed_dry = stayed_dry and outcome.dry_run
        group_pushed = 0
        if not outcome.dry_run and not outcome.errors and payload:
            _mark_pushed(engine, emails, target)
            group_pushed = len(emails)
            pushed += group_pushed
        created += outcome.created
        skipped += outcome.skipped
        errors.extend(outcome.errors)
        if outcome.reason or outcome.summary:
            notes.append(outcome.reason or outcome.summary)
        for body in payload:
            if len(preview) >= 3:
                break
            shown = {key: value for key, value in body.items() if key != "email"}
            shown["campaign_id"] = target
            preview.append(shown)
        campaigns.append({
            "campaign_id": target,
            "pending": len(payload),
            "pushed": group_pushed,
            "dry_run": outcome.dry_run,
            "recipes": sorted({str(person.get("recipe") or "") for person, _body in items}),
        })
    note = " ".join(notes).strip()
    if excluded:
        note = f"{note} Excluded {excluded} redo_partner contacts from the regular push.".strip()
    if blocked:
        note = f"{note} Skipped {len(blocked)} suppressed contacts.".strip()
    if queued:
        note = f"{note} Queued {queued} contacts. {_push.QUEUED_NOTE}".strip()
    if held:
        note = f"{note} Held {held} contacts whose campaign is cut or proposed.".strip()
    waiting = held_copy
    if waiting:
        note = f"{note} Held {waiting} contacts.".strip()
    mix = _push_opener_mix(groups)
    if mix:
        note = f"{note} {mix}".strip()
    return {
        "pending": sum(len(items) for items in groups.values()),
        "pushed": pushed, "created": created, "skipped": skipped,
        "suppressed": len(blocked), "excluded_recipes": excluded,
        "held": held + waiting,
        "queued": queued, "dry_run": stayed_dry, "errors": errors, "note": note,
        "preview": preview, "campaigns": campaigns,
    }


def _db_moment(value: Any) -> Optional[datetime]:
    """UTC moment for a stored timestamp. Naive values are UTC."""

    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        moment = value
    else:
        raw = str(value).strip().replace("T", " ").replace("Z", "")
        raw = raw.split("+")[0].strip()
        moment = None
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
            try:
                moment = datetime.strptime(raw[:26], fmt)
                break
            except ValueError:
                continue
        if moment is None:
            return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _denver_bounds(now: Optional[datetime]) -> tuple[datetime, datetime]:
    tz = ZoneInfo("America/Denver")
    if now is None:
        moment = datetime.now(tz)
    elif now.tzinfo is None:
        moment = now.replace(tzinfo=tz)
    else:
        moment = now.astimezone(tz)
    start = moment.replace(hour=0, minute=0, second=0, microsecond=0)
    return start, start + timedelta(days=1)


def _on_denver_day(value: Any, start: datetime, end: datetime) -> bool:
    moment = _db_moment(value)
    if moment is None:
        return False
    local = moment.astimezone(start.tzinfo)
    return start <= local < end


def opener_daily_counts(engine, now: Optional[datetime] = None) -> dict[str, Any]:
    """Specific, general, variant, recipe, and exclusion counts for one Denver day.

    Created and pushed are counted separately. A contact created and pushed
    on the same day is in both. Exclusions are contacts created that day.
    """

    empty: dict[str, Any] = {
        "created_specific": 0,
        "created_general": 0,
        "pushed_specific": 0,
        "pushed_general": 0,
        "variants": {},
        "excluded": {},
        "recipes": {},
    }
    if engine is None:
        return empty
    start, end = _denver_bounds(now)
    since = (start.astimezone(timezone.utc) - timedelta(days=2)).strftime("%Y-%m-%d %H:%M:%S")
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                f"SELECT opener_source, recipe, skip_reason, created_at, pushed_at "
                f"FROM {_PEOPLE} WHERE created_at >= :since OR pushed_at >= :since"
            ), {"since": since}).fetchall()
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich] opener counts could not be read")
        return empty
    variants: dict[str, int] = {}
    excluded: dict[str, int] = {}
    recipes: dict[str, dict[str, int]] = {}
    for source, recipe, skip, created_at, pushed_at in rows:
        src = str(source or "")
        kind = ""
        if src.startswith(_openers.GENERAL_OPENER_PREFIX):
            kind = "general"
        elif src in {"ai", "fallback", "shopper"}:
            kind = "specific"
        created = _on_denver_day(created_at, start, end)
        pushed = _on_denver_day(pushed_at, start, end)
        recipe_name = str(recipe or "").strip() or "unknown"
        if created and kind:
            if kind == "general":
                empty["created_general"] += 1
                variant = src.split(":", 1)[1] or "unknown"
                variants[variant] = variants.get(variant, 0) + 1
            else:
                empty["created_specific"] += 1
            bucket = recipes.setdefault(recipe_name, {"specific": 0, "general": 0})
            bucket[kind] += 1
        if pushed and kind:
            if kind == "general":
                empty["pushed_general"] += 1
            else:
                empty["pushed_specific"] += 1
        reason = str(skip or "")
        if created and reason.startswith(_openers.EXCLUSION_PREFIX):
            token = reason[len(_openers.EXCLUSION_PREFIX):].split(":", 1)[0] or "unknown"
            excluded[token] = excluded.get(token, 0) + 1
    empty["variants"] = variants
    empty["excluded"] = excluded
    empty["recipes"] = recipes
    return empty


def format_opener_daily(stats: dict[str, Any]) -> str:
    """One status line: created mix, pushed mix, exclusions, and recipes."""

    variants = stats.get("variants") or {}
    variant_text = ", ".join(f"{name} {variants[name]}" for name in sorted(variants))
    general = f"{int(stats.get('created_general') or 0)} general"
    if variant_text:
        general += f" ({variant_text})"
    excluded = stats.get("excluded") or {}
    if excluded:
        excluded_text = ", ".join(f"{name} {excluded[name]}" for name in sorted(excluded))
    else:
        excluded_text = "none"
    line = (
        f"Openers today: {int(stats.get('created_specific') or 0)} specific, {general}. "
        f"Pushed today: {int(stats.get('pushed_specific') or 0)} specific, "
        f"{int(stats.get('pushed_general') or 0)} general. "
        f"Excluded today: {excluded_text}."
    )
    recipes = stats.get("recipes") or {}
    if recipes:
        bits = []
        for name in sorted(recipes):
            item = recipes[name]
            bits.append(
                f"{name} {int(item.get('specific') or 0)} specific "
                f"{int(item.get('general') or 0)} general"
            )
        line += " Recipes: " + ", ".join(bits) + "."
    return line


def enriched_since(engine, since_utc) -> dict[str, int]:
    """Companies tried and credits spent since a UTC timestamp (daily caps).

    ``credits`` is Prospeo. ``apollo_credits`` is the Apollo fallback. A NULL
    ``apollo_credits`` value still counts ``apollo_credits=N`` in the reason, so
    spend recorded before the column existed is not dropped when the column is
    added later the same day. A numeric value, including zero, wins over the token.
    """
    ensure_tables(engine)
    track_apollo = "apollo_credits" in _column_names(engine, _DOMAINS)
    with engine.connect() as conn:
        row = conn.execute(text(
            f"SELECT COUNT(*), COALESCE(SUM(credits_used), 0) FROM {_DOMAINS} WHERE enriched_at >= :t"
        ), {"t": since_utc}).fetchone()
        if track_apollo:
            credit_rows = conn.execute(text(
                f"SELECT apollo_credits, COALESCE(reason, '') FROM {_DOMAINS} WHERE enriched_at >= :t"
            ), {"t": since_utc}).fetchall()
        else:
            credit_rows = conn.execute(text(
                f"SELECT NULL, COALESCE(reason, '') FROM {_DOMAINS} WHERE enriched_at >= :t"
            ), {"t": since_utc}).fetchall()
    apollo = 0
    for value, reason in credit_rows:
        if value is None:
            apollo += _apollo_credits_in_text(str(reason or ""))
        else:
            apollo += int(value)
    return {
        "companies": int(row[0] or 0),
        "credits": int(row[1] or 0),
        "apollo_credits": apollo,
    }


MAX_ENRICH_LIST_DOMAINS = 200


def coerce_dry_run(value: Any) -> bool:
    """Missing or unrecognized values stay on the safe side: dry run."""
    if value is None:
        return True
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() not in {"0", "false", "no", "off"}


def domain_list_from(raw: Any) -> list[str]:
    """Normalize a domain list from a JSON array or a comma/newline string.

    Order is preserved. Duplicates and blanks are dropped. Hosts are reduced
    to the registrable domain the rest of enrichment already uses.
    """
    if isinstance(raw, str):
        parts = [part.strip() for part in raw.replace(",", "\n").splitlines()]
    elif isinstance(raw, (list, tuple)):
        parts = []
        for item in raw:
            parts.extend(part.strip() for part in str(item).replace(",", "\n").splitlines())
    else:
        parts = []
    seen: set[str] = set()
    domains: list[str] = []
    for part in parts:
        domain = _contacts.normalize_domain(part)
        if not domain or domain in seen:
            continue
        seen.add(domain)
        domains.append(domain)
    return domains


def enrich_domain_list(
    engine,
    domains: Any,
    *,
    api_key: str,
    dry_run: bool = True,
    find: Optional[Callable[..., _contacts.FindResult]] = None,
    write: Optional[Callable[..., tuple[str, str]]] = None,
    already_in_instantly: Optional[Callable[[str], Optional[bool]]] = None,
) -> dict[str, Any]:
    """Enrich an explicit domain list and tag every new contact ``redo_partner``.

    ``dry_run`` defaults to true and does not call the contact finder or write
    rows. A live run stores contacts and does not push them. It also does not
    flush the regular unpushed queue: ``redo_partner`` is excluded from
    ``push_pending``, and this call leaves Instantly alone.
    """
    cleaned = domain_list_from(domains)
    base = {
        "ok": False,
        "dry_run": dry_run,
        "recipe": _push.REDO_PARTNER_RECIPE,
        "domains": cleaned,
        "companies": len(cleaned),
        "pushed": 0,
    }
    if len(cleaned) > MAX_ENRICH_LIST_DOMAINS:
        return {**base, "domains": cleaned[:MAX_ENRICH_LIST_DOMAINS],
                "reason": f"At most {MAX_ENRICH_LIST_DOMAINS} domains per call."}
    if not cleaned:
        return {**base, "reason": "No domains to enrich."}
    if dry_run:
        return {**base, "ok": True, "contacts_found": 0,
                "note": "Dry run: nothing enriched and nothing sent to Instantly."}
    leads = [{
        "domain": domain,
        "brand": domain.split(".")[0],
        "recipe": _push.REDO_PARTNER_RECIPE,
        "tier": "",
        "categories": "",
    } for domain in cleaned]
    # Instantly stays off even on a live enrich. Passing dry_run through to
    # run_enrichment would also push every other waiting contact.
    report = run_enrichment(
        engine, leads, api_key=api_key,
        max_companies=len(leads), max_contacts=2,
        credit_budget=max(len(leads) * 6, 1),
        campaign_id="", dry_run=True,
        find=find, write=write, already_in_instantly=already_in_instantly,
    )
    hard_fail = bool(report.stopped_reason) and report.companies_tried == 0 and report.contacts_found == 0
    return {
        **base,
        "ok": not hard_fail,
        "contacts_found": report.contacts_found,
        "reason": report.stopped_reason,
        "note": "Contacts are tagged redo_partner and left out of the regular Instantly push.",
        "report": report.as_dict(),
    }
