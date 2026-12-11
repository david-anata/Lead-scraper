"""Source brands for active campaigns from their saved StoreLeads filters.

Each active campaign with filters is queried server-side. Domains already
in ``outbound_contacted_domains`` are skipped. New leads are stored with
that campaign's recipe key. Volume stays inside the daily company cap
and stops when the daily credit cap is already spent. The approved
ceilings are 825 companies and 396 Prospeo credits. A lower env value
still wins, so production stays at its current caps until those env
values are set.

Each campaign starts with a share of that room, and not more than its
``daily_cap``. Unused allowances and any room those caps do not claim go
to recipes that still have results, even if that carries them past
``daily_cap``. ``icp_baseline`` does not take that extra: its feed stays
at its ``daily_cap`` (25 companies a day). Sourcing does not call Prospeo
and does not call Instantly.
New domains still have to pass the company-fit gate (US, own-brand
physical product, revenue on file, niche, exclusion, and blocked category).

The four live recipes query $10k a month through $20M a year. Comparison
bands stay off unless ``OUTBOUND_REVENUE_BAND_EXPERIMENTS`` is true, and
those tags do not create an Instantly campaign.

``new_store_180d`` is not one of those rows. It is a second query inside
``amz_off``'s existing allowance: stores created in the last 180 days,
with Dropshipper and Print on Demand removed after the pull, and with
Amazon stores left out. The per-run ceiling is the seeded ``amz_off``
daily cap. Companies it keeps are enriched and pushed as ``amz_off``.

The morning routine runs this before the older recipe pulls so ``amz_on``
and ``amz_off`` are filled from these filters.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, time as dtime, timezone
from typing import Any, Callable, Optional
from zoneinfo import ZoneInfo

import outbound_campaigns as campaigns
import outbound_pipeline as pipeline

logger = logging.getLogger(__name__)

# 825 companies, and credits at 144 per 300 companies.
# 144 * 825 / 300 = 396. Env can set a lower number. It cannot set a higher one.
COMPANY_CAP = 825
_CREDITS_PER_300_COMPANIES = 144
CREDIT_CAP = _CREDITS_PER_300_COMPANIES * COMPANY_CAP // 300
_SOURCE_ORDER = ("amz_on", "amz_off", "plan_upgrade", "replatform")
# amz_off sits next to amz_on so each run gives both a turn. plan_upgrade
# and replatform stay in the same rotation instead of waiting until the
# Amazon recipes are finished.
_ENRICH_FIRST = ("amz_on", "amz_off", "plan_upgrade", "replatform")
# Five pages was the same 500 stores of -rank. Twenty pages lets a recipe
# that still has room walk past the head it already recorded.
_MAX_PAGES = 20
_PAGE_SIZE = 100
_DENVER = ZoneInfo("America/Denver")

_REASONS = {
    "amz_on": "They sell on Amazon",
    "amz_off": "They do not sell on Amazon",
    "plan_upgrade": "They upgraded their store plan recently",
    "replatform": "They moved platforms recently",
}


def sourcing_company_cap() -> int:
    """Company ceiling for one morning, before today's usage is subtracted.

    ``OUTBOUND_ENRICH_DAILY_COMPANIES`` can set a lower number. It cannot
    raise the ceiling above ``COMPANY_CAP``.
    """

    return min(COMPANY_CAP, _env_int("OUTBOUND_ENRICH_DAILY_COMPANIES", COMPANY_CAP))


def _env_int(name: str, default: int) -> int:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        return max(0, int(raw))
    except ValueError:
        return default


def _start_of_denver_day_utc(now: datetime) -> datetime:
    local = now.astimezone(_DENVER) if now.tzinfo else now.replace(tzinfo=_DENVER)
    midnight = datetime.combine(local.date(), dtime.min, tzinfo=_DENVER)
    return midnight.astimezone(timezone.utc).replace(tzinfo=None)


def company_room_today(
    engine: Any,
    now: datetime,
    *,
    company_room: Optional[int] = None,
) -> tuple[int, str]:
    """How many new companies sourcing may record right now.

    The ceiling is the smaller of 825 and ``OUTBOUND_ENRICH_DAILY_COMPANIES``
    when that variable is set, minus companies already enriched today.
    When today's Prospeo credits are already at the credit cap, the room is
    zero. Sourcing itself does not spend credits.
    """

    company_cap = sourcing_company_cap()
    credit_cap = min(CREDIT_CAP, _env_int("OUTBOUND_ENRICH_DAILY_CREDITS", CREDIT_CAP))
    try:
        import outbound_enrich as enrich

        today = enrich.enriched_since(engine, _start_of_denver_day_utc(now))
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-campaign-source] could not read today's caps")
        return 0, "could not read today's caps"
    if int(today.get("credits") or 0) >= credit_cap:
        return 0, "daily credit cap reached"
    remaining = company_cap - int(today.get("companies") or 0)
    if company_room is not None:
        remaining = min(remaining, int(company_room))
    if remaining <= 0:
        return 0, "daily company cap reached"
    return remaining, ""


def _domains_from(page: Any) -> tuple[list[dict[str, Any]], Optional[str], str]:
    if isinstance(page, list):
        return [item for item in page if isinstance(item, dict)], None, ""
    domains = getattr(page, "domains", None) or []
    cursor = str(getattr(page, "next_cursor", "") or "").strip() or None
    error = str(getattr(page, "error", "") or "")
    return [item for item in domains if isinstance(item, dict)], cursor, error


def _lead_from(store: dict[str, Any], recipe_key: str) -> Optional[dict[str, Any]]:
    import outbound_contacts as contacts

    domain = contacts.company_domain(str(store.get("name") or ""))
    if "." not in domain or " " in domain:
        return None
    yearly = store.get("estimated_sales_yearly")
    return {
        "domain": domain,
        "brand": pipeline.company_label(
            store.get("merchant_name") or store.get("name") or domain,
            title=store.get("title") or "",
            domain=domain,
        ),
        "country": pipeline.headquarters_verdict(store)[0],
        "recipe": recipe_key,
        "tier": "B",
        "score": 0,
        "reason": _REASONS.get(recipe_key, "They match this campaign's StoreLeads filters"),
        "signals": [recipe_key],
        "categories": store.get("categories") or "",
        "niche": pipeline.store_niche(store),
        "estimated_sales_yearly_cents": yearly if isinstance(yearly, (int, float)) else 0,
        "store_profile": pipeline.store_profile(store),
    }


def _platform_queries(filters: dict[str, Any]) -> list[dict[str, Any]]:
    """One List Domains query per previous platform.

    f:last_platform is mutually exclusive. A comma list returned an empty
    200 for the replatform recipe on Oct 28, Oct 30, Nov 4, and Nov 6.
    StoreLeads documents one value, or several values with op=or. Sending
    one documented value per call is the repair that does not invent rows.
    """

    raw = str(filters.get("f:last_platform") or "")
    if "," not in raw:
        return [filters]
    queries = []
    for platform in raw.split(","):
        platform = platform.strip().lower()
        if not platform:
            continue
        query = dict(filters)
        query["f:last_platform"] = platform
        query.pop("f:last_platform:op", None)
        queries.append(query)
    return queries or [filters]


def _seen_companies(contacted: Optional[set[str]]) -> set[str]:
    """Contacted hosts plus their company keys, so a subdomain is not a new brand."""

    import outbound_contacts as contacts

    seen: set[str] = set()
    for item in contacted or set():
        raw = str(item or "").strip().lower()
        if not raw:
            continue
        seen.add(raw)
        company = contacts.company_domain(raw)
        if company:
            seen.add(company)
    return seen


def _ordered(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rank = {key: index for index, key in enumerate(_SOURCE_ORDER)}
    return sorted(rows, key=lambda row: (rank.get(str(row.get("recipe_key")), len(rank)), str(row.get("recipe_key"))))


def share_company_room(caps: list[int], room: int) -> list[int]:
    """Split ``room`` across per-campaign caps.

    When the caps fit, each campaign gets its cap. When they do not, the
    room is split as evenly as possible without passing a cap. Earlier
    campaigns receive a remainder of one before later ones. A campaign is
    left at zero only when ``room`` is smaller than the number of campaigns
    still waiting.

    Five seeded campaigns at a ``daily_cap`` of 100 would be 500 companies.
    ``abby_reengage`` has no StoreLeads filters, so it never takes room.
    The other four at 100 are 400, which does not fit in a 300 ceiling.
    Sharing that 300 gives each of those four 75, including ``replatform``.
    A recipe that later cannot fill its share releases it through
    ``grant_unused_room``. That second step may pass ``daily_cap``.
    """

    safe = [max(0, int(cap)) for cap in caps]
    if room <= 0 or not safe:
        return [0] * len(safe)
    if sum(safe) <= room:
        return safe
    assigned = [0] * len(safe)
    left = int(room)
    while left > 0:
        open_idx = [index for index, cap in enumerate(safe) if assigned[index] < cap]
        if not open_idx:
            break
        share = left // len(open_idx)
        if share == 0:
            for index in open_idx:
                if left <= 0:
                    break
                assigned[index] += 1
                left -= 1
            break
        for index in open_idx:
            take = min(safe[index] - assigned[index], share)
            assigned[index] += take
            left -= take
    return assigned


def grant_unused_room(can_take: list[bool], available: int) -> list[int]:
    """Split leftover company room across recipes that can still find some.

    ``available`` is every company still under the daily ceiling. That is
    a recipe's unused allowance and any room the ``daily_cap`` values did
    not claim. Earlier recipes get a remainder of one. The extra may carry
    a recipe past its original allowance and past ``daily_cap``.
    """

    count = len(can_take)
    if count == 0 or available <= 0:
        return [0] * count
    open_idx = [index for index, able in enumerate(can_take) if able]
    if not open_idx:
        return [0] * count
    extras = [0] * count
    share, remainder = divmod(int(available), len(open_idx))
    for offset, index in enumerate(open_idx):
        extras[index] = share + (1 if offset < remainder else 0)
    return extras


def _rank_direction(filters: dict[str, Any]) -> str:
    """``desc`` walks high rank numbers first, which is sort ``-rank``."""

    primary = str(filters.get("sort") or "-rank").split(",")[0].strip()
    return "desc" if primary.startswith("-") else "asc"


def _page_ranks(domains: list[dict[str, Any]]) -> list[int]:
    ranks: list[int] = []
    for store in domains:
        raw = store.get("rank")
        if isinstance(raw, bool) or raw is None:
            continue
        try:
            rank = int(raw)
        except (TypeError, ValueError):
            continue
        if rank > 0:
            ranks.append(rank)
    return ranks


def _advance_frontier(
    frontier: Optional[int],
    domains: list[dict[str, Any]],
    direction: str,
) -> Optional[int]:
    ranks = _page_ranks(domains)
    if not ranks:
        return frontier
    edge = min(ranks) if direction == "desc" else max(ranks)
    if frontier is None:
        return edge
    if direction == "desc":
        return min(frontier, edge)
    return max(frontier, edge)


def _with_frontier(
    filters: dict[str, Any],
    frontier: Optional[int],
    direction: str,
) -> dict[str, Any]:
    """Skip ranks already scanned when the cursor itself is gone.

    Descending ``-rank`` shows the highest rank numbers first. The frontier
    is the smallest rank already consumed, so the next slice is everything
    below it. Ascending rank uses ``f:rankmin`` the other way.
    """

    if not frontier:
        return filters
    narrowed = dict(filters)
    if direction == "desc":
        bound = int(frontier) - 1
        if bound < 1:
            return filters
        narrowed["f:rankmax"] = bound
    else:
        narrowed["f:rankmin"] = int(frontier) + 1
    return narrowed


def _experiment_rows(parents: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Virtual comparison campaigns. Nothing is inserted and nothing is created in Instantly."""

    if not campaigns.revenue_band_experiments_enabled():
        return []
    by_key = {str(row.get("recipe_key") or ""): row for row in parents}
    virtual: list[dict[str, Any]] = []
    for parent_key in campaigns.STANDARD_REVENUE_RECIPES:
        parent = by_key.get(parent_key)
        filters = parent.get("storeleads_filters") if parent else None
        if not isinstance(filters, dict):
            continue
        for band in campaigns.REVENUE_BAND_EXPERIMENTS:
            cloned = dict(filters)
            cloned["f:ermin"] = int(band["monthly_min_cents"])
            cloned["f:ermax"] = int(band["monthly_max_cents"])
            virtual.append({
                "recipe_key": campaigns.experiment_recipe_key(parent_key, str(band["band"])),
                "campaign_id": "",
                "recipe_aliases": "",
                "name": f"{parent_key}|experiment|{band['band']}",
                "status": "active",
                "daily_cap": campaigns.REVENUE_BAND_EXPERIMENT_CAP,
                "storeleads_filters": cloned,
                "experiment": True,
                "band": str(band["band"]),
            })
    return virtual


def _campaign_names(row: dict[str, Any]) -> set[str]:
    names = {str(row.get("recipe_key") or "").strip()}
    names.update(
        part.strip()
        for part in str(row.get("recipe_aliases") or "").split(",")
        if part.strip()
    )
    names.discard("")
    return names


def _campaign_matches_recipe(recipe_key: str, row: dict[str, Any]) -> bool:
    names = _campaign_names(row)
    if recipe_key in names:
        return True
    paired = {"replatform": "replatformed", "replatformed": "replatform"}
    return paired.get(recipe_key, "") in names


def _campaign_is_live(row: dict[str, Any]) -> bool:
    """Active or throttled, with room, and not a filler hold marker."""

    status = str(row.get("status") or "").strip()
    if status not in {"active", "throttled"}:
        return False
    try:
        cap = int(row.get("daily_cap") or 0)
    except (TypeError, ValueError):
        cap = 0
    if cap <= 0:
        return False
    campaign_id = str(row.get("campaign_id") or "").strip()
    import outbound_instantly_push as push

    if campaign_id in push.HOLD_INGEST_CAMPAIGN_IDS:
        return False
    if "|hold|" in str(row.get("name") or "").lower():
        return False
    return True


def _recipe_explicitly_enabled(recipe_key: str, settings: Optional[dict[str, Any]]) -> bool:
    """True only when an operator saved this recipe as enabled.

    A missing key is not an override. Held recipes stay off unless that
    setting is present and true.
    """

    if not settings or f"{recipe_key}.enabled" not in settings:
        return False
    return str(settings.get(f"{recipe_key}.enabled")).strip().lower() in {"1", "true", "yes", "on"}


# The morning job already records a batch row for that campaign. A second
# skipped row with the same recipe_key collides with outbound_daily_batch_runs_pkey.
ALREADY_SOURCED_REASON = "active campaign filter already sources this recipe"


def legacy_recipe_pull_reason(
    recipe_key: str,
    campaign_rows: Optional[list[dict[str, Any]]],
    settings: Optional[dict[str, Any]] = None,
) -> str:
    """Why the morning recipe loop must not call StoreLeads. Empty means pull.

    ``None`` means the campaign catalog could not be read, so the saved
    schedule still runs. A held, cut, or proposed row is skipped. A live
    row that already has filters is pulled by ``source_active_campaigns``
    and is not queried again here.

    ``OUTBOUND_PROTECTED_CAMPAIGN_IDS`` is not consulted. That list only
    refuses an Instantly push. A protected campaign that is still active,
    capped, and filtered is still "already sourced" here.
    """

    if campaign_rows is None:
        return ""
    key = str(recipe_key or "").strip()
    matches = [row for row in campaign_rows if _campaign_matches_recipe(key, row)]
    # source_active_campaigns only queries status=active. A throttled row is
    # still a live recipe, and this loop has to pull it or it is sourced nowhere.
    active_sourced = [
        row for row in matches
        if str(row.get("status") or "").strip() == "active"
        and row.get("storeleads_filters")
        and _campaign_is_live(row)
    ]
    if active_sourced:
        return ALREADY_SOURCED_REASON
    if any(_campaign_is_live(row) for row in matches) or _recipe_explicitly_enabled(key, settings):
        return ""
    if matches:
        return "held recipe has no live campaign"
    return ""


def pull_new_store_180d(
    *,
    api_key: str,
    now: datetime,
    seen: set[str],
    want: int,
    fetch: Callable[..., Any],
    engine: Any = None,
    record: Optional[Callable[..., int]] = None,
) -> dict[str, Any]:
    """Pull up to ``want`` new stores for the existing amz_off campaign.

    The query is the approved 180-day StoreLeads filter. Dropshipper and
    Print on Demand tags, Amazon sellers, and stores that do not list a
    sales channel are dropped after the response comes back. Domains
    already in ``seen`` are skipped. ``seen`` is the same contacted set
    the other campaign recipes use. Push-time domain suppression still
    applies later, the same way it does for those recipes.

    The cursor key omits ``f:cratmin`` so the walk continues tomorrow
    instead of restarting when the rolling date moves. A dead cursor is
    dropped and the page is read again. A full page with no next cursor
    is the old pagination stop. The rank watermark then continues the
    walk, the same way the other campaign pulls do, so the next morning
    does not reread a window whose domains are already seen.
    """

    import outbound_instantly_push as push

    out: dict[str, Any] = {
        "leads": [],
        "scanned": 0,
        "skipped_seen": 0,
        "skipped_unfit": 0,
        "error": "",
    }
    want = max(0, int(want))
    if want <= 0 or not (api_key or "").strip():
        return out
    filters = campaigns.new_store_180d_filters(now)
    direction = _rank_direction(filters)
    cursor_params = {key: value for key, value in filters.items() if key != "f:cratmin"}
    cursor_key = pipeline.storeleads_cursor_key(campaigns.NEW_STORE_180D_KEY, cursor_params)
    cursor = pipeline.load_storeleads_cursor(engine, cursor_key) if engine is not None else None
    frontier = pipeline.load_storeleads_frontier(engine, cursor_key) if engine is not None else None
    checkpoint_cursor = cursor or ""
    checkpoint_frontier = frontier
    active = filters if cursor or not frontier else _with_frontier(filters, frontier, direction)
    fresh: list[dict[str, Any]] = []
    stale_reset = False
    pages = 0
    while pages < _MAX_PAGES and len(fresh) < want:
        pages += 1
        requested = cursor
        try:
            page = fetch(api_key, extra_params=active, cursor=cursor, page_size=_PAGE_SIZE)
        except Exception as exc:  # noqa: BLE001
            if requested and not stale_reset:
                stale_reset = True
                cursor = None
                pipeline.save_storeleads_cursor(engine, cursor_key, "")
                active = _with_frontier(filters, frontier, direction) if frontier else filters
                continue
            out["error"] = str(exc)[:200]
            logger.exception("[outbound-campaign-source] new_store_180d StoreLeads failed")
            break
        domains, cursor, page_error = _domains_from(page)
        if (page_error or not domains) and requested and not stale_reset:
            stale_reset = True
            cursor = None
            pipeline.save_storeleads_cursor(engine, cursor_key, "")
            active = _with_frontier(filters, frontier, direction) if frontier else filters
            continue
        if page_error:
            out["error"] = page_error
            break
        if not domains:
            pipeline.save_storeleads_cursor(engine, cursor_key, "")
            break
        stopped_early = False
        scanned_now: list[dict[str, Any]] = []
        for store in domains:
            out["scanned"] += 1
            scanned_now.append(store)
            lead = _lead_from(store, campaigns.NEW_STORE_180D_KEY)
            if lead is None:
                continue
            if campaigns.new_store_180d_skip_reason(store):
                out["skipped_unfit"] += 1
                continue
            if lead["domain"] in seen:
                out["skipped_seen"] += 1
                continue
            if not pipeline.passes_company_fit(store):
                out["skipped_unfit"] += 1
                continue
            lead["signals"] = [campaigns.NEW_STORE_180D_KEY, push.ROUTE_AMZ_OFF]
            lead["reason"] = (
                "They do not sell on Amazon, and the store was created in the last 180 days"
            )
            seen.add(lead["domain"])
            fresh.append(lead)
            if len(fresh) >= want:
                stopped_early = True
                break
        previous = frontier
        frontier = _advance_frontier(frontier, scanned_now, direction)
        pipeline.save_storeleads_frontier(engine, cursor_key, frontier)
        if stopped_early:
            pipeline.save_storeleads_cursor(engine, cursor_key, requested or "")
            break
        if cursor:
            pipeline.save_storeleads_cursor(engine, cursor_key, cursor)
            continue
        pipeline.save_storeleads_cursor(engine, cursor_key, "")
        # A full page with no next cursor is the old pagination stop.
        # Keep walking by rank when the watermark actually moved.
        if (
            frontier
            and frontier != previous
            and len(domains) >= _PAGE_SIZE
            and len(fresh) < want
            and pages < _MAX_PAGES
        ):
            active = _with_frontier(filters, frontier, direction)
            cursor = None
            continue
        break
    saved = len(fresh)
    if fresh and record is not None:
        try:
            saved = int(record(fresh, campaigns.NEW_STORE_180D_KEY) or 0)
        except Exception:  # noqa: BLE001
            logger.exception("[outbound-campaign-source] could not record new_store_180d")
            saved = 0
        if saved < len(fresh):
            for lead in fresh:
                seen.discard(lead["domain"])
            pipeline.save_storeleads_cursor(engine, cursor_key, checkpoint_cursor)
            pipeline.save_storeleads_frontier(engine, cursor_key, checkpoint_frontier)
            if saved <= 0:
                out["error"] = out["error"] or "could not record leads"
            fresh = []
            saved = 0
    out["leads"] = fresh[:saved] if saved else []
    return out


def source_active_campaigns(
    engine: Any,
    *,
    api_key: str,
    now: Optional[datetime] = None,
    contacted: Optional[set[str]] = None,
    company_room: Optional[int] = None,
    fetch: Optional[Callable[..., Any]] = None,
    record: Optional[Callable[..., int]] = None,
) -> dict[str, Any]:
    """Pull and record leads for each active campaign that has filters.

    ``fetch`` is the List Domains call (``fetch_storeleads_result`` by
    default) so tests never need a live key. ``record`` writes the library
    and defaults to ``outbound_contacted_domains``.
    """

    moment = now or datetime.now(_DENVER)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=_DENVER)
    out: dict[str, Any] = {
        "recorded": 0,
        "leads": [],
        "recipes": [],
        "scanned": 0,
        "skipped_seen": 0,
        "skipped_unfit": 0,
        "campaigns": [],
        "stopped_reason": "",
    }
    if engine is None:
        out["stopped_reason"] = "no database"
        return out
    campaigns.ensure_tables(engine)
    if contacted is None:
        try:
            from sales_support_agent.services.outbound_memory import load_contacted
            contacted = load_contacted(engine)
        except Exception:  # noqa: BLE001
            logger.exception("[outbound-campaign-source] could not read contacted domains")
            contacted = set()
    if not (api_key or "").strip():
        out["stopped_reason"] = "STORELEADS_API_KEY is not set"
        return out
    room, reason = company_room_today(engine, moment, company_room=company_room)
    if room <= 0:
        out["stopped_reason"] = reason or "daily company cap reached"
        return out

    rows = [
        row for row in campaigns.list_campaigns(engine)
        if row.get("status") == "active" and int(row.get("daily_cap") or 0) > 0
        and row.get("storeleads_filters")
    ]
    if not rows:
        out["stopped_reason"] = "no active campaign filters"
        return out

    if fetch is None:
        from outbound_pipeline import fetch_storeleads_result
        fetch = fetch_storeleads_result
    if record is None:
        from sales_support_agent.services.outbound_memory import record_leads

        def record(leads: list[dict[str, Any]], recipe_key: str) -> int:
            return record_leads(engine, leads, source=f"campaign:{recipe_key}")

    seen = _seen_companies(contacted)
    pending = _ordered(rows)
    shares = share_company_room(
        [int(row.get("daily_cap") or 0) for row in pending], room,
    )

    def _blank(row: dict[str, Any], allowance: int, experiment: bool) -> dict[str, Any]:
        recipe_key = str(row.get("recipe_key") or "")
        filters = campaigns.resolve_filters(row.get("storeleads_filters"), moment)
        if not experiment:
            filters = campaigns.apply_configured_revenue(recipe_key, filters)
        return {
            "row": row,
            "filters": filters,
            "allowance": max(0, int(allowance)),
            "kept": [],
            "scanned": 0,
            "skipped": 0,
            "unfit": 0,
            "error": "",
            "pages_used": 0,
            "can_take": bool(filters) and int(allowance) > 0,
            "experiment": experiment,
            "band": str(row.get("band") or ""),
        }

    def _pull_more(state: dict[str, Any], want: int) -> None:
        """Record up to ``want`` more companies for one recipe."""

        want = max(0, int(want))
        filters = state["filters"]
        if want <= 0 or not filters or state["pages_used"] >= _MAX_PAGES:
            state["can_take"] = False
            return
        recipe_key = str(state["row"]["recipe_key"])
        fresh: list[dict[str, Any]] = []
        scanned = 0
        skipped = 0
        unfit = 0
        error = state["error"]
        pages_left = _MAX_PAGES - int(state["pages_used"])
        filled = False
        checkpoints: dict[str, tuple[str, Optional[int]]] = {}
        for variant in _platform_queries(filters):
            direction = _rank_direction(variant)
            cursor_key = pipeline.storeleads_cursor_key(recipe_key, variant)
            cursor = pipeline.load_storeleads_cursor(engine, cursor_key)
            frontier = pipeline.load_storeleads_frontier(engine, cursor_key)
            checkpoints.setdefault(cursor_key, (cursor or "", frontier))
            active = variant if cursor or not frontier else _with_frontier(variant, frontier, direction)
            stale_reset = False
            while pages_left > 0 and len(fresh) < want:
                pages_left -= 1
                state["pages_used"] += 1
                requested = cursor
                try:
                    page = fetch(
                        api_key, extra_params=active, cursor=cursor, page_size=_PAGE_SIZE,
                    )
                except Exception as exc:  # noqa: BLE001
                    if requested and not stale_reset:
                        stale_reset = True
                        cursor = None
                        pipeline.save_storeleads_cursor(engine, cursor_key, "")
                        active = (
                            _with_frontier(variant, frontier, direction)
                            if frontier else variant
                        )
                        continue
                    error = str(exc)[:200]
                    logger.exception(
                        "[outbound-campaign-source] StoreLeads failed for %s", recipe_key,
                    )
                    break
                domains, cursor, page_error = _domains_from(page)
                if (page_error or not domains) and requested and not stale_reset:
                    stale_reset = True
                    cursor = None
                    pipeline.save_storeleads_cursor(engine, cursor_key, "")
                    active = _with_frontier(variant, frontier, direction) if frontier else variant
                    continue
                if page_error:
                    error = page_error
                    break
                if not domains:
                    pipeline.save_storeleads_cursor(engine, cursor_key, "")
                    break
                stopped_early = False
                scanned_now: list[dict[str, Any]] = []
                for store in domains:
                    scanned += 1
                    scanned_now.append(store)
                    lead = _lead_from(store, recipe_key)
                    if lead is None:
                        continue
                    if state["band"]:
                        lead["signals"] = [recipe_key, f"band:{state['band']}"]
                        lead["reason"] = f"{lead['reason']} ({state['band']})"
                    if lead["domain"] in seen:
                        skipped += 1
                        continue
                    if not pipeline.passes_company_fit(store):
                        unfit += 1
                        continue
                    seen.add(lead["domain"])
                    fresh.append(lead)
                    if len(fresh) >= want:
                        stopped_early = True
                        break
                previous = frontier
                frontier = _advance_frontier(frontier, scanned_now, direction)
                pipeline.save_storeleads_frontier(engine, cursor_key, frontier)
                if stopped_early:
                    pipeline.save_storeleads_cursor(engine, cursor_key, requested or "")
                    filled = True
                    break
                if cursor:
                    pipeline.save_storeleads_cursor(engine, cursor_key, cursor)
                    continue
                pipeline.save_storeleads_cursor(engine, cursor_key, "")
                # A full page with no next cursor is the old 500-row stop.
                # Keep walking by rank when the watermark actually moved.
                if (
                    frontier
                    and frontier != previous
                    and len(domains) >= _PAGE_SIZE
                    and len(fresh) < want
                    and pages_left > 0
                ):
                    active = _with_frontier(variant, frontier, direction)
                    cursor = None
                    continue
                break
            if error or filled or len(fresh) >= want:
                break
        saved = 0
        if fresh:
            try:
                saved = int(record(fresh, recipe_key) or 0)
            except Exception:  # noqa: BLE001
                logger.exception("[outbound-campaign-source] could not record %s", recipe_key)
                saved = 0
            if saved <= 0:
                error = error or "could not record leads"
                saved = 0
        if fresh and saved < len(fresh):
            for lead in fresh:
                seen.discard(lead["domain"])
            for key, (old_cursor, old_frontier) in checkpoints.items():
                pipeline.save_storeleads_cursor(engine, key, old_cursor)
                pipeline.save_storeleads_frontier(engine, key, old_frontier)
            fresh = []
            saved = 0
        kept = fresh[:saved] if saved else []
        state["kept"].extend(kept)
        state["scanned"] += scanned
        state["skipped"] += skipped
        state["unfit"] += unfit
        state["error"] = error
        state["can_take"] = bool(filled) and state["pages_used"] < _MAX_PAGES and not error

    states = [
        _blank(row, min(int(allowance), room), False)
        for row, allowance in zip(pending, shares)
    ]

    def _take_new_stores(state: dict[str, Any], take: int) -> int:
        """Spend part of amz_off's allowance on the 180-day query."""

        result = pull_new_store_180d(
            api_key=api_key,
            now=moment,
            seen=seen,
            want=take,
            fetch=fetch,
            engine=engine,
            record=record,
        )
        state["kept"].extend(result["leads"])
        state["scanned"] += result["scanned"]
        state["skipped"] += result["skipped_seen"]
        state["unfit"] += result["skipped_unfit"]
        state["new_store_recorded"] = len(result["leads"])
        state["new_store_scanned"] = result["scanned"]
        state["new_store_skipped"] = result["skipped_seen"]
        state["new_store_error"] = result["error"]
        return len(result["leads"])

    for state in states:
        if room <= 0 or state["allowance"] <= 0:
            state["can_take"] = False
            continue
        if str(state["row"].get("recipe_key") or "") == "amz_off" and not state["experiment"]:
            take = min(campaigns.NEW_STORE_180D_MAX_PER_RUN, int(state["allowance"]), room)
            room -= _take_new_stores(state, take)
        if room <= 0:
            state["can_take"] = False
            continue
        remaining = int(state["allowance"]) - len(state["kept"])
        if remaining <= 0:
            # The 180-day query filled this share. The broad amz_off query
            # has not run, so a later unused-room grant can still use it.
            state["can_take"] = True
            continue
        before = len(state["kept"])
        _pull_more(state, min(remaining, room))
        room -= len(state["kept"]) - before

    # Baseline stays at its daily cap. Leftover room still goes to the
    # signal campaigns that can fill it.
    for state in states:
        if str(state["row"].get("recipe_key") or "") == "icp_baseline":
            state["can_take"] = False

    for _cycle in range(4):
        if room <= 0:
            break
        extras = grant_unused_room(
            [bool(state["can_take"]) and state["pages_used"] < _MAX_PAGES for state in states],
            room,
        )
        if sum(extras) <= 0:
            break
        gained_total = 0
        for state, extra in zip(states, extras):
            if not state["can_take"]:
                state["allowance"] = len(state["kept"])
                continue
            take = min(int(extra), room)
            if take <= 0:
                continue
            state["allowance"] = len(state["kept"]) + take
            before = len(state["kept"])
            _pull_more(state, take)
            gained = len(state["kept"]) - before
            gained_total += gained
            room -= gained
        if gained_total <= 0:
            break

    if room > 0:
        for row in _experiment_rows(pending):
            if room <= 0:
                break
            state = _blank(row, min(int(row.get("daily_cap") or 0), room), True)
            before = len(state["kept"])
            _pull_more(state, min(state["allowance"], room))
            room -= len(state["kept"]) - before
            states.append(state)

    for state in states:
        kept = state["kept"]
        row = state["row"]
        out["recorded"] += len(kept)
        out["leads"].extend(kept)
        out["scanned"] += state["scanned"]
        out["skipped_seen"] += state["skipped"]
        out["skipped_unfit"] += state["unfit"]
        if kept and row["recipe_key"] not in out["recipes"]:
            out["recipes"].append(row["recipe_key"])
        if any(str(lead.get("recipe") or "") == campaigns.NEW_STORE_180D_KEY for lead in kept):
            if campaigns.NEW_STORE_180D_KEY not in out["recipes"]:
                out["recipes"].append(campaigns.NEW_STORE_180D_KEY)
        if state["experiment"] and not kept and not state["scanned"]:
            continue
        entry = {
            "recipe_key": row["recipe_key"],
            "campaign_id": row.get("campaign_id") or "",
            "recorded": len(kept),
            "scanned": state["scanned"],
            "skipped_seen": state["skipped"],
            "skipped_unfit": state["unfit"],
            "filters": state["filters"],
            "error": state["error"],
        }
        if str(row.get("recipe_key") or "") == "amz_off" and not state["experiment"]:
            entry["new_store_180d"] = int(state.get("new_store_recorded") or 0)
            entry["new_store_scanned"] = int(state.get("new_store_scanned") or 0)
            entry["new_store_skipped_seen"] = int(state.get("new_store_skipped") or 0)
            entry["new_store_error"] = str(state.get("new_store_error") or "")
        out["campaigns"].append(entry)
    return out


def source_sales_org(
    engine: Any,
    *,
    api_key: str,
    now: Optional[datetime] = None,
    contacted: Optional[set[str]] = None,
    company_room: Optional[int] = None,
    fetch: Optional[Callable[..., Any]] = None,
    record: Optional[Callable[..., int]] = None,
) -> dict[str, Any]:
    """Pull US brands for the sales-org segment. Off unless the flag and campaign id are set.

    No category filter. Company fit still requires a US store, revenue on
    file, and the retailer and exclusion screens. This does not create an
    Instantly campaign and does not add a lead.
    """

    import outbound_instantly_push as push

    out: dict[str, Any] = {
        "recorded": 0, "leads": [], "recipes": [], "scanned": 0,
        "skipped_seen": 0, "skipped_unfit": 0, "stopped_reason": "",
    }
    if not push.sales_org_enabled():
        out["stopped_reason"] = "OUTBOUND_SALES_ORG_ENABLED is not true"
        return out
    if not push.sales_org_campaign_id():
        out["stopped_reason"] = "OUTBOUND_SALES_ORG_CAMPAIGN_ID is empty"
        return out
    if engine is None:
        out["stopped_reason"] = "no database"
        return out
    if not (api_key or "").strip():
        out["stopped_reason"] = "STORELEADS_API_KEY is not set"
        return out
    room = 25 if company_room is None else min(25, int(company_room))
    if room <= 0:
        out["stopped_reason"] = "daily company cap reached"
        return out
    if fetch is None:
        from outbound_pipeline import fetch_storeleads_result
        fetch = fetch_storeleads_result
    if record is None:
        from sales_support_agent.services.outbound_memory import record_leads

        def record(leads: list[dict[str, Any]], recipe_key: str) -> int:
            return record_leads(engine, leads, source=f"campaign:{recipe_key}")
    seen = _seen_companies(contacted)
    fresh: list[dict[str, Any]] = []
    filters = {
        "f:p": "shopify", "f:ds": "Active", "f:it": "email",
        "f:cc": "US", "f:cc:op": "or",
    }
    cursor_key = pipeline.storeleads_cursor_key("sales_org", filters)
    cursor = pipeline.load_storeleads_cursor(engine, cursor_key)
    stale_reset = False
    for _page in range(3):
        if len(fresh) >= room:
            break
        requested = cursor
        try:
            page = fetch(api_key, extra_params=filters, cursor=cursor, page_size=100)
        except Exception:  # noqa: BLE001
            if requested and not stale_reset:
                stale_reset = True
                cursor = None
                pipeline.save_storeleads_cursor(engine, cursor_key, "")
                continue
            logger.exception("[outbound-campaign-source] sales-org StoreLeads failed")
            out["stopped_reason"] = "StoreLeads failed"
            break
        domains, cursor, error = _domains_from(page)
        if (error or not domains) and requested and not stale_reset:
            stale_reset = True
            cursor = None
            pipeline.save_storeleads_cursor(engine, cursor_key, "")
            continue
        if error:
            out["stopped_reason"] = error
            break
        stopped_early = False
        for store in domains:
            out["scanned"] += 1
            lead = _lead_from(store, "sales_org")
            if lead is None:
                continue
            if lead["domain"] in seen:
                out["skipped_seen"] += 1
                continue
            if not pipeline.passes_company_fit(store, require_niche=False):
                out["skipped_unfit"] += 1
                continue
            seen.add(lead["domain"])
            fresh.append(lead)
            if len(fresh) >= room:
                stopped_early = True
                break
        pipeline.save_storeleads_cursor(
            engine, cursor_key, (requested if stopped_early else cursor) or "",
        )
        if stopped_early or not cursor:
            break
    if fresh:
        try:
            saved = int(record(fresh, "sales_org") or 0)
        except Exception:  # noqa: BLE001
            logger.exception("[outbound-campaign-source] could not record sales_org")
            saved = 0
        kept = fresh[:saved] if saved else []
        out["recorded"] = len(kept)
        out["leads"] = kept
        if kept:
            out["recipes"] = ["sales_org"]
    return out
