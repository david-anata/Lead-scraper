"""Daily contact finding: the Clay replacement, run by the scheduler.

Approved by David on 2026-10-22: run into the live Instantly campaign, up to
120 companies and 250 Prospeo credits a day.

Abby's every-5-minute cron is the only enrich scheduler. It claims one
run per America/Denver hour, so a weekday hour cannot run twice. The
old :15 and 20:30 enrich crons are not on the schedule. Each call tries
brands from active ``outbound_campaigns`` recipes first, oldest unenriched
first and within that campaign's remaining ``daily_cap``, interleaved so
one recipe cannot spend the run. Baseline and every other recipe follow,
newest first. It finds up to two verified decision-makers per brand
(Prospeo), writes an opening line, and adds them to Instantly.
``icp_baseline`` is enriched first, ahead of ``amz_off``, while its row
is active. ``OUTBOUND_ROUTE_ALL_TO_AGENT_SDR`` defaults on: every contact
except ``redo_partner``, ``sales_org``, revenue-band experiments, and
``abby_reengage`` is added to AGENT SDR // MARCH '26. ``false``, ``0``,
or ``off`` restores the campaign table and ``RECIPE_CAMPAIGN_MAP``. The
enrich order does not move a contact already in Instantly. Adding a lead
uses ``skip_if_in_workspace``, so a contact already in another campaign
stays there. With the switch off, filler recipes other than
``icp_baseline`` are queued unless stored signals prove a v2 recipe.
``OUTBOUND_INSTANTLY_CAMPAIGN_ID`` is not a destination, even when it
still names Trial Offer Oct. This job does not change Instantly campaign
settings and does not unpause AGENT SDR.
``redo_partner`` contacts are stored and not pushed. The run summary,
including bounce counts, is written to the log. It is not posted to Slack.

Limits, all overridable with env vars. Defaults are the approved caps, so a
deploy changes nothing until the env vars are set:
  OUTBOUND_AUTO_ENRICH            must be "true" for the job to run (off by default)
  OUTBOUND_ENRICH_DAILY_COMPANIES companies per day across all calls (120)
  OUTBOUND_ENRICH_DAILY_CREDITS   Prospeo credits per day (250)
  APOLLO_DAILY_CREDITS            Apollo fallback credits per Denver day (50)
  OUTBOUND_ENRICH_PER_RUN         companies per call (40), keeps a call short
  OUTBOUND_ENRICH_MAX_CONTACTS    verified people per brand (2)
Leads only reach Instantly when OUTBOUND_PUSH_ENABLED is "true"; otherwise the
contacts are found and stored and the summary says nothing was added.

Recommended once David wants about 540 contacts on a weekday, across the four
cron runs (14:15, 15:15, 16:15, 17:15 UTC). Do not treat these as defaults.
Each hour is its own path, one cron per path, the same shape as Abby.
A single schedule of ``15 14,15,16,17 * * 1-5`` on ``/run`` was listed and
then never invoked, including on a deploy where the morning comma-hour cron
and the weekday ``1-5`` crons did run. ``/run`` stays as one temporary
20:30 UTC recovery (``30 20 * * 1-5``).

The at-* and /run routes stay registered for a manual call. They go through
the same hourly claim as Abby, so they cannot start a second run in an hour
Abby already took. The first Abby tick runs enrich when no attempt has
succeeded today or in the last 6 hours. After that, enrich runs at most once
per America/Denver hour on weekdays. ``OUTBOUND_AUTO_ENRICH`` is still required.

  OUTBOUND_ENRICH_DAILY_COMPANIES=825
  OUTBOUND_ENRICH_PER_RUN=75
  OUTBOUND_ENRICH_MAX_CONTACTS=2
  OUTBOUND_ENRICH_DAILY_CREDITS=396

The credit cap follows 144 Prospeo credits per 300 companies. 825 companies
at that ratio is 396 credits. Sourcing uses the same two ceilings and will
not go above them. ``OUTBOUND_ENRICH_PER_RUN`` stays 75: the weekday hourly
runs between 07:00 and 18:00 America/Denver can cover 825 companies without
a larger slice. Comparison revenue bands stay off unless
``OUTBOUND_REVENUE_BAND_EXPERIMENTS=true``. That flag does not create an
Instantly campaign.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, time as dtime, timedelta, timezone
from typing import Any, Callable, Optional
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Request

from sales_support_agent.api.outbound_jobs import _require_scheduler_auth

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/jobs/outbound-enrich", tags=["outbound-jobs"])

_TZ = "America/Denver"
_TIME_BUDGET_SECONDS = 540  # well inside Vercel's 800s function limit
_VIA_ABBY_JOB_KEY = "outbound_enrich_via_abby"
# Separate from the enrich window so a finished enrich hour can still push,
# and so two overlapping push-only ticks cannot both select the same rows.
_PUSH_ONLY_JOB_KEY = "outbound_enrich_push_only"
_ZERO_PROGRESS_MIN_COMPANIES = 25
_ZERO_PROGRESS_ALERT_KEY = "outbound_enrich_zero_progress"

DEFAULT_DAILY_COMPANIES = 120
DEFAULT_DAILY_CREDITS = 250
DEFAULT_PER_RUN = 40
DEFAULT_MAX_CONTACTS = 2


def _int_env(name: str, default: int) -> int:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        return max(0, int(raw))
    except ValueError:
        return default


def _enabled() -> bool:
    # Off until David finishes his review and sets OUTBOUND_AUTO_ENRICH=true on Vercel.
    return (os.getenv("OUTBOUND_AUTO_ENRICH") or "").strip().lower() == "true"


def _in_enrich_hours(local: datetime) -> bool:
    """True from the start hour inclusive until the end hour exclusive.

    Defaults are 7 and 18 America/Denver, so 06:00 and 18:00 are outside.
    """

    start = _int_env("OUTBOUND_ENRICH_START_HOUR", 7)
    end = _int_env("OUTBOUND_ENRICH_END_HOUR", 18)
    return start <= local.hour < end


def _start_of_day_utc(now: datetime) -> datetime:
    local_midnight = datetime.combine(now.date(), dtime.min, tzinfo=now.tzinfo)
    return local_midnight.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)


def summary_text(result: dict[str, Any]) -> str:
    rep = result.get("report") or {}
    lines = [
        "Outbound contacts (replaces Clay)",
        f"Companies checked: {rep.get('companies_tried', 0)} | with a decision-maker: "
        f"{rep.get('companies_with_contacts', 0)} | contacts: {rep.get('contacts_found', 0)}",
        f"Prospeo credits: {rep.get('credits_used', 0)} (today so far: {result.get('credits_today', 0)})",
        f"Apollo credits: {rep.get('apollo_credits_used', 0)} "
        f"(today so far: {result.get('apollo_credits_today', 0)})",
        f"Contacts by provider: prospeo {rep.get('contacts_prospeo', 0)}, "
        f"apollo {rep.get('contacts_apollo', 0)}",
        f"Added to Instantly: {result.get('pushed', 0)}"
        + ("" if result.get("push_enabled") else " (sending switch is off, nothing added)"),
    ]
    if rep.get("skipped_in_instantly"):
        lines.append(f"Skipped, company already in Instantly: {rep['skipped_in_instantly']}")
    if rep.get("skipped_check_failed"):
        lines.append(f"Skipped, Instantly check failed (retried next run): {rep['skipped_check_failed']}")
    if rep.get("suppressed"):
        lines.append(f"Skipped, on our suppression list: {rep['suppressed']}")
    if rep.get("stopped_reason"):
        lines.append(f"Stopped: {rep['stopped_reason']}")
    skips = rep.get("skip_reasons") or {}
    skip_parts = [f"{key} {value}" for key, value in sorted(skips.items()) if value]
    if skip_parts:
        lines.append("Skip reasons: " + ", ".join(skip_parts))
    queued = int((result.get("report") or {}).get("queued") or 0)
    if queued:
        lines.append(
            f"Queued, no matching v2 campaign: {queued}. Trial Offer is not used.")
    if result.get("push_problem"):
        lines.append(f"Instantly problem: {result.get('push_note', '')}")
    bounce = result.get("bounce_today") or {}
    if bounce.get("sent"):
        rate = bounce.get("bounce_rate")
        rate_text = f"{rate}%" if rate is not None else "no rate"
        lines.append(
            f"Bounces today: {bounce.get('bounces', 0)} of {bounce.get('sent', 0)} sent ({rate_text})")
    elif bounce.get("bounces"):
        lines.append(f"Bounces today: {bounce.get('bounces', 0)} (no sends recorded yet, so no rate)")
    return "\n".join(lines)


def _refresh_delivery_state(engine) -> dict[str, Any]:
    """Sync the blocklist and backfill bounces. A failure here does not stop finding."""
    try:
        import outbound_bounces as _bounces
        import outbound_suppression as _suppression
        return {
            "blocklist": _suppression.sync_blocklist(engine),
            "polled": _bounces.poll_lead_outcomes(engine),
            "bounces": _bounces.bounce_report(engine, days=2),
        }
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich-job] deliverability refresh failed")
        return {}


def _default_post_slack(text: str) -> None:
    """Post through the shared Slack client the other jobs already use."""

    from sales_support_agent.config import load_settings
    from sales_support_agent.integrations.slack import SlackClient

    SlackClient(load_settings()).post_message(text=text)


def _notify_slack(post_slack: Optional[Callable[[str], Any]], text: str) -> None:
    try:
        (post_slack or _default_post_slack)(text)
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich-job] Slack alert failed")


def _alert_zero_progress(
    engine: Any,
    report: dict[str, Any],
    now: datetime,
    post_slack: Optional[Callable[[str], Any]],
) -> bool:
    """Error-log a stalled enrich run and post one #sales alert per Denver day.

    A run that tried at least 25 companies and wrote no ``outbound_enriched``
    row is not a success. The log line is every such run. Slack is once per
    Denver date so an hourly stall does not page all day.
    """

    try:
        tried = int(report.get("companies_tried") or 0)
        recorded = int(report.get("rows_recorded") or 0)
    except (TypeError, ValueError):
        return False
    if tried < _ZERO_PROGRESS_MIN_COMPANIES or recorded > 0:
        return False
    reason = str(report.get("stopped_reason") or "").strip() or "no stop reason recorded"
    skips = report.get("skip_reasons") or {}
    message = (
        "Outbound enrich made no progress: "
        f"tried {tried} companies and recorded 0 rows. {reason}. "
        f"Skip reasons: {skips}."
    )
    logger.error("[outbound-enrich-job] %s", message)
    day = _as_denver(now).date().isoformat()
    try:
        from sales_support_agent.services.job_lease import claim_scheduled_job, finish_scheduled_job

        lease = claim_scheduled_job(
            engine,
            job_key=_ZERO_PROGRESS_ALERT_KEY,
            run_key=day,
            lease_minutes=24 * 60,
        )
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich-job] could not claim the daily zero-progress alert")
        return False
    if lease is None:
        return False
    _notify_slack(post_slack, message)
    try:
        finish_scheduled_job(
            engine,
            lease,
            status="succeeded",
            details={"alerted": True, "companies_tried": tried, "rows_recorded": recorded},
        )
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich-job] could not record the zero-progress alert")
    return True


def _enrich_run_log_count(engine: Any, since_utc: datetime) -> int:
    """Rows in the existing scheduled-job log for an enrich run since ``since_utc``.

    The table is optional. A missing table means there is no run log to count.
    """

    try:
        from sqlalchemy import text

        with engine.connect() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT COUNT(*) FROM scheduled_job_runs
                    WHERE job_key IN ('outbound_enrich', 'outbound-enrich', :abby_key)
                      AND started_at >= :t
                    """
                ),
                {"t": since_utc.isoformat(), "abby_key": _VIA_ABBY_JOB_KEY},
            ).fetchone()
    except Exception:  # noqa: BLE001
        return 0
    return int(row[0] or 0) if row else 0


def run_enrich_job(
    *,
    now: Optional[datetime] = None,
    engine: Any = None,
    leads: Optional[list[dict[str, Any]]] = None,
    find: Optional[Callable[..., Any]] = None,
    apollo_find: Optional[Callable[..., Any]] = None,
    write: Optional[Callable[..., Any]] = None,
    push: Optional[Callable[..., Any]] = None,
    post_slack: Optional[Callable[[str], Any]] = None,
    in_instantly: Optional[Callable[[str], Optional[bool]]] = None,
) -> dict[str, Any]:
    """One scheduled call. Never raises.

    ``post_slack`` is accepted so existing callers keep working. The routine
    summary is written to the log and is not passed to that callback. A
    zero-progress run is the exception: one #sales alert per Denver day.
    """
    import outbound_contacts as _oc
    import outbound_enrich as _oe
    import outbound_instantly_push as _ip

    now = now or datetime.now(ZoneInfo(_TZ))
    out: dict[str, Any] = {"ran": False, "reason": "", "pushed": 0}
    if not _enabled():
        out["reason"] = "OUTBOUND_AUTO_ENRICH is false"
        return out
    if now.weekday() >= 5:
        out["reason"] = "weekend"
        return out
    if not _in_enrich_hours(_as_denver(now)):
        out["reason"] = "outside enrich hours"
        return out
    key = _oc.load_contact_config()
    if not key:
        out["reason"] = "PROSPEO_API_KEY is not set"
        return out
    try:
        if engine is None:
            from sales_support_agent.models.database import get_engine
            engine = get_engine()
        today = _oe.enriched_since(engine, _start_of_day_utc(now))
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich-job] could not read today's totals")
        out["reason"] = "could not read today's totals"
        return out

    company_room = _int_env("OUTBOUND_ENRICH_DAILY_COMPANIES", DEFAULT_DAILY_COMPANIES) - today["companies"]
    credit_room = _int_env("OUTBOUND_ENRICH_DAILY_CREDITS", DEFAULT_DAILY_CREDITS) - today["credits"]
    import outbound_apollo as _apollo
    apollo_spent = int(today.get("apollo_credits") or 0)
    apollo_room = max(0, _apollo.daily_credit_cap() - apollo_spent)
    out["credits_today"] = today["credits"]
    out["apollo_credits_today"] = apollo_spent
    delivery = _refresh_delivery_state(engine)
    bounce_today = None
    try:
        import outbound_bounces as _bounces
        bounce_today = _bounces.today_slice(delivery.get("bounces") or {}, now)
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich-job] could not summarize bounces")
    push_on = _ip.push_enabled()
    # The env value is reported only as ignored. It is not passed into the push.
    ignored_default = _ip.configured_campaign_id()
    out["campaign_missing"] = False
    out["campaign_id"] = ""
    out["default_campaign_ignored"] = bool(ignored_default)
    if _ip.is_legacy_trial_campaign(ignored_default):
        logger.info(
            "[outbound-enrich-job] OUTBOUND_INSTANTLY_CAMPAIGN_ID names Trial Offer Oct and is ignored."
        )
    if company_room <= 0 or credit_room <= 0:
        # The cap stops new Prospeo searches only. Held and already-verified
        # contacts do not cost credits, so this hour still releases and pushes.
        # The push lease is claimed before those rows are selected.
        out["reason"] = "daily cap reached"
        out["push_only"] = True
        window = enrich_via_abby_window(_as_denver(now), recent_success=False)
        window = window or _as_denver(now).strftime("push-%Y-%m-%dT%H")
        summary = _locked_push_verified(
            engine, window, dry_run=not push_on, push=push,
        )
        if summary is None:
            out["reason"] = "push only lease held"
            logger.info(
                "[outbound-enrich-job] daily cap reached; push-only skipped, lease held"
            )
            return out
        out["pushed"] = int(summary.get("pushed") or 0)
        out["released"] = int(summary.get("released") or 0)
        out["push_note"] = str(summary.get("note") or "")
        logger.info(
            "[outbound-enrich-job] daily cap reached; push-only released=%s pushed=%s",
            out["released"], out["pushed"],
        )
        return out

    try:
        if leads is None:
            from sales_support_agent.services import outbound_memory
            leads = outbound_memory.load_leads(engine, limit=1000)
        # Active campaign recipes first, inside each row's daily_cap.
        # The newest page alone is baseline and social_surge after the
        # morning pull, which was leaving signal brands unenriched.
        leads = _oe.order_leads_for_enrich(
            engine, leads or [], since_utc=_start_of_day_utc(now),
        )

        report = _oe.run_enrichment(
            engine, leads, api_key=key,
            max_companies=min(company_room, _int_env("OUTBOUND_ENRICH_PER_RUN", DEFAULT_PER_RUN)),
            max_contacts=_int_env("OUTBOUND_ENRICH_MAX_CONTACTS", DEFAULT_MAX_CONTACTS),
            credit_budget=credit_room,
            apollo_credit_budget=apollo_room,
            # campaign_id is not a fallback destination. Mapped recipes and
            # signal-matched fillers are the only pushes.
            campaign_id="", dry_run=not push_on,
            find=find, apollo_find=apollo_find, write=write, push=push,
            deadline=time.monotonic() + _TIME_BUDGET_SECONDS,
            # Never touch a company Clay (or anything else) already put in Instantly.
            already_in_instantly=in_instantly or _ip.domain_in_instantly,
        )
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich-job] run failed")
        out["reason"] = "run failed"
        return out

    out.update(
        ran=True, report=report.as_dict(), pushed=report.pushed,
        push_enabled=push_on,
        push_note=report.push_note,
        push_problem=bool(
            push_on
            and report.contacts_found and not report.pushed
            and report.suppressed + report.queued < report.contacts_found
        ),
        credits_today=today["credits"] + report.credits_used,
        apollo_credits_today=apollo_spent + report.apollo_credits_used,
        campaign_id="",
        campaign_missing=False,
        default_campaign_ignored=bool(ignored_default),
        bounce_today=bounce_today,
    )

    if report.companies_tried or report.pushed:
        # Counts, bounces, and Instantly skips stay in the log. #sales is for
        # a person who has to act, not for this hourly status line.
        logger.info("[outbound-enrich-job] summary\n%s", summary_text(out))
    out["zero_progress_alerted"] = _alert_zero_progress(
        engine, out.get("report") or {}, now, post_slack,
    )
    logger.info("[outbound-enrich-job] %s", {k: v for k, v in out.items() if k != "report"})
    return out


def run_missed_enrich_check(
    *,
    now: Optional[datetime] = None,
    engine: Any = None,
    post_slack: Optional[Callable[[str], Any]] = None,
) -> dict[str, Any]:
    """Alert when today's Denver date has no enrich activity by mid-morning.

    Activity is a row in ``outbound_enriched`` or an outbound-enrich row in
    ``scheduled_job_runs``. Neither table is created here.
    """

    now = now or datetime.now(ZoneInfo(_TZ))
    if now.weekday() >= 5:
        return {"alerted": False, "reason": "weekend"}
    since = _start_of_day_utc(now)
    try:
        if engine is None:
            from sales_support_agent.models.database import get_engine
            engine = get_engine()
        import outbound_enrich as _oe
        today = _oe.enriched_since(engine, since)
        run_logs = _enrich_run_log_count(engine, since)
    except Exception:  # noqa: BLE001
        logger.exception("[outbound-enrich-job] could not check whether enrich ran today")
        message = (
            "Outbound enrich watchdog could not read today's activity. "
            "Abby runs enrich once per Denver hour."
        )
        logger.error("[outbound-enrich-job] %s", message)
        _notify_slack(post_slack, message)
        return {"alerted": True, "reason": "could not read enrich activity"}
    if int(today["companies"]) > 0 or run_logs > 0:
        return {
            "alerted": False,
            "reason": "enrich activity recorded",
            "companies": today["companies"],
            "run_logs": run_logs,
        }
    message = (
        "Outbound enrich has not recorded a run today (America/Denver). "
        "outbound_enriched has no new rows since midnight, and scheduled_job_runs "
        "has no outbound_enrich or outbound_enrich_via_abby row. Abby runs enrich once per Denver hour "
        "from /api/jobs/abby/run."
    )
    logger.error("[outbound-enrich-job] %s", message)
    _notify_slack(post_slack, message)
    return {
        "alerted": True,
        "reason": "no enrich activity today",
        "companies": 0,
        "run_logs": 0,
    }


def run_scheduled_enrich(request: Request) -> dict:
    """Manual enrich trigger. Shares Abby's one-run-per-hour claim.

    These paths are not on the Vercel cron schedule. Abby is the scheduler.
    A call during an hour Abby already claimed does not start a second run.
    """

    _require_scheduler_auth(request)
    return {"status": "ok", "details": maybe_run_enrich_from_abby()}


# One route per method. A single route with methods ["GET", "POST"] reuses the
# GET operation id for POST, and FastAPI warns "Duplicate Operation ID
# run_scheduled_enrich..._get". /run is the temporary 20:30 UTC recovery.
# The at-* paths are the weekday hours, one Vercel cron per path.
_ENRICH_RUN_SUFFIXES = ("/run", "/at-1415", "/at-1515", "/at-1615", "/at-1715")


def _register_enrich_run_routes() -> None:
    for suffix in _ENRICH_RUN_SUFFIXES:
        slug = suffix.strip("/").replace("-", "_")
        for method in ("GET", "POST"):
            router.add_api_route(
                suffix,
                run_scheduled_enrich,
                methods=[method],
                name=f"outbound_enrich_{slug}_{method.lower()}",
                operation_id=f"outbound_enrich_{slug}_{method.lower()}",
            )


_register_enrich_run_routes()


@router.get("/missed-run", operation_id="outbound_enrich_missed_run_get")
def run_scheduled_missed_enrich_check(request: Request) -> dict:
    """Weekday 15:30 UTC check that enrich has already recorded work today."""

    _require_scheduler_auth(request)
    return {"status": "ok", "details": run_missed_enrich_check()}


@router.post("/missed-run", operation_id="outbound_enrich_missed_run_post")
def run_scheduled_missed_enrich_check_post(request: Request) -> dict:
    return run_scheduled_missed_enrich_check(request)


def run_clay_status_cleanup(*, apply: bool) -> dict[str, Any]:
    """List or delete this bot's old outbound status posts. Dry-run unless apply."""

    from sales_support_agent.config import load_settings
    from sales_support_agent.services.sales_slack_cleanup import cleanup_outbound_status_posts

    settings = load_settings()
    return cleanup_outbound_status_posts(
        token=str(getattr(settings, "slack_bot_token", "") or ""),
        apply=apply,
    )


@router.get("/clay-status-posts", operation_id="outbound_enrich_clay_status_posts_get")
def list_clay_status_posts(request: Request) -> dict[str, Any]:
    """Auth-protected dry run. Lists matches and deletes nothing."""

    _require_scheduler_auth(request)
    return run_clay_status_cleanup(apply=False)


@router.post("/clay-status-posts", operation_id="outbound_enrich_clay_status_posts_post")
def delete_clay_status_posts(request: Request, apply: bool = False) -> dict[str, Any]:
    """Delete matches only when ``apply=true``. The default is a dry run."""

    _require_scheduler_auth(request)
    return run_clay_status_cleanup(apply=apply)


# Abby calls this. The lease table already exists (scheduled_job_runs). Nothing
# here creates a table or reads a new env var. 6 hours reaches across midnight
# so a late weekday run still counts as recent early the next morning.
_VIA_ABBY_RECENT_HOURS = 6
_VIA_ABBY_LEASE_MINUTES = 60


def _as_denver(now: datetime) -> datetime:
    """Normalize ``now`` onto the enrich job's America/Denver clock."""

    if now.tzinfo is None:
        return now.replace(tzinfo=ZoneInfo(_TZ))
    return now.astimezone(ZoneInfo(_TZ))


def enrich_via_abby_window(now: datetime, *, recent_success: bool) -> Optional[str]:
    """Lease key for this Abby tick, or None when enrich must not start.

    Weekdays use one key per Denver hour inside the enrich hours (default 7
    inclusive through 18 exclusive), at any minute, so the first tick in that
    hour runs. On Saturday and Sunday, one catch-up key per Denver date runs
    only when nothing has succeeded today or in the last 6 hours.
    """

    local = _as_denver(now)
    if local.weekday() < 5:
        if not _in_enrich_hours(local):
            return None
        return local.strftime("abby-%Y-%m-%dT%H")
    if not recent_success:
        return local.strftime("abby-catchup-%Y-%m-%d")
    return None


def _recent_enrich_cutoff(now: datetime) -> datetime:
    """UTC instant: earlier of Denver midnight and N hours ago."""

    local = _as_denver(now)
    midnight = datetime.combine(local.date(), dtime.min, tzinfo=local.tzinfo)
    hours_ago = local - timedelta(hours=_VIA_ABBY_RECENT_HOURS)
    earlier = midnight if midnight <= hours_ago else hours_ago
    return earlier.astimezone(timezone.utc)


def _has_recent_enrich_success(engine: Any, now: datetime) -> bool:
    """True when this fallback already succeeded today or in the last 6 hours."""

    cutoff = _recent_enrich_cutoff(now).isoformat()
    try:
        from sqlalchemy import text

        with engine.connect() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT COUNT(*) FROM scheduled_job_runs
                    WHERE job_key = :job_key
                      AND status = 'succeeded'
                      AND started_at >= :cutoff
                    """
                ),
                {"job_key": _VIA_ABBY_JOB_KEY, "cutoff": cutoff},
            ).fetchone()
    except Exception:  # noqa: BLE001
        logger.exception("[enrich-via-abby] could not read last enrich run")
        return False
    return bool(row and int(row[0] or 0) > 0)


def _enrich_run_in_flight(engine: Any, now: datetime) -> bool:
    """True when a claimed run has not finished and its lease is still live."""

    current = _as_denver(now).astimezone(timezone.utc).isoformat()
    try:
        from sqlalchemy import text

        with engine.connect() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT COUNT(*) FROM scheduled_job_runs
                    WHERE job_key = :job_key
                      AND status = 'running'
                      AND lease_expires_at >= :now
                    """
                ),
                {"job_key": _VIA_ABBY_JOB_KEY, "now": current},
            ).fetchone()
    except Exception:  # noqa: BLE001
        logger.exception("[enrich-via-abby] could not read in-flight enrich run")
        return False
    return bool(row and int(row[0] or 0) > 0)


def _enrich_via_abby_result(result: dict[str, Any], window: str) -> dict[str, Any]:
    """One result line: counts, or the skip reason. Never raises."""

    report = result.get("report") if isinstance(result.get("report"), dict) else {}
    try:
        leads_attempted = int(report.get("companies_tried") or 0)
    except (TypeError, ValueError):
        leads_attempted = 0
    try:
        enriched = int(report.get("contacts_found") or 0)
    except (TypeError, ValueError):
        enriched = 0
    try:
        pushed = int(result.get("pushed") or 0)
    except (TypeError, ValueError):
        pushed = 0
    try:
        released = int(result.get("released") or 0)
    except (TypeError, ValueError):
        released = 0
    payload = {
        "ran": bool(result.get("ran")),
        "reason": str(result.get("reason") or ""),
        "window": window,
        "leads_attempted": leads_attempted,
        "enriched": enriched,
        "pushed": pushed,
        "released": released,
        "contacts_prospeo": int(report.get("contacts_prospeo") or 0),
        "contacts_apollo": int(report.get("contacts_apollo") or 0),
        "apollo_credits_used": int(report.get("apollo_credits_used") or 0),
        "skip_reasons": report.get("skip_reasons") or {},
    }
    logger.info(
        "[enrich-via-abby] result window=%s ran=%s leads_attempted=%s enriched=%s pushed=%s reason=%s released=%s",
        payload["window"],
        payload["ran"],
        payload["leads_attempted"],
        payload["enriched"],
        payload["pushed"],
        payload["reason"],
        payload["released"],
    )
    return payload


def maybe_run_enrich_from_abby(
    *,
    now: Optional[datetime] = None,
    engine: Any = None,
    run_job: Optional[Callable[..., Any]] = None,
) -> dict[str, Any]:
    """Run ``run_enrich_job`` from Abby's cron. Never raises.

    The ``OUTBOUND_AUTO_ENRICH`` gate is ``_enabled``, the same check
    ``run_enrich_job`` uses. A failed enrich is recorded for this window so
    the next Abby tick does not start a second attempt in the same hour.
    """

    try:
        return _maybe_run_enrich_from_abby(now=now, engine=engine, run_job=run_job)
    except Exception:  # noqa: BLE001
        logger.exception("[enrich-via-abby] hook failed")
        return _enrich_via_abby_result(
            {"ran": False, "reason": "hook failed", "pushed": 0},
            "error",
        )


def _abby_run_details(result: dict[str, Any]) -> dict[str, Any]:
    """Fields stored on the Abby enrich lease so a stall is visible later."""

    report = result.get("report") if isinstance(result.get("report"), dict) else {}
    skips = report.get("skip_reasons") if isinstance(report.get("skip_reasons"), dict) else {}
    try:
        tried = int(report.get("companies_tried") or 0)
    except (TypeError, ValueError):
        tried = 0
    try:
        recorded = int(report.get("rows_recorded") or 0)
    except (TypeError, ValueError):
        recorded = 0
    try:
        contacts = int(report.get("contacts_found") or 0)
    except (TypeError, ValueError):
        contacts = 0
    return {
        "ran": bool(result.get("ran")),
        "reason": str(result.get("reason") or ""),
        "pushed": result.get("pushed") or 0,
        "released": int(result.get("released") or 0),
        "push_only": bool(result.get("push_only")),
        "source": "abby",
        "companies_tried": tried,
        "rows_recorded": recorded,
        "contacts_found": contacts,
        "stopped_reason": str(report.get("stopped_reason") or ""),
        "skip_reasons": skips,
    }


def _maybe_run_enrich_from_abby(
    *,
    now: Optional[datetime],
    engine: Any,
    run_job: Optional[Callable[..., Any]],
) -> dict[str, Any]:
    moment = now or datetime.now(ZoneInfo(_TZ))
    if not _enabled():
        # Do not claim the hour. Turning the gate on still runs on the next tick.
        return _enrich_via_abby_result(
            {"ran": False, "reason": "OUTBOUND_AUTO_ENRICH is false", "pushed": 0},
            "gated",
        )

    if engine is None:
        from sales_support_agent.models.database import get_engine

        engine = get_engine()

    local = _as_denver(moment)
    recent = _has_recent_enrich_success(engine, local) if local.weekday() >= 5 else False
    window = enrich_via_abby_window(local, recent_success=recent)
    if window is None:
        return _enrich_via_abby_result(
            {"ran": False, "reason": "not due", "pushed": 0},
            "none",
        )
    if _enrich_run_in_flight(engine, local):
        return _enrich_via_abby_result(
            {"ran": False, "reason": "enrich already in progress", "pushed": 0},
            window,
        )

    from sales_support_agent.services.job_lease import claim_scheduled_job, finish_scheduled_job

    try:
        lease = claim_scheduled_job(
            engine,
            job_key=_VIA_ABBY_JOB_KEY,
            run_key=window,
            lease_minutes=_VIA_ABBY_LEASE_MINUTES,
        )
    except Exception:  # noqa: BLE001
        logger.exception("[enrich-via-abby] could not claim enrich window=%s", window)
        # Abby fires every 5 minutes. Minutes 0-4 contain one tick, so a missing
        # lease table still runs at most once per weekday hour.
        if local.weekday() < 5 and local.minute < 5:
            return _enrich_via_abby_result(
                _invoke_enrich(run_job, local, engine, window), window,
            )
        return _enrich_via_abby_result(
            {"ran": False, "reason": "could not claim enrich window", "pushed": 0},
            window,
        )
    if lease is None:
        # Enrichment already ran this hour. A later tick may still release
        # held contacts and push verified ones. That pass does not search.
        return _push_only_for_claimed_window(engine, window)

    result = _invoke_enrich(run_job, local, engine, window)
    try:
        finish_scheduled_job(
            engine,
            lease,
            status="succeeded",
            details=_abby_run_details(result),
        )
    except Exception:  # noqa: BLE001
        logger.exception("[enrich-via-abby] could not record enrich window=%s", window)
    return _enrich_via_abby_result(result, window)


def _people_table_ready(engine: Any) -> bool:
    try:
        from sales_support_agent.services.outbound_ddl import relation_exists

        return bool(relation_exists(engine, "outbound_enriched_contacts"))
    except Exception:  # noqa: BLE001
        return False


def _record_push_only_details(engine: Any, window: str, *, pushed: int, released: int) -> None:
    """Add this tick's push-only counts onto the hour's existing run row."""

    import json

    from sqlalchemy import text

    try:
        with engine.begin() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT details_json FROM scheduled_job_runs
                    WHERE job_key = :job_key AND run_key = :run_key
                    """
                ),
                {"job_key": _VIA_ABBY_JOB_KEY, "run_key": window},
            ).fetchone()
            if row is None:
                return
            try:
                details = json.loads(row[0] or "{}")
            except (TypeError, ValueError):
                details = {}
            if not isinstance(details, dict):
                details = {}
            details["pushed"] = int(details.get("pushed") or 0) + int(pushed)
            details["released"] = int(details.get("released") or 0) + int(released)
            details["push_only"] = True
            conn.execute(
                text(
                    """
                    UPDATE scheduled_job_runs
                       SET details_json = :details
                     WHERE job_key = :job_key AND run_key = :run_key
                    """
                ),
                {
                    "details": json.dumps(details, sort_keys=True, default=str),
                    "job_key": _VIA_ABBY_JOB_KEY,
                    "run_key": window,
                },
            )
    except Exception:  # noqa: BLE001
        logger.exception("[enrich-via-abby] could not record push-only window=%s", window)


def _locked_push_verified(
    engine: Any,
    window: str,
    *,
    dry_run: bool,
    push: Optional[Callable[..., Any]] = None,
) -> Optional[dict[str, Any]]:
    """Select, push, and mark contacts while this process holds the push lease.

    Returns None when another invocation already holds that lease. A missing
    lease table does not block the pass: there is no other claimant to race.
    The lease stays held through the Instantly write and ``_mark_pushed``.
    """

    import outbound_enrich as _oe
    from sales_support_agent.services.job_lease import claim_scheduled_job, finish_scheduled_job

    try:
        lease = claim_scheduled_job(
            engine,
            job_key=_PUSH_ONLY_JOB_KEY,
            run_key=window,
            lease_minutes=_VIA_ABBY_LEASE_MINUTES,
            recover_succeeded=True,
        )
    except Exception:  # noqa: BLE001
        logger.exception("[enrich-via-abby] could not claim push-only lease window=%s", window)
        lease = None
        blocked = False
    else:
        blocked = lease is None
    if blocked:
        logger.info("[enrich-via-abby] push-only skipped; lease held window=%s", window)
        return None
    status = "succeeded"
    try:
        return _oe.push_verified_contacts(engine, dry_run=dry_run, push=push)
    except Exception:  # noqa: BLE001
        status = "failed"
        logger.exception("[enrich-via-abby] push-only pass failed window=%s", window)
        return {}
    finally:
        if lease is not None:
            try:
                finish_scheduled_job(
                    engine,
                    lease,
                    status=status,
                    details={"push_only": True, "window": window},
                )
            except Exception:  # noqa: BLE001
                logger.exception("[enrich-via-abby] could not release push-only lease window=%s", window)


def _push_only_for_claimed_window(engine: Any, window: str) -> dict[str, Any]:
    """Release and push verified contacts after this hour's enrich already ran."""

    import outbound_instantly_push as _ip

    if not _people_table_ready(engine):
        return _enrich_via_abby_result(
            {"ran": False, "reason": "already ran this window", "pushed": 0, "released": 0},
            window,
        )
    summary = _locked_push_verified(engine, window, dry_run=not _ip.push_enabled())
    if summary is None:
        return _enrich_via_abby_result(
            {"ran": False, "reason": "push only lease held", "pushed": 0, "released": 0},
            window,
        )
    pushed = int(summary.get("pushed") or 0)
    released = int(summary.get("released") or 0)
    if not pushed and not released:
        return _enrich_via_abby_result(
            {"ran": False, "reason": "already ran this window", "pushed": 0, "released": 0},
            window,
        )
    _record_push_only_details(engine, window, pushed=pushed, released=released)
    logger.info(
        "[enrich-via-abby] push-only window=%s released=%s pushed=%s",
        window, released, pushed,
    )
    return _enrich_via_abby_result(
        {
            "ran": False,
            "reason": "push only",
            "pushed": pushed,
            "released": released,
            "push_only": True,
        },
        window,
    )


def _invoke_enrich(run_job, local: datetime, engine: Any, window: str) -> dict[str, Any]:
    logger.info("[enrich-via-abby] start window=%s", window)
    try:
        result = (run_job or run_enrich_job)(now=local, engine=engine)
        if not isinstance(result, dict):
            return {"ran": False, "reason": "enrich returned nothing", "pushed": 0}
        return result
    except Exception:  # noqa: BLE001
        logger.exception("[enrich-via-abby] enrich failed")
        return {"ran": False, "reason": "enrich failed", "pushed": 0}
