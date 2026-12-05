"""Admin dashboard data and HTML rendering."""

from __future__ import annotations

import html
import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import Select, func, select
from sqlalchemy.orm import Session

from sales_support_agent.config import Settings, is_active_pipeline_status, normalize_status_key
from sales_support_agent.models.entities import (
    AutomationRun,
    CommunicationEvent,
    DeckSectionView,
    DeckVisitSession,
    LeadMirror,
    MailboxSignal,
)
from sales_support_agent.services.admin_nav import render_agent_favicon_links, render_agent_nav, render_agent_nav_styles
from sales_support_agent.services.notification_policy import STALE_URGENCY_LABELS, STALE_URGENCY_ORDER
from sales_support_agent.services.reminders import ReminderService
from sales_support_agent.services.reply_templates import format_date_label, trim_for_slack

MOUNTAIN_TZ = ZoneInfo("America/Denver")


@dataclass(frozen=True)
class DashboardActionItem:
    owner_name: str
    urgency: str
    title: str
    subtitle: str
    action_summary: str
    suggested_reply: str
    source: str
    link_url: str
    date_label: str
    sort_timestamp: float


@dataclass(frozen=True)
class DashboardOwnerQueue:
    owner_name: str
    total_items: int
    overdue_count: int
    immediate_count: int
    items: list[DashboardActionItem]


@dataclass(frozen=True)
class DashboardData:
    as_of_date: date
    total_active_leads: int
    stale_counts: dict[str, int]
    mailbox_findings: int
    owner_queues: list[DashboardOwnerQueue]
    latest_sync_at: datetime | None
    latest_run_summary: dict
    # Capability and readiness flags default to the conservative "off/unknown"
    # value so adding one never breaks an existing caller. Both real
    # construction sites pass every field explicitly.
    sync_auto_enabled: bool = False
    sync_stale_after_minutes: int = 0
    lead_builder_ready: bool = False
    lead_builder_missing: list[str] = field(default_factory=list)
    deck_generator_ready: bool = False
    deck_generator_missing: list[str] = field(default_factory=list)
    recent_deck_runs: list[dict[str, object]] = field(default_factory=list)


@dataclass(frozen=True)
class ExecutiveOwnerScorecard:
    owner_name: str
    active_leads: int
    overdue_count: int
    review_count: int
    avg_days_since_touch: float | None
    late_stage_leads: int
    late_stage_stale_leads: int
    mailbox_signals_pending: int
    value_total: float | None


@dataclass(frozen=True)
class ExecutiveRiskLead:
    owner_name: str
    task_name: str
    status: str
    source: str
    urgency: str
    value_label: str
    value_numeric: float | None
    days_since_touch: int | None
    last_touch_source: str
    context_summary: str
    next_step: str
    link_url: str


@dataclass(frozen=True)
class ExecutiveLeadRecord:
    owner_name: str
    task_name: str
    status: str
    source: str
    urgency: str
    value_label: str
    value_numeric: float | None
    days_since_touch: int | None
    last_touch_source: str
    context_summary: str
    late_stage: bool
    late_stage_stale: bool
    missing_next_action: bool
    missing_meeting_outcome: bool
    untouched_new_or_contacted: bool
    next_step: str
    link_url: str


@dataclass(frozen=True)
class ExecutiveDistributionItem:
    label: str
    count: int


@dataclass(frozen=True)
class ExecutiveOwnerMetric:
    owner_name: str
    count: int


@dataclass(frozen=True)
class ExecutiveData:
    as_of_date: date
    latest_sync_at: datetime | None
    latest_run_summary: dict
    summary_text: str
    kpis: dict[str, int]
    owner_scorecards: list[ExecutiveOwnerScorecard]
    status_distribution: list[ExecutiveDistributionItem]
    source_distribution: list[ExecutiveDistributionItem]
    aging_buckets: list[ExecutiveDistributionItem]
    late_stage_distribution: list[ExecutiveDistributionItem]
    risk_leads: list[ExecutiveRiskLead]
    inbound_replies_by_owner: list[ExecutiveOwnerMetric]
    mailbox_signals_by_owner: list[ExecutiveOwnerMetric]
    hygiene_counts: dict[str, int]
    filters: dict[str, list[str]]
    lead_records: list[ExecutiveLeadRecord]


def _format_dashboard_date(value: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    try:
        if "T" in raw:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).strftime("%m/%d/%Y")
        return date.fromisoformat(raw).strftime("%m/%d/%Y")
    except ValueError:
        return raw


def _format_dashboard_datetime(value: str) -> str:
    """Compact Mountain-time `MMM D · h:MM AM/PM` format."""
    raw = str(value or "").strip()
    if not raw:
        return ""
    try:
        if "T" in raw:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            dt = dt.astimezone(MOUNTAIN_TZ)
            # %-d / %-I are POSIX-only (strip leading zeros). On portable
            # platforms use %d / %I and lstrip the zero manually.
            day_part = dt.strftime("%b ") + str(dt.day)
            hour_12 = dt.strftime("%I").lstrip("0") or "12"
            time_part = f"{hour_12}:{dt.strftime('%M %p')}"
            return f"{day_part} · {time_part}"
        return date.fromisoformat(raw).strftime("%b %d, %Y")
    except ValueError:
        return raw


def _format_deck_channel_label(value: str) -> str:
    mapping = {
        "amazon": "Amazon",
        "shopify": "Shopify",
        "tiktok_shop": "TikTok Shop",
        "3pl": "3PL",
        "shipping_os": "Shipping OS",
    }
    key = str(value or "").strip().lower()
    return mapping.get(key, str(value or "").replace("_", " ").title())


def _build_deck_view_analytics(summary: dict[str, object]) -> dict[str, object]:
    analytics = dict(summary.get("view_analytics", {}) or {})
    if analytics:
        return analytics
    return {
        "internal": {"unique_visitors": 0, "total_visits": 0, "first_viewed_at": "", "last_viewed_at": "", "daily_counts": {"7": {}, "30": {}, "90": {}, "all": {}}},
        "external": {
            "unique_visitors": int(summary.get("view_count", 0) or 0),
            "total_visits": int(summary.get("view_count", 0) or 0),
            "first_viewed_at": str(summary.get("first_viewed_at", "") or ""),
            "last_viewed_at": str(summary.get("last_viewed_at", "") or ""),
            "daily_counts": {"7": {}, "30": {}, "90": {}, "all": {}},
        },
    }


def _merge_legacy_with_engagement(
    legacy: dict[str, object],
    engagement: dict[str, object],
) -> dict[str, object]:
    """PR54: stitch the new engagement payload into the legacy view_analytics
    shape. The modal reads one unified per-cohort dict that has both the
    old visit-count fields AND the new heartbeat-derived fields. When the
    new tables are empty (deck generated before PR54 deployed), the legacy
    counts still surface and the engagement fields default to zero."""
    out: dict[str, dict[str, object]] = {}
    for cohort in ("internal", "external"):
        merged = dict(legacy.get(cohort, {}) or {})
        merged.update(engagement.get(cohort, {}) or {})
        out[cohort] = merged
    return out


def _empty_engagement_cohort() -> dict[str, object]:
    """PR56: shared empty-state helper so the batch and per-id paths
    return identical shapes when there's no data for a deck."""
    return {
        "unique_visitors": 0, "total_visits": 0, "avg_seconds": 0,
        "median_seconds": 0, "max_scroll_avg_pct": 0,
        "first_seen_at": "", "last_seen_at": "", "visitors": [],
        "top_sections": [], "daily_counts": {"7": {}, "30": {}, "90": {}, "all": {}},
        "source_breakdown": {}, "device_breakdown": {}, "country_breakdown": {},
    }


def _empty_engagement_payload() -> dict[str, object]:
    return {"internal": _empty_engagement_cohort(), "external": _empty_engagement_cohort()}


def _deck_hubspot_status(summary: dict[str, object]) -> dict[str, object]:
    attachment_status = str(summary.get("attachment_status") or "").strip() or "unmatched"
    resolution = dict(summary.get("deal_match_resolution") or {})
    context = dict(summary.get("hubspot_context") or {})
    selected = dict(resolution.get("selected") or {})
    attached_deal_id = str(context.get("attached_deal_id") or selected.get("hubspot_deal_id") or "").strip()
    confidence = float(resolution.get("confidence") or 0.0)
    action = str(resolution.get("action") or "").strip()
    matched_source = str(resolution.get("matched_source") or "").strip()
    if attachment_status == "attached" and action == "create_then_attach":
        label = "Created + Attached"
    elif attachment_status == "attached":
        label = "Attached"
    elif attachment_status == "needs_review":
        label = "Needs Review"
    elif attachment_status == "unmatched":
        label = "Unmatched"
    else:
        label = attachment_status.replace("_", " ").title()
    detail_parts = []
    if attached_deal_id:
        detail_parts.append(attached_deal_id)
    if confidence:
        detail_parts.append(f"{round(confidence * 100)}%")
    if matched_source:
        detail_parts.append(matched_source.replace("_", " "))
    return {
        "label": label,
        "detail": " · ".join(detail_parts),
        "attached_deal_id": attached_deal_id,
        "confidence": confidence,
        "matched_source": matched_source,
    }


def _build_deck_engagement_batch(session, run_ids: list[int]) -> dict[int, dict[str, object]]:
    """PR56: batched version of `_build_deck_engagement`. Eliminates the N+1
    on the past-decks table — was 2 queries × 200 decks = 400 round-trips
    per page load. Now: 2 total queries (sessions + section views), group
    in Python, return a dict keyed by run_id. Per-run shape is identical
    to `_build_deck_engagement`'s return so the call site is a drop-in.

    Run-ids missing from the result (no sessions yet) return the empty
    payload so callers don't need to None-check.
    """
    if not run_ids:
        return {}

    # Two bulk queries instead of 2 × len(run_ids).
    all_sessions = (
        session.execute(
            select(DeckVisitSession).where(DeckVisitSession.run_id.in_(run_ids))
        )
        .scalars()
        .all()
    )
    if not all_sessions:
        return {rid: _empty_engagement_payload() for rid in run_ids}

    all_session_ids = [s.id for s in all_sessions]
    all_section_rows = (
        session.execute(
            select(DeckSectionView).where(DeckSectionView.session_id.in_(all_session_ids))
        )
        .scalars()
        .all()
    )

    # Group sessions and section views by run_id for the per-run aggregator.
    sessions_by_run: dict[int, list[DeckVisitSession]] = {}
    for s in all_sessions:
        sessions_by_run.setdefault(s.run_id, []).append(s)
    sections_by_session: dict[int, list[DeckSectionView]] = {}
    for sv in all_section_rows:
        sections_by_session.setdefault(sv.session_id, []).append(sv)

    out: dict[int, dict[str, object]] = {}
    for rid in run_ids:
        rows = sessions_by_run.get(rid, [])
        # Re-use the per-id aggregator's logic by handing it the prefetched
        # rows. _aggregate_engagement_for_run is the pure function below.
        out[rid] = _aggregate_engagement_for_run(rows, all_section_rows)
    return out


def _aggregate_engagement_for_run(
    sessions: list, section_rows: list,
) -> dict[str, object]:
    """PR56: pure aggregator — takes pre-fetched session + section rows
    for ONE deck run and computes the engagement payload. Extracted from
    `_build_deck_engagement` so both the batch path and the per-id path
    share the same shape and aggregation logic."""
    if not sessions:
        return _empty_engagement_payload()

    now = datetime.now(timezone.utc)

    def _aware(dt):
        if dt is None:
            return None
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt

    # Index section rows by session_id once.
    section_ids_in_play = {s.id for s in sessions}
    relevant_sections = [sv for sv in section_rows if sv.session_id in section_ids_in_play]

    out: dict[str, dict[str, object]] = {}
    for viewer_type in ("internal", "external"):
        is_internal_filter = viewer_type == "internal"
        cohort = [r for r in sessions if bool(r.is_internal) == is_internal_filter]
        if not cohort:
            out[viewer_type] = _empty_engagement_cohort()
            continue

        unique_visitors = {r.visitor_token for r in cohort if r.visitor_token}
        total_seconds_list = [int(r.total_seconds or 0) for r in cohort]
        avg_seconds = sum(total_seconds_list) // max(len(total_seconds_list), 1)
        sorted_secs = sorted(total_seconds_list)
        median_seconds = sorted_secs[len(sorted_secs) // 2] if sorted_secs else 0
        scroll_list = [int(r.max_scroll_pct or 0) for r in cohort]
        avg_scroll = sum(scroll_list) // max(len(scroll_list), 1)

        daily_counts: dict[str, dict[str, int]] = {}
        for window_name, days in (("7", 7), ("30", 30), ("90", 90), ("all", None)):
            counter: dict[str, int] = {}
            for r in cohort:
                started = _aware(r.started_at)
                if started is None:
                    continue
                if days is not None and (now - started).days >= days:
                    continue
                day_key = started.date().isoformat()
                counter[day_key] = counter.get(day_key, 0) + 1
            daily_counts[window_name] = dict(sorted(counter.items()))

        source_breakdown: dict[str, int] = {}
        device_breakdown: dict[str, int] = {}
        country_breakdown: dict[str, int] = {}
        for r in cohort:
            cat = r.referrer_category or "direct"
            source_breakdown[cat] = source_breakdown.get(cat, 0) + 1
            dev = r.device or "unknown"
            device_breakdown[dev] = device_breakdown.get(dev, 0) + 1
            country = r.ip_country or "Unknown"
            country_breakdown[country] = country_breakdown.get(country, 0) + 1

        section_totals: dict[str, int] = {}
        section_viewers: dict[str, set[str]] = {}
        cohort_ids = {r.id for r in cohort}
        for sv in relevant_sections:
            if sv.session_id not in cohort_ids:
                continue
            sec_id = sv.section_id or ""
            if not sec_id:
                continue
            section_totals[sec_id] = section_totals.get(sec_id, 0) + int(sv.total_seconds or 0)
            session_visitor = next(
                (r.visitor_token for r in cohort if r.id == sv.session_id), ""
            )
            if session_visitor:
                section_viewers.setdefault(sec_id, set()).add(session_visitor)
        top_sections = sorted(
            (
                {
                    "section_id": sec_id,
                    "total_seconds": secs,
                    "viewer_count": len(section_viewers.get(sec_id, set())),
                }
                for sec_id, secs in section_totals.items()
            ),
            key=lambda x: -x["total_seconds"],
        )

        visitors_table = sorted(
            [
                {
                    "visitor_token": r.visitor_token,
                    "started_at": r.started_at.isoformat() if r.started_at else "",
                    "last_heartbeat_at": r.last_heartbeat_at.isoformat() if r.last_heartbeat_at else "",
                    "total_seconds": int(r.total_seconds or 0),
                    "max_scroll_pct": int(r.max_scroll_pct or 0),
                    "country": r.ip_country or "",
                    "region": r.ip_region or "",
                    "city": r.ip_city or "",
                    "device": r.device or "",
                    "os": r.os or "",
                    "browser": r.browser or "",
                    "referrer_host": r.referrer_host or "",
                    "referrer_category": r.referrer_category or "direct",
                }
                for r in cohort
            ],
            key=lambda v: v.get("started_at", ""),
            reverse=True,
        )

        first_seen = min((_aware(r.started_at) for r in cohort if r.started_at), default=None)
        last_seen = max((_aware(r.last_heartbeat_at) for r in cohort if r.last_heartbeat_at), default=None)

        out[viewer_type] = {
            "unique_visitors": len(unique_visitors),
            "total_visits": len(cohort),
            "avg_seconds": avg_seconds,
            "median_seconds": median_seconds,
            "max_scroll_avg_pct": avg_scroll,
            "first_seen_at": first_seen.isoformat() if first_seen else "",
            "last_seen_at": last_seen.isoformat() if last_seen else "",
            "visitors": visitors_table,
            "top_sections": top_sections,
            "daily_counts": daily_counts,
            "source_breakdown": source_breakdown,
            "device_breakdown": device_breakdown,
            "country_breakdown": country_breakdown,
        }
    return out


def _build_deck_engagement(session, run_id: int) -> dict[str, object]:
    """PR54: query DeckVisitSession + DeckSectionView for the new
    rich-engagement payload. Returned as a separate dict alongside the
    legacy view_analytics; the modal merges them.

    Default-excludes internal sessions (admin previews) per the user's
    Decision 1. The modal can flip a toggle to include them later.

    PR56: now a thin wrapper around `_build_deck_engagement_batch` so the
    aggregation logic only lives in one place. Used by single-id callers
    (tests, future per-deck analytics endpoints). For list pages
    (/admin/sales-decks past-decks table) use the batch helper directly
    to avoid the N+1.

    Returns:
        {
          "external": {
            "unique_visitors": int,
            "total_visits": int,
            "avg_seconds": int,            # avg session length
            "median_seconds": int,
            "max_scroll_avg_pct": int,
            "first_seen_at": iso,
            "last_seen_at": iso,
            "visitors": [
              {
                visitor_token, started_at, last_heartbeat_at, total_seconds,
                max_scroll_pct, country, region, city, device, os, browser,
                referrer_host, referrer_category
              }, ...
            ],
            "top_sections": [
              {section_id, total_seconds, viewer_count}, ...
            ],
            "daily_counts": {"7": {date: n}, "30": ..., "90": ..., "all": ...},
            "source_breakdown": {direct: n, email: n, social: n, search: n, other: n},
            "device_breakdown": {desktop: n, mobile: n, tablet: n},
            "country_breakdown": {US: n, ...}
          },
          "internal": {... same shape ...}
        }
    """
    # PR56: delegate to the batch helper so all aggregation logic lives
    # in one place (`_aggregate_engagement_for_run`). Two queries here is
    # still 2 fewer than the old per-id path, and the batch helper handles
    # the empty-state case cleanly.
    return _build_deck_engagement_batch(session, [run_id]).get(
        run_id, _empty_engagement_payload()
    )


def dashboard_data_to_dict(data: DashboardData) -> dict[str, object]:
    return {
        "as_of_date": data.as_of_date.isoformat(),
        "total_active_leads": data.total_active_leads,
        "stale_counts": {
            "overdue": int(data.stale_counts.get("overdue", 0) or 0),
            "needs_immediate_review": int(data.stale_counts.get("needs_immediate_review", 0) or 0),
        },
        "mailbox_findings": data.mailbox_findings,
        "owner_queues": [
            {
                "owner_name": queue.owner_name,
                "total_items": queue.total_items,
                "overdue_count": queue.overdue_count,
                "immediate_count": queue.immediate_count,
                "items": [
                    {
                        "owner_name": item.owner_name,
                        "urgency": item.urgency,
                        "title": item.title,
                        "subtitle": item.subtitle,
                        "action_summary": item.action_summary,
                        "suggested_reply": item.suggested_reply,
                        "source": item.source,
                        "link_url": item.link_url,
                        "date_label": item.date_label,
                    }
                    for item in queue.items
                ],
            }
            for queue in data.owner_queues
        ],
        "latest_sync_at": data.latest_sync_at.isoformat() if data.latest_sync_at else "",
        "latest_run_summary": data.latest_run_summary,
        "sync_auto_enabled": data.sync_auto_enabled,
        "sync_stale_after_minutes": data.sync_stale_after_minutes,
        "lead_builder_ready": data.lead_builder_ready,
        "lead_builder_missing": data.lead_builder_missing,
        "deck_generator_ready": data.deck_generator_ready,
        "deck_generator_missing": data.deck_generator_missing,
        "recent_deck_runs": data.recent_deck_runs,
    }


def dashboard_data_from_dict(payload: dict[str, object]) -> DashboardData:
    owner_queues = []
    for queue_payload in payload.get("owner_queues", []):
        queue_dict = dict(queue_payload)
        items = [
            DashboardActionItem(
                owner_name=str(item.get("owner_name", "")),
                urgency=str(item.get("urgency", "needs_immediate_review")),
                title=str(item.get("title", "")),
                subtitle=str(item.get("subtitle", "")),
                action_summary=str(item.get("action_summary", "")),
                suggested_reply=str(item.get("suggested_reply", "")),
                source=str(item.get("source", "")),
                link_url=str(item.get("link_url", "")),
                date_label=str(item.get("date_label", "")),
                sort_timestamp=0.0,
            )
            for item in queue_dict.get("items", [])
        ]
        owner_queues.append(
            DashboardOwnerQueue(
                owner_name=str(queue_dict.get("owner_name", "")),
                total_items=int(queue_dict.get("total_items", len(items)) or len(items)),
                overdue_count=int(queue_dict.get("overdue_count", 0) or 0),
                immediate_count=int(queue_dict.get("immediate_count", 0) or 0),
                items=items,
            )
        )

    latest_sync_raw = str(payload.get("latest_sync_at", "") or "")
    latest_sync_at = datetime.fromisoformat(latest_sync_raw) if latest_sync_raw else None
    return DashboardData(
        as_of_date=date.fromisoformat(str(payload.get("as_of_date"))),
        total_active_leads=int(payload.get("total_active_leads", 0) or 0),
        stale_counts=dict(payload.get("stale_counts", {})),
        mailbox_findings=int(payload.get("mailbox_findings", 0) or 0),
        owner_queues=owner_queues,
        latest_sync_at=latest_sync_at,
        latest_run_summary=dict(payload.get("latest_run_summary", {})),
        sync_auto_enabled=bool(payload.get("sync_auto_enabled", True)),
        sync_stale_after_minutes=int(payload.get("sync_stale_after_minutes", 30) or 30),
        lead_builder_ready=bool(payload.get("lead_builder_ready")),
        lead_builder_missing=[str(item) for item in payload.get("lead_builder_missing", [])],
        deck_generator_ready=bool(payload.get("deck_generator_ready")),
        deck_generator_missing=[str(item) for item in payload.get("deck_generator_missing", [])],
        recent_deck_runs=[dict(item) for item in payload.get("recent_deck_runs", [])],
    )


def executive_data_to_dict(data: ExecutiveData) -> dict[str, object]:
    return {
        "as_of_date": data.as_of_date.isoformat(),
        "latest_sync_at": data.latest_sync_at.isoformat() if data.latest_sync_at else "",
        "latest_run_summary": data.latest_run_summary,
        "summary_text": data.summary_text,
        "kpis": data.kpis,
        "owner_scorecards": [
            {
                "owner_name": item.owner_name,
                "active_leads": item.active_leads,
                "overdue_count": item.overdue_count,
                "review_count": item.review_count,
                "avg_days_since_touch": item.avg_days_since_touch,
                "late_stage_leads": item.late_stage_leads,
                "late_stage_stale_leads": item.late_stage_stale_leads,
                "mailbox_signals_pending": item.mailbox_signals_pending,
                "value_total": item.value_total,
            }
            for item in data.owner_scorecards
        ],
        "status_distribution": [{"label": item.label, "count": item.count} for item in data.status_distribution],
        "source_distribution": [{"label": item.label, "count": item.count} for item in data.source_distribution],
        "aging_buckets": [{"label": item.label, "count": item.count} for item in data.aging_buckets],
        "late_stage_distribution": [{"label": item.label, "count": item.count} for item in data.late_stage_distribution],
        "risk_leads": [
            {
                "owner_name": item.owner_name,
                "task_name": item.task_name,
                "status": item.status,
                "source": item.source,
                "urgency": item.urgency,
                "value_label": item.value_label,
                "value_numeric": item.value_numeric,
                "days_since_touch": item.days_since_touch,
                "last_touch_source": item.last_touch_source,
                "context_summary": item.context_summary,
                "next_step": item.next_step,
                "link_url": item.link_url,
            }
            for item in data.risk_leads
        ],
        "inbound_replies_by_owner": [{"owner_name": item.owner_name, "count": item.count} for item in data.inbound_replies_by_owner],
        "mailbox_signals_by_owner": [{"owner_name": item.owner_name, "count": item.count} for item in data.mailbox_signals_by_owner],
        "hygiene_counts": data.hygiene_counts,
        "filters": data.filters,
        "lead_records": [
            {
                "owner_name": item.owner_name,
                "task_name": item.task_name,
                "status": item.status,
                "source": item.source,
                "urgency": item.urgency,
                "value_label": item.value_label,
                "value_numeric": item.value_numeric,
                "days_since_touch": item.days_since_touch,
                "last_touch_source": item.last_touch_source,
                "context_summary": item.context_summary,
                "late_stage": item.late_stage,
                "late_stage_stale": item.late_stage_stale,
                "missing_next_action": item.missing_next_action,
                "missing_meeting_outcome": item.missing_meeting_outcome,
                "untouched_new_or_contacted": item.untouched_new_or_contacted,
                "next_step": item.next_step,
                "link_url": item.link_url,
            }
            for item in data.lead_records
        ],
    }


def executive_data_from_dict(payload: dict[str, object]) -> ExecutiveData:
    def _distribution(key: str) -> list[ExecutiveDistributionItem]:
        return [
            ExecutiveDistributionItem(label=str(item.get("label", "")), count=int(item.get("count", 0) or 0))
            for item in payload.get(key, [])
        ]

    return ExecutiveData(
        as_of_date=date.fromisoformat(str(payload.get("as_of_date"))),
        latest_sync_at=(datetime.fromisoformat(str(payload.get("latest_sync_at"))) if str(payload.get("latest_sync_at") or "") else None),
        latest_run_summary=dict(payload.get("latest_run_summary", {})),
        summary_text=str(payload.get("summary_text", "")),
        kpis={str(key): int(value or 0) for key, value in dict(payload.get("kpis", {})).items()},
        owner_scorecards=[
            ExecutiveOwnerScorecard(
                owner_name=str(item.get("owner_name", "")),
                active_leads=int(item.get("active_leads", 0) or 0),
                overdue_count=int(item.get("overdue_count", 0) or 0),
                review_count=int(item.get("review_count", 0) or 0),
                avg_days_since_touch=float(item["avg_days_since_touch"]) if item.get("avg_days_since_touch") is not None else None,
                late_stage_leads=int(item.get("late_stage_leads", 0) or 0),
                late_stage_stale_leads=int(item.get("late_stage_stale_leads", 0) or 0),
                mailbox_signals_pending=int(item.get("mailbox_signals_pending", 0) or 0),
                value_total=float(item["value_total"]) if item.get("value_total") is not None else None,
            )
            for item in payload.get("owner_scorecards", [])
        ],
        status_distribution=_distribution("status_distribution"),
        source_distribution=_distribution("source_distribution"),
        aging_buckets=_distribution("aging_buckets"),
        late_stage_distribution=_distribution("late_stage_distribution"),
        risk_leads=[
            ExecutiveRiskLead(
                owner_name=str(item.get("owner_name", "")),
                task_name=str(item.get("task_name", "")),
                status=str(item.get("status", "")),
                source=str(item.get("source", "")),
                urgency=str(item.get("urgency", "")),
                value_label=str(item.get("value_label", "")),
                value_numeric=float(item["value_numeric"]) if item.get("value_numeric") is not None else None,
                days_since_touch=int(item["days_since_touch"]) if item.get("days_since_touch") is not None else None,
                last_touch_source=str(item.get("last_touch_source", "")),
                context_summary=str(item.get("context_summary", "")),
                next_step=str(item.get("next_step", "")),
                link_url=str(item.get("link_url", "")),
            )
            for item in payload.get("risk_leads", [])
        ],
        inbound_replies_by_owner=[
            ExecutiveOwnerMetric(owner_name=str(item.get("owner_name", "")), count=int(item.get("count", 0) or 0))
            for item in payload.get("inbound_replies_by_owner", [])
        ],
        mailbox_signals_by_owner=[
            ExecutiveOwnerMetric(owner_name=str(item.get("owner_name", "")), count=int(item.get("count", 0) or 0))
            for item in payload.get("mailbox_signals_by_owner", [])
        ],
        hygiene_counts={str(key): int(value or 0) for key, value in dict(payload.get("hygiene_counts", {})).items()},
        filters={str(key): [str(item) for item in value] for key, value in dict(payload.get("filters", {})).items()},
        lead_records=[
            ExecutiveLeadRecord(
                owner_name=str(item.get("owner_name", "")),
                task_name=str(item.get("task_name", "")),
                status=str(item.get("status", "")),
                source=str(item.get("source", "")),
                urgency=str(item.get("urgency", "")),
                value_label=str(item.get("value_label", "")),
                value_numeric=float(item["value_numeric"]) if item.get("value_numeric") is not None else None,
                days_since_touch=int(item["days_since_touch"]) if item.get("days_since_touch") is not None else None,
                last_touch_source=str(item.get("last_touch_source", "")),
                context_summary=str(item.get("context_summary", "")),
                late_stage=bool(item.get("late_stage")),
                late_stage_stale=bool(item.get("late_stage_stale")),
                missing_next_action=bool(item.get("missing_next_action")),
                missing_meeting_outcome=bool(item.get("missing_meeting_outcome")),
                untouched_new_or_contacted=bool(item.get("untouched_new_or_contacted")),
                next_step=str(item.get("next_step", "")),
                link_url=str(item.get("link_url", "")),
            )
            for item in payload.get("lead_records", [])
        ],
    )


def _safe_numeric_value(raw_value: str) -> float | None:
    value = (raw_value or "").strip().lower()
    if not value:
        return None
    cleaned = value.replace("$", "").replace(",", "").replace("usd", "").strip()
    multiplier = 1.0
    if cleaned.endswith("k"):
        multiplier = 1000.0
        cleaned = cleaned[:-1]
    elif cleaned.endswith("m"):
        multiplier = 1_000_000.0
        cleaned = cleaned[:-1]
    cleaned = re.sub(r"[^0-9.\-]", "", cleaned)
    if not cleaned or cleaned in {"-", ".", "-."}:
        return None
    try:
        return float(cleaned) * multiplier
    except ValueError:
        return None


def _display_source_name(raw_value: str) -> str:
    value = (raw_value or "").strip()
    if not value:
        return "Unknown"

    normalized = re.sub(r"[_\-]+", " ", value)
    normalized = re.sub(r"\s+", " ", normalized).strip()
    if not normalized:
        return "Unknown"

    known_labels = {
        "apollo": "Apollo",
        "clickup": "ClickUp",
        "gmail": "Gmail",
        "instantly": "Instantly",
        "linkedin": "LinkedIn",
        "storeleads": "StoreLeads",
        "manual": "Manual",
        "referral": "Referral",
        "unknown": "Unknown",
    }
    lower = normalized.lower()
    if lower in known_labels:
        return known_labels[lower]

    return " ".join(part.upper() if len(part) <= 3 else part.capitalize() for part in normalized.split())


def _latest_touch_for_lead(lead: LeadMirror) -> datetime | None:
    return max(
        (dt for dt in [lead.last_meaningful_touch_at, lead.last_outbound_at, lead.last_inbound_at] if dt is not None),
        default=None,
    )


def _days_since_touch(lead: LeadMirror, effective_date: date) -> int | None:
    last_touch = _latest_touch_for_lead(lead)
    if last_touch is not None:
        return max((effective_date - last_touch.date()).days, 0)
    if lead.created_at is not None:
        return max((effective_date - lead.created_at.date()).days, 0)
    return None


def _days_since_datetime(
    last_touch_at: datetime | None,
    *,
    effective_date: date,
    fallback_created_at: datetime | None = None,
) -> int | None:
    if last_touch_at is not None:
        return max((effective_date - last_touch_at.date()).days, 0)
    if fallback_created_at is not None:
        return max((effective_date - fallback_created_at.date()).days, 0)
    return None


def _clean_context_text(raw_text: str, *, limit: int = 220) -> str:
    text = re.sub(r"\s+", " ", (raw_text or "").strip())
    return trim_for_slack(text, limit=limit) if text else ""


def _latest_human_comment(comments: list[dict[str, object]]) -> tuple[datetime | None, str]:
    latest_at: datetime | None = None
    latest_text = ""
    for comment in comments:
        raw_text = str(comment.get("comment_text") or comment.get("comment") or "")
        if not raw_text or raw_text.startswith("[Sales Support Agent]"):
            continue
        raw_date = comment.get("date") or comment.get("date_created")
        parsed_at: datetime | None = None
        if isinstance(raw_date, datetime):
            parsed_at = raw_date
        else:
            raw_value = str(raw_date or "").strip()
            if raw_value.isdigit():
                parsed_at = datetime.fromtimestamp(int(raw_value) / 1000, tz=timezone.utc)
            elif raw_value:
                try:
                    parsed_at = datetime.fromisoformat(raw_value.replace("Z", "+00:00"))
                except ValueError:
                    parsed_at = None
        if parsed_at and (latest_at is None or parsed_at > latest_at):
            latest_at = parsed_at
            latest_text = _clean_context_text(raw_text)
    return latest_at, latest_text


def _latest_communication_summary(event: CommunicationEvent | None) -> tuple[datetime | None, str]:
    if event is None:
        return None, ""
    text = _clean_context_text(
        " | ".join(
            part
            for part in [
                event.summary,
                event.outcome,
                event.recommended_next_action,
            ]
            if (part or "").strip()
        )
    )
    return event.occurred_at, text


def _latest_mailbox_context(signal: MailboxSignal | None) -> tuple[datetime | None, str]:
    if signal is None:
        return None, ""
    parts = [signal.action_summary, signal.snippet, signal.subject]
    return signal.received_at, _clean_context_text(next((part for part in parts if (part or "").strip()), ""))


def _build_executive_context(
    *,
    lead: LeadMirror,
    comments: list[dict[str, object]],
    latest_event: CommunicationEvent | None,
    latest_mailbox_signal: MailboxSignal | None,
) -> tuple[str, str]:
    comment_at, comment_text = _latest_human_comment(comments)
    event_at, event_text = _latest_communication_summary(latest_event)
    mailbox_at, mailbox_text = _latest_mailbox_context(latest_mailbox_signal)

    candidates: list[tuple[datetime, str, str]] = []
    if comment_at and comment_text:
        candidates.append((comment_at, "comment", comment_text))
    if event_at and event_text:
        candidates.append((event_at, "email", event_text))
    if mailbox_at and mailbox_text:
        candidates.append((mailbox_at, "mailbox", mailbox_text))
    if candidates:
        _, source, text = max(candidates, key=lambda item: item[0])
        source_labels = {
            "comment": "Comment",
            "email": "Email event",
            "mailbox": "Mailbox signal",
        }
        return source_labels.get(source, source.title()), text

    fallback = _clean_context_text(lead.communication_summary or lead.last_meeting_outcome or lead.recommended_next_action)
    if fallback:
        return "ClickUp summary", fallback
    return "", ""


def _distribution_from_counter(counter: Counter[str], *, preferred_order: list[str] | None = None) -> list[ExecutiveDistributionItem]:
    items = list(counter.items())
    if preferred_order:
        order_map = {label: index for index, label in enumerate(preferred_order)}
        items.sort(key=lambda item: (order_map.get(item[0], len(order_map)), -item[1], item[0].lower()))
    else:
        items.sort(key=lambda item: (-item[1], item[0].lower()))
    return [ExecutiveDistributionItem(label=label, count=count) for label, count in items]


def _build_executive_summary_text(
    *,
    total_active_leads: int,
    overdue_count: int,
    review_count: int,
    untouched_7_plus_count: int,
    late_stage_stale_count: int,
    top_risk_owner: str,
    top_risk_owner_count: int,
    top_source: str,
    pipeline_value: float,
    pipeline_target: float,
) -> str:
    if total_active_leads == 0:
        return "No active leads are currently mirrored into the executive summary."

    summary = (
        f"{total_active_leads} active leads are currently tracked. "
        f"{overdue_count} are overdue and {review_count} need review. "
    )
    if pipeline_value > 0:
        progress_percent = int(round((pipeline_value / pipeline_target) * 100)) if pipeline_target > 0 else 0
        summary += f"Parseable pipeline value is ${pipeline_value:,.0f}, or {progress_percent}% of the $100,000 target. "
    if top_risk_owner_count > 0:
        summary += f"{top_risk_owner} carries the largest risk queue with {top_risk_owner_count} overdue leads. "
    if late_stage_stale_count > 0:
        summary += f"{late_stage_stale_count} late-stage leads are currently stale. "
    if untouched_7_plus_count > 0:
        summary += f"{untouched_7_plus_count} leads have gone untouched for 7+ days. "
    if top_source:
        summary += f"The largest current source bucket is {top_source}."
    return summary.strip()


def _exclude_from_dashboard(status: str) -> bool:
    return normalize_status_key(status) == "follow up"


def build_dashboard_data(
    *,
    settings: Settings,
    session: Session,
    lead_builder_status: dict[str, object],
    clickup_client: object | None = None,
    as_of_date: date | None = None,
    max_items_per_owner: int = 8,
    include_lead_queue: bool = True,
    include_deck_history: bool = True,
) -> DashboardData:
    effective_date = as_of_date or date.today()
    leads: list[LeadMirror] = []
    if include_lead_queue:
        leads_query: Select[tuple[LeadMirror]] = (
            select(LeadMirror)
            .where(LeadMirror.list_id == settings.clickup_list_id)
            .order_by(LeadMirror.updated_at.desc(), LeadMirror.last_sync_at.desc())
        )
        leads = list(session.execute(leads_query).scalars())
    latest_sync_at = max((lead.last_sync_at for lead in leads if lead.last_sync_at), default=None)

    stale_counts = {urgency: 0 for urgency in STALE_URGENCY_ORDER}
    owner_items: dict[str, list[DashboardActionItem]] = defaultdict(list)
    active_lead_count = 0

    if include_lead_queue:
        reminder_service = ReminderService(settings, session)
        for lead in leads:
            status = (lead.status or "").strip()
            if not status:
                continue
            if not is_active_pipeline_status(
                status,
                active_statuses=settings.active_statuses,
                inactive_statuses=settings.inactive_statuses,
            ):
                continue
            if _exclude_from_dashboard(status):
                continue
            active_lead_count += 1
            evaluation = reminder_service.evaluate_lead(lead, as_of_date=effective_date, comments=[])
            if evaluation is None:
                continue
            digest_item = reminder_service.build_digest_item(evaluation)
            if digest_item.urgency == "follow_up_due":
                continue
            stale_counts[digest_item.urgency] += 1
            owner_name = digest_item.owner_label or "Assigned AE"
            owner_items[owner_name].append(
                DashboardActionItem(
                    owner_name=owner_name,
                    urgency=digest_item.urgency,
                    title=evaluation.lead.task_name,
                    subtitle=evaluation.lead.status,
                    action_summary=digest_item.action_summary,
                    suggested_reply=digest_item.suggested_reply_draft,
                    source="stale lead",
                    link_url=evaluation.lead.task_url,
                    date_label=format_date_label(evaluation.assessment.anchor_date),
                    sort_timestamp=float(datetime.combine(evaluation.assessment.anchor_date, datetime.min.time()).timestamp()),
                )
            )

    mailbox_signals: list[MailboxSignal] = []
    if include_lead_queue:
        mailbox_start = datetime.combine(effective_date - timedelta(days=7), datetime.min.time(), tzinfo=timezone.utc)
        mailbox_query = (
            select(MailboxSignal)
            .where(MailboxSignal.received_at >= mailbox_start)
            .order_by(MailboxSignal.received_at.desc())
            .limit(100)
        )
        mailbox_signals = [
            signal
            for signal in session.execute(mailbox_query).scalars()
            if (signal.urgency or "").strip() != "follow_up_due"
        ]
        for signal in mailbox_signals:
            owner_name = signal.owner_name or "Triage"
            owner_items[owner_name].append(
                DashboardActionItem(
                    owner_name=owner_name,
                    urgency=signal.urgency or "needs_immediate_review",
                    title=signal.subject or signal.task_name or signal.sender_email or "Mailbox signal",
                    subtitle=signal.task_name or signal.sender_email or signal.sender_domain or "Unmatched mailbox item",
                    action_summary=signal.action_summary or "Review and decide the next action.",
                    suggested_reply=signal.suggested_reply_draft or "Review the message and reply with the next step.",
                    source="mailbox",
                    link_url=signal.task_url,
                    date_label=format_date_label(signal.received_at),
                    sort_timestamp=signal.received_at.timestamp() if signal.received_at else 0.0,
                )
            )

    owner_queues: list[DashboardOwnerQueue] = []
    for owner_name, items in owner_items.items():
        ordered_items = sorted(
            items,
            key=lambda item: (
                STALE_URGENCY_ORDER.index(item.urgency) if item.urgency in STALE_URGENCY_ORDER else len(STALE_URGENCY_ORDER),
                -item.sort_timestamp,
                item.title.lower(),
            ),
        )
        owner_queues.append(
            DashboardOwnerQueue(
                owner_name=owner_name,
                total_items=len(ordered_items),
                overdue_count=sum(1 for item in ordered_items if item.urgency == "overdue"),
                immediate_count=sum(1 for item in ordered_items if item.urgency == "needs_immediate_review"),
                items=ordered_items[:max_items_per_owner],
            )
        )

    owner_queues.sort(
        key=lambda queue: (
            -queue.overdue_count,
            -queue.immediate_count,
            queue.owner_name.lower(),
        )
    )

    latest_run = session.execute(
        select(AutomationRun)
        .where(AutomationRun.run_type == "stale_lead_scan")
        .order_by(AutomationRun.started_at.desc())
        .limit(1)
    ).scalar_one_or_none()

    latest_run_summary = latest_run.summary_json if latest_run else {}

    deck_generator_missing: list[str] = []
    # PR50: bumped 5 → 200 so the past-decks table on /admin/sales-decks
    # actually shows a useful history. The page has Brand / Timeframe /
    # Search filters for narrowing, so a wider initial load is fine.
    # 200 covers months of typical usage; if it ever needs to grow, add
    # pagination.
    deck_runs = []
    if include_deck_history:
        deck_runs = list(
            session.execute(
                select(AutomationRun)
                .where(AutomationRun.run_type == "deck_generation")
                .order_by(AutomationRun.started_at.desc())
                .limit(200)
            ).scalars()
        )
    # PR56: batch the engagement query — was 2 queries per deck (sessions
    # + section_views) running inside the list comprehension below,
    # which made the past-decks page do 400 DB round-trips at 200 decks.
    # One batched call now returns a dict keyed by run_id, dropped to 2
    # total queries.
    engagement_by_run = _build_deck_engagement_batch(
        session, [r.id for r in deck_runs]
    )
    recent_deck_runs = [
        (
        lambda summary, hubspot_status: {
            "id": run.id,
            "status": summary.get("status") or run.status,
            "message": summary.get("message", ""),
            "design_id": summary.get("design_id", ""),
            "design_title": summary.get("design_title", ""),
            "edit_url": summary.get("edit_url", ""),
            "view_url": summary.get("view_url", ""),
            "warnings": list(summary.get("warnings", []) or []),
            "output_type": summary.get("output_type", ""),
            "deck_slug": summary.get("deck_slug", ""),
            "channels": list(summary.get("channels", []) or []),
            "view_count": int(summary.get("view_count", 0) or 0),
            "first_viewed_at": summary.get("first_viewed_at", ""),
            "last_viewed_at": summary.get("last_viewed_at", ""),
            "attachment_status": summary.get("attachment_status", ""),
            "attachment_status_label": hubspot_status["label"],
            "attachment_status_detail": hubspot_status["detail"],
            "attached_deal_id": hubspot_status["attached_deal_id"],
            "hubspot_context": dict(summary.get("hubspot_context", {}) or {}),
            "deal_match_resolution": dict(summary.get("deal_match_resolution", {}) or {}),
            # PR54: legacy view_analytics (visit counts, daily) MERGED with
            # the new engagement payload (per-visitor table, sections,
            # source/device/country, avg session length). Modal reads one
            # unified shape: each of internal/external has both legacy
            # counters and new engagement fields.
            "view_analytics": _merge_legacy_with_engagement(
                _build_deck_view_analytics(summary),
                engagement_by_run.get(run.id, _empty_engagement_payload()),
            ),
            "started_at": run.started_at.isoformat() if run.started_at else "",
            "completed_at": run.completed_at.isoformat() if run.completed_at else "",
        })(
            dict(run.summary_json or {}),
            _deck_hubspot_status(dict(run.summary_json or {})),
        )
        for run in deck_runs
    ]

    return DashboardData(
        as_of_date=effective_date,
        total_active_leads=active_lead_count,
        stale_counts=stale_counts,
        mailbox_findings=len(mailbox_signals),
        owner_queues=owner_queues,
        latest_sync_at=latest_sync_at,
        latest_run_summary=latest_run_summary,
        sync_auto_enabled=settings.dashboard_auto_sync_enabled,
        sync_stale_after_minutes=max(1, settings.dashboard_auto_sync_max_age_minutes),
        lead_builder_ready=bool(lead_builder_status.get("ready")),
        lead_builder_missing=[str(item) for item in lead_builder_status.get("missing", [])],
        deck_generator_ready=True,
        deck_generator_missing=deck_generator_missing,
        recent_deck_runs=recent_deck_runs,
    )


def build_executive_data(
    *,
    settings: Settings,
    session: Session,
    clickup_client: object | None = None,
    as_of_date: date | None = None,
    risk_limit: int = 15,
) -> ExecutiveData:
    effective_date = as_of_date or date.today()
    reminder_service = ReminderService(settings, session)
    active_statuses = set(settings.active_statuses)

    late_stage_status_keys = {
        "working qualified",
        "working needs offer",
        "working offered",
        "working negotiating",
    }
    late_stage_stale_status_keys = {
        "working needs offer",
        "working offered",
        "working negotiating",
    }
    new_or_contacted_status_keys = {
        "new lead",
        "contacted cold",
        "contacted warm",
    }

    leads_query: Select[tuple[LeadMirror]] = (
        select(LeadMirror)
        .where(LeadMirror.list_id == settings.clickup_list_id)
        .order_by(LeadMirror.updated_at.desc(), LeadMirror.last_sync_at.desc())
    )
    leads = list(session.execute(leads_query).scalars())
    latest_sync_at = max((lead.last_sync_at for lead in leads if lead.last_sync_at), default=None)

    latest_run = session.execute(
        select(AutomationRun)
        .where(AutomationRun.run_type == "stale_lead_scan")
        .order_by(AutomationRun.started_at.desc())
        .limit(1)
    ).scalar_one_or_none()
    latest_run_summary = latest_run.summary_json if latest_run else {}

    mailbox_start = datetime.combine(effective_date - timedelta(days=7), datetime.min.time(), tzinfo=timezone.utc)
    mailbox_signals = [
        signal
        for signal in session.execute(
            select(MailboxSignal)
            .where(MailboxSignal.received_at >= mailbox_start)
            .order_by(MailboxSignal.received_at.desc())
        ).scalars()
        if (signal.urgency or "").strip() != "follow_up_due"
    ]
    inbox_reply_events = list(
        session.execute(
            select(CommunicationEvent)
            .where(CommunicationEvent.occurred_at >= mailbox_start)
            .order_by(CommunicationEvent.occurred_at.desc())
        ).scalars()
    )
    configured_active_statuses = {
        normalize_status_key(status)
        for status in settings.active_statuses
        if normalize_status_key(status)
    }
    active_leads = [
        lead
        for lead in leads
        if normalize_status_key((lead.status or "").strip()) in configured_active_statuses
        and not _exclude_from_dashboard(lead.status or "")
    ]
    active_task_ids = [lead.clickup_task_id for lead in active_leads if lead.clickup_task_id]
    latest_meaningful_event_by_task: dict[str, CommunicationEvent] = {}
    if active_task_ids:
        meaningful_events = list(
            session.execute(
                select(CommunicationEvent)
                .where(
                    CommunicationEvent.clickup_task_id.in_(active_task_ids),
                    CommunicationEvent.event_type.in_(
                        [
                            "outbound_email_sent",
                            "inbound_reply_received",
                            "call_completed",
                            "meeting_completed",
                            "offer_sent",
                            "note_logged",
                        ]
                    ),
                )
                .order_by(CommunicationEvent.occurred_at.desc())
            ).scalars()
        )
        for event in meaningful_events:
            if event.clickup_task_id and event.clickup_task_id not in latest_meaningful_event_by_task:
                latest_meaningful_event_by_task[event.clickup_task_id] = event

    latest_event_by_task: dict[str, CommunicationEvent] = {}
    for event in inbox_reply_events:
        if event.clickup_task_id and event.clickup_task_id not in latest_event_by_task:
            latest_event_by_task[event.clickup_task_id] = event
    latest_mailbox_signal_by_task: dict[str, MailboxSignal] = {}
    for signal in mailbox_signals:
        if signal.matched_task_id and signal.matched_task_id not in latest_mailbox_signal_by_task:
            latest_mailbox_signal_by_task[signal.matched_task_id] = signal

    lead_records: list[ExecutiveLeadRecord] = []
    status_counter: Counter[str] = Counter()
    source_counter: Counter[str] = Counter()
    age_counter: Counter[str] = Counter({"0-2 days": 0, "3-7 days": 0, "8-14 days": 0, "15+ days": 0, "No touch": 0})
    late_stage_counter: Counter[str] = Counter()
    owner_mailbox_counter: Counter[str] = Counter()
    owner_reply_counter: Counter[str] = Counter()
    owner_stats: dict[str, dict[str, object]] = defaultdict(
        lambda: {
            "active": 0,
            "overdue": 0,
            "review": 0,
            "touch_ages": [],
            "late_stage": 0,
            "late_stage_stale": 0,
            "mailbox": 0,
            "value_total": 0.0,
            "has_value": False,
        }
    )
    lead_owner_map: dict[str, str] = {}
    overdue_by_owner: Counter[str] = Counter()

    for signal in mailbox_signals:
        owner = signal.owner_name or "Assigned AE"
        owner_mailbox_counter[owner] += 1

    for lead in active_leads:
        status = (lead.status or "").strip()
        status_key = " ".join(status.lower().split())
        latest_event = latest_meaningful_event_by_task.get(lead.clickup_task_id)
        evaluation = reminder_service.evaluate_lead(
            lead,
            as_of_date=effective_date,
            comments=[],
            latest_event_at=latest_event.occurred_at if latest_event else None,
            comment_touch_at=None,
        )
        if evaluation is None:
            continue

        digest_item = reminder_service.build_digest_item(evaluation)
        if digest_item.urgency == "follow_up_due":
            continue
        owner_name = lead.assignee_name or "Assigned AE"
        lead_owner_map[lead.clickup_task_id] = owner_name
        source_name = _display_source_name(lead.source)
        value_numeric = _safe_numeric_value(lead.value)
        days_since_touch = _days_since_datetime(
            evaluation.last_meaningful_touch_at,
            effective_date=effective_date,
            fallback_created_at=lead.created_at,
        )
        last_touch_source, context_summary = _build_executive_context(
            lead=lead,
            comments=[],
            latest_event=latest_event,
            latest_mailbox_signal=latest_mailbox_signal_by_task.get(lead.clickup_task_id),
        )
        late_stage = status_key in late_stage_status_keys
        late_stage_stale = status_key in late_stage_stale_status_keys and digest_item.urgency in {"overdue", "needs_immediate_review"}
        missing_next_action = not (lead.recommended_next_action or "").strip()
        missing_meeting_outcome = late_stage and not (lead.last_meeting_outcome or "").strip()
        untouched_new_or_contacted = status_key in new_or_contacted_status_keys and evaluation.last_meaningful_touch_at is None

        lead_records.append(
            ExecutiveLeadRecord(
                owner_name=owner_name,
                task_name=lead.task_name,
                status=status,
                source=source_name,
                urgency=digest_item.urgency,
                value_label=lead.value or "",
                value_numeric=value_numeric,
                days_since_touch=days_since_touch,
                last_touch_source=last_touch_source,
                context_summary=context_summary,
                late_stage=late_stage,
                late_stage_stale=late_stage_stale,
                missing_next_action=missing_next_action,
                missing_meeting_outcome=missing_meeting_outcome,
                untouched_new_or_contacted=untouched_new_or_contacted,
                next_step=lead.recommended_next_action or evaluation.assessment.recommended_next_action,
                link_url=lead.task_url,
            )
        )

        status_counter[status] += 1
        source_counter[source_name] += 1
        if status_key in late_stage_status_keys:
            late_stage_counter[status] += 1
        if days_since_touch is None:
            age_counter["No touch"] += 1
        elif days_since_touch <= 2:
            age_counter["0-2 days"] += 1
        elif days_since_touch <= 7:
            age_counter["3-7 days"] += 1
        elif days_since_touch <= 14:
            age_counter["8-14 days"] += 1
        else:
            age_counter["15+ days"] += 1

        stats = owner_stats[owner_name]
        stats["active"] = int(stats["active"]) + 1
        if digest_item.urgency == "overdue":
            stats["overdue"] = int(stats["overdue"]) + 1
            overdue_by_owner[owner_name] += 1
        elif digest_item.urgency == "needs_immediate_review":
            stats["review"] = int(stats["review"]) + 1
        if days_since_touch is not None:
            touch_ages = list(stats["touch_ages"])
            touch_ages.append(days_since_touch)
            stats["touch_ages"] = touch_ages
        if late_stage:
            stats["late_stage"] = int(stats["late_stage"]) + 1
        if late_stage_stale:
            stats["late_stage_stale"] = int(stats["late_stage_stale"]) + 1
        if value_numeric is not None:
            stats["value_total"] = float(stats["value_total"]) + value_numeric
            stats["has_value"] = True

    for owner_name, count in owner_mailbox_counter.items():
        owner_stats[owner_name]["mailbox"] = count

    for event in inbox_reply_events:
        if event.event_type != "inbound_reply_received":
            continue
        owner_name = lead_owner_map.get(event.clickup_task_id, "Assigned AE")
        owner_reply_counter[owner_name] += 1

    owner_scorecards = [
        ExecutiveOwnerScorecard(
            owner_name=owner_name,
            active_leads=int(stats["active"]),
            overdue_count=int(stats["overdue"]),
            review_count=int(stats["review"]),
            avg_days_since_touch=(
                round(sum(stats["touch_ages"]) / len(stats["touch_ages"]), 1)
                if stats["touch_ages"]
                else None
            ),
            late_stage_leads=int(stats["late_stage"]),
            late_stage_stale_leads=int(stats["late_stage_stale"]),
            mailbox_signals_pending=int(stats["mailbox"]),
            value_total=(round(float(stats["value_total"]), 2) if stats["has_value"] else None),
        )
        for owner_name, stats in owner_stats.items()
    ]
    owner_scorecards.sort(
        key=lambda item: (
            -item.overdue_count,
            -item.review_count,
            -item.late_stage_stale_leads,
            -item.active_leads,
            item.owner_name.lower(),
        )
    )

    risk_leads = sorted(
        [
            ExecutiveRiskLead(
                owner_name=item.owner_name,
                task_name=item.task_name,
                status=item.status,
                source=item.source,
                urgency=item.urgency,
                value_label=item.value_label,
                value_numeric=item.value_numeric,
                days_since_touch=item.days_since_touch,
                last_touch_source=item.last_touch_source,
                context_summary=item.context_summary,
                next_step=item.next_step,
                link_url=item.link_url,
            )
            for item in lead_records
        ],
        key=lambda item: (
            STALE_URGENCY_ORDER.index(item.urgency) if item.urgency in STALE_URGENCY_ORDER else len(STALE_URGENCY_ORDER),
            0 if "working" in item.status.lower() else 1,
            -(item.days_since_touch or 0),
            -(item.value_numeric or 0.0),
            item.task_name.lower(),
        ),
    )[:risk_limit]

    status_distribution = _distribution_from_counter(status_counter)
    source_distribution = _distribution_from_counter(source_counter)
    aging_buckets = _distribution_from_counter(
        age_counter,
        preferred_order=["0-2 days", "3-7 days", "8-14 days", "15+ days", "No touch"],
    )
    late_stage_distribution = _distribution_from_counter(
        late_stage_counter,
        preferred_order=[
            "WORKING QUALIFIED",
            "WORKING NEEDS OFFER",
            "WORKING OFFERED",
            "WORKING NEGOTIATING",
            "working qualified",
            "working needs offer",
            "working offered",
            "working negotiating",
        ],
    )

    # NOTE: this counts `lead_records`, the attention queue — leads with no
    # assessment and routine follow_up_due ones are skipped above. So the
    # headline "N active leads are currently tracked" reports leads needing
    # attention, not the active pipeline (len(active_leads)). Behaviour is
    # preserved deliberately; changing the KPI's meaning is a product call.
    total_active_leads = len(lead_records)
    overdue_count = sum(1 for item in lead_records if item.urgency == "overdue")
    review_count = sum(1 for item in lead_records if item.urgency == "needs_immediate_review")
    untouched_7_plus_count = sum(
        1 for item in lead_records if item.days_since_touch is not None and item.days_since_touch >= 7
    )
    late_stage_stale_count = sum(1 for item in lead_records if item.late_stage_stale)
    pipeline_value = round(sum(item.value_numeric or 0.0 for item in lead_records), 2)
    pipeline_target = 100000.0
    top_source = source_distribution[0].label if source_distribution else ""
    top_risk_owner, top_risk_owner_count = overdue_by_owner.most_common(1)[0] if overdue_by_owner else ("", 0)

    hygiene_counts = {
        "missing_next_action": sum(1 for item in lead_records if item.missing_next_action),
        "missing_meeting_outcome": sum(1 for item in lead_records if item.missing_meeting_outcome),
        "untouched_new_or_contacted": sum(1 for item in lead_records if item.untouched_new_or_contacted),
        "inbound_replies_last_7_days": sum(owner_reply_counter.values()),
        "mailbox_signals_last_7_days": sum(owner_mailbox_counter.values()),
    }

    summary_text = _build_executive_summary_text(
        total_active_leads=total_active_leads,
        overdue_count=overdue_count,
        review_count=review_count,
        untouched_7_plus_count=untouched_7_plus_count,
        late_stage_stale_count=late_stage_stale_count,
        top_risk_owner=top_risk_owner,
        top_risk_owner_count=top_risk_owner_count,
        top_source=top_source,
        pipeline_value=pipeline_value,
        pipeline_target=pipeline_target,
    )

    return ExecutiveData(
        as_of_date=effective_date,
        latest_sync_at=latest_sync_at,
        latest_run_summary=latest_run_summary,
        summary_text=summary_text,
        kpis={
            "active_leads": total_active_leads,
            "overdue": overdue_count,
            "review": review_count,
            "untouched_7_plus": untouched_7_plus_count,
            "late_stage_stale": late_stage_stale_count,
            "pipeline_value": int(round(pipeline_value)),
            "pipeline_target": int(round(pipeline_target)),
            "pipeline_gap": int(round(max(pipeline_target - pipeline_value, 0))),
        },
        owner_scorecards=owner_scorecards,
        status_distribution=status_distribution,
        source_distribution=source_distribution,
        aging_buckets=aging_buckets,
        late_stage_distribution=late_stage_distribution,
        risk_leads=risk_leads,
        inbound_replies_by_owner=[
            ExecutiveOwnerMetric(owner_name=owner_name, count=count)
            for owner_name, count in sorted(owner_reply_counter.items(), key=lambda item: (-item[1], item[0].lower()))
        ],
        mailbox_signals_by_owner=[
            ExecutiveOwnerMetric(owner_name=owner_name, count=count)
            for owner_name, count in sorted(owner_mailbox_counter.items(), key=lambda item: (-item[1], item[0].lower()))
        ],
        hygiene_counts=hygiene_counts,
        filters={
            "owners": sorted({item.owner_name for item in lead_records}),
            "statuses": sorted({item.status for item in lead_records}),
            "sources": sorted({item.source for item in lead_records}),
            "urgencies": ["overdue", "needs_immediate_review"],
        },
        lead_records=lead_records,
    )


def _get_task_comments(
    clickup_client: object | None,
    task_id: str | None,
    cache: dict[str, list[dict[str, object]]],
) -> list[dict[str, object]]:
    if clickup_client is None or not task_id:
        return []
    if task_id in cache:
        return cache[task_id]
    try:
        comments = list(clickup_client.get_task_comments(task_id))
    except Exception:
        comments = []
    cache[task_id] = comments
    return comments


def _sync_confidence_state(
    *,
    latest_sync_at: datetime | None,
    error_message: str = "",
    stale_after_minutes: int = 30,
    now: datetime | None = None,
) -> tuple[str, str]:
    error_text = (error_message or "").strip()
    if error_text:
        return "failed", error_text
    if latest_sync_at is None:
        return "failed", "No successful sync has been recorded yet."
    current_time = now or datetime.now(timezone.utc)
    normalized_latest_sync = latest_sync_at if latest_sync_at.tzinfo else latest_sync_at.replace(tzinfo=timezone.utc)
    age_minutes = max(0, int((current_time - normalized_latest_sync).total_seconds() // 60))
    if stale_after_minutes > 0 and age_minutes >= stale_after_minutes:
        return "stale", f"Last successful sync was {age_minutes} minutes ago."
    return "healthy", f"Last successful sync was {age_minutes} minutes ago."


def _sync_age_minutes(latest_sync_at: datetime | None, now: datetime | None = None) -> int | None:
    if latest_sync_at is None:
        return None
    current_time = now or datetime.now(timezone.utc)
    normalized_latest_sync = latest_sync_at if latest_sync_at.tzinfo else latest_sync_at.replace(tzinfo=timezone.utc)
    return max(0, int((current_time - normalized_latest_sync).total_seconds() // 60))


def _sync_banner_primary_copy(
    *,
    latest_sync_at: datetime | None,
    error_message: str = "",
    stale_after_minutes: int = 30,
    now: datetime | None = None,
) -> str:
    state, _ = _sync_confidence_state(
        latest_sync_at=latest_sync_at,
        error_message=error_message,
        stale_after_minutes=stale_after_minutes,
        now=now,
    )
    age_minutes = _sync_age_minutes(latest_sync_at, now=now)
    if state == "failed":
        return "Failed"
    if age_minutes is None:
        return "Failed"
    if state == "stale":
        return f"Stale {age_minutes}m old"
    return f"Synced {age_minutes}m ago"


def render_login_page(*, error_message: str = "", show_google_button: bool = False,
                      show_password_form: bool = True, password_form_action: str = "/admin/login",
                      show_email_form: bool = False) -> str:
    error_html = (
        f'<div class="notice error">{html.escape(error_message)}</div>'
        if error_message
        else ""
    )
    google_button_html = (
        """<a href="/admin/auth/google" class="google-btn">
          <svg width="18" height="18" viewBox="0 0 18 18" xmlns="http://www.w3.org/2000/svg" aria-hidden="true">
            <path d="M17.64 9.2c0-.637-.057-1.251-.164-1.84H9v3.481h4.844c-.209 1.125-.843 2.078-1.796 2.717v2.258h2.908c1.702-1.567 2.684-3.874 2.684-6.615z" fill="#4285F4"/>
            <path d="M9 18c2.43 0 4.467-.806 5.956-2.18l-2.908-2.259c-.806.54-1.836.86-3.048.86-2.344 0-4.328-1.584-5.036-3.711H.957v2.332A8.997 8.997 0 0 0 9 18z" fill="#34A853"/>
            <path d="M3.964 10.71A5.41 5.41 0 0 1 3.682 9c0-.593.102-1.17.282-1.71V4.958H.957A8.996 8.996 0 0 0 0 9c0 1.452.348 2.827.957 4.042l3.007-2.332z" fill="#FBBC05"/>
            <path d="M9 3.58c1.321 0 2.508.454 3.44 1.345l2.582-2.58C13.463.891 11.426 0 9 0A8.997 8.997 0 0 0 .957 4.958L3.964 7.29C4.672 5.163 6.656 3.58 9 3.58z" fill="#EA4335"/>
          </svg>
          Sign in with Google
        </a>"""
        if show_google_button
        else ""
    )
    email_form_html = (
        """<form method="post" action="/admin/auth/email">
              <label for="email-login">Email address</label>
              <input id="email-login" name="email" type="email"
                autocomplete="email" inputmode="email"
                placeholder="you@example.com" required />
              <button type="submit">Email me a one-time link</button>
              <p class="fallback-note" style="margin-top:14px">
                No password needed.
              </p>
            </form>"""
        if show_email_form
        else ""
    )
    google_divider_html = (
        '<div class="login-divider"><span>Or use Google</span></div>'
        if (show_email_form and show_google_button)
        else ""
    )
    password_form_html = (
        f"""<form method="post" action="{html.escape(password_form_action, quote=True)}">
              <p class="fallback-note">Use the shared break-glass password only for authorized administrator recovery. Employees use email or Google sign-in.</p>
              <label for="password">Shared fallback password</label>
              <input id="password" name="password" type="password" autocomplete="current-password" placeholder="Enter shared fallback password" required />
              <button type="submit">Continue with fallback</button>
            </form>"""
        if show_password_form
        else ""
    )
    from sales_support_agent.services.ui_shell import render_transition_document

    recovery = password_form_html
    if show_password_form and (show_email_form or show_google_button):
        recovery = (
            '<details class="login-recovery"><summary>Administrator recovery</summary>'
            + password_form_html + '</details>'
        )
    return render_transition_document(
        title="agent | Sign in",
        body=f"""<section class="agent-login">
          <a class="brandmark" href="/admin">agent<span class="dot">.</span></a>
          <h1>Sign in to Agent</h1>
          <p>Use the email address approved for your account.</p>
          {error_html}
          {email_form_html}
          {google_divider_html}
          {google_button_html}
          {recovery}
        </section>""",
        extra_head="""<style>
          *, *::before, *::after { box-sizing:border-box; }
          body { margin:0; background:var(--agent-page); color:var(--agent-ink); font-family:Inter,"Segoe UI",sans-serif; }
          .agent-login { max-width:440px; margin:8vh auto; }
          .agent-login h1 { margin:24px 0 12px; font:800 30px/1.2 Montserrat,sans-serif; }
          .agent-login .brandmark { font:800 24px Montserrat,sans-serif; color:var(--agent-ink); text-decoration:none; }
          .agent-login .dot { color:var(--agent-good); }
          .agent-login p { line-height:1.5; color:var(--agent-ink-muted); }
          .agent-login form { display:grid; gap:12px; margin:24px 0; }
          .agent-login input { box-sizing:border-box; width:100%; min-width:0; min-height:44px; padding:10px 12px; border:1px solid var(--agent-border); border-radius:var(--agent-radius-control); font:inherit; }
          .agent-login button { padding:12px; background:var(--agent-ink); color:var(--agent-surface); border:0; border-radius:var(--agent-radius-control); font:700 14px Montserrat,sans-serif; cursor:pointer; }
          .agent-login .error { color:var(--agent-danger); }
          .agent-login button,.agent-login .google-btn { min-height:44px; }
          .agent-login .google-btn { display:flex; align-items:center; justify-content:center; gap:12px; padding:12px; border:1px solid var(--agent-border); border-radius:var(--agent-radius-control); text-decoration:none; }
          .agent-login .login-divider { text-align:center; margin:20px 0; }
          .agent-login .fallback-note { font-size:13px; margin:0; }
          .agent-login .login-recovery { margin-top:24px; }
          .agent-login summary { cursor:pointer; padding:12px 0; }
          .agent-login .notice { padding:16px; border:1px solid currentColor; }
        </style>""",
    )


def render_dashboard_page(data: DashboardData, *, user: dict | None = None) -> str:
    def _card(title: str, value: str, note: str) -> str:
        return (
            '<section class="metric">'
            f"<span>{html.escape(title)}</span>"
            f"<strong>{html.escape(value)}</strong>"
            f"<small>{html.escape(note)}</small>"
            "</section>"
        )

    def _format_summary_value(value: object) -> str:
        if isinstance(value, bool):
            return "Yes" if value else "No"
        return str(value)

    def _summary_row(label: str, value: object) -> str:
        return (
            '<div class="snapshot-row">'
            f"<span>{html.escape(label)}</span>"
            f"<strong>{html.escape(_format_summary_value(value))}</strong>"
            "</div>"
        )

    def info_hint(text: str) -> str:
        escaped = html.escape(text, quote=True)
        return (
            '<span class="info-hint" tabindex="0">'
            '<span class="info-dot" aria-hidden="true">?</span>'
            f'<span class="tooltip-bubble" role="tooltip">{escaped}</span>'
            "</span>"
        )

    metric_cards = "".join(
        [
            _card("Leads", str(data.total_active_leads), "Current active pipeline in ClickUp"),
            _card("Overdue", str(data.stale_counts.get("overdue", 0)), f'{data.stale_counts.get("overdue", 0)} overdue -> clear these first'),
            _card(
                "Review",
                str(data.stale_counts.get("needs_immediate_review", 0)),
                f'{data.stale_counts.get("needs_immediate_review", 0)} need review -> decide the next move',
            ),
            _card("Mailbox", str(data.mailbox_findings), f"{data.mailbox_findings} signals -> check replies"),
        ]
    )

    owner_options = "".join(
        f'<option value="{html.escape(queue.owner_name)}">{html.escape(queue.owner_name)}</option>'
        for queue in data.owner_queues
    )

    item_display_limit = 4
    total_queue_items = 0
    owner_sections = []
    for queue in data.owner_queues:
        total_queue_items += queue.total_items
        item_cards = []
        for index, item in enumerate(queue.items):
            urgency_label = STALE_URGENCY_LABELS.get(item.urgency, item.urgency.replace("_", " ").title())
            draft_preview = trim_for_slack(item.suggested_reply, limit=140)
            link_html = (
                f'<a href="{html.escape(item.link_url)}" target="_blank" rel="noreferrer">Open task</a>'
                if item.link_url
                else ""
            )
            search_blob = " ".join(
                part.lower()
                for part in [queue.owner_name, item.title, item.subtitle, item.action_summary, item.source, item.date_label]
                if part
            )
            collapsed_class = " is-collapsed-by-limit" if index >= item_display_limit else ""
            item_cards.append(
                f"""
                <article class="action-item urgency-{html.escape(item.urgency)}{collapsed_class}" data-owner="{html.escape(queue.owner_name)}" data-urgency="{html.escape(item.urgency)}" data-search="{html.escape(search_blob, quote=True)}">
                  <div class="action-top">
                    <span class="badge">{html.escape(urgency_label)}</span>
                    <span class="source">{html.escape(item.source)}</span>
                    <span class="date">{html.escape(item.date_label)}</span>
                  </div>
                  <h4>{html.escape(item.title)}</h4>
                  <p class="subtitle">{html.escape(item.subtitle)}</p>
                  <p><strong>Action:</strong> {html.escape(item.action_summary)}</p>
                  <details class="draft-preview">
                    <summary>Suggested draft</summary>
                    <p>{html.escape(draft_preview or "No draft suggested yet.")}</p>
                  </details>
                  {link_html}
                </article>
                """
            )

        show_more_button = (
            f'<button class="show-more-button" type="button" data-expanded="false">Show {queue.total_items - item_display_limit} more</button>'
            if queue.total_items > item_display_limit
            else ""
        )
        owner_sections.append(
            f"""
            <section class="owner-card" data-owner="{html.escape(queue.owner_name)}" data-display-limit="{item_display_limit}">
              <header>
                <div>
                  <h3>{html.escape(queue.owner_name)}</h3>
                  <p><span class="owner-visible-count">{min(queue.total_items, item_display_limit)}</span> of {queue.total_items} items shown</p>
                </div>
                <div class="owner-stats">
                  <span>Overdue {queue.overdue_count}</span>
                  <span>Review {queue.immediate_count}</span>
                </div>
              </header>
              <div class="owner-items">
                {''.join(item_cards) or '<p class="empty">No action items yet.</p>'}
              </div>
              {show_more_button}
            </section>
            """
        )

    latest_sync = format_date_label(data.latest_sync_at) if data.latest_sync_at else "not synced yet"
    latest_sync_iso = data.latest_sync_at.isoformat() if data.latest_sync_at else ""
    sync_status_initial = (
        f"Using cached board from {html.escape(latest_sync)}. Auto-refresh runs when the mirror is stale."
        if data.sync_auto_enabled
        else "Ready."
    )
    lead_builder_notice = (
        '<div class="notice warning">Lead builder is missing env vars: '
        + html.escape(", ".join(data.lead_builder_missing))
        + "</div>"
        if not data.lead_builder_ready
        else '<div class="notice success">Lead builder is ready. Running it here will still add leads to Instantly and return the CSV immediately.</div>'
    )
    today_value = data.as_of_date.isoformat()
    latest_run_summary = data.latest_run_summary or {}
    dashboard_error = str(latest_run_summary.get("dashboard_error", "") or "").strip()
    sync_state, sync_state_note = _sync_confidence_state(
        latest_sync_at=data.latest_sync_at,
        error_message=dashboard_error,
        stale_after_minutes=max(1, int(data.sync_stale_after_minutes or 30)),
    )
    sync_banner_primary = _sync_banner_primary_copy(
        latest_sync_at=data.latest_sync_at,
        error_message=dashboard_error,
        stale_after_minutes=max(1, int(data.sync_stale_after_minutes or 30)),
    )
    sync_banner_title = {
        "healthy": "Healthy",
        "stale": "Stale",
        "failed": "Failed",
    }[sync_state]
    dashboard_error_notice = (
        '<div class="notice warning">Board data is temporarily unavailable. '
        + html.escape(dashboard_error)
        + "</div>"
        if dashboard_error
        else ""
    )
    priority_buckets = [
        ("Overdue", "overdue", "Clear these first"),
        ("Needs review", "needs_immediate_review", "Decide the next move"),
    ]
    priority_lane_html = ""
    if total_queue_items > 0:
        priority_cards: list[str] = []
        for label, urgency_key, helper in priority_buckets:
            bucket_items = [
                item
                for queue in data.owner_queues
                for item in queue.items
                if item.urgency == urgency_key
            ][:4]
            empty_copy = {
                "overdue": "No overdue leads.",
                "needs_immediate_review": "No review-risk leads.",
            }.get(urgency_key, "Nothing in this lane right now.")
            priority_cards.append(
                f"""
                <section class="priority-lane urgency-{html.escape(urgency_key)}">
                  <header>
                    <div>
                      <h3>{html.escape(label)}</h3>
                      <p>{html.escape(helper)}</p>
                    </div>
                    <strong>{data.stale_counts.get(urgency_key, 0)}</strong>
                  </header>
                  <button class="priority-drilldown" type="button" data-urgency-target="{html.escape(urgency_key)}">Open {html.escape(label.lower())} queue</button>
                  <div class="priority-items">
                    {''.join(
                        f'''
                        <article class="priority-item">
                          <div class="priority-owner">{html.escape(item.owner_name)}</div>
                          <div class="priority-title">{html.escape(item.title)}</div>
                          <div class="priority-note">{html.escape(item.action_summary)}</div>
                          {f'<a href="{html.escape(item.link_url)}" target="_blank" rel="noreferrer">Open task</a>' if item.link_url else ''}
                        </article>
                        '''
                        for item in bucket_items
                    ) or f'<p class="empty module-copy">{html.escape(empty_copy)}</p>'}
                  </div>
                </section>
                """
            )
        priority_lane_html = f'<section class="priority-lanes">{"".join(priority_cards)}</section>'
    empty_queue_message = (
        "No owner queues available because the board feed could not be loaded yet."
        if dashboard_error
        else (
            f"{data.total_active_leads} active leads are synced, but none currently require action."
            if data.total_active_leads
            else "No owner queues yet. Run a sync or stale scan to populate the dashboard."
        )
    )
    snapshot_rows = [
        _summary_row("Latest ClickUp sync", latest_sync),
        _summary_row("Stale scan status", latest_run_summary.get("status", "No stale scan recorded")),
        _summary_row("Inspected leads", latest_run_summary.get("inspected", 0)),
        _summary_row("Alerts prepared", latest_run_summary.get("alerted", 0)),
        _summary_row("Comments posted", latest_run_summary.get("commented", 0)),
        _summary_row("Comments suppressed", latest_run_summary.get("comment_skipped_duplicate", 0)),
        _summary_row("Tasks synced", latest_run_summary.get("synced_tasks", 0)),
        _summary_row("Failed items", latest_run_summary.get("failed", 0)),
    ]
    if "digest_posted" in latest_run_summary:
        snapshot_rows.append(_summary_row("Digest posted", latest_run_summary.get("digest_posted")))
    if "immediate_alerted" in latest_run_summary:
        snapshot_rows.append(_summary_row("Immediate alerts", latest_run_summary.get("immediate_alerted")))
    headline_snapshot_rows = [
        _summary_row("Board updated", latest_sync),
        _summary_row("Stale scan", latest_run_summary.get("status", "No stale scan recorded")),
        _summary_row("Failed items", latest_run_summary.get("failed", 0)),
    ]
    extended_snapshot_rows = snapshot_rows[3:]

    deck_ready_notice = (
        '<div class="notice warning">Deck generator is missing env vars: '
        + html.escape(", ".join(data.deck_generator_missing))
        + ".</div>"
        if data.deck_generator_missing
        else '<div class="notice success">Deck generator is configured for the Amazon-first HTML workflow.</div>'
    )
    recent_deck_runs_html = "".join(
        f"""
        <article class="deck-run-item">
          <div>
            <strong>{html.escape(str(run.get("design_title") or run.get("design_id") or f"Run {run.get('id', '')}"))}</strong>
            <p class="muted">Created {html.escape(_format_dashboard_date(str(run.get("started_at") or "")) or "Today")}</p>
          </div>
          <div class="deck-run-links">
            {f'<a href="{html.escape(str(run.get("view_url") or ""))}?viewer=internal" target="_blank" rel="noreferrer">Open deck</a>' if run.get("view_url") else ""}
            <button type="button" class="analytics-button" data-analytics='{html.escape(json.dumps(run.get("view_analytics") or {}))}'>View analytics</button>
          </div>
        </article>
        """
        for run in data.recent_deck_runs
    )

    return f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>agent | Admin Dashboard</title>
    {render_agent_favicon_links()}
    <link rel="preconnect" href="https://fonts.googleapis.com">
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Montserrat:wght@700;800&display=swap" rel="stylesheet">
    <link rel="stylesheet" href="/static/admin.css?v=2">
    <style>
      :root {{
        --dark-blue: #2B3644;
        --alt-dark-blue: #33445C;
        --light-blue: #85BBDA;
        --brown: #BFA889;
        --light-brown: #F9F7F3;
        --white: #FFFFFF;
        --text: #2B3644;
        --shadow: rgba(43, 54, 68, 0.10);
      }}
      * {{ box-sizing: border-box; }}
      body {{
        margin: 0;
        overflow-x: hidden;
        background: var(--light-brown);
        color: var(--text);
        font-family: "Inter", "Segoe UI", sans-serif;
      }}
      a {{ color: var(--dark-blue); }}
      {render_agent_nav_styles()}
      .shell {{
        /* Canonical authenticated application canvas. */
        max-width: 1320px;
        margin: 0 auto;
        padding: 28px 24px 64px;
      }}
      .workspace {{
        min-width: 0;
        background: var(--white);
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 26px;
        box-shadow: 0 18px 40px var(--shadow);
        padding: 24px;
      }}
      .deck-context-panel {{
        display: grid;
        grid-template-columns: minmax(0, 1fr) minmax(260px, 0.8fr);
        gap: 18px;
        margin: 0 0 18px;
        padding: 16px 18px;
        border: 1px solid rgba(43, 54, 68, 0.12);
        border-radius: 14px;
        background: rgba(133, 187, 218, 0.12);
      }}
      .deck-context-panel ul {{ margin: 0; padding-left: 18px; color: rgba(43, 54, 68, 0.72); font-size: 13px; }}
      .page-header {{
        display: grid;
        grid-template-columns: minmax(0, 1.15fr) minmax(300px, 0.85fr);
        gap: 22px;
        align-items: end;
        padding-bottom: 20px;
        border-bottom: 1px solid rgba(43, 54, 68, 0.10);
        margin-bottom: 22px;
      }}
      .eyebrow {{
        display: inline-block;
        padding: 11px 16px;
        border-radius: 6px;
        background: var(--dark-blue);
        color: var(--white);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 15px;
        line-height: 1;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        margin-bottom: 16px;
      }}
      .page-title {{
        margin: 0;
        font-family: "Montserrat", sans-serif;
        font-weight: 800;
        font-size: 52px;
        line-height: 0.96;
        letter-spacing: -0.035em;
        color: var(--dark-blue);
      }}
      .highlight {{
        color: var(--light-blue);
      }}
      .header-meta {{
        display: grid;
        gap: 12px;
      }}
      .page-copy {{
        font-weight: 300;
        font-size: 17px;
        line-height: 1.5;
        color: var(--dark-blue);
      }}
      .freshness-strip {{
        display: flex;
        flex-wrap: wrap;
        gap: 10px;
      }}
      .freshness-pill {{
        display: inline-flex;
        align-items: center;
        gap: 8px;
        padding: 10px 14px;
        border-radius: 999px;
        background: rgba(133, 187, 218, 0.16);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        font-weight: 700;
        letter-spacing: 0.03em;
        text-transform: uppercase;
      }}
      .freshness-pill strong {{
        font-size: 12px;
      }}
      .confidence-banner {{
        position: sticky;
        /* Follow the full visible navigation, including responsive changes. */
        top: var(--agent-topbar-height, 126px);
        z-index: 30;
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 16px;
        padding: 16px 18px;
        border-radius: 18px;
        border: 2px solid rgba(133, 187, 218, 0.34);
        margin-bottom: 18px;
        background-color: var(--white);
        background-image: linear-gradient(rgba(133, 187, 218, 0.22), rgba(133, 187, 218, 0.22));
        box-shadow: 0 16px 28px rgba(43, 54, 68, 0.10);
      }}
      .confidence-banner.stale {{
        background-image: linear-gradient(rgba(191, 168, 137, 0.26), rgba(191, 168, 137, 0.26));
        border-color: rgba(191, 168, 137, 0.55);
      }}
      .confidence-banner.failed {{
        background-image: linear-gradient(rgba(139, 76, 66, 0.22), rgba(139, 76, 66, 0.22));
        border-color: rgba(139, 76, 66, 0.48);
      }}
      .confidence-copy {{
        display: grid;
        gap: 4px;
      }}
      .confidence-copy strong {{
        font-family: "Montserrat", sans-serif;
        font-size: 16px;
        letter-spacing: 0.04em;
        text-transform: uppercase;
      }}
      .confidence-copy span {{
        font-size: 14px;
        line-height: 1.4;
      }}
      .confidence-copy time {{
        font-weight: 600;
      }}
      .confidence-banner button {{
        width: auto;
        border: 0;
        border-radius: 999px;
        padding: 13px 22px;
        background: var(--dark-blue);
        color: var(--white);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 14px;
        cursor: pointer;
      }}
      .priority-lanes {{
        display: grid;
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 16px;
        margin-bottom: 22px;
      }}
      .priority-lane {{
        background: rgba(43, 54, 68, 0.03);
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 18px;
        padding: 18px;
      }}
      .priority-lane header {{
        display: flex;
        justify-content: space-between;
        gap: 12px;
        align-items: flex-start;
        margin-bottom: 14px;
      }}
      .priority-lane h3 {{
        margin: 0 0 4px;
        font-family: "Montserrat", sans-serif;
        font-size: 20px;
      }}
      .priority-lane header p {{
        margin: 0;
        font-size: 14px;
        color: rgba(43, 54, 68, 0.78);
      }}
      .priority-lane header strong {{
        font-family: "Montserrat", sans-serif;
        font-size: 28px;
        line-height: 1;
      }}
      .priority-drilldown {{
        width: 100%;
        border: 0;
        border-radius: 12px;
        padding: 10px 12px;
        margin-bottom: 12px;
        background: rgba(43, 54, 68, 0.08);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        font-weight: 700;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        cursor: pointer;
        text-align: left;
      }}
      .priority-items {{
        display: grid;
        gap: 12px;
      }}
      .priority-item {{
        padding-top: 12px;
        border-top: 1px solid rgba(43, 54, 68, 0.08);
      }}
      .priority-owner {{
        font-family: "Montserrat", sans-serif;
        font-size: 11px;
        font-weight: 700;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        margin-bottom: 4px;
      }}
      .priority-title {{
        font-size: 15px;
        font-weight: 700;
        margin-bottom: 6px;
      }}
      .priority-note {{
        font-size: 13px;
        line-height: 1.45;
        margin-bottom: 6px;
      }}
      .controls-grid {{
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        gap: 16px;
        margin-bottom: 22px;
      }}
      .secondary-drawer {{
        margin-top: 22px;
        border: 2px solid rgba(43, 54, 68, 0.10);
        border-radius: 18px;
        padding: 18px 20px;
        background: rgba(43, 54, 68, 0.02);
      }}
      .secondary-drawer > summary {{
        cursor: pointer;
        list-style: none;
        font-family: "Montserrat", sans-serif;
        font-size: 14px;
        font-weight: 700;
        letter-spacing: 0.04em;
        text-transform: uppercase;
      }}
      .secondary-drawer > summary::-webkit-details-marker {{
        display: none;
      }}
      .secondary-drawer-content {{
        padding-top: 18px;
      }}
      .panel-card,
      .meta-card {{
        background: var(--white);
        border: 2px solid rgba(43, 54, 68, 0.10);
        border-radius: 18px;
        padding: 20px 22px;
      }}
      .card-title-line {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        margin-bottom: 8px;
      }}
      .card-title-line h2,
      .card-title-line h3 {{
        margin: 0;
      }}
      .panel-card h3,
      .meta-card h2 {{
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 27px;
        color: var(--dark-blue);
      }}
      .panel-card p,
      .meta-card p {{
        margin: 0 0 16px;
        font-weight: 300;
        font-size: 16px;
        line-height: 1.45;
      }}
      .panel-card button,
      .lead-form button {{
        width: auto;
        border: 0;
        border-radius: 999px;
        padding: 13px 22px;
        background: var(--light-blue);
        color: var(--white);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 16px;
        cursor: pointer;
      }}
      .metrics {{
        display: grid;
        grid-template-columns: repeat(5, minmax(0, 1fr));
        gap: 12px;
        margin-bottom: 22px;
      }}
      .metric {{
        background: var(--white);
        border: 2px solid rgba(43, 54, 68, 0.10);
        border-radius: 18px;
        padding: 18px;
        min-height: 142px;
      }}
      .metric span {{
        display: block;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 14px;
        line-height: 1;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        color: var(--alt-dark-blue);
        margin-bottom: 14px;
      }}
      .metric strong {{
        display: block;
        font-family: "Montserrat", sans-serif;
        font-weight: 800;
        font-size: 34px;
        line-height: 1;
        color: var(--dark-blue);
        margin-bottom: 10px;
      }}
      .metric small {{
        color: var(--dark-blue);
        display: block;
        font-weight: 300;
        font-size: 14px;
        line-height: 1.45;
      }}
      .snapshot-rows {{
        display: grid;
        gap: 8px;
      }}
      .snapshot-row {{
        display: flex;
        justify-content: space-between;
        gap: 12px;
        align-items: center;
        padding: 10px 0;
        border-bottom: 1px solid rgba(43, 54, 68, 0.08);
      }}
      .snapshot-row:last-child {{
        border-bottom: 0;
        padding-bottom: 0;
      }}
      .snapshot-row span {{
        font-size: 13px;
        color: var(--alt-dark-blue);
        text-transform: uppercase;
        letter-spacing: 0.04em;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
      }}
      .snapshot-row strong {{
        font-size: 15px;
        color: var(--dark-blue);
        font-family: "Inter", "Segoe UI", sans-serif;
        font-weight: 400;
      }}
      .notice {{
        border-radius: 12px;
        padding: 14px 16px;
        margin-bottom: 14px;
        line-height: 1.35;
        font-weight: 300;
        font-size: 14px;
      }}
      .success {{
        background: rgba(133, 187, 218, 0.14);
        border: 1px solid rgba(133, 187, 218, 0.30);
      }}
      .warning {{
        background: rgba(191, 168, 137, 0.18);
        border: 1px solid rgba(191, 168, 137, 0.30);
      }}
      .status-line {{
        margin-top: 14px;
        font-weight: 300;
        font-size: 14px;
        color: var(--dark-blue);
      }}
      .lead-form,
      .draft-form {{
        display: grid;
        gap: 14px;
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }}
      .lead-form label,
      .draft-form label {{
        display: grid;
        gap: 8px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 13px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
      }}
      .lead-form input,
      .lead-form textarea,
      .draft-form input,
      .draft-form textarea {{
        width: 100%;
        padding: 16px 18px;
        border-radius: 10px;
        border: 2px solid rgba(43, 54, 68, 0.16);
        background: var(--white);
        font-family: "Inter", "Segoe UI", sans-serif;
        font-weight: 300;
        font-size: 15px;
        color: var(--dark-blue);
      }}
      .lead-form textarea,
      .draft-form textarea {{
        min-height: 180px;
        resize: vertical;
      }}
      .lead-form input[type="file"],
      .draft-form input[type="file"] {{
        padding: 14px 16px;
      }}
      .lead-form .lead-submit,
      .draft-form .draft-submit {{
        grid-column: 1 / -1;
        display: flex;
        align-items: end;
        gap: 12px;
        flex-wrap: wrap;
      }}
      .draft-form .draft-body-field,
      .draft-form .draft-help {{
        grid-column: 1 / -1;
      }}
      .lead-form button[disabled] {{
        opacity: 0.68;
        background: var(--brown);
        cursor: wait;
      }}
      .lead-form .full-width {{
        grid-column: 1 / -1;
      }}
      .offer-toggle-group {{
        grid-column: 1 / -1;
        display: grid;
        gap: 12px;
        padding: 16px 18px;
        border-radius: 12px;
        border: 2px solid rgba(43, 54, 68, 0.12);
        background: rgba(191, 168, 137, 0.08);
      }}
      .offer-builder {{
        display: grid;
        gap: 14px;
      }}
      .offer-builder-head {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        flex-wrap: wrap;
      }}
      .offer-builder-head p {{
        margin: 0;
        color: var(--alt-dark-blue);
      }}
      .offer-builder-actions {{
        display: flex;
        gap: 10px;
        flex-wrap: wrap;
      }}
      .offer-builder-actions button {{
        border: 0;
        border-radius: 999px;
        padding: 10px 14px;
        background: rgba(43, 54, 68, 0.10);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        cursor: pointer;
      }}
      .offer-editor-list {{
        display: grid;
        gap: 14px;
      }}
      .offer-editor {{
        display: grid;
        gap: 14px;
        padding: 16px;
        border-radius: 12px;
        border: 1px solid rgba(43, 54, 68, 0.12);
        background: rgba(255, 255, 255, 0.8);
      }}
      .offer-editor-top {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        flex-wrap: wrap;
      }}
      .offer-editor-toggle {{
        border: 0;
        background: transparent;
        padding: 0;
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 15px;
        font-weight: 700;
        cursor: pointer;
        display: inline-flex;
        align-items: center;
        gap: 8px;
      }}
      .offer-editor-toggle::after {{
        content: "▾";
        font-size: 12px;
      }}
      .offer-editor-toggle[aria-expanded="true"]::after {{
        content: "▴";
      }}
      .offer-editor-body[hidden] {{
        display: none;
      }}
      .offer-editor-grid {{
        display: grid;
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 12px;
      }}
      .offer-editor-grid .full-width {{
        grid-column: 1 / -1;
      }}
      .checkbox-label {{
        display: inline-flex;
        align-items: center;
        gap: 10px;
        font-family: "Inter", "Segoe UI", sans-serif;
        font-weight: 300;
        font-size: 15px;
        text-transform: none;
        letter-spacing: 0;
      }}
      .checkbox-label input {{
        width: auto;
        margin: 0;
        padding: 0;
      }}
      .toggle-switch {{
        position: relative;
        width: 46px;
        height: 26px;
        display: inline-flex;
        align-items: center;
      }}
      .toggle-switch input {{
        position: absolute;
        inset: 0;
        opacity: 0;
      }}
      .toggle-switch span {{
        width: 46px;
        height: 26px;
        border-radius: 999px;
        background: rgba(43, 54, 68, 0.16);
        position: relative;
        transition: background 140ms ease;
      }}
      .toggle-switch span::after {{
        content: "";
        position: absolute;
        top: 3px;
        left: 3px;
        width: 20px;
        height: 20px;
        border-radius: 50%;
        background: #fff;
        box-shadow: 0 2px 6px rgba(0,0,0,0.16);
        transition: transform 140ms ease;
      }}
      .toggle-switch input:checked + span {{
        background: var(--light-blue);
      }}
      .toggle-switch input:checked + span::after {{
        transform: translateX(20px);
      }}
      .draft-help {{
        color: var(--alt-dark-blue);
        font-family: "Inter", "Segoe UI", sans-serif;
        font-weight: 300;
        font-size: 14px;
        line-height: 1.45;
      }}
      .draft-results {{
        margin-top: 14px;
        display: grid;
        gap: 12px;
      }}
      .draft-results .result-block {{
        background: rgba(249, 247, 243, 0.9);
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 14px;
        padding: 14px 16px;
      }}
      .draft-results .result-block strong {{
        display: block;
        margin-bottom: 8px;
        font-family: "Montserrat", sans-serif;
        font-size: 14px;
        color: var(--dark-blue);
      }}
      .draft-results ul {{
        margin: 0;
        padding-left: 20px;
      }}
      .draft-results li {{
        margin-bottom: 6px;
        font-size: 14px;
        line-height: 1.45;
      }}
      .button-link {{
        display: inline-flex;
        align-items: center;
        justify-content: center;
        width: auto;
        border: 0;
        border-radius: 999px;
        padding: 13px 22px;
        background: var(--dark-blue);
        color: var(--white);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 15px;
        text-decoration: none;
        cursor: pointer;
      }}
      .utility-hub {{
        margin-bottom: 22px;
      }}
      .utility-drawers {{
        display: grid;
        gap: 12px;
      }}
      .utility-drawer {{
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 16px;
        background: rgba(249, 247, 243, 0.70);
        overflow: hidden;
      }}
      .utility-drawer[open] {{
        background: var(--white);
      }}
      .utility-drawer summary {{
        list-style: none;
        cursor: pointer;
        padding: 16px 18px;
        font-family: "Montserrat", sans-serif;
        font-size: 18px;
        font-weight: 700;
        color: var(--dark-blue);
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
      }}
      .utility-drawer summary::-webkit-details-marker {{
        display: none;
      }}
      .utility-drawer summary::after {{
        content: "+";
        font-size: 20px;
      }}
      .utility-drawer[open] summary::after {{
        content: "-";
      }}
      .utility-body {{
        padding: 0 18px 18px;
      }}
      .panel-stack {{
        display: grid;
        gap: 14px;
      }}
      .deck-capabilities {{
        display: flex;
        flex-wrap: wrap;
        gap: 8px;
        margin-bottom: 14px;
      }}
      .deck-capabilities span,
      .deck-run-links a {{
        display: inline-flex;
        align-items: center;
        border-radius: 999px;
        padding: 8px 12px;
        background: rgba(43, 54, 68, 0.08);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 12px;
        text-decoration: none;
      }}
      .deck-run-list {{
        display: grid;
        gap: 10px;
        margin-top: 14px;
      }}
      .deck-run-item {{
        display: flex;
        justify-content: space-between;
        gap: 14px;
        align-items: flex-start;
        padding: 12px 0;
        border-top: 1px solid rgba(43, 54, 68, 0.08);
      }}
      .deck-run-item:first-child {{
        border-top: 0;
        padding-top: 0;
      }}
      .deck-run-item strong {{
        display: block;
        margin-bottom: 6px;
        font-family: "Montserrat", sans-serif;
        font-size: 15px;
        color: var(--dark-blue);
      }}
      .deck-run-item p {{
        margin: 0;
        font-size: 14px;
      }}
      .deck-run-links {{
        display: flex;
        gap: 8px;
        flex-wrap: wrap;
        justify-content: flex-end;
      }}
      .deck-run-links button,
      .analytics-button {{
        display: inline-flex;
        align-items: center;
        border: 0;
        border-radius: 999px;
        padding: 8px 12px;
        background: rgba(43, 54, 68, 0.08);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 12px;
        cursor: pointer;
      }}
      .analytics-modal {{
        position: fixed;
        inset: 0;
        background: rgba(43, 54, 68, 0.55);
        display: none;
        align-items: center;
        justify-content: center;
        padding: 24px;
        z-index: 30;
      }}
      .analytics-modal.is-visible {{
        display: flex;
      }}
      .analytics-dialog {{
        width: min(920px, 100%);
        max-height: 88vh;
        overflow: auto;
        background: white;
        border-radius: 18px;
        padding: 22px;
        box-shadow: 0 28px 60px rgba(43, 54, 68, 0.26);
      }}
      .analytics-head {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        margin-bottom: 16px;
      }}
      .analytics-head button {{
        border: 0;
        background: transparent;
        font-size: 22px;
        cursor: pointer;
      }}
      .analytics-grid {{
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        gap: 14px;
        margin-bottom: 18px;
      }}
      .analytics-card {{
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 14px;
        padding: 16px 18px;
        background: rgba(249, 247, 243, 0.84);
      }}
      .analytics-card h4 {{
        margin: 0 0 8px;
        font-size: 13px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
        color: rgba(43, 54, 68, 0.65);
      }}
      .analytics-card ul {{
        margin: 10px 0 0;
        padding: 0;
        list-style: none;
        display: grid;
        gap: 6px;
      }}
      /* PR54: rich engagement modal layout. */
      .analytics-card-primary {{
        background: rgba(43, 54, 68, 0.95);
        color: white;
        border-color: rgba(43, 54, 68, 0.95);
      }}
      .analytics-card-primary h4 {{ color: rgba(255, 255, 255, 0.65); }}
      .analytics-card-wide {{ grid-column: 1 / -1; }}
      .analytics-big {{
        font-size: 36px;
        font-weight: 800;
        line-height: 1;
        margin: 4px 0 6px;
      }}
      .analytics-big-sm {{
        font-size: 28px;
        font-weight: 700;
      }}
      .analytics-big-sm span {{
        font-size: 13px;
        font-weight: 500;
        color: rgba(43, 54, 68, 0.55);
        margin-left: 4px;
      }}
      .analytics-big-label {{
        margin: 0 0 12px;
        font-size: 12px;
        opacity: 0.75;
      }}
      .analytics-meta {{
        margin: 0;
        padding: 0;
        list-style: none;
        display: grid;
        gap: 4px;
        font-size: 12px;
        opacity: 0.92;
      }}
      .analytics-meta strong {{
        font-variant-numeric: tabular-nums;
      }}
      .analytics-meta-row {{
        margin: 4px 0 0;
        font-size: 12px;
        color: rgba(43, 54, 68, 0.55);
      }}
      .analytics-empty {{
        margin: 8px 0 0;
        font-size: 12px;
        color: rgba(43, 54, 68, 0.55);
        font-style: italic;
      }}
      .analytics-breakdown-row {{
        display: grid;
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 18px;
      }}
      .analytics-breakdown h5 {{
        margin: 0 0 6px;
        font-size: 11px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
        color: rgba(43, 54, 68, 0.55);
      }}
      .analytics-breakdown ul {{
        margin: 0;
        padding: 0;
        list-style: none;
        display: grid;
        gap: 4px;
        font-size: 13px;
      }}
      .analytics-breakdown li {{
        display: flex;
        justify-content: space-between;
        gap: 8px;
      }}
      .analytics-breakdown li strong {{
        font-variant-numeric: tabular-nums;
      }}
      .analytics-sections-table,
      .analytics-visitors-table {{
        width: 100%;
        border-collapse: collapse;
        font-size: 13px;
        margin-top: 8px;
      }}
      .analytics-sections-table thead th,
      .analytics-visitors-table thead th {{
        text-align: left;
        font-size: 11px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
        color: rgba(43, 54, 68, 0.55);
        padding: 6px 8px;
        border-bottom: 1px solid rgba(43, 54, 68, 0.10);
      }}
      .analytics-sections-table tbody td,
      .analytics-visitors-table tbody td {{
        padding: 8px;
        border-bottom: 1px solid rgba(43, 54, 68, 0.05);
        font-variant-numeric: tabular-nums;
      }}
      .analytics-visitors-table tbody tr:hover td {{
        background: rgba(133, 187, 218, 0.10);
      }}
      .analytics-tabs {{
        display: flex;
        gap: 8px;
        flex-wrap: wrap;
        margin-bottom: 10px;
      }}
      .analytics-tabs button {{
        border: 0;
        border-radius: 999px;
        padding: 8px 12px;
        cursor: pointer;
        background: rgba(43, 54, 68, 0.08);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 12px;
      }}
      .analytics-tabs button.is-active {{
        background: var(--light-blue);
        color: var(--dark-blue);
      }}
      .section-bar {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 16px;
        margin-bottom: 16px;
        flex-wrap: wrap;
      }}
      .section-title {{
        margin: 0;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 32px;
        line-height: 1;
        color: var(--dark-blue);
      }}
      .filters {{
        display: flex;
        flex-wrap: wrap;
        gap: 10px;
        align-items: center;
      }}
      .filters select,
      .filters input {{
        min-width: 190px;
        border: 2px solid rgba(43, 54, 68, 0.14);
        border-radius: 999px;
        padding: 12px 16px;
        font-family: "Inter", "Segoe UI", sans-serif;
        font-size: 15px;
        background: var(--white);
        color: var(--dark-blue);
      }}
      .filters input {{
        min-width: 240px;
      }}
      .filter-buttons {{
        display: flex;
        flex-wrap: wrap;
        gap: 8px;
      }}
      .filter-button {{
        border: 1px solid rgba(43, 54, 68, 0.14);
        border-radius: 999px;
        padding: 10px 14px;
        background: var(--white);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 13px;
        font-weight: 700;
        cursor: pointer;
      }}
      .filter-button.is-active {{
        background: var(--dark-blue);
        color: var(--white);
        border-color: var(--dark-blue);
      }}
      .queue-toolbar {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 16px;
        flex-wrap: wrap;
        margin-bottom: 18px;
      }}
      .urgency-legend {{
        display: flex;
        gap: 10px;
        flex-wrap: wrap;
      }}
      .legend-chip {{
        display: inline-flex;
        align-items: center;
        gap: 8px;
        padding: 9px 12px;
        border-radius: 999px;
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        font-weight: 700;
        letter-spacing: 0.03em;
        text-transform: uppercase;
      }}
      .legend-chip.overdue {{
        background: rgba(51, 68, 92, 0.10);
      }}
      .legend-chip.review {{
        background: rgba(191, 168, 137, 0.20);
      }}
      .legend-chip.due {{
        background: rgba(133, 187, 218, 0.16);
      }}
      .filter-results {{
        font-size: 14px;
        color: var(--alt-dark-blue);
      }}
      .filtered-empty {{
        display: none;
        margin-bottom: 18px;
        padding: 16px 18px;
        border: 1px dashed rgba(43, 54, 68, 0.18);
        border-radius: 16px;
        background: rgba(249, 247, 243, 0.75);
        color: var(--dark-blue);
      }}
      .filtered-empty.is-visible {{
        display: block;
      }}
      .owner-card {{
        background: var(--white);
        border: 2px solid rgba(43, 54, 68, 0.10);
        border-radius: 22px;
        padding: 20px;
        margin-bottom: 16px;
      }}
      .owner-card header {{
        display: flex;
        justify-content: space-between;
        gap: 18px;
        align-items: flex-start;
        margin-bottom: 16px;
      }}
      .owner-card h3 {{
        margin: 0 0 8px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 26px;
        line-height: 1;
        color: var(--dark-blue);
      }}
      .owner-card p {{
        margin: 0;
        color: var(--dark-blue);
        font-weight: 300;
        font-size: 15px;
      }}
      .owner-stats {{
        display: flex;
        gap: 10px;
        flex-wrap: wrap;
        justify-content: flex-end;
      }}
      .owner-stats span {{
        display: inline-flex;
        align-items: center;
        border-radius: 999px;
        padding: 9px 12px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 13px;
        background: rgba(133, 187, 218, 0.20);
        color: var(--dark-blue);
      }}
      .owner-items {{
        display: grid;
        gap: 14px;
      }}
      .badge,
      .source {{
        display: inline-flex;
        align-items: center;
        border-radius: 999px;
        padding: 7px 11px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 11px;
        background: rgba(191, 168, 137, 0.22);
        color: var(--dark-blue);
      }}
      .action-item {{
        background: var(--light-brown);
        border: 2px solid rgba(43, 54, 68, 0.08);
        border-left: 8px solid var(--light-blue);
        border-radius: 18px;
        padding: 16px;
      }}
      .action-item.is-collapsed-by-limit {{
        display: none;
      }}
      .urgency-overdue {{
        border-left-color: var(--dark-blue);
        background: rgba(51, 68, 92, 0.06);
      }}
      .urgency-needs_immediate_review {{
        border-left-color: var(--brown);
      }}
      .urgency-follow_up_due {{
        border-left-color: var(--light-blue);
        background: rgba(133, 187, 218, 0.10);
      }}
      .action-top {{
        display: flex;
        flex-wrap: wrap;
        gap: 10px;
        align-items: center;
        margin-bottom: 12px;
      }}
      .date {{
        color: var(--dark-blue);
        font-family: "Inter", "Segoe UI", sans-serif;
        font-weight: 300;
        font-size: 13px;
      }}
      .action-item h4 {{
        margin: 0 0 10px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 22px;
        line-height: 1.05;
        color: var(--dark-blue);
      }}
      .action-item p {{
        margin: 0 0 10px;
        font-weight: 300;
        font-size: 15px;
        line-height: 1.45;
      }}
      .subtitle {{
        color: var(--alt-dark-blue);
      }}
      .draft-preview {{
        margin: 10px 0 12px;
        border-top: 1px solid rgba(43, 54, 68, 0.08);
        padding-top: 10px;
      }}
      .draft-preview summary {{
        cursor: pointer;
        list-style: none;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 12px;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        color: var(--alt-dark-blue);
      }}
      .draft-preview summary::-webkit-details-marker {{
        display: none;
      }}
      .show-more-button {{
        margin-top: 14px;
        border: 1px solid rgba(43, 54, 68, 0.12);
        border-radius: 999px;
        padding: 10px 14px;
        background: rgba(133, 187, 218, 0.10);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 13px;
        font-weight: 700;
        cursor: pointer;
      }}
      .empty {{
        font-size: 16px;
      }}
      .draft-mode-note {{
        margin: -6px 0 14px;
        font-size: 14px;
        line-height: 1.45;
        color: var(--alt-dark-blue);
      }}
      .draft-mode-note strong {{
        font-family: "Montserrat", sans-serif;
        font-size: 13px;
        letter-spacing: 0.02em;
        text-transform: uppercase;
      }}
      .draft-summary-grid {{
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        gap: 10px;
        margin-bottom: 14px;
      }}
      .draft-summary-card {{
        background: rgba(133, 187, 218, 0.08);
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 14px;
        padding: 12px 14px;
      }}
      .draft-summary-card span {{
        display: block;
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        font-weight: 700;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        color: var(--alt-dark-blue);
        margin-bottom: 8px;
      }}
      .draft-summary-card strong {{
        display: block;
        font-family: "Montserrat", sans-serif;
        font-size: 24px;
        font-weight: 800;
        color: var(--dark-blue);
      }}
      .draft-summary-card small {{
        display: block;
        margin-top: 6px;
        font-size: 13px;
        line-height: 1.4;
        color: var(--dark-blue);
      }}
      .result-meta {{
        margin: 4px 0 12px;
        font-size: 14px;
        color: var(--alt-dark-blue);
      }}
      .preview-card-list,
      .created-card-list {{
        display: grid;
        gap: 12px;
      }}
      .preview-card,
      .created-card {{
        background: rgba(249, 247, 243, 0.8);
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 16px;
        padding: 14px 16px;
      }}
      .preview-card-head,
      .created-card-head {{
        display: flex;
        justify-content: space-between;
        gap: 12px;
        align-items: flex-start;
        margin-bottom: 10px;
      }}
      .preview-card h4,
      .created-card h4 {{
        margin: 0 0 4px;
        font-family: "Montserrat", sans-serif;
        font-size: 18px;
        font-weight: 700;
        color: var(--dark-blue);
      }}
      .preview-card p,
      .created-card p {{
        margin: 0;
        font-size: 14px;
        line-height: 1.45;
      }}
      .preview-subject {{
        margin: 10px 0 8px;
        font-size: 14px;
        color: var(--dark-blue);
      }}
      .preview-body {{
        margin: 0;
        padding: 12px 14px;
        border-radius: 14px;
        background: var(--white);
        border: 1px solid rgba(43, 54, 68, 0.10);
        white-space: pre-wrap;
        word-break: break-word;
        font-size: 14px;
        line-height: 1.5;
        color: var(--dark-blue);
      }}
      .preview-card-tags,
      .created-card-tags {{
        display: flex;
        flex-wrap: wrap;
        gap: 8px;
      }}
      .draft-chip {{
        display: inline-flex;
        align-items: center;
        justify-content: center;
        padding: 7px 10px;
        border-radius: 999px;
        background: rgba(133, 187, 218, 0.16);
        border: 1px solid rgba(43, 54, 68, 0.08);
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        font-weight: 700;
        color: var(--dark-blue);
      }}
      .draft-chip.success {{
        background: rgba(133, 187, 218, 0.22);
      }}
      .draft-chip.warn {{
        background: rgba(191, 168, 137, 0.22);
      }}
      .result-block ul {{
        margin: 10px 0 0;
        padding-left: 18px;
      }}
      .info-hint {{
        position: relative;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        flex-shrink: 0;
        outline: none;
      }}
      .info-dot {{
        width: 24px;
        height: 24px;
        border-radius: 999px;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        background: rgba(133, 187, 218, 0.18);
        border: 1px solid rgba(43, 54, 68, 0.12);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 13px;
        font-weight: 800;
        line-height: 1;
        cursor: help;
      }}
      .tooltip-bubble {{
        position: absolute;
        top: calc(100% + 12px);
        right: 0;
        z-index: 12;
        width: min(320px, 80vw);
        padding: 12px 14px;
        border-radius: 14px;
        background: var(--dark-blue);
        color: var(--white);
        font-size: 14px;
        line-height: 1.45;
        box-shadow: 0 16px 30px rgba(43, 54, 68, 0.18);
        opacity: 0;
        pointer-events: none;
        transform: translateY(-6px);
        transition: opacity 0.16s ease, transform 0.16s ease;
      }}
      .tooltip-bubble::after {{
        content: "";
        position: absolute;
        top: -7px;
        right: 12px;
        width: 14px;
        height: 14px;
        background: var(--dark-blue);
        transform: rotate(45deg);
      }}
      .info-hint:hover .tooltip-bubble,
      .info-hint:focus .tooltip-bubble,
      .info-hint:focus-within .tooltip-bubble {{
        opacity: 1;
        pointer-events: auto;
        transform: translateY(0);
      }}
      .footer-bar {{
        height: 18px;
        background: var(--alt-dark-blue);
        margin-top: 72px;
      }}
      @media (max-width: 1180px) {{
        .page-header,
        .controls-grid,
        .priority-lanes,
        .metrics,
        .draft-summary-grid,
        .lead-form,
        .draft-form {{
          grid-template-columns: 1fr;
        }}
        .page-title {{
          font-size: clamp(38px, 8vw, 52px);
        }}
      }}
      @media (max-width: 960px) {{
        .topbar-inner {{
          flex-wrap: wrap;
        }}
        .brandmark {{
          font-size: 34px;
        }}
        .offer-editor-grid,
        .analytics-grid {{
          grid-template-columns: 1fr;
        }}
        .metric strong,
        .section-title,
        .panel-card h3,
        .meta-card h2 {{
          font-size: 24px;
        }}
      }}
    </style>
  </head>
  <body>
    {render_agent_nav("sales", sales_section="sales", user=user)}
    <div id="agent-main-content" class="shell app-container app-page" role="main">
      <div class="workspace">
        <section class="page-header">
          <div>
            <div class="eyebrow">Agent dashboard</div>
            <h1 class="page-title">Sales <span class="highlight">Priorities</span>.</h1>
          </div>
          <div class="header-meta">
            <div class="page-copy">
              Keep the board centered on owner actions first, lead pulls second, and hide secondary tools until they are actually needed.
            </div>
            <div class="freshness-strip">
              <div class="freshness-pill">Queue <strong>{total_queue_items}</strong></div>
              <div class="freshness-pill">Updated <strong>{html.escape(latest_sync)}</strong></div>
              <div class="freshness-pill">Mailbox <strong>{data.mailbox_findings}</strong></div>
            </div>
          </div>
        </section>

        <section class="confidence-banner {html.escape(sync_state)}">
          <div class="confidence-copy">
            <strong>{html.escape(sync_banner_primary)}</strong>
            <span title="{html.escape(f'Last successful sync: {latest_sync}')}">
              {html.escape(sync_banner_title)} state. <time datetime="{html.escape(latest_sync_iso)}">{html.escape(latest_sync)}</time>
            </span>
          </div>
          <button id="sync-dashboard-button" type="button">Sync now</button>
        </section>

        {priority_lane_html}

        {dashboard_error_notice}
        <section class="section-bar" id="owner-priorities">
          <h2 class="section-title">Owner priorities.</h2>
          <div class="filters">
            <select id="owner-filter" aria-label="Filter by owner">
              <option value="all">All owners</option>
              {owner_options}
            </select>
            <input id="queue-search" type="search" placeholder="Search lead, source, or action" aria-label="Search queue" />
            <div class="filter-buttons" id="urgency-filter">
              <button class="filter-button is-active" type="button" data-urgency="all">All</button>
              <button class="filter-button" type="button" data-urgency="overdue">Overdue {data.stale_counts.get("overdue", 0)}</button>
              <button class="filter-button" type="button" data-urgency="needs_immediate_review">Review {data.stale_counts.get("needs_immediate_review", 0)}</button>
            </div>
          </div>
        </section>

        <section class="queue-toolbar">
          <div class="urgency-legend">
            <span class="legend-chip overdue">Overdue = first touch</span>
            <span class="legend-chip review">Review = decision needed</span>
          </div>
          <div class="filter-results" id="filter-results">Showing {total_queue_items} queue items across {len(data.owner_queues)} owners.</div>
        </section>

        <div class="filtered-empty" id="queue-empty-state">No queue items match the current filters. Try a different owner, urgency, or search term.</div>

        {''.join(owner_sections) or f'<section class="owner-card"><p class="empty">{html.escape(empty_queue_message)}</p></section>'}

        <details class="secondary-drawer">
          <summary>Show more tools and diagnostics</summary>
          <div class="secondary-drawer-content">
            <section class="metrics">{metric_cards}</section>

            <section class="controls-grid">
              <div class="panel-card">
                <div class="card-title-line">
                  <h3>Sync data</h3>
                  {info_hint("Refreshes the ClickUp mirror and recalculates the stale-priority queue. Run this when you want the board to reflect the latest task state before reviewing owner work.")}
                </div>
                <p>The board loads from the last cached ClickUp sync and refreshes itself when that cache gets stale.</p>
                <div class="status-line" id="sync-status">{sync_status_initial}</div>
              </div>

              <div class="panel-card" id="lead-pull-panel">
                <div class="card-title-line">
                  <h3>Run lead pull</h3>
                  {info_hint("Runs the outbound lead pipeline from this dashboard. It sources fresh companies, finds matched contacts, adds accepted leads into Instantly, and then returns the CSV download for review.")}
                </div>
                <p>Run the active lead pipeline here. Leads still go to Instantly first, then the CSV downloads immediately.</p>
                {lead_builder_notice}
                <form class="lead-form" id="lead-build-form">
                  <label>
                    Run date
                    <input type="date" name="date" value="{html.escape(today_value)}" required />
                  </label>
                  <label>
                    Max domains
                    <input type="number" name="max_domains" min="1" max="1000" step="1" value="150" required />
                  </label>
                  <div class="lead-submit">
                    <button type="submit">PULL LEADS</button>
                  </div>
                </form>
                <div class="status-line" id="run-status">Scrape Status: Ready.</div>
              </div>

              <section class="meta-card">
                <div class="card-title-line">
                  <h2>Board health</h2>
                  {info_hint("Quick readout of the latest sync and stale-scan activity so you can see whether the board is fresh and whether recent automation runs completed cleanly.")}
                </div>
                <div class="snapshot-rows">
                  {''.join(headline_snapshot_rows)}
                </div>
                <details class="draft-preview">
                  <summary>Show scan details</summary>
                  <div class="snapshot-rows">
                    {''.join(extended_snapshot_rows) or _summary_row("Details", "No extra run details yet")}
                  </div>
                </details>
              </section>
            </section>

          </div>
        </details>
      </div>
    </div>
    <div class="footer-bar" aria-hidden="true"></div>
    <script>
      const syncButton = document.getElementById("sync-dashboard-button");
      const syncStatus = document.getElementById("sync-status");
      const latestSyncIso = {json.dumps(latest_sync_iso)};
      const dashboardAutoSyncEnabled = {json.dumps(data.sync_auto_enabled)};
      const dashboardSyncMaxAgeMinutes = {int(data.sync_stale_after_minutes)};
      const form = document.getElementById("lead-build-form");
      const status = document.getElementById("run-status");
      const deckForm = document.getElementById("deck-generator-form");
      const deckStatus = document.getElementById("deck-status");
      const deckSubmitButton = document.getElementById("deck-submit-button");
      const deckIncludePlanCheckbox = document.getElementById("deck-include-plan");
      const deckOfferList = document.getElementById("deck-offer-list");
      const deckOfferPayloadInput = document.getElementById("deck-offer-payload-json");
      const deckAddOfferButton = document.getElementById("deck-add-offer");
      const deckRunList = document.getElementById("deck-run-list");

      // Audit item 2c: filterable past-decks table.
      const deckRunTbody = document.getElementById("deck-run-tbody");
      const deckFilterBrand = document.getElementById("deck-filter-brand");
      const deckFilterTimeframe = document.getElementById("deck-filter-timeframe");
      const deckFilterSearch = document.getElementById("deck-filter-search");
      function applyDeckFilters() {{
        if (!deckRunTbody) return;
        const brand = (deckFilterBrand?.value || "").trim();
        const timeframe = deckFilterTimeframe?.value || "all";
        const search = (deckFilterSearch?.value || "").toLowerCase().trim();
        const cutoffMs = timeframe === "all" ? null : Date.now() - (parseInt(timeframe, 10) * 24 * 60 * 60 * 1000);
        deckRunTbody.querySelectorAll("tr.deck-row").forEach((row) => {{
          let visible = true;
          if (brand && row.dataset.brand !== brand) visible = false;
          if (visible && cutoffMs !== null) {{
            const t = row.dataset.startedAt ? Date.parse(row.dataset.startedAt) : NaN;
            if (isNaN(t) || t < cutoffMs) visible = false;
          }}
          if (visible && search && !row.textContent.toLowerCase().includes(search)) {{
            visible = false;
          }}
          row.hidden = !visible;
        }});
      }}
      deckFilterBrand?.addEventListener("change", applyDeckFilters);
      deckFilterTimeframe?.addEventListener("change", applyDeckFilters);
      deckFilterSearch?.addEventListener("input", applyDeckFilters);

      // Audit redesign: global "Copy share link" handler. Lives at document
      // level so it works for the per-row buttons in the past-decks table
      // AND for the success-card buttons after a fresh deck is generated.
      document.addEventListener("click", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const btn = target.closest(".deck-url-copy");
        if (!btn) return;
        const url = btn.dataset.copy || "";
        if (!url) return;
        const original = btn.textContent;
        const flash = (text) => {{
          btn.textContent = text;
          setTimeout(() => {{ btn.textContent = original; }}, 1400);
        }};
        if (navigator.clipboard?.writeText) {{
          navigator.clipboard.writeText(url).then(() => flash("Copied!"), () => flash("Copy failed"));
        }} else {{
          // Fallback for older browsers
          const ta = document.createElement("textarea");
          ta.value = url; document.body.appendChild(ta);
          ta.select();
          try {{ document.execCommand("copy"); flash("Copied!"); }}
          catch (_) {{ flash("Copy failed"); }}
          document.body.removeChild(ta);
        }}
      }});

      document.addEventListener("click", async (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const btn = target.closest(".deck-attach-deal");
        if (!btn) return;
        const runId = btn.dataset.runId || "";
        const dealId = btn.dataset.dealId || "";
        if (!runId || !dealId) return;
        const original = btn.textContent;
        btn.textContent = "Attaching...";
        btn.setAttribute("disabled", "disabled");
        const body = new FormData();
        body.append("hubspot_deal_id", dealId);
        try {{
          const response = await fetch(`/admin/api/deck-runs/${{encodeURIComponent(runId)}}/attach-deal`, {{ method: "POST", body }});
          if (!response.ok) throw new Error("Attach failed");
          btn.textContent = "Attached";
        }} catch (_err) {{
          btn.textContent = "Attach failed";
          setTimeout(() => {{
            btn.textContent = original || "Attach";
            btn.removeAttribute("disabled");
          }}, 1600);
        }}
      }});

      const deckAnalyticsModal = document.getElementById("deck-analytics-modal");
      const deckAnalyticsClose = document.getElementById("deck-analytics-close");
      const deckAnalyticsSummary = document.getElementById("deck-analytics-summary");
      const deckAnalyticsDaily = document.getElementById("deck-analytics-daily");
      const deckAnalyticsTabs = document.getElementById("deck-analytics-tabs");
      const ownerFilter = document.getElementById("owner-filter");
      const searchInput = document.getElementById("queue-search");
      const filterResults = document.getElementById("filter-results");
      const queueEmptyState = document.getElementById("queue-empty-state");
      const urgencyButtons = document.querySelectorAll("#urgency-filter .filter-button");
      const priorityDrilldowns = document.querySelectorAll(".priority-drilldown");
      let activeUrgency = "all";
      let syncStatusPollHandle = null;
      let syncReloadPending = false;
      let activeDeckAnalytics = null;

      function latestSyncLooksStale() {{
        if (!latestSyncIso) {{
          return true;
        }}
        const parsed = new Date(latestSyncIso);
        if (Number.isNaN(parsed.getTime())) {{
          return true;
        }}
        return (Date.now() - parsed.getTime()) > dashboardSyncMaxAgeMinutes * 60 * 1000;
      }}

      async function fetchSyncStatus() {{
        const response = await fetch("/admin/api/sync-dashboard/status", {{ method: "GET" }});
        const payload = await response.json().catch(() => ({{ detail: "Unable to load sync status." }}));
        if (!response.ok) {{
          throw new Error(payload.detail || "Unable to load sync status.");
        }}
        return payload.details || {{}};
      }}

      function stopSyncPolling() {{
        if (syncStatusPollHandle) {{
          window.clearInterval(syncStatusPollHandle);
          syncStatusPollHandle = null;
        }}
      }}

      function startSyncPolling() {{
        if (syncStatusPollHandle) {{
          return;
        }}
        syncStatusPollHandle = window.setInterval(async () => {{
          try {{
            const details = await fetchSyncStatus();
            if (details.running) {{
              syncStatus.textContent = details.message || "Syncing cached board in the background...";
              return;
            }}
            stopSyncPolling();
            syncStatus.textContent = details.message || "Board sync completed. Reloading...";
            if (!syncReloadPending) {{
              syncReloadPending = true;
              window.setTimeout(() => window.location.reload(), 900);
            }}
          }} catch (error) {{
            stopSyncPolling();
            syncStatus.textContent = error instanceof Error ? error.message : "Unable to track board sync status.";
          }}
        }}, 2500);
      }}

      async function requestDashboardSync(options = {{}}) {{
        const background = options.background !== false;
        const onlyIfStale = options.onlyIfStale === true;
        const response = await fetch(`/admin/api/sync-dashboard?background=${{background ? "true" : "false"}}&only_if_stale=${{onlyIfStale ? "true" : "false"}}`, {{
          method: "POST",
        }});
        const payload = await response.json().catch(() => ({{ detail: "Dashboard sync failed." }}));
        if (!response.ok) {{
          throw new Error(payload.detail || payload.message || "Dashboard sync failed.");
        }}
        const details = payload.details || {{}};
        syncStatus.textContent = details.message || payload.message || "Dashboard sync requested.";
        if (details.running) {{
          startSyncPolling();
        }} else if (details.status === "skipped" && !syncReloadPending) {{
          syncStatus.textContent = details.message || "Board cache is still fresh.";
        }} else if (!syncReloadPending) {{
          syncReloadPending = true;
          window.setTimeout(() => window.location.reload(), 900);
        }}
        return details;
      }}

      function escapeHtml(value) {{
        return String(value ?? "")
          .replaceAll("&", "&amp;")
          .replaceAll("<", "&lt;")
          .replaceAll(">", "&gt;")
          .replaceAll('"', "&quot;")
          .replaceAll("'", "&#39;");
      }}

      function collectOfferPayload(listEl) {{
        return Array.from((listEl || deckOfferList)?.querySelectorAll(".offer-editor") || []).map((editor) => ({{
          enabled: Boolean(editor.querySelector(".offer-enabled")?.checked),
          title: editor.querySelector(".offer-title")?.value || "",
          description: editor.querySelector(".offer-description")?.value || "",
          price: editor.querySelector(".offer-price")?.value || "",
          price_label: editor.querySelector(".offer-price-label")?.value || "",
          commission: editor.querySelector(".offer-commission")?.value || "",
          commission_label: editor.querySelector(".offer-commission-label")?.value || "",
          baseline: editor.querySelector(".offer-baseline")?.value || "",
          baseline_label: editor.querySelector(".offer-baseline-label")?.value || "",
          bonus: editor.querySelector(".offer-bonus")?.value || "",
          ...(editor.dataset.term ? {{ term: editor.dataset.term }} : {{}}),
          ...(editor.dataset.ctaText ? {{ cta_text: editor.dataset.ctaText }} : {{}}),
        }}));
      }}

      function buildOfferEditor(index) {{
        const wrapper = document.createElement("div");
        wrapper.className = "offer-editor";
        wrapper.dataset.offerIndex = String(index);
        wrapper.innerHTML = `
          <div class="offer-editor-top">
            <button type="button" class="offer-editor-toggle" aria-expanded="false">Custom offer ${{index + 1}}</button>
            <label class="checkbox-label"><span>Include</span><span class="toggle-switch"><input type="checkbox" class="offer-enabled" checked /><span aria-hidden="true"></span></span></label>
          </div>
          <div class="offer-editor-body" hidden>
          <div class="offer-editor-grid">
            <label class="full-width">
              Offer title
              <input type="text" class="offer-title" value="Custom offer ${{index + 1}}" />
            </label>
            <label class="full-width">
              Description
              <textarea class="offer-description">Describe the scope, operating model, and why this offer fits the prospect.</textarea>
            </label>
            <label>
              Price
              <input type="text" class="offer-price" value="$TBD" />
            </label>
            <label>
              Price label
              <input type="text" class="offer-price-label" value="Monthly retainer fee" />
            </label>
            <label>
              Commission
              <input type="text" class="offer-commission" value="TBD" />
            </label>
            <label>
              Commission label
              <input type="text" class="offer-commission-label" value="Commission" />
            </label>
            <label>
              Baseline
              <input type="text" class="offer-baseline" value="TBD" />
            </label>
            <label>
              Baseline label
              <input type="text" class="offer-baseline-label" value="Baseline" />
            </label>
            <label class="full-width">
              Bonus / note
              <input type="text" class="offer-bonus" value="" />
            </label>
          </div>
          </div>`;
        return wrapper;
      }}

      function syncOfferEditorTitles(listEl) {{
        Array.from((listEl || deckOfferList)?.querySelectorAll(".offer-editor") || []).forEach((editor, index) => {{
          const titleInput = editor.querySelector(".offer-title");
          const toggle = editor.querySelector(".offer-editor-toggle");
          if (titleInput && toggle) {{
            toggle.textContent = titleInput.value.trim() || `Custom offer ${{index + 1}}`;
          }}
        }});
      }}

      function toggleOfferEditor(editor, forceOpen = null) {{
        const body = editor?.querySelector(".offer-editor-body");
        const toggle = editor?.querySelector(".offer-editor-toggle");
        if (!body || !toggle) {{
          return;
        }}
        const nextOpen = forceOpen == null ? Boolean(body.hidden) : Boolean(forceOpen);
        body.hidden = !nextOpen;
        toggle.setAttribute("aria-expanded", nextOpen ? "true" : "false");
      }}

      function formatDeckChannelLabel(value) {{
        const labels = {{
          amazon: "Amazon",
          shopify: "Shopify",
          tiktok_shop: "TikTok Shop",
          "3pl": "3PL",
          shipping_os: "Shipping OS",
        }};
        return labels[String(value || "").toLowerCase()] || String(value || "").replaceAll("_", " ");
      }}

      function formatDeckDate(value) {{
        if (!value) return "Not available";
        const raw = String(value);
        if (/^\\d{{4}}-\\d{{2}}-\\d{{2}}$/.test(raw)) {{
          const [year, month, day] = raw.split("-");
          return `${{month}}/${{day}}/${{year}}`;
        }}
        const parsed = new Date(value);
        if (Number.isNaN(parsed.getTime())) return String(value);
        return new Intl.DateTimeFormat("en-US", {{
          timeZone: "America/Denver",
          month: "2-digit",
          day: "2-digit",
          year: "numeric",
        }}).format(parsed);
      }}

      function buildDeckRunHtml(run) {{
        const viewUrl = run.view_url || "";
        const safeTitle = escapeHtml(run.design_title || `Run ${{run.id || ""}}`);
        const analyticsPayload = escapeHtml(JSON.stringify(run.view_analytics || {{}}));
        const hubspotLabel = escapeHtml(run.attachment_status_label || run.attachment_status || "Unmatched");
        const hubspotDetail = escapeHtml(run.attachment_status_detail || "");
        return `
          <article class="deck-run-item">
            <div>
              <strong>${{safeTitle}}</strong>
              <p class="muted">Created ${{escapeHtml(formatDeckDate(run.started_at || ""))}} · HubSpot ${{hubspotLabel}}${{hubspotDetail ? ` · ${{hubspotDetail}}` : ""}}</p>
            </div>
            <div class="deck-run-links">
              ${{viewUrl ? `<a href="${{escapeHtml(viewUrl)}}?viewer=internal" target="_blank" rel="noreferrer">Open deck</a>` : ""}}
              <button type="button" class="analytics-button" data-analytics='${{analyticsPayload}}'>View analytics</button>
            </div>
          </article>`;
      }}

      function renderDeckAnalyticsDaily(windowKey) {{
        if (!deckAnalyticsDaily || !activeDeckAnalytics) return;
        const internalDaily = activeDeckAnalytics.internal?.daily_counts?.[windowKey] || {{}};
        const externalDaily = activeDeckAnalytics.external?.daily_counts?.[windowKey] || {{}};
        const allDays = Array.from(new Set([...Object.keys(internalDaily), ...Object.keys(externalDaily)])).sort().reverse();
        if (!allDays.length) {{
          deckAnalyticsDaily.innerHTML = "<p class='muted'>No visits recorded for this window yet.</p>";
          return;
        }}
        deckAnalyticsDaily.innerHTML = `<table><thead><tr><th>Date</th><th>Internal</th><th>External</th></tr></thead><tbody>${{allDays.map((day) => `<tr><td>${{escapeHtml(formatDeckDate(day))}}</td><td>${{escapeHtml(String(internalDaily[day] || 0))}}</td><td>${{escapeHtml(String(externalDaily[day] || 0))}}</td></tr>`).join("")}}</tbody></table>`;
      }}

      function openDeckAnalytics(payload) {{
        activeDeckAnalytics = payload || {{}};
        if (deckAnalyticsSummary) {{
          const internal = activeDeckAnalytics.internal || {{}};
          const external = activeDeckAnalytics.external || {{}};
          deckAnalyticsSummary.innerHTML = `
            <article class="analytics-card">
              <h4>Internal views</h4>
              <ul>
                <li>Unique visitors: ${{escapeHtml(String(internal.unique_visitors || 0))}}</li>
                <li>Total visits: ${{escapeHtml(String(internal.total_visits || 0))}}</li>
                <li>First visited: ${{escapeHtml(formatDeckDate(internal.first_viewed_at || ""))}}</li>
                <li>Last visited: ${{escapeHtml(formatDeckDate(internal.last_viewed_at || ""))}}</li>
                <li>Visit length: Not tracked yet</li>
              </ul>
            </article>
            <article class="analytics-card">
              <h4>External views</h4>
              <ul>
                <li>Unique visitors: ${{escapeHtml(String(external.unique_visitors || 0))}}</li>
                <li>Total visits: ${{escapeHtml(String(external.total_visits || 0))}}</li>
                <li>First visited: ${{escapeHtml(formatDeckDate(external.first_viewed_at || ""))}}</li>
                <li>Last visited: ${{escapeHtml(formatDeckDate(external.last_viewed_at || ""))}}</li>
                <li>Visit length: Not tracked yet</li>
              </ul>
            </article>`;
        }}
        deckAnalyticsTabs?.querySelectorAll("button").forEach((button) => button.classList.toggle("is-active", button.dataset.window === "7"));
        renderDeckAnalyticsDaily("7");
        deckAnalyticsModal?.classList.add("is-visible");
        deckAnalyticsModal?.setAttribute("aria-hidden", "false");
      }}

      function applyQueueFilters() {{
        const selectedOwner = ownerFilter?.value || "all";
        const searchTerm = (searchInput?.value || "").trim().toLowerCase();
        const ownerCards = document.querySelectorAll(".owner-card[data-owner]");
        let visibleOwners = 0;
        let visibleItemsTotal = 0;

        ownerCards.forEach((card) => {{
          const ownerName = card.dataset.owner || "";
          const displayLimit = Number(card.dataset.displayLimit || 4);
          const itemNodes = Array.from(card.querySelectorAll(".action-item"));
          const showMoreButton = card.querySelector(".show-more-button");
          const isExpanded = showMoreButton?.dataset.expanded === "true";
          const matchedItems = [];

          itemNodes.forEach((item) => {{
            const matchesOwner = selectedOwner === "all" || ownerName === selectedOwner;
            const matchesUrgency = activeUrgency === "all" || item.dataset.urgency === activeUrgency;
            const matchesSearch = !searchTerm || (item.dataset.search || "").includes(searchTerm);
            const shouldMatch = matchesOwner && matchesUrgency && matchesSearch;
            if (shouldMatch) {{
              matchedItems.push(item);
            }}
            item.style.display = "none";
            item.classList.remove("is-collapsed-by-limit");
          }});

          matchedItems.forEach((item, index) => {{
            const hiddenByLimit = !isExpanded && index >= displayLimit;
            item.classList.toggle("is-collapsed-by-limit", hiddenByLimit);
            item.style.display = hiddenByLimit ? "none" : "";
          }});

          const visibleItems = isExpanded ? matchedItems.length : Math.min(displayLimit, matchedItems.length);
          const hiddenItems = Math.max(0, matchedItems.length - displayLimit);

          if (showMoreButton) {{
            if (matchedItems.length > displayLimit) {{
              showMoreButton.hidden = false;
              showMoreButton.textContent = isExpanded ? "Show fewer" : `Show ${{hiddenItems}} more`;
            }} else {{
              showMoreButton.hidden = true;
              showMoreButton.dataset.expanded = "false";
            }}
          }}

          const visibleCountNode = card.querySelector(".owner-visible-count");
          if (visibleCountNode) {{
            visibleCountNode.textContent = String(visibleItems);
          }}

          card.style.display = visibleItems > 0 ? "" : "none";
          if (visibleItems > 0) {{
            visibleOwners += 1;
            visibleItemsTotal += visibleItems;
          }}
        }});

        if (filterResults) {{
          filterResults.textContent = visibleItemsTotal
            ? `Showing ${{visibleItemsTotal}} queue items across ${{visibleOwners}} owners.`
            : "No queue items match the current filters.";
        }}
        if (queueEmptyState) {{
          queueEmptyState.classList.toggle("is-visible", visibleItemsTotal === 0);
        }}
      }}

      function setUrgencyFilter(nextUrgency) {{
        activeUrgency = nextUrgency || "all";
        urgencyButtons.forEach((node) => node.classList.toggle("is-active", (node.dataset.urgency || "all") === activeUrgency));
      }}

      function applyQueuePreset({{ owner = "all", urgency = "all", search = "" }} = {{}}) {{
        if (ownerFilter) {{
          ownerFilter.value = owner;
        }}
        if (searchInput) {{
          searchInput.value = search;
        }}
        setUrgencyFilter(urgency);
        applyQueueFilters();
        document.getElementById("owner-priorities")?.scrollIntoView({{ behavior: "smooth", block: "start" }});
      }}

      function hydrateQueuePresetFromUrl() {{
        const params = new URLSearchParams(window.location.search);
        const owner = params.get("owner");
        const urgency = params.get("urgency");
        const search = params.get("search");
        if (!owner && !urgency && !search) {{
          setUrgencyFilter(activeUrgency);
          return;
        }}
        applyQueuePreset({{
          owner: owner || "all",
          urgency: urgency || "all",
          search: search || "",
        }});
      }}

      ownerFilter?.addEventListener("change", applyQueueFilters);
      searchInput?.addEventListener("input", applyQueueFilters);
      urgencyButtons.forEach((button) => {{
        button.addEventListener("click", () => {{
          setUrgencyFilter(button.dataset.urgency || "all");
          applyQueueFilters();
        }});
      }});
      priorityDrilldowns.forEach((button) => {{
        button.addEventListener("click", () => {{
          applyQueuePreset({{ urgency: button.dataset.urgencyTarget || "all" }});
        }});
      }});
      document.querySelectorAll(".show-more-button").forEach((button) => {{
        button.addEventListener("click", () => {{
          button.dataset.expanded = button.dataset.expanded === "true" ? "false" : "true";
          applyQueueFilters();
        }});
      }});

      syncButton?.addEventListener("click", async () => {{
        syncStatus.textContent = "Refreshing board cache...";
        try {{
          await requestDashboardSync({{ background: true, onlyIfStale: false }});
        }} catch (error) {{
          syncStatus.textContent = error instanceof Error ? error.message : "Dashboard sync failed before a response came back.";
        }}
      }});

      window.setTimeout(async () => {{
        if (!dashboardAutoSyncEnabled) {{
          return;
        }}
        try {{
          const details = await fetchSyncStatus();
          if (details.running) {{
            syncStatus.textContent = details.message || "Refreshing stale board in the background...";
            startSyncPolling();
            return;
          }}
          if (details.stale || latestSyncLooksStale()) {{
            await requestDashboardSync({{ background: true, onlyIfStale: true }});
          }}
        }} catch (error) {{
          syncStatus.textContent = error instanceof Error ? error.message : "Unable to auto-refresh the board.";
        }}
      }}, 150);

      form?.addEventListener("submit", async (event) => {{
        event.preventDefault();
        status.textContent = "Queueing lead build...";
        const formData = new FormData(form);
        const payload = {{
          date: formData.get("date"),
          max_domains: Number(formData.get("max_domains") || 150),
        }};
        try {{
          const response = await fetch("/admin/api/run-lead-build", {{
            method: "POST",
            headers: {{ "Content-Type": "application/json" }},
            body: JSON.stringify(payload),
          }});
          const payloadJson = await response.json().catch(() => ({{ detail: "Lead build failed." }}));
          if (!response.ok) {{
            status.textContent = payloadJson.message || payloadJson.detail || payloadJson.error_type || "Lead build failed.";
            return;
          }}

          const runId = payloadJson.details?.run_id;
          const pollUrl = payloadJson.details?.poll_url;
          const downloadUrl = payloadJson.details?.download_url;
          if (!runId || !pollUrl) {{
            status.textContent = "Lead build queued, but the run ID was missing.";
            return;
          }}

          status.textContent = `Lead build queued. Run ID: ${{runId}}. Waiting for completion...`;

          const pollRun = async () => {{
            const statusResponse = await fetch(pollUrl, {{ method: "GET" }});
            const statusPayload = await statusResponse.json().catch(() => ({{ detail: "Lead run polling failed." }}));
            if (!statusResponse.ok) {{
              status.textContent = statusPayload.detail || "Lead run polling failed.";
              return true;
            }}

            const details = statusPayload.details || {{}};
            const runStatus = details.status || "unknown";
            const currentStage = details.current_stage || "queued";
            const summary = details.summary || {{}};

            if (runStatus === "completed") {{
              const contactsFound = summary.personal_contacts_found || 0;
              if (details.has_csv && downloadUrl) {{
                const csvResponse = await fetch(downloadUrl, {{ method: "GET" }});
                if (csvResponse.ok) {{
                  const blob = await csvResponse.blob();
                  const disposition = csvResponse.headers.get("content-disposition") || "";
                  const match = disposition.match(/filename=\"([^\"]+)\"/);
                  const filename = match ? match[1] : "instantly_upload.csv";
                  const url = URL.createObjectURL(blob);
                  const anchor = document.createElement("a");
                  anchor.href = url;
                  anchor.download = filename;
                  document.body.appendChild(anchor);
                  anchor.click();
                  anchor.remove();
                  URL.revokeObjectURL(url);
                  status.textContent = `Lead build finished. CSV download started. Contacts selected: ${{contactsFound}}.`;
                  return true;
                }}
              }}

              status.textContent = summary.message || `Lead build finished. No CSV produced. Contacts selected: ${{contactsFound}}.`;
              return true;
            }}

            if (runStatus === "failed") {{
              status.textContent = details.error_message || "Lead build failed.";
              return true;
            }}

            status.textContent = `Lead build running. Stage: ${{currentStage}}...`;
            return false;
          }};

          for (let attempt = 0; attempt < 180; attempt += 1) {{
            const done = await pollRun();
            if (done) {{
              return;
            }}
            await new Promise((resolve) => window.setTimeout(resolve, 2000));
          }}

          status.textContent = "Lead build is still running. Refresh later to check the run status.";
        }} catch (error) {{
          status.textContent = "Lead build failed before a response came back.";
        }}
      }});

      deckForm?.addEventListener("submit", async (event) => {{
        event.preventDefault();
        if (deckSubmitButton) {{
          deckSubmitButton.disabled = true;
          deckSubmitButton.textContent = "GENERATING...";
        }}
        deckStatus.innerHTML = "Generating deck. This can take a minute...";
        if (deckOfferPayloadInput) {{
          deckOfferPayloadInput.value = JSON.stringify(collectOfferPayload());
        }}
        const formData = new FormData(deckForm);
        formData.delete("include_recommended_plan");
        formData.append("include_recommended_plan", deckIncludePlanCheckbox?.checked ? "true" : "false");
        ["amazon", "tiktok_shop", "shopify", "3pl", "shipping_os"].forEach((channel) => formData.append("channels", channel));
        try {{
          const response = await fetch("/admin/api/generate-deck", {{
            method: "POST",
            body: formData,
          }});
          const payload = await response.json().catch(() => ({{ detail: "Deck generation failed." }}));
          if (!response.ok) {{
            // PR41: FastAPI returns several error shapes. Render each
            // legibly instead of stringifying objects to "[object Object]":
            //   - string detail        → "Target product is required."
            //   - array of validation  → "field required: csv_files"
            //   - structured object    → JSON.stringify as last resort
            const _formatErr = (err) => {{
              if (err == null) return "Deck generation failed.";
              if (typeof err === "string") return err;
              if (Array.isArray(err)) {{
                return err.map((e) => {{
                  if (typeof e === "string") return e;
                  const loc = (e && e.loc) ? e.loc.filter((p) => p !== "body").join(".") : "";
                  const msg = (e && e.msg) || "validation error";
                  return loc ? `${{loc}}: ${{msg}}` : msg;
                }}).join("; ");
              }}
              if (typeof err === "object") {{
                if (err.msg) return err.msg;
                try {{ return JSON.stringify(err); }} catch (_e) {{ return "Deck generation failed."; }}
              }}
              return String(err);
            }};
            deckStatus.textContent = _formatErr(payload.detail) || payload.message || "Deck generation failed.";
            if (deckSubmitButton) {{
              deckSubmitButton.disabled = false;
              deckSubmitButton.textContent = "GENERATE DECK";
            }}
            return;
          }}
          const details = payload.details || {{}};
          const openUrl = details.view_url ? `${{details.view_url}}?viewer=internal` : "";
          const attachCandidates = ((details.deal_match_resolution || {{}}).candidates || [])
            .filter((candidate) => candidate.kind === "deal" && candidate.hubspot_deal_id)
            .slice(0, 3);
          const attachCandidateHtml = (details.attachment_status === "needs_review" && attachCandidates.length)
            ? `<div class="deck-success-row"><label>HubSpot match needs review</label><div class="deck-url-group">${{attachCandidates.map((candidate) => `<button type="button" class="deck-attach-deal" data-run-id="${{escapeHtml(String(details.run_id || ""))}}" data-deal-id="${{escapeHtml(candidate.hubspot_deal_id)}}">Attach ${{escapeHtml(candidate.label || candidate.hubspot_deal_id)}} (${{escapeHtml(String(candidate.confidence || ""))}})</button>`).join("")}}</div></div>`
            : "";
          const createdRun = {{
            id: details.run_id,
            design_title: details.design_title,
            view_url: details.view_url,
            attachment_status: details.attachment_status || "unmatched",
            attachment_status_label: details.attachment_status_label || details.attachment_status || "Unmatched",
            attachment_status_detail: details.attachment_status_detail || "",
            channels: ["amazon", "tiktok_shop", "shopify", "3pl", "shipping_os"],
            started_at: new Date().toISOString(),
            view_analytics: {{
              internal: {{ unique_visitors: 0, total_visits: 0, first_viewed_at: "", last_viewed_at: "", daily_counts: {{ "7": {{}}, "30": {{}}, "90": {{}}, "all": {{}} }} }},
              external: {{ unique_visitors: 0, total_visits: 0, first_viewed_at: "", last_viewed_at: "", daily_counts: {{ "7": {{}}, "30": {{}}, "90": {{}}, "all": {{}} }} }},
            }},
          }};
          if (deckRunList) {{
            const empty = deckRunList.querySelector(".empty");
            if (empty) empty.remove();
            deckRunList.insertAdjacentHTML("afterbegin", buildDeckRunHtml(createdRun));
          }}
          if (openUrl) {{
            window.open(openUrl, "_blank", "noopener,noreferrer");
          }}
          deckStatus.innerHTML = `Deck generated. ${{openUrl ? `<a href="${{openUrl}}" target="_blank" rel="noreferrer">Open deck</a>` : ""}} ${{attachCandidateHtml}}`;
          if (deckSubmitButton) {{
            deckSubmitButton.disabled = false;
            deckSubmitButton.textContent = "GENERATE DECK";
          }}
        }} catch (error) {{
          deckStatus.textContent = "Deck generation failed before a response came back.";
          if (deckSubmitButton) {{
            deckSubmitButton.disabled = false;
            deckSubmitButton.textContent = "GENERATE DECK";
          }}
        }}
      }});

      deckAddOfferButton?.addEventListener("click", () => {{
        if (!deckOfferList) {{
          return;
        }}
        const nextIndex = deckOfferList.querySelectorAll(".offer-editor").length;
        deckOfferList.appendChild(buildOfferEditor(nextIndex));
        syncOfferEditorTitles();
      }});

      deckOfferList?.addEventListener("click", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const toggle = target.closest(".offer-editor-toggle");
        if (!toggle) return;
        const editor = toggle.closest(".offer-editor");
        toggleOfferEditor(editor);
      }});

      deckOfferList?.addEventListener("input", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        if (target.classList.contains("offer-title")) {{
          syncOfferEditorTitles();
        }}
      }});

      document.addEventListener("click", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const analyticsButton = target.closest(".analytics-button");
        if (analyticsButton) {{
          try {{
            openDeckAnalytics(JSON.parse(analyticsButton.getAttribute("data-analytics") || "{{}}"));
          }} catch (_error) {{
            openDeckAnalytics({{}});
          }}
        }}
      }});

      deckAnalyticsClose?.addEventListener("click", () => {{
        deckAnalyticsModal?.classList.remove("is-visible");
        deckAnalyticsModal?.setAttribute("aria-hidden", "true");
      }});

      deckAnalyticsModal?.addEventListener("click", (event) => {{
        if (event.target === deckAnalyticsModal) {{
          deckAnalyticsModal.classList.remove("is-visible");
          deckAnalyticsModal.setAttribute("aria-hidden", "true");
        }}
      }});

      deckAnalyticsTabs?.querySelectorAll("button").forEach((button) => {{
        button.addEventListener("click", () => {{
          deckAnalyticsTabs.querySelectorAll("button").forEach((node) => node.classList.toggle("is-active", node === button));
          renderDeckAnalyticsDaily(button.dataset.window || "7");
        }});
      }});

      syncOfferEditorTitles();

      hydrateQueuePresetFromUrl();
      applyQueueFilters();
    </script>
  </body>
</html>"""


def render_sales_deck_page(data: DashboardData, *, user: Optional[dict] = None, sales_deck_context: Optional[dict] = None) -> str:
    latest_sync = format_date_label(data.latest_sync_at) if data.latest_sync_at else "not synced yet"
    deck_ready_notice = (
        '<div class="notice warning">Deck generator is missing env vars: '
        + html.escape(", ".join(data.deck_generator_missing))
        + ".</div>"
        if data.deck_generator_missing
        else '<div class="notice success">Deck generator is configured for the Amazon-first HTML workflow.</div>'
    )
    # Audit item 2c: replace per-run cards with a compact filterable table.
    # Build the table rows + collect the unique brand list for the filter
    # dropdown.
    def _brand_from_title(title: str) -> str:
        return (title.split(" x ")[0] or "").strip() or "—"

    brand_set: set[str] = set()
    for run in data.recent_deck_runs:
        brand_set.add(_brand_from_title(str(run.get("design_title") or "")))
    brand_options_html = "".join(
        f'<option value="{html.escape(b)}">{html.escape(b)}</option>'
        for b in sorted(brand_set)
        if b and b != "—"
    )

    def _ext_views(run_dict: dict[str, object]) -> int:
        analytics = dict(run_dict.get("view_analytics") or {})
        return int(dict(analytics.get("external") or {}).get("total_visits", 0) or 0)

    def _int_views(run_dict: dict[str, object]) -> int:
        analytics = dict(run_dict.get("view_analytics") or {})
        return int(dict(analytics.get("internal") or {}).get("total_visits", 0) or 0)

    context = dict(sales_deck_context or {})
    context_selected = dict(context.get("selected") or {})
    context_hidden = ""
    if context_selected:
        context_hidden = "".join(
            f'<input type="hidden" name="{html.escape(key)}" value="{html.escape(str(value or ""), quote=True)}">'
            for key, value in {
                "hubspot_deal_id": context_selected.get("hubspot_deal_id", ""),
                "hubspot_company_id": context_selected.get("hubspot_company_id", ""),
                "hubspot_contact_ids": ",".join(str(v) for v in (context_selected.get("hubspot_contact_ids") or [])),
                "company_name": context_selected.get("company_name", ""),
                "company_domain": context_selected.get("company_domain", ""),
                "contact_email": context_selected.get("contact_email", ""),
            }.items()
            if value
        )
    context_panel = ""
    if context:
        selected_label = context_selected.get("label") or "No automatic match"
        selected_source = context.get("matched_source") or context.get("action") or "unmatched"
        audit_items = "".join(f"<li>{html.escape(str(line))}</li>" for line in list(context.get("audit_lines") or [])[:5])
        context_panel = f"""
        <div class="deck-context-panel">
          <div>
            <div class="eyebrow">HubSpot context</div>
            <strong>{html.escape(str(selected_label))}</strong>
            <p class="muted">Action: {html.escape(str(context.get("action") or "unmatched"))} · Source: {html.escape(str(selected_source))} · Confidence: {html.escape(str(context.get("confidence") or 0))}</p>
          </div>
          {f'<ul>{audit_items}</ul>' if audit_items else ''}
        </div>
        """

    recent_deck_rows_html = "".join(
        f"""
        <tr class="deck-row" data-brand="{html.escape(_brand_from_title(str(run.get("design_title") or "")))}" data-started-at="{html.escape(str(run.get("started_at") or ""))}" data-run-id="{html.escape(str(run.get("id", "")))}">
          <td data-label="Brand"><strong>{html.escape(_brand_from_title(str(run.get("design_title") or "")))}</strong></td>
          <td class="muted" data-label="Deck title">{html.escape(str(run.get("design_title") or run.get("design_id") or f"Run {run.get('id', '')}"))}</td>
          <td class="muted" data-label="HubSpot">{html.escape(str(run.get("attachment_status_label") or run.get("attachment_status") or "Unmatched"))}{f"<br><span style='font-size:11px;color:rgba(43,54,68,0.45)'>{html.escape(str(run.get('attachment_status_detail') or ''))}</span>" if str(run.get('attachment_status_detail') or '').strip() else ""}</td>
          <td class="muted deck-cell-created" data-label="Created">{html.escape(_format_dashboard_datetime(str(run.get("started_at") or "")) or "Today")}</td>
          <td class="num" data-label="Ext. views">{_ext_views(run)}</td>
          <td class="num" data-label="Int. views">{_int_views(run)}</td>
          <td class="deck-row-actions" data-label="Actions">
            {f'<a href="{html.escape(str(run.get("view_url") or ""))}?viewer=internal" target="_blank" rel="noreferrer" title="Open as internal preview (counts as Internal view)">Open</a>' if run.get("view_url") else ""}
            {f'<a href="{html.escape(str(run.get("view_url") or ""))}/story" target="_blank" rel="noreferrer" title="Open the markdown story companion to read through on a sales call">Story</a>' if run.get("view_url") else ""}
            {f'<button type="button" class="deck-url-copy" data-copy="{html.escape(str(run.get("view_url") or ""), quote=True)}" title="Copy share link to send to a prospect (counts as External view when they open it)">Copy share link</button>' if run.get("view_url") else ""}
            <button type="button" class="analytics-button" data-analytics='{html.escape(json.dumps(run.get("view_analytics") or {}))}'>Analytics</button>
            <button type="button" class="deck-delete-button" data-run-id="{html.escape(str(run.get("id", "")))}" data-deck-title="{html.escape(str(run.get("design_title") or f"Run {run.get('id', '')}"), quote=True)}" title="Delete this deck (cannot be undone)">Delete</button>
          </td>
        </tr>
        """
        for run in data.recent_deck_runs
    )

    if data.recent_deck_runs:
        recent_deck_runs_html = f"""
        <div class="deck-run-filters">
          <label class="deck-run-search-wrap">Search
            <input type="search" id="deck-filter-search" placeholder="Brand, ASIN, or design title" />
          </label>
          <label>Brand
            <select id="deck-filter-brand">
              <option value="">All brands</option>
              {brand_options_html}
            </select>
          </label>
          <label>Timeframe
            <select id="deck-filter-timeframe">
              <option value="all">All time</option>
              <option value="7">Last 7 days</option>
              <option value="30">Last 30 days</option>
              <option value="90">Last 90 days</option>
            </select>
          </label>
          <label class="deck-page-size-wrap">Per page
            <select id="deck-page-size">
              <option value="10">10</option>
              <option value="20" selected>20</option>
              <option value="50">50</option>
            </select>
          </label>
        </div>
        <div class="table-wrap deck-run-table-wrap">
          <table class="deck-run-table">
            <thead>
              <tr>
                <th class="col-brand">Brand</th>
                <th class="col-title">Deck title</th>
                <th class="col-hubspot">HubSpot</th>
                <th class="col-created">Created</th>
                <th class="num col-views">Ext. views</th>
                <th class="num col-views">Int. views</th>
                <th class="col-actions"><span class="sr-only">Actions</span></th>
              </tr>
            </thead>
            <tbody id="deck-run-tbody">
              {recent_deck_rows_html}
            </tbody>
          </table>
        </div>
        <nav class="deck-pagination" id="deck-pagination" aria-label="Past decks pagination">
          <span class="deck-pagination-status" id="deck-pagination-status">—</span>
          <div class="deck-pagination-controls" id="deck-pagination-controls" role="group" aria-label="Page navigation"></div>
        </nav>
        """
    else:
        recent_deck_runs_html = ""

    return f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>agent | Generate Sales Deck</title>
    {render_agent_favicon_links()}
    <link rel="preconnect" href="https://fonts.googleapis.com">
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Montserrat:wght@700;800&display=swap" rel="stylesheet">
    <link rel="stylesheet" href="/static/admin.css?v=2">
    <style>
      :root {{
        --dark-blue: #2B3644;
        --alt-dark-blue: #33445C;
        --light-blue: #85BBDA;
        --brown: #BFA889;
        --light-brown: #F9F7F3;
        --white: #FFFFFF;
        --text: #2B3644;
        --shadow: rgba(43, 54, 68, 0.10);
      }}
      * {{ box-sizing: border-box; }}
      body {{
        margin: 0;
        background: var(--light-brown);
        color: var(--text);
        font-family: "Inter", "Segoe UI", sans-serif;
      }}
      a {{ color: var(--dark-blue); }}
      {render_agent_nav_styles()}
      .shell {{
        /* Canonical authenticated application canvas. */
        max-width: 1320px;
        margin: 0 auto;
        padding: 28px 24px 64px;
        min-width: 0;
      }}
      .workspace {{
        background: var(--white);
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 26px;
        box-shadow: 0 18px 40px var(--shadow);
        padding: 24px;
        min-width: 0;
        max-width: 100%;
      }}
      .page-header > * {{
        min-width: 0;
      }}
      .sr-only {{
        position: absolute;
        width: 1px;
        height: 1px;
        padding: 0;
        margin: -1px;
        overflow: hidden;
        clip: rect(0, 0, 0, 0);
        white-space: nowrap;
        border: 0;
      }}
      .page-header {{
        display: grid;
        grid-template-columns: minmax(0, 1.15fr) minmax(300px, 0.85fr);
        gap: 22px;
        align-items: end;
        padding-bottom: 20px;
        border-bottom: 1px solid rgba(43, 54, 68, 0.10);
        margin-bottom: 22px;
      }}
      .eyebrow {{
        display: inline-block;
        padding: 11px 16px;
        border-radius: 6px;
        background: var(--dark-blue);
        color: var(--white);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 15px;
        line-height: 1;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        margin-bottom: 16px;
      }}
      .page-title {{
        margin: 0;
        font-family: "Montserrat", sans-serif;
        font-weight: 800;
        font-size: 52px;
        line-height: 0.96;
        letter-spacing: -0.035em;
        color: var(--dark-blue);
      }}
      .highlight {{
        color: var(--light-blue);
      }}
      .header-meta {{
        display: grid;
        gap: 12px;
      }}
      .page-copy {{
        font-weight: 300;
        font-size: 17px;
        line-height: 1.5;
        color: var(--dark-blue);
      }}
      .freshness-strip {{
        display: flex;
        flex-wrap: wrap;
        gap: 10px;
      }}
      .freshness-pill {{
        display: inline-flex;
        align-items: center;
        gap: 8px;
        padding: 10px 14px;
        border-radius: 999px;
        background: rgba(133, 187, 218, 0.16);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        font-weight: 700;
        letter-spacing: 0.03em;
        text-transform: uppercase;
      }}
      .freshness-pill strong {{
        font-size: 12px;
      }}
      .notice {{
        border-radius: 12px;
        padding: 14px 16px;
        margin-bottom: 14px;
        line-height: 1.35;
        font-weight: 300;
        font-size: 14px;
      }}
      .success {{
        background: rgba(133, 187, 218, 0.14);
        border: 1px solid rgba(133, 187, 218, 0.30);
      }}
      .warning {{
        background: rgba(191, 168, 137, 0.18);
        border: 1px solid rgba(191, 168, 137, 0.30);
      }}
      .deck-page-card {{
        background: var(--white);
        border: 2px solid rgba(43, 54, 68, 0.10);
        border-radius: 18px;
        padding: 20px 22px;
      }}
      .deck-mode-tabs {{
        display: flex;
        gap: 8px;
        margin-bottom: 20px;
      }}
      .deck-mode-tab {{
        padding: 8px 18px;
        border-radius: 999px;
        border: 2px solid rgba(43, 54, 68, 0.14);
        background: transparent;
        font-family: "Montserrat", sans-serif;
        font-weight: 600;
        font-size: 13px;
        cursor: pointer;
        color: var(--dark-blue, #2b3644);
        transition: all 0.15s;
        display: flex;
        align-items: center;
        gap: 6px;
      }}
      .deck-mode-tab.is-active {{
        background: var(--dark-blue, #2b3644);
        color: #fff;
        border-color: var(--dark-blue, #2b3644);
      }}
      .deck-mode-tab:not(.is-active):hover {{
        border-color: var(--dark-blue, #2b3644);
        background: rgba(43, 54, 68, 0.06);
      }}
      .deck-mode-tag {{
        font-size: 10px;
        font-weight: 700;
        letter-spacing: 0.06em;
        text-transform: uppercase;
        background: var(--brown);
        color: #fff;
        border-radius: 999px;
        padding: 2px 7px;
      }}
      .deck-mode-tab.is-active .deck-mode-tag {{
        background: rgba(255, 255, 255, 0.25);
      }}
      .intake-badge-green {{
        background: rgba(34, 197, 94, 0.10);
        color: rgb(21, 128, 61);
        border: 1px solid rgba(34, 197, 94, 0.25);
      }}
      .deck-page-card h2 {{
        margin: 0 0 8px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 27px;
        color: var(--dark-blue);
      }}
      .deck-page-card p {{
        margin: 0 0 16px;
        font-weight: 300;
        font-size: 16px;
        line-height: 1.45;
      }}
      .lead-form {{
        display: grid;
        gap: 14px;
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }}
      .lead-form label {{
        display: grid;
        gap: 8px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 13px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
      }}
      /* Audit redesign: grouped intake sections (target / xray / cerebro / creative) */
      .intake-form {{
        display: grid;
        grid-template-columns: 1fr;
        gap: 18px;
      }}
      .intake-section {{
        grid-column: 1 / -1;
        border: 1px solid rgba(43, 54, 68, 0.12);
        border-radius: 14px;
        padding: 20px 22px;
        margin: 0;
        background: rgba(133, 187, 218, 0.04);
        display: grid;
        grid-template-columns: 1fr 1fr;
        gap: 18px 24px;
      }}
      .intake-section > legend {{
        grid-column: 1 / -1;
        padding: 0 6px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 13px;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: var(--dark-blue);
        display: inline-flex;
        align-items: center;
        gap: 8px;
      }}
      .intake-legend-tag {{
        font-size: 11px;
        font-weight: 500;
        text-transform: none;
        letter-spacing: 0;
        color: var(--alt-dark-blue);
        opacity: 0.75;
      }}
      .intake-target {{ background: rgba(133, 187, 218, 0.08); }}
      .intake-xray {{ background: rgba(133, 187, 218, 0.05); }}
      .intake-cerebro {{ background: rgba(191, 168, 137, 0.06); }}
      .intake-creative {{ background: rgba(43, 54, 68, 0.03); }}
      .intake-label {{
        display: grid;
        gap: 6px;
        margin: 0;
        font-family: "Inter", "Segoe UI", sans-serif !important;
        font-weight: 600 !important;
        font-size: 13px !important;
        text-transform: none !important;
        letter-spacing: 0 !important;
      }}
      .intake-label-row {{
        display: flex;
        align-items: center;
        gap: 8px;
        font-weight: 600;
        font-size: 13px;
        color: var(--dark-blue);
      }}
      .intake-badge {{
        font-size: 10px;
        font-weight: 600;
        padding: 2px 8px;
        border-radius: 999px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
        background: rgba(43, 54, 68, 0.08);
        color: var(--alt-dark-blue);
      }}
      .intake-badge-required {{
        background: rgba(133, 187, 218, 0.30);
        color: var(--dark-blue);
      }}
      .intake-help {{
        font-size: 11px;
        font-weight: 400;
        color: var(--alt-dark-blue);
        line-height: 1.4;
        opacity: 0.8;
      }}
      .intake-form input[type="text"],
      .intake-form input[type="url"],
      .intake-form input[type="file"] {{
        font-size: 13px;
        padding: 10px 12px;
      }}
      /* PR40: auto-detection preview list under the unified CSV input */
      .intake-csv-preview {{
        margin-top: 8px;
        padding: 10px 12px;
        background: rgba(133, 187, 218, 0.10);
        border: 1px solid rgba(43, 54, 68, 0.14);
        border-radius: 8px;
        font-size: 12px;
      }}
      .intake-csv-preview-head {{
        margin: 0 0 6px;
        font-weight: 700;
        color: var(--dark-blue);
        font-size: 11px;
        letter-spacing: 0.06em;
        text-transform: uppercase;
      }}
      .intake-csv-preview-list {{
        list-style: none;
        margin: 0;
        padding: 0;
        display: flex;
        flex-direction: column;
        gap: 4px;
      }}
      .intake-csv-preview-item {{
        display: flex;
        justify-content: space-between;
        gap: 12px;
        padding: 4px 6px;
        border-radius: 6px;
        background: rgba(255, 255, 255, 0.5);
      }}
      .intake-csv-preview-item .n {{
        font-weight: 600;
        color: var(--dark-blue);
        word-break: break-all;
      }}
      .intake-csv-preview-item .k {{
        color: var(--alt-dark-blue);
        white-space: nowrap;
      }}
      .intake-csv-preview-item.is-unknown {{
        background: rgba(255, 200, 80, 0.18);
      }}
      @media (max-width: 768px) {{
        .intake-section {{
          grid-template-columns: 1fr;
        }}
      }}
      .lead-form input,
      .lead-form textarea {{
        width: 100%;
        padding: 16px 18px;
        border-radius: 10px;
        border: 2px solid rgba(43, 54, 68, 0.16);
        background: var(--white);
        font-family: "Inter", "Segoe UI", sans-serif;
        font-weight: 300;
        font-size: 15px;
        color: var(--dark-blue);
      }}
      .lead-form textarea {{
        min-height: 180px;
        resize: vertical;
      }}
      .lead-form input[type="file"] {{
        padding: 14px 16px;
      }}
      .lead-form .lead-submit,
      .lead-form .full-width {{
        grid-column: 1 / -1;
      }}
      .lead-form .lead-submit {{
        display: flex;
        align-items: end;
        gap: 12px;
        flex-wrap: wrap;
      }}
      .lead-form button {{
        width: auto;
        border: 0;
        border-radius: 999px;
        padding: 13px 22px;
        background: var(--light-blue);
        color: var(--white);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 16px;
        cursor: pointer;
      }}
      .lead-form button:hover {{
        background: var(--dark-blue);
      }}
      .lead-form button:active {{
        transform: translateY(1px);
      }}
      .lead-form button[disabled] {{
        opacity: 0.68;
        background: var(--brown);
        cursor: wait;
      }}
      .lead-form button[disabled]:hover {{
        background: var(--brown);
      }}
      .lead-form input:focus,
      .lead-form textarea:focus {{
        outline: none;
        border-color: var(--light-blue);
      }}
      /* Keyboard-focus visibility for every interactive control on the page. */
      .lead-form button:focus-visible,
      .lead-form input:focus-visible,
      .lead-form textarea:focus-visible,
      .deck-mode-tab:focus-visible,
      .deck-row-actions a:focus-visible,
      .deck-row-actions button:focus-visible,
      .deck-run-filters input:focus-visible,
      .deck-run-filters select:focus-visible {{
        outline: 2px solid var(--light-blue);
        outline-offset: 2px;
      }}
      .offer-toggle-group {{
        grid-column: 1 / -1;
        display: grid;
        gap: 12px;
        padding: 16px 18px;
        border-radius: 12px;
        border: 2px solid rgba(43, 54, 68, 0.12);
        background: rgba(191, 168, 137, 0.08);
      }}
      .offer-builder {{
        display: grid;
        gap: 14px;
      }}
      .offer-builder-head {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        flex-wrap: wrap;
      }}
      .offer-builder-head p {{
        margin: 0;
        color: var(--alt-dark-blue);
      }}
      .offer-builder-actions {{
        display: flex;
        gap: 10px;
        flex-wrap: wrap;
      }}
      .offer-builder-actions button {{
        border: 0;
        border-radius: 999px;
        padding: 10px 14px;
        background: rgba(43, 54, 68, 0.10);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        cursor: pointer;
      }}
      .offer-editor-list {{
        display: grid;
        gap: 14px;
      }}
      .offer-editor {{
        display: grid;
        gap: 14px;
        padding: 16px;
        border-radius: 12px;
        border: 1px solid rgba(43, 54, 68, 0.12);
        background: rgba(255, 255, 255, 0.8);
      }}
      .offer-editor-top {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        flex-wrap: wrap;
      }}
      .offer-editor-toggle {{
        border: 0;
        background: transparent;
        padding: 0;
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 15px;
        font-weight: 700;
        cursor: pointer;
        display: inline-flex;
        align-items: center;
        gap: 8px;
      }}
      .offer-editor-toggle::after {{
        content: "▾";
        font-size: 12px;
      }}
      .offer-editor-toggle[aria-expanded="true"]::after {{
        content: "▴";
      }}
      .offer-editor-body[hidden] {{
        display: none;
      }}
      .offer-editor-grid {{
        display: grid;
        grid-template-columns: repeat(3, minmax(0, 1fr));
        gap: 12px;
      }}
      .offer-editor-grid .full-width {{
        grid-column: 1 / -1;
      }}
      .checkbox-label {{
        display: inline-flex;
        align-items: center;
        gap: 10px;
        font-family: "Inter", "Segoe UI", sans-serif;
        font-weight: 300;
        font-size: 15px;
        text-transform: none;
        letter-spacing: 0;
      }}
      .checkbox-label input {{
        width: auto;
        margin: 0;
        padding: 0;
      }}
      .toggle-switch {{
        position: relative;
        width: 46px;
        height: 26px;
        display: inline-flex;
        align-items: center;
      }}
      .toggle-switch input {{
        position: absolute;
        inset: 0;
        opacity: 0;
      }}
      .toggle-switch span {{
        width: 46px;
        height: 26px;
        border-radius: 999px;
        background: rgba(43, 54, 68, 0.16);
        position: relative;
        transition: background 120ms ease;
      }}
      .toggle-switch span::after {{
        content: "";
        position: absolute;
        width: 20px;
        height: 20px;
        border-radius: 999px;
        background: var(--white);
        top: 3px;
        left: 3px;
        box-shadow: 0 3px 6px rgba(43, 54, 68, 0.18);
        transition: transform 120ms ease;
      }}
      .toggle-switch input:checked + span {{
        background: var(--light-blue);
      }}
      .toggle-switch input:checked + span::after {{
        transform: translateX(20px);
      }}
      .draft-help {{
        margin-top: 14px;
        color: rgba(43, 54, 68, 0.78);
        font-size: 14px;
        line-height: 1.45;
      }}
      .status-line {{
        margin-top: 14px;
        font-weight: 300;
        font-size: 14px;
        color: var(--dark-blue);
      }}
      .deck-run-list {{
        display: grid;
        gap: 12px;
        margin-top: 18px;
      }}
      /* Audit item 2c: filterable past-decks table.
         Search is the first control, then brand. */
      .deck-page-card,
      .deck-run-list {{
        min-width: 0;
        max-width: 100%;
      }}
      .deck-run-filters {{
        display: flex;
        gap: 12px 16px;
        flex-wrap: wrap;
        margin: 18px 0 10px;
        align-items: end;
        width: 100%;
      }}
      .deck-run-filters label {{
        display: grid;
        gap: 4px;
        font-size: 12px;
        font-weight: 600;
        color: var(--dark-blue);
        min-width: 0;
        flex: 1 1 140px;
      }}
      .deck-run-filters .deck-run-search-wrap {{
        flex: 1 1 240px;
      }}
      .deck-run-filters select,
      .deck-run-filters input {{
        width: 100%;
        min-width: 0;
        max-width: 100%;
        min-height: 42px;
        padding: 8px 10px;
        font-size: 13px;
        border: 1px solid rgba(43, 54, 68, 0.18);
        border-radius: 10px;
        background: white;
        color: var(--dark-blue);
      }}
      .deck-run-table-wrap {{
        /* Desktop: the table fits the card, and overflow stays visible so
           the sticky header still anchors to the page. Narrow screens switch
           to stacked rows in the media query below. */
        max-width: 100%;
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 10px;
      }}
      .deck-page-size-wrap select {{
        min-width: 80px;
      }}
      .deck-pagination {{
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 12px;
        margin-top: 14px;
        padding: 10px 4px 0;
        flex-wrap: wrap;
      }}
      .deck-pagination-status {{
        font-size: 12px;
        color: rgba(43, 54, 68, 0.68);
        font-variant-numeric: tabular-nums;
      }}
      .deck-pagination-controls {{
        display: flex;
        align-items: center;
        gap: 4px;
        flex-wrap: wrap;
      }}
      .deck-pagination-controls button {{
        min-width: 32px;
        height: 30px;
        padding: 0 10px;
        font-size: 12px;
        font-variant-numeric: tabular-nums;
        border: 1px solid rgba(43, 54, 68, 0.20);
        background: white;
        color: var(--dark-blue);
        border-radius: 6px;
        cursor: pointer;
      }}
      .deck-pagination-controls button[disabled] {{
        opacity: 0.4;
        cursor: not-allowed;
      }}
      .deck-pagination-controls button.is-current {{
        background: var(--dark-blue);
        color: white;
        border-color: var(--dark-blue);
        font-weight: 700;
      }}
      .deck-pagination-controls .deck-pagination-ellipsis {{
        padding: 0 4px;
        color: rgba(43, 54, 68, 0.68);
        font-size: 12px;
      }}
      .deck-run-table {{
        width: 100%;
        table-layout: fixed;
        border-collapse: collapse;
        font-size: 13px;
      }}
      .deck-run-table .col-brand {{ width: 14%; }}
      .deck-run-table .col-title {{ width: 22%; }}
      .deck-run-table .col-hubspot {{ width: 16%; }}
      .deck-run-table .col-created {{ width: 14%; }}
      .deck-run-table .col-views {{ width: 8%; }}
      .deck-run-table .col-actions {{ width: 18%; }}
      .deck-run-table thead th {{
        position: sticky;
        top: 0;
        background: rgba(133, 187, 218, 0.18);
        text-align: left;
        font-size: 11px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
        padding: 8px 12px;
        color: var(--dark-blue);
        border-bottom: 1px solid rgba(43, 54, 68, 0.10);
      }}
      .deck-run-table tbody td {{
        /* PR52: bumped padding 8 → 12 vertical for breathing room. */
        padding: 12px 14px;
        border-bottom: 1px solid rgba(43, 54, 68, 0.06);
        vertical-align: middle;
        overflow-wrap: anywhere;
        min-width: 0;
      }}
      /* PR52: zebra striping for scanability. */
      .deck-run-table tbody tr:nth-child(even) td {{
        background: rgba(43, 54, 68, 0.025);
      }}
      .deck-run-table tbody tr:hover td {{
        background: rgba(133, 187, 218, 0.10);
      }}
      .deck-run-table .num {{
        text-align: right;
        font-variant-numeric: tabular-nums;
        white-space: nowrap;
      }}
      .deck-run-table .col-views,
      .deck-run-table td.num {{
        white-space: nowrap;
      }}
      .deck-run-caption {{
        font-size: 11px;
        color: rgba(43, 54, 68, 0.68);
        margin: 0 0 6px 4px;
        letter-spacing: 0.02em;
        text-transform: uppercase;
      }}
      .deck-row-actions {{
        display: flex;
        gap: 6px;
        justify-content: flex-end;
        flex-wrap: wrap;
      }}
      .deck-row-actions a,
      .deck-row-actions button {{
        font-size: 12px;
        padding: 4px 10px;
        border-radius: 999px;
        text-decoration: none;
        border: 1px solid rgba(43, 54, 68, 0.20);
        background: white;
        color: var(--dark-blue);
        cursor: pointer;
        white-space: nowrap;
      }}
      .deck-row-actions a {{
        background: var(--dark-blue);
        color: white;
        border-color: var(--dark-blue);
      }}
      .deck-row-actions a:hover {{
        filter: brightness(1.18);
      }}
      .deck-row-actions button:not(.deck-delete-button):hover {{
        background: rgba(43, 54, 68, 0.06);
        border-color: rgba(43, 54, 68, 0.35);
      }}
      .deck-run-list .empty {{
        margin: 24px 0;
        text-align: center;
        color: rgba(43, 54, 68, 0.68);
        font-size: 14px;
        padding: 28px 16px;
        border: 1px dashed rgba(43, 54, 68, 0.20);
        border-radius: 12px;
      }}
      /* PR52: destructive action — red border, red text, hover fills. */
      .deck-row-actions .deck-delete-button {{
        color: #b53a2e;
        border-color: rgba(181, 58, 46, 0.45);
        background: white;
      }}
      .deck-row-actions .deck-delete-button:hover {{
        background: #b53a2e;
        color: white;
        border-color: #b53a2e;
      }}
      /* Confirm-delete modal. */
      .deck-confirm-backdrop {{
        position: fixed;
        inset: 0;
        background: rgba(15, 22, 36, 0.55);
        display: flex;
        align-items: center;
        justify-content: center;
        z-index: 9999;
        padding: 20px;
      }}
      .deck-confirm-modal {{
        background: white;
        border-radius: 14px;
        padding: 24px 26px;
        max-width: 440px;
        width: 100%;
        box-shadow: 0 20px 60px rgba(0, 0, 0, 0.25);
      }}
      .deck-confirm-modal h3 {{
        margin: 0 0 8px;
        font-size: 18px;
        color: var(--dark-blue);
      }}
      .deck-confirm-modal p {{
        margin: 0 0 18px;
        font-size: 14px;
        line-height: 1.5;
        color: rgba(43, 54, 68, 0.68);
      }}
      .deck-confirm-modal .deck-confirm-deck-name {{
        font-weight: 700;
        color: var(--dark-blue);
      }}
      .deck-confirm-actions {{
        display: flex;
        justify-content: flex-end;
        gap: 10px;
      }}
      .deck-confirm-actions button {{
        font-size: 13px;
        padding: 8px 16px;
        border-radius: 8px;
        cursor: pointer;
        border: 1px solid rgba(43, 54, 68, 0.20);
        background: white;
        color: var(--dark-blue);
        font-weight: 600;
      }}
      .deck-confirm-actions .deck-confirm-yes {{
        background: #b53a2e;
        border-color: #b53a2e;
        color: white;
      }}
      .deck-confirm-actions .deck-confirm-yes:hover {{
        background: #962f25;
        border-color: #962f25;
      }}
      .deck-confirm-actions button[disabled] {{
        opacity: 0.6;
        cursor: not-allowed;
      }}
      /* Audit redesign: success card after Generate Deck completes,
         shows internal-preview + share-link URLs explicitly with Copy
         buttons. Per-row Copy share link button uses the same affordance. */
      .deck-success-card {{
        margin-top: 14px;
        padding: 16px 18px;
        border: 1px solid rgba(133, 187, 218, 0.5);
        border-radius: 12px;
        background: rgba(133, 187, 218, 0.10);
        display: grid;
        gap: 14px;
      }}
      .deck-success-head {{
        display: flex;
        justify-content: space-between;
        gap: 12px;
        align-items: baseline;
        flex-wrap: wrap;
      }}
      .deck-success-row {{
        display: grid;
        gap: 6px;
      }}
      .deck-success-row > label {{
        font-size: 11px;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.04em;
        color: var(--dark-blue);
      }}
      .deck-url-group {{
        display: flex;
        gap: 8px;
        align-items: stretch;
      }}
      .deck-url-group input {{
        flex: 1;
        min-width: 0;
        padding: 8px 10px;
        font-size: 12px;
        font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
        background: white;
        border: 1px solid rgba(43, 54, 68, 0.16);
        border-radius: 8px;
        color: var(--dark-blue);
      }}
      .deck-url-group button,
      .deck-url-group a {{
        padding: 8px 14px;
        font-size: 12px;
        border-radius: 8px;
        border: 1px solid rgba(43, 54, 68, 0.20);
        background: white;
        color: var(--dark-blue);
        cursor: pointer;
        text-decoration: none;
        white-space: nowrap;
        font-weight: 600;
      }}
      .deck-url-group a {{
        background: var(--dark-blue);
        color: white;
        border-color: var(--dark-blue);
      }}
      .deck-run-item {{
        display: flex;
        justify-content: space-between;
        gap: 16px;
        padding: 16px;
        border-radius: 12px;
        border: 1px solid rgba(43, 54, 68, 0.10);
        background: rgba(43, 54, 68, 0.03);
      }}
      .deck-run-item strong {{
        display: block;
        margin-bottom: 4px;
      }}
      .muted {{
        color: rgba(43, 54, 68, 0.68);
      }}
      .deck-run-links {{
        display: flex;
        align-items: flex-start;
        gap: 10px;
        flex-wrap: wrap;
      }}
      .deck-run-links a,
      .deck-run-links button {{
        border: 0;
        border-radius: 999px;
        padding: 10px 14px;
        background: rgba(43, 54, 68, 0.10);
        color: var(--dark-blue);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        text-decoration: none;
        cursor: pointer;
      }}
      .analytics-modal {{
        position: fixed;
        inset: 0;
        display: none;
        align-items: center;
        justify-content: center;
        padding: 24px;
        background: rgba(43, 54, 68, 0.45);
        z-index: 60;
      }}
      .analytics-modal.is-visible {{
        display: flex;
      }}
      .analytics-dialog {{
        width: min(920px, 100%);
        max-height: 88vh;
        overflow: auto;
        background: var(--white);
        border-radius: 20px;
        padding: 24px;
        box-shadow: 0 24px 60px rgba(43, 54, 68, 0.26);
      }}
      .analytics-head {{
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 12px;
        margin-bottom: 18px;
      }}
      .analytics-head h3 {{
        margin: 0;
      }}
      .analytics-head button {{
        border: 0;
        background: transparent;
        font-size: 28px;
        line-height: 1;
        cursor: pointer;
      }}
      .analytics-grid {{
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        gap: 14px;
        margin-bottom: 16px;
      }}
      .analytics-card {{
        border: 1px solid rgba(43, 54, 68, 0.10);
        border-radius: 14px;
        padding: 16px;
      }}
      .analytics-tabs {{
        display: flex;
        flex-wrap: wrap;
        gap: 10px;
        margin-bottom: 16px;
      }}
      .analytics-tabs button {{
        border: 0;
        border-radius: 999px;
        padding: 10px 14px;
        background: rgba(43, 54, 68, 0.10);
        cursor: pointer;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
      }}
      .analytics-tabs button.is-active {{
        background: var(--dark-blue);
        color: var(--white);
      }}
      @media (max-width: 960px) {{
        .page-header,
        .lead-form,
        .offer-editor-grid,
        .analytics-grid {{
          grid-template-columns: 1fr;
        }}
        .topbar-inner {{
          flex-wrap: wrap;
        }}
        .brandmark {{
          font-size: 34px;
        }}
        .page-title {{
          font-size: 36px;
        }}
        .shell {{
          padding-left: 16px;
          padding-right: 16px;
        }}
        .workspace {{
          padding: 16px;
          border-radius: 16px;
        }}
      }}
      /* Narrow screens: each deck is a stacked card so the page does not
         scroll sideways. Labels come from data-label on each cell. */
      @media (max-width: 800px) {{
        .deck-run-table-wrap {{
          border: 0;
          background: transparent;
        }}
        .deck-run-table {{
          table-layout: auto;
        }}
        .deck-run-table thead {{
          display: none;
        }}
        .deck-run-table,
        .deck-run-table tbody,
        .deck-run-table tr,
        .deck-run-table td {{
          display: block;
          width: auto;
        }}
        .deck-run-table tr[hidden] {{
          display: none !important;
        }}
        .deck-run-table tbody tr {{
          margin: 0 0 12px;
          padding: 12px 14px;
          border: 1px solid rgba(43, 54, 68, 0.10);
          border-radius: 16px;
          background: var(--white);
        }}
        .deck-run-table tbody tr:nth-child(even) td,
        .deck-run-table tbody tr:hover td {{
          background: transparent;
        }}
        .deck-run-table tbody td {{
          display: grid;
          grid-template-columns: 108px minmax(0, 1fr);
          gap: 8px;
          align-items: start;
          padding: 6px 0;
          border: 0;
          white-space: normal;
        }}
        .deck-run-table tbody td::before {{
          content: attr(data-label);
          font-size: 11px;
          font-weight: 700;
          letter-spacing: 0.04em;
          text-transform: uppercase;
          color: rgba(43, 54, 68, 0.68);
        }}
        .deck-run-table td.num {{
          text-align: left;
        }}
        .deck-run-table td.deck-row-actions {{
          display: flex;
          flex-wrap: wrap;
          justify-content: flex-start;
          padding-top: 8px;
        }}
        .deck-run-table td.deck-row-actions::before {{
          content: none;
        }}
      }}
    </style>
  </head>
  <body>
    {render_agent_nav("sales_decks", sales_section="sales_decks", user=user)}
    <div id="agent-main-content" class="shell app-container app-page" role="main">
      <div class="workspace">
        <section class="page-header">
          <div>
            <div class="eyebrow">Agent dashboard</div>
            <h1 class="page-title">Generate <span class="highlight">Sales Deck</span>.</h1>
          </div>
          <div class="header-meta">
            <div class="page-copy">
              Build the prospect deck outside the daily queue so the sales workflow stays focused on owner action.
            </div>
            <div class="freshness-strip">
              <div class="freshness-pill">Updated <strong>{html.escape(latest_sync)}</strong></div>
              <div class="freshness-pill">Recent runs <strong>{len(data.recent_deck_runs)}</strong></div>
            </div>
          </div>
        </section>

        <section class="deck-page-card">
          <h2>Sales assets</h2>
          <p>Drop a single ASIN for instant auto-generated decks, or upload Helium 10 CSVs for full control. Case studies and the service-offering section are embedded automatically.</p>
          {deck_ready_notice}
          {context_panel}

          <div class="deck-mode-tabs" id="deck-mode-tabs">
            <button type="button" class="deck-mode-tab is-active" data-mode="digital_shelf" id="tab-digital-shelf">
              ⚡ Digital Shelf <span class="deck-mode-tag">Auto</span>
            </button>
            <button type="button" class="deck-mode-tab" data-mode="manual" id="tab-manual">
              Manual (Helium 10 CSVs)
            </button>
          </div>

          <!-- Digital Shelf form -->
          <form class="lead-form intake-form" id="deck-digital-shelf-form">
            {context_hidden}
            <fieldset class="intake-section intake-target">
              <legend>1. Target product</legend>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Amazon ASIN or URL</span>
                  <span class="intake-badge intake-badge-green">Auto-discovers competitors</span>
                </span>
                <input type="text" name="asin_or_url" id="ds-asin-input" placeholder="B09XXXXX or https://www.amazon.com/dp/B09XXXXX" autocomplete="off" required />
                <small class="intake-help">Paste any Amazon product ASIN or URL. The system fetches the top competitors from the same BSR category automatically — no Helium 10 CSV required. Revenue figures are estimated from BSR.</small>
              </label>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Category label</span>
                  <span class="intake-badge">Optional</span>
                </span>
                <input type="text" name="category_label" placeholder="e.g. fat burner supplement, weight loss" />
              </label>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Deck template</span>
                  <span class="intake-badge">Optional</span>
                </span>
                <select name="template_version">
                  <option value="agency_v1" selected>Agency strategy deck (default)</option>
                  <option value="intelligence_v2">Anata Intelligence (v2)</option>
                </select>
              </label>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Brand website</span>
                  <span class="intake-badge">Optional</span>
                </span>
                <input type="text" name="brand_website" placeholder="mojibrands.com" />
              </label>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Mockup URL</span>
                  <span class="intake-badge">Optional</span>
                </span>
                <input type="url" name="creative_mockup_url" placeholder="https://www.canva.com/design/..." />
              </label>
            </fieldset>

            <fieldset class="offer-toggle-group">
              <legend>Proposed offers</legend>
              <label class="checkbox-label">
                <span>Include proposed offers slide</span>
                <span class="toggle-switch"><input type="checkbox" id="ds-include-offers" checked /><span aria-hidden="true"></span></span>
              </label>
              <div class="offer-builder">
                <div class="offer-builder-head">
                  <p>Edit the offer cards directly. These values feed the deck as written here.</p>
                  <div class="offer-builder-actions">
                    <button type="button" id="ds-add-offer">ADD OFFER</button>
                  </div>
                </div>
                <div class="offer-editor-list" id="ds-offer-list"></div>
              </div>
            </fieldset>

            <fieldset class="offer-toggle-group">
              <legend>Growth plan</legend>
              <label class="checkbox-label">
                <span>Include growth plan slide</span>
                <span class="toggle-switch"><input type="checkbox" id="ds-include-growth" name="include_growth_plan" value="true" checked /><span aria-hidden="true"></span></span>
              </label>
              <details id="ds-growth-inputs" style="margin-top: 12px;">
                <summary style="cursor: pointer; font-weight: 600;">Growth plan inputs (defaults shown)</summary>
                <div style="display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px 16px; margin-top: 12px;">
                  <label>Conversion rate (%) <input type="number" name="growth_cvr_pct" value="15" step="0.1" min="0.1" max="100" /></label>
                  <label>Goal monthly sessions <input type="number" name="growth_goal_sessions" placeholder="auto from top-3 avg" min="0" /></label>
                  <label>Verified target price / AOV ($) <input type="number" name="growth_aov" placeholder="overrides scraped target price" step="0.01" min="0" /></label>
                  <label>Target TACOS (%) <input type="number" name="growth_tacos_target_pct" value="15" step="0.1" min="0.1" max="100" /></label>
                  <label>Goal multiplier <input type="number" name="growth_goal_multiplier" value="3" step="0.1" min="1" /></label>
                </div>
                <p style="margin-top: 12px; font-weight: 600;">Channel mix (must sum to 100)</p>
                <div style="display: grid; grid-template-columns: repeat(5, 1fr); gap: 8px;">
                  <label>Organic % <input type="number" name="growth_mix_organic" value="30" step="1" min="0" max="100" /></label>
                  <label>On-channel % <input type="number" name="growth_mix_on_channel_paid" value="25" step="1" min="0" max="100" /></label>
                  <label>Off-channel % <input type="number" name="growth_mix_off_channel_paid" value="20" step="1" min="0" max="100" /></label>
                  <label>Affiliate % <input type="number" name="growth_mix_affiliate" value="15" step="1" min="0" max="100" /></label>
                  <label>Retargeting % <input type="number" name="growth_mix_retargeting" value="10" step="1" min="0" max="100" /></label>
                </div>
              </details>
            </fieldset>

            <div class="lead-submit">
              <button type="submit" id="ds-submit-button">GENERATE DECK</button>
            </div>
          </form>

          <!-- Manual CSV form -->
          <form class="lead-form intake-form" id="deck-generator-form" style="display:none;">
            {context_hidden}
            <fieldset class="intake-section intake-target">
              <legend>1. Target product</legend>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Product URL or ASIN</span>
                  <span class="intake-badge">Optional if Target Xray uploaded</span>
                </span>
                <input type="text" name="target_product_input" placeholder="Amazon ASIN/URL, Shopify product URL — or leave blank if you upload a Target Xray CSV below" />
                <small class="intake-help">Amazon: image, title, brand, price, BSR, rating, reviews auto-pull from the Amazon page. Shopify: title, vendor, price, image, description pull from <code>/products/&lt;handle&gt;.json</code> — competitor Xray becomes optional in DTC mode. <strong>Leave blank</strong> when you upload a target Xray CSV — the ASIN is read directly from the file.</small>
              </label>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Category label</span>
                  <span class="intake-badge">Optional · auto-detected</span>
                </span>
                <input type="text" name="category_label" placeholder="e.g. fat burner supplement, weight loss" />
                <small class="intake-help">
                  Broad category language used in the deck title and section headers (e.g. <em>fat burner supplement</em>, <em>weight loss</em>). Comma-separate multiple buckets to widen the keyword-relevance filter. Leave blank to auto-derive from the keyword/cerebro report (when the seed keyword is a competitor brand like <em>hydroxycut</em>, the system falls back to the most common non-brand category phrase).
                </small>
              </label>
            </fieldset>

            <fieldset class="intake-section intake-xray">
              <legend>2. Helium 10 — drop all CSVs here</legend>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>All Helium 10 CSVs</span>
                  <span class="intake-badge">Auto-detected</span>
                </span>
                <input type="file" name="csv_files" id="deck-csv-files" accept=".csv,text/csv" multiple />
                <small class="intake-help">
                  Drag in any combination of <strong>Xray</strong> (target = single row, competitors = multi-row), <strong>Magnet/Keyword</strong>, <strong>Cerebro</strong>, and <strong>Word Frequency</strong> CSVs. The server reads each file's headers and routes it automatically — no need to match each input to a slot. Detection result appears in the deck's warnings list after generate.
                </small>
                <div id="deck-csv-preview" class="intake-csv-preview" hidden></div>
              </label>
            </fieldset>

            <fieldset class="intake-section intake-creative">
              <legend>3. Creative reference <span class="intake-legend-tag">optional</span></legend>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Mockup URL</span>
                </span>
                <input type="url" name="creative_mockup_url" placeholder="https://www.canva.com/design/..." />
              </label>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Case study link</span>
                  <span class="intake-badge">Optional</span>
                </span>
                <input type="url" name="case_study_url" placeholder="https://anatainc.com/case-studies/..." />
                <small class="intake-help">Shown on the Case studies slide as the case study picked for this brand.</small>
              </label>
              <label class="intake-label">
                <span class="intake-label-row">
                  <span>Deck template</span>
                  <span class="intake-badge">Optional</span>
                </span>
                <select name="template_version">
                  <option value="agency_v1" selected>Agency strategy deck (default)</option>
                  <option value="intelligence_v2">Anata Intelligence (v2)</option>
                </select>
              </label>
            </fieldset>
            <fieldset class="offer-toggle-group">
              <legend>Proposed offers</legend>
              <label class="checkbox-label">
                <span>Include proposed offers slide</span>
                <span class="toggle-switch"><input type="checkbox" id="deck-include-plan" name="include_recommended_plan" value="true" checked /><span aria-hidden="true"></span></span>
              </label>
              <div class="offer-builder">
                <div class="offer-builder-head">
                  <p>Edit the offer cards directly. These values feed the deck as written here.</p>
                  <div class="offer-builder-actions">
                    <button type="button" id="deck-add-offer">ADD OFFER</button>
                  </div>
                </div>
                <input type="hidden" name="offer_payload_json" id="deck-offer-payload-json" value="" />
                <div class="offer-editor-list" id="deck-offer-list">
                  <div class="offer-editor" data-offer-index="0" data-cta-text="Schedule kickoff">
                    <div class="offer-editor-top">
                      <button type="button" class="offer-editor-toggle" aria-expanded="false">DFY</button>
                      <label class="checkbox-label"><span>Include</span><span class="toggle-switch"><input type="checkbox" class="offer-enabled" checked /><span aria-hidden="true"></span></span></label>
                    </div>
                    <div class="offer-editor-body" hidden>
                      <div class="offer-editor-grid">
                        <label class="full-width">
                          Offer title
                          <input type="text" class="offer-title" value="DFY" />
                        </label>
                        <label class="full-width">
                          Description
                          <textarea class="offer-description">Our full agency service. Anata manages your Amazon marketing and operations, including creative, listing support, and advertising management.</textarea>
                        </label>
                        <label>
                          Price
                          <input type="text" class="offer-price" value="$3,000" />
                        </label>
                        <label>
                          Price label
                          <input type="text" class="offer-price-label" value="Monthly retainer fee" />
                        </label>
                        <label>
                          Commission
                          <input type="text" class="offer-commission" value="5%" />
                        </label>
                        <label>
                          Commission label
                          <input type="text" class="offer-commission-label" value="Commission on growth" />
                        </label>
                        <label>
                          Baseline
                          <input type="text" class="offer-baseline" value="$10,000" />
                        </label>
                        <label>
                          Baseline label
                          <input type="text" class="offer-baseline-label" value="Commission baseline" />
                        </label>
                        <label class="full-width">
                          Bonus / note
                          <input type="text" class="offer-bonus" value="+TikTok Shop Support" />
                        </label>
                      </div>
                    </div>
                  </div>
                  <div class="offer-editor" data-offer-index="1" data-term="To confirm" data-cta-text="Discuss platform signup">
                    <div class="offer-editor-top">
                      <button type="button" class="offer-editor-toggle" aria-expanded="false">DYI</button>
                      <label class="checkbox-label"><span>Include</span><span class="toggle-switch"><input type="checkbox" class="offer-enabled" checked /><span aria-hidden="true"></span></span></label>
                    </div>
                    <div class="offer-editor-body" hidden>
                      <div class="offer-editor-grid">
                        <label class="full-width">
                          Offer title
                          <input type="text" class="offer-title" value="DYI" />
                        </label>
                        <label class="full-width">
                          Description
                          <textarea class="offer-description">Use the platform we use to manage your marketing and operations. Anata onboards your team, then you manage day-to-day execution yourself.</textarea>
                        </label>
                        <label>
                          Subscription price
                          <input type="text" class="offer-price" value="To confirm" />
                        </label>
                        <label>
                          Price label
                          <input type="text" class="offer-price-label" value="Platform subscription" />
                        </label>
                        <label>
                          Onboarding fee
                          <input type="text" class="offer-commission" value="To confirm" />
                        </label>
                        <label>
                          Onboarding fee label
                          <input type="text" class="offer-commission-label" value="Onboarding fee" />
                        </label>
                        <label>
                          Execution owner
                          <input type="text" class="offer-baseline" value="Your team" />
                        </label>
                        <label>
                          Execution owner label
                          <input type="text" class="offer-baseline-label" value="Execution owner" />
                        </label>
                        <label class="full-width">
                          Bonus / note
                          <input type="text" class="offer-bonus" value="Anata-led onboarding" />
                        </label>
                      </div>
                    </div>
                  </div>
                </div>
              </div>
            </fieldset>
            <fieldset class="offer-toggle-group" id="deck-growth-fieldset">
              <legend>Growth plan synopsis</legend>
              <label class="checkbox-label">
                <span>Include growth plan slide (Closing the sessions gap)</span>
                <span class="toggle-switch"><input type="checkbox" id="deck-include-growth" name="include_growth_plan" value="true" checked /><span aria-hidden="true"></span></span>
              </label>
              <details id="deck-growth-inputs" style="margin-top: 12px;">
                <summary style="cursor: pointer; font-weight: 600;">Growth plan inputs (defaults shown; override per deck)</summary>
                <div style="display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px 16px; margin-top: 12px;">
                  <label>Conversion rate (%) <input type="number" name="growth_cvr_pct" value="15" step="0.1" min="0.1" max="100" /></label>
                  <label>Goal monthly sessions <input type="number" name="growth_goal_sessions" placeholder="auto from top-3 avg" min="0" /></label>
                  <label>Verified target price / AOV ($) <input type="number" name="growth_aov" placeholder="overrides scraped target price" step="0.01" min="0" /></label>
                  <label>Target TACOS (%) <input type="number" name="growth_tacos_target_pct" value="15" step="0.1" min="0.1" max="100" /></label>
                  <label>Goal multiplier (if no goal set) <input type="number" name="growth_goal_multiplier" value="3" step="0.1" min="1" /></label>
                </div>
                <p style="margin-top: 12px; font-weight: 600;">Channel mix (must sum to 100)</p>
                <div style="display: grid; grid-template-columns: repeat(5, 1fr); gap: 8px;">
                  <label>Organic % <input type="number" name="growth_mix_organic" value="30" step="1" min="0" max="100" /></label>
                  <label>On-channel % <input type="number" name="growth_mix_on_channel_paid" value="25" step="1" min="0" max="100" /></label>
                  <label>Off-channel % <input type="number" name="growth_mix_off_channel_paid" value="20" step="1" min="0" max="100" /></label>
                  <label>Affiliate % <input type="number" name="growth_mix_affiliate" value="15" step="1" min="0" max="100" /></label>
                  <label>Retargeting % <input type="number" name="growth_mix_retargeting" value="10" step="1" min="0" max="100" /></label>
                </div>
                <p style="margin-top: 12px; font-weight: 600;">Channel cost defaults</p>
                <div style="display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px 16px;">
                  <label>On-channel paid CPC ($) <input type="number" name="growth_on_channel_cpc" value="3.00" step="0.01" min="0" /></label>
                  <label>Off-channel paid CPC ($) <input type="number" name="growth_off_channel_cpc" value="0.15" step="0.01" min="0" /></label>
                  <label>DSP prospecting CPM ($) <input type="number" name="growth_dsp_prospecting_cpm" value="10" step="0.5" min="0" /></label>
                  <label>DSP retargeting CPM ($) <input type="number" name="growth_dsp_retargeting_cpm" value="13" step="0.5" min="0" /></label>
                  <label>Retargeting CTR (%) <input type="number" name="growth_retargeting_ctr_pct" value="1.26" step="0.01" min="0" /></label>
                </div>
                <p style="margin-top: 12px; font-weight: 600;">Affiliate sub-model</p>
                <div style="display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px 16px;">
                  <label>Videos per month <input type="number" name="growth_videos_per_month" value="8" step="1" min="0" /></label>
                  <label>Avg impressions per video <input type="number" name="growth_avg_impressions_per_video" value="50000" step="1000" min="0" /></label>
                  <label>Shoppable creator CTR (%) <input type="number" name="growth_shoppable_ctr_pct" value="2" step="0.1" min="0" /></label>
                  <label>TikTok Shop platform commission (%) <input type="number" name="growth_tiktok_platform_commission_pct" value="7" step="0.5" min="0" /></label>
                  <label>Creator commission (%) <input type="number" name="growth_creator_commission_pct" value="13" step="0.5" min="0" /></label>
                  <label>Hybrid flat fee per video ($) <input type="number" name="growth_hybrid_flat_fee_per_video" value="0" step="50" min="0" /></label>
                  <label><strong>COGS per unit ($)</strong> <input type="number" name="growth_cogs_per_unit" placeholder="REQUIRED if affiliate mix > 0" step="0.01" min="0" /></label>
                  <label><strong>Shipping per unit ($)</strong> <input type="number" name="growth_shipping_per_unit" placeholder="REQUIRED if affiliate mix > 0" step="0.01" min="0" /></label>
                </div>
                <p style="margin-top: 12px; font-weight: 600;">Retargeting sub-model</p>
                <div style="display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px 16px;">
                  <label>Audience eligibility window (days) <input type="number" name="growth_audience_window_days" value="60" step="1" min="1" /></label>
                  <label>Frequency cap (impressions/user) <input type="number" name="growth_frequency_cap" value="4" step="1" min="1" /></label>
                  <label>Repeat-purchase CVR multiplier <input type="number" name="growth_repeat_cvr_multiplier" value="2.5" step="0.1" min="1" /></label>
                  <label>Brand-tailored promo redemption (%) <input type="number" name="growth_btp_redemption_pct" value="5" step="0.5" min="0" max="100" /></label>
                </div>
                <p style="margin-top: 12px; font-size: 12px; color: var(--anata-muted, #6b7688);">
                  Defaults sourced from Tinuiti Q1 2026, Pacvue Q1 2026, WordStream 2025, Digital Applied 2026, and Shortform Nation 2026. The four directional defaults (TikTok→Amazon CVR uplift, repeat-purchase multiplier, BTP redemption, per-video impressions) are starters — calibrate after the first 30 days of first-party data.
                </p>
              </details>
            </fieldset>
            <div class="lead-submit">
              <button type="submit" id="deck-submit-button">GENERATE DECK</button>
            </div>
          </form>
          <div class="draft-help" id="deck-mode-help">
            Sales figures are estimated from BSR via Rainforest API. For exact revenue data, switch to the Manual tab and upload a Helium 10 Xray CSV.
          </div>
          <div class="status-line" id="deck-status">Deck status: Ready.</div>
          <div class="deck-run-list" id="deck-run-list">
            {recent_deck_runs_html or '<p class="empty">No deck generation runs yet.</p>'}
          </div>
          <div class="analytics-modal" id="deck-analytics-modal" aria-hidden="true">
            <div class="analytics-dialog">
              <div class="analytics-head">
                <h3>Deck analytics</h3>
                <button type="button" id="deck-analytics-close" aria-label="Close analytics">×</button>
              </div>
              <div class="analytics-grid" id="deck-analytics-summary"></div>
              <div class="analytics-tabs" id="deck-analytics-tabs">
                <button type="button" class="is-active" data-window="7">7 days</button>
                <button type="button" data-window="30">30 days</button>
                <button type="button" data-window="90">90 days</button>
                <button type="button" data-window="all">All time</button>
              </div>
              <div class="analytics-card">
                <h4>Visits by day</h4>
                <div id="deck-analytics-daily"></div>
              </div>
              <p class="draft-help">Visit counts, first and last visits, and daily trend windows are available here. Visit-length and per-section time tracking are not enabled yet.</p>
            </div>
          </div>
        </section>
      </div>
    </div>
    <script>
      // ----------------------------------------------------------------
      // Digital Shelf mode tabs
      // ----------------------------------------------------------------
      const deckModeTabs = document.querySelectorAll(".deck-mode-tab");
      const deckDigitalShelfForm = document.getElementById("deck-digital-shelf-form");
      const deckManualForm = document.getElementById("deck-generator-form");

      const deckModeHelp = document.getElementById("deck-mode-help");
      const _DECK_MODE_HELP = {{
        digital_shelf: "Sales figures are estimated from BSR via Rainforest API. For exact revenue data, switch to the Manual tab and upload a Helium 10 Xray CSV.",
        manual: "This workflow creates a first-party HTML deck with Anata branding, a persistent URL, embedded case studies, and a fixed service-offering section. The keyword CSV is optional but recommended for SEO slides.",
      }};
      function _activateDeckMode(mode) {{
        deckModeTabs.forEach(t => t.classList.toggle("is-active", t.dataset.mode === mode));
        if (mode === "digital_shelf") {{
          deckDigitalShelfForm.style.display = "";
          deckManualForm.style.display = "none";
        }} else {{
          deckDigitalShelfForm.style.display = "none";
          deckManualForm.style.display = "";
        }}
        if (deckModeHelp) deckModeHelp.textContent = _DECK_MODE_HELP[mode] || "";
        // Clear any success/error output from the other tab's last action so
        // a Manual success card doesn't linger under the Digital Shelf form.
        const _st = document.getElementById("deck-status");
        if (_st) {{ _st.innerHTML = "Deck status: Ready."; }}
      }}
      deckModeTabs.forEach(t => t.addEventListener("click", () => _activateDeckMode(t.dataset.mode)));

      // Restore the "Deck ready" banner after the post-generation reload that
      // refreshes the saved-decks table.
      try {{
        const _lastDeck = sessionStorage.getItem("ds_last_deck");
        if (_lastDeck) {{
          sessionStorage.removeItem("ds_last_deck");
          const {{ viewUrl, competitors }} = JSON.parse(_lastDeck);
          const _st = document.getElementById("deck-status");
          if (_st) {{
            _st.innerHTML = `Deck ready — <strong>${{competitors}} competitors</strong> discovered. <a href="${{viewUrl}}" target="_blank" rel="noopener">Open deck ↗</a>`;
          }}
        }}
      }} catch (e) {{ /* no stashed banner */ }}

      // ----------------------------------------------------------------
      // Digital Shelf submit
      // ----------------------------------------------------------------
      const dsForm = document.getElementById("deck-digital-shelf-form");
      const dsStatus = document.getElementById("deck-status");
      const dsSubmitBtn = document.getElementById("ds-submit-button");

      // ---- Digital Shelf offer builder (parity with the Manual tab) ----
      // Reuses the Manual builder's functions (collectOfferPayload /
      // buildOfferEditor / toggleOfferEditor / syncOfferEditorTitles), which
      // are parameterized by list element. The Digital Shelf list is seeded by
      // cloning the Manual tab's default offer cards so both start identical.
      const dsOfferList = document.getElementById("ds-offer-list");
      const dsAddOfferButton = document.getElementById("ds-add-offer");
      const dsIncludeOffers = document.getElementById("ds-include-offers");
      // Direct DOM lookup (not the `deckOfferList` const, which is declared
      // later in this script and would be in the temporal dead zone here).
      const _manualOfferListForSeed = document.getElementById("deck-offer-list");
      if (dsOfferList && _manualOfferListForSeed && !dsOfferList.querySelector(".offer-editor")) {{
        dsOfferList.innerHTML = _manualOfferListForSeed.innerHTML;
        syncOfferEditorTitles(dsOfferList);
      }}
      dsAddOfferButton?.addEventListener("click", () => {{
        if (!dsOfferList) return;
        dsOfferList.appendChild(buildOfferEditor(dsOfferList.querySelectorAll(".offer-editor").length));
        syncOfferEditorTitles(dsOfferList);
      }});
      dsOfferList?.addEventListener("click", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const toggle = target.closest(".offer-editor-toggle");
        if (!toggle) return;
        toggleOfferEditor(toggle.closest(".offer-editor"));
      }});
      dsOfferList?.addEventListener("input", (event) => {{
        const target = event.target;
        if (target instanceof HTMLElement && target.classList.contains("offer-title")) {{
          syncOfferEditorTitles(dsOfferList);
        }}
      }});

      dsForm?.addEventListener("submit", async (e) => {{
        e.preventDefault();
        const asinInput = document.getElementById("ds-asin-input");
        const asinOrUrl = (asinInput?.value || "").trim();
        if (!asinOrUrl) {{
          dsStatus.textContent = "Please enter an ASIN or Amazon product URL.";
          asinInput?.focus();
          return;
        }}
        dsSubmitBtn.disabled = true;
        dsSubmitBtn.textContent = "DISCOVERING...";
        dsStatus.textContent = "Fetching product & competitor data from Rainforest API... (~15–30s)";

        const formData = new FormData(dsForm);
        const body = {{}};
        for (const [key, val] of formData.entries()) {{
          if (val !== "" && val !== null) body[key] = val;
        }}
        // Convert checkbox booleans
        body["include_growth_plan"] = document.getElementById("ds-include-growth")?.checked ?? true;
        body["include_recommended_plan"] = dsIncludeOffers?.checked ?? true;
        body["offer_payload_json"] = JSON.stringify(collectOfferPayload(dsOfferList));

        try {{
          const resp = await fetch("/admin/api/digital-shelf/generate-deck", {{
            method: "POST",
            headers: {{"Content-Type": "application/json"}},
            body: JSON.stringify(body),
          }});
          const data = await resp.json();
          if (resp.ok && (data.status === "ok" || data.status === "success")) {{
            const viewUrl = data.details?.view_url || data.data?.view_url || data.view_url || "";
            const competitors = data.details?.competitor_row_count ?? data.data?.competitor_row_count ?? "?";
            // The saved-decks table is server-rendered live from the backend DB
            // on every page load, so a reload is the reliable way to show the
            // new deck at the top (an in-page fetch can race the backend while
            // it finishes generating and come back empty). Stash the success
            // banner so we can restore it after the reload.
            try {{
              sessionStorage.setItem("ds_last_deck", JSON.stringify({{ viewUrl, competitors }}));
            }} catch (e) {{ /* sessionStorage unavailable — banner just won't persist */ }}
            dsStatus.innerHTML = `Deck ready — <strong>${{competitors}} competitors</strong> discovered. Refreshing the list…`;
            setTimeout(() => window.location.reload(), 700);
            return;
          }} else {{
            dsStatus.textContent = "Error: " + (data.detail || data.message || "Unknown error.");
          }}
        }} catch (err) {{
          dsStatus.textContent = "Network error: " + err.message;
        }} finally {{
          dsSubmitBtn.disabled = false;
          dsSubmitBtn.textContent = "GENERATE DECK";
        }}
      }});

      // ----------------------------------------------------------------
      // Manual CSV form (existing logic preserved below)
      // ----------------------------------------------------------------
      const deckForm = document.getElementById("deck-generator-form");
      const deckStatus = document.getElementById("deck-status");
      const deckSubmitButton = document.getElementById("deck-submit-button");
      const deckIncludePlanCheckbox = document.getElementById("deck-include-plan");
      const deckOfferList = document.getElementById("deck-offer-list");
      const deckOfferPayloadInput = document.getElementById("deck-offer-payload-json");
      const deckAddOfferButton = document.getElementById("deck-add-offer");
      const deckRunList = document.getElementById("deck-run-list");

      // PR40: client-side preview of auto-detected CSV file types as the
      // user picks files. The server is the source of truth (it parses the
      // full file); this is just a quick hint so the AE can spot a
      // misnamed/truncated upload before hitting Generate.
      const deckCsvInput = document.getElementById("deck-csv-files");
      const deckCsvPreview = document.getElementById("deck-csv-preview");
      function _detectCsvKindFromHeader(headerLine) {{
        const lc = (headerLine || "").toLowerCase();
        if (lc.includes("word") && lc.includes("frequency")) return "word_frequency";
        if (lc.includes("keyword phrase") && lc.includes("position (rank)")) return "cerebro";
        if (lc.includes("keyword phrase") && lc.includes("search volume")) return "keyword";
        if (lc.includes("product details") && lc.includes("asin") && lc.includes("asin sales")) return "xray";
        return "unknown";
      }}
      async function _peekHeader(file) {{
        const blob = file.slice(0, 4096);
        const text = await blob.text();
        return (text.split(/\\r?\\n/)[0] || "").trim();
      }}
      async function _renderCsvPreview() {{
        if (!deckCsvInput || !deckCsvPreview) return;
        const files = Array.from(deckCsvInput.files || []);
        if (files.length === 0) {{
          deckCsvPreview.hidden = true;
          deckCsvPreview.innerHTML = "";
          return;
        }}
        const labelMap = {{
          xray: "Xray (target or competitors — decided server-side by row count)",
          keyword: "Magnet / Keyword",
          cerebro: "Cerebro (rank table)",
          word_frequency: "Word Frequency",
          unknown: "Unknown — will be skipped"
        }};
        const lines = await Promise.all(files.map(async (f) => {{
          const header = await _peekHeader(f);
          const kind = _detectCsvKindFromHeader(header);
          const cls = (kind === "unknown") ? " is-unknown" : "";
          return `<li class="intake-csv-preview-item${{cls}}"><span class="n">${{f.name}}</span><span class="k">${{labelMap[kind] || kind}}</span></li>`;
        }}));
        deckCsvPreview.innerHTML = `<p class="intake-csv-preview-head">Detected ${{lines.length}} file${{lines.length === 1 ? "" : "s"}}:</p><ul class="intake-csv-preview-list">${{lines.join("")}}</ul>`;
        deckCsvPreview.hidden = false;
      }}
      deckCsvInput?.addEventListener("change", _renderCsvPreview);

      // PR51: filterable + paginated past-decks table.
      // Filter pipeline: brand → timeframe → search → page-slice. Filters
      // operate on the full server-rendered set; pagination only changes
      // which subset gets shown. Filter changes reset to page 1.
      // localStorage remembers the page-size selection across visits.
      // Keyboard ←/→ navigate pages when no input/select is focused.
      const deckRunTbody = document.getElementById("deck-run-tbody");
      const deckFilterBrand = document.getElementById("deck-filter-brand");
      const deckFilterTimeframe = document.getElementById("deck-filter-timeframe");
      const deckFilterSearch = document.getElementById("deck-filter-search");
      const deckPageSizeSelect = document.getElementById("deck-page-size");
      const deckPaginationStatus = document.getElementById("deck-pagination-status");
      const deckPaginationControls = document.getElementById("deck-pagination-controls");
      const DECK_PAGE_SIZE_KEY = "deckTable.pageSize";

      let deckCurrentPage = 1;
      // Restore saved page size from localStorage if valid.
      try {{
        const savedSize = window.localStorage?.getItem(DECK_PAGE_SIZE_KEY);
        if (savedSize && deckPageSizeSelect) {{
          const allowed = Array.from(deckPageSizeSelect.options).map((o) => o.value);
          if (allowed.includes(savedSize)) deckPageSizeSelect.value = savedSize;
        }}
      }} catch (_e) {{ /* localStorage might be disabled — ignore */ }}

      function _deckRowMatchesFilters(row, brand, cutoffMs, search) {{
        if (brand && row.dataset.brand !== brand) return false;
        if (cutoffMs !== null) {{
          const t = row.dataset.startedAt ? Date.parse(row.dataset.startedAt) : NaN;
          if (isNaN(t) || t < cutoffMs) return false;
        }}
        if (search && !row.textContent.toLowerCase().includes(search)) return false;
        return true;
      }}

      function _renderPaginationControls(currentPage, totalPages) {{
        if (!deckPaginationControls) return;
        deckPaginationControls.innerHTML = "";
        if (totalPages <= 1) return;
        const mkBtn = (label, page, opts) => {{
          opts = opts || {{}};
          const b = document.createElement("button");
          b.type = "button";
          b.textContent = label;
          if (opts.disabled) b.disabled = true;
          if (opts.current) b.classList.add("is-current");
          if (opts.aria) b.setAttribute("aria-label", opts.aria);
          b.addEventListener("click", () => {{
            if (opts.disabled) return;
            deckCurrentPage = page;
            applyDeckFilters();
          }});
          return b;
        }};
        const mkEllipsis = () => {{
          const span = document.createElement("span");
          span.className = "deck-pagination-ellipsis";
          span.textContent = "…";
          return span;
        }};
        deckPaginationControls.appendChild(mkBtn("← Prev", currentPage - 1, {{
          disabled: currentPage <= 1, aria: "Previous page"
        }}));
        // Compact page list: always show 1, last, current, and current±1.
        const pages = new Set([1, totalPages, currentPage, currentPage - 1, currentPage + 1]);
        const ordered = Array.from(pages).filter((p) => p >= 1 && p <= totalPages).sort((a, b) => a - b);
        let prev = 0;
        for (const p of ordered) {{
          if (p - prev > 1) deckPaginationControls.appendChild(mkEllipsis());
          deckPaginationControls.appendChild(mkBtn(String(p), p, {{
            current: p === currentPage,
            aria: `Go to page ${{p}}`
          }}));
          prev = p;
        }}
        deckPaginationControls.appendChild(mkBtn("Next →", currentPage + 1, {{
          disabled: currentPage >= totalPages, aria: "Next page"
        }}));
      }}

      function applyDeckFilters() {{
        if (!deckRunTbody) return;
        const brand = (deckFilterBrand?.value || "").trim();
        const timeframe = deckFilterTimeframe?.value || "all";
        const search = (deckFilterSearch?.value || "").toLowerCase().trim();
        const cutoffMs = timeframe === "all" ? null : Date.now() - (parseInt(timeframe, 10) * 24 * 60 * 60 * 1000);
        const pageSize = parseInt(deckPageSizeSelect?.value || "20", 10) || 20;
        const allRows = Array.from(deckRunTbody.querySelectorAll("tr.deck-row"));

        // Step 1: filter — preserves DOM order (newest first).
        const matchedRows = allRows.filter((row) => _deckRowMatchesFilters(row, brand, cutoffMs, search));
        const totalMatched = matchedRows.length;
        const totalPages = Math.max(1, Math.ceil(totalMatched / pageSize));
        if (deckCurrentPage > totalPages) deckCurrentPage = totalPages;
        if (deckCurrentPage < 1) deckCurrentPage = 1;

        // Step 2: paginate — show only the slice for the current page.
        const startIdx = (deckCurrentPage - 1) * pageSize;
        const endIdx = startIdx + pageSize;
        const visibleSet = new Set(matchedRows.slice(startIdx, endIdx));
        for (const row of allRows) {{
          row.hidden = !visibleSet.has(row);
        }}

        if (deckPaginationStatus) {{
          if (totalMatched === 0) {{
            deckPaginationStatus.textContent = "No decks match these filters.";
          }} else {{
            const shownStart = startIdx + 1;
            const shownEnd = Math.min(endIdx, totalMatched);
            deckPaginationStatus.textContent = `Showing ${{shownStart}}–${{shownEnd}} of ${{totalMatched}} · Page ${{deckCurrentPage}} of ${{totalPages}}`;
          }}
        }}
        _renderPaginationControls(deckCurrentPage, totalPages);
      }}

      function applyDeckFiltersResetPage() {{
        deckCurrentPage = 1;
        applyDeckFilters();
      }}

      deckFilterBrand?.addEventListener("change", applyDeckFiltersResetPage);
      deckFilterTimeframe?.addEventListener("change", applyDeckFiltersResetPage);
      deckFilterSearch?.addEventListener("input", applyDeckFiltersResetPage);
      deckPageSizeSelect?.addEventListener("change", () => {{
        try {{ window.localStorage?.setItem(DECK_PAGE_SIZE_KEY, deckPageSizeSelect.value); }} catch (_e) {{}}
        applyDeckFiltersResetPage();
      }});

      // Keyboard nav: ←/→ change pages when no input/select/textarea is focused.
      // Skips when modifier keys are held so we don't conflict with browser shortcuts.
      document.addEventListener("keydown", (event) => {{
        if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
        if (event.metaKey || event.ctrlKey || event.altKey) return;
        const tag = (document.activeElement?.tagName || "").toUpperCase();
        if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return;
        if (!deckRunTbody) return;
        const rect = deckRunTbody.getBoundingClientRect();
        if (rect.bottom < 0 || rect.top > window.innerHeight) return;
        const button = deckPaginationControls?.querySelector(
          event.key === "ArrowLeft"
            ? "button[aria-label='Previous page']:not([disabled])"
            : "button[aria-label='Next page']:not([disabled])"
        );
        if (button) {{ event.preventDefault(); button.click(); }}
      }});

      // PR52: per-row delete with a confirm modal.
      // The button has data-run-id and data-deck-title attributes so the
      // modal can name the deck being deleted. On confirm we DELETE
      // /admin/api/deck-runs/{id} (proxied by main.py to the backend),
      // then remove the row from the DOM and re-paginate.
      function _showDeleteConfirm(runId, deckTitle, rowEl) {{
        const backdrop = document.createElement("div");
        backdrop.className = "deck-confirm-backdrop";
        backdrop.setAttribute("role", "dialog");
        backdrop.setAttribute("aria-modal", "true");
        backdrop.setAttribute("aria-labelledby", "deck-confirm-title");
        const safeTitle = (deckTitle || `Run ${{runId}}`).replace(/[<>&"']/g, (c) => ({{
          "<":"&lt;", ">":"&gt;", "&":"&amp;", '"':"&quot;", "'":"&#39;"
        }})[c]);
        backdrop.innerHTML = `
          <div class="deck-confirm-modal">
            <h3 id="deck-confirm-title">Delete this deck?</h3>
            <p>You're about to delete <span class="deck-confirm-deck-name">${{safeTitle}}</span>. This cannot be undone — the deck HTML, story markdown, and all view analytics will be permanently removed.</p>
            <div class="deck-confirm-actions">
              <button type="button" class="deck-confirm-cancel">Cancel</button>
              <button type="button" class="deck-confirm-yes">Delete deck</button>
            </div>
          </div>`;
        document.body.appendChild(backdrop);
        const cancelBtn = backdrop.querySelector(".deck-confirm-cancel");
        const yesBtn = backdrop.querySelector(".deck-confirm-yes");

        function close() {{
          document.removeEventListener("keydown", onKey);
          backdrop.remove();
        }}
        function onKey(ev) {{
          if (ev.key === "Escape") {{ ev.preventDefault(); close(); }}
        }}
        document.addEventListener("keydown", onKey);
        backdrop.addEventListener("click", (ev) => {{
          // Click on the backdrop (not the modal box) closes.
          if (ev.target === backdrop) close();
        }});
        cancelBtn.addEventListener("click", close);
        // Focus Cancel by default — safer for an accidental Enter/Space.
        cancelBtn.focus();

        yesBtn.addEventListener("click", async () => {{
          yesBtn.disabled = true;
          cancelBtn.disabled = true;
          yesBtn.textContent = "Deleting…";
          try {{
            const resp = await fetch(`/admin/api/deck-runs/${{encodeURIComponent(runId)}}`, {{
              method: "DELETE",
              headers: {{ "Accept": "application/json" }},
            }});
            if (!resp.ok) {{
              let detail = `HTTP ${{resp.status}}`;
              try {{ const j = await resp.json(); detail = j?.detail || j?.message || detail; }} catch (_e) {{}}
              throw new Error(detail);
            }}
            // Success — remove the row and re-paginate.
            rowEl?.remove();
            close();
            applyDeckFilters();
          }} catch (err) {{
            yesBtn.disabled = false;
            cancelBtn.disabled = false;
            yesBtn.textContent = "Delete deck";
            // Inline error inside the modal so the user sees what failed.
            let errEl = backdrop.querySelector(".deck-confirm-error");
            if (!errEl) {{
              errEl = document.createElement("p");
              errEl.className = "deck-confirm-error";
              errEl.style.color = "#b53a2e";
              errEl.style.marginTop = "10px";
              errEl.style.fontSize = "13px";
              backdrop.querySelector(".deck-confirm-modal").insertBefore(
                errEl, backdrop.querySelector(".deck-confirm-actions")
              );
            }}
            errEl.textContent = `Couldn't delete: ${{err.message || err}}`;
          }}
        }});
      }}

      // Event delegation on the tbody for delete clicks (rows are static
      // server-rendered for now, but delegation also handles future
      // dynamic inserts cleanly).
      deckRunTbody?.addEventListener("click", (event) => {{
        const btn = event.target.closest(".deck-delete-button");
        if (!btn) return;
        event.preventDefault();
        const runId = btn.dataset.runId || "";
        const deckTitle = btn.dataset.deckTitle || "";
        const rowEl = btn.closest("tr.deck-row");
        if (!runId) return;
        _showDeleteConfirm(runId, deckTitle, rowEl);
      }});

      // Initial render — pagination on, page 1.
      applyDeckFilters();

      // Audit redesign: global "Copy share link" handler. Lives at document
      // level so it works for the per-row buttons in the past-decks table
      // AND for the success-card buttons after a fresh deck is generated.
      document.addEventListener("click", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const btn = target.closest(".deck-url-copy");
        if (!btn) return;
        const url = btn.dataset.copy || "";
        if (!url) return;
        const original = btn.textContent;
        const flash = (text) => {{
          btn.textContent = text;
          setTimeout(() => {{ btn.textContent = original; }}, 1400);
        }};
        if (navigator.clipboard?.writeText) {{
          navigator.clipboard.writeText(url).then(() => flash("Copied!"), () => flash("Copy failed"));
        }} else {{
          // Fallback for older browsers
          const ta = document.createElement("textarea");
          ta.value = url; document.body.appendChild(ta);
          ta.select();
          try {{ document.execCommand("copy"); flash("Copied!"); }}
          catch (_) {{ flash("Copy failed"); }}
          document.body.removeChild(ta);
        }}
      }});

      document.addEventListener("click", async (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const btn = target.closest(".deck-attach-deal");
        if (!btn) return;
        const runId = btn.dataset.runId || "";
        const dealId = btn.dataset.dealId || "";
        if (!runId || !dealId) return;
        const original = btn.textContent;
        btn.textContent = "Attaching...";
        btn.setAttribute("disabled", "disabled");
        const body = new FormData();
        body.append("hubspot_deal_id", dealId);
        try {{
          const response = await fetch(`/admin/api/deck-runs/${{encodeURIComponent(runId)}}/attach-deal`, {{ method: "POST", body }});
          if (!response.ok) throw new Error("Attach failed");
          btn.textContent = "Attached";
        }} catch (_err) {{
          btn.textContent = "Attach failed";
          setTimeout(() => {{
            btn.textContent = original || "Attach";
            btn.removeAttribute("disabled");
          }}, 1600);
        }}
      }});

      const deckAnalyticsModal = document.getElementById("deck-analytics-modal");
      const deckAnalyticsClose = document.getElementById("deck-analytics-close");
      const deckAnalyticsSummary = document.getElementById("deck-analytics-summary");
      const deckAnalyticsDaily = document.getElementById("deck-analytics-daily");
      const deckAnalyticsTabs = document.getElementById("deck-analytics-tabs");
      let activeDeckAnalytics = null;

      function escapeHtml(value) {{
        return String(value ?? "")
          .replaceAll("&", "&amp;")
          .replaceAll("<", "&lt;")
          .replaceAll(">", "&gt;")
          .replaceAll('"', "&quot;")
          .replaceAll("'", "&#39;");
      }}

      function collectOfferPayload(listEl) {{
        return Array.from((listEl || deckOfferList)?.querySelectorAll(".offer-editor") || []).map((editor) => ({{
          enabled: Boolean(editor.querySelector(".offer-enabled")?.checked),
          title: editor.querySelector(".offer-title")?.value || "",
          description: editor.querySelector(".offer-description")?.value || "",
          price: editor.querySelector(".offer-price")?.value || "",
          price_label: editor.querySelector(".offer-price-label")?.value || "",
          commission: editor.querySelector(".offer-commission")?.value || "",
          commission_label: editor.querySelector(".offer-commission-label")?.value || "",
          baseline: editor.querySelector(".offer-baseline")?.value || "",
          baseline_label: editor.querySelector(".offer-baseline-label")?.value || "",
          bonus: editor.querySelector(".offer-bonus")?.value || "",
          ...(editor.dataset.term ? {{ term: editor.dataset.term }} : {{}}),
          ...(editor.dataset.ctaText ? {{ cta_text: editor.dataset.ctaText }} : {{}}),
        }}));
      }}

      function buildOfferEditor(index) {{
        const wrapper = document.createElement("div");
        wrapper.className = "offer-editor";
        wrapper.dataset.offerIndex = String(index);
        wrapper.innerHTML = `
          <div class="offer-editor-top">
            <button type="button" class="offer-editor-toggle" aria-expanded="false">Custom offer ${{index + 1}}</button>
            <label class="checkbox-label"><span>Include</span><span class="toggle-switch"><input type="checkbox" class="offer-enabled" checked /><span aria-hidden="true"></span></span></label>
          </div>
          <div class="offer-editor-body" hidden>
          <div class="offer-editor-grid">
            <label class="full-width">
              Offer title
              <input type="text" class="offer-title" value="Custom offer ${{index + 1}}" />
            </label>
            <label class="full-width">
              Description
              <textarea class="offer-description">Describe the scope, operating model, and why this offer fits the prospect.</textarea>
            </label>
            <label>
              Price
              <input type="text" class="offer-price" value="$TBD" />
            </label>
            <label>
              Price label
              <input type="text" class="offer-price-label" value="Monthly retainer fee" />
            </label>
            <label>
              Commission
              <input type="text" class="offer-commission" value="TBD" />
            </label>
            <label>
              Commission label
              <input type="text" class="offer-commission-label" value="Commission" />
            </label>
            <label>
              Baseline
              <input type="text" class="offer-baseline" value="TBD" />
            </label>
            <label>
              Baseline label
              <input type="text" class="offer-baseline-label" value="Baseline" />
            </label>
            <label class="full-width">
              Bonus / note
              <input type="text" class="offer-bonus" value="" />
            </label>
          </div>
          </div>`;
        return wrapper;
      }}

      function syncOfferEditorTitles(listEl) {{
        Array.from((listEl || deckOfferList)?.querySelectorAll(".offer-editor") || []).forEach((editor, index) => {{
          const titleInput = editor.querySelector(".offer-title");
          const toggle = editor.querySelector(".offer-editor-toggle");
          if (titleInput && toggle) {{
            toggle.textContent = titleInput.value.trim() || `Custom offer ${{index + 1}}`;
          }}
        }});
      }}

      function toggleOfferEditor(editor, forceOpen = null) {{
        const body = editor?.querySelector(".offer-editor-body");
        const toggle = editor?.querySelector(".offer-editor-toggle");
        if (!body || !toggle) {{
          return;
        }}
        const nextOpen = forceOpen == null ? Boolean(body.hidden) : Boolean(forceOpen);
        body.hidden = !nextOpen;
        toggle.setAttribute("aria-expanded", nextOpen ? "true" : "false");
      }}

      function formatDeckChannelLabel(value) {{
        const labels = {{
          amazon: "Amazon",
          shopify: "Shopify",
          tiktok_shop: "TikTok Shop",
          "3pl": "3PL",
          shipping_os: "Shipping OS",
        }};
        return labels[String(value || "").toLowerCase()] || String(value || "").replaceAll("_", " ");
      }}

      function formatDeckDate(value) {{
        if (!value) return "Not available";
        const raw = String(value);
        if (/^\\d{{4}}-\\d{{2}}-\\d{{2}}$/.test(raw)) {{
          const [year, month, day] = raw.split("-");
          return `${{month}}/${{day}}/${{year}}`;
        }}
        const parsed = new Date(value);
        if (Number.isNaN(parsed.getTime())) return String(value);
        return new Intl.DateTimeFormat("en-US", {{
          timeZone: "America/Denver",
          month: "2-digit",
          day: "2-digit",
          year: "numeric",
        }}).format(parsed);
      }}

      function buildDeckRunHtml(run) {{
        const viewUrl = run.view_url || "";
        const safeTitle = escapeHtml(run.design_title || `Run ${{run.id || ""}}`);
        const analyticsPayload = escapeHtml(JSON.stringify(run.view_analytics || {{}}));
        const hubspotLabel = escapeHtml(run.attachment_status_label || run.attachment_status || "Unmatched");
        const hubspotDetail = escapeHtml(run.attachment_status_detail || "");
        return `
          <article class="deck-run-item">
            <div>
              <strong>${{safeTitle}}</strong>
              <p class="muted">Created ${{escapeHtml(formatDeckDate(run.started_at || ""))}} · HubSpot ${{hubspotLabel}}${{hubspotDetail ? ` · ${{hubspotDetail}}` : ""}}</p>
            </div>
            <div class="deck-run-links">
              ${{viewUrl ? `<a href="${{escapeHtml(viewUrl)}}?viewer=internal" target="_blank" rel="noreferrer">Open deck</a>` : ""}}
              <button type="button" class="analytics-button" data-analytics='${{analyticsPayload}}'>View analytics</button>
            </div>
          </article>`;
      }}

      function renderDeckAnalyticsDaily(windowKey) {{
        if (!deckAnalyticsDaily || !activeDeckAnalytics) return;
        const internalDaily = activeDeckAnalytics.internal?.daily_counts?.[windowKey] || {{}};
        const externalDaily = activeDeckAnalytics.external?.daily_counts?.[windowKey] || {{}};
        const allDays = Array.from(new Set([...Object.keys(internalDaily), ...Object.keys(externalDaily)])).sort().reverse();
        if (!allDays.length) {{
          deckAnalyticsDaily.innerHTML = "<p class='muted'>No visits recorded for this window yet.</p>";
          return;
        }}
        deckAnalyticsDaily.innerHTML = `<table><thead><tr><th>Date</th><th>Internal</th><th>External</th></tr></thead><tbody>${{allDays.map((day) => `<tr><td>${{escapeHtml(formatDeckDate(day))}}</td><td>${{escapeHtml(String(internalDaily[day] || 0))}}</td><td>${{escapeHtml(String(externalDaily[day] || 0))}}</td></tr>`).join("")}}</tbody></table>`;
      }}

      // PR54: helpers shared by the modal renderer.
      function fmtDuration(seconds) {{
        const s = Math.max(0, Math.round(Number(seconds) || 0));
        if (s < 60) return s + "s";
        const m = Math.floor(s / 60);
        const rem = s - m * 60;
        if (m < 60) return rem ? (m + "m " + rem + "s") : (m + "m");
        const h = Math.floor(m / 60);
        const remM = m - h * 60;
        return remM ? (h + "h " + remM + "m") : (h + "h");
      }}
      function fmtDateTime(iso) {{
        if (!iso) return "—";
        const d = new Date(iso);
        if (isNaN(d.getTime())) return iso;
        return new Intl.DateTimeFormat("en-US", {{
          timeZone: "America/Denver",
          month: "short",
          day: "numeric",
          hour: "numeric",
          minute: "2-digit",
        }}).format(d).replace(",", " ·");
      }}
      function visitorLabel(v) {{
        const flag = v.country ? v.country : "🌐";
        const place = [v.city, v.region, v.country].filter(Boolean).join(", ") || "Unknown location";
        const device = v.device || "device";
        const browser = v.browser || "browser";
        return `${{flag}} · ${{place}} · ${{device}} · ${{browser}}`;
      }}

      function openDeckAnalytics(payload) {{
        activeDeckAnalytics = payload || {{}};
        if (deckAnalyticsSummary) {{
          // Default: external cohort (prospects). Internal (admin previews)
          // is excluded from engagement signals per the user's decision.
          const external = activeDeckAnalytics.external || {{}};
          const internal = activeDeckAnalytics.internal || {{}};
          const visitors = Array.isArray(external.visitors) ? external.visitors : [];
          const topSections = Array.isArray(external.top_sections) ? external.top_sections : [];
          const sourceBreakdown = external.source_breakdown || {{}};
          const deviceBreakdown = external.device_breakdown || {{}};
          const countryBreakdown = external.country_breakdown || {{}};

          // Top counter cards.
          const headerCards = `
            <article class="analytics-card analytics-card-primary">
              <h4>External engagement</h4>
              <div class="analytics-big">${{escapeHtml(String(external.unique_visitors || 0))}}</div>
              <p class="analytics-big-label">unique visitors · ${{escapeHtml(String(external.total_visits || 0))}} sessions</p>
              <ul class="analytics-meta">
                <li>Avg session: <strong>${{escapeHtml(fmtDuration(external.avg_seconds || 0))}}</strong></li>
                <li>Avg scroll depth: <strong>${{escapeHtml(String(external.max_scroll_avg_pct || 0))}}%</strong></li>
                <li>First seen: ${{escapeHtml(fmtDateTime(external.first_seen_at || external.first_viewed_at || ""))}}</li>
                <li>Last seen: ${{escapeHtml(fmtDateTime(external.last_seen_at || external.last_viewed_at || ""))}}</li>
              </ul>
            </article>
            <article class="analytics-card">
              <h4>Internal previews</h4>
              <div class="analytics-big-sm">${{escapeHtml(String(internal.unique_visitors || 0))}} <span>unique</span></div>
              <p class="analytics-meta-row">${{escapeHtml(String(internal.total_visits || 0))}} sessions · admin only</p>
            </article>`;

          // Source / device / country breakdowns.
          function breakdownRows(obj, fmtKey) {{
            const entries = Object.entries(obj || {{}}).sort((a, b) => b[1] - a[1]);
            if (!entries.length) return `<li class="analytics-empty">No data yet</li>`;
            return entries.map(([k, n]) => `<li><span>${{escapeHtml(fmtKey ? fmtKey(k) : k)}}</span><strong>${{escapeHtml(String(n))}}</strong></li>`).join("");
          }}
          const breakdownsCard = `
            <article class="analytics-card analytics-card-wide">
              <h4>Sources, devices, countries</h4>
              <div class="analytics-breakdown-row">
                <div class="analytics-breakdown">
                  <h5>Source</h5>
                  <ul>${{breakdownRows(sourceBreakdown, (k) => k.charAt(0).toUpperCase() + k.slice(1))}}</ul>
                </div>
                <div class="analytics-breakdown">
                  <h5>Device</h5>
                  <ul>${{breakdownRows(deviceBreakdown, (k) => k.charAt(0).toUpperCase() + k.slice(1))}}</ul>
                </div>
                <div class="analytics-breakdown">
                  <h5>Country</h5>
                  <ul>${{breakdownRows(countryBreakdown)}}</ul>
                </div>
              </div>
            </article>`;

          // Top sections table.
          const sectionLabels = {{
            "sec-01": "Market", "sec-02": "Target listing", "sec-03": "Competitors",
            "sec-04": "Search behavior", "sec-05": "Growth plan", "sec-06": "Conversion & PDP",
            "sec-07": "Service offerings", "sec-08": "Proposed offers"
          }};
          const sectionsCard = topSections.length ? `
            <article class="analytics-card analytics-card-wide">
              <h4>Top sections by time</h4>
              <table class="analytics-sections-table">
                <thead><tr><th>Section</th><th>Total time</th><th>Visitors</th></tr></thead>
                <tbody>${{topSections.slice(0, 12).map((s) => `
                  <tr>
                    <td>${{escapeHtml(sectionLabels[s.section_id] || s.section_id)}}</td>
                    <td>${{escapeHtml(fmtDuration(s.total_seconds || 0))}}</td>
                    <td>${{escapeHtml(String(s.viewer_count || 0))}}</td>
                  </tr>`).join("")}}</tbody>
              </table>
            </article>` : `
            <article class="analytics-card analytics-card-wide">
              <h4>Top sections by time</h4>
              <p class="analytics-empty">No section-dwell data captured yet. Sections start tracking after the first prospect heartbeat.</p>
            </article>`;

          // Per-visitor table — the most actionable view.
          const visitorsCard = visitors.length ? `
            <article class="analytics-card analytics-card-wide">
              <h4>Visits</h4>
              <table class="analytics-visitors-table">
                <thead><tr><th>Visitor</th><th>Started</th><th>Session</th><th>Scroll</th><th>Source</th></tr></thead>
                <tbody>${{visitors.slice(0, 50).map((v) => `
                  <tr>
                    <td>${{escapeHtml(visitorLabel(v))}}</td>
                    <td>${{escapeHtml(fmtDateTime(v.started_at || ""))}}</td>
                    <td>${{escapeHtml(fmtDuration(v.total_seconds || 0))}}</td>
                    <td>${{escapeHtml(String(v.max_scroll_pct || 0))}}%</td>
                    <td>${{escapeHtml(v.referrer_category || "direct")}}${{v.referrer_host ? " · " + escapeHtml(v.referrer_host) : ""}}</td>
                  </tr>`).join("")}}</tbody>
              </table>
              ${{visitors.length > 50 ? `<p class="analytics-meta-row">Showing latest 50 of ${{visitors.length}} sessions.</p>` : ""}}
            </article>` : `
            <article class="analytics-card analytics-card-wide">
              <h4>Visits</h4>
              <p class="analytics-empty">No external visits yet. Once a prospect opens the share link, sessions appear here.</p>
            </article>`;

          deckAnalyticsSummary.innerHTML = headerCards + breakdownsCard + sectionsCard + visitorsCard;
        }}
        deckAnalyticsTabs?.querySelectorAll("button").forEach((button) => button.classList.toggle("is-active", button.dataset.window === "7"));
        renderDeckAnalyticsDaily("7");
        deckAnalyticsModal?.classList.add("is-visible");
        deckAnalyticsModal?.setAttribute("aria-hidden", "false");
      }}

      deckForm?.addEventListener("submit", async (event) => {{
        event.preventDefault();
        if (deckSubmitButton) {{
          deckSubmitButton.disabled = true;
          deckSubmitButton.textContent = "GENERATING...";
        }}
        deckStatus.innerHTML = "Generating deck. This can take a minute...";
        if (deckOfferPayloadInput) {{
          deckOfferPayloadInput.value = JSON.stringify(collectOfferPayload());
        }}
        const formData = new FormData(deckForm);
        formData.delete("include_recommended_plan");
        formData.append("include_recommended_plan", deckIncludePlanCheckbox?.checked ? "true" : "false");
        ["amazon", "tiktok_shop", "shopify", "3pl", "shipping_os"].forEach((channel) => formData.append("channels", channel));
        try {{
          const response = await fetch("/admin/api/generate-deck", {{
            method: "POST",
            body: formData,
          }});
          const payload = await response.json().catch(() => ({{ detail: "Deck generation failed." }}));
          if (!response.ok) {{
            // PR41: FastAPI returns several error shapes. Render each
            // legibly instead of stringifying objects to "[object Object]":
            //   - string detail        → "Target product is required."
            //   - array of validation  → "field required: csv_files"
            //   - structured object    → JSON.stringify as last resort
            const _formatErr = (err) => {{
              if (err == null) return "Deck generation failed.";
              if (typeof err === "string") return err;
              if (Array.isArray(err)) {{
                return err.map((e) => {{
                  if (typeof e === "string") return e;
                  const loc = (e && e.loc) ? e.loc.filter((p) => p !== "body").join(".") : "";
                  const msg = (e && e.msg) || "validation error";
                  return loc ? `${{loc}}: ${{msg}}` : msg;
                }}).join("; ");
              }}
              if (typeof err === "object") {{
                if (err.msg) return err.msg;
                try {{ return JSON.stringify(err); }} catch (_e) {{ return "Deck generation failed."; }}
              }}
              return String(err);
            }};
            deckStatus.textContent = _formatErr(payload.detail) || payload.message || "Deck generation failed.";
            if (deckSubmitButton) {{
              deckSubmitButton.disabled = false;
              deckSubmitButton.textContent = "GENERATE DECK";
            }}
            return;
          }}
          const details = payload.details || {{}};
          const openUrl = details.view_url ? `${{details.view_url}}?viewer=internal` : "";
          const attachCandidates = ((details.deal_match_resolution || {{}}).candidates || [])
            .filter((candidate) => candidate.kind === "deal" && candidate.hubspot_deal_id)
            .slice(0, 3);
          const attachCandidateHtml = (details.attachment_status === "needs_review" && attachCandidates.length)
            ? `<div class="deck-success-row"><label>HubSpot match needs review</label><div class="deck-url-group">${{attachCandidates.map((candidate) => `<button type="button" class="deck-attach-deal" data-run-id="${{escapeHtml(String(details.run_id || ""))}}" data-deal-id="${{escapeHtml(candidate.hubspot_deal_id)}}">Attach ${{escapeHtml(candidate.label || candidate.hubspot_deal_id)}} (${{escapeHtml(String(candidate.confidence || ""))}})</button>`).join("")}}</div></div>`
            : "";
          const createdRun = {{
            id: details.run_id,
            design_title: details.design_title,
            view_url: details.view_url,
            attachment_status: details.attachment_status || "unmatched",
            attachment_status_label: details.attachment_status_label || details.attachment_status || "Unmatched",
            attachment_status_detail: details.attachment_status_detail || "",
            channels: ["amazon", "tiktok_shop", "shopify", "3pl", "shipping_os"],
            started_at: new Date().toISOString(),
            view_analytics: {{
              internal: {{ unique_visitors: 0, total_visits: 0, first_viewed_at: "", last_viewed_at: "", daily_counts: {{ "7": {{}}, "30": {{}}, "90": {{}}, "all": {{}} }} }},
              external: {{ unique_visitors: 0, total_visits: 0, first_viewed_at: "", last_viewed_at: "", daily_counts: {{ "7": {{}}, "30": {{}}, "90": {{}}, "all": {{}} }} }},
            }},
          }};
          if (deckRunList) {{
            const empty = deckRunList.querySelector(".empty");
            if (empty) empty.remove();
            deckRunList.insertAdjacentHTML("afterbegin", buildDeckRunHtml(createdRun));
          }}
          // Don't auto-open. Browsers (esp. Chrome) sometimes refocus an
          // already-open tab matching the URL, which made re-runs feel like
          // they were "pushing me to the existing deck". Show both URLs in
          // the success card with copy buttons; user clicks what they want.
          const externalUrl = details.view_url || "";
          const internalUrl = externalUrl ? `${{externalUrl}}?viewer=internal` : "";
          if (externalUrl) {{
            const safeExt = escapeHtml(externalUrl);
            const safeInt = escapeHtml(internalUrl);
            deckStatus.innerHTML = `
              <div class="deck-success-card">
                <div class="deck-success-head">
                  <strong>Deck #${{details.run_id}} generated.</strong>
                  <span class="muted">${{escapeHtml(details.design_title || "")}}</span>
                </div>
                <div class="deck-success-row">
                  <label>Internal preview <span class="muted">(counts as Internal view)</span></label>
                  <div class="deck-url-group">
                    <input type="text" readonly value="${{safeInt}}" />
                    <button type="button" class="deck-url-copy" data-copy="${{safeInt}}">Copy</button>
                    <a href="${{safeInt}}" target="_blank" rel="noreferrer">Open</a>
                  </div>
                </div>
                <div class="deck-success-row">
                  <label>Share with prospect <span class="muted">(counts as External view)</span></label>
                  <div class="deck-url-group">
                    <input type="text" readonly value="${{safeExt}}" />
                    <button type="button" class="deck-url-copy" data-copy="${{safeExt}}">Copy</button>
                    <a href="${{safeExt}}" target="_blank" rel="noreferrer">Open</a>
                  </div>
                </div>
                <div class="deck-success-row">
                  <label>Story (markdown companion) <span class="muted">read-aloud version for sales calls</span></label>
                  <div class="deck-url-group">
                    <a href="${{safeExt}}/story" target="_blank" rel="noreferrer">Open Story</a>
                    <a href="${{safeExt}}/story.md" target="_blank" rel="noreferrer">Download .md</a>
                  </div>
                </div>
                ${{attachCandidateHtml}}
              </div>`;
          }} else {{
            deckStatus.textContent = "Deck generated.";
          }}
          if (deckSubmitButton) {{
            deckSubmitButton.disabled = false;
            deckSubmitButton.textContent = "GENERATE DECK";
          }}
        }} catch (_error) {{
          deckStatus.textContent = "Deck generation failed before a response came back.";
          if (deckSubmitButton) {{
            deckSubmitButton.disabled = false;
            deckSubmitButton.textContent = "GENERATE DECK";
          }}
        }}
      }});

      deckAddOfferButton?.addEventListener("click", () => {{
        if (!deckOfferList) return;
        const nextIndex = deckOfferList.querySelectorAll(".offer-editor").length;
        deckOfferList.appendChild(buildOfferEditor(nextIndex));
        syncOfferEditorTitles();
      }});

      deckOfferList?.addEventListener("click", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const toggle = target.closest(".offer-editor-toggle");
        if (!toggle) return;
        const editor = toggle.closest(".offer-editor");
        toggleOfferEditor(editor);
      }});

      deckOfferList?.addEventListener("input", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        if (target.classList.contains("offer-title")) {{
          syncOfferEditorTitles();
        }}
      }});

      document.addEventListener("click", (event) => {{
        const target = event.target;
        if (!(target instanceof HTMLElement)) return;
        const analyticsButton = target.closest(".analytics-button");
        if (analyticsButton) {{
          try {{
            openDeckAnalytics(JSON.parse(analyticsButton.getAttribute("data-analytics") || "{{}}"));
          }} catch (_error) {{
            openDeckAnalytics({{}});
          }}
        }}
      }});

      deckAnalyticsClose?.addEventListener("click", () => {{
        deckAnalyticsModal?.classList.remove("is-visible");
        deckAnalyticsModal?.setAttribute("aria-hidden", "true");
      }});

      deckAnalyticsModal?.addEventListener("click", (event) => {{
        if (event.target === deckAnalyticsModal) {{
          deckAnalyticsModal.classList.remove("is-visible");
          deckAnalyticsModal.setAttribute("aria-hidden", "true");
        }}
      }});

      deckAnalyticsTabs?.querySelectorAll("button").forEach((button) => {{
        button.addEventListener("click", () => {{
          deckAnalyticsTabs.querySelectorAll("button").forEach((node) => node.classList.toggle("is-active", node === button));
          renderDeckAnalyticsDaily(button.dataset.window || "7");
        }});
      }});

      syncOfferEditorTitles();
    </script>
  </body>
</html>"""


def render_executive_page(data: ExecutiveData, *, user: dict | None = None) -> str:
    payload_json = json.dumps(executive_data_to_dict(data)).replace("</", "<\\/")
    latest_sync = format_date_label(data.latest_sync_at) if data.latest_sync_at else "not synced yet"
    executive_error = str((data.latest_run_summary or {}).get("executive_error", "") or "").strip()
    sync_state, sync_state_note = _sync_confidence_state(
        latest_sync_at=data.latest_sync_at,
        error_message=executive_error,
        stale_after_minutes=60,
    )
    sync_banner_primary = _sync_banner_primary_copy(
        latest_sync_at=data.latest_sync_at,
        error_message=executive_error,
        stale_after_minutes=60,
    )
    sync_banner_title = {
        "healthy": "Healthy",
        "stale": "Stale",
        "failed": "Failed",
    }[sync_state]
    def info_hint(text: str) -> str:
        escaped = html.escape(text, quote=True)
        return (
            '<span class="info-hint" tabindex="0">'
            '<span class="info-dot" aria-hidden="true">i</span>'
            f'<span class="tooltip-bubble" role="tooltip">{escaped}</span>'
            "</span>"
        )
    return f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>agent | Executive Summary</title>
    {render_agent_favicon_links()}
    <link rel="preconnect" href="https://fonts.googleapis.com">
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Montserrat:wght@700;800&display=swap" rel="stylesheet">
    <link rel="stylesheet" href="/static/admin.css?v=2">
    <style>
      :root {{
        --dark-blue: #2B3644;
        --alt-dark-blue: #33445C;
        --light-blue: #85BBDA;
        --brown: #BFA889;
        --light-brown: #F9F7F3;
        --white: #FFFFFF;
        --text: #2B3644;
        --border: rgba(43, 54, 68, 0.10);
        --shadow: rgba(43, 54, 68, 0.10);
      }}
      * {{ box-sizing: border-box; }}
      body {{
        margin: 0;
        background: var(--light-brown);
        color: var(--text);
        font-family: "Inter", "Segoe UI", sans-serif;
      }}
      a {{ color: var(--dark-blue); text-decoration: none; }}
      {render_agent_nav_styles()}
      .shell {{
        max-width: 1320px;
        margin: 0 auto;
        padding: 32px 24px 72px;
      }}
      .workspace {{
        background: var(--white);
        border: 1px solid var(--border);
        border-radius: 28px;
        box-shadow: 0 18px 40px var(--shadow);
        padding: 28px;
      }}
      .page-header {{
        display: grid;
        grid-template-columns: minmax(0, 1.25fr) minmax(280px, 0.75fr);
        gap: 24px;
        align-items: end;
        padding-bottom: 22px;
        border-bottom: 1px solid var(--border);
        margin-bottom: 24px;
      }}
      .eyebrow {{
        display: inline-block;
        padding: 12px 18px;
        border-radius: 6px;
        background: var(--dark-blue);
        color: var(--white);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 16px;
        letter-spacing: 0.06em;
        text-transform: uppercase;
        margin-bottom: 18px;
      }}
      .page-title {{
        margin: 0;
        font-family: "Montserrat", sans-serif;
        font-weight: 800;
        font-size: 60px;
        line-height: 0.94;
        letter-spacing: -0.02em;
        color: var(--dark-blue);
      }}
      .highlight {{
        color: var(--light-blue);
      }}
      .page-copy {{
        font-size: 18px;
        line-height: 1.5;
        color: var(--dark-blue);
      }}
      .confidence-banner {{
        position: sticky;
        /* Follow the full visible navigation, including responsive changes. */
        top: var(--agent-topbar-height, 126px);
        z-index: 30;
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 16px;
        padding: 16px 18px;
        border-radius: 18px;
        border: 2px solid rgba(133, 187, 218, 0.34);
        margin-bottom: 18px;
        background-color: var(--white);
        background-image: linear-gradient(rgba(133, 187, 218, 0.22), rgba(133, 187, 218, 0.22));
        box-shadow: 0 16px 28px rgba(43, 54, 68, 0.10);
      }}
      .confidence-banner.stale {{
        background-image: linear-gradient(rgba(191, 168, 137, 0.26), rgba(191, 168, 137, 0.26));
        border-color: rgba(191, 168, 137, 0.55);
      }}
      .confidence-banner.failed {{
        background-image: linear-gradient(rgba(139, 76, 66, 0.22), rgba(139, 76, 66, 0.22));
        border-color: rgba(139, 76, 66, 0.48);
      }}
      .confidence-copy {{
        display: grid;
        gap: 4px;
      }}
      .confidence-copy strong {{
        font-family: "Montserrat", sans-serif;
        font-size: 16px;
        letter-spacing: 0.04em;
        text-transform: uppercase;
      }}
      .confidence-copy span {{
        font-size: 14px;
        line-height: 1.4;
      }}
      .confidence-copy time {{
        font-weight: 600;
      }}
      .confidence-banner button {{
        border: 0;
        border-radius: 999px;
        background: var(--dark-blue);
        color: var(--white);
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        font-weight: 700;
        letter-spacing: 0.04em;
        padding: 12px 18px;
        cursor: pointer;
      }}
      .owner-focus-card {{
        background: rgba(133, 187, 218, 0.10);
        border: 1px solid rgba(133, 187, 218, 0.25);
        border-radius: 18px;
        padding: 18px 20px;
        margin: 0 0 18px;
      }}
      .owner-focus-card h2 {{
        margin: 0 0 8px;
        font-family: "Montserrat", sans-serif;
        font-size: 24px;
        letter-spacing: 0.01em;
      }}
      .heading-line {{
        display: inline-flex;
        align-items: center;
        gap: 8px;
      }}
      .info-hint {{
        position: relative;
        display: inline-flex;
        align-items: center;
      }}
      .info-dot {{
        display: inline-flex;
        align-items: center;
        justify-content: center;
        width: 18px;
        height: 18px;
        border-radius: 999px;
        background: rgba(133, 187, 218, 0.18);
        color: var(--alt-dark-blue);
        font-family: "Montserrat", sans-serif;
        font-size: 11px;
        font-weight: 700;
        line-height: 1;
        cursor: help;
      }}
      .tooltip-bubble {{
        position: absolute;
        left: 50%;
        bottom: calc(100% + 10px);
        transform: translateX(-50%) translateY(4px);
        width: min(260px, 60vw);
        padding: 10px 12px;
        border-radius: 12px;
        background: var(--alt-dark-blue);
        color: var(--white);
        font-family: "Inter", "Segoe UI", sans-serif;
        font-size: 13px;
        line-height: 1.45;
        box-shadow: 0 10px 24px rgba(43, 54, 68, 0.18);
        opacity: 0;
        visibility: hidden;
        pointer-events: none;
        transition: opacity 120ms ease, transform 120ms ease, visibility 120ms ease;
        z-index: 20;
      }}
      .tooltip-bubble::after {{
        content: "";
        position: absolute;
        left: 50%;
        top: 100%;
        width: 10px;
        height: 10px;
        background: var(--alt-dark-blue);
        transform: translateX(-50%) rotate(45deg);
      }}
      .info-hint:hover .tooltip-bubble,
      .info-hint:focus .tooltip-bubble,
      .info-hint:focus-within .tooltip-bubble {{
        opacity: 1;
        visibility: visible;
        transform: translateX(-50%) translateY(0);
      }}
      .owner-focus-card p {{
        margin: 0;
        font-size: 16px;
        line-height: 1.5;
      }}
      .filters {{
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        gap: 12px;
        margin-bottom: 20px;
      }}
      .filter label {{
        display: grid;
        gap: 6px;
        font-family: "Montserrat", sans-serif;
        font-size: 13px;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.04em;
      }}
      .filter select {{
        width: 100%;
        padding: 12px 14px;
        border-radius: 12px;
        border: 2px solid rgba(43, 54, 68, 0.14);
        font-family: "Inter", "Segoe UI", sans-serif;
        font-size: 15px;
        color: var(--dark-blue);
        background: var(--white);
      }}
      .kpis {{
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        gap: 14px;
        margin-bottom: 24px;
      }}
      .kpi {{
        background: var(--white);
        border: 2px solid var(--border);
        border-radius: 18px;
        padding: 18px;
      }}
      .kpi span {{
        display: block;
        font-family: "Montserrat", sans-serif;
        font-size: 14px;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        margin-bottom: 12px;
      }}
      .kpi strong {{
        display: block;
        font-family: "Montserrat", sans-serif;
        font-size: 34px;
        line-height: 1;
        margin-bottom: 8px;
      }}
      .kpi a {{
        color: inherit;
        text-decoration: underline;
        text-decoration-thickness: 2px;
        text-underline-offset: 3px;
      }}
      .kpi small {{
        display: block;
        font-size: 14px;
        line-height: 1.4;
      }}
      .section {{
        min-width: 0;
        max-width: 100%;
        background: var(--white);
        border: 2px solid var(--border);
        border-radius: 20px;
        padding: 20px;
        margin-bottom: 18px;
      }}
      .module-state {{
        border-radius: 14px;
        padding: 14px 16px;
        margin-bottom: 16px;
        background: rgba(191, 168, 137, 0.16);
        border: 1px solid rgba(191, 168, 137, 0.30);
        font-size: 14px;
        line-height: 1.45;
      }}
      .module-state.failed {{
        background: rgba(139, 76, 66, 0.16);
        border-color: rgba(139, 76, 66, 0.30);
      }}
      .section details.secondary-disclosure > summary {{
        cursor: pointer;
        font-family: "Montserrat", sans-serif;
        font-size: 14px;
        font-weight: 700;
        letter-spacing: 0.04em;
        text-transform: uppercase;
        margin-bottom: 16px;
      }}
      .secondary-grid {{
        display: grid;
        min-width: 0;
        gap: 18px;
      }}
      .secondary-grid > *, #scorecard-table {{ min-width: 0; max-width: 100%; }}
      details.secondary-disclosure:not([open]) > .secondary-grid {{ display:none; }}
      .section h2 {{
        margin: 0 0 16px;
        font-family: "Montserrat", sans-serif;
        font-size: 28px;
        letter-spacing: 0.01em;
      }}
      table {{
        width: 100%;
        border-collapse: collapse;
      }}
      th, td {{
        text-align: left;
        padding: 10px 8px;
        border-bottom: 1px solid rgba(43, 54, 68, 0.08);
        font-size: 14px;
        vertical-align: top;
      }}
      th {{
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
      }}
      .dist-list {{
        display: grid;
        gap: 10px;
      }}
      .dist-row {{
        display: grid;
        grid-template-columns: 160px 1fr auto;
        gap: 12px;
        align-items: center;
      }}
      .dist-row span {{
        font-size: 14px;
      }}
      .dist-bar {{
        height: 10px;
        border-radius: 999px;
        background: rgba(43, 54, 68, 0.08);
        overflow: hidden;
      }}
      .dist-bar-fill {{
        height: 100%;
        background: var(--light-blue);
      }}
      .pill {{
        display: inline-flex;
        align-items: center;
        border-radius: 999px;
        padding: 6px 10px;
        font-family: "Montserrat", sans-serif;
        font-size: 11px;
        font-weight: 700;
        background: rgba(133, 187, 218, 0.18);
      }}
      .risk-list {{
        display: grid;
        gap: 12px;
      }}
      .risk-item {{
        background: var(--light-brown);
        border: 1px solid rgba(43,54,68,0.08);
        border-left: 6px solid var(--light-blue);
        border-radius: 16px;
        padding: 14px 16px;
      }}
      .risk-item.overdue {{
        border-left-color: var(--dark-blue);
        background: rgba(51, 68, 92, 0.06);
      }}
      .risk-item.review {{
        border-left-color: var(--brown);
      }}
      .risk-meta {{
        display: flex;
        flex-wrap: wrap;
        gap: 8px;
        margin-bottom: 8px;
      }}
      .risk-item h3 {{
        margin: 0 0 8px;
        font-family: "Montserrat", sans-serif;
        font-size: 20px;
      }}
      .risk-item p {{
        margin: 0 0 6px;
        font-size: 14px;
        line-height: 1.45;
      }}
      .snapshot {{
        display: grid;
        gap: 10px;
      }}
      .snapshot-row {{
        display: flex;
        justify-content: space-between;
        gap: 12px;
        padding: 8px 0;
        border-bottom: 1px solid rgba(43, 54, 68, 0.08);
      }}
      .snapshot-row:last-child {{
        border-bottom: 0;
      }}
      .snapshot-row span {{
        font-family: "Montserrat", sans-serif;
        font-size: 12px;
        text-transform: uppercase;
        letter-spacing: 0.04em;
      }}
      .snapshot-row strong {{
        font-size: 14px;
      }}
      .empty {{
        font-size: 15px;
        line-height: 1.5;
      }}
      .footer-bar {{
        height: 18px;
        background: var(--alt-dark-blue);
        margin-top: 72px;
      }}
      @media (max-width: 1180px) {{
        .page-header, .layout, .filters, .kpis {{
          grid-template-columns: 1fr;
        }}
      }}
      @media (max-width: 860px) {{
        .shell {{
          padding: 24px 14px 56px;
        }}
        .workspace {{
          padding: 18px 16px;
        }}
        .page-title {{
          font-size: 38px;
        }}
        .heading-line {{ display:flex; flex-wrap:wrap; }}
        #scorecard-table {{ overflow-x:auto; -webkit-overflow-scrolling:touch; }}
        #scorecard-table table {{ min-width:610px; }}
        .section {{ padding:16px; }}
        .section h2 {{ font-size:23px; }}
      }}
    </style>
  </head>
  <body>
    {render_agent_nav("executive", executive_section="executive", user=user)}
    <div id="agent-main-content" class="shell app-container app-page" role="main">
      <div class="workspace">
        <section class="page-header">
          <div>
            <div class="eyebrow">Executive · Sales</div>
            <h1 class="page-title">Sales pipeline <span class="highlight">Health</span>.</h1>
          </div>
          <div class="page-copy">
            Leadership view for AE performance and pipeline risk. This page covers Sales—not company-wide finance, operations, advertising, fulfillment, or HR. Latest ClickUp sync: {html.escape(latest_sync)}.
          </div>
        </section>

        <nav class="app-command-bar" aria-label="Other executive operating areas">
          <span><strong>Open another operating area:</strong></span>
          <a href="/admin/finances">Finance</a>
          <a href="/admin/building">Building</a>
          <a href="/admin/advertising/audit">Advertising</a>
          <a href="/admin/fulfillment/sales">Fulfillment</a>
          <a href="/admin/hr">HR</a>
        </nav>

        <section class="confidence-banner {html.escape(sync_state)}">
          <div class="confidence-copy">
            <strong>{html.escape(sync_banner_primary)}</strong>
            <span title="{html.escape(f'Last successful sync: {latest_sync}')}">
              {html.escape(sync_banner_title)} state. <time datetime="{html.escape(data.latest_sync_at.isoformat() if data.latest_sync_at else '')}">{html.escape(latest_sync)}</time>
            </span>
          </div>
          <button id="executive-sync-button" type="button">Sync now</button>
        </section>

        <section class="kpis" id="kpi-grid"></section>

        <section class="owner-focus-card">
          <h2 class="heading-line">Top owner at risk {info_hint("Fastest owner-level handoff from signal to action. Opens the overdue queue for the owner carrying the most overdue risk.")}</h2>
          <p id="owner-focus-copy">Loading owner risk focus...</p>
        </section>

        <section class="filters">
          <div class="filter">
            <label for="owner-filter">Owner</label>
            <select id="owner-filter"></select>
          </div>
          <div class="filter">
            <label for="status-filter">Status</label>
            <select id="status-filter"></select>
          </div>
          <div class="filter">
            <label for="source-filter">Source</label>
            <select id="source-filter"></select>
          </div>
          <div class="filter">
            <label for="urgency-filter">Urgency</label>
            <select id="urgency-filter"></select>
          </div>
        </section>

        <section class="section">
          <h2 class="heading-line">At-risk leads {info_hint("Prioritized by urgency first, then late stage, then time since last touch, then parseable value.")}</h2>
          <div class="risk-list" id="risk-list"></div>
        </section>

        <section class="section">
          <details class="secondary-disclosure">
            <summary>Show secondary breakdowns</summary>
            <div class="secondary-grid">
            <section class="section">
              <h2 class="heading-line">Executive summary {info_hint("Leadership readout generated from the current active ClickUp mirror, response signals, and stale-priority logic.")}</h2>
              <p id="summary-text">{html.escape(data.summary_text)}</p>
            </section>
            <section class="section">
              <h2 class="heading-line">AE scorecard {info_hint("Owner-level view of active pipeline, overdue risk, late-stage exposure, and parseable value totals.")}</h2>
              <div id="scorecard-table"></div>
            </section>
            <section class="section">
              <h2 class="heading-line">Leads by status {info_hint("Current pipeline mix across the active ClickUp sales statuses.")}</h2>
              <div class="dist-list" id="status-distribution"></div>
            </section>
            <section class="section">
              <h2 class="heading-line">Leads by source {info_hint("Distribution of the current active pipeline by lead source.")}</h2>
              <div class="dist-list" id="source-distribution"></div>
            </section>
            <section class="section">
              <h2 class="heading-line">Last-touch aging {info_hint("How long it has been since the most recent meaningful touch on each active lead.")}</h2>
              <div class="dist-list" id="aging-distribution"></div>
            </section>
            <section class="section">
              <h2 class="heading-line">Late-stage mix {info_hint("Pipeline concentration in qualified, needs offer, offered, and negotiating stages.")}</h2>
              <div class="dist-list" id="late-stage-distribution"></div>
            </section>
            <section class="section">
              <h2 class="heading-line">Response and hygiene {info_hint("Inbound reply activity, mailbox signals, and missing hygiene items that can slow deal movement.")}</h2>
              <div class="snapshot" id="hygiene-snapshot"></div>
              <div id="owner-response"></div>
            </section>
            </div>
          </details>
        </section>
      </div>
    </div>
    <div class="footer-bar" aria-hidden="true"></div>
    <script>
      const executiveData = {payload_json};
      const executiveSyncState = {json.dumps(sync_state)};
      const executiveSyncButton = document.getElementById("executive-sync-button");
      const ownerFilter = document.getElementById("owner-filter");
      const statusFilter = document.getElementById("status-filter");
      const sourceFilter = document.getElementById("source-filter");
      const urgencyFilter = document.getElementById("urgency-filter");
      const ownerFocusCopy = document.getElementById("owner-focus-copy");

      function formatNumber(value) {{
        return new Intl.NumberFormat("en-US").format(Number(value || 0));
      }}

      function formatCurrency(value) {{
        if (value === null || value === undefined || Number.isNaN(Number(value))) return "n/a";
        return new Intl.NumberFormat("en-US", {{ style: "currency", currency: "USD", maximumFractionDigits: 0 }}).format(Number(value));
      }}

      function formatPercent(value) {{
        return `${{Math.round(Number(value || 0))}}%`;
      }}

      function formatSourceLabel(value) {{
        return value && String(value).trim() ? value : "Unknown";
      }}

      function renderInfoHint(text) {{
        return `<span class="info-hint" tabindex="0"><span class="info-dot" aria-hidden="true">i</span><span class="tooltip-bubble" role="tooltip">${{text}}</span></span>`;
      }}

      function adminQueueUrl(ownerName) {{
        const params = new URLSearchParams();
        if (ownerName) params.set("owner", ownerName);
        params.set("urgency", "overdue");
        return `/admin?${{params.toString()}}#owner-priorities`;
      }}

      function initFilters() {{
        const filterDefs = [
          [ownerFilter, ["all", ...(executiveData.filters.owners || [])]],
          [statusFilter, ["all", ...(executiveData.filters.statuses || [])]],
          [sourceFilter, ["all", ...(executiveData.filters.sources || [])]],
          [urgencyFilter, ["all", ...(executiveData.filters.urgencies || [])]],
        ];
        filterDefs.forEach(([element, values]) => {{
          element.innerHTML = values
            .map((value) => `<option value="${{value}}">${{value === "all" ? "All" : (element === sourceFilter ? formatSourceLabel(value) : value)}}</option>`)
            .join("");
          element.addEventListener("change", renderExecutiveView);
        }});
      }}

      function getFilteredLeads() {{
        const selectedOwner = ownerFilter.value;
        const selectedStatus = statusFilter.value;
        const selectedSource = sourceFilter.value;
        const selectedUrgency = urgencyFilter.value;

        return (executiveData.lead_records || []).filter((lead) => {{
          return (
            (selectedOwner === "all" || lead.owner_name === selectedOwner) &&
            (selectedStatus === "all" || lead.status === selectedStatus) &&
            (selectedSource === "all" || lead.source === selectedSource) &&
            (selectedUrgency === "all" || lead.urgency === selectedUrgency)
          );
        }});
      }}

      function distributionRows(items) {{
        const maxCount = Math.max(1, ...items.map((item) => item.count || 0));
        return items.map((item) => `
          <div class="dist-row">
            <span>${{formatSourceLabel(item.label)}}</span>
            <div class="dist-bar"><div class="dist-bar-fill" style="width:${{Math.max(6, (item.count / maxCount) * 100)}}%"></div></div>
            <strong>${{formatNumber(item.count)}}</strong>
          </div>
        `).join("");
      }}

      function aggregateOwnerScorecards(leads) {{
        const ownerMap = new Map();
        const mailboxMap = new Map((executiveData.mailbox_signals_by_owner || []).map((item) => [item.owner_name, item.count]));
        leads.forEach((lead) => {{
          const key = lead.owner_name || "Assigned AE";
          if (!ownerMap.has(key)) {{
            ownerMap.set(key, {{
              owner_name: key,
              active_leads: 0,
              overdue_count: 0,
              review_count: 0,
              touchAges: [],
              late_stage_leads: 0,
              late_stage_stale_leads: 0,
              mailbox_signals_pending: mailboxMap.get(key) || 0,
              value_total: 0,
              has_value: false,
            }});
          }}
          const row = ownerMap.get(key);
          row.active_leads += 1;
          if (lead.urgency === "overdue") row.overdue_count += 1;
          if (lead.urgency === "needs_immediate_review") row.review_count += 1;
          if (lead.days_since_touch !== null && lead.days_since_touch !== undefined) row.touchAges.push(Number(lead.days_since_touch));
          if (lead.late_stage) row.late_stage_leads += 1;
          if (lead.late_stage_stale) row.late_stage_stale_leads += 1;
          if (lead.value_numeric !== null && lead.value_numeric !== undefined) {{
            row.value_total += Number(lead.value_numeric);
            row.has_value = true;
          }}
        }});
        return Array.from(ownerMap.values())
          .map((row) => ({{
            ...row,
            avg_days_since_touch: row.touchAges.length ? (row.touchAges.reduce((sum, value) => sum + value, 0) / row.touchAges.length).toFixed(1) : "n/a",
          }}))
          .sort((a, b) => (
            b.overdue_count - a.overdue_count ||
            b.review_count - a.review_count ||
            b.late_stage_stale_leads - a.late_stage_stale_leads ||
            b.active_leads - a.active_leads ||
            a.owner_name.localeCompare(b.owner_name)
          ));
      }}

      function renderKpis(leads) {{
        if (executiveSyncState === "failed") {{
          document.getElementById("kpi-grid").innerHTML = '<section class="module-state failed">Executive metrics hidden because sync failed. Run sync now before using this page.</section>';
          return;
        }}
        const pipelineValue = leads.reduce((sum, lead) => sum + Number(lead.value_numeric || 0), 0);
        const ownerRows = aggregateOwnerScorecards(leads);
        const topOwner = ownerRows[0];
        const overdueCount = leads.filter((lead) => lead.urgency === "overdue").length;
        const lateStageStaleCount = leads.filter((lead) => lead.late_stage_stale).length;
        const kpis = [
          ["Active leads", leads.length, `${{formatNumber(leads.length)}} active -> inspect queue if risk rises`, "number", "Current active pipeline in the filtered view."],
          ["Pipeline value", pipelineValue, "Parseable close value -> focus on at-risk revenue", "currency", "Only leads with parseable value are included in this rollup."],
          ["Overdue", overdueCount, `${{formatNumber(overdueCount)}} overdue -> clear these first`, "number", "Leads whose follow-up window has already passed."],
          ["Late-stage stale", lateStageStaleCount, `${{formatNumber(lateStageStaleCount)}} at risk -> review today`, "number", "Late-stage leads that are overdue or require immediate review."],
          ["Top owner at risk", topOwner ? `${{topOwner.owner_name}} (${{formatNumber(topOwner.overdue_count)}})` : "None", topOwner ? "Inspect queue" : "No overdue owner risk", "text", "Owner carrying the highest overdue concentration in the filtered view."],
        ];
        document.getElementById("kpi-grid").innerHTML = kpis.map(([label, value, note, type, tooltip]) => `
          <section class="kpi">
            <span class="heading-line">${{label}} ${{renderInfoHint(tooltip)}}</span>
            <strong>${{type === "currency" ? formatCurrency(value) : type === "text" && topOwner ? `<a href="${{adminQueueUrl(topOwner.owner_name)}}">${{value}}</a>` : type === "text" ? value : formatNumber(value)}}</strong>
            <small>${{note}}</small>
          </section>
        `).join("");
        if (executiveSyncState === "stale") {{
          document.getElementById("kpi-grid").insertAdjacentHTML("afterbegin", '<section class="module-state">Executive metrics may be stale. Run sync now before using this page for current pipeline decisions.</section>');
        }}
      }}

      function renderOwnerFocus(leads) {{
        if (!ownerFocusCopy) return;
        if (executiveSyncState === "failed") {{
          ownerFocusCopy.textContent = "Owner risk is hidden because sync failed.";
          return;
        }}
        const ownerRows = aggregateOwnerScorecards(leads);
        const topOwner = ownerRows[0];
        if (!topOwner || !topOwner.overdue_count) {{
          ownerFocusCopy.textContent = "No overdue owner risk in the current filtered view.";
          return;
        }}
        ownerFocusCopy.innerHTML = `Top owner at risk: <a href="${{adminQueueUrl(topOwner.owner_name)}}">${{topOwner.owner_name}}</a> with ${{formatNumber(topOwner.overdue_count)}} overdue lead${{topOwner.overdue_count === 1 ? "" : "s"}}. Open the queue and clear those first.`;
      }}

      function renderScorecards(leads) {{
        const rows = aggregateOwnerScorecards(leads);
        const container = document.getElementById("scorecard-table");
        if (!rows.length) {{
          container.innerHTML = '<p class="empty">No active leads match the current filters.</p>';
          return;
        }}
        container.innerHTML = `
          <table>
            <thead>
              <tr>
                <th>Owner</th>
                <th>Active</th>
                <th>Overdue</th>
                <th>Review</th>
                <th>Avg touch age</th>
                <th>Late stage</th>
                <th>Late-stage stale</th>
                <th>Mailbox</th>
                <th>Value</th>
              </tr>
            </thead>
            <tbody>
              ${{rows.map((row) => `
                <tr>
                  <td>${{row.owner_name}}</td>
                  <td>${{formatNumber(row.active_leads)}}</td>
                  <td>${{formatNumber(row.overdue_count)}}</td>
                  <td>${{formatNumber(row.review_count)}}</td>
                  <td>${{row.avg_days_since_touch}}</td>
                  <td>${{formatNumber(row.late_stage_leads)}}</td>
                  <td>${{formatNumber(row.late_stage_stale_leads)}}</td>
                  <td>${{formatNumber(row.mailbox_signals_pending)}}</td>
                  <td>${{row.has_value ? formatCurrency(row.value_total) : "n/a"}}</td>
                </tr>
              `).join("")}}
            </tbody>
          </table>
        `;
      }}

      function renderDistributions(leads) {{
        const statusCounter = new Map();
        const sourceCounter = new Map();
        const agingCounter = new Map([["0-2 days", 0], ["3-7 days", 0], ["8-14 days", 0], ["15+ days", 0], ["No touch", 0]]);
        const lateStageCounter = new Map([["working qualified", 0], ["working needs offer", 0], ["working offered", 0], ["working negotiating", 0]]);

        leads.forEach((lead) => {{
          statusCounter.set(lead.status, (statusCounter.get(lead.status) || 0) + 1);
          sourceCounter.set(lead.source, (sourceCounter.get(lead.source) || 0) + 1);
          if (lead.days_since_touch === null || lead.days_since_touch === undefined) agingCounter.set("No touch", (agingCounter.get("No touch") || 0) + 1);
          else if (lead.days_since_touch <= 2) agingCounter.set("0-2 days", (agingCounter.get("0-2 days") || 0) + 1);
          else if (lead.days_since_touch <= 7) agingCounter.set("3-7 days", (agingCounter.get("3-7 days") || 0) + 1);
          else if (lead.days_since_touch <= 14) agingCounter.set("8-14 days", (agingCounter.get("8-14 days") || 0) + 1);
          else agingCounter.set("15+ days", (agingCounter.get("15+ days") || 0) + 1);

          const statusKey = (lead.status || "").toLowerCase();
          if (lateStageCounter.has(statusKey)) {{
            lateStageCounter.set(statusKey, (lateStageCounter.get(statusKey) || 0) + 1);
          }}
        }});

        const statusRows = Array.from(statusCounter.entries()).sort((a, b) => b[1] - a[1]).map(([label, count]) => ({{ label, count }}));
        const sourceRows = Array.from(sourceCounter.entries()).sort((a, b) => b[1] - a[1]).map(([label, count]) => ({{ label: formatSourceLabel(label), count }}));
        const agingRows = Array.from(agingCounter.entries()).map(([label, count]) => ({{ label, count }}));
        const lateStageRows = Array.from(lateStageCounter.entries()).map(([label, count]) => ({{ label, count }})).filter((item) => item.count > 0);

        document.getElementById("status-distribution").innerHTML = statusRows.length ? distributionRows(statusRows) : '<p class="empty">No status data for this filter set.</p>';
        document.getElementById("source-distribution").innerHTML = sourceRows.length ? distributionRows(sourceRows) : '<p class="empty">No source data for this filter set.</p>';
        document.getElementById("aging-distribution").innerHTML = distributionRows(agingRows);
        document.getElementById("late-stage-distribution").innerHTML = lateStageRows.length ? distributionRows(lateStageRows) : '<p class="empty">No late-stage leads in this filter set.</p>';
      }}

      function renderRiskList(leads) {{
        if (executiveSyncState === "failed") {{
          document.getElementById("risk-list").innerHTML = '<p class="empty module-copy">Risk view hidden because sync failed.</p>';
          return;
        }}
        const urgencyRank = {{ overdue: 0, needs_immediate_review: 1 }};
        const risks = [...leads].sort((a, b) => (
          (urgencyRank[a.urgency] ?? 99) - (urgencyRank[b.urgency] ?? 99) ||
          (b.late_stage ? 1 : 0) - (a.late_stage ? 1 : 0) ||
          (b.days_since_touch || 0) - (a.days_since_touch || 0) ||
          (b.value_numeric || 0) - (a.value_numeric || 0) ||
          a.task_name.localeCompare(b.task_name)
        )).slice(0, 10);

        const list = document.getElementById("risk-list");
        if (!risks.length) {{
          list.innerHTML = '<p class="empty module-copy">No overdue or review-risk leads match the current filters.</p>';
          return;
        }}
        list.innerHTML = risks.map((item) => `
          <article class="risk-item ${{item.urgency === "overdue" ? "overdue" : item.urgency === "needs_immediate_review" ? "review" : ""}}">
            <div class="risk-meta">
              <span class="pill">${{item.owner_name}}</span>
              <span class="pill">${{item.status}}</span>
              <span class="pill">${{item.source}}</span>
              <span class="pill">${{item.urgency.replaceAll("_", " ")}}</span>
            </div>
            <h3>${{item.task_name}}</h3>
            <p><strong>Days since last touch:</strong> ${{item.days_since_touch ?? "n/a"}} | <strong>Last-touch source:</strong> ${{item.last_touch_source || "n/a"}} | <strong>Value:</strong> ${{item.value_numeric !== null && item.value_numeric !== undefined ? formatCurrency(item.value_numeric) : (item.value_label || "n/a")}}</p>
            <p><strong>Latest context:</strong> ${{item.context_summary || "No recent comment or inbox context captured."}}</p>
            <p><strong>Next step:</strong> ${{item.next_step || "Review and define the next action."}}</p>
            ${{item.link_url ? `<p><a href="${{item.link_url}}" target="_blank" rel="noreferrer">Open ClickUp task</a></p>` : ""}}
          </article>
        `).join("");
      }}

      function renderResponseSection(leads) {{
        const hygiene = [
          ["Missing next action", leads.filter((lead) => lead.missing_next_action).length],
          ["Missing meeting outcome", leads.filter((lead) => lead.missing_meeting_outcome).length],
          ["Untouched new / contacted", leads.filter((lead) => lead.untouched_new_or_contacted).length],
          ["Inbound replies (7d)", executiveData.hygiene_counts.inbound_replies_last_7_days || 0],
          ["Mailbox signals (7d)", executiveData.hygiene_counts.mailbox_signals_last_7_days || 0],
        ];
        document.getElementById("hygiene-snapshot").innerHTML = hygiene.map(([label, value]) => `
          <div class="snapshot-row"><span>${{label}}</span><strong>${{formatNumber(value)}}</strong></div>
        `).join("");

        const selectedOwner = ownerFilter.value;
        const ownerReplies = (executiveData.inbound_replies_by_owner || []).filter((item) => selectedOwner === "all" || item.owner_name === selectedOwner);
        const ownerMailbox = (executiveData.mailbox_signals_by_owner || []).filter((item) => selectedOwner === "all" || item.owner_name === selectedOwner);
        const rows = [...new Set([...ownerReplies.map((item) => item.owner_name), ...ownerMailbox.map((item) => item.owner_name)])].map((owner) => ({{
          owner,
          replies: ownerReplies.find((item) => item.owner_name === owner)?.count || 0,
          mailbox: ownerMailbox.find((item) => item.owner_name === owner)?.count || 0,
        }})).sort((a, b) => (b.replies + b.mailbox) - (a.replies + a.mailbox) || a.owner.localeCompare(b.owner));

        const container = document.getElementById("owner-response");
        if (!rows.length) {{
          container.innerHTML = '<p class="empty" style="margin-top:16px;">No owner response signals available.</p>';
          return;
        }}
        container.innerHTML = `
          <table style="margin-top:16px;">
            <thead>
              <tr>
                <th>Owner</th>
                <th>Inbound replies</th>
                <th>Mailbox signals</th>
              </tr>
            </thead>
            <tbody>
              ${{rows.map((row) => `
                <tr>
                  <td>${{row.owner}}</td>
                  <td>${{formatNumber(row.replies)}}</td>
                  <td>${{formatNumber(row.mailbox)}}</td>
                </tr>
              `).join("")}}
            </tbody>
          </table>
        `;
      }}

      function renderExecutiveView() {{
        const leads = getFilteredLeads();
        renderKpis(leads);
        renderOwnerFocus(leads);
        renderScorecards(leads);
        renderDistributions(leads);
        renderRiskList(leads);
        renderResponseSection(leads);
      }}

      async function triggerExecutiveSync() {{
        if (!executiveSyncButton) return;
        executiveSyncButton.disabled = true;
        executiveSyncButton.textContent = "Syncing...";
        try {{
          const response = await fetch("/admin/api/sync-dashboard?background=true", {{ method: "POST" }});
          if (!response.ok) {{
            throw new Error("Unable to start sync.");
          }}
          window.setTimeout(() => window.location.reload(), 3000);
        }} catch (error) {{
          executiveSyncButton.textContent = "Sync failed";
          window.setTimeout(() => {{
            executiveSyncButton.disabled = false;
            executiveSyncButton.textContent = "Sync now";
          }}, 2000);
        }}
      }}

      initFilters();
      renderExecutiveView();
      if (executiveSyncButton) {{
        executiveSyncButton.addEventListener("click", triggerExecutiveSync);
      }}
      window.setTimeout(() => window.location.reload(), 60 * 60 * 1000);
    </script>
  </body>
</html>"""
