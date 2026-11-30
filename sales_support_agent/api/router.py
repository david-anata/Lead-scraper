"""API routes."""

from __future__ import annotations

import hmac
import logging
import os
import secrets
import hashlib
from typing import Optional
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import re
from urllib.parse import parse_qs, quote_plus
import traceback
from html import escape
from zoneinfo import ZoneInfo

import requests
from fastapi import APIRouter, File, Form, Header, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse, Response
from sqlalchemy import func, inspect, select, text

from main import (
    ICPBuildRequest as LeadBuildRequest,
    enqueue_lead_build,
    fetch_lead_run_status,
    get_lead_run_csv,
    get_missing_required_settings as get_missing_lead_builder_settings,
    load_settings as load_lead_builder_settings,
)

from sales_support_agent.config import get_missing_runtime_settings
from sales_support_agent.integrations.clickup import ClickUpAPIError, ClickUpClient
from sales_support_agent.integrations.gmail import GmailClient, GmailIntegrationError
from sales_support_agent.integrations.slack import SlackClient
from sales_support_agent.jobs.daily_digest import DailyDigestJob
from sales_support_agent.jobs.mailbox_sync import GmailMailboxSyncJob
from sales_support_agent.jobs.stale_leads import StaleLeadJob
from sales_support_agent.models.database import session_scope
from sales_support_agent.models.entities import (
    AutomationRun,
    DeckSectionView,
    DeckVisitSession,
    LeadMirror,
)
from sales_support_agent.models.schemas import (
    ApiMessage,
    CommunicationEventRequest,
    DailyDigestRunRequest,
    DiscoveryRequest,
    GmailSyncRequest,
    StaleLeadRunRequest,
    SyncRequest,
)
from sales_support_agent.services.communications import CommunicationService
from sales_support_agent.services.admin_auth import (
    admin_login_enabled,
    create_admin_session_token,
    create_signed_state_token,
    get_session_user,
    password_login_enabled,
    read_signed_state_token,
    validate_admin_session_token,
    verify_admin_password,
)
from sales_support_agent.services.admin_auth_google import google_oauth_enabled
from sales_support_agent.services.admin_dashboard import (
    build_dashboard_data,
    build_executive_data,
    dashboard_data_to_dict,
    executive_data_to_dict,
    render_dashboard_page,
    render_executive_page,
    render_login_page,
    render_sales_deck_page,
)
from sales_support_agent.services.discovery import ClickUpDiscoveryService
from sales_support_agent.services.deck_generator import DeckGenerationService
from sales_support_agent.services.deck.preview_image import render_sales_deck_preview_png
from sales_support_agent.services.public_report_ui import (
    PUBLIC_REPORT_DESIGN_VERSION,
    public_report_foundation_css,
    render_public_recovery_page,
)
from sales_support_agent.services.fulfillment_dashboard import (
    fulfillment_report_entries,
    latest_fulfillment_report_entry,
    load_fulfillment_report_artifact,
    load_fulfillment_report_by_slug,
    load_latest_fulfillment_report,
    render_fulfillment_dashboard_page,
    render_fulfillment_not_found_page,
    render_fulfillment_report_detail_page,
    render_fulfillment_reports_page,
)
from sales_support_agent.services.fulfillment_deck.wms_client import wms_runtime_diagnostics
from sales_support_agent.services.gmail_drafts import create_bulk_draft_payloads
from sales_support_agent.services.instantly_webhooks import InstantlyWebhookService
from sales_support_agent.services.sync import ClickUpSyncService
from sales_support_agent.services.website_ops_outcomes import (
    persisted_run_disposition,
)
from sales_support_agent.services.website_ops import (
    execute_approved_website_ops_actions,
    get_feedback_record,
    get_website_ops_run_state,
    latest_report_entry,
    render_content_page as render_website_ops_content_page,
    render_dashboard_page as render_website_ops_dashboard_page,
    render_feedback_detail_page,
    render_candidates_page,
    render_content_strategy_page,
    render_indexing_page,
    render_query_map_page,
    render_queue_page as render_website_ops_queue_page,
    render_report_page,
    render_reports_page,
    render_site_health_page as render_website_ops_site_health_page,
    review_feedback_record,
    run_website_ops,
    save_feedback_record,
    website_ops_run_is_due,
    write_website_ops_run_state,
)
from sales_support_agent.services.website_ops_screaming_frog import (
    MAX_UPLOAD_BYTES as MAX_SCREAMING_FROG_UPLOAD_BYTES,
    ScreamingFrogImportError,
    import_screaming_frog_zip,
)
from sales_support_agent.config import is_active_pipeline_status, normalize_status_key
from sales_support_agent.services.auth_deps import (
    get_current_user,
    get_session_user_from_request,
    has_tool,
    is_authenticated,
    require_tool_inline,
)
from sales_support_agent.services.sales.sales_deck_context_resolver import (
    SalesDeckContextInput,
    SalesDeckResolution,
    resolve_sales_deck_context,
)


router = APIRouter()
logger = logging.getLogger(__name__)


def _parse_competitor_inputs(value: str) -> list[str]:
    items: list[str] = []
    seen: set[str] = set()
    for fragment in re.split(r"[\n,]+", str(value or "")):
        cleaned = fragment.strip()
        if not cleaned:
            continue
        lowered = cleaned.lower()
        if lowered in seen:
            continue
        seen.add(lowered)
        items.append(cleaned)
    return items


def _enforce_api_key(request: Request, internal_api_key: Optional[str]) -> None:
    configured = request.app.state.settings.internal_api_key
    if configured and internal_api_key != configured:
        raise HTTPException(status_code=401, detail="Invalid internal API key.")


def _enforce_api_key_from_header_or_query(request: Request, internal_api_key: Optional[str]) -> None:
    provided = internal_api_key or request.query_params.get("token") or ""
    _enforce_api_key(request, provided)


def _validate_runtime(request: Request) -> None:
    missing = get_missing_runtime_settings(request.app.state.settings)
    if missing:
        raise HTTPException(
            status_code=500,
            detail=f"Missing required environment variables for sales support agent: {', '.join(missing)}",
        )


def _lead_builder_status(settings: Optional[object] = None) -> dict[str, object]:
    try:
        lead_settings = load_lead_builder_settings()
        missing = get_missing_lead_builder_settings(lead_settings)
        if not missing:
            return {"ready": True, "missing": [], "mode": "local"}
        remote_url = getattr(settings, "lead_build_url", "") if settings is not None else ""
        if remote_url:
            return {"ready": True, "missing": missing, "mode": "remote", "lead_build_url": str(remote_url)}
        return {"ready": False, "missing": missing, "mode": "local"}
    except Exception as exc:
        remote_url = getattr(settings, "lead_build_url", "") if settings is not None else ""
        if remote_url:
            return {"ready": True, "missing": [str(exc)], "mode": "remote", "lead_build_url": str(remote_url)}
        return {"ready": False, "missing": [str(exc)], "mode": "local"}


def _require_admin_enabled(request: Request) -> None:
    if not admin_login_enabled(request.app.state.settings):
        raise HTTPException(
            status_code=503,
            detail="Admin dashboard is not configured. Set ADMIN_DASHBOARD_PASSWORD first.",
        )


def _is_admin_authenticated(request: Request) -> bool:
    return is_authenticated(request)


def _get_request_user(request: Request) -> Optional[dict]:
    # Enriched RBAC dict (permissions, is_superadmin) so the account chip can
    # show the Team/Settings links; falls back to the raw token identity.
    try:
        return get_current_user(request)
    except Exception:
        return get_session_user_from_request(request)


def _require_admin_tool(request: Request, tool_key: str, *, json_response: bool = False) -> tuple[Optional[dict], Optional[Response]]:
    try:
        user, response = require_tool_inline(request, tool_key)
    except Exception:  # noqa: BLE001
        logger.exception("[AdminAuth] tool guard failed for %s", tool_key)
        fallback = JSONResponse(status_code=401, content={"detail": "Admin login required."}) if json_response else RedirectResponse(url="/admin/login", status_code=302)
        return None, fallback
    if response is None:
        return user, None
    if json_response:
        status = getattr(response, "status_code", 403)
        if status in {301, 302, 303, 307, 308}:
            return None, JSONResponse(status_code=401, content={"detail": "Admin login required."})
        return None, JSONResponse(status_code=status, content={"detail": "Access denied."})
    return None, response


def _admin_cookie_options(request: Request) -> dict[str, object]:
    settings = request.app.state.settings
    return {
        "key": settings.admin_cookie_name,
        "httponly": True,
        "secure": request.url.scheme == "https",
        "samesite": "lax",
        "max_age": settings.admin_session_ttl_hours * 3600,
        "path": "/",
    }


def _normalize_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _latest_clickup_sync_at(request: Request) -> Optional[datetime]:
    with session_scope(request.app.state.session_factory) as session:
        latest_sync = session.execute(select(func.max(LeadMirror.last_sync_at))).scalar_one_or_none()
    return _normalize_utc(latest_sync)


def _dashboard_sync_is_stale(request: Request, latest_sync_at: Optional[datetime]) -> bool:
    if latest_sync_at is None:
        return True
    max_age = max(1, request.app.state.settings.dashboard_auto_sync_max_age_minutes)
    return datetime.now(timezone.utc) - latest_sync_at >= timedelta(minutes=max_age)


def _dashboard_sync_details(request: Request) -> dict[str, object]:
    latest_sync_at = _latest_clickup_sync_at(request)
    with request.app.state.dashboard_sync_lock:
        future = request.app.state.dashboard_sync_future
        running = bool(future and not future.done())
        last_started_at = request.app.state.dashboard_sync_last_started_at
        last_completed_at = request.app.state.dashboard_sync_last_completed_at
        last_error = request.app.state.dashboard_sync_last_error
    stale = _dashboard_sync_is_stale(request, latest_sync_at)
    message = (
        f"Sync running in the background. Last full board refresh was {_normalize_utc(last_started_at).isoformat() if last_started_at else 'recently queued'}."
        if running
        else (
            f"Board cache is stale. Auto-refresh kicks in after {request.app.state.settings.dashboard_auto_sync_max_age_minutes} minutes."
            if stale
            else "Board cache is fresh."
        )
    )
    if last_error and not running:
        message = f"Last sync failed: {last_error}"
    return {
        "running": running,
        "stale": stale,
        "latest_sync_at": latest_sync_at.isoformat() if latest_sync_at else "",
        "last_started_at": _normalize_utc(last_started_at).isoformat() if last_started_at else "",
        "last_completed_at": _normalize_utc(last_completed_at).isoformat() if last_completed_at else "",
        "last_error": last_error,
        "auto_sync_enabled": request.app.state.settings.dashboard_auto_sync_enabled,
        "max_age_minutes": max(1, request.app.state.settings.dashboard_auto_sync_max_age_minutes),
        "message": message,
    }


def _dashboard_sync_error_message(request: Request) -> str:
    with request.app.state.dashboard_sync_lock:
        return str(request.app.state.dashboard_sync_last_error or "").strip()


def _clickup_probe_error(settings) -> str:
    if not settings.clickup_api_token or not settings.clickup_list_id:
        return ""
    try:
        ClickUpClient(settings).get_list(settings.clickup_list_id)
    except ClickUpAPIError as exc:
        return str(exc)
    return ""


def _dashboard_needs_inline_sync(details: dict[str, object]) -> bool:
    return not str(details.get("latest_sync_at") or "").strip() and int(details.get("total_active_leads", 0) or 0) == 0


def _executive_needs_inline_sync(details: dict[str, object]) -> bool:
    kpis = dict(details.get("kpis", {}) or {})
    return not str(details.get("latest_sync_at") or "").strip() and int(kpis.get("active_leads", 0) or 0) == 0


def _inline_sync_dashboard_data(request: Request, settings) -> dict[str, object]:
    with session_scope(request.app.state.session_factory) as session:
        ClickUpSyncService(settings, ClickUpClient(settings), session).sync_list(include_closed=True)
        dashboard = build_dashboard_data(
            settings=settings,
            session=session,
            lead_builder_status=_lead_builder_status(settings),
            clickup_client=ClickUpClient(settings),
            include_deck_history=False,
        )
    return dashboard_data_to_dict(dashboard)


def _inline_sync_executive_data(request: Request, settings) -> dict[str, object]:
    with session_scope(request.app.state.session_factory) as session:
        ClickUpSyncService(settings, ClickUpClient(settings), session).sync_list(include_closed=True)
        executive = build_executive_data(
            settings=settings,
            session=session,
            clickup_client=ClickUpClient(settings),
        )
    return executive_data_to_dict(executive)


def _remote_lead_builder_url(request: Request) -> str:
    return str(getattr(request.app.state.settings, "lead_build_url", "") or "").rstrip("/")


def _queue_remote_lead_build(request: Request, payload: dict[str, object]) -> dict[str, object]:
    lead_build_url = _remote_lead_builder_url(request)
    if not lead_build_url:
        raise HTTPException(status_code=503, detail="LEAD_BUILD_URL is not configured on this service.")
    response = requests.post(
        f"{lead_build_url}/run-lead-build?async=true",
        headers={"Content-Type": "application/json", "X-Scheduler-Source": "admin_dashboard"},
        json=payload,
        timeout=60,
    )
    payload_json = response.json()
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=payload_json.get("detail") or payload_json.get("message") or "Remote lead build failed.")
    details = dict(payload_json.get("details") or {})
    run_id = str(details.get("run_id") or "")
    return {
        "run_id": run_id,
        "poll_url": f"/admin/api/lead-runs/{run_id}",
        "download_url": f"/admin/api/lead-runs/{run_id}/download",
        "remote": True,
    }


def _fetch_remote_lead_run_status(request: Request, run_id: str) -> Optional[dict[str, object]]:
    lead_build_url = _remote_lead_builder_url(request)
    if not lead_build_url:
        return None
    response = requests.get(f"{lead_build_url}/lead-runs/{run_id}", timeout=30)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    payload = response.json()
    return dict(payload.get("details") or {})


def _download_remote_lead_run(request: Request, run_id: str) -> Optional[Response]:
    lead_build_url = _remote_lead_builder_url(request)
    if not lead_build_url:
        return None
    response = requests.get(f"{lead_build_url}/lead-runs/{run_id}/download", timeout=60)
    if response.status_code == 404:
        return None
    if response.status_code == 409:
        return JSONResponse(status_code=409, content={"detail": "Lead run is not complete yet."})
    if response.status_code >= 400:
        try:
            payload = response.json()
        except Exception:
            payload = {"detail": "Remote lead run download failed."}
        return JSONResponse(status_code=response.status_code, content=payload)
    return Response(
        content=response.content,
        media_type=response.headers.get("content-type", "text/csv"),
        headers={"Content-Disposition": response.headers.get("content-disposition", 'attachment; filename="instantly_upload.csv"')},
    )


def _run_dashboard_sync(app: object, *, trigger: str) -> dict[str, object]:
    settings = app.state.settings
    with session_scope(app.state.session_factory) as session:
        clickup_summary = ClickUpSyncService(settings, ClickUpClient(settings), session).sync_list(include_closed=True)
        stale_summary = StaleLeadJob(settings, ClickUpClient(settings), SlackClient(settings), session).run(dry_run=True)
        mirrored_leads = list(
            session.execute(
                select(LeadMirror).where(LeadMirror.list_id == settings.clickup_list_id)
            ).scalars()
        )
    active_leads = sum(
        1
        for lead in mirrored_leads
        if is_active_pipeline_status(
            lead.status or "",
            active_statuses=settings.active_statuses,
            inactive_statuses=settings.inactive_statuses,
        )
    )
    synced_tasks = int(clickup_summary.get("synced_tasks", 0) or 0)
    if synced_tasks == 0:
        message = "Dashboard sync finished, but ClickUp returned 0 tasks. Check CLICKUP_LIST_ID and ClickUp token access."
    elif active_leads == 0:
        message = "Dashboard sync finished, but 0 tasks are still classified as in-flight opportunities. Check your ClickUp status names."
    else:
        message = f"Dashboard sync finished. Synced {synced_tasks} tasks and found {active_leads} active leads."
    return {
        "clickup_sync": clickup_summary,
        "stale_lead_scan": stale_summary,
        "gmail_sync": {"status": "skipped", "reason": "enable once Gmail OAuth is fixed"},
        "trigger": trigger,
        "mirrored_leads": len(mirrored_leads),
        "active_leads": active_leads,
        "message": message,
    }


def _dashboard_sync_worker(app: object, *, trigger: str) -> None:
    try:
        _run_dashboard_sync(app, trigger=trigger)
        with app.state.dashboard_sync_lock:
            app.state.dashboard_sync_last_completed_at = datetime.now(timezone.utc)
            app.state.dashboard_sync_last_error = ""
        logger.info("dashboard sync completed trigger=%s", trigger)
    except Exception as exc:
        logger.exception("dashboard sync failed trigger=%s", trigger)
        with app.state.dashboard_sync_lock:
            app.state.dashboard_sync_last_completed_at = datetime.now(timezone.utc)
            app.state.dashboard_sync_last_error = str(exc)
    finally:
        with app.state.dashboard_sync_lock:
            app.state.dashboard_sync_future = None


def _start_dashboard_sync(request: Request, *, trigger: str, force: bool) -> dict[str, object]:
    latest_sync_at = _latest_clickup_sync_at(request)
    stale = _dashboard_sync_is_stale(request, latest_sync_at)
    status: str
    message: str
    with request.app.state.dashboard_sync_lock:
        future = request.app.state.dashboard_sync_future
        if future and not future.done():
            status = "running"
            message = "Dashboard sync is already running in the background."
        elif not force and not stale:
            status = "skipped"
            message = "Board cache is still fresh. No sync was needed."
        else:
            request.app.state.dashboard_sync_last_started_at = datetime.now(timezone.utc)
            request.app.state.dashboard_sync_last_error = ""
            request.app.state.dashboard_sync_future = request.app.state.dashboard_sync_executor.submit(
                _dashboard_sync_worker,
                request.app,
                trigger=trigger,
            )
            status = "running"
            message = "Dashboard sync started in the background."
    details = _dashboard_sync_details(request)
    details["status"] = status
    details["message"] = message
    return details


def _enforce_instantly_webhook_auth(request: Request) -> None:
    settings = request.app.state.settings
    if settings.instantly_webhook_secret:
        header_name = settings.instantly_webhook_secret_header
        provided = request.headers.get(header_name) or request.query_params.get("token") or ""
        if provided != settings.instantly_webhook_secret:
            raise HTTPException(status_code=401, detail="Invalid Instantly webhook secret.")
        return

    configured = settings.internal_api_key
    if configured:
        provided = request.headers.get("X-Internal-Api-Key") or request.query_params.get("token") or ""
        if provided != configured:
            raise HTTPException(status_code=401, detail="Invalid internal API key.")


@router.get("/", response_model=ApiMessage)
def root() -> ApiMessage:
    return ApiMessage(status="ok", message="Sales support agent is running.")


@router.get("/health/live")
def health_live(request: Request) -> JSONResponse:
    """Process-only liveness probe with no database or external calls."""

    return JSONResponse(
        {
            "status": "live",
            "render_git_commit": getattr(
                request.app.state,
                "render_git_commit",
                "unknown",
            ),
            "deployment_git_commit": getattr(request.app.state, "render_git_commit", "unknown"),
            "deployment_provider": getattr(request.app.state, "deployment_provider", "unknown"),
        }
    )


@router.get("/health/ready")
def health_ready(request: Request) -> JSONResponse:
    """Truthful Render readiness probe with exactly one bounded SQL query."""

    commit = getattr(request.app.state, "render_git_commit", "unknown")
    if not bool(getattr(request.app.state, "ready", False)):
        return JSONResponse(
            {
                "status": "not_ready",
                "render_git_commit": commit,
                "deployment_git_commit": commit,
                "deployment_provider": getattr(request.app.state, "deployment_provider", "unknown"),
                "reason": "application_initializing",
            },
            status_code=503,
        )
    try:
        with request.app.state.session_factory() as session:
            session.execute(text("SELECT 1"))
    except Exception:  # noqa: BLE001 — readiness must fail closed
        logging.getLogger("agent.lifecycle").exception(
            "readiness status=failed commit=%s",
            commit,
        )
        return JSONResponse(
            {
                "status": "not_ready",
                "render_git_commit": commit,
                "deployment_git_commit": commit,
                "deployment_provider": getattr(request.app.state, "deployment_provider", "unknown"),
                "reason": "database_unavailable",
            },
            status_code=503,
        )
    return JSONResponse(
        {
            "status": "ready",
            "render_git_commit": commit,
            "deployment_git_commit": commit,
            "deployment_provider": getattr(request.app.state, "deployment_provider", "unknown"),
        }
    )


@router.get("/health/storage")
def health_storage(request: Request) -> JSONResponse:
    """Non-sensitive migration proof for the Website Ops disk cutover."""

    from sales_support_agent.services.website_ops_storage import (
        database_mirror_enabled,
        website_ops_storage_status,
    )

    if not database_mirror_enabled():
        return JSONResponse(
            {"status": "disabled", "files": 0, "bytes": 0}
        )
    try:
        payload = website_ops_storage_status(
            request.app.state.session_factory.kw["bind"]
        )
    except Exception:  # noqa: BLE001
        return JSONResponse(
            {"status": "unavailable", "files": 0, "bytes": 0},
            status_code=503,
        )
    return JSONResponse({"status": "ready", **payload})


@router.get("/health", response_model=ApiMessage)
def health(request: Request) -> ApiMessage:
    """Backward-compatible detailed diagnostics; not a readiness gate."""
    settings = request.app.state.settings
    brand_package_path = Path(str(getattr(settings, "shared_brand_package_path", "") or "")).expanduser()
    ticket1_details: dict[str, object] = {}
    db_details: dict[str, object] = {}
    content_details: dict[str, object] = {}
    try:
        with session_scope(request.app.state.session_factory) as session:
            bind = session.get_bind()
            db_details = {
                "database_backend": bind.dialect.name,
                "sales_agent_db_url_configured": bool(str(getattr(settings, "sales_agent_db_url", "") or "").strip()),
            }
            inspector = inspect(bind)
            existing_tables = set(inspector.get_table_names())
            existing_columns = {
                column["name"]
                for column in inspector.get_columns("lead_mirrors")
            }
            latest_sync_at = session.execute(select(func.max(LeadMirror.last_sync_at))).scalar_one_or_none()
            ticket1_details = {
                "finance_savings_review_schema_ready": {
                    "finance_savings_reviews",
                    "finance_savings_review_events",
                }.issubset(existing_tables),
                "lead_mirror_ticket1_columns_present": {
                    "status_key": "status_key" in existing_columns,
                    "is_closed": "is_closed" in existing_columns,
                    "is_active": "is_active" in existing_columns,
                    "task_updated_at": "task_updated_at" in existing_columns,
                },
                "lead_mirror_record_count": int(
                    session.execute(select(func.count()).select_from(LeadMirror)).scalar_one() or 0
                ),
                "lead_mirror_current_list_count": int(
                    session.execute(
                        select(func.count()).select_from(LeadMirror).where(LeadMirror.list_id == settings.clickup_list_id)
                    ).scalar_one()
                    or 0
                ),
                "lead_mirror_other_list_count": int(
                    session.execute(
                        select(func.count()).select_from(LeadMirror).where(LeadMirror.list_id != settings.clickup_list_id)
                    ).scalar_one()
                    or 0
                ),
                "lead_mirror_ticket1_populated_counts": {
                    "status_key_nonempty": int(
                        session.execute(
                            select(func.count()).select_from(LeadMirror).where(LeadMirror.status_key != "")
                        ).scalar_one()
                        or 0
                    ),
                    "is_active_true": int(
                        session.execute(
                            select(func.count()).select_from(LeadMirror).where(LeadMirror.is_active.is_(True))
                        ).scalar_one()
                        or 0
                    ),
                    "is_closed_true": int(
                        session.execute(
                            select(func.count()).select_from(LeadMirror).where(LeadMirror.is_closed.is_(True))
                        ).scalar_one()
                        or 0
                    ),
                    "task_updated_at_nonnull": int(
                        session.execute(
                            select(func.count()).select_from(LeadMirror).where(LeadMirror.task_updated_at.is_not(None))
                        ).scalar_one()
                        or 0
                    ),
                    "raw_task_payload_present": int(
                        session.execute(
                            select(func.count()).select_from(LeadMirror).where(LeadMirror.raw_task_payload.is_not(None))
                        ).scalar_one()
                        or 0
                    ),
                },
                "lead_mirror_latest_sync_at": latest_sync_at.isoformat() if latest_sync_at else "",
            }
            try:
                from sales_support_agent.services.content_engine import (
                    control_room_data,
                )

                content = control_room_data(session, settings)
                content_details = {
                    "content_runtime": {
                        "source_assets": content["source_asset_count"],
                        "artifacts": content["artifact_count"],
                        "verified_publications": content["publication_count"],
                        "missing_source_channel_artifacts": content[
                            "coverage_missing_count"
                        ],
                        "estimated_backlog_days": content["daily_backlog_days"],
                        "personal_posts_this_week": content["personal_cadence"][
                            "delivered"
                        ],
                        "dependency_states": {
                            item["key"]: item["status"]
                            for item in content["dependencies"]
                        },
                        "latest_run": (
                            {
                                "job": content["runs"][0].job_key,
                                "status": content["runs"][0].status,
                                "created_at": content["runs"][
                                    0
                                ].created_at.isoformat(),
                                "safe_message": content["runs"][
                                    0
                                ].safe_error_message,
                            }
                            if content["runs"]
                            else None
                        ),
                    }
                }
            except Exception as content_exc:
                content_details = {
                    "content_runtime": {
                        "status": "unavailable",
                        "safe_error_type": type(content_exc).__name__,
                    }
                }
    except Exception as exc:
        ticket1_details = {"lead_mirror_ticket1_validation_error": str(exc)}

    def _plaid_key_shape(value: object) -> dict:
        """Report a key's shape for debugging without ever exposing its value."""
        text_value = str(value or "")
        return {
            "len": len(text_value),
            "hex_only": bool(text_value) and all(c in "0123456789abcdefABCDEF" for c in text_value),
        }

    plaid_client_shape = _plaid_key_shape(getattr(settings, "plaid_client_id", ""))
    plaid_secret_shape = _plaid_key_shape(getattr(settings, "plaid_secret", ""))
    plaid_details = {
        "plaid_environment": str(getattr(settings, "plaid_environment", "") or ""),
        "plaid_configured": bool(
            getattr(settings, "plaid_client_id", "")
            and getattr(settings, "plaid_secret", "")
            and getattr(settings, "plaid_token_secret", "")
        ),
        "plaid_client_id_len": plaid_client_shape["len"],
        "plaid_client_id_hex_only": plaid_client_shape["hex_only"],
        "plaid_secret_len": plaid_secret_shape["len"],
        "plaid_secret_hex_only": plaid_secret_shape["hex_only"],
        "plaid_token_secret_present": bool(getattr(settings, "plaid_token_secret", "")),
    }

    # Coverage: which banks/accounts the app can see, and where its transaction
    # history actually comes from. Counts only, never balances or identifiers.
    try:
        from sqlalchemy import text as _sa_text

        from sales_support_agent.models.database import get_engine as _get_engine

        with _get_engine().connect() as _conn:
            plaid_details["connected_banks"] = int(_conn.execute(_sa_text(
                "SELECT COUNT(*) FROM plaid_items WHERE disconnected_at IS NULL"
            )).scalar() or 0)
            plaid_details["active_accounts"] = int(_conn.execute(_sa_text(
                "SELECT COUNT(*) FROM plaid_accounts WHERE active=TRUE"
            )).scalar() or 0)
            plaid_details["spendable_accounts"] = int(_conn.execute(_sa_text(
                "SELECT COUNT(*) FROM plaid_accounts WHERE active=TRUE AND cash_role='spendable'"
            )).scalar() or 0)
            plaid_details["transaction_sources"] = {
                str(row._mapping["source"]): int(row._mapping["n"])
                for row in _conn.execute(_sa_text("""
                    SELECT COALESCE(source,'') AS source, COUNT(*) AS n
                    FROM cash_events WHERE record_kind='transaction'
                    GROUP BY COALESCE(source,'') ORDER BY n DESC
                """)).fetchall()
            }
            plaid_details["unsettled_overdue_outflows"] = int(_conn.execute(_sa_text("""
                SELECT COUNT(*) FROM cash_events
                WHERE record_kind <> 'transaction' AND event_type='outflow'
                  AND LOWER(COALESCE(status,'')) IN ('planned','pending','overdue')
                  AND COALESCE(amount_cents,0) > 0 AND archived_at IS NULL
                  AND due_date IS NOT NULL AND due_date < CURRENT_DATE
                  AND id NOT IN (SELECT obligation_event_id FROM settlement_allocations)
            """)).scalar() or 0)
    except Exception as exc:
        plaid_details["coverage_error"] = str(exc)[:200]

    # Opt-in live probe (?plaid_probe=1): ask Plaid directly whether the
    # configured keys are accepted, in BOTH environments, and report only the
    # resulting status code — never the keys. This distinguishes wrong-
    # environment keys (accepted in one, rejected in the other) from a
    # production account that is not yet activated (rejected in both).
    # The probe sends the real client id and secret, so only a signed-in
    # finance operator can trigger it from this public health route.
    if request.query_params.get("plaid_probe") == "1":
        _probe_user, _probe_denied = require_tool_inline(request, "finance")
        if _probe_denied is not None or _probe_user is None:
            logger.info("Skipping live Plaid probe on /health; finance access is required.")
        else:
            redirect_uri = str(getattr(settings, "plaid_redirect_uri", "") or "")

            def _probe(base_url: str, *, with_redirect: bool = False) -> str:
                try:
                    payload = {
                        "client_id": str(getattr(settings, "plaid_client_id", "") or ""),
                        "secret": str(getattr(settings, "plaid_secret", "") or ""),
                        "user": {"client_user_id": "health-probe"},
                        "client_name": "Anata Finance",
                        "country_codes": ["US"],
                        "language": "en",
                        "products": ["transactions"],
                    }
                    if with_redirect and redirect_uri:
                        payload["redirect_uri"] = redirect_uri
                    response = requests.post(f"{base_url}/link/token/create", json=payload, timeout=20)
                    data = response.json()
                    if data.get("link_token"):
                        return "accepted"
                    return str(data.get("error_code") or f"http_{response.status_code}")
                except Exception:
                    return "network_error"

            plaid_details["plaid_redirect_uri"] = redirect_uri
            plaid_details["plaid_probe"] = {
                "sandbox": _probe("https://sandbox.plaid.com"),
                "production": _probe("https://production.plaid.com"),
                "production_with_redirect_uri": _probe("https://production.plaid.com", with_redirect=True),
            }
    return ApiMessage(
        status="ok",
        message="healthy",
        details={
            # Enables exact post-deploy verification without exposing secrets.
            "render_git_commit": os.getenv("RENDER_GIT_COMMIT", "").strip() or "unknown",
            "render_git_branch": os.getenv("RENDER_GIT_BRANCH", "").strip() or "unknown",
            "clickup_configured": bool(settings.clickup_api_token and settings.clickup_list_id),
            "finance_savings_clickup_review_configured": bool(
                (os.getenv("CLICKUP_FINANCE_REVIEW_LIST_ID", "") or "").strip()
            ),
            "finance_smart_cfo_configured": bool(os.getenv("ANTHROPIC_API_KEY", "").strip()),
            "finance_smart_cfo_model": os.getenv("FINANCE_SMART_CFO_MODEL", "claude-haiku-4-5-20251001") if os.getenv("ANTHROPIC_API_KEY", "").strip() else "",
            "slack_configured": bool(settings.slack_bot_token and settings.slack_channel_id),
            "discovery_snapshot_path": str(settings.discovery_snapshot_path),
            "deck_generator_configured": brand_package_path.exists(),
            "deck_brand_package_path": str(brand_package_path),
            **wms_runtime_diagnostics(),
            **plaid_details,
            **db_details,
            **ticket1_details,
            **content_details,
        },
    )


@router.get("/admin/sales/diag")
def sales_diag(request: Request) -> JSONResponse:
    """Deep diagnostic for the Sales Deal Board. No sales.deals tool required —
    only an active admin session. Returns a JSON report of every component."""
    from sqlalchemy import inspect as sa_inspect, text as sa_text

    report: dict = {}

    # 1. Auth state
    try:
        from sales_support_agent.services.auth_deps import get_session_user_from_request, get_current_user
        identity = get_session_user_from_request(request)
        user = get_current_user(request) if identity else None
        report["auth"] = {
            "identity": bool(identity),
            "email": (identity or {}).get("email", ""),
            "is_superadmin": (user or {}).get("is_superadmin", False),
        }
    except Exception:
        logger.exception("[sales-diag] auth check failed")
        report["auth"] = {"error": "auth_check_failed"}

    # 2. app.state attributes. Never copy a connection string: the first
    # characters of a database URL include the password.
    try:
        state = request.app.state
        report["state"] = {
            "has_settings": hasattr(state, "settings"),
            "has_agent_settings": hasattr(state, "agent_settings"),
            "has_session_factory": hasattr(state, "session_factory"),
        }
        if hasattr(state, "settings"):
            s = state.settings
            report["state"]["stale_deal_days"] = getattr(s, "stale_deal_days", "MISSING")
            report["state"]["hubspot_token_set"] = bool(getattr(s, "hubspot_api_token", ""))
            report["state"]["hubspot_portal_id"] = getattr(s, "hubspot_portal_id", "MISSING")
            report["state"]["db_url_configured"] = bool(str(getattr(s, "sales_agent_db_url", "") or "").strip())
    except Exception:
        logger.exception("[sales-diag] state check failed")
        report["state"] = {"error": "state_check_failed"}

    # 3. DB connection + table existence. Dialect only — engine.url renders
    # the username and password.
    try:
        from sales_support_agent.models.database import session_scope
        sf = request.app.state.session_factory
        engine = sf.kw.get("bind")
        report["db"] = {
            "dialect": engine.dialect.name if engine else "no engine",
        }
        insp = sa_inspect(engine)
        tables = set(insp.get_table_names())
        for t in ("hubspot_deals", "lead_mirrors", "hubspot_contacts", "hubspot_line_items", "hubspot_deal_contacts"):
            report["db"][f"table_{t}"] = t in tables
        if "hubspot_deals" in tables:
            cols = {c["name"] for c in insp.get_columns("hubspot_deals")}
            for col in ("last_inbound_at", "last_meaningful_touch_at", "deal_stage_label", "is_won"):
                report["db"][f"col_hubspot_deals.{col}"] = col in cols
    except Exception:
        logger.exception("[sales-diag] database check failed")
        report["db"] = {"error": "database_check_failed"}

    # 4. build_deal_board dry run
    try:
        from sales_support_agent.models.database import session_scope
        from sales_support_agent.services.sales.deal_board import build_deal_board
        from datetime import datetime, timezone
        with session_scope(request.app.state.session_factory) as session:
            board = build_deal_board(session, stale_days=14)
        report["deal_board"] = {"ok": True, "total_open": board.total_open, "rows": len(board.rows)}
    except Exception:
        logger.exception("[sales-diag] deal board check failed")
        report["deal_board"] = {"ok": False, "error": "deal_board_failed"}

    return JSONResponse(report)


@router.get("/admin/login", response_class=HTMLResponse)
def admin_login_page(request: Request) -> HTMLResponse:
    _require_admin_enabled(request)
    if _is_admin_authenticated(request):
        return HTMLResponse("", status_code=302, headers={"Location": "/admin"})
    settings = request.app.state.settings
    show_google_button = google_oauth_enabled(settings)
    from sales_support_agent.services.access.notify import email_delivery_configured
    show_email_form = email_delivery_configured(settings)
    show_password_form = password_login_enabled(settings)
    unavailable_message = ""
    if not show_google_button and not show_email_form and not show_password_form:
        unavailable_message = (
            "Login is not configured on this deployment. Add email delivery, Google OAuth, or a break-glass password in Render."
        )
    elif not show_google_button and not show_email_form and show_password_form:
        unavailable_message = (
            "Email and Google sign-in are currently unavailable. Use the shared fallback "
            "password only if you already have break-glass access."
        )
    return HTMLResponse(
        render_login_page(
            error_message=unavailable_message,
            show_google_button=show_google_button,
            show_email_form=show_email_form,
            show_password_form=show_password_form,
        )
    )


@router.get("/admin/break-glass", response_class=HTMLResponse)
def admin_break_glass_page(request: Request) -> HTMLResponse:
    _require_admin_enabled(request)
    if _is_admin_authenticated(request):
        return HTMLResponse("", status_code=302, headers={"Location": "/admin"})
    settings = request.app.state.settings
    if not password_login_enabled(settings):
        return HTMLResponse(
            render_login_page(
                error_message="Fallback login is unavailable on this deployment.",
                show_google_button=False,
                show_password_form=False,
            ),
            status_code=503,
        )
    return HTMLResponse(
        render_login_page(
            error_message="Use the shared fallback password only. This page bypasses Google sign-in and browser-saved email autofill.",
            show_google_button=False,
            show_password_form=True,
            password_form_action="/admin/break-glass",
        )
    )


@router.post("/admin/login", response_class=HTMLResponse)
async def admin_login_submit(request: Request) -> Response:
    _require_admin_enabled(request)
    settings = request.app.state.settings
    if not password_login_enabled(settings):
        return HTMLResponse(
            render_login_page(
                error_message="Fallback login is unavailable on this deployment.",
                show_google_button=google_oauth_enabled(settings),
                show_password_form=False,
            ),
            status_code=503,
        )
    body = (await request.body()).decode("utf-8")
    password = parse_qs(body).get("password", [""])[0]
    if not verify_admin_password(settings, password):
        return HTMLResponse(
            render_login_page(
                error_message="Incorrect shared fallback password.",
                show_google_button=google_oauth_enabled(settings),
                show_password_form=True,
            ),
            status_code=401,
        )

    response = RedirectResponse(url="/admin", status_code=302)
    response.set_cookie(
        value=create_admin_session_token(settings),
        **_admin_cookie_options(request),
    )
    return response


@router.post("/admin/break-glass", response_class=HTMLResponse)
async def admin_break_glass_submit(request: Request) -> Response:
    return await admin_login_submit(request)


@router.get("/admin/logout")
def admin_logout(request: Request) -> RedirectResponse:
    response = RedirectResponse(url="/admin/login", status_code=302)
    response.delete_cookie(request.app.state.settings.admin_cookie_name, path="/")
    return response


@router.get("/admin", response_class=HTMLResponse)
@router.get("/admin/sales/fix-queue", response_class=HTMLResponse)
def admin_dashboard(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)

    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        dashboard = build_dashboard_data(
            settings=settings,
            session=session,
            lead_builder_status=_lead_builder_status(settings),
            clickup_client=ClickUpClient(settings),
            include_deck_history=False,
        )
    if settings.dashboard_auto_sync_enabled:
        _start_dashboard_sync(request, trigger="admin_page_load", force=False)
    return HTMLResponse(render_dashboard_page(dashboard, user=_get_request_user(request)))


@router.get("/admin/sales/decks")
def admin_sales_decks_canonical_redirect(request: Request) -> RedirectResponse:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return RedirectResponse(url="/admin/sales/decks/", status_code=303)


@router.get("/admin/sales-decks", response_class=HTMLResponse)
@router.get("/admin/sales/decks/", response_class=HTMLResponse)
def admin_sales_decks(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    _, auth_response = _require_admin_tool(request, "sales.decks")
    if auth_response is not None:
        return auth_response

    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        dashboard = build_dashboard_data(
            settings=settings,
            session=session,
            lead_builder_status=_lead_builder_status(settings),
            clickup_client=ClickUpClient(settings),
            include_lead_queue=False,
        )
        hubspot_deal_id = str(request.query_params.get("hubspot_deal_id") or "").strip()
        sales_deck_context = None
        if hubspot_deal_id:
            resolution = resolve_sales_deck_context(
                session,
                SalesDeckContextInput(hubspot_deal_id=hubspot_deal_id),
            )
            sales_deck_context = resolution.to_dict()
    return HTMLResponse(render_sales_deck_page(dashboard, user=_get_request_user(request), sales_deck_context=sales_deck_context))


@router.get("/admin/executive", response_class=HTMLResponse)
def admin_executive_dashboard(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)

    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        executive = build_executive_data(
            settings=settings,
            session=session,
            clickup_client=ClickUpClient(settings),
    )
    return HTMLResponse(render_executive_page(executive, user=_get_request_user(request)))


@router.get("/admin/fulfillment", response_class=HTMLResponse)
def admin_fulfillment_root(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    # Access-safe: send the user to the FIRST fulfillment page they can open so a
    # CS-only user (fulfillment.dashboard) isn't bounced into a 403 on /sales.
    # Belt-and-suspenders for direct hits/bookmarks; the nav already points here.
    if has_tool(request, "fulfillment.rate_sheets"):
        return RedirectResponse(url="/admin/fulfillment/sales", status_code=302)
    if has_tool(request, "fulfillment.dashboard"):
        return RedirectResponse(url="/admin/fulfillment/cs/", status_code=302)
    # No reachable fulfillment page — fall through to the existing /sales target,
    # whose own guard renders the friendly 403 (preserves prior behavior).
    return RedirectResponse(url="/admin/fulfillment/sales", status_code=302)


@router.get("/admin/fulfillment-cs{rest:path}")
def admin_fulfillment_cs_legacy_redirect(rest: str) -> Response:
    # The CS pages moved under the renamed Fulfillment section; keep old links working.
    return RedirectResponse(url=f"/admin/fulfillment/cs{rest}", status_code=301)


@router.get("/admin/fulfillment/cs", response_class=HTMLResponse)
def admin_fulfillment_cs_root(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return RedirectResponse(url="/admin/fulfillment/cs/", status_code=302)


@router.get("/admin/fulfillment/cs/", response_class=HTMLResponse)
def admin_fulfillment_cs_dashboard(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    reports_dir = request.app.state.settings.fulfillment_cs_reports_dir
    latest_report = load_latest_fulfillment_report(reports_dir)
    entries = fulfillment_report_entries(reports_dir)
    return HTMLResponse(render_fulfillment_dashboard_page(latest_report, entries, user=_get_request_user(request)))


@router.get("/admin/fulfillment/cs/reports", response_class=HTMLResponse)
def admin_fulfillment_cs_reports_root(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return RedirectResponse(url="/admin/fulfillment/cs/reports/", status_code=302)


@router.get("/admin/fulfillment/cs/reports/", response_class=HTMLResponse)
def admin_fulfillment_cs_reports(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    reports_dir = request.app.state.settings.fulfillment_cs_reports_dir
    return HTMLResponse(render_fulfillment_reports_page(fulfillment_report_entries(reports_dir), user=_get_request_user(request)))


@router.get("/admin/fulfillment/cs/reports/latest", response_class=HTMLResponse)
def admin_fulfillment_cs_latest_report(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    latest_entry = latest_fulfillment_report_entry(request.app.state.settings.fulfillment_cs_reports_dir)
    if latest_entry is None:
        return RedirectResponse(url="/admin/fulfillment/cs/reports/", status_code=302)
    return RedirectResponse(url=f"/admin/fulfillment/cs/reports/{latest_entry.slug}", status_code=302)


@router.get("/admin/fulfillment/cs/reports/{report_slug}.json")
def admin_fulfillment_cs_report_json(request: Request, report_slug: str) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)

    artifact = load_fulfillment_report_artifact(request.app.state.settings.fulfillment_cs_reports_dir, report_slug, "json")
    if artifact is None:
        return JSONResponse(status_code=404, content={"detail": "The requested fulfillment report JSON was not found."})
    body, content_type = artifact
    return Response(content=body, media_type=content_type)


@router.get("/admin/fulfillment/cs/reports/{report_slug}.md", response_class=PlainTextResponse)
def admin_fulfillment_cs_report_markdown(request: Request, report_slug: str) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)

    artifact = load_fulfillment_report_artifact(request.app.state.settings.fulfillment_cs_reports_dir, report_slug, "md")
    if artifact is None:
        return PlainTextResponse("The requested fulfillment report markdown was not found.", status_code=404)
    body, content_type = artifact
    return Response(content=body, media_type=content_type)


@router.get("/admin/fulfillment/cs/reports/{report_slug}.html", response_class=HTMLResponse)
def admin_fulfillment_cs_report_html(request: Request, report_slug: str) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)

    artifact = load_fulfillment_report_artifact(request.app.state.settings.fulfillment_cs_reports_dir, report_slug, "html")
    if artifact is None:
        return HTMLResponse(render_fulfillment_not_found_page("The requested fulfillment report HTML was not found.", user=_get_request_user(request)), status_code=404)
    body, content_type = artifact
    return Response(content=body, media_type=content_type)


@router.get("/admin/fulfillment/cs/reports/{report_slug}", response_class=HTMLResponse)
def admin_fulfillment_cs_report_detail(request: Request, report_slug: str) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    report = load_fulfillment_report_by_slug(request.app.state.settings.fulfillment_cs_reports_dir, report_slug)
    if report is None:
        return HTMLResponse(render_fulfillment_not_found_page("The requested fulfillment report was not found.", user=_get_request_user(request)), status_code=404)
    return HTMLResponse(
        render_fulfillment_report_detail_page(
            report,
            report_slug=report_slug,
            user=_get_request_user(request),
        )
    )


@router.get("/admin/website-ops", response_class=HTMLResponse)
def admin_website_ops(request: Request, run_status: str = "") -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    flash_message = ""
    authoritative_state = get_website_ops_run_state(request.app.state.settings, "daily")
    authoritative_status = str(authoritative_state.get("status", "") or "").replace("_", "-")
    if run_status:
        if authoritative_status == "succeeded":
            flash_message = str(authoritative_state.get("outcome_message", "") or "Today’s plan produced a verified outcome.")
        elif authoritative_status == "work-in-progress":
            flash_message = str(
                authoritative_state.get("outcome_message", "")
                or "Today’s plan is in progress. No production change is verified yet."
            )
        elif authoritative_status in {"failed", "failed-outcome"}:
            stage = str(authoritative_state.get("failure_stage") or authoritative_state.get("last_stage") or "the final outcome check")
            retry = str(authoritative_state.get("next_retry_at") or "the next scheduled workday run")
            flash_message = f"Today’s plan needs attention after {stage}. Production truth is unchanged unless a verified URL appears below. Next retry: {retry}."
        elif authoritative_status in {"queued", "running"}:
            flash_message = "Today’s plan is running. This page will refresh after the next outcome check."
    return HTMLResponse(render_website_ops_dashboard_page(request.app.state.settings, flash_message=flash_message))


@router.get("/admin/website-ops/queue", response_class=HTMLResponse)
def admin_website_ops_queue(request: Request, status: str = "") -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(render_website_ops_queue_page(request.app.state.settings, status_filter=status))


@router.get("/admin/website-ops/content", response_class=HTMLResponse)
def admin_website_ops_content(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(render_website_ops_content_page(request.app.state.settings, user=_get_request_user(request)))


@router.get("/admin/website-ops/site-health", response_class=HTMLResponse)
def admin_website_ops_site_health(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(render_website_ops_site_health_page(request.app.state.settings, user=_get_request_user(request)))


@router.get("/admin/website-ops/indexing", response_class=HTMLResponse)
def admin_website_ops_indexing(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(
        render_indexing_page(
            request.app.state.settings,
            user=_get_request_user(request),
            import_message=str(request.query_params.get("message", "")).strip(),
            import_error=str(request.query_params.get("error", "")).strip(),
        )
    )


@router.post("/admin/website-ops/indexing", response_class=HTMLResponse)
async def admin_website_ops_indexing_import(
    request: Request,
    report: UploadFile = File(...),
) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    payload = await report.read(MAX_SCREAMING_FROG_UPLOAD_BYTES + 1)
    try:
        inventory = import_screaming_frog_zip(
            filename=str(report.filename or "screaming-frog.zip"),
            payload=payload,
            root=Path(request.app.state.settings.website_ops_root),
        )
    except ScreamingFrogImportError as exc:
        return RedirectResponse(
            url=f"/admin/website-ops/indexing?error={quote_plus(str(exc))}",
            status_code=303,
        )
    summary = dict(inventory.get("summary") or {})
    message = (
        f"Imported {summary.get('production_urls', 0)} production URLs, "
        f"{summary.get('sandbox_urls', 0)} sandbox URLs, and "
        f"{summary.get('urls_with_warnings', 0)} URLs with crawler warnings."
    )
    return RedirectResponse(
        url=f"/admin/website-ops/indexing?message={quote_plus(message)}",
        status_code=303,
    )


@router.get("/admin/website-ops/queries", response_class=HTMLResponse)
def admin_website_ops_queries(request: Request, status: str = "") -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(
        render_query_map_page(
            request.app.state.settings,
            status_filter=(status or "").strip().lower(),
            user=_get_request_user(request),
        )
    )


@router.get("/admin/website-ops/candidates", response_class=HTMLResponse)
def admin_website_ops_candidates(
    request: Request,
    state: str = "",
    lane: str = "",
    page: int = 1,
) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(
        render_candidates_page(
            request.app.state.settings,
            state_filter=(state or "").strip().lower(),
            lane_filter=(lane or "").strip().lower(),
            page=max(1, page),
            user=_get_request_user(request),
        )
    )


@router.get("/admin/website-ops/strategy", response_class=HTMLResponse)
def admin_website_ops_strategy(
    request: Request,
    stage: str = "",
) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(
        render_content_strategy_page(
            request.app.state.settings,
            stage_filter=(stage or "").strip().lower(),
            user=_get_request_user(request),
        )
    )


@router.get("/admin/website-ops/reports", response_class=HTMLResponse)
def admin_website_ops_reports(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(render_reports_page(request.app.state.settings))


@router.get("/admin/website-ops/reports/latest")
def admin_website_ops_reports_latest(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    latest = latest_report_entry(request.app.state.settings)
    if not latest:
        return RedirectResponse(url="/admin/website-ops/reports", status_code=302)
    return RedirectResponse(url=f"/admin/website-ops/reports/{latest['mode']}/{latest['slug']}", status_code=302)


@router.get("/admin/website-ops/reports/{mode}/{slug}", response_class=HTMLResponse)
def admin_website_ops_report_detail(request: Request, mode: str, slug: str) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(render_report_page(request.app.state.settings, mode, slug))


@router.get("/admin/website-ops/feedback/{feedback_id}", response_class=HTMLResponse)
def admin_website_ops_feedback_detail(request: Request, feedback_id: str) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=302)
    return HTMLResponse(render_feedback_detail_page(request.app.state.settings, feedback_id))


@router.get("/api/admin/dashboard-data", response_model=ApiMessage)
def admin_dashboard_data(
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        dashboard = build_dashboard_data(
            settings=settings,
            session=session,
            lead_builder_status=_lead_builder_status(settings),
            clickup_client=ClickUpClient(settings),
        )
    details = dashboard_data_to_dict(dashboard)
    sync_error = _dashboard_sync_error_message(request)
    if not sync_error and _dashboard_needs_inline_sync(details):
        try:
            details = _inline_sync_dashboard_data(request, settings)
        except ClickUpAPIError as exc:
            sync_error = str(exc)
        except Exception as exc:
            sync_error = f"Inline dashboard sync failed: {exc}"
    if not sync_error and _dashboard_needs_inline_sync(details):
        sync_error = _clickup_probe_error(settings)
    if sync_error:
        latest_run_summary = dict(details.get("latest_run_summary", {}) or {})
        latest_run_summary.setdefault("dashboard_error", sync_error)
        details["latest_run_summary"] = latest_run_summary
    return ApiMessage(status="ok", message="Admin dashboard data loaded.", details=details)


@router.post("/admin/website-ops/run-now")
@router.post("/admin/api/website-ops/run")
def admin_website_ops_run(request: Request, mode: str = Form(default="daily")) -> Response:
    _require_admin_enabled(request)
    _, auth_response = _require_admin_tool(request, "website_ops.seo", json_response=True)
    if auth_response is not None:
        return auth_response
    normalized_mode = (mode or "daily").strip().lower()
    if normalized_mode not in {"daily", "weekly", "monthly"}:
        return JSONResponse(status_code=400, content={"detail": "Unsupported run mode."})
    now = datetime.now(timezone.utc)
    write_website_ops_run_state(
        request.app.state.settings,
        normalized_mode,
        {
            "status": "running",
            "run_date": now.astimezone(ZoneInfo("America/Denver")).date().isoformat(),
            "trigger": "manual",
            "last_started_at": now.isoformat(),
            "last_error": "",
        },
    )
    try:
        result = run_website_ops(request.app.state.settings, mode=normalized_mode)
    except Exception as exc:  # noqa: BLE001 - show an operator setup state, not a redirect loop
        logger.exception("Website Ops %s sweep failed", normalized_mode)
        finished_at = datetime.now(timezone.utc)
        write_website_ops_run_state(
            request.app.state.settings,
            normalized_mode,
            {
                "status": "failed",
                "run_date": finished_at.astimezone(ZoneInfo("America/Denver")).date().isoformat(),
                "last_completed_at": finished_at.isoformat(),
                "last_error": str(exc) or traceback.format_exc().splitlines()[-1],
            },
        )
        return RedirectResponse(url="/admin/website-ops?run_status=failed", status_code=302)
    finished_at = datetime.now(timezone.utc)
    business_date = finished_at.astimezone(ZoneInfo("America/Denver")).date().isoformat()
    outcome = dict((getattr(result, "report", None) or {}).get("run_outcome") or {})
    outcome_status = str(outcome.get("status", "") or "")
    production_delta_count = int(outcome.get("production_delta_count", 0) or 0)
    disposition = persisted_run_disposition(
        mode=normalized_mode,
        outcome=outcome,
        ok=bool(getattr(result, "ok", False)),
    )
    if (
        outcome_status == "no_qualified_opportunity"
        and bool(getattr(result, "ok", False))
        and normalized_mode == "daily"
    ):
        # Manual runs keep the existing quiet-day contract. A short review is
        # still a completed day. In-progress work is handled above and stays
        # out of this branch.
        disposition = {
            "status": "succeeded",
            "failure": False,
            "successful_day": True,
            "recovery_status": "not_needed",
            "last_error": "",
        }
    updates = {
        "status": str(disposition["status"]),
        "run_date": business_date,
        "last_completed_at": finished_at.isoformat(),
        "last_error": str(disposition["last_error"] or ""),
        "attempt_count": "1",
        "recovery_status": str(disposition["recovery_status"]),
        "outcome_status": outcome_status,
        "outcome_message": str(outcome.get("summary", "") or ""),
        "expected_output": str(outcome.get("expected_output", "") or ""),
        "actual_output": str(outcome.get("actual_output", "") or ""),
        "production_delta_count": str(production_delta_count),
        "last_stage": str(outcome.get("last_stage", "") or ""),
        "failure_stage": str(outcome.get("failure_stage", "") or ""),
        "next_operation": str(outcome.get("next_operation", "") or ""),
    }
    updates["last_successful_date"] = business_date if disposition["successful_day"] else ""
    write_website_ops_run_state(
        request.app.state.settings,
        normalized_mode,
        updates,
    )
    if disposition["successful_day"]:
        redirect_status = "completed"
    elif disposition["status"] == "work_in_progress":
        redirect_status = "work_in_progress"
    else:
        redirect_status = "failed_outcome"
    return RedirectResponse(url=f"/admin/website-ops?run_status={redirect_status}", status_code=302)


@router.get("/admin/api/website-ops/status")
def admin_website_ops_status(request: Request, mode: str = "daily") -> JSONResponse:
    _require_admin_enabled(request)
    _, auth_response = _require_admin_tool(request, "website_ops.seo", json_response=True)
    if auth_response is not None:
        return JSONResponse(status_code=401, content={"detail": "Admin login required."})
    normalized_mode = (mode or "daily").strip().lower()
    if normalized_mode not in {"daily", "weekly", "monthly"}:
        return JSONResponse(status_code=400, content={"detail": "Unsupported run mode."})
    state = get_website_ops_run_state(request.app.state.settings, normalized_mode)
    return JSONResponse(
        status_code=200,
        content={
            "status": "ok",
            "details": {
                **state,
                "due": website_ops_run_is_due(request.app.state.settings, normalized_mode),
            },
        },
    )


@router.post("/admin/api/website-ops/actions/execute-approved")
def admin_website_ops_execute_approved(request: Request) -> Response:
    _require_admin_enabled(request)
    _, auth_response = _require_admin_tool(request, "website_ops.queue", json_response=True)
    if auth_response is not None:
        return auth_response
    execute_approved_website_ops_actions(request.app.state.settings)
    return RedirectResponse(url="/admin/website-ops/queue?status=approved", status_code=302)


@router.post("/admin/api/website-ops/feedback")
def admin_website_ops_feedback_submit(
    request: Request,
    category: str = Form(default="SEO"),
    priority: str = Form(default="Medium"),
    page_url: str = Form(default=""),
    page_title: str = Form(default=""),
    summary: str = Form(default=""),
    details: str = Form(default=""),
    desired_outcome: str = Form(default=""),
    recommended_fix: str = Form(default=""),
    reporter_name: str = Form(default=""),
    reporter_email: str = Form(default=""),
) -> Response:
    _require_admin_enabled(request)
    user, auth_response = _require_admin_tool(request, "website_ops.queue", json_response=True)
    if auth_response is not None:
        return auth_response
    record = save_feedback_record(
        request.app.state.settings,
        {
            "category": category,
            "priority": priority,
            "page_url": page_url,
            "page_title": page_title,
            "summary": summary,
            "details": details,
            "desired_outcome": desired_outcome,
            "recommended_fix": recommended_fix,
            "reporter_name": reporter_name or str((user or {}).get("name") or ""),
            "reporter_email": reporter_email or str((user or {}).get("email") or ""),
        },
    )
    return RedirectResponse(url=f"/admin/website-ops/feedback/{record['feedback_id']}", status_code=302)


@router.post("/admin/api/website-ops/feedback/{feedback_id}/review")
def admin_website_ops_feedback_review(
    request: Request,
    feedback_id: str,
    status: str = Form(default="new"),
    reviewer_name: str = Form(default=""),
    review_notes: str = Form(default=""),
    action_type: str = Form(default=""),
    action_value: str = Form(default=""),
    target_post_id: str = Form(default=""),
) -> Response:
    _require_admin_enabled(request)
    user, auth_response = _require_admin_tool(request, "website_ops.queue", json_response=True)
    if auth_response is not None:
        return auth_response
    result = review_feedback_record(
        request.app.state.settings,
        feedback_id,
        {
            "status": status,
            "reviewer_name": reviewer_name,
            "review_notes": review_notes,
            "action_type": action_type,
            "action_value": action_value,
            "target_post_id": target_post_id,
        },
        reviewer=user,
    )
    if not result.ok and not result.record:
        return JSONResponse(status_code=404, content={"detail": result.message})
    return RedirectResponse(url=f"/admin/website-ops/feedback/{feedback_id}", status_code=302)


@router.get("/api/admin/executive-data", response_model=ApiMessage)
def admin_executive_data(
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        executive = build_executive_data(
            settings=settings,
            session=session,
            clickup_client=ClickUpClient(settings),
        )
    details = executive_data_to_dict(executive)
    sync_error = _dashboard_sync_error_message(request)
    if not sync_error and _executive_needs_inline_sync(details):
        try:
            details = _inline_sync_executive_data(request, settings)
        except ClickUpAPIError as exc:
            sync_error = str(exc)
        except Exception as exc:
            sync_error = f"Inline executive sync failed: {exc}"
    if not sync_error and _executive_needs_inline_sync(details):
        sync_error = _clickup_probe_error(settings)
    if sync_error:
        latest_run_summary = dict(details.get("latest_run_summary", {}) or {})
        latest_run_summary.setdefault("executive_error", sync_error)
        details["latest_run_summary"] = latest_run_summary
    return ApiMessage(
        status="ok",
        message="Executive summary data loaded.",
        details=details,
    )


@router.post("/admin/api/run-lead-build", response_model=None)
async def admin_run_lead_build(request: Request) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return JSONResponse(status_code=401, content={"detail": "Admin login required."})
    lead_builder_status = _lead_builder_status(request.app.state.settings)
    if not lead_builder_status.get("ready"):
        return JSONResponse(
            status_code=503,
            content={
                "detail": "Lead builder is not configured on this service.",
                "missing": lead_builder_status.get("missing", []),
            },
        )

    payload = await request.json()
    build_request = LeadBuildRequest(**payload)
    if lead_builder_status.get("mode") == "remote":
        remote_details = _queue_remote_lead_build(request, build_request.model_dump())
        return JSONResponse(
            status_code=202,
            content={
                "status": "queued",
                "message": "Lead build queued on the remote lead engine.",
                "details": remote_details,
            },
        )

    run_id = enqueue_lead_build(build_request, scheduler_source="admin_dashboard")
    return JSONResponse(
        status_code=202,
        content={
            "status": "queued",
            "message": "Lead build queued.",
            "details": {
                "run_id": run_id,
                "poll_url": f"/admin/api/lead-runs/{run_id}",
                "download_url": f"/admin/api/lead-runs/{run_id}/download",
            },
        },
    )


@router.get("/admin/api/lead-runs/{run_id}", response_model=None)
def admin_lead_run_status(request: Request, run_id: str) -> JSONResponse:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return JSONResponse(status_code=401, content={"detail": "Admin login required."})

    payload = fetch_lead_run_status(run_id)
    if payload is None:
        payload = _fetch_remote_lead_run_status(request, run_id)
    if payload is None:
        return JSONResponse(status_code=404, content={"detail": "Lead run not found."})
    return JSONResponse(status_code=200, content={"status": "ok", "message": "Lead run status loaded.", "details": payload})


@router.get("/admin/api/lead-runs/{run_id}/download", response_model=None)
def admin_lead_run_download(request: Request, run_id: str) -> Response:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return JSONResponse(status_code=401, content={"detail": "Admin login required."})

    payload = fetch_lead_run_status(run_id)
    if payload is None:
        remote_response = _download_remote_lead_run(request, run_id)
        if remote_response is not None:
            return remote_response
    if payload is None:
        return JSONResponse(status_code=404, content={"detail": "Lead run not found."})
    if payload.get("status") != "completed":
        return JSONResponse(status_code=409, content={"detail": "Lead run is not complete yet."})

    csv_content = get_lead_run_csv(run_id)
    if not csv_content:
        return JSONResponse(status_code=404, content={"detail": "No CSV was produced for this run."})

    filename_date = str(payload.get("run_date") or "lead_run")
    return Response(
        content=csv_content,
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename=\"instantly_upload_{filename_date}.csv\"'},
    )


@router.post("/admin/api/sync-dashboard", response_model=None)
def admin_sync_dashboard(
    request: Request,
    background: bool = True,
    only_if_stale: bool = False,
) -> JSONResponse:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return JSONResponse(status_code=401, content={"detail": "Admin login required."})

    if background:
        details = _start_dashboard_sync(
            request,
            trigger="admin_manual_sync" if not only_if_stale else "admin_auto_sync",
            force=not only_if_stale,
        )
        status_code = 202 if details.get("running") else 200
        return JSONResponse(
            status_code=status_code,
            content={
                "status": details.get("status", "ok"),
                "message": str(details.get("message", "Dashboard sync requested.")),
                "details": details,
            },
        )

    details = _run_dashboard_sync(request.app, trigger="admin_manual_sync")
    return JSONResponse(
        status_code=200,
        content={
            "status": "ok",
            "message": str(details.get("message", "Dashboard sync completed.")),
            "details": details,
        },
    )


@router.get("/admin/api/sync-dashboard/status", response_model=None)
def admin_sync_dashboard_status(request: Request) -> JSONResponse:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        return JSONResponse(status_code=401, content={"detail": "Admin login required."})

    details = _dashboard_sync_details(request)
    return JSONResponse(
        status_code=200,
        content={
            "status": "ok",
            "message": str(details.get("message", "Dashboard sync status loaded.")),
            "details": details,
        },
    )


@router.post("/api/admin/gmail-drafts", response_model=None)
async def admin_create_gmail_drafts(
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
    contacts_csv: UploadFile = File(...),
    sales_objective: str = Form(default=""),
    subject_template: str = Form(default=""),
    body_template: str = Form(default=""),
    dry_run: bool = Form(default=False),
) -> JSONResponse:
    _enforce_api_key(request, x_internal_api_key)
    file_bytes = await contacts_csv.read()
    if not file_bytes:
        return JSONResponse(status_code=400, content={"detail": "Upload a CSV file with at least one contact row."})

    try:
        payload = create_bulk_draft_payloads(
            csv_bytes=file_bytes,
            sales_objective=sales_objective,
            subject_template=subject_template,
            body_template=body_template,
        )
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})

    gmail_client = GmailClient(request.app.state.settings)
    prepared_rows = payload["prepared_rows"]
    failed_rows = list(payload["failed_rows"])
    created_rows: list[dict[str, str]] = []

    if not dry_run:
        try:
            for prepared in prepared_rows:
                draft = gmail_client.create_draft(
                    to=(prepared["email"],),
                    subject=prepared["subject"],
                    text=prepared["body"],
                )
                created_rows.append(
                    {
                        "row_number": prepared["row_number"],
                        "email": prepared["email"],
                        "subject": prepared["subject"],
                        "draft_id": str(draft.get("id") or ""),
                        "message_id": str((draft.get("message") or {}).get("id") or ""),
                    }
                )
        except GmailIntegrationError as exc:
            return JSONResponse(
                status_code=502,
                content={
                    "status": "failed",
                    "message": "Gmail draft creation failed.",
                    "details": exc.as_dict(),
                },
            )

    preview_rows = [
        {
            "row_number": row["row_number"],
            "email": row["email"],
            "subject": row["subject"],
            "body": row["body"],
            "body_preview": row["body"][:240],
            "body_length": len(row["body"]),
            "first_name": row.get("first_name", ""),
            "last_name": row.get("last_name", ""),
            "company": row.get("company", ""),
        }
        for row in prepared_rows[:10]
    ]
    details = {
        "dry_run": dry_run,
        "rows_total": payload["rows_total"],
        "prepared": len(prepared_rows),
        "created": len(created_rows),
        "failed": len(failed_rows),
        "preview_limit": 10,
        "previewed": len(preview_rows),
        "available_placeholders": payload["available_placeholders"],
        "drafts_url": "https://mail.google.com/mail/u/0/#drafts",
        "previews": preview_rows,
        "created_rows": created_rows[:25],
        "failed_rows": failed_rows[:25],
    }
    return JSONResponse(
        status_code=200,
        content={
            "status": "ok",
            "message": "Gmail draft preview completed." if dry_run else "Gmail drafts created.",
            "details": details,
        },
    )


def _hash_deck_visitor_key(request: Request) -> str:
    client_host = (request.client.host if request.client else "") or ""
    user_agent = request.headers.get("user-agent", "") or ""
    source = f"{client_host}|{user_agent}"
    return hashlib.sha256(source.encode("utf-8")).hexdigest()[:16]


# ============================================================
# PR54: deck-engagement analytics helpers (UA / geo / referrer)
# ============================================================

# Cap a session at 6h. Anything beyond is almost certainly a stuck tab,
# not real engagement, and we don't want a misbehaving client (or hostile
# one) to inflate "time spent" beyond physical reality.
# Shared with the fulfillment rate-sheet router — see services/visitor_meta.py.
from sales_support_agent.services.visitor_meta import (
    MAX_SESSION_SECONDS as _MAX_SESSION_SECONDS,
    categorize_referrer as _categorize_referrer,
    extract_visitor_geo as _extract_visitor_geo,
    parse_user_agent as _parse_user_agent,
)


def _extract_client_ip(request: Request) -> str:
    """Pull the visitor IP through proxy headers in trust order:
    CF-Connecting-IP > X-Forwarded-For (first hop) > request.client.host.
    Used only for diagnostics; we don't store IP."""
    cf = (request.headers.get("cf-connecting-ip") or "").strip()
    if cf:
        return cf
    fwd = (request.headers.get("x-forwarded-for") or "").strip()
    if fwd:
        return fwd.split(",")[0].strip()
    return (request.client.host if request.client else "") or ""


def _summarize_deck_view_events(events: list[dict[str, str]]) -> dict[str, object]:
    now = datetime.now(timezone.utc)
    grouped: dict[str, dict[str, object]] = {}
    for viewer_type in ("internal", "external"):
        filtered = [event for event in events if str(event.get("viewer_type") or "external") == viewer_type]
        unique_visitors = {str(event.get("visitor_key") or "") for event in filtered if str(event.get("visitor_key") or "")}
        parsed_dates: list[datetime] = []
        daily_rows: list[tuple[datetime, str]] = []
        for event in filtered:
            raw = str(event.get("viewed_at") or "").strip()
            if not raw:
                continue
            try:
                parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            except ValueError:
                continue
            parsed_dates.append(parsed)
            daily_rows.append((parsed, parsed.date().isoformat()))

        daily_counts: dict[str, dict[str, int]] = {}
        for window_name, days in (("7", 7), ("30", 30), ("90", 90), ("all", None)):
            counter: dict[str, int] = {}
            for parsed, day_key in daily_rows:
                if days is not None and (now - parsed).days >= days:
                    continue
                counter[day_key] = counter.get(day_key, 0) + 1
            daily_counts[window_name] = dict(sorted(counter.items()))

        grouped[viewer_type] = {
            "unique_visitors": len(unique_visitors),
            "total_visits": len(filtered),
            "first_viewed_at": min(parsed_dates).isoformat() if parsed_dates else "",
            "last_viewed_at": max(parsed_dates).isoformat() if parsed_dates else "",
            "daily_counts": daily_counts,
        }
    return grouped


def _render_deck_export(request: Request, run_id: int, token: str) -> Response:
    with session_scope(request.app.state.session_factory) as session:
        run = session.execute(
            select(AutomationRun).where(
                AutomationRun.id == run_id,
                AutomationRun.run_type == "deck_generation",
            )
        ).scalar_one_or_none()
        if run is None:
            return HTMLResponse(
                render_public_recovery_page(report_kind="sales deck"),
                status_code=404,
            )
        summary = dict(run.summary_json or {})
        if summary.get("export_token") != token:
            return HTMLResponse(
                render_public_recovery_page(report_kind="sales deck"),
                status_code=404,
            )
        deck_html = str(summary.get("deck_html") or "")
        if not deck_html:
            return HTMLResponse(
                render_public_recovery_page(report_kind="sales deck"),
                status_code=404,
            )
        viewer_type = "internal" if str(request.query_params.get("viewer") or "").strip().lower() == "internal" else "external"
        from sales_support_agent.services.deck.quality import (
            content_gate_block_reason,
            public_deck_visitor_message,
        )

        # Market-data holds apply when a new deck is sent, not when a saved
        # deck is opened. A prospect who already has the link still sees it.
        block_reason = content_gate_block_reason(summary) if viewer_type == "external" else ""
        if block_reason:
            reason = escape(public_deck_visitor_message(block_reason))
            return HTMLResponse(
                "<!doctype html><html lang='en'><meta name='viewport' content='width=device-width,initial-scale=1'>"
                "<title>Deck under review</title><body style='font-family:system-ui;margin:0;background:#f4f1e8;color:#13271d'>"
                "<main style='max-width:680px;margin:10vh auto;padding:32px'><p style='font-weight:700'>anata.</p>"
                "<h1>This deck is still under review.</h1>"
                f"<p>{reason}</p><p>Please ask your Anata contact for the approved version.</p></main></body></html>",
                status_code=409,
            )
        now_iso = datetime.now(timezone.utc).isoformat()
        view_events = list(summary.get("view_events", []) or [])
        view_events.append(
            {
                "viewed_at": now_iso,
                "viewer_type": viewer_type,
                "visitor_key": _hash_deck_visitor_key(request),
                "path": str(request.url.path),
            }
        )
        summary["view_events"] = view_events[-500:]
        analytics = _summarize_deck_view_events(summary["view_events"])
        summary["view_analytics"] = analytics
        external_summary = dict(analytics.get("external", {}) or {})
        summary["view_count"] = int(external_summary.get("total_visits", 0) or 0)
        summary["first_viewed_at"] = str(external_summary.get("first_viewed_at", "") or "")
        summary["last_viewed_at"] = str(external_summary.get("last_viewed_at", "") or "")
        run.summary_json = summary
        session.add(run)
        return HTMLResponse(deck_html)


@router.get("/deck-exports/{run_id}/{token}", response_class=HTMLResponse)
def deck_export_view(request: Request, run_id: int, token: str) -> Response:
    return _render_deck_export(request, run_id, token)


@router.get("/decks/{deck_slug}/{run_id}/{token}", response_class=HTMLResponse)
def deck_export_slug_view(request: Request, deck_slug: str, run_id: int, token: str) -> Response:
    return _render_deck_export(request, run_id, token)


@router.get("/decks/{deck_slug}/{run_id}/{token}/preview.png")
def deck_export_preview_image(request: Request, deck_slug: str, run_id: int, token: str) -> Response:
    with session_scope(request.app.state.session_factory) as session:
        run = session.execute(
            select(AutomationRun).where(
                AutomationRun.id == run_id,
                AutomationRun.run_type == "deck_generation",
            )
        ).scalar_one_or_none()
        if run is None:
            return PlainTextResponse("Deck preview not found.", status_code=404)
        summary = dict(run.summary_json or {})
        if summary.get("export_token") != token:
            return PlainTextResponse("Deck preview not found.", status_code=404)
        preview = dict(summary.get("share_preview") or {})
        if not preview:
            preview = {
                "title": summary.get("design_title") or f"Sales Deck {run_id}",
                "description": "Anata strategy deck.",
                "brand": str(summary.get("design_title") or "").split(" x ")[0],
            }
    return Response(
        content=render_sales_deck_preview_png(preview),
        media_type="image/png",
        headers={"Cache-Control": "public, max-age=3600"},
    )


# PR54: deck-engagement heartbeat endpoint.
# Client posts here every 15s active / 60s idle with current session state.
# Server upserts the session row + per-section dwell rows. No response body
# beyond status — keeps the wire small.
@router.post("/decks/{deck_slug}/{run_id}/{token}/heartbeat")
async def deck_heartbeat(
    request: Request,
    deck_slug: str,
    run_id: int,
    token: str,
) -> JSONResponse:
    # Validate deck identity (token must match) before doing any DB work.
    with session_scope(request.app.state.session_factory) as session:
        run = session.execute(
            select(AutomationRun).where(
                AutomationRun.id == run_id,
                AutomationRun.run_type == "deck_generation",
            )
        ).scalar_one_or_none()
        if run is None:
            return JSONResponse(status_code=404, content={"detail": "Deck not found."})
        summary = dict(run.summary_json or {})
        if summary.get("export_token") != token:
            return JSONResponse(status_code=404, content={"detail": "Deck not found."})

        try:
            payload = await request.json()
        except Exception:
            payload = {}
        visitor_token = str(payload.get("visitor_token") or "").strip()[:64]
        if not visitor_token:
            return JSONResponse(status_code=400, content={"detail": "visitor_token required."})

        is_internal = bool(payload.get("is_internal", False))
        # Client-tracked cumulative seconds (capped server-side so a hostile
        # or buggy client can't claim absurd durations).
        client_total_seconds = int(payload.get("total_seconds", 0) or 0)
        client_total_seconds = max(0, min(client_total_seconds, _MAX_SESSION_SECONDS))
        max_scroll = int(payload.get("max_scroll_pct", 0) or 0)
        max_scroll = max(0, min(max_scroll, 100))

        # Section dwell — dict of {section_id: total_seconds_visible}.
        # Capped per-section at the same ceiling so one section can't
        # individually exceed the session ceiling.
        sections_payload: dict[str, int] = {}
        raw_sections = payload.get("sections") or {}
        if isinstance(raw_sections, dict):
            for sec_id, secs in raw_sections.items():
                sec_id_clean = str(sec_id)[:64]
                if not sec_id_clean:
                    continue
                try:
                    secs_int = int(secs)
                except (TypeError, ValueError):
                    continue
                sections_payload[sec_id_clean] = max(0, min(secs_int, _MAX_SESSION_SECONDS))

        now = datetime.now(timezone.utc)

        # Upsert by (run_id, visitor_token). One session row per
        # visitor-cookie+deck pair; reopening the deck after weeks updates
        # the same row's last_heartbeat_at and accumulates seconds.
        # (Future: split into multiple sessions if the gap exceeds a
        # threshold like 30 min — for PR54 a single rolling session is fine.)
        existing = session.execute(
            select(DeckVisitSession).where(
                DeckVisitSession.run_id == run_id,
                DeckVisitSession.visitor_token == visitor_token,
            )
        ).scalar_one_or_none()

        if existing is None:
            # First heartbeat — capture identity (geo, UA, referrer).
            ua_raw = (request.headers.get("user-agent") or "")[:512]
            ua_parts = _parse_user_agent(ua_raw)
            geo = _extract_visitor_geo(request)
            referrer_url = str(payload.get("referrer") or request.headers.get("referer") or "")
            ref_host, ref_cat = _categorize_referrer(referrer_url)
            existing = DeckVisitSession(
                run_id=run_id,
                visitor_token=visitor_token,
                is_internal=is_internal,
                started_at=now,
                last_heartbeat_at=now,
                total_seconds=client_total_seconds,
                max_scroll_pct=max_scroll,
                ip_country=geo["country"],
                ip_region=geo["region"],
                ip_city=geo["city"],
                device=ua_parts["device"],
                os=ua_parts["os"],
                browser=ua_parts["browser"],
                user_agent_raw=ua_raw,
                referrer_host=ref_host[:128],
                referrer_category=ref_cat,
            )
            session.add(existing)
            session.flush()  # populate existing.id for the section rows below
        else:
            # Subsequent heartbeat — bump cumulative fields.
            existing.last_heartbeat_at = now
            # Trust the client's cumulative count (already capped). Use
            # max() so a stale heartbeat (out-of-order delivery) can't
            # decrease the stored value.
            if client_total_seconds > existing.total_seconds:
                existing.total_seconds = client_total_seconds
            if max_scroll > existing.max_scroll_pct:
                existing.max_scroll_pct = max_scroll
            session.add(existing)

        # Section dwell — upsert each section's row.
        for sec_id, secs in sections_payload.items():
            sec_row = session.execute(
                select(DeckSectionView).where(
                    DeckSectionView.session_id == existing.id,
                    DeckSectionView.section_id == sec_id,
                )
            ).scalar_one_or_none()
            if sec_row is None:
                sec_row = DeckSectionView(
                    session_id=existing.id,
                    section_id=sec_id,
                    first_seen_at=now,
                    last_seen_at=now,
                    total_seconds=secs,
                )
                session.add(sec_row)
            else:
                sec_row.last_seen_at = now
                if secs > sec_row.total_seconds:
                    sec_row.total_seconds = secs
                session.add(sec_row)

        session.commit()
        return JSONResponse(status_code=200, content={"status": "ok", "session_id": existing.id})


def _load_story_markdown(
    request: Request, run_id: int, token: str
) -> tuple[str, str, bool] | None:
    """Return (markdown, deck_title, is_fallback) for the run, or None if the
    run/token isn't valid. `is_fallback=True` means the run pre-dates the Story
    feature and we synthesized a placeholder pointing at re-generation."""
    with session_scope(request.app.state.session_factory) as session:
        run = session.execute(
            select(AutomationRun).where(
                AutomationRun.id == run_id,
                AutomationRun.run_type == "deck_generation",
            )
        ).scalar_one_or_none()
        if run is None:
            return None
        summary = dict(run.summary_json or {})
        if summary.get("export_token") != token:
            return None
        deck_title = str(summary.get("design_title") or "Anata Sales Story")
        markdown_text = str(summary.get("story_markdown") or "").strip()
        if markdown_text:
            return markdown_text, deck_title, False

        # Fallback for decks generated before Story shipped. Keep this
        # recipient-safe: do not expose operator-only regeneration guidance.
        view_url = str(summary.get("view_url") or "").strip()
        target_id = str(summary.get("target_product_identifier") or "").strip()
        channels = list(summary.get("channels") or [])
        bullets: list[str] = []
        if target_id:
            bullets.append(f"- **Target listing:** `{target_id}`")
        if channels:
            bullets.append(f"- **Channels in scope:** {', '.join(str(c) for c in channels)}")
        if view_url:
            bullets.append(f"- **Open the deck:** [{view_url}]({view_url})")
        bullets_block = "\n".join(bullets) if bullets else ""

        fallback_md = (
            f"# {deck_title}\n\n"
            "## Summary unavailable for this deck\n\n"
            "This shared deck does not include the one-page Story companion. "
            "You can still review the complete deck using the link below. If you "
            "need a written summary, ask the person who shared this report.\n\n"
            f"{bullets_block}\n"
        )
        return fallback_md, deck_title, True


@router.get("/decks/{deck_slug}/{run_id}/{token}/story", response_class=HTMLResponse)
def deck_story_view(request: Request, deck_slug: str, run_id: int, token: str) -> Response:
    loaded = _load_story_markdown(request, run_id, token)
    if loaded is None:
        return HTMLResponse(
            render_public_recovery_page(report_kind="sales story"),
            status_code=404,
        )
    markdown_text, deck_title, _is_fallback = loaded
    try:
        import markdown as _markdown  # type: ignore

        body_html = _markdown.markdown(
            markdown_text,
            extensions=["extra", "sane_lists", "toc"],
        )
    except Exception:
        # Fallback: plain <pre> rendering if the markdown package is unavailable.
        from html import escape as _escape

        body_html = f"<pre>{_escape(markdown_text)}</pre>"

    download_url = f"/decks/{deck_slug}/{run_id}/{token}/story.md"
    deck_url = f"/decks/{deck_slug}/{run_id}/{token}"
    safe_title = escape(deck_title)
    page = f"""<!doctype html>
<html lang=\"en\" data-design-system=\"{PUBLIC_REPORT_DESIGN_VERSION}\">
<head>
  <meta charset=\"utf-8\" />
  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" />
  <meta name=\"robots\" content=\"noindex, nofollow\" />
  <title>{safe_title} | Story | Anata</title>
  <style>
    {public_report_foundation_css()}
    .story-shell {{
      max-width: 820px;
      margin: 0 auto;
      padding: 56px 32px 96px;
    }}
    .story-head {{ display: grid; gap: 18px; margin-bottom: 24px; }}
    .story-head__row {{ display: flex; justify-content: space-between; align-items: end; gap: 20px; }}
    .story-head h1 {{ margin: 4px 0 0; font-family: "Montserrat","Inter",sans-serif; font-size: clamp(24px,4vw,34px); line-height: 1.1; }}
    .story-body {{
      background: var(--anata-surface);
      padding: 48px 56px;
      border-radius: 14px;
      box-shadow: var(--anata-shadow);
      border: 1px solid var(--anata-border);
    }}
    .story-body h1 {{ font-size: 30px; margin-top: 0; }}
    .story-body h1, .story-body h2, .story-body h3, .story-body h4 {{ font-family: "Montserrat","Inter",sans-serif; }}
    .story-body h2 {{ font-size: 22px; margin-top: 36px; border-top: 1px solid var(--anata-border); padding-top: 28px; }}
    .story-body h3 {{ font-size: 17px; margin-top: 24px; }}
    .story-body h4 {{ font-size: 15px; margin-top: 18px; color: var(--anata-accent-strong); }}
    .story-body code {{ background: var(--anata-surface-soft); padding: 2px 6px; border-radius: 4px; font-size: 0.9em; }}
    .story-body blockquote {{
      border-left: 3px solid var(--anata-accent-strong);
      margin: 16px 0;
      padding: 4px 16px;
      color: var(--anata-ink-muted);
      background: var(--anata-accent-soft);
    }}
    .story-body ul, .story-body ol {{ padding-left: 22px; }}
    .story-body li {{ margin: 6px 0; }}
    .story-body a {{ color: var(--anata-accent-strong); }}
    @media (max-width: 640px) {{
      .story-shell {{ padding: 24px 16px 64px; }}
      .story-body {{ padding: 28px 22px; }}
      .story-head__row {{ align-items: stretch; flex-direction: column; }}
    }}
  </style>
</head>
<body>
  <a class=\"public-report-skip\" href=\"#story-content\">Skip to story</a>
  <div class=\"story-shell\">
    <header class=\"story-head\">
      <div class=\"story-head__row\">
        <div>
          <p class=\"public-report-wordmark\" aria-label=\"Anata\">anata<span>.</span></p>
          <p class=\"public-report-eyebrow\">Sales story</p>
          <h1>{safe_title}</h1>
        </div>
        <nav class=\"public-report-toolbar\" aria-label=\"Report actions\">
          <a class=\"public-report-action public-report-action--primary\" href=\"{deck_url}\">Open full deck</a>
          <a class=\"public-report-action\" href=\"{download_url}\" download>Download Markdown</a>
          <button class=\"public-report-action\" type=\"button\" onclick=\"window.print()\">Print or save PDF</button>
        </nav>
      </div>
      <p class=\"public-report-live\" aria-live=\"polite\">Shared securely through Anata Agent.</p>
    </header>
    <main id=\"story-content\" class=\"story-body\">
      {body_html}
    </main>
    <footer class=\"public-report-footer\">Generated by Anata. Figures and recommendations should be read with the source and limitation notes in the full deck.</footer>
  </div>
</body>
</html>
"""
    return HTMLResponse(page)


@router.get("/decks/{deck_slug}/{run_id}/{token}/story.md")
def deck_story_download(request: Request, deck_slug: str, run_id: int, token: str) -> Response:
    loaded = _load_story_markdown(request, run_id, token)
    if loaded is None:
        return PlainTextResponse("Story not found.", status_code=404)
    markdown_text, _, _is_fallback = loaded
    safe_slug = deck_slug or f"deck-{run_id}"
    filename = f"{safe_slug}-story.md"
    return PlainTextResponse(
        markdown_text,
        media_type="text/markdown; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename=\"{filename}\""},
    )


_GROWTH_PLAN_FORM_KEYS = {
    "growth_cvr_pct", "growth_goal_sessions", "growth_goal_multiplier", "growth_aov", "growth_tacos_target_pct",
    "growth_mix_organic", "growth_mix_on_channel_paid", "growth_mix_off_channel_paid",
    "growth_mix_affiliate", "growth_mix_retargeting",
    "growth_on_channel_cpc", "growth_off_channel_cpc",
    "growth_dsp_prospecting_cpm", "growth_dsp_retargeting_cpm", "growth_retargeting_ctr_pct",
    "growth_videos_per_month", "growth_avg_impressions_per_video", "growth_shoppable_ctr_pct",
    "growth_tiktok_platform_commission_pct", "growth_creator_commission_pct",
    "growth_hybrid_flat_fee_per_video", "growth_cogs_per_unit", "growth_shipping_per_unit",
    "growth_tiktok_to_amazon_cvr_uplift",
    "growth_audience_window_days", "growth_frequency_cap",
    "growth_repeat_cvr_multiplier", "growth_btp_redemption_pct",
}


def _first_form_value(payload: object, key: str) -> str:
    try:
        value = payload.get(key)  # type: ignore[attr-defined]
    except Exception:
        value = ""
    return str(value or "").strip()


def _sales_deck_context_payload(form_payload: object, result: object, summary: dict[str, object]) -> dict[str, object]:
    share_preview = dict(summary.get("share_preview") or {})
    return {
        "hubspot_deal_id": _first_form_value(form_payload, "hubspot_deal_id"),
        "hubspot_company_id": _first_form_value(form_payload, "hubspot_company_id"),
        "hubspot_contact_ids": _first_form_value(form_payload, "hubspot_contact_ids"),
        "company_name": _first_form_value(form_payload, "company_name"),
        "company_domain": _first_form_value(form_payload, "company_domain") or _first_form_value(form_payload, "website") or _first_form_value(form_payload, "website_url"),
        "contact_email": _first_form_value(form_payload, "contact_email"),
        "brand_name": _first_form_value(form_payload, "brand_name") or str(share_preview.get("brand") or ""),
        "product_title": _first_form_value(form_payload, "product_title"),
        "target_product_input": _first_form_value(form_payload, "target_product_input") or str(summary.get("target_product_identifier") or ""),
        "deck_title": str(getattr(result, "design_title", "") or summary.get("design_title") or ""),
        "notes": _first_form_value(form_payload, "notes"),
    }


def _fetch_live_sales_deck_mailbox(settings: object, ctx: SalesDeckContextInput) -> list[dict[str, object]]:
    """Bounded Gmail lookup for recent context. Best-effort; never blocks generation."""
    try:
        gmail_client = GmailClient(settings)
        if not gmail_client.is_configured():
            return []
        query_parts = []
        if ctx.contact_email:
            query_parts.extend([f"from:{ctx.contact_email}", f"to:{ctx.contact_email}"])
        if ctx.company_domain:
            query_parts.append(ctx.company_domain)
        if not query_parts:
            return []
        query = "newer_than:45d (" + " OR ".join(query_parts[:4]) + ")"
        from sales_support_agent.integrations.gmail_payloads import normalize_gmail_message

        messages: list[dict[str, object]] = []
        for ref in gmail_client.list_messages(query=query, max_results=3)[:3]:
            message_id = str(ref.get("id") or "").strip()
            if not message_id:
                continue
            normalized = normalize_gmail_message(
                gmail_client.get_message(message_id),
                configured_source_domains=gmail_client.source_domains,
                matched_task=True,
            )
            messages.append({
                "messageId": normalized.external_message_id,
                "senderEmail": normalized.sender_email,
                "subject": normalized.subject,
                "snippet": normalized.snippet,
                "occurredAt": normalized.occurred_at.isoformat(),
            })
        return messages
    except Exception:
        logger.exception("[sales_decks] live Gmail context lookup failed")
        return []


def _create_deal_for_sales_deck(
    *,
    session,
    settings,
    resolution: SalesDeckResolution,
    ctx: SalesDeckContextInput,
    view_url: str,
    design_title: str,
) -> tuple[str, list[str]]:
    selected = resolution.selected
    audit: list[str] = []
    if selected is None:
        return "", ["No selected lead candidate available for deal creation."]

    from sales_support_agent.integrations.hubspot import HubSpotClient
    from sales_support_agent.models.entities import HubSpotCompany, HubSpotContact
    from sales_support_agent.services.sales.deal_create import (
        build_deal_associations,
        mirror_created_deal,
        normalize_deal_create_request,
        read_sales_rules,
        validate_deal_create_request,
    )

    client = HubSpotClient(settings)
    if not client.is_configured:
        return "", ["HubSpot token is not configured; cannot create deal automatically."]

    company_id = selected.hubspot_company_id or ctx.hubspot_company_id
    contact_ids = list(selected.hubspot_contact_ids or ctx.hubspot_contact_ids)
    company_name = selected.company_name or ctx.company_name or ctx.brand_name or design_title.split(" x ")[0]
    company_domain = selected.company_domain or ctx.company_domain
    contact_email = selected.contact_email or ctx.contact_email

    if not company_id:
        if not company_name:
            return "", ["Company name is missing; cannot create a validated HubSpot deal."]
        created_company = client.create_company({
            "name": company_name,
            **({"domain": company_domain} if company_domain else {}),
        })
        company_id = str(created_company.get("id") or "").strip()
        if company_id:
            session.add(HubSpotCompany(
                hubspot_company_id=company_id,
                name=company_name,
                domain=company_domain,
                raw_properties=dict(created_company.get("properties") or {}),
            ))
            audit.append(f"Created HubSpot company {company_id}.")

    if not contact_ids:
        if not contact_email:
            return "", ["Contact email is missing; cannot create a validated HubSpot deal."]
        created_contact = client.create_contact({"email": contact_email, **({"company": company_name} if company_name else {})})
        contact_id = str(created_contact.get("id") or "").strip()
        if contact_id:
            contact_ids = [contact_id]
            session.add(HubSpotContact(
                hubspot_contact_id=contact_id,
                hubspot_company_id=company_id,
                email=contact_email,
                raw_properties=dict(created_contact.get("properties") or {}),
            ))
            audit.append(f"Created HubSpot contact {contact_id}.")

    rules = read_sales_rules()
    owner_id = os.getenv("HUBSPOT_DEFAULT_OWNER_ID", "").strip()
    payload = {
        "dealname": f"{company_name or design_title} - Sales Deck",
        "pipeline": getattr(settings, "hubspot_sales_pipeline_id", "") or os.getenv("HUBSPOT_DEFAULT_DEAL_PIPELINE", "") or os.getenv("HUBSPOT_PIPELINE_ID", "") or "default",
        "dealstage": os.getenv("HUBSPOT_DEFAULT_DEAL_STAGE", "") or os.getenv("HUBSPOT_STAGE_INTAKE", "") or "appointmentscheduled",
        "hubspot_owner_id": owner_id,
        "anata_service_line": "marketing",
        "anata_lead_source_detail": "agent",
        "anata_primary_deck_type": "marketing_strategy",
        "anata_primary_deck_url": view_url,
        "anata_next_step": "Share sales deck with prospect.",
        "hubspot_company_id": company_id,
        "hubspot_contact_id": contact_ids[0] if contact_ids else "",
    }
    deal_request = normalize_deal_create_request(payload, rules, settings=settings)
    errors = validate_deal_create_request(deal_request, rules)
    if errors:
        return "", [f"Validated deal creation blocked: {err}" for err in errors]
    created = client.create_deal(deal_request.properties, associations=build_deal_associations(deal_request))
    deal_id = mirror_created_deal(session, created, deal_request)
    if deal_id:
        audit.append(f"Created HubSpot deal {deal_id}.")
    return deal_id, audit


def _resolve_and_attach_sales_deck(
    request: Request,
    *,
    result: object,
    form_payload: object,
) -> dict[str, object]:
    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        run = session.get(AutomationRun, int(getattr(result, "run_id")))
        if run is None:
            return {"attachment_status": "unmatched", "deal_match_audit": ["Deck run was not found after generation."]}
        summary = dict(run.summary_json or {})
        context_payload = _sales_deck_context_payload(form_payload, result, summary)
        ctx = SalesDeckContextInput.from_mapping(context_payload)
        live_messages = _fetch_live_sales_deck_mailbox(settings, ctx)
        resolution = resolve_sales_deck_context(session, ctx, live_mailbox_messages=live_messages)
        audit_lines = list(resolution.audit_lines)
        attachment_status = resolution.action
        attached_deal_id = ""

        if resolution.action == "attach_existing" and resolution.selected is not None:
            from sales_support_agent.services.sales.asset_linker import link_asset_to_deal

            attached_deal_id = link_asset_to_deal(
                session,
                hubspot_deal_id=resolution.selected.hubspot_deal_id,
                asset_type="deck",
                run_id=int(getattr(result, "run_id")),
                url=str(getattr(result, "view_url") or ""),
                label="Sales Deck",
            ) or ""
            attachment_status = "attached" if attached_deal_id else "attach_blocked"
        elif resolution.action == "create_then_attach":
            created_deal_id, create_audit = _create_deal_for_sales_deck(
                session=session,
                settings=settings,
                resolution=resolution,
                ctx=ctx,
                view_url=str(getattr(result, "view_url") or ""),
                design_title=str(getattr(result, "design_title") or ""),
            )
            audit_lines.extend(create_audit)
            if created_deal_id:
                from sales_support_agent.services.sales.asset_linker import link_asset_to_deal

                attached_deal_id = link_asset_to_deal(
                    session,
                    hubspot_deal_id=created_deal_id,
                    asset_type="deck",
                    run_id=int(getattr(result, "run_id")),
                    url=str(getattr(result, "view_url") or ""),
                    label="Sales Deck",
                ) or ""
                attachment_status = "created_and_attached" if attached_deal_id else "created_attach_blocked"
            else:
                attachment_status = "create_blocked"

        summary["hubspot_context"] = {
            **context_payload,
            "attached_deal_id": attached_deal_id,
            "live_mailbox_messages": live_messages[:3],
        }
        summary["deal_match_audit"] = audit_lines
        summary["deal_match_resolution"] = resolution.to_dict()
        summary["attachment_status"] = attachment_status
        run.summary_json = summary
        session.add(run)
        session.commit()
        return {
            "attachment_status": attachment_status,
            "attached_deal_id": attached_deal_id,
            "deal_match_audit": audit_lines,
            "deal_match_resolution": resolution.to_dict(),
        }


def _deck_attachment_response_details(payload: dict[str, object]) -> dict[str, str]:
    attachment_status = str(payload.get("attachment_status") or "").strip() or "unmatched"
    resolution = dict(payload.get("deal_match_resolution") or {})
    confidence = float(resolution.get("confidence") or 0.0)
    action = str(resolution.get("action") or "").strip()
    matched_source = str(resolution.get("matched_source") or "").strip().replace("_", " ")
    attached_deal_id = str(payload.get("attached_deal_id") or "").strip()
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
    detail_bits = []
    if attached_deal_id:
        detail_bits.append(attached_deal_id)
    if confidence:
        detail_bits.append(f"{round(confidence * 100)}%")
    if matched_source:
        detail_bits.append(matched_source)
    return {
        "attachment_status_label": label,
        "attachment_status_detail": " · ".join(detail_bits),
    }


async def _run_generate_deck(
    request: Request,
    *,
    competitor_xray_csv: list[UploadFile],
    target_xray_csv: Optional[UploadFile],
    keyword_xray_csv: list[UploadFile],
    cerebro_csv: Optional[UploadFile],
    word_frequency_csv: Optional[UploadFile],
    csv_files: list[UploadFile] | None = None,
    target_product_input: str,
    channels: list[str],
    creative_mockup_url: str,
    case_study_url: str,
    offers: list[str],
    offer_payload_json: str,
    include_recommended_plan: bool,
    include_growth_plan: bool = True,
    trigger: str = "admin_dashboard",
) -> ApiMessage:
    """Shared body for the two generate-deck routes.

    Both `/admin/api/generate-deck` (cookie-auth web admin) and
    `/api/admin/generate-deck` (internal-key) share this implementation;
    only the auth gate and `trigger` label differ at the route level.

    PR40: When the form posts the unified `csv_files` field, auto-detect
    each file's type (target_xray / competitor_xray / keyword / cerebro /
    word_frequency) and route into the right slot. Legacy per-type fields
    are still accepted for backward-compat with internal callers.
    """
    competitor_files: list[UploadFile] = [file for file in competitor_xray_csv if file.filename]
    keyword_files: list[UploadFile] = [file for file in keyword_xray_csv if file.filename]
    settings = request.app.state.settings

    # PR40: auto-route unified upload into the appropriate per-type slots.
    # Buffer each upload's bytes once so we can both detect AND parse without
    # consuming the underlying stream twice.
    auto_target_xray_bytes: bytes | None = None
    auto_target_xray_filename: str = ""
    auto_cerebro_bytes: bytes | None = None
    auto_cerebro_filename: str = ""
    auto_word_freq_bytes: bytes | None = None
    auto_word_freq_filename: str = ""
    # Buffered (filename, bytes) tuples for the multi-file slots.
    auto_competitor_payloads: list[tuple[str, bytes]] = []
    auto_keyword_payloads: list[tuple[str, bytes]] = []
    autodetect_log: list[str] = []
    for upload in (csv_files or []):
        if not upload or not upload.filename:
            continue
        raw = await upload.read()
        from sales_support_agent.services.helium10 import detect_csv_kind
        kind = detect_csv_kind(raw)
        autodetect_log.append(f"{upload.filename} → {kind}")
        if kind == "target_xray":
            auto_target_xray_bytes = raw
            auto_target_xray_filename = upload.filename
        elif kind == "competitor_xray":
            auto_competitor_payloads.append((upload.filename, raw))
        elif kind == "keyword":
            auto_keyword_payloads.append((upload.filename, raw))
        elif kind == "cerebro":
            auto_cerebro_bytes = raw
            auto_cerebro_filename = upload.filename
        elif kind == "word_frequency":
            auto_word_freq_bytes = raw
            auto_word_freq_filename = upload.filename
        # "unknown" is silently skipped — surface in the warnings list
        # below so the AE knows.

    # Pull growth-plan inputs out of the request form. We don't define them as
    # FastAPI Form() params to keep the function signature manageable; instead
    # we read them straight from the form payload and forward as a dict.
    growth_plan_inputs: Optional[dict[str, str]] = None
    category_label_input: str = ""
    form_payload = {}
    if include_growth_plan:
        try:
            form_data = await request.form()
            growth_plan_inputs = {
                key: str(form_data.get(key))
                for key in _GROWTH_PLAN_FORM_KEYS
                if form_data.get(key) not in (None, "")
            }
        except Exception:
            growth_plan_inputs = {}
    # PR47: read the optional category_label override (works whether or not
    # growth_plan is included). Falls back to "" → auto-derive in the dataset
    # builder.
    try:
        form_payload = await request.form()
        category_label_input = str(form_payload.get("category_label") or "").strip()
        template_version_input = str(form_payload.get("template_version") or "").strip()
        brand_name_input = str(form_payload.get("brand_name") or "").strip()
        target_price_input = str(form_payload.get("target_price") or "").strip()
    except Exception:
        form_payload = {}
        category_label_input = ""
        template_version_input = ""
        brand_name_input = ""
        target_price_input = ""

    try:
        with session_scope(request.app.state.session_factory) as session:
            # Legacy per-type uploads (still supported for the internal API
            # callers that wire them explicitly).
            legacy_target_xray_bytes = (
                await target_xray_csv.read()
                if target_xray_csv and target_xray_csv.filename
                else None
            )
            legacy_target_xray_filename = (
                target_xray_csv.filename or "" if target_xray_csv else ""
            )
            legacy_competitor_payloads = [
                (file.filename or "competitors.csv", await file.read())
                for file in competitor_files
            ]
            legacy_keyword_payloads = [
                (file.filename or "keywords.csv", await file.read())
                for file in keyword_files
            ]
            legacy_cerebro_bytes = (await cerebro_csv.read()) if cerebro_csv and cerebro_csv.filename else None
            legacy_cerebro_filename = (cerebro_csv.filename or "") if cerebro_csv else ""
            legacy_word_freq_bytes = (await word_frequency_csv.read()) if word_frequency_csv and word_frequency_csv.filename else None
            legacy_word_freq_filename = (word_frequency_csv.filename or "") if word_frequency_csv else ""

            # PR40: prefer auto-detected uploads when they're present;
            # legacy per-type fields fill any slot the unified upload
            # didn't cover (so internal API callers and the new web flow
            # both work without changes to the service).
            target_xray_csv_bytes = auto_target_xray_bytes or legacy_target_xray_bytes
            target_xray_filename = auto_target_xray_filename or legacy_target_xray_filename
            competitor_payloads = auto_competitor_payloads or legacy_competitor_payloads
            keyword_payloads = auto_keyword_payloads or legacy_keyword_payloads
            cerebro_bytes = auto_cerebro_bytes if auto_cerebro_bytes is not None else legacy_cerebro_bytes
            cerebro_filename = auto_cerebro_filename or legacy_cerebro_filename
            word_freq_bytes = auto_word_freq_bytes if auto_word_freq_bytes is not None else legacy_word_freq_bytes
            word_freq_filename = auto_word_freq_filename or legacy_word_freq_filename

            # PR40: target ASIN becomes optional when a target Xray is
            # uploaded — derive it from the single product row in that file.
            effective_target_input = target_product_input.strip()
            if not effective_target_input and target_xray_csv_bytes:
                from sales_support_agent.services.helium10 import extract_target_asin_from_xray
                derived_asin = extract_target_asin_from_xray(target_xray_csv_bytes)
                if derived_asin:
                    effective_target_input = derived_asin

            if not effective_target_input:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Target product is required. Provide an ASIN/URL OR "
                        "upload a target Xray CSV (the single-row export of "
                        "your prospect's listing) — the ASIN will be read "
                        "from the file."
                    ),
                )

            result = DeckGenerationService(settings, session).generate_deck(
                competitor_xray_csv_payloads=competitor_payloads,
                target_xray_csv_bytes=target_xray_csv_bytes,
                target_xray_filename=target_xray_filename,
                keyword_xray_csv_payloads=keyword_payloads,
                cerebro_csv_bytes=cerebro_bytes,
                cerebro_filename=cerebro_filename,
                word_frequency_csv_bytes=word_freq_bytes,
                word_frequency_filename=word_freq_filename,
                target_product_input=effective_target_input,
                channels=channels,
                creative_mockup_url=creative_mockup_url,
                case_study_url=case_study_url,
                offers=offers,
                offer_payload_json=offer_payload_json,
                include_recommended_plan=include_recommended_plan,
                growth_plan_inputs=growth_plan_inputs,
                category_label=category_label_input,
                trigger=trigger,
                template_version=template_version_input,
                brand_website=str(form_payload.get("brand_website") or "").strip(),
                brand_name=brand_name_input,
                target_price=target_price_input,
            )
            # Surface the auto-detection result so the AE can see what
            # was routed where in the deck's warnings list.
            # PR40: result is a frozen dataclass — can't mutate `warnings`
            # in place. We return the autodetect log alongside the result
            # via the API response below instead.
    except HTTPException:
        # PR40: pass our deliberate 400/4xx through unchanged. Without this
        # the catch-all below was turning the "Target product is required"
        # 400 into a 500.
        raise
    except Exception as exc:
        # PR41: log the full traceback so failures don't disappear into a
        # bare 500 with a cryptic detail string. Auto-detect log included
        # so we can reproduce the exact upload partition that failed.
        logger.exception(
            "[generate_deck] failed: trigger=%s target_input=%r autodetect=%s",
            trigger,
            target_product_input,
            autodetect_log or "(no auto-detected uploads)",
        )
        raise HTTPException(status_code=500, detail=str(exc) or "Deck generation failed.") from exc
    # PR40: append the auto-detect log so the AE sees what was routed where.
    response_warnings = list(result.warnings or [])
    if autodetect_log:
        response_warnings.append("Auto-detected uploads: " + "; ".join(autodetect_log))
    attachment_details = _resolve_and_attach_sales_deck(
        request,
        result=result,
        form_payload=form_payload,
    )
    return ApiMessage(
        status="ok",
        message=result.message,
        details={
            "run_id": result.run_id,
            "status": result.status,
            "output_type": result.output_type,
            "design_id": result.design_id,
            "design_title": result.design_title,
            "edit_url": result.edit_url,
            "view_url": result.view_url,
            "warnings": response_warnings,
            "sales_row_count": result.sales_row_count,
            "competitor_row_count": result.competitor_row_count,
            "template_fields": result.template_fields,
            "evidence_status": result.evidence_status,
            "market_evidence_sufficient": result.market_evidence_sufficient,
            "market_evidence_reason": result.market_evidence_reason,
            "content_gate_passed": result.content_gate_passed,
            "content_gate_findings": list(result.content_gate_findings),
            "market_mode": result.market_mode,
            "amazon_presence": result.amazon_presence,
            "amazon_listings": [dict(item) for item in result.amazon_listings],
            "attachment_status": attachment_details.get("attachment_status", ""),
            "attached_deal_id": attachment_details.get("attached_deal_id", ""),
            "deal_match_audit": attachment_details.get("deal_match_audit", []),
            "deal_match_resolution": attachment_details.get("deal_match_resolution", {}),
            **_deck_attachment_response_details(attachment_details),
        },
    )


@router.post("/admin/api/generate-deck", response_model=ApiMessage)
async def admin_generate_deck(
    request: Request,
    # PR40: unified upload — drop ALL Helium 10 CSVs into one field, server
    # auto-routes by header signature. Legacy per-type fields stay so the
    # /api/admin/generate-deck flow doesn't change for existing callers.
    csv_files: list[UploadFile] = File(default=[]),
    competitor_xray_csv: list[UploadFile] = File(default=[]),
    target_xray_csv: Optional[UploadFile] = File(default=None),
    keyword_xray_csv: list[UploadFile] = File(default=[]),
    cerebro_csv: Optional[UploadFile] = File(default=None),
    word_frequency_csv: Optional[UploadFile] = File(default=None),
    target_product_input: str = Form(default=""),
    channels: list[str] = Form(default=[]),
    creative_mockup_url: str = Form(default=""),
    case_study_url: str = Form(default=""),
    offers: list[str] = Form(default=[]),
    offer_payload_json: str = Form(default=""),
    include_recommended_plan: bool = Form(default=True),
    include_growth_plan: bool = Form(default=True),
) -> ApiMessage:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        raise HTTPException(status_code=401, detail="Admin login required.")
    return await _run_generate_deck(
        request,
        csv_files=csv_files,
        competitor_xray_csv=competitor_xray_csv,
        target_xray_csv=target_xray_csv,
        keyword_xray_csv=keyword_xray_csv,
        cerebro_csv=cerebro_csv,
        word_frequency_csv=word_frequency_csv,
        target_product_input=target_product_input,
        channels=channels,
        creative_mockup_url=creative_mockup_url,
        case_study_url=case_study_url,
        offers=offers,
        offer_payload_json=offer_payload_json,
        include_recommended_plan=include_recommended_plan,
        include_growth_plan=include_growth_plan,
        trigger="admin_dashboard",
    )


@router.post("/api/admin/generate-deck", response_model=ApiMessage)
async def internal_admin_generate_deck(
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
    csv_files: list[UploadFile] = File(default=[]),
    competitor_xray_csv: list[UploadFile] = File(default=[]),
    target_xray_csv: Optional[UploadFile] = File(default=None),
    keyword_xray_csv: list[UploadFile] = File(default=[]),
    cerebro_csv: Optional[UploadFile] = File(default=None),
    word_frequency_csv: Optional[UploadFile] = File(default=None),
    target_product_input: str = Form(default=""),
    channels: list[str] = Form(default=[]),
    creative_mockup_url: str = Form(default=""),
    case_study_url: str = Form(default=""),
    offers: list[str] = Form(default=[]),
    offer_payload_json: str = Form(default=""),
    include_recommended_plan: bool = Form(default=True),
    include_growth_plan: bool = Form(default=True),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    return await _run_generate_deck(
        request,
        csv_files=csv_files,
        competitor_xray_csv=competitor_xray_csv,
        target_xray_csv=target_xray_csv,
        keyword_xray_csv=keyword_xray_csv,
        cerebro_csv=cerebro_csv,
        word_frequency_csv=word_frequency_csv,
        target_product_input=target_product_input,
        channels=channels,
        creative_mockup_url=creative_mockup_url,
        case_study_url=case_study_url,
        offers=offers,
        offer_payload_json=offer_payload_json,
        include_recommended_plan=include_recommended_plan,
        include_growth_plan=include_growth_plan,
        trigger="internal_api",
    )


def _enforce_deck_api_key(request: Request, provided: Optional[str]) -> None:
    """Auth for the private deck API.

    Disabled (404) until DECK_API_KEY is set; wrong/missing key -> 401.
    Constant-time compare so the key can't be guessed byte by byte.
    """
    configured = getattr(request.app.state.settings, "deck_api_key", "") or ""
    if not configured:
        raise HTTPException(status_code=404, detail="Not found.")
    if not provided or not hmac.compare_digest(provided.encode("utf-8"), configured.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Invalid deck API key.")


@router.post("/api/decks/generate", response_model=ApiMessage)
async def deck_api_generate_deck(
    request: Request,
    x_deck_api_key: Optional[str] = Header(default=None),
    csv_files: list[UploadFile] = File(default=[]),
    competitor_xray_csv: list[UploadFile] = File(default=[]),
    target_xray_csv: Optional[UploadFile] = File(default=None),
    keyword_xray_csv: list[UploadFile] = File(default=[]),
    cerebro_csv: Optional[UploadFile] = File(default=None),
    word_frequency_csv: Optional[UploadFile] = File(default=None),
    target_product_input: str = Form(default=""),
    channels: list[str] = Form(default=[]),
    creative_mockup_url: str = Form(default=""),
    case_study_url: str = Form(default=""),
    offers: list[str] = Form(default=[]),
    offer_payload_json: str = Form(default=""),
    include_recommended_plan: bool = Form(default=True),
    include_growth_plan: bool = Form(default=True),
) -> ApiMessage:
    """Private deck API: the admin Manual upload, behind DECK_API_KEY.

    Thin entry point only. It calls the exact same `_run_generate_deck` body
    as /admin/api/generate-deck with the same trigger, so it creates the same
    automation_runs record, the same deck, and the run shows up in
    Admin > Sales > Sales assets exactly like a manual upload.
    """
    _enforce_deck_api_key(request, x_deck_api_key)
    return await _run_generate_deck(
        request,
        csv_files=csv_files,
        competitor_xray_csv=competitor_xray_csv,
        target_xray_csv=target_xray_csv,
        keyword_xray_csv=keyword_xray_csv,
        cerebro_csv=cerebro_csv,
        word_frequency_csv=word_frequency_csv,
        target_product_input=target_product_input,
        channels=channels,
        creative_mockup_url=creative_mockup_url,
        case_study_url=case_study_url,
        offers=offers,
        offer_payload_json=offer_payload_json,
        include_recommended_plan=include_recommended_plan,
        include_growth_plan=include_growth_plan,
        trigger="admin_dashboard",
    )


@router.post("/admin/api/digital-shelf/generate-deck", response_model=ApiMessage)
async def admin_digital_shelf_generate_deck(request: Request) -> ApiMessage:
    """Digital Shelf: generate a deck from a single ASIN via Rainforest API.

    Accepts JSON body (not multipart). Growth plan inputs may be included as
    top-level keys using the same growth_* names as the manual form.
    """
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        raise HTTPException(status_code=401, detail="Admin login required.")

    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Request body must be valid JSON.")

    asin_or_url = (body.get("asin_or_url") or "").strip()
    if not asin_or_url:
        raise HTTPException(status_code=400, detail="asin_or_url is required.")

    category_label = (body.get("category_label") or "").strip()
    creative_mockup_url = (body.get("creative_mockup_url") or "").strip()
    case_study_url = (body.get("case_study_url") or "").strip()
    offer_payload_json = (body.get("offer_payload_json") or "").strip()
    include_recommended_plan = bool(body.get("include_recommended_plan", True))
    include_growth_plan = bool(body.get("include_growth_plan", True))

    growth_plan_inputs: dict[str, str] | None = None
    if include_growth_plan:
        growth_plan_inputs = {
            key: str(body[key])
            for key in _GROWTH_PLAN_FORM_KEYS
            if key in body and body[key] not in (None, "")
        }

    settings = request.app.state.settings
    from sales_support_agent.services.deck.formatting import DEFAULT_SERVICE_TABS
    from sales_support_agent.services.deck.formatting import _normalize_offers, _normalize_custom_offer_cards

    enabled_channels = list(DEFAULT_SERVICE_TABS)
    enabled_offers = _normalize_offers([])
    offer_cards = _normalize_custom_offer_cards(offer_payload_json=offer_payload_json, offers=enabled_offers)

    try:
        with session_scope(request.app.state.session_factory) as session:
            result = DeckGenerationService(settings, session).generate_deck(
                target_product_input=asin_or_url,
                rainforest_asin=asin_or_url,
                competitor_xray_csv_payloads=[],
                keyword_xray_csv_payloads=[],
                channels=enabled_channels,
                creative_mockup_url=creative_mockup_url,
                case_study_url=case_study_url,
                offers=enabled_offers,
                offer_payload_json=offer_payload_json,
                include_recommended_plan=include_recommended_plan,
                growth_plan_inputs=growth_plan_inputs if include_growth_plan else None,
                category_label=category_label,
                trigger="digital_shelf",
            )
    except Exception as exc:
        import logging as _logging
        _logging.getLogger(__name__).error("[digital_shelf] failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc))

    return ApiMessage(
        status="ok",
        message=result.message,
        details={
            "view_url": result.view_url,
            "edit_url": result.edit_url,
            "design_id": result.design_id,
            "design_title": result.design_title,
            "warnings": result.warnings,
            "competitor_row_count": result.competitor_row_count,
        },
    )


@router.post("/api/admin/digital-shelf/generate-deck", response_model=ApiMessage)
async def internal_digital_shelf_generate_deck(
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    """Internal-key variant of the Digital Shelf endpoint."""
    _enforce_api_key(request, x_internal_api_key)
    return await admin_digital_shelf_generate_deck(request)


@router.get("/admin/api/deck-runs", response_model=ApiMessage)
def admin_deck_runs(request: Request) -> ApiMessage:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        raise HTTPException(status_code=401, detail="Admin login required.")

    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        service = DeckGenerationService(settings, session)
        details = {"runs": service.list_recent_runs(limit=10)}
    return ApiMessage(status="ok", message="Deck generation runs loaded.", details=details)


@router.delete("/admin/api/deck-runs/{run_id}", response_model=ApiMessage)
def admin_delete_deck_run(request: Request, run_id: int) -> ApiMessage:
    """PR52: hard-delete a single deck-generation AutomationRun.
    Admin-auth gated. The frontend confirms with a modal before calling
    this; backend trusts that confirmation and deletes immediately."""
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        raise HTTPException(status_code=401, detail="Admin login required.")
    with session_scope(request.app.state.session_factory) as session:
        run = session.get(AutomationRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Deck run {run_id} not found.")
        if run.run_type != "deck_generation":
            # Defensive: don't let this endpoint nuke other run types.
            raise HTTPException(status_code=400, detail=f"Run {run_id} is not a deck generation.")
        session.delete(run)
        session.commit()
    return ApiMessage(status="ok", message=f"Deck run {run_id} deleted.")


@router.post("/admin/api/deck-runs/{run_id}/attach-deal", response_model=ApiMessage)
def admin_attach_deck_run_to_deal(
    request: Request,
    run_id: int,
    hubspot_deal_id: str = Form(default=""),
) -> ApiMessage:
    _require_admin_enabled(request)
    if not _is_admin_authenticated(request):
        raise HTTPException(status_code=401, detail="Admin login required.")
    deal_id = str(hubspot_deal_id or "").strip()
    if not deal_id:
        raise HTTPException(status_code=400, detail="HubSpot deal id is required.")
    with session_scope(request.app.state.session_factory) as session:
        run = session.get(AutomationRun, run_id)
        if run is None or run.run_type != "deck_generation":
            raise HTTPException(status_code=404, detail="Deck run not found.")
        summary = dict(run.summary_json or {})
        view_url = str(summary.get("view_url") or "").strip()
        if not view_url:
            raise HTTPException(status_code=400, detail="Deck run has no public URL.")
        from sales_support_agent.services.sales.asset_linker import link_asset_to_deal

        attached = link_asset_to_deal(
            session,
            hubspot_deal_id=deal_id,
            asset_type="deck",
            run_id=run_id,
            url=view_url,
            label="Sales Deck",
        )
        if not attached:
            raise HTTPException(status_code=400, detail="Could not attach deck to that open HubSpot deal.")
        context = dict(summary.get("hubspot_context") or {})
        context["attached_deal_id"] = attached
        summary["hubspot_context"] = context
        summary["attachment_status"] = "attached"
        audit = list(summary.get("deal_match_audit") or [])
        audit.append(f"Manually attached to HubSpot deal {attached}.")
        summary["deal_match_audit"] = audit
        run.summary_json = summary
        session.add(run)
        session.commit()
    return ApiMessage(
        status="ok",
        message="Sales deck attached to HubSpot deal.",
        details={"run_id": run_id, "attached_deal_id": attached, "attachment_status": "attached"},
    )


@router.post("/api/admin/deck-runs/{run_id}/delete", response_model=ApiMessage)
def internal_admin_delete_deck_run(
    request: Request,
    run_id: int,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    """PR52: internal-API mirror of the admin DELETE so the frontend
    proxy can forward via POST (proxy uses POST for cross-service calls
    and avoids sending DELETE through the redirect chain). Same effect."""
    _enforce_api_key(request, x_internal_api_key)
    with session_scope(request.app.state.session_factory) as session:
        run = session.get(AutomationRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Deck run {run_id} not found.")
        if run.run_type != "deck_generation":
            raise HTTPException(status_code=400, detail=f"Run {run_id} is not a deck generation.")
        session.delete(run)
        session.commit()
    return ApiMessage(status="ok", message=f"Deck run {run_id} deleted.")


@router.post("/api/discovery/clickup-schema", response_model=ApiMessage)
def discover_clickup_schema(
    payload: DiscoveryRequest,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    _validate_runtime(request)
    settings = request.app.state.settings
    discovery = ClickUpDiscoveryService(settings, ClickUpClient(settings)).run(sample_size=payload.sample_size)
    return ApiMessage(status="ok", message="Discovery snapshot captured.", details=discovery)


@router.post("/api/clickup/sync", response_model=ApiMessage)
def sync_clickup_tasks(
    payload: SyncRequest,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    _validate_runtime(request)
    settings = request.app.state.settings
    with request.app.state.dashboard_sync_lock:
        request.app.state.dashboard_sync_last_started_at = datetime.now(timezone.utc)
    try:
        with session_scope(request.app.state.session_factory) as session:
            summary = ClickUpSyncService(settings, ClickUpClient(settings), session).sync_list(
                include_closed=payload.include_closed,
                max_tasks=payload.max_tasks,
            )
    except ClickUpAPIError as exc:
        with request.app.state.dashboard_sync_lock:
            request.app.state.dashboard_sync_last_completed_at = datetime.now(timezone.utc)
            request.app.state.dashboard_sync_last_error = str(exc)
        return ApiMessage(
            status="error",
            message=str(exc),
            details={
                "dashboard_error": str(exc),
                "http_status": exc.status_code,
                "error_code": "clickup_auth_error" if exc.status_code in {401, 403} else "clickup_api_error",
                "path": exc.path,
            },
        )
    with request.app.state.dashboard_sync_lock:
        request.app.state.dashboard_sync_last_completed_at = datetime.now(timezone.utc)
        request.app.state.dashboard_sync_last_error = ""
    return ApiMessage(status="ok", message="ClickUp sync completed.", details=summary)


@router.post("/api/jobs/stale-leads/run", response_model=ApiMessage)
def run_stale_lead_job(
    payload: StaleLeadRunRequest,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    _validate_runtime(request)
    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        result = StaleLeadJob(settings, ClickUpClient(settings), SlackClient(settings), session).run(
            dry_run=payload.dry_run,
            as_of_date=payload.as_of_date,
            max_tasks=payload.max_tasks,
        )
    return ApiMessage(status="ok", message="Stale lead scan completed.", details=result)


@router.post("/api/jobs/gmail-sync/run", response_model=ApiMessage)
def run_gmail_sync_job(
    payload: GmailSyncRequest,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        result = GmailMailboxSyncJob(
            settings,
            ClickUpClient(settings),
            SlackClient(settings),
            GmailClient(settings),
            session,
        ).run(
            dry_run=payload.dry_run,
            query=payload.query or None,
            max_messages=payload.max_messages,
        )
    return ApiMessage(status="ok", message="Gmail mailbox sync completed.", details=result)


@router.post("/api/jobs/daily-digest/run", response_model=ApiMessage)
def run_daily_digest_job(
    payload: DailyDigestRunRequest,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        result = DailyDigestJob(
            settings,
            ClickUpClient(settings),
            GmailClient(settings),
            session,
        ).run(
            as_of_date=payload.as_of_date,
            include_stale=payload.include_stale,
            include_mailbox=payload.include_mailbox,
            max_items=payload.max_items,
        )
    return ApiMessage(status="ok", message="Daily digest completed.", details=result)


@router.post("/api/communications/events", response_model=ApiMessage)
def ingest_communication_event(
    payload: CommunicationEventRequest,
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None),
) -> ApiMessage:
    _enforce_api_key(request, x_internal_api_key)
    _validate_runtime(request)
    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        result = CommunicationService(settings, ClickUpClient(settings), SlackClient(settings), session).process_event(payload)
    return ApiMessage(status="ok", message="Communication event processed.", details=result)


@router.post("/api/integrations/instantly/webhook", response_model=ApiMessage)
async def ingest_instantly_webhook(request: Request) -> ApiMessage:
    _enforce_instantly_webhook_auth(request)
    _validate_runtime(request)
    payload = await request.json()
    settings = request.app.state.settings
    with session_scope(request.app.state.session_factory) as session:
        result = InstantlyWebhookService(settings, ClickUpClient(settings), SlackClient(settings), session).process_webhook(payload)
    message = "Instantly webhook processed." if result.get("status") == "processed" else "Instantly webhook ignored."
    return ApiMessage(status="ok", message=message, details=result)
