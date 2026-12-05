from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

try:
    from sales_support_agent.config import (
        DEFAULT_STATUS_POLICIES,
        build_normalized_status_policies,
        is_active_pipeline_status,
        normalize_status_key,
        status_policy_for,
    )
    from sales_support_agent.models.database import create_session_factory, init_database, session_scope
    from sales_support_agent.models.entities import AutomationRun, LeadMirror, MailboxSignal
    from sales_support_agent.services.admin_dashboard import (
        build_dashboard_data,
        dashboard_data_from_dict,
        dashboard_data_to_dict,
        render_dashboard_page,
        render_login_page,
        render_sales_deck_page,
    )

    SQLALCHEMY_AVAILABLE = True
except ModuleNotFoundError as exc:
    if exc.name != "sqlalchemy":
        raise
    SQLALCHEMY_AVAILABLE = False


@unittest.skipUnless(SQLALCHEMY_AVAILABLE, "sqlalchemy is required for dashboard tests")
class AdminDashboardTests(unittest.TestCase):
    class _FakeClickUpClient:
        def get_task_comments(self, task_id: str) -> list[dict[str, object]]:
            return []

    def _settings(self) -> SimpleNamespace:
        return SimpleNamespace(
            clickup_list_id="list-123",
            active_statuses=(normalize_status_key("new lead"),),
            inactive_statuses=(),
            status_policies=build_normalized_status_policies(DEFAULT_STATUS_POLICIES),
            slack_assignee_map={},
            stale_lead_immediate_alert_urgencies=(),
            stale_lead_slack_digest_max_items=20,
            stale_lead_slack_digest_mention_channel=False,
            dashboard_auto_sync_enabled=False,
            dashboard_auto_sync_max_age_minutes=30,
        )

    def test_dashboard_payload_round_trip(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            dashboard = build_dashboard_data(
                settings=self._settings(),
                session=session,
                lead_builder_status={"ready": False, "missing": ["STORELEADS_API_KEY"]},
                clickup_client=self._FakeClickUpClient(),
                as_of_date=date(2026, 3, 14),
            )

        rebuilt = dashboard_data_from_dict(dashboard_data_to_dict(dashboard))
        self.assertEqual(rebuilt.as_of_date.isoformat(), "2026-03-14")
        self.assertEqual(rebuilt.lead_builder_missing, ["STORELEADS_API_KEY"])
        self.assertTrue(rebuilt.deck_generator_ready)

    def test_page_specific_dashboard_projection_skips_unrelated_data(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        settings = self._settings()
        with session_scope(session_factory) as session:
            session.add(
                LeadMirror(
                    clickup_task_id="task-projection",
                    list_id=settings.clickup_list_id,
                    task_name="Projection lead",
                    task_url="https://app.clickup.com/t/task-projection",
                    status="new lead",
                    created_at=datetime(2026, 3, 14, 9, 0, tzinfo=timezone.utc),
                    updated_at=datetime(2026, 3, 14, 9, 0, tzinfo=timezone.utc),
                    last_sync_at=datetime(2026, 3, 14, 9, 0, tzinfo=timezone.utc),
                    raw_task_payload={},
                )
            )
            session.add(
                AutomationRun(
                    run_type="deck_generation",
                    status="success",
                    started_at=datetime(2026, 3, 14, 10, 0, tzinfo=timezone.utc),
                    summary_json={"design_title": "Projection deck"},
                )
            )

        with session_scope(session_factory) as session:
            queue_only = build_dashboard_data(
                settings=settings,
                session=session,
                lead_builder_status={"ready": True, "missing": []},
                as_of_date=date(2026, 3, 14),
                include_deck_history=False,
            )
            decks_only = build_dashboard_data(
                settings=settings,
                session=session,
                lead_builder_status={"ready": True, "missing": []},
                as_of_date=date(2026, 3, 14),
                include_lead_queue=False,
            )

        self.assertEqual(queue_only.recent_deck_runs, [])
        self.assertEqual(decks_only.total_active_leads, 0)
        self.assertEqual(len(decks_only.recent_deck_runs), 1)

    def test_admin_pages_include_favicon_links(self) -> None:
        html = render_login_page()
        self.assertIn('rel="icon"', html)
        self.assertIn('rel="apple-touch-icon"', html)
        self.assertIn("/brand-static/agent-favicon.png?v=", html)
        self.assertNotIn("data:image/png;base64,", html)
        self.assertIn("Shared fallback password", html)
        self.assertNotIn("Admin email", html)
        self.assertIn('class="app app--transition"', html)
        self.assertIn('id="agent-main-content"', html)
        self.assertIn("/static/admin.css?v=", html)

    def test_login_page_allows_custom_password_action(self) -> None:
        html = render_login_page(password_form_action="/admin/break-glass")
        self.assertIn('action="/admin/break-glass"', html)

    def test_dashboard_render_removes_gmail_drafts_and_deck_builder_from_admin(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            session.add(
                AutomationRun(
                    run_type="deck_generation",
                    status="success",
                    started_at=datetime(2026, 3, 14, 10, 0, tzinfo=timezone.utc),
                    summary_json={
                        "status": "success",
                        "message": "Deck generated successfully as an HTML report.",
                        "output_type": "html",
                        "design_title": "OceanRx x anata - Strategy Deck",
                        "view_url": "https://sales-support-agent.onrender.com/deck-exports/1/token",
                        "channels": ["amazon", "shopify"],
                        "view_count": 3,
                    },
                )
            )
            dashboard = build_dashboard_data(
                settings=self._settings(),
                session=session,
                lead_builder_status={"ready": True, "missing": []},
                clickup_client=self._FakeClickUpClient(),
                as_of_date=date(2026, 3, 14),
            )

        html = render_dashboard_page(dashboard)
        self.assertNotIn('id="deck-generator-form"', html)
        self.assertNotIn("Bulk Gmail drafts", html)
        self.assertIn("/admin/sales-decks", html)
        self.assertIn("Failed", html)
        self.assertIn("Sync now", html)
        self.assertNotIn("Due today", html)
        self.assertIn("Show more tools and diagnostics", html)
        self.assertIn("top: var(--agent-topbar-height, 126px);", html)
        self.assertNotIn(".confidence-banner { top: 76px; }", html)
        self.assertNotIn("top: 84px;", html)
        self.assertIn("new ResizeObserver(updateTopbarHeight).observe(topbar)", html)

    def test_sales_deck_page_renders_deck_controls(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            session.add(
                AutomationRun(
                    run_type="deck_generation",
                    status="success",
                    started_at=datetime(2026, 3, 14, 10, 0, tzinfo=timezone.utc),
                    summary_json={
                        "status": "success",
                        "message": "Deck generated successfully as an HTML report.",
                        "output_type": "html",
                        "design_title": "OceanRx x anata - Strategy Deck",
                        "view_url": "https://sales-support-agent.onrender.com/deck-exports/1/token",
                        "channels": ["amazon", "shopify"],
                        "view_count": 3,
                    },
                )
            )
            dashboard = build_dashboard_data(
                settings=self._settings(),
                session=session,
                lead_builder_status={"ready": True, "missing": []},
                clickup_client=self._FakeClickUpClient(),
                as_of_date=date(2026, 3, 14),
            )
            dashboard = replace(
                dashboard,
                recent_deck_runs=[
                    {
                        "id": 1,
                        "design_title": "OceanRx x anata - Strategy Deck",
                        "view_url": "https://sales-support-agent.onrender.com/deck-exports/1/token",
                        "started_at": "2026-03-14T10:00:00+00:00",
                        "view_analytics": {},
                        "attachment_status": "unmatched",
                    }
                ],
            )

        html = render_sales_deck_page(dashboard)
        self.assertIn("deck-generator-form", html)
        self.assertIn('class="offer-title" value="DFY"', html)
        self.assertIn('class="offer-title" value="DYI"', html)
        self.assertIn('data-term="To confirm"', html)
        self.assertIn('editor.dataset.term', html)
        self.assertIn('dsOfferList.innerHTML = _manualOfferListForSeed.innerHTML', html)
        self.assertNotIn('Commission Model + Shipping OS', html)
        self.assertIn("/admin/api/generate-deck", html)
        self.assertIn("Sales assets", html)
        self.assertIn("Product URL or ASIN", html)
        self.assertIn("All Helium 10 CSVs", html)
        self.assertIn("deck-run-list", html)
        search_at = html.find('id="deck-filter-search"')
        brand_at = html.find('id="deck-filter-brand"')
        self.assertGreater(search_at, 0)
        self.assertLess(search_at, brand_at)
        self.assertIn('data-label="Brand"', html)
        self.assertIn('data-label="Deck title"', html)
        self.assertIn("table-layout: fixed", html)
        # Times are still rendered in Mountain time (verified by the timestamp
        # below); the "Times shown in Mountain time." caption was intentionally
        # removed from the saved-decks table.
        self.assertIn("Mar 14 · 4:00 AM", html)
        self.assertNotIn("Times shown in UTC.", html)
        self.assertNotIn("Bulk Gmail drafts", html)

    def test_follow_up_status_is_excluded_from_dashboard(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        settings = self._settings()
        with session_scope(session_factory) as session:
            session.add(
                LeadMirror(
                    clickup_task_id="task-1",
                    list_id=settings.clickup_list_id,
                    task_name="Prospect One",
                    task_url="https://app.clickup.com/t/task-1",
                    status="FOLLOW UP",
                    created_at=datetime(2026, 3, 14, 9, 0, tzinfo=timezone.utc),
                    updated_at=datetime(2026, 3, 14, 9, 0, tzinfo=timezone.utc),
                    last_sync_at=datetime(2026, 3, 14, 9, 0, tzinfo=timezone.utc),
                    raw_task_payload={},
                )
            )
            dashboard = build_dashboard_data(
                settings=settings,
                session=session,
                lead_builder_status={"ready": True, "missing": []},
                clickup_client=self._FakeClickUpClient(),
                as_of_date=date(2026, 3, 14),
            )

        self.assertEqual(dashboard.total_active_leads, 0)
        self.assertEqual(dashboard.stale_counts.get("overdue", 0), 0)
        self.assertEqual(dashboard.stale_counts.get("needs_immediate_review", 0), 0)


class AdminStatusPolicyTests(unittest.TestCase):
    def test_is_active_pipeline_status_excludes_closed_and_includes_unknown_open(self) -> None:
        active_statuses = (normalize_status_key("new lead"),)
        inactive_statuses = (normalize_status_key("lost"), normalize_status_key("won - active"))

        self.assertTrue(
            is_active_pipeline_status(
                "FOLLOW UP",
                active_statuses=active_statuses,
                inactive_statuses=inactive_statuses,
            )
        )
        self.assertFalse(
            is_active_pipeline_status(
                "WON - ACTIVE",
                active_statuses=active_statuses,
                inactive_statuses=inactive_statuses,
            )
        )

    def test_status_policy_for_falls_back_to_follow_up_policy(self) -> None:
        policies = build_normalized_status_policies(DEFAULT_STATUS_POLICIES)
        self.assertEqual(
            status_policy_for("FOLLOW UP", policies),
            policies[normalize_status_key("FOLLOW UP")],
        )


if __name__ == "__main__":
    unittest.main()
