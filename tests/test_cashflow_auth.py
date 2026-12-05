"""Parameterized tests for the finance role gate in cashflow_router.py."""
from __future__ import annotations

import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from sales_support_agent.api.cashflow_router import router as cashflow_router
from sales_support_agent.services.admin_auth import create_user_session_token


def _make_settings(
    *,
    secret: str = "test-secret",
    cookie_name: str = "admin_session",
    ttl_hours: int = 24,
) -> SimpleNamespace:
    return SimpleNamespace(
        admin_session_secret=secret,
        admin_cookie_name=cookie_name,
        admin_session_ttl_hours=ttl_hours,
    )


def _build_app(settings: SimpleNamespace) -> FastAPI:
    app = FastAPI()
    app.state.settings = settings
    app.include_router(cashflow_router)
    return app


_SETTINGS = _make_settings()


def _make_token(role: str) -> str:
    return create_user_session_token(
        _SETTINGS,
        email=f"{role}@example.com",
        name=role.title(),
        role=role,
        now=datetime.now(timezone.utc),
    )


def _get_finances_with_token(token: str | None) -> int:
    """Make a GET /admin/finances request with an optional session token cookie."""
    app = _build_app(_SETTINGS)
    client = TestClient(app, follow_redirects=False)
    role = None
    if token == "admin":
        role = "admin"
    elif token == "finance":
        role = "finance"
    with patch(
        "sales_support_agent.services.auth_deps.get_session_user_from_request",
        return_value={"email": f"{role}@example.com"} if role in {"admin", "finance"} else None,
    ), patch(
        "sales_support_agent.services.auth_deps.get_current_user",
        return_value=(
            {"is_superadmin": True, "permissions": {"finance"}}
            if role == "admin"
            else {"is_superadmin": False, "permissions": {"finance"}}
            if role == "finance"
            else None
        ),
    ), patch(
        "sales_support_agent.services.cashflow.overview.list_obligations",
        return_value=[],
    ):
        resp = client.get("/admin/finances")
    return resp.status_code


def _get_finances_response(path: str, token: str | None):
    app = _build_app(_SETTINGS)
    client = TestClient(app, follow_redirects=False)
    role = None
    if token == "admin":
        role = "admin"
    elif token == "finance":
        role = "finance"
    with patch(
        "sales_support_agent.services.auth_deps.get_session_user_from_request",
        return_value={"email": f"{role}@example.com"} if role in {"admin", "finance"} else None,
    ), patch(
        "sales_support_agent.services.auth_deps.get_current_user",
        return_value=(
            {"is_superadmin": True, "permissions": {"finance"}}
            if role == "admin"
            else {"is_superadmin": False, "permissions": {"finance"}}
            if role == "finance"
            else None
        ),
    ), patch(
        "sales_support_agent.services.cashflow.overview.list_obligations",
        return_value=[],
    ), patch(
        "sales_support_agent.services.cashflow.recurring.list_recurring_templates",
        return_value=[],
    ):
        return client.get(path)


class TestFinanceRoleGate(unittest.TestCase):
    """
    Parametrize over roles and expected HTTP status codes.
    admin and finance → 200 (page rendered)
    sales, ops → 303 (redirect to login)
    unauthenticated → 303
    """

    def test_admin_role_gets_200(self) -> None:
        self.assertEqual(_get_finances_with_token("admin"), 200)

    def test_finance_role_gets_200(self) -> None:
        self.assertEqual(_get_finances_with_token("finance"), 200)

    def test_sales_role_gets_303(self) -> None:
        self.assertEqual(_get_finances_with_token("sales"), 303)

    def test_ops_role_gets_303(self) -> None:
        self.assertEqual(_get_finances_with_token("ops"), 303)

    def test_unauthenticated_gets_303(self) -> None:
        self.assertEqual(_get_finances_with_token(None), 303)

    def test_redirect_target_is_login_page(self) -> None:
        resp = _get_finances_response("/admin/finances", None)
        self.assertEqual(resp.status_code, 303)
        self.assertIn("/admin/login", resp.headers["location"])

    def test_finance_root_renders_money_brief(self) -> None:
        resp = _get_finances_response("/admin/finances", "finance")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("Finances", resp.text)
        self.assertIn("Every dollar in and out, newest first.", resp.text)
        self.assertIn("Money in this week", resp.text)
        self.assertNotIn("Money queue", resp.text)
        self.assertNotIn("finance-recommendation-drawer", resp.text)
        self.assertNotIn("Payables (AP)", resp.text)
        self.assertNotIn("Receivables (AR)", resp.text)
        self.assertNotIn(">Ledger<", resp.text)

    def test_legacy_finance_get_routes_redirect_to_root(self) -> None:
        legacy_routes = [
            "/admin/finances/forecast",
            "/admin/finances/ap",
            "/admin/finances/ar",
            "/admin/finances/ledger",
            "/admin/finances/alerts",
            "/admin/finances/scenario",
            "/admin/finances/upload",
            "/admin/finances/qbo",
        ]
        for route in legacy_routes:
            with self.subTest(route=route):
                resp = _get_finances_response(route, "finance")
                self.assertEqual(resp.status_code, 303)
                self.assertTrue(resp.headers["location"].startswith("/admin/finances?flash="))

    def test_reconcile_now_leads_to_the_predicted_bills_page(self) -> None:
        """It used to dead-end at the finance home. Repeating bills found in the
        bank history are what that page was always trying to show."""
        resp = _get_finances_response("/admin/finances/reconcile", "finance")

        self.assertEqual(resp.status_code, 303)
        self.assertEqual(resp.headers["location"], "/admin/finances/whats-coming")

    def test_schedules_is_a_real_page_and_no_longer_bounces_to_the_home(self) -> None:
        """The Schedules tab pointed at a route that redirected home, so the page
        existed but nobody could reach it."""
        resp = _get_finances_response("/admin/finances/recurring", "finance")

        self.assertNotEqual(
            resp.status_code, 303,
            "Schedules must render rather than redirect; it is the page that replaces ClickUp",
        )

    def test_cash_calendar_is_a_real_page_and_no_longer_bounces_to_home(self) -> None:
        resp = _get_finances_response("/admin/finances/calendar", "finance")

        self.assertEqual(resp.status_code, 200)
        self.assertIn("cash calendar", resp.text.lower())


if __name__ == "__main__":
    unittest.main()
