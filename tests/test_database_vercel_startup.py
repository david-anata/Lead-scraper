"""Vercel boots must not die when the app role cannot change the schema."""

from __future__ import annotations

import os
import unittest
from unittest import mock

from sqlalchemy.exc import DBAPIError

from sales_support_agent.models.database import (
    _is_vercel_runtime,
    _schema_privilege_error,
)


class _InsufficientPrivilege(Exception):
    pass


_InsufficientPrivilege.__name__ = "InsufficientPrivilege"


class VercelStartupTests(unittest.TestCase):
    def test_vercel_env_counts_without_the_legacy_flag(self) -> None:
        with mock.patch.dict(os.environ, {"VERCEL_ENV": "production"}, clear=False):
            os.environ.pop("VERCEL", None)
            os.environ.pop("VERCEL_URL", None)
            os.environ.pop("VERCEL_REGION", None)
            self.assertTrue(_is_vercel_runtime())

    def test_a_normal_process_is_not_treated_as_vercel(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch("os.path.isdir", return_value=False):
                self.assertFalse(_is_vercel_runtime())

    def test_a_permission_denial_is_recognized(self) -> None:
        exc = DBAPIError(
            "CREATE TABLE IF NOT EXISTS deck_visit_sessions ()",
            {},
            _InsufficientPrivilege("permission denied for schema public"),
        )
        self.assertTrue(_schema_privilege_error(exc))

    def test_a_different_database_error_still_counts(self) -> None:
        exc = DBAPIError("SELECT 1", {}, Exception("connection refused"))
        self.assertFalse(_schema_privilege_error(exc))


if __name__ == "__main__":
    unittest.main()
