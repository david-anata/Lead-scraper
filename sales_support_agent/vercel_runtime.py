"""Detect the Vercel serverless runtime.

The legacy ``VERCEL`` flag is not set on every services runtime. "Automatically
expose System Environment Variables" can be off, which drops ``VERCEL`` while
leaving ``VERCEL_ENV`` and the unpacked function directory. Callers that
decide where to write files, whether to run schema changes, or whether a
model call may use a direct provider key must use this helper.
"""

from __future__ import annotations

import os

_VERCEL_ENV_NAMES = ("VERCEL", "VERCEL_ENV", "VERCEL_URL", "VERCEL_REGION")
_VERCEL_RUNTIME_DIR = "/var/task/_vendor/vercel_runtime"


def is_vercel_runtime() -> bool:
    """True when this process is a Vercel function."""

    if any(os.getenv(name) for name in _VERCEL_ENV_NAMES):
        return True
    return os.path.isdir(_VERCEL_RUNTIME_DIR)
