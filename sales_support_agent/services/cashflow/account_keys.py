"""Stable account keys for the cash register.

Plaid does not store an account on ``cash_events`` itself. The mask and name
on ``plaid_accounts`` are enough to tell MACU checking from the tax share and
from Citi. Manual accounts (Wise, Chase, cash) have no Plaid row; Fin Bot
sends their key directly.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Optional

from sqlalchemy import text

logger = logging.getLogger(__name__)

ACCOUNT_KEYS = ("MACU", "CITI", "WISE", "CHASE", "CASH", "TAX")

ACCOUNT_LABELS = {
    "MACU": "MACU checking 6297",
    "CITI": "Citi 6352",
    "WISE": "Wise",
    "CHASE": "Chase Ink 7348",
    "CASH": "Cash / Venmo",
    "TAX": "MACU Tax 6297",
}

MANUAL_ACCOUNT_KEYS = frozenset({"WISE", "CHASE", "CASH"})

FILTER_OPTIONS = (
    ("all", "All accounts"),
    ("MACU", "MACU checking 6297"),
    ("CITI", "Citi 6352"),
    ("WISE", "Wise"),
    ("CHASE", "Chase Ink 7348 (manual)"),
    ("CASH", "Cash / Venmo (manual)"),
    ("TAX", "MACU Tax 6297"),
)


def normalize_account_key(value: Any) -> Optional[str]:
    """Return a known account key, or None when the value is blank or unknown."""
    text_value = str(value or "").strip().upper()
    if text_value in ACCOUNT_KEYS:
        return text_value
    return None


def account_label(account_key: Optional[str], *, counterparty: Optional[str] = None) -> str:
    """Plain-language account name, with the other side of a transfer when known."""
    key = normalize_account_key(account_key)
    label = ACCOUNT_LABELS.get(key or "", "Other connected")
    other = normalize_account_key(counterparty)
    if other:
        other_label = ACCOUNT_LABELS.get(other, other)
        return f"{label} → {other_label}"
    return label


def account_key_for_plaid_account(
    *,
    name: str = "",
    official_name: str = "",
    mask: str = "",
    cash_role: str = "",
    subtype: str = "",
) -> Optional[str]:
    """Map one Plaid account onto a register key.

    Tax wins over the shared 6297 mask. Citi is the 6352 card. MACU checking
    is the spendable 6297 account. Anything else stays unmapped so it can
    still appear as "Other connected".
    """
    label = f"{name} {official_name}".lower()
    mask_text = str(mask or "").strip()
    role = str(cash_role or "").lower()
    subtype_text = str(subtype or "").lower()
    if "tax" in label:
        return "TAX"
    if mask_text == "6352" or "citi" in label:
        return "CITI"
    if mask_text == "6297" or "macu" in label:
        if role == "spendable" or "checking" in label or subtype_text == "checking":
            return "MACU"
    return None


def account_key_for_external_id(connection: Any, external_account_id: str) -> Optional[str]:
    """Look up the register key for a Plaid external account id."""
    if not external_account_id:
        return None
    row = connection.execute(
        text(
            """
            SELECT name, official_name, mask, cash_role, subtype
            FROM plaid_accounts
            WHERE external_account_id = :external_id
            """
        ),
        {"external_id": external_account_id},
    ).fetchone()
    if row is None:
        return None
    data = row._mapping
    return account_key_for_plaid_account(
        name=str(data.get("name") or ""),
        official_name=str(data.get("official_name") or ""),
        mask=str(data.get("mask") or ""),
        cash_role=str(data.get("cash_role") or ""),
        subtype=str(data.get("subtype") or ""),
    )


def backfill_plaid_account_keys(engine: Any) -> int:
    """Fill ``account_key`` on Plaid rows that only stored the account in notes.

    Safe to repeat. Rows that do not match a known account are left blank.
    """
    try:
        with engine.begin() as connection:
            accounts = connection.execute(
                text(
                    """
                    SELECT external_account_id, name, official_name, mask, cash_role, subtype
                    FROM plaid_accounts
                    """
                )
            ).fetchall()
            mapping: dict[str, str] = {}
            for row in accounts:
                data = row._mapping
                key = account_key_for_plaid_account(
                    name=str(data.get("name") or ""),
                    official_name=str(data.get("official_name") or ""),
                    mask=str(data.get("mask") or ""),
                    cash_role=str(data.get("cash_role") or ""),
                    subtype=str(data.get("subtype") or ""),
                )
                external_id = str(data.get("external_account_id") or "")
                if key and external_id:
                    mapping[external_id] = key
            if not mapping:
                return 0
            events = connection.execute(
                text(
                    """
                    SELECT id, notes
                    FROM cash_events
                    WHERE source = 'plaid'
                      AND (account_key IS NULL OR account_key = '')
                    """
                )
            ).fetchall()
            updated = 0
            for event in events:
                notes = str(event._mapping.get("notes") or "")
                try:
                    payload = json.loads(notes) if notes.startswith("{") else {}
                except json.JSONDecodeError:
                    payload = {}
                if not isinstance(payload, dict):
                    continue
                key = mapping.get(str(payload.get("account_id") or ""))
                if not key:
                    continue
                connection.execute(
                    text("UPDATE cash_events SET account_key = :key WHERE id = :id"),
                    {"key": key, "id": event._mapping["id"]},
                )
                updated += 1
            return updated
    except Exception:
        logger.error("Plaid account-key backfill skipped (%s)", "unavailable")
        return 0
