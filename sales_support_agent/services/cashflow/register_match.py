"""Account, category, and duplicate-bill rules for the Today register.

These run when the page is drawn. They do not write the ledger.
"""

from __future__ import annotations

import json
import re
from datetime import date
from typing import Any, Mapping, Optional, Sequence

from sales_support_agent.services.cashflow.account_keys import (
    account_key_for_plaid_account,
    normalize_account_key,
)
from sales_support_agent.services.cashflow.categorizer import categorize


def _amounts_within_tolerance(left: int, right: int) -> bool:
    """True when two amounts are within 2% or $1, whichever is greater."""
    left_abs = abs(int(left))
    right_abs = abs(int(right))
    gap = abs(left_abs - right_abs)
    allowance = max(100, int(round(max(left_abs, right_abs) * 0.02)))
    return gap <= allowance

LATE_GRACE_DAYS = 2
MATCH_WINDOW_DAYS = 7

_DISPLAY_CATEGORY = {
    "payroll": "Payroll",
    "software": "Software",
    "utilities": "Building & utilities",
    "rent": "Building & utilities",
    "tax": "Building & utilities",
    "debt": "Debt & loans",
    "credit_card": "Debt & loans",
    "fees": "Fees",
    "supplies": "Supplies",
    "equipment": "Supplies",
    "transfer": "Transfer",
    "owner_draw": "Transfer",
    "revenue": "Income",
    "meals": "Meals",
    "insurance": "Insurance",
    "other": "Other",
    "uncategorized": "Other",
}

_PAYEE_RULES: tuple[tuple[str, str], ...] = (
    (r"\b(payroll|gusto|adp|paychex)\b|\b(anna|lily|courtney)\b", "payroll"),
    (r"\b(aws|render|google|gsuite|anthropic|claude|openai|zapier|plaid|github|slack|hubspot|microsoft|adobe|godaddy)\b|amazon web services", "software"),
    (r"\b(rent|utility|utilities|comcast|questar|enbridge|xfinity)\b|lehi city|rocky mountain|business license", "utilities"),
    (r"\b(fora|loan|autopay)\b|von hill|chase ink|\bciti\b", "debt"),
    (r"\b(fee|fees)\b", "fees"),
    (r"\b(costco|walmart|office depot)\b|(?<!web )amazon(?! web)", "supplies"),
    (r"\b(wise|venmo|paypal|transfer)\b|\ba2a\b", "transfer"),
)

_STOP_TOKENS = {
    "the", "inc", "llc", "com", "www", "payment", "pay", "debit", "card",
    "purchase", "pos", "ach", "bill",
}


def plaid_account_index(accounts: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    """Map a Plaid external account id to a register key."""
    index: dict[str, str] = {}
    for account in accounts:
        external_id = str(account.get("external_account_id") or account.get("account_id") or "")
        key = account_key_for_plaid_account(
            name=str(account.get("name") or ""),
            official_name=str(account.get("official_name") or ""),
            mask=str(account.get("mask") or ""),
            cash_role=str(account.get("cash_role") or ""),
            subtype=str(account.get("subtype") or ""),
        )
        if external_id and key:
            index[external_id] = key
    return index


def _notes(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    text = str(value or "").strip()
    if not text.startswith("{"):
        return {}
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return {}
    return payload if isinstance(payload, dict) else {}


def infer_account_key(
    row: Mapping[str, Any],
    *,
    plaid_accounts: Optional[Mapping[str, str]] = None,
) -> str:
    """Pick MACU, Citi, Chase, Wise, or Cash from a stored key, Plaid id, or last 4."""
    explicit = normalize_account_key(row.get("account_key"))
    if explicit:
        return explicit
    notes = _notes(row.get("notes"))
    external_id = str(notes.get("account_id") or "")
    if external_id and plaid_accounts and external_id in plaid_accounts:
        return plaid_accounts[external_id]
    blob = " ".join(
        str(row.get(field) or "")
        for field in ("name", "vendor_or_customer", "description", "notes", "bank_reference")
    ).lower()
    if "tax" in blob and ("6297" in blob or "macu" in blob):
        return "TAX"
    if "7348" in blob or "chase ink" in blob or re.search(r"\bchase\b", blob):
        return "CHASE"
    if "6352" in blob or re.search(r"\bciti\b", blob):
        return "CITI"
    if "6297" in blob or "macu" in blob:
        return "MACU"
    if "wise" in blob:
        return "WISE"
    if "venmo" in blob or "cash app" in blob:
        return "CASH"
    mask = str(notes.get("mask") or "")
    if mask == "7348":
        return "CHASE"
    if mask == "6352":
        return "CITI"
    if mask == "6297":
        return "TAX" if "tax" in blob else "MACU"
    return ""


def display_category(
    *,
    name: str,
    description: str,
    event_type: str,
    stored: str,
) -> str:
    """A readable category. An outflow is never labeled income."""
    stored_key = str(stored or "").strip().lower().replace("&", "and")
    weak = stored_key in {"", "other", "uncategorized", "uncategorised", "manual_check"}
    text = f"{name} {description}".strip()
    guessed = ""
    if weak or (event_type == "outflow" and stored_key == "revenue"):
        for pattern, category in _PAYEE_RULES:
            if re.search(pattern, text, re.IGNORECASE):
                guessed = category
                break
        if not guessed:
            guessed = categorize(text, event_type=event_type)
    else:
        guessed = stored_key
    if event_type == "outflow" and guessed == "revenue":
        guessed = "transfer" if re.search(r"venmo|paypal", text, re.IGNORECASE) else "other"
    return _DISPLAY_CATEGORY.get(guessed, guessed.replace("_", " ").title() or "Other")


def _compact(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", value.lower())


def _tokens(value: str) -> set[str]:
    words = re.sub(r"[^a-z0-9 ]+", " ", value.lower()).split()
    return {word for word in words if len(word) >= 4 and word not in _STOP_TOKENS}


def payees_similar(planned_name: str, posted_name: str) -> bool:
    """True when two payees are the same bill worded differently."""
    left = _compact(planned_name)
    right = _compact(posted_name)
    if len(left) >= 4 and left in right:
        return True
    if len(right) >= 5 and right in left:
        return True
    shared = _tokens(planned_name) & _tokens(posted_name)
    if shared:
        return True
    pairs = (
        ("aws", "amazonweb"),
        ("gsuite", "google"),
        ("claude", "anthropic"),
        ("utah", "license"),
    )
    for alias, canonical in pairs:
        if (alias in left and canonical in right) or (canonical in left and alias in right):
            return True
    return False


def matching_posted_row(
    planned: Mapping[str, Any],
    posted_rows: Sequence[Mapping[str, Any]],
) -> Optional[Mapping[str, Any]]:
    """A posted charge that is the same bill, or None."""
    planned_day = planned.get("date")
    if not isinstance(planned_day, date):
        return None
    direction = int(planned.get("signed_cents") or 0)
    best: Optional[Mapping[str, Any]] = None
    best_gap: Optional[int] = None
    for posted in posted_rows:
        posted_day = posted.get("date")
        if not isinstance(posted_day, date):
            continue
        gap = abs((posted_day - planned_day).days)
        if gap > MATCH_WINDOW_DAYS:
            continue
        if (direction < 0) != (int(posted.get("signed_cents") or 0) < 0):
            continue
        if not _amounts_within_tolerance(abs(direction), abs(int(posted.get("signed_cents") or 0))):
            continue
        planned_account = str(planned.get("account_key") or "")
        posted_account = str(posted.get("account_key") or "")
        if planned_account and posted_account and planned_account != posted_account:
            continue
        if not payees_similar(str(planned.get("name") or ""), str(posted.get("name") or "")):
            continue
        if best_gap is None or gap < best_gap:
            best = posted
            best_gap = gap
    return best
