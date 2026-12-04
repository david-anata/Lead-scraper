"""Turn the Dec 4 cash-forecast workbook into planned-item payloads.

The workbook is a one-time seed, not a runtime source. Dates in the file are
Excel serials. Amounts are dollars and become signed integer cents.
"""

from __future__ import annotations

import re
import zipfile
import xml.etree.ElementTree as ET
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Optional

_NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
_REL = {"pr": "http://schemas.openxmlformats.org/package/2006/relationships"}


def excel_serial_to_date(value: Any) -> Optional[date]:
    """Convert an Excel date serial to a calendar date. Blank values stay blank."""
    try:
        serial = int(Decimal(str(value)))
    except Exception:
        return None
    if serial < 20_000:
        return None
    return date(1899, 12, 30) + timedelta(days=serial)


def dollars_to_cents(value: Any) -> Optional[int]:
    text = str(value or "").strip().replace(",", "").replace("$", "")
    if not text or text in {"—", "-"}:
        return None
    try:
        return int((Decimal(text) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    except Exception:
        return None


def certainty_for(confidence: str, *, reliable: str, medium: str) -> str:
    """Map the workbook onto certain, likely, or maybe.

    The reliable run (Include in reliable = Yes) counts. Certain stays certain
    and High becomes likely. A row that is only in the looser medium run is
    maybe, so it stays visible and does not move the balance.
    """
    text = confidence.lower()
    if reliable.strip().lower() == "yes":
        if "certain" in text:
            return "certain"
        if "high" in text:
            return "likely"
        if "medium" in text:
            return "likely"
        return "certain"
    if medium.strip().lower() == "yes" or "medium" in text:
        return "maybe"
    return "maybe"


def accounts_for(vendor: str, account_text: str) -> tuple[Optional[str], Optional[str]]:
    """Read the account cell, and notice when a payment is between our own accounts."""
    account_only = account_text.lower()
    blob = f"{vendor} {account_text}".lower()
    account: Optional[str] = None
    counterparty: Optional[str] = None
    if any(token in account_only for token in ("macu", "6297", "8175")):
        account = "MACU"
    if "citi" in account_only or "6352" in account_only:
        if account == "MACU" or "→" in account_text or "->" in account_text:
            counterparty = "CITI"
            account = account or "MACU"
        else:
            account = "CITI"
    if "wise" in account_only:
        if account:
            counterparty = counterparty or "WISE"
        else:
            account = "WISE"
    if "chase" in account_only or "7348" in account_only:
        if account and account != "CHASE":
            counterparty = counterparty or "CHASE"
        else:
            account = "CHASE"
    if "cash" in account_only or "venmo" in account_only:
        if account:
            counterparty = counterparty or "CASH"
        else:
            account = "CASH"
    if "tax" in account_only and account is None:
        account = "TAX"
    if account == "MACU" and "chase" in blob and counterparty is None:
        if any(word in blob for word in ("minimum", "payment", "ink", "autopay")):
            counterparty = "CHASE"
    if account == "MACU" and counterparty is None and any(
        word in blob for word in ("transfer to wise", "wise top-up", "wise top up")
    ):
        counterparty = "WISE"
    return account, counterparty


def _category(vendor: str, type_text: str) -> str:
    blob = f"{vendor} {type_text}".lower()
    if any(word in blob for word in ("payroll", "paycheck", "anna", "lily", "courtney")):
        return "Payroll"
    if "rent" in blob or "boulder" in blob:
        return "Rent"
    if any(word in blob for word in ("loan", "fora", "von", "citi", "chase")):
        return "Debt & loans"
    if "transfer" in blob or "wise" in blob:
        return "Transfer"
    return "Planned"


def _slug(vendor: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", vendor.lower()).strip("-")
    return (slug or "item")[:48]


def _should_skip(vendor: str, type_text: str, amount: Optional[int]) -> bool:
    if not vendor or amount in (None, 0):
        return True
    if vendor.lower().startswith("info"):
        return True
    kind = type_text.lower()
    return any(
        phrase in kind
        for phrase in ("already paid", "starting balance", "on hold", "not forecast")
    )


def item_from_calendar_row(cells: dict[str, str]) -> Optional[dict[str, Any]]:
    """Build one API payload from a Next-30-days row, or None when it is not a forecast item."""
    vendor = str(cells.get("C") or "").strip()
    type_text = str(cells.get("E") or "").strip()
    amount = dollars_to_cents(cells.get("D"))
    if _should_skip(vendor, type_text, amount):
        return None
    when = excel_serial_to_date(cells.get("A"))
    if when is None:
        return None
    account_key, counterparty = accounts_for(vendor, str(cells.get("K") or ""))
    note = str(cells.get("L") or "").strip()
    return {
        "source_id": f"finbot:{_slug(vendor)}:{when.isoformat()}",
        "date": when.isoformat(),
        "payee": vendor[:255],
        "account_key": account_key,
        "counterparty_account_key": counterparty,
        "category": _category(vendor, type_text),
        "amount_cents": amount,
        "certainty": certainty_for(
            str(cells.get("F") or ""),
            reliable=str(cells.get("G") or ""),
            medium=str(cells.get("I") or ""),
        ),
        "origin": "manual",
        "note": note[:2000],
        "status": "planned",
    }


def _workbook_sheets(archive: zipfile.ZipFile) -> dict[str, str]:
    workbook = ET.fromstring(archive.read("xl/workbook.xml"))
    rels = ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
    targets = {}
    for rel in rels.findall("pr:Relationship", _REL):
        target = rel.attrib.get("Target", "").lstrip("/")
        if not target.startswith("xl/"):
            target = "xl/" + target
        targets[rel.attrib.get("Id")] = target
    sheets = {}
    for sheet in workbook.findall(".//m:sheet", _NS):
        name = sheet.attrib.get("name") or ""
        rel_id = sheet.attrib.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")
        path = targets.get(rel_id or "")
        if name and path:
            sheets[name] = path
    return sheets


def _cell_text(cell: ET.Element) -> str:
    inline = cell.find("m:is", _NS)
    if inline is not None:
        return "".join(inline.itertext()).strip()
    value = cell.find("m:v", _NS)
    return "" if value is None or value.text is None else value.text.strip()


def _column_letter(ref: str) -> str:
    return "".join(character for character in ref if character.isalpha())


def load_forecast_items(path: str | Path) -> list[dict[str, Any]]:
    """Read the Next 30 days sheet into planned-item payloads with unique source ids."""
    workbook = Path(path)
    with zipfile.ZipFile(workbook) as archive:
        sheets = _workbook_sheets(archive)
        sheet_path = sheets.get("Next 30 days")
        if sheet_path is None:
            raise ValueError("The workbook has no Next 30 days sheet.")
        root = ET.fromstring(archive.read(sheet_path))
    items: list[dict[str, Any]] = []
    seen: dict[str, int] = {}
    for row in root.findall(".//m:sheetData/m:row", _NS):
        cells = {}
        for cell in row.findall("m:c", _NS):
            cells[_column_letter(cell.attrib.get("r", ""))] = _cell_text(cell)
        item = item_from_calendar_row(cells)
        if item is None:
            continue
        source_id = item["source_id"]
        seen[source_id] = seen.get(source_id, 0) + 1
        if seen[source_id] > 1:
            item["source_id"] = f"{source_id}:{seen[source_id]}"
        items.append(item)
    return items
