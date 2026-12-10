"""Export a Google Doc to PDF for an outside contract.

Uses the same service-account JSON as Building contract drafts. The Doc must
be shared with that account. This does not copy the Building template and it
does not request a Google eSignature.
"""

from __future__ import annotations

import json
import os
import re

from sales_support_agent.services.esign.errors import EsignError
from sales_support_agent.services.esign.pdf import assert_readable_pdf


_DOC_URL = re.compile(r"/document/d/([a-zA-Z0-9_-]+)")
_BARE_ID = re.compile(r"^[a-zA-Z0-9_-]{20,}$")
_DRIVE_EXPORT = "https://www.googleapis.com/drive/v3/files/{file_id}/export"


def parse_google_doc_id(value: str) -> str:
    """Accept a Docs URL or a raw file id."""

    text = (value or "").strip()
    match = _DOC_URL.search(text)
    if match:
        return match.group(1)
    if _BARE_ID.fullmatch(text):
        return text
    raise EsignError("Paste a Google Doc link, or download the Doc as a PDF and upload that file.")


def export_google_doc_pdf(document_id: str) -> bytes:
    """Download one Doc as PDF bytes. Fails closed when Google is not configured."""

    raw = (
        os.getenv("BUILDING_CONTRACT_GOOGLE_SERVICE_ACCOUNT_JSON", "").strip()
        or os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "").strip()
    )
    if not raw:
        raise EsignError(
            "Google Doc export is not configured. In Google Docs use File, Download, "
            "PDF, then upload that file."
        )
    try:
        info = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise EsignError(
            "The Google service-account JSON is not valid. Upload a PDF instead."
        ) from exc
    try:
        from google.auth.transport.requests import AuthorizedSession
        from google.oauth2 import service_account
    except ModuleNotFoundError as exc:  # pragma: no cover - dependency guard
        raise EsignError("Google export is unavailable on this server. Upload a PDF instead.") from exc
    subject = os.getenv("BUILDING_CONTRACT_GOOGLE_SUBJECT", "").strip()
    from sales_support_agent.integrations.building_google_docs import SCOPES

    credentials = service_account.Credentials.from_service_account_info(
        info,
        scopes=list(SCOPES),
    )
    if subject:
        credentials = credentials.with_subject(subject)
    session = AuthorizedSession(credentials)
    response = session.get(
        _DRIVE_EXPORT.format(file_id=document_id),
        params={"mimeType": "application/pdf"},
        timeout=40,
    )
    if response.status_code >= 400:
        email = str(info.get("client_email") or "the service account")
        raise EsignError(
            f"Google refused the PDF export ({response.status_code}). "
            f"Share the Doc with {email} as a viewer, or upload a PDF."
        )
    data = response.content or b""
    try:
        assert_readable_pdf(data)
    except EsignError as exc:
        raise EsignError(
            "Google did not return a readable PDF. Download the Doc as a PDF and upload that file."
        ) from exc
    return data
