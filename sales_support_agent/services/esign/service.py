"""Create, send, sign, countersign, and amend click-to-sign agreements.

The document fingerprint is the SHA-256 of the PDF bytes shown to the signer.
The audit certificate is appended only after Anata countersigns, and it is not
part of that fingerprint. Email failure never pretends the link was delivered.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from uuid import uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import inspect, select
from sqlalchemy.orm import Session

from sales_support_agent.integrations.resend import ResendClient
from sales_support_agent.models.entities import (
    BuildingAuditEvent,
    BuildingReservation,
    BuildingTenantDirectoryContact,
)
from sales_support_agent.models.esign import (
    EsignAgreement,
    EsignDocument,
    EsignEvent,
    EsignLink,
)
from sales_support_agent.services.building_sender import building_cc, building_from_address
from sales_support_agent.services.esign.errors import EsignError
from sales_support_agent.services.esign.google_export import (
    export_google_doc_pdf,
    parse_google_doc_id,
)
from sales_support_agent.services.esign.pdf import (
    append_pdf,
    assert_readable_pdf,
    build_text_pdf,
)
from sales_support_agent.services.esign.templates import (
    CONSENT_TEXT,
    CONSENT_VERSION,
    OFFERINGS,
    TEMPLATES,
    amendment_starter,
    fill_party_tokens,
    template_or_default,
)


LINK_TTL = timedelta(days=14)
MOUNTAIN = ZoneInfo("America/Denver")
STATUS_LABELS = {
    "out_for_signature": "Waiting for signer",
    "awaiting_countersignature": "Waiting for Anata",
    "completed": "Completed",
    "voided": "Voided",
    "declined": "Declined",
    "expired": "Expired",
}
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_OPEN_STATUSES = {"out_for_signature", "awaiting_countersignature"}


def storage_ready(session: Session) -> bool:
    """True when this database already has the click-to-sign tables."""

    bind = session.get_bind()
    if bind is None:
        return False
    return inspect(bind).has_table(EsignAgreement.__tablename__)


def countersigner_defaults() -> tuple[str, str]:
    """David countersigns unless an environment override names someone else."""

    name = os.getenv("ESIGN_COUNTERSIGNER_NAME", "").strip() or "David"
    email = os.getenv("ESIGN_COUNTERSIGNER_EMAIL", "").strip().lower() or "david@anatainc.com"
    return name, email


def list_agreements(session: Session) -> list[dict[str, Any]]:
    rows = session.scalars(
        select(EsignAgreement).order_by(EsignAgreement.created_at.desc())
    ).all()
    return [_summary(row) for row in rows]


def packets_for_record(session: Session, kind: str, record_id: str) -> list[dict[str, Any]]:
    """Agreements attached to one booking or tenant. Empty when storage is absent."""

    if not record_id or not storage_ready(session):
        return []
    rows = session.scalars(
        select(EsignAgreement)
        .where(
            EsignAgreement.related_kind == kind,
            EsignAgreement.related_id == record_id,
        )
        .order_by(EsignAgreement.created_at.desc())
    ).all()
    return [_summary(row) for row in rows]


def send_template(
    session: Session,
    settings: Any,
    *,
    template_key: str,
    title: str,
    body: str,
    signer_name: str,
    signer_email: str,
    countersigner_name: str,
    countersigner_email: str,
    related_kind: str,
    related_id: str,
    acknowledge_placeholders: str,
    actor: str,
    base_url: str,
    parent: Optional[EsignAgreement] = None,
) -> dict[str, Any]:
    """Freeze a text agreement and email the signer a private link."""

    starter = template_or_default(template_key) if parent is None else None
    offering = parent.offering if parent is not None else str((starter or TEMPLATES["arena_event"])["offering"])
    signer_name = _clean_name(signer_name, label="signer")
    signer_email = _clean_email(signer_email)
    countersigner_name = _clean_name(countersigner_name, label="Anata signer")
    countersigner_email = _clean_email(countersigner_email)
    if signer_email == countersigner_email:
        raise EsignError("The signer and the Anata countersigner need different email addresses.")
    text = fill_party_tokens(
        body.strip(),
        signer_name=signer_name,
        signer_email=signer_email,
        countersigner_name=countersigner_name,
        countersigner_email=countersigner_email,
    )
    if len(text) < 40:
        raise EsignError("Write the agreement text before sending it.")
    if "PLACEHOLDER" in text.upper() and acknowledge_placeholders != "yes":
        raise EsignError(
            "This copy still says PLACEHOLDER. Replace those terms, or check the box "
            "that you are sending the placeholders on purpose."
        )
    if title.strip():
        document_title = title.strip()
    elif parent is not None:
        document_title = parent.title
    else:
        document_title = str((starter or TEMPLATES["arena_event"])["title"])
    pdf = build_text_pdf(document_title[:180], text)
    assert_readable_pdf(pdf)
    return _create_and_notify(
        session,
        settings,
        pdf=pdf,
        filename="agreement.pdf",
        title=document_title[:255],
        offering=offering,
        source="amendment" if parent else "template",
        template_key="" if parent else (template_key if template_key in TEMPLATES else "arena_event"),
        signer_name=signer_name,
        signer_email=signer_email,
        countersigner_name=countersigner_name,
        countersigner_email=countersigner_email,
        related_kind=related_kind,
        related_id=related_id,
        actor=actor,
        base_url=base_url,
        parent=parent,
    )


def send_pdf(
    session: Session,
    settings: Any,
    *,
    pdf: bytes,
    filename: str,
    title: str,
    offering: str,
    signer_name: str,
    signer_email: str,
    countersigner_name: str,
    countersigner_email: str,
    related_kind: str,
    related_id: str,
    actor: str,
    base_url: str,
    source: str = "pdf_upload",
) -> dict[str, Any]:
    """Send an uploaded or exported PDF without changing its bytes."""

    assert_readable_pdf(pdf)
    if offering not in OFFERINGS:
        raise EsignError("Choose which Anata offering this agreement is for.")
    if not title.strip():
        raise EsignError("Name the agreement so both parties can recognize it.")
    return _create_and_notify(
        session,
        settings,
        pdf=pdf,
        filename=(filename or "contract.pdf")[:255],
        title=title.strip()[:255],
        offering=offering,
        source=source,
        template_key="",
        signer_name=_clean_name(signer_name, label="signer"),
        signer_email=_clean_email(signer_email),
        countersigner_name=_clean_name(countersigner_name, label="Anata signer"),
        countersigner_email=_clean_email(countersigner_email),
        related_kind=related_kind,
        related_id=related_id,
        actor=actor,
        base_url=base_url,
        parent=None,
    )


def send_google_doc(
    session: Session,
    settings: Any,
    *,
    document_url: str,
    title: str,
    offering: str,
    signer_name: str,
    signer_email: str,
    countersigner_name: str,
    countersigner_email: str,
    related_kind: str,
    related_id: str,
    actor: str,
    base_url: str,
) -> dict[str, Any]:
    """Export a Google Doc to PDF, then send that exact export."""

    document_id = parse_google_doc_id(document_url)
    pdf = export_google_doc_pdf(document_id)
    result = send_pdf(
        session,
        settings,
        pdf=pdf,
        filename=f"{document_id}.pdf",
        title=title,
        offering=offering,
        signer_name=signer_name,
        signer_email=signer_email,
        countersigner_name=countersigner_name,
        countersigner_email=countersigner_email,
        related_kind=related_kind,
        related_id=related_id,
        actor=actor,
        base_url=base_url,
        source="google_doc",
    )
    result["google_document_id"] = document_id
    return result


def send_amendment(
    session: Session,
    settings: Any,
    *,
    parent_id: str,
    title: str,
    body: str,
    signer_name: str,
    signer_email: str,
    countersigner_name: str,
    countersigner_email: str,
    acknowledge_placeholders: str,
    actor: str,
    base_url: str,
) -> dict[str, Any]:
    """Add an amendment to a completed agreement and send it through the same flow."""

    parent = session.get(EsignAgreement, parent_id)
    if parent is None:
        raise EsignError("That agreement was not found.")
    if parent.status != "completed":
        raise EsignError("An amendment can be added after the agreement is fully signed.")
    return send_template(
        session,
        settings,
        template_key=parent.template_key or "arena_event",
        title=title,
        body=body,
        signer_name=signer_name or parent.signer_name,
        signer_email=signer_email or parent.signer_email,
        countersigner_name=countersigner_name or parent.countersigner_name,
        countersigner_email=countersigner_email or parent.countersigner_email,
        related_kind=parent.related_kind,
        related_id=parent.related_id,
        acknowledge_placeholders=acknowledge_placeholders,
        actor=actor,
        base_url=base_url,
        parent=parent,
    )


def agreement_detail(session: Session, agreement_id: str) -> dict[str, Any]:
    row = session.get(EsignAgreement, agreement_id)
    if row is None:
        raise EsignError("That agreement was not found.")
    root_id = row.root_agreement_id or row.id
    family = session.scalars(
        select(EsignAgreement)
        .where(EsignAgreement.root_agreement_id == root_id)
        .order_by(EsignAgreement.created_at)
    ).all()
    events = session.scalars(
        select(EsignEvent)
        .where(EsignEvent.agreement_id == row.id)
        .order_by(EsignEvent.occurred_at, EsignEvent.id)
    ).all()
    links = session.scalars(
        select(EsignLink)
        .where(EsignLink.agreement_id == row.id)
        .order_by(EsignLink.created_at.desc())
    ).all()
    summary = _summary(row)
    summary.update({
        "family": [_summary(item) for item in family],
        "events": [_event_view(item) for item in events],
        "signer_link": _open_link(links, "signer"),
        "countersigner_link": _open_link(links, "countersigner"),
        "preview_text": _preview_text(session, row.id),
        "amendment_starter": amendment_starter(
            number=_next_amendment_number(session, row),
            parent_title=row.title,
            parent_id=row.id,
            parent_hash=row.document_sha256,
        ) if row.status == "completed" else "",
        "has_signed_pdf": bool(row.signed_pdf_sha256),
    })
    return summary


def document_bytes(session: Session, agreement_id: str, *, signed: bool) -> tuple[bytes, str]:
    row = session.get(EsignAgreement, agreement_id)
    document = session.get(EsignDocument, agreement_id)
    if row is None or document is None:
        raise EsignError("That agreement was not found.")
    if signed:
        if not document.signed_pdf:
            raise EsignError("The signed PDF is not ready until Anata countersigns.")
        return bytes(document.signed_pdf), _filename(row.title, signed=True)
    return bytes(document.unsigned_pdf), _filename(row.title, signed=False)


def void_agreement(session: Session, agreement_id: str, *, confirmation: str, actor: str) -> None:
    row = session.get(EsignAgreement, agreement_id)
    if row is None:
        raise EsignError("That agreement was not found.")
    expected = f"VOID {row.id}"
    if confirmation.strip() != expected:
        raise EsignError(f"Type {expected} to void this agreement.")
    if row.status == "completed":
        raise EsignError("A completed agreement stays in the history. Add an amendment to change it.")
    if row.status == "voided":
        return
    now = _now()
    row.status = "voided"
    row.voided_at = now
    row.updated_at = now
    _revoke_role(session, row.id, "signer", now)
    _revoke_role(session, row.id, "countersigner", now)
    _add_event(
        session,
        agreement=row,
        event_type="voided",
        role="staff",
        actor_name=actor,
        actor_email=actor,
        now=now,
        details="Staff voided the agreement before it was fully signed.",
    )


def resend_link(
    session: Session,
    settings: Any,
    agreement_id: str,
    *,
    role: str,
    actor: str,
    base_url: str,
) -> dict[str, Any]:
    """Revoke the open link for one role and email a fresh one."""

    if role not in {"signer", "countersigner"}:
        raise EsignError("Choose the signer link or the Anata countersign link.")
    row = session.get(EsignAgreement, agreement_id)
    if row is None:
        raise EsignError("That agreement was not found.")
    if role == "signer" and row.status == "expired":
        row.status = "out_for_signature"
    elif role == "signer" and row.status != "out_for_signature":
        raise EsignError("The signer already finished this step.")
    if role == "countersigner" and row.status != "awaiting_countersignature":
        raise EsignError("Anata countersigns after the other party signs.")
    now = _now()
    _revoke_role(session, row.id, role, now)
    link = _issue_link(session, row, role, now)
    url = _sign_url(base_url, link.token)
    sent, error = _email_link(settings, agreement=row, role=role, url=url, expires_at=link.expires_at)
    _email_event(session, row, role=role, sent=sent, error=error, now=now, purpose="resend")
    row.expires_at = link.expires_at
    row.updated_at = now
    return {"url": url, "email_sent": sent, "email_error": error}


def resend_completed_pdf(session: Session, settings: Any, agreement_id: str) -> dict[str, Any]:
    row = session.get(EsignAgreement, agreement_id)
    document = session.get(EsignDocument, agreement_id)
    if row is None or document is None or not document.signed_pdf:
        raise EsignError("The signed PDF is not ready yet.")
    sent, error = _email_completed(settings, agreement=row, pdf=bytes(document.signed_pdf))
    _email_event(
        session,
        row,
        role="system",
        sent=sent,
        error=error,
        now=_now(),
        purpose="completed_pdf",
    )
    return {"email_sent": sent, "email_error": error}


def resolve_public(session: Session, raw_token: str) -> tuple[EsignLink, EsignAgreement]:
    token = (raw_token or "").strip()
    if not token:
        raise EsignError("This signing link is not valid.")
    link = session.scalars(
        select(EsignLink).where(EsignLink.token_hash == _token_hash(token))
    ).first()
    if link is None or link.token != token:
        raise EsignError("This signing link is not valid.")
    agreement = session.get(EsignAgreement, link.agreement_id)
    if agreement is None:
        raise EsignError("This signing link is not valid.")
    if link.revoked_at is not None:
        raise EsignError("This signing link has been replaced. Use the newest email from Anata.")
    now = _now()
    if _aware(link.expires_at) < now and not _role_finished(agreement, link.role):
        if agreement.status == "out_for_signature" and link.role == "signer":
            agreement.status = "expired"
            agreement.updated_at = now
            _add_event(
                session,
                agreement=agreement,
                event_type="link_expired",
                role=link.role,
                now=now,
                details="The signer link expired before anyone signed.",
            )
            # The caller treats expiry as an error and would roll the session
            # back. Commit the closed state first so the agreement stays expired.
            session.commit()
        raise EsignError("This link has expired. Ask Anata to send a new one.")
    if agreement.status in {"voided", "declined"}:
        raise EsignError("This agreement is no longer open for signature.")
    return link, agreement


def public_view(session: Session, raw_token: str, *, ip_address: str, forwarded_for: str, user_agent: str) -> dict[str, Any]:
    link, agreement = resolve_public(session, raw_token)
    now = _now()
    recent = session.scalars(
        select(EsignEvent)
        .where(
            EsignEvent.agreement_id == agreement.id,
            EsignEvent.event_type == "viewed",
            EsignEvent.role == link.role,
        )
        .order_by(EsignEvent.occurred_at.desc())
    ).first()
    if recent is None or _aware(recent.occurred_at) < now - timedelta(minutes=2):
        _add_event(
            session,
            agreement=agreement,
            event_type="viewed",
            role=link.role,
            ip_address=ip_address,
            forwarded_for=forwarded_for,
            user_agent=user_agent,
            now=now,
        )
    link.last_viewed_at = now
    signer_event = _latest_role_event(session, agreement.id, "signed", "signer")
    return {
        "token": raw_token,
        "role": link.role,
        "title": agreement.title,
        "offering_label": OFFERINGS.get(agreement.offering, agreement.offering),
        "status": agreement.status,
        "status_label": STATUS_LABELS.get(agreement.status, agreement.status),
        "expires_at": link.expires_at,
        "document_sha256": agreement.document_sha256,
        "contains_placeholder": _document_has_placeholder(session, agreement.id),
        "preview_text": _preview_text(session, agreement.id),
        "consent_text": CONSENT_TEXT,
        "consent_version": CONSENT_VERSION,
        "invited_name": agreement.signer_name if link.role == "signer" else agreement.countersigner_name,
        "invited_email": agreement.signer_email if link.role == "signer" else agreement.countersigner_email,
        "already_signed": _role_finished(agreement, link.role),
        "signer_typed_name": agreement.signer_typed_name,
        "signer_signed_at": agreement.signer_signed_at,
        "signer_email": agreement.signer_email,
        "completed": agreement.status == "completed",
        "has_signed_pdf": bool(agreement.signed_pdf_sha256),
        "signer_event": _event_view(signer_event) if signer_event else None,
        "kind": agreement.kind,
        "amendment_number": agreement.amendment_number,
    }


def apply_signature(
    session: Session,
    settings: Any,
    raw_token: str,
    *,
    typed_name: str,
    typed_email: str,
    consent: str,
    base_url: str,
    ip_address: str,
    forwarded_for: str,
    user_agent: str,
) -> dict[str, Any]:
    """Record consent and a typed signature when the PDF bytes still match."""

    link, agreement = resolve_public(session, raw_token)
    if _role_finished(agreement, link.role):
        return {"already_signed": True, "completed": agreement.status == "completed"}
    if link.role == "signer" and agreement.status != "out_for_signature":
        raise EsignError("This agreement is not waiting for that signature.")
    if link.role == "countersigner" and agreement.status != "awaiting_countersignature":
        raise EsignError("Anata countersigns after the other party signs.")
    if consent != "yes":
        raise EsignError("Check the box to record that you agree to sign electronically.")
    invited = agreement.signer_email if link.role == "signer" else agreement.countersigner_email
    email = _clean_email(typed_email)
    if email != invited:
        raise EsignError("Type the email address this agreement was sent to.")
    name = _clean_name(typed_name, label="legal name")
    document = session.get(EsignDocument, agreement.id)
    if document is None:
        raise EsignError("The agreement PDF is missing. Ask Anata to send it again.")
    digest = hashlib.sha256(bytes(document.unsigned_pdf)).hexdigest()
    if not hmac.compare_digest(digest, agreement.document_sha256):
        raise EsignError(
            "This document no longer matches the copy that was sent. Ask Anata to send a new link."
        )
    now = _now()
    _add_event(
        session,
        agreement=agreement,
        event_type="consented",
        role=link.role,
        actor_name=name,
        actor_email=email,
        ip_address=ip_address,
        forwarded_for=forwarded_for,
        user_agent=user_agent,
        typed_name=name,
        consent_text=CONSENT_TEXT,
        now=now,
        details=CONSENT_VERSION,
    )
    _add_event(
        session,
        agreement=agreement,
        event_type="countersigned" if link.role == "countersigner" else "signed",
        role=link.role,
        actor_name=name,
        actor_email=email,
        ip_address=ip_address,
        forwarded_for=forwarded_for,
        user_agent=user_agent,
        typed_name=name,
        consent_text=CONSENT_TEXT,
        now=now,
        details=CONSENT_VERSION,
    )
    if link.role == "signer":
        agreement.signer_typed_name = name
        agreement.signer_signed_at = now
        agreement.status = "awaiting_countersignature"
        agreement.updated_at = now
        _revoke_role(session, agreement.id, "countersigner", now)
        countersign = _issue_link(session, agreement, "countersigner", now)
        url = _sign_url(base_url, countersign.token)
        sent, error = _email_link(
            settings,
            agreement=agreement,
            role="countersigner",
            url=url,
            expires_at=countersign.expires_at,
        )
        _email_event(
            session,
            agreement,
            role="countersigner",
            sent=sent,
            error=error,
            now=now,
            purpose="countersign_request",
        )
        agreement.expires_at = countersign.expires_at
        return {"already_signed": False, "completed": False, "email_sent": sent}
    agreement.countersigner_typed_name = name
    agreement.countersigned_at = now
    agreement.status = "completed"
    agreement.completed_at = now
    agreement.updated_at = now
    packet = _signed_packet(session, agreement, document)
    document.signed_pdf = packet
    agreement.signed_pdf_sha256 = hashlib.sha256(packet).hexdigest()
    _attach_to_record(session, agreement, now)
    sent, error = _email_completed(settings, agreement=agreement, pdf=packet)
    _email_event(
        session,
        agreement,
        role="system",
        sent=sent,
        error=error,
        now=now,
        purpose="completed_pdf",
    )
    _add_event(
        session,
        agreement=agreement,
        event_type="completed",
        role="system",
        now=now,
        details=agreement.signed_pdf_sha256,
    )
    return {"already_signed": False, "completed": True, "email_sent": sent}


def decline_signature(
    session: Session,
    raw_token: str,
    *,
    typed_email: str,
    ip_address: str,
    forwarded_for: str,
    user_agent: str,
) -> None:
    link, agreement = resolve_public(session, raw_token)
    if link.role != "signer" or agreement.status != "out_for_signature":
        raise EsignError("This agreement is not waiting for a signature to decline.")
    email = _clean_email(typed_email)
    if email != agreement.signer_email:
        raise EsignError("Type the email address this agreement was sent to.")
    now = _now()
    agreement.status = "declined"
    agreement.updated_at = now
    _revoke_role(session, agreement.id, "signer", now)
    _add_event(
        session,
        agreement=agreement,
        event_type="declined",
        role="signer",
        actor_email=email,
        ip_address=ip_address,
        forwarded_for=forwarded_for,
        user_agent=user_agent,
        now=now,
        details="The signer declined to sign electronically.",
    )


def public_pdf(session: Session, raw_token: str) -> tuple[bytes, str, bool]:
    link, agreement = resolve_public(session, raw_token)
    document = session.get(EsignDocument, agreement.id)
    if document is None:
        raise EsignError("The agreement PDF is missing.")
    if agreement.status == "completed" and document.signed_pdf and _role_finished(agreement, link.role):
        return bytes(document.signed_pdf), _filename(agreement.title, signed=True), True
    digest = hashlib.sha256(bytes(document.unsigned_pdf)).hexdigest()
    if not hmac.compare_digest(digest, agreement.document_sha256):
        raise EsignError("This document no longer matches the copy that was sent.")
    return bytes(document.unsigned_pdf), _filename(agreement.title, signed=False), False


def client_address(headers: Any, client_host: str) -> tuple[str, str]:
    """Return the client IP and the raw forwarded-for chain."""

    forwarded = str(headers.get("x-forwarded-for") or "").strip()
    connecting = str(headers.get("cf-connecting-ip") or "").strip()
    if connecting:
        ip = connecting
    elif forwarded:
        ip = forwarded.split(",")[0].strip()
    else:
        ip = client_host or ""
    return ip[:64], forwarded[:255]


def _create_and_notify(
    session: Session,
    settings: Any,
    *,
    pdf: bytes,
    filename: str,
    title: str,
    offering: str,
    source: str,
    template_key: str,
    signer_name: str,
    signer_email: str,
    countersigner_name: str,
    countersigner_email: str,
    related_kind: str,
    related_id: str,
    actor: str,
    base_url: str,
    parent: Optional[EsignAgreement],
) -> dict[str, Any]:
    if signer_email == countersigner_email:
        raise EsignError("The signer and the Anata countersigner need different email addresses.")
    kind, record_id, label = _related_record(session, related_kind, related_id)
    now = _now()
    agreement_id = _new_id("esign")
    if parent is None:
        root_id = agreement_id
        amendment_number = 0
        record_kind = "original"
        parent_id = ""
    else:
        root_id = parent.root_agreement_id or parent.id
        amendment_number = _next_amendment_number(session, parent)
        record_kind = "amendment"
        parent_id = parent.id
        if not title.lower().startswith("amendment"):
            title = f"Amendment {amendment_number} — {title}"[:255]
    digest = hashlib.sha256(pdf).hexdigest()
    agreement = EsignAgreement(
        id=agreement_id,
        root_agreement_id=root_id,
        parent_agreement_id=parent_id,
        amendment_number=amendment_number,
        kind=record_kind,
        title=title,
        offering=offering,
        source=source,
        template_key=template_key,
        status="out_for_signature",
        signer_name=signer_name,
        signer_email=signer_email,
        countersigner_name=countersigner_name,
        countersigner_email=countersigner_email,
        related_kind=kind,
        related_id=record_id,
        related_label=label,
        document_sha256=digest,
        consent_version=CONSENT_VERSION,
        sent_at=now,
        created_by=actor,
        created_at=now,
        updated_at=now,
    )
    session.add(agreement)
    session.add(EsignDocument(
        agreement_id=agreement_id,
        source_filename=filename,
        unsigned_pdf=pdf,
        created_at=now,
    ))
    session.flush()
    link = _issue_link(session, agreement, "signer", now)
    agreement.expires_at = link.expires_at
    _add_event(
        session,
        agreement=agreement,
        event_type="created",
        role="staff",
        actor_name=actor,
        actor_email=actor,
        now=now,
        details=f"{source} {offering}".strip(),
    )
    url = _sign_url(base_url, link.token)
    sent, error = _email_link(settings, agreement=agreement, role="signer", url=url, expires_at=link.expires_at)
    _email_event(session, agreement, role="signer", sent=sent, error=error, now=now, purpose="signer_request")
    _add_event(
        session,
        agreement=agreement,
        event_type="sent",
        role="staff",
        actor_email=actor,
        now=now,
        details="Signer link issued.",
    )
    return {
        "agreement_id": agreement.id,
        "signer_url": url,
        "email_sent": sent,
        "email_error": error,
        "document_sha256": digest,
    }


def _related_record(session: Session, kind: str, record_id: str) -> tuple[str, str, str]:
    kind = (kind or "none").strip() or "none"
    record_id = (record_id or "").strip()
    if kind == "none" or not record_id:
        return "none", "", ""
    if kind == "reservation":
        row = session.get(BuildingReservation, record_id)
        if row is None:
            raise EsignError(
                "No booking exists with that id. Open the booking and copy its id, or choose no record."
            )
        return "reservation", row.id, f"Booking {row.id}"
    if kind == "tenant":
        row = session.get(BuildingTenantDirectoryContact, record_id)
        if row is None:
            raise EsignError(
                "No tenant contact exists with that id. Open Tenants and copy the contact id, or choose no record."
            )
        label = row.full_name or row.company_name or row.email
        return "tenant", row.id, f"Tenant {label}"
    raise EsignError("Choose a booking, a tenant, or no record.")


def _signed_packet(session: Session, agreement: EsignAgreement, document: EsignDocument) -> bytes:
    events = session.scalars(
        select(EsignEvent)
        .where(EsignEvent.agreement_id == agreement.id)
        .order_by(EsignEvent.occurred_at, EsignEvent.id)
    ).all()
    lines = [
        "Electronic signature record",
        "",
        "This certificate was added after the parties signed. It is not part of the",
        "document fingerprint. The fingerprint is the SHA-256 of the PDF each party",
        "reviewed before signing.",
        "",
        f"Agreement: {agreement.title}",
        f"Agreement id: {agreement.id}",
        f"Kind: {agreement.kind}"
        + (f" {agreement.amendment_number}" if agreement.amendment_number else ""),
        f"Offering: {OFFERINGS.get(agreement.offering, agreement.offering)}",
        f"Document SHA-256: {agreement.document_sha256}",
        "",
        f"Signer typed name: {agreement.signer_typed_name}",
        f"Signer email: {agreement.signer_email}",
        f"Signer signed at: {format_stamp(agreement.signer_signed_at)}",
        f"Anata signer typed name: {agreement.countersigner_typed_name}",
        f"Anata signer email: {agreement.countersigner_email}",
        f"Anata countersigned at: {format_stamp(agreement.countersigned_at)}",
        "",
        "Consent text recorded with each signature:",
        CONSENT_TEXT,
        "",
        "Audit trail",
    ]
    for event in events:
        if event.event_type == "completed":
            continue
        bits = [
            format_stamp(event.occurred_at),
            event.event_type,
            event.role,
        ]
        if event.actor_email:
            bits.append(event.actor_email)
        if event.typed_name:
            bits.append(f"typed {event.typed_name}")
        if event.ip_address:
            bits.append(f"ip {event.ip_address}")
        if event.user_agent:
            bits.append(f"ua {event.user_agent[:180]}")
        if event.document_sha256:
            bits.append(f"sha256 {event.document_sha256}")
        lines.append(" | ".join(bits))
    certificate = build_text_pdf("Electronic signature record", "\n".join(lines))
    return append_pdf(bytes(document.unsigned_pdf), certificate)


def _attach_to_record(session: Session, agreement: EsignAgreement, now: datetime) -> None:
    if agreement.related_kind not in {"reservation", "tenant"} or not agreement.related_id:
        _add_event(
            session,
            agreement=agreement,
            event_type="attachment_skipped",
            role="system",
            now=now,
            details="No booking or tenant was selected.",
        )
        return
    if agreement.related_kind == "reservation":
        record = session.get(BuildingReservation, agreement.related_id)
        entity_type = "reservation"
    else:
        record = session.get(BuildingTenantDirectoryContact, agreement.related_id)
        entity_type = "tenant_directory_contact"
    if record is None:
        _add_event(
            session,
            agreement=agreement,
            event_type="attachment_missing",
            role="system",
            now=now,
            details="The linked record was not found when the PDF was completed.",
        )
        return
    session.add(BuildingAuditEvent(
        entity_type=entity_type,
        entity_id=agreement.related_id,
        action="esign_packet_attached",
        actor=agreement.countersigner_email or "esign",
        before_json={},
        after_json={
            "agreement_id": agreement.id,
            "title": agreement.title,
            "kind": agreement.kind,
            "document_sha256": agreement.document_sha256,
            "signed_pdf_sha256": agreement.signed_pdf_sha256,
            "download_path": f"/admin/building/click-to-sign/{agreement.id}/signed.pdf",
            "provider_write": False,
        },
        created_at=now,
    ))
    _add_event(
        session,
        agreement=agreement,
        event_type="attached",
        role="system",
        now=now,
        details=f"{entity_type} {agreement.related_id}",
    )


def _email_link(settings: Any, *, agreement: EsignAgreement, role: str, url: str, expires_at: datetime) -> tuple[bool, str]:
    if role == "signer":
        to = agreement.signer_email
        subject = f"Please sign: {agreement.title}"
        text = (
            f"{agreement.signer_name},\n\n"
            "Anata prepared an agreement for you to review and sign electronically.\n\n"
            f"{agreement.title}\n\n"
            "Open this private link. It expires "
            f"{format_stamp(expires_at)}.\n\n"
            f"{url}\n\n"
            "You will review the PDF, type your name, and check a box that you agree "
            "to sign electronically. Nothing is signed until you do that.\n\n"
            "If you were not expecting this, ignore this email.\n\n"
            "Anata\nbuilding@anatainc.com\n"
        )
    else:
        to = agreement.countersigner_email
        subject = f"Countersign for Anata: {agreement.title}"
        text = (
            f"{agreement.countersigner_name},\n\n"
            f"{agreement.signer_typed_name or agreement.signer_name} signed \"{agreement.title}\". "
            "Countersign for Anata on this private link.\n\n"
            f"{url}\n\n"
            "The link expires "
            f"{format_stamp(expires_at)}. After you countersign, both parties receive the signed PDF.\n"
        )
    return _send(
        settings,
        to=[to],
        subject=subject,
        text=text,
        idempotency_key=f"esign-link-{agreement.id}-{role}-{_token_hash(url)[:16]}",
        cc=(),
    )


def _email_completed(settings: Any, *, agreement: EsignAgreement, pdf: bytes) -> tuple[bool, str]:
    recipients = [agreement.signer_email, agreement.countersigner_email]
    text = (
        f"The agreement \"{agreement.title}\" is signed by both parties. "
        "The signed PDF is attached. It includes an audit page with the document "
        "fingerprint, the times, and the consent each person recorded.\n\n"
        f"Agreement id: {agreement.id}\n"
        f"Document SHA-256: {agreement.document_sha256}\n"
        f"Signed PDF SHA-256: {agreement.signed_pdf_sha256}\n"
    )
    return _send(
        settings,
        to=recipients,
        subject=f"Signed agreement: {agreement.title}",
        text=text,
        idempotency_key=f"esign-complete-{agreement.id}-{agreement.signed_pdf_sha256[:12]}",
        cc=building_cc(exclude=recipients),
        attachments=[{"filename": _filename(agreement.title, signed=True), "content": pdf}],
    )


def _send(
    settings: Any,
    *,
    to: list[str],
    subject: str,
    text: str,
    idempotency_key: str,
    cc: Any,
    attachments: Optional[list[dict[str, Any]]] = None,
) -> tuple[bool, str]:
    client = ResendClient(settings)
    sender = building_from_address()
    if not client.is_configured(from_address=sender):
        return False, "Email is not configured, so the link is on the agreement page to copy."
    try:
        client.send_message(
            to=to,
            subject=subject,
            text=text,
            reply_to=sender,
            from_address=sender,
            cc=cc,
            attachments=attachments,
            idempotency_key=idempotency_key[:200],
        )
    except Exception as exc:
        return False, str(exc)[:500]
    return True, ""


def _email_event(
    session: Session,
    agreement: EsignAgreement,
    *,
    role: str,
    sent: bool,
    error: str,
    now: datetime,
    purpose: str,
) -> None:
    _add_event(
        session,
        agreement=agreement,
        event_type="email_sent" if sent else "email_failed",
        role=role,
        now=now,
        details=purpose if sent else f"{purpose}: {error}"[:1000],
    )


def _issue_link(session: Session, agreement: EsignAgreement, role: str, now: datetime) -> EsignLink:
    from secrets import token_urlsafe

    raw = token_urlsafe(32)
    link = EsignLink(
        id=_new_id("esign_lnk"),
        agreement_id=agreement.id,
        role=role,
        token_hash=_token_hash(raw),
        token=raw,
        expires_at=now + LINK_TTL,
        created_at=now,
    )
    session.add(link)
    session.flush()
    return link


def _revoke_role(session: Session, agreement_id: str, role: str, now: datetime) -> None:
    links = session.scalars(
        select(EsignLink).where(
            EsignLink.agreement_id == agreement_id,
            EsignLink.role == role,
            EsignLink.revoked_at.is_(None),
        )
    ).all()
    for link in links:
        link.revoked_at = now


def _add_event(
    session: Session,
    *,
    agreement: EsignAgreement,
    event_type: str,
    role: str,
    now: datetime,
    actor_name: str = "",
    actor_email: str = "",
    ip_address: str = "",
    forwarded_for: str = "",
    user_agent: str = "",
    typed_name: str = "",
    consent_text: str = "",
    details: str = "",
) -> None:
    session.add(EsignEvent(
        id=_new_id("esign_evt"),
        agreement_id=agreement.id,
        event_type=event_type,
        role=role,
        actor_name=actor_name[:255],
        actor_email=actor_email[:320],
        ip_address=ip_address[:64],
        forwarded_for=forwarded_for[:255],
        user_agent=user_agent[:2000],
        document_sha256=agreement.document_sha256,
        consent_text=consent_text,
        typed_name=typed_name[:255],
        details=details[:2000],
        occurred_at=now,
    ))


def _latest_role_event(session: Session, agreement_id: str, event_type: str, role: str) -> Optional[EsignEvent]:
    return session.scalars(
        select(EsignEvent)
        .where(
            EsignEvent.agreement_id == agreement_id,
            EsignEvent.event_type == event_type,
            EsignEvent.role == role,
        )
        .order_by(EsignEvent.occurred_at.desc())
    ).first()


def _preview_text(session: Session, agreement_id: str) -> str:
    """Readable text of the PDF the signer reviews. Empty when the file has none."""

    document = session.get(EsignDocument, agreement_id)
    if document is None:
        return ""
    try:
        from io import BytesIO
        from pypdf import PdfReader

        reader = PdfReader(BytesIO(bytes(document.unsigned_pdf)))
        text = "\n".join(page.extract_text() or "" for page in reader.pages)
    except Exception:
        return ""
    return text.strip()[:20000]


def _document_has_placeholder(session: Session, agreement_id: str) -> bool:
    document = session.get(EsignDocument, agreement_id)
    if document is None:
        return False
    try:
        from pypdf import PdfReader
        from io import BytesIO

        reader = PdfReader(BytesIO(bytes(document.unsigned_pdf)))
        text = "\n".join(page.extract_text() or "" for page in reader.pages)
    except Exception:
        return False
    return "PLACEHOLDER" in text.upper()


def _role_finished(agreement: EsignAgreement, role: str) -> bool:
    if role == "signer":
        return agreement.signer_signed_at is not None or agreement.status in {
            "awaiting_countersignature", "completed", "declined",
        }
    return agreement.countersigned_at is not None or agreement.status == "completed"


def _next_amendment_number(session: Session, parent: EsignAgreement) -> int:
    root_id = parent.root_agreement_id or parent.id
    rows = session.scalars(
        select(EsignAgreement).where(EsignAgreement.root_agreement_id == root_id)
    ).all()
    numbers = [row.amendment_number for row in rows if row.kind == "amendment"]
    return (max(numbers) if numbers else 0) + 1


def _summary(row: EsignAgreement) -> dict[str, Any]:
    return {
        "id": row.id,
        "root_agreement_id": row.root_agreement_id,
        "parent_agreement_id": row.parent_agreement_id,
        "amendment_number": row.amendment_number,
        "kind": row.kind,
        "title": row.title,
        "offering": row.offering,
        "offering_label": OFFERINGS.get(row.offering, row.offering),
        "source": row.source,
        "status": row.status,
        "status_label": STATUS_LABELS.get(row.status, row.status),
        "signer_name": row.signer_name,
        "signer_email": row.signer_email,
        "signer_typed_name": row.signer_typed_name,
        "countersigner_name": row.countersigner_name,
        "countersigner_email": row.countersigner_email,
        "countersigner_typed_name": row.countersigner_typed_name,
        "related_kind": row.related_kind,
        "related_id": row.related_id,
        "related_label": row.related_label,
        "document_sha256": row.document_sha256,
        "signed_pdf_sha256": row.signed_pdf_sha256,
        "expires_at": row.expires_at,
        "sent_at": row.sent_at,
        "signer_signed_at": row.signer_signed_at,
        "countersigned_at": row.countersigned_at,
        "completed_at": row.completed_at,
        "created_by": row.created_by,
        "created_at": row.created_at,
    }


def _event_view(row: EsignEvent) -> dict[str, Any]:
    return {
        "id": row.id,
        "event_type": row.event_type,
        "role": row.role,
        "actor_name": row.actor_name,
        "actor_email": row.actor_email,
        "ip_address": row.ip_address,
        "forwarded_for": row.forwarded_for,
        "user_agent": row.user_agent,
        "document_sha256": row.document_sha256,
        "typed_name": row.typed_name,
        "details": row.details,
        "occurred_at": row.occurred_at,
        "consent_recorded": bool(row.consent_text),
    }


def _open_link(links: list[EsignLink], role: str) -> str:
    for link in links:
        if link.role == role and link.revoked_at is None and _aware(link.expires_at) >= _now():
            return link.token
    return ""


def _clean_name(value: str, *, label: str) -> str:
    name = " ".join((value or "").split())
    if len(name) < 2 or len(name) > 120 or not re.search(r"[A-Za-z]", name):
        raise EsignError(f"Enter the {label} as a full name.")
    return name


def _clean_email(value: str) -> str:
    email = (value or "").strip().lower()
    if not _EMAIL_RE.fullmatch(email) or len(email) > 320:
        raise EsignError("Enter a real email address.")
    return email


def _token_hash(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _sign_url(base_url: str, token: str) -> str:
    return f"{base_url.rstrip('/')}/sign/{token}"


def _filename(title: str, *, signed: bool) -> str:
    stem = re.sub(r"[^A-Za-z0-9]+", "-", title).strip("-").lower()[:60] or "agreement"
    return f"{stem}-{'signed' if signed else 'review'}.pdf"


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex[:20]}"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _aware(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def format_stamp(value: Optional[datetime]) -> str:
    """Show UTC and Mountain Time so the audit trail is not ambiguous."""

    if value is None:
        return "—"
    aware = _aware(value)
    utc = aware.astimezone(timezone.utc)
    local = aware.astimezone(MOUNTAIN)
    return f"{utc.strftime('%Y-%m-%d %H:%M:%S UTC')} ({local.strftime('%b %d, %Y · %I:%M %p MT')})"
