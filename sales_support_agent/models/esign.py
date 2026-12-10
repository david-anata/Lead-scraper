"""Click-to-sign agreements, bearer links, and the signature audit trail.

Tables use the ``building_`` prefix so the existing Building schema update
creates them. A signature row is evidence of consent. It is not a payment,
a booking confirmation, or a claim that placeholder terms are final.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, Index, Integer, LargeBinary, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from sales_support_agent.models.database import Base


class EsignAgreement(Base):
    """One original agreement or one amendment sent for electronic signature."""

    __tablename__ = "building_esign_agreements"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    root_agreement_id: Mapped[str] = mapped_column(String(64), index=True)
    parent_agreement_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    amendment_number: Mapped[int] = mapped_column(Integer, default=0)
    kind: Mapped[str] = mapped_column(String(32), default="original", index=True)
    title: Mapped[str] = mapped_column(String(255))
    offering: Mapped[str] = mapped_column(String(32), index=True)
    source: Mapped[str] = mapped_column(String(32), default="template")
    template_key: Mapped[str] = mapped_column(String(64), default="")
    status: Mapped[str] = mapped_column(String(32), default="out_for_signature", index=True)
    signer_name: Mapped[str] = mapped_column(String(255), default="")
    signer_email: Mapped[str] = mapped_column(String(320), default="", index=True)
    signer_typed_name: Mapped[str] = mapped_column(String(255), default="")
    countersigner_name: Mapped[str] = mapped_column(String(255), default="")
    countersigner_email: Mapped[str] = mapped_column(String(320), default="", index=True)
    countersigner_typed_name: Mapped[str] = mapped_column(String(255), default="")
    related_kind: Mapped[str] = mapped_column(String(32), default="none", index=True)
    related_id: Mapped[str] = mapped_column(String(64), default="", index=True)
    related_label: Mapped[str] = mapped_column(String(255), default="")
    document_sha256: Mapped[str] = mapped_column(String(64), default="", index=True)
    signed_pdf_sha256: Mapped[str] = mapped_column(String(64), default="")
    consent_version: Mapped[str] = mapped_column(String(64), default="")
    expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    signer_signed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    countersigned_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    voided_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_by: Mapped[str] = mapped_column(String(255), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=datetime.utcnow)

    __table_args__ = (
        Index("ix_building_esign_root_created", "root_agreement_id", "created_at"),
    )


class EsignDocument(Base):
    """The exact PDF bytes the signer reviewed, plus the packet after countersignature."""

    __tablename__ = "building_esign_documents"

    agreement_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_filename: Mapped[str] = mapped_column(String(255), default="")
    unsigned_pdf: Mapped[bytes] = mapped_column(LargeBinary)
    signed_pdf: Mapped[Optional[bytes]] = mapped_column(LargeBinary, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=datetime.utcnow)


class EsignLink(Base):
    """A single-purpose bearer link. Lookup uses the hash; staff can copy the token."""

    __tablename__ = "building_esign_links"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    agreement_id: Mapped[str] = mapped_column(String(64), index=True)
    role: Mapped[str] = mapped_column(String(32), index=True)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    token: Mapped[str] = mapped_column(String(128))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_viewed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=datetime.utcnow)


class EsignEvent(Base):
    """Append-only signature evidence. Rows are not rewritten after insert."""

    __tablename__ = "building_esign_events"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    agreement_id: Mapped[str] = mapped_column(String(64), index=True)
    event_type: Mapped[str] = mapped_column(String(64), index=True)
    role: Mapped[str] = mapped_column(String(32), default="")
    actor_name: Mapped[str] = mapped_column(String(255), default="")
    actor_email: Mapped[str] = mapped_column(String(320), default="")
    ip_address: Mapped[str] = mapped_column(String(64), default="")
    forwarded_for: Mapped[str] = mapped_column(String(255), default="")
    user_agent: Mapped[str] = mapped_column(Text, default="")
    document_sha256: Mapped[str] = mapped_column(String(64), default="")
    consent_text: Mapped[str] = mapped_column(Text, default="")
    typed_name: Mapped[str] = mapped_column(String(255), default="")
    details: Mapped[str] = mapped_column(Text, default="")
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=datetime.utcnow, index=True)
