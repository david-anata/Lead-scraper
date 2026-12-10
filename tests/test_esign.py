"""Click-to-sign: consent, fingerprint, countersignature, amendments, and attachments."""

from __future__ import annotations

import dataclasses
import hashlib
import os
import re
import tempfile
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from io import BytesIO
from unittest import mock

os.environ.setdefault(
    "SALES_AGENT_DB_URL",
    "sqlite:///" + tempfile.gettempdir() + "/building_esign_boot.db",
)
os.environ.setdefault("ADMIN_DASHBOARD_SESSION_SECRET", "building-esign-session")

from fastapi.testclient import TestClient
from pypdf import PdfReader

from sales_support_agent.main import app
from sales_support_agent.models.database import create_session_factory, init_database
from sales_support_agent.models.entities import (
    BuildingAuditEvent,
    BuildingReservation,
    BuildingSpace,
    BuildingTenantDirectoryContact,
)
from sales_support_agent.models.esign import EsignAgreement, EsignDocument, EsignLink
from sales_support_agent.services.admin_auth import create_user_session_token
from sales_support_agent.services.esign.pdf import build_text_pdf


class ClickToSignTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        path = os.path.join(tempfile.gettempdir(), f"building_esign_{uuid.uuid4().hex}.db")
        cls.factory = create_session_factory("sqlite:///" + path)
        init_database(cls.factory)
        app.state.session_factory = cls.factory
        app.state.settings = dataclasses.replace(
            app.state.settings,
            internal_api_key="esign-internal",
            building_campaign_token_secret="esign-csrf",
            resend_api_key="",
            resend_from="",
        )
        cls.client = TestClient(app)
        token = create_user_session_token(
            app.state.agent_settings,
            email="david@anatainc.com",
            name="David",
            role="admin",
        )
        cls.client.cookies.set(app.state.agent_settings.admin_cookie_name, token)
        now = datetime.now(timezone.utc)
        with cls.factory() as session:
            session.add(BuildingSpace(
                id="esign-arena",
                slug="esign-arena",
                name="The Arena",
                space_type="event",
                status="available",
            ))
            session.add(BuildingReservation(
                id="esign-reservation",
                kind="event",
                status="soft_hold",
                space_id="esign-arena",
                starts_at=now + timedelta(days=21),
                ends_at=now + timedelta(days=21, hours=6),
                hold_expires_at=now + timedelta(days=2),
                assigned_owner="events@anatainc.com",
            ))
            session.add(BuildingTenantDirectoryContact(
                id="esign-tenant",
                full_name="Casey Tenant",
                company_name="North Studio",
                email="casey.tenant@example.com",
                office_suite="210",
            ))
            session.commit()
        cls.headers = {"Origin": "http://testserver", "Sec-Fetch-Mode": "navigate"}

    def _csrf(self) -> str:
        page = self.client.get("/admin/building/click-to-sign/new")
        match = re.search(r'name="_csrf_token" value="([^"]+)"', page.text)
        self.assertIsNotNone(match, page.text[:800])
        return match.group(1)

    def _post(self, path: str, data: dict, files=None):
        return self.client.post(
            path,
            headers=self.headers,
            data={"_csrf_token": self._csrf(), **data},
            files=files,
            follow_redirects=False,
        )

    def _party(self, **overrides) -> dict:
        payload = {
            "signer_name": "Taylor Morgan",
            "signer_email": "taylor@example.com",
            "countersigner_name": "David",
            "countersigner_email": "david@anatainc.com",
            "related_kind": "none",
            "related_id": "",
        }
        payload.update(overrides)
        return payload

    def _sign(self, url: str, *, name: str, email: str, consent: str = "yes", intent: str = "sign"):
        self.client.get(url)
        return self.client.post(
            url,
            data={
                "typed_name": name,
                "typed_email": email,
                "consent": consent,
                "intent": intent,
            },
            headers={"User-Agent": "EsignTest/1.0", "X-Forwarded-For": "203.0.113.10"},
            follow_redirects=False,
        )

    def _link_from_detail(self, agreement_id: str, label: str) -> str:
        page = self.client.get(f"/admin/building/click-to-sign/{agreement_id}")
        self.assertEqual(page.status_code, 200, page.text[:800])
        match = re.search(rf'value="([^"]+)" aria-label="{label}"', page.text)
        self.assertIsNotNone(match, page.text)
        return match.group(1)

    def test_01_staff_pages_are_private_and_name_the_placeholders(self) -> None:
        guest = TestClient(app)
        denied = guest.get("/admin/building/click-to-sign", follow_redirects=False)
        self.assertIn(denied.status_code, {302, 303})
        page = self.client.get("/admin/building/click-to-sign/new?template=equipment_rental")
        self.assertEqual(page.status_code, 200, page.text[:500])
        self.assertIn("Click to sign", page.text)
        self.assertIn("PLACEHOLDER", page.text)
        self.assertIn("Equipment rental", page.text)
        self.assertIn("Send for signature", page.text)
        self.assertIn("Boulder Ranch", page.text)
        self.assertNotIn('name="consent" value="yes" checked', page.text)

    def test_02_placeholder_and_unknown_record_fail_closed(self) -> None:
        missing_ack = self._post(
            "/admin/building/click-to-sign/template",
            {
                "template_key": "arena_event",
                "title": "Arena sample",
                "body": "PLACEHOLDER terms that are long enough to look like an agreement body.",
                **self._party(),
            },
        )
        self.assertEqual(missing_ack.status_code, 400, missing_ack.text[:500])
        self.assertIn("PLACEHOLDER", missing_ack.text)
        unknown = self._post(
            "/admin/building/click-to-sign/template",
            {
                "template_key": "tenant_parking",
                "title": "Parking sample",
                "body": "A license with no placeholder word and enough text to send as a sample agreement.",
                "acknowledge_placeholders": "yes",
                **self._party(related_kind="reservation", related_id="missing-booking"),
            },
        )
        self.assertEqual(unknown.status_code, 400, unknown.text[:500])
        self.assertIn("No booking exists", unknown.text)

    def test_03_sign_countersign_attach_and_email_both_parties(self) -> None:
        with mock.patch("sales_support_agent.services.esign.service.ResendClient") as client_cls:
            client = client_cls.return_value
            client.is_configured.return_value = True
            client.send_message.return_value = "email-esign-1"
            created = self._post(
                "/admin/building/click-to-sign/template",
                {
                    "template_key": "arena_event",
                    "title": "Arena event for Taylor",
                    "body": (
                        "PLACEHOLDER TERMS — NOT AN APPROVED ANATA CONTRACT\n\n"
                        "Customer: [CUSTOMER NAME] ([CUSTOMER EMAIL])\n"
                        "Fee: [PLACEHOLDER: fee]\n"
                        "This sample is long enough to freeze as the reviewed PDF."
                    ),
                    "acknowledge_placeholders": "yes",
                    **self._party(related_kind="reservation", related_id="esign-reservation"),
                },
            )
            self.assertEqual(created.status_code, 303, created.text)
            agreement_id = created.headers["location"].split("?")[0].rstrip("/").split("/")[-1]
            self.__class__.agreement_id = agreement_id
            signer_url = self._link_from_detail(agreement_id, "Signer link")
            signer_page = self.client.get(signer_url)
            self.assertEqual(signer_page.status_code, 200, signer_page.text[:500])
            self.assertIn("Electronic signature consent", signer_page.text)
            self.assertIn("ESIGN", signer_page.text)
            self.assertIn('name="consent" value="yes"', signer_page.text)
            self.assertNotIn('name="consent" value="yes" checked', signer_page.text)
            self.assertIn("PLACEHOLDER", signer_page.text)
            refused = self._sign(signer_url, name="Taylor Morgan", email="taylor@example.com", consent="")
            self.assertEqual(refused.status_code, 400, refused.text[:500])
            self.assertIn("Check the box", refused.text)
            signed = self._sign(signer_url, name="Taylor Morgan", email="taylor@example.com")
            self.assertEqual(signed.status_code, 303, signed.text)
            countersign_url = self._link_from_detail(agreement_id, "Countersign link")
            countersign_page = self.client.get(countersign_url)
            self.assertIn("Taylor Morgan", countersign_page.text)
            self.assertIn("Countersign for Anata", countersign_page.text)
            done = self._sign(countersign_url, name="David", email="david@anatainc.com")
            self.assertEqual(done.status_code, 303, done.text)
            finished = self.client.get(countersign_url)
            self.assertIn("Fully signed", finished.text)
        completion = client.send_message.call_args_list[-1].kwargs
        self.assertEqual(completion["to"], ["taylor@example.com", "david@anatainc.com"])
        self.assertIn("val@anatainc.com", completion["cc"])
        self.assertTrue(completion["attachments"][0]["filename"].endswith("-signed.pdf"))
        signer_mail = client.send_message.call_args_list[0].kwargs
        self.assertEqual(signer_mail["to"], ["taylor@example.com"])
        self.assertEqual(signer_mail["cc"], ())
        with self.factory() as session:
            row = session.get(EsignAgreement, agreement_id)
            self.assertEqual(row.status, "completed")
            self.assertEqual(len(row.document_sha256), 64)
            self.assertNotEqual(row.signed_pdf_sha256, row.document_sha256)
            link = session.query(EsignLink).filter_by(agreement_id=agreement_id, role="signer").one()
            self.assertEqual(link.token_hash, hashlib.sha256(link.token.encode()).hexdigest())
            self.assertNotEqual(link.token_hash, link.token)
            audit = session.query(BuildingAuditEvent).filter_by(
                entity_type="reservation",
                entity_id="esign-reservation",
                action="esign_packet_attached",
            ).one()
            self.assertEqual(audit.after_json["document_sha256"], row.document_sha256)
            self.assertFalse(audit.after_json["provider_write"])
            fingerprint = row.document_sha256
            packet = bytes(session.get(EsignDocument, agreement_id).signed_pdf)
        text = "\n".join(page.extract_text() or "" for page in PdfReader(BytesIO(packet)).pages)
        self.assertIn("Electronic signature record", text)
        self.assertIn(fingerprint, text)
        self.assertIn("203.0.113.10", text)
        self.assertIn("EsignTest/1.0", text)
        self.assertIn("Taylor Morgan", text)
        self.assertIn("not part of the", text.lower())
        booking = self.client.get("/admin/building/bookings/esign-reservation")
        self.assertEqual(booking.status_code, 200, booking.text[:800])
        self.assertIn("No signature success is claimed", booking.text)
        self.assertIn(f"/admin/building/click-to-sign/{agreement_id}", booking.text)
        self.assertIn("Click to sign", booking.text)

    def test_04_amendment_remains_in_the_same_history(self) -> None:
        created = self._post(
            f"/admin/building/click-to-sign/{self.agreement_id}/amendment",
            {
                "title": "Move the end time",
                "body": (
                    "PLACEHOLDER AMENDMENT\n\n"
                    "The event now ends one hour later. Everything else stays as signed. "
                    "This amendment text is long enough to send."
                ),
                "acknowledge_placeholders": "yes",
                **self._party(),
            },
        )
        self.assertEqual(created.status_code, 303, created.text)
        amendment_id = created.headers["location"].split("?")[0].rstrip("/").split("/")[-1]
        history = self.client.get(f"/admin/building/click-to-sign/{self.agreement_id}")
        self.assertIn("Agreement history", history.text)
        self.assertIn(amendment_id, history.text)
        self.assertIn(self.agreement_id, history.text)
        with self.factory() as session:
            amendment = session.get(EsignAgreement, amendment_id)
            parent = session.get(EsignAgreement, self.agreement_id)
            self.assertEqual(amendment.kind, "amendment")
            self.assertEqual(amendment.parent_agreement_id, self.agreement_id)
            self.assertEqual(amendment.root_agreement_id, parent.root_agreement_id)
            self.assertEqual(amendment.related_id, "esign-reservation")
            self.assertEqual(parent.status, "completed")

    def test_05_uploaded_pdf_hash_is_the_reviewed_file(self) -> None:
        original = build_text_pdf(
            "Client contract",
            "Outside contract text for a chair rental. No template language is added to these bytes.",
        )
        created = self._post(
            "/admin/building/click-to-sign/upload",
            {
                "title": "Client chair contract",
                "offering": "equipment_rental",
                **self._party(
                    signer_name="Riley Chair",
                    signer_email="riley@example.com",
                    related_kind="tenant",
                    related_id="esign-tenant",
                ),
            },
            files={"pdf_file": ("chairs.pdf", original, "application/pdf")},
        )
        self.assertEqual(created.status_code, 303, created.text)
        agreement_id = created.headers["location"].split("?")[0].rstrip("/").split("/")[-1]
        with self.factory() as session:
            row = session.get(EsignAgreement, agreement_id)
            stored = bytes(session.get(EsignDocument, agreement_id).unsigned_pdf)
            self.assertEqual(stored, original)
            self.assertEqual(row.document_sha256, hashlib.sha256(original).hexdigest())
            self.assertEqual(row.source, "pdf_upload")
        signer_url = self._link_from_detail(agreement_id, "Signer link")
        self.assertEqual(self._sign(signer_url, name="Riley Chair", email="riley@example.com").status_code, 303)
        countersign_url = self._link_from_detail(agreement_id, "Countersign link")
        self.assertEqual(
            self._sign(countersign_url, name="David", email="david@anatainc.com").status_code,
            303,
        )
        signed = self.client.get(f"/admin/building/click-to-sign/{agreement_id}/signed.pdf")
        self.assertEqual(signed.status_code, 200, signed.text[:200])
        self.assertGreater(
            len(PdfReader(BytesIO(signed.content)).pages),
            len(PdfReader(BytesIO(original)).pages),
        )
        tenants = self.client.get("/admin/building/tenants")
        self.assertIn("Client chair contract", tenants.text)
        self.assertIn(f"/admin/building/click-to-sign/{agreement_id}", tenants.text)

    def test_06_google_doc_export_is_the_document_that_is_sent(self) -> None:
        exported = build_text_pdf("Boulder lease", "Exported lease body from the customer's Google Doc.")
        with mock.patch(
            "sales_support_agent.services.esign.service.export_google_doc_pdf",
            return_value=exported,
        ) as export:
            created = self._post(
                "/admin/building/click-to-sign/google-doc",
                {
                    "title": "Boulder Ranch lease",
                    "offering": "boulder_ranch",
                    "google_doc_url": "https://docs.google.com/document/d/abc1234567890123456789012/edit",
                    **self._party(signer_name="Boulder Owner", signer_email="boulder@example.com"),
                },
            )
        self.assertEqual(created.status_code, 303, created.text)
        export.assert_called_once_with("abc1234567890123456789012")
        agreement_id = created.headers["location"].split("?")[0].rstrip("/").split("/")[-1]
        with self.factory() as session:
            row = session.get(EsignAgreement, agreement_id)
            self.assertEqual(row.source, "google_doc")
            self.assertEqual(row.offering, "boulder_ranch")
            self.assertEqual(row.document_sha256, hashlib.sha256(exported).hexdigest())

    def test_07_expired_tampered_and_voided_links_do_not_sign(self) -> None:
        created = self._post(
            "/admin/building/click-to-sign/template",
            {
                "template_key": "equipment_rental",
                "title": "Rental that will be voided",
                "body": "Approved rental language with enough sentences to send to the customer today.",
                **self._party(signer_name="Void Person", signer_email="void@example.com"),
            },
        )
        self.assertEqual(created.status_code, 303, created.text)
        agreement_id = created.headers["location"].split("?")[0].rstrip("/").split("/")[-1]
        signer_url = self._link_from_detail(agreement_id, "Signer link")
        with self.factory() as session:
            link = session.query(EsignLink).filter_by(agreement_id=agreement_id, role="signer").one()
            link.expires_at = datetime.now(timezone.utc) - timedelta(days=1)
            session.get(EsignAgreement, agreement_id).expires_at = link.expires_at
            session.commit()
        expired = self.client.get(signer_url)
        self.assertEqual(expired.status_code, 404, expired.text[:400])
        self.assertIn("expired", expired.text.lower())
        with self.factory() as session:
            self.assertEqual(session.get(EsignAgreement, agreement_id).status, "expired")
        fresh = self._post(
            f"/admin/building/click-to-sign/{agreement_id}/resend",
            {"role": "signer"},
        )
        self.assertEqual(fresh.status_code, 303, fresh.text)
        self.assertIn("notice=", fresh.headers["location"])
        with self.factory() as session:
            self.assertEqual(session.get(EsignAgreement, agreement_id).status, "out_for_signature")
        # A voided copy is a different agreement so the expired one stays closed.
        other = self._post(
            "/admin/building/click-to-sign/template",
            {
                "template_key": "equipment_rental",
                "title": "Rental to void",
                "body": "Approved rental language with enough sentences to send to the customer today.",
                **self._party(signer_name="Void Person", signer_email="void@example.com"),
            },
        )
        other_id = other.headers["location"].split("?")[0].rstrip("/").split("/")[-1]
        bad = self._post(
            f"/admin/building/click-to-sign/{other_id}/void",
            {"confirmation": "VOID"},
        )
        self.assertEqual(bad.status_code, 303)
        self.assertIn("error=", bad.headers["location"])
        good = self._post(
            f"/admin/building/click-to-sign/{other_id}/void",
            {"confirmation": f"VOID {other_id}"},
        )
        self.assertIn("notice=", good.headers["location"])
        with self.factory() as session:
            self.assertEqual(session.get(EsignAgreement, other_id).status, "voided")
        opened = self._post(
            "/admin/building/click-to-sign/template",
            {
                "template_key": "equipment_rental",
                "title": "Rental to tamper",
                "body": "Approved rental language with enough sentences to send to the customer today.",
                **self._party(signer_name="Tamper Person", signer_email="tamper@example.com"),
            },
        )
        tamper_agreement = opened.headers["location"].split("?")[0].rstrip("/").split("/")[-1]
        with self.factory() as session:
            document = session.get(EsignDocument, tamper_agreement)
            document.unsigned_pdf = build_text_pdf("Changed", "These are not the bytes the signer reviewed. " * 3)
            session.commit()
        tamper_url = self._link_from_detail(tamper_agreement, "Signer link")
        rejected = self._sign(tamper_url, name="Tamper Person", email="tamper@example.com")
        self.assertEqual(rejected.status_code, 400, rejected.text[:500])
        self.assertIn("no longer matches", rejected.text)

    def test_08_decline_records_the_signer_without_a_signature(self) -> None:
        created = self._post(
            "/admin/building/click-to-sign/template",
            {
                "template_key": "tenant_parking",
                "title": "License the signer declines",
                "body": "Approved license language with enough sentences to send to the customer today.",
                **self._party(signer_name="No Signer", signer_email="no.signer@example.com"),
            },
        )
        agreement_id = created.headers["location"].split("?")[0].rstrip("/").split("/")[-1]
        url = self._link_from_detail(agreement_id, "Signer link")
        declined = self._sign(url, name="No Signer", email="no.signer@example.com", intent="decline")
        self.assertEqual(declined.status_code, 303, declined.text)
        with self.factory() as session:
            row = session.get(EsignAgreement, agreement_id)
            self.assertEqual(row.status, "declined")
            self.assertIsNone(row.signer_signed_at)
            self.assertFalse(row.signed_pdf_sha256)
