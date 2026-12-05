from __future__ import annotations

import dataclasses
import os
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest import mock

os.environ.setdefault("SALES_AGENT_DB_URL", "sqlite:///" + tempfile.gettempdir() + "/building_ops_boot.db")

try:
    from fastapi.testclient import TestClient
    from sales_support_agent.main import app
    from sales_support_agent.models.database import (
        _repair_legacy_building_event_inquiries,
        backfill_building_inquiry_assignments,
        create_session_factory,
        init_database,
    )
    from sales_support_agent.models.entities import (
        BuildingAuditEvent,
        BuildingAvailabilityBlock,
        BuildingContact,
        BuildingInquiry,
        BuildingLaunchDecision,
        BuildingRelationship,
    )
    DEPS = True
except ModuleNotFoundError as exc:
    if exc.name not in {"sqlalchemy", "fastapi"}:
        raise
    DEPS = False


@unittest.skipUnless(DEPS, "fastapi + sqlalchemy required")
class BuildingOperationsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        path = os.path.join(tempfile.gettempdir(), "building_ops_isolated.db")
        if os.path.exists(path):
            os.remove(path)
        factory = create_session_factory("sqlite:///" + path)
        init_database(factory)
        app.state.session_factory = factory
        app.state.settings = dataclasses.replace(
            app.state.settings,
            internal_api_key="internal-test-key",
            building_site_intake_key="building-test-key",
            building_default_lead_owner="events@example.com",
            building_response_sla_hours=6,
            hubspot_api_token="",
        )
        cls.factory = factory
        cls.client = TestClient(app)
        cls.internal_headers = {"X-Internal-Api-Key": "internal-test-key"}
        cls.site_headers = {
            "X-Internal-Api-Key": "building-test-key",
            "Idempotency-Key": "inquiry-test-1",
        }

    def test_00_public_catalog_is_empty_before_publishing(self) -> None:
        response = self.client.get("/api/public/building/offerings")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["offerings"], [])

    def test_internal_space_and_offering_publish_safe_projection(self) -> None:
        space = self.client.put(
            "/api/internal/building/spaces/arena",
            headers=self.internal_headers,
            json={
                "id": "arena",
                "slug": "the-arena",
                "name": "The Arena",
                "space_type": "event",
                "capacity": 120,
                "status": "available",
                "public_description": "A flexible gathering space.",
                "internal_notes": "Never public.",
                "features": ["Stage"],
                "media": [
                    {"src": "/media/legacy.webp", "alt": "Legacy unapproved media"},
                    {
                        "id": "arena-readiness",
                        "src": "/media/arena-readiness.webp",
                        "kind": "image",
                        "alt": "Open event floor inside The Arena",
                        "placement": "card",
                        "sort_order": 0,
                        "approved": True,
                    },
                ],
                "is_public": True,
            },
        )
        self.assertEqual(space.status_code, 200, space.text)
        offering = self.client.put(
            "/api/internal/building/offerings/arena-events",
            headers=self.internal_headers,
            json={
                "id": "arena-events",
                "slug": "arena-events",
                "name": "Arena events",
                "offering_type": "event",
                "space_id": "arena",
                "public_description": "Host a gathering in The Arena.",
                "price_display": "Contact us",
                "booking_unit": "event",
                "call_to_action": "check_date",
                "features": ["Stage"],
                "is_published": True,
            },
        )
        self.assertEqual(offering.status_code, 200, offering.text)
        public = self.client.get("/api/public/building/offerings").json()
        self.assertEqual(public["offerings"][0]["space"]["availability"], "available")
        self.assertNotIn("internal_notes", public["offerings"][0]["space"])
        self.assertEqual(
            public["offerings"][0]["space"]["media"][0]["id"],
            "arena-readiness",
        )
        removed = self.client.request(
            "DELETE",
            "/api/internal/building/spaces/arena/media/arena-readiness",
            headers=self.internal_headers,
            json={"actor": "test@example.com", "reason": "Fixture review complete"},
        )
        self.assertEqual(removed.status_code, 200, removed.text)

    def test_space_media_requires_review_and_stays_attached_to_exact_space(self) -> None:
        for media_id, approved, alt, order in (
            ("arena-gallery", False, "", 1),
            ("arena-card", True, "Open floor and stage inside The Arena", 0),
        ):
            response = self.client.put(
                f"/api/internal/building/spaces/arena/media/{media_id}",
                headers=self.internal_headers,
                json={
                    "id": media_id,
                    "src": f"/media/{media_id}.webp",
                    "kind": "image",
                    "alt": alt,
                    "placement": "card" if approved else "gallery",
                    "sort_order": order,
                    "approved": approved,
                    "actor": "media-editor@example.com",
                },
            )
            self.assertEqual(response.status_code, 200, response.text)
        invalid = self.client.put(
            "/api/internal/building/spaces/arena/media/missing-alt",
            headers=self.internal_headers,
            json={
                "id": "missing-alt",
                "src": "http://insecure.example/image.jpg",
                "approved": True,
            },
        )
        self.assertEqual(invalid.status_code, 422)

        public = self.client.get("/api/public/building/offerings").json()
        media = public["offerings"][0]["space"]["media"]
        self.assertEqual([item["id"] for item in media], ["arena-card"])
        self.assertEqual(media[0]["placement"], "card")

        removed = self.client.request(
            "DELETE",
            "/api/internal/building/spaces/arena/media/arena-card",
            headers=self.internal_headers,
            json={"actor": "media-editor@example.com", "reason": "Wrong room selected"},
        )
        self.assertEqual(removed.status_code, 200, removed.text)
        public_after = self.client.get("/api/public/building/offerings").json()
        self.assertEqual(public_after["offerings"][0]["space"]["media"], [])
        with self.factory() as session:
            audit = (
                session.query(BuildingAuditEvent)
                .filter(BuildingAuditEvent.entity_id == "arena:arena-card")
                .order_by(BuildingAuditEvent.created_at.desc())
                .first()
            )
            self.assertIsNotNone(audit)
            self.assertEqual(audit.action, "removed")

    def test_private_office_public_availability_follows_agent_blocks(self) -> None:
        space = self.client.put(
            "/api/internal/building/spaces/office-availability",
            headers=self.internal_headers,
            json={
                "id": "office-availability",
                "slug": "office-availability",
                "name": "Availability Office",
                "space_type": "private_office",
                "status": "available",
                "public_description": "A private office available for lease.",
                "media": [{
                    "id": "office-availability-card",
                    "src": "/media/office-availability.webp",
                    "kind": "image",
                    "alt": "Private office with a desk and natural light",
                    "placement": "card",
                    "approved": True,
                }],
                "is_public": True,
            },
        )
        self.assertEqual(space.status_code, 200, space.text)
        offering = self.client.put(
            "/api/internal/building/offerings/office-availability",
            headers=self.internal_headers,
            json={
                "id": "office-availability",
                "slug": "office-availability",
                "name": "Availability Office",
                "offering_type": "private_office",
                "space_id": "office-availability",
                "public_description": "Ask about this private office.",
                "price_display": "Contact us for pricing",
                "is_published": True,
            },
        )
        self.assertEqual(offering.status_code, 200, offering.text)
        baseline = self.client.get(
            "/api/public/building/offerings/office-availability"
        )
        self.assertEqual(baseline.json()["space"]["availability"], "available")

        now = datetime.now(timezone.utc)
        held = self.client.post(
            "/api/internal/building/availability",
            headers=self.internal_headers,
            json={
                "id": "office-availability-block",
                "space_id": "office-availability",
                "state": "soft_hold",
                "starts_at": (now + timedelta(days=7)).isoformat(),
                "ends_at": (now + timedelta(days=37)).isoformat(),
                "expires_at": (now + timedelta(days=1)).isoformat(),
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(held.status_code, 201, held.text)
        held_public = self.client.get(
            "/api/public/building/offerings/office-availability"
        ).json()["space"]
        self.assertEqual(held_public["availability"], "contact")
        self.assertIsNone(held_public["available_from"])

        with self.factory() as session:
            block = session.get(
                BuildingAvailabilityBlock,
                "office-availability-block",
            )
            block.expires_at = now - timedelta(minutes=1)
            session.commit()
        expired_public = self.client.get(
            "/api/public/building/offerings/office-availability"
        ).json()["space"]
        self.assertEqual(expired_public["availability"], "available")

        with self.factory() as session:
            block = session.get(
                BuildingAvailabilityBlock,
                "office-availability-block",
            )
            block.state = "occupied"
            block.expires_at = None
            session.commit()
        occupied_public = self.client.get(
            "/api/public/building/offerings/office-availability"
        ).json()["space"]
        self.assertEqual(occupied_public["availability"], "turnover")
        self.assertEqual(
            occupied_public["available_from"],
            (now + timedelta(days=37)).date().isoformat(),
        )

    def test_rate_plans_are_versioned_approved_and_publicly_redacted(self) -> None:
        invalid = self.client.put(
            "/api/internal/building/offerings/arena-events/rate-plans/arena-v1",
            headers=self.internal_headers,
            json={
                "id": "arena-v1",
                "version": 1,
                "name": "Arena standard",
                "status": "approved",
                "currency": "USD",
                "unit_amount_cents": 250000,
                "public_price_display": "From $2,500",
                "booking_unit": "event",
                "minimum_units": 1,
                "deposit_type": "percent",
                "deposit_percent_bps": 5000,
                "effective_from": "2026-01-01",
                "approved_by": "approver@example.com",
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(invalid.status_code, 422, invalid.text)
        with self.factory() as session:
            for key in (
                "cancellation_policy",
                "tax_treatment",
                "setup_price",
                "teardown_price",
                "overtime_rate",
                "effective_date",
            ):
                session.add(BuildingLaunchDecision(
                    id=f"operations-arena-{key}",
                    offering_id="arena-events",
                    decision_key=key,
                    status="accepted_policy",
                    value="Existing reviewed test policy",
                    evidence="building operations test evidence",
                    decided_by="test@example.com",
                ))
            session.commit()
        unavailable = self.client.post(
            "/api/public/building/event-estimates",
            json={
                "offering_id": "arena-events",
                "units": 4,
                "attendance": 80,
                "addons": [],
            },
        )
        self.assertEqual(unavailable.status_code, 409, unavailable.text)
        approved = self.client.put(
            "/api/internal/building/offerings/arena-events/rate-plans/arena-v1",
            headers=self.internal_headers,
            json={
                "id": "arena-v1",
                "version": 1,
                "name": "Arena standard",
                "status": "approved",
                "currency": "USD",
                "unit_amount_cents": 250000,
                "public_price_display": "From $2,500",
                "booking_unit": "event",
                "minimum_units": 1,
                "deposit_type": "percent",
                "deposit_percent_bps": 5000,
                "cancellation_policy": "Deposit is non-refundable within 30 days.",
                "included": ["Tables", "Chairs"],
                "addons": [{
                    "id": "extra-cleaning",
                    "name": "Extra cleaning",
                    "amount_cents": 15000,
                    "pricing_mode": "flat",
                }, {
                    "id": "guest-service",
                    "name": "Guest service",
                    "amount_cents": 200,
                    "pricing_mode": "per_guest",
                }, {
                    "id": "equipment-hour",
                    "name": "Equipment hour",
                    "amount_cents": 1000,
                    "pricing_mode": "per_unit",
                }],
                "tax_status": "review_required",
                "tax_note": "Tax treatment will be confirmed in the reviewed quote.",
                "approval_evidence": "pricing-review-2026-01",
                "effective_from": "2026-01-01",
                "approved_by": "approver@example.com",
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(approved.status_code, 200, approved.text)
        public = self.client.get("/api/public/building/offerings/arena-events")
        self.assertEqual(public.status_code, 200, public.text)
        rate_plan = public.json()["rate_plan"]
        self.assertEqual(public.json()["price_display"], "From $2,500")
        self.assertEqual(rate_plan["deposit"]["percent"], 50.0)
        self.assertNotIn("unit_amount_cents", rate_plan)
        self.assertNotIn("approved_by", rate_plan)
        estimate_request = {
            "offering_id": "arena-events",
            "units": 4,
            "attendance": 80,
            "addons": [
                {"addon_id": "extra-cleaning", "quantity": 1},
                {"addon_id": "guest-service", "quantity": 1},
                {"addon_id": "equipment-hour", "quantity": 1},
            ],
        }
        first_estimate = self.client.post(
            "/api/public/building/event-estimates",
            json=estimate_request,
        )
        second_estimate = self.client.post(
            "/api/public/building/event-estimates",
            json=estimate_request,
        )
        self.assertEqual(first_estimate.status_code, 200, first_estimate.text)
        self.assertEqual(first_estimate.json(), second_estimate.json())
        estimate = first_estimate.json()["estimate"]
        self.assertEqual(estimate["billable_units"], 4)
        self.assertEqual(estimate["subtotal_cents"], 1035000)
        self.assertIsNone(estimate["estimated_tax_cents"])
        self.assertEqual(estimate["estimated_total_cents"], 1035000)
        self.assertEqual(estimate["deposit_cents"], 517500)
        self.assertFalse(estimate["is_binding"])
        self.assertEqual(len(estimate["calculation_fingerprint"]), 64)
        self.assertNotIn("approval_evidence", estimate["rate_plan"])
        unknown_addon = self.client.post(
            "/api/public/building/event-estimates",
            json={
                **estimate_request,
                "addons": [{"addon_id": "not-approved", "quantity": 1}],
            },
        )
        self.assertEqual(unknown_addon.status_code, 422, unknown_addon.text)
        overlapping = self.client.put(
            "/api/internal/building/offerings/arena-events/rate-plans/arena-v2",
            headers=self.internal_headers,
            json={
                "id": "arena-v2",
                "version": 2,
                "name": "Arena standard 2027",
                "status": "approved",
                "unit_amount_cents": 275000,
                "public_price_display": "From $2,750",
                "cancellation_policy": "Deposit is non-refundable within 30 days.",
                "tax_status": "non_taxable",
                "tax_note": "No tax is calculated for this reviewed plan.",
                "approval_evidence": "pricing-review-2027-01",
                "effective_from": "2027-01-01",
                "approved_by": "approver@example.com",
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(overlapping.status_code, 409, overlapping.text)
        retire = self.client.put(
            "/api/internal/building/offerings/arena-events/rate-plans/arena-v1",
            headers=self.internal_headers,
            json={
                "id": "arena-v1",
                "version": 1,
                "name": "Arena standard",
                "status": "retired",
                "effective_from": "2026-01-01",
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(retire.status_code, 200, retire.text)
        self.assertEqual(retire.json()["rate_plan"]["status"], "retired")
        taxable = self.client.put(
            "/api/internal/building/offerings/arena-events/rate-plans/arena-v3",
            headers=self.internal_headers,
            json={
                "id": "arena-v3",
                "version": 3,
                "name": "Arena taxable plan",
                "status": "approved",
                "unit_amount_cents": 250000,
                "public_price_display": "Reviewed event pricing",
                "booking_unit": "event",
                "deposit_type": "fixed",
                "deposit_amount_cents": 50000,
                "cancellation_policy": "Reviewed cancellation terms.",
                "tax_status": "taxable",
                "tax_rate_bps": 725,
                "tax_note": "Estimated tax is calculated at the reviewed rate.",
                "approval_evidence": "pricing-review-taxable",
                "effective_from": "2026-01-01",
                "approved_by": "approver@example.com",
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(taxable.status_code, 200, taxable.text)
        taxed_estimate = self.client.post(
            "/api/public/building/event-estimates",
            json={
                "offering_id": "arena-events",
                "units": 1,
                "attendance": 50,
                "addons": [],
            },
        ).json()["estimate"]
        self.assertEqual(taxed_estimate["estimated_tax_cents"], 18125)
        self.assertEqual(taxed_estimate["estimated_total_cents"], 268125)
        self.assertEqual(taxed_estimate["deposit_cents"], 50000)

        retire_v3 = self.client.put(
            "/api/internal/building/offerings/arena-events/rate-plans/arena-v3",
            headers=self.internal_headers,
            json={
                "id": "arena-v3",
                "version": 3,
                "name": "Arena taxable plan",
                "status": "retired",
                "effective_from": "2026-01-01",
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(retire_v3.status_code, 200, retire_v3.text)
        day_portion_plan = self.client.put(
            "/api/internal/building/offerings/arena-events/rate-plans/arena-v4",
            headers=self.internal_headers,
            json={
                "id": "arena-v4",
                "version": 4,
                "name": "Arena day portion plan",
                "status": "approved",
                "currency": "USD",
                "unit_amount_cents": 0,
                "public_price_display": "Half day $1,500 · Full day $2,000",
                "booking_unit": "day_portion",
                "minimum_units": 1,
                "deposit_type": "percent",
                "deposit_percent_bps": 5000,
                "cancellation_policy": "Full refund within 7 days of payment.",
                "included": ["Tables", "Chairs"],
                "addons": [{
                    "id": "setup-reset-75",
                    "name": "Setup reset",
                    "amount_cents": 25000,
                    "pricing_mode": "flat",
                }],
                "commercial_terms": {
                    "half_day_amount_cents": 150000,
                    "event_night_amount_cents": 150000,
                    "full_day_amount_cents": 200000,
                    "full_plus_half_amount_cents": 300000,
                    "two_full_days_amount_cents": 350000,
                },
                "tax_status": "taxable",
                "tax_rate_bps": 745,
                "tax_note": "Estimated tax.",
                "approval_evidence": "pricing-review-day-portion",
                "effective_from": "2026-01-01",
                "approved_by": "approver@example.com",
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(day_portion_plan.status_code, 200, day_portion_plan.text)
        for requested, returned, expected_base in (
            ("half", "half", 150000),
            ("event_night", "event_night", 150000),
            ("full", "full", 200000),
            ("full_plus_half", "f1+h1", 350000),
            ("two_full", "two_full", 350000),
        ):
            response = self.client.post(
                "/api/public/building/event-estimates",
                json={
                    "offering_id": "arena-events",
                    "day_portion": requested,
                    "attendance": 50,
                    "addons": [],
                },
            )
            self.assertEqual(response.status_code, 200, response.text)
            estimate = response.json()["estimate"]
            self.assertEqual(estimate["booking_unit"], "day_portion")
            self.assertEqual(estimate["day_portion"], returned)
            self.assertEqual(estimate["line_items"][0]["amount_cents"], expected_base)
            tax = (expected_base * 745 + 5000) // 10000
            self.assertEqual(estimate["estimated_tax_cents"], tax)
            self.assertEqual(estimate["estimated_total_cents"], expected_base + tax)
            self.assertEqual(
                estimate["deposit_cents"],
                ((expected_base + tax) * 5000 + 5000) // 10000,
            )

        two_days = self.client.post(
            "/api/public/building/event-estimates",
            json={
                "offering_id": "arena-events",
                "units": 24,
                "attendance": 40,
                "addons": [],
            },
        )
        self.assertEqual(two_days.status_code, 200, two_days.text)
        two_day_estimate = two_days.json()["estimate"]
        self.assertEqual(two_day_estimate["day_portion"], "two_full")
        self.assertEqual(two_day_estimate["line_items"][0]["amount_cents"], 350000)
        self.assertEqual(two_day_estimate["line_items"][0]["name"], "Two full days")
        three_days = self.client.post(
            "/api/public/building/event-estimates",
            json={
                "offering_id": "arena-events",
                "units": 36,
                "attendance": 40,
                "addons": [],
            },
        )
        self.assertEqual(three_days.status_code, 200, three_days.text)
        three = three_days.json()["estimate"]
        self.assertEqual(three["day_portion"], "f3+h0")
        self.assertEqual(three["line_items"][0]["amount_cents"], 550000)

        late_saturday = self.client.post(
            "/api/public/building/event-estimates",
            json={
                "offering_id": "arena-events",
                "day_portion": "full",
                "attendance": 80,
                "event_date": "2026-12-05",
                "guest_start": "20:00",
                "guest_end": "01:00",
                "event_type": "Birthday party",
            },
        )
        self.assertEqual(late_saturday.status_code, 200, late_saturday.text)
        late = late_saturday.json()["estimate"]
        self.assertFalse(late["quotable"])
        self.assertIsNone(late["estimated_total_cents"])
        self.assertIn("priced hourly", late["message"])
        self.assertIn("quote that rate", late["message"])
        self.assertNotIn("$", late["message"])

    def test_inquiry_requires_secret_consent_and_idempotency(self) -> None:
        payload = {
            "kind": "event",
            "name": "Ada Test",
            "email": "ada@example.com",
            "preferred_date": "2026-08-15",
            "consent_to_contact": True,
            "details": {
                "event_type": "Company gathering",
                "landingPage": "/events?utm_source=google&utm_campaign=summer",
                "utmSource": "google",
                "utmMedium": "paid_search",
                "utmCampaign": "summer",
                "firstLandingPage": "/",
                "firstUtmSource": "direct",
                "firstCapturedAt": "2026-08-01T12:00:00Z",
                "gclid": "latest-click-123",
                "firstGclid": "first-click-456",
            },
        }
        self.assertEqual(
            self.client.post("/api/public/building/inquiries", json=payload).status_code,
            401,
        )
        no_key = dict(self.site_headers)
        no_key.pop("Idempotency-Key")
        self.assertEqual(
            self.client.post(
                "/api/public/building/inquiries", headers=no_key, json=payload
            ).status_code,
            400,
        )
        first = self.client.post(
            "/api/public/building/inquiries", headers=self.site_headers, json=payload
        )
        second = self.client.post(
            "/api/public/building/inquiries", headers=self.site_headers, json=payload
        )
        self.assertEqual(first.status_code, 201, first.text)
        self.assertFalse(first.json()["duplicate"])
        self.assertTrue(second.json()["duplicate"])
        with self.factory() as session:
            self.assertEqual(session.query(BuildingInquiry).count(), 1)
            inquiry = session.query(BuildingInquiry).one()
            contact = session.query(BuildingContact).one()
            self.assertEqual(
                inquiry.payload_json["_attribution"]["campaign"], "summer"
            )
            self.assertEqual(
                inquiry.payload_json["_attribution"]["gclid"], "latest-click-123"
            )
            self.assertEqual(
                contact.metadata_json["_building_attribution"]["first_touch"]["source"],
                "direct",
            )
            self.assertEqual(
                contact.metadata_json["_building_attribution"]["first_touch"]["gclid"],
                "first-click-456",
            )
            self.assertEqual(
                contact.metadata_json["_building_attribution"]["latest_touch"]["source"],
                "anata-building",
            )
            relationship = session.query(BuildingRelationship).one()
            self.assertEqual(relationship.relationship_type, "prospect")
            self.assertEqual(
                relationship.metadata_json["inquiry_kind"],
                "event",
            )
            self.assertEqual(relationship.status, "active")
            self.assertEqual(inquiry.assigned_owner, "events@example.com")
            self.assertAlmostEqual(
                (inquiry.response_due_at - inquiry.created_at).total_seconds(),
                6 * 60 * 60,
                delta=1,
            )
            created_audit = session.query(BuildingAuditEvent).filter_by(
                entity_type="inquiry",
                entity_id=inquiry.id,
                action="created",
            ).one()
            self.assertEqual(
                created_audit.after_json["assigned_owner"],
                "events@example.com",
            )
            inquiry.assigned_owner = ""
            inquiry.response_due_at = None
            session.commit()
        self.assertEqual(
            backfill_building_inquiry_assignments(
                self.factory,
                default_owner="legacy-owner@example.com",
                response_sla_hours=2,
            ),
            1,
        )
        with self.factory() as session:
            inquiry = session.query(BuildingInquiry).one()
            self.assertEqual(inquiry.assigned_owner, "legacy-owner@example.com")
            self.assertAlmostEqual(
                (inquiry.response_due_at - inquiry.created_at).total_seconds(),
                2 * 60 * 60,
                delta=1,
            )

    def test_zz_google_ads_browser_conversion_receipt_is_audited_once(self) -> None:
        created = self.client.post(
            "/api/public/building/inquiries",
            headers={
                "X-Internal-Api-Key": "building-test-key",
                "Idempotency-Key": "google-ads-receipt-test",
            },
            json={
                "kind": "event",
                "name": "Conversion Test",
                "email": "conversion-test@example.com",
                "consent_to_contact": True,
                "source": "google",
                "details": {"gclid": "click-123"},
            },
        )
        self.assertEqual(created.status_code, 201, created.text)
        inquiry_id = created.json()["inquiry_id"]
        payload = {
            "provider": "google_ads",
            "event_name": "conversion",
            "destination": "AW-740931224/JY4TCOv43c4BEJjtpuEC",
        }
        first = self.client.post(
            f"/api/public/building/inquiries/{inquiry_id}/conversion-receipts",
            headers={"X-Internal-Api-Key": "building-test-key"},
            json=payload,
        )
        duplicate = self.client.post(
            f"/api/public/building/inquiries/{inquiry_id}/conversion-receipts",
            headers={"X-Internal-Api-Key": "building-test-key"},
            json=payload,
        )
        self.assertEqual(first.status_code, 201, first.text)
        self.assertFalse(first.json()["duplicate"])
        self.assertTrue(duplicate.json()["duplicate"])
        with self.factory() as session:
            rows = session.query(BuildingAuditEvent).filter_by(
                entity_type="inquiry",
                entity_id=inquiry_id,
                action="google_ads_browser_conversion_dispatched",
            ).all()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].after_json["provider_acceptance"], "not_confirmed")

    def test_inquiry_response_and_qualification_are_audited_in_agent(self) -> None:
        with self.factory() as session:
            inquiry = session.query(BuildingInquiry).one()
            inquiry_id = inquiry.id
            sync_status = inquiry.status
        responded = self.client.post(
            f"/api/internal/building/inquiries/{inquiry_id}/lifecycle",
            headers=self.internal_headers,
            json={
                "target_stage": "responded",
                "actor": "operator@example.com",
                "assigned_owner": "operator@example.com",
                "channel": "phone",
                "notes": "Discussed the requested event date.",
            },
        )
        self.assertEqual(responded.status_code, 200, responded.text)
        self.assertEqual(responded.json()["crm_sync_status"], sync_status)
        self.assertTrue(responded.json()["lifecycle"]["first_responded_at"])
        with self.factory() as session:
            inquiry = session.get(BuildingInquiry, inquiry_id)
            payload = dict(inquiry.payload_json or {})
            payload["_event_interview"] = {
                "event_purpose": "Customer celebration",
                "event_format": "Reception",
                "candidate_dates": "2026-09-19; 2026-09-26",
                "guest_schedule": "18:00-22:00",
                "attendance": "85",
                "agreed_next_step": "Review dates with the customer tomorrow",
            }
            inquiry.payload_json = payload
            session.add(inquiry)
            session.commit()
        qualified = self.client.post(
            f"/api/internal/building/inquiries/{inquiry_id}/lifecycle",
            headers=self.internal_headers,
            json={
                "target_stage": "qualified",
                "actor": "operator@example.com",
                "channel": "email",
            },
        )
        self.assertEqual(qualified.status_code, 200, qualified.text)
        skipped = self.client.post(
            f"/api/internal/building/inquiries/{inquiry_id}/lifecycle",
            headers=self.internal_headers,
            json={
                "target_stage": "responded",
                "actor": "operator@example.com",
            },
        )
        self.assertEqual(skipped.status_code, 409)
        analytics = self.client.get(
            "/api/internal/building/analytics",
            headers=self.internal_headers,
        )
        self.assertEqual(analytics.status_code, 200, analytics.text)
        self.assertEqual(analytics.json()["inquiries"]["responded"], 1)
        self.assertEqual(analytics.json()["inquiries"]["by_source"]["anata-building"], 1)
        won = self.client.post(
            f"/api/internal/building/inquiries/{inquiry_id}/lifecycle",
            headers=self.internal_headers,
            json={
                "target_stage": "closed_won",
                "actor": "operator@example.com",
                "channel": "email",
                "notes": "Converted into the approved event workflow.",
            },
        )
        self.assertEqual(won.status_code, 200, won.text)
        with self.factory() as session:
            relationship = session.query(BuildingRelationship).one()
            self.assertEqual(relationship.status, "inactive")
            self.assertEqual(relationship.metadata_json["outcome"], "won")
            self.assertIsNotNone(relationship.ends_on)
            audit = session.query(BuildingAuditEvent).filter_by(
                entity_type="relationship",
                entity_id=relationship.id,
                action="prospect_won",
            ).one()
            self.assertEqual(audit.after_json["inquiry_id"], inquiry_id)
            relationship.relationship_type = "event_host"
            relationship.status = "active"
            relationship.ends_on = None
            session.commit()
        self.assertEqual(
            _repair_legacy_building_event_inquiries(self.factory),
            1,
        )
        with self.factory() as session:
            relationship = session.query(BuildingRelationship).one()
            self.assertEqual(relationship.relationship_type, "prospect")
            self.assertEqual(relationship.status, "inactive")
            self.assertEqual(relationship.metadata_json["outcome"], "won")
            self.assertEqual(
                session.query(BuildingAuditEvent).filter_by(
                    entity_type="relationship",
                    entity_id=relationship.id,
                    action="legacy_event_inquiry_reclassified",
                ).count(),
                1,
            )

    def test_overlapping_availability_is_rejected(self) -> None:
        start = datetime.now(timezone.utc) + timedelta(days=3)
        payload = {
            "space_id": "arena",
            "state": "booked",
            "starts_at": start.isoformat(),
            "ends_at": (start + timedelta(hours=4)).isoformat(),
            "actor": "test@example.com",
        }
        first = self.client.post(
            "/api/internal/building/availability",
            headers=self.internal_headers,
            json=payload,
        )
        second = self.client.post(
            "/api/internal/building/availability",
            headers=self.internal_headers,
            json=payload,
        )
        self.assertEqual(first.status_code, 201, first.text)
        self.assertEqual(first.json()["space_status"], "available")
        self.assertEqual(second.status_code, 409, second.text)

    def test_new_inquiry_never_calls_hubspot(self) -> None:
        headers = {
            "X-Internal-Api-Key": "building-test-key",
            "Idempotency-Key": "inquiry-agent-owned",
        }
        payload = {
            "kind": "workspace",
            "name": "Agent-Owned Prospect",
            "email": "agent-owned-building@example.com",
            "consent_to_contact": True,
            "source": "facebook_marketplace",
            "source_reference": "marketplace-message-123",
        }
        app.state.settings = dataclasses.replace(
            app.state.settings,
            hubspot_api_token="hubspot-test-token",
        )
        with mock.patch(
            "sales_support_agent.integrations.hubspot.HubSpotClient",
            side_effect=AssertionError("Building inquiries must remain in Agent."),
        ):
            created = self.client.post(
                "/api/public/building/inquiries",
                headers=headers,
                json=payload,
            )
        self.assertEqual(created.status_code, 201, created.text)
        self.assertEqual(created.json()["status"], "new")
        with self.factory() as session:
            inquiry = session.get(BuildingInquiry, created.json()["inquiry_id"])
            self.assertEqual(inquiry.hubspot_contact_id, "")
            self.assertNotIn("_hubspot_sync", inquiry.payload_json)
            self.assertEqual(
                [step["key"] for step in inquiry.payload_json["_follow_up_sequence"]],
                ["review", "first_response", "interview", "follow_up", "close_loop"],
            )
            self.assertEqual(
                inquiry.payload_json["_lead_notification"]["status"],
                "not_configured",
            )

    def test_new_inquiry_sends_one_nonblocking_slack_alert(self) -> None:
        original = app.state.settings
        app.state.settings = dataclasses.replace(
            original,
            slack_bot_token="xoxb-building-test",
            slack_channel_id="C-BUILDING",
        )
        headers = {
            "X-Internal-Api-Key": "building-test-key",
            "Idempotency-Key": "inquiry-slack-alert-once",
        }
        payload = {
            "kind": "event",
            "name": "Alerted Prospect",
            "email": "alerted-building@example.com",
            "preferred_date": "2026-11-10",
            "consent_to_contact": True,
        }
        try:
            with mock.patch(
                "sales_support_agent.services.building_lead_intake.SlackClient.post_message",
                return_value={"ok": True, "ts": "123.456"},
            ) as sender:
                created = self.client.post(
                    "/api/public/building/inquiries", headers=headers, json=payload
                )
                duplicate = self.client.post(
                    "/api/public/building/inquiries", headers=headers, json=payload
                )
            self.assertEqual(created.status_code, 201, created.text)
            self.assertTrue(duplicate.json()["duplicate"])
            sender.assert_called_once()
            with self.factory() as session:
                inquiry = session.get(BuildingInquiry, created.json()["inquiry_id"])
                self.assertEqual(
                    inquiry.payload_json["_lead_notification"]["status"],
                    "delivered",
                )
                self.assertEqual(
                    inquiry.payload_json["_lead_notification"]["provider_reference"],
                    "123.456",
                )
        finally:
            app.state.settings = original

    def test_public_event_date_check_fails_open_without_calendar_details(self) -> None:
        calendar = mock.Mock(configured=False)
        first = (date.today() + timedelta(days=40)).isoformat()
        second = (date.today() + timedelta(days=41)).isoformat()
        with mock.patch(
            "sales_support_agent.api.building_router.BuildingGoogleCalendarClient",
            return_value=calendar,
        ):
            response = self.client.get(
                "/api/public/building/event-date-availability",
                headers={"X-Internal-Api-Key": "building-test-key"},
                params={"dates": f"{first},{second}"},
            )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(
            [item["status"] for item in response.json()["dates"]],
            ["unknown", "unknown"],
        )
        self.assertNotIn("summary", response.text.lower())

    def test_public_date_check_uses_full_access_window_and_safe_alternatives(self) -> None:
        first_date = date.today() + timedelta(days=60)
        calendar = mock.Mock(configured=True)

        def conflicts(**kwargs):
            if kwargs["starts_at"].date() == first_date:
                return [{"id": "private", "summary": "Private customer event"}]
            return []

        calendar.find_conflicts.side_effect = conflicts
        with mock.patch(
            "sales_support_agent.api.building_router.BuildingGoogleCalendarClient",
            return_value=calendar,
        ):
            response = self.client.get(
                "/api/public/building/event-date-availability",
                headers={"X-Internal-Api-Key": "building-test-key"},
                params={
                    "dates": first_date.isoformat(),
                    "setup_start_time": "10:00",
                    "guest_start_time": "12:00",
                    "guest_end_time": "18:00",
                    "teardown_end_time": "20:00",
                },
            )
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["dates"][0]["status"], "unavailable")
        self.assertIn("T10:00:00", body["dates"][0]["window_start"])
        self.assertIn("T20:00:00", body["dates"][0]["window_end"])
        self.assertEqual(len(body["nearby_alternatives"]), 3)
        self.assertEqual(body["checked_by"], "Anata Events calendar and Agent holds")
        self.assertNotIn("Private customer event", response.text)

    def test_public_date_check_rejects_reversed_access_window(self) -> None:
        candidate = (date.today() + timedelta(days=60)).isoformat()
        calendar = mock.Mock(configured=True)
        response = None
        with mock.patch(
            "sales_support_agent.api.building_router.BuildingGoogleCalendarClient",
            return_value=calendar,
        ):
            response = self.client.get(
                "/api/public/building/event-date-availability",
                headers={"X-Internal-Api-Key": "building-test-key"},
                params={
                    "dates": candidate,
                    "setup_start_time": "14:00",
                    "guest_start_time": "12:00",
                    "guest_end_time": "18:00",
                    "teardown_end_time": "20:00",
                },
            )
        self.assertEqual(response.status_code, 422, response.text)
        self.assertIn("Setup must begin", response.text)
        calendar.find_conflicts.assert_not_called()
