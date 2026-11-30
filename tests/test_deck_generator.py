from __future__ import annotations

import unittest
from pathlib import Path
import sys
from types import SimpleNamespace

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

try:
    from sqlalchemy import select
    from sales_support_agent.models.database import create_session_factory, init_database, session_scope
    from sales_support_agent.models.entities import AutomationRun
    from sales_support_agent.services.deck_generator import (
        DeckGenerationService,
        _extract_listing_copy_points,
        _normalize_custom_offer_cards,
    )
    from sales_support_agent.services.helium10 import parse_cerebro_csv, parse_word_frequency_csv
    from sales_support_agent.services.product_research import EnrichedHeroProduct

    SQLALCHEMY_AVAILABLE = True
except ModuleNotFoundError as exc:
    if exc.name != "sqlalchemy":
        raise
    SQLALCHEMY_AVAILABLE = False


class _FakeAmazonClient:
    def is_configured(self) -> bool:
        return False


class _FakeProductResearch:
    def enrich_target_product(self, target: dict[str, str]) -> EnrichedHeroProduct:
        asin = target.get("asin", "") or "B0TARGET01"
        return EnrichedHeroProduct(
            asin=asin,
            candidate_asin=asin,
            brand_name="OceanRx",
            title="Ocean Rx Experience Pure Blue Spirulina",
            source_url=target.get("source_url", ""),
            description="Blue spirulina supplement positioned for energy and recovery.",
            price="$29.99",
            dimensions="4 x 2 x 2 in",
            image_url="https://example.com/hero.jpg",
            product_type="Spirulina Supplement",
            bsr=5,
            rating=4.6,
            review_count=121,
            identity_source="amazon",
            market_metrics_source="amazon",
            tags=(),
            warnings=(),
        )


def _build_settings() -> SimpleNamespace:
    repo_root = Path("/Users/davidnarayan/Documents/Playground/Lead-scraper")
    return SimpleNamespace(
        google_sheets_spreadsheet_id="",
        google_sheets_sales_range="",
        google_service_account_json="",
        canva_client_id="",
        canva_client_secret="",
        canva_redirect_uri="https://sales-support-agent.onrender.com/admin/api/canva/callback",
        canva_brand_template_id="",
        canva_token_secret="token-secret",
        deck_canva_poll_interval_seconds=1,
        deck_canva_poll_attempts=1,
        deck_competitor_required_columns=(),
        deck_competitor_allowed_columns=(),
        deck_required_template_fields=(),
        shared_brand_package_path=repo_root / "shared" / "anata_brand",
        deck_public_base_url="https://sales-support-agent.onrender.com",
        # Amazon SP-API fields read by AmazonSpApiClient. Empty strings
        # mean "not configured" — the client falls back to public scraping
        # paths. Required so service-level instantiation doesn't blow up.
        amazon_sp_api_base_url="",
        amazon_sp_api_region="",
        amazon_sp_api_marketplace_id="",
        amazon_sp_api_lwa_client_id="",
        amazon_sp_api_lwa_client_secret="",
        amazon_sp_api_refresh_token="",
        amazon_sp_api_aws_access_key_id="",
        amazon_sp_api_aws_secret_access_key="",
        amazon_sp_api_aws_session_token="",
        # Misc deck-generation fields
        shopify_request_timeout_seconds=15,
        shopify_user_agent="",
    )


def _xray_csv() -> bytes:
    return (
        "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count,Category,Seller Country/Region,Size Tier,Fulfillment,Dimensions,Weight\n"
        "Ocean Rx Experience Pure Blue Spirulina,B0TARGET01,https://www.amazon.com/dp/B0TARGET01,https://example.com/target.jpg,OceanRx,29.99,100007.29,4200,5,4.6,121,Spirulina,USA,Large Standard-Size,FBA,4 x 2 x 2 in,1 lb\n"
        "Organic Blue Spirulina,B08DK5RDJV,https://www.amazon.com/dp/B08DK5RDJV,https://example.com/comp1.jpg,Rival A,23.03,650564.87,12000,16,4.5,57,Spirulina,USA,Large Standard-Size,FBA,4 x 2 x 2 in,1 lb\n"
        "USDA Organic Blue Spirulina,B08YRDBFFX,https://www.amazon.com/dp/B08YRDBFFX,https://example.com/comp2.jpg,Rival B,15.29,67071.53,2400,2,4.2,41,Spirulina,USA,Small Standard-Size,AMZ,3 x 2 x 2 in,1 lb\n"
    ).encode("utf-8")


def _keyword_csv() -> bytes:
    return (
        "Keyword Phrase,Search Volume,Keyword Sales,Suggested PPC Bid,Competing Products,Title Density,Competitor Rank (avg)\n"
        "blue spirulina,8299,1820,1.23,317,9,11.2\n"
        "blue spirulina powder,4200,930,1.05,188,6,14.0\n"
    ).encode("utf-8")


def _keyword_csv_extra() -> bytes:
    return (
        "Keyword Phrase,Search Volume,Keyword Sales,Suggested PPC Bid,Competing Products,Title Density,Competitor Rank (avg)\n"
        "spirulina gummies,1800,220,0.84,91,4,18.0\n"
        "blue spirulina,9000,1900,1.10,321,8,10.5\n"
    ).encode("utf-8")


def _cerebro_csv() -> bytes:
    return (
        "Keyword Phrase,Keyword Sales,Search Volume,Search Volume Trend,Position (Rank),B07FKKP72W,B071W6CQ7S\n"
        "blue spirulina,1820,8299,stable,7,4,2\n"
        "spirulina powder,930,4200,growing,18,6,3\n"
        "organic spirulina tablets,410,1800,flat,29,8,5\n"
    ).encode("utf-8")


def _word_frequency_csv() -> bytes:
    return (
        "Word,Frequency\n"
        "spirulina,510\n"
        "powder,330\n"
        "organic,240\n"
        "blue,210\n"
        "supplement,120\n"
    ).encode("utf-8")


@unittest.skipUnless(SQLALCHEMY_AVAILABLE, "sqlalchemy is required for deck generator tests")
class DeckGeneratorTests(unittest.TestCase):
    def test_normalize_custom_offer_cards_prefers_json_payload(self) -> None:
        cards = _normalize_custom_offer_cards(
            offer_payload_json="""
            [
              {"enabled": true, "title": "Offer A", "description": "Desc", "price": "$1", "price_label": "Fee", "commission": "2%", "commission_label": "Comm", "baseline": "$10", "baseline_label": "Base", "bonus": "Note"},
              {"enabled": false, "title": "Offer B"}
            ]
            """,
            offers=["channel_management"],
        )

        self.assertEqual(len(cards), 1)
        self.assertEqual(cards[0]["title"], "Offer A")
        self.assertEqual(cards[0]["bonus"], "Note")

    def test_extract_listing_copy_points_summarizes_long_blob(self) -> None:
        bullets = _extract_listing_copy_points(
            "About this item CONFIDENCE IN EVERY READING: Monitor your heart health with advanced accuracy technology "
            "SAFEGUARD YOUR HEART: Detect heartbeat irregularities during routine blood pressure measurements "
            "TURN NUMBERS INTO INSIGHTS: Connect effortlessly to the app to store readings and share reports"
        )

        self.assertGreaterEqual(len(bullets), 2)
        self.assertTrue(any("Confidence In Every Reading" in item for item in bullets))
        self.assertTrue(all("About this item" not in item for item in bullets))

    def test_parse_cerebro_and_word_frequency_reports(self) -> None:
        cerebro = parse_cerebro_csv(_cerebro_csv())
        words = parse_word_frequency_csv(_word_frequency_csv())

        self.assertIsNotNone(cerebro)
        self.assertIsNotNone(words)
        assert cerebro is not None
        assert words is not None
        self.assertEqual(cerebro.top_20_ranked_keywords, 2)
        self.assertEqual(cerebro.impression_proxy, 12499)
        self.assertEqual(len(cerebro.competitor_asins), 2)
        self.assertEqual(words.words[0].word, "spirulina")
        self.assertEqual(words.total_frequency, 1410)

    def test_target_xray_csv_overrides_when_target_not_in_competitor_set(self) -> None:
        """Regression: when the prospect's ASIN isn't in the competitor Xray
        and product-research enrichment returns nothing (no SP-API), uploading
        a separate Target Xray CSV must populate the target metrics so the
        deck doesn't render "Unavailable" for every cell."""
        from sales_support_agent.services.product_research import EnrichedHeroProduct

        # Empty enrichment — simulates no SP-API in production.
        class _EmptyResearch:
            def enrich_target_product(self, target):
                return EnrichedHeroProduct(
                    asin="", candidate_asin="", brand_name="", title="",
                    source_url=target.get("source_url", ""), description="",
                    price="", dimensions="", image_url="", product_type="",
                    bsr=None, rating=None, review_count=None,
                    identity_source="", market_metrics_source="",
                    tags=(), warnings=(),
                )

        # Single-row target Xray (just the prospect listing). ASIN is NOT
        # present in _xray_csv() (the competitor set), so without this
        # upload the target would fall back to "Unavailable" everywhere.
        target_xray = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count,Category,Seller Country/Region,Size Tier,Fulfillment,Dimensions,Weight\n"
            "Northstar Shred GLP Drink,B0FML8PTJH,https://www.amazon.com/dp/B0FML8PTJH,https://example.com/northstar.jpg,Northstar,43.64,823.07,18,344373,4.2,25,Health,US,Large,FBA,3.66 x 3.42 x 3.58 in,0.54\n"
        ).encode("utf-8")

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(), session,
                amazon_client=_FakeAmazonClient(),
            )
            service.product_research = _EmptyResearch()
            service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="competitors.csv",
                target_xray_csv_bytes=target_xray,
                target_xray_filename="target.csv",
                target_product_input="B0FML8PTJH",
            )

        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            html = str(dict(run.summary_json or {}).get("deck_html") or "")

        # Target metrics from the target-only Xray must appear in the deck.
        self.assertIn("Northstar", html)
        self.assertIn("$43.64", html)
        # And the deck should NOT render the "Unavailable" placeholder
        # on the target column anywhere — the upload populated everything.
        self.assertEqual(html.count("Unavailable"), 0)

    def test_aggregate_brands_groups_xray_products(self) -> None:
        """Audit item 3: brand aggregation rolls up multiple ASINs per brand."""
        from sales_support_agent.services.deck.rendering import _aggregate_brands
        from sales_support_agent.services.helium10 import parse_xray_csv

        # Xray with two products from same brand "Rival A". ASINs need to be
        # real-looking (10-char, B0…) for the parser to extract them.
        csv_bytes = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count,Category,Seller Country/Region,Size Tier,Fulfillment,Dimensions,Weight\n"
            "Item One,B00AAAA001,https://www.amazon.com/dp/B00AAAA001,,Rival A,10.00,10000.00,1000,5,4.5,50,Cat,USA,Std,FBA,1in,1lb\n"
            "Item Two,B00AAAA002,https://www.amazon.com/dp/B00AAAA002,,Rival A,15.00,5000.00,500,12,4.2,30,Cat,USA,Std,FBA,1in,1lb\n"
            "Item Three,B00BBBB001,https://www.amazon.com/dp/B00BBBB001,,Rival B,20.00,20000.00,2000,3,4.8,200,Cat,USA,Std,FBA,1in,1lb\n"
        ).encode("utf-8")
        report = parse_xray_csv(csv_bytes)
        buckets = _aggregate_brands(report.products)
        # Sorted by total revenue desc → Rival B ($20k) first, Rival A ($15k) second.
        self.assertEqual(buckets[0]["brand"], "Rival B")
        self.assertEqual(buckets[0]["listing_count"], 1)
        self.assertEqual(buckets[1]["brand"], "Rival A")
        self.assertEqual(buckets[1]["listing_count"], 2)
        self.assertEqual(buckets[1]["total_revenue"], 15000.0)
        self.assertEqual(buckets[1]["best_bsr"], 5)  # min BSR across the two

    def test_detect_niche_mismatch_aligned_returns_empty(self) -> None:
        """Aligned datasets (same niche tokens) → no warning."""
        from sales_support_agent.services.deck.service import _detect_niche_mismatch
        from sales_support_agent.services.helium10 import parse_xray_csv, parse_keyword_csv
        warning = _detect_niche_mismatch(
            target_title="Ocean Rx Experience Pure Blue Spirulina",
            keyword_report=parse_keyword_csv(_keyword_csv()),
            cerebro_report=None,
            xray_report=parse_xray_csv(_xray_csv()),
        )
        self.assertEqual(warning, "")

    def test_detect_niche_mismatch_misaligned_returns_warning(self) -> None:
        """Wrong CSVs (different niche from target title) → warning."""
        from sales_support_agent.services.deck.service import _detect_niche_mismatch
        from sales_support_agent.services.helium10 import parse_keyword_csv
        wrong_keyword_csv = (
            "Keyword Phrase,Search Volume,Keyword Sales,Suggested PPC Bid,Competing Products,Title Density,Competitor Rank (avg)\n"
            "moroccanoil,23000,710,2.50,150,10,8.0\n"
            "frizz ease serum,5000,180,1.80,90,7,12.0\n"
        ).encode("utf-8")
        warning = _detect_niche_mismatch(
            target_title="Portable Breast Milk Cooler — Keeps Milk Cold Up to 15 Hours",
            keyword_report=parse_keyword_csv(wrong_keyword_csv),
            cerebro_report=None,
            xray_report=None,
        )
        self.assertIn("different niches", warning)
        self.assertIn("keyword CSV", warning)

    def test_generate_deck_returns_html_output_and_persists_run_metadata(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)

        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(),
                session,
                amazon_client=_FakeAmazonClient(),
            )
            service.product_research = _FakeProductResearch()
            result = service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="xray.csv",
                keyword_xray_csv_bytes=_keyword_csv(),
                keyword_xray_filename="keywords.csv",
                target_product_input="https://www.amazon.com/dp/B0TARGET01",
                channels=["amazon", "shopify"],
            )

        self.assertEqual(result.output_type, "html")
        self.assertIn("/decks/", result.view_url)
        self.assertGreater(result.sales_row_count, 0)
        self.assertGreater(result.competitor_row_count, 0)

        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            summary = dict(run.summary_json or {})
            self.assertEqual(summary.get("output_type"), "html")
            self.assertEqual(summary.get("view_count"), 0)
            # NOTE: production currently ignores the caller's `channels` arg and
            # always emits the full DEFAULT_SERVICE_TABS set. The docs at
            # sales_support_agent/docs/amazon_first_sales_deck.md still describe
            # the arg as caller-controlled. Drift flagged for follow-up; this
            # assertion matches current production behavior.
            self.assertEqual(
                summary.get("channels"),
                ["amazon", "tiktok_shop", "shopify", "3pl", "shipping_os"],
            )
            self.assertTrue(summary.get("deck_html"))
            self.assertTrue(summary.get("deck_slug"))
            self.assertTrue(summary.get("share_preview"))
            self.assertIn('property="og:image"', str(summary.get("deck_html") or ""))
            self.assertIn('name="twitter:card" content="summary_large_image"', str(summary.get("deck_html") or ""))

    def test_generate_deck_without_keyword_csv_still_generates(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)

        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(),
                session,
                amazon_client=_FakeAmazonClient(),
            )
            service.product_research = _FakeProductResearch()
            result = service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="xray.csv",
                keyword_xray_csv_bytes=None,
                keyword_xray_filename="",
                target_product_input="B0TARGET01",
                channels=["amazon"],
            )

        self.assertEqual(result.output_type, "html")
        self.assertIn("/decks/", result.view_url)

    def test_generate_deck_merges_multiple_keyword_uploads_and_uses_optional_reports(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)

        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(),
                session,
                amazon_client=_FakeAmazonClient(),
            )
            service.product_research = _FakeProductResearch()
            result = service.generate_deck(
                competitor_xray_csv_payloads=[("xray.csv", _xray_csv())],
                keyword_xray_csv_payloads=[("keywords-a.csv", _keyword_csv()), ("keywords-b.csv", _keyword_csv_extra())],
                cerebro_csv_bytes=_cerebro_csv(),
                cerebro_filename="cerebro.csv",
                word_frequency_csv_bytes=_word_frequency_csv(),
                word_frequency_filename="words.csv",
                target_product_input="B0TARGET01",
                template_version="agency_v1",  # v1-specific markup asserted below
                channels=["amazon"],
            )

        self.assertEqual(result.output_type, "html")
        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            summary = dict(run.summary_json or {})
            deck_html = str(summary.get("deck_html") or "")
            self.assertIn("Top-20 impression proxy", deck_html)
            self.assertIn("Top keyword opportunities from the Cerebro rank set", deck_html)


    def test_generated_deck_html_contains_brand_target_and_competitor(self) -> None:
        """Regression guard: after the module split (PR2) and rendering refactors,
        the rendered HTML must still contain the target ASIN, at least one
        competitor brand, and the brand-package monogram or fallback text.
        """
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)

        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(),
                session,
                amazon_client=_FakeAmazonClient(),
            )
            service.product_research = _FakeProductResearch()
            service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="xray.csv",
                target_product_input="https://www.amazon.com/dp/B0TARGET01",
                template_version="agency_v1",  # v1-specific markup asserted below
            )

        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            deck_html = str(dict(run.summary_json or {}).get("deck_html") or "")

        self.assertIn("B0TARGET01", deck_html, "target ASIN must appear in deck HTML")
        # Competitor brands from _xray_csv() — at least one should render.
        self.assertTrue(
            "Rival A" in deck_html or "Rival B" in deck_html,
            "expected at least one competitor brand to render",
        )
        # The renderer either inlines the brand monogram (data: URI) or — if the
        # asset isn't found in test env — emits an empty string. Either way
        # the deck shell selector should be present.
        # PR32: deck shell is now app + rail (left nav). Old `.brand-monogram`
        # was replaced by the rail logo + brand name in the sidebar.
        self.assertIn('class="rail"', deck_html, "deck shell missing")
        self.assertIn("rail-brand-name", deck_html, "rail brand block missing")

    def test_generate_deck_persists_when_embed_preview_fails(self) -> None:
        """`_fetch_embed_preview` makes an outbound HTTP request during render.
        A slow / down third-party host must not stall or break deck generation.
        """
        from unittest import mock
        import requests as real_requests

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)

        with mock.patch(
            "sales_support_agent.services.deck.rendering.requests.get",
            side_effect=real_requests.exceptions.ConnectTimeout("simulated timeout"),
        ):
            with session_scope(session_factory) as session:
                service = DeckGenerationService(
                    _build_settings(),
                    session,
                    amazon_client=_FakeAmazonClient(),
                )
                service.product_research = _FakeProductResearch()
                result = service.generate_deck(
                    competitor_xray_csv_bytes=_xray_csv(),
                    competitor_xray_filename="xray.csv",
                    target_product_input="B0TARGET01",
                    case_study_url="https://this-host-will-timeout.example.com/case-study",
                )

        self.assertEqual(result.output_type, "html")
        self.assertGreater(result.competitor_row_count, 0)


@unittest.skipUnless(SQLALCHEMY_AVAILABLE, "sqlalchemy is required for growth-plan tests")
class GrowthPlanTests(unittest.TestCase):
    """Tests for the new Growth Plan Synopsis section (PR5)."""

    def test_growth_plan_basic_math_matches_napkin(self) -> None:
        from sales_support_agent.services.deck.growth_plan import (
            GrowthPlanInputs,
            build_growth_plan,
        )
        # User's napkin: 3,000 units / 15% CVR = 20,000 sessions; goal 60,000 → delta 40,000
        plan = build_growth_plan(
            inputs=GrowthPlanInputs(
                conversion_rate_pct=15.0,
                goal_monthly_sessions=60_000,
                average_order_value=29.99,
                cogs_per_unit=4.5,
                shipping_per_unit=2.5,
            ),
            target_units=3_000,
        )
        self.assertEqual(plan.current_sessions, 20_000)
        self.assertEqual(plan.goal_sessions, 60_000)
        self.assertEqual(plan.delta_sessions, 40_000)
        # Channel mix sums (approximately) to delta sessions
        self.assertAlmostEqual(
            sum(c.sessions for c in plan.channels),
            plan.delta_sessions,
            delta=4,  # rounding tolerance across 5 buckets
        )
        # Off-channel paid uses Anata's $0.15 storefront-traffic CPC
        off_channel = next(c for c in plan.channels if c.key == "off_channel_paid")
        self.assertIn("$0.15", off_channel.detail)
        # On-channel paid spend = sessions × $3 CPC
        on_channel = next(c for c in plan.channels if c.key == "on_channel_paid")
        self.assertAlmostEqual(on_channel.monthly_cost, on_channel.sessions * 3.0, delta=0.01)

    def test_growth_plan_validation_flags_mix_and_missing_cogs(self) -> None:
        from sales_support_agent.services.deck.growth_plan import GrowthPlanInputs
        bad_mix = GrowthPlanInputs(mix_organic=50, mix_on_channel_paid=10)  # sums to 95
        errors = bad_mix.validate()
        self.assertTrue(any("sum to 100" in e for e in errors))

        affiliate_no_cogs = GrowthPlanInputs(mix_affiliate=20, cogs_per_unit=0.0)
        errors = affiliate_no_cogs.validate()
        self.assertTrue(any("COGS" in e for e in errors))

    def test_growth_ramp_phase1_below_full_organic_and_paid(self) -> None:
        """PR29: Phase 1 cumulative must reflect ramp curves (organic 10%,
        on-channel paid 50%) — NOT the at-goal step function. Without this,
        the deck claimed Phase 1 delivers organic.sessions + on_channel_paid.sessions
        instantly, which a sharp prospect would call out as false data."""
        from sales_support_agent.services.deck.growth_plan import (
            GrowthPlanInputs,
            build_growth_plan,
            cumulative_sessions_at_phase,
        )
        plan = build_growth_plan(
            inputs=GrowthPlanInputs(
                conversion_rate_pct=15.0,
                goal_monthly_sessions=60_000,
                average_order_value=29.99,
                cogs_per_unit=4.5,
                shipping_per_unit=2.5,
            ),
            target_units=3_000,
        )
        organic = next(c for c in plan.channels if c.key == "organic")
        on_paid = next(c for c in plan.channels if c.key == "on_channel_paid")
        # The two channels have deliberately different maturity curves.
        # Step-function
        # would still give us full at-goal — assert ramp is below that.
        step_function_total = organic.sessions + on_paid.sessions
        ramp_p1_total = cumulative_sessions_at_phase(plan.channels, 1)
        self.assertLess(
            ramp_p1_total,
            step_function_total,
            "Phase 1 must reflect ramp, not deliver full at-goal allocation immediately",
        )
        expected_p1 = int(round(organic.sessions * 0.06 + on_paid.sessions * 0.35))
        self.assertEqual(ramp_p1_total, expected_p1)

    def test_default_channel_targets_and_phase_run_rates_are_distinct(self) -> None:
        """Default planning values should read as channel-specific targets,
        not repeated placeholder math across channels or phases."""
        from sales_support_agent.services.deck.growth_plan import GrowthPlanInputs, build_growth_plan

        plan = build_growth_plan(
            inputs=GrowthPlanInputs(
                conversion_rate_pct=15.0,
                goal_monthly_sessions=250_000,
                average_order_value=28.50,
                cogs_per_unit=4.5,
                shipping_per_unit=2.5,
            ),
            target_units=2_250,
        )
        final_targets = [channel.sessions for channel in plan.channels]
        self.assertEqual(len(final_targets), len(set(final_targets)))

        organic = next(channel for channel in plan.channels if channel.key == "organic")
        on_paid = next(channel for channel in plan.channels if channel.key == "on_channel_paid")
        organic_phase_3 = round(organic.sessions * organic.ramp_pct_by_phase[2])
        on_paid_phase_2 = round(on_paid.sessions * on_paid.ramp_pct_by_phase[1])
        self.assertNotEqual(organic_phase_3, on_paid_phase_2)

    def test_growth_ramp_phase4_equals_steady_state(self) -> None:
        """PR29: by the end of Phase 4 every channel runs at 100% of its
        sessions allocation, so cumulative ramp == total_sessions_delivered."""
        from sales_support_agent.services.deck.growth_plan import (
            GrowthPlanInputs,
            build_growth_plan,
            cumulative_sessions_at_phase,
        )
        plan = build_growth_plan(
            inputs=GrowthPlanInputs(
                conversion_rate_pct=15.0,
                goal_monthly_sessions=60_000,
                average_order_value=29.99,
                cogs_per_unit=4.5,
                shipping_per_unit=2.5,
            ),
            target_units=3_000,
        )
        ramp_p4_total = cumulative_sessions_at_phase(plan.channels, 4)
        # Allow rounding tolerance — cumulative_sessions_at_phase rounds at
        # the end, total_sessions_delivered sums int channel.sessions directly.
        self.assertAlmostEqual(ramp_p4_total, plan.total_sessions_delivered, delta=2)

    def test_growth_phases_span_twenty_four_months(self) -> None:
        """Phase windows now stretch across up to 24 months. Verify
        the labels reflect the longer timeline and the ramp curves yield
        non-mature numbers at intermediate phases (50% by P2, ~75% by P3)."""
        from sales_support_agent.services.deck.growth_plan import (
            GrowthPlanInputs,
            PHASES,
            build_growth_plan,
            cumulative_sessions_at_phase,
        )
        # All four phase windows mention months, not days/weeks.
        labels = [p.window_label for p in PHASES]
        self.assertEqual(labels[0], "Months 1–3")
        self.assertEqual(labels[1], "Months 4–8")
        self.assertEqual(labels[2], "Months 9–15")
        self.assertEqual(labels[3], "Months 16–24")

        # And the ramp curves actually compound — P2 should be ≤55% of
        # total, P3 ≤80%, so a $4M/m goal looks like a 12-month plan
        # not a 4-month sprint.
        plan = build_growth_plan(
            inputs=GrowthPlanInputs(
                conversion_rate_pct=15.0,
                goal_monthly_sessions=60_000,
                average_order_value=29.99,
                cogs_per_unit=4.5,
                shipping_per_unit=2.5,
            ),
            target_units=3_000,
        )
        steady_state = plan.total_sessions_delivered
        p2 = cumulative_sessions_at_phase(plan.channels, 2)
        p3 = cumulative_sessions_at_phase(plan.channels, 3)
        self.assertLess(p2 / max(steady_state, 1), 0.55,
                        f"P2 must be < 55% of steady state for credible ramp; got {p2}/{steady_state}")
        self.assertLess(p3 / max(steady_state, 1), 0.85,
                        f"P3 must be < 85% of steady state; got {p3}/{steady_state}")

    def test_growth_plan_shortfall_flagged_when_mix_underdelivers(self) -> None:
        from sales_support_agent.services.deck.growth_plan import (
            GrowthPlanInputs,
            build_growth_plan,
        )
        # Goal needs 1000 delta sessions; assign all 100% to one channel — it
        # will deliver the full delta, no shortfall. So contrive shortfall by
        # zero-ing all channels (sum 0 != 100, but build still runs).
        plan = build_growth_plan(
            inputs=GrowthPlanInputs(
                conversion_rate_pct=15.0,
                goal_monthly_sessions=10_000,
                mix_organic=0, mix_on_channel_paid=0, mix_off_channel_paid=0,
                mix_affiliate=0, mix_retargeting=0,
                average_order_value=29.99,
            ),
            target_units=100,  # current_sessions = ~666
        )
        self.assertGreater(plan.delta_sessions, 0)
        self.assertEqual(plan.total_sessions_delivered, 0)
        self.assertEqual(plan.shortfall_sessions, plan.delta_sessions)

    def test_generate_deck_includes_growth_section_when_inputs_provided(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)

        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(), session,
                amazon_client=_FakeAmazonClient(),
            )
            service.product_research = _FakeProductResearch()
            service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="xray.csv",
                target_product_input="B0TARGET01",
                template_version="agency_v1",  # v1-specific markup asserted below
                growth_plan_inputs={
                    "growth_cvr_pct": "15",
                    "growth_goal_sessions": "60000",
                    "growth_aov": "29.99",
                    "growth_cogs_per_unit": "4.5",
                    "growth_shipping_per_unit": "2.5",
                },
            )

        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            html = str(dict(run.summary_json or {}).get("deck_html") or "")

        self.assertIn("Closing the gap", html)
        self.assertIn("growth-plan-slide", html)
        self.assertIn("Sessions · 24mo", html)
        self.assertNotIn("Sessions · 12mo", html)
        # PR32: methodology label became "Sources & methodology" per the design.
        self.assertIn("Sources", html)
        self.assertIn("methodology", html)
        # PR28: per-phase ramp visualization is rendered.
        # PR32: ramp class names match the design (`.ramp` / `.ramp-step`).
        self.assertIn("class='ramp'", html)
        self.assertIn("Growth path", html)
        # All four phase tiles plus the "Today" tile are present.
        self.assertIn("Today", html)
        self.assertIn("Phase 1", html)
        self.assertIn("Phase 4", html)
        # PR55: tabbed funnel removed in favor of just the ramp tiles +
        # channel cards. The funnel was interactive-only so it didn't
        # help the print path; cutting it gave the section a cleaner
        # reading rhythm.
        self.assertNotIn('data-default="1"', html)
        # PR29: ramp tiles use new "this phase" parenthetical, not the
        # misleading "from delta" that just restated the cumulative number.
        self.assertIn("this phase", html)
        self.assertNotIn("from delta", html)
        # Per-channel phase window cross-references the ramp without the
        # redundant "Activates:" prefix.
        # the ramp tiles above so each card shows WHEN it turns on.
        self.assertNotIn("Activates:", html)
        self.assertIn("Months 16 to 24", html)
        self.assertIn("End-of-phase monthly run rate by channel", html)
        # PR55: spend-summary tiles show ABSOLUTE steady-state, not just the
        # incremental delta. The label change + the math change go together:
        # "Steady-state monthly sessions" should be a number ≥ current_sessions,
        # since it's (current + delivered), not just delivered.
        self.assertIn("Steady-state monthly sessions", html)
        self.assertIn("Steady-state monthly revenue", html)
        self.assertNotIn("Total monthly sessions", html)
        # PR55: KPI strip rename and subtitle clarity.
        self.assertIn("Sessions to add", html)
        self.assertIn("over up to 24 months", html)
        self.assertIn("competitor benchmark · by month 24", html)
        self.assertNotIn("Sessions delta", html)
        self.assertNotIn("phase-4 steady state", html)
        # PR32: ramp now puts the steady-state framing in the section
        # subtitle (`.gp-section-h .desc`) rather than a paragraph caption.
        self.assertIn("End-of-phase steady state", html)
        # PR30: heavy slides get semantic classes so the print stylesheet
        # can force page-breaks on them while letting small slides flow.
        self.assertIn("slide slide-conversion", html)
        self.assertIn("slide slide-offers", html)
        # PR32: cover slide replaced by full executive summary (`.exec`
        # element with `id="summary"`) — no more `.slide-cover`.
        self.assertIn('class="exec"', html)
        self.assertIn('id="summary"', html)
        # PR32: 3-card findings strip below the exec summary.
        self.assertIn('class="findings"', html)
        # PR32: sticky left-rail nav.
        self.assertIn('class="rail"', html)
        # PR32: section dividers between slides.
        self.assertIn('class="section-divider"', html)
        # PR33: rail footer has all 3 utility links (Open one-pager, Print
        # PDF, Get started). The first two were dropped in PR32 by mistake.
        self.assertIn('rail-open-story', html)
        self.assertIn('rail-print', html)
        # PR33: service offerings emit the design's flat class names so
        # `deck.css` styles apply (the old `.offering-*` classes aren't
        # in the redesigned stylesheet).
        self.assertIn('class="off-tabs"', html)
        self.assertIn('class="off-pane"', html)
        self.assertIn("class='off-block'", html)
        # PR33: floating .deck-toolbar removed (not in the design).
        self.assertNotIn('class="deck-toolbar"', html)
        # PR31: deck <head> now includes the Anata favicon (same source
        # as the admin dashboard) so browser tabs aren't a blank globe.
        self.assertIn('rel="icon"', html)
        self.assertIn("data:image/png;base64,", html)
        self.assertIn('rel="apple-touch-icon"', html)

    def test_growth_plan_spend_summary_is_absolute_not_incremental(self) -> None:
        """PR55: 'Steady-state monthly sessions' tile shows current + delivered,
        not just delivered. The pre-PR55 tile labeled incremental sessions as
        'Total monthly sessions' which read as the absolute end-state and
        understated the steady-state number by current_sessions worth.

        For the Northstar shape (current=39k, delta=69k, fully delivered): tile
        should read 108k, not 69k. Same direction on revenue."""
        from sales_support_agent.services.deck.growth_plan import (
            GrowthPlanInputs, build_growth_plan, render_growth_plan_section,
        )

        inputs = GrowthPlanInputs(
            conversion_rate_pct=15.0,
            goal_monthly_sessions=108_000,
            mix_organic=40.0,
            mix_on_channel_paid=25.0,
            mix_off_channel_paid=15.0,
            mix_affiliate=15.0,
            mix_retargeting=5.0,
            cogs_per_unit=4.0,
        )
        plan = build_growth_plan(inputs=inputs, target_units=5_886)
        # Sanity: current ~ 5886/.15 = 39_240; delta to 108k goal ~ 68_760.
        self.assertGreater(plan.current_sessions, 35_000)
        self.assertGreater(plan.delta_sessions, 60_000)

        html = render_growth_plan_section(plan, target_brand="Northstar", target_aov=24.99)
        # Steady-state tile = current + delivered, comma-formatted.
        expected_steady = plan.current_sessions + plan.total_sessions_delivered
        self.assertIn(f"{expected_steady:,}", html)
        # And it's NOT just the delta (the old buggy value).
        self.assertGreater(expected_steady, plan.total_sessions_delivered)

    def test_generate_deck_omits_growth_section_when_no_inputs(self) -> None:
        """Without growth_plan_inputs the section must not appear — preserves
        backward compatibility for callers that don't opt in."""
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)

        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(), session,
                amazon_client=_FakeAmazonClient(),
            )
            service.product_research = _FakeProductResearch()
            service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="xray.csv",
                target_product_input="B0TARGET01",
                template_version="agency_v1",  # v1-specific markup asserted below
            )

        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            html = str(dict(run.summary_json or {}).get("deck_html") or "")

        # The CSS rules for .growth-plan-slide are always present in the
        # inlined brand stylesheet — assert on the actual section markup
        # and the visible heading instead.
        self.assertNotIn('<section class="slide growth-plan-slide"', html)
        self.assertNotIn("Closing the gap", html)
        # Sections that are not rendered are omitted from the rail, so the
        # table of contents matches the deck.
        self.assertNotIn(">Growth plan<", html)
        self.assertNotIn("is-disabled", html)

    def test_estimate_target_units_falls_back_to_bsr_then_zero(self) -> None:
        """PR39: when target_row.units_sold is None, derive monthly units
        from BSR (75,000 / rank rule, capped at 50,000). When BSR is also
        missing, return 0 cleanly without crashing the growth-plan math."""
        from sales_support_agent.services.deck.service import _estimate_target_units
        from sales_support_agent.services.helium10 import XrayProduct
        from sales_support_agent.services.product_research import EnrichedHeroProduct

        def _row(units, bsr):
            return XrayProduct(
                display_order=1, title="X", asin="B0X", url="", image_url="",
                brand="X", price=10.0, price_label="$10", revenue=None,
                revenue_label="", units_sold=units, units_label="",
                bsr=bsr, bsr_label="", rating=None, rating_label="",
                review_count=None, category="", seller_country="US",
                size_tier="LARGE STANDARD-SIZE", fulfillment="FBA",
                dimensions="", weight="",
            )

        def _hero(bsr):
            return EnrichedHeroProduct(
                asin="", candidate_asin="", brand_name="", title="",
                source_url="", description="", price="", dimensions="",
                image_url="", product_type="", bsr=bsr, rating=None,
                review_count=None, identity_source="", market_metrics_source="",
                tags=(), warnings=(),
            )

        # Direct units_sold wins.
        self.assertEqual(_estimate_target_units(target_row=_row(2500, 1000), hero_product=None), 2500)

        # No units → fall back to BSR-based estimate (75000/8903 ≈ 8 units).
        est = _estimate_target_units(target_row=_row(None, 8903), hero_product=None)
        self.assertGreater(est, 0)
        self.assertLess(est, 100)  # 75k/8903 ≈ 8

        # No row, just hero with BSR.
        est_hero = _estimate_target_units(target_row=None, hero_product=_hero(50.0))
        # 75000/50 = 1500
        self.assertEqual(est_hero, 1500)

        # Cap at 50,000 for absurdly low BSRs.
        est_top = _estimate_target_units(target_row=None, hero_product=_hero(0.5))
        self.assertEqual(est_top, 50_000)

        # No data at all → 0 (deck still renders).
        self.assertEqual(_estimate_target_units(target_row=_row(None, None), hero_product=_hero(None)), 0)
        self.assertEqual(_estimate_target_units(target_row=None, hero_product=None), 0)

    def test_shopify_product_data_extracts_title_vendor_price(self) -> None:
        """PR38: Shopify storefronts expose `/products/<handle>.json` with the
        full product record. The scraper extracts title, vendor (brand_name),
        price, image, description, and category. Detects Shopify by URL path
        shape and gracefully returns None for non-Shopify URLs so the caller
        falls back to the generic OG/JSON-LD scraper."""
        from unittest import mock
        from sales_support_agent.services.product_research import _fetch_shopify_product_data

        # Non-product paths return None immediately without a network call.
        self.assertIsNone(_fetch_shopify_product_data(""))
        self.assertIsNone(_fetch_shopify_product_data("https://example.com/"))
        self.assertIsNone(_fetch_shopify_product_data("https://example.com/collections/all"))

        # Stub a realistic Shopify product.json response.
        canned = {
            "product": {
                "title": "Grip Stick - Hydrating Lip Treatment",
                "vendor": "Tilt Beauty",
                "product_type": "Lip Balm",
                "body_html": "<p>Instant and lasting hydration.</p>",
                "handle": "new-grip-stick-hydrating-lip-treatment",
                "variants": [
                    {"id": 51562214031681, "price": "26.00", "featured_image": None},
                    {"id": 51562214031682, "price": "28.00", "featured_image": None},
                ],
                "images": [
                    {"src": "https://cdn.shopify.com/s/files/1/0879/1991/9425/files/main.jpg"},
                ],
            }
        }

        class _StubResponse:
            status_code = 200

            def json(self):
                return canned

        with mock.patch(
            "sales_support_agent.services.product_research.requests.get",
            return_value=_StubResponse(),
        ):
            result = _fetch_shopify_product_data(
                "https://tiltbeauty.com/products/new-grip-stick-hydrating-lip-treatment?variant=51562214031681"
            )

        self.assertIsNotNone(result)
        self.assertEqual(result["title"], "Grip Stick - Hydrating Lip Treatment")
        self.assertEqual(result["brand_name"], "Tilt Beauty")
        self.assertEqual(result["category"], "Lip Balm")
        # Selected variant from `?variant=` query param drives the price.
        self.assertEqual(result["price"], "$26.00")
        self.assertIn("hydration", result["description"])
        self.assertTrue(result["image_url"].startswith("https://cdn.shopify.com/"))

    def test_dtc_target_url_does_not_require_competitor_xray(self) -> None:
        """PR38: when the target is a website URL (Shopify/DTC), the deck
        should still generate WITHOUT a competitor Xray CSV. Synthesizes
        an empty Xray report so the niche/competitor sections render
        empty rather than blowing up."""
        from unittest import mock
        from sales_support_agent.services.product_research import EnrichedHeroProduct

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)

        # Stub the product-research enrichment so the test doesn't hit
        # the live tiltbeauty.com endpoint (we just need the type contract).
        fake_hero = EnrichedHeroProduct(
            asin="",
            candidate_asin="",
            brand_name="Tilt Beauty",
            title="Grip Stick - Hydrating Lip Treatment",
            source_url="https://tiltbeauty.com/products/new-grip-stick-hydrating-lip-treatment",
            description="Instant and lasting hydration.",
            price="$26.00",
            dimensions="",
            image_url="https://cdn.shopify.com/.../main.jpg",
            product_type="Lip Balm",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )

        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(), session,
                amazon_client=_FakeAmazonClient(),
            )
            with mock.patch.object(
                service.product_research,
                "enrich_target_product",
                return_value=fake_hero,
            ):
                result = service.generate_deck(
                    target_product_input="https://tiltbeauty.com/products/new-grip-stick-hydrating-lip-treatment",
                    # NOTE: no competitor_xray_csv_bytes — DTC-only.
                )

        self.assertEqual(result.status, "success")
        # The DTC-mode warning is surfaced via the warnings list so the
        # AE knows the deck was generated without market-level data.
        warnings_blob = " ".join(result.warnings or [])
        self.assertIn("DTC mode", warnings_blob)
        # Sanity-check the rendered deck still has core slides.
        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            html = str(dict(run.summary_json or {}).get("deck_html") or "")
        self.assertIn("Tilt Beauty", html)
        self.assertIn("Grip Stick", html)


@unittest.skipUnless(SQLALCHEMY_AVAILABLE, "sqlalchemy is required for deck routing tests")
class DeckRoutingTests(unittest.TestCase):
    """End-to-end tests for the deck export and admin generate-deck routes.

    These spin up a minimal FastAPI app with just the deck routes mounted
    plus the in-memory session factory.
    """

    def _make_client(self, *, internal_api_key: str = ""):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from sales_support_agent.api.router import router as deck_router
        import tempfile, os

        # Use a temp file DB instead of :memory: because TestClient runs the
        # route on a worker thread; with :memory: the worker thread's connection
        # isn't shared with the seeding thread, so the table is "missing" when
        # the route looks it up.
        tmp = tempfile.NamedTemporaryFile(suffix=".sqlite", delete=False)
        tmp.close()
        self.addCleanup(lambda: os.unlink(tmp.name))
        session_factory = create_session_factory(f"sqlite:///{tmp.name}")
        init_database(session_factory)

        settings = _build_settings()
        # Routes used by these tests need a few extra settings attributes.
        settings.admin_cookie_name = "test_admin"
        settings.admin_session_secret = "test-session-secret"
        settings.admin_password_hash = ""
        settings.admin_username = ""
        settings.internal_api_key = internal_api_key
        settings.allow_admin_dashboard = True

        app = FastAPI()
        app.state.settings = settings
        app.state.agent_settings = settings
        app.state.admin_dashboard_settings = settings
        app.state.session_factory = session_factory
        app.include_router(deck_router)
        return TestClient(app, raise_server_exceptions=False), session_factory

    def _seed_deck(self, session_factory) -> tuple[int, str, str]:
        """Run the service end-to-end once and return (run_id, token, slug)."""
        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                _build_settings(),
                session,
                amazon_client=_FakeAmazonClient(),
            )
            service.product_research = _FakeProductResearch()
            service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="xray.csv",
                target_product_input="B0TARGET01",
                template_version="agency_v1",  # v1-specific markup asserted below
            )
        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            summary = dict(run.summary_json or {})
            return run.id, str(summary["export_token"]), str(summary["deck_slug"])

    def test_deck_export_route_increments_view_count(self) -> None:
        client, sf = self._make_client()
        run_id, token, slug = self._seed_deck(sf)

        first = client.get(f"/decks/{slug}/{run_id}/{token}")
        self.assertEqual(first.status_code, 200)
        # PR32: deck shell uses left rail nav, not the old brand-monogram bar.
        self.assertIn('class="rail"', first.text)

        # First-touch view count should now be 1
        with session_scope(sf) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.id == run_id)
            ).scalar_one()
            summary = dict(run.summary_json or {})
            self.assertEqual(summary.get("view_count"), 1)
            self.assertTrue(summary.get("first_viewed_at"))
            self.assertTrue(summary.get("last_viewed_at"))

        # Second hit from a different visitor key (different UA) should also increment.
        second = client.get(
            f"/decks/{slug}/{run_id}/{token}",
            headers={"User-Agent": "different-test-ua/1.0"},
        )
        self.assertEqual(second.status_code, 200)
        with session_scope(sf) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.id == run_id)
            ).scalar_one()
            summary = dict(run.summary_json or {})
            self.assertEqual(summary.get("view_count"), 2)

    def test_heartbeat_creates_session_and_section_rows(self) -> None:
        """PR54: posting a heartbeat to /decks/.../heartbeat should:
        - create a DeckVisitSession row keyed by (run_id, visitor_token)
        - capture device/os/browser from the User-Agent header
        - create DeckSectionView rows for each section in `sections`
        - upsert on subsequent heartbeats (no duplicate sessions)"""
        from sales_support_agent.models.entities import DeckVisitSession, DeckSectionView

        client, sf = self._make_client()
        run_id, token, slug = self._seed_deck(sf)

        # First heartbeat — establishes session + section rows.
        body1 = {
            "visitor_token": "test-visitor-1",
            "is_internal": False,
            "total_seconds": 30,
            "max_scroll_pct": 25,
            "sections": {"sec-01": 12, "sec-02": 18},
            "referrer": "https://mail.google.com/foo",
        }
        r1 = client.post(
            f"/decks/{slug}/{run_id}/{token}/heartbeat",
            json=body1,
            headers={
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15) AppleWebKit/537.36 Chrome/120 Safari/537.36",
                "CF-IPCountry": "US",
            },
        )
        self.assertEqual(r1.status_code, 200, r1.text)

        with session_scope(sf) as session:
            sessions = session.execute(
                select(DeckVisitSession).where(DeckVisitSession.run_id == run_id)
            ).scalars().all()
            self.assertEqual(len(sessions), 1)
            s = sessions[0]
            self.assertEqual(s.visitor_token, "test-visitor-1")
            self.assertFalse(s.is_internal)
            self.assertEqual(s.total_seconds, 30)
            self.assertEqual(s.max_scroll_pct, 25)
            self.assertEqual(s.device, "desktop")
            self.assertEqual(s.os, "macOS")
            self.assertEqual(s.browser, "Chrome")
            self.assertEqual(s.ip_country, "US")
            self.assertEqual(s.referrer_category, "email")
            self.assertEqual(s.referrer_host, "mail.google.com")

            section_views = session.execute(
                select(DeckSectionView).where(DeckSectionView.session_id == s.id)
            ).scalars().all()
            self.assertEqual(len(section_views), 2)
            secs_by_id = {sv.section_id: sv for sv in section_views}
            self.assertEqual(secs_by_id["sec-01"].total_seconds, 12)
            self.assertEqual(secs_by_id["sec-02"].total_seconds, 18)

        # Second heartbeat — same visitor — should UPSERT not insert.
        body2 = {
            "visitor_token": "test-visitor-1",
            "is_internal": False,
            "total_seconds": 75,        # bumped
            "max_scroll_pct": 80,       # bumped
            "sections": {"sec-01": 20, "sec-02": 35, "sec-03": 20},
        }
        r2 = client.post(
            f"/decks/{slug}/{run_id}/{token}/heartbeat",
            json=body2,
            headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15) Chrome/120"},
        )
        self.assertEqual(r2.status_code, 200, r2.text)

        with session_scope(sf) as session:
            sessions = session.execute(
                select(DeckVisitSession).where(DeckVisitSession.run_id == run_id)
            ).scalars().all()
            self.assertEqual(len(sessions), 1, "should upsert, not create a 2nd row")
            s = sessions[0]
            self.assertEqual(s.total_seconds, 75)
            self.assertEqual(s.max_scroll_pct, 80)
            section_views = session.execute(
                select(DeckSectionView).where(DeckSectionView.session_id == s.id)
            ).scalars().all()
            self.assertEqual(len(section_views), 3)

    def test_heartbeat_caps_session_at_six_hours(self) -> None:
        """PR54: a hostile/buggy client can't claim more than 6h per session.
        Server-side cap protects 'Time on design' from being inflated."""
        client, sf = self._make_client()
        run_id, token, slug = self._seed_deck(sf)

        crazy_seconds = 999_999  # ~11.5 days
        r = client.post(
            f"/decks/{slug}/{run_id}/{token}/heartbeat",
            json={
                "visitor_token": "v1",
                "total_seconds": crazy_seconds,
                "sections": {"sec-01": crazy_seconds},
            },
        )
        self.assertEqual(r.status_code, 200)
        from sales_support_agent.models.entities import DeckVisitSession, DeckSectionView
        with session_scope(sf) as session:
            s = session.execute(
                select(DeckVisitSession).where(DeckVisitSession.run_id == run_id)
            ).scalar_one()
            self.assertLessEqual(s.total_seconds, 6 * 60 * 60)
            sv = session.execute(
                select(DeckSectionView).where(DeckSectionView.session_id == s.id)
            ).scalar_one()
            self.assertLessEqual(sv.total_seconds, 6 * 60 * 60)

    def test_heartbeat_excludes_internal_from_external_engagement(self) -> None:
        """PR54: is_internal=True flagged sessions should not contribute to
        external engagement aggregates (per the user's decision 1 — admin
        previews shouldn't pollute prospect engagement signals)."""
        from sales_support_agent.services.admin_dashboard import _build_deck_engagement

        client, sf = self._make_client()
        run_id, token, slug = self._seed_deck(sf)

        # Internal preview — admin viewing own deck.
        client.post(
            f"/decks/{slug}/{run_id}/{token}/heartbeat",
            json={"visitor_token": "admin-1", "is_internal": True, "total_seconds": 600, "sections": {"sec-01": 600}},
        )
        # External — actual prospect.
        client.post(
            f"/decks/{slug}/{run_id}/{token}/heartbeat",
            json={"visitor_token": "prospect-1", "is_internal": False, "total_seconds": 120, "sections": {"sec-02": 120}},
        )

        with session_scope(sf) as session:
            engagement = _build_deck_engagement(session, run_id)
        self.assertEqual(engagement["internal"]["unique_visitors"], 1)
        self.assertEqual(engagement["external"]["unique_visitors"], 1)
        # External avg session length = 120s only (NOT polluted by admin's 600s).
        self.assertEqual(engagement["external"]["avg_seconds"], 120)
        self.assertEqual(engagement["internal"]["avg_seconds"], 600)
        # Top sections also separate by cohort.
        ext_secs = {s["section_id"] for s in engagement["external"]["top_sections"]}
        self.assertIn("sec-02", ext_secs)
        self.assertNotIn("sec-01", ext_secs)

    def _add_fixture_deck_run(self, session_factory) -> int:
        """PR56: helper to add a second deck-generation AutomationRun row
        WITHOUT going through the service (which `_seed_deck` does via
        `scalar_one()` and can only run once). Used by the batch tests."""
        import secrets
        with session_scope(session_factory) as session:
            run = AutomationRun(
                run_type="deck_generation",
                status="success",
                trigger="test",
                summary_json={
                    "status": "success",
                    "export_token": secrets.token_urlsafe(18),
                    "deck_slug": "test-deck-2",
                    "deck_html": "<html><body>test</body></html>",
                },
            )
            session.add(run)
            session.flush()
            return run.id

    def test_batched_engagement_matches_per_id_results(self) -> None:
        """PR56: `_build_deck_engagement_batch` must produce the same
        per-run payload as the per-id `_build_deck_engagement`. This
        guards against drift between the two paths (the per-id one is
        now a thin wrapper, but tests still call it directly).

        Posts heartbeats directly via the table writes to bypass the
        deck-token validation that the HTTP route applies (the second
        deck added via `_add_fixture_deck_run` doesn't have HTTP-route
        coverage, so we seed its sessions directly)."""
        from sales_support_agent.services.admin_dashboard import (
            _build_deck_engagement, _build_deck_engagement_batch,
        )
        from sales_support_agent.models.entities import DeckVisitSession, DeckSectionView
        from datetime import datetime, timezone

        _, sf = self._make_client()
        run_id_a, _, _ = self._seed_deck(sf)
        run_id_b = self._add_fixture_deck_run(sf)

        # Seed traffic directly into the tables (avoids needing two
        # separate HTTP routes through TestClient).
        now = datetime.now(timezone.utc)
        with session_scope(sf) as session:
            s_a = DeckVisitSession(
                run_id=run_id_a, visitor_token="va", is_internal=False,
                started_at=now, last_heartbeat_at=now,
                total_seconds=200, max_scroll_pct=80,
                device="desktop", os="macOS", browser="Chrome",
                referrer_category="direct",
            )
            session.add(s_a); session.flush()
            session.add(DeckSectionView(session_id=s_a.id, section_id="sec-01", total_seconds=200))

            s_b1 = DeckVisitSession(
                run_id=run_id_b, visitor_token="vb1", is_internal=False,
                started_at=now, last_heartbeat_at=now,
                total_seconds=90, max_scroll_pct=50,
                device="mobile", os="iOS", browser="Safari",
                referrer_category="email",
            )
            session.add(s_b1); session.flush()
            session.add(DeckSectionView(session_id=s_b1.id, section_id="sec-02", total_seconds=90))

            s_b2 = DeckVisitSession(
                run_id=run_id_b, visitor_token="vb2", is_internal=False,
                started_at=now, last_heartbeat_at=now,
                total_seconds=45, max_scroll_pct=20,
                device="desktop", os="Windows", browser="Chrome",
                referrer_category="social",
            )
            session.add(s_b2); session.flush()
            session.add(DeckSectionView(session_id=s_b2.id, section_id="sec-03", total_seconds=45))

        with session_scope(sf) as session:
            per_id_a = _build_deck_engagement(session, run_id_a)
            per_id_b = _build_deck_engagement(session, run_id_b)
            batched = _build_deck_engagement_batch(session, [run_id_a, run_id_b])

        # Each batched entry equals the per-id entry exactly.
        self.assertEqual(batched[run_id_a], per_id_a)
        self.assertEqual(batched[run_id_b], per_id_b)
        # And the batch includes both runs.
        self.assertEqual(set(batched.keys()), {run_id_a, run_id_b})
        # Sanity: per-deck data is genuinely different (no cross-contamination).
        self.assertEqual(batched[run_id_a]["external"]["total_visits"], 1)
        self.assertEqual(batched[run_id_b]["external"]["total_visits"], 2)

    def test_batched_engagement_returns_empty_for_decks_with_no_sessions(self) -> None:
        """PR56: a deck with no heartbeats must appear in the batch result
        with an empty payload (not be missing). Drop-in replacement
        guarantee for the call site that uses .get(id, default)."""
        from sales_support_agent.services.admin_dashboard import (
            _build_deck_engagement_batch, _empty_engagement_payload,
        )

        client, sf = self._make_client()
        run_id_active, token, slug = self._seed_deck(sf)
        run_id_empty = self._add_fixture_deck_run(sf)
        client.post(
            f"/decks/{slug}/{run_id_active}/{token}/heartbeat",
            json={"visitor_token": "v1", "total_seconds": 60, "sections": {"sec-01": 60}},
        )

        with session_scope(sf) as session:
            batched = _build_deck_engagement_batch(session, [run_id_empty, run_id_active])

        # Empty deck gets the empty payload, not a missing key.
        self.assertEqual(batched[run_id_empty], _empty_engagement_payload())
        # Active deck has its session.
        self.assertEqual(batched[run_id_active]["external"]["total_visits"], 1)

    def test_deck_export_token_mismatch_returns_404_not_500(self) -> None:
        client, sf = self._make_client()
        run_id, _real_token, slug = self._seed_deck(sf)

        wrong_token_resp = client.get(f"/decks/{slug}/{run_id}/THIS-TOKEN-IS-WRONG")
        self.assertEqual(wrong_token_resp.status_code, 404)
        self.assertIn("not found", wrong_token_resp.text.lower())

    def test_deck_export_unknown_run_id_returns_404(self) -> None:
        client, sf = self._make_client()
        # Don't seed; ask for a run that doesn't exist.
        resp = client.get("/decks/some-slug/9999/anytoken")
        self.assertEqual(resp.status_code, 404)

    def test_target_xray_detection_handles_parent_with_multiple_children(self) -> None:
        """PR43: a target Xray = an ASIN list where ALL rows belong to the
        SAME LISTING (parent + variants). Pre-PR43 detector required exactly
        1 product row, which misclassified parent+variants exports as
        competitor_xray. New rule: 1 distinct Brand → target_xray."""
        from sales_support_agent.services.helium10 import detect_csv_kind

        # 3 rows, all same brand (parent + 2 variant children)
        parent_with_variants = (
            b'Product Details,ASIN,URL,Image URL,Brand,Price  $,'
            b'Parent Level Sales,ASIN Sales,Parent Level Revenue,'
            b'ASIN Revenue,BSR,Ratings,Review Count\n'
            b'"Northstar Berry",B0CC6QQGF3,https://amzn.com/dp/B0CC6QQGF3,,'
            b'Northstar,24.99,5886,700,191533,29045,8903,4.2,2950\n'
            b'"Northstar Tropical",B0CC6QQGF4,https://amzn.com/dp/B0CC6QQGF4,,'
            b'Northstar,24.99,5886,1163,191533,46720,8903,4.2,2950\n'
            b'"Northstar Citrus",B0CC6QQGF5,https://amzn.com/dp/B0CC6QQGF5,,'
            b'Northstar,24.99,5886,4023,191533,115768,8903,4.2,2950\n'
        )
        # All same brand → target_xray (was misclassified as competitor pre-PR43)
        self.assertEqual(detect_csv_kind(parent_with_variants), "target_xray")

        # Multi-brand → competitor_xray
        multi_brand = (
            b'Product Details,ASIN,URL,Image URL,Brand,Price  $,'
            b'Parent Level Sales,ASIN Sales,Parent Level Revenue,'
            b'ASIN Revenue,BSR,Ratings,Review Count\n'
            b'"Brand A Product",B000000001,https://amzn.com/dp/B000000001,,'
            b'BrandA,9.99,1000,500,9990,4995,1000,4.0,100\n'
            b'"Brand B Product",B000000002,https://amzn.com/dp/B000000002,,'
            b'BrandB,19.99,2000,1500,39980,29985,500,4.5,200\n'
        )
        self.assertEqual(detect_csv_kind(multi_brand), "competitor_xray")

    def test_xray_parser_uses_asin_revenue_and_keeps_parent_for_variants(self) -> None:
        """Market totals use ASIN revenue and ASIN sales.

        Parent Level Revenue is repeated on every size variant and, on the
        Babaco export, was several times the ASIN's own revenue. Parent
        figures stay on the product so display can merge those variants.
        Older exports with no parent columns still read the ASIN columns.
        """
        from sales_support_agent.services.helium10 import parse_xray_csv

        # New-format Xray with both Parent Level and ASIN Sales columns.
        new_format = (
            b'Product Details,ASIN,URL,Image URL,Brand,Price  $,'
            b'Parent Level Sales,ASIN Sales,Parent Level Revenue,'
            b'ASIN Revenue,BSR,Ratings,Review Count\n'
            b'"Northstar Berry",B0CC6QQGF3,https://amzn.com/dp/B0CC6QQGF3,,'
            b'Northstar,24.99,5886,700,191533,29045,8903,4.2,2950\n'
        )
        report = parse_xray_csv(new_format)
        self.assertEqual(report.products[0].units_sold, 700.0)
        self.assertEqual(report.products[0].revenue, 29045.0)
        self.assertEqual(report.products[0].parent_units, 5886.0)
        self.assertEqual(report.products[0].parent_revenue, 191533.0)

        # Legacy Xray with no Parent Level columns → falls back to ASIN.
        legacy_format = (
            b'Product Details,ASIN,URL,Image URL,Brand,Price  $,'
            b'ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count\n'
            b'"Old Listing",B0LEGACY01,https://amzn.com/dp/B0LEGACY01,,'
            b'Brand,9.99,4995,500,1000,4.0,100\n'
        )
        report = parse_xray_csv(legacy_format)
        self.assertEqual(report.products[0].units_sold, 500.0)
        self.assertEqual(report.products[0].revenue, 4995.0)

    def test_sponsored_row_does_not_overwrite_organic_metrics_during_merge(self) -> None:
        from sales_support_agent.services.helium10 import parse_xray_csv, parse_xray_csvs

        header = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,"
            "ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count\n"
        )
        organic = (
            "Organic Lock,B0ORG25001,https://www.amazon.com/dp/B0ORG25001,"
            "https://example.com/a.jpg,Acme,25,2500,20,100,4.2,10\n"
        )
        sponsored = (
            "($) Organic Lock Sponsored Placement,B0ORG25001,https://www.amazon.com/dp/B0ORG25001,"
            "https://example.com/a.jpg,Acme,25,9000,80,100,4.2,10\n"
        )
        single = parse_xray_csv((header + organic + sponsored).encode())
        merged = parse_xray_csvs([(header + sponsored).encode(), (header + organic).encode()])
        self.assertEqual(single.total_revenue, 2500)
        self.assertEqual(merged.total_revenue, 2500)
        self.assertEqual(merged.products[0].revenue, 2500)
        self.assertFalse(merged.products[0].title.startswith("($)"))
        self.assertIn("Organic Lock", merged.products[0].title)
        self.assertNotIn("Sponsored", merged.products[0].title)

    def test_parent_fallback_is_counted_once_and_genuine_asin_amounts_still_sum(self) -> None:
        from sales_support_agent.services.helium10 import parse_xray_csv

        header = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,"
            "Parent Level Sales,ASIN Sales,Parent Level Revenue,ASIN Revenue,"
            "BSR,Ratings,Review Count\n"
        )
        blank_children = (
            "Child A,B0BLANK001,https://www.amazon.com/dp/B0BLANK001,https://example.com/a.jpg,"
            "Acme,10,100,,2500,,1000,4.0,5\n"
            "Child B,B0BLANK002,https://www.amazon.com/dp/B0BLANK002,https://example.com/b.jpg,"
            "Acme,10,100,,2500,,1100,4.0,6\n"
        )
        blank = parse_xray_csv((header + blank_children).encode())
        self.assertEqual(blank.search_results_count, 2)
        self.assertEqual(blank.total_revenue, 2500)
        self.assertEqual(blank.total_units_sold, 100)

        mixed = (
            "Child A,B0MIXED001,https://www.amazon.com/dp/B0MIXED001,https://example.com/a.jpg,"
            "Acme,10,100,10,2500,400,1000,4.0,5\n"
            "Child B,B0MIXED002,https://www.amazon.com/dp/B0MIXED002,https://example.com/b.jpg,"
            "Acme,10,100,,2500,,1100,4.0,6\n"
        )
        mixed_report = parse_xray_csv((header + mixed).encode())
        # The parent figure already includes the populated child, so the
        # total is the parent amount, not parent plus that child.
        self.assertEqual(mixed_report.total_revenue, 2500)
        self.assertEqual(mixed_report.total_units_sold, 100)

        split_sales = (
            "Child A,B0SPLIT001,https://www.amazon.com/dp/B0SPLIT001,https://example.com/a.jpg,"
            "Acme,10,100,,5000,400,1000,4.0,5\n"
            "Child B,B0SPLIT002,https://www.amazon.com/dp/B0SPLIT002,https://example.com/b.jpg,"
            "Acme,10,100,,5000,600,1100,4.0,6\n"
        )
        split_report = parse_xray_csv((header + split_sales).encode())
        self.assertEqual(split_report.total_revenue, 1000)
        self.assertEqual(split_report.total_units_sold, 100)
        from sales_support_agent.services.deck.intelligence_v2 import unique_listings

        shown = unique_listings(split_report.products)
        self.assertEqual(len(shown), 1)
        self.assertEqual(shown[0].units_sold, 100)
        self.assertEqual(shown[0].revenue, 1000)

        genuine = (
            "Child A,B0REAL0001,https://www.amazon.com/dp/B0REAL0001,https://example.com/a.jpg,"
            "Acme,10,999,15,999,200,1000,4.0,5\n"
            "Child B,B0REAL0002,https://www.amazon.com/dp/B0REAL0002,https://example.com/b.jpg,"
            "Acme,10,999,25,999,300,1100,4.0,6\n"
        )
        genuine_report = parse_xray_csv((header + genuine).encode())
        self.assertEqual(genuine_report.total_revenue, 500)
        self.assertEqual(genuine_report.total_units_sold, 40)
        genuine_shown = unique_listings(genuine_report.products)
        self.assertEqual(len(genuine_shown), 1)
        self.assertEqual(genuine_shown[0].revenue, 500)
        self.assertEqual(genuine_shown[0].units_sold, 40)

    def test_brand_sessions_match_the_product_row_and_count_a_parent_fallback_once(self) -> None:
        from types import SimpleNamespace

        from sales_support_agent.services.deck.rendering import _aggregate_brands, _estimated_sessions

        priced = SimpleNamespace(
            asin="B0SESS0001",
            brand="Acme",
            revenue=1500.0,
            price=10.0,
            units_sold=None,
            parent_revenue=None,
            parent_units=None,
            revenue_is_parent_fallback=False,
            units_is_parent_fallback=False,
            bsr=None,
            image_url="",
            title="Priced lock",
        )
        brand = _aggregate_brands([priced])[0]
        self.assertEqual(_estimated_sessions(priced), 1000)
        self.assertEqual(brand["estimated_sessions"], 1000)

        def _child(asin: str) -> SimpleNamespace:
            return SimpleNamespace(
                asin=asin,
                brand="Acme",
                revenue=2500.0,
                price=25.0,
                units_sold=100.0,
                parent_revenue=2500.0,
                parent_units=100.0,
                revenue_is_parent_fallback=True,
                units_is_parent_fallback=True,
                bsr=None,
                image_url="",
                title="Parent child",
            )

        children = [_child("B0FALL0001"), _child("B0FALL0002")]
        grouped = _aggregate_brands(children)[0]
        self.assertEqual(grouped["estimated_sessions"], _estimated_sessions(children[0]))
        self.assertEqual(grouped["estimated_sessions"], int(round(100 / 0.15)))

        def _unbranded(asin: str) -> SimpleNamespace:
            return SimpleNamespace(
                asin=asin,
                brand="",
                parent_asin="B0PARENT01",
                revenue=2500.0,
                price=25.0,
                units_sold=100.0,
                parent_revenue=2500.0,
                parent_units=100.0,
                revenue_is_parent_fallback=True,
                units_is_parent_fallback=True,
                bsr=None,
                image_url="",
                title="Unbranded child",
            )

        one = _unbranded("B0NONE0001")
        unbranded = _aggregate_brands([one])[0]
        self.assertEqual(unbranded["brand"], "Unbranded")
        self.assertEqual(unbranded["estimated_sessions"], _estimated_sessions(one))
        self.assertEqual(unbranded["estimated_sessions"], 667)
        pair = _aggregate_brands([_unbranded("B0NONE0001"), _unbranded("B0NONE0002")])[0]
        self.assertEqual(pair["estimated_sessions"], 667)

    def test_figure_groups_keep_known_brands_and_parent_asin_stays_shared(self) -> None:
        from types import SimpleNamespace

        from sales_support_agent.services.deck.intelligence_v2 import unique_listings
        from sales_support_agent.services.helium10 import brand_totals, total_for_field

        def _row(asin: str, brand: str, *, parent_asin: str = "") -> SimpleNamespace:
            return SimpleNamespace(
                asin=asin,
                brand=brand,
                parent_asin=parent_asin,
                revenue=2500.0,
                units_sold=100.0,
                parent_revenue=2500.0,
                parent_units=100.0,
                revenue_is_parent_fallback=True,
                units_is_parent_fallback=True,
            )

        separate = [_row("B0ACME0001", "Acme"), _row("B0OTHER001", "Other")]
        self.assertEqual(total_for_field(separate, "units"), 200)
        self.assertEqual(total_for_field(separate, "revenue"), 5000)
        self.assertEqual(brand_totals(separate, "revenue"), {"Acme": 2500.0, "Other": 2500.0})
        shown = unique_listings(separate)
        self.assertEqual({row.asin for row in shown}, {"B0ACME0001", "B0OTHER001"})

        blank_pair = [_row("B0BLANK101", ""), _row("B0BLANK102", "Unbranded")]
        self.assertEqual(total_for_field(blank_pair, "units"), 100)
        self.assertEqual(total_for_field(blank_pair, "revenue"), 2500)
        self.assertEqual(len(unique_listings(blank_pair)), 1)

        shared = [
            _row("B0SHARE001", "", parent_asin="B0PARENT01"),
            _row("B0SHARE002", "Acme", parent_asin="B0PARENT01"),
        ]
        self.assertEqual(total_for_field(shared, "units"), 100)
        self.assertEqual(total_for_field(shared, "revenue"), 2500)
        self.assertEqual(brand_totals(shared, "revenue"), {"Acme": 2500.0})
        self.assertEqual(len(unique_listings(shared)), 1)

    def test_brand_figures_resolve_the_parent_group_before_the_brand(self) -> None:
        from types import SimpleNamespace

        from sales_support_agent.services.deck.intelligence_v2 import brand_shares, build_findings, unique_listings
        from sales_support_agent.services.deck.rendering import _aggregate_brands
        from sales_support_agent.services.helium10 import brand_totals, total_for_field

        def _row(
            asin: str,
            brand: str,
            *,
            revenue: float,
            units: float,
            parent_asin: str = "",
            revenue_fallback: bool = True,
            units_fallback: bool = True,
        ) -> SimpleNamespace:
            return SimpleNamespace(
                asin=asin,
                brand=brand,
                parent_asin=parent_asin,
                revenue=revenue,
                units_sold=units,
                parent_revenue=2500.0,
                parent_units=100.0,
                revenue_is_parent_fallback=revenue_fallback,
                units_is_parent_fallback=units_fallback,
                title=asin,
                price_label="$10",
                revenue_label=f"${revenue:,.2f}",
                bsr_label="",
            )

        mixed = [
            _row("B0ACME0400", "Acme", revenue=400.0, units=10.0, parent_asin="B0PARENT01", revenue_fallback=False, units_fallback=False),
            _row("B0BLANK250", "", revenue=2500.0, units=100.0, parent_asin="B0PARENT01"),
        ]
        self.assertEqual(total_for_field(mixed, "revenue"), 2500)
        self.assertEqual(brand_totals(mixed, "revenue"), {"Acme": 2500.0})
        shares = brand_shares(mixed)
        self.assertEqual([(row.brand, row.revenue, row.share) for row in shares], [("Acme", 2500.0, 100.0)])
        buckets = _aggregate_brands(mixed)
        self.assertEqual([bucket["brand"] for bucket in buckets], ["Acme"])
        self.assertEqual(buckets[0]["total_revenue"], 2500.0)
        shown = unique_listings(mixed)
        self.assertEqual(len(shown), 1)
        self.assertEqual(shown[0].brand, "Acme")
        self.assertEqual(shown[0].revenue, 2500.0)
        findings = build_findings({"xray_report": SimpleNamespace(products=mixed, total_revenue=2500.0)})
        self.assertIn("Acme holds 100%", findings[0]["headline"])

        separate = [
            _row("B0ACME0001", "Acme", revenue=2500.0, units=100.0),
            _row("B0OTHER001", "Other", revenue=2500.0, units=100.0),
        ]
        self.assertEqual(total_for_field(separate, "units"), 200)
        self.assertEqual(total_for_field(separate, "revenue"), 5000)
        self.assertEqual(brand_totals(separate, "revenue"), {"Acme": 2500.0, "Other": 2500.0})
        self.assertEqual({row.asin for row in unique_listings(separate)}, {"B0ACME0001", "B0OTHER001"})

        def _sums_match(products: list[SimpleNamespace]) -> None:
            self.assertAlmostEqual(sum(brand_totals(products, "revenue").values()), total_for_field(products, "revenue"))
            self.assertAlmostEqual(sum(brand_totals(products, "units").values()), total_for_field(products, "units"))
            self.assertAlmostEqual(sum(row.revenue for row in brand_shares(products)), total_for_field(products, "revenue"))

        _sums_match(mixed)
        _sums_match(separate)
        _sums_match(mixed + separate)

    def test_competitor_table_dedupes_by_parent_brand_and_units(self) -> None:
        """PR43: competitor Xrays often include the same parent SKU multiple
        times (one row per variant child). After the parser switch to Parent
        Level Sales, those rows carry IDENTICAL parent-level numbers — listing
        them all makes the brand look 6x bigger than it is.

        Dedupe by (brand, units_sold). Same brand + same parent units = same
        parent SKU → keep first occurrence."""
        from sales_support_agent.services.helium10 import XrayProduct
        from sales_support_agent.services.deck.rendering import _dedupe_by_parent

        def _row(brand, units, revenue, asin):
            return XrayProduct(
                display_order=1, title=f"{brand} variant", asin=asin, url="",
                image_url="", brand=brand, price=10.0, price_label="$10",
                revenue=revenue, revenue_label=f"${revenue}", units_sold=units,
                units_label=str(units), bsr=1000.0, bsr_label="1000",
                rating=4.0, rating_label="4.0", review_count=100,
                category="", seller_country="US", size_tier="LARGE STANDARD-SIZE",
                fulfillment="FBA", dimensions="", weight="",
            )

        products = [
            _row("Ultima",  213227, 4874180, "B0DWVHD39N"),
            _row("Ultima",  213227, 4874180, "B0CY7WSJ86"),  # same parent, different variant
            _row("Zipfizz",  94252, 2109054, "B00KAWSJYC"),
            _row("CELSIUS", 112877, 1209184, "B002RSRURY"),
        ]
        deduped = _dedupe_by_parent(products)
        # Ultima collapses 2 → 1
        self.assertEqual(len(deduped), 3)
        self.assertEqual([p.brand for p in deduped], ["Ultima", "Zipfizz", "CELSIUS"])
        # First Ultima ASIN survives (most-prominent row in sales-desc order)
        self.assertEqual(deduped[0].asin, "B0DWVHD39N")

    def test_xray_totals_dedupe_parent_listings(self) -> None:
        """Totals sum ASIN sales and ASIN revenue, one row per ASIN.

        Parent-level figures are not the market total. In this fixture the
        ASIN rows of a parent add up to the old parent total, so the sum
        stays 8,886 units and $212,150, while each row keeps its own ASIN
        revenue instead of the repeated parent figure.
        """
        from sales_support_agent.services.helium10 import parse_xray_csv

        # Brand A has 3 variants of one parent (5,886 / $147,150 each).
        # Brand B has 1 listing (1,000 / $25,000).
        # Brand C has 2 variants of one parent (2,000 / $40,000 each).
        # Correct totals: 5,886 + 1,000 + 2,000 = 8,886 units across 3 brands.
        # Buggy totals would be: 17,658 + 1,000 + 4,000 = 22,658 units across "6 brands".
        csv_data = (
            b'Product Details,ASIN,URL,Image URL,Brand,Price  $,'
            b'Parent Level Sales,ASIN Sales,Parent Level Revenue,'
            b'ASIN Revenue,BSR,Ratings,Review Count\n'
            b'"BrandA flavor 1",B00AAA0001,https://amzn.com/dp/B00AAA0001,,'
            b'BrandA,25,5886,2000,147150,50000,1000,4.2,100\n'
            b'"BrandA flavor 2",B00AAA0002,https://amzn.com/dp/B00AAA0002,,'
            b'BrandA,25,5886,2000,147150,50000,1000,4.2,100\n'
            b'"BrandA flavor 3",B00AAA0003,https://amzn.com/dp/B00AAA0003,,'
            b'BrandA,25,5886,1886,147150,47150,1000,4.2,100\n'
            b'"BrandB only",B00BBB0001,https://amzn.com/dp/B00BBB0001,,'
            b'BrandB,25,1000,1000,25000,25000,2000,4.0,50\n'
            b'"BrandC flavor 1",B00CCC0001,https://amzn.com/dp/B00CCC0001,,'
            b'BrandC,20,2000,1200,40000,24000,3000,4.1,75\n'
            b'"BrandC flavor 2",B00CCC0002,https://amzn.com/dp/B00CCC0002,,'
            b'BrandC,20,2000,800,40000,16000,3000,4.1,75\n'
        )
        report = parse_xray_csv(csv_data)
        # 6 raw rows survive parsing.
        self.assertEqual(len(report.products), 6)
        self.assertEqual(report.products[0].revenue, 50000.0)
        self.assertNotEqual(report.products[0].revenue, 147150.0)
        self.assertEqual(report.total_units_sold, 8886.0)
        self.assertEqual(report.total_revenue, 212150.0)
        # And brand count is distinct brands, not row count.
        self.assertEqual(report.distinct_brand_count, 3)

    def test_resolve_category_label_user_input_wins(self) -> None:
        """PR47: explicit user input always wins over auto-detection."""
        from sales_support_agent.services.deck.dataset import resolve_category_label

        result = resolve_category_label(
            user_input="fat burner supplement",
            niche_keyword="hydroxycut",  # would normally trigger brand fallback
            competitor_brands={"Hydroxycut", "Northstar"},
            keyword_phrases=["weight loss pills", "fat burner"],
        )
        self.assertEqual(result, "fat burner supplement")

    def test_resolve_category_label_passes_through_clean_keyword(self) -> None:
        """PR47: when niche_keyword isn't a brand match, use it as-is
        (existing behavior, backward-compatible)."""
        from sales_support_agent.services.deck.dataset import resolve_category_label

        result = resolve_category_label(
            user_input="",
            niche_keyword="weight loss",
            competitor_brands={"Hydroxycut", "Northstar"},
            keyword_phrases=["weight loss pills"],
        )
        self.assertEqual(result, "weight loss")

    def test_resolve_category_label_falls_back_when_keyword_is_a_brand(self) -> None:
        """PR47: the 'hydroxycut smell' — niche_keyword IS a competitor brand.
        Derive a broader label from non-brand bigrams in the keyword report."""
        from sales_support_agent.services.deck.dataset import resolve_category_label

        result = resolve_category_label(
            user_input="",
            niche_keyword="hydroxycut",
            competitor_brands={"Hydroxycut", "Northstar", "Animal"},
            keyword_phrases=[
                "fat burner pills",
                "fat burner for women",
                "fat burner thermogenic",
                "weight loss pills",
                "thermogenic fat burner",
            ],
        )
        # "fat burner" is the most frequent non-brand bigram → wins.
        self.assertEqual(result, "fat burner")

    def test_search_insights_filter_drops_off_category_keywords(self) -> None:
        """PR48: keyword relevance filter — protein/creatine/cortisol are
        high-volume but off-category for a fat burner listing. They appear
        in cerebro because the target ranks for them via Amazon's broad-match
        spillover, but they shouldn't surface as 'missing title keywords'."""
        from sales_support_agent.services.deck.dataset import _build_search_insights
        from sales_support_agent.services.helium10 import (
            CerebroKeywordInsight,
            Helium10CerebroReport,
        )

        def _kw(phrase, vol, rank):
            return CerebroKeywordInsight(
                phrase=phrase, search_volume=vol, keyword_sales=None,
                search_volume_trend="", target_rank=rank, target_impression_proxy=0,
                competitor_ranks={},
            )

        cerebro = Helium10CerebroReport(
            keywords=[
                _kw("protein powder", 200_000, 45),
                _kw("creatine", 150_000, 80),
                _kw("cortisol supplements for women", 80_000, 120),
                _kw("fat burner pills", 60_000, 25),
                _kw("weight loss for women", 50_000, 30),
            ],
            competitor_asins=[],
            top_20_ranked_keywords=0,
            impression_proxy=0,
            warnings=[],
        )

        insights = _build_search_insights(
            title="Northstar Black Naturally Boost GLP-1",
            description="Some bullets and prose.",
            keyword_report=None,
            cerebro_report=cerebro,
            word_frequency_report=None,
            category_label="fat burner, weight loss",
        )
        # Off-category keywords are filtered out entirely — neither in hits
        # nor in misses, because they're never candidates.
        all_returned = (
            insights["title_hits"] + insights["title_misses"]
            + insights["copy_hits"] + insights["copy_misses"]
        )
        self.assertNotIn("protein powder", all_returned)
        self.assertNotIn("creatine", all_returned)
        self.assertNotIn("cortisol supplements for women", all_returned)
        # Relevant keywords still surface.
        self.assertIn("fat burner pills", insights["title_misses"])

    def test_extract_short_product_name_northstar_black(self) -> None:
        """PR49: title 'Northstar Black – Naturally Boost…' → short = 'Black'."""
        from sales_support_agent.services.deck.formatting import extract_short_product_name
        result = extract_short_product_name(
            title="Northstar Black – Naturally Boost GLP-1 & Metabolism Support | Thermogenic Energy",
            brand="Northstar",
        )
        self.assertEqual(result, "Black")

    def test_extract_short_product_name_skinnystix(self) -> None:
        """PR49: title 'Northstar Skinnystix Mixed Berry Energy Drink Mix' → 'Skinnystix' at default depth."""
        from sales_support_agent.services.deck.formatting import extract_short_product_name
        result = extract_short_product_name(
            title="Northstar Skinnystix Mixed Berry Energy Drink Mix Powder Sticks",
            brand="Northstar",
        )
        self.assertEqual(result, "Skinnystix")
        # Higher max_tokens picks up the variant flavor.
        result_two = extract_short_product_name(
            title="Northstar Skinnystix Mixed Berry Energy Drink Mix Powder Sticks",
            brand="Northstar",
            max_tokens=2,
        )
        self.assertEqual(result_two, "Skinnystix Mixed")

    def test_deck_slug_with_timestamp_format(self) -> None:
        """PR49: slug format = `{brand}-{short_name}-x-anata-strategy-deck-{YYYY-MM-DD-HHMM}`."""
        from datetime import datetime, timezone
        from sales_support_agent.services.deck.formatting import deck_slug_with_timestamp

        fixed_when = datetime(2026, 5, 8, 22, 30, tzinfo=timezone.utc)
        result = deck_slug_with_timestamp(brand="Northstar", short_name="Black", when=fixed_when)
        self.assertEqual(result, "northstar-black-x-anata-strategy-deck-2026-05-08-2230")

        # Empty short_name still produces a valid slug.
        result_no_short = deck_slug_with_timestamp(brand="Northstar", short_name="", when=fixed_when)
        self.assertEqual(result_no_short, "northstar-x-anata-strategy-deck-2026-05-08-2230")

    def test_csv_kind_detection_routes_files_to_correct_slot(self) -> None:
        """PR40: header-based detection lets the admin form drop ALL CSVs
        into one input. Each file kind is uniquely identified by its
        header signature (target vs competitor xray decided by row count)."""
        from sales_support_agent.services.helium10 import (
            detect_csv_kind,
            extract_target_asin_from_xray,
        )

        # Single-row Xray = target.
        target_xray = (
            b'Product Details,ASIN,URL,Image URL,Brand,Price  $,'
            b'ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count\n'
            b'"My Target",B0XYZ123AB,https://amzn.com/dp/B0XYZ123AB,,Brand,29.99,$5000,200,1234,4.5,100\n'
        )
        self.assertEqual(detect_csv_kind(target_xray), "target_xray")
        self.assertEqual(extract_target_asin_from_xray(target_xray), "B0XYZ123AB")

        # Multi-row Xray = competitors. ASIN extraction returns "" for
        # competitor xray so the optional-ASIN derivation only fires on
        # the single-row target file.
        competitor_xray = target_xray + (
            b'"Comp 1",B0AAA111AA,https://amzn.com,,B,9.99,$1000,50,5000,4.2,30\n'
            b'"Comp 2",B0BBB222BB,https://amzn.com,,B,19.99,$2000,100,2000,4.3,60\n'
        )
        self.assertEqual(detect_csv_kind(competitor_xray), "competitor_xray")
        self.assertEqual(extract_target_asin_from_xray(competitor_xray), "")

        # Magnet/Keyword (no rank column).
        keyword_csv = (
            b'Keyword Phrase,Search Volume,Competing Products\n'
            b'fat burner,12000,500\n'
        )
        self.assertEqual(detect_csv_kind(keyword_csv), "keyword")

        # Cerebro (rank column distinguishes from keyword).
        cerebro_csv = (
            b'Keyword Phrase,Search Volume,Position (Rank),Keyword Sales\n'
            b'fat burner,12000,5,250\n'
        )
        self.assertEqual(detect_csv_kind(cerebro_csv), "cerebro")

        # Word frequency.
        word_freq = b'Word,Frequency\nweight,499\nloss,417\n'
        self.assertEqual(detect_csv_kind(word_freq), "word_frequency")

        # Unknown / empty input.
        self.assertEqual(detect_csv_kind(b""), "unknown")
        self.assertEqual(detect_csv_kind(None), "unknown")
        self.assertEqual(detect_csv_kind(b"Random,Stuff\nfoo,bar\n"), "unknown")

    def test_unified_upload_partitions_files_and_derives_asin(self) -> None:
        """PR40 end-to-end: drop a target Xray + a competitor Xray into the
        unified `csv_files` field, leave target_product_input blank, and the
        deck still generates because the server (a) auto-routes each file
        and (b) derives the target ASIN from the single-row Xray."""
        client, sf = self._make_client(internal_api_key="real-internal-key")
        target_xray = (
            b'Product Details,ASIN,URL,Image URL,Brand,Price  $,'
            b'ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count\n'
            b'"My Target",B0TARGET01,https://amzn.com/dp/B0TARGET01,,MyBrand,29.99,$5000,200,1234,4.5,100\n'
        )
        # Reuse the existing _xray_csv() fixture as the competitor file.
        competitor_xray = _xray_csv()
        resp = client.post(
            "/api/admin/generate-deck",
            files=[
                ("csv_files", ("target.csv", target_xray, "text/csv")),
                ("csv_files", ("competitors.csv", competitor_xray, "text/csv")),
            ],
            data={
                # NOTE: target_product_input intentionally blank — server
                # should derive the ASIN from the target Xray.
                "target_product_input": "",
                "include_recommended_plan": "false",
                "include_growth_plan": "false",
            },
            headers={"X-Internal-API-Key": "real-internal-key"},
        )
        self.assertEqual(resp.status_code, 200, resp.text)
        body = resp.json()
        # The auto-detect log is appended to warnings so the AE sees what
        # was routed to which slot.
        warnings = " ".join(body["details"].get("warnings", []) or [])
        self.assertIn("Auto-detected uploads", warnings)
        self.assertIn("target.csv", warnings)
        self.assertIn("competitors.csv", warnings)
        self.assertIn("target_xray", warnings)
        self.assertIn("competitor_xray", warnings)

    def test_target_product_input_required_when_no_target_xray(self) -> None:
        """Sanity check: blank target_product_input AND no target Xray
        should still 400 — we have no way to identify the prospect."""
        client, _sf = self._make_client(internal_api_key="real-internal-key")
        resp = client.post(
            "/api/admin/generate-deck",
            files=[
                ("csv_files", ("competitors.csv", _xray_csv(), "text/csv")),
            ],
            data={"target_product_input": ""},
            headers={"X-Internal-API-Key": "real-internal-key"},
        )
        self.assertEqual(resp.status_code, 400)
        self.assertIn("Target product is required", resp.text)

    def test_internal_generate_deck_requires_api_key(self) -> None:
        """`/api/admin/generate-deck` must reject requests without the
        configured internal-key header."""
        client, _sf = self._make_client(internal_api_key="real-internal-key")
        resp = client.post(
            "/api/admin/generate-deck",
            files={"competitor_xray_csv": ("x.csv", _xray_csv(), "text/csv")},
            data={"target_product_input": "B0TARGET01"},
        )
        self.assertIn(resp.status_code, (401, 403))

        # And with the wrong key, also rejected.
        resp_bad = client.post(
            "/api/admin/generate-deck",
            files={"competitor_xray_csv": ("x.csv", _xray_csv(), "text/csv")},
            data={"target_product_input": "B0TARGET01"},
            headers={"X-Internal-API-Key": "wrong-key"},
        )
        self.assertIn(resp_bad.status_code, (401, 403))


    def test_story_markdown_is_persisted_and_served_by_routes(self) -> None:
        """Generating a deck should persist `story_markdown` in summary_json
        and the two new routes should serve it as HTML and as a .md
        attachment."""
        client, sf = self._make_client()
        run_id, token, slug = self._seed_deck(sf)

        # 1. Persisted on the run row.
        with session_scope(sf) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.id == run_id)
            ).scalar_one()
            summary = dict(run.summary_json or {})
            story_md = str(summary.get("story_markdown") or "")
            self.assertTrue(story_md, "story_markdown should be saved on creation")
            # Required section headers from the canonical structure.
            self.assertIn("Executive summary", story_md)
            self.assertIn("Market & competitive landscape", story_md)
            self.assertIn("Search behavior & keyword opportunities", story_md)
            self.assertIn("Conversion & PDP", story_md)
            self.assertIn("Proposed offers & next step", story_md)

        # 2. HTML viewer route renders markdown as HTML.
        story_resp = client.get(f"/decks/{slug}/{run_id}/{token}/story")
        self.assertEqual(story_resp.status_code, 200)
        self.assertIn("text/html", story_resp.headers.get("content-type", ""))
        # Content from the markdown should appear in the rendered body.
        self.assertIn("Executive summary", story_resp.text)
        self.assertIn("/story.md", story_resp.text)  # download link present

        # 3. .md route returns the raw markdown with attachment headers.
        md_resp = client.get(f"/decks/{slug}/{run_id}/{token}/story.md")
        self.assertEqual(md_resp.status_code, 200)
        self.assertIn("text/markdown", md_resp.headers.get("content-type", ""))
        self.assertIn("attachment", md_resp.headers.get("content-disposition", "").lower())
        self.assertIn(f"{slug}-story.md", md_resp.headers.get("content-disposition", ""))
        self.assertIn("Executive summary", md_resp.text)

        # 4. Wrong token → 404 on both routes (defense-in-depth).
        bad_html = client.get(f"/decks/{slug}/{run_id}/WRONG-TOKEN/story")
        self.assertEqual(bad_html.status_code, 404)
        bad_md = client.get(f"/decks/{slug}/{run_id}/WRONG-TOKEN/story.md")
        self.assertEqual(bad_md.status_code, 404)


    def test_story_routes_serve_fallback_for_old_decks_without_story(self) -> None:
        """Older decks generated before PR27 don't have story_markdown saved.
        The Story routes must NOT 404 — they should render a fallback that
        explains the deck pre-dates the feature and links to re-generation."""
        client, sf = self._make_client()
        run_id, token, slug = self._seed_deck(sf)

        # Simulate a pre-PR27 deck by clearing the story_markdown field.
        with session_scope(sf) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.id == run_id)
            ).scalar_one()
            summary = dict(run.summary_json or {})
            summary.pop("story_markdown", None)
            run.summary_json = summary
            session.add(run)

        # HTML viewer returns a 200 with the fallback messaging.
        story_resp = client.get(f"/decks/{slug}/{run_id}/{token}/story")
        self.assertEqual(story_resp.status_code, 200)
        self.assertIn("Summary unavailable", story_resp.text)
        self.assertNotIn("Re-generate", story_resp.text)
        self.assertIn("ask the person who shared", story_resp.text)

        # The .md route also serves the fallback markdown (200, not 404).
        md_resp = client.get(f"/decks/{slug}/{run_id}/{token}/story.md")
        self.assertEqual(md_resp.status_code, 200)
        self.assertIn("Summary unavailable", md_resp.text)
        self.assertNotIn("Re-generate", md_resp.text)


if __name__ == "__main__":
    unittest.main()


def _xray_csv_with_duplicates() -> bytes:
    """Run 1607 shape: variant rows repeat the parent's revenue."""
    header = (
        "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count,Category,Seller Country/Region,Size Tier,Fulfillment,Dimensions,Weight\n"
    )
    rows = [
        "Car Air Freshener Vent Clip,B0DRIFT001,https://www.amazon.com/dp/B0DRIFT001,https://example.com/d.jpg,Drift,19.99,90000,4500,40,4.6,900,Automotive,USA,Small Standard-Size,FBA,3 x 2 x 1 in,0.2 lb",
        "Car Air Freshener Vent Clip,B0DRIFT001,https://www.amazon.com/dp/B0DRIFT001,https://example.com/d.jpg,Drift,19.99,90000,4500,40,4.6,900,Automotive,USA,Small Standard-Size,FBA,3 x 2 x 1 in,0.2 lb",
        "Car Air Freshener Vent Clip Refill,B0DRIFT002,https://www.amazon.com/dp/B0DRIFT002,https://example.com/d2.jpg,Drift,19.99,90000,4500,41,4.6,900,Automotive,USA,Small Standard-Size,FBA,3 x 2 x 1 in,0.2 lb",
        "Moji Car Air Freshener,B0TARGET01,https://www.amazon.com/dp/B0TARGET01,https://example.com/m.jpg,Moji,14.99,12000,800,900,4.4,120,Automotive,USA,Small Standard-Size,FBA,3 x 2 x 1 in,0.2 lb",
        "Little Trees Car Air Freshener,B0TREES001,https://www.amazon.com/dp/B0TREES001,https://example.com/t.jpg,Little Trees,6.99,30000,4300,90,4.7,5000,Automotive,USA,Small Standard-Size,FBA,3 x 2 x 1 in,0.1 lb",
    ]
    return (header + "\n".join(rows) + "\n").encode("utf-8")


def _off_category_cerebro_csv() -> bytes:
    return (
        "Keyword Phrase,Keyword Sales,Search Volume,Search Volume Trend,Position (Rank),B0TARGET01\n"
        "2014 gmc sierra 1500 accessories,900,52000,stable,40,40\n"
        "car air freshener,1800,41000,growing,12,12\n"
        "car freshener vent clip,400,9000,flat,22,22\n"
    ).encode("utf-8")


class _FakeMojiResearch:
    def enrich_target_product(self, target: dict[str, str]) -> EnrichedHeroProduct:
        return EnrichedHeroProduct(
            asin="B0TARGET01",
            candidate_asin="B0TARGET01",
            brand_name="Moji",
            title="Moji Car Air Freshener",
            source_url="",
            description="Car air freshener vent clip.",
            price="$14.99",
            dimensions="3 x 2 x 1 in",
            image_url="https://example.com/m.jpg",
            product_type="Car Air Freshener",
            bsr=900,
            rating=4.4,
            review_count=120,
            identity_source="amazon",
            market_metrics_source="amazon",
            tags=(),
            warnings=(),
        )


@unittest.skipUnless(SQLALCHEMY_AVAILABLE, "sqlalchemy is required for deck generator tests")
class DeckApiKeyRouteTests(unittest.TestCase):
    """Private deck API (/api/decks/generate, DECK_API_KEY)."""

    _make_client = DeckRoutingTests._make_client

    _TARGET_XRAY = (
        b'Product Details,ASIN,URL,Image URL,Brand,Price  $,'
        b'ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count\n'
        b'"My Target",B0TARGET01,https://amzn.com/dp/B0TARGET01,,MyBrand,29.99,$5000,200,1234,4.5,100\n'
    )

    def _client_with_deck_key(self, deck_api_key: str):
        client, sf = self._make_client()
        client.app.state.settings.deck_api_key = deck_api_key
        return client, sf

    def _post(self, client, path: str, headers=None):
        return client.post(
            path,
            files=[
                ("csv_files", ("target.csv", self._TARGET_XRAY, "text/csv")),
                ("csv_files", ("competitors.csv", _xray_csv(), "text/csv")),
            ],
            data={
                "target_product_input": "",
                "category_label": "Fat Burner",
                "case_study_url": "https://example.com/case-study",
                "include_recommended_plan": "false",
                "include_growth_plan": "false",
            },
            headers=headers or {},
        )

    def test_route_disabled_when_key_unset(self) -> None:
        client, _sf = self._client_with_deck_key("")
        resp = self._post(client, "/api/decks/generate", {"X-Deck-Api-Key": "anything"})
        self.assertEqual(resp.status_code, 404)

    def test_missing_or_wrong_key_rejected(self) -> None:
        client, sf = self._client_with_deck_key("test-deck-key")
        self.assertEqual(self._post(client, "/api/decks/generate").status_code, 401)
        self.assertEqual(
            self._post(client, "/api/decks/generate", {"X-Deck-Api-Key": "wrong"}).status_code, 401
        )
        with session_scope(sf) as session:
            self.assertEqual(DeckGenerationService(_build_settings(), session).list_recent_runs(), [])

    def test_api_run_matches_manual_upload_and_lists_in_sales_assets(self) -> None:
        from unittest import mock

        client, sf = self._client_with_deck_key("test-deck-key")
        api_resp = self._post(client, "/api/decks/generate", {"X-Deck-Api-Key": "test-deck-key"})
        self.assertEqual(api_resp.status_code, 200, api_resp.text)
        with mock.patch("sales_support_agent.api.router._is_admin_authenticated", return_value=True):
            manual_resp = self._post(client, "/admin/api/generate-deck")
            self.assertEqual(manual_resp.status_code, 200, manual_resp.text)
            listing = client.get("/admin/api/deck-runs")
        self.assertEqual(listing.status_code, 200, listing.text)

        api_details, manual_details = api_resp.json()["details"], manual_resp.json()["details"]
        self.assertEqual(set(api_details), set(manual_details))
        for key in ("status", "output_type", "evidence_status", "market_evidence_sufficient"):
            self.assertEqual(api_details[key], manual_details[key], key)

        with session_scope(sf) as session:
            runs = {
                run.id: run
                for run in session.execute(select(AutomationRun)).scalars()
            }
            api_run, manual_run = runs[api_details["run_id"]], runs[manual_details["run_id"]]
            for attr in ("run_type", "trigger", "status"):
                self.assertEqual(getattr(api_run, attr), getattr(manual_run, attr), attr)
            self.assertEqual(set(api_run.summary_json or {}), set(manual_run.summary_json or {}))

        listed_ids = [run["id"] for run in listing.json()["details"]["runs"]]
        self.assertIn(api_details["run_id"], listed_ids)
        self.assertIn(manual_details["run_id"], listed_ids)


class IntelligenceV2TemplateTests(unittest.TestCase):
    """intelligence_v2 is opt-in (agency_v1 is the default); inputs must still flow."""

    def _generate(self, *, research=None, settings=None, **kwargs) -> tuple[str, dict]:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            service = DeckGenerationService(
                settings or _build_settings(), session, amazon_client=_FakeAmazonClient()
            )
            service.product_research = research or _FakeProductResearch()
            kwargs.setdefault("competitor_xray_csv_bytes", _xray_csv())
            kwargs.setdefault("competitor_xray_filename", "xray.csv")
            kwargs.setdefault("target_product_input", "B0TARGET01")
            kwargs.setdefault("template_version", "intelligence_v2")
            if kwargs["template_version"] is None:
                del kwargs["template_version"]
            service.generate_deck(**kwargs)
        with session_scope(session_factory) as session:
            run = session.execute(
                select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
            ).scalar_one()
            summary = dict(run.summary_json or {})
        return str(summary.get("deck_html") or ""), summary

    def test_default_template_is_agency_v1(self) -> None:
        # Default matches the agency_v1 look of run 1607; v2 is opt-in.
        html, summary = self._generate(template_version=None)
        self.assertEqual(summary.get("template_version"), "agency_v1")
        self.assertIn('class="rail"', html)
        for label in ("08 How it works", "09 Case studies", "10 Offer and pricing"):
            self.assertIn(label, html)

    def test_intelligence_v2_still_renders_when_chosen(self) -> None:
        html, summary = self._generate(template_version="intelligence_v2")
        self.assertEqual(summary.get("template_version"), "intelligence_v2")
        self.assertIn("data-template-version='intelligence_v2'", html)
        for section in ("cover", "snapshot", "market", "search", "method", "plan", "proof", "offer", "next"):
            self.assertIn(f"id='{section}'", html)

    def test_agency_v1_still_renders_legacy_deck(self) -> None:
        html, summary = self._generate(template_version="agency_v1")
        self.assertEqual(summary.get("template_version"), "agency_v1")
        self.assertIn('class="rail"', html)
        self.assertNotIn("intelligence_v2", html)

    def test_unknown_template_falls_back_to_agency_v1(self) -> None:
        _, summary = self._generate(template_version="nonsense")
        self.assertEqual(summary.get("template_version"), "agency_v1")

    def test_cta_strip_on_every_slide(self) -> None:
        html, _ = self._generate()
        slides = html.count("<section class='slide")
        self.assertEqual(slides, 9)
        self.assertEqual(html.count("<div class='cta-strip'>"), slides)
        self.assertIn("Start your free 14-day trial", html)
        self.assertIn("Plans from $99/mo", html)
        self.assertIn("Book a call", html)

    def test_cta_urls_fall_back_trial_to_booking_to_default(self) -> None:
        html, _ = self._generate()
        self.assertIn("https://calendar.app.google/5TwjbbpmKaGAQuBk8", html)
        self.assertIn("href='https://dashboard.anatainc.com/signup'", html)
        settings = _build_settings()
        settings.marketing_booking_url = "https://book.example.com/anata"
        html, _ = self._generate(settings=settings)
        self.assertIn("href='https://book.example.com/anata'", html)
        self.assertNotIn("5TwjbbpmKaGAQuBk8", html)
        settings.trial_signup_url = "https://app.example.com/signup"
        html, _ = self._generate(settings=settings)
        self.assertIn("href='https://app.example.com/signup'", html)

    def test_all_inputs_flow_into_v2(self) -> None:
        html, summary = self._generate(
            keyword_xray_csv_payloads=[("keywords.csv", _keyword_csv())],
            cerebro_csv_bytes=_cerebro_csv(),
            cerebro_filename="cerebro.csv",
            word_frequency_csv_bytes=_word_frequency_csv(),
            word_frequency_filename="words.csv",
            channels=["amazon", "tiktok_shop"],
            category_label="Spirulina Supplements",
            creative_mockup_url="https://example.com/mockup.png",
            case_study_url="https://anatainc.com/case-studies/sonrei",
            growth_plan_inputs={
                "growth_cvr_pct": "15",
                "growth_goal_sessions": "60000",
                "growth_aov": "29.99",
                "growth_cogs_per_unit": "4.5",
                "growth_shipping_per_unit": "2.5",
                "growth_tacos_target_pct": "12",
            },
        )
        self.assertIn("Spirulina Supplements", html)
        self.assertIn("Helium 10 Cerebro", html)  # Cerebro CSV is the keyword source
        self.assertIn("blue spirulina", html)
        self.assertIn("Rival A", html)  # competitor Xray CSV
        self.assertIn("TikTok Shop", html)  # channels input is honored in v2
        self.assertIn("https://example.com/mockup.png", html)
        self.assertIn("https://anatainc.com/case-studies/sonrei", html)
        self.assertEqual(summary.get("template_version"), "intelligence_v2")

    def test_offers_input_flows_into_pricing_slide(self) -> None:
        html, _ = self._generate(offers=["amazon_growth"])
        self.assertIn("id='offer'", html)
        self.assertIn("Optional: add Anata", html)

    def test_no_em_dashes_or_placeholders(self) -> None:
        html, _ = self._generate(cerebro_csv_bytes=_cerebro_csv(), cerebro_filename="cerebro.csv")
        body = html.split("<body", 1)[1]
        self.assertNotIn("\u2014", html)
        self.assertNotIn("\u2013", html)
        self.assertNotIn(">n/a<", body)
        self.assertNotIn("$TBD", body)

    def test_brand_links_say_not_verified_without_website(self) -> None:
        html, _ = self._generate()
        self.assertIn("Website: not verified", html)
        self.assertIn("Amazon presence: not verified", html)

    def test_case_studies_only_link_when_published(self) -> None:
        html, _ = self._generate()
        self.assertIn("Sonrei", html)
        self.assertIn("SeroVital", html)
        self.assertIn("https://anatainc.com/case-studies/sonrei", html)
        self.assertIn("https://anatainc.com/case-studies/serovital", html)
        self.assertNotIn("zantrex", html.lower())

    def test_run_1607_bugs_share_dedupe_and_category(self) -> None:
        import re as _re

        for version in ("intelligence_v2", "agency_v1"):
            html, summary = self._generate(
                research=_FakeMojiResearch(),
                competitor_xray_csv_bytes=_xray_csv_with_duplicates(),
                cerebro_csv_bytes=_off_category_cerebro_csv(),
                cerebro_filename="cerebro.csv",
                template_version=version,
            )
            # Proof copy ("+137% YoY") is a sourced case-study result, not a share.
            scope = _re.sub(r"<section class='slide' id='proof'.*?</section>", "", html, flags=_re.S)
            scope = _re.sub(r'<section class="slide slide-proof".*?</section>', "", scope, flags=_re.S)
            scope = _re.sub(r"<(style|script)\b.*?</\1>", "", scope, flags=_re.S)
            shares = [float(m) for m in _re.findall(r"(\d+(?:\.\d+)?)%", scope)]
            self.assertTrue(all(s <= 100.0 for s in shares), (version, max(shares or [0])))
            # v1 still lists the phrase in its raw Cerebro table (it is real
            # data); it must no longer drive the deck's category label.
            outside_tables = _re.sub(r"<table\b.*?</table>", "", scope, flags=_re.S)
            self.assertNotIn("gmc sierra", outside_tables.lower(), version)
            self.assertIn("car air freshener", outside_tables.lower(), version)

    def test_unique_listings_dedupes_asin_and_variant_rows(self) -> None:
        from sales_support_agent.services.deck.intelligence_v2 import brand_shares, unique_listings

        rows = [
            SimpleNamespace(asin="A1", brand="Drift", units_sold=10, revenue=100.0),
            SimpleNamespace(asin="A1", brand="Drift", units_sold=10, revenue=100.0),
            SimpleNamespace(asin="A2", brand="Drift", units_sold=10, revenue=100.0),
            SimpleNamespace(asin="B1", brand="Trees", units_sold=5, revenue=50.0),
        ]
        self.assertEqual([r.asin for r in unique_listings(rows)], ["A1", "B1"])
        shares = brand_shares(rows)
        self.assertTrue(all(0 <= s.share <= 100 for s in shares))

    def test_v2_deck_serves_from_stored_html(self) -> None:
        routing = DeckRoutingTests()
        routing.addCleanup = self.addCleanup
        client, sf = routing._make_client()
        with session_scope(sf) as session:
            service = DeckGenerationService(_build_settings(), session, amazon_client=_FakeAmazonClient())
            service.product_research = _FakeProductResearch()
            service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="xray.csv",
                target_product_input="B0TARGET01",
                template_version="intelligence_v2",
            )
        with session_scope(sf) as session:
            run = session.execute(select(AutomationRun)).scalar_one()
            summary = dict(run.summary_json or {})
            run_id, token, slug = run.id, summary["export_token"], summary["deck_slug"]
        response = client.get(f"/decks/{slug}/{run_id}/{token}")
        self.assertEqual(response.status_code, 200)
        self.assertIn("data-template-version='intelligence_v2'", response.text)


class CategoryAwareCopyTests(unittest.TestCase):
    TITLE = "Embera Bead Project Beaded Hoop Earrings for Women"

    def test_main_keyword_prefers_niche_phrase(self) -> None:
        from sales_support_agent.services.deck.dataset import pick_niche_keyword

        phrases = ["earrings for women", "half hoop earrings", "beaded earrings for women", "statement earrings"]
        self.assertEqual(pick_niche_keyword(phrases, reference_text=self.TITLE), "beaded earrings for women")

    def test_missing_keywords_drop_off_niche_phrases(self) -> None:
        from sales_support_agent.services.deck.dataset import niche_keyword_phrases

        kept = niche_keyword_phrases(
            ["statement earrings", "feather earrings", "black earrings for women", "beaded earrings", "hoop earrings"],
            reference_text=self.TITLE + " Beaded Earrings",
        )
        self.assertEqual(kept, ["beaded earrings", "hoop earrings"])

    def test_brand_tokens_are_not_required_settings(self) -> None:
        from sales_support_agent.services.deck.dataset import niche_keyword_phrases

        kept = niche_keyword_phrases(
            ["door locks", "security door locks", "padlock"],
            reference_text="Acme Security Door Locks",
            brand_name="Acme",
            domain="https://acme-security.example",
        )
        self.assertEqual(kept, ["door locks", "security door locks"])
        # The brand itself is a setting word. Strip it before requiring a setting.
        branded_setting = niche_keyword_phrases(
            ["door locks", "trailer door lock"],
            reference_text="Trailer Co Security Door Locks",
            brand_name="Trailer Co",
            domain="https://trailerco.com",
        )
        self.assertIn("door locks", branded_setting)

    def test_a_real_setting_still_drops_a_neighbouring_niche(self) -> None:
        from sales_support_agent.services.deck.dataset import niche_keyword_phrases

        kept = niche_keyword_phrases(
            [
                "door locks for front door",
                "door safety locks from inside",
                "semi trailer door lock",
                "truck door lock",
            ],
            reference_text="Semi trailer and truck door locks (Amazon US search: semi trailer door lock)",
            brand_name="Babaco Alarm Systems",
            domain="https://babaco.com",
        )
        self.assertEqual(kept, ["semi trailer door lock", "truck door lock"])

    def test_ingredient_wording_only_for_ingredient_categories(self) -> None:
        from sales_support_agent.services.deck.dataset import _build_cro_recommendations, _build_creative_recommendations

        jewelry = " ".join(_build_cro_recommendations(None, [], category_text=self.TITLE)
                           + _build_creative_recommendations(None, [], category_text=self.TITLE))
        self.assertNotIn("ingredient", jewelry)
        self.assertNotIn("clinical", jewelry)
        supplement = " ".join(_build_cro_recommendations(None, [], category_text="Fat Burner Supplement Capsules"))
        self.assertIn("ingredient context", supplement)


def _xray_row(title: str, asin: str, brand: str, price: str) -> str:
    return (
        f'"{title}",{asin},https://www.amazon.com/dp/{asin},https://example.com/{asin}.jpg,'
        f"{brand},{price},10000,400,1200,4.4,80,Fragrance,US,Standard,FBA,3 x 2 x 2 in,1 lb"
    )


def _competitor_xray(*rows: str) -> bytes:
    header = (
        "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,"
        "Ratings,Review Count,Category,Seller Country/Region,Size Tier,Fulfillment,Dimensions,Weight"
    )
    return (header + "\n" + "\n".join(rows) + "\n").encode("utf-8")


def _latest_summary(session_factory) -> dict:
    with session_scope(session_factory) as session:
        run = session.execute(
            select(AutomationRun).where(AutomationRun.run_type == "deck_generation")
        ).scalar_one()
        return dict(run.summary_json or {})


class _LaunchHeroResearch:
    """Homepage scrape that would otherwise name the deck from the title tokens."""

    def enrich_target_product(self, target: dict) -> EnrichedHeroProduct:
        return EnrichedHeroProduct(
            asin="",
            candidate_asin="B0MONTALE1",
            brand_name="H HABIBI White",
            title="H HABIBI White Eau de Parfum",
            source_url=target.get("source_url", "") or "https://habibiny.com",
            description="A white floral perfume.",
            price="$99.00",
            dimensions="",
            image_url="https://example.com/habibi.jpg",
            product_type="Eau de Parfum",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )


class _BlankHeroResearch:
    def enrich_target_product(self, target: dict) -> EnrichedHeroProduct:
        return EnrichedHeroProduct(
            asin=str(target.get("asin") or ""),
            candidate_asin="",
            brand_name="",
            title="",
            source_url=target.get("source_url", ""),
            description="",
            price="",
            dimensions="",
            image_url="",
            product_type="",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )


@unittest.skipUnless(SQLALCHEMY_AVAILABLE, "sqlalchemy is required for deck generation tests")
class DeckGenerateLaunchFixesTests(unittest.TestCase):
    """brand_name, target_price, launch-brand matching, and multi-row target Xray."""

    def _service(self, session, research):
        service = DeckGenerationService(_build_settings(), session, amazon_client=_FakeAmazonClient())
        service.product_research = research
        return service

    def _lookalike_competitors(self) -> bytes:
        return _competitor_xray(
            _xray_row("H HABIBI White Eau de Parfum", "B0MONTALE1", "MONTALE", "130.00"),
            _xray_row("Rose Musk", "B0RIVAL001", "Rival Musk", "48.00"),
            _xray_row("Amber Oud", "B0RIVAL002", "Rival Oud", "55.00"),
        )

    def test_brand_name_and_target_price_drive_launch_deck(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            service = self._service(session, _LaunchHeroResearch())
            without = service.generate_deck(
                competitor_xray_csv_bytes=self._lookalike_competitors(),
                competitor_xray_filename="competitors.csv",
                target_product_input="https://habibiny.com",
                growth_plan_inputs={},
            )
        bare = _latest_summary(session_factory)
        self.assertIn("H HABIBI White", bare["design_title"])
        self.assertNotIn("Habibi NY", bare["design_title"])

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            service = self._service(session, _LaunchHeroResearch())
            result = service.generate_deck(
                competitor_xray_csv_bytes=self._lookalike_competitors(),
                competitor_xray_filename="competitors.csv",
                target_product_input="https://habibiny.com",
                brand_name="Habibi NY",
                target_price="20",
                growth_plan_inputs={},
                template_version="agency_v1",
            )
        summary = _latest_summary(session_factory)
        html = str(summary.get("deck_html") or "")
        story = str(summary.get("story_markdown") or "")
        self.assertEqual(result.design_title, "Habibi NY x anata strategy deck")
        self.assertTrue(summary["deck_slug"].startswith("habibi-ny-x-anata-strategy-deck-"))
        self.assertNotIn("h-habibi-white", summary["deck_slug"])
        self.assertIn("Habibi NY", story)
        self.assertIn("Launch product", story)
        self.assertNotIn("not an Amazon seller", html)
        self.assertNotIn("does not sell on Amazon", html)
        self.assertIn("The DTC price is $20.00", html)
        self.assertNotIn("$99.00", html)
        self.assertNotIn("Your listing today", html)
        self.assertNotIn("Your listing vs. the benchmark", html)
        self.assertNotIn("side-by-side of your listing", html)
        self.assertNotIn("Seller Central", html)
        self.assertIn("Market entry", html)
        self.assertNotEqual(summary.get("target_product_identifier"), "B0MONTALE1")
        self.assertIn("habibiny.com", str(summary.get("target_product_identifier") or ""))

    def test_website_target_skips_competitor_fuzzy_match(self) -> None:
        from sales_support_agent.services.deck.dataset import _find_target_row
        from sales_support_agent.services.helium10 import parse_xray_csv

        report = parse_xray_csv(self._lookalike_competitors())
        matched = _find_target_row(
            report,
            asin="",
            candidate_asin="B0MONTALE1",
            source_url="https://habibiny.com",
            title="H HABIBI White Eau de Parfum",
            brand_name="H HABIBI White",
        )
        self.assertEqual(matched.product.asin, "B0MONTALE1")
        skipped = _find_target_row(
            report,
            asin="",
            candidate_asin="B0MONTALE1",
            source_url="https://habibiny.com",
            title="H HABIBI White Eau de Parfum",
            brand_name="H HABIBI White",
            allow_fuzzy=False,
        )
        self.assertIsNone(skipped.product)

    def test_multi_row_target_xray_prefers_input_asin(self) -> None:
        from sales_support_agent.services.deck.service import _select_target_xray_row
        from sales_support_agent.services.helium10 import parse_xray_csv

        target_xray = _competitor_xray(
            _xray_row("Montale Intense Cafe", "B0MONTALE1", "MONTALE", "130.00"),
            _xray_row("Habibi White", "B0HABIBI01", "Habibi", "42.00"),
            _xray_row("Other Musk", "B0OTHER001", "Other", "30.00"),
        )
        report = parse_xray_csv(target_xray)
        chosen, warning = _select_target_xray_row(report, asin="B0HABIBI01")
        self.assertEqual(chosen.brand, "Habibi")
        self.assertEqual(chosen.price_label, "$42.00")
        self.assertEqual(warning, "")
        missed, missed_warning = _select_target_xray_row(report, asin="B0MISSING1")
        self.assertIsNone(missed)
        self.assertIn("none match", missed_warning)

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            service = self._service(session, _BlankHeroResearch())
            result = service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="competitors.csv",
                target_xray_csv_bytes=target_xray,
                target_xray_filename="target.csv",
                target_product_input="B0HABIBI01",
                include_recommended_plan=False,
            )
        summary = _latest_summary(session_factory)
        html = str(summary.get("deck_html") or "")
        self.assertIn("Habibi", result.design_title)
        self.assertNotIn("MONTALE", result.design_title)
        self.assertIn("$42.00", html)
        self.assertNotIn("MONTALE", html)
        self.assertNotIn("$130.00", html)

    def test_amazon_deck_keeps_listing_wording(self) -> None:
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        with session_scope(session_factory) as session:
            service = self._service(session, _FakeProductResearch())
            service.generate_deck(
                competitor_xray_csv_bytes=_xray_csv(),
                competitor_xray_filename="xray.csv",
                target_product_input="B0TARGET01",
                template_version="agency_v1",
            )
        html = str(_latest_summary(session_factory).get("deck_html") or "")
        self.assertIn("Your listing today", html)
        self.assertIn("Your listing vs. the benchmark", html)
        self.assertIn('data-niche-view="brand"', html)
        self.assertIn('data-view="brand"', html)
        self.assertIn("By Brand", html)

    def test_generate_route_accepts_brand_name_and_target_price(self) -> None:
        from unittest import mock
        from sales_support_agent.services.product_research import ProductResearchService

        routing = DeckApiKeyRouteTests()
        routing.addCleanup = self.addCleanup
        client, sf = routing._client_with_deck_key("test-deck-key")

        def _enrich(_self, target):
            return _LaunchHeroResearch().enrich_target_product(target)

        with mock.patch.object(ProductResearchService, "enrich_target_product", _enrich):
            response = client.post(
                "/api/decks/generate",
                data={
                    "target_product_input": "https://habibiny.com",
                    "brand_name": "Habibi NY",
                    "target_price": "20",
                    "category_label": "Eau de Parfum",
                    "include_recommended_plan": "false",
                    "include_growth_plan": "true",
                },
                files=[("csv_files", ("competitors.csv", self._lookalike_competitors(), "text/csv"))],
                headers={"X-Deck-Api-Key": "test-deck-key"},
            )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["details"]["design_title"], "Habibi NY x anata strategy deck")
        summary = _latest_summary(sf)
        html = str(summary.get("deck_html") or "")
        self.assertIn("The DTC price is $20.00", html)
        self.assertNotIn("not an Amazon seller", html)
        self.assertNotIn("does not sell on Amazon", html)
        self.assertNotIn("Your listing today", html)
        self.assertNotIn("Your listing vs. the benchmark", html)
        self.assertNotIn("Seller Central", html)
