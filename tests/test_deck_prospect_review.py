"""Prospect-facing deck rules from the 3886, 3888, and 3889 sends.

Each test covers one of the nine review items. Generator fixtures reuse the
IChoose, Earth Moon, and fwee shapes. Nothing here sends or regenerates a
live deck.
"""

from __future__ import annotations

import unittest

from sales_support_agent.services.deck.agency_sections import relevant_case_study, render_case_studies_section
from sales_support_agent.services.deck.amazon_presence import _enrich_listing, _listing_from_search
from sales_support_agent.services.deck.existing_seller import catalog_html, listing_findings, strength_line, summary_text
from sales_support_agent.services.deck.formatting import (
    DEFAULT_CASE_STUDY_URL,
    _trim_text,
    price_label_is_placeholder,
    strip_pack_text,
    usable_product_title,
)
from sales_support_agent.services.deck.quality import assess_deck_content, duplicated_copy, market_data_missing, public_deck_block_reason
from sales_support_agent.services.deck.rendering import _render_gallery_card, render_visual_proof_panel


ICHOOSE = {
    "asin": "B0DY5F6862",
    "title": "IChoose Daily Vitamin 2-Pack",
    "rating": 4.6,
    "review_count": 1,
    "price": "$28.00",
    "image_count": 4,
    "image_url": "https://m.media-amazon.com/images/I/ichoose.jpg",
}
ANIMA = {
    "asin": "B0ANIMA001",
    "title": "Anima Tarot",
    "rating": 3.8,
    "review_count": 15,
    "price": "$24.00",
    "image_count": 3,
    "image_url": "https://m.media-amazon.com/images/I/anima.jpg",
}
EARTH = {
    "asin": "B0MAGICK01",
    "title": "Earth Moon Magick Tarot Deck",
    "rating": 4.8,
    "review_count": 140,
    "price": "$32.00",
    "image_count": 5,
    "image_url": "https://m.media-amazon.com/images/I/earth.jpg",
}


class MarketDataGateTests(unittest.TestCase):
    def test_missing_evidence_zero_rows_and_no_export_are_held(self) -> None:
        missing = {
            "market_mode": "dtc",
            "content_gate_passed": True,
            "evidence_status": "missing",
            "market_evidence_sufficient": False,
            "competitor_count": 0,
        }
        self.assertTrue(market_data_missing(missing))
        reason = public_deck_block_reason(missing)
        self.assertIn("Needs market data", reason)
        self.assertTrue(market_data_missing({"market_mode": "amazon", "competitor_count": 0, "evidence_status": "ready", "market_evidence_sufficient": True}))
        ready = {
            "market_mode": "amazon",
            "content_gate_passed": True,
            "evidence_status": "ready",
            "market_evidence_sufficient": True,
            "competitor_count": 8,
        }
        self.assertEqual(public_deck_block_reason(ready), "")


class ImageTests(unittest.TestCase):
    def test_search_and_product_payloads_keep_the_image_url(self) -> None:
        listing = _listing_from_search({
            "asin": "B0MAGICK01",
            "title": "Earth Moon Magick Tarot Deck",
            "image": "https://m.media-amazon.com/images/I/earth.jpg",
            "rating": 4.8,
            "ratings_total": 140,
        })
        self.assertEqual(listing["image_url"], "https://m.media-amazon.com/images/I/earth.jpg")

        class Client:
            def get_product(self, asin: str) -> dict:
                return {"product": {
                    "asin": asin,
                    "title": "Earth Moon Magick Tarot Deck",
                    "main_image": {"link": "https://m.media-amazon.com/images/I/earth-main.jpg"},
                    "images": [{"link": "https://m.media-amazon.com/images/I/earth-main.jpg"}],
                }}

        enriched = _enrich_listing(Client(), {"asin": "B0MAGICK01", "title": "Earth Moon Magick Tarot Deck", "image": ""})
        self.assertEqual(enriched["image_url"], "https://m.media-amazon.com/images/I/earth-main.jpg")

    def test_real_image_renders_and_the_placeholder_is_blocked(self) -> None:
        card = _render_gallery_card({"image_url": EARTH["image_url"], "title": EARTH["title"], "brand_listing": True})
        self.assertIn(EARTH["image_url"], card)
        self.assertNotIn("&nbsp;", card)
        proof = render_visual_proof_panel(
            target={"image_url": EARTH["image_url"], "title": EARTH["title"], "brand_name": "Earth Moon Magick", "asin": EARTH["asin"]},
            best_seller=None,
            cro_recommendations=[],
            creative_recommendations=[],
        )
        self.assertIn(EARTH["image_url"], proof)
        self.assertIn("Your listing today", proof)
        self.assertIn("missing image", assess_deck_content("<div>No image available</div>"))
        self.assertIn("missing image", assess_deck_content("<article class='gallery-item'><div class='pic'>&nbsp;</div></article>"))
        blank = render_visual_proof_panel(
            target={"image_url": "", "title": EARTH["title"], "brand_name": "Earth Moon Magick", "asin": EARTH["asin"]},
            best_seller=None,
            cro_recommendations=[],
            creative_recommendations=[],
        )
        self.assertIn('data-listing-image="missing"', blank)
        self.assertNotIn("No image available", blank)
        self.assertIn("missing image", assess_deck_content(blank))
        empty_tile = _render_gallery_card({"image_url": "", "title": EARTH["title"]})
        self.assertIn('data-listing-image="missing"', empty_tile)
        self.assertIn("missing image", assess_deck_content(empty_tile))

    def test_market_evidence_does_not_excuse_a_blank_listing_image(self) -> None:
        from sqlalchemy import select

        from sales_support_agent.models.database import create_session_factory, init_database, session_scope
        from sales_support_agent.models.entities import AutomationRun
        from sales_support_agent.services.deck.service import DeckGenerationService
        from sales_support_agent.services.product_research import EnrichedHeroProduct
        from tests.test_deck_generator import _FakeAmazonClient, _build_settings, _xray_csv

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        hero = EnrichedHeroProduct(
            asin="B0TARGET01",
            candidate_asin="B0TARGET01",
            brand_name="OceanRx",
            title="Ocean Rx Experience Pure Blue Spirulina",
            source_url="",
            description="Blue spirulina supplement positioned for energy and recovery.",
            price="$29.99",
            dimensions="4 x 2 x 2 in",
            image_url="",
            product_type="Spirulina Supplement",
            bsr=5,
            rating=4.6,
            review_count=121,
            identity_source="amazon",
            market_metrics_source="amazon",
            tags=(),
            warnings=(),
            image_supported=False,
        )
        csv = _xray_csv().decode("utf-8").replace("https://example.com/target.jpg", "")
        with session_scope(session_factory) as session:
            service = DeckGenerationService(_build_settings(), session, amazon_client=_FakeAmazonClient())
            service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
            result = service.generate_deck(
                competitor_xray_csv_bytes=csv.encode("utf-8"),
                competitor_xray_filename="xray.csv",
                target_product_input="B0TARGET01",
                include_recommended_plan=True,
                growth_plan_inputs={},
            )
        with session_scope(session_factory) as session:
            run = session.execute(select(AutomationRun)).scalar_one()
            summary = dict(run.summary_json or {})
        html = str(summary.get("deck_html") or "")
        self.assertTrue(result.market_evidence_sufficient)
        self.assertEqual(result.evidence_status, "ready")
        self.assertIn("missing image", result.content_gate_findings)
        self.assertIn("Your listing today", html)
        target_panel = html.split("visual-proof-card visual-proof-target", 1)[1].split("</figure>", 1)[0]
        self.assertIn('data-listing-image="missing"', target_panel)
        self.assertNotIn("<img", target_panel.lower())
        self.assertIn('class="exec-product"', html)
        self.assertIn('data-listing-image="missing"', html.split('class="exec-product"', 1)[1].split('class="exec-grid"', 1)[0])
        self.assertIn(
            "Content gate failed",
            public_deck_block_reason(summary),
        )


class InternalNoteTests(unittest.TestCase):
    def test_missing_export_notes_are_blocked_without_exact_strings(self) -> None:
        samples = (
            "<p>Category revenue and competitor counts stay out unless a market export is attached.</p>",
            "<p>No category benchmark is attached.</p>",
            "<p>No growth figure is shown, because no market export was supplied.</p>",
            "<p>It is not a page that still has to be created.</p>",
            "<p>Category totals stay hidden unless a fresh export is attached.</p>",
            "<p>Counts stay out until a benchmark is attached.</p>",
        )
        for sample in samples:
            self.assertIn("internal note", assess_deck_content(sample), sample)

    def test_a_usable_export_without_a_category_is_not_an_internal_note(self) -> None:
        shown = "<h2>The visible listings show $12k in monthly revenue across 3 listings.</h2>"
        self.assertNotIn("internal note", assess_deck_content(shown))
        self.assertNotIn(
            "internal note",
            assess_deck_content("<h2>A directional benchmark from the supplied export.</h2>"),
        )

    def test_deck_with_a_usable_export_and_no_category_passes(self) -> None:
        from dataclasses import replace

        from sqlalchemy import select

        from sales_support_agent.models.database import create_session_factory, init_database, session_scope
        from sales_support_agent.models.entities import AutomationRun
        from sales_support_agent.services.deck import service as deck_service
        from sales_support_agent.services.deck.service import DeckGenerationService
        from sales_support_agent.services.product_research import EnrichedHeroProduct
        from tests.test_deck_generator import _FakeAmazonClient, _build_settings, _xray_csv

        original_parse = deck_service.parse_xray_csvs
        original_label = deck_service.resolve_category_label

        def _directional(payloads):
            report = original_parse(payloads)
            return replace(report, evidence_status="directional")

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        hero = EnrichedHeroProduct(
            asin="B0TARGET01",
            candidate_asin="B0TARGET01",
            brand_name="OceanRx",
            title="Ocean Rx Experience Pure Blue Spirulina",
            source_url="",
            description="Blue spirulina supplement positioned for energy and recovery.",
            price="$29.99",
            dimensions="4 x 2 x 2 in",
            image_url="https://example.com/target.jpg",
            product_type="",
            bsr=5,
            rating=4.6,
            review_count=121,
            identity_source="amazon",
            market_metrics_source="amazon",
            tags=(),
            warnings=(),
            image_supported=True,
        )
        deck_service.parse_xray_csvs = _directional
        deck_service.resolve_category_label = lambda **_kwargs: ""
        try:
            with session_scope(session_factory) as session:
                service = DeckGenerationService(_build_settings(), session, amazon_client=_FakeAmazonClient())
                service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
                result = service.generate_deck(
                    competitor_xray_csv_bytes=_xray_csv(),
                    competitor_xray_filename="xray.csv",
                    target_product_input="B0TARGET01",
                    include_recommended_plan=False,
                    growth_plan_inputs={},
                    category_label="",
                )
            with session_scope(session_factory) as session:
                run = session.execute(select(AutomationRun)).scalar_one()
                html = str((run.summary_json or {}).get("deck_html") or "")
        finally:
            deck_service.parse_xray_csvs = original_parse
            deck_service.resolve_category_label = original_label
        self.assertTrue(result.market_evidence_sufficient)
        self.assertEqual(result.evidence_status, "directional")
        self.assertNotIn("supplied export", html.lower())
        self.assertIn("visible listings show", html.lower())
        self.assertNotIn("internal note", result.content_gate_findings)
        self.assertTrue(result.content_gate_passed, result.content_gate_findings)


class TruncationTests(unittest.TestCase):
    def test_trim_stops_on_a_word_or_sentence(self) -> None:
        self.assertEqual(_trim_text("catalog frames", 8), "catalog…")
        self.assertNotEqual(_trim_text("catalog frames", 6), "cata…")
        sentence = "Open the image slots. Then refresh the comparison frames for the listing."
        trimmed = _trim_text(sentence, 28)
        self.assertTrue(trimmed.endswith("."))
        self.assertIn("slots", trimmed)


class FindingTests(unittest.TestCase):
    def test_three_listing_facts_and_a_thin_rating_are_specific(self) -> None:
        cards = listing_findings((ANIMA, ICHOOSE))
        self.assertGreaterEqual(len(cards), 3)
        blob = " ".join(card["head"] + " " + card["body"] for card in cards)
        self.assertIn("B0ANIMA001", blob)
        self.assertIn("3.8", blob)
        self.assertIn("weak spot", blob.lower())
        self.assertNotIn("listing optimization is the unlock", blob.lower())
        self.assertNotIn("tighten the claim hierarchy", blob.lower())
        html = "".join(
            f'<article class="finding" data-finding="listing"><h3>{card["head"]}</h3><p>{card["body"]}</p></article>'
            for card in cards
        )
        deck = '<meta name="anata-market-mode" content="dtc">' + html
        self.assertNotIn("listing findings", assess_deck_content(deck, amazon_presence="present"))
        self.assertIn("listing findings", assess_deck_content('<meta name="anata-market-mode" content="dtc"><p>A seller.</p>', amazon_presence="present"))
        self.assertIn("generic findings", assess_deck_content("<p>Listing optimization is the unlock.</p>"))
        earth = (
            {
                "asin": "B0C4Y6J1D1",
                "title": "Earth Moon Magick Elemental Empath Oracle Card Set",
                "rating": 4.7,
                "review_count": 203,
                "price": "$47.00",
                "image_count": 7,
            },
            {
                "asin": "B0DTYRPGZY",
                "title": "Anima Tarot de Marseille Cards",
                "rating": 3.8,
                "review_count": 15,
                "price": "$29.00",
                "image_count": 5,
            },
        )
        earth_cards = listing_findings(earth)
        earth_blob = " ".join(card["body"] for card in earth_cards)
        self.assertIn("B0DTYRPGZY", earth_blob)
        self.assertIn("3.8", earth_blob)
        self.assertIn("weak spot", earth_blob.lower())
        xvive = (
            {
                "asin": "B07XVIVEU2",
                "title": "Xvive U2 Guitar Wireless System",
                "rating": 4.4,
                "review_count": 2200,
                "price": "$149.00",
                "image_count": 6,
            },
            {
                "asin": "B0XVIVE002",
                "title": "Xvive U4 Monitor",
                "rating": 4.6,
                "review_count": 40,
                "price": "$199.00",
                "image_count": 4,
            },
        )
        shared = {card["body"] for card in earth_cards} & {card["body"] for card in listing_findings(xvive)}
        self.assertEqual(shared, set())
        self.assertNotIn("conversion signal shoppers see first", earth_blob.lower())


class ReviewGrowthTests(unittest.TestCase):
    def test_under_25_reviews_is_not_an_established_catalog(self) -> None:
        thin = catalog_html((ICHOOSE,))
        self.assertIn("review growth", thin.lower())
        self.assertNotIn("strongest review base", thin.lower())
        self.assertNotIn("already selling", summary_text("IChoose", review_growth=True).lower())
        self.assertIn("1 review", thin)
        self.assertNotIn("1 reviews", thin)
        weak = strength_line((ANIMA,))
        self.assertIn("3.8", weak)
        self.assertIn("weak spot", weak.lower())
        self.assertNotIn("strongest review base", weak.lower())
        established = catalog_html((EARTH,))
        self.assertIn("strongest review base", established.lower())


class GeneralizedCheckTests(unittest.TestCase):
    def test_duplicates_ignore_punctuation_and_bold_spacing(self) -> None:
        self.assertTrue(duplicated_copy(
            "Refresh the open image slots now. Refresh the open image slots now."
        ))
        self.assertTrue(duplicated_copy(
            "<strong>Refresh</strong> the open image slots now. Refresh the open image slots now."
        ))
        self.assertTrue(duplicated_copy(
            "Refresh the open image slots now. Refresh the open image slots now!"
        ))

    def test_shown_titles_must_be_listing_titles_and_pack_text_is_stripped(self) -> None:
        self.assertEqual(strip_pack_text("IChoose Daily Vitamin 2-Pack"), "IChoose Daily Vitamin")
        self.assertEqual(usable_product_title("IChoose Daily Vitamin 2-Pack", brand="IChoose"), "IChoose Daily Vitamin")
        self.assertEqual(usable_product_title("fwee US | New and Innovative: The Future of Makeup", brand="fwee"), "")
        self.assertEqual(usable_product_title("Tarot & Oracle decks", brand="Earth Moon Magick"), "")
        html = (
            '<meta name="anata-listing-titles" content="Earth Moon Magick Tarot Deck">'
            '<strong data-product-title="Tarot &amp; Oracle decks">Tarot &amp; Oracle decks</strong>'
        )
        self.assertIn("unmatched product title", assess_deck_content(html))
        matched = (
            '<meta name="anata-listing-titles" content="Earth Moon Magick Tarot Deck">'
            '<strong data-product-title="Earth Moon Magick Tarot Deck">Earth Moon Magick Tarot Deck</strong>'
        )
        self.assertNotIn("unmatched product title", assess_deck_content(matched))
        long_title = "Xvive U4 Monitor - Wireless In Ear Monitor System for Guitar Players and Singers"
        self.assertEqual(usable_product_title(long_title, brand="Xvive"), "Xvive U4 Monitor")
        shortened = (
            f'<meta name="anata-listing-titles" content="{long_title}">'
            '<strong data-product-title="Xvive U4 Monitor">Xvive U4 Monitor</strong>'
        )
        self.assertNotIn("unmatched product title", assess_deck_content(shortened))
        elemental = (
            "Earth Moon Magick Elemental Empath Oracle Card Set - 52 Cards with Guidebook "
            "Promotes Clarity, Spiritual Awakening - Recycled Paper Cards with Guide Book"
        )
        anima = (
            "Earth Moon Magick - Anima Tarot de Marseille Cards – 78 Card Deck with Gold "
            "Gilded Edges and Guidebook for Beginners and Experts – Animal & Floral Symbolism "
            "Tarot Deck for Intuitive Readings"
        )
        jerky = "IChoose Sweet & Spicy Mushroom Jerky, Vegan Shiitake, 10 Count (8.8 Ounce (Pack of 1))"
        cashews = (
            "IChoose Go Nuts – Premium Cashews, High Protein Plant-Based Snack, 2 oz per Pack "
            "(20 Packs, Black Pepper and Sea Salt)"
        )
        fwee = (
            "fwee Lip & Cheek Blurry Pudding Pot, Buildable velvet color for everyday wear, "
            "soft blur finish with a cushiony pot, shade range for lips and cheeks, "
            "portable makeup for the bag and the desk, refill notes and extra shade names"
        )
        self.assertGreater(len(fwee), 180)
        self.assertEqual(
            usable_product_title(elemental, brand="Earth Moon Magick"),
            "Earth Moon Magick Elemental Empath Oracle Card Set",
        )
        anima_title = usable_product_title(anima, brand="Earth Moon Magick")
        self.assertNotEqual(anima_title, "Earth Moon Magick")
        self.assertTrue(anima_title.startswith("Anima Tarot"))
        jerky_title = usable_product_title(jerky, brand="IChoose")
        self.assertNotIn("( )", jerky_title)
        self.assertNotIn("8.8 Ounce", jerky_title)
        cashew_title = usable_product_title(cashews, brand="IChoose")
        self.assertNotIn("(,", cashew_title)
        self.assertNotIn("( ,", cashew_title)
        self.assertNotEqual(cashew_title, "IChoose")
        fwee_title = usable_product_title(fwee, brand="fwee")
        self.assertLess(len(fwee_title), 80)
        self.assertIn("Blurry Pudding Pot", fwee_title)
        self.assertNotIn("Buildable velvet", fwee_title)
        kept_front = (
            f'<meta name="anata-listing-titles" content="{elemental}">'
            '<strong data-product-title="Earth Moon Magick Elemental Empath Oracle Card Set">'
            "Earth Moon Magick Elemental Empath Oracle Card Set</strong>"
        )
        self.assertNotIn("unmatched product title", assess_deck_content(kept_front))
        anima_shown = (
            f'<meta name="anata-listing-titles" content="{anima}">'
            '<strong data-product-title="Anima Tarot de Marseille Cards">'
            "Anima Tarot de Marseille Cards</strong>"
        )
        self.assertNotIn("unmatched product title", assess_deck_content(anima_shown))
        jerky_raw = "IChoose Sweet & Spicy Mushroom Jerky, Vegan Shiitake, 10 Count (8.8 Ounce (Pack of 1))"
        cajun_raw = "IChoose Cajun Mushroom Jerky, Vegan Shiitake Snack, 10 Count (8.8 Ounce (Pack of 1))"
        for raw, cleaned in (
            (jerky_raw, usable_product_title(jerky_raw, brand="IChoose")),
            (cajun_raw, usable_product_title(cajun_raw, brand="IChoose")),
        ):
            deck = (
                f'<meta name="anata-listing-titles" content="{raw}">'
                f'<strong data-product-title="{cleaned}">{cleaned}</strong>'
            )
            self.assertNotIn("unmatched product title", assess_deck_content(deck), cleaned)
        site = "fwee US | New and Innovative: The Future of Makeup"
        site_deck = (
            '<meta name="anata-brand" content="fwee">'
            '<meta name="anata-listing-titles" content="fwee Lip & Cheek Blurry Pudding Pot">'
            f'<strong data-product-title="{site}">{site}</strong>'
        )
        findings = assess_deck_content(site_deck)
        self.assertIn("site title", findings)
        self.assertIn("unmatched product title", findings)
        grip = (
            "Grip Stick - Hydrating Lip Treatment for Dry Lips with Nourishing "
            "Ingredients and a Smooth Lightweight Finish"
        )
        grip_deck = (
            '<meta name="anata-brand" content="Sonrei">'
            f'<meta name="anata-listing-titles" content="{grip}">'
            '<strong data-product-title="Grip Stick">Grip Stick</strong>'
        )
        self.assertNotIn("unmatched product title", assess_deck_content(grip_deck))
        self.assertIn(
            "unmatched product title",
            assess_deck_content(
                '<meta name="anata-brand" content="Sonrei">'
                f'<meta name="anata-listing-titles" content="{grip}">'
                '<strong data-product-title="Sonrei">Sonrei</strong>'
            ),
        )
        self.assertIn(
            "unmatched product title",
            assess_deck_content(
                '<meta name="anata-brand" content="Earth Moon Magick">'
                f'<meta name="anata-listing-titles" content="{anima}">'
                '<strong data-product-title="Earth Moon Magick">Earth Moon Magick</strong>'
            ),
        )
        self.assertIn(
            "unmatched product title",
            assess_deck_content(
                f'<meta name="anata-listing-titles" content="{jerky_raw}">'
                '<strong data-product-title="Price">Price</strong>'
            ),
        )
        cjk = "Acme 保湿面霜"
        self.assertNotIn(
            "unmatched product title",
            assess_deck_content(
                '<meta name="anata-brand" content="Acme">'
                f'<meta name="anata-listing-titles" content="{cjk}">'
                f'<strong data-product-title="{cjk}">{cjk}</strong>'
            ),
        )
        self.assertIn(
            "unmatched product title",
            assess_deck_content(
                '<meta name="anata-brand" content="Acme">'
                f'<meta name="anata-listing-titles" content="{cjk}">'
                '<strong data-product-title="Acme">Acme</strong>'
            ),
        )

    def test_unicode_titles_are_not_placeholders(self) -> None:
        self.assertTrue(price_label_is_placeholder(""))
        self.assertTrue(price_label_is_placeholder("$"))
        self.assertTrue(price_label_is_placeholder("Price"))
        self.assertFalse(price_label_is_placeholder("保湿面霜"))
        cases = (
            ("保湿面霜", "保湿面霜", "花王", False),
            ("Acme 保湿面霜", "Acme 保湿面霜", "Acme", False),
            ("花王", "花王 保湿面霜", "花王", True),
            ("Acme", "Acme 保湿面霜", "Acme", True),
            ("Price", "保湿面霜", "花王", True),
            ("$", "保湿面霜", "花王", True),
            ("Crème Hydratante", "Crème Hydratante", "Nivea", False),
            ("Увлажняющий крем", "Увлажняющий крем", "Нивея", False),
            ("كريم مرطب", "كريم مرطب", "نيفيا", False),
            ("Grip Stick", "Grip Stick - Hydrating Lip Treatment for Dry Lips", "Sonrei", False),
            ("Sonrei", "Grip Stick - Hydrating Lip Treatment for Dry Lips", "Sonrei", True),
            ("fwee US | New and Innovative: The Future of Makeup", "fwee Lip & Cheek Blurry Pudding Pot", "fwee", True),
        )
        for shown, raw, brand, should_fail in cases:
            deck = (
                f'<meta name="anata-brand" content="{brand}">'
                f'<meta name="anata-listing-titles" content="{raw}">'
                f'<strong data-product-title="{shown}">{shown}</strong>'
            )
            findings = assess_deck_content(deck)
            if should_fail:
                self.assertTrue(findings, shown)
            else:
                self.assertNotIn("unmatched product title", findings, shown)


class CaseStudyTests(unittest.TestCase):
    def test_category_picks_one_study_and_the_shared_link_is_not_labeled(self) -> None:
        tarot = relevant_case_study("Tarot and oracle decks")
        makeup = relevant_case_study("color cosmetics makeup")
        self.assertIsNotNone(tarot)
        self.assertIsNotNone(makeup)
        assert tarot is not None and makeup is not None
        self.assertNotEqual(tarot["url"], makeup["url"])
        self.assertIsNone(relevant_case_study("wireless guitar systems"))
        labeled = render_case_studies_section(category="tarot oracle")
        self.assertEqual(labeled.lower().count("picked for this brand"), 1)
        self.assertIn(str(tarot["url"]), labeled)
        shared = render_case_studies_section(DEFAULT_CASE_STUDY_URL, category="wireless audio")
        self.assertNotIn("picked for this brand", shared.lower())
        self.assertNotIn(DEFAULT_CASE_STUDY_URL, shared)


class AdsPlaceholderTests(unittest.TestCase):
    def test_placeholder_advice_without_data_is_not_a_finding(self) -> None:
        from sales_support_agent.services.deck.existing_seller import ads_html

        advice = ads_html((EARTH,))
        self.assertIn("Sponsored Products", advice)
        self.assertNotIn("data-finding", advice)
