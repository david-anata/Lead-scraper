"""Quality gate, offer lead, numbering, placeholders, and stale follow-up dates."""

from __future__ import annotations

import re
import unittest
from dataclasses import dataclass
from datetime import date
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from sales_support_agent.services.deck.calendar import refresh_stale_follow_up
from sales_support_agent.services.deck.catalog import (
    CatalogProduct,
    apply_catalog_to_hero,
    brand_strengths,
    complete_sentences,
    gather_catalog,
    is_third_party_product,
    named_product_title,
    resolve_public_site,
    score_amazon_readiness,
)
from sales_support_agent.services.deck.quality import assess_deck_content, public_deck_block_reason
from sales_support_agent.services.deck.sections import renumber_rendered_sections

try:
    from sqlalchemy import select

    from sales_support_agent.models.database import create_session_factory, init_database, session_scope
    from sales_support_agent.models.entities import AutomationRun
    from sales_support_agent.services.deck.market_evidence import LaunchMarket
    from sales_support_agent.services.deck_generator import DeckGenerationService
    from sales_support_agent.services.helium10 import XrayProduct
    from sales_support_agent.services.product_research import EnrichedHeroProduct
    from tests.test_deck_generator import _build_settings

    SQLALCHEMY_AVAILABLE = True
except ModuleNotFoundError as exc:
    if exc.name not in {"sqlalchemy", "tests"}:
        raise
    SQLALCHEMY_AVAILABLE = False


class CatalogAndCopyTests(unittest.TestCase):
    def test_homepage_title_is_not_a_named_product(self) -> None:
        self.assertFalse(named_product_title("Home - Example Brand", brand="Example Brand"))
        self.assertTrue(named_product_title("Steel cargo lock", brand="Example Brand"))

    def test_shopify_catalog_reads_product_pages_not_the_homepage(self) -> None:
        pages = {
            "https://example.test/products.json?limit=10": (
                200,
                "application/json",
                '{"products":[{"title":"Steel cargo lock","handle":"steel-cargo-lock",'
                '"images":[{"src":"https://cdn.example.test/lock.jpg"}],'
                '"variants":[{"price":"42.00"}],"body_html":"<p>A lock.</p>"}]}',
            )
        }

        def fetch(url: str):
            return pages.get(url, (404, "text/html", ""))

        products = gather_catalog("https://example.test", fetch=fetch)
        self.assertEqual([item.name for item in products], ["Steel cargo lock"])
        self.assertEqual(products[0].image_url, "https://cdn.example.test/lock.jpg")
        self.assertEqual(products[0].price, "$42.00")

    def test_readiness_uses_each_catalog_signal(self) -> None:
        priced, priced_channel, priced_reasons = score_amazon_readiness("Floor safe", "A compact safe.", "$120")
        self_install, _, self_reasons = score_amazon_readiness("Plug-in OBD tracker", "Simple plug'n play tracker.", "")
        installed, installed_channel, _ = score_amazon_readiness(
            "Video telematics",
            "Professional install and hardwired. Call for quote.",
            "",
        )
        subscription, subscription_channel, _ = score_amazon_readiness(
            "Fleet tracker",
            "Requires a monthly service plan.",
            "$40",
        )
        quote_only, quote_channel, _ = score_amazon_readiness("Warehouse unit", "Contact for pricing.", "")
        self.assertGreater(priced, 0)
        self.assertIn("list price", priced_reasons)
        self.assertEqual(priced_channel, "")
        self.assertGreater(self_install, 0)
        self.assertIn("self-install", self_reasons)
        self.assertLess(installed, 0)
        self.assertEqual(installed_channel, "dealer channel")
        self.assertLess(subscription, self_install)
        self.assertEqual(subscription_channel, "dealer channel")
        self.assertEqual(quote_channel, "dealer channel")

    def test_fixture_catalog_leads_with_self_install_products(self) -> None:
        pages = {
            "https://brand.example/": (
                200,
                "text/html",
                "<a href='/product/obd'>OBD</a>"
                "<a href='/product/lock'>Lock</a>"
                "<a href='/product/safe'>Safe</a>"
                "<a href='/product/video'>Video</a>"
                "<a href='/product/fleet'>Fleet</a>",
            ),
            "https://brand.example/product/obd": _product_page("Plug-in OBD tracker", "A simple plug'n play tracker.", ""),
            "https://brand.example/product/lock": _product_page("TRUK-LOK truck-bed lock", "Self-install lock for a truck bed.", "$89.00"),
            "https://brand.example/product/safe": _product_page("Floor safe", "A compact safe for the cab.", "$120.00"),
            "https://brand.example/product/video": _product_page("Video telematics", "Professional install and hardwired.", ""),
            "https://brand.example/product/fleet": _product_page("Hardwired fleet tracker", "Monthly service plan. Request a quote.", ""),
        }

        def fetch(url: str):
            return pages.get(url, (404, "text/html", ""))

        names = [item.name for item in gather_catalog("https://brand.example", fetch=fetch)]
        self.assertEqual(
            names[:3],
            ["TRUK-LOK truck-bed lock", "Plug-in OBD tracker", "Floor safe"],
        )
        self.assertGreater(names.index("Plug-in OBD tracker"), -1)
        self.assertGreater(names.index("Video telematics"), names.index("Plug-in OBD tracker"))
        self.assertGreater(names.index("Hardwired fleet tracker"), names.index("Floor safe"))
        fleet = next(item for item in gather_catalog("https://brand.example", fetch=fetch) if "fleet" in item.name.casefold())
        self.assertEqual(fleet.channel, "dealer channel")

    def test_requested_product_url_keeps_that_product(self) -> None:
        products = (
            CatalogProduct(name="Plug-in OBD tracker", url="https://brand.example/product/obd", price="$10.00"),
            CatalogProduct(name="Floor safe", url="https://brand.example/product/safe", price="$20.00"),
        )
        @dataclass
        class _Hero:
            title: str = "Floor safe"
            image_url: str = ""
            image_supported: bool = False
            price: str = ""
            price_supported: bool = False
            description: str = ""
            source_url: str = "https://brand.example/product/safe"

        updated = apply_catalog_to_hero(_Hero(), products)
        self.assertEqual(updated.source_url, "https://brand.example/product/safe")
        self.assertEqual(updated.price, "$20.00")

    def test_redirect_and_canonical_replace_the_requested_host(self) -> None:
        def fetch(url: str):
            if "alias.example" in url:
                return (301, "text/html", "", "https://brand.example/start")
            if url.startswith("https://brand.example/start"):
                return (200, "text/html", '<link rel="canonical" href="https://brand.example/">', "")
            return (404, "text/html", "", "")

        self.assertEqual(resolve_public_site("https://alias.example", fetch=fetch), "https://brand.example/")
        self.assertEqual(resolve_public_site("https://does-not-resolve.invalid"), "")

    def test_blurb_keeps_the_last_full_sentence(self) -> None:
        cleaned = complete_sentences("Locks since 1930. Contact the team […]" )
        self.assertEqual(cleaned, "Locks since 1930.")
        self.assertNotIn("[", cleaned)

    def test_strengths_come_from_site_facts(self) -> None:
        strengths = brand_strengths(
            description="Established 1984. The line is covered by patents.",
            products=[{"name": "Lock"}, {"name": "Safe"}, {"name": "Seal"}],
        )
        self.assertIn("The brand has operated since 1984.", strengths)
        self.assertIn("The site cites patent protection.", strengths)
        self.assertIn("The public catalog names 3 products.", strengths)

    def test_finding_keeps_the_sentence_in_the_body(self) -> None:
        from sales_support_agent.services.deck.dataset import finding_title_and_body

        text = "The Amazon launch page still needs a title, an image stack, and the offer written in the store's own words."
        title, body = finding_title_and_body(text)
        self.assertEqual(body, text)
        self.assertNotEqual(title, text)
        self.assertFalse(body.startswith(title))
        self.assertTrue(body.endswith("."))
        year_title, year_body = finding_title_and_body("The brand has operated since 1998.")
        self.assertEqual(year_title, "Since 1998")
        self.assertEqual(year_body, "The brand has operated since 1998.")

    def test_third_party_brand_is_excluded(self) -> None:
        self.assertTrue(
            is_third_party_product("Othermaker PL320 Brass Padlock", client_brand="Example Brand")
        )
        self.assertTrue(
            is_third_party_product("Cargo lock", vendor="Othermaker", client_brand="Example Brand")
        )
        self.assertFalse(is_third_party_product("Example Brand cargo lock", client_brand="Example Brand"))
        self.assertFalse(is_third_party_product("TRUK-LOK truck bed lock", client_brand="Example Brand"))
        self.assertFalse(is_third_party_product("Cargo lock", vendor="Example Brand", client_brand="Example Brand"))

    def test_internal_input_phrases_fail_the_gate(self) -> None:
        phrases = (
            "Competitor and market metrics are left out",
            "No Amazon market export is attached, so category revenue, units, and competitor counts are left out.",
            "No competitor export was supplied, so there is no benchmark column",
            "Store copy only. Category revenue, units, and competitor counts stay out until an export supplies them",
            "Quoted from the brand site. No category benchmark is attached.",
            "Search volume is not in this deck. Do not forecast keyword demand until a keyword export is attached.",
        )
        for phrase in phrases:
            self.assertIn("internal input", assess_deck_content(f"<p>{phrase}</p>"), phrase)

    def test_b2b_catalog_without_matching_studies_says_so(self) -> None:
        from sales_support_agent.services.deck.agency_sections import render_case_studies_section

        self.assertEqual(render_case_studies_section(audience="b2b"), "")

    def test_placeholder_and_duplicate_blocks_fail_the_gate(self) -> None:
        placeholder = assess_deck_content("<p>NO IMAGE AVAILABLE</p>")
        self.assertIn("image placeholder", placeholder)
        sentence = "Simplify the above-the-fold value proposition so the primary outcome is readable in under five seconds."
        duplicate = assess_deck_content(f"<ul><li>{sentence}</li><li>{sentence}</li></ul>")
        self.assertIn("duplicate block", duplicate)

    def test_full_deck_meta_requires_products_image_and_market_evidence(self) -> None:
        html = (
            '<meta name="anata-market-mode" content="dtc">'
            '<meta name="anata-named-products" content="0">'
            '<meta name="anata-product-image" content="no">'
            '<meta name="anata-competitor-count" content="0">'
            '<meta name="anata-keyword-count" content="0">'
        )
        findings = assess_deck_content(html)
        for item in ("no named products", "no product image", "no competitor data", "no keyword data"):
            self.assertIn(item, findings)
        reason = public_deck_block_reason(
            {"market_mode": "dtc", "content_gate_passed": False, "content_gate_findings": findings}
        )
        self.assertTrue(reason.lower().startswith("content gate"))

    def test_past_and_holiday_follow_up_dates_move_forward(self) -> None:
        thanksgiving = "Follow-up on Thursday, November 26"
        refreshed = refresh_stale_follow_up(thanksgiving, today=date(2026, 11, 29))
        self.assertNotIn("November 26", refreshed)
        self.assertTrue(refreshed.startswith("Follow-up on "))
        kept = refresh_stale_follow_up("Follow-up on Wednesday, December 2", today=date(2026, 11, 29))
        self.assertEqual(kept, "Follow-up on Wednesday, December 2")

    def test_rendered_numbers_follow_the_sections_that_exist(self) -> None:
        html = """
        <ul class="rail-list">
          <li><a class="rail-item is-summary" href="#summary"><span class="num">★</span>Executive summary</a></li>
          <li><a class="rail-item" href="#sec-01"><span class="num">01</span>Brand</a></li>
          <li><a class="rail-item is-disabled" href="#"><span class="num">03</span>Competitors</a></li>
          <li><a class="rail-item" href="#sec-04"><span class="num">04</span>Channel plan</a></li>
          <li><a class="rail-item" href="#sec-10"><span class="num">10</span>Offer &amp; pricing</a></li>
        </ul>
        <span id="rail-progress-text">Section ★ of 8</span>
        <a class="rail-util primary" href="#sec-08">Get started</a>
        <a class="scroll-link" href="#sec-08">Section 08 · Offers</a>
        <div class="section-divider" id="sec-01"><div class="sd-num">01</div></div>
        <div class="section-divider" id="sec-04"><div class="sd-num">04</div></div>
        <div class="section-divider" id="sec-10"><div class="sd-num">10</div><h2>Offer and pricing</h2></div>
        """
        rendered = renumber_rendered_sections(html)
        self.assertNotIn("is-disabled", rendered)
        numbers = re.findall(r'<div class="sd-num">(\d+)</div>', rendered)
        self.assertEqual(numbers, ["01", "02", "03"])
        self.assertIn('href="#sec-03"', rendered)
        self.assertIn("Section ★ of 3", rendered)
        self.assertIn('class="rail-util primary" href="#sec-03"', rendered)
        self.assertIn("Section 03 · Offers", rendered)


def _plain(value: str) -> str:
    text = re.sub(r"<[^>]+>", " ", value or "")
    text = re.sub(r"[^a-z0-9 ]+", " ", text.casefold())
    return re.sub(r"\s+", " ", text).strip()


def _near_copy(left: str, right: str) -> bool:
    if not left or not right:
        return False
    if left == right:
        return True
    if len(left) >= 20 and left in right:
        return True
    if len(right) >= 20 and right in left:
        return True
    left_tokens = set(left.split())
    right_tokens = set(right.split())
    if len(left_tokens) < 4 or len(right_tokens) < 4:
        return False
    shared = len(left_tokens & right_tokens)
    return shared / min(len(left_tokens), len(right_tokens)) >= 0.75


def assert_no_repeated_prospect_copy(html: str) -> None:
    """Section bands must not repeat the following card title or subtitle."""

    visible = re.sub(r"<style\b[^>]*>.*?</style>", " ", html, flags=re.I | re.S)
    visible = re.sub(r"<script\b[^>]*>.*?</script>", " ", visible, flags=re.I | re.S)
    visible = re.sub(r'<aside class="rail".*?</aside>', " ", visible, flags=re.I | re.S)
    seen: dict[str, int] = {}
    for raw in re.findall(r">(.*?)<", visible, flags=re.S):
        sentence = re.sub(r"\s+", " ", raw).strip()
        if len(sentence) < 40:
            continue
        seen[sentence] = seen.get(sentence, 0) + 1
    repeated = [sentence for sentence, count in seen.items() if count > 1]
    assert repeated == [], repeated
    bands = list(
        re.finditer(
            r'<div class="section-divider"[^>]*>\s*<div class="sd-num">\d+</div>\s*<div>\s*'
            r'<p class="sd-eye">.*?</p>\s*<h2 class="sd-h">(.*?)</h2>\s*<p class="sd-thesis">(.*?)</p>',
            visible,
            flags=re.I | re.S,
        )
    )
    slides = list(
        re.finditer(
            r'<h2 class="slide-title">(.*?)</h2>.*?<p class="caption">(.*?)</p>',
            visible,
            flags=re.I | re.S,
        )
    )
    collisions = []
    for band in bands:
        following = next((slide for slide in slides if slide.start() > band.end()), None)
        if following is None:
            continue
        band_bits = (_plain(band.group(1)), _plain(band.group(2)))
        card_bits = (_plain(following.group(1)), _plain(following.group(2)))
        for band_bit in band_bits:
            for card_bit in card_bits:
                if _near_copy(band_bit, card_bit):
                    collisions.append((band.group(1), following.group(1)))
            if _near_copy(band_bits[0], band_bits[1]):
                collisions.append((band.group(1), band.group(2)))
    assert collisions == [], collisions


def _product_page(name: str, description: str, price: str) -> tuple[int, str, str]:
    offer = ""
    if price:
        amount = price.replace("$", "").replace(",", "")
        offer = f',"offers":{{"price":"{amount}","priceCurrency":"USD"}}'
    body = (
        '<script type="application/ld+json">'
        f'{{"@type":"Product","name":"{name}","description":"{description}"{offer},'
        f'"image":"https://cdn.example.test/item.jpg"}}'
        "</script>"
        f"<p>{description}</p>"
    )
    return (200, "text/html", body)


def _catalog() -> tuple[CatalogProduct, ...]:
    return (
        CatalogProduct(
            name="Steel cargo lock",
            url="https://example.test/products/steel-cargo-lock",
            image_url="https://cdn.example.test/lock.jpg",
            price="$42.00",
            description="A lock for commercial cargo doors.",
        ),
    )


def _market(query: str, brand: str = "") -> LaunchMarket:
    del brand
    return LaunchMarket(
        query=query or "cargo lock",
        keywords=(query or "cargo lock",),
        source="test",
        competitors=(
            XrayProduct(
                display_order=1,
                title="Heavy duty cargo lock",
                asin="B0EXAMPLE1",
                url="https://www.amazon.com/dp/B0EXAMPLE1",
                image_url="https://cdn.example.test/rival.jpg",
                brand="Example Rival",
                price=39.0,
                price_label="$39.00",
                revenue=None,
                revenue_label="",
                units_sold=None,
                units_label="",
                bsr=None,
                bsr_label="",
                rating=4.2,
                rating_label="4.2",
                review_count=80,
                category="cargo",
                seller_country="",
                size_tier="",
                fulfillment="",
                dimensions="",
                weight="",
            ),
        ),
    )


@unittest.skipUnless(SQLALCHEMY_AVAILABLE, "sqlalchemy is required")
class LaunchDeckTests(unittest.TestCase):
    def _hero(self) -> EnrichedHeroProduct:
        return EnrichedHeroProduct(
            asin="",
            candidate_asin="",
            brand_name="Example Brand",
            title="Home - Example Brand",
            source_url="https://example.test",
            description="Commercial cargo and logistics security equipment. The brand has operated since 1998 and holds patents on the lock line.",
            price="",
            dimensions="",
            image_url="",
            product_type="cargo",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )

    def _generate(self, *, with_evidence: bool, amazon_status: str = "absent"):
        from sales_support_agent.services.deck.amazon_presence import AmazonPresence

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        absent = AmazonPresence(
            status=amazon_status,
            source="search" if amazon_status == "absent" else "unconfigured",
            detail="No matching listing." if amazon_status == "absent" else "Amazon search is not configured.",
        )
        with session_scope(session_factory) as session:
            service = DeckGenerationService(_build_settings(), session)
            service.product_research.enrich_target_product = lambda _target: self._hero()  # type: ignore[method-assign]
            service.amazon_lookup = lambda brand_name, domain="": absent  # type: ignore[method-assign]
            service.catalog_lookup = (lambda _url: _catalog()) if with_evidence else (lambda _url: ())  # type: ignore[method-assign]
            service.market_lookup = _market if with_evidence else (lambda query, brand="": None)  # type: ignore[method-assign]
            result = service.generate_deck(
                target_product_input="https://example.test",
                include_recommended_plan=True,
                growth_plan_inputs={},
                trigger="abby_yes",
            )
        with session_scope(session_factory) as session:
            run = session.execute(select(AutomationRun)).scalar_one()
            summary = dict(run.summary_json or {})
        return result, summary

    def test_ready_launch_deck_passes_and_leads_with_the_agency_offer(self) -> None:
        result, summary = self._generate(with_evidence=True)
        html = str(summary.get("deck_html") or "")
        story = str(summary.get("story_markdown") or "")
        self.assertTrue(result.content_gate_passed, result.content_gate_findings)
        self.assertIn("Steel cargo lock", html)
        self.assertIn("https://cdn.example.test/lock.jpg", html)
        self.assertIn("Heavy duty cargo lock", html)
        self.assertNotIn("NO IMAGE AVAILABLE", html)
        self.assertNotIn("No image available", html)
        self.assertNotIn("No product image available", html)
        visible = re.sub(r"<style\b[^>]*>.*?</style>", " ", html, flags=re.I | re.S)
        visible = re.sub(r"<script\b[^>]*>.*?</script>", " ", visible, flags=re.I | re.S)
        visible = re.sub(r"<img\b[^>]*>", " ", visible, flags=re.I)
        self.assertNotIn("DYI", visible)
        self.assertIn("DIY", story)
        self.assertIn("offer-card featured", html)
        self.assertIn("Agency launch", html)
        self.assertNotIn("DFY", visible)
        self.assertNotIn("· Optional", html)
        self.assertNotIn("· OPTIONAL", html)
        self.assertIn("We review this plan and pick your launch products.", html)
        self.assertEqual(html.count("B2B launch would be a new account type for us."), 1)
        self.assertNotIn("slide-proof", html)
        self.assertEqual(html.count("Our full agency service."), 1)
        self.assertNotIn("Start with the platform", html)
        self.assertNotIn("Sync, Analyze, Decide, Act, Confirm", html)
        self.assertIn("The brand has operated since 1998.", html)
        self.assertIn("The site cites patent protection.", html)
        self.assertNotIn("usable primary image", html)
        self.assertIn('<span class="num">01</span> ', html)
        self.assertIn("Steel cargo lock", html)
        self.assertIn("$42.00", html)
        self.assertNotIn("[…]", html)
        self.assertNotIn("[...]", html)
        visible_copy = re.sub(r"<style\b[^>]*>.*?</style>", " ", html, flags=re.I | re.S)
        visible_copy = re.sub(r"<script\b[^>]*>.*?</script>", " ", visible_copy, flags=re.I | re.S)
        for phrase in (
            "Competitor and market metrics are left out",
            "No Amazon market export",
            "benchmark column",
            "Store copy only",
            "No category benchmark is attached",
            "Search volume is not in this deck",
            "no competitor metrics",
        ):
            self.assertNotIn(phrase, visible_copy)
        featured = html.split("offer-card featured", 1)[1][:500]
        self.assertIn("Agency launch", featured)
        self.assertIn("$3,000", featured)
        self.assertNotIn(">DFY<", featured)
        self.assertNotIn("Start the free 14-day trial and connect Amazon", html)
        self.assertNotIn("Anata Intelligence · Free 14-day trial", html)
        self.assertEqual(html.count("Simplify the above-the-fold value proposition"), 1)
        numbers = re.findall(r'<div class="sd-num">(\d+)</div>', html)
        self.assertEqual(numbers, [f"{index:02d}" for index in range(1, len(numbers) + 1)])
        self.assertIn(f"Section ★ of {len(numbers)}", html)
        offer_ids = re.findall(r'<div class="section-divider" id="(sec-\d+)"><div class="sd-num">\d+</div>', html)
        offers_href = re.search(r'class="rail-util primary" href="#(sec-\d+)"', html)
        self.assertIsNotNone(offers_href)
        self.assertEqual(offers_href.group(1), offer_ids[-1])
        self.assertIn("## Executive summary", story)
        self.assertIn("Amazon launch plan", story)
        self.assertIn("## Market", story)
        self.assertIn("Steel cargo lock", story)
        self.assertIn("**Why now:**", story)
        self.assertIn("Amazon listing", story)

    def test_b2b_catalog_does_not_use_consumer_case_studies(self) -> None:
        _result, summary = self._generate(with_evidence=True)
        html = str(summary.get("deck_html") or "")
        self.assertNotIn("SeroVital", html)
        self.assertEqual(html.count("B2B launch would be a new account type for us."), 1)

    def test_unconfirmed_amazon_absence_is_not_claimed(self) -> None:
        _result, summary = self._generate(with_evidence=True, amazon_status="unknown")
        html = str(summary.get("deck_html") or "")
        self.assertNotIn("is not an Amazon seller", html)
        self.assertNotIn("not an Amazon seller", html)

    def test_confirmed_absence_names_it_and_no_sentence_repeats(self) -> None:
        _result, summary = self._generate(with_evidence=True, amazon_status="absent")
        html = str(summary.get("deck_html") or "")
        self.assertIn("is not an Amazon seller", html)
        self.assertIn("Agency launch", html)
        self.assertNotIn(">DFY<", html)
        self.assertIn("We review this plan and pick your launch products.", html)
        self.assertEqual(html.count("B2B launch would be a new account type for us."), 1)
        assert_no_repeated_prospect_copy(html)

    def test_unknown_amazon_deck_has_no_repeated_headings(self) -> None:
        _result, summary = self._generate(with_evidence=True, amazon_status="unknown")
        html = str(summary.get("deck_html") or "")
        self.assertNotIn("is not an Amazon seller", html)
        assert_no_repeated_prospect_copy(html)

    def test_stored_follow_up_date_changes_only_in_the_response(self) -> None:
        from tests.test_deck_generator import DeckRoutingTests

        client, session_factory = DeckRoutingTests._make_client(self)
        stored = "<h4>Follow-up on Thursday, November 26</h4>"
        with session_scope(session_factory) as session:
            run = AutomationRun(
                run_type="deck_generation",
                status="success",
                trigger="test",
                summary_json={
                    "export_token": "date-token",
                    "deck_slug": "date-check",
                    "deck_html": stored,
                    "market_mode": "dtc",
                    "content_gate_passed": True,
                    "content_gate_findings": [],
                    "evidence_status": "ready",
                    "market_evidence_sufficient": True,
                },
            )
            session.add(run)
            session.flush()
            run_id = run.id
        page = client.get(f"/decks/date-check/{run_id}/date-token")
        self.assertEqual(page.status_code, 200)
        self.assertNotIn("November 26", page.text)
        with session_scope(session_factory) as session:
            saved = session.execute(select(AutomationRun).where(AutomationRun.id == run_id)).scalar_one()
            self.assertIn("November 26", str((saved.summary_json or {}).get("deck_html") or ""))


if __name__ == "__main__":
    unittest.main()
