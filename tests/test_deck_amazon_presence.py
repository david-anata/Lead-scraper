"""Amazon presence, deck titles, follow-up dates, and the content gate."""

from __future__ import annotations

import unittest
from datetime import date
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from sales_support_agent.services.deck.existing_seller import creative_html
from sales_support_agent.services.deck.amazon_presence import (
    ABSENT,
    PRESENT,
    UNKNOWN,
    AmazonPresence,
    _search_terms,
    asserts_amazon_absence,
    listing_plan_text,
    lookup_brand_on_amazon,
    presence_warnings,
)
from sales_support_agent.services.deck.calendar import next_follow_up_date, us_federal_holidays
from sales_support_agent.services.deck.formatting import (
    clean_strategy_brand,
    scrub_scraped_page_chrome,
    strategy_deck_title,
)
from sales_support_agent.services.deck.quality import assess_deck_content

try:
    from sqlalchemy import select

    from sales_support_agent.models.database import create_session_factory, init_database, session_scope
    from sales_support_agent.models.entities import AutomationRun
    from sales_support_agent.services.deck_generator import DeckGenerationService
    from sales_support_agent.services.product_research import EnrichedHeroProduct
    from tests.test_deck_generator import _build_settings

    SQLALCHEMY_AVAILABLE = True
except ModuleNotFoundError as exc:
    if exc.name not in {"sqlalchemy", "tests"}:
        raise
    SQLALCHEMY_AVAILABLE = False


class _SearchClient:
    def __init__(self, payload, product=None):
        self.payload = payload
        self.product = product or {}
        self.searches: list[str] = []
        self.fetched: list[str] = []

    def search(self, term, page=1, amazon_domain=None):
        del page, amazon_domain
        self.searches.append(term)
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload

    def get_product(self, asin, amazon_domain=None):
        del amazon_domain
        self.fetched.append(asin)
        return self.product


def _presence(status: str, listings=()) -> AmazonPresence:
    return AmazonPresence(status=status, source="test", listings=tuple(listings))


class TitleCleanupTests(unittest.TestCase):
    def test_title_is_brand_without_duplicate_product_or_region(self) -> None:
        self.assertEqual(strategy_deck_title("Xvive Audio", "Xvive"), "Xvive Audio x anata strategy deck")
        self.assertEqual(strategy_deck_title("Elvy Charger"), "Elvy x anata strategy deck")
        self.assertEqual(strategy_deck_title("Earth Moon Magick Tarot"), "Earth Moon Magick x anata strategy deck")
        self.assertEqual(strategy_deck_title("fwee US"), "fwee x anata strategy deck")
        self.assertEqual(strategy_deck_title("Northstar", "Black"), "Northstar Black x anata strategy deck")
        self.assertEqual(
            clean_strategy_brand("Home - Babaco Alarm Systems"),
            "Babaco Alarm Systems",
        )

    def test_body_drops_home_page_and_contact_us_nav(self) -> None:
        text = "<p>Xvive Audio - Home Page</p><p>Contact Us Shop About FAQ We build wireless systems.</p>"
        cleaned = scrub_scraped_page_chrome(text)
        self.assertNotIn("Home Page", cleaned)
        self.assertNotIn("Contact Us", cleaned)
        self.assertIn("wireless systems", cleaned)
        self.assertIn("content:'—'", scrub_scraped_page_chrome("<style>.a{content:'—'}</style><p>Hi - Home Page</p>"))


class FollowUpDateTests(unittest.TestCase):
    def test_thanksgiving_2026_skips_black_friday(self) -> None:
        thanksgiving = date(2026, 11, 26)
        self.assertIn(thanksgiving, us_federal_holidays(2026))
        self.assertEqual(next_follow_up_date(date(2026, 11, 23)), date(2026, 11, 30))
        self.assertNotEqual(next_follow_up_date(date(2026, 11, 23)), date(2026, 11, 27))

    def test_year_end_break_is_skipped(self) -> None:
        self.assertEqual(next_follow_up_date(date(2026, 12, 21)), date(2027, 1, 4))
        self.assertEqual(next_follow_up_date(date(2026, 12, 28)), date(2027, 1, 4))
        self.assertEqual(next_follow_up_date(date(2026, 12, 1)), date(2026, 12, 4))

    def test_weekend_and_observed_independence_day_are_skipped(self) -> None:
        self.assertEqual(next_follow_up_date(date(2026, 11, 19)), date(2026, 11, 23))
        self.assertIn(date(2026, 7, 3), us_federal_holidays(2026))
        self.assertEqual(next_follow_up_date(date(2026, 6, 30)), date(2026, 7, 6))

    def test_offer_section_does_not_name_thanksgiving_or_black_friday(self) -> None:
        from sales_support_agent.services.deck.agency_sections import render_offer_section

        html = render_offer_section(
            offer_cards_html="",
            urls={"trial": "https://example.com/trial", "booking": "https://example.com/book"},
            generated=date(2026, 11, 23),
        )
        self.assertIn("November 30", html)
        self.assertNotIn("November 26", html)
        self.assertNotIn("November 27", html)


class _IChooseClient:
    """IChoose listings come back for the short brand, not the legal name or the domain stem."""

    def __init__(self, *, fail_short: bool = False, only_domain: bool = False):
        self.searches: list[str] = []
        self.fail_short = fail_short
        self.only_domain = only_domain

    def _hits(self) -> dict:
        return {
            "request_info": {"success": True},
            "search_results": [
                {
                    "asin": "B0DY5F6862",
                    "title": "IChoose Daily",
                    "brand": "IChoose",
                    "categories": ["Vitamins & Dietary Supplements"],
                    "rating": 4.2,
                    "ratings_total": 10,
                    "price": {"raw": "$18.00"},
                    "image": "https://example.com/search.jpg",
                },
                {
                    "asin": "B0GJVKZJH4",
                    "title": "IChoose Weekly Pack",
                    "brand": {"name": "ICHOOSE"},
                    "categories": ["Vitamins & Dietary Supplements"],
                    "rating": 4.4,
                    "ratings_total": 40,
                    "price": {"value": 28},
                },
                {
                    "asin": "B0DYBLDF1F",
                    "title": "IChoose Travel Kit",
                    "brand": "I Choose",
                    "categories": ["Vitamins & Dietary Supplements"],
                    "rating": 4.1,
                    "ratings_total": 12,
                    "price": {"raw": "$16.00"},
                },
            ],
        }

    def search(self, term, page=1, amazon_domain=None):
        del page, amazon_domain
        self.searches.append(term)
        key = term.lower()
        if self.only_domain:
            return self._hits() if key == "ichooseglobal" else {"request_info": {"success": True}, "search_results": []}
        if key in {"ichoose", "i choose"}:
            if self.fail_short:
                raise TimeoutError("amazon search timed out")
            return self._hits()
        if key == "ichoose global":
            return {
                "request_info": {"success": True},
                "search_results": [{
                    "asin": "B0OTHERGLOB",
                    "title": "Global Choice Planner",
                    "brand": "Global Choice",
                }],
            }
        return {"request_info": {"success": True}, "search_results": []}

    def get_product(self, asin, amazon_domain=None):
        del amazon_domain
        if asin != "B0DY5F6862":
            return {}
        return {
            "product": {
                "title": "IChoose Daily Vitamin",
                "brand": "IChoose",
                "rating": 4.6,
                "ratings_total": 812,
                "buybox_winner": {"price": {"raw": "$24.00"}},
                "images": [{"link": f"https://example.com/{i}.jpg"} for i in range(7)],
            }
        }


class AmazonLookupTests(unittest.TestCase):
    def test_ichoose_global_matches_the_short_brand_field(self) -> None:
        client = _IChooseClient()
        found = lookup_brand_on_amazon(
            "IChoose Global",
            domain="ichooseglobal.com",
            client=client,
            category_terms=["vitamins"],
        )
        self.assertEqual(found.status, PRESENT, found.detail)
        self.assertIn("ichoose", client.searches)
        self.assertEqual(
            [item["asin"] for item in found.listings],
            ["B0DY5F6862", "B0GJVKZJH4", "B0DYBLDF1F"],
        )
        self.assertEqual(found.listings[0]["title"], "IChoose Daily Vitamin")
        self.assertEqual(found.listings[0]["rating"], 4.6)
        self.assertEqual(found.listings[0]["review_count"], 812)
        self.assertEqual(found.listings[0]["price"], "$24.00")
        self.assertEqual(found.listings[0]["image_count"], 7)
        plan = listing_plan_text("IChoose Global", found.listings)
        for fact in ("B0DY5F6862", "IChoose Daily Vitamin", "4.6 stars", "812 reviews", "$24.00", "7 images"):
            self.assertIn(fact, plan)

    def test_concatenated_domain_still_matches_ichoose_brand_field(self) -> None:
        client = _IChooseClient(only_domain=True)
        found = lookup_brand_on_amazon(
            "IChoose Global",
            domain="ichooseglobal.com",
            client=client,
            category_terms=["vitamins"],
        )
        self.assertEqual(found.status, PRESENT, found.detail)
        self.assertIn("B0DY5F6862", [item["asin"] for item in found.listings])

    def test_ichoose_timeout_on_the_short_query_stays_unknown(self) -> None:
        found = lookup_brand_on_amazon(
            "IChoose Global",
            domain="ichooseglobal.com",
            client=_IChooseClient(fail_short=True),
        )
        self.assertEqual(found.status, UNKNOWN)
        self.assertEqual(found.source, "incomplete")

    def test_empty_search_is_absent_and_a_miss_or_error_is_unknown(self) -> None:
        empty = lookup_brand_on_amazon(
            "Babaco",
            client=_SearchClient({"request_info": {"success": True}, "search_results": []}),
        )
        self.assertEqual(empty.status, ABSENT)
        unmatched = lookup_brand_on_amazon(
            "Babaco",
            client=_SearchClient({
                "request_info": {"success": True},
                "search_results": [{"asin": "B0OTHER0001", "title": "Other Lock", "brand": "Other Co"}],
            }),
        )
        self.assertEqual(unmatched.status, UNKNOWN)
        failed = lookup_brand_on_amazon("Babaco", client=_SearchClient(RuntimeError("down")))
        self.assertEqual(failed.status, UNKNOWN)
        self.assertFalse(asserts_amazon_absence("Babaco already sells on Amazon"))
        self.assertTrue(asserts_amazon_absence("Babaco is not an Amazon seller"))

    def test_brand_store_confirms_presence_and_fwee_does_not_search_benow(self) -> None:
        client = _SearchClient({
            "request_info": {"success": True},
            "search_results": [],
            "brand_store": {"title": "fwee", "link": "https://www.amazon.com/stores/fwee/page/ABC"},
        })
        found = lookup_brand_on_amazon("fwee", domain="https://benow.co.kr", client=client)
        self.assertEqual(found.status, ABSENT)
        self.assertEqual(found.listings, ())
        self.assertEqual(client.searches, ["fwee"])
        self.assertEqual(_search_terms("fwee", "benow.co.kr"), ["fwee"])
        linked = _SearchClient({
            "request_info": {"success": True},
            "search_results": [],
            "brand_store": {"title": "fwee", "link": "https://benow.co.kr"},
        })
        confirmed = lookup_brand_on_amazon("fwee", domain="https://benow.co.kr", client=linked)
        self.assertEqual(confirmed.status, PRESENT)
        self.assertEqual(confirmed.source, "brand_store")

    def test_xvive_brand_field_matches_the_longer_prospect_name(self) -> None:
        client = _SearchClient({
            "request_info": {"success": True},
            "search_results": [{
                "asin": "B07XVIVEU2",
                "title": "Xvive U2 Guitar Wireless System",
                "brand": "Xvive",
                "rating": 4.4,
                "ratings_total": 2200,
                "price": {"value": 149},
            }],
        })
        found = lookup_brand_on_amazon(
            "Xvive Audio",
            domain="xviveaudio.com",
            client=client,
            category_terms=["guitar wireless system"],
        )
        self.assertEqual(found.status, PRESENT)
        self.assertEqual(found.listings[0]["asin"], "B07XVIVEU2")
        self.assertIn("xvive audio", client.searches[0])
        name_only = lookup_brand_on_amazon("Xvive Audio", domain="xviveaudio.com", client=client)
        self.assertEqual(name_only.status, ABSENT)
        self.assertIn("B07XVIVEU2", name_only.rejected_asins)

    def test_a_failed_query_blocks_an_absence_claim(self) -> None:
        class _ByTerm:
            def search(self, term, page=1, amazon_domain=None):
                del page, amazon_domain
                if term == "xvive audio":
                    raise RuntimeError("timeout")
                return {"request_info": {"success": True}, "search_results": []}

        found = lookup_brand_on_amazon("Xvive Audio", domain="xviveaudio.com", client=_ByTerm())
        self.assertEqual(found.status, UNKNOWN)
        self.assertEqual(found.source, "incomplete")

    def test_a_shared_first_word_is_not_the_brand(self) -> None:
        for brand in ("Earth", None):
            item = {
                "asin": "B0EARTHBAG1",
                "title": "Earth Rated Dog Poop Bags",
            }
            if brand:
                item["brand"] = brand
            client = _SearchClient({"request_info": {"success": True}, "search_results": [item]})
            found = lookup_brand_on_amazon(
                "Earth Moon Magick",
                domain="earthmoonmagick.com",
                client=client,
                category_terms=["tarot"],
            )
            self.assertNotIn("earth", client.searches)
            self.assertTrue(any(term.startswith("earth moon") for term in client.searches))
            if brand:
                self.assertEqual(found.status, ABSENT, brand)
                self.assertEqual(found.rejected_asins, ("B0EARTHBAG1",))
                self.assertEqual(found.listings, ())
            else:
                self.assertEqual(found.status, UNKNOWN, brand)
        bare = lookup_brand_on_amazon(
            "Earth Moon Magick",
            domain="earthmoonmagick.com",
            client=_SearchClient({
                "request_info": {"success": True},
                "search_results": [{
                    "asin": "B0MAGICK01",
                    "title": "Earth Moon Magick Tarot Deck",
                    "brand": "Earth Moon Magick",
                }],
            }),
        )
        self.assertEqual(bare.status, ABSENT)
        self.assertIn("B0MAGICK01", bare.rejected_asins)
        real = lookup_brand_on_amazon(
            "Earth Moon Magick",
            domain="earthmoonmagick.com",
            client=_SearchClient({
                "request_info": {"success": True},
                "search_results": [{
                    "asin": "B0MAGICK01",
                    "title": "Earth Moon Magick Tarot Deck",
                    "brand": "Earth Moon Magick",
                }],
            }),
            product_terms=["tarot deck"],
        )
        self.assertEqual(real.status, PRESENT)
        self.assertEqual(real.listings[0]["asin"], "B0MAGICK01")

    def test_babaco_alarm_systems_rejects_the_skincare_namesake(self) -> None:
        """Run 3892: Babaco Alarm Systems was matched to a Korean skincare Babaco."""

        client = _SearchClient({
            "request_info": {"success": True},
            "search_results": [
                {
                    "asin": "B0H4ZHBSSQ",
                    "title": "Babaco Fresh Grain Cleanser",
                    "brand": "Babaco",
                    "categories": [{"name": "Skin Care"}],
                    "link": "https://www.amazon.com/dp/B0H4ZHBSSQ",
                },
                {
                    "asin": "B0H5J2ZG8X",
                    "title": "Babaco NMN AI Mirror Mask",
                    "brand": "Babaco",
                    "link": "https://www.amazon.com/dp/B0H5J2ZG8X",
                },
                {
                    "asin": "B0H5HNYNQW",
                    "title": "Babaco Panthe Barrier Cream",
                    "brand": "Babaco",
                    "link": "https://www.amazon.com/dp/B0H5HNYNQW",
                },
            ],
        })
        found = lookup_brand_on_amazon(
            "Babaco Alarm Systems",
            domain="https://babaco.com",
            client=client,
            category_terms=["semi trailer door lock"],
            product_terms=["TRUK-LOK semi trailer door lock"],
        )
        self.assertEqual(found.status, ABSENT, found.detail)
        self.assertEqual(found.source, "rejected_name_match")
        self.assertEqual(found.listings, ())
        self.assertEqual(
            found.rejected_asins,
            ("B0H4ZHBSSQ", "B0H5J2ZG8X", "B0H5HNYNQW"),
        )
        self.assertEqual(client.fetched, [])
        warning = " ".join(presence_warnings(found))
        self.assertIn("Amazon presence: absent (rejected_name_match).", warning)
        for asin in found.rejected_asins:
            self.assertIn(asin, warning)

        stuffed = lookup_brand_on_amazon(
            "Babaco Alarm Systems",
            domain="https://babaco.com",
            client=_SearchClient({
                "request_info": {"success": True},
                "search_results": [{
                    "asin": "B0H4ZHBSSQ",
                    "title": "Babaco Semi Trailer Door Lock Fresh Grain",
                    "brand": "Babaco",
                    "link": "https://www.amazon.com/dp/B0H4ZHBSSQ",
                }],
            }),
            category_terms=["semi trailer door lock"],
            product_terms=["TRUK-LOK trailer door lock"],
        )
        self.assertEqual(stuffed.status, ABSENT)
        self.assertIn("B0H4ZHBSSQ", stuffed.rejected_asins)

    def test_full_brand_and_category_overlap_is_present(self) -> None:
        found = lookup_brand_on_amazon(
            "Babaco Alarm Systems",
            domain="https://babaco.com",
            client=_SearchClient({
                "request_info": {"success": True},
                "search_results": [{
                    "asin": "B0TRUKLOK1",
                    "title": "TRUK-LOK Semi Trailer Door Lock",
                    "brand": "Babaco Alarm Systems",
                    "category": "Trailer Door Locks",
                    "link": "https://www.amazon.com/dp/B0TRUKLOK1",
                }],
            }),
            category_terms=["semi trailer door lock"],
            product_terms=["TRUK-LOK semi trailer door lock"],
        )
        self.assertEqual(found.status, PRESENT, found.detail)
        self.assertEqual([item["asin"] for item in found.listings], ["B0TRUKLOK1"])
        self.assertEqual(found.rejected_asins, ())

        linked = lookup_brand_on_amazon(
            "Babaco Alarm Systems",
            domain="https://www.babaco.com",
            client=_SearchClient({
                "request_info": {"success": True},
                "search_results": [{
                    "asin": "B0H4ZHBSSQ",
                    "title": "Babaco Fresh Grain Cleanser",
                    "brand": "Babaco",
                    "link": "https://www.babaco.com/products/truk-lok",
                }],
            }),
            category_terms=["semi trailer door lock"],
        )
        self.assertEqual(linked.status, PRESENT)
        self.assertEqual(linked.listings[0]["asin"], "B0H4ZHBSSQ")

    def test_exact_short_brand_with_category_overlap_is_present(self) -> None:
        peeler = {
            "asin": "B0OXOPEEL01",
            "title": "OXO Good Grips Vegetable Peeler",
            "brand": "Oxo",
            "link": "https://www.amazon.com/dp/B0OXOPEEL01",
        }
        found = lookup_brand_on_amazon(
            "OXO",
            domain="https://oxo.com",
            client=_SearchClient({"request_info": {"success": True}, "search_results": [peeler]}),
            category_terms=["vegetable peeler"],
        )
        self.assertEqual(found.status, PRESENT, found.detail)
        self.assertEqual(found.listings[0]["asin"], "B0OXOPEEL01")
        self.assertEqual(found.rejected_asins, ())

        name_only = lookup_brand_on_amazon(
            "OXO",
            domain="https://oxo.com",
            client=_SearchClient({"request_info": {"success": True}, "search_results": [peeler]}),
        )
        self.assertEqual(name_only.status, ABSENT)
        self.assertEqual(name_only.listings, ())
        self.assertIn("B0OXOPEEL01", name_only.rejected_asins)

        prefix = lookup_brand_on_amazon(
            "OXO Housewares",
            domain="https://oxohousewares.com",
            client=_SearchClient({"request_info": {"success": True}, "search_results": [peeler]}),
            category_terms=["vegetable peeler"],
        )
        self.assertNotEqual(prefix.status, PRESENT)
        self.assertEqual(prefix.listings, ())

    def test_a_later_hit_for_the_same_asin_can_corroborate(self) -> None:
        class _ByTerm:
            def __init__(self, payloads, *, fail_first: str = ""):
                self.payloads = payloads
                self.fail_first = fail_first
                self.failed: set[str] = set()
                self.searches: list[str] = []
                self.fetched: list[str] = []

            def search(self, term, page=1, amazon_domain=None):
                del page, amazon_domain
                self.searches.append(term)
                if term == self.fail_first and term not in self.failed:
                    self.failed.add(term)
                    raise TimeoutError("amazon search timed out")
                return self.payloads.get(term, {"request_info": {"success": True}, "search_results": []})

            def get_product(self, asin, amazon_domain=None):
                del amazon_domain
                self.fetched.append(asin)
                return {}

        short = {
            "asin": "B07XVIVEU2",
            "title": "Xvive U2",
            "brand": "Xvive",
            "link": "https://www.amazon.com/dp/B07XVIVEU2",
        }
        long = {
            "asin": "B07XVIVEU2",
            "title": "Xvive U2 Guitar Wireless System",
            "brand": "Xvive",
            "link": "https://www.amazon.com/dp/B07XVIVEU2",
        }
        client = _ByTerm({
            "xvive audio": {"request_info": {"success": True}, "search_results": [short]},
            "xvive": {"request_info": {"success": True}, "search_results": [long]},
        })
        found = lookup_brand_on_amazon(
            "Xvive Audio",
            domain="xviveaudio.com",
            client=client,
            category_terms=["guitar wireless system"],
        )
        self.assertEqual(found.status, PRESENT, found.detail)
        self.assertEqual(found.listings[0]["asin"], "B07XVIVEU2")
        self.assertIn("Guitar Wireless System", found.listings[0]["title"])
        self.assertNotIn("B07XVIVEU2", found.rejected_asins)
        self.assertEqual(client.fetched, ["B07XVIVEU2"])

        delayed = _ByTerm(
            {"xvive": {"request_info": {"success": True}, "search_results": [long]}},
            fail_first="xvive audio",
        )
        after_timeout = lookup_brand_on_amazon(
            "Xvive Audio",
            domain="xviveaudio.com",
            client=delayed,
            category_terms=["guitar wireless system"],
        )
        self.assertEqual(after_timeout.status, PRESENT, after_timeout.detail)
        self.assertEqual(after_timeout.listings[0]["title"], "Xvive U2 Guitar Wireless System")

        skincare = {
            "asin": "B0H4ZHBSSQ",
            "title": "Babaco Fresh Grain Cleanser",
            "brand": "Babaco",
            "link": "https://www.amazon.com/dp/B0H4ZHBSSQ",
        }
        owned = {
            "asin": "B0H4ZHBSSQ",
            "title": "Babaco Fresh Grain Cleanser",
            "brand": "Babaco",
            "link": "https://www.babaco.com/products/truk-lok",
        }
        linked_later = _ByTerm({
            "babaco alarm systems": {
                "request_info": {"success": True},
                "search_results": [skincare],
                "brand_store": {"title": "Babaco", "link": "https://www.amazon.com/stores/Babaco/page/ABC"},
            },
            "babaco": {"request_info": {"success": True}, "search_results": [owned]},
        })
        recovered = lookup_brand_on_amazon(
            "Babaco Alarm Systems",
            domain="https://babaco.com",
            client=linked_later,
            category_terms=["semi trailer door lock"],
            product_terms=["TRUK-LOK semi trailer door lock"],
        )
        self.assertEqual(recovered.status, PRESENT, recovered.detail)
        self.assertEqual(recovered.listings[0]["asin"], "B0H4ZHBSSQ")
        self.assertNotIn("B0H4ZHBSSQ", recovered.rejected_asins)

    def test_short_product_words_count_toward_category_overlap(self) -> None:
        cases = (
            ("Acme", "Acme Tea", ["tea"], "B0ACMETEA01"),
            ("Acme", "Acme Face Oil", ["oil"], "B0ACMEOIL1"),
            ("Acme", "Acme Wax", ["wax"], "B0ACMEWAX1"),
            ("花王", "花王 保湿", ["保湿"], "B0KAO000001"),
        )
        for brand, title, terms, asin in cases:
            found = lookup_brand_on_amazon(
                brand,
                domain="https://acme.example",
                client=_SearchClient({
                    "request_info": {"success": True},
                    "search_results": [{
                        "asin": asin,
                        "title": title,
                        "brand": brand,
                        "link": f"https://www.amazon.com/dp/{asin}",
                    }],
                }),
                category_terms=terms,
                product_terms=[title],
            )
            self.assertEqual(found.status, PRESENT, f"{brand} {title} {found.detail}")
            self.assertEqual(found.listings[0]["asin"], asin)

        brand_only = lookup_brand_on_amazon(
            "Acme",
            domain="https://acme.example",
            client=_SearchClient({
                "request_info": {"success": True},
                "search_results": [{
                    "asin": "B0ACMEONLY",
                    "title": "Acme",
                    "brand": "Acme",
                    "link": "https://www.amazon.com/dp/B0ACMEONLY",
                }],
            }),
            category_terms=["tea"],
            product_terms=["Acme Tea"],
        )
        self.assertEqual(brand_only.status, ABSENT, brand_only.detail)
        self.assertEqual(brand_only.listings, ())
        self.assertIn("B0ACMEONLY", brand_only.rejected_asins)


class ContentGateAmazonTests(unittest.TestCase):
    def test_absence_claim_fails_unless_the_check_was_negative(self) -> None:
        html = "<p>Xvive Audio is not an Amazon seller. This brand does not sell on Amazon yet.</p>"
        self.assertIn("unconfirmed Amazon absence", assess_deck_content(html))
        self.assertIn("unconfirmed Amazon absence", assess_deck_content(html, amazon_presence="unknown"))
        self.assertIn("unconfirmed Amazon absence", assess_deck_content(html, amazon_presence="present"))
        self.assertNotIn("unconfirmed Amazon absence", assess_deck_content(html, amazon_presence="absent"))
        self.assertEqual(assess_deck_content("<p>Xvive Audio already sells on Amazon.</p>", amazon_presence="present"), [])

    def test_present_deck_fails_launch_wording_duplicates_and_assumed_fees(self) -> None:
        launch = "<p>Xvive Audio already sells on Amazon.</p><h2>Where Xvive Audio can enter</h2><p>Amazon launch plan. What to build before launch.</p>"
        self.assertIn("launch wording on an Amazon seller", assess_deck_content(launch, amazon_presence="present"))
        self.assertNotIn(
            "launch wording on an Amazon seller",
            assess_deck_content(launch, amazon_presence="absent"),
        )
        doubled = "<p>Xvive Audio already sells on Amazon. Xvive Audio already sells on Amazon.</p>"
        self.assertIn("duplicated deck copy", assess_deck_content(doubled, amazon_presence="present"))
        repeated = (
            "<p>Xvive U2 Guitar Wireless System, ASIN B07XVIVEU2, 4.4 stars, 2,200 reviews, $149.00, 6 images.</p>"
            "<p>Xvive U2 Guitar Wireless System, ASIN B07XVIVEU2, 4.4 stars, 2,200 reviews, $149.00, 6 images.</p>"
        )
        self.assertIn("duplicated deck copy", assess_deck_content(repeated))
        fee = "<p>Amazon referral fee $30.00, estimated at 15%.</p>"
        self.assertIn("assumed referral fee", assess_deck_content(fee))
        self.assertIn("assumed referral fee", assess_deck_content(
            "<p class='lab'>Amazon referral fee</p><p class='val'>$30.00</p><p class='sub'>estimated at 15%, an assumed rate for category audio</p>"
        ))


def _hero(
    brand: str,
    title: str,
    description: str,
    *,
    source_url: str = "https://xviveaudio.com",
    product_type: str = "Wireless audio",
    asin: str = "",
    price: str = "",
) -> EnrichedHeroProduct:
    return EnrichedHeroProduct(
        asin=asin,
        candidate_asin="",
        brand_name=brand,
        title=title,
        source_url=source_url,
        description=description,
        price=price,
        dimensions="",
        image_url="https://example.com/product.jpg",
        image_supported=True,
        product_type=product_type,
        bsr=None,
        rating=None,
        review_count=None,
        identity_source="website",
        market_metrics_source="",
        tags=(),
        warnings=(),
    )


_LAUNCH_PHRASES = (
    "sells on its own site",
    "amazon launch plan",
    "launch page",
    "before launch",
    "market entry",
    "can enter",
    "would enter",
    "entry point",
    "amazon entry",
    "first launch",
    "listing is live",
    "walk through the launch",
    "what to build before",
)


_SELLER_FIXTURES = (
    {
        "brand": "Xvive Audio",
        "source": "https://xviveaudio.com",
        "title": "Xvive Audio - Home Page",
        "description": "We build wireless guitar systems for working players.",
        "product_type": "Wireless audio",
        "listings": ({
            "asin": "B07XVIVEU2",
            "title": "Xvive U2 Guitar Wireless System",
            "rating": 4.4,
            "review_count": 2200,
            "price": "$149.00",
            "image_count": 6,
            "image_url": "https://m.media-amazon.com/images/I/xvive-u2.jpg",
        },),
    },
    {
        "brand": "elvy.ai",
        "source": "https://elvy.ai",
        "title": "elvy.ai",
        "description": "elvy builds software teams use every day.",
        "product_type": "Software",
        "listings": ({
            "asin": "B0ELVYAI001",
            "title": "elvy team workspace",
            "rating": 4.3,
            "review_count": 86,
            "price": "$49.00",
            "image_count": 3,
            "image_url": "https://m.media-amazon.com/images/I/elvy.jpg",
        },),
    },
    {
        "brand": "Earth Moon Magick",
        "source": "https://earthmoonmagick.com",
        "title": "Earth Moon Magick",
        "description": "Earth Moon Magick makes tarot and ritual goods.",
        "product_type": "Tarot",
        "listings": ({
            "asin": "B0MAGICK01",
            "title": "Earth Moon Magick Tarot Deck",
            "rating": 4.8,
            "review_count": 140,
            "price": "$32.00",
            "image_count": 5,
            "image_url": "https://m.media-amazon.com/images/I/earth.jpg",
        },),
    },
    {
        "brand": "fwee",
        "source": "https://benow.co.kr",
        "title": "fwee",
        "description": "fwee makes color cosmetics.",
        "product_type": "Cosmetics",
        "listings": ({
            "asin": "B0FWEE0001",
            "title": "fwee lip tint",
            "rating": 4.5,
            "review_count": 960,
            "price": "$18.00",
            "image_count": 8,
            "image_url": "https://m.media-amazon.com/images/I/fwee.jpg",
        },),
    },
)


@unittest.skipUnless(SQLALCHEMY_AVAILABLE, "sqlalchemy is required")
class DeckAmazonStatusTests(unittest.TestCase):
    def _generate(
        self,
        presence: AmazonPresence,
        *,
        brand: str = "Xvive Audio",
        title: str | None = None,
        description: str = "We build wireless guitar systems for working players.",
        source_url: str = "https://xviveaudio.com",
        product_type: str = "Wireless audio",
        asin: str = "",
        price: str = "",
    ):
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        hero = _hero(
            brand,
            title or brand,
            description,
            source_url=source_url,
            product_type=product_type,
            asin=asin,
            price=price,
        )
        with session_scope(session_factory) as session:
            service = DeckGenerationService(_build_settings(), session)
            service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
            service.amazon_lookup = lambda brand_name, domain="": presence  # type: ignore[method-assign]
            result = service.generate_deck(
                target_product_input=source_url,
                include_recommended_plan=True,
                growth_plan_inputs={},
            )
        with session_scope(session_factory) as session:
            run = session.execute(select(AutomationRun)).scalar_one()
            html = str((run.summary_json or {}).get("deck_html") or "")
        return result, html

    def test_confirmed_seller_gets_an_existing_seller_plan(self) -> None:
        for fixture in _SELLER_FIXTURES:
            with self.subTest(brand=fixture["brand"]):
                listings = fixture["listings"]
                presence = _presence(PRESENT, listings=listings)
                result, html = self._generate(
                    presence,
                    brand=fixture["brand"],
                    title=fixture["title"],
                    description=fixture["description"],
                    source_url=fixture["source"],
                    product_type=fixture["product_type"],
                )
                visible = html.lower()
                self.assertEqual(result.amazon_presence, PRESENT)
                self.assertTrue(result.content_gate_passed, result.content_gate_findings)
                self.assertEqual(visible.count("already sells on amazon"), 1)
                line = (
                    f"{listings[0]['title']}, ASIN {listings[0]['asin']}, "
                    f"{listings[0]['rating']:.1f} stars, {listings[0]['review_count']:,} reviews, "
                    f"{listings[0]['price']}, {listings[0]['image_count']} images"
                )
                self.assertEqual(html.count(line), 1, line)
                self.assertIn("Which ASINs to focus on", html)
                self.assertNotIn("Ads structure for the live catalog", html)
                self.assertNotIn("Catalog ads", html)
                self.assertIn("tracks conversion", html.lower())
                self.assertIn("images", html.lower())
                for phrase in _LAUNCH_PHRASES:
                    self.assertNotIn(phrase, visible, phrase)
                self.assertNotIn("Amazon referral fee", html)
                self.assertNotIn("assumed rate", html.lower())
        xvive = next(item for item in _SELLER_FIXTURES if item["brand"] == "Xvive Audio")
        result, html = self._generate(
            _presence(PRESENT, listings=xvive["listings"]),
            brand="Xvive Audio Xvive",
            title="Xvive Audio Xvive - Home Page",
            description="Contact Us Shop About FAQ We build wireless guitar systems.",
        )
        self.assertEqual(result.design_title, "Xvive Audio x anata strategy deck")
        self.assertNotIn("Home Page", html)
        self.assertNotIn("Contact Us", html)

    def test_attached_asin_on_a_store_url_uses_the_existing_seller_plan(self) -> None:
        result, html = self._generate(
            _presence(UNKNOWN),
            brand="IChoose Global",
            title="IChoose Global",
            description="IChoose Global sells daily vitamins on its site.",
            source_url="https://ichooseglobal.com",
            product_type="Vitamins",
            asin="B0DY5F6862",
        )
        # The generator replaces the injected lookup when the hero carries an ASIN.
        self.assertEqual(result.amazon_presence, PRESENT)
        self.assertIn("listing findings", result.content_gate_findings)
        self.assertIn("B0DY5F6862", html)
        self.assertNotIn("amazon launch plan", html.lower())
        self.assertNotIn("listing is live", html.lower())
        self.assertNotIn("before launch", html.lower())

    def test_present_seller_with_a_market_export_does_not_deny_the_export(self) -> None:
        from types import SimpleNamespace

        from sales_support_agent.services.deck.dataset import _build_expected_impact_summary

        supplied = _build_expected_impact_summary(
            SimpleNamespace(market_evidence_sufficient=True, under_75_reviews_count=4),
            market_mode="amazon",
            amazon_status="present",
        )
        self.assertNotIn("no market export", supplied.lower())
        self.assertIn("under 75 reviews", supplied)
        self.assertIn("live listings", supplied)
        withheld = _build_expected_impact_summary(
            SimpleNamespace(market_evidence_sufficient=False, under_75_reviews_count=0),
            market_mode="dtc",
            amazon_status="present",
        )
        self.assertNotIn("no market export", withheld.lower())
        self.assertIn("live listings", withheld.lower())

    def test_image_advice_and_cro_lines_are_printed_once(self) -> None:
        html = creative_html((
            {"asin": "B0XVIVE001", "image_count": 3},
            {"asin": "B0XVIVE002", "image_count": 4},
            {"asin": "B0ELVY0001", "image_count": 2},
        ))
        advice = "one use frame, one proof frame, and one comparison frame."
        self.assertEqual(html.count(advice), 1)
        self.assertIn("B0XVIVE001", html)
        self.assertIn("B0XVIVE002", html)
        self.assertIn("B0ELVY0001", html)
        presence = _presence(PRESENT, listings=(
            {
                "asin": "B0XVIVE001",
                "title": "Xvive U2 Guitar Wireless System",
                "rating": 4.4,
                "review_count": 12,
                "price": "$149.00",
                "image_count": 3,
                "image_url": "https://m.media-amazon.com/images/I/xvive-u2.jpg",
            },
            {
                "asin": "B0XVIVE002",
                "title": "Xvive U4 Monitor",
                "rating": 4.6,
                "review_count": 40,
                "price": "$199.00",
                "image_count": 4,
                "image_url": "https://m.media-amazon.com/images/I/xvive-u4.jpg",
            },
        ))
        result, deck = self._generate(
            presence,
            brand="Xvive Audio",
            title="Xvive Audio",
            description="We build wireless guitar systems.",
            source_url="https://xviveaudio.com",
        )
        self.assertTrue(result.content_gate_passed, result.content_gate_findings)
        self.assertEqual(deck.count(advice), 1)
        simplify = "above-the-fold value proposition so the primary outcome is readable in under five seconds"
        self.assertEqual(deck.count(simplify), 1)
        self.assertEqual(deck.lower().count("each tab shows the operating commitments we make per channel."), 1)
        self.assertIn("Focus on B0XVIVE002", deck)
        self.assertIn("Xvive U4 Monitor", deck)
        card = deck.split('class="exec-product"', 1)[1].split('class="exec-grid"', 1)[0]
        self.assertIn("Xvive U4 Monitor", card)
        self.assertIn("B0XVIVE002", card)
        self.assertIn("4.6", card)
        self.assertNotIn("4.4", card)
        self.assertNotIn("149", card)
        self.assertIn("$199.00", deck)

    def test_site_title_and_placeholder_price_are_omitted(self) -> None:
        result, html = self._generate(
            _presence(PRESENT, listings=({
                "asin": "B0FWEE0001",
                "title": "fwee lip tint",
                "rating": 4.5,
                "review_count": 1,
                "price": "$18.00",
                "image_count": 8,
                "image_url": "https://m.media-amazon.com/images/I/fwee.jpg",
            },)),
            brand="fwee",
            title="fwee US | New and Innovative: The Future of Makeup",
            description="fwee makes color cosmetics.",
            source_url="https://benow.co.kr",
            product_type="Cosmetics",
            price="Price",
        )
        self.assertTrue(result.content_gate_passed, result.content_gate_findings)
        self.assertNotIn("The Future of Makeup", html)
        self.assertNotIn("New and Innovative", html)
        self.assertNotIn("Price on the site: Price", html)
        self.assertIn("fwee lip tint", html)
        self.assertIn("1 review", html)
        self.assertNotIn("1 reviews", html)
        earth, earth_html = self._generate(
            _presence(PRESENT, listings=({
                "asin": "B0MAGICK01",
                "title": "Earth Moon Magick Tarot Deck",
                "rating": 4.8,
                "review_count": 140,
                "price": "$32.00",
                "image_count": 5,
                "image_url": "https://m.media-amazon.com/images/I/earth.jpg",
            },)),
            brand="Earth Moon Magick",
            title="Tarot & Oracle decks",
            description="Earth Moon Magick makes tarot and ritual goods.",
            source_url="https://earthmoonmagick.com",
            product_type="Tarot",
        )
        self.assertTrue(earth.content_gate_passed, earth.content_gate_findings)
        self.assertNotIn("Your listing today</span><strong>Tarot", earth_html)
        self.assertIn("Earth Moon Magick Tarot Deck", earth_html)

    def test_confirmed_absence_may_say_so_and_passes_the_gate(self) -> None:
        result, html = self._generate(
            _presence(ABSENT),
            brand="Babaco Alarm Systems",
            title="Home - Babaco Alarm Systems",
        )
        self.assertEqual(result.design_title, "Babaco Alarm Systems x anata strategy deck")
        self.assertIn("not an Amazon seller", html)
        self.assertTrue(result.content_gate_passed, result.content_gate_findings)

    def test_website_deck_passes_category_terms_and_names_rejected_asins(self) -> None:
        captured: dict[str, object] = {}

        def lookup(brand, domain="", category_terms=(), product_terms=()):
            captured["brand"] = brand
            captured["domain"] = domain
            captured["category_terms"] = list(category_terms)
            captured["product_terms"] = list(product_terms)
            return AmazonPresence(
                status=ABSENT,
                source="rejected_name_match",
                detail="name only",
                rejected_asins=("B0H4ZHBSSQ", "B0H5J2ZG8X", "B0H5HNYNQW"),
            )

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        hero = _hero(
            "Babaco Alarm Systems",
            "TRUK-LOK Semi Trailer Door Lock",
            "Babaco Alarm Systems makes TRUK-LOK locks for semi trailer doors.",
            source_url="https://babaco.com",
            product_type="Trailer door lock",
        )
        with session_scope(session_factory) as session:
            service = DeckGenerationService(_build_settings(), session)
            service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
            service.amazon_lookup = lookup  # type: ignore[method-assign]
            result = service.generate_deck(
                target_product_input="https://babaco.com",
                brand_name="Babaco Alarm Systems",
                category_label="semi trailer door lock",
                include_recommended_plan=True,
                growth_plan_inputs={},
            )
        self.assertEqual(captured["brand"], "Babaco Alarm Systems")
        self.assertIn("babaco.com", str(captured["domain"]))
        self.assertIn("semi trailer door lock", " ".join(captured["category_terms"]).lower())
        self.assertIn("truk-lok", " ".join(captured["product_terms"]).lower())
        self.assertEqual(result.amazon_presence, ABSENT)
        self.assertEqual(result.amazon_listings, ())
        warning = " ".join(result.warnings)
        self.assertIn("B0H4ZHBSSQ", warning)
        self.assertIn("B0H5J2ZG8X", warning)
        self.assertIn("B0H5HNYNQW", warning)
        self.assertNotIn("Fresh Grain", warning)

    def test_babaco_launch_deck_passes_the_gate_without_prospect_metrics(self) -> None:
        """Run 3893: website target, unknown presence, competitor Xray, no target Xray."""

        from sales_support_agent.services.deck import dataset as deck_dataset

        xray = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count,Category\n"
            "RVLock V4 Keyless RV Door Lock,B0RVLOCK001,https://www.amazon.com/dp/B0RVLOCK001,"
            "https://m.media-amazon.com/images/I/41J1jg3rNGL.jpg,RVLock,149.99,180000,900,1200,4.4,640,Door Locks\n"
            "Kohree Semi Trailer Door Lock,B0KOHREE01,https://www.amazon.com/dp/B0KOHREE01,"
            "https://m.media-amazon.com/images/I/kohree.jpg,Kohree,89.99,95000,700,2400,4.2,210,Door Locks\n"
        ).encode()
        keywords = (
            "Keyword Phrase,Search Volume,Keyword Sales\n"
            "semi trailer door lock,4200,300\n"
            "truck door lock,1800,120\n"
        ).encode()

        def reasoned(**_kwargs: object) -> dict[str, list[str]]:
            return {
                "seo": ["Use semi trailer door lock in the title."],
                "cro": ["Abstract product shots underperform in this category."],
                "creative": ["Show the lock on a trailer door."],
            }

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        hero = EnrichedHeroProduct(
            asin="",
            candidate_asin="",
            brand_name="Babaco Alarm Systems",
            title="Home - Babaco Alarm Systems",
            source_url="https://babaco.com",
            description="Welcome to Babaco Alarm Systems.",
            price="",
            dimensions="",
            image_url="",
            image_supported=False,
            product_type="",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )
        presence = AmazonPresence(status="unknown", source="unattributed", rejected_asins=("B0H4ZHBSSQ",))
        original = deck_dataset.reason_listing_recommendations
        deck_dataset.reason_listing_recommendations = reasoned
        try:
            with session_scope(session_factory) as session:
                service = DeckGenerationService(_build_settings(), session)
                service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
                service.amazon_lookup = lambda *_args, **_kwargs: presence  # type: ignore[method-assign]
                result = service.generate_deck(
                    target_product_input="https://babaco.com",
                    brand_name="Babaco Alarm Systems",
                    brand_website="https://babaco.com",
                    category_label="Semi trailer and truck door locks (Amazon US search: semi trailer door lock)",
                    competitor_xray_csv_bytes=xray,
                    keyword_xray_csv_bytes=keywords,
                    include_recommended_plan=True,
                    growth_plan_inputs={},
                )
        finally:
            deck_dataset.reason_listing_recommendations = original
        with session_scope(session_factory) as session:
            run = session.execute(select(AutomationRun)).scalar_one()
            html = str((run.summary_json or {}).get("deck_html") or "")
        self.assertEqual(result.market_mode, "dtc")
        self.assertEqual(result.amazon_presence, "unknown")
        self.assertTrue(result.content_gate_passed, result.content_gate_findings)
        self.assertNotIn("$0.00", html)
        self.assertNotIn(">$0<", html)
        self.assertNotIn("this category", html.lower())
        self.assertNotIn("niche export", html.lower())
        self.assertNotIn('data-listing-image="missing"', html)
        self.assertIn("https://m.media-amazon.com/images/I/kohree.jpg", html)
        self.assertNotIn("different niches", " ".join(result.warnings).lower())
        self.assertIn("underperform in Semi trailer", html)

    def test_keyword_ranks_follow_the_asin_found_after_presence_lookup(self) -> None:
        from sales_support_agent.services.deck import dataset as deck_dataset

        xray = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count,Category\n"
            "Kohree Semi Trailer Door Lock,B0KOHREE01,https://www.amazon.com/dp/B0KOHREE01,"
            "https://m.media-amazon.com/images/I/kohree.jpg,Kohree,89.99,95000,700,2400,4.2,210,Door Locks\n"
        ).encode()
        cerebro = (
            "Keyword Phrase,Search Volume,Position (Rank),Keyword Sales,B0FOUND001\n"
            "semi trailer door lock,4200,22,100,4\n"
        ).encode()
        hero = EnrichedHeroProduct(
            asin="",
            candidate_asin="",
            brand_name="Babaco Alarm Systems",
            title="High Security Locks",
            source_url="https://babaco.com",
            description="Automatic high security locks for commercial vehicle doors.",
            price="",
            dimensions="",
            image_url="https://babaco.com/wp-content/uploads/locks.png",
            image_supported=True,
            product_type="High Security Locks",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )

        def _deck(presence: AmazonPresence) -> str:
            session_factory = create_session_factory("sqlite:///:memory:")
            init_database(session_factory)
            original = deck_dataset.reason_listing_recommendations
            deck_dataset.reason_listing_recommendations = lambda **_kwargs: {"seo": [], "cro": [], "creative": []}
            try:
                with session_scope(session_factory) as session:
                    service = DeckGenerationService(_build_settings(), session)
                    service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
                    service.amazon_lookup = lambda *_args, **_kwargs: presence  # type: ignore[method-assign]
                    service.generate_deck(
                        target_product_input="https://babaco.com",
                        brand_name="Babaco Alarm Systems",
                        brand_website="https://babaco.com",
                        category_label="Semi trailer and truck door locks",
                        competitor_xray_csv_bytes=xray,
                        cerebro_csv_bytes=cerebro,
                        include_recommended_plan=False,
                        growth_plan_inputs={},
                    )
            finally:
                deck_dataset.reason_listing_recommendations = original
            with session_scope(session_factory) as session:
                run = session.execute(select(AutomationRun)).scalar_one()
                return str((run.summary_json or {}).get("deck_html") or "")

        found = _deck(
            AmazonPresence(
                status="present",
                source="test",
                listings=({"asin": "B0FOUND001", "title": "Babaco Trailer Door Lock", "brand": "Babaco"},),
            )
        )
        self.assertIn("Target rank", found)
        self.assertIn(">4<", found)
        self.assertNotIn(">22<", found)
        self.assertIn("Tracked ranking keywords", found)

        missing = _deck(AmazonPresence(status="unknown", source="test", listings=()))
        self.assertNotIn("Target rank", missing)
        self.assertNotIn("Tracked ranking keywords", missing)
        self.assertNotIn("Top-20 impression proxy", missing)

    def test_babaco_rerun_uses_asin_revenue_store_products_and_launch_keywords(self) -> None:
        """Run 3894: ASIN totals, variant merge, store catalog, launch keywords."""

        from sales_support_agent.services.deck import dataset as deck_dataset
        from sales_support_agent.services.helium10 import parse_xray_csv
        from sales_support_agent.services.product_research import extract_storefront_products

        header = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,"
            "Parent Level Sales,ASIN Sales,Parent Level Revenue,ASIN Revenue,"
            "BSR,Ratings,Review Count,Category\n"
        )
        rows = [
            "Kohree RV Trailer Door Lock,B0KOHREE01,https://www.amazon.com/dp/B0KOHREE01,https://m.media-amazon.com/images/I/kohree.jpg,Kohree,24.99,1830,160,45753.31,4002.64,2400,4.2,210,Door Locks",
            "Pomunty Puck Lock,B0POMUNTY1,https://www.amazon.com/dp/B0POMUNTY1,https://m.media-amazon.com/images/I/pomunty.jpg,Pomunty,29.14,338,54,9837.12,1564.82,3100,4.1,80,Door Locks",
            "RVLock Compact Door Lock,B07HPF1M83,https://www.amazon.com/dp/B07HPF1M83,https://m.media-amazon.com/images/I/rvlock.jpg,RVLock,129.00,2600,2600,339000,339000,1200,4.4,640,Door Locks",
            "($) RVLock Compact Door Lock,B07HPF1M83,https://www.amazon.com/dp/B07HPF1M83,https://m.media-amazon.com/images/I/rvlock.jpg,RVLock,129.00,2600,10,339000,1000,1200,4.4,640,Door Locks",
            "($) ONNAIS Door Lock,B0ONNAIS01,https://www.amazon.com/dp/B0ONNAIS01,https://m.media-amazon.com/images/I/onnais.jpg,ONNAIS,119.00,1500,1500,186000,186000,1800,4.3,200,Door Locks",
            "Equipment Lock Cargo Door,B005CIGVWQ,https://www.amazon.com/dp/B005CIGVWQ,https://m.media-amazon.com/images/I/equip1.jpg,EquipLock,129.00,171,90,90000,18000,800,4.6,90,Door Locks",
            "Equipment Lock Cargo Door,B005CIGWD4,https://www.amazon.com/dp/B005CIGWD4,https://m.media-amazon.com/images/I/equip2.jpg,EquipLock,129.00,171,81,90000,16225.80,900,4.6,70,Door Locks",
        ]
        # 22 mid-price rows and 20 budget rows bring the organic set to 48.
        # One mid-price row carries the remainder so ASIN revenue sums to $957,884
        # and ASIN units sum to 7,949, including both Equipment Lock children.
        for index in range(1, 22):
            rows.append(
                f"Semi trailer door lock filler {index},B0F{index:07d},https://www.amazon.com/dp/B0F{index:07d},"
                f"https://m.media-amazon.com/images/I/fill{index}.jpg,Filler,129.00,112,112,10000,10000,5000,4.0,20,Door Locks"
            )
        rows.append(
            "Semi trailer door lock filler 22,B0F0000022,https://www.amazon.com/dp/B0F0000022,"
            "https://m.media-amazon.com/images/I/fill22.jpg,Filler,129.00,112,112,83090.74,83090.74,5000,4.0,20,Door Locks"
        )
        for index in range(23, 43):
            rows.append(
                f"Budget trailer lock {index},B0F{index:07d},https://www.amazon.com/dp/B0F{index:07d},"
                f"https://m.media-amazon.com/images/I/budget{index}.jpg,Budget,40.00,50,50,5000,5000,9000,3.9,10,Door Locks"
            )
        xray = (header + "\n".join(rows) + "\n").encode()
        report = parse_xray_csv(xray)
        self.assertEqual(report.search_results_count, 48)
        self.assertEqual(report.total_revenue, 957884)
        self.assertEqual(report.total_units_sold, 7949)
        self.assertIn("B07HPF1M83", {product.asin for product in report.products})
        self.assertIn("B0ONNAIS01", {product.asin for product in report.products})
        kohree = report.find_by_asin("B0KOHREE01")
        pomunty = report.find_by_asin("B0POMUNTY1")
        assert kohree is not None and pomunty is not None
        self.assertEqual(kohree.revenue, 4002.64)
        self.assertEqual(pomunty.revenue, 1564.82)
        self.assertNotEqual(kohree.revenue, 45753.31)
        from sales_support_agent.services.deck.intelligence_v2 import brand_shares, unique_listings

        shown = unique_listings(report.products)
        equipment = next(product for product in shown if product.asin == "B005CIGVWQ")
        self.assertAlmostEqual(equipment.revenue or 0, 34225.80)
        self.assertAlmostEqual(equipment.units_sold or 0, 171)
        self.assertFalse(any(product.asin == "B005CIGWD4" for product in shown))
        shares = brand_shares(report.products)
        self.assertAlmostEqual(sum(row.revenue for row in shares), 957884)
        equip_share = next(row for row in shares if row.brand == "EquipLock")
        self.assertEqual(equip_share.listings, 2)
        self.assertAlmostEqual(equip_share.revenue, 34225.80)
        band = next(item for item in report.price_band_distribution or [] if item.label == "$100-149")
        self.assertEqual(band.count, 26)
        cerebro = (
            "Keyword Phrase,Search Volume,Position (Rank),Keyword Sales,B0KOHREE01\n"
            "door locks for front door,8000,3,100,5\n"
            "door safety locks from inside,6000,4,80,8\n"
            "semi trailer door lock,4200,12,300,2\n"
            "truck door lock,1800,15,120,6\n"
        ).encode()
        store_html = """
        <div class="bab_wp_cat">
          <img src="">
          <h2>No Photo</h2>
          <p>Missing.</p>
          <a href="https://babaco.com/product-category/none/">Explore</a>
        </div>
        <div class="bab_wp_cat">
          <img src="https://babaco.com/product-category/locks/">
          <h2>Category Page</h2>
          <p>Not a file.</p>
          <a href="https://babaco.com/product-category/locks/">Explore</a>
        </div>
        <div class="bab_wp_cat">
          <img src="https://babaco.com/wp-content/uploads/2022/02/babaco-prodcat-locks.png">
          <h2>High Security Locks</h2>
          <p>Automatic high security locks for commercial vehicle doors.</p>
          <a href="https://babaco.com/product-category/locks/">Explore</a>
        </div>
        <div class="bab_wp_cat">
          <img src="https://babaco.com/wp-content/uploads/2022/02/babaco-prodcat-seals.png">
          <h2>Seals</h2>
          <p>Trailer door seals.</p>
          <a href="https://babaco.com/product-category/seals/">Explore</a>
        </div>
        """
        catalog = extract_storefront_products(store_html, "https://babaco.com")
        self.assertEqual([item["name"] for item in catalog], ["High Security Locks", "Seals"])
        self.assertTrue(catalog[0]["image_url"].endswith("babaco-prodcat-locks.png"))
        self.assertTrue(all(item["image_url"].endswith(".png") for item in catalog))
        self.assertNotIn("https://babaco.com/product-category/locks/", [item["image_url"] for item in catalog])
        from sales_support_agent.services import product_research as product_research_module

        class _Page:
            text = store_html

            def raise_for_status(self) -> None:
                return None

        original_get = product_research_module.requests.get
        product_research_module.requests.get = lambda *_args, **_kwargs: _Page()  # type: ignore[method-assign]
        try:
            page = product_research_module._fetch_generic_page_data("https://babaco.com")
        finally:
            product_research_module.requests.get = original_get  # type: ignore[method-assign]
        self.assertEqual(page["title"], "High Security Locks")
        self.assertTrue(page["image_supported"])
        self.assertTrue(page["image_url"].endswith("babaco-prodcat-locks.png"))
        self.assertNotEqual(page["image_url"].rstrip("/"), "https://babaco.com")

        def reasoned(**_kwargs: object) -> dict[str, list[str]]:
            return {"seo": [], "cro": [], "creative": []}

        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        hero = EnrichedHeroProduct(
            asin="",
            candidate_asin="",
            brand_name="Babaco Alarm Systems",
            title=catalog[0]["name"],
            source_url="https://babaco.com",
            description=catalog[0]["description"],
            price="",
            dimensions="",
            image_url=catalog[0]["image_url"],
            image_supported=True,
            product_type="High Security Locks",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )
        presence = AmazonPresence(status="unknown", source="unattributed")
        original = deck_dataset.reason_listing_recommendations
        deck_dataset.reason_listing_recommendations = reasoned
        try:
            with session_scope(session_factory) as session:
                service = DeckGenerationService(_build_settings(), session)
                service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
                service.amazon_lookup = lambda *_args, **_kwargs: presence  # type: ignore[method-assign]
                result = service.generate_deck(
                    target_product_input="https://babaco.com",
                    brand_name="Babaco Alarm Systems",
                    brand_website="https://babaco.com",
                    category_label="Semi trailer and truck door locks (Amazon US search: semi trailer door lock)",
                    competitor_xray_csv_bytes=xray,
                    cerebro_csv_bytes=cerebro,
                    include_recommended_plan=True,
                    growth_plan_inputs={},
                )
        finally:
            deck_dataset.reason_listing_recommendations = original
        with session_scope(session_factory) as session:
            run = session.execute(select(AutomationRun)).scalar_one()
            html = str((run.summary_json or {}).get("deck_html") or "")
        self.assertTrue(result.content_gate_passed, result.content_gate_findings)
        self.assertEqual(html.count("Built from the brand store."), 1)
        self.assertIn("$4,002.64", html)
        self.assertIn("$1,564.82", html)
        self.assertNotIn("$45,753.31", html)
        self.assertNotIn("$9,837.12", html)
        self.assertIn("$339,000.00", html)
        self.assertIn("$186,000.00", html)
        self.assertIn("B005CIGVWQ", html)
        self.assertNotIn("B005CIGWD4", html)
        self.assertIn("$34,225.80", html)
        self.assertNotIn("$90,000.00", html)
        self.assertNotIn("$18,000.00", html)
        self.assertIn("$100-149", html)
        self.assertIn("48 comparable listings", html)
        self.assertIn("$957,884.00", html)
        self.assertIn("7,949", html)
        self.assertIn("High Security Locks", html)
        self.assertIn("babaco-prodcat-locks.png", html)
        self.assertNotIn("No image", html)
        self.assertNotIn("Unavailable", html)
        self.assertNotIn("Babaco Alarm Systems' product", html)
        self.assertNotIn("the launch product", html)
        self.assertNotIn("The current the niche", html)
        self.assertIn("The current niche market", html)
        self.assertNotIn("Tracked ranking keywords", html)
        self.assertNotIn("Top-20 impression proxy", html)
        self.assertNotIn("the target currently ranks", html)
        self.assertNotIn("door locks for front door", html)
        self.assertNotIn("door safety locks from inside", html)
        self.assertIn("semi trailer door lock", html.lower())

    def test_inferred_category_does_not_hide_a_keyword_mismatch(self) -> None:
        """A breast-milk cooler site with hair-growth keywords must still warn.

        The category label is inferred from the keyword file when the operator
        leaves it blank. That label must not become the product reference.
        """

        xray = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count,Category\n"
            "Biotin Hair Growth Shampoo,B0HAIR0001,https://www.amazon.com/dp/B0HAIR0001,"
            "https://m.media-amazon.com/images/I/hair.jpg,Glow,24.00,80000,2000,400,4.5,900,Shampoo\n"
        ).encode()
        keywords = (
            "Keyword Phrase,Search Volume,Keyword Sales\n"
            "hair growth shampoo,9000,400\n"
            "biotin shampoo for women,4200,180\n"
        ).encode()
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        hero = EnrichedHeroProduct(
            asin="",
            candidate_asin="",
            brand_name="Waiu",
            title="Waiu Portable Breast Milk Cooler",
            source_url="https://waiu.example",
            description="Insulated cooler for expressed breast milk.",
            price="",
            dimensions="",
            image_url="",
            image_supported=False,
            product_type="",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )
        with session_scope(session_factory) as session:
            service = DeckGenerationService(_build_settings(), session)
            service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
            service.amazon_lookup = lambda *_args, **_kwargs: AmazonPresence(status="unknown", source="unattributed")  # type: ignore[method-assign]
            result = service.generate_deck(
                target_product_input="https://waiu.example",
                brand_name="Waiu",
                competitor_xray_csv_bytes=xray,
                keyword_xray_csv_bytes=keywords,
                include_recommended_plan=False,
                growth_plan_inputs={},
            )
        self.assertIn("different niches", " ".join(result.warnings).lower())

    def test_a_long_product_description_does_not_dilute_a_real_niche_match(self) -> None:
        """Thirty words of cooler marketing must not warn against cooler keywords."""

        description = (
            "This insulated travel cooler keeps expressed breast milk cold during storage "
            "and commuting, with a compact bottle chamber, a secure lid, and space for "
            "ice packs on overnight day trips."
        )
        self.assertGreaterEqual(len(description.split()), 30)
        xray = (
            "Product Details,ASIN,URL,Image URL,Brand,Price  $,ASIN Revenue,ASIN Sales,BSR,Ratings,Review Count,Category\n"
            "Portable Breast Milk Cooler,B0MILK0001,https://www.amazon.com/dp/B0MILK0001,"
            "https://m.media-amazon.com/images/I/milk.jpg,Waiu,39.00,50000,800,900,4.6,220,Coolers\n"
        ).encode()
        keywords = (
            "Keyword Phrase,Search Volume,Keyword Sales\n"
            "breast milk cooler,5000,200\n"
            "portable milk cooler,1800,80\n"
        ).encode()
        session_factory = create_session_factory("sqlite:///:memory:")
        init_database(session_factory)
        hero = EnrichedHeroProduct(
            asin="",
            candidate_asin="",
            brand_name="Waiu",
            title="Waiu Portable Breast Milk Cooler",
            source_url="https://waiu.example",
            description=description,
            price="",
            dimensions="",
            image_url="",
            image_supported=False,
            product_type="Breast milk cooler",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )
        with session_scope(session_factory) as session:
            service = DeckGenerationService(_build_settings(), session)
            service.product_research.enrich_target_product = lambda _target: hero  # type: ignore[method-assign]
            service.amazon_lookup = lambda *_args, **_kwargs: AmazonPresence(status="unknown", source="unattributed")  # type: ignore[method-assign]
            titled = service.generate_deck(
                target_product_input="https://waiu.example",
                brand_name="Waiu",
                competitor_xray_csv_bytes=xray,
                keyword_xray_csv_bytes=keywords,
                include_recommended_plan=False,
                growth_plan_inputs={},
            )
        self.assertNotIn("different niches", " ".join(titled.warnings).lower())

        untitled = EnrichedHeroProduct(
            asin="",
            candidate_asin="",
            brand_name="Waiu",
            title="",
            source_url="https://waiu.example",
            description=description,
            price="",
            dimensions="",
            image_url="",
            image_supported=False,
            product_type="",
            bsr=None,
            rating=None,
            review_count=None,
            identity_source="website",
            market_metrics_source="",
            tags=(),
            warnings=(),
        )
        with session_scope(session_factory) as session:
            service = DeckGenerationService(_build_settings(), session)
            service.product_research.enrich_target_product = lambda _target: untitled  # type: ignore[method-assign]
            service.amazon_lookup = lambda *_args, **_kwargs: AmazonPresence(status="unknown", source="unattributed")  # type: ignore[method-assign]
            described = service.generate_deck(
                target_product_input="https://waiu.example",
                brand_name="Waiu",
                competitor_xray_csv_bytes=xray,
                keyword_xray_csv_bytes=keywords,
                include_recommended_plan=False,
                growth_plan_inputs={},
            )
        self.assertNotIn("different niches", " ".join(described.warnings).lower())

    def test_unknown_presence_makes_no_amazon_claim(self) -> None:
        result, html = self._generate(_presence(UNKNOWN))
        self.assertNotIn("not an Amazon seller", html)
        self.assertNotIn("does not sell on Amazon", html)
        self.assertNotIn("no Amazon listing", html.lower())
        self.assertNotIn("already sells on Amazon", html)
        self.assertTrue(result.content_gate_passed, result.content_gate_findings)
        self.assertEqual(result.amazon_presence, UNKNOWN)


if __name__ == "__main__":
    unittest.main()
