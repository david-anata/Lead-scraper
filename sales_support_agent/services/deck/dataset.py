"""Deck dataset assembly — _build_amazon_first_dataset and helpers that compose the payload the renderer consumes."""

from __future__ import annotations

import base64
import csv
import html
import io
import json
import logging
import mimetypes
import os
import re
import secrets
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse
from typing import Any

import requests
from sqlalchemy import select
from sqlalchemy.orm import Session

from sales_support_agent.config import Settings
from sales_support_agent.integrations.amazon_sp_api import AmazonSpApiClient
from sales_support_agent.models.entities import AutomationRun
from sales_support_agent.services.audit import AuditService
from sales_support_agent.services.helium10 import (
    CerebroKeywordInsight,
    DistributionSlice,
    Helium10CerebroReport,
    Helium10KeywordReport,
    Helium10XrayReport,
    KeywordInsight,
    WordFrequencyReport,
    XrayProduct,
    parse_cerebro_csv,
    parse_keyword_csv,
    parse_keyword_csvs,
    parse_word_frequency_csv,
    parse_xray_csv,
    parse_xray_csvs,
)
from sales_support_agent.services.product_research import EnrichedHeroProduct, ProductResearchService

from sales_support_agent.services.deck.formatting import (  # noqa: F401
    COPY_TERM_STOP_WORDS,
    _brand_product_reference,
    _build_price_comparison_summary,
    _clean_listing_title,
    _coverage_terms,
    _label_float,
    _label_integer,
    _label_money_value,
    _normalize_key,
    _normalize_product_url,
    _rank_keyword_terms,
    _title_token_set,
    _trim_text,
    _variant_tokens,
    usable_product_title,
)


@dataclass(frozen=True)
class DeckDataset:
    text_fields: dict[str, str]
    chart_fields: dict[str, dict[str, Any]]
    warnings: list[str]
    sales_row_count: int
    competitor_row_count: int
    deck_payload: dict[str, Any]
@dataclass(frozen=True)
class DeckGenerationResult:
    run_id: int
    status: str
    message: str
    output_type: str
    design_id: str
    design_title: str
    edit_url: str
    view_url: str
    warnings: list[str]
    sales_row_count: int
    competitor_row_count: int
    template_fields: int
    evidence_status: str = "ready"
    market_evidence_sufficient: bool = True
    market_evidence_reason: str = ""
    content_gate_passed: bool = True
    content_gate_findings: tuple[str, ...] = ()
    market_mode: str = "amazon"
    amazon_presence: str = ""
    amazon_listings: tuple[dict[str, Any], ...] = ()
@dataclass(frozen=True)
class TargetRowMatch:
    product: XrayProduct | None
    provenance: str
    confidence: int
def _find_target_row(
    xray_report: Helium10XrayReport,
    *,
    asin: str,
    candidate_asin: str,
    source_url: str,
    title: str,
    brand_name: str,
    allow_fuzzy: bool = True,
) -> TargetRowMatch:
    """Match the prospect inside a competitor Xray.

    Exact ASIN match always wins. Candidate-ASIN and title/brand scoring are
    skipped when ``allow_fuzzy`` is false. Launch brands (a website URL, no
    Amazon listing) must not be paired with a competitor row: a homepage
    title can score above the match threshold against a page-one product and
    the deck then narrates that competitor as the prospect.
    """
    if asin:
        exact = xray_report.find_by_asin(asin)
        if exact:
            return TargetRowMatch(product=exact, provenance="verified_asin", confidence=100)

    if not allow_fuzzy:
        return TargetRowMatch(product=None, provenance="", confidence=0)

    normalized_url = _normalize_product_url(source_url)
    normalized_title = _normalize_key(_clean_listing_title(title))
    normalized_brand = _normalize_key(brand_name)
    title_tokens = _title_token_set(title)
    best_match: TargetRowMatch | None = None
    best_score = 0

    if candidate_asin:
        candidate = xray_report.find_by_asin(candidate_asin)
        if candidate:
            candidate_score = _score_target_match(
                candidate,
                normalized_url=normalized_url,
                normalized_title=normalized_title,
                normalized_brand=normalized_brand,
                title_tokens=title_tokens,
            )
            if candidate_score >= 75:
                return TargetRowMatch(product=candidate, provenance="candidate_asin_verified", confidence=candidate_score)

    for product in xray_report.products:
        score = _score_target_match(
            product,
            normalized_url=normalized_url,
            normalized_title=normalized_title,
            normalized_brand=normalized_brand,
            title_tokens=title_tokens,
        )
        if score > best_score:
            best_score = score
            best_match = TargetRowMatch(product=product, provenance="identity_match", confidence=score)

    return best_match if best_match and best_score >= 75 else TargetRowMatch(product=None, provenance="", confidence=0)
def _score_target_match(
    product: XrayProduct,
    *,
    normalized_url: str,
    normalized_title: str,
    normalized_brand: str,
    title_tokens: set[str],
) -> int:
    score = 0
    product_title = _normalize_key(_clean_listing_title(product.title))
    product_brand = _normalize_key(product.brand)
    product_tokens = _title_token_set(product.title)
    input_variants = _variant_tokens(normalized_title)
    product_variants = _variant_tokens(product.title)
    if normalized_url and normalized_url == _normalize_product_url(product.url):
        score += 120
    if normalized_title and normalized_title == product_title:
        score += 100
    elif normalized_title and product_title and (normalized_title in product_title or product_title in normalized_title):
        score += 55
    if normalized_brand and normalized_brand == product_brand:
        score += 30
    if title_tokens and product_tokens:
        overlap = len(title_tokens & product_tokens)
        if overlap:
            score += overlap * 6
        overlap_ratio = overlap / max(1, min(len(title_tokens), len(product_tokens)))
        if overlap_ratio >= 0.8:
            score += 30
        elif overlap_ratio >= 0.6:
            score += 18
    if input_variants != product_variants and (input_variants or product_variants):
        score -= 35
    return score
def _resolve_target_state(source_type: str, *, target_row: XrayProduct | None, hero_product: EnrichedHeroProduct) -> str:
    if target_row:
        return "matched_market"
    if source_type == "amazon" or hero_product.asin:
        return "live_unmatched"
    if hero_product.source_url:
        return "concept_only"
    return "concept_only"
def _build_target_snapshot_text(
    target_title: str,
    brand_name: str,
    target_row: XrayProduct | None,
    *,
    comparison_mode: str,
    hero_product: EnrichedHeroProduct,
    amazon_status: str = "",
    amazon_listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None = None,
) -> str:
    if comparison_mode == "matched_market" and target_row:
        revenue_text = target_row.revenue_label if target_row.revenue_label and target_row.revenue_label != "n/a" else ""
        bsr_text = target_row.bsr_label if target_row.bsr_label and target_row.bsr_label != "n/a" else ""
        metrics_clause = ""
        if revenue_text or bsr_text:
            metrics_parts = [part for part in (f"{revenue_text} in revenue" if revenue_text else "", f"{bsr_text} BSR" if bsr_text else "") if part]
            metrics_clause = f" In the current niche export it shows {' and '.join(metrics_parts)}."
        return f"{_brand_product_reference(brand_name)} is the benchmark listing for this prospect.{metrics_clause}"
    if comparison_mode == "live_unmatched":
        bsr_text = _label_float(hero_product.bsr, 0) if hero_product.bsr is not None else ""
        rating_text = _label_float(hero_product.rating, 1) if hero_product.rating is not None else ""
        review_text = _label_integer(hero_product.review_count) if hero_product.review_count is not None else ""
        details = []
        if bsr_text and bsr_text != "n/a":
            details.append(f"{bsr_text} BSR")
        if rating_text and rating_text != "n/a":
            details.append(f"{rating_text} rating")
        if review_text and review_text != "n/a":
            details.append(f"{review_text} reviews")
        metrics_clause = f" Current direct target data shows {' / '.join(details)}." if details else ""
        return (
            f"{_brand_product_reference(brand_name)} is live, but it was not matched to the current niche export.{metrics_clause} "
            "Use this deck to compare the PDP and offer against page-one leaders while the market benchmark is refined."
        )
    if amazon_status == "present" or comparison_mode == "existing_seller":
        return "Rating, reviews, and image counts are taken from the live Amazon listings."
    named = usable_product_title(hero_product.title or target_title, brand=brand_name)
    if named:
        return f"{named} is on the brand store."
    return f"{brand_name} sells on its own site."
def _build_market_summary(
    brand_name: str,
    xray_report: Helium10XrayReport,
    keyword_report: Helium10KeywordReport | None,
) -> str:
    if not xray_report.market_evidence_sufficient:
        return (
            xray_report.market_evidence_reason
            or "The comparison set needs review before market claims can be shown."
        )
    lead_keyword = keyword_report.keywords[0].phrase if keyword_report and keyword_report.keywords else ""
    search_volume = keyword_report.top_search_volume if keyword_report and keyword_report.top_search_volume else None
    search_text = f" The leading search term in the current dataset is {lead_keyword} with {search_volume:,} monthly searches." if search_volume and lead_keyword else ""
    return (
        f"{_market_subject(lead_keyword)} shows {xray_report.search_results_count} comparable listings and "
        f"{_label_money_value(xray_report.total_revenue)} in 30-day competitor revenue across the visible market set."
        f"{search_text}"
    )


def _market_subject(lead_keyword: str) -> str:
    """'The current niche market', never 'The current the niche market'."""

    lead = re.sub(r"\s+", " ", str(lead_keyword or "")).strip()
    if not lead or lead.lower() in {"the niche", "niche", "this category", "the category"}:
        return "The current niche market"
    if lead.lower().startswith("the "):
        lead = lead[4:].strip()
    return f"The current {lead} market"
def _build_executive_summary(
    target_title: str,
    brand_name: str,
    xray_report: Helium10XrayReport,
    keyword_report: Helium10KeywordReport | None,
    *,
    launch_mode: bool = False,
    market_mode: str = "amazon",
    amazon_status: str = "",
    amazon_listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None = None,
) -> str:
    keyword_text = ""
    if keyword_report and keyword_report.keywords:
        keyword_text = f" The leading search objective in the dataset is {keyword_report.keywords[0].phrase}."
    if amazon_status == "present":
        from sales_support_agent.services.deck.existing_seller import needs_review_growth, summary_text

        return summary_text(brand_name, review_growth=needs_review_growth(amazon_listings)) + keyword_text
    if market_mode == "dtc":
        absence = f" {brand_name} is not an Amazon seller." if amazon_status == "absent" else ""
        return (
            f"This is an Amazon launch plan for {brand_name}, built from the brand's own store. "
            "It uses the products and positioning on the site, a channel plan, and how Anata's software "
            "and Agency team would launch the brand and run ads. Case studies later in the deck use "
            "published results only."
            f"{absence}"
        )
    if launch_mode and not xray_report.market_evidence_sufficient:
        absence = f" {brand_name} is not an Amazon seller." if amazon_status == "absent" else ""
        return (
            f"This analysis treats {brand_name} as a market-entry brand and outlines the "
            "first launch-page and measurement actions. Market-size and competitor-benchmark "
            "claims are withheld until enough relevant products are verified."
            f"{absence}"
        )
    if not xray_report.market_evidence_sufficient:
        return (
            f"This analysis confirms {_brand_product_reference(brand_name)} and outlines the "
            "first listing and measurement actions. Market-size and competitor-benchmark "
            "claims are withheld until enough relevant products are verified."
        )
    if launch_mode:
        absence = f" {brand_name} is not an Amazon seller." if amazon_status == "absent" else ""
        return (
            f"This deck treats {brand_name} as a market-entry brand. It benchmarks the product concept "
            f"against the live Amazon category and outlines the launch offer, page, and positioning."
            f"{absence}"
            f"{keyword_text}"
        )
    return (
        f"This deck benchmarks {_brand_product_reference(brand_name)} against the live market set and translates the data into an offer, PDP, SEO, and service plan for {brand_name}."
        f"{keyword_text}"
    )
def _build_advertising_summary(
    xray_report: Helium10XrayReport,
    keyword_report: Helium10KeywordReport | None,
    *,
    launch_mode: bool = False,
    market_mode: str = "amazon",
    amazon_status: str = "",
) -> str:
    top_keyword = keyword_report.keywords[0].phrase if keyword_report and keyword_report.keywords else "the primary search terms"
    if amazon_status == "present":
        return (
            "Sponsored ads stay on the ASINs that are already selling. "
            "Anata's software tracks conversion for that catalog once Seller Central is connected."
        )
    if market_mode == "dtc":
        return (
            "The Agency team would launch and run sponsored ads after the Amazon listing is live. "
            "Anata's software would watch search terms, spend, and conversion once the account is connected. "
            "This plan does not name a budget or a competitor."
        )
    if launch_mode:
        if not xray_report.market_evidence_sufficient:
            absence = " There is no Amazon listing to clean up yet." if amazon_status == "absent" else ""
            return (
                "Advertising should follow the launch page and measurement setup. "
                "Validate category terms against qualified competitors or Helium 10 data before scaling spend."
                f"{absence}"
            )
        return (
            f"Advertising should follow the launch page. Once the product is in market, lean into {top_keyword} "
            "and the adjacent high-volume terms while the category still has low-review competitors."
        )
    if not xray_report.market_evidence_sufficient:
        return (
            "Advertising should follow listing cleanup and measurement setup. "
            "Validate category terms against qualified competitors or Helium 10 data before scaling spend."
        )
    return (
        f"Advertising should follow listing cleanup. Once the PDP is aligned, lean into {top_keyword} and the adjacent high-volume terms while exploiting low-review competitors in the category."
    )
def _build_plan_summary(
    offer_cards: list[dict[str, str]],
    channels: list[str],
    *,
    launch_mode: bool = False,
    existing_seller: bool = False,
) -> str:
    if offer_cards:
        return " / ".join(str(card.get("title", "")).strip() for card in offer_cards if str(card.get("title", "")).strip())
    services = []
    if "amazon" in channels:
        if existing_seller:
            services.append("improve the live Amazon listings, images, and ads")
        elif launch_mode:
            services.append("prepare the Amazon launch listing, imagery, and search coverage")
        else:
            services.append("fix the Amazon PDP, imagery, and search coverage")
    if "shopify" in channels:
        services.append("align the Shopify storefront and conversion flow")
    if "tiktok_shop" in channels:
        services.append("package the TikTok Shop offer and creative")
    phase_two = (
        "measure conversion on the live listings and tune the ads"
        if existing_seller
        else "launch the first measurement sprint and tune against live market response"
    )
    return "Phase 1: " + "; ".join(services[:3]) + f". Phase 2: {phase_two}."
def render_dtc_channel_plan(brand_name: str, description: str = "") -> str:
    """Amazon entry plan for a store with no market export. No invented metrics."""

    brand = str(brand_name or "").strip() or "this brand"
    positioning = "Positioning comes from the words on the brand's store page."
    return (
        '<section class="slide" data-screen-label="04 Channel plan">'
        '<header class="slide-head"><div class="heading-stack">'
        '<p class="eyebrow">Channel plan</p>'
        f'<h2 class="slide-title">How Anata would launch {html.escape(brand)} on Amazon</h2>'
        "</div>"
        "<p class=\"caption\">Built from the brand's own store.</p>"
        "</header>"
        "<ul class=\"cklist\">"
        f"<li><strong>Products and positioning.</strong> {html.escape(positioning)}</li>"
        "<li><strong>Listing.</strong> The launch title and bullets use words already on the store page.</li>"
        "<li><strong>Ads.</strong> The Agency team launches and runs sponsored ads after the listing is live. "
        "Anata's software watches search terms, spend, and conversion once Amazon is connected.</li>"
        "<li><strong>Channels.</strong> Amazon is the entry point. Shopify, TikTok Shop, and fulfillment "
        "stay on the same plan when the brand wants them.</li>"
        "</ul>"
        "<p>Case studies later in this deck use published results only. No new figures are estimated here.</p>"
        "</section>"
    )


def _build_expected_impact_summary(
    xray_report: Helium10XrayReport,
    *,
    market_mode: str = "amazon",
    amazon_status: str = "",
) -> str:
    if amazon_status == "present" and market_mode == "dtc":
        return (
            "The first work is the live listings: open image slots, rating and review position, "
            "and conversion tracking on the live ASINs."
        )
    if amazon_status == "present" and not xray_report.market_evidence_sufficient:
        return (
            "The first work is the live listings: open image slots, rating and review position, "
            "and conversion tracking on the live ASINs. "
            "The comparison set still needs review before a growth figure is shown."
        )
    if amazon_status == "present":
        return (
            "The first work is the live listings: open image slots, rating and review position, "
            "and conversion tracking on the live ASINs. "
            "The niche is large enough to justify a tighter positioning and conversion sprint. "
            f"{xray_report.under_75_reviews_count} listings are still competing with under 75 reviews, "
            "which leaves room for differentiated creative and offer design."
        )
    if market_mode == "dtc":
        return (
            "The first work is the Amazon listing, the image stack, and the measurement setup."
        )
    if not xray_report.market_evidence_sufficient:
        return "The first priority is validating the comparison set and baseline before forecasting growth."
    return (
        f"The niche is large enough to justify a tighter positioning and conversion sprint. {xray_report.under_75_reviews_count} listings are still competing with under 75 reviews, which leaves room for differentiated creative and offer design."
    )
def _build_why_anata_summary(channels: list[str]) -> str:
    scope = []
    if "amazon" in channels:
        scope.append("Amazon growth execution")
    if "shopify" in channels:
        scope.append("Shopify conversion systems")
    if "tiktok_shop" in channels:
        scope.append("TikTok Shop go-to-market support")
    if "3pl" in channels:
        scope.append("3PL operations")
    if "shipping_os" in channels:
        scope.append("Shipping OS")
    return "Anata can own " + ", ".join(scope) + " without splitting CRO, creative, fulfillment, and acquisition across separate vendors."
def _build_market_metric_cards(
    xray_report: Helium10XrayReport,
    keyword_report: Helium10KeywordReport | None,
) -> list[dict[str, str]]:
    if not xray_report.market_evidence_sufficient:
        return []
    average_revenue_per_listing = (xray_report.total_revenue / xray_report.search_results_count) if xray_report.search_results_count else 0.0
    average_units_per_listing = (xray_report.total_units_sold / xray_report.search_results_count) if xray_report.search_results_count else 0.0
    return [
        {
            "label": "30-day revenue",
            "value": _label_compact_money_value(xray_report.total_revenue),
            "meta": f"Avg per listing { _label_money_value(average_revenue_per_listing) }",
        },
        {
            "label": "30-day units sold",
            "value": _label_integer(xray_report.total_units_sold),
            "meta": f"Avg per listing { _label_integer(average_units_per_listing) }",
        },
        {"label": "Average BSR", "value": _label_float(xray_report.average_bsr, 0), "meta": "Lower is stronger"},
        {"label": "Average price", "value": _label_money_value(xray_report.average_price or 0.0), "meta": "From the current market set"},
        {"label": "Average rating", "value": _label_float(xray_report.average_rating, 1), "meta": "Competitive review signal"},
        {
            "label": "Open opportunity",
            "value": f"{xray_report.under_75_reviews_count}/{xray_report.search_results_count}",
            "meta": f"{xray_report.revenue_over_5000_count} listings clear $5k revenue while {xray_report.under_75_reviews_count} stay under 75 reviews.",
        },
    ]


def _label_compact_money_value(value: float | None) -> str:
    """Format large summary values so they remain readable in compact metric strips."""
    amount = float(value or 0.0)
    absolute_amount = abs(amount)
    if absolute_amount >= 1_000_000:
        return f"${amount / 1_000_000:,.2f}M"
    if absolute_amount >= 10_000:
        return f"${amount / 1_000:,.1f}K"
    return _label_money_value(amount)


def _build_keyword_metric_cards(keyword_report: Helium10KeywordReport | None) -> list[dict[str, str]]:
    if keyword_report is None:
        return []
    return [
        {"label": "Keywords parsed", "value": str(len(keyword_report.keywords)), "meta": "Rows loaded from the current keyword dataset"},
        {"label": "Total search volume", "value": _label_integer(keyword_report.total_search_volume), "meta": "Summed across the current keyword dataset"},
        {"label": "Average competing products", "value": _label_float(keyword_report.average_competing_products, 0), "meta": "Competitive density"},
        {"label": "Average title density", "value": _label_float(keyword_report.average_title_density, 0), "meta": "How crowded the SERP language is"},
    ]
def _compared_asin_count(competitor_asins: list[str], target_asin: str = "") -> int:
    """ASINs in a Cerebro comparison: the target plus each competitor column.

    Helium 10 stores the target rank in ``Position (Rank)`` and competitor
    ranks in ASIN-named columns. Some exports also name the target itself as
    a column. Count that ASIN once.
    """
    seen: set[str] = set()
    for raw in competitor_asins:
        asin = str(raw or "").strip().upper()
        if asin:
            seen.add(asin)
    target = str(target_asin or "").strip().upper()
    if target and target in seen:
        return len(seen)
    return len(seen) + 1


def _resolved_keyword_rank(keyword: Any, asin: str) -> int | None:
    """Rank for a specific ASIN, preferring its own Cerebro column.

    ``Position (Rank)`` is the export's unnamed target. A listing found later
    can instead be one of the named ASIN columns, and that column is the rank
    that belongs to it.
    """

    target = str(asin or "").strip().upper()
    if target:
        for key, value in (getattr(keyword, "competitor_ranks", None) or {}).items():
            if str(key or "").strip().upper() == target:
                return value
    return getattr(keyword, "target_rank", None)


def _rank_is_top_20(rank: int | None) -> bool:
    return rank is not None and 1 <= rank <= 20


def _asin_comparison_phrase(count: int) -> str:
    """Combined label/value text for the ASIN comparison card."""
    noun = "ASIN" if count == 1 else "ASINs"
    return f"{_label_integer(count)} {noun} compared"


def _build_cerebro_metric_cards(
    cerebro_report: Helium10CerebroReport | None,
    word_frequency_report: WordFrequencyReport | None,
    target_asin: str = "",
    *,
    target_listed: bool = True,
) -> list[dict[str, str]]:
    cards: list[dict[str, str]] = []
    if cerebro_report:
        compared = _compared_asin_count(list(cerebro_report.competitor_asins), target_asin)
        if target_listed:
            ranks = [_resolved_keyword_rank(item, target_asin) for item in cerebro_report.keywords]
            top_20 = sum(1 for rank in ranks if _rank_is_top_20(rank))
            impression = sum(
                int(item.search_volume or 0)
                for item, rank in zip(cerebro_report.keywords, ranks)
                if _rank_is_top_20(rank)
            )
            comparison_phrase = _asin_comparison_phrase(compared)
            cards.extend(
                [
                    {
                        "label": "Top-20 impression proxy",
                        "value": _label_integer(impression),
                        "meta": "Summed search volume where the target ranks 1-20 in the Cerebro set",
                    },
                    {
                        "label": "Tracked ranking keywords",
                        "value": _label_integer(top_20),
                        "meta": "Keywords where the target currently ranks inside positions 1-20",
                    },
                    {
                        "label": comparison_phrase,
                        "value": _label_integer(compared),
                        "meta": "ASIN columns compared against the target listing",
                    },
                ]
            )
        else:
            # Position (Rank) belongs to a competitor column when the prospect
            # has no Amazon listing. Do not present those ranks as the target's.
            cards.append(
                {
                    "label": f"{_label_integer(len(cerebro_report.competitor_asins))} competitor ASINs",
                    "value": _label_integer(len(cerebro_report.competitor_asins)),
                    "meta": "Cerebro columns from other listings. This prospect has no Amazon rank yet.",
                }
            )
    if word_frequency_report:
        cards.append(
            {
                "label": "Support terms parsed",
                "value": _label_integer(len(word_frequency_report.words)),
                "meta": "Individual terms available for bullet and copy coverage checks",
            }
        )
    return cards
def _build_keyword_rows(
    keyword_report: Helium10KeywordReport | None,
    cerebro_report: Helium10CerebroReport | None,
    *,
    target_listed: bool = True,
    reference_text: str = "",
    brand_name: str = "",
    domain: str = "",
    target_asin: str = "",
) -> list[list[str]]:
    if cerebro_report and cerebro_report.keywords:
        keywords = list(cerebro_report.keywords)
        if reference_text.strip() and not target_listed:
            allowed = set(
                niche_keyword_phrases(
                    [item.phrase for item in keywords],
                    reference_text=reference_text,
                    brand_name=brand_name,
                    domain=domain,
                )
            )
            keywords = [item for item in keywords if item.phrase in allowed]
            keywords.sort(key=lambda item: (-(item.search_volume or 0), item.phrase.lower()))
        if target_listed:
            rows: list[list[str]] = [["Keyword", "Search volume", "Keyword sales", "Target rank", "Impression proxy"]]
        else:
            rows = [["Keyword", "Search volume", "Keyword sales"]]
        for keyword in keywords[:10]:
            row = [
                keyword.phrase,
                _label_integer(keyword.search_volume),
                _label_integer(keyword.keyword_sales),
            ]
            if target_listed:
                rank = _resolved_keyword_rank(keyword, target_asin)
                row.extend(
                    [
                        _label_integer(rank),
                        _label_integer(keyword.search_volume if _rank_is_top_20(rank) else 0),
                    ]
                )
            rows.append(row)
        return rows if len(rows) > 1 else []
    if not keyword_report or not keyword_report.keywords:
        return []
    keyword_list = list(keyword_report.keywords)
    if reference_text.strip() and not target_listed:
        allowed = set(
            niche_keyword_phrases(
                [item.phrase for item in keyword_list],
                reference_text=reference_text,
                brand_name=brand_name,
                domain=domain,
            )
        )
        keyword_list = [item for item in keyword_list if item.phrase in allowed]
    rows = [["Keyword", "Search volume", "Sales", "Competing products", "Title density"]]
    for keyword in keyword_list[:10]:
        rows.append(
            [
                keyword.phrase,
                keyword.search_volume_label,
                keyword.keyword_sales_label,
                str(keyword.competing_products or ""),
                str(keyword.title_density or ""),
            ]
        )
    return rows if len(rows) > 1 else []


def _build_observed_marketplace_keyword_rows(products: list[XrayProduct]) -> list[list[str]]:
    """Build an honest automated search-language fallback from listing titles.

    Rainforest does not provide Helium 10-style search volume. Automated decks
    therefore report repeated marketplace language instead of leaving the
    section blank or fabricating volume.
    """
    stop_words = {
        "and", "for", "the", "with", "from", "your", "this", "that", "our",
        "pack", "ounce", "ounces", "oz", "fl", "in", "of", "to", "a", "an",
    }
    title_tokens: list[list[str]] = []
    for product in products:
        tokens = [
            token.lower()
            for token in re.findall(r"[A-Za-z][A-Za-z0-9'-]+", product.title or "")
            if token.lower() not in stop_words and len(token) > 2
        ]
        if tokens:
            title_tokens.append(tokens)
    if not title_tokens:
        return []

    phrase_titles: dict[str, set[int]] = {}
    for title_index, tokens in enumerate(title_tokens):
        phrases = set(tokens)
        phrases.update(" ".join(tokens[index:index + 2]) for index in range(len(tokens) - 1))
        for phrase in phrases:
            phrase_titles.setdefault(phrase, set()).add(title_index)

    ranked = sorted(
        phrase_titles.items(),
        key=lambda item: (-len(item[1]), -len(item[0].split()), item[0]),
    )[:10]
    total_titles = len(title_tokens)
    rows = [["Observed buyer term", "Listings using term", "Title coverage", "Source", "Use"]]
    for phrase, matches in ranked:
        count = len(matches)
        rows.append([
            phrase,
            f"{count} of {total_titles}",
            f"{count / total_titles * 100:.0f}%",
            "Competitor titles",
            "Validate in Helium 10 before forecasting volume",
        ])
    return rows
def _build_seo_recommendations(
    keyword_report: Helium10KeywordReport | None,
    cerebro_report: Helium10CerebroReport | None,
    xray_report: Helium10XrayReport,
    search_insights: dict[str, list[str]],
    *,
    brand_name: str,
    target_title: str,
    target_listed: bool = True,
    reference_text: str = "",
    domain: str = "",
    target_asin: str = "",
) -> list[str]:
    branded_reference = _brand_product_reference(brand_name)
    cleaned_title = _trim_text(_clean_listing_title(target_title), 60) or branded_reference
    has_keyword_export = bool(
        (keyword_report and keyword_report.keywords) or (cerebro_report and cerebro_report.keywords)
    )
    if not xray_report.market_evidence_sufficient and not has_keyword_export:
        return [
            f"Use the words already on the store page in the listing title. Current page title: '{cleaned_title}'.",
            "Search volume is not in this deck. Do not forecast keyword demand until a keyword export is attached.",
        ]
    title_misses = list(search_insights.get("title_misses", []))
    copy_misses = list(search_insights.get("copy_misses", []))
    if keyword_report and keyword_report.keywords:
        keyword_phrases = [keyword.phrase.strip() for keyword in keyword_report.keywords[:10] if keyword.phrase.strip()]
        if reference_text.strip():
            keyword_phrases = niche_keyword_phrases(
                keyword_phrases,
                reference_text=reference_text,
                brand_name=brand_name,
                domain=domain,
            )
        title_misses = [phrase for phrase in keyword_phrases if phrase.lower() not in cleaned_title.lower()]
        copy_misses = [target["label"] for target in _build_copy_targets(keyword_phrases, keyword_report=keyword_report, word_frequency_report=None)]
    recommendations = [
        f"Rewrite the title and first bullets around the highest-intent keyword cluster instead of broad category language. Current title direction: '{cleaned_title}'.",
        "Use the lowest-title-density terms as the first indexing gap before scaling paid traffic or broadening the PDP message.",
    ]
    if keyword_report and keyword_report.keywords:
        top_term = keyword_report.keywords[0].phrase
        recommendations.insert(
            0,
            f"Lead the SEO rewrite with '{top_term}' and adjacent long-tail terms with meaningful search volume. Example title direction: '{top_term}' + core benefit + format / pack detail.",
        )
    elif cerebro_report and cerebro_report.keywords:
        cerebro_phrases = [item.phrase for item in cerebro_report.keywords if item.phrase]
        if reference_text.strip():
            cerebro_phrases = niche_keyword_phrases(
                cerebro_phrases,
                reference_text=reference_text,
                brand_name=brand_name,
                domain=domain,
            ) or cerebro_phrases
        top_phrase = cerebro_phrases[0]
        top_term = next(item for item in cerebro_report.keywords if item.phrase == top_phrase)
        if target_listed:
            rank_clause = f" and the target currently ranks {_label_integer(_resolved_keyword_rank(top_term, target_asin))}"
        else:
            rank_clause = ""
        recommendations.insert(
            0,
            f"Lead the SEO rewrite with '{top_term.phrase}' and adjacent long-tail terms. In Cerebro this term carries {_label_integer(top_term.search_volume)} search volume{rank_clause}.",
        )
    if title_misses:
        example_title_terms = ", ".join(f"'{item}'" for item in title_misses[:3])
        recommendations.append(
            "Add missing title keywords first: "
            + example_title_terms
            + f". Suggested result: move those terms into the first 80-100 characters of {branded_reference} so the listing states the use case earlier."
        )
    if copy_misses:
        example_copy_terms = ", ".join(f"'{item}'" for item in copy_misses[:3])
        recommendations.append(
            "Use bullets / description to pick up the next keyword layer: "
            + example_copy_terms
            + ". Suggested result: dedicate one bullet to problem / solution language and another to proof so those targets index without stuffing."
        )
    if xray_report.under_75_reviews_count:
        recommendations.append("Push harder into keyword relevance while review barriers are still low across several competitors.")
    return recommendations[:4]
_INGREDIENT_CATEGORY_TOKENS = frozenset(
    "supplement supplements vitamin vitamins capsule capsules gummy gummies tablet tablets softgel softgels "
    "powder protein probiotic probiotics collagen creatine electrolyte electrolytes nootropic nootropics "
    "burner thermogenic multivitamin herbal extract keto omega magnesium zinc melatonin ashwagandha "
    "serum moisturizer cream lotion cleanser shampoo conditioner skincare sunscreen balm "
    "snack snacks tea coffee drink beverage food sweetener".split()
)


_APPAREL_CATEGORY_RE = re.compile(
    r"\b(?:socks?|apparel|clothing|shirts?|pants|dresses|jackets?|sweaters?|hoodies?|beanies?|gloves?|underwear|leggings|jeans|scarves|scarfs|activewear|knitwear|footwear|shoes|sneakers|boots)\b",
    re.IGNORECASE,
)


def is_ingredient_category(*texts: str) -> bool:
    """True when the listing sells something whose ingredients drive the buy
    (supplements, food and drink, skin and hair care). Used to keep
    ingredient/clinical wording out of decks for jewelry, apparel, home goods
    and other non-consumable categories."""

    tokens = set()
    for text in texts:
        tokens.update(re.findall(r"[a-z]+", str(text or "").lower()))
    return bool(tokens & _INGREDIENT_CATEGORY_TOKENS)


def category_family(*texts: str) -> str:
    """Apparel, ingredient, or general. General advice stays category-neutral."""

    blob = " ".join(str(text or "") for text in texts)
    if is_ingredient_category(blob):
        return "ingredient"
    if _APPAREL_CATEGORY_RE.search(blob):
        return "apparel"
    return "general"


def _build_cro_recommendations(
    target_row: XrayProduct | None,
    competitors: list[XrayProduct],
    *,
    category_text: str = "",
) -> list[str]:
    family = category_family(category_text, target_row.title if target_row else "")
    if family == "ingredient":
        detail_step = "ingredient context"
    elif family == "apparel":
        detail_step = "product details (materials, size and fit)"
    else:
        detail_step = "what the product is and how it is used"
    recommendations = [
        "Simplify the above-the-fold value proposition so the primary outcome is readable in under five seconds.",
        f"Tighten the PDP information hierarchy: hero image, proof, {detail_step}, usage, and trust markers should read in that order.",
    ]
    if target_row is not None and target_row.review_count is not None and target_row.review_count < 75:
        recommendations.append("Compensate for the lighter review base with stronger proof blocks, FAQ coverage, and comparison framing.")
    if competitors:
        recommendations.append(f"{_trim_text(competitors[0].title, 30)} does a better job of showing proof and hierarchy early; replicate that clarity in the first image stack.")
    return recommendations[:4]
def _build_creative_recommendations(
    target_row: XrayProduct | None,
    competitors: list[XrayProduct],
    *,
    category_text: str = "",
) -> list[str]:
    family = category_family(category_text, target_row.title if target_row else "")
    if family == "ingredient":
        shots = "clinical or generic packaging shots"
    elif family == "apparel":
        shots = "plain product-on-white shots"
    else:
        shots = "a single product shot with no use context"
    recommendations = [
        "Rebuild the hero image sequence so each panel communicates one claim, one proof point, or one use case.",
        f"Add visual comparison and product-context frames instead of relying only on {shots}.",
    ]
    if competitors:
        recommendations.append(f"{_trim_text(competitors[0].title, 30)} uses a stronger visual proof sequence; mirror that pacing in the refreshed creative set.")
    if target_row and not target_row.image_url:
        recommendations.append("Capture a clean primary listing image before the creative refresh so the deck has a stable hero asset.")
    return recommendations[:4]


logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Margin snapshot (PR-C2.2)
# ---------------------------------------------------------------------------
# Referral fees follow Amazon's US category schedule (percentages unchanged
# for 2025 and 2026). Clothing & Accessories is 5% at or under $15, 10% above
# $15 through $20, and 17% above $20, on the whole price. When the listing
# text does not match a published fee category, 15% is labeled as an assumed
# rate for the category we actually have. FBA fulfillment fees depend on size
# tier and weight, which this pipeline does not reliably have, so we never
# fabricate an FBA dollar figure. When price is missing the whole block
# renders nothing.

_ASSUMED_REFERRAL_RATE = 0.15
_REFERRAL_MINIMUM = 0.30

# (pattern, Amazon fee-category name, (max inclusive price, whole-price rate))
_REFERRAL_FEE_RULES: tuple[tuple[re.Pattern[str], str, tuple[tuple[float, float], ...]], ...] = (
    (
        re.compile(
            r"\b(?:socks?|apparel|clothing|shirts?|pants|dresses|jackets?|sweaters?|hoodies?|beanies?|gloves?|underwear|leggings|jeans|scarves|scarfs|activewear|knitwear)\b"
            r"|clothing\s*(?:&|and)\s*accessories",
            re.IGNORECASE,
        ),
        "Clothing & Accessories",
        ((15.0, 0.05), (20.0, 0.10), (float("inf"), 0.17)),
    ),
    (
        re.compile(r"\b(?:footwear|shoes|sneakers|boots)\b", re.IGNORECASE),
        "Footwear",
        ((float("inf"), 0.15),),
    ),
    (
        re.compile(
            r"\b(?:supplements?|vitamins?|probiotics?|nutraceuticals?|softgels?|capsules?|gummies|collagen|creatine|spirulina|protein\s+powder|pre-?workout|fat\s+burners?|beauty|personal\s+care)\b",
            re.IGNORECASE,
        ),
        "Beauty, Health, and Personal Care",
        ((10.0, 0.08), (float("inf"), 0.15)),
    ),
    (
        re.compile(r"\b(?:grocery|gourmet|snacks?)\b", re.IGNORECASE),
        "Grocery and Gourmet",
        ((15.0, 0.08), (float("inf"), 0.15)),
    ),
    (
        re.compile(r"\b(?:baby|infant|diapers?)\b", re.IGNORECASE),
        "Baby Products",
        ((10.0, 0.08), (float("inf"), 0.15)),
    ),
)


def _match_referral_rule(text: str) -> tuple[str, tuple[tuple[float, float], ...]] | None:
    blob = str(text or "")
    if not blob.strip():
        return None
    for pattern, name, bands in _REFERRAL_FEE_RULES:
        if pattern.search(blob):
            return name, bands
    return None


def _rate_for_price(price: float, bands: tuple[tuple[float, float], ...]) -> float:
    for ceiling, rate in bands:
        if price <= ceiling:
            return rate
    return bands[-1][1]


def _referral_band_note(name: str, price: float, rate: float) -> str:
    pct = f"{rate * 100:.0f}%"
    if name == "Clothing & Accessories":
        if price <= 15:
            band = "for items at or under $15"
        elif price <= 20:
            band = "for items over $15 through $20"
        else:
            band = "for items over $20"
        return f"estimated at {pct}, Amazon's Clothing & Accessories referral fee {band}"
    return f"estimated at {pct}, Amazon's {name} referral fee"


def resolve_amazon_referral_fee(price: float, *, category: str = "", title: str = "") -> tuple[float, str, str]:
    """Return (rate, fee-category name or '', caption).

    Category text wins over the listing title. An unmatched category keeps
    the 15% assumption and names that category in the caption.
    """
    matched = _match_referral_rule(category) or _match_referral_rule(title)
    if matched is None:
        shown = _trim_text(" ".join(str(category or "").split()), 80)
        if shown:
            caption = f"estimated at 15%, an assumed rate for category {shown}"
        else:
            caption = "estimated at 15%, an assumed rate. No Amazon fee category was identified."
        return _ASSUMED_REFERRAL_RATE, "", caption
    name, bands = matched
    rate = _rate_for_price(price, bands)
    return rate, name, _referral_band_note(name, price, rate)


def _parse_price_value(price_label: str) -> float:
    cleaned = str(price_label or "").strip()
    if not cleaned:
        return 0.0
    # Grab the first monetary figure (handles "$29.99", "29.99", "~$1,234").
    match = re.search(r"[0-9][0-9,]*(?:\.[0-9]+)?", cleaned.replace(",", ""))
    if not match:
        return 0.0
    try:
        return float(match.group(0))
    except ValueError:
        return 0.0


def _build_margin_snapshot_html(price_label: str, *, category: str = "", title: str = "") -> str:
    """Decks do not render an estimated Amazon referral fee.

    A dollar fee computed inside the deck, including "estimated at 15%", is an
    internal assumption. Published category rates stay in
    ``resolve_amazon_referral_fee`` for reference and are not shown.
    """

    del price_label, category, title
    return ""


# ---------------------------------------------------------------------------
# LLM-reasoned, per-listing recommendations (PR-C2.3)
# ---------------------------------------------------------------------------
# Reuses the same lazy-anthropic pattern as services/advertising/llm.py: read
# the key from the environment, lazily import, and fall back silently to the
# deterministic fixed-string recommendations on any error or when no key is
# set. No new dependency, no new infra.

_RECS_SYSTEM = (
    "You are a senior Amazon listing strategist writing the recommendations section of a "
    "strategy deck for a specific product. You are given the real product, its category, the "
    "keyword set buyers use, and competitor titles. Write concrete, specific recommendations "
    "that reason from THIS listing's data, not generic advice. Rules: second person (you, your). "
    "Calm operator voice, no hype. Never use an em dash; use commas or periods. Do not invent "
    "numbers, prices, review counts, or claims beyond the facts given. Return ONLY compact JSON "
    'with exactly these keys: {"seo": [..], "cro": [..], "creative": [..]}. Each list holds 3 to '
    "4 short strings. No markdown, no prose outside the JSON."
)


def reason_listing_recommendations(
    *,
    brand_name: str,
    target_title: str,
    category_label: str,
    keyword_phrases: list[str],
    competitor_titles: list[str],
    price_label: str,
    review_count: int | None,
    api_key: str | None = None,
    model: str = "claude-haiku-4-5-20251001",
) -> dict[str, list[str]] | None:
    """Return {'seo':[...], 'cro':[...], 'creative':[...]} reasoned from the
    real listing data, or None to signal the caller to keep the deterministic
    fixed-string recommendations. Never raises."""
    from sales_support_agent.services.llm_client import llm_available

    key = api_key or os.environ.get("ANTHROPIC_API_KEY", "")
    if not llm_available(api_key=key):
        return None
    if not (target_title or brand_name):
        return None
    facts = {
        "brand": brand_name,
        "product_title": target_title,
        "category": category_label,
        "top_keywords": [p for p in keyword_phrases[:12] if p],
        "competitor_titles": [t for t in competitor_titles[:6] if t],
        "price": price_label,
        "review_count": review_count if review_count is not None else "",
    }
    try:
        from sales_support_agent.services.llm_client import llm_client

        client = llm_client(caller="deck_listing", api_key=key)
        message = client.messages.create(
            model=model,
            max_tokens=900,
            system=_RECS_SYSTEM,
            messages=[{"role": "user", "content": f"FACTS: {json.dumps(facts)}"}],
        )
        raw = (message.content[0].text if message.content else "").strip()
        if not raw:
            return None
        # Tolerate stray prose or code fences around the JSON.
        start = raw.find("{")
        end = raw.rfind("}")
        if start == -1 or end == -1 or end <= start:
            return None
        parsed = json.loads(raw[start : end + 1])
    except Exception:  # noqa: BLE001 - never break deck generation on the LLM
        logger.debug("[deck] listing recommendation reasoning failed", exc_info=True)
        return None

    def _clean(items: Any) -> list[str]:
        out: list[str] = []
        if isinstance(items, list):
            for item in items:
                text = str(item).strip().replace("—", ",").replace("–", ",")
                if text:
                    out.append(text)
        return out[:4]

    result = {
        "seo": _clean(parsed.get("seo")),
        "cro": _clean(parsed.get("cro")),
        "creative": _clean(parsed.get("creative")),
    }
    # Require at least one populated bucket, else keep the deterministic recs.
    if not any(result.values()):
        return None
    return result


def _build_channel_sections(channels: list[str]) -> list[dict[str, Any]]:
    rail = [
        {"label": "Amazon", "key": "amazon"},
        {"label": "TikTok Shop", "key": "tiktok_shop"},
        {"label": "Shopify (DTC)", "key": "shopify"},
        {"label": "3PL", "key": "3pl"},
        {"label": "Shipping OS", "key": "shipping_os"},
    ]
    sections: list[dict[str, Any]] = []
    if "amazon" in channels:
        sections.append(
            {
                "eyebrow": "Amazon offering",
                "title": "Amazon growth support",
                "summary": "Structured the way the sales call walks through delivery, not as a generic checklist.",
                "active_key": "amazon",
                "rail": rail,
                "items": [
                    {"title": "PPC Ad Management", "description": "Lower wasted spend and scale the search terms that survive the conversion benchmark."},
                    {"title": "SEO Listing Optimization", "description": "Align titles, bullets, and imagery around the highest-intent keyword cluster."},
                    {"title": "Graphic Design & Copywriting", "description": "Refresh the image stack, comparison frames, and conversion copy with a tighter story."},
                    {"title": "Brand Registry & IP Protection", "description": "Protect the listing from copycats, bad actors, and content theft as it scales."},
                    {"title": "Marketing Strategy", "description": "Use niche data and category intelligence to prioritize the next 90 days of execution."},
                ],
            }
        )
    if "tiktok_shop" in channels:
        sections.append(
            {
                "eyebrow": "TikTok Shop offering",
                "title": "TikTok Shop support",
                "summary": "Position TikTok as an offer extension with creator, paid, and fulfillment coverage.",
                "active_key": "tiktok_shop",
                "rail": rail,
                "items": [
                    {"title": "Shop Setup & Compliance", "description": "Handle product setup, policy compliance, and shipping configuration so the shop launches correctly."},
                    {"title": "Creator Seeding Campaigns", "description": "Source and manage creators to generate authentic UGC that drives discovery and conversions."},
                    {"title": "Paid TikTok Shop Ads", "description": "Run Spark Ads and GMV-focused campaigns to scale winning content and products."},
                    {"title": "TikTok Fulfillment Strategy", "description": "Implement compliant fulfillment workflows so orders ship correctly and on time."},
                    {"title": "Inventory & Replenishment", "description": "Forecast and manage inventory before paid demand outruns operational capacity."},
                ],
            }
        )
    if "shopify" in channels:
        sections.append(
            {
                "eyebrow": "Shopify offering",
                "title": "Shopify / DTC support",
                "summary": "Keep the DTC slide offer-led and consistent with the Amazon and TikTok visual structure.",
                "active_key": "shopify",
                "rail": rail,
                "items": [
                    {"title": "Store Setup & Optimization", "description": "Build and optimize storefronts that are clean, fast, and designed to convert visitors into customers."},
                    {"title": "Paid Media (Meta & Google)", "description": "Manage paid traffic campaigns that drive qualified demand and scale revenue profitably."},
                    {"title": "Email & SMS Automation", "description": "Create automated flows that increase repeat purchases, retention, and lifetime value."},
                    {"title": "Shopify ↔ Amazon Integration", "description": "Connect Shopify and Amazon to streamline inventory, fulfillment, and order routing."},
                    {"title": "Landing Pages & Funnels", "description": "Design focused landing pages and funnels that increase conversion rate and average order value."},
                ],
            }
        )
    if "3pl" in channels:
        sections.append(
            {
                "eyebrow": "3PL offering",
                "title": "3PL support",
                "summary": "Warehouse, replenishment, and downstream execution support for brands that need tighter order accuracy and throughput.",
                "active_key": "3pl",
                "rail": rail,
                "items": [
                    {"title": "Warehouse onboarding", "description": "Map SKUs, receiving flows, storage logic, and SOPs before volume ramps."},
                    {"title": "Inventory controls", "description": "Set reorder logic, variance checks, and exception handling before stockouts become a growth blocker."},
                    {"title": "Order accuracy", "description": "Reduce mis-picks, label issues, and preventable support tickets with better operational controls."},
                    {"title": "Returns workflow", "description": "Tighten return disposition and feedback loops so damaged margin is visible and recoverable."},
                    {"title": "Client reporting", "description": "Keep the brand team close to fulfillment performance with practical weekly reporting."},
                ],
            }
        )
    if "shipping_os" in channels:
        sections.append(
            {
                "eyebrow": "Shipping OS offering",
                "title": "Shipping OS",
                "summary": "A margin-first shipping operating system that brings routing, cost control, and service levels under one model.",
                "active_key": "shipping_os",
                "rail": rail,
                "items": [
                    {"title": "Carrier optimization", "description": "Route orders against service-level goals and margin thresholds instead of defaulting to static rules."},
                    {"title": "Rate visibility", "description": "Surface shipping cost leakage by order profile, carrier, and region before it compounds."},
                    {"title": "Operational scorecards", "description": "Track SLA performance, exception rates, and shipping cost trends in one operating view."},
                    {"title": "Workflow automation", "description": "Automate repetitive fulfillment decisions so support, warehouse, and finance stay aligned."},
                    {"title": "Margin guardrails", "description": "Keep growth channels profitable by matching promo strategy with fulfillment economics."},
                ],
            }
        )
    return sections
# PR47/48: stopword list for category-relevance filtering. Generic SEO/structural
# words are dropped before token-overlap comparison so "best fat burner for women"
# matches a "fat burner" category bucket on the meaningful tokens (fat, burner)
# rather than getting counted as overlapping on "for" / "best" with random
# unrelated keywords.
_CATEGORY_FILTER_STOPWORDS: frozenset[str] = frozenset({
    "a", "an", "the", "and", "or", "of", "for", "with", "to", "in", "on", "at",
    "by", "from", "is", "are", "be", "as", "this", "that", "best", "top", "new",
    "premium", "natural", "naturally", "pure", "supplement", "supplements",
    "for women", "for men", "women", "men",
})


def _category_tokens(category_label: str) -> list[set[str]]:
    """PR47: split user-entered category_label on commas → list of token-sets.

    Each comma-separated chunk becomes one OR-bucket; a keyword is "relevant"
    if it shares ≥1 significant token with ANY bucket. Lets the AE write
    `fat burner, weight loss, thermogenic` and have all three pass.
    """
    if not category_label:
        return []
    buckets: list[set[str]] = []
    for chunk in category_label.split(","):
        tokens = {
            tok
            for tok in re.findall(r"[a-z0-9]+", chunk.lower())
            if tok and tok not in _CATEGORY_FILTER_STOPWORDS and len(tok) > 1
        }
        if tokens:
            buckets.append(tokens)
    return buckets


_RELEVANCE_STOPWORDS = frozenset(
    "a an and the for with of to in on by from at or your our is are new pack set best top".split()
)


def _relevance_tokens(text: str) -> set[str]:
    tokens = set()
    for tok in re.findall(r"[a-z]+", (text or "").lower()):
        if len(tok) < 3 or tok in _RELEVANCE_STOPWORDS:
            continue
        tokens.add(tok[:-1] if tok.endswith("s") and len(tok) > 4 else tok)
    return tokens


def relevant_keyword_phrases(phrases: list[str], *, reference_text: str) -> list[str]:
    """Phrases sharing at least one meaningful word with the listing.

    Cerebro ranks every term an ASIN shows up for, so its top-volume phrase
    can be unrelated (run 1607: "2014 gmc sierra 1500 accessories" on a car
    air freshener). Order is preserved; when nothing overlaps, the original
    list is returned so a sparse title never hides all keywords.
    """

    reference = _relevance_tokens(reference_text)
    if not reference:
        return list(phrases)
    kept = [p for p in phrases if _relevance_tokens(p) & reference]
    return kept or list(phrases)


# Audience words ("for women") match almost every listing in a category, so
# they never count as evidence that a keyword is on-niche.
_AUDIENCE_TOKENS = frozenset(
    "women woman womens men mens man girl girls boy boys kid kids teen teens adult adults "
    "baby babies toddler toddlers unisex lady ladies gift gifts".split()
)
# A setting is required only when one of these context words is actually in
# the reference. A leftover brand token such as "acme" is not a setting.
_SETTING_CONTEXT_TOKENS = frozenset({
    "trailer", "semi", "truck", "rv", "front", "home", "car",
    "vehicle", "cargo", "indoor", "outdoor", "garage", "bedroom",
    "residential", "automotive", "marine", "boat",
})


def _niche_tokens(text: str) -> set[str]:
    return {tok for tok in _relevance_tokens(text) if tok not in _AUDIENCE_TOKENS}


def keyword_relevance(phrase: str, *, reference_text: str) -> int:
    """How many meaningful listing/category words a keyword shares."""

    return len(_niche_tokens(phrase) & _niche_tokens(reference_text))


def _identity_tokens(*values: str) -> set[str]:
    """Tokens from a brand name or a store domain, including short stems.

    ``rv-locks.com`` contributes ``rv`` so a domain cannot become a required
    setting on its own. The registrable label is used, not the TLD.
    """

    tokens: set[str] = set()
    for value in values:
        text = str(value or "").strip()
        if not text:
            continue
        if "://" in text or text.lower().startswith("www.") or ("." in text and " " not in text):
            parsed = urlparse(text if "://" in text else f"https://{text}")
            host = (parsed.hostname or "").removeprefix("www.")
            text = host.split(".")[0] if host else text
        for tok in re.findall(r"[a-z0-9]+", text.lower()):
            if len(tok) < 2:
                continue
            tokens.add(tok)
            if tok.endswith("s") and len(tok) > 3:
                tokens.add(tok[:-1])
    return tokens


def _setting_tokens(text: str) -> set[str]:
    """Known context words in ``text``, including short ones such as ``rv``."""

    found: set[str] = set()
    for tok in re.findall(r"[a-z0-9]+", (text or "").lower()):
        stem = tok[:-1] if tok.endswith("s") and len(tok) > 3 else tok
        if stem in _SETTING_CONTEXT_TOKENS:
            found.add(stem)
    return found


def niche_keyword_phrases(
    phrases: list[str],
    *,
    reference_text: str,
    brand_name: str = "",
    domain: str = "",
) -> list[str]:
    """Keywords specific to this listing's niche, in their original order.

    A keyword is on-niche when it shares at least two meaningful words with
    the listing title + category label (one word for one-word keywords).
    So for "Beaded Hoop Earrings for Women": "beaded earrings" and "hoop
    earrings" stay, "statement earrings" and "feather earrings" go.
    Falls back to ``relevant_keyword_phrases`` when the reference is too thin
    to judge (fewer than three meaningful words).

    A setting word (trailer, truck, front, home, and the rest of
    ``_SETTING_CONTEXT_TOKENS``) is required only when that word remains in
    the reference after the brand and store domain are removed. With no
    setting left, brand leftovers such as "acme" do not filter anything.
    """

    reference = _niche_tokens(reference_text)
    if len(reference) < 3:
        return relevant_keyword_phrases(phrases, reference_text=reference_text)
    identity = _identity_tokens(brand_name, domain)
    required_setting = _setting_tokens(reference_text) - identity
    kept = []
    for phrase in phrases:
        tokens = _niche_tokens(phrase)
        if not tokens:
            continue
        if required_setting and not (_setting_tokens(phrase) & required_setting):
            continue
        if len(tokens & reference) >= min(2, len(tokens)):
            kept.append(phrase)
    return kept


def pick_niche_keyword(phrases: list[str], *, reference_text: str, pool: int = 50) -> str:
    """Main keyword: the most listing-specific phrase among the top-volume ones.

    ``phrases`` arrive in search-volume order. Among the first ``pool`` we take
    the phrase sharing the most listing/category words (minus half a point per
    word the listing doesn't use), keeping volume order
    on ties, so "beaded earrings for women" beats the broader "earrings for
    women" on a beaded-earring listing.
    """

    candidates = [p for p in phrases[:pool] if str(p or "").strip()]
    if not candidates:
        return ""
    best_index, best_score = 0, -1
    for index, phrase in enumerate(candidates):
        tokens = _niche_tokens(phrase)
        overlap = keyword_relevance(phrase, reference_text=reference_text)
        # Words the listing doesn't use ("half hoop" on a beaded hoop
        # listing) point at a neighbouring niche, so they cost half a point.
        score = overlap - 0.5 * len(tokens - _niche_tokens(reference_text)) if overlap else 0
        if score > best_score:
            best_index, best_score = index, score
    if best_score <= 0:
        relevant = relevant_keyword_phrases(candidates, reference_text=reference_text)
        return relevant[0] if relevant else candidates[0]
    return candidates[best_index]


def resolve_category_label(
    *,
    user_input: str,
    niche_keyword: str,
    competitor_brands: set[str],
    keyword_phrases: list[str],
) -> str:
    """PR47: derive the broad category label used in deck titles and headers.

    Priority:
    1. Explicit user input (form field) wins, always.
    2. If niche_keyword is NOT a brand match → use niche_keyword (existing behavior).
    3. If niche_keyword IS a brand from the competitor xray (the "hydroxycut"
       smell where the seed search term is one of the competitors), derive a
       broader label from the most common non-brand 2-token phrase across
       keyword phrases.
    4. Otherwise return an empty label. Callers must not print a placeholder category.
    """
    if user_input and user_input.strip():
        return user_input.strip()
    niche_lc = (niche_keyword or "").strip().lower()
    if not niche_lc:
        return ""
    brands_lc = {b.lower() for b in competitor_brands if b}
    if niche_lc not in brands_lc:
        return niche_keyword.strip()
    # Niche keyword is a brand — derive from non-brand bigrams in the keyword
    # report. Token-level brand filter; "fat burner" and "weight loss" emerge
    # naturally as the dominant non-brand phrases.
    brand_tokens = {tok for b in brands_lc for tok in re.findall(r"[a-z0-9]+", b) if len(tok) > 2}
    bigram_counts: dict[str, int] = {}
    for phrase in keyword_phrases:
        tokens = [
            tok for tok in re.findall(r"[a-z0-9]+", (phrase or "").lower())
            if tok not in _CATEGORY_FILTER_STOPWORDS
            and tok not in brand_tokens
            and len(tok) > 2
        ]
        for i in range(len(tokens) - 1):
            bg = f"{tokens[i]} {tokens[i+1]}"
            bigram_counts[bg] = bigram_counts.get(bg, 0) + 1
    if bigram_counts:
        best = max(bigram_counts.items(), key=lambda kv: kv[1])
        return best[0]
    return ""


def _phrase_is_category_relevant(phrase: str, category_buckets: list[set[str]]) -> bool:
    """PR48: token-overlap relevance gate for keyword candidates.

    Returns True if `phrase` shares ≥1 significant token with ANY bucket in
    `category_buckets`. Buckets are AND-within (all tokens defining the bucket
    are merged into one set), OR-across (overlap with any bucket passes).
    Empty buckets list → no filter applied (returns True), preserving legacy
    behavior when category_label is missing.
    """
    if not category_buckets:
        return True
    phrase_tokens = {
        tok
        for tok in re.findall(r"[a-z0-9]+", phrase.lower())
        if tok and tok not in _CATEGORY_FILTER_STOPWORDS and len(tok) > 1
    }
    if not phrase_tokens:
        return False
    return any(bucket & phrase_tokens for bucket in category_buckets)


def _build_search_insights(
    *,
    title: str,
    description: str,
    keyword_report: Helium10KeywordReport | None,
    cerebro_report: Helium10CerebroReport | None,
    word_frequency_report: WordFrequencyReport | None,
    category_label: str = "",
    reference_text: str = "",
    brand_name: str = "",
    domain: str = "",
) -> dict[str, list[str]]:
    # PR48: filter the candidate keyword pool by category relevance BEFORE
    # computing hits/misses. Without this, high-volume but off-category terms
    # like "protein powder" or "creatine" surface as "missing" suggestions
    # for a fat-burner listing because Helium 10's Cerebro returns every
    # keyword the ASIN ranks for, including algorithmic spillover.
    category_buckets = _category_tokens(category_label)
    # When a relevance filter is active, widen the candidate pool so we have
    # enough on-topic terms to surface AFTER filtering out spillover. Without
    # widening, a target with mostly-spillover top-10 (one supplement cerebro is a
    # good example: protein/creatine/cortisol/waist-trainer dominate the top
    # by volume) would surface only 1-2 relevant suggestions or none.
    pool_size = 60
    raw_keywords = _build_title_targets(keyword_report, cerebro_report, pool_size=pool_size)
    keywords = [k for k in raw_keywords if _phrase_is_category_relevant(k, category_buckets)]
    # Keep the "missing keywords" lists on-niche: a beaded-earring listing
    # should not be told to add "statement earrings" or "feather earrings".
    niche_reference = " ".join(part for part in (reference_text or title, category_label) if part)
    if niche_reference.strip():
        keywords = niche_keyword_phrases(
            keywords,
            reference_text=niche_reference,
            brand_name=brand_name,
            domain=domain,
        )
    keywords = keywords[:10]
    title_lc = _clean_listing_title(title).lower()
    description_lc = _clean_listing_title(description).lower()
    copy_targets = _build_copy_targets(
        keywords,
        keyword_report=keyword_report,
        word_frequency_report=word_frequency_report,
    )
    # Relevance filter copy targets too — same reasoning applies to the
    # bullets/description "missing" list.
    if category_buckets:
        copy_targets = [t for t in copy_targets if _phrase_is_category_relevant(str(t.get("label", "")), category_buckets)]
    if niche_reference.strip():
        on_niche = set(
            niche_keyword_phrases(
                [str(t.get("label", "")) for t in copy_targets],
                reference_text=niche_reference,
                brand_name=brand_name,
                domain=domain,
            )
        )
        copy_targets = [t for t in copy_targets if str(t.get("label", "")) in on_niche]
    return {
        "title_hits": [phrase for phrase in keywords if phrase.lower() in title_lc],
        "title_misses": [phrase for phrase in keywords if phrase.lower() not in title_lc],
        "copy_hits": [target["label"] for target in copy_targets if _copy_target_is_present(target, description_lc)],
        "copy_misses": [target["label"] for target in copy_targets if not _copy_target_is_present(target, description_lc)],
    }
def _build_target_opportunities(
    *,
    comparison_mode: str,
    brand_name: str,
    target_row: XrayProduct | None,
    hero_product: EnrichedHeroProduct,
    search_insights: dict[str, list[str]],
    market_average_price: float,
    best_seller: XrayProduct | None,
    price_label: str = "",
    dtc_price: bool = False,
    image_supported: bool = False,
    reviews_supported: bool = False,
    amazon_status: str = "",
    amazon_listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None = None,
) -> tuple[list[str], list[str]]:
    strengths: list[str] = []
    gaps: list[str] = []
    launch_mode = comparison_mode == "concept_only"
    if image_supported and hero_product.image_url:
        if launch_mode:
            strengths.append("The product already has a usable primary image, so launch creative can focus on sequencing and proof.")
        else:
            strengths.append("The listing already has a usable primary image, so the creative refresh can focus on sequencing and proof.")
    price_summary = _build_price_comparison_summary(
        hero_price=price_label or hero_product.price,
        market_average_price=market_average_price,
        best_seller_price=(best_seller.price_label if best_seller else ""),
        dtc_price=dtc_price or launch_mode,
    )
    if price_summary:
        strengths.append(price_summary)
    if reviews_supported and target_row and (target_row.rating or 0) >= 4.2:
        strengths.append(f"The listing already carries a credible review signal at {target_row.rating_label}.")
    if search_insights.get("title_hits"):
        strengths.append("The title already captures some high-intent search terms: " + ", ".join(search_insights["title_hits"][:3]) + ".")
    if amazon_status == "present" or comparison_mode == "existing_seller":
        from sales_support_agent.services.deck.existing_seller import strength_line

        strengths.insert(0, strength_line(amazon_listings or ()))
    if comparison_mode == "live_unmatched":
        gaps.append("The live Amazon target was not matched in the current niche export, so the benchmark column uses the top page-one competitor while direct target data fills identity, BSR, rating, and review signals where available.")
    elif comparison_mode == "concept_only":
        if amazon_status == "absent" and best_seller is not None:
            gaps.append(
                "The prospect is not currently visible in the Amazon market set, so the benchmark column uses the top page-one competitor. This brand does not sell on Amazon yet."
            )
        elif amazon_status == "absent":
            gaps.append(
                "This brand does not sell on Amazon yet."
            )
        elif best_seller is not None:
            gaps.append(
                "The benchmark column uses the top page-one competitor."
            )
        else:
            gaps.append(
                "The comparison uses the listings returned for this brand."
            )
    if not hero_product.description:
        if launch_mode:
            gaps.append("The product story does not yet carry enough detail for a launch page; the offer and support content still need to be written.")
        else:
            gaps.append("The current listing copy does not expose enough product-story detail; bullets and support content need to be rebuilt.")
    if search_insights.get("title_misses"):
        gaps.append("Important title keywords are still missing: " + ", ".join(search_insights["title_misses"][:3]) + ".")
    if search_insights.get("copy_misses"):
        gaps.append("The bullets / description are not covering: " + ", ".join(search_insights["copy_misses"][:3]) + ".")
    if reviews_supported and target_row is not None and target_row.review_count is not None and target_row.review_count < 75:
        gaps.append("The review moat is still light, so the PDP needs stronger proof blocks and comparison framing.")
    if not strengths:
        named = usable_product_title(hero_product.title, brand=brand_name)
        if launch_mode and named:
            strengths.append(f"{named} is the product the store leads with.")
        elif launch_mode and best_seller is None:
            strengths.append(
                f"{brand_name} sells on its own site, so the Amazon launch plan starts from that store."
            )
        elif named:
            strengths.append(f"{named} is the product to benchmark against the current niche leaders.")
        else:
            strengths.append(f"{brand_name} is the brand to benchmark against the current niche leaders.")
    if not gaps and amazon_status != "present":
        gaps.append("The listing still needs a clearer first claim and proof above the fold.")
    return strengths[:4], gaps[:4]
def _build_title_targets(
    keyword_report: Helium10KeywordReport | None,
    cerebro_report: Helium10CerebroReport | None,
    *,
    pool_size: int = 10,
) -> list[str]:
    """PR48: pool_size lets callers widen the candidate pool before relevance
    filtering. The default 10 preserves legacy behavior for unfiltered callers,
    but `_build_search_insights` now passes a much larger pool (50–100) so the
    category-relevance filter has enough on-topic options to surface after
    spillover keywords get dropped."""
    if cerebro_report and cerebro_report.keywords:
        ordered = sorted(
            cerebro_report.keywords,
            key=lambda item: (-(item.search_volume or 0), 0 if item.target_rank is not None else 1, item.phrase.lower()),
        )
        return [item.phrase.strip() for item in ordered if item.phrase.strip()][:pool_size]
    return [keyword.phrase.strip() for keyword in (keyword_report.keywords[:pool_size] if keyword_report else []) if keyword.phrase.strip()]
def _build_copy_targets(
    phrases: list[str],
    *,
    keyword_report: Helium10KeywordReport | None,
    word_frequency_report: WordFrequencyReport | None,
) -> list[dict[str, Any]]:
    if word_frequency_report and word_frequency_report.words:
        phrase_terms = {term for phrase in phrases for term in _coverage_terms(phrase)}
        ranked_terms = [
            insight.word
            for insight in word_frequency_report.words
            if insight.word not in COPY_TERM_STOP_WORDS and len(insight.word) > 2 and insight.word not in phrase_terms
        ]
        targets = [{"label": term, "terms": (term,)} for term in ranked_terms[:8]]
        if targets:
            return targets
    head_terms = {term for term in _rank_keyword_terms(phrases)[:2]}
    targets: list[dict[str, Any]] = []
    seen: set[str] = set()
    for phrase in phrases:
        ordered_terms = [token for token in re.findall(r"[a-z0-9]+", phrase.lower()) if token in _coverage_terms(phrase)]
        support_terms = [token for token in ordered_terms if token not in head_terms]
        chosen_terms = support_terms or ordered_terms
        if not chosen_terms:
            continue
        label = " ".join(chosen_terms)
        if label in seen:
            continue
        seen.add(label)
        targets.append({"label": label, "terms": tuple(chosen_terms)})
    if not targets and keyword_report and keyword_report.keywords:
        fallback_terms = _rank_keyword_terms([keyword.phrase for keyword in keyword_report.keywords[:10]])
        targets = [{"label": term, "terms": (term,)} for term in fallback_terms[:8]]
    return targets[:8]
def _copy_target_is_present(target: dict[str, Any], description_lc: str) -> bool:
    terms = [str(term) for term in target.get("terms", ()) if str(term)]
    if not terms:
        return False
    description_terms = _coverage_terms(description_lc)
    return all(term in description_terms for term in terms)
