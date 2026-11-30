"""DeckGenerationService — orchestration class."""

from __future__ import annotations

import base64
import csv
import html
import io
import json
import math
import mimetypes
import re
import secrets
from dataclasses import dataclass, replace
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
from sales_support_agent.services.public_report_ui import PUBLIC_REPORT_DESIGN_VERSION
from sales_support_agent.services.deck.intelligence_v2 import unique_listings
from sales_support_agent.services.deck.quality import (
    assess_deck_content,
    is_zero_dollar,
    market_metrics_renderable,
    metric_value_is_empty,
    normalize_market_evidence,
    scrub_dash_copy,
)

from sales_support_agent.services.deck.brand_assets import (
    load_brand_asset,
    load_brand_favicon_link,
    load_brand_stylesheet,
)
from sales_support_agent.services.deck.dataset import (  # noqa: F401
    relevant_keyword_phrases,
    pick_niche_keyword,
    DeckDataset,
    DeckGenerationResult,
    _build_advertising_summary,
    _build_cerebro_metric_cards,
    _build_channel_sections,
    _build_creative_recommendations,
    _build_cro_recommendations,
    _build_executive_summary,
    _build_expected_impact_summary,
    category_family,
    render_dtc_channel_plan,
    _build_keyword_metric_cards,
    _build_keyword_rows,
    _build_market_metric_cards,
    _build_market_summary,
    _build_plan_summary,
    _build_search_insights,
    _build_seo_recommendations,
    _build_target_opportunities,
    _build_target_snapshot_text,
    _build_why_anata_summary,
    _find_target_row,
    _resolve_target_state,
    resolve_category_label,
)
from sales_support_agent.services.deck.formatting import (  # noqa: F401
    DEFAULT_CASE_STUDY_URL,
    DEFAULT_SERVICE_TABS,
    _brand_product_reference,
    _build_chart_data,
    _build_competitor_gap,
    _build_competitor_strength,
    _clean_listing_title,
    _format_channel_label,
    _format_display_date,
    _format_operator_price,
    _infer_brand_from_title,
    _is_generic_brand_name,
    _label_float,
    _label_share,
    _looks_like_raw_asin_label,
    _normalize_custom_offer_cards,
    _normalize_offers,
    offer_payload_selects_custom_cards,
    offers_include_trial,
    _preferred_brand_name,
    _preferred_target_title,
    _resolve_target_price_label,
    _slugify,
    _target_reference_label,
    _title_token_set,
    _titleize_slug,
    clean_strategy_brand,
    deck_slug_with_timestamp,
    extract_short_product_name,
    scrub_scraped_page_chrome,
    strategy_deck_title,
    looks_like_site_title,
    price_label_is_placeholder,
    strip_pack_text,
    strip_site_title_noise,
    usable_product_title,
    usable_short_name,
    _trim_text,
)
from sales_support_agent.services.deck.parsing import (  # noqa: F401
    _parse_target_product_input,
)
from sales_support_agent.services.deck.rendering import (  # noqa: F401
    _product_to_gallery_item,
    _render_action_item,
    _estimated_sessions,
    _render_cerebro_rank_summary,
    _render_competitor_landscape_table,
    _render_distribution_card,
    _render_emphasis_list_item,
    _render_gallery_card,
    _render_help_badge,
    _render_hero_media,
    listing_image_marker,
    _render_keyword_table,
    _render_metric_card,
    _render_niche_summary_row,
    _render_offer_card,
    _render_offering_tabs,
    _render_recommendation_item,
    render_visual_proof_panel,
    _render_revenue_bar,
    _render_signal_list,
    _render_target_comparison_table,
    _render_word_frequency_bubbles,
)


# ---------------------------------------------------------------------------
# Sanity check: detect when the uploaded CSVs reference a different niche
# than the target product. Surfaces as a warning on the deck so a sales
# audit catches the mismatch before sending to a prospect.
# (Audit follow-up — direct ask after reviewing the Waiu Bottles deck.)
# ---------------------------------------------------------------------------

_NICHE_OVERLAP_THRESHOLD = 0.30  # need 30%+ token overlap to consider niches aligned


def market_is_xray_sample(payload: dict[str, Any], xray_report: Any) -> bool:
    """True when market revenue and units come from an uploaded Xray export.

    Rainforest digital-shelf reports set ``market_figures_source`` to
    ``rainforest`` and also carry a discovery query. An uploaded Helium 10
    Xray is a finite listing sample.
    """
    source = str((payload or {}).get("market_figures_source") or "").strip()
    if source == "xray_sample":
        return True
    if source in {"rainforest", "none"}:
        return False
    products = getattr(xray_report, "products", None)
    discovery = str(getattr(xray_report, "discovery_query", "") or "").strip()
    return bool(products) and not discovery


def market_listing_count(xray_report: Any) -> int:
    """Listings behind the market totals. Prefers the parsed export count."""
    count = int(getattr(xray_report, "search_results_count", 0) or 0)
    if count > 0:
        return count
    return len(getattr(xray_report, "products", []) or [])


def market_units_caption(*, listing_count: int, xray_sample: bool) -> str:
    """Caption under the executive units tile.

    An uploaded Helium 10 Xray total is an N-listing sample, not the
    whole category's monthly unit volume.
    """
    if xray_sample and listing_count > 0:
        return f"{int(listing_count)}-listing Xray sample"
    return "monthly · category-wide"


def market_sample_note(*, listing_count: int, xray_sample: bool) -> str:
    """Visible market-section label for an Xray sample."""
    if not xray_sample or listing_count <= 0:
        return ""
    return (
        f"{int(listing_count)}-listing Xray sample. "
        "Revenue and unit figures are this Helium 10 export, not the whole category."
    )


def _estimate_target_units(*, target_row, hero_product) -> int:
    """PR39: best-available estimate of target listing's monthly unit sales.

    Order of fallback:
      1. `target_row.units_sold` from Xray (most accurate when present)
      2. BSR-based estimate (75,000 / rank rule of thumb) — works when
         the Xray captured a BSR but no units, or when the live page
         scrape returned a BSR
      3. 0 (deck still renders; growth plan section will show this as
         "starting point unknown" if the user opted into it)

    Why this matters: when units_sold is None, the growth-plan math
    computes `current_sessions = 0 / cvr = 0`, which makes the entire
    "today → goal" ramp render as 0 → goal_sessions in 4 phases. That
    misleads buyers — we DO have BSR for almost every target, and a
    BSR-based estimate is far better than zero.
    """
    if target_row is not None and target_row.units_sold:
        try:
            return max(0, int(round(target_row.units_sold)))
        except (TypeError, ValueError):
            pass
    # Try BSR — first the matched Xray row (most reliable), then the
    # live-scrape hero product.
    candidate_bsrs: list[float | None] = []
    if target_row is not None:
        candidate_bsrs.append(getattr(target_row, "bsr", None))
    if hero_product is not None:
        candidate_bsrs.append(getattr(hero_product, "bsr", None))
    for bsr in candidate_bsrs:
        if bsr is None:
            continue
        try:
            rank = float(bsr)
        except (TypeError, ValueError):
            continue
        if rank <= 0:
            continue
        # 75,000 / BSR is the rule-of-thumb estimate Helium 10 / JungleScout
        # publish for the supplements category. It gets noisy at very low
        # BSRs (rank 1 → 75k units) so cap at 50,000 monthly units.
        return min(50_000, max(1, int(round(75_000.0 / rank))))
    return 0


def _name_the_category(lines: list[str], category: str) -> list[str]:
    """Replace the placeholder phrase "this category" with the real label."""

    label = re.sub(r"\s+", " ", str(category or "")).strip() or "the category"
    return [
        re.sub(r"\bthis category\b", label, str(line), flags=re.IGNORECASE)
        for line in lines
    ]


def _niche_overlap(reference: set[str], other: set[str], *, against_other: bool) -> float:
    """Share of the reference found in the upload, or the reverse.

    ``against_other`` scores the upload's tokens that appear in the reference.
    A long description then cannot shrink the ratio by adding unrelated words.
    """

    if not other:
        return 1.0
    shared = len(reference & other)
    base = other if against_other else reference
    return shared / max(len(base), 1)


def _detect_niche_mismatch(
    *,
    target_title: str,
    keyword_report: Any,
    cerebro_report: Any,
    xray_report: Any,
    against_upload: bool = False,
) -> str:
    """Return a warning string if the keyword/cerebro CSVs reference a different
    niche than the target product. Empty string when datasets look aligned."""
    target_tokens = _title_token_set(target_title)
    if not target_tokens:
        return ""

    keyword_tokens: set[str] = set()
    if keyword_report and getattr(keyword_report, "keywords", None):
        for kw in keyword_report.keywords[:10]:
            keyword_tokens |= _title_token_set(getattr(kw, "phrase", ""))
    if cerebro_report and getattr(cerebro_report, "keywords", None):
        for kw in cerebro_report.keywords[:10]:
            keyword_tokens |= _title_token_set(getattr(kw, "phrase", ""))

    xray_tokens: set[str] = set()
    if xray_report and getattr(xray_report, "products", None):
        for product in xray_report.products[:10]:
            xray_tokens |= _title_token_set(getattr(product, "title", ""))

    issues: list[str] = []
    if keyword_tokens and _niche_overlap(target_tokens, keyword_tokens, against_other=against_upload) < _NICHE_OVERLAP_THRESHOLD:
        issues.append("keyword CSV")
    if xray_tokens and _niche_overlap(target_tokens, xray_tokens, against_other=against_upload) < _NICHE_OVERLAP_THRESHOLD:
        issues.append("Xray CSV")

    if not issues:
        return ""
    return (
        "Heads up — the target product and the "
        + " + ".join(issues)
        + " appear to reference different niches (token overlap below 30%). "
        + "Verify you uploaded the right datasets before sharing this deck."
    )


def _select_target_xray_row(report: Helium10XrayReport, *, asin: str) -> tuple[XrayProduct | None, str]:
    """Choose the prospect row from an uploaded target Xray.

    A one-row export is the prospect. A multi-row file uploaded in the
    target slot (parent plus children, or a category export) must use the
    row whose ASIN matches ``target_product_input``. The first row is not
    a safe default: run 3829 treated the first row, MONTALE, as Habibi.
    When the operator named an ASIN and it is not in the file, no row is
    used, so a competitor cannot become the prospect.
    """
    products = list(report.products)
    if not products:
        return None, ""
    if len(products) == 1:
        return products[0], ""
    normalized = str(asin or "").strip()
    if normalized:
        match = report.find_by_asin(normalized)
        if match is not None:
            return match, ""
        return None, (
            "Target Xray has multiple rows and none match the target ASIN, "
            "so no row was used as the prospect."
        )
    return products[0], ""


def _deck_short_name(*, title: str, brand: str, explicit_brand: str) -> str:
    """Variant token for the deck title and slug.

    An operator-supplied brand replaces a scraped title fragment. Habibi NY
    was rendering as ``H HABIBI White x anata`` because the homepage title's
    first tokens became the brand and the short name. When the supplied
    brand is not the start of that scraped title, drop the short name.
    """
    short_name = extract_short_product_name(title=title, brand=brand)
    supplied = str(explicit_brand or "").strip()
    if not supplied:
        return short_name
    title_clean = _clean_listing_title(title or "")
    if title_clean.lower().startswith(supplied.lower()):
        return short_name
    return ""


def _presence_category_terms(
    *,
    category_label: str,
    operator_label: str,
    niche_keyword: str,
    categories: list[str],
    keywords: list[str],
    word_frequency: list[str],
) -> list[str]:
    """Category and keyword phrases the Amazon presence check can overlap."""

    terms: list[str] = []
    for value in (category_label, operator_label, niche_keyword, *categories, *keywords[:40], *word_frequency[:40]):
        text = str(value or "").strip()
        if text and text not in terms:
            terms.append(text)
    return terms


def _presence_product_terms(
    *,
    title: str,
    description: str,
    product_type: str,
    tags: tuple[str, ...] | list[str],
) -> list[str]:
    """Product language from the brand website, not from Amazon."""

    terms: list[str] = []
    for value in (title, description, product_type, " ".join(str(tag) for tag in tags if str(tag).strip())):
        text = str(value or "").strip()
        if text and text not in terms:
            terms.append(text)
    return terms


class DeckGenerationService:
    def __init__(
        self,
        settings: Settings,
        session: Session,
        *,
        amazon_client: AmazonSpApiClient | None = None,
    ):
        self.settings = settings
        self.session = session
        self.amazon_client = amazon_client or AmazonSpApiClient(settings)
        self.audit = AuditService(session)
        self.product_research = ProductResearchService(
            amazon_client=self.amazon_client,
        )

    def list_recent_runs(self, *, limit: int = 5) -> list[dict[str, Any]]:
        runs = list(
            self.session.execute(
                select(AutomationRun)
                .where(AutomationRun.run_type == "deck_generation")
                .order_by(AutomationRun.started_at.desc())
                .limit(limit)
            ).scalars()
        )
        return [self._run_summary(run) for run in runs]

    def generate_deck(
        self,
        *,
        competitor_xray_csv_bytes: bytes | None = None,
        competitor_xray_filename: str = "",
        competitor_xray_csv_payloads: list[tuple[str, bytes]] | None = None,
        target_xray_csv_bytes: bytes | None = None,
        target_xray_filename: str = "",
        keyword_xray_csv_bytes: bytes | None = None,
        keyword_xray_filename: str = "",
        keyword_xray_csv_payloads: list[tuple[str, bytes]] | None = None,
        cerebro_csv_bytes: bytes | None = None,
        cerebro_filename: str = "",
        word_frequency_csv_bytes: bytes | None = None,
        word_frequency_filename: str = "",
        target_product_input: str = "",
        channels: list[str] | None = None,
        creative_mockup_url: str = "",
        case_study_url: str = "",
        offers: list[str] | None = None,
        offer_payload_json: str = "",
        include_recommended_plan: bool = True,
        growth_plan_inputs: dict[str, Any] | None = None,
        category_label: str = "",
        trigger: str = "admin_dashboard",
        rainforest_asin: str = "",
        template_version: str = "",
        brand_website: str = "",
        brand_name: str = "",
        target_price: str = "",
    ) -> DeckGenerationResult:
        from sales_support_agent.services.deck.intelligence_v2 import normalize_template_version

        effective_template_version = normalize_template_version(template_version)
        effective_target_input = target_product_input.strip()
        competitor_payloads = [
            (filename, content)
            for filename, content in (competitor_xray_csv_payloads or [])
            if content
        ]
        if not competitor_payloads and competitor_xray_csv_bytes is not None:
            competitor_payloads = [(competitor_xray_filename or "competitors.csv", competitor_xray_csv_bytes)]
        keyword_payloads = [
            (filename, content)
            for filename, content in (keyword_xray_csv_payloads or [])
            if content
        ]
        if not keyword_payloads and keyword_xray_csv_bytes is not None:
            keyword_payloads = [(keyword_xray_filename or "keywords.csv", keyword_xray_csv_bytes)]
        enabled_channels = list(DEFAULT_SERVICE_TABS)
        enabled_offers = _normalize_offers(offers or [])
        offer_cards = _normalize_custom_offer_cards(offer_payload_json=offer_payload_json, offers=enabled_offers)
        effective_rainforest_asin = rainforest_asin.strip()
        run = self.audit.start_run(
            "deck_generation",
            trigger=trigger,
            metadata={
                "generation_mode": "digital_shelf" if effective_rainforest_asin else "amazon_first_html",
                "target_product_input": effective_target_input,
                "rainforest_asin": effective_rainforest_asin,
                "competitor_xray_filename": ", ".join(filename for filename, _ in competitor_payloads),
                "keyword_xray_filename": ", ".join(filename for filename, _ in keyword_payloads),
                "cerebro_filename": cerebro_filename.strip(),
                "word_frequency_filename": word_frequency_filename.strip(),
                "channels": enabled_channels,
                "creative_mockup_url": creative_mockup_url.strip(),
                "case_study_url": case_study_url.strip(),
                "offers": [str(card.get("title", "")).strip() for card in offer_cards],
                "include_recommended_plan": bool(include_recommended_plan),
                "template_version": effective_template_version,
                "requested_channels": [str(c) for c in (channels or [])],
                "category_label": category_label.strip(),
                "brand_website": brand_website.strip(),
                "brand_name": brand_name.strip(),
                "target_price": target_price.strip(),
            },
        )
        try:
            dataset = self._build_amazon_first_dataset(
                target_product_input=effective_target_input,
                competitor_xray_csv_payloads=competitor_payloads,
                target_xray_csv_bytes=target_xray_csv_bytes,
                keyword_xray_csv_payloads=keyword_payloads,
                cerebro_csv_bytes=cerebro_csv_bytes,
                word_frequency_csv_bytes=word_frequency_csv_bytes,
                channels=enabled_channels,
                creative_mockup_url=creative_mockup_url.strip(),
                case_study_url=case_study_url.strip(),
                offers=enabled_offers,
                offer_cards=offer_cards,
                include_recommended_plan=bool(include_recommended_plan),
                growth_plan_inputs=growth_plan_inputs,
                category_label=category_label.strip(),
                rainforest_asin=effective_rainforest_asin,
                brand_name=brand_name.strip(),
                target_price=target_price.strip(),
            )
            dataset.deck_payload["template_version"] = effective_template_version
            dataset.deck_payload["offer_includes_trial"] = offers_include_trial(
                offer_cards,
                custom_payload=offer_payload_selects_custom_cards(offer_payload_json),
            )
            if effective_rainforest_asin:
                dataset.deck_payload["market_figures_source"] = "rainforest"
            elif competitor_payloads:
                dataset.deck_payload["market_figures_source"] = "xray_sample"
            else:
                dataset.deck_payload["market_figures_source"] = "none"
            dataset.deck_payload["requested_channels"] = [
                str(c).strip() for c in (channels or []) if str(c).strip()
            ]
            if effective_template_version == "intelligence_v2":
                dataset.deck_payload["link_check"] = self._verify_brand_links(brand_website)
            title = str(dataset.deck_payload.get("deck_title") or self._build_design_title(title_hint=effective_target_input)).strip()
            result = self._generate_html_deck(
                run=run,
                title=title,
                dataset=dataset,
                warnings=list(dataset.warnings),
            )
            self.audit.finish_run(
                run,
                status="success",
                summary={
                    "status": "success",
                    "message": result.message,
                    "output_type": result.output_type,
                    "design_id": result.design_id,
                    "design_title": result.design_title,
                    "edit_url": result.edit_url,
                    "view_url": result.view_url,
                    "warnings": result.warnings,
                    "sales_row_count": result.sales_row_count,
                    "competitor_row_count": result.competitor_row_count,
                    "template_fields": result.template_fields,
                    **{
                        # Forward the persisted snapshot fields from
                        # _generate_html_deck so the audit summary mirrors
                        # what's on the AutomationRun row.
                        key: (run.summary_json or {}).get(key, default)
                        for key, default in (
                            ("export_token", ""),
                            ("deck_html", ""),
                            ("deck_slug", ""),
                            ("target_product_identifier", ""),
                            ("channels", []),
                            ("view_count", 0),
                            ("first_viewed_at", ""),
                            ("last_viewed_at", ""),
                            ("story_markdown", ""),
                            ("share_preview", {}),
                            ("deck_evidence_version", 1),
                            ("evidence_status", "ready"),
                            ("market_evidence_sufficient", True),
                            ("market_evidence_reason", ""),
                            ("discovery_query", ""),
                            ("comparison_audit", []),
                            ("template_version", "agency_v1"),
                            ("content_gate_passed", True),
                            ("content_gate_findings", []),
                            ("market_mode", "amazon"),
                            ("amazon_presence", ""),
                            ("amazon_listings", []),
                        )
                    },
                },
            )
            return result
        except Exception as exc:
            self.audit.finish_run(
                run,
                status="failed",
                summary={
                    "status": "failed",
                    "message": str(exc),
                },
            )
            raise

    # Overridable in tests; the default fetches public pages only.
    link_fetcher = None

    def _lookup_amazon_presence(
        self,
        *,
        brand: str,
        domain: str,
        source_type: str,
        attached_asin: str,
        category_terms: list[str] | tuple[str, ...] = (),
        product_terms: list[str] | tuple[str, ...] = (),
    ):
        """Confirm Amazon presence before any deck claims the brand is absent.

        An attached ASIN is already on Amazon. A website with no ASIN is
        searched. Tests can set ``amazon_lookup`` to skip the network.
        """

        from sales_support_agent.services.deck.amazon_presence import (
            AmazonPresence,
            attached_presence,
            lookup_brand_on_amazon,
            unknown_presence,
        )

        if source_type == "amazon" or str(attached_asin or "").strip():
            return attached_presence(attached_asin)
        lookup = getattr(self, "amazon_lookup", None)
        if lookup is None:
            return lookup_brand_on_amazon(
                brand,
                domain=domain,
                category_terms=category_terms,
                product_terms=product_terms,
            )
        try:
            found = lookup(
                brand,
                domain=domain,
                category_terms=category_terms,
                product_terms=product_terms,
            )
        except TypeError:
            try:
                found = lookup(brand, domain=domain)
            except TypeError:
                found = lookup(brand)
        if isinstance(found, AmazonPresence):
            return found
        return unknown_presence("error", "Amazon lookup returned an unexpected result.")

    def _verify_brand_links(self, brand_website: str) -> dict[str, Any]:
        """Website and Amazon links, using the call-prep verification.

        Nothing counts as verified unless this process opened it. Without a
        website there is nothing to verify, so both read "not verified".
        """

        raw = (brand_website or "").strip()
        domain = re.sub(r"^https?://", "", raw, flags=re.I).split("/")[0].strip().lower()
        if not domain:
            return {"website": {"verified": False, "url": ""}, "amazon": {"verified": False, "urls": []}}
        from sales_support_agent.services.sales.call_script.prep import fetch_public, verify_links

        try:
            return verify_links(domain, fetch=self.link_fetcher or fetch_public)
        except Exception:  # pragma: no cover - verification must never block a deck
            return {"website": {"verified": False, "url": ""}, "amazon": {"verified": False, "urls": []}}

    def _build_design_title(self, *, title_hint: str) -> str:
        cleaned = re.sub(r"\s+", " ", title_hint or "").strip()
        if cleaned:
            return f"Anata Sales Deck | {cleaned}"[:255]
        return f"Anata Sales Deck | {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}"[:255]

    def _generate_html_deck(
        self,
        *,
        run: AutomationRun,
        title: str,
        dataset: DeckDataset,
        warnings: list[str],
    ) -> DeckGenerationResult:
        export_token = secrets.token_urlsafe(18)
        # PR49: slug = `{brand}-{short_name}-x-anata-strategy-deck-{YYYY-MM-DD-HHMM}`.
        # Strategic intent reads first, timestamp at the end disambiguates
        # multiple decks generated for the same brand/SKU on the same day.
        # Falls back to the legacy slug-from-title path for back-compat with
        # any caller that bypasses the dataset builder.
        target_payload = dataset.deck_payload.get("target", {}) or {}
        _brand_for_slug = str(target_payload.get("brand_name") or target_payload.get("brand") or "").strip()
        _short_for_slug = str(dataset.deck_payload.get("deck_short_name") or "").strip()
        if _brand_for_slug:
            deck_slug = deck_slug_with_timestamp(brand=_brand_for_slug, short_name=_short_for_slug)
        else:
            deck_slug = _slugify(title) or f"deck-{run.id}"
        view_url = self._build_export_url(run_id=run.id, deck_slug=deck_slug, token=export_token)
        preview_image_url = f"{view_url.rstrip('/')}/preview.png"
        share_preview = self._build_share_preview_metadata(
            title=title,
            dataset=dataset,
            public_url=view_url,
            preview_image_url=preview_image_url,
        )
        template_version = str(dataset.deck_payload.get("template_version") or "agency_v1")
        if template_version == "intelligence_v2":
            from sales_support_agent.services.deck.intelligence_v2 import render_intelligence_v2_deck

            html_content = render_intelligence_v2_deck(
                payload=dataset.deck_payload,
                title=title,
                settings=self.settings,
                generated_on=datetime.now(timezone.utc).date(),
                monogram_html=self._load_brand_asset("assets/monogram.png"),
                favicon_link=load_brand_favicon_link(self.settings),
                public_url=view_url,
                preview_image_url=preview_image_url,
                share_preview=share_preview,
                link_check=dataset.deck_payload.get("link_check"),
            )
        else:
            html_content = self._render_html_deck(
                title=title,
                dataset=dataset,
                warnings=warnings,
                public_url=view_url,
                preview_image_url=preview_image_url,
                share_preview=share_preview,
            )
        target = dataset.deck_payload.get("target", {})
        target_identifier = str(target.get("asin") or target.get("source_url") or "").strip()

        # Build the Story markdown companion (text-based deck for sales calls).
        # Persisted alongside the HTML so the Story routes can serve it without
        # re-running the dataset pipeline.
        try:
            from sales_support_agent.services.deck.growth_plan import GrowthPlan
            from sales_support_agent.services.deck.story import build_story_markdown

            _growth_plan_obj = dataset.deck_payload.get("growth_plan")
            _plan_for_story = (
                _growth_plan_obj if isinstance(_growth_plan_obj, GrowthPlan) else None
            )
            _target_aov_for_story = float(getattr(self, "_growth_plan_aov", 0.0) or 0.0)
            if _target_aov_for_story <= 0:
                _price_str = str(target.get("price") or "")
                try:
                    _target_aov_for_story = float(re.sub(r"[^0-9.]", "", _price_str) or 0)
                except ValueError:
                    _target_aov_for_story = 0.0
            story_markdown = build_story_markdown(
                payload=dataset.deck_payload,
                plan=_plan_for_story,
                target_brand=str(target.get("brand_name") or "the prospect"),
                target_aov=_target_aov_for_story,
            )
        except Exception as _story_exc:  # pragma: no cover - defensive only
            # Story is a nice-to-have; never block deck creation.
            import logging
            logging.getLogger(__name__).warning(
                "Story markdown generation failed: %s", _story_exc, exc_info=True
            )
            story_markdown = ""

        html_content = scrub_scraped_page_chrome(scrub_dash_copy(html_content))
        story_markdown = scrub_scraped_page_chrome(scrub_dash_copy(story_markdown))
        presence_status = str(dataset.deck_payload.get("amazon_presence") or "")
        gate_findings = tuple(assess_deck_content(html_content, amazon_presence=presence_status))
        dataset.deck_payload["content_gate_passed"] = not gate_findings
        dataset.deck_payload["content_gate_findings"] = list(gate_findings)
        if gate_findings:
            warnings.append("Content gate failed: " + "; ".join(gate_findings))

        # If this run already has view-tracking state (e.g. an admin-triggered
        # re-render of an existing run), preserve it. On first generation the
        # snapshot is empty, so the values default to zero / empty string.
        prior = dict(run.summary_json or {})
        prior_view_count = int(prior.get("view_count", 0) or 0)
        prior_first_viewed_at = str(prior.get("first_viewed_at", "") or "")
        prior_last_viewed_at = str(prior.get("last_viewed_at", "") or "")

        run.summary_json = {
            "status": "success",
            "message": "Deck generated successfully as an HTML report.",
            "output_type": "html",
            "design_id": f"html-deck-{run.id}",
            "design_title": title,
            "edit_url": view_url,
            "view_url": view_url,
            "warnings": warnings,
            "sales_row_count": dataset.sales_row_count,
            "competitor_row_count": dataset.competitor_row_count,
            "template_fields": 0,
            "export_token": export_token,
            "deck_html": html_content,
            "deck_slug": deck_slug,
            "target_product_identifier": target_identifier,
            "channels": list(dataset.deck_payload.get("channels", [])),
            "view_count": prior_view_count,
            "first_viewed_at": prior_first_viewed_at,
            "last_viewed_at": prior_last_viewed_at,
            "story_markdown": story_markdown,
            "share_preview": share_preview,
            "renderer_version": PUBLIC_REPORT_DESIGN_VERSION,
            "template_version": template_version,
            "deck_evidence_version": int(dataset.deck_payload.get("deck_evidence_version", 1) or 1),
            "evidence_status": str(dataset.deck_payload.get("evidence_status", "ready") or "ready"),
            "market_evidence_sufficient": bool(dataset.deck_payload.get("market_evidence_sufficient", True)),
            "market_evidence_reason": str(dataset.deck_payload.get("market_evidence_reason", "") or ""),
            "discovery_query": str(dataset.deck_payload.get("discovery_query", "") or ""),
            "comparison_audit": list(dataset.deck_payload.get("comparison_audit", []) or []),
            "qualified_count": dataset.deck_payload.get("qualified_count"),
            "candidate_count": dataset.deck_payload.get("candidate_count"),
            "median_relevance": dataset.deck_payload.get("median_relevance"),
            "content_gate_passed": bool(dataset.deck_payload.get("content_gate_passed", True)),
            "content_gate_findings": list(dataset.deck_payload.get("content_gate_findings") or []),
            "market_mode": str(dataset.deck_payload.get("market_mode") or "amazon"),
            "amazon_presence": presence_status,
            "amazon_listings": list(dataset.deck_payload.get("amazon_listings") or []),
        }
        self.session.add(run)
        self.session.flush()
        gate_findings = tuple(dataset.deck_payload.get("content_gate_findings") or [])
        return DeckGenerationResult(
            run_id=run.id,
            status="success",
            message="Deck generated successfully as an HTML report.",
            output_type="html",
            design_id=f"html-deck-{run.id}",
            design_title=title,
            edit_url=view_url,
            view_url=view_url,
            warnings=warnings,
            sales_row_count=dataset.sales_row_count,
            competitor_row_count=dataset.competitor_row_count,
            template_fields=0,
            evidence_status=str(dataset.deck_payload.get("evidence_status", "ready") or "ready"),
            market_evidence_sufficient=bool(dataset.deck_payload.get("market_evidence_sufficient", True)),
            market_evidence_reason=str(dataset.deck_payload.get("market_evidence_reason", "") or ""),
            content_gate_passed=bool(dataset.deck_payload.get("content_gate_passed", True)),
            content_gate_findings=gate_findings,
            market_mode=str(dataset.deck_payload.get("market_mode") or "amazon"),
            amazon_presence=presence_status,
            amazon_listings=tuple(dataset.deck_payload.get("amazon_listings") or ()),
        )

    def _build_amazon_first_dataset(
        self,
        *,
        target_product_input: str,
        competitor_xray_csv_payloads: list[tuple[str, bytes]],
        target_xray_csv_bytes: bytes | None,
        keyword_xray_csv_payloads: list[tuple[str, bytes]],
        cerebro_csv_bytes: bytes | None,
        word_frequency_csv_bytes: bytes | None,
        channels: list[str],
        creative_mockup_url: str,
        case_study_url: str,
        offers: list[str],
        offer_cards: list[dict[str, str]],
        include_recommended_plan: bool,
        growth_plan_inputs: dict[str, Any] | None = None,
        category_label: str = "",
        rainforest_asin: str = "",
        brand_name: str = "",
        target_price: str = "",
    ) -> DeckDataset:
        # ------------------------------------------------------------------
        # Digital Shelf path: build xray_report from Rainforest API instead
        # of a manually uploaded Helium 10 CSV.
        # ------------------------------------------------------------------
        rainforest_target_raw: dict[str, Any] | None = None
        market_mode = "amazon"
        if rainforest_asin:
            from sales_support_agent.services.rainforest import RainforestClient
            rf = RainforestClient()
            xray_report, rainforest_target_raw = rf.build_xray_report(
                rainforest_asin,
                category_label=category_label.strip(),
            )
            # If no explicit target_product_input supplied, use the ASIN
            if not target_product_input.strip():
                from sales_support_agent.services.rainforest import _normalize_asin
                target_product_input = _normalize_asin(rainforest_asin) or rainforest_asin
            # Default the user-facing category label to the target's real
            # Amazon BSR subcategory when the AE left it blank, so the deck
            # headline reads e.g. "Chewing Gum" instead of "this category".
            if not category_label.strip() and rainforest_target_raw:
                _ranks = (rainforest_target_raw.get("product") or {}).get("bestsellers_rank") or []
                for _entry in reversed(_ranks):  # deepest (most specific) first
                    _name = str(_entry.get("category") or "").strip()
                    if _name:
                        category_label = _name
                        break
        else:
            # ------------------------------------------------------------------
            # Manual CSV path (original flow)
            # ------------------------------------------------------------------
            parsed_target = _parse_target_product_input(target_product_input)
            if parsed_target["source_type"] not in {"amazon", "website"}:
                raise RuntimeError("Target product must be an Amazon ASIN/URL or a product website URL.")

            is_dtc_target = parsed_target["source_type"] == "website"
            if not competitor_xray_csv_payloads:
                if is_dtc_target:
                    market_mode = "dtc"
                if not is_dtc_target:
                    raise RuntimeError("Competitor Xray CSV is required.")
                from sales_support_agent.services.helium10 import empty_xray_report
                xray_report = empty_xray_report(
                    warning=(
                        "No Helium 10 Xray competitor CSV supplied. Running in "
                        "DTC mode with target-only data. Upload an Xray CSV later "
                        "to add the market summary and competitor landscape."
                    )
                )
            else:
                xray_report = parse_xray_csvs([content for _, content in competitor_xray_csv_payloads])
        xray_report = normalize_market_evidence(xray_report)

        parsed_target = _parse_target_product_input(target_product_input)

        # When the user uploads a separate Target Xray CSV (single-row export
        # of just the prospect listing), parse it and use that row as the
        # canonical target. Solves the failure mode where the prospect's
        # ASIN isn't in the page-one competitor set, SP-API enrichment
        # isn't configured, and every target metric ends up "Unavailable".
        target_xray_row = None
        target_xray_warnings: list[str] = []
        explicit_brand = str(brand_name or "").strip()
        if target_xray_csv_bytes:
            try:
                target_xray_report = parse_xray_csvs([target_xray_csv_bytes])
                target_xray_row, selection_warning = _select_target_xray_row(
                    target_xray_report,
                    asin=parsed_target.get("asin", ""),
                )
                if selection_warning:
                    target_xray_warnings.append(selection_warning)
            except RuntimeError as exc:
                # Surface as a warning so the deck still renders.
                target_xray_warnings.append(str(exc))

        keyword_report = parse_keyword_csvs([content for _, content in keyword_xray_csv_payloads])
        try:
            cerebro_report = parse_cerebro_csv(cerebro_csv_bytes)
        except RuntimeError as exc:
            warnings = [str(exc)]
            cerebro_report = None
        else:
            warnings = []
        try:
            word_frequency_report = parse_word_frequency_csv(word_frequency_csv_bytes)
        except RuntimeError as exc:
            warnings.append(str(exc))
            word_frequency_report = None
        hero_product = self.product_research.enrich_target_product(parsed_target)
        warnings = [*warnings, *target_xray_warnings, *xray_report.warnings, *hero_product.warnings]
        if str(target_price or "").strip() and not _format_operator_price(target_price):
            warnings.append("target_price was not a positive number and was ignored.")
        if keyword_report:
            warnings.extend(keyword_report.warnings)
        if cerebro_report:
            warnings.extend(cerebro_report.warnings)
        if word_frequency_report:
            warnings.extend(word_frequency_report.warnings)

        # Audit follow-up: CSV-niche-mismatch sanity check.
        # If the target product title and the keyword/cerebro CSVs reference
        # totally different niches (low token overlap), surface a warning so
        # the deck doesn't silently glue mismatched datasets together (as
        # happened with the Waiu Bottles deck — breast milk cooler target
        # paired with hair-care keywords and a dog-food category).
        verified_target_asin = (parsed_target["asin"] or hero_product.asin).strip()
        # A website with no ASIN is not proof the brand is off Amazon.
        # Amazon presence is resolved later by search. Still do not score the
        # competitor export against the homepage title: a fuzzy hit would
        # narrate a competitor as the prospect.
        launch_source = parsed_target["source_type"] == "website"
        target_match = _find_target_row(
            xray_report,
            asin="" if launch_source else verified_target_asin,
            candidate_asin="" if launch_source else hero_product.candidate_asin,
            source_url=hero_product.source_url or parsed_target["source_url"],
            title=hero_product.title or parsed_target["product_name"],
            brand_name=explicit_brand or hero_product.brand_name or parsed_target.get("brand_name", ""),
            allow_fuzzy=not launch_source,
        )
        target_row = target_match.product
        # If the user uploaded a separate Target Xray CSV, that row wins —
        # it's the most authoritative single-row export of the target's H10
        # data and supersedes whatever fuzzy match we got out of the
        # competitor set.
        if target_xray_row is not None:
            target_row = target_xray_row
        resolved_target_asin = (
            verified_target_asin
            or (target_row.asin if target_row else "")
        ).strip()
        primary_competitors = unique_listings(
            product
            for product in xray_report.products
            if (not resolved_target_asin or product.asin.upper() != resolved_target_asin.upper())
            and (not target_row or product.asin.upper() != target_row.asin.upper())
        )[:10]
        if not xray_report.market_evidence_sufficient:
            # Keep candidates in comparison_audit for operator recovery, but
            # do not let a thin/invalid set influence client-facing advice.
            primary_competitors = []
        market_cards = _build_market_metric_cards(xray_report, keyword_report)
        keyword_cards = _build_keyword_metric_cards(keyword_report)
        # Cerebro rank cards are attached after the Amazon presence lookup,
        # once the final target ASIN is known.

        # PR47: derive niche_keyword (technical / search-volume references)
        # and the broad `category_label` (user-facing title + section headers)
        # BEFORE building search insights, so the relevance filter can use
        # category_label to drop off-category keywords like "protein powder"
        # / "creatine" from the "missing title keywords" list on a fat-burner
        # listing. niche_keyword stays as the literal seed term.
        _seed_phrases = (
            [k.phrase for k in cerebro_report.keywords]
            if cerebro_report and cerebro_report.keywords
            else (
                [k.phrase for k in keyword_report.keywords]
                if keyword_report and keyword_report.keywords
                else []
            )
        )
        # Skip top-volume phrases that share no word with the listing (run
        # 1607 labelled a car air freshener "2014 gmc sierra 1500 accessories").
        # Then prefer the most niche-specific phrase among the top-volume ones
        # ("beaded earrings for women" over "earrings for women").
        _seed_reference = " ".join(
            str(part) for part in (getattr(hero_product, "title", ""), category_label) if part
        )
        _niche_keyword_raw = pick_niche_keyword(_seed_phrases, reference_text=_seed_reference)
        _competitor_brands = {
            (p.brand or "").strip()
            for p in xray_report.products
            if (p.brand or "").strip()
        }
        _all_keyword_phrases: list[str] = []
        if cerebro_report and cerebro_report.keywords:
            _all_keyword_phrases.extend(k.phrase for k in cerebro_report.keywords)
        if keyword_report and keyword_report.keywords:
            _all_keyword_phrases.extend(k.phrase for k in keyword_report.keywords)
        resolved_category_label = resolve_category_label(
            user_input=category_label or "",
            niche_keyword=_niche_keyword_raw,
            competitor_brands=_competitor_brands,
            keyword_phrases=_all_keyword_phrases,
        )

        _niche_brand = " ".join(
            part
            for part in (
                explicit_brand,
                hero_product.brand_name,
                parsed_target.get("brand_name", ""),
            )
            if str(part or "").strip()
        )
        _niche_domain = hero_product.source_url or parsed_target.get("source_url", "")
        search_insights = _build_search_insights(
            title=hero_product.title or parsed_target["product_name"],
            description=hero_product.description,
            keyword_report=keyword_report,
            cerebro_report=cerebro_report,
            word_frequency_report=word_frequency_report,
            category_label=resolved_category_label,
            brand_name=_niche_brand,
            domain=_niche_domain,
        )
        target_title = _preferred_target_title(
            hero_product.title,
            target_row.title if target_row else "",
            parsed_target["product_name"],
            parsed_target["asin"],
        )
        if launch_source:
            target_title = strip_site_title_noise(
                target_title,
                brand=explicit_brand or hero_product.brand_name or parsed_target.get("brand_name", ""),
            )
        if explicit_brand:
            target_brand = explicit_brand
        else:
            target_brand = _preferred_brand_name(
                hero_product.brand_name,
                target_row.brand if target_row else "",
                parsed_target.get("brand_name", ""),
            )
        display_title = _clean_listing_title(target_title)
        if launch_source:
            display_title = usable_product_title(display_title, brand=explicit_brand or target_brand)
        if _looks_like_raw_asin_label(display_title):
            fallback_phrase = keyword_report.keywords[0].phrase if keyword_report and keyword_report.keywords else ""
            if fallback_phrase:
                display_title = f"{_titleize_slug(fallback_phrase)} product"
            elif not _is_generic_brand_name(target_brand):
                display_title = f"{target_brand} product"
            else:
                display_title = "Target product"
        if not explicit_brand and _is_generic_brand_name(target_brand):
            inferred_brand = _infer_brand_from_title(display_title)
            if inferred_brand:
                target_brand = inferred_brand
        target_brand = clean_strategy_brand(target_brand) or target_brand
        short_name = _deck_short_name(
            title=display_title or target_title,
            brand=target_brand,
            explicit_brand=explicit_brand,
        )
        if launch_source and short_name.lower() in {"home", "shop", "store", "welcome", "official", "site", "homepage", "home page", "contact", "contact us"}:
            short_name = ""
        short_name = usable_short_name(target_brand, short_name)
        display_title = scrub_scraped_page_chrome(display_title)
        # A homepage title such as "Home - Babaco Alarm Systems" does not
        # describe the niche. An operator-typed category replaces it.
        # resolved_category_label is not that override: with no operator
        # label it is inferred from the keyword file, and comparing the
        # file to itself would hide a mismatched upload.
        operator_category = str(category_label or "").strip()
        if operator_category.lower() == "this category":
            operator_category = ""
        niche_against_upload = False
        if launch_source and operator_category:
            niche_reference = " ".join(
                part
                for part in (operator_category, hero_product.product_type)
                if str(part or "").strip()
            )
        elif launch_source:
            # Title and product type only. A long page description is not
            # part of the denominator. It is the fallback when both are empty,
            # scored from the upload side so extra sentences cannot dilute a match.
            niche_reference = " ".join(
                part
                for part in (hero_product.title, hero_product.product_type)
                if str(part or "").strip()
            )
            if not niche_reference.strip():
                niche_reference = str(hero_product.description or "").strip()
                niche_against_upload = bool(niche_reference)
        else:
            niche_reference = display_title or hero_product.title or parsed_target.get("product_name", "")
        mismatch_warning = _detect_niche_mismatch(
            target_title=niche_reference,
            keyword_report=keyword_report,
            cerebro_report=cerebro_report,
            xray_report=xray_report,
            against_upload=niche_against_upload,
        )
        if mismatch_warning:
            warnings.append(mismatch_warning)
        if hero_product.description:
            hero_product = replace(hero_product, description=scrub_scraped_page_chrome(hero_product.description))
        seo_recommendations = _build_seo_recommendations(
            keyword_report,
            cerebro_report,
            xray_report,
            search_insights,
            brand_name=target_brand,
            target_title=display_title,
            target_listed=False,
            reference_text=niche_reference,
            domain=_niche_domain,
        )
        _category_text = " ".join(part for part in (resolved_category_label, category_label or "", display_title) if part)
        cro_recommendations = _build_cro_recommendations(target_row, primary_competitors, category_text=_category_text)
        creative_recommendations = _build_creative_recommendations(target_row, primary_competitors, category_text=_category_text)
        channel_sections = _build_channel_sections(channels)
        competitor_rows = [["Product", "ASIN", "Brand", "Price", "Revenue", "Market share", "Reviews", "BSR", "Fulfillment"]]
        for product in unique_listings(xray_report.products)[:10]:
            competitor_rows.append(
                [
                    product.title,
                    product.asin,
                    product.brand,
                    product.price_label,
                    product.revenue_label,
                    _label_share(product.revenue, xray_report.total_revenue),
                    str(product.review_count or ""),
                    product.bsr_label,
                    product.fulfillment,
                ]
            )

        keyword_rows = _build_keyword_rows(
            keyword_report,
            cerebro_report,
            target_listed=False,
            reference_text=niche_reference,
            brand_name=_niche_brand,
            domain=_niche_domain,
        )
        if len(keyword_rows) <= 1 and xray_report.market_evidence_sufficient:
            from sales_support_agent.services.deck.dataset import _build_observed_marketplace_keyword_rows
            keyword_rows = _build_observed_marketplace_keyword_rows(xray_report.products[:12])
            observed_terms = [row[0] for row in keyword_rows[1:] if row]
            target_title_lower = display_title.lower()
            target_copy_lower = (hero_product.description or "").lower()
            search_insights = {
                "title_hits": [term for term in observed_terms if term.lower() in target_title_lower],
                "title_misses": [term for term in observed_terms if term.lower() not in target_title_lower],
                "copy_hits": [term for term in observed_terms if term.lower() in target_copy_lower],
                "copy_misses": [term for term in observed_terms if term.lower() not in target_copy_lower],
            }

        target_image_url = (hero_product.image_url or (target_row.image_url if target_row else "")).strip()
        verified_price = ""
        if growth_plan_inputs:
            try:
                verified_price_value = float(growth_plan_inputs.get("growth_aov") or 0)
                if verified_price_value > 0:
                    verified_price = f"${verified_price_value:,.2f}"
            except (TypeError, ValueError):
                verified_price = ""
        target_price_label, price_source = _resolve_target_price_label(
            verified_price=verified_price,
            operator_price=target_price,
            dtc_target=parsed_target["source_type"] == "website",
            uploaded_price=(target_row.price_label if target_row else ""),
            uploaded_provenance=target_match.provenance,
            dedicated_target_export=target_xray_row is not None,
            scraped_price=hero_product.price,
        )
        if (
            is_zero_dollar(target_price_label)
            or price_label_is_placeholder(target_price_label)
            or target_price_label.strip().lower() in {"unavailable", "n/a", "na", "unknown", "not supplied"}
        ):
            target_price_label = ""
        if parsed_target["source_type"] == "website" and not getattr(hero_product, "image_supported", False):
            target_image_url = ""
        image_supported = bool(target_image_url) and (
            parsed_target["source_type"] != "website" or bool(getattr(hero_product, "image_supported", False))
        )
        price_on_site = price_source == "listing_enrichment" and bool(target_price_label)
        price_supported = bool(target_price_label) and not metric_value_is_empty(target_price_label)
        target_bsr_label = (
            (target_row.bsr_label if target_row and target_row.bsr_label != "n/a" else "")
            or _label_float(hero_product.bsr, 0)
        ).strip()
        target_review_count = target_row.review_count if target_row and target_row.review_count is not None else hero_product.review_count
        reviews_supported = target_review_count is not None
        target_rating_label = (
            (target_row.rating_label if target_row and target_row.rating_label != "n/a" else "")
            or _label_float(hero_product.rating, 1)
        ).strip()
        target_revenue_label = (
            (target_row.revenue_label if target_row and target_row.revenue_label != "n/a" else "")
        ).strip()
        # PR39: when the target wasn't matched in the niche Xray, neither the
        # competitor xray nor the live Amazon scrape expose revenue. We DO
        # have BSR (from either path) and a price — that's enough to derive
        # an estimate using the same 75,000/BSR rule the rest of the deck
        # already uses for unit estimates. Without this fallback the
        # comparison table reads "Revenue: Unavailable" for every
        # live-unmatched target, which the user has flagged repeatedly.
        if not target_revenue_label:
            _est_units = _estimate_target_units(target_row=target_row, hero_product=hero_product)
            _price_str = str(target_price_label or "").lstrip("$").replace(",", "").strip()
            try:
                _price_value = float(_price_str) if _price_str else 0.0
            except ValueError:
                _price_value = 0.0
            if _est_units and _price_value > 0:
                _est_rev = int(round(_est_units * _price_value))
                target_revenue_label = f"~${_est_rev:,}"  # `~` flags it as derived
        target_dimensions = (hero_product.dimensions or (target_row.dimensions if target_row else "")).strip()
        # PR-C2.3: replace the deterministic fixed-string SEO/CRO/creative recs
        # with per-listing recommendations reasoned from the real product +
        # keyword + competitor data when an Anthropic key is available. Any
        # failure (no key, network, bad JSON) silently keeps the recs above.
        _seo_from_model = False
        try:
            from sales_support_agent.services.deck.dataset import reason_listing_recommendations

            _kw_phrases: list[str] = []
            if keyword_report and keyword_report.keywords:
                _kw_phrases.extend(k.phrase for k in keyword_report.keywords[:12])
            if cerebro_report and cerebro_report.keywords:
                _kw_phrases.extend(k.phrase for k in cerebro_report.keywords[:12])
            # A homepage with no keyword or competitor export is not enough
            # for the model to name product specs. Keep the deterministic lines.
            _reasoned = None
            if _kw_phrases or primary_competitors:
                _reasoned = reason_listing_recommendations(
                    brand_name=target_brand,
                    target_title=display_title,
                    category_label=resolved_category_label,
                    keyword_phrases=_kw_phrases,
                    competitor_titles=[p.title for p in primary_competitors[:6]],
                    price_label=target_price_label,
                    review_count=target_review_count,
                )
            if _reasoned:
                if _reasoned.get("seo"):
                    seo_recommendations = _reasoned["seo"]
                    _seo_from_model = True
                if _reasoned.get("cro"):
                    cro_recommendations = _reasoned["cro"]
                if _reasoned.get("creative"):
                    creative_recommendations = _reasoned["creative"]
        except Exception:  # noqa: BLE001 - never break deck generation
            pass
        _category_name = resolved_category_label or category_label
        seo_recommendations = _name_the_category(seo_recommendations, _category_name)
        cro_recommendations = _name_the_category(cro_recommendations, _category_name)
        creative_recommendations = _name_the_category(creative_recommendations, _category_name)

        category_terms = _presence_category_terms(
            category_label=resolved_category_label,
            operator_label=category_label,
            niche_keyword=_niche_keyword_raw,
            categories=[product.category for product in xray_report.products],
            keywords=_all_keyword_phrases,
            word_frequency=[
                item.word
                for item in (word_frequency_report.words if word_frequency_report else [])
            ],
        )
        product_terms = _presence_product_terms(
            title=hero_product.title,
            description=hero_product.description,
            product_type=hero_product.product_type,
            tags=hero_product.tags,
        )
        amazon_presence = self._lookup_amazon_presence(
            brand=target_brand,
            domain=hero_product.source_url or parsed_target.get("source_url", ""),
            source_type=parsed_target["source_type"],
            attached_asin=resolved_target_asin,
            category_terms=category_terms,
            product_terms=product_terms,
        )
        # An attached ASIN on a full Amazon deck keeps the benchmark narrative.
        # The same attachment on a store URL with no competitor export is still
        # a confirmed seller, and the launch template would fail the gate.
        copy_status = "" if amazon_presence.source == "attached_listing" and market_mode != "dtc" else amazon_presence.status
        from sales_support_agent.services.deck.amazon_presence import presence_warnings

        warnings.extend(presence_warnings(amazon_presence))
        amazon_listings = [dict(item) for item in amazon_presence.listings if item.get("title") or item.get("asin")]
        if (
            not amazon_listings
            and amazon_presence.source == "attached_listing"
            and market_mode == "dtc"
            and resolved_target_asin
        ):
            attached_listing: dict[str, Any] = {"asin": resolved_target_asin}
            if display_title and display_title.lower() != target_brand.lower():
                attached_listing["title"] = display_title
            if target_price_label:
                attached_listing["price"] = target_price_label
            if isinstance(target_review_count, int):
                attached_listing["review_count"] = target_review_count
            amazon_listings = [attached_listing]
        primary_listing = next((item for item in amazon_listings if item.get("asin") or item.get("title")), None)
        if primary_listing and not resolved_target_asin:
            resolved_target_asin = str(primary_listing.get("asin") or "").strip()
            if resolved_target_asin:
                for product in xray_report.products:
                    if product.asin.upper() == resolved_target_asin.upper():
                        target_row = product
                        break
                primary_competitors = [
                    product
                    for product in primary_competitors
                    if product.asin.upper() != resolved_target_asin.upper()
                ]
        if primary_listing:
            if not target_rating_label and isinstance(primary_listing.get("rating"), (int, float)):
                target_rating_label = f"{float(primary_listing['rating']):.1f}"
            if not target_review_count and isinstance(primary_listing.get("review_count"), int):
                target_review_count = int(primary_listing["review_count"])
            if not target_price_label and str(primary_listing.get("price") or "").strip():
                target_price_label = str(primary_listing["price"]).strip()
                price_source = "amazon_listing"
            listing_title = usable_product_title(str(primary_listing.get("title") or ""), brand=target_brand)
            if listing_title and (not display_title or display_title.lower() == target_brand.lower()):
                display_title = listing_title
        from sales_support_agent.services.deck.existing_seller import focus_listing

        focus = focus_listing(amazon_listings) if copy_status == "present" else None
        if focus:
            focus_title = usable_product_title(str(focus.get("title") or ""), brand=target_brand)
            focus_asin = str(focus.get("asin") or "").strip()
            switching = bool(focus_asin) and focus_asin.upper() != (resolved_target_asin or "").upper()
            if focus_title:
                display_title = focus_title
            elif switching or not display_title:
                display_title = ""
            if focus_asin:
                resolved_target_asin = focus_asin
            if isinstance(focus.get("rating"), (int, float)):
                target_rating_label = f"{float(focus['rating']):.1f}"
            elif switching:
                target_rating_label = ""
            if isinstance(focus.get("review_count"), int):
                target_review_count = int(focus["review_count"])
            elif switching:
                target_review_count = None
            reviews_supported = target_review_count is not None
            focus_price = str(focus.get("price") or "").strip()
            if focus_price and not price_label_is_placeholder(focus_price):
                target_price_label = focus_price
                price_source = "amazon_listing"
                price_on_site = False
                price_supported = not metric_value_is_empty(focus_price)
            elif switching:
                target_price_label = ""
                price_on_site = False
                price_supported = False
            focus_image = str(focus.get("image_url") or focus.get("image") or "").strip()
            if focus_image:
                target_image_url = focus_image
                image_supported = True
            elif switching:
                target_image_url = ""
                image_supported = False
            if switching:
                target_bsr_label = ""
                target_revenue_label = ""
                target_dimensions = ""
        target_state = _resolve_target_state(parsed_target["source_type"], target_row=target_row, hero_product=hero_product)
        if copy_status == "present" and target_state == "concept_only":
            target_state = "matched_market" if target_row is not None else "existing_seller"
        launch_mode = target_state == "concept_only"
        _target_listed = bool(str(resolved_target_asin or "").strip())
        keyword_cards = _build_keyword_metric_cards(keyword_report)
        keyword_cards.extend(
            _build_cerebro_metric_cards(
                cerebro_report,
                word_frequency_report,
                target_asin=resolved_target_asin,
                target_listed=_target_listed,
            )
        )
        keyword_rows = _build_keyword_rows(
            keyword_report,
            cerebro_report,
            target_listed=_target_listed,
            reference_text=niche_reference,
            brand_name=_niche_brand,
            domain=_niche_domain,
            target_asin=resolved_target_asin,
        )
        if len(keyword_rows) <= 1 and xray_report.market_evidence_sufficient:
            from sales_support_agent.services.deck.dataset import _build_observed_marketplace_keyword_rows
            keyword_rows = _build_observed_marketplace_keyword_rows(xray_report.products[:12])
            observed_terms = [row[0] for row in keyword_rows[1:] if row]
            target_title_lower = display_title.lower()
            target_copy_lower = (hero_product.description or "").lower()
            search_insights = {
                "title_hits": [term for term in observed_terms if term.lower() in target_title_lower],
                "title_misses": [term for term in observed_terms if term.lower() not in target_title_lower],
                "copy_hits": [term for term in observed_terms if term.lower() in target_copy_lower],
                "copy_misses": [term for term in observed_terms if term.lower() not in target_copy_lower],
            }
        if not _seo_from_model:
            seo_recommendations = _build_seo_recommendations(
                keyword_report,
                cerebro_report,
                xray_report,
                search_insights,
                brand_name=target_brand,
                target_title=display_title,
                target_listed=_target_listed,
                reference_text=niche_reference,
                domain=_niche_domain,
                target_asin=resolved_target_asin,
            )
            seo_recommendations = _name_the_category(
                seo_recommendations,
                resolved_category_label or category_label,
            )
        # A website with no confirmed Amazon listing is a launch plan, even
        # when a competitor export is attached as the category benchmark.
        if (
            parsed_target["source_type"] == "website"
            and copy_status != "present"
            and not str(resolved_target_asin or "").strip()
            and target_xray_row is None
        ):
            market_mode = "dtc"
        target_strengths, target_gaps = _build_target_opportunities(
            comparison_mode=target_state,
            brand_name=target_brand,
            target_row=target_row,
            hero_product=hero_product,
            search_insights=search_insights,
            market_average_price=xray_report.average_price or 0.0,
            best_seller=xray_report.products[0] if xray_report.products else None,
            price_label=target_price_label,
            dtc_price=price_source == "operator_price" and parsed_target["source_type"] == "website",
            image_supported=image_supported,
            reviews_supported=reviews_supported,
            amazon_status=copy_status,
            amazon_listings=amazon_listings,
        )
        effective_date = datetime.now(timezone.utc).date()

        text_fields: dict[str, str] = {
            "deck_mode": "amazon_first_html",
            "brand_name": target_brand,
            "hero_product_name": usable_product_title(display_title, brand=target_brand) or target_brand,
            "hero_product_source_url": hero_product.source_url or parsed_target["source_url"],
            "hero_product_input_type": parsed_target["source_type"],
            "hero_product_price": target_price_label,
            "hero_product_bsr": target_bsr_label,
            "hero_product_dimensions": target_dimensions,
            "hero_product_description": hero_product.description,
            "hero_product_type": hero_product.product_type or (target_row.category if target_row else ""),
            "hero_product_tags": ", ".join(hero_product.tags),
            "hero_product_image_url": target_image_url,
            "hero_product_snapshot": _build_target_snapshot_text(
                display_title,
                target_brand,
                target_row,
                comparison_mode=target_state,
                hero_product=hero_product,
                amazon_status=copy_status,
                amazon_listings=amazon_listings,
            ),
            "report_generated_date": _format_display_date(effective_date),
            "reporting_period": _format_display_date(effective_date),
            "market_summary": _build_market_summary(target_brand, xray_report, keyword_report),
            "executive_summary": _build_executive_summary(
                display_title,
                target_brand,
                xray_report,
                keyword_report,
                launch_mode=launch_mode,
                market_mode=market_mode,
                amazon_status=copy_status,
                amazon_listings=amazon_listings,
            ),
            "cro_summary": " ".join(cro_recommendations[:2]),
            "seo_summary": " ".join(seo_recommendations[:2]),
            "creative_summary": " ".join(creative_recommendations[:2]),
            "advertising_summary": _build_advertising_summary(
                xray_report,
                keyword_report,
                launch_mode=launch_mode,
                market_mode=market_mode,
                amazon_status=copy_status,
            ),
            "recommended_plan_summary": _build_plan_summary(
                offer_cards,
                channels,
                launch_mode=launch_mode,
                existing_seller=copy_status == "present",
            ),
            "expected_impact_summary": _build_expected_impact_summary(
                xray_report,
                market_mode=market_mode,
                amazon_status=copy_status,
            ),
            "why_anata_summary": _build_why_anata_summary(channels),
            # PR49: include the variant short-name (e.g. "Black", "Skinnystix")
            # alongside the brand so decks generated for different SKUs of the
            # same brand are distinguishable from the title alone.
            "deck_title": strategy_deck_title(target_brand, short_name),
            "deck_short_name": short_name,
            "target_asin": resolved_target_asin,
            "target_rating": target_rating_label,
            "target_review_count": str(target_review_count or ""),
            "target_revenue": target_revenue_label,
            "target_comparison_mode": target_state,
        }
        for slot, product in enumerate(primary_competitors, start=1):
            text_fields[f"competitor_{slot}_name"] = product.title
            text_fields[f"competitor_{slot}_asin"] = product.asin
            text_fields[f"competitor_{slot}_brand"] = product.brand
            text_fields[f"competitor_{slot}_source_url"] = product.url
            text_fields[f"competitor_{slot}_image_url"] = product.image_url
            text_fields[f"competitor_{slot}_category"] = product.category
            text_fields[f"competitor_{slot}_bsr"] = product.bsr_label
            text_fields[f"competitor_{slot}_estimated_sales"] = product.revenue_label
            text_fields[f"competitor_{slot}_units"] = product.units_label
            text_fields[f"competitor_{slot}_review_count"] = str(product.review_count or "")
            text_fields[f"competitor_{slot}_strength"] = _build_competitor_strength(product)
            text_fields[f"competitor_{slot}_gap"] = _build_competitor_gap(product, target_row)

        text_fields["competitor_row_count"] = str(max(len(competitor_rows) - 1, 0))
        text_fields["sales_row_count"] = str(len(xray_report.products))

        # Build the optional Growth Plan Synopsis section.
        growth_plan = None
        if growth_plan_inputs is not None:
            from sales_support_agent.services.deck.growth_plan import (
                build_growth_plan,
                parse_growth_plan_inputs,
            )
            inputs_obj = parse_growth_plan_inputs(growth_plan_inputs)
            # PR39: when target_row.units_sold is missing (target wasn't in
            # the niche export, or the Xray didn't capture sales), reverse-
            # engineer monthly units from BSR. Helium 10's Xray omits
            # sales for many niche-mismatched targets, which previously
            # zeroed out the entire growth plan (current_sessions = 0).
            target_units_int = _estimate_target_units(
                target_row=target_row,
                hero_product=hero_product,
            )
            competitor_benchmark_sessions = None
            if primary_competitors and xray_report.market_evidence_sufficient:
                # Use the top-quartile comparable listing rather than the
                # average of the first three rows. The former is ambitious
                # but less vulnerable to a single Hanes-scale outlier.
                cvr_decimal = max(inputs_obj.conversion_rate_pct / 100.0, 0.001)
                session_estimates = sorted(
                    sessions
                    for sessions in (
                        _estimated_sessions(product, conversion_rate=cvr_decimal)
                        for product in primary_competitors
                    )
                    if sessions
                )
                if session_estimates:
                    index = max(0, min(len(session_estimates) - 1, math.ceil(len(session_estimates) * 0.75) - 1))
                    competitor_benchmark_sessions = session_estimates[index]
            if inputs_obj.average_order_value is None:
                # Fall back to target's price as AOV proxy.
                price_str = str(target_price_label or "").lstrip("$").replace(",", "")
                try:
                    aov_fallback = float(price_str) if price_str else None
                except ValueError:
                    aov_fallback = None
                if aov_fallback is not None:
                    inputs_obj = type(inputs_obj)(
                        **{**inputs_obj.__dict__, "average_order_value": aov_fallback}
                    )
            explicit_goal_supplied = bool(
                str(growth_plan_inputs.get("growth_goal_sessions") or "").strip()
            )
            if xray_report.market_evidence_sufficient or explicit_goal_supplied or target_units_int > 0:
                growth_plan = build_growth_plan(
                    inputs=inputs_obj,
                    target_units=target_units_int,
                    top3_competitor_avg_sessions=competitor_benchmark_sessions,
                    category=resolved_category_label,
                    listing_title=display_title,
                )
                if (
                    growth_plan is not None
                    and growth_plan.goal_sessions <= 0
                    and growth_plan.current_sessions <= 0
                    and not explicit_goal_supplied
                ):
                    growth_plan = None
                    warnings.append(
                        "Growth forecast withheld because there is no session baseline "
                        "and no explicit session goal."
                    )
            else:
                warnings.append(
                    "Growth forecast withheld until at least 3 relevant competitors "
                    "are qualified or an explicit session goal is supplied."
                )
            # Stash the resolved AOV (user override OR target-price fallback)
            # so the funnel renderer can use it for projected-revenue math.
            self._growth_plan_aov = float(inputs_obj.average_order_value or 0.0)

        return DeckDataset(
            text_fields=text_fields,
            chart_fields={
                "competitor_table": _build_chart_data(competitor_rows),
                "keyword_table": _build_chart_data(keyword_rows),
            },
            warnings=warnings,
            sales_row_count=len(xray_report.products),
            competitor_row_count=max(len(competitor_rows) - 1, 0),
            deck_payload={
                "deck_title": text_fields["deck_title"],
                "target": {
                    "asin": resolved_target_asin,
                    "source_url": text_fields["hero_product_source_url"],
                    "title": display_title,
                    "brand_name": target_brand,
                    "image_url": target_image_url,
                    "price": target_price_label,
                    "price_source": price_source,
                    "bsr": target_bsr_label,
                    "rating": target_rating_label,
                    "review_count": target_review_count if target_review_count is not None else "",
                    "revenue": target_revenue_label,
                    "dimensions": target_dimensions,
                    "description": hero_product.description,
                    "type": text_fields["hero_product_type"],
                    "category": str(getattr(target_row, "category", "") or ""),
                    "comparison_mode": target_state,
                    "match_provenance": target_match.provenance,
                    "match_confidence": target_match.confidence,
                    "market_metrics_source": hero_product.market_metrics_source or ("xray" if target_row else ""),
                    "image_supported": image_supported,
                    "price_on_site": price_on_site,
                    "price_supported": price_supported,
                    "reviews_supported": reviews_supported,
                    "specs_supported": bool(target_dimensions),
                    "store_category": " ".join(
                        part.strip()
                        for part in (
                            hero_product.product_type,
                            category_label,
                            display_title,
                        )
                        if str(part or "").strip() and str(part).strip().lower() != "this category"
                    ),
                },
                "market_mode": market_mode,
                "market_cards": market_cards,
                "keyword_cards": keyword_cards,
                "xray_report": xray_report,
                "deck_evidence_version": xray_report.evidence_version,
                "evidence_status": xray_report.evidence_status,
                "market_evidence_sufficient": xray_report.market_evidence_sufficient,
                "market_evidence_reason": xray_report.market_evidence_reason,
                "discovery_query": xray_report.discovery_query,
                "comparison_audit": list(xray_report.comparison_audit),
                "qualified_count": xray_report.qualified_count,
                "candidate_count": xray_report.candidate_count,
                "median_relevance": xray_report.median_relevance,
                "keyword_report": keyword_report,
                "cerebro_report": cerebro_report,
                "word_frequency_report": word_frequency_report,
                "keyword_table_rows": keyword_rows,
                "primary_competitors": primary_competitors,
                "seo_recommendations": seo_recommendations,
                "cro_recommendations": cro_recommendations,
                "creative_recommendations": creative_recommendations,
                "offering_sections": channel_sections,
                "channels": channels,
                "niche_keyword": (
                    _niche_keyword_raw
                    if _niche_keyword_raw
                    else ""
                    if launch_source and not _all_keyword_phrases
                    else (parsed_target["product_name"] or display_title)
                ),
                # PR47: broad category label resolved upstream — used in the
                # exec headline, market-summary header, and section titles.
                "category_label": resolved_category_label,
                "search_insights": search_insights,
                "target_strengths": target_strengths,
                "target_gaps": target_gaps,
                "amazon_presence": amazon_presence.status,
                "amazon_listings": amazon_listings,
                "creative_mockup_url": creative_mockup_url,
                "case_study_url": case_study_url or "",
                "offer_cards": offer_cards,
                "include_recommended_plan": include_recommended_plan,
                "growth_plan": growth_plan,
            },
        )

    def _build_export_url(self, *, run_id: int, deck_slug: str, token: str) -> str:
        public_base_url = str(getattr(self.settings, "deck_public_base_url", "") or "").strip()
        relative_path = f"/decks/{deck_slug}/{run_id}/{token}"
        if public_base_url:
            parsed = urlparse(public_base_url)
            if parsed.scheme and parsed.netloc:
                return urljoin(f"{parsed.scheme}://{parsed.netloc}", relative_path)
        redirect_uri = str(getattr(self.settings, "canva_redirect_uri", "") or "").strip()
        if redirect_uri:
            parsed = urlparse(redirect_uri)
            if parsed.scheme and parsed.netloc:
                return urljoin(f"{parsed.scheme}://{parsed.netloc}", relative_path)
        return relative_path

    def _build_share_preview_metadata(
        self,
        *,
        title: str,
        dataset: DeckDataset,
        public_url: str,
        preview_image_url: str,
    ) -> dict[str, str]:
        payload = dataset.deck_payload
        target = dict(payload.get("target", {}) or {})
        text_fields = dict(dataset.text_fields or {})
        brand = str(target.get("brand_name") or target.get("brand") or "").strip()
        category = str(payload.get("category_label") or payload.get("niche_keyword") or "").strip()
        description = (
            str(text_fields.get("executive_summary") or text_fields.get("market_summary") or "").strip()
            or f"Anata strategy deck prepared for {brand or 'this prospect'}."
        )
        return {
            "title": title,
            "description": _trim_text(description, 220),
            "brand": brand,
            "category": category,
            "target_image_url": str(target.get("image_url") or "").strip(),
            "url": public_url,
            "preview_image_url": preview_image_url,
        }

    def _render_html_deck(
        self,
        *,
        title: str,
        dataset: DeckDataset,
        warnings: list[str],
        public_url: str = "",
        preview_image_url: str = "",
        share_preview: dict[str, str] | None = None,
    ) -> str:
        payload = dataset.deck_payload
        share_preview = share_preview or {}
        target = dict(payload.get("target", {}))
        market_mode = str(payload.get("market_mode") or "amazon").strip().lower()
        if market_mode not in {"dtc", "amazon"}:
            market_mode = "amazon"
        launch_mode = str(target.get("comparison_mode") or "") == "concept_only"
        xray_report = payload.get("xray_report")
        keyword_report = payload.get("keyword_report")
        if not isinstance(xray_report, Helium10XrayReport):
            raise RuntimeError("Deck payload is missing the Xray report.")
        if keyword_report is not None and not isinstance(keyword_report, Helium10KeywordReport):
            keyword_report = None
        cerebro_report = payload.get("cerebro_report")
        if cerebro_report is not None and not isinstance(cerebro_report, Helium10CerebroReport):
            cerebro_report = None
        market_cards = list(payload.get("market_cards", []))
        keyword_cards = list(payload.get("keyword_cards", []))
        primary_competitors = list(payload.get("primary_competitors", []))
        seo_recommendations = list(payload.get("seo_recommendations", []))
        cro_recommendations = list(payload.get("cro_recommendations", []))
        creative_recommendations = list(payload.get("creative_recommendations", []))
        offering_sections = list(payload.get("offering_sections", []))
        search_insights = dict(payload.get("search_insights", {}))
        target_strengths = list(payload.get("target_strengths", []))
        target_gaps = list(payload.get("target_gaps", []))
        creative_mockup_url = str(payload.get("creative_mockup_url", "") or "").strip()
        case_study_url = str(payload.get("case_study_url", "") or "").strip()
        offer_cards = list(payload.get("offer_cards", []))
        include_recommended_plan = bool(payload.get("include_recommended_plan", True))
        growth_plan_obj = payload.get("growth_plan")
        if growth_plan_obj is not None:
            from sales_support_agent.services.deck.growth_plan import (
                GrowthPlan,
                render_growth_plan_section,
            )
            if isinstance(growth_plan_obj, GrowthPlan):
                # Use the AOV that was resolved at dataset-build time (user
                # override OR target-price fallback). Stashed on self by
                # _build_amazon_first_dataset.
                _target_aov = float(getattr(self, "_growth_plan_aov", 0.0) or 0.0)
                if _target_aov <= 0:
                    # Defensive fallback if the dataset didn't stash it
                    _target_price_str = str(payload.get("target", {}).get("price") or "")
                    try:
                        _target_aov = float(re.sub(r"[^0-9.]", "", _target_price_str) or 0)
                    except ValueError:
                        _target_aov = 0.0
                growth_plan_html = render_growth_plan_section(
                    growth_plan_obj,
                    target_brand=str(payload.get("target", {}).get("brand_name") or "the prospect"),
                    target_aov=_target_aov,
                    launch_mode=launch_mode,
                    amazon_status=str(payload.get("amazon_presence") or ""),
                )
            else:
                growth_plan_html = ""
        else:
            growth_plan_html = ""
        # PR-C2.2: honest margin snapshot for the target listing section.
        # Renders nothing when no price is available; every derived figure is
        # labeled "estimated" (CLAUDE.md: no invented facts).
        from sales_support_agent.services.deck.dataset import _build_margin_snapshot_html
        margin_snapshot_html = _build_margin_snapshot_html(
            str(target.get("price", "") or ""),
            category=" ".join(
                part
                for part in (
                    str(target.get("category") or ""),
                    str(target.get("type") or ""),
                    str(payload.get("category_label") or ""),
                )
                if str(part).strip()
            ),
            title=str(target.get("title") or ""),
        )

        # PR-C2.5: terminal advisement CTA. Present on the result page whenever
        # MARKETING_BOOKING_URL is configured. Calm copy, no em-dashes.
        _booking_url = str(getattr(self.settings, "marketing_booking_url", "") or "").strip()
        advisement_cta_html = (
            (
                '<section class="advisement-cta" data-screen-label="Advisement call" '
                'style="margin-top:32px;padding:28px;border-radius:16px;background:#0f2a1e;color:#f4f7f5">'
                '<h2 style="margin:0 0 8px;font-size:20px;letter-spacing:-0.01em">Want a human to walk it with you?</h2>'
                '<p style="margin:0 0 16px;font-size:14px;color:#c7d6cd;max-width:56ch">'
                'Book a free advisement call and we will talk through these findings together, '
                'no pressure and no obligation.</p>'
                f'<a class="advisement-btn" href="{html.escape(_booking_url, quote=True)}" '
                'target="_blank" rel="noreferrer" '
                'style="display:inline-block;padding:12px 22px;border-radius:10px;background:#f4f7f5;'
                'color:#0f2a1e;font-weight:700;text-decoration:none">Schedule a free advisement call →</a>'
                '</section>'
            )
            if _booking_url
            else ""
        )
        monogram = self._load_brand_asset("assets/monogram.png")
        shipping_os_icon = self._load_brand_asset("assets/shipping-os-icon.png")
        stylesheet = self._load_brand_stylesheet()
        favicon_link = load_brand_favicon_link(self.settings)
        keyword_table_rows = payload.get("keyword_table_rows") or []
        if not isinstance(keyword_table_rows, list):
            keyword_table_rows = []
        _has_keyword_data = any(
            any(str(cell).strip() for cell in row)
            for row in keyword_table_rows[1:]
        ) if len(keyword_table_rows) > 1 else False
        _dtc_channel_plan = market_mode == "dtc" and not _has_keyword_data
        market_ready = market_metrics_renderable(xray_report)
        _listing_count = market_listing_count(xray_report)
        _xray_sample = market_is_xray_sample(payload, xray_report)
        _units_caption = market_units_caption(listing_count=_listing_count, xray_sample=_xray_sample)
        _market_sample_note = market_sample_note(listing_count=_listing_count, xray_sample=_xray_sample)
        _include_trial = payload.get("offer_includes_trial", True)
        if not isinstance(_include_trial, bool):
            _include_trial = str(_include_trial).strip().lower() not in {"0", "false", "no"}
        evidence_status = str(getattr(xray_report, "evidence_status", "ready") or "ready")
        evidence_reason = str(getattr(xray_report, "market_evidence_reason", "") or "")
        _evidence_labels = {
            "ready": ("Ready", "Comparison set verified"),
            "directional": ("Directional", "Use as a planning benchmark"),
            "blocked": ("Needs review", "Market claims withheld"),
            "missing": ("Not ready", "Market data was not supplied"),
        }
        _evidence_label, _evidence_hint = _evidence_labels.get(
            evidence_status, ("Needs review", "Market claims withheld")
        )
        if evidence_status == "ready" and getattr(xray_report, "qualified_count", None) is not None:
            _evidence_fallback = str(getattr(xray_report, "qualified_count", "")) + " relevant listings were verified."
        elif evidence_status == "ready":
            _evidence_fallback = "The comparison set passed automated relevance checks."
        else:
            _evidence_fallback = "Category revenue, units, and competitor counts are withheld."
        _evidence_banner = (
            f'<div class="takeaway market-takeaway" role="status" '
            f'data-evidence-status="{html.escape(evidence_status)}">'
            f'<p class="lab">Evidence status · {html.escape(_evidence_label)}</p>'
            f'<p class="h">{html.escape(_evidence_hint)}</p>'
            f'<p>{html.escape(evidence_reason or _evidence_fallback)}</p>'
            f'</div>'
        )
        _amazon_presence = str(dataset.deck_payload.get("amazon_presence") or "")
        _existing_seller = market_mode == "dtc" and _amazon_presence == "present"
        _amazon_listings = [
            item for item in (dataset.deck_payload.get("amazon_listings") or []) if isinstance(item, dict)
        ]
        if market_mode == "dtc" and _amazon_presence == "present":
            _evidence_banner = (
                '<div class="takeaway market-takeaway" role="status" '
                'data-market-mode="dtc" data-evidence-status="dtc" data-amazon-presence="present">'
                '<p class="lab">Existing Amazon seller</p>'
                '<p class="h">Built from the live listings.</p>'
                '<p>Amazon search confirmed this brand sells there.</p>'
                '</div>'
            )
        elif market_mode == "dtc":
            _evidence_banner = (
                '<div class="takeaway market-takeaway" role="status" '
                'data-market-mode="dtc" data-evidence-status="dtc">'
                '<p class="lab">Amazon launch plan</p>'
                '<p class="h">Built from the brand store.</p>'
                '<p>The products and positioning come from the site.</p>'
                '</div>'
            )
        comparison_total = xray_report.total_revenue if market_ready else 0.0
        revenue_bars = (
            "".join(_render_revenue_bar(product, comparison_total) for product in unique_listings(xray_report.products)[:8])
            if market_ready
            else ""
        )
        offering_html = _render_offering_tabs(
            offering_sections,
            icon_html_by_key={
                # Keep Amazon inline because its former Simple Icons CDN URL
                # now returns 404. Platform logos must not depend on a brittle
                # third-party request in a client-facing deck.
                "amazon": (
                    '<svg viewBox="0 0 84 32" role="img" aria-label="Amazon" '
                    'xmlns="http://www.w3.org/2000/svg">'
                    '<text x="5" y="20" font-family="Arial, sans-serif" font-size="18" '
                    'font-weight="700" fill="#111827">amazon</text>'
                    '<path d="M19 24c13 6 34 6 48-1" fill="none" stroke="#ff9900" '
                    'stroke-width="2.4" stroke-linecap="round"/>'
                    '<path d="m62 22 6 1-3 5" fill="none" stroke="#ff9900" '
                    'stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"/>'
                    '</svg>'
                ),
                "tiktok_shop": '<img src="https://cdn.simpleicons.org/tiktok/111827" alt="" />',
                "shopify": '<img src="https://cdn.simpleicons.org/shopify/7AB55C" alt="" />',
                "3pl": monogram,
                "shipping_os": shipping_os_icon,
            },
        )
        _gallery_target = dict(target)
        if _existing_seller:
            _gallery_title = usable_product_title(
                str(target.get("title") or ""),
                brand=str(target.get("brand_name") or ""),
            )
            if _gallery_title:
                _gallery_target["brand_listing"] = True
                _gallery_target["title"] = _gallery_title
            else:
                _gallery_target["image_url"] = ""
        gallery_items = [_gallery_target] + [_product_to_gallery_item(product) for product in primary_competitors[:4]]
        if launch_mode and not _existing_seller:
            gallery_items = [
                item for item in gallery_items if str(item.get("image_url") or "").strip()
            ]
        if _existing_seller:
            seen_images = {str(item.get("image_url") or "").strip() for item in gallery_items if isinstance(item, dict)}
            for listing in _amazon_listings:
                image_url = str(listing.get("image_url") or listing.get("image") or "").strip()
                title = usable_product_title(str(listing.get("title") or ""), brand=str(target.get("brand_name") or ""))
                if image_url and image_url not in seen_images and title:
                    seen_images.add(image_url)
                    gallery_items.append({
                        "image_url": image_url,
                        "title": title,
                        "subtitle": str(listing.get("asin") or ""),
                        "meta": "",
                        "brand_listing": True,
                    })
        gallery_html = "".join(
            _render_gallery_card(item)
            for item in gallery_items
            if isinstance(item, dict) and str(item.get("image_url") or "").strip()
        )
        market_summary_html = "".join(
            _render_metric_card(card) for card in market_cards if not metric_value_is_empty(str(card.get("value", "")))
        )
        keyword_summary_html = "".join(
            _render_metric_card(card) for card in keyword_cards if not metric_value_is_empty(str(card.get("value", "")))
        )
        # Suppress donuts with no real data rather than emit an empty ring
        # (the Digital Shelf path intentionally leaves seller-country and
        # size-tier unset because Rainforest can't source them honestly).
        country_donut = (
            _render_distribution_card("Seller country of origin", xray_report.seller_country_distribution)
            if xray_report.seller_country_distribution else ""
        )
        size_donut = (
            _render_distribution_card("Size tier", xray_report.size_tier_distribution)
            if xray_report.size_tier_distribution else ""
        )
        fulfillment_donut = (
            _render_distribution_card("Fulfillment", xray_report.fulfillment_distribution)
            if xray_report.fulfillment_distribution else ""
        )
        _price_bands = list(getattr(xray_report, "price_band_distribution", None) or [])
        price_donut = (
            _render_distribution_card("Price band", _price_bands)
            if _price_bands else ""
        )
        # Only emit the donut row when at least one donut has data — otherwise
        # the empty .three-col grid leaves an orphaned margin-top gap (common on
        # Digital Shelf decks where all distributions are suppressed).
        _donut_cards = price_donut + country_donut + size_donut + fulfillment_donut
        distribution_block = (
            f'<div class="three-col" style="margin-top:22px">{_donut_cards}</div>'
            if _donut_cards.strip() else ""
        )
        niche_keyword = str(payload.get("niche_keyword") or target.get("asin") or "the niche").strip()
        # PR47: category_label is the user-facing broad category. Falls back
        # to niche_keyword for back-compat with payloads built before PR47.
        category_label = str(payload.get("category_label") or niche_keyword or "").strip()
        if category_label.lower() == "this category":
            category_label = ""
        keyword_table_html = _render_keyword_table(keyword_table_rows)
        if cerebro_report:
            keyword_table_caption = "Top keyword opportunities from the Cerebro rank set"
        elif keyword_report:
            keyword_table_caption = "Highest search volume from the current keyword dataset"
        else:
            keyword_table_caption = "Observed language across automated competitor results; validate search volume before forecasting"
        _prospect_listed = bool(str(target.get("asin") or "").strip())
        keyword_rank_summary_html = (
            _render_cerebro_rank_summary(cerebro_report, str(target.get("asin") or ""))
            if _prospect_listed
            else ""
        )
        keyword_bubble_html = _render_word_frequency_bubbles(payload.get("word_frequency_report"))
        niche_table_rows = (
            "".join(
                _render_niche_summary_row(product, comparison_total)
                for product in unique_listings(xray_report.products)[:10]
            )
            if market_ready
            else ""
        )
        # Audit item 3: brand-aggregated view of the same data, toggled by a
        # button group above the table.
        from sales_support_agent.services.deck.rendering import (
            _aggregate_brands,
            _render_niche_summary_brand_row,
        )
        brand_buckets = _aggregate_brands(xray_report.products)[:10]
        niche_table_brand_rows = (
            "".join(
                _render_niche_summary_brand_row(b, comparison_total, i + 1)
                for i, b in enumerate(brand_buckets)
            )
            if market_ready
            else ""
        )
        search_title_html = (
            _render_signal_list("Title coverage", search_insights.get("title_hits", []), search_insights.get("title_misses", []), "Missing title targets")
            if _has_keyword_data else ""
        )
        search_copy_html = (
            _render_signal_list("Bullet / copy coverage", search_insights.get("copy_hits", []), search_insights.get("copy_misses", []), "Missing copy targets")
            if _has_keyword_data else ""
        )
        target_strength_html = "".join(_render_action_item(item) for item in target_strengths)
        target_gap_html = "".join(_render_action_item(item) for item in target_gaps)
        best_seller = xray_report.products[0] if market_ready and xray_report.products else None
        _brand_description = str(target.get("description") or "").strip()
        _brand_price = str(target.get("price") or "").strip()
        if is_zero_dollar(_brand_price):
            _brand_price = ""
        _brand_source = str(target.get("source_url") or "").strip()
        _brand_type = str(target.get("type") or "").strip()
        _brand_facts: list[str] = []
        if _brand_price and target.get("price_on_site"):
            _brand_facts.append(f"<li>Price on the site: {html.escape(_brand_price)}</li>")
        if _brand_type:
            _brand_facts.append(f"<li>Product type on the site: {html.escape(_brand_type)}</li>")
        if _brand_source:
            _brand_facts.append(
                f'<li><a href="{html.escape(_brand_source, quote=True)}">Store page</a></li>'
            )
        if not _existing_seller:
            for item in _amazon_listings:
                bits = [str(item.get("title") or "").strip()]
                asin = str(item.get("asin") or "").strip()
                if asin:
                    bits.append(f"ASIN {asin}")
                if isinstance(item.get("rating"), (int, float)):
                    bits.append(f"{float(item['rating']):.1f} stars")
                if isinstance(item.get("review_count"), int):
                    bits.append(f"{int(item['review_count']):,} reviews")
                if str(item.get("price") or "").strip():
                    bits.append(str(item["price"]).strip())
                if isinstance(item.get("image_count"), int):
                    bits.append(f"{int(item['image_count'])} images")
                line = ", ".join(bit for bit in bits if bit)
                if line:
                    _brand_facts.append(f"<li>{html.escape(line)}</li>")
        _brand_heading = str(target.get("brand_name") or target.get("brand") or "Prospect brand").strip()
        _page_title = str(target.get("title") or "").strip()
        _quotes_page_title = bool(_page_title) and _page_title.casefold() in _brand_description.casefold()
        if (
            not _brand_description
            or looks_like_site_title(_brand_description, _brand_heading)
            or looks_like_site_title(_page_title, _brand_heading) and _quotes_page_title
            or _brand_description.casefold() == _page_title.casefold()
        ):
            _brand_copy = (
                "<p>The brand sells the listings below on Amazon.</p>"
                if _existing_seller
                else "<p>The store page is the source for this plan.</p>"
            )
        else:
            _brand_copy = f"<p>{html.escape(_brand_description[:900])}</p>"
        _brand_site_html = (
            '<section class="slide" data-screen-label="01 Brand">'
            '<header class="slide-head"><div class="heading-stack">'
            '<p class="eyebrow">From the store</p>'
            f'<h2 class="slide-title">{html.escape(_brand_heading)}</h2></div>'
            '<p class="caption">From the brand store.</p></header>'
            f'{_brand_copy}<ul class="cklist">{"".join(_brand_facts)}</ul></section>'
        )
        comparison_mode = str(target.get("comparison_mode", "") or "")
        launch_mode = comparison_mode == "concept_only"
        competitor_landscape_table = _render_competitor_landscape_table(
            unique_listings(xray_report.products)[:10] if market_ready else [],
            comparison_total,
        )
        comparison_table_html = _render_target_comparison_table(target, best_seller, "")
        target_identifier = str(target.get("asin") or "").strip()
        resolved_target_title = _clean_listing_title(str(target.get("title", "") or ""))
        if resolved_target_title and not re.fullmatch(r"ASIN\s+[A-Z0-9]{10}", resolved_target_title, flags=re.IGNORECASE):
            target_reference_label = _trim_text(resolved_target_title, 40)
        elif target_identifier:
            target_reference_label = f"ASIN {target_identifier}"
        else:
            target_reference_label = _target_reference_label(target)
        recommended_plan_html = ""
        if include_recommended_plan:
            # Trial card and trial next step render only when the selected
            # offer includes a trial. A custom Agency fee does not.
            from sales_support_agent.services.deck.agency_sections import render_offer_section
            from sales_support_agent.services.deck.intelligence_v2 import resolve_cta_urls

            offer_html = "".join(_render_offer_card(card, featured=False) for card in offer_cards)
            recommended_plan_html = render_offer_section(
                offer_cards_html=offer_html,
                urls=resolve_cta_urls(self.settings),
                generated=datetime.now(timezone.utc).date(),
                include_trial=_include_trial,
            )
        from sales_support_agent.services.deck.agency_sections import (
            render_case_studies_section,
            render_methodology_section,
        )

        methodology_html = render_methodology_section()
        _case_blob = " ".join(
            str(target.get(key) or "")
            for key in ("store_category", "type", "category_label", "niche_keyword")
        )
        _case_blob += " " + " ".join(str(item.get("title") or "") for item in _amazon_listings)
        case_studies_html = render_case_studies_section(
            case_study_url,
            include_trial=_include_trial,
            category=_case_blob,
        )
        target_brand_display = str(target.get("brand_name") or target.get("brand") or "Prospect brand").strip()
        cover_title = _trim_text(_clean_listing_title(str(target.get("title", "") or title)), 40)

        # ============================================================
        # PR32: Redesigned deck shell — left rail nav + exec summary +
        # findings strip + section dividers between slides.
        # ============================================================

        def _money_short(value: float) -> str:
            try:
                v = float(value)
            except (TypeError, ValueError):
                return "Unavailable"
            if v >= 1_000_000:
                return f"${v / 1_000_000:.1f}M"
            if v >= 1_000:
                return f"${v / 1_000:.0f}k"
            return f"${v:,.0f}"

        def _count_short(value: float | int) -> str:
            try:
                v = float(value)
            except (TypeError, ValueError):
                return "Unavailable"
            if v >= 1_000_000:
                return f"{v / 1_000_000:.1f}M"
            if v >= 1_000:
                return f"{v / 1_000:.0f}k"
            return f"{int(v):,}"

        # Exec summary headline values
        _niche_revenue = float(getattr(xray_report, "total_revenue", 0) or 0)
        # PR39: was reading `total_units` (doesn't exist on Helium10XrayReport).
        # The actual field is `total_units_sold` — that's why every deck's
        # "Units Sold" tile read 0.
        _niche_units = int(getattr(xray_report, "total_units_sold", 0) or 0)
        _current_sessions = (
            int(growth_plan_obj.current_sessions)
            if growth_plan_obj is not None and getattr(growth_plan_obj, "current_sessions", None) is not None
            else 0
        )
        _goal_sessions = (
            int(growth_plan_obj.goal_sessions)
            if growth_plan_obj is not None and getattr(growth_plan_obj, "goal_sessions", None) is not None
            else 0
        )
        _has_growth = growth_plan_obj is not None and _goal_sessions > 0

        # PR47: title uses the broad category label, not the raw seed keyword.
        # The seed keyword could be a competitor brand (the "hydroxycut" smell)
        # — using it in the title makes the deck look like it's pitching the
        # wrong category.
        _niche_label = str(payload.get("category_label") or "").strip()
        if _niche_label.lower() == "this category":
            _niche_label = ""
        if market_ready and evidence_status == "ready" and _niche_revenue > 0:
            _exec_headline = f"A {_money_short(_niche_revenue)} monthly category benchmark"
            if _niche_label:
                _exec_headline += f" for &ldquo;{html.escape(_niche_label)}.&rdquo;"
            else:
                _exec_headline += "."
        elif market_ready and evidence_status == "directional" and _niche_label:
            _exec_headline = f"A directional benchmark for &ldquo;{html.escape(_niche_label)}.&rdquo;"
        elif market_ready and evidence_status == "directional":
            if _niche_revenue > 0 and _listing_count:
                _exec_headline = (
                    f"The visible listings show {_money_short(_niche_revenue)} in monthly revenue "
                    f"across {_listing_count} listings."
                )
            elif _niche_revenue > 0:
                _exec_headline = f"The visible listings show {_money_short(_niche_revenue)} in monthly revenue."
            elif _listing_count:
                _exec_headline = f"The visible set covers {_listing_count} listings."
            else:
                _exec_headline = "The visible listings are the comparison set for this brand."
        elif market_mode == "dtc" and str(dataset.deck_payload.get("amazon_presence") or "") == "present":
            _exec_headline = f"{html.escape(target_brand_display)} already sells on Amazon."
        elif market_mode == "dtc":
            _exec_headline = f"An Amazon launch plan for {html.escape(target_brand_display)}."
        else:
            _exec_headline = f"{html.escape(target_brand_display)} on its own site."

        _exec_sub_text = (
            dataset.text_fields.get("executive_summary")
            or dataset.text_fields.get("market_summary")
            or ""
        )

        # Exec tiles — last tile becomes the month-24 session target when a growth plan is present,
        # otherwise "Avg price" as a soft fallback.
        _avg_price = (
            float(getattr(xray_report, "average_price", 0) or 0)
            if hasattr(xray_report, "average_price")
            else 0
        )
        # PR45: use distinct brand count, not row count.
        # `len(products)` is rows-after-sponsored-filter — every variant of
        # a multi-flavor parent listing counts separately, which inflates
        # the "top N brands" label. distinct_brand_count is computed in
        # helium10.py from the deduped parent set.
        _brand_count = int(getattr(xray_report, "distinct_brand_count", 0) or 0) or len(
            getattr(xray_report, "products", []) or []
        )
        _observed_price = str(target.get("price") or "").strip()
        if is_zero_dollar(_observed_price):
            _observed_price = ""
        _exec_tiles_html = ""
        if market_ready and _niche_revenue > 0:
            _brand_caption = (
                f"monthly · top {_brand_count} brands" if _brand_count else "monthly · supplied export"
            )
            _exec_tiles_html += (
                f'<div class="exec-tile is-primary">'
                f'<p class="lab">Category revenue</p>'
                f'<p class="val">{_money_short(_niche_revenue)}</p>'
                f'<p class="delta">{html.escape(_brand_caption)}</p>'
                f'</div>'
            )
        if market_ready and _niche_units > 0:
            _exec_tiles_html += (
                f'<div class="exec-tile">'
                f'<p class="lab">Units sold</p>'
                f'<p class="val">{_count_short(_niche_units)}</p>'
                f'<p class="delta">{html.escape(_units_caption)}</p>'
                f'</div>'
            )
        if not _exec_tiles_html and _existing_seller:
            from sales_support_agent.services.deck.existing_seller import focus_listing

            _focus = focus_listing(_amazon_listings)
            _focus_asin = str((_focus or {}).get("asin") or "").strip()
            _exec_tiles_html += (
                '<div class="exec-tile is-primary"><p class="lab">ASINs to focus</p>'
                f'<p class="val">{len(_amazon_listings) or 1}</p>'
                f'<p class="delta">{html.escape(_focus_asin or "matched catalog")}</p></div>'
            )
            if _focus and isinstance(_focus.get("rating"), (int, float)):
                _exec_tiles_html += (
                    '<div class="exec-tile"><p class="lab">Focus rating</p>'
                    f'<p class="val">{float(_focus["rating"]):.1f}</p>'
                    '<p class="delta">stars on the focus ASIN</p></div>'
                )
            if _focus and isinstance(_focus.get("review_count"), int):
                _exec_tiles_html += (
                    '<div class="exec-tile"><p class="lab">Focus reviews</p>'
                    f'<p class="val">{int(_focus["review_count"]):,}</p>'
                    '<p class="delta">review base on the focus ASIN</p></div>'
                )
            if _focus and isinstance(_focus.get("image_count"), int):
                _exec_tiles_html += (
                    '<div class="exec-tile"><p class="lab">Focus images</p>'
                    f'<p class="val">{int(_focus["image_count"])}</p>'
                    '<p class="delta">images on the focus listing</p></div>'
                )
        elif not _exec_tiles_html and market_mode == "dtc":
            if _observed_price and target.get("price_on_site"):
                _exec_tiles_html += (
                    f'<div class="exec-tile is-primary"><p class="lab">Price on the site</p>'
                    f'<p class="val">{html.escape(_observed_price)}</p>'
                    f'<p class="delta">stated on the store page</p></div>'
                )
            _exec_tiles_html += (
                '<div class="exec-tile"><p class="lab">Source</p>'
                '<p class="val">Store</p><p class="delta">products and positioning from the site</p></div>'
                '<div class="exec-tile"><p class="lab">Plan</p>'
                '<p class="val">Launch</p><p class="delta">Amazon entry, no competitor metrics</p></div>'
                '<div class="exec-tile"><p class="lab">Execution</p>'
                '<p class="val">Agency</p><p class="delta">software plus the Agency team on ads</p></div>'
            )
        elif not _exec_tiles_html and _observed_price and target.get("price_on_site"):
            _exec_tiles_html = (
                f'<div class="exec-tile is-primary"><p class="lab">Price on the site</p>'
                f'<p class="val">{html.escape(_observed_price)}</p>'
                f'<p class="delta">stated on the store page</p></div>'
            )
        if _has_growth and market_ready and (
            getattr(growth_plan_obj, "current_sessions_known", False) or _amazon_presence == "present"
        ):
            _exec_tiles_html += (
                f'<div class="exec-tile">'
                f'<p class="lab">Sessions today</p>'
                f'<p class="val">{_count_short(_current_sessions) if getattr(growth_plan_obj, "current_sessions_known", False) else "Unknown"}</p>'
                f'<p class="delta">{"estimated monthly · target" if getattr(growth_plan_obj, "current_sessions_known", False) else ("Launch baseline. No Amazon sessions yet." if launch_mode and str(dataset.deck_payload.get("amazon_presence") or "") == "absent" else ("Seller Central baseline required" if not launch_mode else "Session baseline is not confirmed."))}</p>'
                f'</div>'
                f'<div class="exec-tile is-primary">'
                f'<p class="lab">Sessions · 24mo</p>'
                f'<p class="val">{_count_short(_goal_sessions)}</p>'
                f'<p class="delta">target · 5-channel ramp</p>'
                f'</div>'
            )
        elif market_ready:
            _avg_listing_revenue = (
                float(getattr(xray_report, "average_revenue", 0) or 0)
                if hasattr(xray_report, "average_revenue")
                else (_niche_revenue / len(getattr(xray_report, "products", []) or [1]) if _niche_revenue else 0)
            )
            if _avg_price > 0:
                _exec_tiles_html += (
                    f'<div class="exec-tile">'
                    f'<p class="lab">Avg price</p>'
                    f'<p class="val">{_money_short(_avg_price)}</p>'
                    f'<p class="delta">category median</p>'
                    f'</div>'
                )
            if _avg_listing_revenue > 0:
                _sample_count = market_listing_count(xray_report)
                _sample_caption = (
                    f"monthly · {_sample_count} listings" if _sample_count else "monthly · supplied export"
                )
                _exec_tiles_html += (
                    f'<div class="exec-tile">'
                    f'<p class="lab">Avg per listing</p>'
                    f'<p class="val">{_money_short(_avg_listing_revenue)}</p>'
                    f'<p class="delta">{html.escape(_sample_caption)}</p>'
                    f'</div>'
                )

        # PR34: exec product card uses the real Amazon product image when
        # available. Falls back to a navy gradient tile + brand-letter
        # initials only when neither a scraped image_url nor a brand
        # placeholder asset is present.
        _target_image_url = str(target.get("image_url", "") or "").strip()
        _target_thumb_label = (target_brand_display[:6].upper() or "TGT") if target_brand_display else "TGT"
        if _target_image_url:
            _target_pic_inner = (
                f'<img src="{html.escape(_target_image_url)}" '
                f'alt="{html.escape(_trim_text(_clean_listing_title(str(target.get("title", "") or "Target product")), 80))}" '
                f'loading="lazy" />'
            )
        else:
            _target_pic_inner = (
                f'<div class="placeholder" data-label="{html.escape(_target_thumb_label)}">'
                f'{html.escape(_target_thumb_label)}</div>'
            )
        _shown_product_title = usable_product_title(
            str(target.get("title") or ""),
            brand=str(target.get("brand_name") or ""),
        ) or (str(target.get("brand_name") or "This brand").strip() if launch_mode else "the prospect listing")
        _product_title_attr = ""
        if _shown_product_title not in {"the launch product", "the prospect listing", "This brand"}:
            _product_title_attr = f' data-product-title="{html.escape(_shown_product_title, quote=True)}"'
        _target_meta_bits = []
        if target.get("asin"):
            _target_meta_bits.append(html.escape(str(target.get("asin"))))
        _rating_label = str(target.get("rating") or "").strip()
        if _rating_label and _rating_label.lower() not in {"n/a", "na", "unavailable", "unknown"}:
            _target_meta_bits.append(f"{html.escape(_rating_label)} ★")
        if target.get("review_count_label"):
            _target_meta_bits.append(html.escape(str(target.get("review_count_label"))))
        elif target.get("reviews"):
            _target_meta_bits.append(html.escape(str(target.get("reviews"))))
        _exec_product_html = (
            f'<div class="exec-product">'
            f'<div class="pic"{listing_image_marker(_target_image_url, required=not launch_mode or bool(_target_image_url))}>'
            f'<span class="label-tag">Target</span>'
            f'{_target_pic_inner}'
            f'</div>'
            f'<div>'
            f'<div class="name"{_product_title_attr}>{html.escape(_trim_text(_shown_product_title, 60))}</div>'
            f'<div class="meta">{" · ".join(_target_meta_bits) or "&nbsp;"}</div>'
            f'</div>'
            f'</div>'
        )

        if keyword_table_rows:
            _search_evidence_html = f"""
      <div class="search-grid">
        <div class="card">
          <div class="card-h">
            <h3>Top keyword opportunities</h3>
            <span class="meta">{html.escape(keyword_table_caption)}</span>
          </div>
          <div class="table-wrap"><table class="tbl">{keyword_table_html}</table></div>
        </div>
        <div style="display:flex;flex-direction:column;gap:14px">
          <div class="card">{search_title_html}</div>
          <div class="card">{search_copy_html}</div>
          {keyword_bubble_html if keyword_bubble_html else ""}
        </div>
      </div>"""
            _search_takeaway_html = f"""
      <div class="takeaway" style="margin-top:20px">
        <p class="lab">What this means</p>
        <p class="h">Search coverage creates the next testable opportunity.</p>
        <p>The title and bullets should use the highest-intent terms from this table.</p>
      </div>"""
        else:
            _search_evidence_html = (
                '<div class="takeaway market-takeaway" role="status">'
                '<p class="lab">Search evidence · Needs review</p>'
                '<p class="h">No reliable search-volume dataset is available yet.</p>'
                '<p>Connect Helium 10 or validate the automated product-type query before using keyword demand in a client forecast.</p>'
                '</div>'
            )
            _search_takeaway_html = ""

        # Pills below the exec headline — derived from data with safe fallbacks.
        _pills: list[str] = []
        try:
            top_products = list(getattr(xray_report, "products", []) or [])[:3]
            target_reviews = int(target.get("review_count") or 0)
            top3_avg_reviews = (
                sum(int(getattr(p, "review_count", 0) or 0) for p in top_products) / max(len(top_products), 1)
                if top_products else 0
            )
            if target_reviews and top3_avg_reviews and target_reviews >= top3_avg_reviews * 0.5:
                _pills.append("Reviews within striking distance of the top 3")
        except Exception:
            pass
        if _avg_price > 0:
            _pills.append("Mid-tier price band, no entrenched leader")
        if keyword_report and getattr(keyword_report, "total_search_volume", None):
            _kw_total = int(getattr(keyword_report, "total_search_volume", 0) or 0)
            if _kw_total:
                _pills.append(f"Search demand strong · {_count_short(_kw_total)} monthly searches")
        if _has_growth:
            _phase_count = 4
            _channel_count = len(getattr(growth_plan_obj, "channels", []) or [])
            _pills.append(f"{_channel_count} channels mapped · {_phase_count} phases")
        if _existing_seller:
            _pills = ["Live Amazon catalog", "Focus the strongest ASINs", "Ads on current listings"]
        elif not _pills:
            _listing_total = len(getattr(xray_report, "products", []) or [])
            if market_mode == "dtc":
                _pills = ["Sells on its own site", "Amazon launch plan", "Agency execution"]
            elif market_ready and _listing_total > 0:
                _pills = [
                    f"{_listing_total} listings tracked",
                    "Mid-tier price band",
                    "Page-one competitors mapped",
                ]
            else:
                _pills = ["Sells on its own site" if launch_mode else "Listing in review", "Amazon benchmark withheld"]
        _pills_html = "".join(
            f'<span class="exec-pill"><span class="dot"></span>{html.escape(p)}</span>'
            for p in _pills[:4]
        )

        # Findings strip (3 cards). Take 1 strength + 1 gap and pair with
        # either the growth opportunity or a third gap as fallback.
        def _finding_card(num: str, lab: str, head: str, body: str, *, listing: bool = False) -> str:
            marker = ' data-finding="listing"' if listing else ""
            return (
                f'<article class="finding"{marker}>'
                f'<div class="ic">{num}</div>'
                f'<p class="lab">{html.escape(lab)}</p>'
                f'<h3 class="h">{html.escape(head)}</h3>'
                f'<p class="body">{html.escape(body)}</p>'
                f'</article>'
            )

        def _split_text(text: str, limit: int = 64) -> tuple[str, str]:
            cleaned = re.sub(r"\s+", " ", text).strip()
            if len(cleaned) <= limit:
                return cleaned, ""
            window = cleaned[:limit]
            sentence_at = max(window.rfind(". "), window.rfind("? "), window.rfind("! "))
            if sentence_at >= 20:
                return window[: sentence_at + 1].strip(), cleaned[sentence_at + 2 :].strip()
            space = window.rfind(" ")
            if space >= 12:
                return window[:space].strip(), cleaned[space + 1 :].strip()
            return window.strip(), cleaned[limit:].strip()

        def _first_text(items: list, default: str) -> tuple[str, str]:
            """Extract (heading, body) from a strength/gap item which may be a
            dict, a dataclass, or a plain string."""
            if not items:
                return default, ""
            first = items[0]
            if isinstance(first, dict):
                return str(first.get("title") or first.get("label") or default), str(first.get("description") or first.get("body") or "")
            if hasattr(first, "title") and hasattr(first, "description"):
                return str(getattr(first, "title", "") or default), str(getattr(first, "description", "") or "")
            text = str(first)
            # Try to split "Title — body" or "Title: body"
            for sep in (" — ", " - ", ": "):
                if sep in text:
                    h, b = text.split(sep, 1)
                    return h.strip(), b.strip()
            return _split_text(text)

        _strength_h, _strength_b = _first_text(target_strengths, "Strong fundamentals")
        _gap_h, _gap_b = _first_text(target_gaps, "Coverage gaps")
        _findings_html_parts = [
            _finding_card("①", "What's working", _strength_h, _strength_b or "The product fundamentals are in place."),
            _finding_card("②", "What's missing", _gap_h, _gap_b or "There's coverage to add before scaling traffic."),
        ]
        if _has_growth:
            _delta = max(0, _goal_sessions - _current_sessions)
            _multiplier = (_goal_sessions / max(_current_sessions, 1)) if _current_sessions > 0 else 0
            _multi_text = f"{_multiplier:.0f}× sessions in up to 24 months" if _multiplier >= 2 else f"+{_count_short(_delta)} sessions in up to 24 months"
            _findings_html_parts.append(
                _finding_card(
                    "③",
                    "The opportunity",
                    _multi_text,
                    f"5-channel roadmap closes the gap from {_count_short(_current_sessions)} → {_count_short(_goal_sessions)} monthly sessions over up to 24 months.",
                )
            )
        else:
            _h2, _b2 = _first_text(
                target_gaps[1:] if len(target_gaps) > 1 else [],
                "The next listing gap",
            )
            _findings_html_parts.append(
                _finding_card(
                    "③",
                    "The opportunity",
                    _h2,
                    _b2 or "The next gap is on this listing, before more traffic is added.",
                )
            )
        if _amazon_presence == "present":
            from sales_support_agent.services.deck.existing_seller import listing_findings

            def _target_listing_facts(card: dict) -> dict:
                def _as_float(value: object) -> float | None:
                    match = re.search(r"\d+(?:\.\d+)?", str(value or ""))
                    return float(match.group(0)) if match else None

                def _as_int(value: object) -> int | None:
                    match = re.search(r"\d[\d,]*", str(value or ""))
                    return int(match.group(0).replace(",", "")) if match else None

                return {
                    "asin": str(card.get("asin") or "").strip(),
                    "title": str(card.get("title") or "").strip(),
                    "rating": _as_float(card.get("rating")),
                    "review_count": _as_int(card.get("review_count") or card.get("reviews") or card.get("review_count_label")),
                    "price": str(card.get("price") or card.get("price_label") or "").strip(),
                    "image_count": card.get("image_count") if isinstance(card.get("image_count"), int) else None,
                    "image_url": str(card.get("image_url") or "").strip(),
                }

            _finding_rows = list(_amazon_listings)
            if len(listing_findings(_finding_rows)) < 3:
                _finding_rows = [_target_listing_facts(target), *_finding_rows]
            _listing_cards = listing_findings(_finding_rows)
            _marks = ("①", "②", "③")
            _findings_html = "".join(
                _finding_card(mark, card["label"], card["head"], card["body"], listing=True)
                for mark, card in zip(_marks, _listing_cards)
            )
        else:
            _findings_html = "".join(_findings_html_parts)

        # Rail lists only sections this deck actually renders, numbered in order.
        _show_ads = not (_existing_seller and not _has_keyword_data)
        _section_plan: list[tuple[str, str]] = [
            ("sec-01", "Market" if market_ready else "Brand"),
            ("sec-02", "Live ASINs" if _existing_seller else ("Market entry" if launch_mode else "Target listing")),
        ]
        if market_ready:
            _section_plan.append(("sec-03", "Competitors"))
        if _show_ads:
            _section_plan.append((
                "sec-04",
                "Catalog ads" if _existing_seller else ("Channel plan" if _dtc_channel_plan else "Search behavior"),
            ))
        if _has_growth:
            _section_plan.append(("sec-05", "Growth plan"))
        _section_plan.append((
            "sec-06",
            "Listing images" if _existing_seller else ("Launch page" if launch_mode else "Conversion & PDP"),
        ))
        _section_plan.extend((
            ("sec-07", "Service offerings"),
            ("sec-08", "How it works"),
            ("sec-09", "Case studies"),
        ))
        if include_recommended_plan:
            _section_plan.append(("sec-10", "Offer & pricing"))
        _sec_num = {anchor: f"{index:02d}" for index, (anchor, _label) in enumerate(_section_plan, start=1)}
        _rail_total = 1 + len(_section_plan)
        def _rail_item(
            href: str,
            num: str,
            label: str,
            *,
            optional: bool = False,
            disabled: bool = False,
            summary_class: str = "",
            active: bool = False,
        ) -> str:
            cls = "rail-item"
            if summary_class:
                cls += f" {summary_class}"
            if active:
                cls += " active"
            if disabled:
                cls += " is-disabled"
            href_attr = "#" if disabled else f"#{href}"
            click_attr = ' onclick="event.preventDefault();return false;"' if disabled else ""
            aria_attr = ' aria-disabled="true" tabindex="-1"' if disabled else ""
            return (
                f'<li><a class="{cls}" href="{href_attr}"{click_attr}{aria_attr}>'
                f'<span class="num">{num}</span>{html.escape(label)}'
                + ('<span class="opt-dot" title="optional"></span>' if optional else '')
                + '</a></li>'
            )

        _rail_items_html = _rail_item("summary", "★", "Executive summary", summary_class="is-summary", active=True)
        for _anchor, _label in _section_plan:
            _rail_items_html += _rail_item(_anchor, _sec_num[_anchor], _label, optional=_anchor == "sec-10")

        def _section_divider(anchor: str, num: str, eyebrow: str, head: str, thesis: str, bullets: list[str]) -> str:
            return (
                f'<div class="section-divider" id="{anchor}">'
                f'<div class="sd-num">{num}</div>'
                f'<div>'
                f'<p class="sd-eye">{html.escape(eyebrow)}</p>'
                f'<h2 class="sd-h">{html.escape(head)}</h2>'
                f'<p class="sd-thesis">{html.escape(thesis)}</p>'
                f'</div>'
                f'<ul class="sd-bullets">'
                + "".join(f"<li>{html.escape(b)}</li>" for b in bullets)
                + '</ul>'
                f'</div>'
            )
        # ---- Section dividers ----
        _market_thesis = (
            "The totals below are the uploaded Xray sample."
            if _market_sample_note
            else "A snapshot of category economics: who's selling, what they sell for, and how concentrated the revenue actually is."
        )
        if market_ready:
            _listed = len(getattr(xray_report, "products", []) or [])
            _div_market = _section_divider(
                "sec-01", _sec_num["sec-01"], "Section · The market",
                f"{category_label} at a glance" if category_label else "The category at a glance",
                _market_thesis,
                [
                    "Category metrics",
                    f"Top {min(_listed, 11)} brands" if _listed else "Supplied listings",
                    "Distribution",
                ],
            )
        else:
            _div_market = _section_divider(
                "sec-01", _sec_num["sec-01"], "Section · The brand",
                f"What {target_brand_display} publishes on its site",
                "What the brand publishes on its own site.",
                ["Store description", "Price when the page states one", "Live listings"],
            )
        if _existing_seller:
            _div_target = _section_divider(
                "sec-02", _sec_num["sec-02"],
                "Section · Live catalog",
                f"Which ASINs {target_brand_display} should focus on",
                "Rating and review position for the listings Amazon returned.",
                ["Focus ASIN", "Rating and reviews", "Matched listings"],
            )
        elif market_mode == "dtc":
            _div_target = _section_divider(
                "sec-02", _sec_num["sec-02"],
                "Section · Market entry",
                f"Where {target_brand_display} can enter",
                "What the store already shows, and what an Amazon page still has to include.",
                ["Store positioning", "What is already clear", "What the launch page needs"]
                if (target_strengths or target_gaps)
                else ["Store", "Channel plan"],
            )
        else:
            _div_target = _section_divider(
                "sec-02", _sec_num["sec-02"],
                "Section · Market entry" if launch_mode else "Section · Target listing",
                f"Where {target_brand_display} can enter" if launch_mode else f"Where {target_brand_display} stands today",
                (
                    "A side-by-side of the store product against the category benchmark, with what already signals well and what has to be built before market entry."
                    if launch_mode
                    else "A side-by-side of your listing against the category benchmark, with what's working and what's missing in plain English."
                ),
                ["Comparison panel", "What's working", "What's missing"],
            )
        _div_competitors = _section_divider(
            "sec-03", _sec_num.get("sec-03", "03"), "Section · Competitive landscape",
            "Who owns the page-one real estate",
            "The top brands competing for the same buyer, by revenue, share, BSR, and review density.",
            ["Top 10 ranked", "Share of category", "Where you fit"],
        ) if market_ready else ""
        if _existing_seller and not _show_ads:
            _div_search = ""
        elif _existing_seller:
            _div_search = _section_divider(
                "sec-04", _sec_num["sec-04"], "Section · Catalog ads",
                f"How ads work on {target_brand_display}'s live listings",
                "Sponsored ads sit on the current catalog. Anata's software tracks conversion once the account is connected.",
                ["Focus ASIN", "Search terms", "Conversion tracking"],
            )
        elif _dtc_channel_plan:
            _div_search = _section_divider(
                "sec-04", _sec_num["sec-04"], "Section · Channel plan",
                f"How {target_brand_display} would enter Amazon",
                "Products, positioning, and the channel plan from the store. The software and Agency team launch and run ads.",
                ["Store positioning", "Channel plan", "Agency execution"],
            )
        else:
            _div_search = _section_divider(
                "sec-04", _sec_num["sec-04"], "Section · Search behavior",
                "How buyers find products like yours",
                "Keyword volume, ranking position, and the search-intent terms your title is missing.",
                ["Keyword opportunities", "Title and bullet coverage", "Support-term demand"],
            )
        _div_growth = _section_divider(
            "sec-05", _sec_num.get("sec-05", "05"), "Section · Growth plan · Optional",
            "24-month growth plan",
            "The actions activated in each phase and the monthly traffic each channel must contribute toward the competitor benchmark. These figures are directional estimates.",
            ["4-phase roadmap", "Traffic by channel", "Competitor benchmark"],
        ) if _has_growth else ""
        if _existing_seller:
            _div_conversion = _section_divider(
                "sec-06", _sec_num["sec-06"],
                "Section · Listing and images",
                "Listing and image improvements on the live ASINs",
                "Image and listing work is tied to the ASINs above.",
                ["Image stack", "Live listing", "Proof frames"],
            )
        elif market_mode == "dtc":
            _div_conversion = _section_divider(
                "sec-06", _sec_num["sec-06"],
                "Section · Launch page",
                "What to build before launch",
                "The Amazon listing, the image stack, and the measurement setup.",
                ["Launch page", "Listing recommendations", "Creative recommendations"],
            )
        else:
            _div_conversion = _section_divider(
                "sec-06", _sec_num["sec-06"],
                "Section · Launch page" if launch_mode else "Section · Conversion & PDP",
                "What to build before launch" if launch_mode else "Where the listing needs to improve",
                (
                    "What the category benchmark already does, and what this brand still has to build. Nothing here assumes an Amazon listing."
                    if launch_mode
                    else "Visual proof of what the benchmark does that you don't, plus prioritized CRO and creative recommendations."
                ),
                ["Visual benchmark", "CRO recs", "Creative recs"],
            )
        _div_offerings = _section_divider(
            "sec-07", _sec_num["sec-07"], "Section · Service offerings",
            "Integrated support model — what we do",
            "Amazon, TikTok Shop, Shopify, fulfillment, and shipping.",
            ["Amazon", "TikTok · Shopify", "3PL · Shipping OS"],
        )
        _div_method = _section_divider(
            "sec-08", _sec_num["sec-08"], "Section · How it works",
            "One operating loop: Sync, Analyze, Decide, Act, Confirm",
            "How Anata Intelligence turns marketplace data into actions every day, with human approval on higher-risk changes.",
            ["5-step loop", "Daily work", "Approval guardrails"],
        )
        _div_proof = _section_divider(
            "sec-09", _sec_num["sec-09"], "Section · Case studies",
            "Brands that run on Anata",
            "Published client results.",
            ["Client results", "Published sources"],
        )
        if include_recommended_plan and _include_trial:
            _div_offers = _section_divider(
                "sec-10", _sec_num["sec-10"], "Section · Offer & pricing · Optional",
                "Platform first. Operators are optional.",
                "A free 14-day trial, then plans from $99/mo. Add Anata's operators for done-for-you execution.",
                ["Free 14-day trial", "Operator add-ons", "Next steps"],
            )
        elif include_recommended_plan:
            _div_offers = _section_divider(
                "sec-10", _sec_num["sec-10"], "Section · Offer & pricing · Optional",
                "Selected engagement",
                "The commercial terms below are the offer selected for this brand.",
                ["Selected offer", "Next steps"],
            )
        else:
            _div_offers = ""
        _meta_title = html.escape(str(share_preview.get("title") or title), quote=True)
        _meta_description = html.escape(str(share_preview.get("description") or _exec_sub_text or ""), quote=True)
        _meta_url = html.escape(str(share_preview.get("url") or public_url or ""), quote=True)
        _meta_image = html.escape(str(share_preview.get("preview_image_url") or preview_image_url or ""), quote=True)
        _social_meta = f"""
  <meta property="og:title" content="{_meta_title}">
  <meta property="og:description" content="{_meta_description}">
  <meta property="og:type" content="website">
  {f'<meta property="og:url" content="{_meta_url}">' if _meta_url else ''}
  {f'<meta property="og:image" content="{_meta_image}">' if _meta_image else ''}
  {f'<meta property="og:image:width" content="1200"><meta property="og:image:height" content="630">' if _meta_image else ''}
  <meta name="twitter:card" content="summary_large_image">
  <meta name="twitter:title" content="{_meta_title}">
  <meta name="twitter:description" content="{_meta_description}">
  {f'<meta name="twitter:image" content="{_meta_image}">' if _meta_image else ''}
"""
        _support_tokens: list[str] = []
        if target.get("image_supported"):
            _support_tokens.append("image")
        if target.get("price_supported") or target.get("price_on_site"):
            _support_tokens.append("price")
        if target.get("reviews_supported"):
            _support_tokens.append("reviews")
        if target.get("specs_supported"):
            _support_tokens.append("specs")
        if str(target.get("description") or "").strip():
            _support_tokens.append("description")
        _store_category = html.escape(str(target.get("store_category") or ""), quote=True)
        _support_meta = (
            f'<meta name="anata-market-mode" content="{html.escape(market_mode, quote=True)}">'
            f'<meta name="anata-store-category" content="{_store_category}">'
            f'<meta name="anata-scraped-support" content="{" ".join(_support_tokens)}">'
            f'<meta name="anata-category-family" content="{html.escape(category_family(str(target.get("store_category") or "")), quote=True)}">'
            f'<meta name="anata-brand" content="{html.escape(str(target.get("brand_name") or ""), quote=True)}">'
        )
        _listing_titles = []
        for _listing in _amazon_listings:
            _raw_title = str(_listing.get("title") or "").strip()
            if _raw_title and _raw_title not in _listing_titles:
                _listing_titles.append(_raw_title)
        if _listing_titles:
            _support_meta += (
                '<meta name="anata-listing-titles" content="'
                + " || ".join(html.escape(item, quote=True) for item in _listing_titles)
                + '">'
            )
        _coverage_cards = ""
        if search_title_html:
            _coverage_cards += f'<div class="card">{search_title_html}</div>'
        if search_copy_html:
            _coverage_cards += f'<div class="card">{search_copy_html}</div>'
        from sales_support_agent.services.deck.existing_seller import ads_html, catalog_html, creative_html

        if _existing_seller and _show_ads:
            _search_slide = (
                f'<section class="slide" data-screen-label="{_sec_num["sec-04"]} Catalog ads">'
                '<header class="slide-head"><div class="heading-stack">'
                '<p class="eyebrow">Catalog ads</p>'
                '<h2 class="slide-title">Ads structure for the live catalog</h2></div>'
                '<p class="caption">Built from the matched ASINs.</p></header>'
                f'{ads_html(_amazon_listings)}'
                '</section>'
            )
        elif _existing_seller:
            _search_slide = ""
        elif _dtc_channel_plan:
            _search_slide = render_dtc_channel_plan(
                target_brand_display,
                str(target.get("description") or ""),
            )
        else:
            _keyword_grid = (
                f'<div class="metric-grid cols-4" style="margin-bottom:22px">{keyword_summary_html}</div>'
                if keyword_summary_html else ""
            )
            _rank_block = (
                f'<div style="margin-top:24px">{keyword_rank_summary_html}</div>'
                if keyword_rank_summary_html else ""
            )
            if _has_keyword_data and _coverage_cards:
                _search_body = (
                    '<div class="search-grid"><div class="card">'
                    '<div class="card-h"><h3>Top keyword opportunities</h3>'
                    f'<span class="meta">{html.escape(keyword_table_caption)}</span></div>'
                    f'<div class="table-wrap"><table class="tbl">{keyword_table_html}</table></div>'
                    '</div><div style="display:flex;flex-direction:column;gap:14px">'
                    f'{_coverage_cards}'
                    f'{keyword_bubble_html if keyword_bubble_html else ""}'
                    '</div></div>'
                    + _search_takeaway_html
                )
            elif _has_keyword_data:
                _search_body = _search_evidence_html + _search_takeaway_html
            else:
                _search_body = (
                    '<div class="takeaway market-takeaway" role="status">'
                    '<p class="lab">Search evidence</p>'
                    '<p class="h">No keyword export is attached.</p>'
                    '<p>Search volume stays out of this deck until a keyword export is supplied.</p>'
                    '</div>'
                )
            _search_slide = f"""
    <section class="slide" data-screen-label="{_sec_num.get('sec-04', '04')} Search behavior">
      <header class="slide-head">
        <div class="heading-stack">
          <p class="eyebrow">Keyword and customer search objective</p>
          <h2 class="slide-title">How buyers find products like yours</h2>
        </div>
        <p class="caption">{html.escape(dataset.text_fields.get("seo_summary") or "")}</p>
      </header>
      {_keyword_grid}
      {_search_body}
      {_rank_block}
    </section>"""
        _market_heading = category_label or "the supplied export"
        _market_summary_html = f"""
    <section class="slide" data-screen-label="{_sec_num['sec-01']} Market summary">
      <header class="slide-head">
        <div class="heading-stack">
          <p class="eyebrow">Market summary</p>
          <h2 class="slide-title">Summary of "{html.escape(_market_heading)}"</h2>
        </div>
        <p class="caption">{html.escape(dataset.text_fields.get("market_summary") or "")}</p>
        {f'<p class="caption" data-market-sample="xray">{html.escape(_market_sample_note)}</p>' if _market_sample_note else ''}
      </header>
      {f'<div class="metric-grid cols-6" style="margin-bottom:22px">{market_summary_html}</div>' if market_summary_html else ''}
      <div class="takeaway market-takeaway">
          <p class="lab">What this means</p>
          <p class="h">Where the category sits today.</p>
          <p>{html.escape(dataset.text_fields.get("advertising_summary") or dataset.text_fields.get("market_summary") or "Pulled from Helium 10 Xray over the visible market set.")}</p>
      </div>
      <div class="market-table-full">
        <div class="card-h">
          <h3>Competitor revenue breakdown</h3>
          <div class="seg niche-toggle" role="tablist" aria-label="Competitor breakdown view">
            <button type="button" class="niche-toggle-btn active" data-niche-view="asin" aria-pressed="true">By ASIN</button>
            <button type="button" class="niche-toggle-btn" data-niche-view="brand" aria-pressed="false">By Brand</button>
          </div>
        </div>
        <table class="tbl niche-table" data-niche-view-target>
          <thead><tr><th data-asin-only>Product</th><th data-brand-only hidden>Brand</th><th class="num-col">Price</th><th class="num-col">Revenue</th><th class="num-col">Est. sessions</th><th class="num-col">Share</th></tr></thead>
          <tbody data-view="asin">{niche_table_rows}</tbody>
          <tbody data-view="brand" hidden>{niche_table_brand_rows}</tbody>
        </table>
      </div>
      {distribution_block}
    </section>
"""
        if _existing_seller:
            _target_columns = ""
        elif launch_mode and not target_strengths and not target_gaps:
            _target_columns = ""
        else:
            _target_columns = f"""
      <div class="two-col even" style="margin-top:24px">
        <div>
          <h3 style="font-size:14px;font-weight:700;margin:0 0 10px;color:#4d7a5d;letter-spacing:-0.01em">{'What the product already signals well' if launch_mode else "What's working"}</h3>
          <ul class="cklist good">{target_strength_html}</ul>
        </div>
        <div>
          <h3 style="font-size:14px;font-weight:700;margin:0 0 10px;color:#a55c5c;letter-spacing:-0.01em">{'What needs to be built before launch' if launch_mode else "What's missing"}</h3>
          <ul class="cklist bad">{target_gap_html}</ul>
        </div>
      </div>
"""
        _market_block = _market_summary_html if market_ready else _brand_site_html
        _competitor_block = ""
        if market_ready:
            _competitor_block = _div_competitors + f"""
    <section class="slide" data-screen-label="{_sec_num.get('sec-03', '03')} Competitors">
      <header class="slide-head">
        <div class="heading-stack">
          <p class="eyebrow">Competitor landscape</p>
          <h2 class="slide-title">Who owns the page-one real estate</h2>
        </div>
        <p class="caption">{html.escape("Top qualified brands by modeled 30-day revenue.")}</p>
      </header>
      <div class="table-wrap">{competitor_landscape_table}</div>
    </section>
"""

        return f"""<!doctype html>
<html lang="en" data-design-system="anata-public-report-v1">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{html.escape(title)}</title>
  {_support_meta}
  {_social_meta}
  {favicon_link}
  <style>{stylesheet}</style>
</head>
<body>
<a class="public-report-skip" href="#summary">Skip to strategy summary</a>

<div class="app">

  <!-- ============= LEFT RAIL ============= -->
  <aside class="rail" id="rail">
    <div class="rail-brand">
      <div class="rail-logo">{monogram or 'a'}</div>
      <div>
        <div class="rail-brand-name">Anata</div>
        <div class="rail-brand-sub">Strategy deck</div>
      </div>
    </div>

    <div class="rail-eye">Contents</div>
    <ul class="rail-list">{_rail_items_html}</ul>

    <div class="rail-progress" aria-hidden="true"><span id="rail-progress-bar"></span></div>
    <div class="rail-progress-label"><span id="rail-progress-text">Section 1 of {_rail_total}</span><span id="rail-pct">12%</span></div>

    <div class="rail-foot">
      <a class="rail-util" id="rail-open-story" href="#" onclick="event.preventDefault();window.open(location.pathname.replace(/\\/$/, '') + '/story', '_blank');return false;">Open one-pager <span class="arrow">↗</span></a>
      <a class="rail-util" id="rail-print" href="#" onclick="event.preventDefault();window.print();return false;">Print PDF <span class="arrow">↗</span></a>
      <a class="rail-util" id="rail-copy" href="#" aria-describedby="rail-copy-status">Copy link <span class="arrow">⧉</span></a>
      <a class="rail-util primary" href="#sec-08">Get started <span class="arrow">→</span></a>
      <span id="rail-copy-status" class="rail-copy-status" aria-live="polite"></span>
    </div>
  </aside>

  <!-- ============= CONTENT ============= -->
  <main class="content" id="deck-content">

    <!-- ===== EXECUTIVE SUMMARY ===== -->
    <!-- PR34: target product card moved to the header row (top-right)
         next to the headline + sub-copy. Tiles now span the full width
         below so all 4 stats line up uniformly. -->
    <section class="exec" id="summary" data-screen-label="00 Executive summary">
      <div class="exec-header">
        <div class="exec-headline">
          <p class="exec-eyebrow">Strategy summary · {html.escape(target_brand_display)}</p>
          <h1 class="exec-title">{_exec_headline}</h1>
          <p class="exec-sub">{html.escape(_exec_sub_text)}</p>
        </div>
        {_exec_product_html}
      </div>
      <div class="exec-grid">
        <div class="exec-tiles">{_exec_tiles_html}</div>
      </div>
      <div class="exec-pills">{_pills_html}</div>
      {_evidence_banner}
      <div class="exec-cta-row">
        <span class="next">Start here</span>
        <span class="target">{"Walk through the live catalog →" if _existing_seller else ("Walk through the launch plan →" if market_mode == "dtc" else "Walk through the category →")}</span>
        <span class="spacer"></span>
        <a class="scroll-link" href="#sec-01">Section 01 · {"Brand" if market_mode == "dtc" else "Market"}</a>
        {('<a class="scroll-link" href="#sec-05">Section 05 · Growth plan</a>' if _has_growth else "")}
        {('<a class="scroll-link" href="#sec-08">Section 08 · Offers</a>' if include_recommended_plan else "")}
      </div>
    </section>

    <div class="findings">{_findings_html}</div>

    <!-- ===== 01 MARKET OR BRAND SITE ===== -->
    {_div_market}
    {_market_block}

    <!-- ===== 02 TARGET LISTING ===== -->
    {_div_target}
    <section class="slide" data-screen-label="{_sec_num['sec-02']} {'Live ASINs' if _existing_seller else ('Market entry' if launch_mode else 'Target listing')}">
      <header class="slide-head">
        <div class="heading-stack">
          <p class="eyebrow">{'Live catalog' if _existing_seller else ('From the site' if not market_ready else ('Market entry benchmark' if launch_mode else 'Target listing opportunities'))}</p>
          <h2 class="slide-title">{'Which ASINs to focus on' if _existing_seller else ('What the site already shows' if not market_ready else ('Launch benchmark opportunities' if launch_mode else 'Your listing vs. the benchmark'))}</h2>
        </div>
        <p class="caption">{html.escape(dataset.text_fields.get("hero_product_snapshot") or "")}</p>
      </header>

      {catalog_html(_amazon_listings) if _existing_seller else ''}

      {f'<div class="target-panel target-panel-full">{comparison_table_html}</div>' if market_ready else ''}

      {_target_columns}

      {margin_snapshot_html}
    </section>

    <!-- ===== 03 COMPETITORS ===== -->
    {_competitor_block}

    <!-- ===== 04 SEARCH BEHAVIOR OR DTC CHANNEL PLAN ===== -->
    {_div_search}
    {_search_slide}

    <!-- ===== 05 GROWTH PLAN (optional) ===== -->
    {_div_growth}
    {growth_plan_html}

    <!-- ===== 06 CONVERSION ===== -->
    {_div_conversion}
    <section class="slide slide-conversion" data-screen-label="{_sec_num['sec-06']} {'Listing images' if _existing_seller else ('Launch page' if launch_mode else 'Conversion and PDP')}">
      <header class="slide-head">
        <div class="heading-stack">
          <p class="eyebrow">{'Listing and images' if _existing_seller else ('Launch page' if launch_mode else 'Conversion &amp; PDP')}</p>
          <h2 class="slide-title">{'Listing and image improvements' if _existing_seller else ('What to build before launch' if launch_mode else 'Where the listing needs to improve')}</h2>
        </div>
        <p class="caption"></p>
      </header>

      {creative_html(_amazon_listings) if _existing_seller else ''}

      <div class="two-col">
        <div class="takeaway">
          <p class="lab">What this means</p>
          <p class="h">{'Image and listing work stays on the ASINs above.' if _existing_seller else ('The launch page is still ahead of this brand.' if launch_mode and str(dataset.deck_payload.get('amazon_presence') or '') == 'absent' else ('The product page is the next build.' if launch_mode else 'PDP mechanics, not the product, are the unlock.'))}</p>
          <p>{html.escape((dataset.text_fields.get("expected_impact_summary") or "Closing CRO + creative gaps lifts conversion without changing product, price, or supply chain. The benchmark sets the ceiling — copy what's working.")[:300])}</p>
        </div>
        <div>
          {render_visual_proof_panel(
              target=target,
              best_seller=best_seller,
              cro_recommendations=[],
              creative_recommendations=[],
              missing_image_asset="",
              launch_mode=launch_mode,
          )}
        </div>
      </div>

      <div class="rec-grid" style="margin-top:24px">
        <div class="rec-card">
          <h3>CRO recommendations</h3>
          <ul>{''.join(_render_recommendation_item(item) for item in cro_recommendations)}</ul>
        </div>
        <div class="rec-card">
          <h3>Creative recommendations</h3>
          <ul>{''.join(_render_recommendation_item(item) for item in creative_recommendations)}</ul>
        </div>
      </div>

      {f'<div class="gallery">{gallery_html}</div>' if gallery_html else ''}
    </section>

    <!-- ===== 07 SERVICE OFFERINGS ===== -->
    {_div_offerings}
    {offering_html}

    <!-- ===== 08 HOW IT WORKS ===== -->
    {_div_method}
    {methodology_html}

    <!-- ===== 09 CASE STUDIES ===== -->
    {_div_proof}
    {case_studies_html}

    <!-- ===== 10 OFFER & PRICING (optional) ===== -->
    {_div_offers}
    {recommended_plan_html}

    {advisement_cta_html}

  </main>
</div>

  <dialog class="deck-lightbox" id="deck-lightbox" aria-label="Expanded image">
    <button type="button" class="deck-lightbox-close" aria-label="Close expanded image">×</button>
    <img alt="" />
    <p></p>
  </dialog>

  <script>
    // ---- Rail active-section + progress on scroll ----
    (function() {{
      const railItems = document.querySelectorAll('.rail-item');
      const progressBar = document.getElementById('rail-progress-bar');
      const progressText = document.getElementById('rail-progress-text');
      const progressPct = document.getElementById('rail-pct');

      // Build sections from rail items so we don't drift if growth/offers are absent.
      const sections = Array.from(railItems).map(it => {{
        const a = it.querySelector('a') || it;
        const href = a.getAttribute('href') || '';
        return {{
          id: href.replace('#', ''),
          name: (a.textContent || '').replace(/\\s+/g, ' ').trim(),
        }};
      }});

      function setActive(idx) {{
        railItems.forEach((it, i) => {{
          const a = it.querySelector('a') || it;
          a.classList.toggle('active', i === idx);
        }});
        const pct = Math.round(((idx + 1) / sections.length) * 100);
        if (progressBar) progressBar.style.width = pct + '%';
        if (progressText && sections[idx]) progressText.textContent = sections[idx].name;
        if (progressPct) progressPct.textContent = pct + '%';
      }}

      const observer = new IntersectionObserver((entries) => {{
        let bestIdx = -1, bestY = Infinity;
        entries.forEach(e => {{
          if (e.isIntersecting) {{
            const idx = sections.findIndex(s => s.id === e.target.id);
            const y = e.boundingClientRect.top;
            if (idx >= 0 && y >= -200 && y < bestY) {{ bestY = y; bestIdx = idx; }}
          }}
        }});
        if (bestIdx >= 0) setActive(bestIdx);
      }}, {{ rootMargin: '-10% 0px -60% 0px', threshold: [0, 0.25, 0.5, 1] }});

      sections.forEach(s => {{
        const el = document.getElementById(s.id);
        if (el) observer.observe(el);
      }});

      // Smooth scroll on rail clicks
      document.querySelectorAll('a[href^="#"]').forEach(a => {{
        a.addEventListener('click', (e) => {{
          const id = a.getAttribute('href').slice(1);
          const t = document.getElementById(id);
          if (t) {{ e.preventDefault(); t.scrollIntoView({{ behavior: 'smooth', block: 'start' }}); }}
        }});
      }});
    }})();

    // ---- ASIN/Brand toggle on the niche table ----
    document.querySelectorAll('.niche-toggle').forEach((toggleRoot) => {{
      const slide = toggleRoot.closest('.slide');
      toggleRoot.querySelectorAll('button').forEach((button) => {{
        button.addEventListener('click', () => {{
          const view = button.dataset.nicheView;
          toggleRoot.querySelectorAll('button').forEach((node) => {{
            const isActive = node === button;
            node.classList.toggle('active', isActive);
            node.setAttribute('aria-pressed', isActive ? 'true' : 'false');
          }});
          slide?.querySelectorAll('tbody[data-view]').forEach((tbody) => {{
            tbody.hidden = tbody.dataset.view !== view;
          }});
          slide?.querySelectorAll('[data-asin-only]').forEach((node) => {{
            node.hidden = view !== 'asin';
          }});
          slide?.querySelectorAll('[data-brand-only]').forEach((node) => {{
            node.hidden = view !== 'brand';
          }});
        }});
      }});
    }});

    // ---- Service offerings tabs (PR33: matches deck.css `.off-tabs`/`.off-pane`) ----
    document.querySelectorAll('#off-tabs').forEach((tabsRoot) => {{
      tabsRoot.querySelectorAll('button').forEach((button) => {{
        button.addEventListener('click', () => {{
          const target = button.dataset.off;
          const section = tabsRoot.closest('.slide');
          tabsRoot.querySelectorAll('button').forEach((node) => node.classList.toggle('active', node === button));
          section?.querySelectorAll('.off-pane').forEach((pane) => {{
            pane.hidden = pane.dataset.pane !== target;
          }});
        }});
      }});
    }});

    // ---- Embedded resource (Canva / case study) tabs ----
    document.querySelectorAll('.embedded-tabs').forEach((tabsRoot) => {{
      tabsRoot.querySelectorAll('.embedded-tab').forEach((button) => {{
        button.addEventListener('click', () => {{
          const target = button.dataset.tab;
          const section = tabsRoot.closest('.embedded-resource-section');
          section?.querySelectorAll('.embedded-tab').forEach((node) => node.classList.toggle('is-active', node === button));
          section?.querySelectorAll('.embedded-panel').forEach((panel) => {{
            const isActive = panel.dataset.panel === target;
            panel.classList.toggle('is-active', isActive);
            panel.hidden = !isActive;
          }});
        }});
      }});
    }});

    // ---- Growth plan funnel tabs (PR34: matches .funnel-tabs / .funnel-tab) ----
    document.querySelectorAll('.growth-funnel-tabbed').forEach((funnelRoot) => {{
      funnelRoot.querySelectorAll('.funnel-tab').forEach((button) => {{
        button.addEventListener('click', () => {{
          const phase = button.dataset.phase;
          funnelRoot.querySelectorAll('.funnel-tab').forEach((node) => {{
            const isActive = node === button;
            node.classList.toggle('active', isActive);
            node.setAttribute('aria-pressed', isActive ? 'true' : 'false');
          }});
          funnelRoot.querySelectorAll('.growth-funnel-panel').forEach((panel) => {{
            panel.hidden = panel.dataset.phase !== phase;
          }});
        }});
      }});
    }});
    document.querySelectorAll(".offering-tabs").forEach((tabsRoot) => {{
      tabsRoot.querySelectorAll(".offering-tab").forEach((button) => {{
        button.addEventListener("click", () => {{
          const target = button.dataset.tab;
          const section = tabsRoot.closest(".slide");
          section?.querySelectorAll(".offering-tab").forEach((node) => node.classList.toggle("is-active", node === button));
          section?.querySelectorAll(".offering-panel").forEach((panel) => {{
            const isActive = panel.dataset.panel === target;
            panel.classList.toggle("is-active", isActive);
            panel.hidden = !isActive;
          }});
        }});
      }});
    }});
    document.querySelectorAll(".embedded-tabs").forEach((tabsRoot) => {{
      tabsRoot.querySelectorAll(".embedded-tab").forEach((button) => {{
        button.addEventListener("click", () => {{
          const target = button.dataset.tab;
          const section = tabsRoot.closest(".embedded-resource-section");
          section?.querySelectorAll(".embedded-tab").forEach((node) => node.classList.toggle("is-active", node === button));
          section?.querySelectorAll(".embedded-panel").forEach((panel) => {{
            const isActive = panel.dataset.panel === target;
            panel.classList.toggle("is-active", isActive);
            panel.hidden = !isActive;
          }});
        }});
      }});
    }});
    // Audit item 3: ASIN ↔ Brand toggle on competitor revenue breakdown table.
    document.querySelectorAll(".niche-toggle").forEach((toggleRoot) => {{
      const card = toggleRoot.closest(".niche-table-card") || toggleRoot.closest(".dashboard-card");
      toggleRoot.querySelectorAll(".niche-toggle-btn").forEach((button) => {{
        button.addEventListener("click", () => {{
          const view = button.dataset.nicheView;
          toggleRoot.querySelectorAll(".niche-toggle-btn").forEach((node) => {{
            const isActive = node === button;
            node.classList.toggle("is-active", isActive);
            node.setAttribute("aria-pressed", isActive ? "true" : "false");
          }});
          card?.querySelectorAll("tbody[data-view]").forEach((tbody) => {{
            tbody.hidden = tbody.dataset.view !== view;
          }});
          card?.querySelectorAll("[data-asin-only]").forEach((node) => {{
            node.hidden = view !== "asin";
          }});
          card?.querySelectorAll("[data-brand-only]").forEach((node) => {{
            node.hidden = view !== "brand";
          }});
        }});
      }});
    }});

    // ---- Presentation spotlight cards ----
    (function() {{
      const cards = document.querySelectorAll('.metric, .channel-card, .off-block, .gallery-item, .phase-plan');
      cards.forEach((card) => {{
        card.classList.add('spotlight-card');
        card.addEventListener('pointermove', (event) => {{
          const rect = card.getBoundingClientRect();
          card.style.setProperty('--spot-x', (event.clientX - rect.left) + 'px');
          card.style.setProperty('--spot-y', (event.clientY - rect.top) + 'px');
        }});
      }});
    }})();

    // ---- Accessible image lightbox for every deck image ----
    (function() {{
      const dialog = document.getElementById('deck-lightbox');
      const expanded = dialog?.querySelector('img');
      const caption = dialog?.querySelector('p');
      const close = dialog?.querySelector('.deck-lightbox-close');
      if (!dialog || !expanded || !caption || !close) return;
      document.querySelectorAll('#deck-content img').forEach((image) => {{
        image.classList.add('deck-expandable-image');
        image.setAttribute('tabindex', '0');
        image.setAttribute('role', 'button');
        image.setAttribute('aria-label', 'Expand image: ' + (image.alt || 'product image'));
        const open = () => {{
          expanded.src = image.currentSrc || image.src;
          expanded.alt = image.alt || 'Expanded product image';
          caption.textContent = image.alt || '';
          dialog.showModal();
          close.focus();
        }};
        image.addEventListener('click', open);
        image.addEventListener('keydown', (event) => {{
          if (event.key === 'Enter' || event.key === ' ') {{ event.preventDefault(); open(); }}
        }});
      }});
      close.addEventListener('click', () => dialog.close());
      dialog.addEventListener('click', (event) => {{ if (event.target === dialog) dialog.close(); }});
    }})();
  </script>
  <script>
    // PR54: deck-engagement instrumentation.
    // Tracks per-section dwell time, total session length, max scroll
    // depth. Heartbeats to /decks/.../heartbeat every 15s active /
    // 60s idle. Beacon on pagehide flushes the final state.
    (function() {{
      var IS_INTERNAL = /[?&]viewer=internal\b/.test(window.location.search);
      var ACTIVE_INTERVAL = 15 * 1000;          // 15s while user is interacting
      var IDLE_INTERVAL   = 60 * 1000;          // 60s if no activity for 2min
      var IDLE_THRESHOLD  = 2  * 60 * 1000;     // 2min of no activity = idle
      var MAX_SECONDS     = 6  * 60 * 60;       // hard cap = 6h

      // Cookie helpers — minimal, no deps.
      function getCookie(name) {{
        var match = document.cookie.match(new RegExp('(?:^|; )' + name + '=([^;]*)'));
        return match ? decodeURIComponent(match[1]) : '';
      }}
      function setCookie(name, value, days) {{
        var d = new Date(); d.setTime(d.getTime() + days * 24 * 60 * 60 * 1000);
        document.cookie = name + '=' + encodeURIComponent(value) +
          '; expires=' + d.toUTCString() + '; path=/; samesite=lax';
      }}
      function uuid4() {{
        // RFC4122-ish, sufficient for an anonymous tracking token.
        return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {{
          var r = Math.random() * 16 | 0;
          var v = c === 'x' ? r : (r & 0x3 | 0x8);
          return v.toString(16);
        }});
      }}
      var visitorToken = getCookie('anata_visitor_token');
      if (!visitorToken) {{
        visitorToken = uuid4();
        setCookie('anata_visitor_token', visitorToken, 365);
      }}

      // State.
      var sessionStart = Date.now();
      var lastActivity = Date.now();
      var totalActiveMs = 0;            // page-foregrounded ms
      var lastTickMs = Date.now();       // for active-time accumulator
      var maxScrollPct = 0;
      var sectionDwell = {{}};            // {{section_id: seconds}}
      var visibleSections = new Map();   // section_id → enteredAt timestamp

      // Activity detection — anything that's not "completely passive".
      function bumpActivity() {{ lastActivity = Date.now(); }}
      ['mousemove', 'keydown', 'scroll', 'touchstart', 'click'].forEach(function(evt) {{
        document.addEventListener(evt, bumpActivity, {{ passive: true }});
      }});

      // Active-time accumulator: tick every second; only count if the page
      // is visible AND the user has interacted in the last 2 minutes.
      setInterval(function() {{
        var now = Date.now();
        var delta = now - lastTickMs;
        lastTickMs = now;
        if (document.hidden) return;
        if (now - lastActivity > IDLE_THRESHOLD) return;
        totalActiveMs = Math.min(totalActiveMs + delta, MAX_SECONDS * 1000);
        // Update visible sections' dwell counters.
        visibleSections.forEach(function(_, secId) {{
          sectionDwell[secId] = (sectionDwell[secId] || 0) + Math.round(delta / 1000);
          if (sectionDwell[secId] > MAX_SECONDS) sectionDwell[secId] = MAX_SECONDS;
        }});
      }}, 1000);

      // Scroll depth (0-100).
      function updateScrollDepth() {{
        var doc = document.documentElement;
        var winH = window.innerHeight || doc.clientHeight || 0;
        var scrollY = window.scrollY || doc.scrollTop || 0;
        var docH = Math.max(doc.scrollHeight, doc.offsetHeight) - winH;
        if (docH <= 0) return;
        var pct = Math.round((scrollY / docH) * 100);
        if (pct > maxScrollPct) maxScrollPct = Math.min(100, pct);
      }}
      window.addEventListener('scroll', updateScrollDepth, {{ passive: true }});
      updateScrollDepth();

      // Per-section dwell — IntersectionObserver on every <section> that
      // has an id (deck sections are sec-01 .. sec-08 plus a few others).
      // 25% threshold so a section needs to be meaningfully visible to count.
      function setupSectionObserver() {{
        if (!('IntersectionObserver' in window)) return;
        var observer = new IntersectionObserver(function(entries) {{
          entries.forEach(function(entry) {{
            var secId = entry.target.id;
            if (!secId) return;
            if (entry.isIntersecting && entry.intersectionRatio >= 0.25) {{
              if (!visibleSections.has(secId)) visibleSections.set(secId, Date.now());
            }} else {{
              visibleSections.delete(secId);
            }}
          }});
        }}, {{ threshold: [0, 0.25, 0.5, 0.75, 1] }});
        document.querySelectorAll('section[id], [data-section-id]').forEach(function(el) {{
          if (el.id) observer.observe(el);
        }});
      }}
      if (document.readyState === 'loading') {{
        document.addEventListener('DOMContentLoaded', setupSectionObserver);
      }} else {{
        setupSectionObserver();
      }}

      // Heartbeat — sends current state to the server.
      var heartbeatUrl = window.location.pathname.replace(/\/$/, '') + '/heartbeat';
      function buildPayload() {{
        return {{
          visitor_token: visitorToken,
          is_internal: IS_INTERNAL,
          total_seconds: Math.floor(totalActiveMs / 1000),
          max_scroll_pct: maxScrollPct,
          sections: sectionDwell,
          referrer: document.referrer || ''
        }};
      }}
      function sendHeartbeat() {{
        try {{
          fetch(heartbeatUrl, {{
            method: 'POST',
            headers: {{ 'Content-Type': 'application/json' }},
            body: JSON.stringify(buildPayload()),
            keepalive: true
          }}).catch(function() {{ /* network error — drop silently */ }});
        }} catch (_e) {{}}
      }}

      // Adaptive cadence: 15s when active, 60s when idle.
      function nextDelay() {{
        var idleMs = Date.now() - lastActivity;
        return idleMs > IDLE_THRESHOLD ? IDLE_INTERVAL : ACTIVE_INTERVAL;
      }}
      function scheduleNext() {{
        setTimeout(function tick() {{
          sendHeartbeat();
          setTimeout(tick, nextDelay());
        }}, nextDelay());
      }}
      // First heartbeat fires after 5s — gives the page a moment to settle
      // and IntersectionObserver to register the initial visible section.
      setTimeout(function() {{ sendHeartbeat(); scheduleNext(); }}, 5000);

      // Final flush on tab close. sendBeacon is fire-and-forget and
      // survives the page navigation that fetch() wouldn't.
      function flush() {{
        try {{
          var body = JSON.stringify(buildPayload());
          if (navigator.sendBeacon) {{
            var blob = new Blob([body], {{ type: 'application/json' }});
            navigator.sendBeacon(heartbeatUrl, blob);
          }} else {{
            sendHeartbeat();
          }}
        }} catch (_e) {{}}
      }}
      window.addEventListener('pagehide', flush);
      window.addEventListener('beforeunload', flush);
    }})();
  </script>
  <script>
    (function() {{
      var button = document.getElementById('rail-copy');
      var status = document.getElementById('rail-copy-status');
      if (!button || !status) return;
      button.addEventListener('click', function(event) {{
        event.preventDefault();
        var url = window.location.origin + window.location.pathname;
        if (navigator.clipboard && navigator.clipboard.writeText) {{
          navigator.clipboard.writeText(url).then(function() {{
            status.textContent = 'Copied ✓';
          }}).catch(function() {{
            status.textContent = 'Copy failed. Select the address from your browser.';
          }});
        }} else {{
          status.textContent = 'Select the address from your browser to copy this link.';
        }}
      }});
    }})();
  </script>
</body>
</html>"""

    def _table_rows(self, chart_payload: dict[str, Any] | None) -> list[list[str]]:
        rows: list[list[str]] = []
        for row in list(dict(chart_payload or {}).get("rows", []) or []):
            cells = []
            for cell in list(dict(row).get("cells", []) or []):
                value = dict(cell).get("value")
                cells.append("" if value is None else str(value))
            if cells:
                rows.append(cells)
        return rows

    def _render_table_html(self, rows: list[list[str]]) -> str:
        if not rows:
            return "<p class='muted' style='padding:16px;'>No data available.</p>"
        header = rows[0]
        body = rows[1:]
        thead = "".join(f"<th>{html.escape(cell)}</th>" for cell in header)
        tbody = "".join(
            "<tr>" + "".join(f"<td>{html.escape(cell)}</td>" for cell in row) + "</tr>"
            for row in body
        )
        return f"<table><thead><tr>{thead}</tr></thead><tbody>{tbody}</tbody></table>"

    def _run_summary(self, run: AutomationRun) -> dict[str, Any]:
        summary = dict(run.summary_json or {})
        return {
            "id": run.id,
            "status": summary.get("status") or run.status,
            "message": summary.get("message", ""),
            "design_id": summary.get("design_id", ""),
            "design_title": summary.get("design_title", ""),
            "edit_url": summary.get("edit_url", ""),
            "view_url": summary.get("view_url", ""),
            "warnings": list(summary.get("warnings", []) or []),
            "output_type": summary.get("output_type", ""),
            "deck_slug": summary.get("deck_slug", ""),
            "view_count": int(summary.get("view_count", 0) or 0),
            "first_viewed_at": summary.get("first_viewed_at", ""),
            "last_viewed_at": summary.get("last_viewed_at", ""),
            "channels": list(summary.get("channels", []) or []),
            "view_analytics": dict(summary.get("view_analytics", {}) or {}),
            "started_at": run.started_at.isoformat() if run.started_at else "",
            "completed_at": run.completed_at.isoformat() if run.completed_at else "",
        }

    def _load_brand_stylesheet(self) -> str:
        return load_brand_stylesheet(self.settings)

    def _load_brand_asset(self, relative_path: str) -> str:
        return load_brand_asset(self.settings, relative_path)
