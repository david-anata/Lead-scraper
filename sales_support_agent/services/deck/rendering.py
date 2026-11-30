"""HTML rendering helpers for deck slides."""

from __future__ import annotations

import base64
import csv
import html
import io
import json
import mimetypes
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
    _build_competitor_gap,
    _clean_scraped_text,
    _coerce_number,
    _extract_first,
    _format_channel_label,
    _format_metric_delta,
    _format_metric_display,
    _label_integer,
    _label_share,
    _normalize_key,
    _trim_text,
)


def _render_metric_card(card: dict[str, str]) -> str:
    """PR34: emit the design's `.metric` markup with `.lab` / `.val` / `.sub`
    so tiles get the proper label/value/footnote spacing. Old `.metric-card`
    class isn't styled in deck.css, which made tiles render as plain run-on
    text in the market and search behaviour slides."""
    label = str(card.get("label", "") or "")
    label_html = html.escape(label)
    if _normalize_key(label) == "open_opportunity":
        label_html += " " + _render_help_badge("This compares low-review listings against those already generating meaningful revenue to estimate how much whitespace is still available in the niche.")
    return (
        "<div class='metric'>"
        f"<span class='lab'>{label_html}</span>"
        f"<span class='val'>{html.escape(card.get('value', ''))}</span>"
        f"<span class='sub'>{html.escape(card.get('meta', ''))}</span>"
        "</div>"
    )
def _render_keyword_row(keyword: KeywordInsight) -> str:
    return (
        "<tr>"
        f"<td>{html.escape(keyword.phrase)}</td>"
        f"<td>{html.escape(keyword.search_volume_label)}</td>"
        f"<td>{html.escape(keyword.keyword_sales_label)}</td>"
        f"<td>{html.escape(str(keyword.competing_products or ''))}</td>"
        f"<td>{html.escape(str(keyword.title_density or ''))}</td>"
        "</tr>"
    )
def _render_keyword_table(rows: list[list[str]]) -> str:
    if not rows:
        return (
            "<thead><tr><th>Keyword</th><th>Search volume</th><th>Sales</th><th>Competing products</th><th>Title density</th></tr></thead>"
            "<tbody><tr><td colspan='5' class='muted'>No keyword data available.</td></tr></tbody>"
        )
    headers = rows[0]
    body = rows[1:]
    header_html = "".join(f"<th>{html.escape(str(header))}</th>" for header in headers)
    if not body:
        return f"<thead><tr>{header_html}</tr></thead><tbody><tr><td colspan='{len(headers)}' class='muted'>No keyword data available.</td></tr></tbody>"
    body_html = "".join(
        "<tr>" + "".join(f"<td>{html.escape(str(cell))}</td>" for cell in row) + "</tr>"
        for row in body
    )
    return f"<thead><tr>{header_html}</tr></thead><tbody>{body_html}</tbody>"
def _render_cerebro_rank_summary(cerebro_report: Helium10CerebroReport | None, target_asin: str = "") -> str:
    """PR34: redesigned ranking-path renderer. Each rank bucket gets a
    horizontal bar (sky-deep on track), the keyword count + search-volume
    proxy aligned right. Reads as a stacked-bar instead of a bulleted list."""
    if not cerebro_report or not cerebro_report.keywords:
        return ""
    buckets = [
        ("Rank 1–5", "win", 0, 0),
        ("Rank 6–10", "win", 0, 0),
        ("Rank 11–20", "mid", 0, 0),
        ("Rank 21–50", "mid", 0, 0),
        # Position 0, a missing rank, and any rank past 50 share this bucket.
        ("Not ranked in top 50", "miss", 0, 0),
    ]
    from sales_support_agent.services.deck.dataset import _resolved_keyword_rank

    for keyword in cerebro_report.keywords:
        rank = _resolved_keyword_rank(keyword, target_asin)
        volume = keyword.search_volume or 0
        if rank is not None and 1 <= rank <= 5:
            i = 0
        elif rank is not None and 6 <= rank <= 10:
            i = 1
        elif rank is not None and 11 <= rank <= 20:
            i = 2
        elif rank is not None and 21 <= rank <= 50:
            i = 3
        else:
            i = 4
        label, tier, count, proxy = buckets[i]
        buckets[i] = (label, tier, count + 1, proxy + volume)
    # PR39: bar widths normalized against the largest RANKED bucket
    # (excluding "Not ranked in top 50") so the ranked tiers actually
    # have visible widths instead of being dwarfed by keywords outside
    # the top 50. That bucket still gets a full-width bar but in sand
    # color so it reads as "the gap to attack" rather than a competing
    # data point.
    ranked_counts = [count for _, _, count, _ in buckets[:4]]
    max_ranked = max(ranked_counts) if any(ranked_counts) else 1
    rows_html: list[str] = []
    for label, tier, count, proxy in buckets:
        if tier == "miss":
            # Outside the top 50 → always full-width sand bar (it IS the
            # biggest bucket; de-emphasize via color, not width-vs-others).
            bar_pct = 100
        else:
            bar_pct = max(2, int(round((count / max_ranked) * 100))) if count else 0
        rows_html.append(
            f"<li class='rank-row tier-{tier}'>"
            f"<span class='rank-name'>{html.escape(label)}</span>"
            "<div class='rank-bar'>"
            f"<span class='rank-bar-fill' style='width:{bar_pct}%'></span>"
            "</div>"
            f"<span class='rank-count'>{_label_integer(count)} keywords</span>"
            f"<span class='rank-volume'>{_label_integer(proxy)} search vol.</span>"
            "</li>"
        )
    rows_html = "".join(rows_html)
    return (
        "<div class='card'>"
        "<div class='card-h'>"
        "<h3>Ranking path</h3>"
        "<span class='meta'>Where the target ranks today and where the next keyword lifts can come from</span>"
        "</div>"
        f"<ul class='rank-list'>{rows_html}</ul>"
        "</div>"
    )
def _render_word_frequency_bubbles(report: Any) -> str:
    """Audit item 6: redesigned support-term viz.

    Renders the word-frequency cloud as a full-width card (the parent grid
    is overridden via `.dashboard-card.support-term-card.is-fullwidth`).
    Each bubble:
      - has size proportional to frequency (existing behavior),
      - gets a color tier based on frequency rank (top 3 / next 5 / rest),
      - lifts on hover and shows a tooltip with the absolute frequency,
      - is clickable (focusable) so a presenter can keyboard-navigate.

    A list-view fallback at the bottom shows the same data as a table for
    accessibility and print fidelity (it stacks below the cloud).
    """
    if not isinstance(report, WordFrequencyReport) or not report.words:
        return ""
    words = report.words[:12]
    max_frequency = max((item.frequency for item in words), default=1) or 1

    # Color tiers: rank 0–2 = primary, 3–7 = secondary, 8+ = tertiary.
    def _tier(rank: int) -> str:
        if rank < 3:
            return "tier-primary"
        if rank < 8:
            return "tier-secondary"
        return "tier-tertiary"

    # PR34: switch to design's .bubble system (lg / md / sm sized pills).
    # Map tier→bubble class so the cloud matches the design language used
    # elsewhere in the deck (see deck.css `.bubble`, `.bubble.lg/.md/.sm`).
    def _bubble_class(rank: int) -> str:
        if rank < 3:
            return "bubble lg"
        if rank < 7:
            return "bubble md"
        return "bubble sm"

    bubbles = "".join(
        f"<span class='{_bubble_class(rank)}' "
        f"title='{html.escape(item.word)}: {_label_integer(item.frequency)} mentions'>"
        f"{html.escape(item.word)}"
        f"<span class='bubble-count'>{_label_integer(item.frequency)}</span>"
        f"</span>"
        for rank, item in enumerate(words)
    )

    return (
        "<div class='card'>"
        "<div class='card-h'>"
        "<h3>Support-term demand</h3>"
        "<span class='meta'>Single-word frequency · larger pill = more weight</span>"
        "</div>"
        f"<div class='bubble-cloud'>{bubbles}</div>"
        "</div>"
    )
def _render_revenue_bar(product: XrayProduct, total_revenue: float) -> str:
    share = 0.0 if total_revenue <= 0 else ((product.revenue or 0.0) / total_revenue)
    width = max(6, min(int(round(share * 100)), 100))
    return (
        f"<article class='revenue-row' title='{html.escape(f'{product.title}: {product.revenue_label} ({share * 100:.1f}% share)')}' >"
        "<div class='revenue-labels'>"
        f"<strong>{html.escape(_trim_text(product.title, 40))}</strong>"
        f"<span>{html.escape(product.revenue_label)}</span>"
        "</div>"
        f"<div class='revenue-track'><div class='revenue-fill' style='width:{width}%'></div></div>"
        "</article>"
    )
def _estimated_sessions(product: XrayProduct, conversion_rate: float = 0.15) -> int | None:
    """Estimate monthly PDP sessions from the strongest available demand fact."""
    if conversion_rate <= 0:
        return None
    if product.units_sold and product.units_sold > 0:
        return int(round(product.units_sold / conversion_rate))
    if product.revenue and product.price and product.price > 0:
        return int(round((product.revenue / product.price) / conversion_rate))
    return None


def _render_niche_summary_row(product: XrayProduct, total_revenue: float) -> str:
    """PR34: emit the redesign's `.row-product` / `.thumb` / `.product-name`
    markup — 36×36 thumb keeps the table compact and matches the design.
    Real Amazon image goes inside the thumb box (object-fit: contain)."""
    share = 0.0 if total_revenue <= 0 else min(((product.revenue or 0.0) / total_revenue) * 100, 100.0)
    sessions = _estimated_sessions(product)
    image_html = (
        f"<img src='{html.escape(product.image_url)}' alt='{html.escape(product.title)}' />"
        if product.image_url
        else "&nbsp;"
    )
    return (
        "<tr>"
        "<td>"
        "<div class='row-product'>"
        f"<div class='thumb thumb-img'>{image_html}</div>"
        "<div class='product-name'>"
        f"<span class='n'>{html.escape(_trim_text(product.title, 60))}</span>"
        f"<span class='b'>{html.escape(product.asin)} · {html.escape(product.brand)}</span>"
        "</div>"
        "</div>"
        "</td>"
        f"<td class='num-col'>{html.escape(product.price_label)}</td>"
        f"<td class='num-col'>{html.escape(product.revenue_label)}</td>"
        f"<td class='num-col'>{f'{sessions:,}' if sessions is not None else ''}</td>"
        f"<td class='num-col'>{share:.1f}%</td>"
        "</tr>"
    )


def _session_views(products: list[Any]) -> list[Any]:
    """One session fact per listing, marked when it came from a parent fallback.

    The product row uses units / 0.15, then revenue / price / 0.15. A parent
    unit or revenue figure copied onto every child is the same session number,
    so the brand total must count it once.
    """

    from types import SimpleNamespace

    views: list[Any] = []
    for product in products:
        units = float(getattr(product, "units_sold", 0) or 0)
        has_units = units > 0
        units_fallback = has_units and bool(getattr(product, "units_is_parent_fallback", False))
        revenue_fallback = (not has_units) and bool(getattr(product, "revenue_is_parent_fallback", False))
        fallback = units_fallback or revenue_fallback
        parent_sessions = None
        if units_fallback and getattr(product, "parent_units", None):
            parent_sessions = float(product.parent_units) / 0.15
        elif revenue_fallback and getattr(product, "parent_revenue", None) and getattr(product, "price", None):
            price = float(product.price or 0)
            if price > 0:
                parent_sessions = (float(product.parent_revenue) / price) / 0.15
        own = _estimated_sessions(product) or 0
        views.append(
            SimpleNamespace(
                asin=getattr(product, "asin", ""),
                brand=getattr(product, "brand", ""),
                parent_asin=getattr(product, "parent_asin", ""),
                parent_units=getattr(product, "parent_units", None),
                parent_revenue=getattr(product, "parent_revenue", None),
                sessions=own,
                sessions_is_parent_fallback=fallback,
                parent_sessions=parent_sessions,
            )
        )
    return views


def _aggregate_brands(products: list[Any]) -> list[dict[str, Any]]:
    """Group XrayProducts by the brand that owns each resolved parent group.

    Revenue and sessions come from ``brand_totals``. Listing count, price,
    and BSR follow the same assignment, so a blank sibling rolls into the
    group's known brand instead of an empty Unbranded row.
    """
    by_brand: dict[str, dict[str, Any]] = {}
    from sales_support_agent.services.deck.intelligence_v2 import asin_listings
    from sales_support_agent.services.helium10 import brand_assignments, brand_totals

    listed = asin_listings(products)
    for brand_key, members in brand_assignments(listed):
        bucket = by_brand.setdefault(
            brand_key,
            {
                "brand": brand_key,
                "listing_count": 0,
                "total_revenue": 0.0,
                "best_bsr": None,
                "image_url": "",
                "top_title": "",
                "top_revenue": 0.0,
                "price_total": 0.0,
                "price_count": 0,
                "estimated_sessions": 0,
            },
        )
        for product in members:
            revenue = float(getattr(product, "revenue", 0.0) or 0.0)
            bsr = getattr(product, "bsr", None)
            bucket["listing_count"] += 1
            price = getattr(product, "price", None)
            if price is not None and price > 0:
                bucket["price_total"] += price
                bucket["price_count"] += 1
            if bsr is not None and (bucket["best_bsr"] is None or bsr < bucket["best_bsr"]):
                bucket["best_bsr"] = bsr
            if revenue > bucket["top_revenue"]:
                bucket["top_revenue"] = revenue
                bucket["image_url"] = getattr(product, "image_url", "") or ""
                bucket["top_title"] = getattr(product, "title", "") or ""
    revenue_by_brand = brand_totals(listed, "revenue")
    sessions_by_brand = brand_totals(_session_views(listed), "sessions")
    for brand_key, bucket in by_brand.items():
        bucket["total_revenue"] = revenue_by_brand.get(brand_key, 0.0)
        bucket["estimated_sessions"] = int(round(sessions_by_brand.get(brand_key, 0.0)))
    return sorted(by_brand.values(), key=lambda r: r["total_revenue"], reverse=True)


def _render_niche_summary_brand_row(
    bucket: dict[str, Any], total_revenue: float, display_order: int
) -> str:
    share = 0.0 if total_revenue <= 0 else min((bucket["total_revenue"] / total_revenue) * 100, 100.0)
    image_html = (
        f"<img src='{html.escape(bucket['image_url'])}' alt='{html.escape(bucket['brand'])}' />"
        if bucket["image_url"]
        else "<div class='image-fallback compact'>No image</div>"
    )
    listing_word = "listing" if bucket["listing_count"] == 1 else "listings"
    revenue_label = (
        f"${bucket['total_revenue']:,.2f}" if bucket["total_revenue"] >= 1 else ""
    )
    average_price_label = (
        f"${bucket['price_total'] / bucket['price_count']:,.2f}"
        if bucket["price_count"]
        else ""
    )
    sessions_label = (
        f"{bucket['estimated_sessions']:,}" if bucket["estimated_sessions"] > 0 else ""
    )
    bsr_label = f"BSR {int(bucket['best_bsr']):,}" if bucket["best_bsr"] is not None else ""
    return (
        "<tr>"
        "<td>"
        "<div class='row-product'>"
        f"<div class='thumb thumb-img'>{image_html}</div>"
        "<div class='product-name'>"
        f"<span class='n'>{html.escape(_trim_text(bucket['brand'], 40))}</span>"
        f"<span class='b'>{bucket['listing_count']} {listing_word}"
        f"{f' · {html.escape(bsr_label)}' if bsr_label else ''}</span>"
        "</div>"
        "</div>"
        "</td>"
        f"<td class='num-col'>{html.escape(average_price_label)}</td>"
        f"<td class='num-col'>{html.escape(revenue_label)}</td>"
        f"<td class='num-col'>{html.escape(sessions_label)}</td>"
        f"<td class='num-col'>{share:.1f}%</td>"
        "</tr>"
    )
def _comparison_value_present(value: str) -> bool:
    cleaned = str(value or "").strip().lower()
    return bool(cleaned) and cleaned not in {"n/a", "na", "unavailable", "unknown"}


def _render_target_comparison_table(target: dict[str, Any], best_seller: XrayProduct | None, missing_image_asset: str = "") -> str:
    comparison_mode = str(target.get("comparison_mode", "") or "")
    launch_mode = comparison_mode == "concept_only"
    direct_metric_reason = "" if launch_mode else "Unavailable from direct target data."
    benchmark_metric_reason = "" if launch_mode else "Not present in the current niche export."
    if comparison_mode == "live_unmatched":
        benchmark_metric_reason = "Not matched in the current niche export."
    target_price_number = _coerce_number(str(target.get("price", "") or ""))
    target_bsr_number = _coerce_number(str(target.get("bsr", "") or ""))
    target_revenue_number = _coerce_number(str(target.get("revenue", "") or ""))
    target_rating_number = _coerce_number(str(target.get("rating", "") or ""))
    target_reviews_number = _coerce_number(str(target.get("review_count", "") or ""))
    listing_title = str(target.get("title", "") or "")
    if not listing_title.strip():
        listing_title = "Store product" if launch_mode else "Target listing"
    rows = [
        (
            "Listing",
            _render_comparison_listing_cell(
                image_url=str(target.get("image_url", "") or ""),
                title=_trim_text(listing_title, 40),
                brand=str(target.get("brand_name", "") or "Prospect brand"),
                emphasized=True,
                missing_image_asset=missing_image_asset,
                hide_missing_label=launch_mode,
            ),
            _render_comparison_listing_cell(
                image_url=str(best_seller.image_url or "") if best_seller else "",
                title=_trim_text(best_seller.title, 40) if best_seller else "Best seller",
                brand=str(best_seller.brand or "Benchmark") if best_seller else "Benchmark",
                emphasized=False,
                missing_image_asset=missing_image_asset,
                hide_missing_label=launch_mode,
            ),
        ),
    ]
    metric_rows = [
        (
            "Price",
            str(target.get("price", "") or ""),
            _render_target_metric(
                str(target.get("price", "") or ""),
                target_price_number,
                best_seller.price if best_seller else None,
                inverse=False,
                missing_reason="" if launch_mode else "Unavailable from the target page.",
                unit="currency",
            ),
            _render_plain_metric(best_seller.price_label if best_seller else "n/a"),
        ),
        (
            "BSR",
            str(target.get("bsr", "") or ""),
            _render_target_metric(
                str(target.get("bsr", "") or ""),
                target_bsr_number,
                best_seller.bsr if best_seller else None,
                inverse=True,
                missing_reason=direct_metric_reason if comparison_mode == "live_unmatched" else benchmark_metric_reason,
                unit="number",
            ),
            _render_plain_metric(best_seller.bsr_label if best_seller else "n/a"),
        ),
        (
            "Revenue",
            str(target.get("revenue", "") or ""),
            _render_target_metric(
                str(target.get("revenue", "") or ""),
                target_revenue_number,
                best_seller.revenue if best_seller else None,
                inverse=False,
                missing_reason=benchmark_metric_reason,
                unit="currency",
            ),
            _render_plain_metric(best_seller.revenue_label if best_seller else "n/a"),
        ),
        (
            "Rating",
            str(target.get("rating", "") or ""),
            _render_target_metric(
                str(target.get("rating", "") or ""),
                target_rating_number,
                best_seller.rating if best_seller else None,
                inverse=False,
                missing_reason=direct_metric_reason if comparison_mode == "live_unmatched" else benchmark_metric_reason,
                unit="float",
            ),
            _render_plain_metric(best_seller.rating_label if best_seller else "n/a"),
        ),
        (
            "Reviews",
            str(target.get("review_count", "") or ""),
            _render_target_metric(
                str(target.get("review_count", "") or ""),
                target_reviews_number,
                float(best_seller.review_count or 0) if best_seller else None,
                inverse=False,
                missing_reason=direct_metric_reason if comparison_mode == "live_unmatched" else benchmark_metric_reason,
                unit="number",
            ),
            _render_plain_metric(
                f"{best_seller.review_count:,}" if best_seller and best_seller.review_count else "n/a"
            ),
        ),
        (
            "Dims",
            str(target.get("dimensions", "") or ""),
            _render_target_plain_metric(
                str(target.get("dimensions", "") or ""),
                missing_reason="" if launch_mode else "Unavailable from the target page.",
            ),
            _render_plain_metric(str(best_seller.dimensions or "") if best_seller else ""),
        ),
    ]
    for label, raw_value, target_value, best_value in metric_rows:
        if launch_mode and not _comparison_value_present(raw_value):
            continue
        rows.append((label, target_value, best_value))
    body = "".join(
        "<tr>"
        f"<td>{html.escape(label)}</td>"
        f"<td class='target-column'>{target_value}</td>"
        f"<td class='benchmark-column'>{best_value}</td>"
        "</tr>"
        for label, target_value, best_value in rows
    )
    return (
        "<div class='comparison-table-wrap'>"
        "<table class='comparison-table comparison-table-structured'>"
        "<colgroup><col class='comparison-metric-col'><col class='comparison-target-col'><col class='comparison-benchmark-col'></colgroup>"
        f"<thead><tr><th>Metric</th><th>{'Store product' if launch_mode else 'Target listing'}</th><th>Best seller</th></tr></thead>"
        f"<tbody>{body}</tbody>"
        "</table>"
        "</div>"
    )
def _dedupe_by_parent(products: list[XrayProduct]) -> list[XrayProduct]:
    """PR43: a Helium 10 Xray export of a niche frequently includes the same
    parent SKU multiple times (one row per variant child). After the parser
    switch to Parent Level Sales/Revenue, those rows all carry IDENTICAL
    parent-level numbers — listing them all makes the brand look 6× bigger
    than it is.

    Dedupe by `(brand_lower, units_sold_int)` — same brand + same parent-
    level units = same parent SKU. Keep the first occurrence (Helium 10
    sorts by sales descending so we keep the most prominent row). Falls
    through cleanly when units are missing — products without a brand or
    units value pass through individually.
    """
    seen: set[tuple[str, int]] = set()
    out: list[XrayProduct] = []
    for p in products:
        brand = (p.brand or "").strip().lower()
        parent_units = getattr(p, "parent_units", None)
        units = int(round(float(parent_units))) if parent_units else int(round(p.units_sold or 0))
        key = (brand, units)
        # Don't dedupe rows missing both signals — better to over-show
        # than to silently drop unrelated products.
        if not brand or units <= 0:
            out.append(p)
            continue
        if key in seen:
            continue
        seen.add(key)
        out.append(p)
    return out


def _render_competitor_landscape_table(products: list[XrayProduct], total_revenue: float) -> str:
    """PR34: emit `.tbl` + `.row-product` markup so this table matches the
    market-summary table visually. Compact 36×36 image thumbs, num-col
    right-aligned numerics, num-col tabular-nums.
    PR43: dedupe by parent + new 'Brand units' column showing the parent-
    level monthly volume."""
    products = _dedupe_by_parent(products)
    rows = []
    for product in products:
        image_html = (
            f"<img src='{html.escape(product.image_url)}' alt='{html.escape(product.title)}' />"
            if product.image_url
            else "&nbsp;"
        )
        units_label = (
            f"{int(round(product.units_sold)):,}" if product.units_sold else ""
        )
        sessions = _estimated_sessions(product)
        rows.append(
            "<tr>"
            "<td>"
            "<div class='row-product'>"
            f"<div class='thumb thumb-img'>{image_html}</div>"
            "<div class='product-name'>"
            f"<span class='n'>{html.escape(_trim_text(product.title, 60))}</span>"
            f"<span class='b'>{html.escape(product.asin)} · {html.escape(product.brand)}</span>"
            "</div>"
            "</div>"
            "</td>"
            f"<td class='num-col'>{html.escape(product.price_label)}</td>"
            f"<td class='num-col'>{html.escape(product.revenue_label)}</td>"
            f"<td class='num-col'>{html.escape(units_label)}</td>"
            f"<td class='num-col'>{f'{sessions:,}' if sessions is not None else ''}</td>"
            f"<td class='num-col'>{html.escape(_label_share(product.revenue, total_revenue))}</td>"
            f"<td class='num-col'>{html.escape(product.bsr_label)}</td>"
            f"<td class='num-col'>{html.escape(product.rating_label)}</td>"
            f"<td class='num-col'>{f'{product.review_count:,}' if product.review_count else ''}</td>"
            "</tr>"
        )
    return (
        "<table class='tbl'>"
        "<thead><tr>"
        "<th style='width:26%'>Product</th>"
        "<th class='num-col'>Price</th>"
        "<th class='num-col'>Revenue</th>"
        "<th class='num-col'>Brand units</th>"
        "<th class='num-col'>Est. sessions</th>"
        "<th class='num-col'>Share</th>"
        "<th class='num-col'>BSR</th>"
        "<th class='num-col'>★</th>"
        "<th class='num-col'>Reviews</th>"
        "</tr></thead>"
        f"<tbody>{''.join(rows)}</tbody>"
        "</table>"
    )
def _render_distribution_card(title: str, slices: list[DistributionSlice]) -> str:
    """PR34: emit the design's `.donut-card` markup so the distribution
    blocks render as proper donut+legend cards (donut on the left, legend
    on the right). The old `.distribution-card` had no styles in deck.css
    and was rendering as a bullet list."""
    donut = _render_donut(slices)
    palette = ["#bfa889", "#dcc8a3", "#85bbda", "#c3a46d", "#d26b36", "#eee9dc"]
    legend_rows = "".join(
        "<div class='lg-row'>"
        f"<span><span class='swatch' style='background:{palette[index % len(palette)]}'></span>"
        f"{html.escape(item.label)}</span>"
        f"<span class='pct'>{item.share * 100:.0f}%</span>"
        "</div>"
        for index, item in enumerate(slices[:4])
    )
    return (
        "<div class='donut-card'>"
        f"<div class='ring'>{donut}</div>"
        "<div class='legend'>"
        f"<h4>{html.escape(title)}</h4>"
        f"{legend_rows}"
        "</div>"
        "</div>"
    )
def _render_donut(slices: list[DistributionSlice]) -> str:
    """PR34: 90×90 conic-gradient donut sized to fit inside `.donut-card .ring`.
    Centered hole created with a smaller white circle on top."""
    palette = ["#bfa889", "#dcc8a3", "#85bbda", "#c3a46d", "#d26b36", "#eee9dc"]
    stops: list[str] = []
    start = 0.0
    for index, item in enumerate(slices[:6]):
        end = start + (item.share * 100)
        stops.append(f"{palette[index % len(palette)]} {start:.2f}% {end:.2f}%")
        start = end
    if start < 100:
        stops.append(f"#eee9dc {start:.2f}% 100%")
    tooltip = ", ".join(f"{item.label}: {item.count} ({item.share * 100:.1f}%)" for item in slices[:6])
    return (
        f"<div class='donut-visual' title=\"{html.escape(tooltip)}\" "
        f"style=\"width:90px;height:90px;border-radius:50%;"
        f"background:conic-gradient({', '.join(stops)});"
        f"position:relative;"
        f"-webkit-mask:radial-gradient(circle, transparent 28%, black 30%);"
        f"mask:radial-gradient(circle, transparent 28%, black 30%);\"></div>"
    )
def _render_offering_tabs(
    sections: list[dict[str, Any]],
    *,
    icon_html_by_key: dict[str, str] | None = None,
) -> str:
    """PR33: emits the design's class names (`.off-tabs`/`.off-pane`/
    `.off-grid`/`.off-block`) — `deck.css` only styles those, not the old
    `.offering-*` set. Cap blocks per pane at 4 so the Amazon section
    matches the other tabs' 2×2 grid (David's feedback in design review).
    """
    if not sections:
        return ""
    icons = icon_html_by_key or {}
    tabs = []
    panes = []
    for index, section in enumerate(sections):
        active_attr = ' class="active"' if index == 0 else ""
        hidden_attr = "" if index == 0 else " hidden"
        key = html.escape(str(section.get("active_key", "")))
        label = html.escape(_format_channel_label(str(section.get("active_key", ""))))
        icon_html = icons.get(str(section.get("active_key", "")), "")
        tabs.append(
            f'<button{active_attr} type="button" data-off="{key}">'
            f'<span class="off-tab-icon" aria-hidden="true">{icon_html}</span>{label}</button>'
        )
        # Cap at 4 blocks so every pane reads as a clean 2×2 grid.
        items_html = "".join(
            "<div class='off-block'>"
            f"<h4>{html.escape(str(item.get('title', '')))}</h4>"
            f"<p>{html.escape(str(item.get('description', '')))}</p>"
            "</div>"
            for item in (section.get("items", []) or [])[:4]
        )
        pane_title = html.escape(str(section.get("title", "")))
        pane_desc = html.escape(str(section.get("description", "")) or "")
        head_html = (
            f'<h3 style="font-size:18px;font-weight:700;margin:0 0 4px;letter-spacing:-0.015em">{pane_title}</h3>'
            + (f'<p class="muted small" style="margin:0 0 16px">{pane_desc}</p>' if pane_desc else "")
        )
        panes.append(
            f'<div class="off-pane" data-pane="{key}"{hidden_attr}>'
            f'{head_html}'
            f'<div class="off-grid">{items_html}</div>'
            f'</div>'
        )
    return (
        '<section class="slide" data-screen-label="07 Service offerings">'
        '<header class="slide-head">'
        '<div class="heading-stack">'
        '<p class="eyebrow">Service offerings</p>'
        '<h2 class="slide-title">Integrated support model</h2>'
        '</div>'
        '<p class="caption">Five channels, one contract. Each tab shows the operating commitments we make per channel.</p>'
        '</header>'
        f'<div class="off-tabs" id="off-tabs">{"".join(tabs)}</div>'
        f'{"".join(panes)}'
        '</section>'
    )
def _render_hero_media(target: dict[str, Any], missing_image_asset: str) -> str:
    image_url = str(target.get("image_url", "") or "").strip()
    if image_url:
        return (
            "<div class='hero-media'>"
            f"<img src='{html.escape(image_url)}' alt='{html.escape(str(target.get('title', 'Target product')))}' />"
            "</div>"
        )
    fallback_media = missing_image_asset if missing_image_asset else ""
    label = "" if fallback_media else "<span class='image-fallback-label'>No product image available</span>"
    return f"<div class='hero-media fallback'>{fallback_media}{label}</div>"
def _product_to_gallery_item(product: XrayProduct) -> dict[str, str]:
    return {
        "title": product.title,
        "subtitle": product.brand,
        "image_url": product.image_url,
        "meta": f"{product.revenue_label} revenue · {product.bsr_label} BSR",
    }
def listing_image_marker(url: str, *, required: bool = True) -> str:
    """Record whether a shown listing has a real image URL.

    The content gate reads this attribute. A launch card with no Amazon
    photo is not a listing image, so it does not carry the missing marker.
    """

    cleaned = str(url or "").strip()
    if cleaned.startswith(("http://", "https://")):
        return ' data-listing-image="present"'
    if not required:
        return ""
    return ' data-listing-image="missing"'


def _render_gallery_card(item: dict[str, Any]) -> str:
    """PR36: emit `.gallery-item` / `.pic` / `.meta` markup so deck.css's
    1:1 aspect-ratio + `object-fit: contain` rules apply. The old
    `.gallery-media` + `.gallery-card` element wasn't styled and was
    rendering product photos at natural 2000px+ size — they were
    dwarfing the rest of the slide on the Conversion + PDP gallery."""
    image_url = str(item.get("image_url", "") or "").strip()
    media = (
        f"<img src='{html.escape(image_url)}' alt='{html.escape(str(item.get('title', 'Listing image')))}' />"
        if image_url
        else "&nbsp;"
    )
    raw_title = str(item.get("title", "") or "")
    title = html.escape(_trim_text(raw_title, 40))
    title_attr = (
        f' data-product-title="{html.escape(raw_title, quote=True)}"'
        if raw_title and item.get("brand_listing")
        else ""
    )
    subtitle = html.escape(str(item.get("subtitle", "")))
    meta = html.escape(str(item.get("meta", "")))
    return (
        f"<article class='gallery-item'{listing_image_marker(image_url)}>"
        f"<div class='pic'>{media}</div>"
        "<div class='meta'>"
        f"<span class='n'{title_attr}>{title}</span>"
        + (f"<div>{subtitle}</div>" if subtitle else "")
        + (f"<div class='muted small'>{meta}</div>" if meta else "")
        + "</div>"
        "</article>"
    )
def _render_signal_list(title: str, hits: list[str], misses: list[str], miss_label: str) -> str:
    """PR34: emit the design's `.cov-list` markup (term · has/miss pill).
    Each row is a single keyword status (✓ covered / ✕ missing), so the
    presenter can scan title-coverage and bullet-coverage at a glance.
    An empty hit and miss list is omitted. A row of "0 covered" is not a metric."""
    if not hits and not misses:
        return ""
    in_label = "in title" if "title" in title.lower() else "in copy"
    miss_label_short = "missing"
    items: list[str] = []
    for term in hits[:5]:
        items.append(
            f"<li><span class='term'>{html.escape(term)}</span>"
            f"<span class='has'>✓ {in_label}</span></li>"
        )
    if not hits:
        items.append(
            f"<li><span class='term muted'>None identified yet</span>"
            f"<span class='has' style='visibility:hidden'>—</span></li>"
        )
    for term in misses[:5]:
        items.append(
            f"<li><span class='term'>{html.escape(term)}</span>"
            f"<span class='miss'>✕ {miss_label_short}</span></li>"
        )
    covered_count = len(hits[:5])
    missing_count = len(misses[:5])
    counts: list[str] = []
    if covered_count:
        counts.append(f"{covered_count} covered")
    if missing_count:
        counts.append(f"{missing_count} {miss_label_short}")
    return (
        "<div class='card-h'>"
        f"<h3>{html.escape(title)}</h3>"
        f"<span class='meta'>{html.escape(' · '.join(counts))}</span>"
        "</div>"
        f"<ul class='cov-list'>{''.join(items)}</ul>"
    )
def _render_resource_card(title: str, description: str, url: str) -> str:
    safe_url = html.escape(url, quote=True)
    return (
        "<article class='resource-card'>"
        f"<h3>{html.escape(title)}</h3>"
        f"<p>{html.escape(description)}</p>"
        f"<a href='{safe_url}' target='_blank' rel='noreferrer'>Open link</a>"
        "</article>"
    )
def _render_embedded_resource_tabs(*, case_study_url: str, creative_mockup_url: str) -> str:
    resources: list[tuple[str, str, str]] = []
    if case_study_url:
        resources.append(("case-studies", "Case studies", case_study_url))
    if creative_mockup_url:
        resources.append(("listing-mockup", "Creative mockup", creative_mockup_url))
    if not resources:
        return ""
    tabs: list[str] = []
    panels: list[str] = []
    for index, (key, label, url) in enumerate(resources):
        active_class = " is-active" if index == 0 else ""
        hidden_attr = "" if index == 0 else " hidden"
        tabs.append(f"<button class='embedded-tab{active_class}' type='button' data-tab='{html.escape(key)}'>{html.escape(label)}</button>")
        if key == "case-studies" and "canva.com" in urlparse(url).netloc.lower():
            panels.append(
                f"<div class='embedded-panel{active_class}' data-panel='{html.escape(key)}'{hidden_attr}>"
                + _render_canva_embed(label=label, url=url)
                + "</div>"
            )
        else:
            preview = _fetch_embed_preview(url)
            panels.append(
                f"<div class='embedded-panel{active_class}' data-panel='{html.escape(key)}'{hidden_attr}>"
                + _render_resource_embed(label=label, url=url, preview=preview)
                + "</div>"
            )
    return "<div class='embedded-resource-section'><div class='embedded-tabs'>" + "".join(tabs) + "</div><div class='embedded-panels'>" + "".join(panels) + "</div></div>"
def _fetch_embed_preview(url: str) -> dict[str, str]:
    """Fetch a Canva/case-study URL and pull og:title + og:image for the embed card.

    Hard-capped at 5s so a slow/down third-party host can't stall an entire
    deck render. Any network/HTTP/parse error is silently treated as "no
    preview available" — the renderer falls back to a plain link card.
    """
    safe_url = str(url or "").strip()
    if not safe_url:
        return {}
    try:
        response = requests.get(
            safe_url,
            headers={
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
            },
            timeout=5,
        )
        response.raise_for_status()
    except (requests.RequestException, ValueError):
        return {}
    content = response.text or ""
    title = _extract_first(
        content,
        r'<meta\s+property="og:title"\s+content="([^"]+)"',
        r"<title>\s*(.*?)\s*</title>",
    ).strip()
    image_url = _extract_first(
        content,
        r'<meta\s+property="og:image"\s+content="([^"]+)"',
        r'<meta\s+name="twitter:image"\s+content="([^"]+)"',
    ).replace("\\u0026", "&").replace("\\/", "/").strip()
    return {
        "title": _clean_scraped_text(title),
        "image_url": image_url,
    }
def _render_resource_embed(*, label: str, url: str, preview: dict[str, str]) -> str:
    image_url = str(preview.get("image_url", "") or "").strip()
    preview_title = str(preview.get("title", "") or label).strip()
    safe_url = html.escape(url, quote=True)
    if "canva.com" in urlparse(url).netloc.lower():
        media = (
            f"<img src='{html.escape(image_url, quote=True)}' alt='{html.escape(preview_title)}' />"
            if image_url
            else "<div class='image-fallback'>Preview unavailable</div>"
        )
        # PR36: link text follows the panel label ("Open case studies" /
        # "Open creative mockup") rather than always saying "Open in Canva"
        # — the resource may live anywhere, and the destination isn't always
        # Canva. Cleaner copy when read aloud on a sales call.
        link_text = f"Open {label.lower()}" if label else "Open resource"
        return (
            "<div class='resource-preview-card'>"
            f"<div class='resource-preview-media'>{media}</div>"
            f"<div class='resource-preview-copy'><h3>{html.escape(label)}</h3><p>{html.escape(preview_title)}</p>"
            f"<a class='resource-link' href='{safe_url}' target='_blank' rel='noreferrer'>{html.escape(link_text)} →</a></div>"
            "</div>"
        )
    return f"<iframe src='{safe_url}' title='{html.escape(label)}' loading='lazy' referrerpolicy='no-referrer-when-downgrade'></iframe>"
def _render_canva_embed(*, label: str, url: str) -> str:
    safe_url = html.escape(url, quote=True)
    parsed = urlparse(url)
    embed_src = f"{parsed.scheme}://{parsed.netloc}{parsed.path}?embed"
    safe_embed = html.escape(embed_src, quote=True)
    # PR36: link text follows the panel label rather than the host. The
    # iframe is still embedded; the text just reads cleaner.
    link_text = f"Open {label.lower()}" if label else "Open resource"
    return (
        "<div class='canva-embed-wrap'>"
        "<div class='canva-embed-frame'>"
        f"<iframe loading='lazy' src='{safe_embed}' title='{html.escape(label)}' allowfullscreen='allowfullscreen' allow='fullscreen'></iframe>"
        "</div>"
        f"<a class='resource-link' href='{safe_url}' target='_blank' rel='noopener'>{html.escape(link_text)} →</a>"
        "</div>"
    )
def _render_offer_card(card: dict[str, Any], *, featured: bool = False) -> str:
    """PR35: rebuild offer-card markup to match the design spec.

    Structure:
      <article class="offer-card[ featured]">
        <h3>{title}</h3>
        <p class="desc">{description}</p>
        <dl>
          <div><dt>Monthly retainer</dt><dd>{price}</dd></div>
          <div><dt>{commission_label}</dt><dd>{commission}</dd></div>
          <div><dt>Commission baseline</dt><dd>{baseline}</dd></div>
          <div><dt>Term</dt><dd>{term}</dd></div>
        </dl>
        <p class="bonus">+ {bonus}</p>          <!-- green pill text -->
        <a class="cta" href="...">Get started →</a>
      </article>

    `.featured` adds a "Recommended" pill above the card and switches the
    CTA to sky-deep filled background. Term defaults to a sensible value
    if the card dict doesn't supply one (legacy callers don't).
    """
    cls = "offer-card featured" if featured else "offer-card"
    title = html.escape(str(card.get("title", "")))
    desc = html.escape(str(card.get("description", "")))
    price = html.escape(str(card.get("price", "")))
    price_label = html.escape(str(card.get("price_label", "Monthly retainer")))
    commission = html.escape(str(card.get("commission", "")))
    commission_label = html.escape(str(card.get("commission_label", "Commission on growth")))
    baseline = html.escape(str(card.get("baseline", "")))
    baseline_label = html.escape(str(card.get("baseline_label", "Commission baseline")))
    term = html.escape(str(card.get("term") or card.get("term_label") or "3 months minimum"))
    term_label = html.escape(str(card.get("term_field_label", "Term")))
    # PR35: data sometimes stores bonus with a leading "+" already (e.g.
    # "+TikTok Shop Support"). The renderer prepends "+ " — strip the
    # leading symbol to avoid the double-plus in "+ +TikTok Shop".
    bonus_raw = str(card.get("bonus", "") or "").strip()
    if bonus_raw.startswith("+"):
        bonus_raw = bonus_raw.lstrip("+ \t").strip()
    bonus = html.escape(bonus_raw)
    cta_text = html.escape(str(card.get("cta_text") or "Get started"))

    rows: list[str] = []
    if price:
        rows.append(f"<div><dt>{price_label}</dt><dd>{price}</dd></div>")
    if commission:
        rows.append(f"<div><dt>{commission_label}</dt><dd>{commission}</dd></div>")
    if baseline:
        rows.append(f"<div><dt>{baseline_label}</dt><dd>{baseline}</dd></div>")
    if term:
        rows.append(f"<div><dt>{term_label}</dt><dd>{term}</dd></div>")
    rows_html = "".join(rows)
    bonus_html = f"<p class='bonus'>+ {bonus}</p>" if bonus else ""
    return (
        f"<article class='{cls}'>"
        f"<h3>{title}</h3>"
        f"<p class='desc'>{desc}</p>"
        f"<dl>{rows_html}</dl>"
        f"{bonus_html}"
        f"<a class='cta' href='https://anatainc.com/contact' target='_blank' rel='noreferrer'>{cta_text} →</a>"
        "</article>"
    )
def _render_comparison_listing_cell(*, image_url: str, title: str, brand: str, emphasized: bool, missing_image_asset: str = "", hide_missing_label: bool = False) -> str:
    if image_url:
        media = f"<img src='{html.escape(image_url, quote=True)}' alt='{html.escape(title)}' />"
    elif hide_missing_label:
        media = "<div class='comparison-thumb-empty' aria-hidden='true'></div>"
    else:
        media = missing_image_asset if missing_image_asset else "<div class='image-fallback compact'>No image</div>"
    return (
        f"<div class='comparison-listing{' is-target' if emphasized else ''}'>"
        f"<div class='comparison-thumb'>{media}</div>"
        f"<div><strong>{html.escape(title)}</strong><div class='muted'>{html.escape(brand)}</div></div>"
        "</div>"
    )
def _render_plain_metric(value: str) -> str:
    return f"<div class='comparison-metric'><strong>{html.escape(_format_metric_display(value))}</strong></div>"
def _render_target_plain_metric(value: str, *, missing_reason: str) -> str:
    cleaned = str(value or "").strip()
    if cleaned and cleaned.lower() not in {"n/a", "na", "unavailable"}:
        return _render_plain_metric(cleaned)
    reason = str(missing_reason or "").strip()
    reason_html = f"<span class='metric-delta'>{html.escape(reason)}</span>" if reason else ""
    return (
        "<div class='comparison-metric comparison-metric-missing'>"
        "<strong>Unavailable</strong>"
        f"{reason_html}"
        "</div>"
    )
def _render_metric_with_delta(display_value: str, target_value: float | None, benchmark_value: float | None, *, inverse: bool, unit: str = "number") -> str:
    delta = _format_metric_delta(target_value, benchmark_value, inverse=inverse, unit=unit)
    delta_html = f"<span class='metric-delta'>{html.escape(delta)}</span>" if delta else ""
    return f"<div class='comparison-metric'><strong>{html.escape(_format_metric_display(display_value))}</strong>{delta_html}</div>"
def _render_target_metric(
    display_value: str,
    target_value: float | None,
    benchmark_value: float | None,
    *,
    inverse: bool,
    missing_reason: str,
    unit: str = "number",
) -> str:
    cleaned = str(display_value or "").strip()
    if cleaned and cleaned.lower() not in {"n/a", "na", "unavailable"}:
        return _render_metric_with_delta(cleaned, target_value, benchmark_value, inverse=inverse, unit=unit)
    reason = str(missing_reason or "").strip()
    reason_html = f"<span class='metric-delta'>{html.escape(reason)}</span>" if reason else ""
    return (
        "<div class='comparison-metric comparison-metric-missing'>"
        "<strong>Unavailable</strong>"
        f"{reason_html}"
        "</div>"
    )
def _render_help_badge(text: str) -> str:
    return f"<span class='help-badge' title='{html.escape(text, quote=True)}'>?</span>"
def _render_emphasis_list_item(text: str) -> str:
    highlighted = html.escape(text)
    highlighted = re.sub(r"'([^']+)'", r"<mark>\1</mark>", highlighted)
    return f"<li>{highlighted}</li>"
def render_visual_proof_panel(
    *,
    target: dict[str, Any],
    best_seller: Any,
    cro_recommendations: list[str],
    creative_recommendations: list[str],
    missing_image_asset: str = "",
    launch_mode: bool = False,
) -> str:
    """Audit item 7: side-by-side visual proof panel for the
    "Where the listing needs to improve" slide.

    Shows the target listing's hero image next to the best-seller's hero
    image with a short caption underneath that surfaces the most concrete
    CRO/Creative deltas. Gives the prospect a literal visual comparison
    instead of just text bullets telling them what to fix.
    """
    target_image = str(target.get("image_url") or "").strip()
    unnamed = "The product" if launch_mode else "Your listing"
    target_brand = str(target.get("brand_name") or unnamed).strip()
    from sales_support_agent.services.deck.formatting import usable_product_title

    safe_title = usable_product_title(str(target.get("title") or ""), brand=target_brand)
    target_title = safe_title or str(target.get("asin") or "").strip()

    bs_image = ""
    bs_brand = ""
    bs_title = ""
    if best_seller is not None:
        bs_image = str(getattr(best_seller, "image_url", "") or "").strip()
        bs_brand = str(getattr(best_seller, "brand", "") or "Best seller").strip()
        bs_title = str(getattr(best_seller, "title", "") or "Best seller").strip()

    def _media(url: str) -> str:
        if url:
            return f"<img src='{html.escape(url, quote=True)}' alt='{html.escape(target_title)}' />"
        if missing_image_asset:
            return missing_image_asset
        return "<div class='image-fallback' aria-hidden='true'></div>"

    # Pick the first concrete CRO recommendation and the first creative
    # recommendation as the visual-proof captions. Skip generic ones that
    # don't reference a specific element of the listing.
    proof_lines: list[str] = []
    for rec in cro_recommendations[:1]:
        proof_lines.append(rec)
    for rec in creative_recommendations[:1]:
        proof_lines.append(rec)
    caption_html = "".join(
        f"<li>{html.escape(_trim_text(line, 220))}</li>" for line in proof_lines if line
    )
    benchmark_html = ""
    if best_seller is not None:
        benchmark_html = (
            "<div class='visual-proof-arrow' aria-hidden='true'>→</div>"
            "<figure class='visual-proof-card visual-proof-benchmark'>"
            f"<div class='visual-proof-thumb'>{_media(bs_image)}</div>"
            "<figcaption>"
            "<span class='eyebrow-subtle'>Best-seller benchmark</span>"
            f"<strong>{html.escape(_trim_text(bs_title, 48))}</strong>"
            f"<span class='muted'>{html.escape(bs_brand)}</span>"
            "</figcaption>"
            "</figure>"
        )

    return (
        "<div class='visual-proof-panel'>"
        "<div class='visual-proof-grid'>"
        f"<figure class='visual-proof-card visual-proof-target'{listing_image_marker(target_image, required=not launch_mode or bool(target_image))}>"
        f"<div class='visual-proof-thumb'>{_media(target_image)}</div>"
        "<figcaption>"
        f"<span class='eyebrow-subtle'>{'Launch product' if launch_mode else 'Your listing today'}</span>"
        f"{'<strong data-product-title=\"' + html.escape(safe_title, quote=True) + '\">' + html.escape(_trim_text(safe_title, 48)) + '</strong>' if safe_title else ''}"
        f"<span class='muted'>{html.escape(target_brand)}</span>"
        "</figcaption>"
        "</figure>"
        f"{benchmark_html}"
        "</div>"
        + (
            f"<div class='visual-proof-caption'><strong>{'What the side-by-side shows:' if best_seller is not None else 'What to build:'}</strong><ul>{caption_html}</ul></div>"
            if caption_html
            else ""
        )
        + "</div>"
    )


def _render_recommendation_item(text: str) -> str:
    return f"<li>{_highlight_competitor_names(html.escape(text))}</li>"
def _render_action_item(text: str) -> str:
    safe = html.escape(text)
    safe = re.sub(r"^([^:;]{3,80}[:;])", r"<strong>\1</strong>", safe)
    safe = re.sub(r"(Important title keywords are still missing:|The bullets / description are not covering:|The prospect is not currently visible in the Amazon market set, so|The current listing copy does not expose enough product-story detail;|The review moat is still light, so)", r"<strong>\1</strong>", safe)
    return f"<li>{safe}</li>"
def _highlight_competitor_names(text: str) -> str:
    return re.sub(r"([A-Z][A-Za-z0-9&' -]{2,})", r"<strong>\1</strong>", text, count=1)
