"""Helium 10 CSV parsing helpers for the Amazon-first deck flow."""

from __future__ import annotations

import csv
import io
import math
import re
from dataclasses import dataclass
from typing import Any, Iterable


@dataclass(frozen=True)
class XrayProduct:
    display_order: int
    title: str
    asin: str
    url: str
    image_url: str
    brand: str
    price: float | None
    price_label: str
    revenue: float | None
    revenue_label: str
    units_sold: float | None
    units_label: str
    bsr: float | None
    bsr_label: str
    rating: float | None
    rating_label: str
    review_count: int | None
    category: str
    seller_country: str
    size_tier: str
    fulfillment: str
    dimensions: str
    weight: str
    # Parent-level figures group size variants for display. Market totals
    # use the ASIN columns above, because parent revenue is repeated on
    # every child and is often larger than that ASIN's own sales.
    parent_revenue: float | None = None
    parent_units: float | None = None
    # True when revenue/units were copied from the parent columns because the
    # ASIN cell was blank. That parent figure is identical on every child, so
    # totals count it once per parent instead of once per child.
    revenue_is_parent_fallback: bool = False
    units_is_parent_fallback: bool = False
    parent_asin: str = ""


@dataclass(frozen=True)
class KeywordInsight:
    phrase: str
    search_volume: int | None
    search_volume_label: str
    keyword_sales: int | None
    keyword_sales_label: str
    suggested_ppc_bid: float | None
    competing_products: int | None
    title_density: int | None
    competitor_rank_avg: float | None


@dataclass(frozen=True)
class DistributionSlice:
    label: str
    count: int
    share: float


@dataclass(frozen=True)
class Helium10XrayReport:
    products: list[XrayProduct]
    total_revenue: float
    total_units_sold: float
    average_bsr: float | None
    average_price: float | None
    average_rating: float | None
    search_results_count: int
    revenue_over_5000_count: int
    under_75_reviews_count: int
    seller_country_distribution: list[DistributionSlice]
    size_tier_distribution: list[DistributionSlice]
    fulfillment_distribution: list[DistributionSlice]
    warnings: list[str]
    # PR45: distinct brand count after parent-listing dedupe.
    # search_results_count is row count (every variant), this is brand count.
    distinct_brand_count: int = 0
    # Automated-deck evidence metadata. Defaults preserve the manual Helium 10
    # path, whose comparison set was explicitly supplied by an operator.
    evidence_status: str = "ready"
    market_evidence_sufficient: bool = True
    market_evidence_reason: str = ""
    discovery_query: str = ""
    comparison_audit: tuple[dict[str, object], ...] = ()
    evidence_version: int = 2
    qualified_count: int | None = None
    candidate_count: int | None = None
    median_relevance: float | None = None
    # Share of organic listings in each price band. Empty when no prices parsed.
    price_band_distribution: list[DistributionSlice] | None = None

    def find_by_asin(self, asin: str) -> XrayProduct | None:
        normalized = _extract_asin(asin)
        if not normalized:
            return None
        for product in self.products:
            product_asin = _extract_asin(product.asin) or _extract_asin(product.url)
            if product_asin == normalized:
                return product
        return None


def empty_xray_report(*, warning: str = "") -> Helium10XrayReport:
    """PR38: synthetic empty Xray report for DTC-mode decks where the user
    only supplied a Shopify product URL (no Helium 10 competitor CSV).
    Downstream renderers expect this object to exist; a valid empty report
    keeps the rest of the pipeline working without "comparable listings"
    data."""
    return Helium10XrayReport(
        products=[],
        total_revenue=0.0,
        total_units_sold=0.0,
        average_bsr=None,
        average_price=None,
        average_rating=None,
        search_results_count=0,
        revenue_over_5000_count=0,
        under_75_reviews_count=0,
        seller_country_distribution=[],
        size_tier_distribution=[],
        fulfillment_distribution=[],
        warnings=[warning] if warning else [],
        evidence_status="missing",
        market_evidence_sufficient=False,
        market_evidence_reason=(
            "No competitor market export was supplied, so category revenue, "
            "units, and brand counts are withheld."
        ),
    )


@dataclass(frozen=True)
class Helium10KeywordReport:
    keywords: list[KeywordInsight]
    total_search_volume: int
    average_search_volume: float | None
    top_search_volume: int | None
    average_competing_products: float | None
    average_title_density: float | None
    warnings: list[str]


@dataclass(frozen=True)
class CerebroKeywordInsight:
    phrase: str
    search_volume: int | None
    keyword_sales: int | None
    search_volume_trend: str
    target_rank: int | None
    target_impression_proxy: int
    competitor_ranks: dict[str, int | None]


@dataclass(frozen=True)
class Helium10CerebroReport:
    keywords: list[CerebroKeywordInsight]
    competitor_asins: list[str]
    top_20_ranked_keywords: int
    impression_proxy: int
    warnings: list[str]


@dataclass(frozen=True)
class WordFrequencyInsight:
    word: str
    frequency: int


@dataclass(frozen=True)
class WordFrequencyReport:
    words: list[WordFrequencyInsight]
    total_frequency: int
    warnings: list[str]


LOWER_IS_BETTER_NUMERIC_HEADERS: frozenset[str] = frozenset(
    {
        "bsr",
        "display order",
        "competing products",
        "title density",
        "competitor rank avg",
    }
)


def parse_xray_csvs(contents: list[bytes]) -> Helium10XrayReport:
    merged = _merge_xray_csvs(contents)
    return parse_xray_csv(merged)


def parse_xray_csv(content: bytes) -> Helium10XrayReport:
    decoded = content.decode("utf-8-sig").strip()
    if not decoded:
        raise RuntimeError("Competitor Xray CSV is empty.")

    reader = csv.DictReader(io.StringIO(decoded))
    headers = {str(header or "").strip().lower(): header for header in (reader.fieldnames or [])}
    required = {
        "product details",
        "asin",
        "url",
        "image url",
        "brand",
        "price  $",
        "asin revenue",
        "asin sales",
        "bsr",
        "ratings",
        "review count",
    }
    missing = sorted(field for field in required if field not in headers)
    if missing:
        raise RuntimeError(f"Competitor Xray CSV is missing columns: {', '.join(missing)}")

    parsed_rows: list[tuple[bool, int, dict[str, str], str, str]] = []
    for index, row in enumerate(reader, start=1):
        title = _clean_text(row.get(headers["product details"], ""))
        asin = _extract_asin(row.get(headers["asin"], "")) or _extract_asin(row.get(headers["url"], ""))
        if not title or not asin:
            continue
        parsed_rows.append((_is_sponsored_title(title), index, row, title, asin))

    # A sponsored placement is skipped only when the same ASIN also has an
    # organic row. Dropping every "($)" title removed products whose only
    # exported row was the ad slot (run 3894: RVLock Compact, ONNAIS).
    organic_asins = {
        asin
        for sponsored, _index, _row, _title, asin in parsed_rows
        if not sponsored
    }
    products: list[XrayProduct] = []
    warnings: list[str] = []
    sponsored_skipped = 0
    sponsored_only_kept = 0
    seen_asins: set[str] = set()
    for sponsored, index, row, title, asin in parsed_rows:
        if asin in seen_asins:
            if sponsored:
                sponsored_skipped += 1
            continue
        if sponsored and asin in organic_asins:
            sponsored_skipped += 1
            continue
        if sponsored:
            title = re.sub(r"^\(\$\)\s*", "", title).strip() or title
            sponsored_only_kept += 1
        seen_asins.add(asin)
        asin_revenue = _parse_number(row.get(headers["asin revenue"], ""))
        asin_units = _parse_number(row.get(headers["asin sales"], ""))
        parent_revenue = (
            _parse_number(row.get(headers["parent level revenue"], ""))
            if "parent level revenue" in headers
            else None
        )
        parent_units = (
            _parse_number(row.get(headers["parent level sales"], ""))
            if "parent level sales" in headers
            else None
        )
        # Market totals are ASIN revenue and ASIN sales. Parent Level
        # Revenue is the same number on every size variant and, on run
        # 3894, was several times the ASIN's own revenue (Kohree
        # $45,753.31 parent vs $4,002.64 ASIN).
        revenue_is_parent_fallback = asin_revenue is None and parent_revenue is not None
        units_is_parent_fallback = asin_units is None and parent_units is not None
        parent_asin = ""
        for _parent_header in ("parent asin", "variation parent asin"):
            if _parent_header in headers:
                parent_asin = _extract_asin(row.get(headers[_parent_header], "")) or ""
                if parent_asin:
                    break
        revenue = asin_revenue if asin_revenue is not None else parent_revenue
        units = asin_units if asin_units is not None else parent_units
        products.append(
            XrayProduct(
                display_order=int(_parse_number(row.get(headers.get("display order", ""), "")) or index),
                title=title,
                asin=asin,
                url=_clean_text(row.get(headers["url"], "")),
                image_url=_clean_text(row.get(headers["image url"], "")),
                brand=_clean_text(row.get(headers["brand"], "")),
                price=_parse_number(row.get(headers["price  $"], "")),
                price_label=_label_money(row.get(headers["price  $"], "")),
                revenue=revenue,
                revenue_label=_label_money(row.get(headers["asin revenue"], ""))
                if asin_revenue is not None
                else _label_money(row.get(headers.get("parent level revenue", ""), "")),
                units_sold=units,
                units_label=_clean_text(row.get(headers["asin sales"], ""))
                if asin_units is not None
                else _clean_text(row.get(headers.get("parent level sales", ""), "")),
                bsr=_parse_number(row.get(headers["bsr"], "")),
                bsr_label=_clean_text(row.get(headers["bsr"], "")),
                rating=_parse_number(row.get(headers["ratings"], "")),
                rating_label=_clean_text(row.get(headers["ratings"], "")),
                review_count=_parse_int(row.get(headers["review count"], "")),
                category=_clean_text(row.get(headers.get("category", ""), "")),
                seller_country=_clean_text(row.get(headers.get("seller country/region", ""), "")) or "N/A",
                size_tier=_clean_text(row.get(headers.get("size tier", ""), "")) or "Unknown",
                fulfillment=_clean_text(row.get(headers.get("fulfillment", ""), "")) or "Unknown",
                dimensions=_clean_text(row.get(headers.get("dimensions", ""), "")),
                weight=_clean_text(row.get(headers.get("weight", ""), "")),
                parent_revenue=parent_revenue,
                parent_units=parent_units,
                revenue_is_parent_fallback=revenue_is_parent_fallback,
                units_is_parent_fallback=units_is_parent_fallback,
                parent_asin=parent_asin,
            )
        )

    if not products:
        raise RuntimeError("Competitor Xray CSV did not contain any usable product rows.")

    if sponsored_skipped:
        warnings.append(
            f"Filtered out {sponsored_skipped} sponsored-ad row{'s' if sponsored_skipped != 1 else ''} "
            f"(title prefixed with '($)') where the ASIN also had an organic row."
        )
    if sponsored_only_kept:
        warnings.append(
            f"Kept {sponsored_only_kept} listing{'s' if sponsored_only_kept != 1 else ''} "
            "whose only Xray row was a sponsored placement, so the product stayed in the organic set."
        )

    # Genuine ASIN amounts add across children. A parent figure used only
    # because the ASIN cell was blank is the same number on every child, so
    # it is counted once per parent.
    total_revenue = total_for_field(products, "revenue")
    total_units = total_for_field(products, "units")
    distinct_brand_count = len({brand.casefold() for brand, _members in brand_assignments(products)})
    prices = [product.price for product in products if product.price is not None]
    bsrs = [product.bsr for product in products if product.bsr is not None]
    ratings = [product.rating for product in products if product.rating is not None]

    return Helium10XrayReport(
        products=sorted(products, key=lambda item: (-(item.revenue or 0.0), item.display_order, item.title.lower())),
        total_revenue=total_revenue,
        total_units_sold=total_units,
        average_bsr=_avg(bsrs),
        average_price=_avg(prices),
        average_rating=_avg(ratings),
        search_results_count=len(products),
        revenue_over_5000_count=count_at_or_above(products, "revenue", 5000),
        under_75_reviews_count=sum(1 for product in products if (product.review_count or 0) < 75),
        seller_country_distribution=_build_distribution(product.seller_country for product in products),
        size_tier_distribution=_build_distribution(product.size_tier for product in products),
        fulfillment_distribution=_build_distribution(product.fulfillment for product in products),
        warnings=warnings,
        distinct_brand_count=distinct_brand_count,
        price_band_distribution=_build_price_bands(product.price for product in products),
    )


def _is_sponsored_title(title: str) -> bool:
    """Helium 10 prefixes a sponsored SERP placement with ``($)``."""

    cleaned = title.strip()
    return cleaned.startswith("($)") or (cleaned.startswith("$") and cleaned.lstrip().startswith("($)"))


_PRICE_BANDS: tuple[tuple[float, float | None, str], ...] = (
    (0, 25, "Under $25"),
    (25, 50, "$25-49"),
    (50, 100, "$50-99"),
    (100, 150, "$100-149"),
    (150, 200, "$150-199"),
    (200, None, "$200+"),
)


def _price_band_label(price: float) -> str:
    for floor, ceiling, label in _PRICE_BANDS:
        if price >= floor and (ceiling is None or price < ceiling):
            return label
    return "$200+"


def _build_price_bands(prices: Iterable[float | None]) -> list[DistributionSlice]:
    """Share of organic listings in each price band, cheapest band first."""

    counts: dict[str, int] = {}
    total = 0
    for price in prices:
        if price is None or price <= 0:
            continue
        label = _price_band_label(float(price))
        counts[label] = counts.get(label, 0) + 1
        total += 1
    if total <= 0:
        return []
    order = [label for _floor, _ceiling, label in _PRICE_BANDS]
    return [
        DistributionSlice(label=label, count=counts[label], share=counts[label] / total)
        for label in order
        if counts.get(label)
    ]


def parse_keyword_csvs(contents: list[bytes]) -> Helium10KeywordReport | None:
    merged = _merge_keyword_csvs(contents)
    if merged is None:
        return None
    return parse_keyword_csv(merged)


def parse_keyword_csv(content: bytes | None) -> Helium10KeywordReport | None:
    if content is None:
        return None
    decoded = content.decode("utf-8-sig").strip()
    if not decoded:
        return None

    reader = csv.DictReader(io.StringIO(decoded))
    headers = {str(header or "").strip().lower(): header for header in (reader.fieldnames or [])}
    required = {"keyword phrase", "search volume"}
    missing = sorted(field for field in required if field not in headers)
    if missing:
        raise RuntimeError(f"Keyword Xray CSV is missing columns: {', '.join(missing)}")

    keywords: list[KeywordInsight] = []
    for row in reader:
        phrase = _clean_text(row.get(headers["keyword phrase"], ""))
        if not phrase:
            continue
        keywords.append(
            KeywordInsight(
                phrase=phrase,
                search_volume=_parse_int(row.get(headers["search volume"], "")),
                search_volume_label=_clean_text(row.get(headers["search volume"], "")),
                keyword_sales=_parse_int(row.get(headers.get("keyword sales", ""), "")),
                keyword_sales_label=_clean_text(row.get(headers.get("keyword sales", ""), "")),
                suggested_ppc_bid=_parse_number(row.get(headers.get("suggested ppc bid", ""), "")),
                competing_products=_parse_int(row.get(headers.get("competing products", ""), "")),
                title_density=_parse_int(row.get(headers.get("title density", ""), "")),
                competitor_rank_avg=_parse_number(row.get(headers.get("competitor rank (avg)", ""), "")),
            )
        )

    if not keywords:
        return None

    sorted_keywords = sorted(keywords, key=lambda item: (-(item.search_volume or 0), item.phrase.lower()))
    volumes = [keyword.search_volume for keyword in sorted_keywords if keyword.search_volume is not None]
    competing = [keyword.competing_products for keyword in sorted_keywords if keyword.competing_products is not None]
    title_density = [keyword.title_density for keyword in sorted_keywords if keyword.title_density is not None]
    return Helium10KeywordReport(
        keywords=sorted_keywords,
        total_search_volume=sum(volumes),
        average_search_volume=_avg(volumes),
        top_search_volume=max(volumes) if volumes else None,
        average_competing_products=_avg(competing),
        average_title_density=_avg(title_density),
        warnings=[],
    )


def parse_cerebro_csv(content: bytes | None) -> Helium10CerebroReport | None:
    if content is None:
        return None
    decoded = content.decode("utf-8-sig").strip()
    if not decoded:
        return None

    reader = csv.DictReader(io.StringIO(decoded))
    fieldnames = [str(header or "").strip() for header in (reader.fieldnames or []) if str(header or "").strip()]
    headers = {header.lower(): header for header in fieldnames}
    required = {"keyword phrase", "search volume", "position (rank)"}
    missing = sorted(field for field in required if field not in headers)
    if missing:
        raise RuntimeError(f"Cerebro CSV is missing columns: {', '.join(missing)}")

    competitor_headers = [header for header in fieldnames if _extract_asin(header)]
    keywords: list[CerebroKeywordInsight] = []
    for row in reader:
        phrase = _clean_text(row.get(headers["keyword phrase"], ""))
        if not phrase:
            continue
        search_volume = _parse_int(row.get(headers["search volume"], ""))
        target_rank = _parse_rank(row.get(headers["position (rank)"], ""))
        competitor_ranks = {
            _extract_asin(header): _parse_rank(row.get(header, ""))
            for header in competitor_headers
            if _extract_asin(header)
        }
        keywords.append(
            CerebroKeywordInsight(
                phrase=phrase,
                search_volume=search_volume,
                keyword_sales=_parse_int(row.get(headers.get("keyword sales", ""), "")),
                search_volume_trend=_clean_text(row.get(headers.get("search volume trend", ""), "")),
                target_rank=target_rank,
                target_impression_proxy=search_volume if search_volume is not None and _rank_is_top_20(target_rank) else 0,
                competitor_ranks=competitor_ranks,
            )
        )

    if not keywords:
        return None

    sorted_keywords = sorted(
        keywords,
        key=lambda item: (
            0 if _rank_is_top_20(item.target_rank) else 1,
            -(item.search_volume or 0),
            item.phrase.lower(),
        ),
    )
    return Helium10CerebroReport(
        keywords=sorted_keywords,
        competitor_asins=[_extract_asin(header) for header in competitor_headers if _extract_asin(header)],
        top_20_ranked_keywords=sum(1 for item in sorted_keywords if _rank_is_top_20(item.target_rank)),
        impression_proxy=sum(item.target_impression_proxy for item in sorted_keywords),
        warnings=[],
    )


def parse_word_frequency_csv(content: bytes | None) -> WordFrequencyReport | None:
    if content is None:
        return None
    decoded = content.decode("utf-8-sig").strip()
    if not decoded:
        return None

    reader = csv.DictReader(io.StringIO(decoded))
    headers = {str(header or "").strip().lower(): header for header in (reader.fieldnames or [])}
    required = {"word", "frequency"}
    missing = sorted(field for field in required if field not in headers)
    if missing:
        raise RuntimeError(f"Word frequency CSV is missing columns: {', '.join(missing)}")

    words: list[WordFrequencyInsight] = []
    for row in reader:
        word = _clean_text(row.get(headers["word"], "")).lower()
        frequency = _parse_int(row.get(headers["frequency"], ""))
        if not word or frequency is None or frequency <= 0:
            continue
        words.append(WordFrequencyInsight(word=word, frequency=frequency))

    if not words:
        return None

    sorted_words = sorted(words, key=lambda item: (-item.frequency, item.word))
    return WordFrequencyReport(
        words=sorted_words,
        total_frequency=sum(item.frequency for item in sorted_words),
        warnings=[],
    )


# ---------------------------------------------------------------------------
# PR40: Auto-detection of Helium 10 CSV file types from headers + row count.
# The admin form now accepts a single multi-file upload and the server
# routes each CSV to the right slot in the deck pipeline.
# ---------------------------------------------------------------------------

# Lowercased header signatures per file type. We require ALL of these to be
# present in the CSV for a match — Helium 10 export columns are stable.
_XRAY_REQUIRED = {"product details", "asin", "price  $", "asin revenue", "asin sales"}
_KEYWORD_REQUIRED = {"keyword phrase", "search volume"}
_CEREBRO_EXTRA = {"position (rank)"}  # added on top of keyword signature
_WORD_FREQUENCY_REQUIRED = {"word", "frequency"}


def detect_csv_kind(content: bytes | None) -> str:
    """Sniff a Helium 10 CSV's headers + first few rows and return one of:

      "target_xray"      — Xray export with exactly 1 product row
      "competitor_xray"  — Xray export with 2+ product rows
      "cerebro"          — Cerebro export (per-keyword target rank)
      "keyword"          — Magnet/Keyword export (no rank column)
      "word_frequency"   — Word-frequency single-column export
      "unknown"          — header doesn't match any known shape

    The Xray target/competitor split is decided by row count: a target Xray
    is a single-row export of just the prospect's listing; a competitor Xray
    is the niche page-one set (typically 10–60 rows).
    """
    if not content:
        return "unknown"
    try:
        decoded = content.decode("utf-8-sig").strip()
    except UnicodeDecodeError:
        return "unknown"
    if not decoded:
        return "unknown"
    try:
        reader = csv.DictReader(io.StringIO(decoded))
        headers_raw = list(reader.fieldnames or [])
    except csv.Error:
        return "unknown"
    headers_lc = {str(h or "").strip().lower() for h in headers_raw}

    if _WORD_FREQUENCY_REQUIRED.issubset(headers_lc):
        return "word_frequency"
    if _KEYWORD_REQUIRED.issubset(headers_lc):
        # Cerebro = keyword + per-keyword target rank
        if _CEREBRO_EXTRA.issubset(headers_lc):
            return "cerebro"
        return "keyword"
    if _XRAY_REQUIRED.issubset(headers_lc):
        # PR43: target Xray = an ASIN list where ALL product rows belong to
        # the SAME LISTING. That covers two real shapes:
        #   - 1 product row (single-variant listing)
        #   - parent + multi-variant export (multiple rows, all same Brand)
        # Competitor Xray = many different brands competing in the niche.
        # Heuristic: distinct Brand count across populated product rows.
        # 1 distinct brand → target_xray; 2+ → competitor_xray. Catches the
        # parent+children case File 2 of the user's Drink Mix data, where
        # row 1 is fully populated and rows 2-4 are sparse variant rows.
        reader = csv.DictReader(io.StringIO(decoded))
        header_map = {str(h or "").strip().lower(): h for h in (reader.fieldnames or [])}
        asin_h = header_map.get("asin", "")
        url_h = header_map.get("url", "")
        title_h = header_map.get("product details", "")
        brand_h = header_map.get("brand", "")
        product_rows = 0
        brands: set[str] = set()
        for row in reader:
            title = (row.get(title_h) or "").strip()
            asin = _extract_asin(row.get(asin_h, "") or "") or _extract_asin(row.get(url_h, "") or "")
            if title and asin:
                product_rows += 1
                brand_value = (row.get(brand_h) or "").strip().lower()
                if brand_value:
                    brands.add(brand_value)
        if product_rows == 0:
            return "competitor_xray"  # malformed-but-Xray-shaped — let parser raise
        if product_rows == 1 or len(brands) <= 1:
            return "target_xray"
        return "competitor_xray"
    return "unknown"


def extract_target_asin_from_xray(content: bytes | None) -> str:
    """Pull the single ASIN from a target Xray CSV (1-row export). Returns
    "" when the file isn't a single-row Xray. Used to populate the target
    product input automatically when the user uploads a target Xray instead
    of typing/pasting the ASIN."""
    if not content:
        return ""
    if detect_csv_kind(content) != "target_xray":
        return ""
    try:
        decoded = content.decode("utf-8-sig").strip()
    except UnicodeDecodeError:
        return ""
    reader = csv.DictReader(io.StringIO(decoded))
    header_lc = {str(h or "").strip().lower(): h for h in (reader.fieldnames or [])}
    asin_header = header_lc.get("asin", "")
    url_header = header_lc.get("url", "")
    for row in reader:
        asin = _extract_asin(row.get(asin_header, "") or "") or _extract_asin(row.get(url_header, "") or "")
        if asin:
            return asin
    return ""


def _merge_xray_csvs(contents: list[bytes]) -> bytes:
    decoded_inputs = [content.decode("utf-8-sig").strip() for content in contents if content and content.decode("utf-8-sig").strip()]
    if not decoded_inputs:
        raise RuntimeError("Competitor Xray CSV is empty.")

    merged_rows: dict[str, dict[str, str]] = {}
    header_order: list[str] = []
    for decoded in decoded_inputs:
        reader = csv.DictReader(io.StringIO(decoded))
        headers = [str(header or "").strip() for header in (reader.fieldnames or []) if str(header or "").strip()]
        for header in headers:
            if header not in header_order:
                header_order.append(header)
        header_map = {str(header or "").strip().lower(): str(header or "").strip() for header in (reader.fieldnames or [])}
        asin_header = header_map.get("asin", "")
        url_header = header_map.get("url", "")
        for row in reader:
            asin = _extract_asin(row.get(asin_header, "")) or _extract_asin(row.get(url_header, ""))
            title = _clean_text(row.get(header_map.get("product details", ""), ""))
            key = asin or _normalize_row_key(title)
            if not key:
                continue
            normalized_row = {header: _clean_text(row.get(header, "")) for header in header_order}
            existing = merged_rows.get(key)
            # Sponsored vs organic is decided on each row before the fields merge.
            merged_rows[key] = _merge_xray_rows(existing, normalized_row)

    return _rows_to_csv_bytes(header_order, list(merged_rows.values()))


def _merge_keyword_csvs(contents: list[bytes]) -> bytes | None:
    decoded_inputs = [content.decode("utf-8-sig").strip() for content in contents if content and content.decode("utf-8-sig").strip()]
    if not decoded_inputs:
        return None

    merged_rows: dict[str, dict[str, str]] = {}
    header_order: list[str] = []
    for decoded in decoded_inputs:
        reader = csv.DictReader(io.StringIO(decoded))
        headers = [str(header or "").strip() for header in (reader.fieldnames or []) if str(header or "").strip()]
        for header in headers:
            if header not in header_order:
                header_order.append(header)
        header_map = {str(header or "").strip().lower(): str(header or "").strip() for header in (reader.fieldnames or [])}
        phrase_header = header_map.get("keyword phrase", "")
        for row in reader:
            phrase = _clean_text(row.get(phrase_header, ""))
            key = _normalize_row_key(phrase)
            if not key:
                continue
            normalized_row = {header: _clean_text(row.get(header, "")) for header in header_order}
            existing = merged_rows.get(key)
            merged_rows[key] = _prefer_richer_row(existing, normalized_row)

    return _rows_to_csv_bytes(header_order, list(merged_rows.values()))


def _row_title(row: dict[str, str]) -> str:
    for header, value in row.items():
        if str(header or "").strip().lower() == "product details":
            return _clean_text(value)
    return ""


def _merge_xray_rows(existing: dict[str, str] | None, candidate: dict[str, str]) -> dict[str, str]:
    """Merge two Xray rows for one ASIN without letting a sponsored placement win.

    Organic vs sponsored is decided from each row's own title before any
    field is combined. A sponsored row may fill a blank organic cell. It
    never replaces an organic title or an organic number.
    """

    if existing is None:
        return candidate
    existing_organic = not _is_sponsored_title(_row_title(existing))
    candidate_organic = not _is_sponsored_title(_row_title(candidate))
    if existing_organic and not candidate_organic:
        return _fill_blank_fields(existing, candidate)
    if candidate_organic and not existing_organic:
        return _fill_blank_fields(candidate, existing)
    return _prefer_richer_row(existing, candidate)


def _fill_blank_fields(primary: dict[str, str], secondary: dict[str, str]) -> dict[str, str]:
    merged: dict[str, str] = {}
    for header in list(dict.fromkeys([*primary.keys(), *secondary.keys()])):
        current = _clean_text(primary.get(header, ""))
        incoming = _clean_text(secondary.get(header, ""))
        merged[header] = current or incoming
    return merged


_FIELD_SPEC: dict[str, tuple[str, str, str]] = {
    "revenue": ("revenue", "revenue_is_parent_fallback", "parent_revenue"),
    "units": ("units_sold", "units_is_parent_fallback", "parent_units"),
    "sessions": ("sessions", "sessions_is_parent_fallback", "parent_sessions"),
}


def _figure_brand_token(product: Any) -> str:
    """Brand identity used only when a parent group is inferred from figures.

    A known brand stays distinct. A blank cell and the literal Unbranded
    label share one token, so those rows can still group with each other.
    """

    brand = str(getattr(product, "brand", "") or "").strip().casefold()
    if brand in {"", "unbranded"}:
        return ""
    return brand


def _parent_count_key(product: Any) -> tuple[Any, ...] | None:
    """Identity of a parent group.

    An explicit parent ASIN groups every child, including a blank brand.
    Without one, parent units and revenue identify the group and a known
    brand stays in the key. None when the row has no parent at all.
    """

    parent_asin = str(getattr(product, "parent_asin", "") or "").strip().upper()
    if parent_asin:
        return ("asin", parent_asin)
    parent_units = getattr(product, "parent_units", None)
    parent_revenue = getattr(product, "parent_revenue", None)
    units_key = int(round(float(parent_units))) if parent_units and float(parent_units) > 0 else None
    revenue_key = int(round(float(parent_revenue))) if parent_revenue and float(parent_revenue) > 0 else None
    if units_key is None and revenue_key is None:
        return None
    return ("figures", _figure_brand_token(product), units_key, revenue_key)


def group_amount(children: Iterable[Any], field: str) -> float:
    """Canonical amount for one parent group and one field.

    Revenue and units are decided separately.

    - Every child has its own ASIN amount: sum those amounts.
    - Otherwise, if the parent figure is present: use it once. It already
      includes every child, so a genuine sibling is not added on top.
    - Otherwise: sum the genuine ASIN amounts that exist.

    A row with no parent is not a group. Callers add that row's own amount.
    """

    value_attr, flag_attr, parent_attr = _FIELD_SPEC[field]
    rows = list(children)
    if not rows:
        return 0.0

    def _genuine(row: Any) -> bool:
        return not bool(getattr(row, flag_attr, False))

    parent_figure: float | None = None
    for row in rows:
        raw = getattr(row, parent_attr, None)
        if raw is not None and float(raw) > 0:
            parent_figure = float(raw)
            break
    if all(_genuine(row) for row in rows):
        return sum(float(getattr(row, value_attr, 0) or 0) for row in rows)
    if parent_figure is not None:
        return parent_figure
    return sum(float(getattr(row, value_attr, 0) or 0) for row in rows if _genuine(row))


def _assigned_brand(rows: list[Any]) -> str:
    """Brand that receives a resolved group.

    A blank sibling inherits the first known brand in the group. A group
    with no brand name stays Unbranded.
    """

    named = next((row for row in rows if str(getattr(row, "brand", "") or "").strip()), None)
    source = named if named is not None else rows[0]
    return str(getattr(source, "brand", "") or "").strip() or "Unbranded"


def brand_assignments(products: Iterable[Any]) -> list[tuple[str, list[Any]]]:
    """File each parent group, then each parentless row, under one brand.

    The amount is not summed here. Callers resolve it with ``group_amount``
    for a parent group and with the row's own value when it has no parent.
    """

    groups, solos = _parent_groups(products)
    assigned: list[tuple[str, list[Any]]] = [(_assigned_brand(group), group) for group in groups]
    assigned.extend((_assigned_brand([product]), [product]) for product in solos)
    return assigned


def brand_totals(products: Iterable[Any], field: str) -> dict[str, float]:
    """Add each parent group's amount once, then file it under the group's brand.

    Blank-brand siblings inherit the group's known brand. A group with no
    brand name stays Unbranded. Two groups of the same brand add together.
    """

    value_attr = _FIELD_SPEC[field][0]
    totals: dict[str, float] = {}
    for brand, members in brand_assignments(products):
        if len(members) == 1 and _parent_count_key(members[0]) is None:
            amount = float(getattr(members[0], value_attr, 0) or 0)
        else:
            amount = group_amount(members, field)
        totals[brand] = totals.get(brand, 0.0) + amount
    return totals


def total_for_field(products: Iterable[Any], field: str) -> float:
    """Market total for one field: each parent group once, then rows with no parent."""

    value_attr = _FIELD_SPEC[field][0]
    groups, solos = _parent_groups(products)
    return sum(group_amount(group, field) for group in groups) + sum(
        float(getattr(product, value_attr, 0) or 0) for product in solos
    )


def _parent_groups(products: Iterable[Any]) -> tuple[list[list[Any]], list[Any]]:
    """Split ASIN-unique rows into parent groups and rows that have no parent."""

    groups: dict[tuple[Any, ...], list[Any]] = {}
    order: list[tuple[Any, ...]] = []
    solos: list[Any] = []
    seen_asins: set[str] = set()
    for product in products:
        asin = str(getattr(product, "asin", "") or "").strip().upper()
        if asin and asin in seen_asins:
            continue
        if asin:
            seen_asins.add(asin)
        key = _parent_count_key(product)
        if key is None:
            solos.append(product)
            continue
        if key not in groups:
            order.append(key)
            groups[key] = []
        groups[key].append(product)
    return [groups[key] for key in order], solos


def count_at_or_above(products: Iterable[Any], field: str, threshold: float) -> int:
    """How many listings clear a threshold, counting a parent fallback once."""

    value_attr, flag_attr, _parent_attr = _FIELD_SPEC[field]
    groups, solos = _parent_groups(products)
    count = 0
    for group in groups:
        if all(not getattr(row, flag_attr, False) for row in group):
            count += sum(1 for row in group if float(getattr(row, value_attr, 0) or 0) >= threshold)
        elif group_amount(group, field) >= threshold:
            count += 1
    count += sum(1 for row in solos if float(getattr(row, value_attr, 0) or 0) >= threshold)
    return count


def _prefer_richer_row(existing: dict[str, str] | None, candidate: dict[str, str]) -> dict[str, str]:
    if existing is None:
        return candidate
    merged: dict[str, str] = {}
    all_headers = list(dict.fromkeys([*existing.keys(), *candidate.keys()]))
    for header in all_headers:
        current = _clean_text(existing.get(header, ""))
        incoming = _clean_text(candidate.get(header, ""))
        if not current:
            merged[header] = incoming
            continue
        if not incoming:
            merged[header] = current
            continue
        current_num = _parse_number(current)
        incoming_num = _parse_number(incoming)
        if current_num is not None and incoming_num is not None:
            header_key = _normalize_row_key(header)
            if header_key in LOWER_IS_BETTER_NUMERIC_HEADERS:
                merged[header] = incoming if incoming_num < current_num else current
            else:
                merged[header] = incoming if incoming_num > current_num else current
            continue
        merged[header] = incoming if len(incoming) > len(current) else current
    return merged


def _rows_to_csv_bytes(headers: list[str], rows: list[dict[str, str]]) -> bytes:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=headers)
    writer.writeheader()
    for row in rows:
        writer.writerow({header: row.get(header, "") for header in headers})
    return buffer.getvalue().encode("utf-8")


def _normalize_row_key(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", str(value or "").lower()).strip()


def _build_distribution(values: Iterable[str]) -> list[DistributionSlice]:
    counts: dict[str, int] = {}
    total = 0
    for value in values:
        label = _clean_text(value) or "Unknown"
        counts[label] = counts.get(label, 0) + 1
        total += 1
    if total <= 0:
        return []
    ordered = sorted(counts.items(), key=lambda item: (-item[1], item[0].lower()))
    return [
        DistributionSlice(label=label, count=count, share=(count / total))
        for label, count in ordered
    ]


def _avg(values: Iterable[float]) -> float | None:
    materialized = [value for value in values if value is not None]
    if not materialized:
        return None
    return sum(materialized) / len(materialized)


def _parse_int(value: str) -> int | None:
    number = _parse_number(value)
    if number is None:
        return None
    try:
        return int(round(number))
    except Exception:
        return None


def _parse_number(value: str) -> float | None:
    cleaned = _clean_text(value)
    if not cleaned:
        return None
    cleaned = cleaned.replace("$", "").replace(",", "").replace("%", "").strip()
    multiplier = 1.0
    if cleaned.lower().endswith("k"):
        multiplier = 1000.0
        cleaned = cleaned[:-1]
    elif cleaned.lower().endswith("m"):
        multiplier = 1_000_000.0
        cleaned = cleaned[:-1]
    if not re.fullmatch(r"-?\d+(\.\d+)?", cleaned):
        return None
    try:
        return float(cleaned) * multiplier
    except ValueError:
        return None


def _parse_rank(value: str) -> int | None:
    cleaned = _clean_text(value)
    if not cleaned or cleaned in {"-", "0"}:
        return None
    return _parse_int(cleaned)


def _rank_is_top_20(value: int | None) -> bool:
    return value is not None and 1 <= value <= 20


def _label_money(value: str) -> str:
    number = _parse_number(value)
    if number is None:
        return _clean_text(value)
    if math.isfinite(number):
        return f"${number:,.2f}"
    return _clean_text(value)


def _clean_text(value: object) -> str:
    return str(value or "").strip()


def _extract_asin(value: object) -> str:
    match = re.search(r"\b([A-Z0-9]{10})\b", str(value or "").upper())
    return match.group(1) if match else ""
