"""Pure formatting helpers — string normalization, label formatting, value coercion, chart-data transforms, default offer cards. No internal deck/* dependencies."""

from __future__ import annotations

import base64
import csv
import html
import io
import json
import mimetypes
import re
import secrets
import unicodedata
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



DEFAULT_CUSTOM_OFFERS: tuple[dict[str, str], ...] = (
    {
        "title": "DFY",
        "description": "Our full agency service. Anata manages your Amazon marketing and operations, including creative, listing support, and advertising management.",
        "price": "$3,000",
        "price_label": "Monthly retainer fee",
        "commission": "5%",
        "commission_label": "Commission on growth",
        "baseline": "$10,000",
        "baseline_label": "Commission baseline",
        "bonus": "TikTok Shop Support",
        "cta_text": "Schedule kickoff",
    },
    {
        "title": "DYI",
        "description": "Use the platform we use to manage your marketing and operations. Anata onboards your team, then you manage day-to-day execution yourself.",
        "price": "To confirm",
        "price_label": "Platform subscription",
        "commission": "To confirm",
        "commission_label": "Onboarding fee",
        "baseline": "Your team",
        "baseline_label": "Execution owner",
        "bonus": "Anata-led onboarding",
        "term": "To confirm",
        "cta_text": "Discuss platform signup",
    },
)
DEFAULT_CASE_STUDY_URL = (
    "https://www.canva.com/design/DAHEy6FPsSw/NDWUOqpKXYu4YPxNWfieUg/view"
    "?utm_content=DAHEy6FPsSw&utm_campaign=designshare&utm_medium=embeds&utm_source=link"
)
DEFAULT_SERVICE_TABS: tuple[str, ...] = ("amazon", "tiktok_shop", "shopify", "3pl", "shipping_os")
COPY_TERM_STOP_WORDS: frozenset[str] = frozenset(
    {
        "a",
        "an",
        "and",
        "by",
        "for",
        "from",
        "in",
        "of",
        "on",
        "or",
        "the",
        "to",
        "with",
    }
)
def _normalize_channels(channels: list[str]) -> list[str]:
    allowed = {
        "amazon": "amazon",
        "shopify": "shopify",
        "tiktok_shop": "tiktok_shop",
        "tiktok": "tiktok_shop",
        "3pl": "3pl",
        "shipping_os": "shipping_os",
        "shipping-os": "shipping_os",
    }
    normalized: list[str] = []
    seen: set[str] = set()
    for value in channels:
        key = _normalize_key(str(value or ""))
        mapped = allowed.get(key)
        if not mapped or mapped in seen:
            continue
        seen.add(mapped)
        normalized.append(mapped)
    if normalized:
        return normalized
    return list(DEFAULT_SERVICE_TABS)
def _target_reference_label(target: dict[str, Any]) -> str:
    source_url = str(target.get("source_url") or "").strip()
    if source_url:
        parsed = urlparse(source_url)
        host = (parsed.netloc or "").strip()
        if host:
            return host
        return "Prospect URL"
    title = str(target.get("title") or "").strip()
    if title:
        return _trim_text(title, 36)
    return "Prospect product"
def _looks_like_raw_asin_label(value: str) -> bool:
    cleaned = str(value or "").strip()
    return bool(re.fullmatch(r"(ASIN\s+)?[A-Z0-9]{10}", cleaned, flags=re.IGNORECASE))
def _preferred_target_title(*candidates: str) -> str:
    cleaned_candidates = [str(value or "").strip() for value in candidates if str(value or "").strip()]
    for candidate in cleaned_candidates:
        if not _looks_like_raw_asin_label(candidate):
            return candidate
    return cleaned_candidates[0] if cleaned_candidates else "Prospect product"
def _is_generic_brand_name(value: str) -> bool:
    cleaned = _normalize_key(str(value or ""))
    return cleaned in {"amazon", "amazon_brand", "brand", "prospect_brand"}
def _preferred_brand_name(*candidates: str) -> str:
    cleaned_candidates = [str(value or "").strip() for value in candidates if str(value or "").strip()]
    for candidate in cleaned_candidates:
        if not _is_generic_brand_name(candidate):
            return candidate
    return cleaned_candidates[0] if cleaned_candidates else "Prospect brand"
def _infer_brand_from_title(title: str) -> str:
    cleaned = _clean_listing_title(str(title or ""))
    if not cleaned:
        return ""
    token = cleaned.split()[0]
    token = re.sub(r"[^A-Za-z0-9&'-]", "", token).strip()
    if not token or len(token) <= 1:
        return ""
    return token
def _slugify(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", str(value or "").strip().lower()).strip("-")


# Variant-name extraction drops generic catalog words so a title like
# "Northstar Black, Naturally Boost" yields "Black", not "Black Naturally".
_VARIANT_STOPWORDS: frozenset[str] = frozenset({
    "naturally", "natural", "premium", "pure", "best", "new", "original",
    "with", "for", "and", "the", "a", "an", "to", "of", "in", "by",
    "boost", "boosting", "ultimate",
})


def extract_short_product_name(*, title: str, brand: str, max_tokens: int = 1) -> str:
    """PR49: pull a short, distinguishing variant name out of a product title.

    Strips the brand prefix, slices off everything after the first major
    title separator (–, —, |, comma, colon, parenthesis), drops generic SEO
    stopwords, and returns the first `max_tokens` meaningful words.

    Examples:
      title="Northstar Black, Naturally Boost", brand="Northstar"
        returns "Black"
      title="Northstar Skinnystix Mixed Berry Energy Drink Mix", brand="Northstar"
        returns "Skinnystix" (max_tokens=1) or "Skinnystix Mixed" (max_tokens=2)
    """
    title_clean = _clean_listing_title(title or "")
    if not title_clean:
        return ""
    body = title_clean
    if brand:
        # Match the brand at the start, case-insensitive, allow trailing space.
        pattern = re.compile(r"^\s*" + re.escape(brand.strip()) + r"\b\s*", re.IGNORECASE)
        body = pattern.sub("", body, count=1).strip()
    # Slice at the first major separator.
    cut = re.split(r"\s*[–—\-|,:\(]\s*", body, maxsplit=1)
    head = (cut[0] if cut else body).strip()
    if not head:
        return ""
    tokens = [
        tok for tok in re.findall(r"[A-Za-z0-9]+", head)
        if tok.lower() not in _VARIANT_STOPWORDS and len(tok) > 1
    ]
    if not tokens:
        return ""
    return " ".join(tokens[: max(1, max_tokens)])


def deck_slug_with_timestamp(*, brand: str, short_name: str, when: datetime | None = None) -> str:
    """PR49: canonical deck slug = `{brand}-{short_name}-x-anata-strategy-deck-{YYYY-MM-DD-HHMM}`.

    `short_name` may be empty; in that case the slug is `{brand}-x-anata-...`.
    Timestamp lives at the end so the strategic intent reads first.
    """
    moment = when or datetime.now(timezone.utc)
    stamp = moment.strftime("%Y-%m-%d-%H%M")
    pieces = [p for p in (_slugify(brand or ""), _slugify(short_name or "")) if p]
    head = "-".join(pieces) if pieces else "deck"
    return f"{head}-x-anata-strategy-deck-{stamp}"
def _normalize_product_url(value: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    parsed = urlparse(raw if "://" in raw else f"https://{raw}")
    host = re.sub(r"^www\.", "", (parsed.netloc or "").lower())
    path = (parsed.path or "").rstrip("/").lower()
    if "amazon." in host:
        asin_match = re.search(r"/(?:dp|gp/product)/([a-z0-9]{10})", path, flags=re.IGNORECASE)
        if asin_match:
            return f"amazon:{asin_match.group(1).upper()}"
    return f"{host}{path}"
def _title_token_set(value: str) -> set[str]:
    return {
        token
        for token in re.findall(r"[a-z0-9]+", _clean_listing_title(value).lower())
        if len(token) > 2 and token not in {"with", "from", "pack", "product", "amazon", "brand"}
    }
def _variant_tokens(value: str) -> set[str]:
    return {
        token
        for token in re.findall(r"(?:\d+(?:\.\d+)?(?:oz|ml|lb|ct|pack|pk|count|inch|in)|\d+)", _clean_listing_title(value).lower())
        if token
    }
def _build_competitor_strength(product: XrayProduct) -> str:
    return f"{product.title} converts enough demand to produce {product.revenue_label} in 30-day revenue with {product.bsr_label} BSR."
def _build_competitor_gap(product: XrayProduct, target_row: XrayProduct | None) -> str:
    if (product.review_count or 0) < 75:
        return "This listing is still winning with a relatively thin review moat, which makes it a useful target for differentiation."
    if target_row and product.price and target_row.price and product.price > target_row.price:
        return "The price anchor is higher than the target listing, which creates room for a sharper value story."
    return "Use this listing as a benchmark for claim clarity, review depth, and imagery sequence."
def _build_offer_cards(offers: list[str]) -> list[dict[str, Any]]:
    catalog = {
        "channel_management": {
            **DEFAULT_CUSTOM_OFFERS[0],
        },
        "commission_model_shipping_os": {
            **DEFAULT_CUSTOM_OFFERS[1],
        },
    }
    return [catalog[key] for key in offers if key in catalog]
def _extract_first(content: str, *patterns: str) -> str:
    for pattern in patterns:
        match = re.search(pattern, content, flags=re.IGNORECASE | re.DOTALL)
        if match:
            return str(match.group(1) or "").strip()
    return ""
def _clean_scraped_text(value: str) -> str:
    cleaned = html.unescape(str(value or ""))
    cleaned = re.sub(r"<!--.*?-->", " ", cleaned, flags=re.DOTALL)
    cleaned = re.sub(r"<script[^>]*>.*?</script>", " ", cleaned, flags=re.IGNORECASE | re.DOTALL)
    cleaned = re.sub(r"<style[^>]*>.*?</style>", " ", cleaned, flags=re.IGNORECASE | re.DOTALL)
    cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned
def _format_metric_delta(
    target_value: float | None,
    benchmark_value: float | None,
    *,
    inverse: bool,
    unit: str = "number",
) -> str:
    """
    Format a target-vs-benchmark delta as a human-readable string.

    `unit` controls how the absolute delta is rendered:
    - "currency": prefixed with `$` and 0 decimal places when >= $1000, else 2 dp
    - "percent":  suffixed with `%`, 1 decimal place
    - "float":    1 decimal place (e.g. ratings)
    - "number":   integer with thousand separators (default; for BSR, review counts,
                  and other integer-only metrics — no spurious decimals)
    """
    if target_value is None or benchmark_value is None:
        return "Benchmark only"
    delta = target_value - benchmark_value
    if inverse:
        delta *= -1
    if abs(delta) < 0.01:
        return "In line"
    sign = "+" if delta > 0 else "-"
    abs_delta = abs(delta)

    if unit == "currency":
        if abs_delta >= 1000:
            magnitude = f"${abs_delta:,.0f}"
        else:
            magnitude = f"${abs_delta:,.2f}"
    elif unit == "percent":
        magnitude = f"{abs_delta:,.1f}%"
    elif unit == "float":
        magnitude = f"{abs_delta:,.1f}"
    else:  # "number" → always integer, no decimals
        magnitude = f"{abs_delta:,.0f}"

    return f"{sign}{magnitude} vs best seller"
def _bounded_ratio(value: float, ceiling: float) -> float:
    if ceiling <= 0:
        return 0.0
    return max(0.0, min(value / ceiling, 1.0))
def _inverse_bounded_ratio(value: float, ceiling: float) -> float:
    if ceiling <= 0:
        return 0.0
    return max(0.0, min(1.0 - (min(value, ceiling) / ceiling), 1.0))
def _label_integer(value: float | int | None) -> str:
    if value is None:
        return "n/a"
    return f"{int(round(value)):,}"
def _label_float(value: float | None, digits: int) -> str:
    if value is None:
        return "n/a"
    return f"{value:,.{digits}f}"
def _label_money_value(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"${value:,.2f}"
def _label_share(value: float | None, total: float) -> str:
    if value is None or total <= 0:
        return "n/a"
    return f"{((value / total) * 100):.1f}%"
def _format_metric_display(value: str) -> str:
    cleaned = str(value or "").strip()
    if re.fullmatch(r"\d{4,}", cleaned):
        try:
            return f"{int(cleaned):,}"
        except ValueError:
            return cleaned
    if re.fullmatch(r"\d{4,}\.0+", cleaned):
        try:
            return f"{int(float(cleaned)):,}"
        except ValueError:
            return cleaned
    if re.fullmatch(r"\$?\d{4,}(?:\.\d+)?", cleaned):
        prefix = "$" if cleaned.startswith("$") else ""
        numeric = cleaned.lstrip("$")
        try:
            value_number = float(numeric)
        except ValueError:
            return cleaned
        if value_number.is_integer():
            return f"{prefix}{int(value_number):,}"
        return f"{prefix}{value_number:,.2f}"
    return cleaned
def _coverage_terms(value: str) -> set[str]:
    return {
        token
        for token in re.findall(r"[a-z0-9]+", value.lower())
        if len(token) > 2 and token not in {"with", "from", "that", "this", "your", "into", "pack", "product"}
    }
def _rank_keyword_terms(phrases: list[str]) -> list[str]:
    counts: dict[str, int] = {}
    for phrase in phrases:
        seen: set[str] = set()
        for token in _coverage_terms(phrase):
            if token in seen:
                continue
            counts[token] = counts.get(token, 0) + 1
            seen.add(token)
    ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    return [term for term, _ in ranked[:8]]
def _format_channel_label(value: str) -> str:
    mapping = {
        "amazon": "Amazon",
        "shopify": "Shopify",
        "tiktok_shop": "TikTok Shop",
        "3pl": "3PL",
        "shipping_os": "Shipping OS",
    }
    key = _normalize_key(value)
    return mapping.get(key, value.replace("_", " ").title())
def _format_display_date(value: date | datetime | str | None) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%m/%d/%Y")
    if isinstance(value, date):
        return value.strftime("%m/%d/%Y")
    raw = str(value).strip()
    if not raw:
        return ""
    try:
        if "T" in raw:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).strftime("%m/%d/%Y")
        return date.fromisoformat(raw).strftime("%m/%d/%Y")
    except ValueError:
        return raw
def _trim_text(value: str, limit: int) -> str:
    """Shorten at a sentence or word boundary. Never cut a word in half."""

    cleaned = re.sub(r"\s+", " ", str(value or "")).strip()
    if len(cleaned) <= limit:
        return cleaned
    window = cleaned[:limit]
    sentence_at = max(window.rfind(". "), window.rfind("? "), window.rfind("! "))
    if sentence_at >= max(12, limit // 3):
        return window[: sentence_at + 1].strip()
    space = window.rfind(" ")
    if space >= 8:
        return window[:space].rstrip(" ,;:-") + "…"
    return window.rstrip() + "…"
_SITE_TITLE_NOISE = frozenset({
    "home",
    "home page",
    "shop",
    "store",
    "welcome",
    "homepage",
    "official",
    "site",
    "official site",
    "official website",
    "official store",
    "official shop",
    "contact",
    "contact us",
    "about us",
})
_REGION_SUFFIXES = frozenset({
    "us", "usa", "uk", "eu", "gb", "au", "ca", "nz", "jp", "kr",
})
# Trailing catalog words that are the product, not the brand. "Elvy Charger"
# and "Earth Moon Magick Tarot" are the brand plus the product line.
_PRODUCT_TITLE_WORDS = frozenset({
    "charger", "tarot", "cards", "candle", "candles", "serum", "cream",
    "lipstick", "perfume", "headphones", "speaker", "speakers", "cable",
    "supplement", "powder", "tracker", "alarm", "incense", "crystal",
    "crystals", "oracle", "potion", "soap", "soaps", "lotion", "mascara",
    "earbuds", "adapter", "bottle", "bottles",
})
_HOME_PAGE_SUFFIX_RE = re.compile(r"\s*(?:\||\u2013|\u2014|-)\s*Home Page\b", re.IGNORECASE)
_CONTACT_NAV_RE = re.compile(r"\bContact Us\b(?:\s+[A-Z][\w'&-]*){1,16}")
_SITE_TITLE_SPLIT_RE = re.compile(r"\s*(?:\||\u2013|\u2014|·)\s*|\s+-\s+|\s+:\s+")


def strip_site_title_noise(title: str, *, brand: str = "") -> str:
    """Drop storefront chrome from a page title.

    "Home - Babaco Alarm Systems" becomes "Babaco Alarm Systems".
    A product name that uses a spaced hyphen, such as
    "Grip Stick - Hydrating Lip Treatment", stays intact because neither
    side is site chrome or a long tagline.
    """

    cleaned = _clean_listing_title(title)
    if not cleaned:
        return ""
    parts = [part.strip(" -|") for part in _SITE_TITLE_SPLIT_RE.split(cleaned) if part.strip(" -|")]
    if len(parts) <= 1:
        return cleaned

    def _noise(part: str) -> bool:
        return " ".join(part.lower().split()) in _SITE_TITLE_NOISE

    def _tagline(part: str) -> bool:
        return len(part.split()) >= 8

    substantive = [part for part in parts if not _noise(part) and not _tagline(part)]
    if len(substantive) == len(parts):
        return cleaned
    if not substantive:
        substantive = [part for part in parts if not _noise(part)] or parts
    brand_clean = _clean_listing_title(brand)
    if brand_clean:
        for part in substantive:
            if part.lower() == brand_clean.lower():
                return part
    if len(substantive) == 1:
        return substantive[0]
    return min(substantive, key=lambda part: (len(part.split()), len(part)))


def scrub_scraped_page_chrome(text: str) -> str:
    """Remove storefront title junk from visible copy.

    Page titles contribute " - Home Page". A scraped nav run contributes
    "Contact Us Shop About FAQ". Style and script blocks are left alone.
    """

    if not text:
        return text

    def _scrub_chunk(chunk: str) -> str:
        chunk = _HOME_PAGE_SUFFIX_RE.sub("", chunk)
        chunk = _CONTACT_NAV_RE.sub("", chunk)
        chunk = re.sub(r"[ \t]{2,}", " ", chunk)
        chunk = re.sub(r" +\n", "\n", chunk)
        return chunk

    return _scrub_visible(text, _scrub_chunk)


_VISIBLE_STYLE_RE = re.compile(
    r"(<style\b[^>]*>.*?</style>|<script\b[^>]*>.*?</script>)",
    re.IGNORECASE | re.DOTALL,
)


def _scrub_visible(text: str, scrubber) -> str:
    parts = _VISIBLE_STYLE_RE.split(text)
    scrubbed: list[str] = []
    for part in parts:
        if part.lower().startswith("<style") or part.lower().startswith("<script"):
            scrubbed.append(part)
        else:
            scrubbed.append(scrubber(part))
    return "".join(scrubbed)


def clean_strategy_brand(brand: str) -> str:
    """The brand token for '{Brand} x anata strategy deck'.

    Drops a repeated brand token ("Xvive Audio Xvive"), a region suffix
    ("fwee US"), and a trailing product name ("Elvy Charger",
    "Earth Moon Magick Tarot"). A one-word brand is left as-is.
    """

    cleaned = strip_site_title_noise(scrub_scraped_page_chrome(brand))
    tokens = [token for token in cleaned.split() if token]
    changed = True
    while changed and len(tokens) > 1:
        changed = False
        last = tokens[-1].lower()
        earlier = {token.lower() for token in tokens[:-1]}
        if last in earlier or last in _REGION_SUFFIXES or last in _PRODUCT_TITLE_WORDS:
            tokens.pop()
            changed = True
    return " ".join(tokens).strip()


_SLOGAN_TITLE_RE = re.compile(
    r"\b(?:future of|new and innovative|welcome to|official (?:site|store|shop)|home page|shop all)\b",
    re.IGNORECASE,
)
_CATEGORY_TITLE_WORDS = frozenset({
    "tarot", "oracle", "deck", "decks", "shop", "store", "product", "products",
    "collection", "collections", "catalog", "makeup", "beauty", "skincare",
    "the", "and", "of", "for", "a", "an", "all", "new",
})
_PLACEHOLDER_PRICE_WORDS = frozenset({
    "price", "sale", "from", "usd", "dollar", "dollars", "see", "now", "shop",
})


def _fold(value: str) -> str:
    """NFKC plus casefold, so accented and non-Latin text compare stably."""

    return unicodedata.normalize("NFKC", str(value or "")).casefold()


def _title_tokens(value: str) -> list[str]:
    """Unicode words. A CJK run stays one token. ASCII-only classes are not used."""

    return re.findall(r"\w+", _fold(value), flags=re.UNICODE)


def _is_brand_plus_region(title: str, brand: str) -> bool:
    tokens = _title_tokens(title)
    brand_tokens = _title_tokens(brand)
    if not tokens or not brand_tokens or len(tokens) <= len(brand_tokens):
        return False
    if tokens[: len(brand_tokens)] != brand_tokens:
        return False
    return all(token in _REGION_SUFFIXES for token in tokens[len(brand_tokens) :])


def looks_like_site_title(title: str, brand: str = "") -> bool:
    """True when a scraped string is a page title or a catalog heading, not a product.

    "fwee US | New and Innovative: The Future of Makeup" and "Tarot & Oracle decks"
    are storefront titles. "Grip Stick - Hydrating Lip Treatment" is a product.
    """

    raw = _clean_listing_title(title)
    if not raw:
        return False
    if _is_brand_plus_region(raw, brand):
        return True
    words = _title_tokens(raw)
    if words and all(word in _CATEGORY_TITLE_WORDS for word in words):
        return True
    if _SLOGAN_TITLE_RE.search(raw) or "|" in raw or "·" in raw:
        cleaned = strip_site_title_noise(raw, brand=brand)
        if (
            not cleaned
            or _fold(cleaned) == _fold(brand)
            or _is_brand_plus_region(cleaned, brand)
            or _SLOGAN_TITLE_RE.search(cleaned)
            or (words and all(word in _CATEGORY_TITLE_WORDS for word in _title_tokens(cleaned)))
        ):
            return True
        if cleaned == raw and _SLOGAN_TITLE_RE.search(raw):
            return True
    return False


_PACK_TEXT_RE = re.compile(
    r"(?:,?\s*)?(?:"
    r"\bpack of\s+\d+\b"
    r"|\bset of\s+\d+\b"
    r"|\b\d+\s*[- ]?(?:packs?|counts?|ct|pk|pcs|pieces)\b"
    r")",
    re.IGNORECASE,
)


def strip_pack_text(title: str) -> str:
    """Drop a size or pack count pasted onto a product title."""

    cleaned = _PACK_TEXT_RE.sub(" ", str(title or ""))
    return re.sub(r"\s{2,}", " ", cleaned).strip(" -|,/")


_EMPTY_PAREN_RE = re.compile(r"\(\s*[,;/|]*\s*\)")
_SIZE_TAIL_RE = re.compile(
    r",?\s*\d+(?:\.\d+)?\s*(?:fl\.?\s*)?(?:ounces?|oz)\b",
    re.IGNORECASE,
)
_LONG_TITLE = 100


def _tidy_title_residue(title: str) -> str:
    """Remove empty parentheses and size tails left after pack text is stripped."""

    cleaned = strip_pack_text(title)
    cleaned = _SIZE_TAIL_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\(\s*,\s*", "(", cleaned)
    cleaned = _EMPTY_PAREN_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\(\s*\)", " ", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned)
    cleaned = re.sub(r"\s+,", ",", cleaned)
    cleaned = re.sub(r"\(\s+", "(", cleaned)
    return cleaned.strip(" -|,/")


def _title_segments(title: str) -> list[str]:
    parts = [part.strip(" -|") for part in _SITE_TITLE_SPLIT_RE.split(title) if part.strip(" -|")]
    return parts or [title.strip()]


def _is_brand_only(title: str, brand: str) -> bool:
    cleaned = _tidy_title_residue(title)
    brand_clean = _clean_listing_title(brand)
    if not cleaned or not brand_clean:
        return False
    return _fold(cleaned) == _fold(brand_clean)


def usable_product_title(title: str, brand: str = "", fallback: str = "") -> str:
    """A product name safe to show as the listing.

    The product words at the front are kept. A brand-only fragment is not
    shown. A long title keeps its first meaningful segment, and empty or
    comma-only parentheses are removed. A site title becomes the fallback,
    or nothing.
    """

    def _choose(value: str) -> str:
        raw = _clean_listing_title(value)
        if not raw or looks_like_site_title(raw, brand):
            return ""
        segments = _title_segments(raw)
        long_title = len(raw) > _LONG_TITLE or any(len(_title_tokens(part)) >= 8 for part in segments[1:])
        if long_title and len(segments) > 1:
            chosen = ""
            for part in segments:
                tidied = _tidy_title_residue(part)
                if tidied and not _is_brand_only(tidied, brand):
                    chosen = tidied
                    break
            return chosen
        tidied = _tidy_title_residue(raw)
        if long_title and "," in tidied:
            head = _tidy_title_residue(tidied.split(",", 1)[0])
            if len(_title_tokens(head)) >= 3 and not _is_brand_only(head, brand):
                return head
        if not tidied or _is_brand_only(tidied, brand):
            return ""
        return tidied

    chosen = _choose(title)
    if chosen:
        return chosen
    return _choose(fallback)


def price_label_is_placeholder(value: str) -> bool:
    """True when a scrape stored a label such as 'Price' or '$' instead of an amount.

    Missing tokens means the text has no letters or digits at all. A title
    written only in non-Latin letters is a product name, not a placeholder.
    """

    text = _fold(re.sub(r"\s+", " ", str(value or "")).strip())
    if not text:
        return True
    if any(ch.isdigit() for ch in text):
        return False
    words = _title_tokens(text)
    if not words:
        return True
    return all(word in _PLACEHOLDER_PRICE_WORDS for word in words)


def usable_short_name(brand: str, short_name: str) -> str:
    """A deck subtitle that is not the brand, a region, or a product name."""

    short = " ".join(str(short_name or "").split())
    if not short:
        return ""
    brand_tokens = {token.lower() for token in str(brand or "").split()}
    short_tokens = short.split()
    if any(token.lower() in brand_tokens for token in short_tokens):
        return ""
    if any(token.lower() in _REGION_SUFFIXES or token.lower() in _PRODUCT_TITLE_WORDS for token in short_tokens):
        return ""
    if short.lower() in str(brand or "").lower():
        return ""
    return short


def strategy_deck_title(brand: str, short_name: str = "") -> str:
    """'{Brand} x anata strategy deck', with junk short names removed."""

    cleaned = clean_strategy_brand(brand)
    short = usable_short_name(cleaned, short_name)
    head = f"{cleaned} {short}".strip() if short else cleaned
    head = head or "Prospect brand"
    return f"{head} x anata strategy deck"


def _clean_listing_title(value: str) -> str:
    cleaned = re.sub(r"<!--.*?-->", " ", str(value or ""), flags=re.DOTALL)
    cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    cleaned = html.unescape(cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    # PR34: defensive strip of Helium 10's "($)" sponsored-ad prefix in
    # case anything upstream missed the helium10.py filter (cached data,
    # legacy decks, etc.). The character is otherwise meaningless to the
    # buyer and clutters every title in the deck.
    cleaned = re.sub(r"^\(\$\)\s*", "", cleaned).strip()
    return cleaned
def _brand_possessive(brand_name: str) -> str:
    cleaned = _trim_text(re.sub(r"\s+", " ", str(brand_name or "")).strip(), 40)
    if not cleaned:
        return "The prospect's"
    if cleaned.lower().endswith("s"):
        return f"{cleaned}'"
    return f"{cleaned}'s"
def _brand_product_reference(brand_name: str) -> str:
    return f"{_brand_possessive(brand_name)} product"
def _normalize_offer_text(value: Any, default: str = "") -> str:
    cleaned = re.sub(r"\s+", " ", str(value or default)).strip()
    return cleaned
def _default_offer_cards() -> list[dict[str, str]]:
    return [dict(card) for card in DEFAULT_CUSTOM_OFFERS]
def _normalize_custom_offer_cards(*, offer_payload_json: str, offers: list[str]) -> list[dict[str, str]]:
    payload = str(offer_payload_json or "").strip()
    if payload:
        try:
            parsed = json.loads(payload)
        except json.JSONDecodeError:
            parsed = []
        cards: list[dict[str, str]] = []
        for raw_card in parsed if isinstance(parsed, list) else []:
            if not isinstance(raw_card, dict):
                continue
            enabled = bool(raw_card.get("enabled", True))
            if not enabled:
                continue
            title = _normalize_offer_text(raw_card.get("title"))
            description = _normalize_offer_text(raw_card.get("description"))
            if not title and not description:
                continue
            cards.append(
                {
                    "title": title or "Recommended offer",
                    "description": description,
                    "price": _normalize_offer_text(raw_card.get("price"), "$TBD"),
                    "price_label": _normalize_offer_text(raw_card.get("price_label"), "Monthly retainer fee"),
                    "commission": _normalize_offer_text(raw_card.get("commission"), "TBD"),
                    "commission_label": _normalize_offer_text(raw_card.get("commission_label"), "Commission"),
                    "baseline": _normalize_offer_text(raw_card.get("baseline"), "TBD"),
                    "baseline_label": _normalize_offer_text(raw_card.get("baseline_label"), "Baseline"),
                    "bonus": _normalize_offer_text(raw_card.get("bonus")),
                    **{key: _normalize_offer_text(raw_card[key]) for key in ("term", "cta_text") if raw_card.get(key)},
                }
            )
        if cards:
            return cards
    fallback = _build_offer_cards(offers)
    return fallback or _default_offer_cards()


_TRIAL_OFFER_TEXT = re.compile(
    r"\b(?:free\s+trial|14[-\s]?day(?:\s+free)?\s+trial|trial\s+plan|includes?\s+(?:a\s+)?trial|start(?:\s+your)?\s+(?:free\s+)?trial)\b",
    re.IGNORECASE,
)


def _coerce_offer_flag(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y"}:
        return True
    if text in {"0", "false", "no", "n"}:
        return False
    return None


def _card_includes_trial(card: dict[str, Any]) -> bool:
    """True when this offer card is a free-trial plan.

    An explicit includes_trial / include_trial / has_trial flag wins. Otherwise
    the card copy has to name a trial. A custom Agency fee does not.
    """
    for key in ("includes_trial", "include_trial", "has_trial"):
        if key in card:
            flag = _coerce_offer_flag(card.get(key))
            if flag is not None:
                return flag
    blob = " ".join(
        str(card.get(key) or "")
        for key in ("title", "description", "price", "bonus", "cta_text", "price_label")
    )
    return bool(_TRIAL_OFFER_TEXT.search(blob))


def offer_payload_selects_custom_cards(offer_payload_json: str) -> bool:
    """True when the caller sent at least one enabled offer card as JSON."""
    payload = str(offer_payload_json or "").strip()
    if not payload:
        return False
    try:
        parsed = json.loads(payload)
    except json.JSONDecodeError:
        return False
    if not isinstance(parsed, list):
        return False
    for raw_card in parsed:
        if not isinstance(raw_card, dict):
            continue
        if not bool(raw_card.get("enabled", True)):
            continue
        title = _normalize_offer_text(raw_card.get("title"))
        description = _normalize_offer_text(raw_card.get("description"))
        if title or description:
            return True
    return False


def offers_include_trial(cards: list[dict[str, Any]], *, custom_payload: bool) -> bool:
    """Whether the offer section should render the free-trial plan.

    The built-in DFY/DYI pitch still includes the platform trial. A custom
    payload includes it only when a selected card is a trial.
    """
    if any(_card_includes_trial(card) for card in cards):
        return True
    return not custom_payload
def _extract_listing_copy_points(description: str, *, limit: int = 4) -> list[str]:
    cleaned = _clean_listing_title(description)
    cleaned = re.sub(r"(?i)^about this item[:\s-]*", "", cleaned)
    cleaned = re.sub(r"(?<=[^A-Z ][ ])(?=[A-Z]{2,}(?: [A-Z]{2,})*:)", "\n", cleaned)
    parts = re.split(r"\n+|[•●▪]+", cleaned)
    bullets: list[str] = []
    for part in parts:
        fragment = part.strip(" -;")
        if not fragment:
            continue
        if ":" in fragment:
            prefix, remainder = fragment.split(":", 1)
            if prefix.isupper() and len(prefix) > 4:
                fragment = f"{prefix.title()}: {remainder.strip()}"
        fragment = _trim_text(fragment, 170)
        if fragment not in bullets:
            bullets.append(fragment)
        if len(bullets) >= limit:
            break
    return bullets
def _build_price_comparison_summary(
    *,
    hero_price: str,
    market_average_price: float,
    best_seller_price: str,
    dtc_price: bool = False,
) -> str:
    hero_value = _coerce_number(hero_price or "")
    if hero_value is None:
        return ""
    benchmark_bits: list[str] = []
    if market_average_price and market_average_price > 0:
        delta = ((hero_value - market_average_price) / market_average_price) * 100
        direction = "above" if delta > 0 else "below"
        if abs(delta) < 5:
            benchmark_bits.append(f"roughly in line with the market average at {_label_money_value(market_average_price)}")
        else:
            benchmark_bits.append(f"{abs(delta):.0f}% {direction} the market average of {_label_money_value(market_average_price)}")
    best_value = _coerce_number(best_seller_price or "")
    if best_value is not None:
        benchmark_bits.append(f"against the best seller at {_label_money_value(best_value)}")
    if not benchmark_bits:
        return ""
    # DTC commentary names the direct-to-consumer price so a homepage scrape
    # cannot be read as the brand's Amazon price.
    lead = "The DTC price" if dtc_price else "The current price point"
    return f"{lead} is {hero_price} and compares {' '.join(benchmark_bits)}."


_TRUSTED_UPLOAD_PROVENANCE = {"verified_asin", "candidate_asin_verified"}


def _format_operator_price(value: str) -> str:
    """Normalize an operator-entered price (``20``, ``$20``, ``20.00``) to ``$20.00``.

    Returns ``""`` when the value is blank or not a positive number so a bad
    field does not replace a real price.
    """
    number = _coerce_number(str(value or ""))
    if number is None or number <= 0:
        return ""
    return _label_money_value(number)


def _resolve_target_price_label(
    *,
    verified_price: str = "",
    operator_price: str = "",
    dtc_target: bool = False,
    uploaded_price: str = "",
    uploaded_provenance: str = "",
    dedicated_target_export: bool = False,
    scraped_price: str = "",
) -> tuple[str, str]:
    """Choose the price shown on the comparison slide.

    An operator-entered average order value is an explicit override. On a
    website / DTC target, ``operator_price`` (the ``target_price`` form field)
    is the next override: a homepage scrape has priced a launch brand at the
    wrong number (HENOSIS, $99 instead of $20). Otherwise an ASIN-matched
    Helium 10 price wins over a scraped or catalog price. The upload is the
    row the operator reviewed, and enrichment has mistaken a multipack's
    per-count amount for the checkout total. Scraped price is only the
    fallback when that upload does not identify the ASIN. An operator price
    still beats that scrape on Amazon decks.
    """
    verified = str(verified_price or "").strip()
    if verified:
        return verified, "verified_aov"
    operator = _format_operator_price(operator_price)
    uploaded = str(uploaded_price or "").strip()
    scraped = str(scraped_price or "").strip()
    upload_trusted = dedicated_target_export or uploaded_provenance in _TRUSTED_UPLOAD_PROVENANCE
    if dtc_target and operator:
        return operator, "operator_price"
    if upload_trusted and uploaded and uploaded.lower() != "n/a":
        return uploaded, "uploaded_xray"
    if operator:
        return operator, "operator_price"
    if scraped:
        return scraped, "listing_enrichment"
    if uploaded and uploaded.lower() != "n/a":
        return uploaded, "uploaded_xray"
    return "Unavailable", "unavailable"
def _normalize_offers(values: list[str]) -> list[str]:
    allowed = {
        "channel_management": "channel_management",
        "commission_model_shipping_os": "commission_model_shipping_os",
    }
    normalized: list[str] = []
    seen: set[str] = set()
    for value in values:
        key = allowed.get(_normalize_key(value))
        if key and key not in seen:
            normalized.append(key)
            seen.add(key)
    if not normalized:
        normalized.append("channel_management")
    return normalized
def _normalize_key(value: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "_", (value or "").strip().lower()).strip("_")
    return normalized
def _normalize_competitor_inputs(values: list[str]) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for raw_value in values:
        for fragment in re.split(r"[\n,]+", str(raw_value or "")):
            cleaned = fragment.strip()
            if not cleaned:
                continue
            lowered = cleaned.lower()
            if lowered in seen:
                continue
            seen.add(lowered)
            normalized.append(cleaned)
    return normalized
def _titleize_slug(value: str) -> str:
    cleaned = re.sub(r"[_\-]+", " ", str(value or "").strip())
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if not cleaned:
        return ""
    return " ".join(token.capitalize() for token in cleaned.split(" "))
def _normalize_sales_rows(values: list[list[str]]) -> tuple[list[list[str]], dict[str, str]]:
    scalar_fields: dict[str, str] = {}
    first_row = values[0]
    if len(first_row) == 2 and all(len(row) >= 2 for row in values):
        normalized_rows = [["Metric", "Value"]]
        for source_index, row in enumerate(values, start=1):
            label = str(row[0] or "").strip()
            value = str(row[1] or "").strip()
            if source_index == 1 and _normalize_key(label) in {"metric", "label", "name"} and _normalize_key(value) in {"value", "amount"}:
                continue
            normalized_rows.append([label, value])
            if label:
                scalar_fields[f"sales_{_normalize_key(label)}"] = value
        return normalized_rows, scalar_fields

    headers = [_normalize_key(cell) or f"column_{index + 1}" for index, cell in enumerate(first_row)]
    normalized_rows = [[str(cell or "").strip() for cell in first_row]]
    for row_index, row in enumerate(values[1:], start=1):
        padded = [str(row[column_index] or "").strip() if column_index < len(row) else "" for column_index in range(len(headers))]
        normalized_rows.append(padded)
        for header, value in zip(headers, padded):
            scalar_fields[f"sales_row_{row_index}_{header}"] = value
        if row_index == 1:
            for header, value in zip(headers, padded):
                scalar_fields[f"sales_{header}"] = value
    return normalized_rows, scalar_fields
def _build_chart_data(rows: list[list[str]]) -> dict[str, Any]:
    clipped_rows = rows[:100]
    if clipped_rows:
        clipped_rows = [row[:20] for row in clipped_rows]
    return {
        "rows": [
            {
                "cells": [_build_chart_cell(cell, is_header=row_index == 0) for cell in row]
            }
            for row_index, row in enumerate(clipped_rows)
        ]
    }
def _build_top_products_by_bsr_rows(rows: list[list[str]]) -> list[list[str]] | None:
    if len(rows) < 2:
        return None

    header_row = rows[0]
    normalized_headers = [_normalize_key(cell) for cell in header_row]

    def _find_index(*candidates: str) -> int | None:
        for candidate in candidates:
            if candidate in normalized_headers:
                return normalized_headers.index(candidate)
        return None

    product_idx = _find_index("product_name", "product", "title", "item_name", "name")
    bsr_idx = _find_index("bsr", "best_seller_rank", "bestseller_rank", "sales_rank")
    sales_idx = _find_index("sales", "revenue", "sales_total", "sales_amount")
    units_idx = _find_index("units", "unit_sales", "ordered_units", "qty", "quantity")
    change_idx = _find_index(
        "change_from_previous_period",
        "change_vs_previous_period",
        "previous_period_change",
        "period_change",
        "sales_change",
        "mom_change",
        "change",
    )

    required_indexes = (product_idx, bsr_idx, sales_idx, units_idx, change_idx)
    if any(index is None for index in required_indexes):
        return None

    ranked_rows: list[tuple[float, list[str]]] = []
    for row in rows[1:]:
        padded = [str(cell or "").strip() for cell in row]
        max_index = max(index for index in required_indexes if index is not None)
        if len(padded) <= max_index:
            continue
        bsr_value = _coerce_number(padded[bsr_idx]) if bsr_idx is not None else None
        if bsr_value is None:
            continue
        ranked_rows.append(
            (
                bsr_value,
                [
                    padded[product_idx] if product_idx is not None else "",
                    padded[bsr_idx] if bsr_idx is not None else "",
                    padded[sales_idx] if sales_idx is not None else "",
                    padded[units_idx] if units_idx is not None else "",
                    padded[change_idx] if change_idx is not None else "",
                ],
            )
        )

    if not ranked_rows:
        return None

    ranked_rows.sort(key=lambda item: (item[0], item[1][0].lower()))
    top_rows = [["Product name", "BSR", "Sales", "Units", "Change from previous period"]]
    top_rows.extend(values for _, values in ranked_rows[:10])
    return top_rows
def _build_chart_cell(value: str, *, is_header: bool) -> dict[str, Any]:
    cleaned = str(value or "").strip()
    if is_header:
        return {"type": "string", "value": cleaned}
    lowered = cleaned.lower()
    if lowered in {"true", "false", "yes", "no"}:
        return {"type": "boolean", "value": lowered in {"true", "yes"}}
    number_value = _coerce_number(cleaned)
    if number_value is not None:
        return {"type": "number", "value": number_value}
    timestamp_value = _coerce_date_timestamp(cleaned)
    if timestamp_value is not None:
        return {"type": "date", "value": timestamp_value}
    return {"type": "string", "value": cleaned}
def _coerce_number(value: str) -> float | None:
    cleaned = value.replace(",", "").replace("$", "").replace("%", "").strip()
    if not cleaned:
        return None
    multiplier = 1.0
    if cleaned.lower().endswith("k"):
        multiplier = 1000.0
        cleaned = cleaned[:-1]
    elif cleaned.lower().endswith("m"):
        multiplier = 1_000_000.0
        cleaned = cleaned[:-1]
    if not re.fullmatch(r"-?\d+(\.\d+)?", cleaned):
        return None
    return float(cleaned) * multiplier
def _coerce_date_timestamp(value: str) -> int | None:
    if not value:
        return None
    for pattern in ("%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y"):
        try:
            return int(datetime.strptime(value, pattern).replace(tzinfo=timezone.utc).timestamp())
        except ValueError:
            continue
    return None
