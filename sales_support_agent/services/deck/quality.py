"""Content checks for a prospect strategy deck.

A deck is not fit to send when it shows an empty market as if it were
measured, names a retired client, or uses a placeholder category. The
gate reports those problems. It does not invent replacement numbers.
"""

from __future__ import annotations

import html
import re
import unicodedata
from dataclasses import replace
from typing import Any

_ZERO_DOLLAR_RE = re.compile(r"\$0(?!\.\d*[1-9])\b")
_THIS_CATEGORY_RE = re.compile(r"this category", re.IGNORECASE)
_TOP_ZERO_RE = re.compile(r"\bTop\s+0\b", re.IGNORECASE)
_ZANTREX_RE = re.compile(r"\bZantrex\b", re.IGNORECASE)
_REDO_RE = re.compile(r"\bRedo\b")
_ZERO_METRIC_RE = re.compile(
    r"(?:"
    r"\b0\s+listings\b"
    r"|\btop\s+0\s+brands\b"
    r"|\bUnits sold\b(?:\s|<[^>]*>){0,40}\b0\b"
    r"|\b30-day units sold\b(?:\s|<[^>]*>){0,40}\b0\b"
    r"|\b0\s*/\s*0\b"
    r"|\bmonthly\s*(?:·|&#183;|&middot;)\s*top\s+0\b"
    r")",
    re.IGNORECASE,
)
_STYLE_OR_SCRIPT_RE = re.compile(
    r"(<style\b[^>]*>.*?</style>|<script\b[^>]*>.*?</script>)",
    re.IGNORECASE | re.DOTALL,
)
_PLACEHOLDER_DASH_RE = re.compile(r">\s*[\u2014\u2013]\s*<")
_NUMBER_RANGE_RE = re.compile(r"(\d)\s*\u2013\s*(\$?\d)")
_EM_DASH_RE = re.compile(r"\s*\u2014\s*")
_EN_DASH_RE = re.compile(r"\s*\u2013\s*")


def is_zero_dollar(value: str) -> bool:
    """True for a displayed zero amount, not for a non-zero price such as $0.15."""

    return bool(re.fullmatch(r"\$0(?:\.0+)?", str(value or "").strip()))


def market_metrics_renderable(xray_report: Any) -> bool:
    """True only when the export has listings and a non-zero revenue or unit total."""

    if xray_report is None:
        return False
    if not bool(getattr(xray_report, "market_evidence_sufficient", False)):
        return False
    status = str(getattr(xray_report, "evidence_status", "") or "")
    if status not in {"ready", "directional"}:
        return False
    products = list(getattr(xray_report, "products", []) or [])
    if not products:
        return False
    revenue = float(getattr(xray_report, "total_revenue", 0) or 0)
    units = float(getattr(xray_report, "total_units_sold", 0) or 0)
    return revenue > 0 or units > 0


def normalize_market_evidence(xray_report: Any) -> Any:
    """Mark an empty or all-zero export as missing instead of ready."""

    if xray_report is None:
        return xray_report
    products = list(getattr(xray_report, "products", []) or [])
    revenue = float(getattr(xray_report, "total_revenue", 0) or 0)
    units = float(getattr(xray_report, "total_units_sold", 0) or 0)
    has_totals = bool(products) and (revenue > 0 or units > 0)
    status = str(getattr(xray_report, "evidence_status", "") or "")
    sufficient = bool(getattr(xray_report, "market_evidence_sufficient", False))
    if has_totals and sufficient and status in {"ready", "directional"}:
        return xray_report
    if has_totals and not sufficient:
        return xray_report
    reason = str(getattr(xray_report, "market_evidence_reason", "") or "").strip()
    if not reason:
        reason = (
            "No competitor market export was supplied, so category revenue, units, and brand counts are withheld."
            if not products
            else "The market export has no usable revenue or unit totals, so those figures are withheld."
        )
    next_status = status if status not in {"", "ready"} else "missing"
    if next_status == status and not sufficient and str(getattr(xray_report, "market_evidence_reason", "") or "").strip():
        return xray_report
    return replace(
        xray_report,
        evidence_status=next_status,
        market_evidence_sufficient=False,
        market_evidence_reason=reason,
    )


def scrub_dash_copy(text: str) -> str:
    """Remove em and en dashes from visible deck copy.

    Style and script blocks stay untouched. A dash used as an empty cell
    becomes the word Unavailable. A number range becomes the word "to".
    """

    if not text:
        return text

    def _scrub_chunk(chunk: str) -> str:
        chunk = _PLACEHOLDER_DASH_RE.sub("><", chunk)
        chunk = _NUMBER_RANGE_RE.sub(r"\1 to \2", chunk)
        chunk = _EM_DASH_RE.sub(", ", chunk)
        chunk = _EN_DASH_RE.sub(", ", chunk)
        chunk = re.sub(r"\s+,", ",", chunk)
        chunk = re.sub(r",(?:\s*,)+", ", ", chunk)
        return chunk

    parts = _STYLE_OR_SCRIPT_RE.split(text)
    scrubbed: list[str] = []
    for part in parts:
        if part.lower().startswith("<style") or part.lower().startswith("<script"):
            scrubbed.append(part)
        else:
            scrubbed.append(_scrub_chunk(part))
    return "".join(scrubbed)


_COVERAGE_ZERO_RE = re.compile(r"\b0\s+covered\b|\b0\s+missing\b", re.IGNORECASE)
_EMPTY_METRIC_VALUE_RE = re.compile(
    r"class=['\"]val['\"]>\s*(?:\$?0(?:\.0+)?|n/?a|unavailable|unknown|not supplied)?\s*</",
    re.IGNORECASE,
)
_APPAREL_ADVICE_RE = re.compile(r"materials,\s*size and fit", re.IGNORECASE)
_INGREDIENT_ADVICE_RE = re.compile(
    r"ingredient context|clinical or generic packaging",
    re.IGNORECASE,
)
_IMAGE_CLAIM_RE = re.compile(r"usable primary image", re.IGNORECASE)
_REVIEW_CLAIM_RE = re.compile(
    r"credible review signal|lighter review base|review moat is still light",
    re.IGNORECASE,
)
_PRICE_CLAIM_RE = re.compile(
    r"Price on the site|The DTC price|The current price point",
    re.IGNORECASE,
)
_META_CONTENT_RE = re.compile(
    r'<meta\s+name="(?P<name>anata-scraped-support|anata-store-category|anata-listing-titles|anata-brand)"\s+content="(?P<value>[^"]*)"',
    re.IGNORECASE,
)
_EMPTY_METRIC_TOKENS = {
    "",
    "0",
    "0.0",
    "0.00",
    "$0",
    "$0.0",
    "$0.00",
    "n/a",
    "na",
    "unavailable",
    "unknown",
    "not supplied",
    "none",
}


def metric_value_is_empty(value: str) -> bool:
    """True when a displayed metric is zero, blank, or a placeholder."""

    token = re.sub(r"\s+", " ", str(value or "")).strip().lower()
    if token in _EMPTY_METRIC_TOKENS:
        return True
    if re.fullmatch(r"\$?0(?:\.0+)?", token):
        return True
    if re.fullmatch(r"0\s*/\s*0", token):
        return True
    return False


def _meta_values(html: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for match in _META_CONTENT_RE.finditer(html or ""):
        found[match.group("name").lower()] = match.group("value").strip()
    return found


def _support_tokens(html: str) -> set[str]:
    raw = _meta_values(html).get("anata-scraped-support", "")
    return {part.strip().lower() for part in raw.split() if part.strip()}


_LAUNCH_ON_SELLER_RE = re.compile(
    r"(?:"
    r"sells on its own site"
    r"|amazon launch"
    r"|launch plan"
    r"|launch page"
    r"|before launch"
    r"|market entry"
    r"|can enter"
    r"|would enter"
    r"|entry point"
    r"|amazon entry"
    r"|first launch"
    r"|listing is live"
    r"|walk through the launch"
    r"|launch benchmark"
    r"|launch product"
    r"|launch baseline"
    r"|what to build before"
    r")",
    re.IGNORECASE,
)
_PLACEHOLDER_PRICE_LINE_RE = re.compile(
    r"price on the site:\s*(?![^<\n]*\d)(?:price|sale|from|usd|dollars?)\b",
    re.IGNORECASE,
)
_SITE_TITLE_GATE_RE = re.compile(
    r"(?:"
    r"\bnew and innovative\b"
    r"|\bthe future of\b"
    r"|your listing today\s+tarot\s*&\s*oracle decks"
    r"|your listing today\s+\S+\s+us\s*\|"
    r")",
    re.IGNORECASE,
)
_ASSUMED_FEE_RE = re.compile(
    r"amazon referral fee.{0,180}?estimated at\s+\d+(?:\.\d+)?\s*%"
    r"|assumed rate",
    re.IGNORECASE | re.DOTALL,
)
_INTERNAL_NOTE_RE = re.compile(
    r"(?:"
    r"\bno\b[^.\n]{0,80}\b(?:market |competitor )?(?:export|benchmark)\b"
    r"|\bno\b[^.\n]{0,80}\b(?:attached|supplied)\b"
    r"|\bbecause no\b[^.\n]{0,80}\bsupplied\b"
    r"|\bstay(?:s)? out unless\b"
    r"|\bunless\b[^.\n]{0,80}\battached\b"
    r"|\bno growth figure\b"
    r"|\bstill has to be created\b"
    r"|\bnot a page that\b"
    r"|\bmetrics are left out\b"
    r"|\bstay(?:s)? out\b"
    r"|\bleft out until\b"
    r")",
    re.IGNORECASE,
)
_MISSING_IMAGE_RE = re.compile(
    r"no image available|no-product-image-available|class=['\"]gallery-item['\"][^>]*>\s*(?:<div[^>]*>)?\s*(?:&nbsp;)?\s*(?:</div>)?\s*</",
    re.IGNORECASE,
)
_LISTING_IMAGE_MISSING_RE = re.compile(
    r"""data-listing-image=(['"])missing\1""",
    re.IGNORECASE,
)
_GENERIC_ADVICE_RE = re.compile(
    r"tighten the claim hierarchy|listing optimization is the unlock|market entry is the unlock",
    re.IGNORECASE,
)
_LISTING_FINDING_RE = re.compile(r"data-finding=['\"]listing['\"]", re.IGNORECASE)


def _visible_copy(html_text: str) -> str:
    """Visible deck text, without style, script, or attribute values."""

    stripped = _STYLE_OR_SCRIPT_RE.sub(" ", html_text or "")
    stripped = re.sub(r"(?i)<br\s*/?>", "\n", stripped)
    stripped = re.sub(r"(?i)</(?:p|div|li|h1|h2|h3|h4|tr|section|article|dt|dd)>", "\n", stripped)
    stripped = re.sub(r"<[^>]+>", " ", stripped)
    return html.unescape(stripped)


def _word_count(text: str) -> int:
    return len(text.split())


def _normalize_phrase(text: str) -> str:
    """Compare copy after punctuation, whitespace, and bold-marker spacing are flattened."""

    cleaned = re.sub(r"</?(?:strong|b|em|mark|span)\b[^>]*>", "", text or "", flags=re.IGNORECASE)
    cleaned = re.sub(r"\*+", "", cleaned)
    cleaned = re.sub(r"[,.;:!?]+", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned)
    return cleaned.casefold().strip(" \"'")


def duplicated_copy(visible: str) -> bool:
    """True when deck copy repeats a sentence or a paragraph.

    A short sentence repeated back to back is the doubled opener
    ("already sells on Amazon. already sells on Amazon."). A phrase of
    about six words repeated anywhere is the same advice pasted into
    several sections. Comparison ignores punctuation, extra whitespace,
    and bold-marker spacing. Short captions that the layout repeats on
    purpose, such as a section label, stay below this length.
    """

    paragraphs: list[str] = []
    for block in re.split(r"\n+", visible or ""):
        norm = _normalize_phrase(block)
        if _word_count(norm) >= 12:
            paragraphs.append(norm)
    if len(paragraphs) != len(set(paragraphs)):
        return True
    flat = re.sub(r"\s+", " ", visible or "").strip()
    sentences = [
        _normalize_phrase(sentence)
        for sentence in re.split(r"(?<=[.!?])\s+(?=[A-Z0-9\"'])", flat)
    ]
    sentences = [sentence for sentence in sentences if sentence]
    previous = ""
    seen_long: set[str] = set()
    for sentence in sentences:
        words = _word_count(sentence)
        if words >= 5 and sentence == previous:
            return True
        if words >= 6 and sentence in seen_long:
            return True
        if words >= 6:
            seen_long.add(sentence)
        previous = sentence
    return False


def assess_deck_content(html_text: str, *, amazon_presence: str = "") -> list[str]:
    """Phrases that make a deck unfit to send, in a stable order.

    A claim that the brand is not on Amazon is allowed only after a
    confirmed-negative Amazon check (``amazon_presence="absent"``). Any
    other status, including a missing one, fails the gate.

    A confirmed seller (``amazon_presence="present"``) also fails when the
    deck still uses launch or entry wording. Every deck fails when a
    sentence or paragraph is repeated, or when the HTML states an internally
    assumed referral fee such as "Amazon referral fee $30.00, estimated at 15%".
    """

    text = html_text or ""
    findings: list[str] = []
    if _ZANTREX_RE.search(text):
        findings.append("Zantrex")
    if _REDO_RE.search(text):
        findings.append("Redo")
    if _THIS_CATEGORY_RE.search(text):
        findings.append("this category")
    if _TOP_ZERO_RE.search(text):
        findings.append("Top 0")
    if _ZERO_DOLLAR_RE.search(text):
        findings.append("$0")
    if _ZERO_METRIC_RE.search(text) or _EMPTY_METRIC_VALUE_RE.search(text):
        findings.append("zero metric")
    if _COVERAGE_ZERO_RE.search(text):
        findings.append("coverage zero")
    from sales_support_agent.services.deck.dataset import category_family

    family = category_family(_meta_values(text).get("anata-store-category", ""))
    if _APPAREL_ADVICE_RE.search(text) and family != "apparel":
        findings.append("category mismatch")
    if _INGREDIENT_ADVICE_RE.search(text) and family != "ingredient":
        findings.append("category mismatch")
    support = _support_tokens(text)
    if _IMAGE_CLAIM_RE.search(text) and "image" not in support:
        findings.append("unsupported image")
    if _REVIEW_CLAIM_RE.search(text) and "reviews" not in support:
        findings.append("unsupported review")
    if _PRICE_CLAIM_RE.search(text) and "price" not in support:
        findings.append("unsupported price")
    from sales_support_agent.services.deck.amazon_presence import asserts_amazon_absence

    if asserts_amazon_absence(text) and str(amazon_presence or "") != "absent":
        findings.append("unconfirmed Amazon absence")
    visible = _visible_copy(text)
    if str(amazon_presence or "") == "present" and _LAUNCH_ON_SELLER_RE.search(visible):
        findings.append("launch wording on an Amazon seller")
    if duplicated_copy(visible):
        findings.append("duplicated deck copy")
    if _ASSUMED_FEE_RE.search(visible):
        findings.append("assumed referral fee")
    if _PLACEHOLDER_PRICE_LINE_RE.search(visible):
        findings.append("placeholder price")
    if _SITE_TITLE_GATE_RE.search(visible):
        findings.append("site title")
    if _INTERNAL_NOTE_RE.search(visible):
        findings.append("internal note")
    if _shown_listing_lacks_image(text):
        findings.append("missing image")
    if _GENERIC_ADVICE_RE.search(visible):
        findings.append("generic findings")
    if (
        str(amazon_presence or "") == "present"
        and 'name="anata-market-mode"' in text
        and len(_LISTING_FINDING_RE.findall(text)) < 3
    ):
        findings.append("listing findings")
    if _unmatched_product_title(text):
        findings.append("unmatched product title")
    return findings


def _shown_listing_lacks_image(html_text: str) -> bool:
    """True when a shown listing has no real image URL.

    The renderer records that fact as ``data-listing-image="missing"`` on
    the Target card, the "Your listing today" panel, and any gallery tile.
    The check does not depend on the fallback words, and it runs whether
    or not a market export is attached. The old placeholder text and an
    empty gallery tile still count.
    """

    text = html_text or ""
    if _LISTING_IMAGE_MISSING_RE.search(text):
        return True
    return bool(_MISSING_IMAGE_RE.search(text))


_PACK_OR_SIZE_TOKENS = frozenset({
    "pack", "packs", "count", "counts", "ct", "pk", "pcs", "pc",
    "piece", "pieces", "set", "sets", "ounce", "ounces", "oz", "of",
})
_BRAND_FILLER_TOKENS = frozenset({
    "us", "usa", "uk", "eu", "official", "store", "shop", "site",
})


def _plain_title(value: str) -> str:
    """Case and whitespace only. The raw Amazon title is not rewritten."""

    text = unicodedata.normalize("NFKC", html.unescape(value or ""))
    text = text.replace("\u2013", "-").replace("\u2014", "-").replace("&", " ")
    return re.sub(r"\s+", " ", text).strip().casefold()


def _match_tokens(value: str) -> list[str]:
    """Words with case, punctuation, and pack or size suffixes removed.

    Unicode letters stay. A run of CJK characters is one token, so a
    title such as "Acme 保湿面霜" is not reduced to the Latin brand.
    """

    from sales_support_agent.services.deck.formatting import _title_tokens

    raw = _title_tokens(value)
    tokens: list[str] = []
    index = 0
    while index < len(raw):
        token = raw[index]
        nxt = raw[index + 1] if index + 1 < len(raw) else ""
        if token in {"pack", "set"} and nxt == "of":
            index += 2
            if index < len(raw) and raw[index].isdigit():
                index += 1
            continue
        if token.isdigit() and nxt in _PACK_OR_SIZE_TOKENS:
            index += 2
            continue
        if token in _PACK_OR_SIZE_TOKENS:
            index += 1
            continue
        tokens.append(token)
        index += 1
    return tokens


def _is_brand_only_title(shown: str, brand: str) -> bool:
    """True when the shown text is the brand, or the brand plus a store word.

    "Sonrei" and "fwee US" are the brand. "Grip Stick" is not, even though
    it is only two words.
    """

    shown_tokens = _match_tokens(shown)
    brand_tokens = _match_tokens(brand)
    if not shown_tokens or not brand_tokens:
        return False
    allowed = set(brand_tokens) | _BRAND_FILLER_TOKENS
    if not all(token in allowed for token in shown_tokens):
        return False
    return any(token in brand_tokens for token in shown_tokens)


def _shown_matches_raw_title(shown: str, raw: str, brand: str = "") -> bool:
    """True when the cleaned title is a segment of the raw Amazon title.

    The shown words must appear in order, contiguous once pack and size
    tokens are ignored. A site page title, the brand name itself (including
    a generic suffix such as US or Store), and a placeholder such as
    "Price" do not match.
    """

    from sales_support_agent.services.deck.formatting import (
        looks_like_site_title,
        price_label_is_placeholder,
    )

    if not str(shown or "").strip() or not str(raw or "").strip():
        return False
    if looks_like_site_title(shown, brand) or (price_label_is_placeholder(shown) and not re.search(r"\d", shown)):
        return False
    if _is_brand_only_title(shown, brand):
        return False
    shown_tokens = _match_tokens(shown)
    raw_tokens = _match_tokens(raw)
    if not shown_tokens or len(shown_tokens) > len(raw_tokens):
        return False
    span = len(shown_tokens)
    return any(raw_tokens[start:start + span] == shown_tokens for start in range(len(raw_tokens) - span + 1))


def _unmatched_product_title(html_text: str) -> bool:
    """True when a shown product title is not one of the raw Amazon listing titles."""

    meta = _meta_values(html_text)
    allowed_raw = html.unescape(meta.get("anata-listing-titles", ""))
    allowed = [part.strip() for part in allowed_raw.split("||") if part.strip()]
    if not allowed:
        return False
    brand = html.unescape(meta.get("anata-brand", ""))
    shown = re.findall(r"data-product-title=(['\"])(.*?)\1", html_text or "")
    for _quote, item in shown:
        title = html.unescape(item).strip()
        if title and not any(_shown_matches_raw_title(title, raw, brand) for raw in allowed):
            return True
    return False


def market_data_missing(summary: Any) -> bool:
    """True when the deck has no market evidence to send on.

    Missing or blocked evidence, an explicit insufficient flag, or zero
    competitor rows all count. A summary that never recorded evidence
    fields is left to the older Amazon default, except DTC mode, which
    has no Helium 10 export unless one was marked sufficient.
    """

    data = dict(summary or {})
    status = str(data.get("evidence_status") or "").strip().lower()
    sufficient = data.get("market_evidence_sufficient")
    mode = str(data.get("market_mode") or "").strip().lower()
    rows = data.get("competitor_count")
    if rows is None:
        rows = data.get("market_listing_count")
    try:
        row_count = int(rows) if rows is not None and str(rows).strip() != "" else None
    except (TypeError, ValueError):
        row_count = None
    if row_count == 0:
        return True
    if status in {"missing", "blocked"} or sufficient is False:
        return True
    if mode == "dtc" and status == "" and sufficient is not True:
        return True
    return False


def content_gate_block_reason(summary: Any) -> str:
    """Why a saved deck should not be shown. Market evidence is not checked here."""

    data = dict(summary or {})
    findings = [
        str(item).strip()
        for item in (data.get("content_gate_findings") or ())
        if str(item).strip()
    ]
    passed = bool(data.get("content_gate_passed", True)) and not findings
    if passed:
        return ""
    detail = ", ".join(findings)
    if detail:
        return f"Content gate failed: {detail}."
    return "Content gate failed."


def public_deck_block_reason(summary: Any) -> str:
    """Why a new deck should not be sent.

    An empty string means the send can go out. A deck with no market
    evidence is held at send time. A failed content gate is held too.
    This is not the public page check. A deck that was already saved
    keeps rendering for the prospect.
    """

    data = dict(summary or {})
    content = content_gate_block_reason(data)
    if content:
        return content
    if not market_data_missing(data):
        return ""
    reason = str(data.get("market_evidence_reason") or "").strip()
    lead = "Needs market data before this deck can be sent."
    if reason and "needs market data" not in reason.lower():
        return f"{lead} {reason}"
    return lead


def public_deck_visitor_message(reason: str) -> str:
    """The sentence an external visitor sees on the under-review page.

    The internal hold reason stays in the send log. It is not shown here.
    """

    del reason
    return "The deck still needs an internal review before it can be shared."
