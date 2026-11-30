"""Amazon presence for a prospect strategy deck.

A website with no attached ASIN is not evidence that the brand is off Amazon.
This module searches Amazon through the Rainforest client the repo already
uses. A shared name is not enough to call the brand present.

A listing counts only when one of these is true:

- the Amazon brand is the full prospect name (a generic suffix such as
  "Audio" or "Global" may be dropped; the first token alone may not), and
  the title or category overlaps the competitor category, keywords, or the
  brand website's product terms
- a listing or store link uses the brand's website domain

A name-only hit is not present. The deck stays on the launch plan, and the
rejected ASINs are named on the run.

The result is one of three states:

- ``present``: a corroborated listing, or a store link on the brand domain.
- ``absent``: Amazon answered and nothing corroborated this brand. Only this
  state may say the brand is not an Amazon seller.
- ``unknown``: no key, a failed call, or results we could not attribute. The
  deck makes no claim about Amazon presence.
"""

from __future__ import annotations

import logging
import os
import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Sequence

logger = logging.getLogger(__name__)

PRESENT = "present"
ABSENT = "absent"
UNKNOWN = "unknown"

_STORE_KEYS = ("brand_store", "store", "brand_header")


@dataclass(frozen=True)
class AmazonPresence:
    """What the Amazon check was able to confirm."""

    status: str
    source: str
    detail: str = ""
    listings: tuple[dict[str, Any], ...] = ()
    rejected_asins: tuple[str, ...] = ()

    @property
    def absence_confirmed(self) -> bool:
        return self.status == ABSENT


def unknown_presence(
    source: str,
    detail: str = "",
    rejected_asins: tuple[str, ...] = (),
) -> AmazonPresence:
    return AmazonPresence(
        status=UNKNOWN,
        source=source,
        detail=detail,
        rejected_asins=rejected_asins,
    )


def attached_presence(asin: str = "") -> AmazonPresence:
    """An ASIN or Amazon URL was supplied, so the brand is on Amazon.

    The listing the operator already attached is rendered by the existing
    Amazon deck path. This does not replace that path with a search roster.
    """

    del asin
    return AmazonPresence(
        status=PRESENT,
        source="attached_listing",
        detail="An Amazon ASIN or URL was supplied.",
    )


def presence_warnings(presence: AmazonPresence) -> list[str]:
    """Operator lines for a presence result, including rejected name matches."""

    lines: list[str] = []
    if presence.source != "attached_listing":
        lines.append(f"Amazon presence: {presence.status} ({presence.source}).")
    if presence.rejected_asins:
        joined = ", ".join(presence.rejected_asins)
        lines.append(f"Amazon presence rejected unverified name matches: {joined}.")
    return lines


def listing_plan_text(brand: str, listings: list[dict[str, Any]] | tuple[dict[str, Any], ...]) -> str:
    """Existing-seller plan copy from the listings the check actually returned."""

    name = (brand or "This brand").strip() or "This brand"
    rows = [item for item in listings if isinstance(item, dict)]
    if not rows:
        return (
            f"{name} already sells on Amazon. A brand store or listing match was confirmed, "
            "and the plan starts from that live presence."
        )
    bits: list[str] = []
    for item in rows[:4]:
        parts: list[str] = []
        title = str(item.get("title") or "").strip()
        asin = str(item.get("asin") or "").strip()
        if title:
            parts.append(title)
        if asin:
            parts.append(f"ASIN {asin}")
        rating = item.get("rating")
        if isinstance(rating, (int, float)):
            parts.append(f"{float(rating):.1f} stars")
        reviews = item.get("review_count")
        if isinstance(reviews, int):
            parts.append(f"{reviews:,} reviews")
        price = str(item.get("price") or "").strip()
        if price:
            parts.append(price)
        images = item.get("image_count")
        if isinstance(images, int):
            parts.append(f"{images} images")
        if parts:
            bits.append(", ".join(parts))
    roster = "; ".join(bits)
    return (
        f"{name} already sells on Amazon. This existing-seller plan uses the live listings: {roster}. "
        "Next work is the live PDP, reviews, and offer."
    )


def lookup_brand_on_amazon(
    brand: str,
    *,
    domain: str = "",
    client: Any = None,
    category_terms: Sequence[str] = (),
    product_terms: Sequence[str] = (),
) -> AmazonPresence:
    """Search Amazon for the brand. Failures stay unknown and never raise.

    ``category_terms`` are the competitor category and keyword phrases.
    ``product_terms`` are words from the brand's own website. A listing whose
    brand field only shares the prospect's first token is rejected unless its
    link uses ``domain``.
    """

    try:
        return _lookup(
            brand,
            domain=domain,
            client=client,
            category_terms=category_terms,
            product_terms=product_terms,
        )
    except Exception as exc:  # noqa: BLE001 — a provider failure must not invent an absence
        logger.warning("Amazon presence lookup failed: %s", exc)
        return unknown_presence("error", "Amazon search failed.")


def _lookup(
    brand: str,
    *,
    domain: str,
    client: Any,
    category_terms: Sequence[str] = (),
    product_terms: Sequence[str] = (),
) -> AmazonPresence:
    from outbound_amazon import brand_candidates

    terms = _search_terms(brand, domain)
    if not terms and not brand_candidates(brand, "", limit=1):
        return unknown_presence("no_brand", "No usable brand name to search.")
    if not terms:
        terms = brand_candidates(brand, "", limit=3)
    candidates = list(terms)
    for extra in brand_candidates(brand, "", limit=3):
        if extra not in candidates:
            candidates.append(extra)

    if client is None:
        if not (os.getenv("RAINFOREST_API_KEY", "") or "").strip():
            return unknown_presence("unconfigured", "Amazon search is not configured.")
        from sales_support_agent.services.rainforest import RainforestClient

        client = RainforestClient()
        if not str(getattr(client, "api_key", "") or "").strip():
            return unknown_presence("unconfigured", "Amazon search is not configured.")

    search = getattr(client, "search", None)
    if search is None:
        return unknown_presence("unconfigured", "Amazon search is not configured.")

    evidence = _evidence_tokens(category_terms, product_terms, brand=brand)
    completed_empty = 0
    completed_with_rows = 0
    incomplete = False
    grouped: dict[str, list[dict[str, Any]]] = {}
    group_order: list[str] = []
    store_domain = False
    name_only_store = False
    for term in terms:
        try:
            payload = search(term)
        except Exception as exc:  # noqa: BLE001 — one failed query is not a negative
            logger.info("Amazon search failed for %r: %s", term, exc)
            incomplete = True
            continue
        if not isinstance(payload, dict):
            incomplete = True
            continue
        info = payload.get("request_info") or {}
        if isinstance(info, dict) and info.get("success") is False:
            incomplete = True
            continue
        if _store_domain_matches(payload, domain):
            store_domain = True
        elif _store_name_hit(payload, candidates, brand):
            name_only_store = True
        results = payload.get("search_results")
        if not isinstance(results, list):
            incomplete = True
            continue
        if not results:
            completed_empty += 1
            continue
        completed_with_rows += 1
        for item in results:
            if not isinstance(item, dict):
                continue
            asin = str(item.get("asin") or "").strip().upper()
            title_key = _identity(str(item.get("title") or ""))
            key = f"asin:{asin}" if asin else f"title:{title_key}"
            if key in {"asin:", "title:"}:
                continue
            bucket = grouped.get(key)
            if bucket is None:
                grouped[key] = [item]
                group_order.append(key)
            else:
                bucket.append(item)

    # Every query is finished before a row is kept or rejected. A thin first
    # hit must not hide a later title, category, or brand-domain link for the
    # same ASIN, and a full roster must not skip the remaining names.
    matched: list[dict[str, Any]] = []
    rejected: list[str] = []
    unattributed = False
    for key in group_order:
        hits = grouped[key]
        corroborated = [
            hit for hit in hits
            if _is_corroborated(hit, brand=brand, domain=domain, evidence=evidence)
        ]
        if corroborated:
            matched.append(_preferred_hit(corroborated, evidence=evidence, brand=brand))
            continue
        if any(_is_name_hit(hit, candidates, brand) for hit in hits):
            asin = next(
                (str(hit.get("asin") or "").strip().upper() for hit in hits if str(hit.get("asin") or "").strip()),
                "",
            )
            if asin and asin not in rejected and len(rejected) < 8:
                rejected.append(asin)
            continue
        unattributed = True

    rejected_asins = tuple(rejected)
    if matched or store_domain:
        listings = tuple(_enrich_listing(client, item) for item in matched[:4])
        source = "brand_store" if store_domain and not matched else "rainforest_search"
        return AmazonPresence(
            status=PRESENT,
            source=source,
            detail="Amazon search returned a listing corroborated by category, product terms, or the brand website.",
            listings=listings,
            rejected_asins=rejected_asins,
        )
    if incomplete:
        return unknown_presence(
            "incomplete",
            "Amazon search did not finish for every name, so absence was not confirmed.",
            rejected_asins,
        )
    if (rejected_asins or name_only_store) and not unattributed:
        return AmazonPresence(
            status=ABSENT,
            source="rejected_name_match",
            detail="Amazon name matches were not corroborated, so this brand is treated as not present.",
            rejected_asins=rejected_asins,
        )
    if completed_with_rows == 0 and completed_empty > 0:
        return AmazonPresence(
            status=ABSENT,
            source="rainforest_search",
            detail="Every Amazon search finished with no listings and no brand store.",
        )
    if completed_with_rows or unattributed:
        return unknown_presence(
            "unattributed",
            "Amazon returned listings, but none could be confirmed as this brand.",
            rejected_asins,
        )
    return unknown_presence("error", "Amazon search did not answer.")


def _core_tokens(tokens: list[str]) -> list[str]:
    """Drop a trailing generic suffix such as Global or Audio.

    "IChoose Global" searches as IChoose. "Earth Moon Magick" stays intact,
    because Moon and Magick are not generic suffixes and the first word alone
    would match a different brand.
    """

    core = list(tokens)
    while len(core) > 1 and core[-1] in _GENERIC_BRAND_TOKENS:
        core.pop()
    return core


def _search_terms(brand: str, domain: str) -> list[str]:
    """Brand-led queries. A domain stem is added only when it agrees with the brand.

    fwee on benow.co.kr must search fwee. Searching the registrable domain
    first would look up a different name.

    The full name is searched first. A generic trailing word is then dropped
    so "IChoose Global" also searches "ichoose". The concatenated domain
    "ichooseglobal" is not a substitute for that shorter name: Amazon's brand
    field is "IChoose", and the two-word query does not return those listings.
    """

    from outbound_amazon import _TRAILING_TOKENS, _domain_stem

    tokens = _fold_words(brand).split()
    while len(tokens) > 1 and tokens[-1] in _TRAILING_TOKENS:
        tokens.pop()
    terms: list[str] = []
    if tokens:
        terms.append(" ".join(tokens))
    core = _core_tokens(tokens)
    if core and core != tokens:
        short = " ".join(core)
        if short not in terms:
            terms.append(short)
    stem = _domain_stem(domain)
    compact_brand = _identity(" ".join(tokens))
    if stem and (
        not compact_brand
        or stem == compact_brand
        or stem.startswith(compact_brand[:4])
        or compact_brand.startswith(stem[:4])
    ):
        if stem not in terms:
            terms.append(stem)
    return terms[:3]


def _store_blocks(payload: dict[str, Any]) -> list[dict[str, Any]]:
    blocks: list[dict[str, Any]] = []
    for key in _STORE_KEYS:
        block = payload.get(key)
        if isinstance(block, dict):
            blocks.append(block)
        elif isinstance(block, list):
            blocks.extend(item for item in block if isinstance(item, dict))
    return blocks


def _store_domain_matches(payload: dict[str, Any], domain: str) -> bool:
    """True when a store link is on the prospect's website, not an Amazon slug."""

    return any(_hosts_match(link, domain) for block in _store_blocks(payload) for link in _iter_links(block))


def _store_name_hit(payload: dict[str, Any], candidates: list[str], brand: str) -> bool:
    """True when a store is named like the brand but does not use its domain."""

    for block in _store_blocks(payload):
        name = str(block.get("brand") or block.get("title") or block.get("name") or "")
        if _is_name_hit({"brand": name, "title": name}, candidates, brand):
            return True
        link = str(block.get("link") or block.get("url") or block.get("store_link") or "")
        if "/stores/" in link.lower():
            slug = link.lower().split("/stores/", 1)[1].split("/", 1)[0]
            slug_id = _identity(slug)
            if any(_identity(cand) and _identity(cand) in slug_id for cand in candidates):
                return True
    return False


# Words that can trail a brand without naming a different company.
# "Xvive" is the Amazon brand for "Xvive Audio". "Earth" is not "Earth Moon Magick".
_GENERIC_BRAND_TOKENS = frozenset({
    "audio", "global", "official", "shop", "store", "inc", "llc", "co",
    "company", "ltd", "usa", "us", "the", "brand",
})


def _identity(value: str) -> str:
    """Letters and digits only, after NFKC and casefold.

    "OXO", "Oxo", and "oxo" are the same brand field. A prefix match still
    has its own length guard. Category overlap does not.
    """

    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    return re.sub(r"[^\w]+", "", text, flags=re.UNICODE)


def _fold_words(value: str) -> str:
    """Unicode words, NFKC and casefolded, with punctuation turned into spaces."""

    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    text = re.sub(r"[^\w]+", " ", text, flags=re.UNICODE)
    return re.sub(r"\s+", " ", text).strip()


def _brand_field_aligns(candidates: list[str], brand_norm: str) -> bool:
    """True when the Amazon brand field is this prospect, not a shared first word.

    Exact equality is decided first, including a name shorter than four
    characters such as "OXO". A prefix or a leftover token still has to be
    at least four characters, so "Babaco" does not match "Babaco Alarm
    Systems". A generic suffix such as "audio" or "global" may still drop.
    Words that merely appear in the listing title do not complete the name.
    """

    field = _identity(brand_norm)
    if not field:
        return False
    generic_compacts = {_identity(token) for token in _GENERIC_BRAND_TOKENS}
    for cand in candidates:
        tokens = _fold_words(cand).split()
        cand_norm = _identity(cand)
        if field == cand_norm:
            return True
        core = _core_tokens(tokens)
        if core and _identity(" ".join(core)) == field:
            return True
        # A shared prefix shorter than four characters is not the full brand.
        # "Babaco" does not match "Babaco Alarm Systems". Exact equality above
        # already accepted "OXO".
        if len(field) < 4 or len(cand_norm) < 4:
            continue
        if cand_norm.startswith(field):
            leftover = cand_norm[len(field):]
            if leftover in generic_compacts:
                return True
        if not cand_norm.startswith(field):
            continue
        acc = ""
        used = 0
        for token in tokens:
            acc += _identity(token)
            used += 1
            if acc == field:
                rest = tokens[used:]
                if rest and all(token in _GENERIC_BRAND_TOKENS for token in rest):
                    return True
                break
    return False


# Function and commerce words. Length is not the filter: tea, oil, wax, gel,
# kit, cup, and mat are product language and must be able to corroborate.
_OVERLAP_STOP = frozenset({
    "a", "an", "and", "or", "the", "for", "with", "from", "your", "you", "this",
    "that", "into", "over", "of", "by", "to", "in", "on", "at", "is", "it", "be",
    "as", "do", "if", "no", "so", "we", "my", "our", "its",
    "pack", "packs", "count", "size", "amazon", "official", "store", "shop",
    "brand", "product", "products", "home", "page", "https", "http", "www",
    "com", "best", "new", "free", "set", "sets", "piece", "pieces",
}) | _GENERIC_BRAND_TOKENS

_LINK_KEYS = ("link", "url", "product_link", "store_link")


def _brand_tokens(brand: str) -> set[str]:
    return set(_fold_words(brand).split())


def _overlap_tokens(value: str, brand_tokens: set[str]) -> set[str]:
    """Product words, with stopwords, digits, and the brand name removed.

    "Tea", "oil", and "wax" stay. "The" and "pack" do not. The brand's own
    tokens do not either, so a title that is only the brand name has nothing
    left to overlap.
    """

    found: set[str] = set()
    for token in _fold_words(value).split():
        if not token or token.isdigit() or token in _OVERLAP_STOP or token in brand_tokens:
            continue
        found.add(token)
    return found


def _evidence_tokens(*groups: Sequence[str], brand: str) -> set[str]:
    """Distinctive words from the category, keywords, and the brand website.

    The prospect's own name is not evidence. "Babaco" on a cleanser does not
    overlap a trailer-lock category just because both strings contain the brand.
    "Acme Tea" does overlap a tea category.
    """

    names = _brand_tokens(brand)
    found: set[str] = set()
    for group in groups:
        for value in group:
            found.update(_overlap_tokens(value, names))
    return found


def _website_host(domain: str) -> str:
    text = str(domain or "").strip().lower()
    text = re.sub(r"^[a-z][a-z0-9+.-]*://", "", text)
    host = text.split("/")[0].split("?")[0].split("#")[0]
    if host.startswith("www."):
        host = host[4:]
    if host.count(".") < 1:
        return ""
    return host


def _link_host(url: str) -> str:
    text = str(url or "").strip()
    if not text.lower().startswith(("http://", "https://")):
        return ""
    return _website_host(text)


def _hosts_match(url: str, domain: str) -> bool:
    site = _website_host(domain)
    host = _link_host(url)
    if not site or not host:
        return False
    return host == site or host.endswith("." + site)


def _iter_links(value: Any) -> list[str]:
    links: list[str] = []
    if isinstance(value, str):
        if value.lower().startswith(("http://", "https://")):
            links.append(value)
        return links
    if isinstance(value, dict):
        for key in _LINK_KEYS:
            links.extend(_iter_links(value.get(key)))
        for key in _STORE_KEYS:
            links.extend(_iter_links(value.get(key)))
    elif isinstance(value, list):
        for item in value:
            links.extend(_iter_links(item))
    return links


def _category_text(item: dict[str, Any]) -> str:
    parts = [str(item.get("category") or "")]
    categories = item.get("categories")
    if isinstance(categories, str):
        parts.append(categories)
    elif isinstance(categories, list):
        for category in categories:
            if isinstance(category, str):
                parts.append(category)
            elif isinstance(category, dict):
                parts.append(str(category.get("name") or category.get("category") or category.get("title") or ""))
    return " ".join(part for part in parts if part.strip())


def _brand_field(item: dict[str, Any]) -> str:
    from outbound_amazon import _as_text, _first_present

    value, _path = _first_present(item, ("brand", "brand_name", "manufacturer"))
    return _identity(_as_text(value))


def _preferred_hit(hits: list[dict[str, Any]], *, evidence: set[str], brand: str) -> dict[str, Any]:
    """The corroborating row with the most category language, then the longer title."""

    def rank(hit: dict[str, Any]) -> tuple[int, int]:
        title = str(hit.get("title") or hit.get("name") or "")
        return (1 if _topic_overlaps(hit, evidence, brand) else 0, len(title))

    return max(hits, key=rank)


def _topic_overlaps(item: dict[str, Any], evidence: set[str], brand: str) -> bool:
    from outbound_amazon import _as_text, _first_present

    if not evidence:
        return False
    title = _as_text(_first_present(item, ("title", "name"))[0])
    listing = _overlap_tokens(f"{title} {_category_text(item)}", _brand_tokens(brand))
    return bool(listing & evidence)


def _is_corroborated(
    item: dict[str, Any],
    *,
    brand: str,
    domain: str,
    evidence: set[str],
) -> bool:
    """True when the listing is more than a shared name."""

    if any(_hosts_match(link, domain) for link in _iter_links(item)):
        return True
    field = _brand_field(item)
    if not field or not _brand_field_aligns([brand], field):
        return False
    return _topic_overlaps(item, evidence, brand)


def _is_name_hit(item: dict[str, Any], candidates: list[str], brand: str) -> bool:
    """True when the row shares the prospect's name and nothing more."""

    from outbound_amazon import _as_text, _first_present

    field = _brand_field(item)
    title = _fold_words(_as_text(_first_present(item, ("title", "name"))[0]))
    if field and _brand_field_aligns([brand], field):
        return True
    tokens = _fold_words(brand).split()
    # The first token of a longer name is only a partial match once it is
    # long enough to be its own brand. Exact equality is handled above.
    if field and len(tokens) > 1 and field == _identity(tokens[0]) and len(field) >= 4:
        return True
    for cand in candidates:
        cleaned = _fold_words(cand)
        cand_norm = _identity(cand)
        if field and cand_norm and field == cand_norm:
            return True
        if len(cand_norm) >= 4 and cleaned and (title == cleaned or title.startswith(cleaned + " ")):
            return True
    return False


def _price_label(value: Any) -> str:
    if isinstance(value, dict):
        raw = str(value.get("raw") or "").strip()
        if raw:
            return raw
        amount = value.get("value")
        if isinstance(amount, (int, float)):
            symbol = str(value.get("symbol") or "$")
            return f"{symbol}{float(amount):.2f}"
        return ""
    if isinstance(value, (int, float)):
        return f"${float(value):.2f}"
    return str(value or "").strip()


def _image_count(product: dict[str, Any], fallback_image: str) -> int | None:
    images = product.get("images")
    if isinstance(images, list):
        count = 0
        for image in images:
            if isinstance(image, str) and image.strip():
                count += 1
            elif isinstance(image, dict) and str(image.get("link") or image.get("url") or "").strip():
                count += 1
        if count:
            return count
    if isinstance(product.get("images_count"), int) and product["images_count"] > 0:
        return int(product["images_count"])
    if str((product.get("main_image") or {}).get("link") or fallback_image or "").strip():
        return 1
    return None


def _image_link(value: Any) -> str:
    """A product image URL from a Rainforest image field."""

    if isinstance(value, str) and value.strip().startswith(("http://", "https://")):
        return value.strip()
    if isinstance(value, dict):
        link = str(value.get("link") or value.get("url") or "").strip()
        if link.startswith(("http://", "https://")):
            return link
    return ""


def _listing_from_search(item: dict[str, Any]) -> dict[str, Any]:
    rating = item.get("rating")
    reviews = item.get("ratings_total")
    if reviews is None:
        reviews = item.get("reviews") or item.get("review_count")
    image_url = _image_link(item.get("image"))
    return {
        "asin": str(item.get("asin") or "").strip(),
        "title": str(item.get("title") or item.get("name") or "").strip(),
        "rating": float(rating) if isinstance(rating, (int, float)) else None,
        "review_count": int(reviews) if isinstance(reviews, int) else None,
        "price": _price_label(item.get("price")),
        "image_url": image_url,
        "image_count": 1 if image_url else None,
    }


def _enrich_listing(client: Any, item: dict[str, Any]) -> dict[str, Any]:
    listing = _listing_from_search(item)
    asin = listing["asin"]
    getter = getattr(client, "get_product", None)
    if not asin or getter is None:
        return listing
    try:
        payload = getter(asin)
    except Exception as exc:  # noqa: BLE001 — search facts still stand
        logger.info("Amazon product lookup failed for %s: %s", asin, exc)
        return listing
    product = {}
    if isinstance(payload, dict):
        inner = payload.get("product")
        product = inner if isinstance(inner, dict) else payload
    if not isinstance(product, dict):
        return listing
    title = str(product.get("title") or "").strip()
    if title:
        listing["title"] = title
    rating = product.get("rating")
    if isinstance(rating, (int, float)):
        listing["rating"] = float(rating)
    reviews = product.get("ratings_total")
    if isinstance(reviews, int):
        listing["review_count"] = reviews
    price = _price_label((product.get("buybox_winner") or {}).get("price") if isinstance(product.get("buybox_winner"), dict) else None)
    if not price:
        price = _price_label(product.get("price"))
    if price:
        listing["price"] = price
    images = _image_count(product, str(item.get("image") or ""))
    if images is not None:
        listing["image_count"] = images
    main = product.get("main_image") if isinstance(product.get("main_image"), dict) else {}
    image_url = _image_link(main) or _image_link((product.get("images") or [None])[0] if isinstance(product.get("images"), list) else None)
    if image_url:
        listing["image_url"] = image_url
    return listing


_ABSENCE_RE = re.compile(
    r"(?:"
    r"not an Amazon seller"
    r"|does not sell on Amazon"
    r"|do not sell on Amazon"
    r"|not on Amazon yet"
    r"|no Amazon listing"
    r"|is not on Amazon"
    r"|isn't on Amazon"
    r")",
    re.IGNORECASE,
)


def asserts_amazon_absence(text: str) -> bool:
    return bool(_ABSENCE_RE.search(text or ""))
