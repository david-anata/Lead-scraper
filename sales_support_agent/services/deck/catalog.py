"""Named products from a brand's own public site.

The homepage title is not a product. This module reads the public catalog
(Shopify products.json, the WooCommerce store API, then product pages linked
from the homepage or a category page) and returns names, images, and prices
only when the page itself shows them.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from html import unescape
from typing import Any, Callable
from urllib.parse import urljoin, urlparse

from sales_support_agent.services.public_url_guard import public_http_url

Fetch = Callable[[str], tuple[int, str, str]]

_PRODUCT_CAP = 10
_PAGE_CAP = 24
_CATEGORY_CAP = 6
_SKIP_NAMES = frozenset(
    {
        "home",
        "shop",
        "store",
        "cart",
        "account",
        "login",
        "contact",
        "about",
        "search",
        "products",
        "product",
        "catalog",
        "collections",
    }
)
_PRODUCT_PATH_RE = re.compile(
    r"/(?:products|product)/[a-z0-9][a-z0-9\-_%]+/?(?:$|[?#])",
    re.IGNORECASE,
)
_CATEGORY_PATH_RE = re.compile(
    r"/(?:product-category|collections|product-categories)/[a-z0-9][a-z0-9\-_%/]+/?(?:$|[?#])",
    re.IGNORECASE,
)
_HREF_RE = re.compile(r"""href\s*=\s*["']([^"'#]+)["']""", re.IGNORECASE)
_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_STYLE_OR_SCRIPT_RE = re.compile(
    r"(<style\b[^>]*>.*?</style>|<script\b[^>]*>.*?</script>)",
    re.IGNORECASE | re.DOTALL,
)
_CANONICAL_RE = re.compile(
    r"""<link[^>]+rel=["']canonical["'][^>]*>""",
    re.IGNORECASE,
)
_HREF_ATTR_RE = re.compile(r"""href\s*=\s*["']([^"']+)["']""", re.IGNORECASE)
_YEAR_RE = re.compile(r"\b(?:since|founded|established|est\.?)\s+((?:18|19|20)\d{2})\b", re.IGNORECASE)
_PATENT_RE = re.compile(r"\bpatents?\b", re.IGNORECASE)
_SELF_INSTALL_RE = re.compile(
    r"self[-\s]?install|plug[\s\-’']?n[\s\-]?play|plug-and-play|plug and play",
    re.IGNORECASE,
)
_PATENTED_RE = re.compile(r"\bpatented\b", re.IGNORECASE)
_INSTALL_DOWN_RE = re.compile(
    r"installation required|professional(?:ly)? install|on-site installation|installation time|"
    r"covert installation|hard[-\s]?wired|call for quote|request a quote|contact for pricing",
    re.IGNORECASE,
)
_SUBSCRIPTION_RE = re.compile(
    r"\b(?:subscription|monthly service|service contract|per month)\b",
    re.IGNORECASE,
)
_REDIRECT_STATUS = {301, 302, 303, 307, 308}


@dataclass(frozen=True)
class CatalogProduct:
    """One product the brand publishes on its own site."""

    name: str
    url: str
    image_url: str = ""
    price: str = ""
    description: str = ""
    signal_text: str = ""
    readiness: int = 0
    channel: str = ""
    reasons: str = ""
    vendor: str = ""

    def as_dict(self) -> dict[str, str]:
        payload = asdict(self)
        payload.pop("signal_text", None)
        return {key: str(value) for key, value in payload.items()}


def named_product_title(title: str, *, brand: str = "") -> bool:
    """True when a title names a product rather than a homepage or the brand alone."""

    cleaned = _WS_RE.sub(" ", str(title or "")).strip()
    if len(cleaned) < 3:
        return False
    lowered = cleaned.casefold()
    if lowered in _SKIP_NAMES:
        return False
    brand_token = _WS_RE.sub(" ", str(brand or "")).strip().casefold()
    if brand_token and lowered == brand_token:
        return False
    first = lowered.split(" - ", 1)[0].split(" | ", 1)[0].strip()
    if first in _SKIP_NAMES:
        return False
    return True


def complete_sentences(text: str, *, limit: int = 480) -> str:
    """Keep whole sentences and drop a truncated tail such as '[...]'."""

    cleaned = re.sub(r"\s*\[(?:\.\.\.|…|\u2026)\]\s*", " ", str(text or ""))
    cleaned = cleaned.replace("\u2026", " ")
    cleaned = _WS_RE.sub(" ", cleaned).strip()
    if not cleaned:
        return ""
    window = cleaned[:limit]
    ends = [match.end() for match in re.finditer(r"[.!?]", window)]
    if ends:
        return window[: ends[-1]].strip()
    space = window.rfind(" ")
    if space > 20:
        return window[:space].strip()
    return window.strip()


def score_amazon_readiness(name: str, description: str, price: str, *, signal_text: str = "") -> tuple[int, str, str]:
    """Rank a catalog item for a self-serve marketplace launch.

    A stated list price and self-install language rank up. Professional
    installation, quote-only language, and a subscription rank down. The
    phrases are generic. Nothing here names a brand or a product.
    """

    blob = " ".join(part for part in (name, description, signal_text) if part)
    score = 0
    reasons: list[str] = []
    if str(price or "").strip():
        score += 2
        reasons.append("list price")
    if _SELF_INSTALL_RE.search(blob):
        score += 3
        reasons.append("self-install")
    if _PATENTED_RE.search(blob):
        score += 1
        reasons.append("patent")
    installed = bool(_INSTALL_DOWN_RE.search(blob))
    subscription = bool(_SUBSCRIPTION_RE.search(blob))
    if installed:
        score -= 4
        reasons.append("installed or quote")
    if subscription:
        score -= 3
        reasons.append("subscription")
    channel = "dealer channel" if installed or subscription else ""
    return score, channel, ", ".join(reasons)


def rank_catalog(products: tuple[CatalogProduct, ...] | list[CatalogProduct]) -> tuple[CatalogProduct, ...]:
    """Highest marketplace-readiness first. Dealer-channel items stay behind."""

    from dataclasses import replace

    scored: list[CatalogProduct] = []
    for product in products:
        readiness, channel, reasons = score_amazon_readiness(
            product.name,
            product.description,
            product.price,
            signal_text=product.signal_text,
        )
        scored.append(replace(product, readiness=readiness, channel=channel, reasons=reasons))
    scored.sort(
        key=lambda item: (
            bool(item.channel),
            -item.readiness,
            -len(item.signal_text or item.description or ""),
            item.name.casefold(),
        )
    )
    return tuple(scored)


_GENERIC_TITLE_WORDS = frozenset(
    {
        "access",
        "alarm",
        "alarms",
        "battery",
        "bolt",
        "box",
        "brass",
        "bulkhead",
        "cargo",
        "case",
        "control",
        "digital",
        "door",
        "drop",
        "duty",
        "enclosure",
        "light",
        "lock",
        "locks",
        "lok",
        "magnetic",
        "padlock",
        "padlocks",
        "protector",
        "rotary",
        "rugged",
        "safe",
        "safes",
        "seal",
        "seals",
        "sensor",
        "sensors",
        "solar",
        "steel",
        "system",
        "systems",
        "tracker",
        "trackers",
        "trailer",
        "truck",
        "van",
        "vehicle",
        "weather",
        "weatherproof",
    }
)


def _brand_tokens(value: str) -> set[str]:
    return {token for token in re.findall(r"[a-z0-9]+", str(value or "").casefold()) if len(token) > 2}


def is_third_party_product(name: str, vendor: str = "", *, client_brand: str = "") -> bool:
    """True when the vendor or the title names a brand other than the client.

    A hyphenated product line and a generic product word stay. A leading
    alphabetic brand that is not the client's brand is left out.
    """

    client = _brand_tokens(client_brand)
    vendor_tokens = _brand_tokens(vendor)
    if vendor_tokens and client and not (vendor_tokens & client):
        return True
    words = [word.strip("®™.,") for word in str(name or "").split() if word.strip("®™.,")]
    if not words:
        return False
    word = words[0]
    token = word.casefold()
    if token in client or "-" in word or "–" in word or any(char.isdigit() for char in word):
        return False
    if len(token) < 4 or token in _GENERIC_TITLE_WORDS:
        return False
    letters = "".join(char for char in word if char.isalpha())
    if letters.isupper():
        return False
    return bool(word[:1].isupper() and not word[1:].isupper())


def without_third_party_products(products: tuple[Any, ...] | list[Any], client_brand: str) -> tuple[Any, ...]:
    """Drop catalog rows whose vendor or title brand is not the client."""

    kept = []
    for product in products:
        if isinstance(product, dict):
            name = str(product.get("name") or "")
            vendor = str(product.get("vendor") or "")
        else:
            name = str(getattr(product, "name", "") or "")
            vendor = str(getattr(product, "vendor", "") or "")
        if is_third_party_product(name, vendor, client_brand=client_brand):
            continue
        kept.append(product)
    return tuple(kept)


def brand_strengths(*, description: str, products: tuple[Any, ...] | list[Any]) -> list[str]:
    """Strengths a prospect can check on the site: age, patents, catalog breadth."""

    text = str(description or "")
    found: list[str] = []
    year = _YEAR_RE.search(text)
    if year:
        found.append(f"The brand has operated since {year.group(1)}.")
    if _PATENT_RE.search(text):
        found.append("The site cites patent protection.")
    names = []
    for product in products:
        if isinstance(product, dict):
            name = str(product.get("name") or "").strip()
        else:
            name = str(getattr(product, "name", "") or "").strip()
        if name:
            names.append(name)
    if len(names) >= 2:
        found.append(f"The public catalog names {len(names)} products.")
    return found


def resolve_public_site(website_url: str, *, fetch: Fetch | None = None) -> str:
    """Final public URL after redirects, preferring the page canonical link.

    A host that does not resolve returns an empty string so the deck does
    not cite it. A custom fetch is trusted for tests that use reserved hosts.
    """

    trust = fetch is not None
    getter = fetch or _redirect_fetch
    current = _absolute(website_url, trust_host=trust)
    if not current:
        return ""
    seen: set[str] = set()
    for _ in range(_CATEGORY_CAP):
        if current in seen:
            break
        seen.add(current)
        result = getter(current if current.endswith("/") or "/" in urlparse(current).path else current)
        status = int(result[0] or 0)
        body = str(result[2] if len(result) > 2 else "")
        location = str(result[3] if len(result) > 3 else "")
        if status in _REDIRECT_STATUS and location:
            nxt = _absolute(urljoin(current, location), trust_host=trust)
            if not nxt:
                return ""
            current = nxt
            continue
        if status != 200 or not body:
            return ""
        canonical = _canonical_link(body, current, trust_host=trust)
        return canonical or current
    return ""


def apply_catalog_to_hero(hero: Any, products: tuple[CatalogProduct, ...] | list[CatalogProduct]) -> Any:
    """Prefer the requested product page, otherwise the highest-ranked launch lead."""

    from dataclasses import replace

    if not products:
        return hero
    first = _launch_product(hero, products)
    title = str(getattr(hero, "title", "") or "")
    image = str(getattr(hero, "image_url", "") or "") if getattr(hero, "image_supported", False) else ""
    if first.image_url:
        image = first.image_url
    price = str(getattr(hero, "price", "") or "") if getattr(hero, "price_supported", False) else ""
    if first.price:
        price = first.price
    description = str(getattr(hero, "description", "") or "") or first.description
    if not title and first.name:
        title = first.name
    return replace(
        hero,
        title=title,
        image_url=image,
        price=price,
        description=description,
        source_url=first.url or str(getattr(hero, "source_url", "") or ""),
        image_supported=bool(image),
        price_supported=bool(price),
    )


def gather_catalog(website_url: str, *, fetch: Fetch | None = None, limit: int = _PRODUCT_CAP) -> tuple[CatalogProduct, ...]:
    """Return named products from the public site, or an empty tuple."""

    origin = _origin(website_url, trust_host=fetch is not None)
    if not origin:
        return ()
    getter = fetch or _http_fetch
    products = _from_shopify(origin, getter)
    if not products:
        products = _from_woocommerce(origin, getter)
    if not products:
        products = _from_html(origin, website_url, getter, limit=limit)
    unique: list[CatalogProduct] = []
    seen: set[str] = set()
    for product in products:
        key = product.name.casefold()
        if not named_product_title(product.name) or key in seen:
            continue
        seen.add(key)
        unique.append(product)
    return _diverse(rank_catalog(unique), max(limit, 0))


def _origin(website_url: str, *, trust_host: bool = False) -> str:
    if trust_host:
        candidate = website_url if "://" in str(website_url or "") else f"https://{website_url}"
        parsed = urlparse(candidate)
        if parsed.scheme in {"http", "https"} and parsed.netloc:
            return f"{parsed.scheme}://{parsed.netloc}"
        return ""
    safe = public_http_url(website_url)
    if not safe:
        return ""
    parsed = urlparse(safe)
    if not parsed.scheme or not parsed.netloc:
        return ""
    return f"{parsed.scheme}://{parsed.netloc}"


def _http_fetch(url: str) -> tuple[int, str, str]:
    safe = public_http_url(url)
    if not safe:
        return 0, "", ""
    try:
        import requests

        response = requests.get(
            safe,
            timeout=8,
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; AnataDeckCatalog/1.0)",
                "Accept": "application/json, text/html;q=0.9",
            },
            allow_redirects=False,
        )
    except Exception:
        return 0, "", ""
    body = response.text or ""
    if len(body) > 1_500_000:
        body = body[:1_500_000]
    return response.status_code, str(response.headers.get("content-type") or ""), body


def _json_body(status: int, content_type: str, body: str):
    if status != 200 or not body:
        return None
    if "json" not in content_type.lower() and not body.lstrip().startswith(("{", "[")):
        return None
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        return None


def _from_shopify(origin: str, fetch: Fetch) -> list[CatalogProduct]:
    payload = _json_body(*fetch(f"{origin}/products.json?limit={_PRODUCT_CAP}"))
    products = payload.get("products") if isinstance(payload, dict) else None
    if not isinstance(products, list):
        return []
    found: list[CatalogProduct] = []
    for product in products:
        if not isinstance(product, dict):
            continue
        name = _clean(str(product.get("title") or ""))
        handle = str(product.get("handle") or "").strip()
        images = product.get("images") if isinstance(product.get("images"), list) else []
        image = ""
        if images and isinstance(images[0], dict):
            image = str(images[0].get("src") or "").strip()
        variants = product.get("variants") if isinstance(product.get("variants"), list) else []
        price = ""
        if variants and isinstance(variants[0], dict):
            price = _money(str(variants[0].get("price") or ""))
        description = _clean(re.sub(r"<[^>]+>", " ", str(product.get("body_html") or "")))[:1500]
        url = f"{origin}/products/{handle}" if handle else origin
        vendor = _clean(str(product.get("vendor") or ""))
        if name:
            found.append(
                CatalogProduct(
                    name=name,
                    url=url,
                    image_url=image,
                    price=price,
                    description=description[:240],
                    signal_text=description,
                    vendor=vendor,
                )
            )
    return found


def _from_woocommerce(origin: str, fetch: Fetch) -> list[CatalogProduct]:
    found: list[CatalogProduct] = []
    for page in range(1, 4):
        payload = _json_body(*fetch(f"{origin}/wp-json/wc/store/v1/products?per_page=20&page={page}"))
        if not isinstance(payload, list) or not payload:
            break
        found.extend(_woo_products(origin, payload))
    return found


def _woo_products(origin: str, payload: list) -> list[CatalogProduct]:
    found: list[CatalogProduct] = []
    for product in payload:
        if not isinstance(product, dict):
            continue
        name = _clean(str(product.get("name") or ""))
        images = product.get("images") if isinstance(product.get("images"), list) else []
        image = ""
        if images and isinstance(images[0], dict):
            image = str(images[0].get("src") or images[0].get("thumbnail") or "").strip()
        prices = product.get("prices") if isinstance(product.get("prices"), dict) else {}
        price = _woo_price(prices)
        description = _clean(str(product.get("short_description") or product.get("description") or ""))[:1500]
        url = str(product.get("permalink") or "").strip() or origin
        brands = product.get("brands") if isinstance(product.get("brands"), list) else []
        vendor = ""
        if brands and isinstance(brands[0], dict):
            vendor = _clean(str(brands[0].get("name") or ""))
        vendor = vendor or _clean(str(product.get("vendor") or ""))
        if name:
            found.append(
                CatalogProduct(
                    name=name,
                    url=url,
                    image_url=image,
                    price=price,
                    description=description[:240],
                    signal_text=description,
                    vendor=vendor,
                )
            )
    return found


def _from_html(origin: str, website_url: str, fetch: Fetch, *, limit: int) -> list[CatalogProduct]:
    status, _content_type, homepage = fetch(website_url if website_url.startswith("http") else origin)
    if status != 200 or not homepage:
        status, _content_type, homepage = fetch(origin + "/")
    if status != 200 or not homepage:
        return []
    pages = [homepage]
    product_urls = _same_site_links(homepage, origin, _PRODUCT_PATH_RE)
    for category_url in _same_site_links(homepage, origin, _CATEGORY_PATH_RE)[:_CATEGORY_CAP]:
        cat_status, _cat_type, category_html = fetch(category_url)
        if cat_status != 200 or not category_html:
            continue
        pages.append(category_html)
        for link in _same_site_links(category_html, origin, _PRODUCT_PATH_RE):
            if link not in product_urls:
                product_urls.append(link)
    cards: list[CatalogProduct] = []
    for page in pages:
        cards.extend(_cards_from_html(page, origin))
    if cards:
        chosen = list(_diverse(rank_catalog(cards), max(limit, 0)))
        upgraded: list[CatalogProduct] = []
        for card in chosen:
            page_status, _page_type, page = fetch(card.url)
            parsed = _product_from_html(page, card.url) if page_status == 200 and page else None
            if parsed is None:
                upgraded.append(card)
                continue
            from dataclasses import replace

            upgraded.append(
                replace(
                    parsed,
                    image_url=parsed.image_url or card.image_url,
                    price=parsed.price or card.price,
                    description=parsed.description or card.description,
                    signal_text=" ".join(part for part in (parsed.signal_text, card.signal_text) if part)[:4000],
                )
            )
        return upgraded
    found: list[CatalogProduct] = []
    for product_url in product_urls[:_PAGE_CAP]:
        page_status, _page_type, page = fetch(product_url)
        if page_status != 200 or not page:
            continue
        parsed = _product_from_html(page, product_url)
        if parsed is not None:
            found.append(parsed)
        if len(found) >= limit:
            break
    return found


def _cards_from_html(page: str, origin: str) -> list[CatalogProduct]:
    """Product tiles on a listing page: a product link, a heading, and nearby copy."""

    found: list[CatalogProduct] = []
    seen: set[str] = set()
    for match in _HREF_RE.finditer(page or ""):
        absolute = urljoin(origin + "/", unescape(match.group(1)).strip())
        parsed = urlparse(absolute)
        if parsed.netloc.casefold() != urlparse(origin).netloc.casefold():
            continue
        if not _PRODUCT_PATH_RE.search(parsed.path or ""):
            continue
        url = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
        if url in seen:
            continue
        window = page[match.start() : match.start() + 1800]
        name = ""
        label = re.search(r'aria-label=["\']([^"\']+)["\']', window, re.IGNORECASE)
        heading = re.search(r"<h[1-3][^>]*>(.*?)</h[1-3]>", window, re.IGNORECASE | re.DOTALL)
        if heading:
            name = _clean(heading.group(1))
        elif label:
            name = _clean(label.group(1))
        if not named_product_title(name):
            continue
        paragraph = re.search(r"<p\b[^>]*>(.*?)</p>", window, re.IGNORECASE | re.DOTALL)
        excerpt = _clean(paragraph.group(1)) if paragraph else ""
        image = ""
        image_match = re.search(r'<img[^>]+src=["\']([^"\']+)["\']', window, re.IGNORECASE)
        if image_match:
            image = urljoin(origin + "/", unescape(image_match.group(1)).strip())
        seen.add(url)
        found.append(
            CatalogProduct(
                name=name,
                url=url,
                image_url=image,
                description=excerpt[:240],
                signal_text=excerpt,
            )
        )
    return found


def _name_tokens(name: str) -> list[str]:
    return [token for token in re.findall(r"[a-z0-9]+", name.casefold()) if len(token) > 2]


def _family(name: str, *, skip: set[str] | None = None) -> str:
    tokens = _name_tokens(name)
    ignored = skip or set()
    for token in tokens:
        if token not in ignored:
            return token
    return tokens[0] if tokens else name.casefold()


def _diverse(products: tuple[CatalogProduct, ...] | list[CatalogProduct], limit: int) -> tuple[CatalogProduct, ...]:
    """Keep the readiness order, with one item from each product-name family.

    A first token shared by several names is the brand, not the family.
    Dealer-channel items fill a slot only after the other products.
    """

    if limit <= 0:
        return ()
    from collections import Counter

    first_tokens = Counter(tokens[0] for product in products if (tokens := _name_tokens(product.name)))
    brand_tokens = {token for token, count in first_tokens.items() if count >= 3}
    primary = [item for item in products if not item.channel]
    dealers = [item for item in products if item.channel]
    chosen: list[CatalogProduct] = []
    used: dict[str, int] = {}
    overflow: list[CatalogProduct] = []
    for product in primary:
        family = _family(product.name, skip=brand_tokens)
        if used.get(family, 0) >= 1:
            overflow.append(product)
            continue
        chosen.append(product)
        used[family] = used.get(family, 0) + 1
        if len(chosen) >= limit:
            return tuple(chosen)
    for product in overflow + dealers:
        chosen.append(product)
        if len(chosen) >= limit:
            break
    return tuple(chosen)


def _same_site_links(html: str, origin: str, pattern: re.Pattern[str]) -> list[str]:
    host = urlparse(origin).netloc.casefold()
    found: list[str] = []
    seen: set[str] = set()
    for match in _HREF_RE.finditer(html or ""):
        absolute = urljoin(origin + "/", unescape(match.group(1)).strip())
        parsed = urlparse(absolute)
        if parsed.netloc.casefold() != host:
            continue
        if not pattern.search(parsed.path or ""):
            continue
        cleaned = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
        if cleaned in seen:
            continue
        seen.add(cleaned)
        found.append(cleaned)
    return found


def _product_from_html(page: str, url: str) -> CatalogProduct | None:
    for block in re.findall(
        r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
        page,
        flags=re.IGNORECASE | re.DOTALL,
    ):
        try:
            payload = json.loads(block)
        except json.JSONDecodeError:
            continue
        product = _find_product_node(payload)
        if product is None:
            continue
        name = _clean(str(product.get("name") or ""))
        image = _jsonld_image(product.get("image"))
        price = _jsonld_price(product.get("offers"))
        description = _clean(str(product.get("description") or ""))[:240]
        signal = _visible_text(page)
        if name:
            return CatalogProduct(
                name=name,
                url=url,
                image_url=image,
                price=price,
                description=description or signal[:240],
                signal_text=signal,
            )
    return None


def _find_product_node(payload) -> dict | None:
    if isinstance(payload, list):
        for item in payload:
            found = _find_product_node(item)
            if found:
                return found
        return None
    if not isinstance(payload, dict):
        return None
    kind = payload.get("@type") or ""
    kinds = kind if isinstance(kind, list) else [kind]
    if any(str(item).casefold().endswith("product") and "offer" not in str(item).casefold() for item in kinds):
        return payload
    graph = payload.get("@graph")
    if isinstance(graph, list):
        return _find_product_node(graph)
    return None


def _jsonld_image(value) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, list):
        for item in value:
            found = _jsonld_image(item)
            if found:
                return found
        return ""
    if isinstance(value, dict):
        return str(value.get("url") or value.get("contentUrl") or "").strip()
    return ""


def _jsonld_price(offers) -> str:
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    if not isinstance(offers, dict):
        return ""
    return _money(str(offers.get("price") or ""), symbol=str(offers.get("priceCurrency") or ""))


def _woo_price(prices: dict) -> str:
    raw = str(prices.get("price") or "").strip()
    if not raw.isdigit():
        return ""
    minor = int(prices.get("currency_minor_unit") or 2)
    amount = int(raw) / (10 ** minor)
    if amount <= 0:
        return ""
    prefix = str(prices.get("currency_prefix") or "$")
    return f"{prefix}{amount:,.2f}"


def _money(raw: str, *, symbol: str = "") -> str:
    cleaned = str(raw or "").strip()
    if not cleaned:
        return ""
    if cleaned.startswith("$"):
        return cleaned
    if re.fullmatch(r"\d+(?:\.\d{1,2})?", cleaned):
        if symbol and symbol not in {"USD", "usd"}:
            return ""
        return f"${float(cleaned):,.2f}"
    return ""


def _clean(value: str) -> str:
    text = unescape(_TAG_RE.sub(" ", str(value or "")))
    return _WS_RE.sub(" ", text).strip()


def _visible_text(page: str) -> str:
    stripped = _STYLE_OR_SCRIPT_RE.sub(" ", page or "")
    return _clean(stripped)[:4000]


def _absolute(website_url: str, *, trust_host: bool) -> str:
    candidate = str(website_url or "").strip()
    if not candidate:
        return ""
    if "://" not in candidate:
        candidate = f"https://{candidate}"
    parsed = urlparse(candidate)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return ""
    if trust_host:
        return parsed.geturl()
    return public_http_url(parsed.geturl())


def _canonical_link(page: str, base: str, *, trust_host: bool) -> str:
    tag = _CANONICAL_RE.search(page or "")
    if tag is None:
        return ""
    href = _HREF_ATTR_RE.search(tag.group(0))
    if href is None:
        return ""
    return _absolute(urljoin(base, unescape(href.group(1)).strip()), trust_host=trust_host)


def _launch_product(hero: Any, products: tuple[CatalogProduct, ...] | list[CatalogProduct]) -> CatalogProduct:
    source = str(getattr(hero, "source_url", "") or "")
    path = urlparse(source).path.rstrip("/").casefold()
    if _PRODUCT_PATH_RE.search(path or ""):
        for product in products:
            if urlparse(product.url).path.rstrip("/").casefold() == path:
                return product
    return products[0]


def _redirect_fetch(url: str) -> tuple[int, str, str, str]:
    safe = public_http_url(url)
    if not safe:
        return 0, "", "", ""
    try:
        import requests

        response = requests.get(
            safe,
            timeout=8,
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; AnataDeckCatalog/1.0)",
                "Accept": "text/html,application/json;q=0.9",
            },
            allow_redirects=False,
        )
    except Exception:
        return 0, "", "", ""
    body = response.text or ""
    if len(body) > 1_500_000:
        body = body[:1_500_000]
    location = str(response.headers.get("Location") or "")
    if response.status_code in _REDIRECT_STATUS:
        body = ""
    return response.status_code, str(response.headers.get("content-type") or ""), body, location
