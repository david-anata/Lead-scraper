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

_PRODUCT_CAP = 8
_PAGE_CAP = 6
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


@dataclass(frozen=True)
class CatalogProduct:
    """One product the brand publishes on its own site."""

    name: str
    url: str
    image_url: str = ""
    price: str = ""
    description: str = ""

    def as_dict(self) -> dict[str, str]:
        return asdict(self)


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


def apply_catalog_to_hero(hero: Any, products: tuple[CatalogProduct, ...] | list[CatalogProduct]) -> Any:
    """Prefer a named product page over a homepage title, logo, or missing price."""

    from dataclasses import replace

    if not products:
        return hero
    first = products[0]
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
        if len(unique) >= limit:
            break
    return tuple(unique)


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
        description = _clean(re.sub(r"<[^>]+>", " ", str(product.get("body_html") or "")))[:240]
        url = f"{origin}/products/{handle}" if handle else origin
        if name:
            found.append(CatalogProduct(name=name, url=url, image_url=image, price=price, description=description))
    return found


def _from_woocommerce(origin: str, fetch: Fetch) -> list[CatalogProduct]:
    payload = _json_body(*fetch(f"{origin}/wp-json/wc/store/v1/products?per_page={_PRODUCT_CAP}"))
    if not isinstance(payload, list):
        return []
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
        description = _clean(str(product.get("short_description") or product.get("description") or ""))[:240]
        url = str(product.get("permalink") or "").strip() or origin
        if name:
            found.append(CatalogProduct(name=name, url=url, image_url=image, price=price, description=description))
    return found


def _from_html(origin: str, website_url: str, fetch: Fetch, *, limit: int) -> list[CatalogProduct]:
    status, _content_type, homepage = fetch(website_url if website_url.startswith("http") else origin)
    if status != 200 or not homepage:
        status, _content_type, homepage = fetch(origin + "/")
    if status != 200 or not homepage:
        return []
    product_urls = _same_site_links(homepage, origin, _PRODUCT_PATH_RE)
    if len(product_urls) < 2:
        for category_url in _same_site_links(homepage, origin, _CATEGORY_PATH_RE)[:4]:
            cat_status, _cat_type, category_html = fetch(category_url)
            if cat_status != 200:
                continue
            for link in _same_site_links(category_html, origin, _PRODUCT_PATH_RE):
                if link not in product_urls:
                    product_urls.append(link)
            if len(product_urls) >= limit:
                break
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
        if name:
            return CatalogProduct(name=name, url=url, image_url=image, price=price, description=description)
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
