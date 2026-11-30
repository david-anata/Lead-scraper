"""Competitor and keyword evidence from sources this repo already uses.

Rainforest search is the automated source behind Digital Shelf decks. This
module does not add a vendor, a credential, or a fabricated search volume.
When the key is missing or the search returns nothing, the caller gets an
empty result and the content gate holds the deck.
"""

from __future__ import annotations

from dataclasses import dataclass

from sales_support_agent.services.helium10 import XrayProduct


@dataclass(frozen=True)
class LaunchMarket:
    """Named competitors and the search phrase used to find them."""

    query: str
    competitors: tuple[XrayProduct, ...] = ()
    keywords: tuple[str, ...] = ()
    source: str = ""


def lookup_launch_market(query: str, *, brand: str = "", client=None) -> LaunchMarket:
    """Search the existing Rainforest client. Empty when it cannot run."""

    phrase = " ".join(str(query or "").split()).strip()
    if not phrase:
        return LaunchMarket(query="")
    rainforest = client
    if rainforest is None:
        from sales_support_agent.services.rainforest import RainforestClient

        rainforest = RainforestClient()
    if not str(getattr(rainforest, "api_key", "") or "").strip():
        return LaunchMarket(query=phrase)
    try:
        payload = rainforest.search(phrase)
    except Exception:
        return LaunchMarket(query=phrase)
    brand_key = "".join(character for character in brand.casefold() if character.isalnum())
    competitors: list[XrayProduct] = []
    seen: set[str] = set()
    for item in payload.get("search_results") or []:
        if not isinstance(item, dict):
            continue
        asin = str(item.get("asin") or "").strip()
        title = " ".join(str(item.get("title") or "").split()).strip()
        if not asin or not title or asin in seen:
            continue
        item_brand = " ".join(str(item.get("brand") or "").split()).strip()
        item_key = "".join(character for character in item_brand.casefold() if character.isalnum())
        if brand_key and item_key and item_key == brand_key:
            continue
        seen.add(asin)
        price_obj = item.get("price") if isinstance(item.get("price"), dict) else {}
        price_value = price_obj.get("value")
        try:
            price = float(price_value) if price_value is not None else None
        except (TypeError, ValueError):
            price = None
        symbol = str(price_obj.get("symbol") or "$")
        image = str(item.get("image") or "").strip()
        rating = item.get("rating")
        ratings_total = item.get("ratings_total")
        competitors.append(
            XrayProduct(
                display_order=len(competitors) + 1,
                title=title,
                asin=asin,
                url=str(item.get("link") or f"https://www.amazon.com/dp/{asin}"),
                image_url=image,
                brand=item_brand,
                price=price,
                price_label=f"{symbol}{price:.2f}" if price else "",
                revenue=None,
                revenue_label="",
                units_sold=None,
                units_label="",
                bsr=None,
                bsr_label="",
                rating=float(rating) if isinstance(rating, (int, float)) else None,
                rating_label=f"{float(rating):.1f}" if isinstance(rating, (int, float)) else "",
                review_count=int(ratings_total) if isinstance(ratings_total, int) else None,
                category="",
                seller_country="",
                size_tier="",
                fulfillment="",
                dimensions="",
                weight="",
            )
        )
        if len(competitors) >= 8:
            break
    keywords = (phrase,) if competitors else ()
    return LaunchMarket(
        query=phrase,
        competitors=tuple(competitors),
        keywords=keywords,
        source="rainforest_search" if competitors else "",
    )
