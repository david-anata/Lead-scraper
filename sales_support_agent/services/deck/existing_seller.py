"""Existing-seller copy for a prospect deck.

Used when Amazon search confirms the brand already sells there. The sections
are growth on the matched listings: which ASINs to focus on, rating and
review position, image work on those listings, and ads for the catalog that
is already selling. They do not describe a launch, an entry, or a page that
still has to be created.

The listing roster is rendered by ``catalog_html`` and nowhere else.
"""

from __future__ import annotations

import html
from typing import Any


REVIEW_GROWTH_BELOW = 25
WEAK_RATING_AT = 4.0


def needs_review_growth(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> bool:
    """True when the focus listing is too thin to call an established catalog."""

    focus = focus_listing(listings)
    reviews = (focus or {}).get("review_count")
    return isinstance(reviews, int) and reviews < REVIEW_GROWTH_BELOW


def summary_text(brand: str, *, review_growth: bool = False) -> str:
    """Executive summary. Does not repeat "already sells on Amazon"."""

    name = (brand or "This brand").strip() or "This brand"
    if review_growth:
        return (
            f"The plan for {name} starts with review growth on the live listings. "
            "The focus listing does not yet have the review base to treat as established. "
            "The work is rating and review position, image slots on those ASINs, "
            "and conversion tracking once Seller Central is connected."
        )
    return (
        f"The plan for {name} is growth on the live catalog: which ASINs to focus on, "
        "where the rating and review count stand, listing and image improvements on those listings, "
        "and ads once search data is connected for the catalog that is already selling. "
        "Anata's software tracks conversion on each ASIN once Seller Central is connected."
    )


def _rows(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> list[dict[str, Any]]:
    return [
        item
        for item in listings or ()
        if isinstance(item, dict) and (str(item.get("asin") or "").strip() or str(item.get("title") or "").strip())
    ]


def focus_listing(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> dict[str, Any] | None:
    """The ASIN with the strongest review base, then the highest rating."""

    rows = _rows(listings)
    if not rows:
        return None

    def sort_key(item: dict[str, Any]) -> tuple[int, float]:
        reviews = item.get("review_count")
        rating = item.get("rating")
        return (
            int(reviews) if isinstance(reviews, int) else -1,
            float(rating) if isinstance(rating, (int, float)) else -1.0,
        )

    return max(rows, key=sort_key)


def _count_label(count: int, singular: str) -> str:
    word = singular if int(count) == 1 else f"{singular}s"
    return f"{int(count):,} {word}"


def listing_line(item: dict[str, Any]) -> str:
    """One listing, once: title, ASIN, rating, reviews, price, image count."""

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
        parts.append(_count_label(reviews, "review"))
    price = str(item.get("price") or "").strip()
    if price:
        parts.append(price)
    images = item.get("image_count")
    if isinstance(images, int):
        parts.append(_count_label(images, "image"))
    return ", ".join(parts)


def catalog_html(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> str:
    """The only listing summary in the deck, plus rating and review position."""

    rows = _rows(listings)[:4]
    if not rows:
        return (
            "<p>Amazon confirmed a live listing. Connecting Seller Central names the ASIN to focus on.</p>"
        )
    focus = focus_listing(rows) or rows[0]
    focus_asin = str(focus.get("asin") or "").strip()
    items = "".join(f"<li>{html.escape(listing_line(item))}</li>" for item in rows if listing_line(item))
    positions: list[str] = []
    for item in rows:
        asin = str(item.get("asin") or "").strip() or "This listing"
        rating = item.get("rating")
        reviews = item.get("review_count")
        if isinstance(rating, (int, float)) and isinstance(reviews, int):
            positions.append(f"{asin} is at {float(rating):.1f} stars from {_count_label(reviews, 'review')}.")
        elif isinstance(rating, (int, float)):
            positions.append(f"{asin} is at {float(rating):.1f} stars.")
        elif isinstance(reviews, int):
            positions.append(f"{asin} has {_count_label(reviews, 'review')}.")
    reviews = focus.get("review_count")
    rating = focus.get("rating")
    thin = isinstance(reviews, int) and reviews < REVIEW_GROWTH_BELOW
    weak = isinstance(rating, (int, float)) and float(rating) <= WEAK_RATING_AT
    if thin and focus_asin:
        lead = (
            f"{focus_asin} has {_count_label(reviews, 'review')}. "
            "The next work is review growth on this listing."
        )
        if weak:
            lead += (
                f" {focus_asin} is at {float(rating):.1f} stars, "
                "a weak spot to fix before adding traffic."
            )
    elif focus_asin:
        lead = f"Focus on {focus_asin} first. It has the strongest review base in the matched catalog."
    else:
        lead = "Focus on the listing with the strongest review base in the matched catalog."
    position_html = f"<p>{html.escape(' '.join(positions))}</p>" if positions else ""
    return f"<p>{html.escape(lead)}</p><ul class=\"cklist\">{items}</ul>{position_html}"


def ads_html(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> str:
    """Ads for an existing catalog, and how the software tracks conversion."""

    focus = focus_listing(listings)
    asin = str((focus or {}).get("asin") or "").strip()
    target = f"ASIN {asin}" if asin else "the focus ASIN"
    return (
        "<ul class=\"cklist\">"
        "<li><strong>Catalog structure.</strong> Sponsored Products sit on the ASINs that are already selling. "
        f"Exact match and product targeting start on {html.escape(target)}, then the rest of the matched catalog.</li>"
        "<li><strong>Search terms.</strong> Keep brand terms and the terms already converting. "
        "Pause queries that spend without orders.</li>"
        "<li><strong>Conversion tracking.</strong> Anata's software reads sessions, unit session percentage, "
        "and ad-attributed orders for each of these ASINs once Seller Central is connected.</li>"
        "</ul>"
    )


def creative_html(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> str:
    """Image and listing improvements tied to the matched ASINs."""

    rows = _rows(listings)[:4]
    if not rows:
        return (
            "<p>Image work waits on the ASIN list from Seller Central. "
            "This deck does not invent a page that is not already selling.</p>"
        )
    thin: list[tuple[str, int]] = []
    full: list[tuple[str, int]] = []
    unknown: list[str] = []
    for item in rows:
        asin = str(item.get("asin") or "").strip() or "This listing"
        images = item.get("image_count")
        if isinstance(images, int) and images < 7:
            thin.append((asin, images))
        elif isinstance(images, int):
            full.append((asin, images))
        else:
            unknown.append(asin)
    items: list[str] = []
    if thin:
        named = ", ".join(f"{asin} ({_count_label(count, 'image')})" for asin, count in thin)
        items.append(
            f"{named} need the open image slots filled on the live listing: "
            "one use frame, one proof frame, and one comparison frame."
        )
    if full:
        named = ", ".join(f"{asin} ({_count_label(count, 'image')})" for asin, count in full)
        items.append(f"{named} already have a full image stack. Refresh the sequence so each frame makes one claim.")
    if unknown:
        named = ", ".join(unknown)
        items.append(
            f"{named} did not return an image count. Check the image stack on the live listing before changing creative."
        )
    lis = "".join(f"<li>{html.escape(line)}</li>" for line in items)
    return f"<ul class=\"cklist\">{lis}</ul>"


def strength_line(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> str:
    """A short finding. It is not the listing roster."""

    focus = focus_listing(listings)
    if not focus:
        return "Amazon confirmed this brand sells there, so the work starts from the live catalog."
    asin = str(focus.get("asin") or "").strip() or "The focus listing"
    rating = focus.get("rating")
    reviews = focus.get("review_count")
    if isinstance(reviews, int) and reviews < REVIEW_GROWTH_BELOW:
        if isinstance(rating, (int, float)) and float(rating) <= WEAK_RATING_AT:
            return (
                f"{asin} is at {float(rating):.1f} stars from {_count_label(reviews, 'review')}. "
                "That rating is a weak spot, and the review base still has to be built."
            )
        return (
            f"{asin} has {_count_label(reviews, 'review')}. "
            "Review growth comes before treating this catalog as established."
        )
    if isinstance(rating, (int, float)) and isinstance(reviews, int):
        return (
            f"{asin} carries the strongest review base in the matched catalog, "
            f"at {float(rating):.1f} stars from {_count_label(reviews, 'review')}."
        )
    if isinstance(reviews, int):
        return f"{asin} carries the strongest review base in the matched catalog, with {_count_label(reviews, 'review')}."
    return f"{asin} is the listing to focus on in the matched catalog."


def listing_findings(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> list[dict[str, str]]:
    """Up to three findings that cite this brand's own listing facts.

    Generic template advice is not included. A thin review count is framed
    as review growth. A rating at or below 4.0 is named as a weak spot.
    """

    rows = _rows(listings)[:4]
    focus = focus_listing(rows)
    if not focus:
        return []
    asin = str(focus.get("asin") or "").strip() or "This listing"
    title = str(focus.get("title") or "").strip()
    rating = focus.get("rating")
    reviews = focus.get("review_count")
    images = focus.get("image_count")
    price = str(focus.get("price") or "").strip()
    cards: list[dict[str, str]] = []
    if isinstance(reviews, int):
        if reviews < REVIEW_GROWTH_BELOW:
            cards.append({
                "label": "Review base",
                "head": f"{asin} has {_count_label(reviews, 'review')}",
                "body": "Review growth is the next step on this listing. It is too thin to call an established catalog.",
            })
        else:
            cards.append({
                "label": "Review base",
                "head": f"{asin} has {_count_label(reviews, 'review')}",
                "body": "That review count is the base to build from on this ASIN.",
            })
    if isinstance(rating, (int, float)):
        shown = f"{float(rating):.1f}"
        if float(rating) <= WEAK_RATING_AT:
            cards.append({
                "label": "Rating",
                "head": f"{asin} is at {shown} stars",
                "body": f"A rating at or below {WEAK_RATING_AT:.1f} stars is a weak spot to fix before adding traffic.",
            })
        else:
            cards.append({
                "label": "Rating",
                "head": f"{asin} is at {shown} stars",
                "body": "The star rating on this listing is the conversion signal shoppers see first.",
            })
    if isinstance(images, int):
        cards.append({
            "label": "Images",
            "head": f"{asin} shows {_count_label(images, 'image')}",
            "body": (
                "The image stack on this ASIN is short of a full set."
                if images < 7
                else "The image stack on this ASIN is full. Each frame should make one claim."
            ),
        })
    if price:
        cards.append({
            "label": "Price",
            "head": f"{asin} is listed at {price}",
            "body": "The price is the amount on the live Amazon listing for this ASIN.",
        })
    if title and len(cards) < 3:
        cards.append({
            "label": "Title",
            "head": title,
            "body": f"The live title on {asin} is the claim shoppers read in search.",
        })
    for item in rows:
        if len(cards) >= 3:
            break
        other = str(item.get("asin") or "").strip()
        if not other or other == asin:
            continue
        other_reviews = item.get("review_count")
        if isinstance(other_reviews, int):
            cards.append({
                "label": "Catalog",
                "head": f"{other} has {_count_label(other_reviews, 'review')}",
                "body": "That is a second listing in this brand's own catalog, not a category average.",
            })
    return cards[:3]
