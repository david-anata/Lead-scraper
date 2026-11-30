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
import re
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


def _price_amount(item: dict[str, Any]) -> float | None:
    match = re.search(r"\d+(?:\.\d+)?", str(item.get("price") or "").replace(",", ""))
    if not match:
        return None
    return float(match.group(0))


def listing_findings(listings: list[dict[str, Any]] | tuple[dict[str, Any], ...] | None) -> list[dict[str, str]]:
    """Findings that compare this brand's own listings with each other.

    Every listing at or below 4.0 stars is named, including one that is
    not the review leader. The wording uses this catalog's ASINs and
    numbers, so two brands do not share a finding sentence.
    """

    rows = _rows(listings)[:4]
    focus = focus_listing(rows)
    if not focus:
        return []
    cards: list[dict[str, str]] = []
    seen: set[str] = set()

    def _add(label: str, head: str, body: str) -> None:
        if body in seen:
            return
        seen.add(body)
        cards.append({"label": label, "head": head, "body": body})

    ratings = [float(item["rating"]) for item in rows if isinstance(item.get("rating"), (int, float))]
    best_rating = max(ratings) if ratings else None
    for item in rows:
        rating = item.get("rating")
        if not isinstance(rating, (int, float)) or float(rating) > WEAK_RATING_AT:
            continue
        asin = str(item.get("asin") or "").strip() or "This listing"
        reviews = item.get("review_count")
        review_bit = f" from {_count_label(reviews, 'review')}" if isinstance(reviews, int) else ""
        gap = ""
        if best_rating is not None and best_rating > float(rating):
            gap = f" The highest rating in this catalog is {best_rating:.1f} stars."
        _add(
            "Rating",
            f"{asin} is at {float(rating):.1f} stars",
            f"{asin} is at {float(rating):.1f} stars{review_bit}. That rating is a weak spot at or below {WEAK_RATING_AT:.1f}.{gap}",
        )
    others = [item for item in rows if item is not focus]
    focus_asin = str(focus.get("asin") or "").strip() or "The focus listing"
    focus_reviews = focus.get("review_count")
    focus_rating = focus.get("rating")
    if others and isinstance(focus_reviews, int):
        other = max(others, key=lambda item: int(item["review_count"]) if isinstance(item.get("review_count"), int) else -1)
        other_asin = str(other.get("asin") or "").strip() or "the other listing"
        other_reviews = other.get("review_count")
        if isinstance(other_reviews, int):
            rating_bit = f" at {float(focus_rating):.1f} stars" if isinstance(focus_rating, (int, float)) else ""
            _add(
                "Focus",
                f"Push {focus_asin} ahead of {other_asin}",
                f"Push {focus_asin} first{rating_bit}, with {_count_label(focus_reviews, 'review')} against {other_asin}'s {_count_label(other_reviews, 'review')}.",
            )
    priced = [(item, _price_amount(item)) for item in rows]
    priced = [(item, amount) for item, amount in priced if amount is not None]
    if len(priced) >= 2:
        low = min(priced, key=lambda pair: pair[1])
        high = max(priced, key=lambda pair: pair[1])
        if low[0] is not high[0]:
            low_asin = str(low[0].get("asin") or "").strip()
            high_asin = str(high[0].get("asin") or "").strip()
            _add(
                "Price",
                f"{low_asin} is priced below {high_asin}",
                f"{low_asin} is listed at {low[0].get('price')} and {high_asin} is listed at {high[0].get('price')}.",
            )
    imaged = [item for item in rows if isinstance(item.get("image_count"), int)]
    if len(imaged) >= 2:
        thin = min(imaged, key=lambda item: int(item["image_count"]))
        full = max(imaged, key=lambda item: int(item["image_count"]))
        if thin is not full:
            thin_asin = str(thin.get("asin") or "").strip()
            full_asin = str(full.get("asin") or "").strip()
            _add(
                "Images",
                f"{thin_asin} has fewer images than {full_asin}",
                f"{thin_asin} shows {_count_label(int(thin['image_count']), 'image')} and {full_asin} shows {_count_label(int(full['image_count']), 'image')}.",
            )
    elif len(imaged) == 1 and len(cards) < 3:
        only = imaged[0]
        only_asin = str(only.get("asin") or "").strip()
        _add(
            "Images",
            f"{only_asin} shows {_count_label(int(only['image_count']), 'image')}",
            f"{only_asin} is the only listing with an image count here, at {_count_label(int(only['image_count']), 'image')}.",
        )
    if isinstance(focus_reviews, int) and len(cards) < 3:
        _add(
            "Reviews",
            f"{focus_asin} has {_count_label(focus_reviews, 'review')}",
            f"{focus_asin} has {_count_label(focus_reviews, 'review')} in this catalog.",
        )
    if isinstance(focus_rating, (int, float)) and len(cards) < 3:
        _add(
            "Rating",
            f"{focus_asin} is at {float(focus_rating):.1f} stars",
            f"{focus_asin} is at {float(focus_rating):.1f} stars in this catalog.",
        )
    if len(priced) == 1 and len(cards) < 3:
        only, _amount = priced[0]
        only_asin = str(only.get("asin") or "").strip()
        _add(
            "Price",
            f"{only_asin} is listed at {only.get('price')}",
            f"{only_asin} is listed at {only.get('price')} in this catalog.",
        )
    return cards[:4]
