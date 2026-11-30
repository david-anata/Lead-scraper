"""Contiguous section numbers for the sections a deck actually renders."""

from __future__ import annotations

import re

_DIVIDER_RE = re.compile(
    r'<div class="section-divider" id="(sec-\d+)">\s*<div class="sd-num">\d+</div>',
    re.IGNORECASE,
)
_RAIL_ITEM_RE = re.compile(r"<li>\s*<a class=\"rail-item\b[^>]*>.*?</a>\s*</li>", re.IGNORECASE | re.DOTALL)
_DISABLED_RE = re.compile(r"\bis-disabled\b", re.IGNORECASE)
_HREF_RE = re.compile(r'href="#(sec-\d+|summary)"', re.IGNORECASE)
_NUM_RE = re.compile(r'<span class="num">([^<]*)</span>', re.IGNORECASE)
_OFFERS_WINDOW_RE = re.compile(r"offer", re.IGNORECASE)
_PROGRESS_RE = re.compile(r"(Section ★ of )\d+")


def renumber_rendered_sections(html: str) -> str:
    """Renumber rendered dividers and the rail so anchors have no gaps.

    Disabled rail items and links to sections that were not rendered are
    removed. The offers shortcut points at the offers divider that remains.
    """

    if not html or 'class="section-divider"' not in html:
        return html
    dividers = list(_DIVIDER_RE.finditer(html))
    if not dividers:
        return html
    rendered = [match.group(1) for match in dividers]
    mapping = {old: f"sec-{index:02d}" for index, old in enumerate(rendered, start=1)}
    offers_old = ""
    for match in dividers:
        window = html[match.start() : match.start() + 700]
        if _OFFERS_WINDOW_RE.search(window):
            offers_old = match.group(1)
    offers_new = mapping.get(offers_old, "")

    def _rail(match: re.Match[str]) -> str:
        item = match.group(0)
        if _DISABLED_RE.search(item):
            return ""
        href = _HREF_RE.search(item)
        if href is None:
            return item
        target = href.group(1)
        if target == "summary":
            return item
        if target not in mapping:
            return ""
        new_id = mapping[target]
        number = new_id.split("-", 1)[1]
        item = _HREF_RE.sub(f'href="#__{new_id}__"', item, count=1)
        return _NUM_RE.sub(f'<span class="num">{number}</span>', item, count=1)

    updated = _RAIL_ITEM_RE.sub(_rail, html)
    for old, new in sorted(mapping.items(), key=lambda item: item[0], reverse=True):
        token = f"__{new}__"
        updated = updated.replace(f'id="{old}"', f'id="{token}"')
        updated = updated.replace(f'href="#{old}"', f'href="#{token}"')
    updated = updated.replace('__"', '"').replace('id="__', 'id="').replace('href="#__', 'href="#')

    pieces: list[str] = []
    cursor = 0
    for index, match in enumerate(_DIVIDER_RE.finditer(updated), start=1):
        pieces.append(updated[cursor:match.start()])
        block = match.group(0)
        block = re.sub(r'(<div class="sd-num">)\d+(</div>)', rf"\g<1>{index:02d}\2", block, count=1)
        pieces.append(block)
        cursor = match.end()
    pieces.append(updated[cursor:])
    updated = "".join(pieces)
    count = len(mapping)
    updated = _PROGRESS_RE.sub(rf"\g<1>{count}", updated, count=1)
    if offers_new:
        offers_number = offers_new.split("-", 1)[1]
        updated = re.sub(
            r'(<a class="rail-util primary" href=")#[^"]+(")',
            rf"\g<1>#{offers_new}\g<2>",
            updated,
            count=1,
        )
        updated = re.sub(
            r'(<a class="scroll-link" href=")#[^"]*(">\s*Section )\d+( · Offers)',
            rf"\g<1>#{offers_new}\g<2>{offers_number}\g<3>",
            updated,
            count=1,
        )
    return updated
