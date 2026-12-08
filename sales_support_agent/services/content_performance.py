"""Read-only review of published content using existing performance evidence."""
from __future__ import annotations

import html
import math
from datetime import datetime, time, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from sqlalchemy import select
from sqlalchemy.orm import Session

from sales_support_agent.models.content import ContentArtifact, ContentPerformanceObservation, ContentPublication
from sales_support_agent.services.admin_nav import render_agent_favicon_links, render_agent_nav, render_agent_nav_styles

LOCAL_TIME = ZoneInfo('America/Denver')
CHANNELS = {'blog': 'Blog', 'linkedin_company': 'LinkedIn company', 'linkedin_personal': 'LinkedIn personal',
            'instagram': 'Instagram', 'youtube': 'YouTube', 'x': 'X', 'tiktok': 'TikTok'}


def _instant(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        result = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return result.replace(tzinfo=timezone.utc) if result.tzinfo is None else result
    except (ValueError, TypeError):
        return None


def review_window(days: int, now: datetime | None = None) -> tuple[datetime, datetime]:
    """Use complete Denver calendar days, with an exclusive upper boundary."""
    if days not in {7, 30, 90}:
        raise ValueError('Choose Last 7 days, Last 30 days, or Last 90 days.')
    today = (now or datetime.now(timezone.utc)).astimezone(LOCAL_TIME).date()
    return (datetime.combine(today - timedelta(days=days), time.min, LOCAL_TIME),
            datetime.combine(today, time.min, LOCAL_TIME))


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) and number >= 0 else None
    except (ValueError, TypeError):
        return None


def _url(value: Any) -> str:
    value = str(value or '')
    try:
        parsed = urlsplit(value)
        return value if parsed.scheme in {'http', 'https'} and parsed.hostname else ''
    except ValueError:
        return ''


def _sum(rows: list[dict], key: str) -> float | None:
    values = [r.get(key) for r in rows]
    return sum(values) if values and all(v is not None for v in values) else None


def known_blog_pages(settings: Any) -> list[dict]:
    """Reuse the retained Website Ops report; never crawl or publish on a GET."""
    if not getattr(settings, 'website_ops_root', None):
        return []
    from sales_support_agent.services.website_ops import latest_report_payload
    report = latest_report_payload(settings)
    by_url = {}
    for item in (report.get('production_inventory') or {}).get('records', []):
        url = _url(item.get('url'))
        if url and item.get('status_code') == 200:
            by_url[url] = dict(item, url=url)
    for item in report.get('executed_actions', []):
        url = _url(item.get('production_url') or item.get('page_url'))
        if url and item.get('action_type') == 'publish_blog_article' and item.get('status') == 'published':
            by_url[url] = dict(by_url.get(url, {}), **item, url=url)
    return list(by_url.values())


def content_performance_data(session: Session, settings: Any, *, days: int = 30,
                             now: datetime | None = None) -> dict[str, Any]:
    """Project matching observation windows, keeping missing metrics unavailable."""
    start, end = review_window(days, now)
    publications = list(session.scalars(select(ContentPublication).where(
        ContentPublication.status == 'delivered', ContentPublication.published_at >= start.astimezone(timezone.utc),
        ContentPublication.published_at < end.astimezone(timezone.utc)).order_by(ContentPublication.id)))
    ids = [p.id for p in publications]
    observations = list(session.scalars(select(ContentPerformanceObservation).where(
        ContentPerformanceObservation.publication_id.in_(ids)).order_by(
            ContentPerformanceObservation.observed_at.desc(), ContentPerformanceObservation.id.desc()))) if ids else []
    artifacts = list(session.scalars(select(ContentArtifact).where(
        ContentArtifact.content_fingerprint.in_([p.content_fingerprint for p in publications])).order_by(
            ContentArtifact.created_at.desc(), ContentArtifact.id.desc()))) if ids else []
    titles = {}
    for artifact in artifacts:
        titles.setdefault((artifact.content_fingerprint, artifact.channel), artifact.title)
    rows = []; failed_channels = set(); last_success = {}
    for publication in publications:
        if publication.channel not in CHANNELS:
            continue
        matches = [o for o in observations if o.publication_id == publication.id and o.platform == publication.channel
                   and _instant(o.window_started_at) == start and _instant(o.window_ended_at) == end]
        valid = [o for o in matches if o.data_availability == 'available'
                 and any(_number((o.metrics_json or {}).get(k)) is not None for k in ('impressions', 'engagement', 'clicks'))]
        observation = valid[0] if valid else None
        if matches and matches[0].data_availability != 'available':
            failed_channels.add(publication.channel)
        metrics = observation.metrics_json if observation else {}
        if observation:
            last_success[publication.channel] = max(last_success.get(publication.channel, start), _instant(observation.observed_at))
        rows.append(dict(id=publication.id, title=titles.get((publication.content_fingerprint, publication.channel)) or publication.public_url or 'Unavailable',
                         channel=publication.channel, url=_url(publication.public_url), published_at=_instant(publication.published_at),
                         reach=_number(metrics.get('impressions')), engagement=_number(metrics.get('engagement')), action=_number(metrics.get('clicks'))))
    pages = known_blog_pages(settings)
    # Content-engine blog publications share the same known-URL identity.
    for row in rows:
        if row['channel'] == 'blog' and row['url']:
            pages.append(dict(url=row['url'], title=row['title'], published_at=row['published_at']))
    pages = list({page['url']: page for page in pages if _url(page.get('url'))}.values())
    blog_metrics = {}; notes = []
    if pages:
        from sales_support_agent.services.website_ops_autonomy import fetch_ga4_snapshot
        try:
            blog_metrics, notes = fetch_ga4_snapshot(settings, [p['url'] for p in pages],
                start_date=start.date(), end_date=(end - timedelta(days=1)).date(), include_duration=True)
        except Exception:
            notes = ['Blog metrics could not be loaded.']
    blog_rows = []
    for page in pages:
        metrics = blog_metrics.get(page['url'], {}) if not notes else {}
        if metrics.get('trust_status') != 'trusted':
            metrics = {}
        published = _instant(page.get('published_at') or page.get('publishedAt'))
        row = dict(id=page['url'], title=page.get('title') or page['url'], channel='blog', url=page['url'], published_at=published,
                   reach=_number(metrics.get('sessions')), engagement=_number(metrics.get('average_session_duration')), action=_number(metrics.get('lead_conversions')))
        blog_rows.append(row)
    rows = [r for r in rows if r['channel'] != 'blog'] + [r for r in blog_rows if r['published_at'] and start <= r['published_at'] < end]
    ranked = [r for r in rows if r['action'] is not None or r['reach'] is not None]
    for row in ranked:
        row['rank_score'] = row['action'] if row['action'] is not None else row['reach']
    ranked.sort(key=lambda r: (-r['rank_score'], -r['published_at'].timestamp(), r['title'].casefold(), r['id']))
    cards = []
    for channel, members in [('blog', ['blog']), ('linkedin', ['linkedin_company', 'linkedin_personal']), ('instagram', ['instagram']), ('x', ['x']), ('tiktok', ['tiktok']), ('youtube', ['youtube'])]:
        selected = blog_rows if channel == 'blog' else [r for r in rows if r['channel'] in members]
        if channel == 'youtube':
            from sales_support_agent.services.content_publishing import channel_publish_readiness
            connection = channel_publish_readiness('youtube')
            if connection['state'] in {'not_connected', 'staging_only', 'needs_verification'}:
                continue
        reach, engagement, action = (_sum(selected, key) for key in ('reach', 'engagement', 'action'))
        if channel == 'blog':
            engagement = (sum(r['reach'] * r['engagement'] for r in selected) / reach
                          if reach and all(r['reach'] is not None and r['engagement'] is not None for r in selected) else None)
            copy = "Blog traffic isn't available. Connect GA4 in Website Ops." if notes or not any(m.get('trust_status') == 'trusted' for m in blog_metrics.values()) else ''
        else:
            label = 'LinkedIn' if channel == 'linkedin' else CHANNELS[channel]
            copy = f"{label} isn't connected for performance yet." if all(r.get('reach') is None and r.get('engagement') is None and r.get('action') is None for r in selected) else ''
        if any(member in failed_channels for member in members):
            latest = max((last_success[m] for m in members if m in last_success), default=None)
            copy = "Latest social metrics couldn't be loaded. Last successful update: " + (latest.astimezone(LOCAL_TIME).strftime('%b %d, %Y %H:%M %Z') if latest else 'never') + '.'
        cards.append(dict(channel=channel, label='LinkedIn' if channel == 'linkedin' else CHANNELS[channel],
                          reach=reach, engagement=engagement, action=action, copy=copy))
    top = ranked[:5]
    # Never repeat a piece in both highlights when fewer than ten exist.
    bottom = sorted(ranked[max(5, len(ranked)-5):],
                    key=lambda r: (r['rank_score'], -r['published_at'].timestamp(), r['title'].casefold(), r['id']))
    return dict(days=days, start=start, end=end, cards=cards, ranked=ranked, top=top, bottom=bottom,
                unavailable=[r for r in rows if r not in ranked], published_count=len(rows))


def _metric(value: float | None, *, duration: bool = False) -> str:
    if value is None:
        return 'Unavailable'
    if duration:
        seconds = round(value)
        return f'{seconds // 60}m {seconds % 60:02d}s'
    return f'{value:,.0f}'


def render_content_performance(session: Session, settings: Any, *, user: dict, days: int = 30) -> str:
    """Render the existing Content route with progressive, read-only range links."""
    data = content_performance_data(session, settings, days=days)
    esc = lambda s: html.escape(str(s), quote=True)
    nav = render_agent_nav('content', permissions=set(user.get('permissions') or ()), is_superadmin=bool(user.get('is_superadmin')), user=user, include_content_target=False)
    ranges = ''.join(f'<a class="admin-btn admin-btn--secondary" href="/admin/content?days={d}"'+(' aria-current="page"' if d == days else '')+f'>Last {d} days</a>' for d in (7, 30, 90))
    cards = ''
    for card in data['cards']:
        labels = ('Sessions', 'Time on page (average)', 'Conversions') if card['channel'] == 'blog' else ('Impressions', 'Engagement', 'Clicks')
        metrics = ''.join(f'<div><dt>{label}</dt><dd>{_metric(card[key], duration=card["channel"] == "blog" and key == "engagement")}</dd></div>' for label,key in zip(labels, ('reach','engagement','action')))
        note = esc(card['copy'])
        if card['channel'] == 'blog' and note:
            note += ' <a href="/admin/website-ops/site-health">Open GA4 setup</a>'
        cards += f'<section class="card stack"><h2>{card["label"]}</h2><dl class="content-review-metrics">{metrics}</dl><p class="muted">{note}</p></section>'
    def title(row):
        return f'<a href="{esc(row["url"])}" rel="noopener noreferrer">{esc(row["title"])}</a>' if row['url'] else esc(row['title'])
    def highlights(key, label):
        items = ''.join(f'<li>{title(r)}<span class="muted">{CHANNELS[r["channel"]]} · Rank score {_metric(r["rank_score"])}</span></li>' for r in data[key])
        return f'<section class="card stack"><h2>{label}</h2><ol class="content-review-highlights">{items}</ol></section>' if items else ''
    table_rows = ''.join(f'<tr><td>{title(r)}</td><td>{CHANNELS[r["channel"]]}</td><td>{r["published_at"].astimezone(LOCAL_TIME).strftime("%b %d, %Y")}</td><td>{_metric(r["reach"])}</td><td>{_metric(r["engagement"],duration=r["channel"]=="blog")}</td><td>{_metric(r["action"])}</td><td>{_metric(r["rank_score"])}</td></tr>' for r in data['ranked'])
    empty = 'Nothing to rank yet. Connect GA4 or a social channel to see performance.' if data['published_count'] else 'No published content has metrics for this range yet.'
    table = f'<div class="app-data-workspace"><table class="app-table"><caption class="muted">Action ranks first when available; otherwise Reach. Blog: sessions, average time, conversions. Social: impressions, engagement, clicks.</caption><thead><tr><th>Title</th><th>Channel</th><th>Published</th><th>Reach</th><th>Engagement</th><th>Action</th><th>Rank score</th></tr></thead><tbody>{table_rows}</tbody></table></div>' if table_rows else f'<p class="app-state-panel">{empty}</p>'
    unavailable = ''.join(f'<li>{title(r)} <span class="muted">{CHANNELS[r["channel"]]}</span></li>' for r in data['unavailable'])
    unavailable = f'<section class="card stack"><h2>Published, metrics unavailable</h2><ul>{unavailable}</ul></section>' if unavailable else ''
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Content performance | Anata Agent</title>{render_agent_favicon_links()}<link rel="stylesheet" href="/static/admin.css?v=5"><style>{render_agent_nav_styles()}
    .content-review-cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,270px),1fr));gap:16px}}
    .content-review-metrics{{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin:0}}
    .content-review-metrics dt{{font-size:12px;color:var(--agent-ink-muted)}}.content-review-metrics dd{{margin:8px 0 0;font-weight:700;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}}
    .content-review-highlights{{padding-left:20px;margin:0;display:grid;gap:12px}}.content-review-highlights span{{display:block;font-size:12px}}
    .content-review-highlights a, .app-table td:first-child{{overflow-wrap:anywhere}}
    .content-review-ranges{{display:flex;gap:8px;flex-wrap:wrap}}.content-review-ranges [aria-current]{{outline:2px solid var(--agent-focus);outline-offset:2px}}
    </style></head><body>{nav}<main id="agent-main-content" class="app-container app-page content-page" tabindex="-1">
    <header class="app-page-header"><div><h1>Content performance</h1><p>How published blog and social posts performed.</p><p class="muted">{data['start'].strftime('%b %d, %Y')} to {(data['end']-timedelta(days=1)).strftime('%b %d, %Y')} · America/Denver · Complete days only.</p></div></header>
    <nav class="content-review-ranges" aria-label="Performance range">{ranges}</nav>
    <p><a href="/admin/website-ops/content">Create and publish stays in Website Ops Content.</a></p>
    <div class="content-review-cards">{cards}</div><div class="content-review-cards">{highlights('top','Top 5')}{highlights('bottom','Bottom 5')}</div>
    <section class="card stack"><h2>Published content</h2><p class="muted">{len(data['ranked']):,} ranked pieces in the selected range.</p>{table}</section>{unavailable}
    </main></body></html>'''
