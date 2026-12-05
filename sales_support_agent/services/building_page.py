"""Server-rendered Building Control Room."""

from __future__ import annotations

import html
import re
from collections import Counter
from typing import Any
from uuid import uuid4

from sales_support_agent.services.admin_nav import (
    render_agent_favicon_links,
    render_agent_nav,
    render_agent_nav_styles,
)


BUILDING_VIEWS: dict[str, tuple[str, str]] = {
    "today": (
        "Today",
        "Start with the customer, revenue, and building work that needs attention now.",
    ),
    "sales": (
        "Sales",
        "Respond to inquiries, qualify opportunities, and schedule tours.",
    ),
    "bookings": (
        "Bookings",
        "Review dates, prepare holds and quotes, and move each booking through its next safe step.",
    ),
    "operations": (
        "Operations",
        "Coordinate tours, service work, calendar readiness, and event-day checklists.",
    ),
    "billing": (
        "Billing",
        "Prepare invoices, verify payments, and manage collection or adjustment work.",
    ),
    "contacts": (
        "Contacts",
        "Maintain customer relationships, communication permission, audiences, and campaigns.",
    ),
    "catalog": (
        "Spaces & website",
        "Manage spaces, offerings, public visibility, and approved media.",
    ),
    "settings": (
        "Settings",
        "Change Arena business rules, pricing, provider readiness, and governed administration.",
    ),
}


def _building_view_navigation(active_view: str) -> str:
    links = []
    for key, (label, _) in BUILDING_VIEWS.items():
        current = ' aria-current="page"' if key == active_view else ""
        href = "/admin/building" if key == "today" else f"/admin/building/{key}"
        links.append(f'<a href="{href}"{current}>{_esc(label)}</a>')
    return "".join(links)


def _esc(value: Any) -> str:
    return html.escape(str(value or ""))


def _badge(value: str) -> str:
    normalized = str(value or "unknown").replace("_", " ")
    tone = "bad" if normalized in {"error", "failed", "blocked", "overdue"} else (
        "ok" if normalized in {"available", "active", "subscribed", "sent", "synced"} else (
        "warn" if normalized in {"soft hold", "previewed", "approved", "sending", "unknown"} else "muted"
        )
    )
    return f'<span class="badge badge--{tone}">{_esc(normalized)}</span>'


_CONTROL_TAG_RE = re.compile(
    r"<(?P<tag>input|select|textarea)\b(?P<attrs>[^>]*)>",
    flags=re.IGNORECASE,
)
_LABEL_FOR_RE = re.compile(
    r"<label\b[^>]*\bfor=(?P<quote>['\"])(?P<value>.*?)(?P=quote)",
    flags=re.IGNORECASE,
)


def _attribute(attrs: str, name: str) -> str:
    match = re.search(
        rf"\b{re.escape(name)}\s*=\s*(?:(?P<quote>['\"])(?P<quoted>.*?)(?P=quote)|(?P<bare>[^\s>]+))",
        attrs,
        flags=re.IGNORECASE,
    )
    if not match:
        return ""
    return html.unescape(match.group("quoted") or match.group("bare") or "")


def _with_accessible_control_names(document: str) -> str:
    """Give every rendered form control a stable accessible name.

    Most Building forms already show nearby label text, but older generated
    fragments did not consistently connect that text with ``for``/``id``.
    Preserve explicit associations and ARIA names, then use the control's
    descriptive placeholder or field name as a deterministic fallback.
    """

    associated_ids = {
        html.unescape(match.group("value"))
        for match in _LABEL_FOR_RE.finditer(document)
    }

    def add_name(match: re.Match[str]) -> str:
        tag = match.group("tag")
        attrs = match.group("attrs")
        if _attribute(attrs, "type").lower() == "hidden":
            return match.group(0)
        if re.search(r"\baria-(?:label|labelledby)\s*=", attrs, flags=re.IGNORECASE):
            return match.group(0)
        control_id = _attribute(attrs, "id")
        if control_id and control_id in associated_ids:
            return match.group(0)
        fallback = (
            _attribute(attrs, "placeholder")
            or _attribute(attrs, "title")
            or _attribute(attrs, "name").replace("_", " ").replace("-", " ")
            or f"{tag.lower()} field"
        )
        normalized = fallback.strip()
        label = html.escape(
            normalized[:1].upper() + normalized[1:],
            quote=True,
        )
        return f"<{tag}{attrs} aria-label=\"{label}\">"

    return _CONTROL_TAG_RE.sub(add_name, document)


def render_customer_status_link_result(
    *,
    user: dict,
    reservation_id: str,
    status_url: str,
    expires_at: str,
    sent: bool,
) -> str:
    """Render a deliberate one-result page so bearer tokens avoid list pages."""

    nav = render_agent_nav(
        "building",
        user=user,
        include_content_target=False,
    )
    nav_styles = render_agent_nav_styles()
    favicons = render_agent_favicon_links()
    delivery_state = "Sent" if sent else "Not sent"
    document = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Customer status link · Building Control</title>
  {favicons}
  <link rel="stylesheet" href="/static/admin.css?v=2">
  <style>
    {nav_styles}
    body{{margin:0;background:linear-gradient(180deg,#eef6fa 0,#f9f7f3 320px);color:#2b3644;font-family:"Inter","Segoe UI",sans-serif;}}
    .status-shell{{max-width:760px;margin:0 auto;padding:52px 24px 80px;}}
    .status-card{{background:#fff;border:1px solid rgba(43,54,68,.14);border-radius:14px;padding:28px;}}
    h1{{font-family:"Montserrat","Inter",sans-serif;font-size:clamp(30px,5vw,44px);letter-spacing:-.04em;margin:8px 0 12px;}}
    .eyebrow{{font-size:12px;font-weight:700;letter-spacing:.14em;text-transform:uppercase;color:#397a9d;}}
    p{{line-height:1.6;color:rgba(43,54,68,.72);}}
    .state{{display:inline-block;margin:8px 0 20px;padding:6px 10px;border-radius:99px;background:#fff0d2;color:#845407;font-size:12px;font-weight:800;text-transform:uppercase;letter-spacing:.05em;}}
    label{{display:block;margin:18px 0 7px;font-size:12px;font-weight:800;}}
    .copy-row{{display:flex;gap:8px;align-items:stretch;}}
    input{{box-sizing:border-box;min-width:0;flex:1;min-height:46px;border:1px solid rgba(43,54,68,.24);border-radius:8px;padding:10px 12px;font:13px ui-monospace,monospace;color:#2b3644;background:#f8f8f6;}}
    button,.back{{display:inline-flex;min-height:46px;align-items:center;justify-content:center;border:0;border-radius:8px;padding:0 17px;background:#2b3644;color:#fff;font:700 14px "Inter",sans-serif;text-decoration:none;cursor:pointer;}}
    .back{{margin-top:24px;background:#fff;color:#2b3644;border:1px solid rgba(43,54,68,.18);}}
    .copy-status{{min-height:22px;margin:7px 0 0;font-size:13px;color:#18776f;}}
    .evidence{{margin:20px 0 0;padding:14px 16px;border-left:4px solid #85bbda;background:#f4f9fc;}}
    @media(max-width:600px){{.status-shell{{padding:28px 16px 60px}}.status-card{{padding:21px}}.copy-row{{display:grid}}}}
  </style>
</head>
<body class="app app--operator">
  {nav}
  <main id="agent-main-content" class="status-shell" tabindex="-1">
    <section class="status-card" aria-labelledby="status-link-title">
      <div class="eyebrow">Building operations</div>
      <h1 id="status-link-title">Customer status link prepared</h1>
      <span class="state">{_esc(delivery_state)}</span>
      <p>This secure link was prepared for event reservation <strong>{_esc(reservation_id)}</strong>. It has not been emailed or texted. Copy it only when you are ready to share it with the linked customer.</p>
      <label for="customer-status-url">Branded customer link</label>
      <div class="copy-row">
        <input id="customer-status-url" type="text" readonly value="{_esc(status_url)}" onclick="this.select()">
        <button id="copy-status-link" type="button">Copy link</button>
      </div>
      <p id="copy-status-message" class="copy-status" role="status" aria-live="polite"></p>
      <div class="evidence"><strong>Expires:</strong> {_esc(expires_at)}<br><strong>Delivery:</strong> {_esc(delivery_state)} — Agent made no email, SMS, or provider call.</div>
      <a class="back" href="/admin/building">Back to Building Control</a>
    </section>
  </main>
  <script>
    (() => {{
      const button = document.getElementById("copy-status-link");
      const field = document.getElementById("customer-status-url");
      const message = document.getElementById("copy-status-message");
      button.addEventListener("click", async () => {{
        try {{
          await navigator.clipboard.writeText(field.value);
          message.textContent = "Link copied.";
        }} catch (_) {{
          field.focus();
          field.select();
          message.textContent = "Select and copy the highlighted link.";
        }}
      }});
    }})();
  </script>
</body>
</html>"""
    return _with_accessible_control_names(document)


def _front_desk_review_panel(snapshot: dict[str, Any] | None) -> str:
    """Recent front-desk star taps and private notes."""

    payload = dict(snapshot or {})
    by_stars = dict(payload.get("by_stars") or {})
    mix = " · ".join(
        f"{star}★ {int(by_stars.get(star, by_stars.get(str(star), 0)) or 0)}"
        for star in range(1, 6)
    )
    total = int(payload.get("total") or 0)
    private_notes = int(payload.get("private_notes") or 0)
    average = str(payload.get("average") or "")
    note_word = "private note" if private_notes == 1 else "private notes"
    summary = (
        f"{total} ratings"
        + (f" · average {_esc(average)}" if average else "")
        + f" · {private_notes} {note_word} · {mix}"
        if total
        else "No front-desk ratings yet."
    )
    rows = "".join(
        f"""<tr>
          <td>{_esc(item.get("when") or "—")}</td>
          <td>{_esc(item.get("stars"))}★</td>
          <td>{_esc(item.get("kind") or "Star only")}</td>
          <td>{_esc(item.get("comment") or "—")}</td>
          <td>{_esc(item.get("name") or "—")}<span class="sub">{_esc(item.get("contact"))}</span></td>
          <td>{_esc(item.get("visit_reasons") or "—")}</td>
        </tr>"""
        for item in list(payload.get("rows") or [])
    ) or (
        '<tr><td colspan="6"><div class="empty"><strong>No front-desk ratings yet.</strong>'
        '<br>The QR page is <a href="/review">/review</a>.</div></td></tr>'
    )
    return f"""
      <section class="panel panel--wide building-view view-operations" id="front-desk-reviews">
        <div class="panel-head"><div><h2>Front desk reviews</h2><p>Star taps from the public QR page at <a href="/review">/review</a>, including people sent to Google. Private notes are the 1–3 star messages.</p></div><span class="count">{_esc(summary)}</span></div>
        <div class="table-wrap"><table><thead><tr><th>When</th><th>Stars</th><th>Kind</th><th>Note</th><th>From</th><th>Here for</th></tr></thead><tbody>{rows}</tbody></table></div>
      </section>"""


def render_building_page(
    *,
    user: dict,
    view: str = "today",
    spaces: list[dict[str, Any]],
    offerings: list[dict[str, Any]],
    contacts: list[dict[str, Any]],
    segments: list[dict[str, Any]],
    campaigns: list[dict[str, Any]],
    inquiries: list[dict[str, Any]],
    reservations: list[dict[str, Any]],
    invoices: list[dict[str, Any]],
    adjustments: list[dict[str, Any]],
    billing_accounts: list[dict[str, Any]],
    billing_schedules: list[dict[str, Any]],
    calendar_projections: list[dict[str, Any]],
    checklists: list[dict[str, Any]],
    service_requests: list[dict[str, Any]],
    inquiry_filters: dict[str, Any] | None = None,
    rate_plans: list[dict[str, Any]] | None = None,
    launch_decisions: list[dict[str, Any]] | None = None,
    launch_status: dict[str, Any] | None = None,
    collections: list[dict[str, Any]] | None = None,
    tours: list[dict[str, Any]] | None = None,
    contact_merges: list[dict[str, Any]] | None = None,
    privacy_requests: list[dict[str, Any]] | None = None,
    roster_imports: list[dict[str, Any]] | None = None,
    analytics: dict[str, Any] | None = None,
    can_finance: bool = False,
    csrf_token: str = "",
    notice: str = "",
    error: str = "",
    arena_calendar_today: str = "",
    arena_calendar_bookings: str = "",
    visitor_reviews: dict[str, Any] | None = None,
) -> str:
    view = view if view in BUILDING_VIEWS else "today"
    page_title, page_purpose = BUILDING_VIEWS[view]
    workspace_navigation = _building_view_navigation(view)
    generated_segment_id = f"audience-{uuid4().hex[:12]}"
    generated_campaign_id = f"campaign-{uuid4().hex[:12]}"
    generated_reservation_id = f"event-{uuid4().hex[:12]}"
    generated_review_key = f"date-review-{uuid4().hex}"
    generated_billing_account_id = f"account-{uuid4().hex[:12]}"
    generated_billing_schedule_id = f"schedule-{uuid4().hex[:12]}"
    analytics = dict(analytics or {})
    privacy_requests = list(privacy_requests or [])
    roster_imports = list(roster_imports or [])
    tours = list(tours or [])
    contact_merges = list(contact_merges or [])
    rate_plans = list(rate_plans or [])
    launch_decisions = list(launch_decisions or [])
    launch_status = dict(launch_status or {})
    collections = list(collections or [])
    inquiry_filters = dict(inquiry_filters or {})
    arena_calendar_today = arena_calendar_today or (
        '<p class="form-note">The Arena calendar is not available yet.</p>'
    )
    arena_calendar_bookings = arena_calendar_bookings or arena_calendar_today
    nav = render_agent_nav(
        "building",
        user=user,
        include_content_target=False,
    )
    nav_styles = render_agent_nav_styles()
    favicons = render_agent_favicon_links()
    availability = Counter(str(item.get("status") or "unknown") for item in spaces)
    active_tenants = sum(
        1
        for contact in contacts
        if any(
            rel.get("type") in {"tenant", "tenant_employee"} and rel.get("status") == "active"
            for rel in contact.get("relationships", [])
        )
    )
    subscribed = sum(1 for item in contacts if item.get("marketing_status") == "subscribed")
    needs_response = sum(
        1
        for item in inquiries
        if str((item.get("lifecycle") or {}).get("stage") or "new") == "new"
    )
    active_reservations = sum(
        1
        for item in reservations
        if item.get("status") not in {"completed", "cancelled", "expired"}
    )
    open_invoice_cents = sum(
        max(0, int(item.get("amount_due_cents") or 0) - int(item.get("amount_paid_cents") or 0))
        for item in invoices
        if item.get("status") not in {"paid", "void", "uncollectible"}
    )

    space_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("name"))}</strong><span class="sub">{_esc(item.get("space_type"))}</span></td>
          <td>{_esc(item.get("floor") or "—")}</td>
          <td>{_esc(item.get("capacity") or "—")}</td>
          <td>{_badge(str(item.get("status") or "unknown"))}</td>
          <td>{'Published' if item.get('is_public') else 'Internal only'}</td>
        </tr>
        """
        for item in spaces
    ) or '<tr><td colspan="5"><div class="empty"><strong>No spaces entered yet.</strong><br>Add the reviewed room inventory before publishing availability.</div></td></tr>'

    media_blocks = "".join(
        f"""
        <details class="checklist-card media-space">
          <summary class="checklist-head">
            <div><strong>{_esc(space.get("name"))}</strong><span class="sub">{len(space.get("media", []))} assigned asset(s)</span></div>
            <span class="media-space__action">Manage media</span>
          </summary>
          <form class="form-grid" method="post" action="/admin/building/spaces/{_esc(space.get("id"))}/media">
            <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
            <input type="hidden" name="media_id" value="media-{uuid4().hex[:12]}">
            <div class="field"><label>Asset URL or site path</label><input name="src" required placeholder="/media/office-201.webp"></div>
            <div class="field"><label>Type</label><select name="kind"><option value="image">Image</option><option value="video">Video</option></select></div>
            <div class="field"><label>Placement</label><select name="placement"><option value="card">Availability card</option><option value="hero">Page hero</option><option value="gallery">Gallery</option><option value="floor_plan">Floor plan</option></select></div>
            <div class="field"><label>Order</label><input name="sort_order" type="number" min="0" max="10000" value="0"></div>
            <div class="field field--wide"><label>Descriptive alt text</label><input name="alt" placeholder="Required before public approval"></div>
            <div class="field field--wide"><label>Caption</label><input name="caption" placeholder="Optional public context"></div>
            <div class="form-actions"><label class="check"><input type="checkbox" name="approved" value="true"> Approved for this exact space and public use</label><button class="primary" type="submit">Assign media</button></div>
          </form>
          <div class="table-wrap"><table><thead><tr><th>Asset</th><th>Placement</th><th>Approval</th><th>Remove</th></tr></thead><tbody>
            {''.join(
                f'''<tr>
                  <td><strong>{_esc(media.get("id"))}</strong><span class="sub">{_esc(media.get("src"))}</span><span class="sub">{_esc(media.get("alt") or "No alt text")}</span></td>
                  <td>{_esc(media.get("kind", "image"))} · {_esc(media.get("placement", "gallery"))} · #{_esc(media.get("sort_order", 0))}</td>
                  <td>{_badge("approved" if media.get("approved") else "draft")}</td>
                  <td><form class="inline-send" method="post" action="/admin/building/spaces/{_esc(space.get("id"))}/media/{_esc(media.get("id"))}/remove"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><input name="reason" required minlength="5" placeholder="Removal reason"><button class="secondary secondary--small" type="submit">Remove</button></form></td>
                </tr>'''
                for media in sorted(space.get("media", []), key=lambda item: (int(item.get("sort_order") or 0), str(item.get("id") or "")))
            ) or '<tr><td colspan="4"><div class="empty"><strong>No media assigned.</strong><br>Save a draft first, then approve it only after confirming the room and alt text.</div></td></tr>'}
          </tbody></table></div>
        </details>
        """
        for space in spaces
    ) or '<div class="empty"><strong>No spaces available for media assignment.</strong><br>Add reviewed inventory first.</div>'

    def relationship_review_controls(item: dict[str, Any]) -> str:
        governed = [
            rel
            for rel in item.get("relationships", [])
            if rel.get("type") in {"tenant_employee", "community_member"}
        ]
        if not governed:
            return ""
        return "".join(
            f'''<details class="row-actions"><summary>{_esc(str(rel.get("type") or "").replace("_", " ").title())} review · {"current" if rel.get("review_current") else "needs attention"}</summary>
              <form method="post" action="/admin/building/contacts/{_esc(item.get("id"))}/relationships/{_esc(rel.get("id"))}/review">
                <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
                <label>List owner<input name="list_owner" required value="{_esc(rel.get("list_owner"))}" placeholder="Accountable operator"></label>
                <label>Review through<input name="review_due_on" type="date" required value="{_esc(rel.get("review_due_on"))}"></label>
                <label>Relationship state<select name="status"><option value="active"{" selected" if rel.get("status") == "active" else ""}>Active</option><option value="inactive"{" selected" if rel.get("status") == "inactive" else ""}>Inactive / removed</option></select></label>
                <button class="secondary secondary--small" type="submit">Record review</button>
              </form>
            </details>'''
            for rel in governed
        )

    def relationship_labels(item: dict[str, Any]) -> str:
        labels = {
            (
                str(rel.get("type") or "").replace("_", " ")
                + f" ({str(rel.get('status') or 'active')})"
            )
            for rel in item.get("relationships", [])
            if rel.get("type")
        }
        return ", ".join(sorted(labels)) or "No relationship"

    contact_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("full_name") or item.get("email"))}</strong><span class="sub">{_esc(item.get("email"))} · {_esc(item.get("status") or "active")}</span></td>
          <td>{_esc(relationship_labels(item))}{relationship_review_controls(item)}</td>
          <td>{_badge(str(item.get("marketing_status") or "unknown"))}</td>
          <td>{_badge("suppressed") if item.get("suppressed") else "Allowed"}<span class="sub">{_esc(item.get("suppression_reason"))}</span></td>
          <td><a class="secondary secondary--small" href="/admin/building/privacy/contacts/{_esc(item.get("id"))}/export">Export</a>
            <details><summary>Correct or suppress</summary>
              <form class="inline-send" method="post" action="/admin/building/privacy/contacts/{_esc(item.get("id"))}/correct">
                <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
                <input name="full_name" value="{_esc(item.get("full_name"))}" aria-label="Correct full name">
                <input name="phone" value="{_esc(item.get("phone"))}" aria-label="Correct phone">
                <input name="company_name" value="{_esc(item.get("company_name"))}" aria-label="Correct company">
                <input name="reason" minlength="5" required placeholder="Reason for correction">
                <button class="secondary secondary--small" type="submit">Save correction</button>
              </form>
              <form class="inline-send" method="post" action="/admin/building/privacy/contacts/{_esc(item.get("id"))}/suppress">
                <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
                <select name="scope"><option value="marketing">Marketing only</option><option value="all">All email</option></select>
                <input name="reason" minlength="5" required placeholder="Suppression reason">
                <button class="secondary secondary--small" type="submit">Suppress</button>
              </form>
            </details>
          </td>
        </tr>
        """
        for item in contacts
    ) or '<tr><td colspan="5"><div class="empty"><strong>No building contacts yet.</strong><br>Connected website inquiries will create Agent contacts automatically.</div></td></tr>'

    privacy_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("request_type", "").replace("_", " "))}</strong><span class="sub">{_esc(item.get("requestor_email"))}</span></td>
          <td>{_badge(str(item.get("status") or "new"))}<span class="sub">Due {_esc(item.get("due_at"))}</span></td>
          <td>{_esc(item.get("assigned_owner") or "Unassigned")}</td>
          <td>
            <form class="inline-send" method="post" action="/admin/building/privacy/requests/{_esc(item.get("id"))}/transition">
              <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
              <select name="status"><option value="in_review">In review</option><option value="completed">Completed</option><option value="denied">Denied</option></select>
              <input name="resolution" placeholder="Resolution required to close">
              <input name="evidence_note" placeholder="Evidence required to close">
              <button class="secondary secondary--small" type="submit">Update</button>
            </form>
          </td>
        </tr>
        """
        for item in privacy_requests
    ) or '<tr><td colspan="4"><div class="empty"><strong>No privacy requests.</strong><br>Export, correction, suppression, deletion review, and retention review requests will appear here.</div></td></tr>'

    merge_rows = "".join(
        f"""<tr>
          <td><strong>{_esc(item.get("merged_contact_id"))}</strong><span class="sub">into {_esc(item.get("survivor_contact_id"))}</span></td>
          <td>{_esc(item.get("reason"))}</td>
          <td>{_esc((item.get("consent_result") or {}).get("marketing_status") or "unknown")}<span class="sub">Transactional: {'allowed' if (item.get("consent_result") or {}).get("transactional_allowed") else 'suppressed'}</span></td>
          <td>{_esc(item.get("actor"))}<span class="sub">{_esc(item.get("completed_at"))}</span></td>
        </tr>"""
        for item in contact_merges
    ) or '<tr><td colspan="4"><div class="empty"><strong>No contact merges.</strong><br>Merge history will remain here as permanent evidence.</div></td></tr>'

    segment_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("name"))}</strong><span class="sub">{_esc(item.get("description"))}</span></td>
          <td>{_esc(", ".join(item.get("relationship_types", [])) or "—")}</td>
          <td>{_esc(item.get("included_count", 0))}</td>
          <td>{_badge("active" if item.get("is_active") else "inactive")}</td>
        </tr>
        """
        for item in segments
    ) or '<tr><td colspan="4"><div class="empty"><strong>No audiences defined.</strong><br>Create reviewed segments before drafting a tenant campaign.</div></td></tr>'

    def campaign_actions(item: dict[str, Any]) -> str:
        campaign_id = _esc(item.get("id"))
        status = str(item.get("status") or "draft")
        if status in {"draft", "previewed"}:
            review = (
                f'<form class="inline-send" method="post" action="/admin/building/campaigns/{campaign_id}/review">'
                f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
                f'<input aria-label="Review confirmation" name="confirmation" required placeholder="REVIEW CAMPAIGN {campaign_id}">'
                '<button class="secondary secondary--small" type="submit">Complete review</button></form>'
                if status == "previewed"
                else ""
            )
            return (
                '<div class="action-stack">'
                f'<form method="post" action="/admin/building/campaigns/{campaign_id}/preview">'
                f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
                '<button class="secondary secondary--small" type="submit">Refresh preview</button></form>'
                f'<form class="inline-send" method="post" action="/admin/building/campaigns/{campaign_id}/test-send">'
                f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
                '<input aria-label="Test recipient email" name="test_email" type="email" required placeholder="Test email">'
                '<button class="secondary secondary--small" type="submit">Send test</button></form>'
                f"{review}</div>"
            )
        if status == "reviewed":
            return (
                f'<form class="inline-send" method="post" action="/admin/building/campaigns/{campaign_id}/approve">'
                f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
                f'<input aria-label="Approval confirmation" name="confirmation" required placeholder="APPROVE CAMPAIGN {campaign_id}">'
                '<button class="primary secondary--small" type="submit">Approve schedule-ready snapshot</button></form>'
            )
        if status == "approved":
            return (
                '<div class="action-stack">'
                f'<form class="inline-send" method="post" action="/admin/building/campaigns/{campaign_id}/schedule">'
                f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
                '<label class="sub" for="campaign-schedule-'
                f'{campaign_id}">Mountain Time · sends on the next hourly run</label>'
                f'<input id="campaign-schedule-{campaign_id}" aria-label="Scheduled delivery time in Mountain Time" '
                'name="scheduled_at" type="datetime-local" required>'
                '<button class="secondary secondary--small" type="submit">Schedule campaign</button></form>'
                f'<form class="inline-send" method="post" action="/admin/building/campaigns/{campaign_id}/send">'
                f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
                f'<input aria-label="Send confirmation" name="confirmation" required placeholder="SEND {campaign_id}">'
                '<button class="primary secondary--small" type="submit">Send now</button></form>'
                '</div>'
            )
        if status == "scheduled":
            return (
                '<div class="action-stack">'
                f'<span class="sub">Scheduled {_esc(item.get("scheduled_at") or "for the next hourly run")} '
                f'by {_esc(item.get("scheduled_by") or "an operator")}</span>'
                f'<form method="post" action="/admin/building/campaigns/{campaign_id}/unschedule">'
                f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
                '<button class="secondary secondary--small" type="submit">Cancel schedule</button></form>'
                '</div>'
            )
        if status == "sent_with_errors":
            return (
                f'<form class="inline-send" method="post" action="/admin/building/campaigns/{campaign_id}/retry">'
                f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
                f'<input aria-label="Retry confirmation" name="confirmation" required placeholder="RETRY {campaign_id}">'
                '<button class="primary secondary--small" type="submit">Retry failed only</button></form>'
            )
        return '<span class="sub">No action required</span>'

    campaign_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("name"))}</strong><span class="sub">{_esc(item.get("subject"))}</span><span class="sub">{_esc(str(item.get("communication_class") or "marketing").replace("_", " ").title())} · from {_esc(item.get("sender_identity") or "configured sender")}</span></td>
          <td>{_esc(item.get("segment_name") or "—")}</td>
          <td>{_esc(item.get("recipient_count", 0))}{f'<span class="sub">{_esc(item.get("failed_recipient_count", 0))} failed</span>' if item.get("failed_recipient_count") else ''}</td>
          <td>{_badge(str(item.get("status") or "draft"))}{f'<span class="sub">{_esc(item.get("scheduled_at"))}</span>' if item.get("scheduled_at") else ''}</td>
          <td>{campaign_actions(item)}</td>
        </tr>
        """
        for item in campaigns
    ) or '<tr><td colspan="5"><div class="empty"><strong>No campaigns yet.</strong><br>Campaigns require a deterministic audience preview, review, and approval before they become schedule-ready.</div></td></tr>'

    def roster_contact_preview(item: dict[str, Any]) -> str:
        rows = list(item.get("rows") or [])
        if not rows:
            return ""
        contacts = ""
        for row in rows:
            source = row.get("marketing_source")
            source_suffix = f" ({_esc(source)})" if source else ""
            contacts += (
                f"<li><strong>{_esc(row.get('full_name') or row.get('email'))}</strong> "
                f"· {_esc(row.get('email'))} · "
                f"{_esc(str(row.get('marketing_status') or 'unknown').replace('_', ' '))}"
                f"{source_suffix}</li>"
            )
        return (
            '<details class="row-actions"><summary>Review exact contacts</summary>'
            f'<ul class="roster-preview">{contacts}</ul></details>'
        )

    roster_import_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("filename"))}</strong><span class="sub">{_esc(item.get("relationship_type", "").replace("_", " ").title())}{f' · {_esc(item.get("organization"))}' if item.get("organization") else ''}</span>{roster_contact_preview(item)}</td>
          <td>{_esc(item.get("row_count", 0))}<span class="sub">{_esc(item.get("new_contact_count", 0))} new · {_esc(item.get("existing_contact_count", 0))} matched</span></td>
          <td>{_badge(str(item.get("status") or "previewed"))}<span class="sub">{_esc(item.get("created_by"))} · {_esc(item.get("created_at"))}</span></td>
          <td>{
            (
              '<div class="action-stack">'
              f'<form class="inline-send" method="post" action="/admin/building/roster-imports/{_esc(item.get("id"))}/apply">'
              f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
              f'<input aria-label="Import confirmation" name="confirmation" required placeholder="IMPORT {_esc(item.get("id"))}">'
              '<button class="primary secondary--small" type="submit">Apply roster</button></form>'
              f'<form method="post" action="/admin/building/roster-imports/{_esc(item.get("id"))}/cancel">'
              f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
              '<button class="secondary secondary--small" type="submit">Cancel preview</button></form>'
              '</div>'
            )
            if item.get("status") == "previewed"
            else f'<span class="sub">{_esc(item.get("applied_by") or "No action required")}</span>'
          }</td>
        </tr>
        """
        for item in roster_imports
    ) or '<tr><td colspan="4"><div class="empty"><strong>No roster previews yet.</strong><br>Paste a reviewed CSV above to stage tenant or community contacts without changing customer data.</div></td></tr>'

    inquiry_stage_transitions = {
        "new": ("responded", "qualified", "closed_lost"),
        "responded": ("qualified", "closed_lost"),
        "qualified": ("closed_won", "closed_lost"),
        "closed_won": (),
        "closed_lost": (),
    }

    def inquiry_lifecycle_action(item: dict[str, Any]) -> str:
        lifecycle = dict(item.get("lifecycle") or {})
        current = str(lifecycle.get("stage") or "new")
        choices = inquiry_stage_transitions.get(current, ())
        if not choices:
            return '<span class="sub">Lifecycle complete</span>'
        return (
            f'<details class="row-actions"><summary>Record progress</summary>'
            f'<form method="post" action="/admin/building/inquiries/{_esc(item.get("id"))}/lifecycle">'
            f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
            f'<label>Next stage<select name="target_stage" required><option value="">Choose</option>'
            + "".join(
                f'<option value="{_esc(stage)}">{_esc(stage.replace("_", " "))}</option>'
                for stage in choices
            )
            + f'</select></label><label>Channel<select name="channel"><option value="email">Email</option><option value="phone">Phone</option><option value="text">Text</option><option value="in_person">In person</option><option value="other">Other</option></select></label>'
            f'<label>Owner<input name="assigned_owner" value="{_esc(item.get("assigned_owner"))}" placeholder="Responsible operator"></label>'
            '<label>Notes<input name="notes" placeholder="What happened?"></label>'
            '<button class="secondary secondary--small" type="submit">Save progress</button></form></details>'
        )

    interview_fields = (
        ("event_purpose", "Purpose and desired outcome"),
        ("event_format", "Event format and agenda"),
        ("candidate_dates", "Candidate dates and flexibility"),
        ("guest_schedule", "Guest start and end"),
        ("access_schedule", "Setup, vendor access, and teardown"),
        ("attendance", "Expected and maximum attendance"),
        ("decision_maker", "Decision maker"),
        ("authorized_signer", "Authorized agreement signer"),
        ("billing_contact", "Billing contact and invoice details"),
        ("decision_timeline", "Decision timeline"),
        ("room_layout", "Room layout and guest flow"),
        ("furniture", "Tables, chairs, staging, and furniture"),
        ("av_and_sound", "A/V, microphones, screens, and sound"),
        ("internet_and_power", "Internet, streaming, and power"),
        ("catering", "Food, catering, kitchen, and service plan"),
        ("alcohol", "Alcohol service and licensing"),
        ("vendors_and_load_in", "Vendors, deliveries, and load-in"),
        ("parking_and_transportation", "Parking and transportation"),
        ("accessibility", "Accessibility accommodations"),
        ("security_and_staffing", "Security and event staffing"),
        ("insurance", "Insurance or certificate requirements"),
        ("decor_and_signage", "Decor, signage, mounting, and restrictions"),
        ("cleanup_and_waste", "Cleanup, waste, and teardown ownership"),
        ("marketing_and_media", "Photography, recording, and media permissions"),
        ("special_requests", "Special requests and add-ons"),
        ("known_risks", "Known risks, conflicts, or open questions"),
        ("agreed_next_step", "Agreed next step and date"),
        ("operator_notes", "Private operator notes"),
    )

    def inquiry_interview_action(item: dict[str, Any]) -> str:
        if item.get("kind") != "event":
            return ""
        interview = dict(item.get("event_interview") or {})
        answered = sum(bool(str(interview.get(key) or "").strip()) for key, _ in interview_fields)
        interview_meta = dict(item.get("event_interview_meta") or {})
        summary_suffix = " · staff review needed" if interview_meta.get("reviewed") is False else " answered"
        fields = "".join(
            f'<label>{_esc(label)}<textarea name="{_esc(key)}" rows="2">{_esc(interview.get(key) or "")}</textarea></label>'
            for key, label in interview_fields
        )
        return (
            '<details class="row-actions interview-workspace"><summary>'
            f'Event interview · {answered}/{len(interview_fields)}{summary_suffix}</summary>'
            '<p class="sub">Capture facts before promising a date, price, layout, service, or exception. Partial saves are allowed.</p>'
            f'<form class="interview-grid" method="post" action="/admin/building/inquiries/{_esc(item.get("id"))}/event-interview">'
            f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
            f'{fields}<button class="primary" type="submit">Save event interview</button>'
            '<span class="sub">This records discovery only. It does not hold a date or contact the prospect.</span></form></details>'
        )

    def inquiry_sequence(item: dict[str, Any]) -> str:
        sequence = list(item.get("follow_up_sequence") or [])
        notification = dict(item.get("lead_notification") or {})
        receipt = dict(item.get("customer_receipt") or {})
        if not sequence and not notification and not receipt:
            return ""
        notification_status = str(notification.get("status") or "not recorded")
        receipt_status = str(receipt.get("status") or "not recorded")
        retry = (
            f'<form method="post" action="/admin/building/inquiries/{_esc(item.get("id"))}/notify">'
            f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
            '<button class="secondary secondary--small" type="submit">Retry staff alert</button></form>'
            if notification_status != "delivered"
            else ""
        )
        receipt_retry = (
            f'<form method="post" action="/admin/building/inquiries/{_esc(item.get("id"))}/receipt">'
            f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
            '<button class="secondary secondary--small" type="submit">Retry customer acknowledgement</button></form>'
            if receipt_status in {"not_configured", "failed", "bounced", "complained", "not recorded"}
            else ""
        )
        steps = "".join(
            f'<li><strong>{_esc(step.get("label"))}</strong><span class="sub">{_esc(str(step.get("status") or "queued").replace("_", " ").title())} · by {_esc(step.get("due_at_display") or "not set")}</span></li>'
            for step in sequence
        )
        return (
            '<details class="row-actions"><summary>Notifications and follow-up plan</summary>'
            f'<p class="sub">New-lead Slack alert: {_esc(notification_status.replace("_", " "))}. Customer acknowledgement: {_esc(receipt_status.replace("_", " "))}.</p>'
            f'{retry}{receipt_retry}<ol class="sequence-list">{steps}</ol></details>'
        )

    def original_submission(item: dict[str, Any]) -> str:
        labels = {
            "eventType": "Event type", "alternateDate": "Backup date",
            "backupDate2": "Second backup date", "guestStartTime": "Guest start",
            "guestEndTime": "Guest end", "groupSize": "Estimated attendance",
            "dateFlexibility": "Date flexibility", "accessStartTime": "Setup or vendor access begins",
            "accessEndTime": "Teardown and final access ends", "organization": "Organization",
            "avNeeds": "AV and sound", "accessibilityNeeds": "Accessibility needs",
            "vendorPlan": "Food and outside vendors", "tourInterest": "Tour interest",
            "alcoholPlan": "Alcohol service being considered", "notes": "Notes",
            "landingPage": "Landing page", "utmCampaign": "Campaign",
        }
        values = [("Phone", item.get("phone"))]
        values.extend((labels.get(str(key), str(key)), value) for key, value in dict(item.get("details") or {}).items() if key != "eventHandoff")
        rows = "".join(f'<dt>{_esc(label)}</dt><dd>{_esc(value)}</dd>' for label, value in values if str(value or "").strip())
        if not rows:
            return ""
        return f'<details class="row-actions"><summary>Original website submission</summary><dl class="detail-list">{rows}</dl></details>'

    workspace_offerings = [
        item
        for item in offerings
        if item.get("offering_type")
        in {"private_office", "coworking", "meeting_room", "membership"}
        and item.get("space_id")
    ]
    workspace_space_ids = {
        str(item.get("space_id") or "") for item in workspace_offerings
    }

    def tour_handoff_action(item: dict[str, Any]) -> str:
        lifecycle = dict(item.get("lifecycle") or {})
        if (
            item.get("kind") != "tour"
            or lifecycle.get("stage") in {"closed_won", "closed_lost"}
            or item.get("tour_handoff")
        ):
            return ""
        offering_options_html = "".join(
            f'<option value="{_esc(offering.get("id"))}">{_esc(offering.get("name"))}</option>'
            for offering in workspace_offerings
        )
        space_options_html = "".join(
            f'<option value="{_esc(space.get("id"))}">{_esc(space.get("name"))}</option>'
            for space in spaces
            if str(space.get("id") or "") in workspace_space_ids
        )
        if not offering_options_html or not space_options_html:
            return '<span class="sub">Add a linked workspace offering and space before scheduling.</span>'
        return f'''<details class="row-actions"><summary>Schedule tour</summary>
          <form method="post" action="/admin/building/inquiries/{_esc(item.get("id"))}/schedule-tour">
            <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
            <input type="hidden" name="idempotency_key" value="tour-inquiry:{_esc(item.get("id"))}:v1">
            <label>Workspace offering<select name="offering_id" required><option value="">Choose</option>{offering_options_html}</select></label>
            <label>Tour space<select name="space_id" required><option value="">Choose</option>{space_options_html}</select></label>
            <label>Tour starts (Mountain time)<input type="datetime-local" name="scheduled_at" required></label>
            <label>Duration / tour end<input type="number" name="duration_minutes" min="15" max="240" value="30" required><span class="sub">The end is calculated from this duration.</span></label>
            <label>Host<input name="host" required value="{_esc(item.get("assigned_owner"))}" placeholder="Staff host"></label>
            <label>Meeting location<input name="meeting_location" required value="Anata Building"></label>
            <label>Internal notes<textarea name="notes"></textarea></label>
            <button class="secondary secondary--small" type="submit">Schedule and link tour</button>
            <span class="sub">Creates no hold and does not reserve workspace inventory.</span>
          </form>
        </details>'''

    def inquiry_actions(item: dict[str, Any]) -> str:
        inquiry_id = _esc(item.get("id"))
        return (
            f'<details class="lead-menu"><summary aria-label="Lead actions">...</summary><div class="lead-menu__panel">'
            f'<a href="/admin/building/inquiries/{inquiry_id}">Open lead</a>'
            f'<form method="post" action="/admin/building/inquiries/{inquiry_id}/remove">'
            f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'
            '<button class="secondary secondary--small" type="submit">Remove lead</button></form>'
            '</div></details>'
        )

    def inquiry_contact_cell(item: dict[str, Any]) -> str:
        """Render the contact methods needed to respond without opening a lead."""

        email = str(item.get("email") or "").strip()
        phone = str(item.get("phone") or "").strip()
        dialable = re.sub(r"[^0-9+]", "", phone)
        lines = [
            f'<a href="/admin/building/inquiries/{_esc(item.get("id"))}"><strong>{_esc(item.get("name"))}</strong></a>'
        ]
        if phone and dialable:
            lines.append(
                f'<a class="contact-line" href="tel:{_esc(dialable)}">{_esc(phone)}</a>'
            )
        elif phone:
            lines.append(f'<span class="contact-line">{_esc(phone)}</span>')
        else:
            lines.append('<span class="sub">No phone provided</span>')
        if email:
            lines.append(
                f'<a class="contact-line contact-line--muted" href="mailto:{_esc(email)}">{_esc(email)}</a>'
            )
        return "".join(lines)

    def inquiry_request_cell(item: dict[str, Any]) -> str:
        """Render the request facts separately from contact identity."""

        details = list(item.get("request_details") or [])
        body = "".join(
            f'<div class="request-line"><span class="request-label">{_esc(detail.get("label"))}</span>'
            f'<span class="request-value">{_esc(detail.get("value"))}</span></div>'
            for detail in details
        ) or '<span class="sub">No additional detail submitted.</span>'
        return f'{_badge(str(item.get("kind") or ""))}<div class="request-detail">{body}</div>'

    inquiry_rows = "".join(
        f"""
        <tr>
          <td>{inquiry_contact_cell(item)}</td>
          <td>{inquiry_request_cell(item)}</td>
          <td>{_esc(item.get("created_at") or "—")}</td>
          <td>{_esc(item.get("preferred_date") or "—")}</td>
          <td>{_badge(str((item.get("lifecycle") or {}).get("stage") or "new"))}{_badge("overdue") if item.get("response_overdue") else ""}<span class="sub">{_esc(item.get("assigned_owner") or "Unassigned")}</span></td>
          <td>{_esc(item.get("source"))}</td>
          <td>{tour_handoff_action(item)}{inquiry_actions(item)}</td>
        </tr>
        """
        for item in inquiries
    ) or '<tr><td colspan="7"><div class="empty"><strong>No building inquiries yet.</strong><br>New website and staff-entered leads will appear here in Agent.</div></td></tr>'

    inquiry_metrics = dict(analytics.get("inquiries") or {})
    workspace_funnel = dict(analytics.get("workspace_funnel") or {})
    event_funnel = dict(analytics.get("event_funnel") or {})
    operation_metrics = dict(analytics.get("operations") or {})
    finance_metrics = dict(analytics.get("finance") or {})
    campaign_metrics = dict(analytics.get("campaigns") or {})

    def _metric_value(value: Any, *, suffix: str = "") -> str:
        if value is None:
            return "Not enough evidence"
        return f"{_esc(value)}{suffix}"

    def _pct(value: Any) -> str:
        if value is None:
            return "Not enough evidence"
        return f"{float(value) * 100:.1f}%"

    workspace_funnel_rows = "".join(
        f'<tr><td>{_esc(label.replace("_", " "))}</td><td><strong>{_esc(value)}</strong></td></tr>'
        for label, value in workspace_funnel.items()
    ) or '<tr><td colspan="2">No workspace funnel evidence yet.</td></tr>'
    event_funnel_rows = "".join(
        f'<tr><td>{_esc(label.replace("_", " "))}</td><td><strong>{_esc(value)}</strong></td></tr>'
        for label, value in event_funnel.items()
    ) or '<tr><td colspan="2">No event funnel evidence yet.</td></tr>'
    source_performance_rows = "".join(
        f"""<tr>
          <td><strong>{_esc(item.get("source"))}</strong></td>
          <td>{_esc(item.get("inquiries", 0))}</td>
          <td>${int(item.get("invoiced_cents") or 0) / 100:,.2f}</td>
          <td>${int(item.get("posted_collected_cents") or 0) / 100:,.2f}</td>
        </tr>"""
        for item in finance_metrics.get("by_source", [])
    ) or '<tr><td colspan="4"><div class="empty"><strong>No attributable revenue yet.</strong><br>Source reporting begins when inquiries connect to bookings and invoices.</div></td></tr>'

    reservation_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("customer_name") or "No name linked")}</strong></td>
          <td><strong>{_esc(item.get("space_name"))}</strong><span class="sub">{_esc(item.get("kind"))}</span></td>
          <td>{_esc(item.get("starts_at"))}</td>
          <td>{_badge(str(item.get("status") or "inquiry"))}</td>
          <td>{_badge(str((item.get("proposal") or {}).get("status") or "not started"))}<span class="sub">{(
            f'v{_esc((item.get("proposal") or {}).get("version"))} · {str((item.get("proposal") or {}).get("currency") or "USD")} {int((item.get("proposal") or {}).get("amount_cents") or 0) / 100:,.2f}'
            if item.get("proposal") else "Create a versioned quote or proposal"
          )}</span></td>
          <td>{_badge(str(item.get("agreement_status") or "not started"))}</td>
          <td>{_badge(str(item.get("deposit_status") or "not started"))}</td>
          <td>
            <a class="secondary secondary--small" href="/admin/building/bookings/{_esc(item.get("id"))}">View booking</a>
            <details class="row-actions"><summary>Manage</summary>
              <form method="post" action="/admin/building/reservations/{_esc(item.get("id"))}/transition">
                <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
                <label>Next state<select name="target_status" required><option value="">Choose</option>{''.join(f'<option value="{_esc(state)}">{_esc(state.replace("_", " "))}</option>' for state in item.get("allowed_next", []))}</select></label>
                <label>Hold expires<input type="datetime-local" name="hold_expires_at"></label>
                <label>Reason<input name="reason" placeholder="Required context"></label>
                <button class="secondary secondary--small" type="submit">Move workflow</button>
              </form>
              {(
                f'''<form method="post" action="/admin/building/reservations/{_esc(item.get("id"))}/tours">
                  <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
                  <label>Tour time<input type="datetime-local" name="scheduled_at" required></label>
                  <label>Duration<input type="number" name="duration_minutes" min="15" max="240" value="30"></label>
                  <label>Host<input name="host" placeholder="Tour host"></label>
                  <label>Meeting location<input name="meeting_location" value="Anata Building"></label>
                  <label>Notes<textarea name="notes"></textarea></label>
                  <button class="secondary secondary--small" type="submit">Schedule tour</button>
                  <span class="sub">Scheduling a tour does not hold or reserve the office.</span>
                </form>'''
                if item.get("kind") == "workspace"
                else ""
              )}
              {(
                f'''<form method="post" action="/admin/building/reservations/{_esc(item.get("id"))}/customer-status-access">
                  <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
                  <label>Link expires in days<input type="number" name="expires_in_days" min="1" max="90" value="30" required></label>
                  <button class="secondary secondary--small" type="submit">Prepare customer status link</button>
                  <span class="sub">Creates a copyable link only. Nothing is emailed or texted.</span>
                </form>'''
                if item.get("kind") == "event"
                else ""
              )}
              <form method="post" action="/admin/building/reservations/{_esc(item.get("id"))}/proposals">
                <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
                <label>{'Quote' if item.get("kind") == "event" else 'Proposal'} status<select name="status">{''.join(f'<option value="{state}"{" selected" if state == str((item.get("proposal") or {}).get("status") or "draft") else ""}>{state.title()}</option>' for state in ("draft", "approved", "sent", "accepted", "declined", "voided"))}</select></label>
                <input type="hidden" name="proposal_type" value="{'quote' if item.get("kind") == "event" else 'proposal'}">
                <label>Version<input type="number" name="version" min="1" value="{_esc((item.get("proposal") or {}).get("version") or 1)}"></label>
                {(
                  f'''<label>Pre-tax event subtotal<input name="pricing_subtotal" inputmode="decimal" required value="{int(((item.get("proposal") or {}).get("pricing_adjustment") or {}).get("pricing_subtotal_cents") or (item.get("proposal") or {}).get("amount_cents") or 0) / 100:.2f}"></label>
                  <label>Discount<input name="discount" inputmode="decimal" value="{int(((item.get("proposal") or {}).get("pricing_adjustment") or {}).get("discount_cents") or 0) / 100:.2f}"></label>
                  <label>Discount reason<input name="discount_reason" value="{_esc(((item.get("proposal") or {}).get("pricing_adjustment") or {}).get("discount_reason"))}" placeholder="Required when a discount is used"></label>
                  <input type="hidden" name="amount" value="0">
                  <span class="sub">Agent calculates Lehi tax and the final total. Every discount is preserved in the quote audit.</span>'''
                  if item.get("kind") == "event"
                  else f'''<label>Amount<input name="amount" inputmode="decimal" required value="{int((item.get("proposal") or {}).get("amount_cents") or 0) / 100:.2f}"></label>'''
                )}
                <label>Approved rate plan<select name="rate_plan_id"><option value="">No rate plan snapshot</option>{(
                  f'<option value="{_esc((item.get("proposal") or {}).get("rate_plan_id"))}" selected>{_esc(((item.get("proposal") or {}).get("rate_plan_snapshot") or {}).get("name") or "Current approved rate plan")} · v{_esc(((item.get("proposal") or {}).get("rate_plan_snapshot") or {}).get("version") or "saved")}</option>'
                  if (item.get("proposal") or {}).get("rate_plan_id") else ""
                )}{''.join(
                  f'<option value="{_esc(plan.get("id"))}">{_esc(plan.get("name"))} · v{_esc(plan.get("version"))}</option>'
                  for plan in rate_plans
                  if plan.get("offering_id") == item.get("offering_id") and plan.get("status") == "approved" and plan.get("id") != (item.get("proposal") or {}).get("rate_plan_id")
                )}</select></label>
                <label>Line item<input name="line_item" value="{_esc((item.get("proposal") or {}).get("line_item"))}" placeholder="Office rent or event package"></label>
                <label>Valid until<input type="date" name="valid_until" value="{_esc((item.get("proposal") or {}).get("valid_until"))}"></label>
                <label>Document URL<input type="url" name="document_url" value="{_esc((item.get("proposal") or {}).get("document_url"))}" placeholder="Required before sent"></label>
                <label>Terms summary<textarea name="terms_summary">{_esc((item.get("proposal") or {}).get("terms_summary"))}</textarea></label>
                <button class="secondary secondary--small" type="submit">Record version</button>
                <span class="sub">Approve before sending. Sent content is locked; use a new version for revisions.</span>
              </form>
              <a class="secondary secondary--small" href="/admin/building/contracts">Open governed contract workspace</a>
              <form method="post" action="/admin/building/reservations/{_esc(item.get("id"))}/deposits">
                <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
                <label>Deposit<select name="status"><option value="due">Due</option><option value="pending">Pending</option><option value="paid">Paid</option><option value="refunded">Refunded</option><option value="waived">Waived</option></select></label>
                <label>Amount<input name="amount" inputmode="decimal" placeholder="500.00"></label>
                <label>Provider<input name="provider" placeholder="Stripe, check"></label>
                <label>Evidence reference<input name="provider_reference" placeholder="Required when paid/refunded"></label>
                <button class="secondary secondary--small" type="submit">Record deposit</button>
              </form>
            </details>
          </td>
        </tr>
        """
        for item in reservations
    ) or '<tr><td colspan="7"><div class="empty"><strong>No bookings or holds yet.</strong><br>An inquiry remains a lead until an operator starts the appropriate booking workflow.</div></td></tr>'

    tour_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("space_name") or item.get("reservation_id"))}</strong><span class="sub">{_esc(item.get("meeting_location"))}</span></td>
          <td>{_esc(item.get("scheduled_label"))}<span class="sub">{_esc(item.get("duration_minutes"))} minutes</span></td>
          <td>{_badge(str(item.get("status") or "scheduled"))}</td>
          <td>{_esc(item.get("host") or "Unassigned")}</td>
          <td>{(
            f'''<form class="inline-send" method="post" action="/admin/building/tours/{_esc(item.get("id"))}">
              <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
              <input type="datetime-local" name="scheduled_at" value="{_esc(item.get("scheduled_at"))}" required aria-label="Tour time">
              <input type="number" name="duration_minutes" min="15" max="240" value="{_esc(item.get("duration_minutes") or 30)}" aria-label="Tour duration">
              <select name="status" aria-label="Tour status"><option value="scheduled">Scheduled / reschedule</option><option value="completed">Completed</option><option value="cancelled">Cancelled</option><option value="no_show">No show</option></select>
              <input name="host" value="{_esc(item.get("host"))}" placeholder="Host" aria-label="Tour host">
              <input name="meeting_location" value="{_esc(item.get("meeting_location"))}" placeholder="Location" aria-label="Meeting location">
              <input name="outcome" value="{_esc(item.get("outcome"))}" placeholder="Outcome required when complete">
              <input name="next_step" value="{_esc(item.get("next_step"))}" placeholder="Next step required when complete">
              <input name="reason" placeholder="Reason for reschedule/cancel/no-show">
              <textarea name="notes" aria-label="Tour notes">{_esc(item.get("notes"))}</textarea>
              <button class="secondary secondary--small" type="submit">Update tour</button>
            </form>'''
            if item.get("status") == "scheduled"
            else f'<span class="sub">{_esc(item.get("outcome") or "Closed")} · {_esc(item.get("next_step"))}</span>'
          )}</td>
        </tr>
        """
        for item in tours
    ) or '<tr><td colspan="5"><div class="empty"><strong>No tours scheduled.</strong><br>Schedule one from a workspace booking. Tours never block inventory.</div></td></tr>'

    invoice_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("description"))}</strong></td>
          <td>{_esc(str(item.get("currency") or "usd").upper())} {int(item.get("amount_due_cents") or 0) / 100:,.2f}</td>
          <td>{_esc(str(item.get("currency") or "usd").upper())} {int(item.get("amount_paid_cents") or 0) / 100:,.2f}</td>
          <td>{_badge(str(item.get("status") or "draft"))}</td>
          <td>{_badge(str(item.get("accounting_status") or "pending qbo"))}</td>
          <td>{f'<a href="{_esc(item.get("hosted_invoice_url"))}" target="_blank" rel="noreferrer">Open ↗</a>' if item.get("hosted_invoice_url") else "—"}</td>
          <td>{f'<form class="inline-send" method="post" action="/admin/building/billing/invoices/{_esc(item.get("id"))}/sync-qbo"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><button class="secondary secondary--small" type="submit">Refresh from QuickBooks</button></form>' if item.get("provider") == "quickbooks" and item.get("qbo_invoice_id") else '<span class="sub">No provider link</span>'}</td>
        </tr>
        """
        for item in invoices
    ) or '<tr><td colspan="7"><div class="empty"><strong>No native invoices yet.</strong><br>Approved event billing schedules can create an unsent QuickBooks invoice for staff review.</div></td></tr>'

    collection_rows = "".join(
        f"""<tr>
          <td><strong>{_esc(item.get("account_name"))}</strong><span class="sub">{_esc(item.get("billing_email"))} · invoice {_esc(item.get("invoice_id"))}</span></td>
          <td>{_esc(str(item.get("currency") or "usd").upper())} {int(item.get("outstanding_cents") or 0) / 100:,.2f}<span class="sub">Due {_esc(item.get("due_at") or "unknown")}</span></td>
          <td>{_badge(str(item.get("status") or "open"))}<span class="sub">{_esc(item.get("assigned_owner") or "Unassigned")} · next {_esc(item.get("next_action_at") or "not set")}</span></td>
          <td>{int(item.get("reminder_count") or 0)}<span class="sub">{_esc(item.get("last_reminder_at") or "No reminder sent")}</span></td>
          <td><details class="row-actions"><summary>Collect</summary>
            <form method="post" action="/admin/building/billing/collections/{_esc(item.get("id"))}/transition">
              <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
              <label>State<select name="status"><option value="open">Open</option><option value="contacted">Contacted</option><option value="promised">Payment promised</option><option value="disputed">Disputed</option><option value="resolved">Resolved</option><option value="waived">Waived</option></select></label>
              <label>Owner<input name="assigned_owner" value="{_esc(item.get("assigned_owner"))}"></label>
              <label>Next action (Mountain time)<input name="next_action_at" type="datetime-local"></label>
              <label>Notes<input name="notes" value="{_esc(item.get("notes"))}"></label>
              <label>Resolution<input name="resolution" placeholder="Required to close"></label>
              <button class="secondary secondary--small" type="submit">Save collection work</button>
            </form>
            <form method="post" action="/admin/building/billing/collections/{_esc(item.get("id"))}/remind">
              <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
              <label>Next follow-up (Mountain time)<input name="next_action_at" type="datetime-local" required></label>
              <label>Confirmation<input name="confirmation" required placeholder="REMIND {_esc(item.get("id"))}"></label>
              <button class="primary secondary--small" type="submit" {'disabled' if not item.get("hosted_invoice_url") or item.get("status") in {"resolved", "waived"} else ''}>Send invoice reminder</button>
              <span class="sub">Sends only to the billing email with the secure Stripe invoice link.</span>
            </form>
          </details></td>
        </tr>"""
        for item in collections
    ) or '<tr><td colspan="5"><div class="empty"><strong>No collection cases.</strong><br>Refresh invoice aging to create reviewed follow-up work for overdue balances.</div></td></tr>'

    linked_space_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("name"))}</option>'
        for item in spaces
    )
    offering_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("name") or item.get("id"))}</option>'
        for item in offerings
    )
    event_offering_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("name") or item.get("id"))}{(" · canonical" if item.get("id") == "arena-events" else " · legacy/unreviewed" if item.get("id") == "arena-event" else "")}</option>'
        for item in sorted(
            offerings,
            key=lambda value: (
                0 if value.get("id") == "arena-events" else 1,
                str(value.get("name") or value.get("id") or ""),
            ),
        )
        if item.get("offering_type") == "event"
    )
    arena_space = next(
        (
            item
            for item in spaces
            if item.get("id") == "arena"
            and str(item.get("name") or "").strip().casefold() == "the arena"
        ),
        None,
    )
    arena_offering = next(
        (
            item
            for item in offerings
            if item.get("id") == "arena-events"
            and item.get("space_id") == "arena"
            and item.get("offering_type") == "event"
        ),
        None,
    )
    arena_catalog_ready = bool(arena_space and arena_offering)
    arena_catalog_state = (
        '<span class="badge badge--ok">Prepared</span>'
        if arena_catalog_ready
        else '<span class="badge badge--warn">Missing</span>'
    )
    launch_decision_map = {
        str(item.get("decision_key") or ""): item for item in launch_decisions
    }
    launch_definitions = [
        ("cancellation_policy", "Cancellation policy", "accepted_policy", "Approved cancellation/refund language", "Full refund within 7 days of payment. After that the paid 50% is forfeited. One transfer may be requested at least 14 days before the event.", "Change this only if the approved customer policy changes."),
        ("tax_treatment", "Tax treatment and rate", "accepted_policy", "Taxable/non-taxable and reviewed rate", "David decided 2026-07-31 that Arena rental is not taxable. This is an owner decision, not an accountant determination, so it carries the risk of uncollected tax if Utah disagrees. Discounted quotes stay blocked until it is saved on the rate plan.", "Save tax_status=non_taxable on the Arena rate plan, with David's decision as the evidence."),
        ("setup_price", "Setup add-on price", "accepted_policy", "Approved price or explicitly included", "Booked time includes setup. There are no complimentary hours. Setup/reset service is $250, $400, or $550 by attendance.", "Change this only if the setup/reset tiers change."),
        ("teardown_price", "Teardown add-on price", "accepted_policy", "Approved price or explicitly included", "Booked time includes teardown. Purchased setup/reset service includes returning tables and chairs to the staged section.", "Change this only if the reset policy changes."),
        ("overtime_rate", "Extensions beyond the booked window", "accepted_policy", "Approved extension rule", "Extensions need approval and are quoted separately. There is no published hourly overtime rate.", "Change this only if the extension rule changes."),
        ("payment_workflow", "Venue payment workflow", "accepted_policy", "Approved methods, clearing rule, and hold gate", "Cards are accepted. ACH or check may be approved when received seven additional days early. No date is held until required funds clear; overpayments and third-party vendor payments are not accepted.", "Change this only if accepted methods or clearing rules change."),
        ("agreement_template", "Reusable agreement template", "approved_reference", "Approved provider-neutral template ID/version", "Google Docs eSignature is the approved signing workspace; Agent creates the signing copy and records provider evidence but does not claim delivery or signature without that evidence. The 2025 Vivint agreement is customer-specific and is not reusable.", "Approve a reusable legal template and a legal approver; the e-sign provider is decided."),
        ("event_calendar", "Dedicated event calendar", "provider_verified", "Calendar ID, owner, and service-account access", "Search found one past tour on David’s primary calendar and no evidence of a dedicated Arena calendar.", "Create or identify the dedicated calendar and verify service-account access."),
        ("transactional_sender", "Transactional sender and owner", "owner_confirmed", "Verified sender identity and accountable owner", "Owner designated building@anatainc.com as the Building address. Provider/domain verification remains a separate delivery prerequisite.", "Change the sender only if the monitored customer inbox changes."),
        ("effective_date", "Launch effective date", "accepted_policy", "Approved effective date", "Agent derives this from the effective date on the approved Arena rate plan.", "Approve the reviewed Arena rate plan; Agent records this decision automatically."),
    ]
    owner_questions = {
        "cancellation_policy": "What happens if a customer cancels?",
        "tax_treatment": "Should quotes add tax or wait for review?",
        "setup_price": "What should extra setup time cost?",
        "teardown_price": "What should extra teardown time cost?",
        "overtime_rate": "How are extensions beyond the booked window priced?",
        "payment_workflow": "Which payment methods will you accept?",
        "agreement_template": "Add the reusable Arena agreement",
        "event_calendar": "Connect the dedicated Arena calendar",
        "transactional_sender": "Which inbox sends customer updates?",
        "effective_date": "Set the launch date after setup is complete",
    }
    owner_recommendations = {
        "cancellation_policy": "Full refund within 7 days of a payment. After that, the paid 50% is forfeited and the unpaid half is not owed. One transfer may be requested at least 14 days before the event.",
        "tax_treatment": "Keep tax as “review required” until your accountant confirms what is taxable and the rate to use.",
        "setup_price": "Booked time includes setup. Optional setup/reset is $250, $400, or $550 by attendance.",
        "teardown_price": "Booked time includes teardown. There are no complimentary hours outside the booked window.",
        "overtime_rate": "Do not publish an hourly overtime rate. Extensions beyond the booked window are quoted separately after approval.",
        "payment_workflow": "Accept cards; allow ACH or check only with approval and seven extra days to clear. Hold no date until required funds clear.",
        "agreement_template": "Approve a reusable Anata event agreement before choosing or connecting an e-sign provider.",
        "event_calendar": "Create a dedicated Arena calendar owned by Anata; do not use a person’s primary calendar.",
        "transactional_sender": "Use building@anatainc.com as the monitored From and reply-to inbox; keep sending disabled until provider/domain verification succeeds.",
        "effective_date": "Agent fills this automatically from the approved Arena rate plan.",
    }
    owner_categories = {
        "cancellation_policy": "Customer policy",
        "tax_treatment": "Customer policy",
        "setup_price": "Pricing",
        "teardown_price": "Pricing",
        "overtime_rate": "Pricing",
        "payment_workflow": "Payments",
        "agreement_template": "Agreement",
        "event_calendar": "Operations",
        "transactional_sender": "Customer communication",
        "effective_date": "Launch",
    }
    decision_offering_id = str(
        (arena_offering or next(
            (
                item
                for item in offerings
                if item.get("offering_type") == "event"
                and item.get("space_id") == (arena_space or {}).get("id")
            ),
            {},
        )).get("id")
        or ""
    )
    external_setup_keys = {
        "agreement_template",
        "event_calendar",
        "effective_date",
    }

    def render_launch_card(
        index: int,
        definition: tuple[str, str, str, str, str, str],
    ) -> str:
        key, label, required_status, guidance, known_evidence, next_action = definition
        decision = launch_decision_map.get(key, {})
        is_answered = decision.get("status") == required_status
        state_badge = (
            '<span class="badge badge--ok">Answered</span>'
            if is_answered
            else '<span class="badge badge--warn">Setup needed</span>'
        )
        primary_label = (
            "Approved answer" if is_answered else "What remains"
        )
        primary_copy = (
            str(decision.get("value") or "")
            if is_answered
            else owner_recommendations[key]
        )
        secondary_label = (
            "You can change this later"
            if is_answered
            else (
                "Outside setup required"
                if key in external_setup_keys
                else "What we need from you"
            )
        )
        secondary_copy = (
            "Open this card only when the approved policy changes. Agent keeps the previous value in its audit history."
            if is_answered
            else next_action
        )
        action_label = (
            "Change this approved answer"
            if is_answered
            else (
                "Record completed setup"
                if key in external_setup_keys
                else "Answer this question"
            )
        )
        answer_value = _esc(decision.get("value") or "")
        evidence_value = _esc(decision.get("evidence") or "")
        derived_actions = {
            "agreement_template": (
                "/admin/building/contracts/templates",
                "Review agreement templates",
                "Agent marks this complete automatically when the reusable Arena agreement is approved.",
            ),
            "effective_date": (
                "/admin/building/settings#commercial-rate-plans",
                "Review commercial pricing",
                "Agent records the date automatically from the approved Arena rate plan.",
            ),
        }
        if key in derived_actions:
            route, link_label, derived_copy = derived_actions[key]
            action_panel = (
                '<div class="decision-card__action">'
                f'<p class="form-note">{_esc(derived_copy)}</p>'
                f'<a class="secondary decision-card__link" href="{_esc(route)}">'
                f'{_esc(link_label)} →</a></div>'
            )
        else:
            action_panel = f"""<details class="decision-card__action">
            <summary>{action_label}</summary>
            <form class="decision-form" method="post" action="/admin/building/launch-readiness/decisions/{_esc(key)}">
              <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
              <input type="hidden" name="decision_status" value="{_esc(required_status)}">
              <input type="hidden" name="offering_id" value="{_esc(decision_offering_id)}">
              <div class="field field--wide"><label>Your approved answer</label><textarea name="value" required placeholder="Write the exact rule the sales team should follow.">{answer_value}</textarea></div>
              <div class="field field--wide"><label>Who approved this, or where is it documented?</label><input name="evidence" required minlength="8" value="{evidence_value}" placeholder="Example: Approved by David on July 28, 2026"></div>
              <details class="technical-details field--wide"><summary>Technical details</summary><p><strong>Stored status:</strong> {_esc(required_status.replace("_", " "))}</p><p><strong>Existing evidence:</strong> {_esc(decision.get("evidence") or known_evidence)}</p></details>
              <div class="form-actions"><span class="form-note">Saving records the approved rule and audit history. It does not email anyone, charge a card, publish the venue, or change a calendar.</span><button class="primary" type="submit">Save my answer</button></div>
            </form>
          </details>"""
        return f"""<article id="decision-{_esc(key)}" class="decision-card{' decision-card--answered' if is_answered else ''}">
          <div class="decision-card__summary">
            <div class="decision-card__number" aria-hidden="true">{index:02d}</div>
            <div class="decision-card__title">
              <span class="decision-card__category">{_esc(owner_categories[key])}</span>
              <strong>{_esc(owner_questions[key])}</strong>
              <span>{_esc(label)}</span>
            </div>
            <div class="decision-card__state">
              {state_badge}
              <span>{"Saved in Agent" if is_answered else "Not yet verifiable"}</span>
            </div>
          </div>
          <div class="decision-card__evidence">
            <div><span class="evidence-label">{primary_label}</span><p>{_esc(primary_copy)}</p></div>
            <div class="decision-card__next"><span class="evidence-label">{secondary_label}</span><p>{_esc(secondary_copy)}</p></div>
          </div>
          {action_panel}
        </article>"""

    launch_readiness_cards = "".join(
        render_launch_card(index, definition)
        for index, definition in enumerate(launch_definitions, start=1)
    )
    launch_ready_count = sum(
        1
        for key, _, status, _, _, _ in launch_definitions
        if launch_decision_map.get(key, {}).get("status") == status
    )
    launch_remaining_count = len(launch_definitions) - launch_ready_count
    launch_remaining_names = [
        {
            "agreement_template": "reusable agreement",
            "event_calendar": "dedicated calendar",
            "effective_date": "effective launch date",
        }.get(key, label.lower())
        for key, label, required_status, _, _, _ in launch_definitions
        if launch_decision_map.get(key, {}).get("status") != required_status
    ]
    launch_remaining_summary = ", ".join(launch_remaining_names) or "none"
    launch_progress_percent = int(
        (launch_ready_count / len(launch_definitions)) * 100
    )
    launch_status_items = list(launch_status.get("items") or [])
    launch_state_labels = {
        "complete": ("Ready", "badge--ok"),
        "needs_review": ("Needs review", "badge--warn"),
        "external": ("Outside setup", "badge--warn"),
        "blocked": ("Blocked", "badge--bad"),
        "automatic": ("Unlocks automatically", "badge--muted"),
    }

    def render_launch_checklist_item(item: dict[str, Any]) -> str:
        state = str(item.get("state") or "blocked")
        state_label, badge_class = launch_state_labels.get(
            state, ("Blocked", "badge--bad")
        )
        href = str(item.get("href") or "")
        action = (
            f'<a href="{_esc(href)}">{_esc(item.get("action_label") or "Open")}'
            " →</a>"
            if href
            else ""
        )
        return f"""<li class="launch-checklist__item launch-checklist__item--{_esc(state)}">
          <details class="launch-checklist__details">
            <summary>
              <span class="launch-checklist__marker" aria-hidden="true"></span>
              <span class="launch-checklist__body">
                <span class="launch-checklist__title"><strong>{_esc(item.get("label"))}</strong><span class="badge {badge_class}">{_esc(state_label)}</span></span>
                <span class="launch-checklist__summary">{_esc(item.get("summary"))}</span>
              </span>
            </summary>
            <div class="launch-checklist__next"><span><strong>Next:</strong> {_esc(item.get("next_action"))}</span><span><strong>Owner:</strong> {_esc(item.get("owner"))}</span>{action}</div>
          </details>
        </li>"""

    # A building with one bookable room does not need ten rows of finished work
    # on screen. Only what is still outstanding is shown; the rest is one line
    # you can open if you want to check it.
    launch_open_items = [
        item
        for item in launch_status_items
        if str(item.get("state") or "") in {"external", "needs_review", "blocked"}
    ]
    launch_settled_items = [
        item for item in launch_status_items if item not in launch_open_items
    ]
    launch_checklist_html = "".join(
        render_launch_checklist_item(item) for item in launch_open_items
    )
    launch_settled_html = "".join(
        render_launch_checklist_item(item) for item in launch_settled_items
    )
    arena_plan_ready = any(
        item.get("offering_id") == "arena-events"
        and item.get("status") == "approved"
        for item in rate_plans
    )
    # This reconciliation notice named conflicts that are now resolved, so once
    # the Arena plan is approved it was telling the owner something untrue.
    arena_rate_reconciliation_html = "" if arena_plan_ready else f"""
        <div class="alert alert--warning">
          <strong>Arena commercial evidence needs reconciliation.</strong>
          <p>Owner-reconciled draft: 6,000 sq ft, capacity 200. Event night or half day (up to 6 hours) $1,500, full day $2,000. Two full days are $3,500. Each full day after those two is $2,000, and each extra half day or event night is $1,500. No security deposit and no upfront cleaning fee. Custom deals may vary. Late Saturday events that run past midnight are priced hourly and quoted by staff. 50% books the date and the rest is due before the event. Weekday business events are not auto-quoted. Parties are weekends only: Saturday 8:00 AM to midnight, Sunday 8:00 AM to 10:00 PM, except New Year's Eve.</p>
          <p>Correct any conflicting booking-page copy before approval.</p>
          <form class="form-grid" method="post" action="/admin/building/rate-plans/arena-commercial-baseline">
            <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
            <div class="field"><label for="arena-draft-offering">Arena event offering</label><select id="arena-draft-offering" name="offering_id" required><option value="">Choose event offering</option>{event_offering_options}</select></div>
            <div class="field"><label for="arena-draft-effective">Proposed effective date</label><input id="arena-draft-effective" name="effective_from" type="date" required></div>
            <input type="hidden" name="confirmation" value="prepare">
            <div class="form-actions"><span class="form-note">Creates a draft only. It does not approve, publish, send, charge, or write Calendar.</span><button class="secondary" type="submit">Prepare reviewable draft</button></div>
          </form>
        </div>"""
    qualified_event_inquiry_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("name"))} · {_esc(item.get("preferred_date") or "date not set")}</option>'
        for item in inquiries
        if item.get("kind") == "event"
        and str((item.get("lifecycle") or {}).get("stage") or "new")
        in {"qualified", "closed_won"}
    )
    contact_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("full_name") or item.get("email"))}</option>'
        for item in contacts if item.get("status") != "merged"
    )
    offering_names = {
        str(item.get("id") or ""): str(item.get("name") or item.get("id") or "")
        for item in offerings
    }
    def rate_plan_evidence(item: dict[str, Any]) -> str:
        sources = list(item.get("source_evidence") or [])
        conflicts = list(item.get("conflicts") or [])
        if not sources and not conflicts:
            return '<span class="sub">No reconciliation evidence attached.</span>'
        conflict_items = "".join(
            f'<li><strong>{_esc(conflict.get("summary"))}</strong> {_badge(str(conflict.get("status") or "unresolved"))}</li>'
            for conflict in conflicts
        )
        source_items = "".join(
            f'<li>{_esc(source.get("source"))}<span class="sub">{_esc(source.get("classification"))}</span></li>'
            for source in sources
        )
        return (
            '<details class="row-actions"><summary>Evidence and conflicts</summary>'
            f'<strong>Sources</strong><ul>{source_items}</ul>'
            f'<strong>Flags</strong><ul>{conflict_items}</ul></details>'
        )

    def rate_plan_reconciliation_action(item: dict[str, Any]) -> str:
        if item.get("status") not in {"draft", "in_review"}:
            return ""
        forms = []
        for conflict in list(item.get("conflicts") or []):
            if not conflict.get("blocks_rate_plan_approval"):
                continue
            approval_statuses = set(
                conflict.get("approval_resolution_statuses") or []
            )
            if conflict.get("status") in approval_statuses:
                continue
            options = "".join(
                f'<option value="{_esc(status)}">{_esc(str(status).replace("_", " ").title())}</option>'
                for status in list(conflict.get("allowed_resolution_statuses") or [])
            )
            forms.append(f'''<form class="inline-send" method="post" action="/admin/building/rate-plans/{_esc(item.get("id"))}/reconcile-source-conflicts">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <input type="hidden" name="conflict_id" value="{_esc(conflict.get("id"))}">
          <strong>{_esc(conflict.get("summary"))}</strong>
          <select name="resolution_status" required><option value="">Choose disposition</option>{options}</select>
          <input name="resolution_note" required minlength="10" placeholder="Decision or remediation evidence">
          <button class="secondary secondary--small" type="submit">Record this disposition</button>
          <span class="sub">Agent records the selected conflict only. “Reconciled in Agent” remains blocking; provider remediation must have occurred outside this action.</span>
        </form>''')
        return "".join(forms)

    def rate_plan_has_blocking_conflicts(item: dict[str, Any]) -> bool:
        return any(
            conflict.get("blocks_rate_plan_approval")
            and conflict.get("status")
            not in set(conflict.get("approval_resolution_statuses") or [])
            for conflict in list(item.get("conflicts") or [])
        )

    rate_plan_rows = "".join(
        f"""<tr>
          <td><strong>{_esc(item.get("name"))}</strong><span class="sub">{_esc(offering_names.get(str(item.get("offering_id") or ""), item.get("offering_id")))} · v{_esc(item.get("version"))}</span></td>
          <td>{_esc(item.get("currency"))} {int(item.get("unit_amount_cents") or 0) / 100:,.2f}<span class="sub">{_esc(item.get("public_price_display"))} · per {_esc(item.get("booking_unit"))}</span></td>
          <td>{_esc(str(item.get("deposit_type") or "none").title())}<span class="sub">{(
            f'{int(item.get("deposit_percent_bps") or 0) / 100:g}%'
            if item.get("deposit_type") == "percent"
            else (
              f'{_esc(item.get("currency"))} {int(item.get("deposit_amount_cents") or 0) / 100:,.2f}'
              if item.get("deposit_type") == "fixed"
              else "No deposit"
            )
          )}</span></td>
          <td>{_esc(item.get("effective_from"))} – {_esc(item.get("effective_until") or "ongoing")}</td>
          <td>{_badge(str(item.get("status") or "draft"))}<span class="sub">{_esc(item.get("approved_by"))}</span></td>
          <td>{rate_plan_evidence(item)}</td>
          <td>{rate_plan_reconciliation_action(item)}{(
            f'<form class="inline-send" method="post" action="/admin/building/rate-plans/{_esc(item.get("id"))}/approve"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><input name="approval_evidence" placeholder="Note (optional)"><button class="primary secondary--small" type="submit">Approve and lock</button></form>'
            if item.get("status") == "in_review"
            and not rate_plan_has_blocking_conflicts(item)
            else (
              f'<form class="inline-send" method="post" action="/admin/building/rate-plans/{_esc(item.get("id"))}/retire"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><input name="confirmation" required placeholder="RETIRE {_esc(item.get("id"))}"><button class="secondary secondary--small" type="submit">Retire</button></form>'
              if item.get("status") == "approved"
              else (
                '<span class="sub">Resolve each blocking source conflict before approval.</span>'
                if item.get("status") == "in_review"
                else '<span class="sub">Edit draft below</span>'
              )
            )
          )}</td>
        </tr>"""
        for item in rate_plans
    ) or '<tr><td colspan="7"><div class="empty"><strong>No reviewed rate plans yet.</strong><br>Create commercial terms before quoting deposits or cancellation rules.</div></td></tr>'
    billing_account_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("account_name"))}</option>'
        for item in billing_accounts
    )
    reservation_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("space_name"))} · {_esc(item.get("starts_at"))}</option>'
        for item in reservations
    )
    billing_schedule_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("description"))}</strong><span class="sub">{_esc(item.get("schedule_type"))} · {_esc(item.get("billing_account_id"))}</span></td>
          <td>{_esc(str(item.get("currency") or "usd").upper())} {int(item.get("amount_cents") or 0) / 100:,.2f}</td>
          <td>{_esc(item.get("next_invoice_on") or "—")}</td>
          <td>{_badge(str(item.get("status") or "draft"))}</td>
          <td>{(
            f'<form class="inline-send" method="post" action="/admin/building/billing/schedules/{_esc(item.get("id"))}/approve"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><button class="secondary secondary--small" type="submit">Approve and lock</button></form>'
            if item.get("status") == "draft"
            else (
              f'<form class="inline-send" method="post" action="/admin/building/billing/schedules/{_esc(item.get("id"))}/invoice"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><input aria-label="Invoice confirmation" name="confirmation" required placeholder="INVOICE {_esc(item.get("id"))}"><button class="primary secondary--small" type="submit">Create invoice</button></form>'
              if item.get("status") == "approved"
              else '<span class="sub">No action required</span>'
            )
          )}</td>
        </tr>
        """
        for item in billing_schedules
    ) or '<tr><td colspan="5"><div class="empty"><strong>No billing schedules yet.</strong><br>Create a reviewed draft, then approve it before any provider invoice can be created.</div></td></tr>'
    calendar_projection_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("space_name") or item.get("reservation_id"))}</strong><span class="sub">{_esc(item.get("reservation_id"))}</span></td>
          <td>{_esc(item.get("desired_action"))}</td>
          <td>{_badge(str(item.get("status") or "pending"))}<span class="sub">{_esc(item.get("last_error"))}</span></td>
          <td>{_esc(item.get("provider_event_id") or "Not created")}</td>
          <td>{_esc(item.get("updated_at") or "—")}</td>
        </tr>
        """
        for item in calendar_projections
    ) or '<tr><td colspan="5"><div class="empty"><strong>No calendar projections queued.</strong><br>Approved holds and confirmed bookings will appear here automatically.</div></td></tr>'
    checklist_blocks = "".join(
        f"""
        <div class="checklist-group">
          <div class="checklist-head">
            <div><strong>{_esc(checklist.get("title"))}</strong><span class="sub">{_esc(checklist.get("space_name") or checklist.get("reservation_id"))} · due {_esc(checklist.get("due_at") or "not set")} · owner {_esc(checklist.get("assigned_owner") or "unassigned")}</span></div>
            {_badge(str(checklist.get("status") or "open"))}
          </div>
          <div class="table-wrap"><table><thead><tr><th>Operational item</th><th>State</th><th>Required</th><th>Update</th></tr></thead><tbody>
            {''.join(
              f'''<tr>
                <td><strong>{_esc(item.get("label"))}</strong><span class="sub">{_esc(item.get("completion_reason"))}</span></td>
                <td>{_badge(str(item.get("status") or "pending"))}</td>
                <td>{"Yes" if item.get("is_required") else "No"}</td>
                <td><form class="inline-send" method="post" action="/admin/building/checklists/items/{_esc(item.get("id"))}/status"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><select aria-label="Operational item status" name="status"><option value="completed">Complete</option><option value="waived">Waive</option><option value="pending">Reopen</option></select><input aria-label="Reason for waiver or change" name="reason" placeholder="Reason required to waive"><button class="secondary secondary--small" type="submit">Save</button></form></td>
              </tr>'''
              for item in checklist.get("items", [])
            ) or '<tr><td colspan="4"><div class="empty">No checklist items.</div></td></tr>'}
          </tbody></table></div>
          <form class="checklist-add" method="post" action="/admin/building/checklists/{_esc(checklist.get("id"))}/items">
            <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
            <label>Additional operation<input name="label" required placeholder="Add a booking-specific task"></label>
            <label class="check"><input type="checkbox" name="is_required" value="true" checked> Required</label>
            <button class="secondary secondary--small" type="submit">Add item</button>
          </form>
        </div>
        """
        for checklist in checklists
    ) or '<div class="empty"><strong>No operational checklists yet.</strong><br>Confirming an event or workspace automatically creates the appropriate readiness checklist.</div>'
    invoice_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("description"))} · {_esc(str(item.get("currency") or "usd").upper())} {int(item.get("amount_due_cents") or 0) / 100:,.2f}</option>'
        for item in invoices
    )
    open_service_requests = sum(
        1
        for item in service_requests
        if item.get("status") not in {"completed", "cancelled"}
    )
    adjustment_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(str(item.get("adjustment_type") or "").replace("_", " ").title())}</strong><span class="sub">{_esc(item.get("invoice_id"))} · requested by {_esc(item.get("requested_by"))}</span></td>
          <td>{_esc(str(item.get("currency") or "usd").upper())} {int(item.get("amount_cents") or 0) / 100:,.2f}</td>
          <td><span class="sub">{_esc(item.get("reason"))}</span></td>
          <td>{_badge(str(item.get("status") or "requested"))}</td>
          <td>{(
            f'<form class="inline-send" method="post" action="/admin/building/billing/adjustments/{_esc(item.get("id"))}/approve"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><input aria-label="Adjustment approval confirmation" name="confirmation" required placeholder="APPROVE {_esc(item.get("id"))}"><button class="secondary secondary--small" type="submit">Approve</button></form>'
            if item.get("status") == "requested"
            else (
              f'<form class="adjustment-evidence" method="post" action="/admin/building/billing/adjustments/{_esc(item.get("id"))}/evidence"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><select aria-label="Final evidence type" name="status"><option value="provider_confirmed">Provider-confirmed refund</option><option value="accounting_confirmed">Accounting-confirmed credit/write-off</option><option value="voided">Void approved request</option></select><input name="provider_reference" placeholder="Provider reference"><input name="qbo_reference" placeholder="QBO reference"><input name="note" required placeholder="Evidence note"><input aria-label="Evidence confirmation" name="confirmation" required placeholder="CONFIRM {_esc(item.get("id"))}"><button class="secondary secondary--small" type="submit">Record evidence</button></form>'
              if item.get("status") == "approved"
              else '<span class="sub">Evidence recorded</span>'
            )
          )}</td>
        </tr>
        """
        for item in adjustments
    ) or '<tr><td colspan="5"><div class="empty"><strong>No financial adjustments.</strong><br>Refunds, credits, and write-offs begin as reviewed requests and never imply provider or accounting confirmation.</div></td></tr>'
    service_request_rows = "".join(
        f"""
        <tr>
          <td><strong>{_esc(item.get("title"))}</strong><span class="sub">{_esc(str(item.get("category") or "").replace("_", " ").title())} · {_esc(item.get("space_name") or "Building-wide")}</span></td>
          <td>{_badge(str(item.get("priority") or "normal"))}{'<span class="sub">Overdue</span>' if item.get("overdue") else ''}</td>
          <td>{_badge(str(item.get("status") or "new"))}</td>
          <td>{_esc(item.get("assigned_owner") or "Unassigned")}<span class="sub">{_esc(item.get("due_at") or "No due time")}</span></td>
          <td><details class="row-actions"><summary>Update work</summary>
            <form method="post" action="/admin/building/service-requests/{_esc(item.get("id"))}/transition">
              <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
              <label>Next state<select name="target_status" required>{''.join(f'<option value="{_esc(state)}">{_esc(state.replace("_", " ").title())}</option>' for state in item.get("allowed_next", []))}</select></label>
              <label>Assigned owner<input name="assigned_owner" value="{_esc(item.get("assigned_owner"))}"></label>
              <label>Response due (Mountain time)<input name="due_at" type="datetime-local"></label>
              <label>Resolution<input name="resolution" placeholder="Required when completing"></label>
              <label>Reason<input name="reason" required placeholder="Why is the state changing?"></label>
              <button class="secondary secondary--small" type="submit" {'disabled' if not item.get("allowed_next") else ''}>Save update</button>
            </form>
          </details></td>
        </tr>
        """
        for item in service_requests
    ) or '<tr><td colspan="5"><div class="empty"><strong>No service requests.</strong><br>Add maintenance, cleaning, access, internet, or tenant-service work when it is reported.</div></td></tr>'
    priority_items: list[dict[str, Any]] = []
    for item in service_requests:
        if item.get("status") in {"completed", "cancelled"}:
            continue
        priority = str(item.get("priority") or "normal")
        score = {"urgent": 100, "high": 80, "normal": 50, "low": 30}.get(priority, 40)
        if item.get("overdue"):
            score += 30
        priority_items.append({
            "score": score,
            "type": "Service request",
            "title": item.get("title"),
            "detail": (
                f"{priority.title()} · {item.get('status', 'new').replace('_', ' ')}"
                f" · {item.get('assigned_owner') or 'assign an owner'}"
            ),
            "next": "Triage or update the service request",
            "href": "/admin/building/operations",
        })
    open_inquiry_stages = {"new", "responded", "qualified"}
    inquiry_next = {
        "new": "Respond and qualify",
        "responded": "Finish qualification",
        "qualified": "Review the date",
    }
    for item in inquiries:
        lifecycle_stage = str((item.get("lifecycle") or {}).get("stage") or "new")
        if lifecycle_stage not in open_inquiry_stages:
            continue
        if lifecycle_stage == "new":
            score = 95 if item.get("response_overdue") else 70
        elif lifecycle_stage == "responded":
            score = 62
        else:
            score = 58
        priority_items.append({
            "score": score,
            "type": "Inquiry",
            "title": item.get("name") or item.get("email") or item.get("phone") or "Unnamed lead",
            "detail": (
                f"{lifecycle_stage.replace('_', ' ')} · {item.get('kind', 'lead')}"
                f" · {item.get('source', 'unknown source')}"
            ),
            "next": inquiry_next[lifecycle_stage],
            "href": f"/admin/building/inquiries/{item.get('id')}",
        })
    for item in calendar_projections:
        if item.get("status") != "error":
            continue
        priority_items.append({
            "score": 85,
            "type": "Calendar",
            "title": item.get("space_name") or item.get("reservation_id"),
            "detail": item.get("last_error") or "Calendar synchronization failed",
            "next": "Review and retry calendar sync",
            "href": "/admin/building/operations",
        })
    for item in checklists:
        if item.get("status") != "open":
            continue
        remaining = sum(
            1
            for checklist_item in item.get("items", [])
            if checklist_item.get("is_required")
            and checklist_item.get("status") == "pending"
        )
        priority_items.append({
            "score": 55,
            "type": "Readiness",
            "title": item.get("title"),
            "detail": f"{item.get('space_name') or item.get('reservation_id')} · {remaining} required remaining",
            "next": "Complete or explicitly waive required items",
            "href": "/admin/building/operations",
        })
    for item in collections:
        if item.get("status") in {"resolved", "waived"}:
            continue
        priority_items.append({
            "score": 90 if not item.get("assigned_owner") else 72,
            "type": "Collection",
            "title": item.get("account_name") or item.get("invoice_id"),
            "detail": (
                f"{str(item.get('currency') or 'usd').upper()} "
                f"{int(item.get('outstanding_cents') or 0) / 100:,.2f} outstanding"
                f" · {item.get('assigned_owner') or 'unassigned'}"
            ),
            "next": "Assign and schedule follow-up" if not item.get("assigned_owner") else "Complete the next collection action",
            "href": "/admin/building/billing",
        })
    priority_items.sort(key=lambda item: (-int(item["score"]), str(item["title"])))
    inquiry_queue = [item for item in priority_items if item.get("type") == "Inquiry"]
    other_queue = [item for item in priority_items if item.get("type") != "Inquiry"]
    visible_inquiries = inquiry_queue[:40]
    omitted_inquiries = len(inquiry_queue) - len(visible_inquiries)
    visible_queue = visible_inquiries + other_queue[:8]
    visible_queue.sort(key=lambda item: (-int(item["score"]), str(item["title"])))
    priority_rows = "".join(
        f"<tr><td>{_badge(str(item.get('type')))}</td><td><strong>{_esc(item.get('title'))}</strong><span class=\"sub\">{_esc(item.get('detail'))}</span></td><td><a class=\"queue-action\" href=\"{_esc(item.get('href'))}\">{_esc(item.get('next'))} →</a></td></tr>"
        for item in visible_queue
    )
    if omitted_inquiries:
        priority_rows += (
            '<tr><td colspan="3"><a class="queue-action" href="/admin/building/sales">'
            f"{omitted_inquiries} more open leads are on Sales →</a></td></tr>"
        )
    if not priority_rows:
        priority_rows = '<tr><td colspan="3"><div class="empty"><strong>No urgent operating actions.</strong><br>Open leads, failed integrations, readiness work, and service requests will appear here.</div></td></tr>'
    segment_options = "".join(
        f'<option value="{_esc(item.get("id"))}">{_esc(item.get("name"))} ({_esc(item.get("included_count", 0))} eligible)</option>'
        for item in segments
        if item.get("is_active")
    )
    flash = (
        f'<div class="flash flash--ok" role="status">{_esc(notice)}</div>'
        if notice
        else (
            f'<div class="flash flash--error" role="alert">{_esc(error)}</div>'
            if error
            else ""
        )
    )
    visitor_review_html = _front_desk_review_panel(visitor_reviews)

    document = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>{_esc(page_title)} · Building · agent</title>
  {favicons}
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Montserrat:wght@700;800&display=swap" rel="stylesheet">
  <link rel="stylesheet" href="/static/admin.css?v=2">
  <style>
    :root{{--ink:#2B3644;--paper:#F9F7F3;--white:#fff;--sky:#85BBDA;--teal:#18776f;--amber:#9b650e;--border:rgba(43,54,68,.14);}}
    {nav_styles}
    body{{margin:0;background:linear-gradient(180deg,#eef6fa 0,#f9f7f3 320px);color:var(--ink);font-family:"Inter","Segoe UI",sans-serif;}}
    .shell{{max-width:1320px;margin:0 auto;padding:30px 24px 72px;}}
    .page-head{{display:flex;align-items:end;justify-content:space-between;gap:28px;margin-bottom:18px;}}
    .eyebrow{{font-size:12px;font-weight:700;letter-spacing:.15em;text-transform:uppercase;color:#397a9d;}}
    h1,h2{{font-family:"Montserrat",sans-serif;margin:0;letter-spacing:-.045em;}}
    h1{{font-size:clamp(32px,3.5vw,46px);margin-top:6px;}} h2{{font-size:22px;}}
    .purpose{{max-width:700px;color:rgba(43,54,68,.7);line-height:1.6;margin:12px 0 0;}}
    .site-link{{display:inline-flex;min-height:42px;align-items:center;padding:0 16px;border:1px solid var(--border);border-radius:9px;background:#fff;color:var(--ink);font-weight:700;text-decoration:none;}}
    .metrics{{display:grid;grid-template-columns:repeat(4,1fr);border:1px solid var(--border);border-radius:14px;background:#fff;overflow:hidden;}}
    .metric{{padding:16px 20px;border-right:1px solid var(--border);}} .metric:last-child{{border:0;}}
    .metric span{{display:block;font-size:12px;color:rgba(43,54,68,.6);text-transform:uppercase;letter-spacing:.08em;}}
    .metric strong{{display:block;font-family:"Montserrat";font-size:26px;margin-top:5px;}}
    .notice{{margin-top:18px;padding:16px 18px;border:1px solid rgba(155,101,14,.28);border-radius:12px;background:#fff8e8;line-height:1.55;}}
    .daily-guide{{display:none;grid-template-columns:repeat(3,minmax(0,1fr));margin-top:18px;border:1px solid var(--border);border-radius:14px;background:#fff;overflow:hidden;}}
    .daily-guide__item{{padding:17px 19px;border-right:1px solid var(--border);}}
    .daily-guide__item:last-child{{border-right:0;}}
    .daily-guide__item span{{display:block;color:#397a9d;font-size:10px;font-weight:800;letter-spacing:.09em;text-transform:uppercase;}}
    .daily-guide__item strong{{display:block;margin-top:5px;font-size:14px;}}
    .daily-guide__item p{{margin:4px 0 0;color:rgba(43,54,68,.62);font-size:12px;line-height:1.45;}}
    .workspace-nav{{position:sticky;top:0;z-index:8;display:flex;align-items:center;gap:6px;margin:14px 0 0;padding:8px;border:1px solid var(--border);border-radius:12px;background:rgba(255,255,255,.96);box-shadow:0 8px 24px rgba(43,54,68,.07);overflow-x:auto;scrollbar-width:thin;}}
    .workspace-nav a{{display:inline-flex;align-items:center;min-height:36px;padding:0 12px;border-radius:7px;color:rgba(43,54,68,.72);font-size:13px;font-weight:700;text-decoration:none;white-space:nowrap;}}
    .workspace-nav a:hover,.workspace-nav a:focus-visible{{background:#eef6fa;color:var(--ink);}}
    .workspace-nav a[aria-current="page"]{{background:var(--ink);color:#fff;}}
    .building-view{{display:none;}}
    body.view-today .view-today,
    body.view-sales .view-sales,
    body.view-bookings .view-bookings,
    body.view-operations .view-operations,
    body.view-billing .view-billing,
    body.view-contacts .view-contacts,
    body.view-catalog .view-catalog,
    body.view-settings .view-settings{{display:block;}}
    body:not(.view-today) .today-only{{display:none;}}
    body.view-sales #incoming-inquiries{{order:1;}} body.view-sales #add-assisted-lead{{order:2;}} body.view-sales #building-tours{{order:3;}}
    body.view-bookings #bookings-and-holds{{order:1;}} body.view-bookings #review-event-date{{order:2;}}
    .flash{{margin:0 0 18px;padding:14px 16px;border-radius:10px;font-weight:700;}} .flash--ok{{background:#e4f4f1;color:#11665f;border:1px solid #acd8d2;}} .flash--error{{background:#fff0ed;color:#8b2f23;border:1px solid #e4b3aa;}}
    .grid{{display:grid;grid-template-columns:1fr 1fr;gap:20px;margin-top:20px;}}
    .panel{{background:#fff;border:1px solid var(--border);border-radius:14px;overflow:hidden;}}
    .panel--wide{{grid-column:1/-1;}} .panel-head{{display:flex;align-items:center;justify-content:space-between;padding:20px 22px;border-bottom:1px solid var(--border);}}
    .panel-head p{{margin:4px 0 0;color:rgba(43,54,68,.62);font-size:13px;}}
    .count{{font-variant-numeric:tabular-nums;font-weight:700;color:#397a9d;}}
    .table-wrap{{overflow:auto;}} table{{width:100%;border-collapse:collapse;font-size:14px;}}
    th{{padding:12px 18px;text-align:left;background:#f8f8f6;color:rgba(43,54,68,.62);font-size:11px;text-transform:uppercase;letter-spacing:.08em;}}
    td{{padding:15px 18px;border-top:1px solid rgba(43,54,68,.09);vertical-align:top;}}
    .sub{{display:block;margin-top:4px;color:rgba(43,54,68,.58);font-size:12px;max-width:380px;}}
    .queue-action{{display:inline-flex;align-items:center;min-height:36px;padding:0 11px;border-radius:8px;background:#eef6fa;color:#285f7b;font-size:12px;font-weight:800;text-decoration:none;}}
    .queue-action:hover,.queue-action:focus-visible{{background:#dcecf4;color:var(--ink);}}
    .badge{{display:inline-block;border-radius:99px;padding:5px 8px;font-size:11px;font-weight:700;text-transform:capitalize;background:#edf0f2;}}
    .badge--ok{{background:#e4f4f1;color:#11665f;}} .badge--warn{{background:#fff0d2;color:#845407;}} .badge--bad{{background:#fff0ed;color:#8b2f23;}} .badge--muted{{background:#edf0f2;color:#56616d;}}
    .empty{{padding:18px 0;color:rgba(43,54,68,.62);line-height:1.55;}}
    .form-grid{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px;padding:20px 22px;}} .field{{display:grid;gap:6px;}} .field--wide{{grid-column:1/-1;}}
    .field-help{{color:var(--agent-ink-muted,#5d6977);font-size:12px;line-height:1.45;}}
    .form-grid details.advanced-disclosure>summary,.field.advanced-disclosure>summary{{padding:6px 0;}}
    details.advanced-disclosure .form-grid{{padding:12px 0 0;}}
    #building-performance .advanced-disclosure>.grid,#building-performance .advanced-disclosure>.table-wrap{{margin-inline:22px;}}
    #building-performance .advanced-disclosure>.sub{{margin:0 22px 16px;}}
    .lead-cal{{display:grid;gap:14px;padding:0 22px 18px;}}
    .lead-cal__bar{{display:flex;align-items:center;justify-content:space-between;gap:12px;}}
    .lead-cal__bar strong{{font:800 1rem/1 Montserrat,sans-serif;}}
    .lead-cal__nav{{display:inline-flex;align-items:center;justify-content:center;min-width:38px;min-height:38px;border:1px solid var(--border);border-radius:8px;color:#397a9d;font-weight:800;text-decoration:none;}}
    .lead-cal__grid{{width:100%;border-collapse:collapse;table-layout:fixed;}}
    .lead-cal__grid th{{padding:6px 0;background:transparent;color:rgba(43,54,68,.62);font-size:11px;text-transform:uppercase;letter-spacing:.04em;text-align:center;}}
    .lead-cal__grid abbr{{text-decoration:none;border:0;}}
    .lead-cal__day{{padding:2px;vertical-align:top;}}
    .lead-cal__day>span{{display:grid;gap:2px;align-content:start;min-height:58px;padding:6px;border:1px solid var(--border);border-radius:8px;}}
    .lead-cal__num{{font-weight:800;font-size:13px;}}
    .lead-cal__note{{color:rgba(43,54,68,.62);font-size:10px;line-height:1.25;}}
    .lead-cal__day--pending>span{{background:#fff6e5;border-color:#e6c384;}}
    .lead-cal__day--booked>span{{background:#eceff3;border-color:#c3cbd6;color:rgba(43,54,68,.62);}}
    .lead-cal__day--external>span{{background:#f4f1fa;border-color:#cec3e6;color:rgba(43,54,68,.62);}}
    .lead-cal__day--headsup>span{{background:#fffdf2;border-color:#ded7a8;}}
    .lead-cal__day.is-outside>span{{opacity:.45;}}
    .lead-cal__day.is-past>span{{opacity:.35;}}
    .lead-cal__day.is-today .lead-cal__num{{color:#397a9d;}}
    .lead-cal__legend{{display:flex;flex-wrap:wrap;gap:8px;}}
    .lead-cal__key{{display:inline-flex;align-items:center;gap:6px;padding:3px 9px;border:1px solid var(--border);border-radius:999px;font-size:11px;font-weight:700;color:rgba(43,54,68,.62);}}
    .lead-cal__key--pending{{background:#fff6e5;border-color:#e6c384;}}
    .lead-cal__key--booked{{background:#eceff3;border-color:#c3cbd6;}}
    .lead-cal__key--external{{background:#f4f1fa;border-color:#cec3e6;}}
    .lead-cal__key--headsup{{background:#fffdf2;border-color:#ded7a8;}}
    .lead-cal__warning{{margin:0;padding:10px 12px;border:1px solid #e6c384;border-radius:8px;background:#fff6e5;font-size:12px;}}
    @media(max-width:600px){{.lead-cal{{padding-inline:14px;}}.lead-cal__day>span{{min-height:44px;padding:4px;}}.lead-cal__note{{display:none;}}}}
    .req{{color:#9a5a4e;font-weight:700;}}
    /* display:block, because .field is a grid and would put the asterisk on its own row. */
    .form-legend{{display:block;margin:0;color:var(--agent-ink-muted,#5d6977);font-size:12px;}}
    /* A dollar sign inside the box, so nobody has to read the hint to know the unit. */
    .money-input{{position:relative;display:block;}}
    .money-input__symbol{{position:absolute;left:12px;top:50%;transform:translateY(-50%);color:var(--agent-ink-muted,#5d6977);pointer-events:none;}}
    .money-input>input{{width:100%;padding-left:26px;}}
    /* Conditional fields start visible so the form still works without JavaScript. */
    .field[hidden]{{display:none;}}
    label{{font-size:12px;font-weight:700;color:rgba(43,54,68,.72);}} input,select,textarea{{box-sizing:border-box;width:100%;min-height:42px;border:1px solid rgba(43,54,68,.22);border-radius:8px;background:#fff;padding:10px 11px;color:var(--ink);font:inherit;}} textarea{{min-height:92px;resize:vertical;}} input:focus,select:focus,textarea:focus{{outline:3px solid rgba(133,187,218,.34);border-color:#397a9d;}}
    .contact-line{{display:block;margin-top:4px;color:#2f6d8d;font-size:13px;font-weight:700;text-decoration:none;}} .contact-line:hover,.contact-line:focus-visible{{text-decoration:underline;}} .contact-line--muted{{font-weight:600;font-size:12px;color:rgba(43,54,68,.66);}}
    .request-detail{{display:grid;gap:3px;margin-top:7px;max-width:340px;}} .request-line{{display:grid;grid-template-columns:minmax(0,.62fr) minmax(0,1fr);gap:8px;font-size:12px;line-height:1.45;}} .request-label{{color:rgba(43,54,68,.58);}} .request-value{{color:var(--ink);overflow-wrap:anywhere;}}
    .check{{display:flex;align-items:center;gap:9px;font-size:13px;}} .check input{{width:18px;min-height:18px;}} .check-stack{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px 14px;padding:11px;border:1px solid rgba(43,54,68,.14);border-radius:8px;}} .form-actions{{grid-column:1/-1;display:flex;align-items:center;justify-content:space-between;gap:14px;border-top:1px solid var(--border);padding-top:16px;}} .form-note{{font-size:12px;color:rgba(43,54,68,.62);line-height:1.45;}} .primary,.secondary{{min-height:42px;border:0;border-radius:8px;background:var(--ink);color:#fff;padding:0 17px;font-weight:700;cursor:pointer;}} .primary:hover{{background:#17222d;}} .secondary{{border:1px solid var(--border);background:#fff;color:var(--ink);}} .secondary--small{{min-height:34px;padding:0 11px;font-size:12px;white-space:nowrap;}} .action-stack{{display:grid;gap:7px;min-width:210px;}} .inline-send{{display:flex;gap:6px;align-items:center;}} .inline-send input{{min-height:34px;padding:7px 8px;font-size:12px;}}
    .lead-filters{{display:grid;grid-template-columns:minmax(220px,1.5fr) repeat(3,minmax(130px,.7fr)) auto auto;gap:10px;align-items:end;padding:14px 18px;border-top:1px solid var(--border);background:rgba(240,247,250,.55);}} .lead-filters label{{display:grid;gap:5px;font-size:12px;font-weight:700;}} .lead-filters .sub{{grid-column:1/-1;}}
    .row-actions{{min-width:220px;}} .row-actions summary{{cursor:pointer;font-weight:700;color:#397a9d;}} .row-actions form{{display:grid;gap:7px;margin-top:10px;padding:10px;border:1px solid var(--border);border-radius:9px;background:#f8f8f6;}} .row-actions label{{display:grid;gap:4px;}} .row-actions input,.row-actions select,.row-actions textarea{{min-height:34px;padding:7px 8px;font-size:12px;}}
    .lead-menu{{position:relative;}} .lead-menu>summary{{list-style:none;cursor:pointer;width:44px;height:44px;display:grid;place-items:center;border:1px solid var(--border);border-radius:10px;font-weight:800;letter-spacing:.12em;}} .lead-menu>summary::-webkit-details-marker{{display:none;}} .lead-menu[open]{{z-index:3;}} .lead-menu__panel{{position:absolute;right:0;top:46px;min-width:180px;display:grid;gap:8px;padding:10px;background:#fff;border:1px solid var(--border);border-radius:12px;box-shadow:0 12px 28px rgba(43,54,68,.12);}} .lead-menu__panel a,.lead-menu__panel button{{min-height:40px;text-align:left;}} .lead-menu__panel form{{margin:0;}}
    .interview-workspace{{min-width:min(640px,80vw);}} .interview-grid{{grid-template-columns:repeat(2,minmax(0,1fr))!important;max-height:70vh;overflow:auto;}} .interview-grid>p,.interview-grid>button,.interview-grid>.sub{{grid-column:1/-1;}} .sequence-list{{display:grid;gap:8px;margin:10px 0 0;padding-left:20px;}} .sequence-list .sub{{display:block;}}
    .decision-list{{display:grid;gap:12px;padding:18px 20px;background:#f8fafb;}}
    .decision-card{{border:1px solid var(--border);border-radius:12px;background:#fff;overflow:hidden;}}
    .decision-card--answered{{border-color:rgba(24,119,111,.28);}} .decision-card--answered .decision-card__number{{background:#e4f4f1;color:#11665f;}}
    .decision-card__summary{{display:grid;grid-template-columns:42px minmax(220px,.8fr) minmax(180px,.45fr);gap:14px;align-items:center;padding:17px 18px;}}
    .decision-card__number{{display:grid;place-items:center;width:36px;height:36px;border-radius:50%;background:#edf5f9;color:#397a9d;font:800 12px "Montserrat",sans-serif;}}
    .decision-card__title strong{{display:block;margin-top:3px;font-size:16px;}} .decision-card__title>span:not(.decision-card__category),.decision-card__state span{{display:block;margin-top:4px;color:rgba(43,54,68,.59);font-size:12px;line-height:1.4;}}
    .decision-card__category{{display:block;color:#397a9d;font-size:10px;font-weight:800;letter-spacing:.09em;text-transform:uppercase;}}
    .decision-card__state{{justify-self:end;max-width:240px;text-align:right;}}
    .decision-card__evidence{{display:grid;grid-template-columns:1fr 1fr;border-top:1px solid var(--border);background:#fbfbf9;}}
    .decision-card__evidence>div{{padding:14px 18px;}} .decision-card__evidence>div+div{{border-left:1px solid var(--border);}}
    .decision-card__evidence p{{margin:5px 0 0;color:rgba(43,54,68,.7);font-size:12px;line-height:1.5;}}
    .decision-card__next{{background:#f4f9fc;}} .evidence-label{{font-size:10px;font-weight:800;letter-spacing:.1em;text-transform:uppercase;color:#397a9d;}}
    .decision-card__action{{border-top:1px solid var(--border);}} .decision-card__action>summary{{padding:13px 18px;cursor:pointer;color:#397a9d;font-size:12px;font-weight:800;list-style-position:inside;}}
    .decision-card__action[open]>summary{{background:#eef6fa;}} .decision-form{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:13px;padding:17px 18px;border-top:1px solid var(--border);}}
    div.decision-card__action{{display:flex;align-items:center;justify-content:space-between;gap:14px;padding:13px 18px;}} .decision-card__link{{display:inline-flex;align-items:center;white-space:nowrap;text-decoration:none;}}
    .technical-details{{padding:12px 14px;border:1px dashed var(--border);border-radius:8px;background:#fbfbf9;}} .technical-details summary{{cursor:pointer;color:rgba(43,54,68,.68);font-size:12px;font-weight:700;}} .technical-details p{{margin:8px 0 0;color:rgba(43,54,68,.65);font-size:12px;line-height:1.45;}}
    .launch-checklist{{margin:0;padding:0;list-style:none;border-top:1px solid var(--border);}}
    .launch-checklist__item{{border-bottom:1px solid var(--border);background:#fff;}}
    .launch-checklist__item:last-child{{border-bottom:0;}}
    .launch-checklist__details>summary{{display:grid;grid-template-columns:12px minmax(0,1fr);gap:14px;padding:15px 20px;cursor:pointer;list-style:none;}}
    .launch-checklist__details>summary::-webkit-details-marker{{display:none;}}
    .launch-checklist__details>summary:focus-visible{{outline:3px solid rgba(57,122,157,.35);outline-offset:-3px;}}
    .launch-checklist__details[open]>summary{{background:#f8fbfc;}}
    .launch-checklist__marker{{width:10px;height:10px;margin-top:7px;border-radius:50%;background:#d08b2f;box-shadow:0 0 0 4px rgba(208,139,47,.12);}}
    .launch-checklist__item--complete .launch-checklist__marker{{background:#18776f;box-shadow:0 0 0 4px rgba(24,119,111,.12);}}
    .launch-checklist__item--blocked .launch-checklist__marker{{background:#b94f45;box-shadow:0 0 0 4px rgba(185,79,69,.12);}}
    .launch-checklist__item--automatic .launch-checklist__marker{{background:#6e7f8b;box-shadow:0 0 0 4px rgba(110,127,139,.12);}}
    .launch-checklist__title{{display:flex;align-items:center;justify-content:space-between;gap:12px;}}
    .launch-checklist__title>strong{{font:800 15px "Montserrat",sans-serif;}}
    .launch-checklist__summary{{display:block;margin-top:5px;color:rgba(43,54,68,.72);font-size:13px;line-height:1.45;}}
    .launch-checklist__next{{display:flex;align-items:center;flex-wrap:wrap;gap:8px 18px;padding:11px 20px 14px 46px;border-top:1px solid var(--border);background:#fbfbf9;color:rgba(43,54,68,.67);font-size:12px;line-height:1.45;}}
    .launch-checklist__next a{{margin-left:auto;color:#397a9d;font-weight:800;white-space:nowrap;}}
    .saved-policy-disclosure{{border-top:1px solid var(--border);}}
    .saved-policy-disclosure>summary{{padding:16px 20px;cursor:pointer;color:#397a9d;font-size:13px;font-weight:800;}}
    .advanced-tools{{border-style:dashed;}} .advanced-tools>.panel-head{{background:#fbfbf9;}} .advanced-label{{display:inline-flex;margin-left:8px;padding:3px 7px;border-radius:99px;background:#edf0f2;color:#56616d;font-size:10px;font-weight:800;letter-spacing:.06em;text-transform:uppercase;vertical-align:middle;}}
    .task-creator>summary{{display:flex;align-items:center;justify-content:space-between;min-height:48px;padding:0 22px;cursor:pointer;list-style:none;color:#397a9d;font-size:13px;font-weight:800;}} .task-creator>summary::-webkit-details-marker{{display:none;}} .task-creator>summary::after{{content:"Open";font-size:11px;color:rgba(43,54,68,.56);}} .task-creator[open]>summary{{border-bottom:1px solid var(--border);background:#f4f9fc;}} .task-creator[open]>summary::after{{content:"Close";}}
    .setup-workspace{{grid-column:1/-1;border:1px solid var(--border);border-radius:14px;background:#f7fafb;overflow:hidden;}}
    .setup-workspace>summary{{display:flex;align-items:center;justify-content:space-between;gap:20px;padding:20px 22px;cursor:pointer;list-style:none;}}
    .setup-workspace>summary::-webkit-details-marker{{display:none;}}
    .setup-workspace>summary strong{{display:block;font:700 18px "Montserrat",sans-serif;}}
    .setup-workspace>summary span{{display:block;margin-top:4px;color:rgba(43,54,68,.62);font-size:13px;}}
    .setup-workspace>summary::after{{content:"Open setup";flex:none;color:#397a9d;font-size:12px;font-weight:800;}}
    .setup-workspace[open]>summary{{border-bottom:1px solid var(--border);background:#eef6fa;}}
    .setup-workspace[open]>summary::after{{content:"Close setup";}}
    .setup-workspace__content{{display:grid;grid-template-columns:1fr 1fr;gap:20px;padding:20px;}}
    .advanced-disclosure>summary{{padding:16px 22px;cursor:pointer;color:#397a9d;font-size:13px;font-weight:800;list-style-position:inside;}} .advanced-disclosure[open]>summary{{border-bottom:1px solid var(--border);background:#f4f9fc;}}
    .roster-preview{{max-height:260px;overflow:auto;margin:10px 0 0;padding:10px 10px 10px 28px;border:1px solid var(--border);border-radius:8px;background:#f8f8f6;font-size:12px;line-height:1.6;min-width:320px;}}
    .checklist-list{{display:grid;gap:14px;padding:18px 22px;}} .checklist-group{{border:1px solid var(--border);border-radius:10px;overflow:hidden;}} .checklist-head{{display:flex;align-items:center;justify-content:space-between;gap:16px;padding:15px 16px;background:#f8f8f6;}} .checklist-add{{display:grid;grid-template-columns:minmax(220px,1fr) auto auto;align-items:end;gap:10px;padding:12px 16px;border-top:1px solid var(--border);}} .checklist-add label:first-of-type{{display:grid;gap:5px;}}
    .media-space{{border:1px solid var(--border);border-radius:10px;overflow:hidden;background:#fff;}} .media-space>summary{{cursor:pointer;list-style:none;}} .media-space>summary::-webkit-details-marker{{display:none;}} .media-space__action{{color:#397a9d;font-size:12px;font-weight:800;}} .media-space[open] .media-space__action{{color:rgba(43,54,68,.58);}} .media-space[open]>summary{{border-bottom:1px solid var(--border);}}
    .adjustment-evidence{{display:grid;grid-template-columns:repeat(2,minmax(130px,1fr));gap:6px;min-width:360px;}} .adjustment-evidence button{{justify-self:start;}}
    @media(max-width:900px){{.metrics{{grid-template-columns:1fr 1fr}}.metric:nth-child(2){{border-right:0}}.metric:nth-child(-n+2){{border-bottom:1px solid var(--border)}}.daily-guide{{grid-template-columns:1fr}}.daily-guide__item{{border-right:0;border-bottom:1px solid var(--border)}}.daily-guide__item:last-child{{border-bottom:0}}.grid,.setup-workspace__content{{grid-template-columns:1fr}}.panel--wide{{grid-column:auto}}}}
    @media(max-width:700px){{.decision-card__summary{{grid-template-columns:42px minmax(0,1fr)}}.decision-card__state{{grid-column:2;justify-self:start;text-align:left;max-width:none}}.decision-card__evidence{{grid-template-columns:1fr}}.decision-card__evidence>div+div{{border-left:0;border-top:1px solid var(--border)}}.request-line{{grid-template-columns:1fr;gap:0}}.request-label{{font-size:11px}}}}
    @media(max-width:600px){{.page-head,.panel-head{{align-items:start;flex-direction:column}}.panel-head{{gap:9px;padding:18px}}.metric{{padding:14px 15px}}.metric strong{{font-size:22px}}.shell{{padding:24px 16px 60px}}.workspace-nav{{margin-inline:-4px}}.form-grid,.decision-form,.interview-grid{{grid-template-columns:1fr!important}}.interview-workspace{{min-width:min(300px,80vw)}}.field--wide{{grid-column:auto}}.form-actions{{grid-column:auto;align-items:stretch;flex-direction:column}}.checklist-add{{grid-template-columns:1fr;align-items:stretch}}.lead-filters{{grid-template-columns:1fr}}.lead-filters .secondary{{width:100%}}}}
  </style>
</head>
<body class="app app--operator view-{_esc(view)}">
  {nav}
  <main id="agent-main-content" class="shell app-container app-page" tabindex="-1">
    {flash}
    <header class="page-head">
      <div>
        <div class="eyebrow">Building operations</div>
        <h1>{_esc(page_title)}</h1>
        <p class="purpose">{_esc(page_purpose)}</p>
      </div>
      <a class="site-link" href="https://anatabuilding.com" target="_blank" rel="noreferrer">Open public site ↗</a>
    </header>
    <section class="metrics today-only" aria-label="Building summary">
      <div class="metric"><span>Available spaces</span><strong>{availability.get("available", 0)}</strong></div>
      <div class="metric"><span>Needs response</span><strong>{needs_response}</strong></div>
      <div class="metric"><span>Tenant relationships</span><strong>{active_tenants}</strong></div>
      <div class="metric"><span>Open invoicing</span><strong>${open_invoice_cents / 100:,.0f}</strong></div>
    </section>
    <section class="daily-guide today-only" aria-label="How Building Control helps your team">
      <div class="daily-guide__item"><span>Start here</span><strong>Work the Today queue</strong><p>It brings overdue leads, customer blockers, payment follow-up, and building tasks into one list.</p></div>
      <div class="daily-guide__item"><span>Move sales forward</span><strong>Use Sales and Bookings</strong><p>Qualify inquiries, schedule tours, review dates, prepare holds, and advance approved next steps.</p></div>
      <div class="daily-guide__item"><span>Keep delivery on track</span><strong>Use Billing and Operations</strong><p>See what is unpaid, incomplete, or needs staff attention before access and event day.</p></div>
    </section>
    <nav class="workspace-nav" aria-label="Building Control sections">{workspace_navigation}</nav>
    <div class="grid">
      <section class="panel panel--wide building-view view-today" id="arena-calendar-today"><div class="panel-head"><div><h2>Arena calendar</h2><p>Open, held, and booked days for the month. Choosing a date still happens on the lead.</p></div></div>{arena_calendar_today}</section>
      <section class="panel panel--wide building-view view-today" id="operator-queue"><div class="panel-head"><div><h2>Today</h2><p>The customer, revenue, readiness, and building actions that need attention first. Open sales leads stay on this list until they are won or lost.</p></div><span class="count">{len(visible_queue)} actions</span></div><div class="table-wrap"><table><thead><tr><th>Workstream</th><th>What needs attention</th><th>Next action</th></tr></thead><tbody>{priority_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-today" id="building-performance">
        <div class="panel-head"><div><h2>Building performance</h2><p>Sales, utilization, collected cash, and overdue receivables. Missing evidence stays visibly missing.</p></div><span class="count">{_esc(inquiry_metrics.get("total", 0))} inquiries</span></div>
        <div class="metrics" aria-label="Building performance summary">
          <div class="metric"><span>Median first response</span><strong>{_metric_value(inquiry_metrics.get("median_first_response_hours"), suffix=" hr")}</strong></div>
          <div class="metric"><span>30-day scheduled utilization</span><strong>{_pct(operation_metrics.get("scheduled_utilization_30d"))}</strong></div>
          <div class="metric"><span>Posted collected cash</span><strong>${int(finance_metrics.get("posted_collected_cents") or 0) / 100:,.0f}</strong></div>
          <div class="metric"><span>Overdue receivables</span><strong>${int(finance_metrics.get("overdue_cents") or 0) / 100:,.0f}</strong></div>
          <div class="metric"><span>Overdue event work</span><strong>{int(operation_metrics.get("overdue_required_item_count") or 0)}</strong></div>
          <div class="metric"><span>Unowned event work</span><strong>{int(operation_metrics.get("unowned_required_item_count") or 0)}</strong></div>
        </div>
        <details class="advanced-disclosure">
          <summary>View funnel and source detail</summary>
          <div class="grid">
            <div><h3>Workspace funnel</h3><div class="table-wrap"><table><thead><tr><th>Stage reached</th><th>Count</th></tr></thead><tbody>{workspace_funnel_rows}</tbody></table></div></div>
            <div><h3>Event funnel</h3><div class="table-wrap"><table><thead><tr><th>Stage reached</th><th>Count</th></tr></thead><tbody>{event_funnel_rows}</tbody></table></div></div>
          </div>
          <div class="table-wrap"><table><thead><tr><th>Lead source</th><th>Inquiries</th><th>Invoiced</th><th>Posted collected</th></tr></thead><tbody>{source_performance_rows}</tbody></table></div>
          <p class="sub">Hold expiration: {_pct(operation_metrics.get("hold_expiration_rate"))} · Contract cycle: {_metric_value(operation_metrics.get("median_contract_cycle_hours"), suffix=" hr")} · Deposit cycle: {_metric_value(operation_metrics.get("median_deposit_cycle_hours"), suffix=" hr")} · Delivery feedback: {_esc(str(campaign_metrics.get("delivery_feedback") or "not configured").replace("_", " "))} · Campaign engagement telemetry: {_esc(str(campaign_metrics.get("engagement_tracking") or "not configured").replace("_", " "))}</p>
        </details>
      </section>
      <details class="setup-workspace building-view view-settings" id="building-setup">
        <summary><span><strong>Arena setup and administration</strong><span>{launch_ready_count} of {len(launch_status_items)} launch requirements are complete. Open this only to change business rules or finish provider setup.</span></span></summary>
        <div class="setup-workspace__content">
      <section class="panel panel--wide" id="arena-launch-readiness">
        <div class="panel-head"><div><h2>{"Nothing left to finish" if not launch_open_items else "What still needs finishing"}</h2><p>{"Everything Agent can check is done." if not launch_open_items else "Everything else is done. These are the only items left, and each one waits on someone outside Agent."}</p></div><span class="count">{len(launch_open_items)} left</span></div>
        <ol class="launch-checklist">{launch_checklist_html}</ol>
        <details class="saved-policy-disclosure">
          <summary>Already done ({len(launch_settled_items)} of {len(launch_status_items)})</summary>
          <ol class="launch-checklist">{launch_settled_html}</ol>
        </details>
        <details class="saved-policy-disclosure">
          <summary>Change a saved business rule</summary>
          <p class="form-note">Open a card only when the approved policy itself changes.</p>
          <div class="decision-list">{launch_readiness_cards}</div>
        </details>
      </section>
      <section class="panel panel--wide" id="commercial-rate-plans">
        <div class="panel-head"><div><h2>Commercial rate plans</h2><p>Version pricing, deposits, included items, and cancellation terms. Approved versions are locked.</p></div><span class="count">{len(rate_plans)} versions</span></div>
        {arena_rate_reconciliation_html}
        <div class="table-wrap"><table><thead><tr><th>Plan</th><th>Price</th><th>Deposit</th><th>Effective</th><th>State</th><th>Evidence</th><th>Review action</th></tr></thead><tbody>{rate_plan_rows}</tbody></table></div>
        <details class="advanced-disclosure">
          <summary>Open manual rate-plan editor</summary>
        <form class="form-grid" method="post" action="/admin/building/rate-plans">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <p class="field field--wide form-legend" id="rate-required-note">Fields marked <span class="req">*</span> are needed before you can save.</p>
          <div class="field"><label for="rate-offering">What are you pricing? <span class="req" aria-hidden="true">*</span></label><select id="rate-offering" name="offering_id" required><option value="">Choose one</option>{offering_options}</select></div>
          <div class="field"><label for="rate-name">Name this price list <span class="req" aria-hidden="true">*</span></label><input id="rate-name" name="name" required placeholder="Arena standard" aria-describedby="rate-name-help"><small class="field-help" id="rate-name-help">Only your team sees this.</small></div>
          <div class="field"><label for="rate-amount">Price <span class="req" aria-hidden="true">*</span></label><div class="money-input"><span class="money-input__symbol" aria-hidden="true">$</span><input id="rate-amount" name="unit_amount" inputmode="decimal" placeholder="1500.00" required aria-describedby="rate-amount-help"></div><small class="field-help" id="rate-amount-help">In dollars. Type 1500 for $1,500, not 150000. Put 0 here when the day portions carry the price. Do not type an hourly dollar amount. Late Saturday events past midnight are quoted by staff.</small></div>
          <div class="field"><label for="rate-unit">Charged per</label><select id="rate-unit" name="booking_unit" aria-describedby="rate-unit-help"><option value="hour">Hour</option><option value="day">Day</option><option value="day_portion">Day portion</option><option value="month">Month</option><option value="event">Event</option><option value="term">Term</option><option value="custom">Something else</option></select><small class="field-help" id="rate-unit-help">Offices are monthly. The Arena is a day portion: an event night or half day, or a full day. Extra days add those same rates.</small></div>
          <div class="field"><label for="rate-minimum">Smallest booking you will take</label><input id="rate-minimum" name="minimum_units" type="number" min="1" value="1" aria-describedby="rate-minimum-help"><small class="field-help" id="rate-minimum-help">The Arena's smallest published block is a half day, up to 6 hours.</small></div>
          <div class="field"><label for="rate-public-price">What customers see</label><input id="rate-public-price" name="public_price_display" placeholder="Half day $1,500 · Full day $2,000" aria-describedby="rate-public-price-help"><small class="field-help" id="rate-public-price-help">Your words, shown on the website.</small></div>
          <div class="field"><label for="rate-deposit-type">Do you take a deposit?</label><select id="rate-deposit-type" name="deposit_type"><option value="none">No deposit</option><option value="percent">Yes, a percentage</option><option value="fixed">Yes, a set amount</option></select></div>
          <div class="field" data-show-when-deposit="percent"><label for="rate-deposit-percent">Percent due to book the date</label><input id="rate-deposit-percent" name="deposit_percent" type="number" min="0" max="100" step="0.01" value="0" aria-describedby="rate-deposit-percent-help"><small class="field-help" id="rate-deposit-percent-help">The Arena is 50. That half books the date. The other half is due before the event. There is no security deposit.</small></div>
          <div class="field" data-show-when-deposit="fixed"><label for="rate-deposit-amount">Deposit amount</label><div class="money-input"><span class="money-input__symbol" aria-hidden="true">$</span><input id="rate-deposit-amount" name="deposit_amount" inputmode="decimal" placeholder="0.00" aria-describedby="rate-deposit-amount-help"></div><small class="field-help" id="rate-deposit-amount-help">In dollars.</small></div>
          <div class="field"><label for="rate-tax-status">Tax</label><select id="rate-tax-status" name="tax_status" aria-describedby="rate-tax-status-help"><option value="review_required">Decide later, per quote</option><option value="non_taxable">Not taxable</option><option value="taxable">Taxable</option></select><small class="field-help" id="rate-tax-status-help">Discounts stay switched off until this is decided.</small></div>
          <div class="field" data-show-when-tax="taxable"><label for="rate-tax-percent">Tax rate</label><input id="rate-tax-percent" name="tax_rate_percent" type="number" min="0" max="100" step="0.01" value="0" aria-describedby="rate-tax-percent-help"><small class="field-help" id="rate-tax-percent-help">A percentage, for example 7.25.</small></div>
          <div class="field"><label for="rate-from">Prices start <span class="req" aria-hidden="true">*</span></label><input id="rate-from" name="effective_from" type="date" required></div>
          <div class="field"><label for="rate-until">Prices end</label><input id="rate-until" name="effective_until" type="date" aria-describedby="rate-until-help"><small class="field-help" id="rate-until-help">Leave blank to run until you replace it.</small></div>
          <div class="field field--wide"><label for="rate-included">What is included</label><textarea id="rate-included" name="included" rows="4" placeholder="Tables and chairs&#10;Built-in stage&#10;Guest wifi" aria-describedby="rate-included-help"></textarea><small class="field-help" id="rate-included-help">One per line.</small></div>
          <div class="field field--wide"><label for="rate-addons">Paid extras</label><textarea id="rate-addons" name="addons" rows="4" placeholder="Setup and reset&#10;A/V technician&#10;Extra event staff" aria-describedby="rate-addons-help"></textarea><small class="field-help" id="rate-addons-help">One per line.</small></div>
          <details class="field field--wide advanced-disclosure">
            <summary>Technical settings (set for you; open only if you need to change them)</summary>
            <div class="form-grid">
              <div class="field"><label for="rate-version">Version</label><input id="rate-version" name="version" type="number" min="1" value="1"><small class="field-help">Counts up each time you replace a price list.</small></div>
              <div class="field"><label for="rate-id">Reference</label><input id="rate-id" name="rate_plan_id" placeholder="Left blank, we name it for you"><small class="field-help">Built from the offering and version, like arena-events-v1.</small></div>
              <div class="field"><label for="rate-status">Save as</label><select id="rate-status" name="status"><option value="draft">Draft</option><option value="in_review">Ready for review</option></select></div>
              <div class="field"><label for="rate-currency">Currency</label><input id="rate-currency" name="currency" value="USD" maxlength="3" required></div>
            </div>
          </details>
          <script>
            (() => {{
              // Progressive enhancement only. Without this the fields all show,
              // which is the behaviour that shipped, so nothing depends on it.
              const deposit = document.getElementById("rate-deposit-type");
              const tax = document.getElementById("rate-tax-status");
              const sync = () => {{
                document.querySelectorAll("[data-show-when-deposit]").forEach((field) => {{
                  field.hidden = field.dataset.showWhenDeposit !== deposit.value;
                }});
                document.querySelectorAll("[data-show-when-tax]").forEach((field) => {{
                  field.hidden = field.dataset.showWhenTax !== tax.value;
                }});
              }};
              if (deposit && tax) {{
                deposit.addEventListener("change", sync);
                tax.addEventListener("change", sync);
                sync();
              }}
            }})();
          </script>
          <div class="field field--wide"><label for="rate-cancellation">Cancellation policy</label><textarea id="rate-cancellation" name="cancellation_policy" placeholder="Required before approval."></textarea></div>
          <div class="field field--wide"><label for="rate-tax-note">Customer tax note</label><textarea id="rate-tax-note" name="tax_note" placeholder="State whether tax is included, calculated, or pending review. Required before approval."></textarea></div>
          <div class="form-actions"><span class="form-note">Submit for review here. A pricing approver must separately provide evidence and type the approval phrase before the plan becomes public.</span><button class="primary" type="submit">Save rate plan</button></div>
        </form>
        </details>
      </section>
      <section class="panel panel--wide advanced-tools">
        <div class="panel-head"><div><h2>Spaces, offerings, and catalog <span class="advanced-label">Advanced</span></h2><p>Rarely needed. The Arena is already set up here.</p></div></div>
        <details class="advanced-disclosure">
          <summary>Open the advanced editors</summary>
      <section class="panel panel--wide" id="arena-catalog-readiness">
        <div class="panel-head"><div><h2>Arena catalog foundation</h2><p>Create the verified venue identity required by availability, pricing, inquiry, and launch-readiness workflows.</p></div>{arena_catalog_state}</div>
        <div class="alert alert--warning"><strong>This does not launch the venue.</strong><p>The action creates or reconciles only The Arena and the canonical <code>arena-events</code> offering as private, unavailable, and unpublished. A compatible legacy Canva placeholder may be retained as an unpublished record. It does not approve a rate plan, claim a date is available, send a message, charge a customer, or write a calendar.</p></div>
        <details class="advanced-disclosure">
          <summary>{"Review or rerun catalog preparation" if arena_catalog_ready else "Prepare the verified Arena catalog"}</summary>
        <form class="form-grid" method="post" action="/admin/building/catalog/arena/prepare">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <input type="hidden" name="confirmation" value="prepare">
          <div class="form-actions"><span class="form-note">Idempotent: rerunning a compatible preparation changes nothing. Conflicting existing records fail closed for manual review.</span><button class="secondary" type="submit">Prepare verified Arena catalog</button></div>
        </form>
        </details>
      </section>
      <section class="panel advanced-tools">
        <div class="panel-head"><div><h2>Add or update a space <span class="advanced-label">Advanced</span></h2><p>Save reviewed physical inventory. Publishing remains a separate choice.</p></div></div>
        <details class="advanced-disclosure">
          <summary>Open space editor</summary>
        <form class="form-grid" method="post" action="/admin/building/spaces">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="field"><label for="space-id">Stable ID</label><input id="space-id" name="space_id" required placeholder="office-201"></div>
          <div class="field"><label for="space-slug">Public URL slug</label><input id="space-slug" name="slug" required pattern="[a-z0-9]+(?:-[a-z0-9]+)*" placeholder="office-201"></div>
          <div class="field"><label for="space-name">Name</label><input id="space-name" name="name" required placeholder="Office 201"></div>
          <div class="field"><label for="space-type">Type</label><select id="space-type" name="space_type"><option value="private_office">Private office</option><option value="coworking">Coworking</option><option value="conference">Conference room</option><option value="event">Event space</option><option value="warehouse">Warehouse</option><option value="amenity">Amenity</option></select></div>
          <div class="field"><label for="space-floor">Floor or area</label><input id="space-floor" name="floor" placeholder="Second floor"></div>
          <div class="field"><label for="space-capacity">Capacity</label><input id="space-capacity" name="capacity" type="number" min="0" value="0"></div>
          <div class="field"><label for="space-status">Availability state</label><select id="space-status" name="status"><option value="unavailable">Unavailable</option><option value="available">Available</option><option value="soft_hold">Soft hold</option><option value="occupied">Occupied</option><option value="maintenance">Maintenance</option></select></div>
          <div class="field"><label for="space-features">Features</label><input id="space-features" name="features" placeholder="Natural light, furnished, whiteboard"></div>
          <div class="field field--wide"><label for="space-description">Public description</label><textarea id="space-description" name="public_description" placeholder="What a prospective tenant may safely see."></textarea></div>
          <div class="field field--wide"><label for="space-notes">Internal notes</label><textarea id="space-notes" name="internal_notes" placeholder="Occupancy, repairs, or operator context. Never shown publicly."></textarea></div>
          <div class="form-actions"><label class="check"><input type="checkbox" name="is_public" value="true"> Allow this space to appear publicly</label><button class="primary" type="submit">Save space</button></div>
        </form>
        </details>
      </section>
      <section class="panel advanced-tools">
        <div class="panel-head"><div><h2>Add or update an offering <span class="advanced-label">Advanced</span></h2><p>Define what customers can inquire about and how pricing is described.</p></div></div>
        <details class="advanced-disclosure">
          <summary>Open offering editor</summary>
        <form class="form-grid" method="post" action="/admin/building/offerings">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="field"><label for="offering-id">Stable ID</label><input id="offering-id" name="offering_id" required placeholder="private-office-201"></div>
          <div class="field"><label for="offering-slug">Public URL slug</label><input id="offering-slug" name="slug" required pattern="[a-z0-9]+(?:-[a-z0-9]+)*" placeholder="private-office-201"></div>
          <div class="field"><label for="offering-name">Name</label><input id="offering-name" name="name" required placeholder="Private Office 201"></div>
          <div class="field"><label for="offering-type">Offering type</label><select id="offering-type" name="offering_type"><option value="private_office">Private office</option><option value="coworking">Coworking</option><option value="meeting_room">Meeting room</option><option value="event">Event</option><option value="warehouse">Warehouse</option><option value="membership">Membership</option></select></div>
          <div class="field"><label for="offering-space">Linked space</label><select id="offering-space" name="space_id"><option value="">No specific space</option>{linked_space_options}</select></div>
          <div class="field"><label for="offering-price">Public price wording</label><input id="offering-price" name="price_display" placeholder="From $1,250/month"></div>
          <div class="field"><label for="offering-unit">Booking unit</label><select id="offering-unit" name="booking_unit"><option value="custom">Custom</option><option value="month">Monthly</option><option value="day">Daily</option><option value="hour">Hourly</option><option value="event">Per event</option></select></div>
          <div class="field"><label for="offering-cta">Call to action</label><select id="offering-cta" name="call_to_action"><option value="inquire">Inquire</option><option value="tour">Schedule a tour</option><option value="request_date">Request a date</option><option value="join_waitlist">Join waitlist</option></select></div>
          <div class="field field--wide"><label for="offering-features">Included features</label><input id="offering-features" name="features" placeholder="Conference access, mail service, Boom Standard"></div>
          <div class="field field--wide"><label for="offering-description">Public description</label><textarea id="offering-description" name="public_description" placeholder="Warm, specific copy for the public offering."></textarea></div>
          <div class="form-actions"><span class="form-note">Publish only after the linked space, price wording, and copy have been reviewed.</span><label class="check"><input type="checkbox" name="is_published" value="true"> Publish offering</label><button class="primary" type="submit">Save offering</button></div>
        </form>
        </details>
      </section>
        </details>
      </section>
        </div>
      </details>
      <section class="panel building-view view-contacts">
        <div class="panel-head"><div><h2>Add a customer relationship</h2><p>One person can be a tenant, prospect, event host, or community member without duplication. Office, lock, and building-notice contacts live in the <a href="/admin/building/tenants">tenant directory</a>.</p></div></div>
        <details class="task-creator"><summary>Add a person or relationship</summary>
        <form class="form-grid" method="post" action="/admin/building/contacts">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="field"><label for="contact-name">Full name</label><input id="contact-name" name="full_name" placeholder="Taylor Morgan"></div>
          <div class="field"><label for="contact-email">Email</label><input id="contact-email" name="email" type="email" required placeholder="taylor@example.com"></div>
          <div class="field"><label for="contact-phone">Phone</label><input id="contact-phone" name="phone" type="tel"></div>
          <div class="field"><label for="contact-company">Company</label><input id="contact-company" name="company_name"></div>
          <div class="field"><label for="contact-relationship">Relationship</label><select id="contact-relationship" name="relationship_type"><option value="prospect">Prospect</option><option value="tenant">Tenant</option><option value="tenant_employee">Tenant employee</option><option value="event_host">Event host</option><option value="former_tenant">Former tenant</option><option value="waitlist">Waitlist</option><option value="vendor">Vendor</option><option value="partner">Partner</option><option value="community_member">Community member</option></select></div>
          <div class="field"><label for="contact-org">Relationship organization</label><input id="contact-org" name="organization" placeholder="Company or tenant account"></div>
          <div class="field"><label for="contact-reference">Source reference</label><input id="contact-reference" name="source_reference" placeholder="Lease, Eventective, Marketplace"></div>
          <div class="field"><label for="contact-list-owner">Employee/community list owner</label><input id="contact-list-owner" name="list_owner" placeholder="Required for tenant employees and community members"></div>
          <div class="field"><label for="contact-review-due">Review through</label><input id="contact-review-due" name="review_due_on" type="date"><span class="form-note">Required for tenant employees and community members.</span></div>
          <div class="field"><label for="contact-marketing">Marketing permission</label><select id="contact-marketing" name="marketing_status"><option value="unknown">Unknown / no promotional email</option><option value="subscribed">Subscribed</option><option value="unsubscribed">Unsubscribed</option></select></div>
          <div class="form-actions"><label class="check"><input type="checkbox" name="consent_confirmed" value="true"> I have documented consent for “Subscribed”</label><button class="primary" type="submit">Save contact</button></div>
        </form>
        </details>
      </section>
      <section class="panel building-view view-contacts">
        <div class="panel-head"><div><h2>Preview a roster import</h2><p>Stage up to 500 tenant or community contacts before anything changes.</p></div></div>
        <details class="task-creator"><summary>Import a contact roster</summary>
        <form class="form-grid" method="post" action="/admin/building/roster-imports/preview">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="field"><label for="roster-filename">List name</label><input id="roster-filename" name="filename" value="tenant-roster.csv" required></div>
          <div class="field"><label for="roster-relationship">Relationship</label><select id="roster-relationship" name="relationship_type"><option value="tenant">Tenant</option><option value="tenant_employee">Tenant employee</option><option value="event_host">Event host</option><option value="former_tenant">Former tenant</option><option value="community_member">Community member</option><option value="vendor">Vendor</option><option value="partner">Partner</option></select></div>
          <div class="field"><label for="roster-organization">Organization</label><input id="roster-organization" name="organization" placeholder="Required for tenant employees"></div>
          <div class="field"><label for="roster-owner">List owner</label><input id="roster-owner" name="list_owner" placeholder="Required for employee/community lists"></div>
          <div class="field"><label for="roster-review">Review through</label><input id="roster-review" name="review_due_on" type="date"><span class="form-note">Required for employee/community lists.</span></div>
          <div class="field field--wide"><label for="roster-csv">CSV data</label><textarea id="roster-csv" name="csv_text" required spellcheck="false" placeholder="email,full_name,phone,company_name,marketing_status,marketing_source,source_reference&#10;taylor@example.com,Taylor Morgan,,Acme,unknown,,tenant roster"></textarea><span class="form-note">Email is required. Optional columns: full_name, phone, company_name, marketing_status, marketing_source, source_reference. “Subscribed” requires a documented marketing_source. Existing unsubscribes are never overwritten.</span></div>
          <div class="form-actions"><span class="form-note">Previewing creates a reviewable snapshot only. Applying it requires a separate typed confirmation.</span><button class="primary" type="submit">Preview roster</button></div>
        </form>
      </section>
      <section class="panel building-view view-contacts">
        <div class="panel-head"><div><h2>Build an audience</h2><p>Audience rules remain explainable and respect permission and suppression.</p></div></div>
        <details class="task-creator"><summary>Create an audience</summary>
        <form class="form-grid" method="post" action="/admin/building/segments">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <input type="hidden" name="segment_id" value="{_esc(generated_segment_id)}">
          <div class="field"><label for="segment-name">Audience name</label><input id="segment-name" name="name" required placeholder="Active tenants"></div>
          <div class="field field--wide"><label for="segment-description">Description</label><input id="segment-description" name="description" placeholder="People currently working from the building."></div>
          <div class="field field--wide"><label>Relationships</label><div class="check-stack"><label class="check"><input type="checkbox" name="relationship_types" value="tenant"> Tenant</label><label class="check"><input type="checkbox" name="relationship_types" value="tenant_employee"> Tenant employee</label><label class="check"><input type="checkbox" name="relationship_types" value="event_host"> Event host</label><label class="check"><input type="checkbox" name="relationship_types" value="prospect"> Prospect</label><label class="check"><input type="checkbox" name="relationship_types" value="community_member"> Community member</label><label class="check"><input type="checkbox" name="relationship_types" value="former_tenant"> Former tenant</label></div></div>
          <div class="field"><label for="segment-relationship-status">Relationship state</label><select id="segment-relationship-status" name="relationship_status"><option value="active">Active only</option><option value="any">Any</option><option value="inactive">Inactive only</option></select></div>
          <div class="field"><label>Marketing status</label><div class="check-stack"><label class="check"><input type="checkbox" name="marketing_statuses" value="subscribed" checked> Subscribed</label><label class="check"><input type="checkbox" name="marketing_statuses" value="unknown"> Unknown</label><label class="check"><input type="checkbox" name="marketing_statuses" value="unsubscribed"> Unsubscribed</label></div></div>
          <div class="form-actions"><label class="check"><input type="checkbox" name="is_active" value="true" checked> Audience active</label><button class="primary" type="submit">Save and preview audience</button></div>
        </form>
        </details>
        </details>
      </section>
      <section class="panel panel--wide building-view view-contacts">
        <div class="panel-head"><div><h2>Draft a campaign</h2><p>Saving creates a draft only. Preview, review, approval, scheduling, and delivery remain separate gates.</p></div></div>
        <details class="task-creator"><summary>Create a campaign draft</summary>
        <form class="form-grid" method="post" action="/admin/building/campaigns">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <input type="hidden" name="campaign_id" value="{_esc(generated_campaign_id)}">
          <div class="field"><label for="campaign-name">Internal campaign name</label><input id="campaign-name" name="name" required placeholder="August tenant update"></div>
          <div class="field"><label for="campaign-segment">Audience</label><select id="campaign-segment" name="segment_id" required><option value="">Choose a reviewed audience</option>{segment_options}</select></div>
          <div class="field"><label for="campaign-class">Message type</label><select id="campaign-class" name="communication_class"><option value="marketing">Optional marketing</option><option value="operational">Required tenant / event operations</option></select><span class="form-note">Operational notices only work with active tenant, tenant employee, or event host audiences. They cannot be used for promotions.</span></div>
          <div class="field"><label for="campaign-subject">Email subject</label><input id="campaign-subject" name="subject" required></div>
          <div class="field"><label for="campaign-template">Template reference</label><input id="campaign-template" name="template_reference" placeholder="tenant-update-v1"><span class="form-note">Use a reviewed template ID or document reference.</span></div>
          <div class="field"><label for="campaign-content-class">Content classification</label><select id="campaign-content-class" name="content_classification"><option value="standard">Standard</option><option value="tenant_private">Private tenant operational content</option></select><span class="form-note">Private tenant benefits are never eligible for marketing campaigns.</span></div>
          <div class="field field--wide"><label for="campaign-private-evidence">Private-content approval evidence</label><input id="campaign-private-evidence" name="private_content_approval_evidence" placeholder="Required only for private tenant operational content"></div>
          <div class="field field--wide"><label for="campaign-body">Plain-text message</label><textarea id="campaign-body" name="body_text" required placeholder="Warm, useful, and specific."></textarea></div>
          <div class="form-actions"><span class="form-note">This button never sends email.</span><button class="primary" type="submit">Save campaign draft</button></div>
        </form>
        </details>
      </section>
      <section class="panel building-view view-sales" id="clear-test-leads">
        <div class="panel-head"><div><h2>Clear test leads</h2><p>Removes the internal QA records left behind by testing. Real prospects are never matched by this.</p></div></div>
        <details class="task-creator"><summary>Remove every test lead</summary>
        <form class="form-grid" method="post" action="/admin/building/test-leads/remove">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="form-actions"><span class="form-note">A test lead with no booking or contract is deleted for good. One that has work attached is taken off the list instead, so nothing that reads it breaks.</span><button class="secondary" type="submit">Remove every test lead</button></div>
        </form>
        </details>
      </section>
      <section class="panel panel--wide building-view view-sales" id="add-assisted-lead">
        <div class="panel-head"><div><h2>Add a lead</h2><p>Use this when a prospect contacts staff directly. The lead joins the same queue as website inquiries, and you can complete event details later.</p></div></div>
        <details class="task-creator"><summary>Add a lead</summary>
        <form class="form-grid" method="post" action="/admin/building/inquiries">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <input type="hidden" name="kind" value="event">
          <input type="hidden" name="source" value="staff">
          <input type="hidden" name="consent_to_contact" value="true">
          <p class="field field--wide form-legend" id="lead-required-note">Fields marked <span class="req">*</span> are needed. Email and phone are not both required.</p>
          <div class="field"><label for="lead-name">Name <span class="req" aria-hidden="true">*</span></label><input id="lead-name" name="name" required aria-describedby="lead-required-note"></div>
          <div class="field"><label for="lead-email">Email</label><input id="lead-email" name="email" type="email" aria-describedby="lead-required-note"></div>
          <div class="field"><label for="lead-phone">Phone</label><input id="lead-phone" name="phone" type="tel" aria-describedby="lead-required-note"></div>
          <div class="field"><label for="lead-date">Preferred date</label><input id="lead-date" name="preferred_date" type="date"></div>
          <div class="field field--wide"><label for="lead-details">What do you know?</label><textarea id="lead-details" name="details" placeholder="Other possible dates, guest count, event type, budget, or anything discussed."></textarea></div>
          <div class="form-actions">
            <span class="form-note">Name is required, plus an email or a phone number. Adds the lead to the queue below. It does not hold a date, send an email, or subscribe the person to marketing.</span>
            <button class="primary" type="submit">Add lead</button>
          </div>
        </form>
        </details>
      </section>
      <section class="panel panel--wide building-view view-bookings" id="review-event-date">
        <div class="panel-head"><div><h2>Review an event date</h2><p>The Arena calendar is the same one used on a lead. Create one authoritative setup-through-teardown window, conflict-check it, place a temporary Agent hold, and freeze a quote draft from approved terms. This does not send a contract, collect payment, or confirm a booking.</p></div></div>
        {arena_calendar_bookings}
        <details class="task-creator"><summary>Review a date and prepare a hold</summary>
        <form class="form-grid" method="post" action="/admin/building/event-reviews">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="field"><label for="review-inquiry">Qualified event inquiry</label><select id="review-inquiry" name="inquiry_id" required><option value="">Choose accepted inquiry</option>{qualified_event_inquiry_options}</select></div>
          <input type="hidden" name="reservation_id" value="{_esc(generated_reservation_id)}">
          <div class="field"><label for="review-space">Event space</label><select id="review-space" name="space_id" required><option value="">Choose space</option>{linked_space_options}</select></div>
          <div class="field"><label for="review-offering">Event offering</label><select id="review-offering" name="offering_id" required><option value="">Choose offering</option>{event_offering_options}</select></div>
          <div class="field"><label for="review-contact">Responsible contact</label><select id="review-contact" name="contact_id"><option value="">Link later</option>{contact_options}</select></div>
          <div class="field"><label for="review-attendance">Attendance</label><input id="review-attendance" name="attendance" type="number" min="1" required></div>
          <div class="field"><label for="review-setup">Setup starts (Mountain time)</label><input id="review-setup" name="setup_starts_at" type="datetime-local" required></div>
          <div class="field"><label for="review-guest-start">Guest event starts</label><input id="review-guest-start" name="guest_starts_at" type="datetime-local" required></div>
          <div class="field"><label for="review-guest-end">Guest event ends</label><input id="review-guest-end" name="guest_ends_at" type="datetime-local" required></div>
          <div class="field"><label for="review-teardown">Teardown ends</label><input id="review-teardown" name="teardown_ends_at" type="datetime-local" required></div>
          <div class="field"><label for="review-expiry">Temporary hold expires</label><input id="review-expiry" name="hold_expires_at" type="datetime-local" required><span class="form-note">Expiry releases Agent availability and queues calendar cleanup.</span></div>
          <div class="field"><label for="review-units">Approved pricing units</label><input id="review-units" name="units" type="number" min="1" required></div>
          <div class="field"><label for="review-owner">Assigned owner</label><input id="review-owner" name="assigned_owner" required value="{_esc(user.get("email"))}"></div>
          <div class="field field--wide"><label for="review-terms">Reviewed terms summary</label><textarea id="review-terms" name="terms_summary" required></textarea></div>
          <div class="field field--wide"><label for="review-notes">Operator notes</label><textarea id="review-notes" name="operator_notes"></textarea></div>
          <input type="hidden" name="idempotency_key" value="{_esc(generated_review_key)}">
          <div class="form-actions"><span class="form-note">Fails closed on conflicts or missing approved pricing.</span><button class="primary" type="submit">Create reviewed hold and quote draft</button></div>
        </form>
        </details>
      </section>
      {visitor_review_html}
      <section class="panel panel--wide building-view view-operations" id="service-requests">
        <div class="panel-head"><div><h2>Building service</h2><p>Maintenance and tenant requests stay owned, due, auditable, and separate from commercial booking state.</p></div><span class="count">{open_service_requests} open</span></div>
        <details class="task-creator"><summary>Add a service request</summary>
        <form class="form-grid" method="post" action="/admin/building/service-requests">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="field"><label for="service-category">Category</label><select id="service-category" name="category"><option value="maintenance">Maintenance</option><option value="cleaning">Cleaning</option><option value="access">Access</option><option value="internet">Internet</option><option value="furniture">Furniture</option><option value="safety">Safety</option><option value="billing_question">Billing question</option><option value="event_support">Event support</option><option value="other">Other</option></select></div>
          <div class="field"><label for="service-priority">Priority</label><select id="service-priority" name="priority"><option value="normal">Normal</option><option value="low">Low</option><option value="high">High</option><option value="urgent">Urgent</option></select></div>
          <div class="field field--wide"><label for="service-title">Request</label><input id="service-title" name="title" required placeholder="What needs attention?"></div>
          <div class="field field--wide"><label for="service-description">Details</label><textarea id="service-description" name="description" placeholder="What happened, what is affected, and what has already been tried?"></textarea></div>
          <div class="field"><label for="service-space">Space</label><select id="service-space" name="space_id"><option value="">Building-wide</option>{linked_space_options}</select></div>
          <div class="field"><label for="service-contact">Related contact</label><select id="service-contact" name="contact_id"><option value="">No linked contact</option>{contact_options}</select></div>
          <div class="field"><label for="service-reservation">Related booking</label><select id="service-reservation" name="reservation_id"><option value="">No linked booking</option>{reservation_options}</select></div>
          <div class="field"><label for="service-source">Reported through</label><select id="service-source" name="source"><option value="operator">Operator</option><option value="tenant">Tenant</option><option value="event_host">Event host</option><option value="inspection">Inspection</option><option value="checklist">Checklist</option></select></div>
          <div class="field"><label for="service-reference">Source reference</label><input id="service-reference" name="source_reference" placeholder="Email, ticket, or inspection reference"></div>
          <div class="field"><label for="service-owner">Assigned owner</label><input id="service-owner" name="assigned_owner" value="{_esc(user.get("email"))}"></div>
          <div class="field"><label for="service-due">Response due (Mountain time)</label><input id="service-due" name="due_at" type="datetime-local"></div>
          <div class="form-actions"><span class="form-note">Urgent requests require an owner and response due time. This queue is not an emergency-response service.</span><button class="primary" type="submit">Add service request</button></div>
        </form>
        <div class="table-wrap"><table><thead><tr><th>Request</th><th>Priority</th><th>Status</th><th>Owner and due</th><th>Action</th></tr></thead><tbody>{service_request_rows}</tbody></table></div>
      </section>
      <section class="panel building-view view-billing">
        <div class="panel-head"><div><h2>Billing account</h2><p>Connect a person or company to its QuickBooks customer record.</p></div></div>
        <details class="task-creator"><summary>Add a billing account</summary>
        <form class="form-grid" method="post" action="/admin/building/billing/accounts">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <input type="hidden" name="account_id" value="{_esc(generated_billing_account_id)}">
          <div class="field"><label for="billing-contact">Agent contact</label><select id="billing-contact" name="contact_id"><option value="">No linked contact</option>{contact_options}</select></div>
          <div class="field"><label for="billing-account-name">Account name</label><input id="billing-account-name" name="account_name" required></div>
          <div class="field"><label for="billing-email">Billing email</label><input id="billing-email" name="billing_email" type="email" required></div>
          <div class="field field--wide"><label for="billing-qbo-customer">QBO customer ID</label><input id="billing-qbo-customer" name="qbo_customer_id" placeholder="Optional during setup"></div>
          <div class="form-actions"><span class="form-note">No provider customer or invoice is created yet.</span><button class="primary" type="submit">Save billing account</button></div>
        </form>
        </details>
        </details>
      </section>
      <section class="panel building-view view-billing">
        <div class="panel-head"><div><h2>Billing schedule</h2><p>Define why, when, and how much to collect. Approval locks the schedule.</p></div></div>
        <details class="task-creator"><summary>Create a billing schedule</summary>
        <form class="form-grid" method="post" action="/admin/building/billing/schedules">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <input type="hidden" name="schedule_id" value="{_esc(generated_billing_schedule_id)}">
          <div class="field"><label for="billing-schedule-account">Billing account</label><select id="billing-schedule-account" name="billing_account_id" required><option value="">Choose an account</option>{billing_account_options}</select></div>
          <div class="field"><label for="billing-schedule-reservation">Booking</label><select id="billing-schedule-reservation" name="reservation_id"><option value="">No linked booking</option>{reservation_options}</select></div>
          <div class="field"><label for="billing-schedule-type">Schedule type</label><select id="billing-schedule-type" name="schedule_type"><option value="monthly">Monthly</option><option value="one_time">One time</option><option value="deposit">Deposit</option><option value="final_balance">Final balance</option></select></div>
          <div class="field field--wide"><label for="billing-description">Invoice description</label><input id="billing-description" name="description" required></div>
          <div class="field"><label for="billing-amount">Amount</label><input id="billing-amount" name="amount" inputmode="decimal" required placeholder="1250.00"></div>
          <div class="field"><label for="billing-method">Collection method</label><select id="billing-method" name="collection_method"><option value="send_invoice">Send invoice</option><option value="charge_automatically">Charge saved method</option></select></div>
          <div class="field"><label for="billing-due-days">Days until due</label><input id="billing-due-days" name="days_until_due" type="number" min="1" max="90" value="7"></div>
          <div class="field"><label for="billing-start">First invoice date</label><input id="billing-start" name="starts_on" type="date" required></div>
          <div class="field"><label for="billing-end">End date</label><input id="billing-end" name="ends_on" type="date"></div>
          <div class="form-actions"><span class="form-note">Saving remains a no-write draft.</span><button class="primary" type="submit">Save schedule draft</button></div>
        </form>
        </details>
      </section>
      <section class="panel panel--wide building-view view-sales" id="incoming-inquiries"><div class="panel-head"><div><h2>Lead queue</h2><p>Website inquiries and staff-added leads are managed together here. The queue keeps contact methods, submitted request details, the date added, and the requested date visible before an operator opens a lead.</p></div><span class="count">{len(inquiries)} shown</span></div>
        <form class="lead-filters" method="get" action="/admin/building/sales">
          <label>Search<input type="search" name="q" value="{_esc(inquiry_filters.get('q'))}" placeholder="Name, email, phone, date, or event"></label>
          <label>Lifecycle<select name="lead_status"><option value="open"{' selected' if inquiry_filters.get('status') == 'open' else ''}>Open leads</option><option value="new"{' selected' if inquiry_filters.get('status') == 'new' else ''}>New</option><option value="responded"{' selected' if inquiry_filters.get('status') == 'responded' else ''}>Responded</option><option value="qualified"{' selected' if inquiry_filters.get('status') == 'qualified' else ''}>Qualified</option><option value="closed_won"{' selected' if inquiry_filters.get('status') == 'closed_won' else ''}>Closed won</option><option value="closed_lost"{' selected' if inquiry_filters.get('status') == 'closed_lost' else ''}>Closed lost</option><option value="all"{' selected' if inquiry_filters.get('status') == 'all' else ''}>All stages</option></select></label>
          <label>Records<select name="lead_scope"><option value="live"{' selected' if inquiry_filters.get('scope') == 'live' else ''}>Prospects</option><option value="test"{' selected' if inquiry_filters.get('scope') == 'test' else ''}>Test records</option><option value="all"{' selected' if inquiry_filters.get('scope') == 'all' else ''}>All records</option></select></label>
          <label>Sort<select name="lead_sort"><option value="priority"{' selected' if inquiry_filters.get('sort') == 'priority' else ''}>Needs attention</option><option value="newest"{' selected' if inquiry_filters.get('sort') == 'newest' else ''}>Newest first</option><option value="event_date"{' selected' if inquiry_filters.get('sort') == 'event_date' else ''}>Event date</option></select></label>
          <button class="secondary" type="submit">Apply</button><a href="/admin/building/sales">Reset</a>
          <span class="sub">{_esc(inquiry_filters.get('test_count', 0))} recognized test records are hidden from the default prospect queue.</span>
        </form>
        <div class="table-wrap"><table><thead><tr><th>Contact</th><th>Request</th><th>Added</th><th>Requested date</th><th>Status</th><th>Source</th><th>Actions</th></tr></thead><tbody>{inquiry_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-bookings" id="bookings-and-holds"><div class="panel-head"><div><h2>Bookings and holds</h2><p>Commercial state, proposal or quote, agreement evidence, and deposit readiness stay distinct.</p><p><a href="/admin/building/contracts">Open contracts →</a></p></div><span class="count">{active_reservations} active</span></div><div class="table-wrap"><table><thead><tr><th>Customer</th><th>Space</th><th>Starts</th><th>Workflow</th><th>Proposal / quote</th><th>Agreement</th><th>Deposit</th><th>Actions</th></tr></thead><tbody>{reservation_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-sales view-operations" id="building-tours"><div class="panel-head"><div><h2>Upcoming and recent tours</h2><p>Tour schedule, host, completion outcome, and next step. Tours are visits—not inventory holds.</p></div><span class="count">{len(tours)} tours</span></div><div class="table-wrap"><table><thead><tr><th>Workspace</th><th>Time</th><th>Status</th><th>Host</th><th>Tour action</th></tr></thead><tbody>{tour_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-operations">
        <div class="panel-head">
          <div><h2>Calendar projection</h2><p>The dedicated Anata Events calendar is authoritative for date occupancy. This control only previews Agent's pending calendar work; it does not change Google Calendar.</p></div>
          <form class="inline-send" method="post" action="/admin/building/calendar/sync">
            <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
            <input aria-label="Calendar preview confirmation" name="confirmation" required placeholder="PREVIEW CALENDAR">
            <button class="secondary secondary--small" type="submit">Preview pending</button>
          </form>
        </div>
        <div class="table-wrap"><table><thead><tr><th>Booking</th><th>Desired action</th><th>Sync state</th><th>Google event</th><th>Updated</th></tr></thead><tbody>{calendar_projection_rows}</tbody></table></div>
      </section>
      <section class="panel panel--wide building-view view-operations">
        <div class="panel-head"><div><h2>Operational readiness</h2><p>Event, move-in, and move-out work stays attached to the booking. Required items must be completed or explicitly waived with a reason.</p></div><span class="count">{sum(1 for item in checklists if item.get("status") == "open")} open</span></div>
        <div class="checklist-list">{checklist_blocks}</div>
      </section>
      <section class="panel panel--wide building-view view-billing"><div class="panel-head"><div><h2>Billing schedules</h2><p>Drafts are editable; approved schedules are locked and provider writes require typed confirmation.</p></div><span class="count">{len(billing_schedules)} schedules</span></div><div class="table-wrap"><table><thead><tr><th>Schedule</th><th>Amount</th><th>Next invoice</th><th>Status</th><th>Action</th></tr></thead><tbody>{billing_schedule_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-billing" id="billing-and-collections"><div class="panel-head"><div><h2>Billing and collections</h2><p>Provider-confirmed payment evidence stays separate from the QBO accounting handoff.</p></div><span class="count">{len(invoices)} invoices</span></div><div class="table-wrap"><table><thead><tr><th>Invoice</th><th>Due</th><th>Paid</th><th>Collection</th><th>Accounting</th><th>Link</th><th>Evidence</th></tr></thead><tbody>{invoice_rows}</tbody></table></div></section>
      {(
        f'''<section class="panel panel--wide building-view view-billing"><div class="panel-head"><div><h2>Collection work</h2><p>Overdue balances become owned follow-up cases. Reminders require typed confirmation and retain delivery evidence.</p></div><span class="count">{len(collections)} cases</span></div>
        <form class="inline-send" method="post" action="/admin/building/billing/collections/refresh"><input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}"><input name="default_owner" placeholder="Default collection owner"><button class="secondary secondary--small" type="submit">Refresh invoice aging</button></form>
        <div class="table-wrap"><table><thead><tr><th>Account</th><th>Outstanding</th><th>State / owner</th><th>Reminders</th><th>Action</th></tr></thead><tbody>{collection_rows}</tbody></table></div></section>'''
        if can_finance else ""
      )}
      {(
        f'''<section class="panel panel--wide building-view view-billing">
          <div class="panel-head"><div><h2>Refunds, credits, and write-offs</h2><p>Finance-only, two-person approval. Provider and accounting evidence remain distinct.</p></div><span class="count">{len(adjustments)} records</span></div>
          <form class="form-grid" method="post" action="/admin/building/billing/adjustments">
            <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
            <div class="field"><label for="adjustment-invoice">Invoice</label><select id="adjustment-invoice" name="invoice_id" required><option value="">Choose an invoice</option>{invoice_options}</select></div>
            <div class="field"><label for="adjustment-type">Exception type</label><select id="adjustment-type" name="adjustment_type"><option value="refund">Refund</option><option value="credit">Credit</option><option value="write_off">Write-off</option></select></div>
            <div class="field"><label for="adjustment-amount">Amount</label><input id="adjustment-amount" name="amount" inputmode="decimal" required placeholder="100.00"></div>
            <div class="field"><label for="adjustment-reason">Reviewed reason</label><input id="adjustment-reason" name="reason" minlength="10" required></div>
            <div class="form-actions"><span class="form-note">This creates a request only. A different finance operator must approve it.</span><button class="primary" type="submit">Request adjustment</button></div>
          </form>
          <div class="table-wrap"><table><thead><tr><th>Adjustment</th><th>Amount</th><th>Reason</th><th>Evidence state</th><th>Finance action</th></tr></thead><tbody>{adjustment_rows}</tbody></table></div>
        </section>'''
        if can_finance
        else '<section class="panel panel--wide building-view view-billing"><div class="panel-head"><div><h2>Financial adjustments</h2><p>Refunds, credits, and write-offs require both Building and Finance access.</p></div></div></section>'
      )}
      <section class="panel panel--wide building-view view-catalog" id="inventory"><div class="panel-head"><div><h2>Inventory</h2><p>Agent-owned space status and public readiness.</p></div><span class="count">{len(spaces)} spaces · {len(offerings)} offerings</span></div><div class="table-wrap"><table><thead><tr><th>Space</th><th>Floor</th><th>Capacity</th><th>Status</th><th>Visibility</th></tr></thead><tbody>{space_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-catalog"><div class="panel-head"><div><h2>Media assignments</h2><p>Choose one space at a time. Draft media never reaches the public site, and approval requires descriptive alt text.</p></div></div><div class="checklist-list">{media_blocks}</div></section>
      <section class="panel panel--wide building-view view-contacts"><div class="panel-head"><div><h2>Roster import reviews</h2><p>Previewed lists remain inert until an operator confirms the exact snapshot.</p></div><span class="count">{len(roster_imports)} imports</span></div><div class="table-wrap"><table><thead><tr><th>Roster</th><th>Contacts</th><th>Status</th><th>Action</th></tr></thead><tbody>{roster_import_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-contacts" id="customer-email-list"><div class="panel-head"><div><h2>Customer contacts and email permissions</h2><p>Relationships, contact permission, suppression, and customer communication controls. {subscribed} subscribed.</p></div><span class="count">{len(contacts)} contacts</span></div><div class="table-wrap"><table><thead><tr><th>Contact</th><th>Relationships</th><th>Marketing</th><th>Delivery</th><th>Data controls</th></tr></thead><tbody>{contact_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-contacts">
        <div class="panel-head"><div><h2>Duplicate contact review</h2><p>Preview every move before merging. The survivor keeps the most restrictive communication permission; campaign and inquiry history remains unchanged.</p></div><span class="count">{len(contact_merges)} completed</span></div>
        <details class="task-creator"><summary>Review a possible duplicate</summary>
        <form class="form-grid" method="post" action="/admin/building/contacts/merge/preview">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="field"><label for="merge-survivor">Surviving contact</label><select id="merge-survivor" name="survivor_contact_id" required><option value="">Choose survivor</option>{contact_options}</select></div>
          <div class="field"><label for="merge-duplicate">Duplicate contact</label><select id="merge-duplicate" name="merged_contact_id" required><option value="">Choose duplicate</option>{contact_options}</select></div>
          <div class="form-actions"><span class="form-note">Nothing changes until you review counts, conflicts, consent, and type the exact confirmation.</span><button class="secondary" type="submit">Preview merge</button></div>
        </form>
        </details>
        <div class="table-wrap"><table><thead><tr><th>Merge</th><th>Reason</th><th>Permission result</th><th>Evidence</th></tr></thead><tbody>{merge_rows}</tbody></table></div>
      </section>
      <section class="panel panel--wide building-view view-settings">
        <details class="advanced-disclosure">
          <summary>Data and privacy requests ({len(privacy_requests)})</summary>
          <p class="form-note">Access, correction, suppression, deletion review, and retention review. Each one gets a 30-day deadline. Deletion is never automatic.</p>
        <details class="task-creator"><summary>Add a privacy request</summary>
        <form class="form-grid" method="post" action="/admin/building/privacy/requests">
          <input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">
          <div class="field"><label>Request type</label><select name="request_type"><option value="access_export">Access export</option><option value="correction">Correction</option><option value="suppression">Suppression</option><option value="deletion_review">Deletion review</option><option value="retention_review">Retention review</option></select></div>
          <div class="field"><label>Requestor email</label><input name="requestor_email" type="email" required></div>
          <div class="field"><label>Agent contact</label><select name="contact_id"><option value="">Not yet matched</option>{contact_options}</select></div>
          <div class="field"><label>Owner</label><input name="assigned_owner"></div>
          <div class="field field--wide"><label>Details</label><textarea name="details"></textarea></div>
          <div class="form-actions"><span class="form-note">Closing requires a written resolution and evidence.</span><button class="primary" type="submit">Add request</button></div>
        </form>
        </details>
        <div class="table-wrap"><table><thead><tr><th>Request</th><th>Status</th><th>Owner</th><th>Review action</th></tr></thead><tbody>{privacy_rows}</tbody></table></div>
        </details>
      </section>
      <section class="panel building-view view-contacts"><div class="panel-head"><div><h2>Audiences</h2><p>Explainable tenant and community segments.</p></div><span class="count">{len(segments)} segments</span></div><div class="table-wrap"><table><thead><tr><th>Audience</th><th>Relationships</th><th>Eligible</th><th>Status</th></tr></thead><tbody>{segment_rows}</tbody></table></div></section>
      <section class="panel panel--wide building-view view-contacts"><div class="panel-head"><div><h2>Campaigns</h2><p>Draft, preview, approval, and delivery state.</p></div><span class="count">{len(campaigns)} campaigns</span></div><div class="table-wrap"><table><thead><tr><th>Campaign</th><th>Audience</th><th>Recipients</th><th>Status</th><th>Action</th></tr></thead><tbody>{campaign_rows}</tbody></table></div></section>
    </div>
  </main>
  <script>
    (() => {{
      // Deep links from the launch checklist point inside collapsed
      // <details>. Open every ancestor first or the link does nothing.
      const reveal = () => {{
        const id = decodeURIComponent(window.location.hash.slice(1));
        if (!id) return;
        const target = document.getElementById(id);
        if (!target) return;
        let node = target.parentElement;
        while (node) {{
          if (node.tagName === "DETAILS") node.open = true;
          node = node.parentElement;
        }}
        target.scrollIntoView({{block: "center"}});
      }};
      window.addEventListener("hashchange", reveal);
      reveal();
    }})();
  </script>
</body>
</html>"""
    return _with_accessible_control_names(document)
