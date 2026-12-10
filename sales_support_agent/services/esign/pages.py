"""Staff pages for creating, sending, and reviewing click-to-sign agreements."""

from __future__ import annotations

import html
from typing import Any, Optional

from sales_support_agent.services.esign.service import countersigner_defaults, format_stamp
from sales_support_agent.services.esign.templates import OFFERINGS, TEMPLATES
from sales_support_agent.services.ui_shell import render_operator_document


INDEX_URL = "/admin/building/click-to-sign"


def _esc(value: Any) -> str:
    return html.escape("" if value is None else str(value))


def _status(label: str, status: str) -> str:
    modifier = {
        "completed": "delivered",
        "awaiting_countersignature": "queued",
        "out_for_signature": "review",
        "voided": "blocked",
        "declined": "blocked",
        "expired": "blocked",
    }.get(status, "review")
    return f'<span class="app-status app-status--{modifier}">{_esc(label)}</span>'


def _alert(kind: str, message: str) -> str:
    if not message:
        return ""
    return f'<div class="app-alert app-alert--{_esc(kind)}" role="status"><p>{_esc(message)}</p></div>'


def _field(label: str, control: str) -> str:
    return f'<label class="app-field"><span>{_esc(label)}</span>{control}</label>'


def _party_fields(
    *,
    signer_name: str,
    signer_email: str,
    countersigner_name: str,
    countersigner_email: str,
) -> str:
    return f"""
      {_field("Signer name", f'<input name="signer_name" required maxlength="120" autocomplete="name" value="{_esc(signer_name)}">')}
      {_field("Signer email", f'<input name="signer_email" type="email" required maxlength="320" autocomplete="email" value="{_esc(signer_email)}">')}
      {_field("Anata countersigner", f'<input name="countersigner_name" required maxlength="120" value="{_esc(countersigner_name)}">')}
      {_field("Countersigner email", f'<input name="countersigner_email" type="email" required maxlength="320" value="{_esc(countersigner_email)}">')}
    """


def _record_fields(related_kind: str, related_id: str) -> str:
    options = [
        ("none", "No record yet"),
        ("reservation", "Booking"),
        ("tenant", "Tenant contact"),
    ]
    choices = "".join(
        f'<option value="{value}"{" selected" if value == related_kind else ""}>{_esc(label)}</option>'
        for value, label in options
    )
    return f"""
      {_field("Attach the signed PDF to", f"<select name=\"related_kind\">{choices}</select>")}
      {_field("Booking or tenant id", f'<input name="related_id" maxlength="64" value="{_esc(related_id)}" placeholder="Leave blank if there is no record yet">')}
    """


def _hidden(csrf_token: str) -> str:
    return f'<input type="hidden" name="_csrf_token" value="{_esc(csrf_token)}">'


def render_storage_blocked(*, navigation: str) -> str:
    body = """
      <header class="app-page-header">
        <div>
          <p class="admin-eyebrow">Building</p>
          <h1>Click to sign</h1>
          <p>Staff can send an agreement, the signer reviews it on a private link, and Anata countersigns. The signed PDF keeps an audit page.</p>
        </div>
      </header>
      <div class="app-alert app-alert--blocked" role="alert">
        <p><strong>Click-to-sign is in this version of Agent, and this database does not have its tables yet.</strong></p>
        <p>The tables are created by the normal Building schema update. That update was not run against production for this preview, so nothing on this page is saved.</p>
      </div>
    """
    return render_operator_document(
        title="Click to sign | Anata Agent",
        navigation=navigation,
        body=body,
        page_class="esign-page",
    )


def render_index(
    *,
    navigation: str,
    rows: list[dict[str, Any]],
    notice: str = "",
    error: str = "",
) -> str:
    waiting = sum(1 for row in rows if row["status"] == "out_for_signature")
    countersign = sum(1 for row in rows if row["status"] == "awaiting_countersignature")
    completed = sum(1 for row in rows if row["status"] == "completed")
    if rows:
        body_rows = "".join(
            "<tr>"
            f'<td><a href="{INDEX_URL}/{_esc(row["id"])}"><strong>{_esc(row["title"])}</strong></a>'
            f'<div class="app-muted">{_esc("Amendment" if row["kind"] == "amendment" else "Original")}</div></td>'
            f'<td>{_esc(row["offering_label"])}</td>'
            f'<td>{_esc(row["signer_name"])}<div class="app-muted">{_esc(row["signer_email"])}</div></td>'
            f'<td>{_status(row["status_label"], row["status"])}</td>'
            f'<td>{_esc(format_stamp(row["created_at"]))}</td>'
            "</tr>"
            for row in rows
        )
        workspace = (
            '<div class="app-data-workspace"><table class="app-table">'
            "<thead><tr><th>Agreement</th><th>Offering</th><th>Signer</th><th>Status</th><th>Created</th></tr></thead>"
            f"<tbody>{body_rows}</tbody></table></div>"
        )
    else:
        workspace = (
            '<div class="app-state-panel"><h2>No agreements yet</h2>'
            "<p>Send an Arena, rental, or license starter, or upload someone else's PDF.</p>"
            f'<p><a class="admin-btn" href="{INDEX_URL}/new">Send an agreement</a></p></div>'
        )
    body = f"""
      <header class="app-page-header">
        <div>
          <p class="admin-eyebrow">Building</p>
          <h1>Click to sign</h1>
          <p>Send an agreement on a private link. The signer types their name and agrees to sign electronically. You countersign, then both people get the signed PDF.</p>
        </div>
        <div class="app-page-actions"><a class="admin-btn" href="{INDEX_URL}/new">Send an agreement</a></div>
      </header>
      {_alert("notice", notice)}{_alert("error", error)}
      <section class="app-metric-strip" aria-label="Agreement summary">
        <div class="app-metric"><div class="app-metric__value">{waiting}</div><div class="app-metric__label">Waiting for signer</div></div>
        <div class="app-metric"><div class="app-metric__value">{countersign}</div><div class="app-metric__label">Waiting for Anata</div></div>
        <div class="app-metric"><div class="app-metric__value">{completed}</div><div class="app-metric__label">Completed</div></div>
      </section>
      <p class="app-muted">{len(rows)} agreement{"s" if len(rows) != 1 else ""}</p>
      {workspace}
    """
    return render_operator_document(
        title="Click to sign | Anata Agent",
        navigation=navigation,
        body=body,
        page_class="esign-page",
    )


def render_create(
    *,
    navigation: str,
    csrf_token: str,
    template_key: str = "arena_event",
    form: Optional[dict[str, str]] = None,
    notice: str = "",
    error: str = "",
) -> str:
    form = form or {}
    selected = template_key if template_key in TEMPLATES else "arena_event"
    starter = TEMPLATES[selected]
    default_name, default_email = countersigner_defaults()
    signer_name = form.get("signer_name", "")
    signer_email = form.get("signer_email", "")
    countersigner_name = form.get("countersigner_name", default_name)
    countersigner_email = form.get("countersigner_email", default_email)
    related_kind = form.get("related_kind", "none")
    related_id = form.get("related_id", "")
    body_text = form.get("body", starter["body"])
    title = form.get("title", starter["title"])
    offering = form.get("offering", "outside")
    google_doc_url = form.get("google_doc_url", "")
    choices = "".join(
        f'<a class="esign-choice{" is-selected" if key == selected else ""}" href="{INDEX_URL}/new?template={key}#template">'
        f'<span>Template</span><strong>{_esc(item["label"])}</strong><p>{_esc(item["summary"])}</p></a>'
        for key, item in TEMPLATES.items()
    )
    offering_options = "".join(
        f'<option value="{key}"{" selected" if key == offering else ""}>{_esc(label)}</option>'
        for key, label in OFFERINGS.items()
    )
    body = f"""
      <header class="app-page-header">
        <div>
          <p class="admin-eyebrow">Building · click to sign</p>
          <h1>Send an agreement</h1>
          <p>Pick a starter, upload a PDF, or export a Google Doc. The signer gets one private link. Placeholder terms are marked and are not final legal language.</p>
        </div>
        <div class="app-page-actions"><a class="admin-btn admin-btn--ghost" href="{INDEX_URL}">All agreements</a></div>
      </header>
      {_alert("notice", notice)}{_alert("error", error)}
      <div class="app-alert app-alert--notice"><p>Built-in templates contain <strong>PLACEHOLDER</strong> terms on purpose. Replace them with the approved agreement, or check the box if this send is only a sample.</p></div>
      <div class="esign-choices">{choices}</div>
      <section class="esign-section" id="template">
        <h2>Built-in template</h2>
        <p class="esign-lead">Loaded starter: {_esc(starter["label"])}. Edit the text, then send. Party names in brackets are filled from the fields below.</p>
        <form method="post" action="{INDEX_URL}/template">
          {_hidden(csrf_token)}
          <input type="hidden" name="template_key" value="{_esc(selected)}">
          <div class="app-form-grid">
            {_field("Agreement name", f'<input name="title" required maxlength="255" value="{_esc(title)}">')}
            {_party_fields(signer_name=signer_name, signer_email=signer_email, countersigner_name=countersigner_name, countersigner_email=countersigner_email)}
            {_record_fields(related_kind, related_id)}
            <label class="app-field" style="grid-column: 1 / -1"><span>Agreement text</span><textarea name="body" required>{_esc(body_text)}</textarea></label>
            <label class="esign-consent" style="grid-column: 1 / -1">
              <input type="checkbox" name="acknowledge_placeholders" value="yes">
              <span>This copy still contains placeholder terms. I have read them and I am sending them on purpose.</span>
            </label>
            <div class="app-form-grid__actions"><button class="admin-btn" type="submit">Send for signature</button></div>
          </div>
        </form>
      </section>
      <section class="esign-section" id="upload">
        <h2>Someone else's PDF</h2>
        <p class="esign-lead">Use this for a client contract or a lease that already exists, including Boulder Ranch. The file is sent as-is. 8 MB maximum.</p>
        <form method="post" action="{INDEX_URL}/upload" enctype="multipart/form-data">
          {_hidden(csrf_token)}
          <div class="app-form-grid">
            {_field("Agreement name", f'<input name="title" required maxlength="255" value="{_esc(form.get("upload_title", ""))}">')}
            {_field("Offering", f"<select name=\"offering\">{offering_options}</select>")}
            {_field("PDF", '<input name="pdf_file" type="file" accept="application/pdf,.pdf" required>')}
            {_party_fields(signer_name=signer_name, signer_email=signer_email, countersigner_name=countersigner_name, countersigner_email=countersigner_email)}
            {_record_fields(related_kind, related_id)}
            <div class="app-form-grid__actions"><button class="admin-btn" type="submit">Send for signature</button></div>
          </div>
        </form>
      </section>
      <section class="esign-section" id="google-doc">
        <h2>Google Doc</h2>
        <p class="esign-lead">Agent exports the Doc to PDF and sends that file. The Doc must be shared with the Building service account. If export is not set up, download the PDF and use the upload above.</p>
        <form method="post" action="{INDEX_URL}/google-doc">
          {_hidden(csrf_token)}
          <div class="app-form-grid">
            {_field("Agreement name", f'<input name="title" required maxlength="255" value="">')}
            {_field("Offering", f"<select name=\"offering\">{offering_options}</select>")}
            {_field("Google Doc link", f'<input name="google_doc_url" required value="{_esc(google_doc_url)}" placeholder="https://docs.google.com/document/d/...">')}
            {_party_fields(signer_name=signer_name, signer_email=signer_email, countersigner_name=countersigner_name, countersigner_email=countersigner_email)}
            {_record_fields(related_kind, related_id)}
            <div class="app-form-grid__actions"><button class="admin-btn" type="submit">Export and send for signature</button></div>
          </div>
        </form>
      </section>
    """
    return render_operator_document(
        title="Send an agreement | Anata Agent",
        navigation=navigation,
        body=body,
        page_class="esign-page",
    )


def render_detail(
    *,
    navigation: str,
    csrf_token: str,
    agreement: dict[str, Any],
    base_url: str,
    notice: str = "",
    error: str = "",
) -> str:
    agreement_id = agreement["id"]
    family_rows = "".join(
        "<tr>"
        f'<td><a href="{INDEX_URL}/{_esc(item["id"])}">{_esc(item["title"])}</a></td>'
        f'<td>{_esc("Amendment " + str(item["amendment_number"]) if item["kind"] == "amendment" else "Original")}</td>'
        f'<td>{_status(item["status_label"], item["status"])}</td>'
        f'<td class="esign-hash">{_esc(item["document_sha256"])}</td>'
        "</tr>"
        for item in agreement["family"]
    )
    event_rows = "".join(
        "<tr>"
        f"<td>{_esc(format_stamp(item['occurred_at']))}</td>"
        f"<td>{_esc(item['event_type'].replace('_', ' '))}</td>"
        f"<td>{_esc(item['role'] or '—')}</td>"
        f"<td>{_esc(item['actor_email'] or item['actor_name'] or '—')}</td>"
        f"<td>{_esc(item['ip_address'] or '—')}</td>"
        f"<td>{_esc(item['details'] or item['typed_name'] or '—')}</td>"
        "</tr>"
        for item in agreement["events"]
    )
    next_action = _next_action(agreement, csrf_token, base_url)
    related = "Not attached to a booking or tenant."
    if agreement["related_kind"] == "reservation" and agreement["related_id"]:
        related = (
            f'<a href="/admin/building/bookings/{_esc(agreement["related_id"])}">'
            f'{_esc(agreement["related_label"] or "Booking")}</a>'
        )
    elif agreement["related_kind"] == "tenant" and agreement["related_id"]:
        related = (
            f'<a href="/admin/building/tenants">{_esc(agreement["related_label"] or "Tenant")}</a>'
            f' <span class="app-muted">{_esc(agreement["related_id"])}</span>'
        )
    amendment = ""
    if agreement["status"] == "completed":
        default_name, default_email = countersigner_defaults()
        amendment = f"""
        <section class="esign-section" id="amendment">
          <h2>Add an amendment</h2>
          <p class="esign-lead">The amendment is signed with the same flow and stays in this agreement's history. It does not replace the signed original.</p>
          <form method="post" action="{INDEX_URL}/{_esc(agreement_id)}/amendment">
            {_hidden(csrf_token)}
            <div class="app-form-grid">
              {_field("Amendment name", '<input name="title" maxlength="255" placeholder="Optional">')}
              {_party_fields(
                  signer_name=agreement["signer_name"],
                  signer_email=agreement["signer_email"],
                  countersigner_name=agreement["countersigner_name"] or default_name,
                  countersigner_email=agreement["countersigner_email"] or default_email,
              )}
              <label class="app-field" style="grid-column: 1 / -1"><span>Amendment text</span>
                <textarea name="body" required>{_esc(agreement["amendment_starter"])}</textarea>
              </label>
              <label class="esign-consent" style="grid-column: 1 / -1">
                <input type="checkbox" name="acknowledge_placeholders" value="yes">
                <span>This amendment still contains placeholder language. I am sending it on purpose.</span>
              </label>
              <div class="app-form-grid__actions"><button class="admin-btn" type="submit">Send amendment for signature</button></div>
            </div>
          </form>
        </section>
        """
    void = ""
    if agreement["status"] in {"out_for_signature", "awaiting_countersignature", "expired", "declined"}:
        void = f"""
        <section class="esign-section">
          <h2>Void</h2>
          <p class="esign-lead">Voiding stops a signature that is not finished. A completed agreement stays in the history.</p>
          <form method="post" action="{INDEX_URL}/{_esc(agreement_id)}/void">
            {_hidden(csrf_token)}
            <div class="app-form-grid">
              {_field("Type VOID and the agreement id", f'<input name="confirmation" required autocomplete="off" placeholder="VOID {agreement_id}">')}
              <div class="app-form-grid__actions"><button class="admin-btn admin-btn--ghost" type="submit">Void agreement</button></div>
            </div>
          </form>
        </section>
        """
    download = ""
    if agreement["has_signed_pdf"]:
        download = f'<a class="admin-btn" href="{INDEX_URL}/{_esc(agreement_id)}/signed.pdf">Download signed PDF</a>'
    body = f"""
      <header class="app-page-header">
        <div>
          <p class="admin-eyebrow">Building · click to sign · {_esc(agreement["offering_label"])}</p>
          <h1>{_esc(agreement["title"])}</h1>
          <p>Document fingerprint <span class="esign-hash">{_esc(agreement["document_sha256"])}</span></p>
        </div>
        <div class="app-page-actions">{_status(agreement["status_label"], agreement["status"])}{download}</div>
      </header>
      {_alert("notice", notice)}{_alert("error", error)}
      {next_action}
      <section class="app-metric-strip" aria-label="Parties">
        <div class="app-metric"><div class="app-metric__value" style="font-size:1rem">{_esc(agreement["signer_name"])}</div><div class="app-metric__label">Signer · {_esc(agreement["signer_email"])}</div></div>
        <div class="app-metric"><div class="app-metric__value" style="font-size:1rem">{_esc(agreement["countersigner_name"])}</div><div class="app-metric__label">Anata · {_esc(agreement["countersigner_email"])}</div></div>
        <div class="app-metric"><div class="app-metric__value" style="font-size:1rem">{related}</div><div class="app-metric__label">Attached record</div></div>
      </section>
      <section class="esign-section">
        <h2>Document</h2>
        <div class="esign-document" tabindex="0">{_esc(agreement.get("preview_text") or "Open the PDF to read this agreement.")}</div>
        <p><a href="{INDEX_URL}/{_esc(agreement_id)}/document.pdf">Open the PDF the signer reviews</a></p>
      </section>
      <section class="esign-section" id="history">
        <h2>Agreement history</h2>
        <p class="esign-lead">The original and every amendment stay in one list. Each row has its own fingerprint.</p>
        <div class="app-data-workspace"><table class="app-table">
          <thead><tr><th>Document</th><th>Kind</th><th>Status</th><th>SHA-256</th></tr></thead>
          <tbody>{family_rows}</tbody>
        </table></div>
      </section>
      <section class="esign-section">
        <h2>Audit trail</h2>
        <div class="app-data-workspace"><table class="app-table">
          <thead><tr><th>When</th><th>Event</th><th>Role</th><th>Email</th><th>IP</th><th>Detail</th></tr></thead>
          <tbody>{event_rows or '<tr><td colspan="6">No events yet.</td></tr>'}</tbody>
        </table></div>
      </section>
      {amendment}
      {void}
    """
    return render_operator_document(
        title=f"{agreement['title']} | Click to sign",
        navigation=navigation,
        body=body,
        page_class="esign-page",
    )


def _next_action(agreement: dict[str, Any], csrf_token: str, base_url: str) -> str:
    agreement_id = agreement["id"]
    status = agreement["status"]
    if status == "out_for_signature" and agreement["signer_link"]:
        url = f"{base_url}/sign/{agreement['signer_link']}"
        return f"""
        <section class="admin-action-panel">
          <div>
            <h2>Waiting for the signer</h2>
            <p>Email goes to {_esc(agreement["signer_email"])}. If it did not send, copy this private link. Do not post it anywhere public.</p>
            <p class="admin-action-meta"><input class="esign-hash" readonly value="{_esc(url)}" aria-label="Signer link" style="width:100%"></p>
          </div>
          <form method="post" action="{INDEX_URL}/{_esc(agreement_id)}/resend">
            {_hidden(csrf_token)}
            <input type="hidden" name="role" value="signer">
            <button class="admin-btn" type="submit">Email a fresh link</button>
          </form>
        </section>
        """
    if status == "awaiting_countersignature" and agreement["countersigner_link"]:
        url = f"{base_url}/sign/{agreement['countersigner_link']}"
        return f"""
        <section class="admin-action-panel">
          <div>
            <h2>Countersign for Anata</h2>
            <p>{_esc(agreement["signer_typed_name"] or agreement["signer_name"])} signed. {_esc(agreement["countersigner_name"])} reviews the same PDF and countersigns on this private link.</p>
            <p class="admin-action-meta"><input class="esign-hash" readonly value="{_esc(url)}" aria-label="Countersign link" style="width:100%"></p>
          </div>
          <form method="post" action="{INDEX_URL}/{_esc(agreement_id)}/resend">
            {_hidden(csrf_token)}
            <input type="hidden" name="role" value="countersigner">
            <button class="admin-btn" type="submit">Email the countersign link</button>
          </form>
        </section>
        """
    if status == "completed":
        return f"""
        <section class="admin-action-panel">
          <div>
            <h2>Both parties have signed</h2>
            <p>The signed PDF includes the audit page. It is attached to the booking or tenant when one was selected.</p>
          </div>
          <form method="post" action="{INDEX_URL}/{_esc(agreement_id)}/email-signed">
            {_hidden(csrf_token)}
            <button class="admin-btn admin-btn--ghost" type="submit">Email the signed PDF again</button>
          </form>
        </section>
        """
    if status == "expired":
        return '<div class="app-alert app-alert--blocked"><p>The signer link expired before anyone signed. Send the agreement again.</p></div>'
    if status == "declined":
        return '<div class="app-alert app-alert--blocked"><p>The signer declined. The decline is in the audit trail. Send a new agreement if the terms change.</p></div>'
    if status == "voided":
        return '<div class="app-alert app-alert--blocked"><p>This agreement was voided before it was fully signed.</p></div>'
    return ""
