"""Public page where a signer or Anata countersigner reviews and signs."""

from __future__ import annotations

import html
from typing import Any

from sales_support_agent.services.esign.service import format_stamp
from sales_support_agent.services.ui_shell import render_transition_document


def _esc(value: Any) -> str:
    return html.escape("" if value is None else str(value))


def render_signer_page(view: dict[str, Any], *, error: str = "") -> str:
    """Render the review-and-sign page for one private link."""

    token = view["token"]
    pdf_href = f"/sign/{token}/document.pdf"
    role_label = "Countersign for Anata" if view["role"] == "countersigner" else "Sign the agreement"
    error_html = (
        f'<div class="app-alert app-alert--error" role="alert"><p>{_esc(error)}</p></div>'
        if error else ""
    )
    banner = ""
    if view.get("contains_placeholder"):
        banner = (
            '<div class="esign-banner" role="note"><strong>This copy still says PLACEHOLDER.</strong> '
            "Those words are not final terms. Sign only if you were told this is a sample, "
            "or ask Anata for the approved agreement.</div>"
        )
    if view.get("already_signed"):
        if view.get("completed") and view.get("has_signed_pdf"):
            follow = (
                "<p>Both parties have signed. Download the PDF, which includes the audit page. "
                "Anata also emails that file to both email addresses when mail is configured.</p>"
                f'<p><a class="admin-btn" href="{pdf_href}">Download the signed PDF</a></p>'
            )
            heading = "Fully signed"
        elif view["role"] == "signer":
            follow = (
                "<p>Anata still needs to countersign. Both parties receive the signed PDF after that.</p>"
            )
            heading = "You signed"
        else:
            follow = "<p>Your countersignature is recorded.</p>"
            heading = "Countersigned"
        body = f"""
        <article class="esign-sheet">
          <p class="esign-kicker">Anata · electronic signature</p>
          <h1>{heading}</h1>
          <p class="esign-lead">{_esc(view["title"])}</p>
          {follow}
          <p class="esign-hash">Document fingerprint {_esc(view["document_sha256"])}</p>
        </article>
        """
        return render_transition_document(title=f"{heading} | Anata", body=body)

    prior = ""
    if view["role"] == "countersigner" and view.get("signer_event"):
        signed = view.get("signer_signed_at")
        prior = f"""
        <section class="esign-panel">
          <p class="esign-kicker">Already signed</p>
          <p><strong>{_esc(view.get("signer_typed_name") or "The signer")}</strong> signed as {_esc(view.get("signer_email") or "")}.</p>
          <p class="esign-lead">{_esc(format_stamp(signed))}</p>
          <p class="esign-hash">Document fingerprint {_esc(view["document_sha256"])}</p>
        </section>
        """
    consent_paragraphs = "".join(
        f"<p>{_esc(line)}</p>" if line else "<br>"
        for line in str(view["consent_text"]).split("\n")
    )
    kind = "Amendment" if view.get("kind") == "amendment" else view.get("offering_label") or "Agreement"
    body = f"""
    <article class="esign-sheet">
      <p class="esign-kicker">Anata · { _esc(kind) }</p>
      <h1>{_esc(view["title"])}</h1>
      <p class="esign-lead">{role_label}. This link expires {_esc(format_stamp(view["expires_at"]))}.</p>
      {error_html}
      {banner}
      <ol class="esign-steps">
        <li><span>Step 1</span>Review the PDF</li>
        <li><span>Step 2</span>Read the consent</li>
        <li><span>Step 3</span>Type your name and agree</li>
      </ol>
      {prior}
      <section class="esign-panel">
        <h2>Document</h2>
        <div class="esign-document" tabindex="0">{_esc(view.get("preview_text") or "Open the PDF to read this agreement.")}</div>
        <p><a href="{pdf_href}">Open or download the PDF</a>. The fingerprint below is of that file.</p>
        <p class="esign-hash">SHA-256 {_esc(view["document_sha256"])}</p>
      </section>
      <section class="esign-panel">
        <h2>Electronic signature consent</h2>
        {consent_paragraphs}
      </section>
      <form method="post" action="/sign/{_esc(token)}">
        <div class="app-form-grid">
          <label class="app-field"><span>Legal name</span>
            <input name="typed_name" required maxlength="120" autocomplete="name" value="{_esc(view.get("invited_name") or "")}">
          </label>
          <label class="app-field"><span>Email this agreement was sent to</span>
            <input name="typed_email" type="email" required maxlength="320" autocomplete="email" value="">
          </label>
          <label class="esign-consent" style="grid-column: 1 / -1">
            <input type="checkbox" name="consent" value="yes">
            <span>I agree to sign this document electronically. I have read the consent above, and I intend my typed name to be my signature.</span>
          </label>
          <div class="esign-actions" style="grid-column: 1 / -1">
            <button class="admin-btn" type="submit" name="intent" value="sign">{_esc(role_label)}</button>
            {"<button class=\"admin-btn admin-btn--ghost\" type=\"submit\" name=\"intent\" value=\"decline\">I decline to sign</button>" if view["role"] == "signer" else ""}
          </div>
        </div>
      </form>
    </article>
    """
    return render_transition_document(
        title=f"Review and sign | {view['title']}",
        body=body,
        extra_head='<meta name="robots" content="noindex, nofollow"><meta name="referrer" content="no-referrer">',
    )


def render_signer_message(title: str, message: str) -> str:
    """A closed, expired, or unknown link. The copy does not reveal which one beyond the sentence."""

    body = f"""
    <article class="esign-sheet">
      <p class="esign-kicker">Anata · electronic signature</p>
      <h1>{_esc(title)}</h1>
      <p class="esign-lead">{_esc(message)}</p>
      <p>If you still need to sign, ask Anata to send a new link from the agreement in Agent.</p>
    </article>
    """
    return render_transition_document(title=f"{title} | Anata", body=body)
