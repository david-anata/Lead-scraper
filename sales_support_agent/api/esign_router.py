"""Staff and signer routes for in-house click-to-sign.

Staff routes sit under Building and use the same form token as other Building
writes. The public link is a bearer token plus a cookie set when the signer
opens the page, so another site cannot submit the form.
"""

from __future__ import annotations

import hmac
from typing import Any
from urllib.parse import urlencode

from fastapi import APIRouter, Depends, File, Form, Request, UploadFile
from fastapi.responses import HTMLResponse, RedirectResponse, Response

from sales_support_agent.models.database import session_scope
from sales_support_agent.services.admin_nav import render_agent_nav
from sales_support_agent.services.auth_deps import require_tool
from sales_support_agent.services.building_security import (
    csrf_token,
    require_building_form_security,
)
from sales_support_agent.services.esign.errors import EsignError
from sales_support_agent.services.esign.pages import (
    INDEX_URL,
    render_create,
    render_detail,
    render_index,
    render_storage_blocked,
)
from sales_support_agent.services.esign.pdf import MAX_UPLOAD_BYTES
from sales_support_agent.services.esign.service import (
    agreement_detail,
    apply_signature,
    client_address,
    decline_signature,
    document_bytes,
    list_agreements,
    public_pdf,
    public_view,
    resend_completed_pdf,
    resend_link,
    send_amendment,
    send_google_doc,
    send_pdf,
    send_template,
    storage_ready,
    void_agreement,
)
from sales_support_agent.services.esign.service import _token_hash
from sales_support_agent.services.esign.signer_page import (
    render_signer_message,
    render_signer_page,
)


admin_router = APIRouter(prefix="/admin/building/click-to-sign", tags=["building-esign"])
public_router = APIRouter(prefix="/sign", tags=["esign-public"])
_FORM = [Depends(require_building_form_security)]
_NO_STORE = {
    "Cache-Control": "private, no-store",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
}


def _actor(user: dict[str, Any]) -> str:
    return str(user.get("email") or "building-operator")


def _base_url(request: Request) -> str:
    forwarded_host = (request.headers.get("x-forwarded-host") or "").split(",")[0].strip()
    forwarded_proto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip()
    if forwarded_host:
        return f"{forwarded_proto or 'https'}://{forwarded_host}".rstrip("/")
    return str(request.base_url).rstrip("/")


def _redirect(target: str, *, notice: str = "", error: str = "") -> RedirectResponse:
    query = urlencode({"notice": notice} if notice else {"error": error} if error else {})
    destination = f"{target}?{query}" if query else target
    return RedirectResponse(destination, status_code=303)


def _nav(user: dict[str, Any]) -> str:
    return render_agent_nav("building_esign", user=user)


def _pdf_response(data: bytes, filename: str) -> Response:
    return Response(
        content=data,
        media_type="application/pdf",
        headers={
            **_NO_STORE,
            "Content-Disposition": f'inline; filename="{filename}"',
        },
    )


def _request_client(request: Request) -> tuple[str, str, str]:
    host = request.client.host if request.client else ""
    ip_address, forwarded = client_address(request.headers, host)
    user_agent = (request.headers.get("user-agent") or "")[:2000]
    return ip_address, forwarded, user_agent


def _confirm_cookie(token: str) -> str:
    return _token_hash(token)


@admin_router.get("", response_class=HTMLResponse)
def esign_index(
    request: Request,
    notice: str = "",
    error: str = "",
    user: dict = Depends(require_tool("building.manage")),
) -> HTMLResponse:
    navigation = _nav(user)
    with session_scope(request.app.state.session_factory) as session:
        if not storage_ready(session):
            page = render_storage_blocked(navigation=navigation)
        else:
            page = render_index(
                navigation=navigation,
                rows=list_agreements(session),
                notice=notice,
                error=error,
            )
    return HTMLResponse(page, headers=_NO_STORE)


@admin_router.get("/new", response_class=HTMLResponse)
def esign_new(
    request: Request,
    template: str = "arena_event",
    error: str = "",
    user: dict = Depends(require_tool("building.manage")),
) -> HTMLResponse:
    navigation = _nav(user)
    with session_scope(request.app.state.session_factory) as session:
        ready = storage_ready(session)
    if not ready:
        return HTMLResponse(render_storage_blocked(navigation=navigation), headers=_NO_STORE)
    return HTMLResponse(
        render_create(
            navigation=navigation,
            csrf_token=csrf_token(user),
            template_key=template,
            error=error,
        ),
        headers=_NO_STORE,
    )


@admin_router.post("/template", dependencies=_FORM)
def esign_send_template(
    request: Request,
    template_key: str = Form(...),
    title: str = Form(""),
    body: str = Form(""),
    signer_name: str = Form(""),
    signer_email: str = Form(""),
    countersigner_name: str = Form(""),
    countersigner_email: str = Form(""),
    related_kind: str = Form("none"),
    related_id: str = Form(""),
    acknowledge_placeholders: str = Form(""),
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    form = {
        "title": title,
        "body": body,
        "signer_name": signer_name,
        "signer_email": signer_email,
        "countersigner_name": countersigner_name,
        "countersigner_email": countersigner_email,
        "related_kind": related_kind,
        "related_id": related_id,
    }
    try:
        with session_scope(request.app.state.session_factory) as session:
            if not storage_ready(session):
                raise EsignError("Click-to-sign storage is not on this database yet.")
            result = send_template(
                session,
                request.app.state.settings,
                template_key=template_key,
                title=title,
                body=body,
                signer_name=signer_name,
                signer_email=signer_email,
                countersigner_name=countersigner_name,
                countersigner_email=countersigner_email,
                related_kind=related_kind,
                related_id=related_id,
                acknowledge_placeholders=acknowledge_placeholders,
                actor=_actor(user),
                base_url=_base_url(request),
            )
    except EsignError as exc:
        page = render_create(
            navigation=_nav(user),
            csrf_token=csrf_token(user),
            template_key=template_key,
            form=form,
            error=exc.message,
        )
        return HTMLResponse(page, status_code=400, headers=_NO_STORE)
    notice = "Sent for signature." if result["email_sent"] else (
        "The agreement is ready. Email did not send, so copy the signer link on this page."
    )
    return _redirect(f"{INDEX_URL}/{result['agreement_id']}", notice=notice)


@admin_router.post("/upload", dependencies=_FORM)
async def esign_send_upload(
    request: Request,
    title: str = Form(""),
    offering: str = Form(""),
    signer_name: str = Form(""),
    signer_email: str = Form(""),
    countersigner_name: str = Form(""),
    countersigner_email: str = Form(""),
    related_kind: str = Form("none"),
    related_id: str = Form(""),
    pdf_file: UploadFile = File(...),
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    payload = await pdf_file.read(MAX_UPLOAD_BYTES + 1)
    form = {
        "upload_title": title,
        "offering": offering,
        "signer_name": signer_name,
        "signer_email": signer_email,
        "countersigner_name": countersigner_name,
        "countersigner_email": countersigner_email,
        "related_kind": related_kind,
        "related_id": related_id,
    }
    try:
        with session_scope(request.app.state.session_factory) as session:
            if not storage_ready(session):
                raise EsignError("Click-to-sign storage is not on this database yet.")
            result = send_pdf(
                session,
                request.app.state.settings,
                pdf=payload,
                filename=pdf_file.filename or "contract.pdf",
                title=title,
                offering=offering,
                signer_name=signer_name,
                signer_email=signer_email,
                countersigner_name=countersigner_name,
                countersigner_email=countersigner_email,
                related_kind=related_kind,
                related_id=related_id,
                actor=_actor(user),
                base_url=_base_url(request),
            )
    except EsignError as exc:
        page = render_create(
            navigation=_nav(user),
            csrf_token=csrf_token(user),
            form=form,
            error=exc.message,
        )
        return HTMLResponse(page, status_code=400, headers=_NO_STORE)
    notice = "Sent for signature." if result["email_sent"] else (
        "The PDF is ready to sign. Email did not send, so copy the signer link on this page."
    )
    return _redirect(f"{INDEX_URL}/{result['agreement_id']}", notice=notice)


@admin_router.post("/google-doc", dependencies=_FORM)
def esign_send_google_doc(
    request: Request,
    title: str = Form(""),
    offering: str = Form(""),
    google_doc_url: str = Form(""),
    signer_name: str = Form(""),
    signer_email: str = Form(""),
    countersigner_name: str = Form(""),
    countersigner_email: str = Form(""),
    related_kind: str = Form("none"),
    related_id: str = Form(""),
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    form = {
        "google_doc_url": google_doc_url,
        "offering": offering,
        "signer_name": signer_name,
        "signer_email": signer_email,
        "countersigner_name": countersigner_name,
        "countersigner_email": countersigner_email,
        "related_kind": related_kind,
        "related_id": related_id,
    }
    try:
        with session_scope(request.app.state.session_factory) as session:
            if not storage_ready(session):
                raise EsignError("Click-to-sign storage is not on this database yet.")
            result = send_google_doc(
                session,
                request.app.state.settings,
                document_url=google_doc_url,
                title=title,
                offering=offering,
                signer_name=signer_name,
                signer_email=signer_email,
                countersigner_name=countersigner_name,
                countersigner_email=countersigner_email,
                related_kind=related_kind,
                related_id=related_id,
                actor=_actor(user),
                base_url=_base_url(request),
            )
    except EsignError as exc:
        page = render_create(
            navigation=_nav(user),
            csrf_token=csrf_token(user),
            form=form,
            error=exc.message,
        )
        return HTMLResponse(page, status_code=400, headers=_NO_STORE)
    notice = "Exported from Google Docs and sent for signature." if result["email_sent"] else (
        "The Doc was exported. Email did not send, so copy the signer link on this page."
    )
    return _redirect(f"{INDEX_URL}/{result['agreement_id']}", notice=notice)


@admin_router.get("/{agreement_id}", response_class=HTMLResponse)
def esign_detail(
    agreement_id: str,
    request: Request,
    notice: str = "",
    error: str = "",
    user: dict = Depends(require_tool("building.manage")),
) -> HTMLResponse:
    navigation = _nav(user)
    try:
        with session_scope(request.app.state.session_factory) as session:
            if not storage_ready(session):
                return HTMLResponse(render_storage_blocked(navigation=navigation), headers=_NO_STORE)
            detail = agreement_detail(session, agreement_id)
    except EsignError as exc:
        return HTMLResponse(
            render_index(navigation=navigation, rows=[], error=exc.message),
            status_code=404,
            headers=_NO_STORE,
        )
    return HTMLResponse(
        render_detail(
            navigation=navigation,
            csrf_token=csrf_token(user),
            agreement=detail,
            base_url=_base_url(request),
            notice=notice,
            error=error,
        ),
        headers=_NO_STORE,
    )


@admin_router.get("/{agreement_id}/document.pdf")
def esign_staff_pdf(
    agreement_id: str,
    request: Request,
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    del user
    try:
        with session_scope(request.app.state.session_factory) as session:
            data, filename = document_bytes(session, agreement_id, signed=False)
    except EsignError as exc:
        return HTMLResponse(exc.message, status_code=404)
    return _pdf_response(data, filename)


@admin_router.get("/{agreement_id}/signed.pdf")
def esign_staff_signed_pdf(
    agreement_id: str,
    request: Request,
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    del user
    try:
        with session_scope(request.app.state.session_factory) as session:
            data, filename = document_bytes(session, agreement_id, signed=True)
    except EsignError as exc:
        return HTMLResponse(exc.message, status_code=404)
    return _pdf_response(data, filename)


@admin_router.post("/{agreement_id}/amendment", dependencies=_FORM)
def esign_amend(
    agreement_id: str,
    request: Request,
    title: str = Form(""),
    body: str = Form(""),
    signer_name: str = Form(""),
    signer_email: str = Form(""),
    countersigner_name: str = Form(""),
    countersigner_email: str = Form(""),
    acknowledge_placeholders: str = Form(""),
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    try:
        with session_scope(request.app.state.session_factory) as session:
            result = send_amendment(
                session,
                request.app.state.settings,
                parent_id=agreement_id,
                title=title,
                body=body,
                signer_name=signer_name,
                signer_email=signer_email,
                countersigner_name=countersigner_name,
                countersigner_email=countersigner_email,
                acknowledge_placeholders=acknowledge_placeholders,
                actor=_actor(user),
                base_url=_base_url(request),
            )
    except EsignError as exc:
        return _redirect(f"{INDEX_URL}/{agreement_id}", error=exc.message)
    notice = "Amendment sent for signature." if result["email_sent"] else (
        "The amendment is ready. Email did not send, so copy the signer link."
    )
    return _redirect(f"{INDEX_URL}/{result['agreement_id']}", notice=notice)


@admin_router.post("/{agreement_id}/void", dependencies=_FORM)
def esign_void(
    agreement_id: str,
    request: Request,
    confirmation: str = Form(""),
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    try:
        with session_scope(request.app.state.session_factory) as session:
            void_agreement(session, agreement_id, confirmation=confirmation, actor=_actor(user))
    except EsignError as exc:
        return _redirect(f"{INDEX_URL}/{agreement_id}", error=exc.message)
    return _redirect(f"{INDEX_URL}/{agreement_id}", notice="Agreement voided. No signature can be added.")


@admin_router.post("/{agreement_id}/resend", dependencies=_FORM)
def esign_resend(
    agreement_id: str,
    request: Request,
    role: str = Form("signer"),
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    try:
        with session_scope(request.app.state.session_factory) as session:
            result = resend_link(
                session,
                request.app.state.settings,
                agreement_id,
                role=role,
                actor=_actor(user),
                base_url=_base_url(request),
            )
    except EsignError as exc:
        return _redirect(f"{INDEX_URL}/{agreement_id}", error=exc.message)
    notice = "A fresh link was emailed." if result["email_sent"] else (
        "A fresh link is ready to copy. Email did not send."
    )
    return _redirect(f"{INDEX_URL}/{agreement_id}", notice=notice)


@admin_router.post("/{agreement_id}/email-signed", dependencies=_FORM)
def esign_email_signed(
    agreement_id: str,
    request: Request,
    user: dict = Depends(require_tool("building.manage")),
) -> Response:
    del user
    try:
        with session_scope(request.app.state.session_factory) as session:
            result = resend_completed_pdf(session, request.app.state.settings, agreement_id)
    except EsignError as exc:
        return _redirect(f"{INDEX_URL}/{agreement_id}", error=exc.message)
    notice = "The signed PDF was emailed to both parties." if result["email_sent"] else (
        result["email_error"] or "Email did not send. Download the PDF from this page."
    )
    return _redirect(f"{INDEX_URL}/{agreement_id}", notice=notice)


def _set_confirm_cookie(response: HTMLResponse, request: Request, token: str) -> HTMLResponse:
    response.set_cookie(
        "esign_confirm",
        _confirm_cookie(token),
        max_age=60 * 60 * 24 * 14,
        httponly=True,
        samesite="lax",
        secure=request.url.scheme == "https",
        path=f"/sign/{token}",
    )
    return response


def _cookie_matches(request: Request, token: str) -> bool:
    supplied = request.cookies.get("esign_confirm") or ""
    expected = _confirm_cookie(token)
    return bool(supplied) and hmac.compare_digest(supplied, expected)


@public_router.get("/{token}", response_class=HTMLResponse)
def sign_page(token: str, request: Request) -> HTMLResponse:
    try:
        with session_scope(request.app.state.session_factory) as session:
            if not storage_ready(session):
                raise EsignError("This signing link is not available.")
            ip_address, forwarded, user_agent = _request_client(request)
            view = public_view(
                session,
                token,
                ip_address=ip_address,
                forwarded_for=forwarded,
                user_agent=user_agent,
            )
    except EsignError as exc:
        return HTMLResponse(
            render_signer_message("This link is closed", exc.message),
            status_code=404,
            headers=_NO_STORE,
        )
    response = HTMLResponse(render_signer_page(view), headers=_NO_STORE)
    return _set_confirm_cookie(response, request, token)


@public_router.post("/{token}", response_class=HTMLResponse)
def sign_submit(
    token: str,
    request: Request,
    typed_name: str = Form(""),
    typed_email: str = Form(""),
    consent: str = Form(""),
    intent: str = Form("sign"),
) -> HTMLResponse:
    if not _cookie_matches(request, token):
        return HTMLResponse(
            render_signer_message(
                "Open your signing link",
                "Open the agreement from the email link, review it, and sign on that page.",
            ),
            status_code=403,
            headers=_NO_STORE,
        )
    ip_address, forwarded, user_agent = _request_client(request)
    try:
        with session_scope(request.app.state.session_factory) as session:
            if intent == "decline":
                decline_signature(
                    session,
                    token,
                    typed_email=typed_email,
                    ip_address=ip_address,
                    forwarded_for=forwarded,
                    user_agent=user_agent,
                )
            else:
                apply_signature(
                    session,
                    request.app.state.settings,
                    token,
                    typed_name=typed_name,
                    typed_email=typed_email,
                    consent=consent,
                    base_url=_base_url(request),
                    ip_address=ip_address,
                    forwarded_for=forwarded,
                    user_agent=user_agent,
                )
    except EsignError as exc:
        try:
            with session_scope(request.app.state.session_factory) as session:
                view = public_view(
                    session,
                    token,
                    ip_address=ip_address,
                    forwarded_for=forwarded,
                    user_agent=user_agent,
                )
        except EsignError as closed:
            return HTMLResponse(
                render_signer_message("This link is closed", closed.message),
                status_code=400,
                headers=_NO_STORE,
            )
        response = HTMLResponse(
            render_signer_page(view, error=exc.message),
            status_code=400,
            headers=_NO_STORE,
        )
        return _set_confirm_cookie(response, request, token)
    return RedirectResponse(f"/sign/{token}", status_code=303)


@public_router.get("/{token}/document.pdf")
def sign_pdf(token: str, request: Request) -> Response:
    try:
        with session_scope(request.app.state.session_factory) as session:
            data, filename, _signed = public_pdf(session, token)
    except EsignError as exc:
        return HTMLResponse(exc.message, status_code=404, headers=_NO_STORE)
    return _pdf_response(data, filename)
