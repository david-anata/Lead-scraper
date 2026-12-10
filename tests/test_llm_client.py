"""Shared LLM client: gateway on Vercel, direct key only off Vercel."""

import logging
from pathlib import Path
from types import SimpleNamespace

import pytest

from sales_support_agent.services import llm_client as llm


class _Msg:
    def __init__(self) -> None:
        self.content = [SimpleNamespace(text="ok", type="text")]
        self.model = "anthropic/claude-haiku-4.5"


def _default_create(**kwargs):
    _FakeAnthropic.kwargs.append(kwargs)
    return _Msg()


class _FakeAnthropic:
    calls = []
    kwargs = []

    def __init__(self, api_key=None, base_url=None):
        self.api_key = api_key
        self.base_url = base_url
        type(self).calls.append(self)

    class messages:
        create = staticmethod(_default_create)


@pytest.fixture
def fake_sdk(monkeypatch):
    import types
    _FakeAnthropic.calls = []
    _FakeAnthropic.kwargs = []
    _FakeAnthropic.messages.create = staticmethod(_default_create)
    module = types.ModuleType("anthropic")
    module.Anthropic = _FakeAnthropic
    monkeypatch.setitem(__import__("sys").modules, "anthropic", module)
    for name in ("VERCEL", "VERCEL_ENV", "VERCEL_URL", "VERCEL_REGION", "VERCEL_OIDC_TOKEN", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    return _FakeAnthropic


def test_direct_key_is_used_off_vercel(fake_sdk, caplog):
    with caplog.at_level(logging.INFO):
        client = llm.llm_client(caller="outbound_openers", api_key="direct-key")
        msg = client.messages.create(model=llm.HAIKU, max_tokens=10, messages=[{"role": "user", "content": "hi"}])
    assert msg.content[0].text == "ok"
    assert fake_sdk.calls[0].api_key == "direct-key"
    assert fake_sdk.calls[0].base_url is None
    assert fake_sdk.kwargs[0]["model"] == llm.HAIKU
    assert fake_sdk.kwargs[0]["extra_headers"]["ai-reporting-tags"] == "caller:outbound_openers"
    assert any("route=direct" in rec.message and "outbound_openers" in rec.message for rec in caplog.records)


def test_gateway_is_used_on_vercel_and_tags_the_caller(fake_sdk, monkeypatch):
    monkeypatch.setenv("VERCEL", "1")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "oidc-token")
    llm.llm_client(caller="abby_classify").messages.create(
        model=llm.HAIKU, max_tokens=10, messages=[{"role": "user", "content": "hi"}],
    )
    assert fake_sdk.calls[0].api_key == "oidc-token"
    assert fake_sdk.calls[0].base_url == llm.GATEWAY_BASE_URL
    assert fake_sdk.kwargs[0]["model"] == "anthropic/claude-haiku-4.5"
    gateway = fake_sdk.kwargs[0]["extra_body"]["providerOptions"]["gateway"]
    assert gateway["tags"] == ["caller:abby_classify"]
    assert gateway["models"] == ["google/gemini-2.5-flash-lite"]


def test_runtime_with_only_vercel_env_uses_the_gateway(fake_sdk, monkeypatch, caplog):
    monkeypatch.delenv("VERCEL", raising=False)
    monkeypatch.delenv("VERCEL_URL", raising=False)
    monkeypatch.delenv("VERCEL_REGION", raising=False)
    monkeypatch.setenv("VERCEL_ENV", "production")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "oidc-token")
    with caplog.at_level(logging.INFO):
        llm.llm_client(caller="call_coach").messages.create(
            model=llm.HAIKU, max_tokens=10, messages=[{"role": "user", "content": "hi"}],
        )
    assert fake_sdk.calls[0].api_key == "oidc-token"
    assert fake_sdk.calls[0].base_url == llm.GATEWAY_BASE_URL
    assert any("route=gateway" in rec.message and "call_coach" in rec.message for rec in caplog.records)


def test_vercel_without_oidc_raises_and_makes_no_direct_call(fake_sdk, monkeypatch, caplog):
    monkeypatch.delenv("VERCEL", raising=False)
    monkeypatch.setenv("VERCEL_ENV", "preview")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "direct-key")
    with caplog.at_level(logging.ERROR):
        with pytest.raises(llm.LLMError, match="No AI Gateway token on Vercel") as caught:
            llm.llm_client(caller="call_coach", api_key="direct-key").messages.create(
                model=llm.HAIKU, max_tokens=10, messages=[{"role": "user", "content": "hi"}],
            )
    assert "direct-key" not in str(caught.value)
    assert fake_sdk.calls == []
    assert llm.llm_available() is False
    assert llm.llm_available(api_key="direct-key") is False
    assert any(rec.levelno >= logging.ERROR and "call_coach" in rec.message for rec in caplog.records)


def test_gateway_error_raises_and_makes_no_direct_call(fake_sdk, monkeypatch, caplog):
    monkeypatch.setenv("VERCEL_ENV", "production")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "oidc-token")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "direct-key")

    def create(**kwargs):
        raise RuntimeError("gateway down secret-token-should-not-leak")

    fake_sdk.messages.create = staticmethod(create)
    with caplog.at_level(logging.ERROR):
        with pytest.raises(llm.LLMError, match="AI Gateway failed") as caught:
            llm.llm_client(caller="ads_narrative", api_key="direct-key").messages.create(
                model=llm.SONNET, max_tokens=10, messages=[{"role": "user", "content": "hi"}],
            )
    assert "secret-token" not in str(caught.value)
    assert len(fake_sdk.calls) == 1
    assert fake_sdk.calls[0].base_url == llm.GATEWAY_BASE_URL
    assert fake_sdk.calls[0].api_key == "oidc-token"
    assert any(rec.levelno >= logging.ERROR and "ads_narrative" in rec.message for rec in caplog.records)


def test_post_messages_gateway_error_makes_no_direct_call(monkeypatch):
    monkeypatch.setenv("VERCEL_ENV", "production")
    monkeypatch.delenv("VERCEL", raising=False)
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "oidc-token")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "direct-key")
    urls = []

    def post(url, **kwargs):
        urls.append(url)

        class _Response:
            def raise_for_status(self):
                err = RuntimeError("gateway down")
                err.response = SimpleNamespace(status_code=400)
                raise err

        return _Response()

    import requests

    monkeypatch.setattr(requests, "post", post)
    with pytest.raises(llm.LLMError, match="AI Gateway failed"):
        llm.post_messages(caller="article_engine", payload={"model": llm.HAIKU, "messages": []})
    assert urls == [f"{llm.GATEWAY_BASE_URL}/v1/messages"]


def test_llm_ping_reports_the_gateway_route(fake_sdk, monkeypatch):
    monkeypatch.delenv("VERCEL", raising=False)
    monkeypatch.setenv("VERCEL_ENV", "production")
    monkeypatch.setenv("VERCEL_OIDC_TOKEN", "oidc-token")
    result = llm.llm_ping()
    assert result["ok"] is True
    assert result["route"] == "gateway"
    assert result["model"] == "anthropic/claude-haiku-4.5"


def test_website_ops_root_is_tmp_when_only_vercel_env_is_set(monkeypatch):
    monkeypatch.delenv("VERCEL", raising=False)
    monkeypatch.delenv("VERCEL_URL", raising=False)
    monkeypatch.delenv("VERCEL_REGION", raising=False)
    monkeypatch.delenv("WEBSITE_OPS_ROOT", raising=False)
    monkeypatch.setenv("VERCEL_ENV", "production")
    from sales_support_agent.config import load_settings

    assert load_settings().website_ops_root == Path("/tmp/website_ops")


def test_header_without_env_var_uses_gateway(fake_sdk, monkeypatch):
    import types

    monkeypatch.setenv("VERCEL", "1")
    headers = types.ModuleType("vercel.headers")
    headers.get = lambda name: "header-token" if str(name).lower() == "x-vercel-oidc-token" else ""
    vercel_mod = types.ModuleType("vercel")
    vercel_mod.headers = headers
    monkeypatch.setitem(__import__("sys").modules, "vercel", vercel_mod)
    monkeypatch.setitem(__import__("sys").modules, "vercel.headers", headers)
    llm.llm_client(caller="llm_ping").messages.create(
        model=llm.HAIKU, max_tokens=10, messages=[{"role": "user", "content": "hi"}],
    )
    assert fake_sdk.calls[0].api_key == "header-token"
    assert fake_sdk.calls[0].base_url == llm.GATEWAY_BASE_URL
    assert fake_sdk.kwargs[0]["extra_headers"]["ai-reporting-tags"] == "caller:llm_ping"


def test_request_context_without_env_var_uses_gateway(fake_sdk, monkeypatch):
    monkeypatch.setenv("VERCEL", "1")
    token = llm.bind_request_oidc("context-token")
    try:
        llm.llm_client(caller="llm_ping").messages.create(
            model=llm.HAIKU, max_tokens=10, messages=[{"role": "user", "content": "hi"}],
        )
    finally:
        llm.reset_request_oidc(token)
    assert fake_sdk.calls[0].api_key == "context-token"
    assert fake_sdk.calls[0].base_url == llm.GATEWAY_BASE_URL


def test_background_thread_inherits_oidc_context():
    seen = []
    token = llm.bind_request_oidc("threaded-token")

    def read() -> None:
        seen.append(llm._oidc_token())

    try:
        thread = llm.start_background_thread(read)
        thread.join(timeout=2)
    finally:
        llm.reset_request_oidc(token)
    assert seen == ["threaded-token"]


def test_llm_ping_route_requires_internal_api_key(monkeypatch):
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from sales_support_agent.api.llm_ping import router

    def fake_ping():
        return {"route": "gateway", "model": "anthropic/claude-haiku-4.5", "ok": True}

    monkeypatch.setattr("sales_support_agent.api.llm_ping.llm_ping", fake_ping)
    app = FastAPI()
    app.state.settings = SimpleNamespace(internal_api_key="internal-test-key")
    app.include_router(router)
    client = TestClient(app)
    assert client.get("/api/admin/llm-ping").status_code == 401
    response = client.get(
        "/api/admin/llm-ping",
        headers={"X-Internal-Api-Key": "internal-test-key"},
    )
    assert response.status_code == 200
    assert response.json() == {
        "route": "gateway",
        "model": "anthropic/claude-haiku-4.5",
        "ok": True,
    }


def test_no_credentials_raise(monkeypatch):
    for name in ("VERCEL", "VERCEL_ENV", "VERCEL_URL", "VERCEL_REGION", "VERCEL_OIDC_TOKEN", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(name, raising=False)

    class _Missing:
        def __init__(self, api_key=None, base_url=None):
            raise RuntimeError("Could not resolve authentication method")

    import types
    module = types.ModuleType("anthropic")
    module.Anthropic = _Missing
    monkeypatch.setitem(__import__("sys").modules, "anthropic", module)
    with pytest.raises(llm.LLMError, match="No AI Gateway token"):
        llm.llm_client(caller="marketing_intake").messages.create(
            model=llm.HAIKU, max_tokens=10, messages=[{"role": "user", "content": "hi"}],
        )


def test_abby_caches_system_prompt_and_uses_sonnet_only_to_draft(monkeypatch):
    import abby

    prompts = []

    class Msg:
        def __init__(self, text):
            self.content = [SimpleNamespace(text=text, type="text")]

    def create(**kwargs):
        prompts.append(kwargs)
        if kwargs["model"] == abby.CLASSIFY_MODEL:
            # interested and price stop after classification. not_now still drafts.
            return Msg('{"category": "not_now", "confidence": 0.9, "reply": null}')
        return Msg('{"reply": "Thanks. Grab a time with David.", "cc_david": false}')

    monkeypatch.setattr(
        llm,
        "llm_client",
        lambda **kwargs: SimpleNamespace(messages=SimpleNamespace(create=create)),
    )
    raw = abby.call_model("Prospect said yes.")
    assert "not_now" in raw
    assert "Thanks" in raw
    assert prompts[0]["model"] == abby.CLASSIFY_MODEL
    assert prompts[1]["model"] == abby.DRAFT_MODEL
    assert prompts[0]["system"][0]["cache_control"] == {"type": "ephemeral"}
    assert prompts[1]["system"][0]["cache_control"] == {"type": "ephemeral"}
