"""December 11, 2026 receptionist fixes from the Haley call audit."""

from __future__ import annotations

from datetime import date

from voice.attribution import apply_heard_about, is_junk_heard_answer, should_ask_how_heard
from voice.knowledge import hours_guidance, load_knowledge_text
from voice.lines import LineContext
from voice.main import create_app
from voice.notify import call_summary_text, should_send_call_summary, should_text_about_call
from voice.prompts import build_instructions
from voice.screening import ScreenInput, decide, looks_like_solicitation
from voice.session import CallSession
from voice.xai_status import note_http_status, xai_ok
from voice.tests.test_store_and_app import _settings


def _screen(**overrides: object) -> ScreenInput:
    base = dict(
        category="other",
        reason="",
        notes="",
        wants_live_person=False,
        is_building_emergency=False,
        is_current_tenant=False,
        is_known_customer=False,
        qualified_opportunity=False,
        caller_number="+14155550100",
        caller_name="",
        company="",
        event_date="",
        guest_count="",
        event_or_interest_type="",
        known_numbers=frozenset(),
        forward_configured=True,
    )
    base.update(overrides)
    return ScreenInput(**base)  # type: ignore[arg-type]


def _session(**overrides: object) -> CallSession:
    session = CallSession(
        call_sid="CA1",
        caller_number="+18015550100",
        dialed_number="+13853363562",
        line=LineContext(id="main", label="Anata"),
    )
    for key, value in overrides.items():
        setattr(session, key, value)
    return session


def test_carriers_and_dropoffs_are_not_forwarded() -> None:
    ups = decide(
        _screen(
            category="other",
            reason="UPS driver with a package for Everly Co, needs a door code",
            caller_asked_for_person=True,
            wants_live_person=True,
        )
    )
    assert ups.allow_transfer is False
    assert "mail room" in ups.speak
    assert "door code" in ups.speak.casefold()
    stuck = decide(_screen(reason="FedEx driver can't get in the side door"))
    assert stuck.allow_transfer is False
    flood = decide(
        _screen(
            category="urgent",
            reason="Flood in the mail room",
            is_building_emergency=True,
        )
    )
    assert flood.allow_transfer is True


def test_funding_pitches_are_spam_and_not_texted() -> None:
    pitch = decide(
        _screen(
            category="lead",
            reason="We can get you a merchant cash advance and working capital today",
            caller_asked_for_person=True,
            wants_live_person=True,
            caller_name="Sam",
        )
    )
    assert pitch.allow_transfer is False
    assert pitch.category == "spam"
    assert looks_like_solicitation("This is an MCA funding offer for your business")
    assert should_text_about_call("spam") is False


def test_a_weekday_conference_is_not_weekends_only() -> None:
    wednesday = hours_guidance(date(2026, 12, 9), "large")
    assert "parking is limited" in wednesday.casefold()
    assert "tour first" in wednesday.casefold()
    assert "$2,000" in wednesday
    assert "weekends only" in wednesday.casefold()
    assert "do not say large events are weekends only" in wednesday.casefold()
    knowledge = load_knowledge_text().casefold()
    assert "packages for tenants go to the front desk" not in knowledge
    assert "mail room" in knowledge
    assert "side door" in knowledge
    assert "everly" in knowledge


def test_how_heard_waits_for_the_end_and_drops_fragments() -> None:
    session = _session(
        category="lead",
        reason="A Saturday birthday",
        caller_name="Haley",
        business_line="event",
    )
    session.add_turn("Caller", "I need a real person.")
    assert should_ask_how_heard(session, wrapping_up=True) is False
    assert is_junk_heard_answer("I'm Haley.")
    assert is_junk_heard_answer("I'm call, sorry, go")
    assert not is_junk_heard_answer("I found you on Google")
    asked = _session(category="lead", caller_name="Jamie", summary="Birthday")
    asked.add_turn("Anata", "By the way, how'd you hear about us?")
    asked.add_turn("Caller", "I'm Haley.")
    apply_heard_about(asked)
    assert asked.heard_about_raw == ""
    assert asked.heard_about_source == "unknown"
    prompt = build_instructions(_session())
    assert "Keller" in prompt
    assert "spell" in prompt.casefold()


def test_alert_does_not_repeat_called_about_or_text_david_after_he_answered() -> None:
    session = _session(
        caller_name="Paulette",
        company="RQ Construction",
        summary="aRQ Construction's Paulette called about a pallet drop-off",
        callback_needed=False,
        action="handled",
    )
    text = call_summary_text(session)
    assert "aRQ" not in text
    assert text.count("called about") == 1
    assert "pallet" in text
    assert "RQ Construction" in text
    session.transfer_accepted = True
    session.action = "transferred"
    session.transfer_outcome = "answered"
    assert should_send_call_summary(session) is False


def test_health_reports_an_xai_402_without_spamming_the_alert() -> None:
    assert note_http_status(402) is True
    assert note_http_status(402) is False
    assert xai_ok() is False
    app = create_app(_settings())
    from fastapi.testclient import TestClient

    health = TestClient(app).get("/health").json()
    assert health["xai_ok"] is False
    assert health["calls_ready"] is False
    assert health["status"] == "ok"


def test_partial_transcripts_and_repeated_notes_collapse() -> None:
    session = _session()
    session.add_turn("Caller", "I want")
    session.add_turn("Caller", "I want the Arena")
    session.add_turn("Anata", "What date?")
    session.add_turn("Caller", "I want the Arena for a birthday")
    transcript = session.transcript()
    assert transcript.count("Caller:") == 1
    assert "I want the Arena for a birthday" in transcript
    session.remember({"notes": "Pallet for Everly."})
    session.remember({"notes": "Pallet for Everly. Driver is at the side door."})
    session.remember({"notes": "Driver is at the side door."})
    assert session.notes.count("Pallet for Everly") == 1
    assert session.notes.count("side door") == 1
