"""December 10, 2026 receptionist changes David approved."""

from __future__ import annotations

import base64

from voice.alert_summary import david_alert_text
from voice.attribution import caller_is_done, should_ask_how_heard
from voice.audio import mulaw_frames
from voice.bridge import missed_transfer_line
from voice.knowledge import RENTAL_RATES, building_facts, hours_guidance, published_rates
from voice.lines import MAIN_LINE_GREETING, resolve_line
from voice.marketplace import MARKETPLACE_TEXTBACK_LINE, is_marketplace_buyer
from voice.prompts import build_instructions
from voice.session import CallSession
from voice.lines import LineContext
from voice.tools import TURN_DETECTION, _finish, session_update_event
from voice.settings import Settings
from datetime import date


def _session(**overrides: object) -> CallSession:
    session = CallSession(
        call_sid="CA1",
        caller_number="+18017872925",
        dialed_number="+13853363562",
        line=LineContext(id="main", label="Anata"),
    )
    for key, value in overrides.items():
        setattr(session, key, value)
    return session


def _settings() -> Settings:
    return Settings(
        xai_api_key="xai-test",
        xai_model="grok-voice-latest",
        xai_voice="ara",
        xai_realtime_url="wss://api.x.ai/v1/realtime",
        twilio_account_sid="",
        twilio_auth_token="",
        twilio_messaging_service_sid="",
        forward_to_number="",
        notify_sms_number="",
        public_base_url="",
        render_external_url="",
        supabase_url="",
        supabase_service_key="",
        calendar_id="",
        google_service_account_json="",
        google_delegated_subject="",
        line_contexts_json="",
        known_caller_numbers="",
        lead_owner="building-operator",
        sms_autoreply=False,
        recording_enabled=False,
        validate_signatures=True,
        max_call_seconds=720,
    )


def test_main_line_greeting_is_the_approved_sentence() -> None:
    raw = """
    {"+13853363562": {"id": "main", "label": "Anata Inc", "greeting": "Is this about the building or Amazon?"}}
    """
    line = resolve_line(raw, "(385) 336-3562")
    assert line.spoken_greeting() == MAIN_LINE_GREETING
    assert line.spoken_greeting() == "Thanks for calling Anata, how can I help you?"
    prompt = build_instructions(_session(line=line))
    assert "Don't ask whether the call is about the building or Amazon" in prompt
    assert "shipments, deliveries, and pickups" in prompt


def test_front_desk_is_not_described_as_staffed() -> None:
    facts = building_facts()
    assert "9:00 a.m. to 4:00 p.m." not in str(facts)
    assert "not staffed" in str(facts["workspace"]["visitor_hours"])
    assert "book a" in str(facts["tours"])
    prompt = build_instructions(_session())
    assert "Never tell a caller that someone is at the front desk" in prompt
    assert "offer to book a time" in prompt


def test_marketplace_buyer_is_texted_back_instead_of_sent_to_the_desk() -> None:
    session = _session(
        dialed_number="+13853363455",
        line=LineContext(id="front_desk", label="Anata Building front desk"),
        asked_for_david=True,
        reason="Calling about the generator on Facebook Marketplace",
    )
    assert is_marketplace_buyer(session) is True
    assert missed_transfer_line(session) == MARKETPLACE_TEXTBACK_LINE
    assert "front desk" not in MARKETPLACE_TEXTBACK_LINE.casefold()
    prompt = build_instructions(session)
    assert "will text them back" in prompt
    agency = _session(reason="We sell on Amazon and other marketplaces")
    assert is_marketplace_buyer(agency) is False


def test_a_follow_up_waits_until_the_number_is_read_back() -> None:
    session = _session(caller_name="Lindsey", callback_needed=True, summary="Left a purse")
    held = _finish(
        {"category": "other", "summary": "Left a black purse around 2 PM", "callback_needed": True},
        session,
    )
    assert "Read the number back" in str(held["instruction"])
    done = _finish(
        {
            "category": "other",
            "summary": "Left a black purse around 2 PM",
            "callback_needed": True,
            "callback_read_back": True,
            "phone": "8017872925",
        },
        session,
    )
    assert done["instruction"] == "Say a short goodbye."
    assert session.callback_read_back is True


def test_arena_prices_are_the_same_every_day_and_late_saturday_stays_hourly() -> None:
    assert RENTAL_RATES["half_day_up_to_6_hours_usd"] == 1500
    assert RENTAL_RATES["event_night_up_to_6_hours_usd"] == 1500
    assert RENTAL_RATES["full_day_more_than_6_hours_usd"] == 2000
    assert RENTAL_RATES["two_full_days_usd"] == 3500
    assert "full_day_plus_next_half_day_usd" not in RENTAL_RATES
    rates = published_rates()
    assert "not a weekend price" in str(rates["full_day_means"])
    weekday = hours_guidance(date(2026, 12, 9), "business")
    assert "$1,500" in weekday and "$2,000" in weekday
    assert "weekend price" in weekday
    assert "coworking" in weekday.casefold()
    saturday = hours_guidance(date(2026, 12, 5), "party")
    assert "mainly hourly" in saturday
    assert "Do not name a dollar figure" in saturday or "do not name a dollar figure" in saturday


def test_turn_detection_waits_and_can_be_interrupted() -> None:
    event = session_update_event(_settings(), "Be brief.")
    turn = event["session"]["turn_detection"]
    assert turn == TURN_DETECTION
    assert turn["type"] == "server_vad"
    assert turn["silence_duration_ms"] >= 800
    assert turn["prefix_padding_ms"] >= 400
    assert turn["interrupt_response"] is True
    assert turn["threshold"] < 0.5
    prompt = build_instructions(_session())
    assert "Would you like to come see the Arena?" in prompt


def test_a_caller_who_is_done_is_not_asked_how_they_heard() -> None:
    session = _session(reason="Asked about a tour")
    session.add_turn("Caller", "That's all, thanks. Bye.")
    assert caller_is_done(session) is True
    assert should_ask_how_heard(session) is False
    prompt = build_instructions(session)
    assert "skip that question" in prompt


def test_missed_call_text_uses_the_model_summary_and_the_line() -> None:
    session = _session(
        caller_name="Lindsey",
        dialed_number="+13853363455",
        line=LineContext(id="front_desk", label="Anata Building front desk"),
        callback_needed=True,
        action="needs_callback",
        summary="um",
    )
    session.add_turn("Caller", "I think I left my black purse there around 2.")
    session.add_turn("Caller", "Can someone check if it was found?")

    def post(api_key: str, payload: dict[str, object]) -> dict[str, object]:
        assert api_key == "xai-test"
        assert "black purse" in str(payload)
        return {
            "choices": [
                {
                    "message": {
                        "content": "Thinks she left her black purse here around 2 PM, wants to know if it was found.",
                    }
                }
            ]
        }

    text = david_alert_text(session, api_key="xai-test", model="grok-4-1-fast-non-reasoning", post=post)
    assert text == (
        "Missed call: Lindsey (801) 787-2925 on the building line. "
        "Thinks she left her black purse here around 2 PM, wants to know if it was found. "
        "Call back."
    )
    assert "front_desk" not in text
    assert "needs_callback" not in text

    unclear = _session(callback_needed=True, action="needs_callback")
    unclear.add_turn("Caller", "Um, hello, yeah.")
    plain = david_alert_text(unclear, api_key="test-key", model="grok")
    assert "didn't say why, hung up" in plain
    assert "Um, hello" not in plain


def test_a_short_audio_tail_is_padded_to_a_twilio_frame() -> None:
    frames = mulaw_frames(base64.b64encode(b"\x00" * 20).decode("ascii"))
    assert len(frames) == 1
    assert base64.b64decode(frames[0]) == b"\x00" * 20 + b"\xff" * 140
