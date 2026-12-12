"""Tapbacks, venue texts, and the clarifying-question cap on inbound SMS."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from voice.sms_conversation import SmsThreadStore, handle_inbound_sms, is_sms_reaction
from voice.tests.test_store_and_app import _settings


MAIN = "+13853363562"
AGENCY = "+13853363455"
RENTER = "+18015026014"
SENDER = "+18015550123"

# The December 12, 2026 tapback, plus the invisible spaces phones insert.
EXACT_TAPBACK = "👍 to “ Hi Suu, yes, you're all set to use the projector tonight! ... ”"
UNICODE_TAPBACK = (
    "\u200b\u200a\U0001f44d\u200a to \u200b\u201c Hi Suu, yes, you're all set "
    "to use the projector tonight! ... \u201d"
)

INC_ON_MAIN = {
    MAIN: {"id": "track_inc_general", "label": "anata Inc.", "source": "anatainc.com"},
}
AGENCY_LINE = {
    AGENCY: {"id": "track_inc_services", "label": "anata Inc.", "source": "anatainc.com"},
}


class _Store:
    def __init__(self) -> None:
        self.saved: list[tuple[object, bool]] = []
        self.ignored: list[dict[str, object]] = []

    def latest_sms(self, caller_number: str) -> None:
        return None

    def save_call(self, session: object, *, sms_notified: bool, create_inquiry: bool | None = None) -> dict[str, str]:
        self.saved.append((session, bool(create_inquiry)))
        return {"call_log": "saved", "inquiry_id": ""}

    def resolve_caller(self, phone: str) -> dict[str, str]:
        return {}

    def save_sms(self, **kwargs: object) -> None:
        self.ignored.append(kwargs)


def _settings_for(lines: dict[str, dict[str, str]]):
    return _settings(sms_autoreply=True, line_contexts_json=json.dumps(lines))


def _send(lines: dict[str, dict[str, str]], bodies: list[str], sender: str = SENDER, recipient: str = MAIN):
    settings = _settings_for(lines)
    store = _Store()
    threads = SmsThreadStore()
    outcomes = []
    for index, body in enumerate(bodies, start=1):
        outcomes.append(
            handle_inbound_sms(
                settings=settings,
                store=store,
                threads=threads,
                sender=sender,
                recipient=recipient,
                body=body,
                message_sid=f"SM{index}",
                now=datetime(2026, 12, 12, 23, index, tzinfo=timezone.utc),
            )
        )
    return outcomes, store, threads


@pytest.mark.parametrize(
    "body",
    [
        EXACT_TAPBACK,
        UNICODE_TAPBACK,
        "Liked “ Hi Suu, yes, you're all set to use the projector tonight! ”",
        "Loved “the projector note”",
        "Laughed at “the projector note”",
        "Emphasized “yes you're all set”",
        "Disliked “the instructions”",
        "Questioned “wifi?”",
        "Liked an image",
        "Reacted 👍 to “ Hi Suu, yes, you're all set ”",
        "Reacted with ❤️ to “the projector”",
        "Removed a like from “ Hi Suu ”",
        "Removed a heart from “you're all set”",
    ],
)
def test_tapbacks_are_ignored(body: str) -> None:
    assert is_sms_reaction(body)
    outcomes, store, _threads = _send(INC_ON_MAIN, [body], sender=RENTER)
    assert outcomes[0].reply == ""
    assert outcomes[0].notify is False
    assert store.saved == []
    assert store.ignored == []


@pytest.mark.parametrize(
    "body",
    [
        "I loved the projector",
        "Yes to “the wifi”",
        "Wifi",
        "Also do you have internet that we can use there?",
    ],
)
def test_real_messages_are_not_tapbacks(body: str) -> None:
    assert not is_sms_reaction(body)


def test_renter_wifi_thread_is_one_building_note_not_an_agency_loop() -> None:
    """The December 12 thread: venue questions and a tapback, no marketing prompt."""

    bodies = [
        "Also do you have internet that we can use there?",
        "I mean wifi",
        "Wifi",
        EXACT_TAPBACK,
        UNICODE_TAPBACK,
    ]
    outcomes, store, threads = _send(INC_ON_MAIN, bodies, sender=RENTER)
    replies = [item.reply for item in outcomes]
    assert "marketing, fulfillment, or software" not in " ".join(replies)
    assert "building team" in replies[0].casefold()
    assert "follow up" in replies[0].casefold()
    assert "STOP" in replies[0]
    assert replies[1:] == ["", "", "", ""]
    assert [item.notify for item in outcomes] == [True, False, False, False, False]
    assert all(created is False for _session, created in store.saved)
    session = store.saved[-1][0]
    assert session.category != "lead"  # type: ignore[attr-defined]
    assert session.summary.startswith("Building:")  # type: ignore[attr-defined]
    assert "internet" in session.summary.casefold()  # type: ignore[attr-defined]
    assert "I mean wifi" in session.notes  # type: ignore[attr-defined]
    transcript = session.transcript()  # type: ignore[attr-defined]
    assert "👍" not in transcript
    assert "projector tonight" not in transcript
    assert "internet" in transcript.casefold()
    assert len(store.saved) == 3
    kept = threads.get(f"{RENTER}|{MAIN}")
    assert kept is not None
    assert "👍" not in kept.transcript()


def test_follow_up_on_a_building_thread_stays_quiet() -> None:
    outcomes, store, _threads = _send(
        INC_ON_MAIN,
        [
            "Is the projector ready for tonight?",
            "the guest one please",
            "ok thanks",
        ],
        sender=RENTER,
    )
    assert "building team" in outcomes[0].reply.casefold()
    assert outcomes[1].reply == ""
    assert outcomes[2].reply == ""
    assert "marketing, fulfillment, or software" not in outcomes[0].reply
    assert store.saved[-1][0].category != "lead"  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "body",
    [
        "Do you have wifi for our event tonight?",
        "Where can we park?",
        "The suite door won't lock",
        "Question about the building",
        "Any maintenance for the warehouse door?",
        "Is there internet we can use?",
    ],
)
def test_venue_texts_are_not_forced_into_marketing(body: str) -> None:
    outcomes, store, _threads = _send(INC_ON_MAIN, [body], sender=RENTER)
    reply = outcomes[0].reply
    assert "marketing, fulfillment, or software" not in reply
    assert "building team" in reply.casefold()
    assert outcomes[0].notify is True
    assert store.saved[-1][1] is False
    assert store.saved[-1][0].category != "lead"  # type: ignore[attr-defined]


def test_office_warehouse_and_arena_rent_skip_the_marketing_prompt() -> None:
    office, _store, _threads = _send(INC_ON_MAIN, ["Looking at a private office"])
    assert "marketing, fulfillment, or software" not in office[0].reply
    assert "office" in office[0].reply.casefold() or "tour" in office[0].reply.casefold()

    warehouse, _store, _threads = _send(AGENCY_LINE, ["Do you have warehouse space?"], recipient=AGENCY)
    assert "marketing, fulfillment, or software" not in warehouse[0].reply

    rent, _store, _threads = _send(INC_ON_MAIN, ["What's the rent for the arena on Saturday?"])
    assert "marketing, fulfillment, or software" not in rent[0].reply
    assert "building team" not in rent[0].reply.casefold()
    assert "event" in rent[0].reply.casefold()


def test_event_booking_on_the_shared_line_still_collects_a_date() -> None:
    outcomes, _store, _threads = _send(INC_ON_MAIN, ["Rent for my new VELORA event"])
    reply = outcomes[0].reply
    assert "VELORA" in reply
    assert "date" in reply.casefold()
    assert "marketing, fulfillment, or software" not in reply


def test_internet_marketing_stays_on_the_agency_path() -> None:
    outcomes, _store, _threads = _send(
        AGENCY_LINE,
        ["We need internet marketing for our brand"],
        recipient=AGENCY,
    )
    reply = outcomes[0].reply
    assert "building team" not in reply.casefold()
    assert "brand" in reply.casefold() or "marketing, fulfillment, or software" in reply


def test_agency_clarification_is_asked_once_then_one_handoff() -> None:
    outcomes, store, _threads = _send(
        AGENCY_LINE,
        ["hello there", "not really", "hello again", "still here"],
        recipient=AGENCY,
    )
    replies = [item.reply for item in outcomes]
    assert replies[0].count("What do you need help with: marketing, fulfillment, or software?") == 1
    assert "marketing, fulfillment, or software" not in replies[1]
    assert "pass this along" in replies[1].casefold()
    assert replies[2] == ""
    assert replies[3] == ""
    assert [item.notify for item in outcomes] == [False, True, False, False]
    assert store.saved[-1][0].category != "lead"  # type: ignore[attr-defined]
    assert all(created is False for _session, created in store.saved)


def test_choosing_fulfillment_continues_agency_intake() -> None:
    outcomes, _store, _threads = _send(
        AGENCY_LINE,
        ["hello there", "fulfillment"],
        recipient=AGENCY,
    )
    assert "marketing, fulfillment, or software" in outcomes[0].reply
    assert "brand" in outcomes[1].reply.casefold() or "company" in outcomes[1].reply.casefold()
    assert outcomes[1].reply != ""


def test_ambiguous_texts_do_not_repeat_the_same_closing() -> None:
    outcomes, _store, _threads = _send(
        INC_ON_MAIN,
        ["hello there", "just saying hi", "and another thing", "still me"],
    )
    replies = [item.reply for item in outcomes]
    assert "marketing, fulfillment, or software" not in " ".join(replies)
    assert "name" in replies[0].casefold()
    assert "pass that along" in replies[1].casefold()
    assert replies[2] == ""
    assert replies[3] == ""


def test_webhook_sends_nothing_for_a_tapback() -> None:
    from voice.tests.test_sms_conversation import EVENT_LINE, _app, _post, _texts_to

    client, app, sent = _app()
    response = _post(
        client,
        app.state.settings,
        {"MessageSid": "SM1", "From": RENTER, "To": EVENT_LINE, "Body": UNICODE_TAPBACK},
    )
    assert response.status_code == 200
    assert _texts_to(sent, RENTER) == []
    assert "<Message>" not in response.text


def test_a_tapback_does_not_interrupt_an_event_thread() -> None:
    outcomes, store, _threads = _send(
        INC_ON_MAIN,
        [
            "Rent for my new VELORA event",
            EXACT_TAPBACK,
            "June 6 2027 from 6pm to 11pm",
        ],
    )
    assert "date" in outcomes[0].reply.casefold()
    assert outcomes[1].reply == ""
    assert outcomes[1].notify is False
    assert "time" in outcomes[2].reply.casefold() or "guest" in outcomes[2].reply.casefold()
    session = store.saved[-1][0]
    assert session.event_or_interest_type == "VELORA event"  # type: ignore[attr-defined]
    assert "👍" not in session.transcript()  # type: ignore[attr-defined]
    assert len(store.saved) == 2
