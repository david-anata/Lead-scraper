"""Runs Abby every few minutes: find new replies in Instantly and act on them.

ABBY_MODE (env): "off" (default), "shadow" (decide and post drafts to Slack,
send nothing), "live" (send). ABBY_DAILY_CAP limits replies per day (60).
Only replies received after ABBY_START_AT (ISO time, env) are handled, so
threads from before Abby existed stay with Gabe.

Safety rails, all in code:
  * each received email is handled exactly once (abby_handled table);
  * a thread where a person already replied by hand is left alone;
  * opt-outs block the company domain (or just the address for gmail-type
    domains) and never get a reply;
  * hostile or legal replies blocklist the lead, mark them not interested,
    and get no further sends. Unsure or failed drafts are held for Slack;
  * a departed employee is marked left in Instantly, removed from
    subsequences, and suppressed from later pushes. Nothing is sent back to
    that address. One follow-up goes only to a named replacement. A dead
    inbox gets one ask, to the forwarding address, about who handles
    ecommerce or growth, then stops. A message Instantly marked human is
    still posted to Slack;
  * a human who asks us to send information to an address, including a role
    inbox, is held for Slack. That address is not emailed;
  * interest=1 is written only for a live interested or price reply;
  * a later campaign step, subsequence send, nudge, or scheduled follow-up
    does not count as an answer to a human question;
  * out-of-office replies are not answered now. A follow-up is scheduled
    for the day after the parsed return date, or 7 days when no date is found.
    A later out-of-office replaces a pending follow-up. A return date that
    has already passed starts the wait over. "Hope your time away went well"
    is sent only after the return date;
  * the same handle_email() path serves the 5-minute poll and the reply webhook.
"""

from __future__ import annotations

import logging
import os
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Optional
from zoneinfo import ZoneInfo

import requests
from sqlalchemy import text

import abby

logger = logging.getLogger(__name__)

API = "https://api.instantly.ai/api/v2"
FREEMAIL = {"gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "icloud.com", "aol.com",
            "live.com", "msn.com", "me.com", "proton.me", "protonmail.com", "gmx.com"}
MAX_PER_RUN = 8   # Instantly allows ~20 email reads a minute

_DDL = (
    """CREATE TABLE IF NOT EXISTS abby_handled (
        email_id TEXT PRIMARY KEY, thread_id TEXT, lead TEXT, category TEXT,
        action TEXT, mode TEXT, reply_id TEXT, detail TEXT, campaign_id TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS abby_followups (
        id SERIAL PRIMARY KEY, lead TEXT, reply_to_id TEXT, eaccount TEXT, subject TEXT,
        first_name TEXT, due_at TIMESTAMP, status TEXT DEFAULT 'pending',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS abby_followups_scheduled (
        id SERIAL PRIMARY KEY, lead TEXT, reply_to_id TEXT, eaccount TEXT, subject TEXT,
        first_name TEXT, brand TEXT, campaign_id TEXT, kind TEXT, due_at TIMESTAMP,
        status TEXT DEFAULT 'pending', body TEXT, source_email_id TEXT, detail TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, sent_at TIMESTAMP,
        UNIQUE (source_email_id, kind))""",
    """CREATE TABLE IF NOT EXISTS abby_deck_sends (
        id SERIAL PRIMARY KEY,
        lead TEXT NOT NULL,
        campaign_id TEXT NOT NULL DEFAULT '',
        thread_id TEXT NOT NULL DEFAULT '',
        source_email_id TEXT NOT NULL,
        reply_id TEXT NOT NULL DEFAULT '',
        cc_address TEXT NOT NULL DEFAULT '',
        deck_url TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'sent',
        sent_at TIMESTAMP,
        founder_reply_id TEXT NOT NULL DEFAULT '',
        detail TEXT NOT NULL DEFAULT '',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE (source_email_id))""",
    """CREATE TABLE IF NOT EXISTS abby_missed_reply_fixes (
        email_id TEXT PRIMARY KEY,
        lead TEXT NOT NULL DEFAULT '',
        campaign_id TEXT NOT NULL DEFAULT '',
        previous_action TEXT NOT NULL DEFAULT '',
        outcome TEXT NOT NULL DEFAULT '',
        reply_id TEXT NOT NULL DEFAULT '',
        detail TEXT NOT NULL DEFAULT '',
        attempts INTEGER NOT NULL DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        sent_at TIMESTAMP)""",
)


# "Anata // Trial Offer // Oct 2026". Not a row in outbound_campaigns.
# ABBY_CAMPAIGN_IDS replaces the outbound list below. AGENT SDR and
# Re-engage are always watched in addition to whatever that env var names.
TRIAL_CAMPAIGN_ID = "e5f5046b-07e4-41ad-a395-79cf8766ccd0"
# Completed v1 campaigns. Late replies still arrive on these ids.
SIGNAL_CAMPAIGN_IDS = (
    "a333e00e-bc3b-4abf-bcbf-4e0eb126090c",
    "45a521a0-68e2-439f-9622-1672f9ede214",
    "1937c21a-89c4-458f-a949-306f90ae6258",
    "d12b5512-d34c-4331-841f-8e59263f5b5e",
    "8ebf1923-7ba4-4a63-96a8-adb18a58ddf6",
)
# Scoring proposals are not Instantly campaigns.
_PROPOSAL_STATUS = "proposed"


def _unique(campaign_ids: Iterable[Any]) -> list[str]:
    seen: list[str] = []
    for campaign_id in campaign_ids:
        campaign_id = str(campaign_id or "").strip()
        if campaign_id and campaign_id not in seen:
            seen.append(campaign_id)
    return seen


def outbound_watch_ids(engine: Any) -> list[str]:
    """Instantly campaign ids stored on ``outbound_campaigns``.

    Empty when the table is missing, empty, or unreadable, so the caller
    keeps the static list. ``proposed`` rows are ideas, not campaigns.
    Every other status is included, including ``cut``, so a completed
    campaign still has its replies read.
    """

    if engine is None:
        return []
    try:
        import outbound_campaigns as campaigns

        rows = campaigns.list_campaigns(engine)
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not read outbound campaigns")
        return []
    return _unique(
        row.get("campaign_id")
        for row in rows
        if str(row.get("status") or "") != _PROPOSAL_STATUS
    )


def static_watch_ids() -> list[str]:
    """Trial Offer, the v2 recipe campaigns, and the v1 ids.

    This is the list Abby uses when ``outbound_campaigns`` cannot be read.
    The same ids stay on the list when the table can be read, so a missing
    row does not drop a known campaign.
    """

    import outbound_instantly_push as ip

    return _unique((
        TRIAL_CAMPAIGN_ID,
        *ip.RECIPE_CAMPAIGN_MAP.values(),
        *SIGNAL_CAMPAIGN_IDS,
    ))


def watched_campaign_ids(
    reengage_ids: Optional[list[str]] = None,
    engine: Any = None,
) -> list[str]:
    """Campaigns Abby reads.

    AGENT SDR and Re-engage are always first. When ``ABBY_CAMPAIGN_IDS`` is
    unset, the rest is every non-proposed ``outbound_campaigns`` row plus
    ``static_watch_ids``. A new row is watched on the next run. An empty or
    unreadable table leaves the static ids in place.
    """

    import outbound_instantly_push as ip

    raw = os.getenv("ABBY_CAMPAIGN_IDS")
    if raw is not None and raw.strip():
        extras = [part.strip() for part in raw.split(",") if part.strip()]
    else:
        extras = [*static_watch_ids(), *outbound_watch_ids(engine)]
    return _unique((ip.LIVE_CAMPAIGN_ID, *(reengage_ids or []), *extras))


def mode() -> str:
    m = (os.getenv("ABBY_MODE") or "off").strip().lower()
    return m if m in {"off", "shadow", "live"} else "off"


def start_at() -> datetime:
    raw = (os.getenv("ABBY_START_AT") or "").strip()
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc) - timedelta(hours=2)


def backlog_since(now: datetime) -> datetime:
    """How far back this pass reads. Before takeover, only the last two days."""

    since = now - timedelta(days=int(os.getenv("ABBY_BACKLOG_DAYS") or 30))
    if now < takeover_at():
        return max(start_at(), now - timedelta(days=2))
    return since


def takeover_at() -> datetime:
    """When the backlog sweep and nudges begin (previewed first)."""
    raw = (os.getenv("ABBY_TAKEOVER_AT") or "2026-10-26T23:30:00Z").strip()
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime(2026, 10, 26, 23, 30, tzinfo=timezone.utc)


def ensure_tables(engine) -> None:
    """Postgres tables are created by migration; Vercel's role cannot run DDL."""
    if os.getenv("VERCEL") and engine.dialect.name == "postgresql":
        return
    ddl = [d.replace("SERIAL PRIMARY KEY", "INTEGER PRIMARY KEY AUTOINCREMENT")
           if engine.dialect.name == "sqlite" else d for d in _DDL]
    with engine.begin() as conn:
        for d in ddl:
            conn.execute(text(d))
    if engine.dialect.name == "postgresql":
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE abby_handled ADD COLUMN IF NOT EXISTS campaign_id TEXT"))
        return
    try:
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE abby_handled ADD COLUMN campaign_id TEXT"))
    except Exception:  # noqa: BLE001 — column already present
        pass


def _is_read_timeout(exc: BaseException) -> bool:
    """True for a response read timeout, not a connect timeout or an HTTP status."""

    if type(exc).__name__ in {"ReadTimeout", "ReadTimeoutError"}:
        return True
    text = str(exc).lower()
    return "read timed out" in text or "read timeout" in text


def _exception_payload(exc: BaseException) -> dict[str, Any]:
    return {"error": str(exc)[:500], "timeout": _is_read_timeout(exc)}


def failure_detail(status: int, data: Any) -> str:
    """Short reason safe to store on a follow-up row and to show in Slack."""

    if isinstance(data, dict):
        for key in ("error", "message", "detail"):
            value = data.get(key)
            if value:
                return str(value)[:500]
        if data.get("timeout"):
            return "Read timed out"
    if status == 0:
        return "Instantly request failed before a response"
    return f"Instantly returned {status}"


def is_read_timeout_result(status: int, data: Any) -> bool:
    return status == 0 and isinstance(data, dict) and bool(data.get("timeout"))


class Instantly:
    """Thin client. Every call returns (status, json) and never raises."""

    def __init__(self, key: str, session: Any = None):
        self.key = key
        self.http = session or requests

    def _call(self, method: str, path: str, **kw) -> tuple[int, Any]:
        try:
            response = self.http.request(
                method, f"{API}/{path}", timeout=30,
                headers={"Authorization": f"Bearer {self.key}"}, **kw,
            )
        except Exception as exc:  # noqa: BLE001
            redacted = str(exc).replace(self.key, "<key>") if self.key else str(exc)
            logger.warning("[abby] instantly %s %s failed: %s", method, path, redacted)
            payload = _exception_payload(exc)
            payload["error"] = redacted[:500]
            return 0, payload
        if not getattr(response, "content", None):
            return response.status_code, None
        try:
            body = response.json()
        except Exception:  # noqa: BLE001
            text = str(getattr(response, "text", "") or "")[:300]
            body = {"error": "response was not json", "body": text}
        return response.status_code, body

    def received_since(self, since: datetime, campaign_id: str, pages: int = 3) -> list[dict]:
        items: list[dict] = []
        params: dict[str, Any] = {
            "email_type": "received", "sort_order": "asc",
            "limit": 100, "min_timestamp_created": since.isoformat().replace("+00:00", "Z")}
        if campaign_id:
            params["campaign_id"] = campaign_id
        for _ in range(pages):
            st, data = self._call("GET", "emails", params=params)
            if st != 200:
                logger.warning(
                    "[abby] received list failed status=%s campaign=%s",
                    st, campaign_id or "none",
                )
                break
            items += (data or {}).get("items") or []
            nxt = (data or {}).get("next_starting_after")
            if not nxt:
                break
            params["starting_after"] = nxt
        return items

    def interested_latest(self, campaign_id: str) -> list[dict]:
        """Latest email of each thread for leads marked Interested (status 1)."""
        st, data = self._call("GET", "emails", params={
            "i_status": 1, "latest_of_thread": "true", "campaign_id": campaign_id, "limit": 100})
        return (data or {}).get("items") or [] if st == 200 else []

    def campaign_ids_named(self, name: str) -> list[str]:
        st, data = self._call("GET", "campaigns", params={"search": name[:20], "limit": 10})
        items = (data or {}).get("items") or [] if st == 200 else []
        return [c["id"] for c in items if c.get("name") == name and c.get("id")]

    def lead(self, email: str) -> dict:
        st, data = self._call("POST", "leads/list", json={"contacts": [email], "limit": 1})
        items = (data or {}).get("items") or [] if st == 200 else []
        return items[0] if items else {}

    def thread(self, thread_id: str) -> list[dict]:
        st, data = self._call("GET", "emails", params={
            "search": f"thread:{thread_id}", "sort_order": "asc", "limit": 30})
        return (data or {}).get("items") or [] if st == 200 else []

    def reply(self, *, reply_to: str, eaccount: str, subject: str, body: str,
              cc: list[str], extra: list[str]) -> tuple[int, Any]:
        payload: dict[str, Any] = {"reply_to_uuid": reply_to, "eaccount": eaccount,
                                   "subject": subject,
                                   "body": {"text": body, "html": abby.to_html(body)}}
        if cc:
            payload["cc_address_email_list"] = ",".join(cc)
        if extra:
            payload["additional_recipients"] = extra
        status, data = self._call("POST", "emails/reply", json=payload)
        if is_read_timeout_result(status, data):
            logger.warning("[abby] instantly reply read timed out; retrying once")
            status, data = self._call("POST", "emails/reply", json=payload)
        return status, data

    def set_interest(self, lead: str, value: int, campaign_id: str) -> int:
        status = self._call("POST", "leads/update-interest-status",
                            json={"lead_email": lead, "interest_value": value,
                                  "campaign_id": campaign_id})[0]
        logger.info(
            "[abby] update-interest-status status=%s campaign=%s value=%s",
            status, campaign_id, value,
        )
        return status

    def lead_lookup(self, email: str) -> tuple[list[dict], bool]:
        """Lead rows for this address, and whether Instantly finished the list.

        The bool is False when a page is not HTTP 200. An empty list with
        True means the address has no lead row. Callers must not treat a
        failed lookup as an empty one.
        """

        if not email:
            return [], True
        found: list[dict] = []
        body: dict[str, Any] = {"contacts": [email], "limit": 100}
        for _ in range(10):
            status, data = self._call("POST", "leads/list", json=body)
            if status != 200 or not isinstance(data, dict):
                return found, False
            found.extend(item for item in (data.get("items") or []) if isinstance(item, dict))
            nxt = str(data.get("next_starting_after") or "").strip()
            if not nxt:
                return found, True
            body["starting_after"] = nxt
        return found, True

    def leads_for_email(self, email: str) -> list[dict]:
        """Every Instantly lead record for this address, not just the first."""

        records, _ok = self.lead_lookup(email)
        return records

    def scan_received(self, since: datetime, campaign_id: str = "",
                      max_pages: int = 20) -> tuple[list[dict], bool]:
        """Received mail, and whether the scan reached the end of the list.

        ``max_pages`` is a safety cap. False means a later page exists or a
        page failed, so the caller should continue from the last row it read.
        """

        items: list[dict] = []
        params: dict[str, Any] = {
            "email_type": "received", "sort_order": "asc",
            "limit": 100, "min_timestamp_created": since.isoformat().replace("+00:00", "Z"),
        }
        if campaign_id:
            params["campaign_id"] = campaign_id
        for _ in range(max(1, max_pages)):
            status, data = self._call("GET", "emails", params=params)
            if status != 200:
                logger.warning(
                    "[abby] received list failed status=%s campaign=%s",
                    status, campaign_id or "none",
                )
                return items, False
            items.extend((data or {}).get("items") or [])
            nxt = (data or {}).get("next_starting_after")
            if not nxt:
                return items, True
            params["starting_after"] = nxt
        return items, False

    def block(self, value: str) -> int:
        return self._call("POST", "block-lists-entries", json={"bl_value": value})[0]

    def get_email(self, email_id: str) -> dict:
        """One email by id. Empty when Instantly does not return it."""

        if not email_id:
            return {}
        status, data = self._call("GET", f"emails/{email_id}")
        return data if status == 200 and isinstance(data, dict) else {}

    def list_webhooks(self) -> tuple[int, Any]:
        """Every workspace webhook, one page at a time. ``(status, body)``."""

        items: list[dict] = []
        params: dict[str, Any] = {"limit": 100}
        status = 200
        body: Any = {"items": []}
        for _ in range(10):
            status, body = self._call("GET", "webhooks", params=params)
            if status != 200:
                return status, body
            batch = body.get("items") if isinstance(body, dict) else body
            if isinstance(batch, list):
                items.extend(item for item in batch if isinstance(item, dict))
            nxt = body.get("next_starting_after") if isinstance(body, dict) else None
            if not nxt:
                break
            params["starting_after"] = nxt
        return status, {"items": items}

    def create_webhook(self, payload: dict) -> tuple[int, Any]:
        return self._call("POST", "webhooks", json=payload)

    def patch_webhook(self, webhook_id: str, payload: dict) -> tuple[int, Any]:
        """Replace fields on one webhook, including the delivery headers."""

        if not webhook_id:
            return 0, None
        return self._call("PATCH", f"webhooks/{webhook_id}", json=payload)

    def resume_webhook(self, webhook_id: str) -> tuple[int, Any]:
        """Re-enable a webhook Instantly disabled after repeated delivery failures."""

        if not webhook_id:
            return 0, None
        return self._call("POST", f"webhooks/{webhook_id}/resume")

    def list_lead_labels(self) -> list[dict]:
        """Workspace lead labels, including a custom Left company status."""

        items: list[dict] = []
        params: dict[str, Any] = {"limit": 100}
        for _ in range(10):
            status, data = self._call("GET", "lead-labels", params=params)
            if status != 200 or not isinstance(data, dict):
                logger.warning("[abby] lead label list failed status=%s", status)
                return items
            items.extend(item for item in (data.get("items") or []) if isinstance(item, dict))
            nxt = str(data.get("next_starting_after") or "").strip()
            if not nxt:
                return items
            params["starting_after"] = nxt
        return items

    def remove_from_subsequence(self, lead_id: str) -> tuple[int, Any]:
        """Take one lead out of the subsequence they are enrolled in."""

        if not lead_id:
            return 0, None
        return self._call("POST", "leads/subsequence/remove", json={"id": lead_id})

    def forward(self, *, reply_to: str, eaccount: str, subject: str, body: str,
                to: list[str]) -> tuple[int, Any]:
        """Send only to ``to``. The original recipient is not included."""

        payload = {
            "reply_to_uuid": reply_to,
            "eaccount": eaccount,
            "subject": subject,
            "to_address_email_list": ",".join(addr for addr in to if addr),
            "body": {"text": body, "html": abby.to_html(body)},
            "include_original_body": False,
        }
        status, data = self._call("POST", "emails/forward", json=payload)
        if is_read_timeout_result(status, data):
            logger.warning("[abby] instantly forward read timed out; retrying once")
            status, data = self._call("POST", "emails/forward", json=payload)
        return status, data


def _naive(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=None) if parsed.tzinfo else parsed


def _handled_ids(engine, ids: list[str]) -> set[str]:
    """Email ids that are finished. A processing row older than 15 minutes is not finished."""

    if not ids:
        return set()
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=15)).replace(tzinfo=None)
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT email_id, action, created_at FROM abby_handled")).fetchall()
    have: set[str] = set()
    for email_id, action, created in rows:
        if action == "processing":
            stamp = _naive(created)
            if stamp is None or stamp < cutoff:
                continue
        have.add(email_id)
    return {i for i in ids if i in have}


def email_campaign_id(email: dict, fallback: str = "") -> str:
    """Campaign on the Instantly email, or the campaign Abby was reading."""

    raw = email.get("campaign_id")
    if isinstance(raw, dict):
        raw = raw.get("id") or raw.get("campaign_id")
    found = str(raw or "").strip()
    return found or str(fallback or "").strip()


def _record(engine, *, email: dict, decision: abby.Decision, run_mode: str,
            reply_id: str = "", detail: str = "", campaign_id: str = "") -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO abby_handled (email_id, thread_id, lead, category, action, mode, reply_id, detail, campaign_id) "
            "VALUES (:i, :t, :l, :c, :a, :m, :r, :d, :camp) ON CONFLICT (email_id) DO NOTHING"),
            {"i": email.get("id"), "t": email.get("thread_id"), "l": email.get("lead"),
             "c": decision.category, "a": decision.action, "m": run_mode,
             "r": reply_id, "d": _detail(email, decision, detail),
             "camp": email_campaign_id(email, campaign_id)})


def _detail(email: dict, decision: abby.Decision, detail: str) -> str:
    """Reason, plus what the prospect said and what Abby sent, so the daily
    action list can draft a reply without opening Instantly."""
    them = str((email.get("body") or {}).get("text") or email.get("content_preview") or "")
    them = re.split(r"\n\s*On .{5,90} wrote:|\nFrom: ", them)[0]
    them = re.sub(r"\s+", " ", them).strip()[:400]
    parts = [detail or decision.reason]
    if decision.note:
        parts.append(decision.note)
    if them:
        parts.append(f"THEM: {them}")
    if decision.reply and decision.action in {"reply", "redirect"}:
        parts.append("ABBY: " + re.sub(r"\s+", " ", decision.reply)[:300])
    return " | ".join(p for p in parts if p)[:1000]


def _thread_categories(engine, thread_id: str) -> list[str]:
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT category FROM abby_handled WHERE thread_id = :t AND action = 'reply'"),
                            {"t": thread_id}).fetchall()
    return [r[0] for r in rows]


def _abby_reply_ids(engine) -> set[str]:
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT reply_id FROM abby_handled WHERE reply_id <> ''")).fetchall()
    return {r[0] for r in rows}


def _sent_today(engine, now: datetime) -> int:
    since = (now - timedelta(hours=24)).replace(tzinfo=None)
    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT COUNT(*) FROM abby_handled WHERE action IN ('reply', 'nudge', 'followup', 'redirect') "
            "AND mode = 'live' AND created_at >= :s"
        ), {"s": since}).fetchone()
    return int(row[0] or 0)


def _ts(m: dict) -> str:
    return str(m.get("timestamp_created") or m.get("timestamp_email") or "")


def _sender(m: dict) -> str:
    return str(m.get("from_address_email") or "").strip().lower()


def is_team(address: str) -> bool:
    """Anyone at Anata: David, the team, or one of our own sending inboxes.

    David often answers from Gmail with the Abby inbox on the thread, so his
    reply lands in Instantly as a *received* email. It must never be treated
    as the prospect talking (2026-10-27: Abby answered David as if he were Brad).
    """
    a = (address or "").strip().lower()
    if not a or "@" not in a:
        return False
    if a == abby.DAVID_EMAIL:
        return True
    domain = a.split("@")[-1]
    extra = {d.strip().lower() for d in (os.getenv("ABBY_TEAM_DOMAINS") or "").split(",") if d.strip()}
    return "anata" in domain or domain in extra


def team_in_thread(thread: list[dict]) -> bool:
    """A person from Anata wrote in this thread (received from a team address).
    From then on the thread is theirs: Abby neither replies nor nudges."""
    return any(m.get("ue_type") == 2 and is_team(_sender(m)) for m in thread)


def _human_already_replied(thread: list[dict], received: dict, abby_ids: set[str]) -> bool:
    """Kept for the preview: a manual send (ue_type 3) Abby did not write."""
    return any(m.get("ue_type") == 3 and m.get("id") not in abby_ids for m in thread)


def _outbound_actions(engine) -> dict[str, str]:
    """Instantly message id -> abby_handled action for sends Abby recorded."""

    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT reply_id, action FROM abby_handled WHERE reply_id <> ''"
            )).fetchall()
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not read recorded sends")
        return {}
    return {str(row[0]): str(row[1] or "") for row in rows if row[0]}


def _machine_send(message: dict, outbound_actions: dict[str, str]) -> bool:
    """A campaign step, subsequence send, nudge, or scheduled follow-up.

    None of those answer a human question. Abby's own reply and a teammate's
    manual reply are not machine sends.
    """

    if message.get("ue_type") == 1:
        return True
    if message.get("ue_type") != 2 and any(
        message.get(key) for key in ("subsequence_id", "subsequence", "step", "step_id", "campaign_step")
    ):
        return True
    action = outbound_actions.get(str(message.get("id") or ""))
    return action in {"nudge", "followup"}


def already_answered(thread: list[dict], received: dict,
                     outbound_actions: Optional[dict[str, str]] = None) -> bool:
    """True when Abby or a teammate already replied, or the prospect wrote again.

    A later campaign step, subsequence send, nudge, or scheduled follow-up
    does not count. The later prospect message is answered on its own, so
    the earlier one is left alone.
    """

    outbound_actions = outbound_actions or {}
    t = _ts(received)
    for message in thread:
        if message.get("id") == received.get("id") or not t or _ts(message) <= t:
            continue
        if _machine_send(message, outbound_actions):
            continue
        if message.get("ue_type") in (2, 3):
            return True
    return False


def subsequence_already_replied(thread: list[dict], received: dict) -> bool:
    """True when the calendar subsequence already wrote on this thread.

    A campaign step does not count. A subsequence send does, so Abby does
    not add a second reply on top of that calendar email.
    """

    t = _ts(received)
    for message in thread:
        if message.get("id") == received.get("id"):
            continue
        if not any(message.get(key) for key in ("subsequence_id", "subsequence")):
            continue
        if not t or _ts(message) >= t:
            return True
    return False


def _subject(s: str) -> str:
    s = (s or "").strip()
    return s if s.lower().startswith("re:") else f"Re: {s}"


STALE_CLAIM = timedelta(minutes=15)


def _claim(engine, email: dict, run_mode: str, campaign_id: str = "") -> bool:
    """True when this worker owns the email. A settled row is left alone.

    A processing row older than 15 minutes is cleared so a killed webhook
    attempt can be retried. ``already_answered`` still stops a second send.
    """

    email_id = email.get("id")
    if not email_id:
        return False
    params = {
        "i": email_id,
        "t": email.get("thread_id"),
        "l": email.get("lead"),
        "m": run_mode,
        "camp": email_campaign_id(email, campaign_id),
        "cutoff": (datetime.now(timezone.utc) - STALE_CLAIM).replace(tzinfo=None),
    }
    insert = (
        "INSERT INTO abby_handled (email_id, thread_id, lead, category, action, mode, reply_id, detail, campaign_id) "
        "VALUES (:i, :t, :l, '', 'processing', :m, '', '', :camp) "
        "ON CONFLICT (email_id) DO NOTHING RETURNING email_id"
    )
    with engine.begin() as conn:
        if conn.execute(text(insert), params).fetchone():
            return True
        cleared = conn.execute(text(
            "DELETE FROM abby_handled WHERE email_id = :i AND action = 'processing' "
            "AND created_at < :cutoff RETURNING email_id"
        ), params).fetchone()
        if not cleared:
            return False
        return conn.execute(text(insert), params).fetchone() is not None


def _finish(engine, *, email: dict, decision: abby.Decision, run_mode: str,
            reply_id: str = "", detail: str = "", campaign_id: str = "") -> None:
    camp = email_campaign_id(email, campaign_id)
    params = {
        "i": email.get("id"), "t": email.get("thread_id"), "l": email.get("lead"),
        "c": decision.category, "a": decision.action, "m": run_mode,
        "r": reply_id, "d": _detail(email, decision, detail),
        "camp": camp,
    }
    with engine.begin() as conn:
        updated = conn.execute(text(
            "UPDATE abby_handled SET thread_id = :t, lead = :l, category = :c, action = :a, "
            "mode = :m, reply_id = :r, detail = :d, campaign_id = :camp WHERE email_id = :i"
        ), params)
        wrote = updated.rowcount != 0
    if not wrote:
        _record(engine, email=email, decision=decision, run_mode=run_mode, reply_id=reply_id,
                detail=detail, campaign_id=camp)


def _message_text(email: dict) -> str:
    return str((email.get("body") or {}).get("text") or email.get("content_preview") or "")


def _is_suppressed(engine, lead: str) -> bool:
    try:
        import outbound_suppression as suppression

        emails, domains = suppression.lists(engine)
        return bool(suppression.matched_value(lead, "", emails, domains))
    except Exception:  # noqa: BLE001
        logger.exception("[abby] suppression lookup failed")
        return False


def _without_suppressed(engine, addresses: list[str]) -> tuple[list[str], list[str]]:
    """Split recipients into (allowed, suppressed).

    A suppressed email or a suppressed domain is not written again, including
    when an auto-reply names that address as the place to follow up.
    """

    allowed: list[str] = []
    blocked: list[str] = []
    for raw in addresses:
        addr = (raw or "").strip().lower()
        if not addr or addr in allowed or addr in blocked:
            continue
        if _is_suppressed(engine, addr):
            blocked.append(addr)
        else:
            allowed.append(addr)
    return allowed, blocked


def _cancel_scheduled(engine, lead: str) -> None:
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "UPDATE abby_followups_scheduled SET status = 'cancelled' "
                "WHERE lead = :l AND status = 'pending'"
            ), {"l": lead})
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not cancel scheduled follow-ups")


def _cancel_pending_ooo(engine, lead: str) -> None:
    """A newer out-of-office replaces a follow-up that has not gone out."""

    if not lead:
        return
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "UPDATE abby_followups_scheduled SET status = 'cancelled', "
                "detail = 'superseded by a later out of office' "
                "WHERE lead = :l AND kind = 'out_of_office' AND status = 'pending'"
            ), {"l": lead})
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not replace a pending out-of-office follow-up")


def _schedule_rows(engine, *, email: dict, decision: abby.Decision, info: dict, lead: str,
                   reply_to: str, now: datetime, run_mode: str, campaign_id: str) -> int:
    """Insert playbook follow-ups. Live rows are pending; shadow rows are not sent."""

    if not decision.schedule_kind:
        return 0
    if decision.schedule_kind in {"not_now", "has_solution"} and decision.action != "reply":
        return 0
    if decision.schedule_kind == "out_of_office" and decision.action != "ignore":
        return 0
    import sales_support_agent.abby_playbook as playbook

    first = str(info.get("first_name") or "")
    brand = str(info.get("company") or "")
    reply_text = _message_text(email)
    status = "pending" if run_mode == "live" else "shadow"
    planned: list[tuple[str, datetime, str, str]] = []
    if decision.schedule_kind == "out_of_office":
        due, return_on = playbook.ooo_plan(reply_text, now)
        _cancel_pending_ooo(engine, lead)
        stamp = return_on.isoformat() if return_on is not None else ""
        planned.append((
            "out_of_office", due,
            playbook.render_ooo_followup(
                first_name=first, brand=brand, reply_text=reply_text,
                returned=return_on is not None,
            ),
            f"out_of_office return={stamp}",
        ))
    elif decision.schedule_kind == "not_now":
        for day in playbook.NOT_NOW_DAYS:
            planned.append((
                f"not_now_{day}", now + timedelta(days=day),
                playbook.render_not_now(day, first), decision.schedule_kind,
            ))
    elif decision.schedule_kind == "has_solution":
        due = now + timedelta(days=playbook.HAS_SOLUTION_SECOND_DAYS)
        planned.append((
            "has_solution_second", due, playbook.render_has_solution_second(first),
            decision.schedule_kind,
        ))
    saved = 0
    for kind, due, body, row_detail in planned:
        try:
            with engine.begin() as conn:
                conn.execute(text(
                    "INSERT INTO abby_followups_scheduled "
                    "(lead, reply_to_id, eaccount, subject, first_name, brand, campaign_id, kind, "
                    "due_at, status, body, source_email_id, detail) "
                    "VALUES (:l, :r, :e, :s, :f, :b, :c, :k, :d, :st, :body, :src, :detail) "
                    "ON CONFLICT (source_email_id, kind) DO NOTHING"
                ), {
                    "l": lead, "r": reply_to, "e": email.get("eaccount") or "",
                    "s": _subject(email.get("subject") or ""), "f": first, "b": brand,
                    "c": campaign_id, "k": kind, "d": due.replace(tzinfo=None),
                    "st": status, "body": body, "src": email.get("id") or "",
                    "detail": row_detail,
                })
            saved += 1
        except Exception:  # noqa: BLE001
            logger.exception("[abby] could not schedule %s for %s", kind, lead)
    return saved


def _interest_value(lead: dict[str, Any]) -> Optional[int]:
    raw = lead.get("lt_interest_status")
    if raw is None:
        raw = lead.get("interest_status")
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _interest_on_campaign(records: list[dict], campaign_id: str) -> Optional[int]:
    for record in records:
        campaign = str(record.get("campaign") or record.get("campaign_id") or "").strip()
        if campaign_id and campaign and campaign != campaign_id:
            continue
        if campaign_id and not campaign:
            continue
        value = _interest_value(record)
        if value is not None:
            return value
    return None


def confirm_interest(client: Any, lead: str, value: int, campaign_id: str,
                     *, post_slack: Optional[Callable[[str], Any]] = None,
                     attempts: int = 3) -> dict[str, Any]:
    """Set interest, log the status, and re-read the lead on that campaign.

    A failed status or a re-read that does not show the same value is retried.
    After the last miss, Slack gets a short alert. The reply itself is not
    sent again.
    """

    post_slack = post_slack or (lambda _text: None)
    last_status = 0
    confirmed: Optional[int] = None
    for attempt in range(1, max(1, attempts) + 1):
        try:
            last_status = int(client.set_interest(lead, value, campaign_id) or 0)
        except Exception:  # noqa: BLE001
            logger.exception("[abby] update-interest-status failed")
            last_status = 0
        records: list[dict] = []
        if 200 <= last_status < 300 and hasattr(client, "leads_for_email"):
            try:
                records = list(client.leads_for_email(lead) or [])
            except Exception:  # noqa: BLE001
                logger.exception("[abby] could not re-read interest")
                records = []
            confirmed = _interest_on_campaign(records, campaign_id)
        logger.info(
            "[abby] interest check status=%s confirmed=%s campaign=%s value=%s attempt=%s",
            last_status, confirmed, campaign_id, value, attempt,
        )
        if 200 <= last_status < 300 and confirmed == value:
            return {"ok": True, "status": last_status, "confirmed": confirmed, "attempts": attempt}
    post_slack(
        f"Abby could not confirm interest {value} for {lead} on campaign {campaign_id}. "
        f"Last response status {last_status}."
    )
    return {"ok": False, "status": last_status, "confirmed": confirmed, "attempts": attempts}


def interest_to_confirm(decision: abby.Decision) -> Optional[int]:
    """The interest value Abby may write.

    1 enrolls Instantly's "Interested - book with David" subsequence, which
    sends a calendar email and races the deck. Abby never writes 1. Opt-out
    still writes -1. A deck send leaves interest unset.
    """

    if decision.send_deck or decision.interest is None:
        return None
    try:
        value = int(decision.interest)
    except (TypeError, ValueError):
        return None
    if value == 1:
        return None
    return value


def _deck_outcome(value: Any) -> tuple[str, str]:
    """URL and the reason the public page would not return 200.

    An empty reason means the page would serve the deck. A plain URL string
    is a test double or an older builder. Those decks are treated as already
    checked. A real deck uses the same predicate as the public page.
    """

    if value is None:
        return "", ""
    if isinstance(value, str):
        return value.strip(), ""
    from sales_support_agent.services.deck.quality import public_deck_block_reason

    url = str(getattr(value, "view_url", "") or getattr(value, "url", "") or "").strip()
    reason = public_deck_block_reason({
        "content_gate_passed": bool(getattr(value, "content_gate_passed", True)),
        "content_gate_findings": getattr(value, "content_gate_findings", ()) or (),
        "market_mode": getattr(value, "market_mode", "") or "",
        "evidence_status": getattr(value, "evidence_status", "ready") or "ready",
        "market_evidence_sufficient": bool(getattr(value, "market_evidence_sufficient", True)),
        "market_evidence_reason": getattr(value, "market_evidence_reason", "") or "",
    })
    return url, reason


def _build_deck_url(build_deck: Optional[Callable[..., Any]], *, lead: str,
                    company: str, domain: str, first_name: str) -> tuple[str, str]:
    """The prospect plan URL and why the public page would withhold it."""

    builder = build_deck
    if builder is None:
        try:
            from abby_deck import build_prospect_deck

            builder = build_prospect_deck
        except Exception:  # noqa: BLE001
            logger.exception("[abby] deck builder is not available")
            return "", ""
    try:
        raw = builder(lead=lead, company=company, domain=domain, first_name=first_name)
    except Exception:  # noqa: BLE001
        logger.exception("[abby] deck generation failed")
        return "", ""
    url, block_reason = _deck_outcome(raw)
    if url.startswith("/"):
        url = "https://agent.anatainc.com" + url
    if url and not url.startswith("https://"):
        return "", block_reason
    return url, block_reason


def _record_deck_send(engine, *, lead: str, campaign_id: str, thread_id: str,
                      source_email_id: str, reply_id: str, cc_address: str,
                      deck_url: str, status: str, sent_at: datetime, detail: str) -> None:
    """One row per prospect message. A sent row is not overwritten by a later failure."""

    if not source_email_id:
        return
    try:
        _write_deck_send(
            engine, lead=lead, campaign_id=campaign_id, thread_id=thread_id,
            source_email_id=source_email_id, reply_id=reply_id, cc_address=cc_address,
            deck_url=deck_url, status=status, sent_at=sent_at, detail=detail,
        )
    except Exception:  # noqa: BLE001 — the reply already went out; the log must not undo it
        logger.exception("[abby] deck send was not recorded")


def _write_deck_send(engine, *, lead: str, campaign_id: str, thread_id: str,
                     source_email_id: str, reply_id: str, cc_address: str,
                     deck_url: str, status: str, sent_at: datetime, detail: str) -> None:
    ensure_tables(engine)
    stamp = sent_at.replace(tzinfo=None) if sent_at.tzinfo else sent_at
    with engine.begin() as conn:
        current = conn.execute(text(
            "SELECT status FROM abby_deck_sends WHERE source_email_id = :s"
        ), {"s": source_email_id}).fetchone()
        if current and str(current[0]) == "sent" and status != "sent":
            return
        conn.execute(text(
            "INSERT INTO abby_deck_sends (lead, campaign_id, thread_id, source_email_id, "
            "reply_id, cc_address, deck_url, status, sent_at, detail) "
            "VALUES (:lead, :campaign, :thread, :source, :reply, :cc, :url, :status, :sent, :detail) "
            "ON CONFLICT (source_email_id) DO UPDATE SET "
            "reply_id = excluded.reply_id, cc_address = excluded.cc_address, "
            "deck_url = excluded.deck_url, status = excluded.status, "
            "sent_at = excluded.sent_at, detail = excluded.detail"
        ), {
            "lead": lead, "campaign": campaign_id, "thread": thread_id, "source": source_email_id,
            "reply": reply_id, "cc": cc_address, "url": deck_url, "status": status,
            "sent": stamp, "detail": detail[:500],
        })


def handle_email(engine, email: dict, *, client: Instantly, campaign_id: str,
                 now: Optional[datetime] = None,
                 think: Optional[Callable[..., abby.Decision]] = None,
                 post_slack: Optional[Callable[[str], Any]] = None,
                 lead_info: Optional[Callable[[str], dict]] = None,
                 run_mode: Optional[str] = None, cap: Optional[int] = None,
                 build_deck: Optional[Callable[..., str]] = None) -> dict[str, int]:
    """Apply every guardrail to one received email and record the result.

    The poll and the reply webhook both call this. A second call for the same
    email id does nothing. Sends happen only in live mode, under the daily cap.
    """

    now = now or datetime.now(timezone.utc)
    run_mode = run_mode or mode()
    counts = {"replied": 0, "held": 0, "blocked": 0, "ignored": 0, "skipped": 0, "scheduled": 0}
    if run_mode == "off":
        return counts
    ensure_tables(engine)
    if not email.get("id"):
        counts["skipped"] += 1
        return counts
    resolved_campaign = email_campaign_id(email, campaign_id)
    email["campaign_id"] = resolved_campaign
    if not _claim(engine, email, run_mode, resolved_campaign):
        counts["skipped"] += 1
        return counts
    think = think or abby.think
    post_slack = post_slack or (lambda _t: None)
    lead_info = lead_info or (lambda _e: {})
    if cap is None:
        cap = int(os.getenv("ABBY_DAILY_CAP") or 60)
    active_campaign = resolved_campaign
    try:
        return _handle_claimed(
            engine, email, client=client, campaign_id=active_campaign, now=now,
            think=think, post_slack=post_slack, lead_info=lead_info,
            run_mode=run_mode, cap=cap, counts=counts, build_deck=build_deck,
        )
    except Exception:  # noqa: BLE001
        logger.exception("[abby] failed while handling %s", email.get("id"))
        _finish(engine, email=email, decision=abby.Decision("other", "hold", reason="handler error"),
                run_mode=run_mode)
        counts["held"] += 1
        return counts


def _handle_claimed(engine, email: dict, *, client: Instantly, campaign_id: str, now: datetime,
                    think: Callable[..., abby.Decision], post_slack: Callable[[str], Any],
                    lead_info: Callable[[str], dict], run_mode: str, cap: int,
                    counts: dict[str, int],
                    build_deck: Optional[Callable[..., str]] = None) -> dict[str, int]:
    lead = str(email.get("lead") or email.get("from_address_email") or "").lower()
    if is_team(_sender(email)) or is_team(lead):
        _finish(engine, email=email, decision=abby.Decision("other", "skip", reason="written by our team"),
                run_mode=run_mode)
        counts["skipped"] += 1
        return counts
    if lead and _is_suppressed(engine, lead) and (not _sender(email) or _sender(email) == lead):
        notice = abby.automated_notice(email, lead_email=lead)
        if run_mode == "live" and notice is not None and notice.kind in {"departed", "dead_inbox"}:
            stop_lead_sequences(client, lead, campaign_id, post_slack)
        _finish(engine, email=email, decision=abby.Decision("other", "skip", reason="suppressed: no further sends"),
                run_mode=run_mode)
        counts["skipped"] += 1
        return counts
    thread = client.thread(email.get("thread_id") or "") or [email]
    if team_in_thread(thread):
        _finish(engine, email=email, decision=abby.Decision("other", "skip", reason="David has this thread"),
                run_mode=run_mode)
        counts["skipped"] += 1
        return counts
    if already_answered(thread, email, _outbound_actions(engine)):
        _finish(engine, email=email, decision=abby.Decision("other", "skip", reason="already answered"),
                run_mode=run_mode)
        counts["skipped"] += 1
        return counts
    info = lead_info(lead) or _instantly_info(client, lead)
    decision = think(thread, lead_email=lead, company=info.get("company", ""),
                     first_name=info.get("first_name", ""),
                     thread_categories=_thread_categories(engine, email.get("thread_id") or ""))
    if decision.action == "redirect" and lead and _already_redirected(engine, lead, str(email.get("id") or "")):
        decision = abby.Decision(
            decision.category, "ignore", reason=decision.reason,
            note=f"{decision.note} Already asked once.".strip(),
            stop_sequences=decision.stop_sequences,
        )

    if decision.action in {"reply", "redirect"} and run_mode == "live" and _sent_today(engine, now) >= cap:
        decision = abby.Decision(
            decision.category, "hold", reason="daily cap reached",
            slack=f"Abby hit her daily cap; {lead} is waiting for a reply.",
            note=decision.note, stop_sequences=decision.stop_sequences,
        )

    reply_id, detail = "", ""
    deck_url = ""
    if decision.send_deck and subsequence_already_replied(thread, email):
        decision = abby.Decision(
            decision.category, "skip", reason="subsequence already replied",
            note="deck not sent",
        )
    if decision.action == "reply" and decision.send_deck:
        founder = abby.founder_email()
        if founder and founder not in decision.cc:
            decision.cc.append(founder)
        if run_mode != "live":
            detail = "shadow: deck"
        else:
            url, block_reason = _build_deck_url(
                build_deck, lead=lead, company=info.get("company", ""),
                domain=str(info.get("domain") or ""),
                first_name=info.get("first_name", ""),
            )
            cc_address = ",".join(decision.cc)
            if not url:
                decision = abby.Decision(
                    decision.category, "hold", reason="deck generation failed",
                    note="deck", send_deck=False,
                )
                _record_deck_send(
                    engine, lead=lead, campaign_id=campaign_id, thread_id=str(email.get("thread_id") or ""),
                    source_email_id=str(email.get("id") or ""), reply_id="",
                    cc_address=cc_address, deck_url="", status="failed",
                    sent_at=now, detail="deck generation failed",
                )
            elif block_reason:
                logger.info("[abby] deck held for %s: %s", lead, block_reason)
                gate_failure = block_reason.lower().startswith("content gate")
                decision = abby.Decision(
                    decision.category, "hold",
                    reason="deck content gate failed" if gate_failure else "deck withheld from the public page",
                    note=block_reason,
                    send_deck=False,
                    slack=(
                        f"Abby held the deck for {lead}. "
                        + (
                            f"The content gate failed ({block_reason})."
                            if gate_failure
                            else f"The public page would not serve it ({block_reason})."
                        )
                    ),
                )
                market_hold = "needs market data" in block_reason.lower()
                hold_detail = block_reason
                if market_hold and "needs_market_data" not in hold_detail:
                    hold_detail = f"needs_market_data. {block_reason}"
                _record_deck_send(
                    engine, lead=lead, campaign_id=campaign_id, thread_id=str(email.get("thread_id") or ""),
                    source_email_id=str(email.get("id") or ""), reply_id="",
                    cc_address=cc_address, deck_url=url,
                    status="held_for_review" if market_hold else "held",
                    sent_at=now, detail=hold_detail[:500],
                )
            else:
                deck_url = url
                decision.reply = abby.deck_reply(info.get("first_name", ""), info.get("company", ""), url)
                decision.cc = [founder] if founder else list(decision.cc)
    sending_deck = bool(decision.send_deck and decision.action == "reply" and deck_url)
    if decision.action == "reply":
        if run_mode == "live":
            st, data = client.reply(reply_to=email["id"], eaccount=email.get("eaccount") or "",
                                    subject=_subject(email.get("subject") or ""), body=decision.reply,
                                    cc=decision.cc, extra=decision.to_extra)
            if st != 200:
                if sending_deck:
                    _record_deck_send(
                        engine, lead=lead, campaign_id=campaign_id,
                        thread_id=str(email.get("thread_id") or ""),
                        source_email_id=str(email.get("id") or ""), reply_id="",
                        cc_address=",".join(decision.cc), deck_url=deck_url,
                        status="failed", sent_at=now, detail=f"send failed ({st})",
                    )
                decision = abby.Decision(decision.category, "hold", reason=f"send failed ({st})",
                                         slack=f"Abby's reply to {lead} failed to send ({st}). Nothing went out.")
            else:
                reply_id = str((data or {}).get("id") or "")
                counts["replied"] += 1
                if sending_deck:
                    _record_deck_send(
                        engine, lead=lead, campaign_id=campaign_id,
                        thread_id=str(email.get("thread_id") or ""),
                        source_email_id=str(email.get("id") or ""), reply_id=reply_id,
                        cc_address=",".join(decision.cc), deck_url=deck_url,
                        status="sent", sent_at=now, detail="deck sent",
                    )
                if decision.follow_up_days:
                    with engine.begin() as conn:
                        conn.execute(text(
                            "INSERT INTO abby_followups (lead, reply_to_id, eaccount, subject, first_name, due_at) "
                            "VALUES (:l, :r, :e, :s, :f, :d)"),
                            {"l": lead, "r": reply_id or email["id"], "e": email.get("eaccount") or "",
                             "s": _subject(email.get("subject") or ""), "f": info.get("first_name", ""),
                             "d": (now + timedelta(days=decision.follow_up_days)).replace(tzinfo=None)})
        else:
            detail = "shadow: " + decision.reply
            post_slack(f"[Abby draft, not sent] {lead} ({decision.category})\n\n{decision.reply}")
    if decision.action == "redirect":
        named = [addr for addr in decision.to_extra if addr and addr.lower() != lead]
        targets, blocked = _without_suppressed(engine, named)
        if blocked:
            skipped = ", ".join(blocked)
            decision.note = f"{decision.note} Not sent to suppressed {skipped}.".strip()
            decision.slack = (
                f"{decision.slack} Skipped suppressed {skipped}."
            ).strip()
        if not targets:
            decision = abby.Decision(
                decision.category, "ignore", reason=decision.reason,
                note=decision.note or f"Replacement for {lead} is suppressed. Nothing sent.",
                slack=decision.slack or (
                    f"Abby did not write a follow-up for {lead}. "
                    "Every named address is suppressed."
                ),
                stop_sequences=decision.stop_sequences,
            )
        elif run_mode == "live":
            st, data = client.forward(
                reply_to=email["id"], eaccount=email.get("eaccount") or "",
                subject=_subject(email.get("subject") or ""), body=decision.reply, to=targets,
            )
            if st != 200:
                decision = abby.Decision(
                    decision.category, "hold", reason=f"forward failed ({st})",
                    note=decision.note, stop_sequences=decision.stop_sequences,
                    slack=(
                        f"Abby's note to {', '.join(targets)} for {lead} failed to send ({st}). "
                        "Nothing went to the closed address."
                    ),
                )
            else:
                reply_id = str((data or {}).get("id") or "")
                counts["replied"] += 1
        else:
            detail = "shadow: " + decision.reply
            post_slack(
                f"[Abby draft, not sent] {lead} -> {', '.join(targets)} ({decision.category})\n\n{decision.reply}"
            )
    if decision.stop_sequences and lead:
        if _is_dead_inbox(decision):
            _remember_closed_inbox(engine, lead)
        else:
            _remember_departed(engine, lead)
        _cancel_scheduled(engine, lead)
        if run_mode == "live":
            stop_lead_sequences(client, lead, campaign_id, post_slack)
    if decision.action == "block":
        dom = decision.block_domain
        blocked_value = lead if (not dom or dom in FREEMAIL) else dom
        if run_mode == "live":
            client.block(blocked_value)
        reason = "hostile" if decision.category == "hostile" else "opt_out"
        _remember_opt_out(engine, blocked_value, post_slack, reason=reason)
        _cancel_scheduled(engine, lead)
        counts["blocked"] += 1
    elif decision.action == "reply" and decision.category in {"interested", "price", "question"}:
        _cancel_scheduled(engine, lead)
    interest = interest_to_confirm(decision)
    if interest is not None and run_mode == "live" and campaign_id:
        confirm_interest(client, lead, interest, campaign_id, post_slack=post_slack)
    if decision.action == "hold":
        counts["held"] += 1
    if decision.action == "ignore":
        counts["ignored"] += 1
    # Holds, blocks, and ignores that need a person stay visible. Reply notes
    # (a wrong-person send, a booking-link send) post in live mode.
    if decision.slack and (decision.action in {"hold", "block", "ignore"} or run_mode == "live"):
        post_slack(decision.slack)
    counts["scheduled"] += _schedule_rows(
        engine, email=email, decision=decision, info=info, lead=lead,
        reply_to=reply_id or str(email.get("id") or ""), now=now, run_mode=run_mode,
        campaign_id=campaign_id,
    )
    _finish(engine, email=email, decision=decision, run_mode=run_mode, reply_id=reply_id, detail=detail)
    return counts


def run(engine, *, client: Instantly, campaign_id: str, now: Optional[datetime] = None,
        think: Optional[Callable[..., abby.Decision]] = None,
        post_slack: Optional[Callable[[str], Any]] = None,
        lead_info: Optional[Callable[[str], dict]] = None) -> dict[str, Any]:
    """One pass. Returns a summary; never raises on a single bad email."""
    now = now or datetime.now(timezone.utc)
    run_mode = mode()
    out: dict[str, Any] = {"mode": run_mode, "seen": 0, "replied": 0, "held": 0, "blocked": 0,
                           "ignored": 0, "skipped": 0, "followups": 0}
    if run_mode == "off":
        out["reason"] = "ABBY_MODE is off"
        return out
    ensure_tables(engine)
    think = think or abby.think
    post_slack = post_slack or (lambda t: None)
    lead_info = lead_info or (lambda e: {})
    cap = int(os.getenv("ABBY_DAILY_CAP") or 60)

    # David 2026-10-26: Abby takes over follow-ups, including the backlog of
    # unanswered replies from the last 30 days (threads Gabe started included).
    since = backlog_since(now)
    received = [e for e in client.received_since(since, campaign_id) if e.get("id")]
    done = _handled_ids(engine, [e["id"] for e in received])
    todo = [e for e in received if e["id"] not in done][:MAX_PER_RUN]
    out["seen"] = len(todo)

    for email in todo:
        part = handle_email(
            engine, email, client=client, campaign_id=campaign_id, now=now,
            think=think, post_slack=post_slack, lead_info=lead_info,
            run_mode=run_mode, cap=cap,
        )
        for key in ("replied", "held", "blocked", "ignored", "skipped", "scheduled"):
            out[key] = out.get(key, 0) + part.get(key, 0)

    out["scheduled_sent"] = send_due_scheduled(engine, client, now, run_mode, post_slack, cap)
    out["followups"] = _send_due_followups(engine, client, now, run_mode, post_slack)
    out["nudges"] = _send_nudges(engine, client, campaign_id, now, run_mode, post_slack, lead_info, cap)
    return out


def _campaigns_from_records(records: Any) -> list[str]:
    found: list[str] = []
    for record in records or []:
        if not isinstance(record, dict):
            continue
        campaign = str(record.get("campaign") or record.get("campaign_id") or "").strip()
        if campaign and campaign not in found:
            found.append(campaign)
    return found


def _lead_campaigns(client: Any, lead: str) -> tuple[list[str], bool]:
    """Campaign ids on this lead, and whether the lookup finished.

    False means Instantly failed or the client raised. An empty list with
    True means the lead has no campaign row.
    """

    if not lead:
        return [], True
    lookup = getattr(client, "lead_lookup", None)
    if lookup is not None:
        try:
            records, ok = lookup(lead)
        except Exception:  # noqa: BLE001
            logger.exception("[abby] could not list campaigns for an unassigned reply")
            return [], False
        return _campaigns_from_records(records), bool(ok)
    getter = getattr(client, "leads_for_email", None)
    if getter is None:
        return [], False
    try:
        records = list(getter(lead) or [])
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not list campaigns for an unassigned reply")
        return [], False
    return _campaigns_from_records(records), True


def campaign_for_unassigned(client: Any, lead: str, watched: Iterable[str]) -> tuple[str, str]:
    """How to treat a reply Instantly did not attach to a campaign.

    ``("use", campaign_id)`` handles it. An empty campaign id means the lead
    has no campaign, so Abby reads the mail and skips the interest API.
    ``("skip", "")`` means every campaign on the lead is outside the watch
    list. ``("defer", "")`` means the lookup failed; the email stays unhandled.
    """

    campaigns, ok = _lead_campaigns(client, lead)
    allowed = {str(item).strip() for item in watched if str(item).strip()}
    for campaign in campaigns:
        if campaign in allowed:
            return "use", campaign
    if not ok:
        return "defer", ""
    if not campaigns:
        return "use", ""
    return "skip", ""


_UNASSIGNED_CURSOR = "abby_unassigned_received"
_UNASSIGNED_MAX_PAGES = 20
_UNASSIGNED_OVERLAP = timedelta(hours=2)


def _unassigned_since(engine, now: datetime) -> datetime:
    """Resume the unassigned scan near the last row already examined."""

    since = backlog_since(now)
    try:
        import outbound_suppression as suppression

        raw = suppression.get_cursor(engine, _UNASSIGNED_CURSOR)
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not read the unassigned scan cursor")
        return since
    saved = _parse_ts(raw) if raw else None
    if saved is None:
        return since
    return max(since, saved - _UNASSIGNED_OVERLAP)


def _save_unassigned_cursor(engine, stamp: str) -> None:
    if not stamp:
        return
    try:
        import outbound_suppression as suppression

        suppression.set_cursor(engine, _UNASSIGNED_CURSOR, stamp)
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not save the unassigned scan cursor")


def _list_unassigned(client: Any, since: datetime) -> tuple[list[dict], str]:
    """Unassigned emails, and the timestamp of the last row this pass examined.

    Assigned mail is walked, not treated as the end of the list. The scan
    stops after ``MAX_PER_RUN`` unassigned rows so a later page is not skipped
    on the next poll. The returned timestamp is that last examined row.
    """

    scanner = getattr(client, "scan_received", None)
    exhausted = True
    if scanner is not None:
        try:
            listed, exhausted = scanner(since, "", max_pages=_UNASSIGNED_MAX_PAGES)
        except TypeError:
            listed = scanner(since, "")
    else:
        try:
            listed = client.received_since(since, "", pages=_UNASSIGNED_MAX_PAGES)
        except TypeError:
            listed = client.received_since(since, "")
    chosen: list[dict] = []
    last = ""
    for email in sorted(listed or [], key=_ts):
        stamp = _ts(email)
        if stamp:
            last = stamp
        if not email.get("id") or email_campaign_id(email):
            continue
        chosen.append(email)
        if len(chosen) >= MAX_PER_RUN:
            break
    if not exhausted and not last:
        return [], ""
    return chosen, last


def run_unassigned(engine, *, client: Instantly, watched: Iterable[str],
                   now: Optional[datetime] = None,
                   think: Optional[Callable[..., abby.Decision]] = None,
                   post_slack: Optional[Callable[[str], Any]] = None,
                   lead_info: Optional[Callable[[str], dict]] = None) -> dict[str, Any]:
    """Read received mail with no campaign id.

    The per-campaign poll never returns those rows. ``auto_reply_received``
    cannot be registered on Instantly's create-webhook API, so this poll is
    how a reply that Instantly did not attach to a campaign gets seen.
    A failed lead lookup leaves the email unhandled. Assigned mail does not
    pin the scan to the oldest page.
    """

    now = now or datetime.now(timezone.utc)
    run_mode = mode()
    out: dict[str, Any] = {"mode": run_mode, "seen": 0, "replied": 0, "held": 0, "blocked": 0,
                           "ignored": 0, "skipped": 0, "scheduled": 0, "deferred": 0}
    if run_mode == "off":
        out["reason"] = "ABBY_MODE is off"
        return out
    ensure_tables(engine)
    since = _unassigned_since(engine, now)
    received, scanned_through = _list_unassigned(client, since)
    done = _handled_ids(engine, [email["id"] for email in received])
    todo = [email for email in received if email["id"] not in done]
    out["seen"] = len(todo)
    think = think or abby.think
    post_slack = post_slack or (lambda _t: None)
    lead_info = lead_info or (lambda _e: {})
    cap = int(os.getenv("ABBY_DAILY_CAP") or 60)
    watched_ids = list(watched or [])
    deferred = 0
    for email in todo:
        lead = str(email.get("lead") or email.get("from_address_email") or "").lower()
        status, campaign = campaign_for_unassigned(client, lead, watched_ids)
        if status == "defer":
            deferred += 1
            out["deferred"] += 1
            continue
        if status == "skip":
            if _claim(engine, email, run_mode, ""):
                _finish(
                    engine, email=email,
                    decision=abby.Decision("other", "skip", reason="campaign not watched"),
                    run_mode=run_mode,
                )
            out["skipped"] += 1
            continue
        part = handle_email(
            engine, email, client=client, campaign_id=campaign, now=now,
            think=think, post_slack=post_slack, lead_info=lead_info,
            run_mode=run_mode, cap=cap,
        )
        for key in ("replied", "held", "blocked", "ignored", "skipped", "scheduled"):
            out[key] = out.get(key, 0) + part.get(key, 0)
    # A failed lookup must stay inside the next scan. Moving the cursor past
    # it would drop the email until that timestamp aged out of the overlap.
    if deferred == 0:
        _save_unassigned_cursor(engine, scanned_through)
    return out


def _is_departed(decision: abby.Decision) -> bool:
    """True when this reply was classified as someone who left the company."""

    reason = str(decision.reason or "").lower()
    note = str(decision.note or "").lower()
    return "departed employee" in reason or note.startswith("departed contact")


def _is_dead_inbox(decision: abby.Decision) -> bool:
    reason = str(decision.reason or "").lower()
    note = str(decision.note or "").lower()
    return "dead inbox" in reason or note.startswith("dead inbox")


_LEFT_LABEL_RE = re.compile(r"left(?:\s+the)?\s+company|\bdeparted\b", re.I)
NOT_INTERESTED = -1


def left_company_interest(labels: list[dict]) -> Optional[int]:
    """The workspace interest value whose label is Left company, if one exists."""

    for item in labels or []:
        name = re.sub(r"\s+", " ", str(item.get("label") or "")).strip()
        if not name or _LEFT_LABEL_RE.search(name) is None:
            continue
        try:
            return int(item.get("interest_status"))
        except (TypeError, ValueError):
            continue
    return None


def _already_redirected(engine, lead: str, email_id: str) -> bool:
    """True when this closed address was already asked, on an earlier email."""

    try:
        with engine.connect() as conn:
            row = conn.execute(text(
                "SELECT 1 FROM abby_handled WHERE lower(lead) = :l AND action = 'redirect' "
                "AND email_id <> :i LIMIT 1"
            ), {"l": (lead or "").lower(), "i": email_id}).fetchone()
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not check an earlier redirect")
        return False
    return row is not None


def stop_lead_sequences(client: Any, lead: str, campaign_id: str,
                        post_slack: Callable[[str], Any]) -> dict[str, Any]:
    """Mark the lead left and take them out of any subsequence.

    A Left company label stops the sequence. When the workspace has no such
    label, Not Interested is the status Instantly completes a lead with.
    Removal uses the lead id, which is what the subsequence API accepts.
    """

    records: list[dict] = []
    getter = getattr(client, "leads_for_email", None)
    if getter is not None:
        try:
            records = [row for row in (getter(lead) or []) if isinstance(row, dict)]
        except Exception:  # noqa: BLE001
            logger.exception("[abby] could not list leads to stop")
            records = []
    removed: list[str] = []
    remover = getattr(client, "remove_from_subsequence", None)
    seen_ids: set[str] = set()
    for record in records:
        lead_id = str(record.get("id") or "").strip()
        if not lead_id or lead_id in seen_ids or remover is None:
            continue
        seen_ids.add(lead_id)
        try:
            status, _data = remover(lead_id)
        except Exception:  # noqa: BLE001
            logger.exception("[abby] subsequence remove failed")
            post_slack(f"Abby could not remove {lead} from a subsequence.")
            continue
        # 404 means this lead is not in a subsequence. That is already stopped.
        if status in {200, 404}:
            removed.append(lead_id)
            continue
        post_slack(f"Abby could not remove {lead} from their subsequence ({status}).")
    value: Optional[int] = None
    raw = (os.getenv("ABBY_LEFT_COMPANY_INTEREST") or "").strip()
    if raw:
        try:
            value = int(raw)
        except ValueError:
            logger.warning("[abby] ABBY_LEFT_COMPANY_INTEREST is not an integer")
            value = None
    if value is None:
        labels: list[dict] = []
        lister = getattr(client, "list_lead_labels", None)
        if lister is not None:
            try:
                labels = [row for row in (lister() or []) if isinstance(row, dict)]
            except Exception:  # noqa: BLE001
                logger.exception("[abby] could not list lead labels")
        value = left_company_interest(labels)
    fallback = value is None
    if value is None:
        value = NOT_INTERESTED
    campaigns: list[str] = []
    for record in records:
        cid = str(record.get("campaign") or record.get("campaign_id") or "").strip()
        if cid and cid not in campaigns:
            campaigns.append(cid)
    if campaign_id and campaign_id not in campaigns:
        campaigns.append(campaign_id)
    for cid in campaigns:
        confirm_interest(client, lead, value, cid, post_slack=post_slack)
    if fallback and campaigns:
        post_slack(
            f"Abby stopped sequences for {lead}. Instantly has no Left company label, "
            "so the lead was marked not interested and removed from subsequences."
        )
    return {"interest": value, "removed": removed, "fallback": fallback}


def _remember_departed(engine, email: str) -> None:
    """Keep this address out of later pushes. Do not block the whole company."""

    try:
        import outbound_suppression as suppression
        suppression.add(
            engine, kind="email", value=email, reason="departed",
            source="abby", detail="left the company", overwrite=False,
        )
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not record departed contact")


def _remember_closed_inbox(engine, email: str) -> None:
    """Keep a dead address out of later pushes. Do not block the whole company."""

    try:
        import outbound_suppression as suppression
        suppression.add(
            engine, kind="email", value=email, reason="dead_inbox",
            source="abby", detail="inbox is no longer active", overwrite=False,
        )
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not record a dead inbox")


def _remember_opt_out(engine, value: str, post_slack: Optional[Callable[[str], Any]] = None,
                      reason: str = "opt_out") -> None:
    """Keep Abby's opt-out or hostile block on our list as well as Instantly's blocklist.

    Shadow mode records the same row. Only live mode calls Instantly's block API.
    """
    try:
        import outbound_suppression as suppression
        kind = "email" if "@" in (value or "") else "domain"
        suppression.add(engine, kind=kind, value=value, reason=reason or "opt_out", source="abby")
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not record the opt-out")
        if post_slack is None:
            return
        try:
            post_slack(f"[abby] opt-out not saved: {value}")
        except Exception:  # noqa: BLE001
            logger.exception("[abby] could not post the opt-out failure")


def followup_text(first_name: str) -> str:
    hi = f"Hi {first_name}," if first_name else "Hi,"
    return (f"{hi}\n\nChecking back in as promised. Is Amazon growth on the table now? "
            f"The free 14-day trial is there when the timing is better. "
            f"Mind if I put something together for you?\n\n{abby.SIGNATURE}")


def _send_due_followups(engine, client: Instantly, now: datetime, run_mode: str,
                        post_slack: Callable[[str], Any]) -> int:
    if run_mode != "live":
        return 0
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT id, lead, reply_to_id, eaccount, subject, first_name FROM abby_followups "
            "WHERE status = 'pending' AND due_at <= :n ORDER BY due_at LIMIT 5"),
            {"n": now.replace(tzinfo=None)}).fetchall()
    sent = 0
    for fid, lead, reply_to, eaccount, subject, first in rows:
        st, _ = client.reply(reply_to=reply_to, eaccount=eaccount, subject=subject,
                             body=followup_text(first or ""), cc=[], extra=[])
        with engine.begin() as conn:
            conn.execute(text("UPDATE abby_followups SET status = :s WHERE id = :i"),
                         {"s": "sent" if st == 200 else f"failed {st}", "i": fid})
        if st == 200:
            sent += 1
        else:
            post_slack(f"Abby's 60-day check-in to {lead} failed to send ({st}).")
    return sent


FOLLOWUP_TIMEOUT_BACKOFF = timedelta(hours=1)
_OOO_RETURNED_LINE = "Hope your time away went well."
_OOO_STILL_OUT_LINE = "Hope all is well."


def _ooo_return_date(detail: str) -> Optional[date]:
    match = re.search(r"return=(\d{4}-\d{2}-\d{2})", detail or "")
    if not match:
        return None
    try:
        return date.fromisoformat(match.group(1))
    except ValueError:
        return None


def _ooo_ready_to_send(body: str, detail: str, now: datetime) -> tuple[str, Optional[datetime]]:
    """Hold the follow-up until the return date has passed.

    The second value is the new due time when the note must wait. None means
    send ``body`` now. A follow-up with no return date does not say the trip
    went well.
    """

    moment = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    today = moment.astimezone(timezone.utc).date()
    return_on = _ooo_return_date(detail)
    text_body = body or ""
    if return_on is not None and today <= return_on:
        due = datetime(return_on.year, return_on.month, return_on.day) + timedelta(days=1)
        due = due.replace(hour=15)
        return text_body, due
    if return_on is None and _OOO_RETURNED_LINE in text_body:
        text_body = text_body.replace(_OOO_RETURNED_LINE, _OOO_STILL_OUT_LINE)
    return text_body, None


def _post_followup_failure(engine, post_slack: Callable[[str], Any], text: str, now: datetime) -> None:
    """Post one scheduled-follow-up failure per Denver day. The row keeps every reason."""

    logger.warning("[abby] %s", text)
    day = now.astimezone(ZoneInfo("America/Denver")).date().isoformat() if now.tzinfo else now.date().isoformat()
    try:
        from sales_support_agent.services.job_lease import claim_scheduled_job, finish_scheduled_job

        lease = claim_scheduled_job(
            engine, job_key="abby_followup_alert",
            run_key=f"{day}:scheduled_followup_failed", lease_minutes=36 * 60,
        )
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not claim the daily follow-up failure alert")
        post_slack(text)
        return
    if lease is None:
        logger.info("[abby] suppressed repeat follow-up failure alert: %s", text)
        return
    try:
        post_slack(text)
        finish_scheduled_job(engine, lease, status="succeeded", details={"text": text[:500]})
    except Exception:  # noqa: BLE001
        logger.exception("[abby] follow-up failure alert was not posted")


def send_due_scheduled(engine, client: Instantly, now: datetime, run_mode: str,
                       post_slack: Callable[[str], Any], cap: int) -> int:
    """Send due rows from abby_followups_scheduled. Live mode only, under the daily cap.

    A row is claimed (pending -> sending) before the Instantly call so the poll
    and the follow-up cron cannot send it twice.
    """

    if run_mode != "live":
        return 0
    ensure_tables(engine)
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT id, lead, reply_to_id, eaccount, subject, body, kind, detail "
                "FROM abby_followups_scheduled "
                "WHERE status = 'pending' AND due_at <= :n ORDER BY due_at LIMIT 8"
            ), {"n": now.replace(tzinfo=None)}).fetchall()
    except Exception:  # noqa: BLE001
        logger.exception("[abby] could not read scheduled follow-ups")
        return 0
    sent = 0
    capped = False
    for fid, lead, reply_to, eaccount, subject, body, kind, row_detail in rows:
        if _sent_today(engine, now) >= cap:
            capped = True
            break
        if lead and _is_suppressed(engine, str(lead)):
            with engine.begin() as conn:
                conn.execute(text(
                    "UPDATE abby_followups_scheduled SET status = 'cancelled', detail = 'suppressed' "
                    "WHERE id = :i AND status = 'pending'"
                ), {"i": fid})
            continue
        with engine.begin() as conn:
            claimed = conn.execute(text(
                "UPDATE abby_followups_scheduled SET status = 'sending' "
                "WHERE id = :i AND status = 'pending' RETURNING id"
            ), {"i": fid}).fetchone()
            if not claimed:
                continue
        if kind == "out_of_office":
            body, waiting = _ooo_ready_to_send(body or "", row_detail or "", now)
            if waiting is not None:
                with engine.begin() as conn:
                    conn.execute(text(
                        "UPDATE abby_followups_scheduled SET status = 'pending', due_at = :d, body = :b "
                        "WHERE id = :i"
                    ), {"d": waiting, "b": body, "i": fid})
                continue
            with engine.begin() as conn:
                conn.execute(text(
                    "UPDATE abby_followups_scheduled SET body = :b WHERE id = :i AND status = 'sending'"
                ), {"b": body, "i": fid})
        status, data = client.reply(
            reply_to=reply_to or "", eaccount=eaccount or "", subject=subject or "",
            body=body or "", cc=[], extra=[],
        )
        if status == 200:
            _record(
                engine,
                email={"id": f"followup:{fid}", "thread_id": "", "lead": lead, "body": {"text": ""}},
                decision=abby.Decision("followup", "followup", reason=f"scheduled follow-up {fid}"),
                run_mode="live",
                reply_id=str((data or {}).get("id") or ""),
            )
            with engine.begin() as conn:
                conn.execute(text(
                    "UPDATE abby_followups_scheduled SET status = 'sent', sent_at = :n WHERE id = :i"
                ), {"n": now.replace(tzinfo=None), "i": fid})
            sent += 1
        else:
            detail = failure_detail(status, data)
            if is_read_timeout_result(status, data):
                due = (now + FOLLOWUP_TIMEOUT_BACKOFF).replace(tzinfo=None)
                with engine.begin() as conn:
                    conn.execute(text(
                        "UPDATE abby_followups_scheduled SET status = 'pending', due_at = :d, "
                        "detail = :detail WHERE id = :i"
                    ), {"d": due, "detail": detail[:500], "i": fid})
                _post_followup_failure(
                    engine, post_slack,
                    f"Abby's scheduled follow-up to {lead} timed out: {detail}. "
                    f"It stays pending and retries after {due.isoformat(timespec='minutes')}.",
                    now,
                )
            else:
                with engine.begin() as conn:
                    conn.execute(text(
                        "UPDATE abby_followups_scheduled SET status = :s, detail = :detail WHERE id = :i"
                    ), {"s": f"failed {status}", "detail": detail[:500], "i": fid})
                _post_followup_failure(
                    engine, post_slack,
                    f"Abby's scheduled follow-up to {lead} failed to send ({status}): {detail}.",
                    now,
                )
    if capped:
        post_slack("Abby hit her daily cap. Scheduled follow-ups are waiting.")
    return sent


def _normalized_site(value: Any) -> str:
    """A website Instantly can use as a deck target, or '' when it is not one.

    The same rules as ``abby_deck._target``: an http(s) URL is kept, and a
    host with a dot and no spaces becomes ``https://`` plus that host.
    """

    try:
        from abby_deck import _target
    except Exception:  # noqa: BLE001
        logger.exception("[abby] domain normalizer is not available")
        return ""
    site = _target(str(value or ""), "", "")
    if site.startswith("http://") or site.startswith("https://"):
        return site
    return ""


def _domain_from_instantly(rec: dict) -> str:
    """Instantly ``website``, or ``company_domain`` when website is not a host."""

    for key in ("website", "company_domain"):
        site = _normalized_site(rec.get(key))
        if site:
            return site
    return ""


def _instantly_info(client: Instantly, lead: str) -> dict:
    """Name, company, and domain from the Instantly lead. Empty when the read fails."""

    try:
        rec = client.lead(lead) or {}
    except Exception:  # noqa: BLE001
        return {}
    if not isinstance(rec, dict):
        return {}
    return {
        "first_name": str(rec.get("first_name") or ""),
        "company": str(rec.get("company_name") or ""),
        "domain": _domain_from_instantly(rec),
    }


# Nudges for Interested leads that went quiet: days since OUR last message
# before nudge 1, 2, 3 (3, then 4 more = day 7, then 7 more = day 14).
NUDGE_GAPS_DAYS = (3, 4, 7)
MAX_NUDGES_PER_RUN = 4


def _possessive(name: str) -> str:
    """English possessive. A name that already ends in s takes one apostrophe."""

    cleaned = " ".join(str(name or "").split())
    if cleaned.lower().endswith("s"):
        return f"{cleaned}'"
    return f"{cleaned}'s"


def nudge_text(n: int, first_name: str, company: str) -> tuple[str, list[str]]:
    """Quiet-thread nudge. No generic name or brand stand-in.

    A missing first name drops the greeting. A missing company is written
    around, not replaced with "your brand". Names ending in s use an
    apostrophe only, so "CMY Cubes" stays "CMY Cubes'".
    """

    first = " ".join(str(first_name or "").split())
    brand = " ".join(str(company or "").split())
    sign = abby.SIGNATURE
    if n == 1:
        growth = f"{_possessive(brand)} Amazon growth" if brand else "your Amazon growth"
        sentence = (
            "Quick nudge in case this got buried. "
            f"I found something that could help {growth}. Can I send it to you?"
        )
    elif n == 2:
        target = brand if brand else "you"
        sentence = (
            f"Still happy to put a short Amazon plan together for {target}. "
            "Mind if I send it?"
        )
    else:
        offer = f"the short Amazon plan for {brand}" if brand else "the short Amazon plan"
        sentence = (
            "Last note from me. If the timing is off, no worries at all. "
            f"If you want {offer}, I can send it."
        )
    if first:
        body = f"Hi {first},\n\n{sentence}\n\n{sign}"
    else:
        body = f"{sentence}\n\n{sign}"
    return body, []


def _nudges_sent(engine, thread_id: str) -> int:
    with engine.connect() as conn:
        row = conn.execute(text("SELECT COUNT(*) FROM abby_handled WHERE thread_id = :t AND action = 'nudge'"),
                           {"t": thread_id}).fetchone()
    return int(row[0] or 0)


def _nudges_done(engine, thread_id: str) -> bool:
    with engine.connect() as conn:
        row = conn.execute(text("SELECT 1 FROM abby_handled WHERE email_id = :i"),
                           {"i": f"nudge:{thread_id}:done"}).fetchone()
    return row is not None


def _parse_ts(s: str) -> Optional[datetime]:
    try:
        dt = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _send_nudges(engine, client: Instantly, campaign_id: str, now: datetime, run_mode: str,
                 post_slack: Callable[[str], Any], lead_info: Callable[[str], dict], cap: int) -> int:
    if run_mode == "off" or now < takeover_at():
        return 0
    sent = 0
    for latest in client.interested_latest(campaign_id):
        if sent >= MAX_NUDGES_PER_RUN:
            break
        if latest.get("ue_type") not in (1, 3):
            continue                      # prospect wrote last: the reply flow answers it
        thread_id = str(latest.get("thread_id") or "")
        n = _nudges_sent(engine, thread_id) + 1
        if not thread_id or n > len(NUDGE_GAPS_DAYS):
            continue
        last = _parse_ts(_ts(latest))
        if last is None or now - last < timedelta(days=NUDGE_GAPS_DAYS[n - 1]):
            continue
        if _nudges_done(engine, thread_id):
            continue
        thread = client.thread(thread_id)
        if team_in_thread(thread):
            _record(engine, email={"id": f"nudge:{thread_id}:done", "thread_id": thread_id,
                                   "lead": str(latest.get("lead") or ""),
                                   "campaign_id": latest.get("campaign_id") or campaign_id},
                    decision=abby.Decision("nudge", "skip", reason="David has this thread"),
                    run_mode=run_mode, campaign_id=campaign_id)
            continue
        received = [m for m in thread if m.get("ue_type") == 2 and not is_team(_sender(m))]
        if not received:
            continue                      # never replied: nothing to reply to safely
        anchor = received[-1]
        # Follow-ups a person already sent after the prospect's last message count
        # toward the three, so nobody gets six chasers.
        abby_ids = _abby_reply_ids(engine)
        manual = sum(1 for m in thread if m.get("ue_type") == 3 and _ts(m) > _ts(anchor)
                     and m.get("id") not in abby_ids)
        n = _nudges_sent(engine, thread_id) + manual + 1
        if n > len(NUDGE_GAPS_DAYS):
            _record(engine, email={"id": f"nudge:{thread_id}:done", "thread_id": thread_id,
                                   "lead": str(anchor.get("lead") or ""),
                                   "campaign_id": anchor.get("campaign_id") or campaign_id},
                    decision=abby.Decision("nudge", "skip", reason="already followed up 3 times"),
                    run_mode=run_mode, campaign_id=campaign_id)
            continue
        lead = str(anchor.get("lead") or latest.get("lead") or "").lower()
        if lead and _is_suppressed(engine, lead):
            continue
        info = lead_info(lead) or _instantly_info(client, lead)
        body, cc = nudge_text(n, info.get("first_name", ""), info.get("company", ""))
        if run_mode == "live" and _sent_today(engine, now) >= cap:
            break
        key = {"id": f"nudge:{thread_id}:{n}", "thread_id": thread_id, "lead": lead,
               "campaign_id": anchor.get("campaign_id") or latest.get("campaign_id") or campaign_id}
        if run_mode == "live":
            st, data = client.reply(reply_to=anchor["id"], eaccount=anchor.get("eaccount") or latest.get("eaccount") or "",
                                    subject=_subject(anchor.get("subject") or ""), body=body, cc=cc, extra=[])
            if st != 200:
                post_slack(f"Abby's nudge {n} to {lead} failed to send ({st}).")
                continue
            _record(engine, email=key, decision=abby.Decision("nudge", "nudge", reason=f"nudge {n}"),
                    run_mode=run_mode, reply_id=str((data or {}).get("id") or ""),
                    campaign_id=campaign_id)
            if n == len(NUDGE_GAPS_DAYS):
                post_slack(f"Abby sent her last nudge to {lead}. No booking yet.")
        else:
            post_slack(f"[Abby nudge {n}, not sent] {lead}\n\n{body}")
            _record(engine, email=key, decision=abby.Decision("nudge", "nudge", reason=f"shadow nudge {n}"),
                    run_mode=run_mode, campaign_id=campaign_id)
        sent += 1
    return sent


def preview_takeover(engine, client: Instantly, campaign_id: str, now: datetime,
                     think: Callable[..., abby.Decision], lead_info: Callable[[str], dict],
                     limit: int = 8) -> dict[str, Any]:
    """What the backlog sweep and nudges WOULD do. Sends and records nothing."""
    nudges = []
    for latest in client.interested_latest(campaign_id):
        if latest.get("ue_type") not in (1, 3):
            continue
        tid = str(latest.get("thread_id") or "")
        n = _nudges_sent(engine, tid) + 1
        last = _parse_ts(_ts(latest))
        if not tid or n > len(NUDGE_GAPS_DAYS) or last is None:
            continue
        due = (now - last) >= timedelta(days=NUDGE_GAPS_DAYS[n - 1])
        nudges.append({"lead": str(latest.get("lead") or ""), "nudge": n,
                       "days_since_last": (now - last).days, "due_now": due})
    since = now - timedelta(days=int(os.getenv("ABBY_BACKLOG_DAYS") or 30))
    received = [e for e in client.received_since(since, campaign_id) if e.get("id")]
    done = _handled_ids(engine, [e["id"] for e in received])
    backlog = []
    for e in received:
        if e["id"] in done or len(backlog) >= limit or is_team(_sender(e)):
            continue
        thread = client.thread(e.get("thread_id") or "") or [e]
        if team_in_thread(thread) or already_answered(thread, e, _outbound_actions(engine)):
            continue
        lead = str(e.get("lead") or "").lower()
        info = lead_info(lead) or _instantly_info(client, lead)
        d = think(thread, lead_email=lead, company=info.get("company", ""),
                  first_name=info.get("first_name", ""), thread_categories=[])
        backlog.append({"lead": lead, "received": _ts(e)[:10],
                        "their_message": str((e.get("body") or {}).get("text") or "")[:240],
                        "category": d.category, "action": d.action, "cc": d.cc, "reply": d.reply,
                        "reason": d.reason})
    return {"backlog": backlog, "nudges": nudges, "takeover_at": takeover_at().isoformat()}


def founder_reply_id(thread: list[dict], sent_at: Optional[datetime], own_reply_id: str) -> str:
    """A later message from the founder, or '' when the thread has none."""

    founder = abby.founder_email()
    if isinstance(sent_at, str):
        floor = _parse_ts(sent_at)
    elif isinstance(sent_at, datetime) and sent_at.tzinfo is None:
        floor = sent_at.replace(tzinfo=timezone.utc)
    else:
        floor = sent_at
    for message in thread or []:
        if str(message.get("id") or "") == (own_reply_id or ""):
            continue
        sender = _sender(message)
        if sender != founder and not is_team(sender):
            continue
        stamp = _parse_ts(_ts(message))
        if floor is not None and stamp is not None and stamp <= floor:
            continue
        if message.get("ue_type") not in (2, 3, None):
            continue
        found = str(message.get("id") or "").strip()
        if found:
            return found
    return ""


def list_deck_sends_since(engine, since: datetime,
                          thread_lookup: Optional[Callable[[str], list[dict]]] = None) -> list[dict[str, Any]]:
    """Every sent deck at or after ``since``.

    A later founder message is stored and returned as ``founder_reply_id``.
    It does not remove the send. Real sent decks stay on this list after the
    founder writes back.
    """

    ensure_tables(engine)
    stamp = since.astimezone(timezone.utc).replace(tzinfo=None) if since.tzinfo else since
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT lead, campaign_id, thread_id, source_email_id, reply_id, cc_address, "
            "deck_url, sent_at, founder_reply_id FROM abby_deck_sends "
            "WHERE status = 'sent' AND sent_at >= :since ORDER BY sent_at"
        ), {"since": stamp}).fetchall()
    pending: list[dict[str, Any]] = []
    for lead, campaign_id, thread_id, source_id, reply_id, cc_address, deck_url, sent_at, stored_founder in rows:
        founder_id = str(stored_founder or "")
        if thread_lookup is not None and not founder_id:
            try:
                looked = thread_lookup(str(thread_id or "")) or []
            except Exception:  # noqa: BLE001
                logger.exception("[abby] could not read a thread for the founder check")
                looked = []
            found = founder_reply_id(looked, sent_at, str(reply_id or ""))
            if found:
                founder_id = found
                with engine.begin() as conn:
                    conn.execute(text(
                        "UPDATE abby_deck_sends SET founder_reply_id = :f WHERE source_email_id = :s"
                    ), {"f": found, "s": source_id})
        sent_iso = sent_at.isoformat() if hasattr(sent_at, "isoformat") else str(sent_at or "")
        pending.append({
            "lead": lead,
            "campaign_id": campaign_id,
            "thread_id": thread_id,
            "source_email_id": source_id,
            "reply_id": reply_id,
            "cc_address": cc_address,
            "deck_url": deck_url,
            "sent_at": sent_iso,
            "founder_reply_id": founder_id,
        })
    return pending


_FIX_LEAVE_REASONS = (
    "already answered",
    "subsequence already replied",
    "written by our team",
    "david has this thread",
    "suppressed",
    "campaign not watched",
    "human asked to send info",
)


def _true_auto_text(reason: str, detail: str) -> bool:
    text_value = f"{reason} {detail}".lower()
    if "departed" in text_value or "out of office" in text_value:
        return True
    if "satisfaction survey" in text_value or "auto-reply header" in text_value:
        return True
    if "automated message" in text_value:
        return True
    return False


def should_reopen_handled(action: str, category: str, reason: str, detail: str) -> bool:
    """True when a stored decision should be tried again by the hourly fixer.

    Deliberate send-info holds and true auto-replies stay closed.
    """

    blob = f"{reason} {detail}".lower()
    if category == "send_info" or "send info" in blob:
        return False
    if _true_auto_text(reason, detail):
        return False
    if action in {"reply", "block", "nudge", "followup"}:
        return False
    if action == "skip" and any(part in blob for part in _FIX_LEAVE_REASONS):
        return False
    return action in {"hold", "ignore", "skip", ""}


def _coerce_utc(stamp: Any) -> Optional[datetime]:
    if isinstance(stamp, datetime):
        return stamp if stamp.tzinfo else stamp.replace(tzinfo=timezone.utc)
    if stamp is None or stamp == "":
        return None
    return _parse_ts(str(stamp))


def _fix_attempt_limit(detail: str, sent_at: Any, created_at: Any, now: datetime) -> int:
    """Three tries. A deck-generation miss from the last 14 days gets one more.

    The extra try is how a hold that already used its three tries, and failed
    only because the domain was missing, is picked up once after a deploy.
    """

    if "deck generation failed" not in (detail or "").lower():
        return 3
    stamp = _coerce_utc(sent_at) or _coerce_utc(created_at)
    if stamp is None:
        return 3
    current = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    if current - stamp <= timedelta(days=14):
        return 4
    return 3


def _claim_fix(engine, email_id: str, *, lead: str, campaign_id: str, previous: str,
               reclaim_held: bool = False, now: Optional[datetime] = None) -> bool:
    """Own this fix. A sent row is not taken again.

    A still-held row is taken only when ``reclaim_held`` is set, for a hold
    the auto-reply check now recognizes. A failed send can be retried twice
    more. A deck generation failure from the last 14 days can be retried once
    more after that. Two workers cannot both own it.
    """

    now = now or datetime.now(timezone.utc)
    with engine.begin() as conn:
        row = conn.execute(text(
            "SELECT outcome, attempts, detail, sent_at, created_at "
            "FROM abby_missed_reply_fixes WHERE email_id = :i"
        ), {"i": email_id}).fetchone()
        if row:
            outcome, attempts = str(row[0] or ""), int(row[1] or 0)
            if outcome == "still_held" and reclaim_held:
                updated = conn.execute(text(
                    "UPDATE abby_missed_reply_fixes SET attempts = attempts + 1, outcome = 'pending' "
                    "WHERE email_id = :i AND outcome = 'still_held'"
                ), {"i": email_id}).rowcount
                return bool(updated)
            limit = _fix_attempt_limit(str(row[2] or ""), row[3], row[4], now)
            if outcome != "failed" or attempts >= limit:
                return False
            updated = conn.execute(text(
                "UPDATE abby_missed_reply_fixes SET attempts = attempts + 1, outcome = 'pending', "
                "previous_action = :p WHERE email_id = :i AND outcome = 'failed' AND attempts < :limit"
            ), {"i": email_id, "p": previous[:200], "limit": limit}).rowcount
            return bool(updated)
        try:
            conn.execute(text(
                "INSERT INTO abby_missed_reply_fixes "
                "(email_id, lead, campaign_id, previous_action, outcome, attempts) "
                "VALUES (:i, :l, :c, :p, 'pending', 1)"
            ), {"i": email_id, "l": lead, "c": campaign_id, "p": previous[:200]})
        except Exception:  # noqa: BLE001 — the other worker inserted first
            return False
    return True


def _finish_fix(engine, email_id: str, *, outcome: str, reply_id: str, detail: str, now: datetime) -> None:
    stamp = now.replace(tzinfo=None) if now.tzinfo else now
    with engine.begin() as conn:
        conn.execute(text(
            "UPDATE abby_missed_reply_fixes SET outcome = :o, reply_id = :r, detail = :d, sent_at = :n "
            "WHERE email_id = :i"
        ), {"o": outcome, "r": reply_id, "d": detail[:500], "n": stamp, "i": email_id})


def _handled_decision(engine, email_id: str) -> Optional[tuple[str, str, str, str]]:
    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT action, category, detail, coalesce(reply_id, '') FROM abby_handled WHERE email_id = :i"
        ), {"i": email_id}).fetchone()
    if not row:
        return None
    return str(row[0] or ""), str(row[1] or ""), str(row[2] or ""), str(row[3] or "")


def run_missed_replies(engine, *, client: Any, campaign_ids: Iterable[str],
                       now: Optional[datetime] = None,
                       think: Optional[Callable[..., abby.Decision]] = None,
                       lead_info: Optional[Callable[[str], dict]] = None,
                       build_deck: Optional[Callable[..., str]] = None,
                       limit: int = 15) -> dict[str, Any]:
    """Send the reply Abby missed. No Slack. One send per email id.

    Send-info holds and true auto-replies, out-of-office notes, and departed
    notices are left alone. A hold that the auto-reply check now recognizes
    is recorded as that ignore and is not sent. A second run does not send again.
    """

    now = now or datetime.now(timezone.utc)
    summary: dict[str, Any] = {"seen": 0, "sent": 0, "skipped": 0, "failed": 0}
    if mode() == "off":
        summary["reason"] = "ABBY_MODE is off"
        return summary
    ensure_tables(engine)
    think = think or abby.think
    lead_info = lead_info or (lambda _email: {})
    quiet = lambda _text: None  # noqa: E731 — the fixer does not ping David
    since = backlog_since(now)
    handled = 0
    for campaign_id in list(campaign_ids):
        if handled >= limit:
            break
        try:
            received = client.received_since(since, campaign_id) or []
        except Exception:  # noqa: BLE001
            logger.exception("[abby] missed-reply scan failed")
            continue
        for email in received:
            if handled >= limit:
                break
            email_id = str(email.get("id") or "")
            lead = str(email.get("lead") or email.get("from_address_email") or "").lower()
            if not email_id or is_team(lead) or is_team(_sender(email)):
                continue
            notice = abby.automated_notice(email, lead_email=lead)
            if notice is None and abby.send_info_route(email, lead_email=lead):
                summary["skipped"] += 1
                continue
            stored = _handled_decision(engine, email_id)
            previous = ""
            if stored:
                action, category, detail, _reply = stored
                previous = action
                if not should_reopen_handled(action, category, detail, detail):
                    summary["skipped"] += 1
                    continue
            elif notice is not None:
                # The five-minute poll records a new auto-reply. This pass
                # only corrects one that was already held or ignored.
                summary["skipped"] += 1
                continue
            if not _claim_fix(
                engine, email_id, lead=lead, campaign_id=str(campaign_id or ""),
                previous=previous, reclaim_held=notice is not None, now=now,
            ):
                summary["skipped"] += 1
                continue
            summary["seen"] += 1
            handled += 1
            if stored:
                with engine.begin() as conn:
                    conn.execute(text("DELETE FROM abby_handled WHERE email_id = :i"), {"i": email_id})
            try:
                part = handle_email(
                    engine, email, client=client, campaign_id=str(campaign_id or ""), now=now,
                    think=think, post_slack=quiet, lead_info=lead_info, build_deck=build_deck,
                )
            except Exception:  # noqa: BLE001
                logger.exception("[abby] missed-reply fix failed")
                _finish_fix(engine, email_id, outcome="failed", reply_id="", detail="fixer error", now=now)
                summary["failed"] += 1
                continue
            after = _handled_decision(engine, email_id)
            detail = after[2] if after else ""
            reply_id = after[3] if after else ""
            if part.get("replied"):
                outcome = "sent"
                summary["sent"] += 1
            elif "deck generation failed" in detail:
                outcome = "failed"
                summary["failed"] += 1
            else:
                outcome = "still_held" if part.get("held") else "skipped"
                summary["skipped"] += 1
            _finish_fix(engine, email_id, outcome=outcome, reply_id=reply_id, detail=detail or outcome, now=now)
    return summary
