# Anata voice receptionist

Phone and SMS front desk for Anata (Anata Building / anata Inc., Lehi, Utah).
This is a separate process from the lead scraper and the sales support agent.
It is meant to run as its own Render web service, because the call stays on a
websocket for the whole conversation.

## What a call does

1. Twilio requests `POST /voice/inbound`.
2. The service validates the Twilio signature and returns TwiML that connects a
   bidirectional Media Stream.
3. Caller audio is G.711 µ-law at 8 kHz. That payload is forwarded unchanged to
   xAI's realtime voice API (`wss://api.x.ai/v1/realtime`, model
   `grok-voice-latest`), which is configured for `audio/pcmu` in both directions.
   Nothing is resampled.
4. The assistant answers from three knowledge files, loaded in this order:
   `voice/data/front_desk.md` (lines, caller types, routing, closed topics),
   `voice/data/anata_building.md` (workspace, Arena, tenants), and
   `voice/data/anata_inc.md` (marketing, fulfillment, software). Prices and
   date status come back from tools, not from the model's memory. To correct
   the assistant, edit the matching file; the tests check that no unpublished
   dollar amount slips in.
5. A live transfer parks the caller in a Twilio conference with hold music
   (the standard hold-music twimlet on `waitUrl`) and dials the on-call phone
   as its own call. That phone hears the whisper and must press 1 within 25
   seconds. If it does not, the ring times out, or answering-machine detection
   hears voicemail, that leg is dropped and the caller returns to the assistant
   to leave a message. Voicemail is never a successful transfer, and
   `callback_needed` is set. Screening in `voice/screening.py` still decides
   whether a transfer is allowed.
6. Before a transfer, the line confirms the caller's name, who they are with, and why. A known caller is only asked for the reason. David hears that as one sentence and must press 1, and the same sentence is texted to him while the phone rings. If he declines or does not answer, the caller leaves a message.
7. If the realtime session cannot start (HTTP 402, a timeout, or any other
   connection error), the caller is put on hold and David's phone is dialed.
   He has to press 1. Cell voicemail cannot count as an answer. If he misses,
   the caller can leave a recording and David gets one text: who called, their
   number, and to call back. An HTTP 402 also texts him once, immediately,
   that xAI billing is depleted. Repeat 402s in the same half hour do not
   text him again. `/health` then reports `xai_ok: false` and
   `calls_ready: false` until the outage window passes. The process still
   answers the phone and uses this fallback.
8. When the call ends, a non-spam call is texted to `NOTIFY_SMS_NUMBER` as one
   short line. A missed call looks like "Missed call: Lindsey (801) 787-2925
   on the building line. Thinks she left her black purse here around 2 PM,
   wants to know if it was found. Call back." The reason is an xAI summary of
   the whole call (`XAI_SUMMARY_MODEL`, default `grok-4-1-fast-non-reasoning`).
   If the caller never said why, the text says "didn't say why, hung up".
   Every call is also written to Supabase `call_log`.
   If the caller hangs up before the assistant saves a summary, the summary
   is what the caller said, not a placeholder like the number and "other".
   Event and tour leads are also inserted into `building_inquiries`, which is
   the table the building admin already lists.

## What a text does

1. Twilio requests `POST /voice/sms`.
2. With `SMS_AUTOREPLY` on, the service replies from that same number and keeps
   the thread for 18 hours. An event line asks for the date, time window,
   guest count, event type, name, email, and, for a party or a late night,
   whether they want optional security. A package pickup, Everly Co drop-off,
   tenant question, Marketplace buyer, or other non-event text is answered
   directly and is not asked what kind of event it is. An anatainc.com line asks for the
   service, brand, where they sell, a revenue range, timing, name, and email.
   A time after a tour offer, such as "1pm works great", stays on that thread
   and is saved as the tour time. A tapback or reaction (Liked “…”, Laughed at
   “…”, Reacted … to “…”, or an emoji such as 👍 to “…”, including zero-width
   and hair spaces) is ignored: no reply and no lead. A text about the building,
   a suite, Wi-Fi, a projector, doors, parking, or maintenance is one note that
   the building team will follow up, then silence, including follow-ups on that
   thread. The shared receptionist number does not force those into marketing,
   fulfillment, or software. An anata Inc. line may ask that question once; if
   the sender does not choose, it sends one handoff and then stays quiet.
3. Known tenants are greeted by name. A lockout, flood, no heat, or security
   problem texts David immediately. Clients, VIPs, family, and landlord or
   legal senders (including Fondell, Boulder Ranch, and McKay) do too. The
   reply to a landlord or legal sender does not discuss the building, money,
   or a legal matter. Spam gets silence.
4. A finished event text is inserted into `building_inquiries` the same way a
   call is, with `payload_json.channel` set to `sms`. The `call_log` row uses
   `channel = sms` and is updated as the thread continues. David gets one
   plain sentence when the lead is complete or when the text needs him.

xAI can also take a SIP call directly. This service does not use that. A SIP
REFER would hand the caller away, and there would be no way to come back to
the assistant when the forwarded phone does not answer. Keeping Twilio as the
call owner is what makes the fallback work. The cost is one extra network hop
(Twilio → this service → xAI).

## Webhooks to set on each Twilio number

Use the public origin of this service (`PUBLIC_BASE_URL`, or the Render
`onrender.com` URL) and HTTP POST.

| Twilio console field | Method | Path |
| --- | --- | --- |
| Voice — A call comes in | POST | `/voice/inbound` |
| Messaging — A message comes in | POST | `/voice/sms` |

Example, once the service is at `https://anata-voice-receptionist.onrender.com`:

- Voice URL: `https://anata-voice-receptionist.onrender.com/voice/inbound`
- SMS URL: `https://anata-voice-receptionist.onrender.com/voice/sms`

Do not point the voice status callback, the dial action, or the whisper URL
yourself. The service sets these:

- `POST /voice/dial-result` — the caller's conference leg ended
- `POST /voice/whisper` — spoken only to the on-call phone, then waits for digit 1
- `POST /voice/accept` — the on-call phone pressed 1 and is joined to the conference
- `POST /voice/agent-status` — the on-call leg ended without a press 1
- `POST /voice/agent-amd` — voicemail detection on the on-call leg
- `POST /voice/sms-status` — delivery receipt for a summary text
- `GET /voice/media` — Media Stream websocket (`wss://` on the same host, no query string). The stream token is a `<Parameter>`, because Twilio does not accept query parameters on a Stream URL.

`GET /health` is the Render health check. It returns 200 even when secrets are
still missing, and lists the missing variable names. It does not list values.

## Several numbers, one service

Set `LINE_CONTEXTS_JSON` to a JSON object. Keys are E.164 numbers. `default`
is used when the dialed number is not listed. The 555 number below is a
placeholder, not a real line:

```json
{
  "default": {"id": "anata", "label": "Anata"},
  "+15550001111": {"id": "front_desk", "label": "Anata Building front desk"}
}
```

Line ids the front desk rules know: `main`, `front_desk`, `anata_services`,
`gabe_line`, `val_line`, and `test`. An unknown id is treated like `main`.

The main line, (385) 336-3562, is greeted with exactly "Thanks for calling
Anata, how can I help you?" The assistant does not ask whether the call is
about the building or Amazon. Any other label is greeted as "Thanks for calling
the {label}."

## Environment variables

Required before the line will answer:

| Variable | Purpose |
| --- | --- |
| `XAI_API_KEY` | xAI realtime voice. Server-side only. |
| `TWILIO_ACCOUNT_SID` | Twilio REST account. |
| `TWILIO_AUTH_TOKEN` | Webhook signatures, Media Stream tokens, REST calls. |
| `PUBLIC_BASE_URL` | `https://…` origin Twilio uses. Signatures are checked against this. `RENDER_EXTERNAL_URL` is used when this is empty. |

Required for the rest of the behavior:

| Variable | Purpose |
| --- | --- |
| `FORWARD_TO_NUMBER` | E.164 number for approved live transfers. Not stored in the repo. |
| `NOTIFY_SMS_NUMBER` | E.164 number that receives the after-call and inbound-SMS summary. |
| `VOICE_DATABASE_URL` | Preferred logger. Postgres URL for the `voice_logger` role through the Supabase pooler. Include `sslmode=require`; the app forces that mode if it is missing or weaker. |
| `SUPABASE_URL` | REST fallback. Same project as the building admin. |
| `SUPABASE_SERVICE_ROLE_KEY` | REST fallback when `VOICE_DATABASE_URL` is empty. `SUPABASE_SERVICE_KEY` is an alias. |

Optional:

| Variable | Default | Purpose |
| --- | --- | --- |
| `SMS_AUTOREPLY` | `false` in code, `true` on the live service | When true, an inbound text gets a short reply from the number that was texted and a back-and-forth that collects the same details as a call. David gets one text when that lead is complete, or right away when the sender needs him. Summary texts still use `TWILIO_MESSAGING_SERVICE_SID`. `sms_notified` becomes true only when the status callback says delivered. |
| `RECORDING_ENABLED` | `false` | When `true`, the caller hears "This call may be recorded" and Twilio starts a recording. Transcripts are stored either way. |
| `VOICE_SIGNATURE_VALIDATION` | `true` | Keep this true outside local smoke tests. |
| `LINE_CONTEXTS_JSON` | default Anata line | Per-number greeting context. |
| `KNOWN_CALLER_NUMBERS` | empty | Comma-separated E.164 numbers that count as known customers for transfer. |
| `XAI_VOICE_MODEL` | `grok-voice-latest` | Realtime model. |
| `XAI_VOICE` | `ara` | Voice id. `ara` is the warm phone voice. Speech plays at 0.95 speed. Turn detection waits 900 ms of silence before answering, keeps 500 ms before detected speech, and stops when the caller talks. |
| `XAI_REALTIME_URL` | `wss://api.x.ai/v1/realtime` | Override only if xAI changes the endpoint. |
| `VOICE_EVENTS_CALENDAR_ID` | the Anata events calendar | Google calendar id. `BUILDING_GOOGLE_CALENDAR_ID` is also read. |
| `GOOGLE_CALENDAR_SERVICE_ACCOUNT_JSON` | empty | Service account JSON. The calendar must be shared with that account. `BUILDING_GOOGLE_CALENDAR_SERVICE_ACCOUNT_JSON` is also read. |
| `BUILDING_GOOGLE_CALENDAR_DELEGATED_SUBJECT` | empty | Only if the calendar requires domain-wide delegation. |
| `BUILDING_DEFAULT_LEAD_OWNER` | `building-operator` | `assigned_owner` on new inquiries. |
| `TWILIO_MESSAGING_SERVICE_SID` | empty | Used as the sender for summary texts when set. Otherwise the dialed Twilio number is the sender. |
| `VOICE_MAX_CALL_SECONDS` | `720` | The call is wrapped up at this limit. |

No staff phone numbers, API keys, or customer rows belong in the repo.
`/health` is safe to open: it reports which names are empty.

## Supabase

`supabase/migrations/20261110220000_voice_call_log.sql` creates
`public.call_log`. `20261113030000_call_heard_about.sql` adds
`heard_about_raw`, `heard_about_source`, and `dialed_line_source`, plus the
`public.call_source_counts` view. Both are applied on the agent Supabase project
(anata-agent-staging). Row level security is on, and `anon` / `authenticated`
have no privileges. The service role key bypasses that, which is how this
server writes. `agent_app` can read the table the same way it reads the other
building tables. Running the file again is safe.

The migration does not change `building_inquiries` or any other existing
table. A lead insert uses the columns the admin already reads: `kind`
(`event`, `tour`, or `workspace`), `source = voice`, `payload_json.eventType`,
`payload_json.groupSize`, and `_lifecycle.stage = new`. Spam is written to
`call_log` only.

`/health` reports `logging_ready` from a live privilege probe when
`VOICE_DATABASE_URL` is set. The probe requires
`has_table_privilege(current_user, 'public.call_log', 'SELECT')` plus
`has_column_privilege` on the columns this role writes. Column `SELECT` on
`call_sid` alone is not enough for the upsert, so that grant does not make
`logging_ready` true. Table-level `UPDATE` on `call_log` and table-level
`INSERT` on `building_inquiries` stay false under these column grants and are
not part of the probe. A present variable with a denied role reports
`logging_ready: false` and `logging_probe: denied` or `unreachable`.
A successful probe is cached for 30 seconds. When only the service-role REST
pair is set, there is no privilege probe and `logging_probe` is `not_probed`.

The inquiry insert and the call-log upsert use separate transactions. An
inquiry failure is logged on its own and the call log is still written.
`source` on a voice lead is `voice`. The full transcript and the full summary
are stored. `sms_notified` stays false until the message status callback says
`delivered`. An undelivered text, including error 30034 while A2P is not
approved, stays false. A Twilio 2xx on send is only acceptance, not delivery.

Writes run in a worker thread, not on the call audio loop. The Postgres path
writes only `call_log` and `building_inquiries`. The REST path still links a
contact when the service-role key is the writer.

### Grants for `voice_logger`

No sequences. `call_log.id` defaults to `gen_random_uuid()` (executable by
public), and inquiry ids are created in the app. Both tables have row level
security and this role does not bypass it, so the policies below are required
or every insert is denied.

```sql
GRANT INSERT, UPDATE (
  call_sid, channel, caller_number, dialed_number, line_id,
  started_at, ended_at, duration_seconds, transcript_summary, transcript,
  category, lead_fields, action_taken, transfer_attempted, transfer_outcome,
  sms_notified, building_inquiry_id, updated_at
) ON TABLE public.call_log TO voice_logger;

-- Table SELECT, not SELECT (call_sid). With row level security on,
-- INSERT … ON CONFLICT DO UPDATE reads the existing row and raises
-- "permission denied for table call_log" unless this grant is present.
GRANT SELECT ON TABLE public.call_log TO voice_logger;

GRANT INSERT, UPDATE (known_caller_id, known_caller_category)
  ON TABLE public.call_log TO voice_logger;

GRANT INSERT, UPDATE (heard_about_raw, heard_about_source, dialed_line_source)
  ON TABLE public.call_log TO voice_logger;

GRANT SELECT ON TABLE public.known_callers TO voice_logger;
GRANT INSERT (name, phone_e164, category, source)
  ON TABLE public.known_callers TO voice_logger;

GRANT INSERT (
  id, idempotency_key, kind, source, source_reference, offering_id,
  name, email, phone, preferred_date, status, assigned_owner, response_due_at,
  consent_to_contact, consent_to_marketing, hubspot_contact_id, payload_json,
  created_at, updated_at
) ON TABLE public.building_inquiries TO voice_logger;

GRANT SELECT (id, idempotency_key)
  ON TABLE public.building_inquiries TO voice_logger;

CREATE POLICY voice_logger_insert_call_log ON public.call_log
  FOR INSERT TO voice_logger WITH CHECK (true);
CREATE POLICY voice_logger_update_call_log ON public.call_log
  FOR UPDATE TO voice_logger USING (true) WITH CHECK (true);
CREATE POLICY voice_logger_select_call_log ON public.call_log
  FOR SELECT TO voice_logger USING (true);
CREATE POLICY voice_logger_insert_inquiries ON public.building_inquiries
  FOR INSERT TO voice_logger WITH CHECK (source = 'voice');
CREATE POLICY voice_logger_select_voice_inquiries ON public.building_inquiries
  FOR SELECT TO voice_logger USING (source = 'voice');

CREATE POLICY voice_logger_select_known_callers ON public.known_callers
  FOR SELECT TO voice_logger USING (true);
CREATE POLICY voice_logger_insert_unknown_callers ON public.known_callers
  FOR INSERT TO voice_logger
  WITH CHECK (category = 'unknown' AND source = 'inbound_call');
```

`call_log` has table-level `SELECT`. Column `SELECT` on `call_sid` is not a
substitute: the upsert is `INSERT … ON CONFLICT DO UPDATE`, and with row
level security that command needs table `SELECT` or Postgres denies the
table. `building_inquiries` is not granted `UPDATE`. Its `SELECT` is only
`id` and `idempotency_key`, so a repeated call can find the inquiry id after
`ON CONFLICT DO NOTHING`.

When a call identifies someone, the service upserts that number into `known_callers` with `source = auto`, including `last_reason` and `last_called_at`. A row David entered (any source other than `auto`) keeps its name, company, and category. The next call from that number is greeted by name and is not asked again who they are.

`known_callers` is the directory for the live line. `voice_logger` can
`SELECT` the whole table. It can `INSERT` only `name`, `phone_e164`,
`category`, and `source`, and the insert policy requires
`category = 'unknown'` and `source = 'inbound_call'`. A first-time caller is
added that way so the row can be tagged later. `ring_policy` overrides the
category default when it is `always`, `urgent_only`, or `never`. The matched
category and id are stored on `call_log` as `known_caller_category` and
`known_caller_id`. `/health` reports `known_callers_ready` from a privilege
probe of that directory, not from the table merely existing.

Nothing else is granted: not contacts, relationships, audit events, or their
sequences.

If the calendar credentials are missing, or the calendar call fails, the
assistant takes the date and says the team will confirm. It does not guess.

## Local test

From the repo root:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r voice/requirements.txt pytest httpx
pytest voice/tests -q
VOICE_SIGNATURE_VALIDATION=false PUBLIC_BASE_URL=http://localhost:8090 \
  XAI_API_KEY=local TWILIO_ACCOUNT_SID=ACLOCAL TWILIO_AUTH_TOKEN=local \
  python voice/scripts/local_smoke.py
```

To place a real test call, expose the process and point one Twilio number at it:

```bash
uvicorn voice.main:app --host 0.0.0.0 --port 8090
# in another shell, with the public URL ngrok (or similar) prints:
# PUBLIC_BASE_URL=https://<public-host>
```

Set that number's Voice URL and SMS URL as in the table above. Put the real
`XAI_API_KEY`, Twilio credentials, `FORWARD_TO_NUMBER`, and `NOTIFY_SMS_NUMBER`
in the environment. Leave `SMS_AUTOREPLY` false and `RECORDING_ENABLED` false
until you mean to change them.

`/health` should show `calls_ready: true` and `xai_ok: true` before you dial.
After an xAI HTTP 402, `calls_ready` and `xai_ok` stay false for 30 minutes
past the last 402. That does not stop the fallback from forwarding the call.

## Render

`anata-voice-receptionist` is a second web service in the root `render.yaml`.
It installs `voice/requirements.txt` and listens on `0.0.0.0:$PORT`.
Keep `numInstances` at 1. Call state lives in the process, so a second
instance would lose the transfer fallback.

Use a plan that does not spin down. A sleeping free instance misses calls.
Starter is the plan set in the blueprint; move up if overlapping calls get tight.

After the first blueprint sync, fill the `sync: false` secrets in the
dashboard, set `PUBLIC_BASE_URL` to the service origin, apply the SQL
migration, then set the Twilio webhooks. Check `/health` again.

## Screening

These decisions are code, not a prompt:

- Spam, robocalls, and vendor or marketing pitches are never forwarded,
  even if the caller says it is urgent. The call is logged and not texted.
- A building emergency, security problem, or active tenant with an urgent
  access or safety issue can be forwarded.
- A known customer who wants a person now can be forwarded. "Known" means the
  caller number is in `KNOWN_CALLER_NUMBERS`, or the model marks them as a
  known customer. There is no tenant directory yet.
- Carriers, package drop-offs (including Everly Co), and routine building,
  office, coworking, warehouse, event, and fulfillment questions are answered
  on the call. Tenant mail goes to the mail room, loading is the side door
  (no docks or elevators), and Amazon drivers go to the warehouse. Door codes
  are never given. A stuck driver is logged, not transferred.
- Asking for a person is not enough to ring David. Transfer is for a true
  emergency, a VIP or family member, a landlord or legal caller (Fondell,
  Boulder Ranch, McKay), or a hot lead who needs him right now.
- Funding, loan, MCA, and capital-offer calls are spam. David is not texted.
- A large weekday daytime conference is not weekends-only. Parking is limited,
  they should tour first, and a full day is $2,000 if it works.
- A sales transfer can also happen when a prospect has a name, one concrete
  interest (date, guest count, event type, or company), and wants to talk now.
- If `FORWARD_TO_NUMBER` is empty, every transfer becomes a message.

## How they heard about us

The dialed tracking number already records the source. The receptionist asks
"By the way, how'd you hear about us?" only at the very end of a solved
new-lead call, after it has a name and has answered the caller. It does not
ask mid-call, before a name, when someone asks for a person, during a
transfer, or for a delivery, tenant, or vendor. A shrug, a fragment such as
"I'm Haley.", or an answer that is not a real source is not saved. Known
tenants, landlord or legal callers, VIP or family, and existing clients are
not asked. A lockout, flood, no heat, no air, fire, alarm, or other safety
problem is handled first and is not paused for the question.

After the call, the transcript answer is stored on `public.call_log`:

| Column | Meaning |
| --- | --- |
| `heard_about_raw` | The caller's words. Empty when they were not asked or did not answer. |
| `heard_about_source` | `google_search`, `google_maps`, `website`, `peerspace`, `eventective`, `other_event_site`, `referral`, `social`, `returning_customer`, `drive_by`, `other`, or `unknown`. |
| `dialed_line_source` | The tracking-line label for the number they dialed, or the line id when that number has no label. |

`lead_fields.source` is still that same dialed line. The building inquiry
payload also carries `heardAbout`, `heardAboutSource`, and `dialedLine`, so
the existing inquiry page shows them with the rest of the submission. The
after-call text to David stays one plain sentence and does not include the source.

Counts for a date range, in Mountain time:

```sql
select heard_about_source, dialed_line_source, sum(call_count) as calls
from public.call_source_counts
where call_date between '2026-11-01' and '2026-11-30'
group by 1, 2
order by calls desc;
```

## Limits

- xAI documents this realtime voice at about $0.08 per minute and sub-second
  model latency. The phone path adds the Twilio and Render hops, so a turn is
  slower than a browser sitting next to the API. Barge-in clears Twilio's
  playback buffer when xAI reports that the caller started speaking.
- The docs used here (`docs.x.ai`, speech-to-speech and the voice REST
  reference, checked November 10, 2026) do not publish a concurrent-session
  cap. Confirm the current limit in the xAI console before pointing several
  busy numbers at one key.
- Reasoning is turned down (`reasoning.effort = none`) so the front desk stays
  short. The model is `grok-voice-latest` (currently grok-voice-3.0).
- Summary SMS uses the Twilio number or a messaging service. Until A2P 10DLC
  is registered, Twilio may accept the send and then mark it undelivered
  with error 30034. The call is still logged, and `sms_notified` stays false
  unless a later status callback says delivered.
- Inbound auto-reply is on when `SMS_AUTOREPLY` is true. The reply is sent
  with the messaging service and `From` set to the number that was texted, so
  it stays on that line and on the verified campaign. The thread is one
  `call_log` row per sender and line for 18 hours. STOP, STOPALL, UNSUBSCRIBE,
  CANCEL, END, and QUIT opt out. HELP and INFO return the address and email.
  START and UNSTOP opt back in. Sales pitches get no reply. David's own
  numbers are never opened as a lead. A number that already got a manual ask
  for the VELORA event on November 13, 2026 (`+18018752284`) continues that
  conversation until December 13, 2026.
- Arena events are self-serve. The renter sets up and resets inside the booked
  time. There is no free teardown after Saturday midnight or Sunday 10:00 p.m.
  A Saturday Arena event may run past midnight. That is within hours. It is
  priced by the hours they need, and the team confirms the quote. The
  day-and-a-half rate is for multi-day uses such as markets.
  A large weekday daytime conference can still book a weekday. Parking is
  limited, the caller is asked to tour first, and a full day is $2,000 if it
  works.
  Security staffing is never required. For a big party or a late night the
  assistant recommends it, because it helps the event get approved, and may
  ask once more if the caller hesitates. The answer is stored as
  `security_preference`: yes, no, or undecided.
- One Render instance. A restart mid-call drops the in-memory session; the
  caller would need to call back. The durable record is written at the end.
- Office prices and office availability are not on anatabuilding.com, so the
  assistant will not quote them. Arena add-on prices that are on the policies
  page are in the knowledge file. Cleanup follows that page: trash is bagged
  into the building's cans and is not hauled away; decorations and food the
  client brought are removed.
- The events calendar is read with `calendar.readonly`. Event titles are not
  sent to the model. A clear day is described as clear and not reserved.
