# Sales Support Agent

Sales deck intake defaults to DFY (agency service) and DYI (platform with Anata onboarding). Both Manual and Digital Shelf use the same editable offers. DYI subscription and onboarding fees remain "To confirm"; its contact action discusses signup until a platform URL is supplied. Existing saved offers are not migrated.

## Video resources for the SEO routine

The content scheduler checks Anata's public YouTube channel feed each day and
stores recent uploads as source resources. Set
`CONTENT_YOUTUBE_SOURCE_CHANNEL_ID` to override the verified Anata channel.
The feed is read-only and does not use a model API.

An authenticated operator can review the resources at `/admin/content` or read
their transcript-backed payloads from `/admin/api/content/video-resources`.
Videos without a transcript remain marked `awaiting_transcript`; they are not
eligible for blog qualification. The weekday Codex SEO routine owns research,
one-page-one-intent checks, article creation, deployment, and production
verification.

Sales call prep runs every 15 minutes from Vercel Cron at
`/api/jobs/sales-call-prep/run` (same scheduler auth as the other jobs). It
reads new appointment-schedule events on the Sales calendar
(`abby@anatainc.com`). When that calendar is not readable with the credentials
already configured, it reads `Appointment booked` mail from a configured Gmail
mailbox. Each new booking gets one Call Script tracker for David, prep notes
in `ss-prep`, a post in #sales, and a Gmail draft when the draft path is
configured. The job does not send email. List fields from the model are
normalized to sentences or lines, never to single characters. The website
link is included only after a fetch, and an Amazon store or listing URL is
included only after that URL itself resolves. Otherwise the note says
Amazon presence is not verified. Facts are mapped onto call-script sections
s1 to s13 and prefilled into the tracker so a Tape live session reads them.
A tracker that already has prep, a Slack post, and a draft for that event
is left unchanged.

This FastAPI app handles post-creation sales support inside your existing ClickUp CRM workflow. It does not create new leads in the normal flow. It starts after the ClickUp task already exists and focuses on follow-through, stale-lead prevention, append-only activity logging, owner-directed reminders, daily digests, and mailbox-based signal intake.

## What Phase 1 Includes

- Read-only ClickUp schema discovery against an existing CRM list
- Local mirror of ClickUp lead tasks for auditability and rule evaluation
- Manual communication event ingest for outbound, inbound, call, meeting, offer, and note events
- Native Instantly webhook ingest for email, reply, and meeting events
- Gmail mailbox polling for reply and lead-source signal intake
- Amazon-first sales deck generation from one target Amazon ASIN/URL plus Helium 10 Xray exports
- First-party HTML deck export with shared Anata branding, stable URLs, and basic deck view tracking
- Status-aware stale-lead scanning for active `new`, `contacted`, and `working` statuses
- Concise Slack alerts for high-signal events only
- Daily SDR email digest with grouped action items and draft replies
- SQLite-backed audit logs for every automation run and external write

## Folder Structure

```text
sales_support_agent/
  api/
  integrations/
  jobs/
  models/
  rules/
  services/
  config.py
  main.py
tests/
```

## Environment Variables

Required for ClickUp-backed execution:

- `CLICKUP_API_TOKEN`
- `CLICKUP_API_KEY` is also accepted as an alias
- `CLICKUP_LIST_ID`

Recommended for Slack alerts:

- `SLACK_BOT_TOKEN`
- `SLACK_CHANNEL_ID`
- `SLACK_AE_MAP_JSON`

Operational:

- `SALES_AGENT_INTERNAL_API_KEY`
- `SALES_AGENT_DB_URL`
- `CLICKUP_DISCOVERY_SAMPLE_SIZE`
- `CLICKUP_USE_DUE_DATE_FOR_FOLLOW_UP`
- `CLICKUP_DISCOVERY_SNAPSHOT_PATH`
- `STALE_LEAD_SCAN_MAX_TASKS`
- `STALE_LEAD_SCAN_SYNC_MAX_TASKS`
- `STALE_LEAD_SLACK_DIGEST_ENABLED`
- `STALE_LEAD_SLACK_DIGEST_MENTION_CHANNEL`
- `STALE_LEAD_SLACK_DIGEST_MAX_ITEMS`
- `STALE_LEAD_IMMEDIATE_ALERT_URGENCIES`
- `SLACK_IMMEDIATE_EVENT_TYPES`
- `DAILY_DIGEST_ENABLED`
- `DAILY_DIGEST_EMAIL_TO`
- `DAILY_DIGEST_EMAIL_CC`
- `DAILY_DIGEST_SUBJECT_PREFIX`
- `DAILY_DIGEST_MAX_ITEMS`
- `GMAIL_API_BASE_URL`
- `GMAIL_OAUTH_TOKEN_URL`
- `GMAIL_ACCESS_TOKEN`
- `GMAIL_CLIENT_ID`
- `GMAIL_CLIENT_SECRET`
- `GMAIL_REFRESH_TOKEN`
- `GMAIL_USER_ID`
- `GMAIL_POLL_QUERY` (defaults to `newer_than:2d -from:me`; keep the `-from:me` or our own
  sent mail, including the daily digest, gets polled back in as inbound)
- `GMAIL_POLL_MAX_MESSAGES`
- `GMAIL_SOURCE_DOMAINS`
- `GMAIL_SELF_ADDRESSES` — comma separated addresses this system sends from. Mail from these
  is never treated as a lead reply. Set this even though the poll query excludes sent mail:
  the query is per-account and configurable, so this is the backstop that stops a newly added
  mailbox silently reopening the loop.
- `INSTANTLY_WEBHOOK_SECRET`
- `INSTANTLY_WEBHOOK_SECRET_HEADER`

Outbound contact finding (defaults are unchanged until these are set):

- `OUTBOUND_ENRICH_DAILY_COMPANIES` — companies per weekday (default 120)
- `OUTBOUND_ENRICH_DAILY_CREDITS` — Prospeo credits per weekday (default 250)
- `APOLLO_DAILY_CREDITS` — Apollo fallback credits per Denver day (default 50).
  People search is free. Each people match that returns a person counts as one
  credit unless Apollo reports `credits_consumed`. Phone reveal stays off.
- `OUTBOUND_ENRICH_PER_RUN` — companies per cron call (default 40)
- `OUTBOUND_ENRICH_MAX_CONTACTS` — verified people per brand (default 2)
- `ABBY_CAMPAIGN_IDS` — comma separated. When set, this replaces the outbound
  campaign list Abby watches. When unset, Abby watches every non-proposed
  `outbound_campaigns` row, so a campaign added to that table is covered on
  the next run. `proposed` rows are not Instantly campaigns. If the table is
  missing or empty, the static list is used, and those same ids stay on the
  list when the table can be read: Trial Offer
  `e5f5046b-07e4-41ad-a395-79cf8766ccd0` (Anata // Trial Offer // Oct 2026),
  the v2 campaigns (`8e0df427-1f18-43ac-b0c6-e8ea787123d7`,
  `138a162d-6654-4916-9959-20c11e31214b`, `4dc10f79-f7c9-43c5-9c3e-5e28e9cf4c72`,
  `d1c197e3-bf1f-4f41-bcb9-e30e73975a2c`, `907d32fd-d6db-4ce6-8edc-485b78cce120`),
  and the v1 campaigns (`a333e00e-bc3b-4abf-bcbf-4e0eb126090c`,
  `45a521a0-68e2-439f-9622-1672f9ede214`, `1937c21a-89c4-458f-a949-306f90ae6258`,
  `d12b5512-d34c-4331-841f-8e59263f5b5e`, `8ebf1923-7ba4-4a63-96a8-adb18a58ddf6`)
  for late replies. AGENT SDR and Re-engage are always included.

`push_pending` sends each stored contact to the Instantly campaign for its
`recipe` column. It reads `outbound_campaigns` (active and throttled rows,
including the `replatformed` alias of `replatform`). When that table is
empty or cannot be read, it uses the hardcoded
`outbound_instantly_push.RECIPE_CAMPAIGN_MAP`, which names the v2
campaigns: `amz_on` `8e0df427-1f18-43ac-b0c6-e8ea787123d7`, `amz_off`
`138a162d-6654-4916-9959-20c11e31214b`, `plan_upgrade`
`4dc10f79-f7c9-43c5-9c3e-5e28e9cf4c72`, `replatform` and `replatformed`
`d1c197e3-bf1f-4f41-bcb9-e30e73975a2c`, `abby_reengage`
`907d32fd-d6db-4ce6-8edc-485b78cce120`, and `icp_baseline`
`4f118329-c07e-4279-9c08-12059f2a49f4` (AGENT SDR // MARCH '26). The
`replatform` v2 campaign is completed in Instantly, so leads added there
do not send until it is restarted. `icp_baseline` routes to AGENT SDR
without a signal token. A signal token does not move that contact to
another campaign. Contacts are added with `skip_if_in_workspace`, so a
person already in Instantly stays in the campaign they are already in.
`social_surge`, `churned_tool`, and `new_growth_app` are not mapped onto
a campaign. They stay queued unless the stored lead carries evidence for
one v2 recipe (a Shopify Plus change in 90 days, a move off WooCommerce,
Magento, or BigCommerce in 120 days, or a sales-channel list that does or
does not include Amazon). The filler name alone is not evidence.
`OUTBOUND_INSTANTLY_CAMPAIGN_ID` is ignored, including when it still names
Trial Offer Oct (`e5f5046b-07e4-41ad-a395-79cf8766ccd0`). AGENT SDR is not
a fallback for an unmapped recipe. Cut filler hold rows for the other
fillers stay in place. Contacts whose campaign is `cut` or `proposed`
stay unpushed. This does not start AGENT SDR or edit its copy or limits.
Contacts tagged `redo_partner` are stored and left out of that push. This
does not create, edit, activate, or archive Instantly campaigns.

Sourcing locks each campaign's share of the 300 company ceiling up front,
so `amz_off` does not absorb room another campaign did not fill. Company
identity is the registrable domain, except a `*.myshopify.com` storefront,
which stays its own host and is not folded into `myshopify.com`. The
`amz_on` monthly ceiling used at query time is about $1M a year when the
stored ceiling is still the narrower $20k a month band. `amz_off` and the
300 cap are unchanged. Replatform queries send one previous platform per
request. Enrichment tries unenriched `amz_on`, `plan_upgrade`, and
`replatform` before `amz_off`.

### Remove old #sales status posts

After this is deployed, the hourly `Outbound contacts (replaces Clay)` line is no longer posted. Posts already in `#sales` (`CQRMXS339`) stay until someone runs the cleanup. It uses the Sales Agent bot token (`SLACK_BOT_TOKEN`, bot user `U0AK49FRQ3D`) and `chat.delete`. It matches only messages whose first line is exactly `Outbound contacts (replaces Clay)`. Daily Leads, send-failure alerts, held replies, and nudges are left in place. The default is a dry run.

Dry run, from a machine that has the cron secret. This lists timestamps and deletes nothing:

```bash
curl -sS -H "Authorization: Bearer $CRON_SECRET" \
  https://agent.anatainc.com/api/jobs/outbound-enrich/clay-status-posts
```

Read `matched` (about 102 for the last 30 days) and confirm every returned `text` is the status header. Then delete:

```bash
curl -sS -X POST -H "Authorization: Bearer $CRON_SECRET" \
  "https://agent.anatainc.com/api/jobs/outbound-enrich/clay-status-posts?apply=true"
```

`X-Internal-Api-Key` is accepted in place of the bearer token. Deletes are paced at about one a second. A POST without `apply=true` is still a dry run. Run the dry run again afterward; `matched` should be 0.

Monday at 7:00 America/Denver, inside the existing morning lease, a
completed/no-reply re-engage top-up can add leads to the existing
`abby_reengage` campaign. It stays off until
`OUTBOUND_REENGAGE_TOPUP_ENABLED=true`. It does not activate a campaign,
send a reply, or read Trial Offer Oct. Unsubscribes, negative replies,
open threads, prior re-engage members, suppressed emails, and contacts
already pushed to another campaign are excluded.

The weekday morning pull sources `amz_on`, `amz_off`, `plan_upgrade`,
`replatform`, and `icp_baseline` from each row's `storeleads_filters`
before the older recipes. `icp_baseline` is Shopify, Active, US, an email,
and $1M to $20M a year, at 25 companies a day. It does not take leftover
room. The four signal filters are confirmed List Domains parameters: Shopify, Active, US,
an email, and $10k a month through $20M a year, plus Amazon / not Amazon, a
Shopify Plus plan change in the last 90 days, or a move off WooCommerce,
Magento, or BigCommerce in the last 120 days. The code applies that revenue
band at query time, so a stored row that still says $10k to $20k a month
does not need a database edit. Domains already in
`outbound_contacted_domains` are skipped. CBD, hemp, functional mushrooms,
microdosing, injectable or research peptides, kratom, nicotine, vape, and
drug claims are rejected before a company is recorded. Cosmetic skincare
peptides stay in. New companies stay inside the company and credit ceilings
(825 companies and 396 credits, or the lower `OUTBOUND_ENRICH_DAILY_*` env
value). Each campaign starts with a share of that room, capped by its
`daily_cap`. A recipe that cannot fill its share, and any room those caps
do not claim, goes to recipes that still have results. That extra may
pass `daily_cap`. Each recipe resumes after the pages it
already read, and a dead StoreLeads cursor continues from the last rank
instead of the top 500 of `-rank`. Sourcing does not spend Prospeo credits
and does not call Instantly.

Smaller revenue bands (`under_10k`, `10k_25k`, `25k_100k`) are separate
recipe tags such as `amz_off__under_10k`. They stay off unless
`OUTBOUND_REVENUE_BAND_EXPERIMENTS=true`. Turning that on does not create
an Instantly campaign and does not spend the contact-finding cap.

The hourly enrich job tries Prospeo first, then Apollo when Prospeo is out of
credits (HTTP 402, quota, or an insufficient-credit response), returns HTTP 429,
finds no person, or finds a person with no verified email. After Prospeo is out
of credits, the rest of that run skips Prospeo. Only an email Apollo marks
`verified` is kept. `APOLLO_API_KEY` empty disables the fallback and leaves the
Prospeo path unchanged. The run summary records `contacts_prospeo`,
`contacts_apollo`, `apollo_credits_used`, and `skip_reasons`. Each stored
contact has `provider` `prospeo` or `apollo` once
`sales_support_agent/migrations/20261120_outbound_apollo_provider.sql` is applied.
Until that column exists, the summary still has the counts and Apollo credits
are carried on the domain reason as `apollo_credits=N`.

The hourly enrich job tries active `outbound_campaigns` recipes first,
oldest unenriched brand first, up to each row's remaining `daily_cap`
(the signal caps are 100; `icp_baseline` is 25 and does not take leftover
company room). The recipes are interleaved. `icp_baseline` companies
first seen before 2026-11-20 stay in the library and are not enriched.
A throttled or zero-cap baseline row does not enrich them either. Companies
first seen on or after that date are the daily feed, and only while the
row is active with room left in its cap. `social_surge`
and every other non-campaign recipe use whatever room is left, newest
first. The enrich order does not move a contact already in Instantly.
Each recipe is still pushed from the active `outbound_campaigns` row, or
from the v2 fallback map when that table cannot be read.

Monday at 7:00 AM America/Denver, `/api/jobs/outbound-campaign-score/at-1300`
and `at-1400` score the previous week once `instantly_campaign_daily`
exists. The job also reads `abby_handled.campaign_id` when that column
exists. A campaign needs at least 150 contacted before it is judged. Boost,
throttle, and cut are written to `outbound_campaign_scores`. New trait
combinations are inserted only as `outbound_campaigns.status = 'proposed'`.
David approves activation, volume, and any Instantly campaign. Apply
`sales_support_agent/migrations/20261030_outbound_campaigns.sql` before
this deploy. The runtime role cannot create the tables on Vercel.

`POST /api/admin/outbound/enrich-list` requires `X-Internal-Api-Key`. The body
is `{"domains": ["brand.com"], "dry_run": true}`. `dry_run` defaults to true,
which only normalizes the list. `dry_run: false` finds contacts and stores
them with `recipe=redo_partner`. It does not add them to Instantly.

To aim at about 825 companies a weekday, set
`OUTBOUND_ENRICH_DAILY_COMPANIES=825` and
`OUTBOUND_ENRICH_DAILY_CREDITS=396`. Leave per run at 75 and max contacts
at 2. 396 credits is 144 per 300 companies. See the docstring on
`sales_support_agent/api/outbound_enrich_job.py`.

Abby runs every 5 minutes and, after she finishes replies, calls the enrich
job directly. The same tick registers the Instantly reply webhook when
`SALES_AGENT_INTERNAL_API_KEY` and `INSTANTLY_API_KEY` are set and the
registration is not already current. `POST /api/webhooks/instantly/reply`
accepts `reply_received` and `auto_reply_received`. Instantly sends
`X-Instantly-Webhook-Secret`, the hex HMAC-SHA256 of the literal
`instantly-webhook` keyed by `SALES_AGENT_INTERNAL_API_KEY`. The handler and
the register job both read that key from app settings, then the environment.
No separate webhook secret is stored. The route returns 200 before the reply
is handled, including for a test ping or a body that is not a reply. A request
without the header still returns 401. Sends still follow `ABBY_MODE` and
`ABBY_DAILY_CAP`.

`GET /api/jobs/instantly/register-webhook` is the same registration, guarded
like the other scheduler jobs, and Vercel calls it hourly. It lists webhooks
first and creates a missing `reply_received` hook aimed at
`https://agent.anatainc.com/api/webhooks/instantly/reply`. If that hook's
header is not the current derived value, the job patches it. If Instantly has
disabled it (status -1), the job resumes it after the header is current.
Instantly's create API rejects `auto_reply_received` as an event type, so
that hook is not registered. Those replies stay on the five-minute poll.
The same poll also reads received mail whose `campaign_id` is empty, because
a per-campaign list never returns it. When the webhook body is empty, Abby
loads the full email before classifying it. The check repeats hourly, and
immediately after `SALES_AGENT_INTERNAL_API_KEY` changes. A plan rejection is
kept on the `abby_reply_webhook_v1` sync marker.

A human who asks Abby to send information to an address, including a role
inbox such as partnerships@, is held for Slack. Abby does not email that
address. A yes, or a price question, does not mark the lead Interested.
That status enrolls the Trial Offer subsequence "Interested - book with
David", which would send a calendar email on top of the plan. Abby instead
builds the prospect strategy deck and replies on the same thread, CC'ing
the founder address from `RBAC_SUPERADMIN_EMAILS` (default
`david@anatainc.com`). The send is stored in `abby_deck_sends`. Apply
`sales_support_agent/migrations/20261113_abby_deck_sends.sql` before the
first live send. `GET /api/jobs/abby/deck-sends?since=` with
`X-Internal-Api-Key` lists every sent deck since that time. A later founder
reply is returned on the row and does not remove it.

Cold steps ask for a small yes instead of a call. The four signal campaigns
take their steps from `outbound_signal_copy.py`: five emails in one thread,
sent on days 0, 3, 7, 11, and 16. Step 1 variant 2, subject
`idea for {{companyName | your brand}}`, stays disabled (`v_disabled`) on
`amz_on`, `amz_off v2`, `plan_upgrade`, and `replatform v2`. The apply reads
the live sequence, keeps every variant that is already paused, and does not
add a variant that is not already in Instantly unless that variant sets
`restore_if_removed`. The repo still has a third step 1 variant with no
personalization line. The apply leaves that variant out while it is not live.
`amz_on` step 2 is the Shadyvue line only.
Each of those steps, and each live `abby_reengage` step, ends with a plain
opt-out line and the postal address.
Trial Offer is not rewritten. The five-minute Abby job
(`/api/jobs/abby/run`, `*/5 * * * *`) applies that copy once and pauses
subsequence `0c2f113f-ebed-4890-92df-c241d925dcdf`. The before/after report
is stored on `abby_copy_applies` (`apply_key = yes-cta-v5`). A later tick
does not call Instantly again. `POST /api/jobs/abby/apply-yes-cta` is the
same once-only apply. Instantly's own AI interest label can still enroll
that subsequence until the pause has run.

`GET /api/jobs/abby/missed-replies` runs hourly. It sends the reply for a
human message Abby missed, ignored, or held, except a send-info hold and a
true auto-reply, out-of-office note, or departed notice. It does not post
to Slack. Each fix is one row in `abby_missed_reply_fixes`.

A reply with no auto-reply header is still that notice when the subject
starts with Automatic reply, Out of Office, Autoreply, or OOO, or when the
body has parental, maternity, or paternity leave, or says someone is
traveling until a date, or has at least two absence phrases, and it does not
ask a question, say a plain yes, opt out, or show interest. The hourly fixer
uses the same check. A hold that now matches is recorded as the ignore, the
same way a header-detected auto-reply is, and nothing is sent. A human note
that mentions time off and also answers or asks us something stays held.

Someone who has left is marked with the workspace Left company label when
Instantly has one, removed from any subsequence, and kept off later pushes.
The company is not blocklisted. A named replacement gets one note, and that
note is not copied back to the departed address. A dead inbox that points at
another address is asked once who handles ecommerce or growth, then stopped.

Out-of-office replies schedule one follow-up for the day after the parsed
return date, or 7 days when no date is present. A new out-of-office replaces
a follow-up that has not been sent. If the stated return date has already
passed, the wait starts over instead of assuming they are back. The line
"Hope your time away went well" is sent only after the return date. Not-now
replies schedule check-ins at 30 and 75 days. A lead who already has a solution gets one later
note, 7 days out, about running the free trial alongside their current tool.
Wrong-person and referral replies use the approved templates. Hostile replies
blocklist that lead and stop further sends. Opt-outs still block the company
domain. Due rows live in `abby_followups_scheduled` (see
`sales_support_agent/migrations/20261030_abby_followups_scheduled.sql`) and
`/api/jobs/abby/followups` sends them every 15 minutes. The 5-minute poll
sends them too.

The dedicated enrich cron paths stay registered. The first Abby
tick runs enrich when no attempt has succeeded today or in the last 6 hours,
including right after deploy and outside 8:15-11:15 AM America/Denver. Later
ticks run enrich at most once per Denver hour on weekdays. The run still
requires `OUTBOUND_AUTO_ENRICH=true`. Search logs for `[enrich-via-abby]`.

Bounce rate uses the existing Instantly webhook. Subscribe `email_sent`,
`email_bounced`, and `lead_unsubscribed` on that webhook. Those three are stored
even when they are absent from `INSTANTLY_WEBHOOK_ALLOWED_EVENT_TYPES`. Apply
`sales_support_agent/migrations/20261028_outbound_bounce_suppression.sql` before
deploying the code that reads the new tables.

Website Ops:

- `WEBSITE_OPS_ROOT` — persistent report, state, backup, and delivery storage
- `WEBSITE_OPS_SITEMAP_URL` — production marketing sitemap
- `WEBSITE_OPS_ALLOWED_HOST` — exact host allowed for crawling and corrections
- `WEBSITE_OPS_REPORT_EMAIL_TO` — change-report recipients
- `WEBSITE_OPS_GITHUB_TOKEN` — fine-grained GitHub token restricted to Contents
  read/write on `david-anata/anata-website`; never use an organization-wide token
- `WEBSITE_OPS_GITHUB_REPOSITORY` — defaults to `david-anata/anata-website`
- `WEBSITE_OPS_GITHUB_BRANCH` — defaults to `main`
- `WEBSITE_OPS_DEPLOY_VERIFY_TIMEOUT_SECONDS` — production verification window
- `WEBSITE_OPS_DEPLOY_VERIFY_POLL_SECONDS` — production verification interval

Metadata autopush is deliberately narrower than reporting. It accepts only
high-confidence title, description, or canonical actions with a recorded reason
and evidence, maps the production URL to a static Next.js route, commits through
GitHub using the current source SHA, and verifies the rendered production
metadata. If production does not converge inside the verification window, the
executor attempts a rollback commit and records the action as failed. Branded
body-copy changes remain suggestion-only.

The hourly cron `GET /api/jobs/website-ops/run` runs one bounded step per
invocation so it returns inside Vercel's 800 second limit. The default step
budget is 540 seconds and `WEBSITE_OPS_STEP_BUDGET_SECONDS` can set it between
30 and 600. A cursor records the next stage (`resume_approved`, `report`,
`execute`, or `finalize`) and the following hour continues there. A daily run
that still has qualified work and no verified production change is stored as
`work_in_progress`, not `failed_outcome`. When `WEBSITE_OPS_DATABASE_MIRROR` is
enabled, that cron GET mirrors the Website Ops cache to Postgres, including
run state, so `state_updated_at` advances after the run.

Deck generator:

- `SHARED_BRAND_PACKAGE_PATH`
- `DECK_PUBLIC_BASE_URL`

Amazon-first deck intake:

- one target product input
  - Amazon ASIN, or
  - Amazon product URL
- one Helium 10 Xray competitor CSV
- one optional Helium 10 Xray keyword CSV
- offering toggles
  - `amazon`
  - `shopify`
  - `tiktok_shop`

Optional deck generator tuning:

- `AMAZON_PROFIT_API_BASE_URL`
- `DECK_COMPETITOR_REQUIRED_COLUMNS`
- `DECK_COMPETITOR_ALLOWED_COLUMNS`
- `DECK_REQUIRED_TEMPLATE_FIELDS`
- `SHOPIFY_REQUEST_TIMEOUT_SECONDS`
- `SHOPIFY_USER_AGENT`
- `AMAZON_SP_API_BASE_URL`
- `AMAZON_SP_API_REGION`
- `AMAZON_SP_API_MARKETPLACE_ID`
- `AMAZON_SP_API_LWA_CLIENT_ID`
- `AMAZON_SP_API_LWA_CLIENT_SECRET`
- `AMAZON_SP_API_REFRESH_TOKEN`

Legacy / currently unused:

- `AMAZON_SP_API_AWS_ACCESS_KEY_ID`
- `AMAZON_SP_API_AWS_SECRET_ACCESS_KEY`
- `AMAZON_SP_API_AWS_SESSION_TOKEN`

Website ops:

- `WEBSITE_OPS_ROOT`
- `WEBSITE_OPS_URLS`
- `WEBSITE_OPS_EXECUTE_APPROVED`
- `WP_SITE_URL`
- `WP_USERNAME`
- `WP_APPLICATION_PASSWORD`

Search Console export:

- `GOOGLE_SERVICE_ACCOUNT_JSON` (existing service account)
- `WEBSITE_OPS_GSC_PROPERTY` (defaults to `sc-domain:anatainc.com`)
- `GSC_EXPORT_SHEET_ID` (destination spreadsheet id; share it with the service account as Editor)

`GET` or `POST` `/api/jobs/search-console/export` lists the Search Console properties the service account can see, then writes the last 28 days of top queries and top pages for `sc-domain:anatainc.com` and, when visible, anatabuilding.com. Each run replaces that spreadsheet's tabs, so keep the spreadsheet dedicated to this export. The job is read-only against Search Console and does not run Website Ops. Vercel calls it Mondays at 14:00 UTC (7:00 AM America/Denver standard time, 8:00 AM daylight time). Auth is `Authorization: Bearer $CRON_SECRET` or `X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY`.

```bash
curl -sS -X POST "https://agent.anatainc.com/api/jobs/search-console/export" \
  -H "Authorization: Bearer $CRON_SECRET"
```

The agent admin now includes an internal website-ops section at:

- `/admin/website-ops`
- `/admin/website-ops/queue`
- `/admin/website-ops/reports`

This surface lets the team review SEO reports, submit page issues, approve safe actions, and optionally execute deterministic WordPress changes directly from the agent dashboard when `WEBSITE_OPS_EXECUTE_APPROVED=true`.

Optional existing-field overrides:

- `CLICKUP_NEXT_FOLLOW_UP_FIELD_ID`
- `CLICKUP_COMMUNICATION_SUMMARY_FIELD_ID`
- `CLICKUP_LAST_MEETING_OUTCOME_FIELD_ID`
- `CLICKUP_RECOMMENDED_NEXT_ACTION_FIELD_ID`
- `CLICKUP_LAST_MEANINGFUL_TOUCH_FIELD_ID`
- `CLICKUP_LAST_OUTBOUND_FIELD_ID`
- `CLICKUP_LAST_INBOUND_FIELD_ID`

## Local Setup

```bash
cd /Users/davidnarayan/Documents/Playground/Lead-scraper
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn sales_support_agent.main:app --host 0.0.0.0 --port 8010 --reload
```

## Suggested Startup Order

1. Run schema discovery to capture the real ClickUp field layout.
2. Review `runtime/clickup_schema_snapshot.json`.
3. Set any explicit field IDs needed in `.env`.
4. Run a dry sync.
5. Run a dry stale-lead scan.
6. Turn on Slack alerts and scheduled execution.

## API Endpoints

- `GET /`
- `GET /health`
- `POST /api/discovery/clickup-schema`
- `POST /api/clickup/sync`
- `POST /api/jobs/stale-leads/run`
- `POST /api/jobs/gmail-sync/run`
- `POST /api/jobs/daily-digest/run`
- `GET|POST /api/jobs/search-console/export`
- `POST /api/communications/events`
- `POST /api/integrations/instantly/webhook`
- `POST /admin/api/generate-deck`
- `GET /admin/api/deck-runs`
- `GET /decks/{deck_slug}/{run_id}/{token}`
- `GET /deck-exports/{run_id}/{token}`
- `GET /api/public/building/offerings`
- `GET /api/public/building/availability`
- `POST /api/public/building/inquiries`
- `POST /api/public/building/inquiries/{inquiry_id}/conversion-receipts`
- `POST /api/public/building/event-estimates`
- `POST /api/internal/building/inquiries/{inquiry_id}/retry-hubspot`
- `GET /admin/building`
- `GET /api/internal/building/bookings`
- `POST /api/internal/building/bookings`

### Outbound pull persistence

Outbound lead pulls are saved before a CSV is returned or a delivery is sent.
Each successful pull writes the run record, company-library rows, and the exact
run membership in one database transaction. If persistence is unavailable, the
pull stops before StoreLeads is called and the operator sees an unavailable
state instead of an empty history.

- `GET /admin/api/outbound/health` reports whether outbound persistence is
  ready and includes the saved run and company counts.
- `GET /admin/outbound/daily` is the operator home for the exact, consolidated weekday CSV
- `GET /admin/outbound/leads` is the deduplicated company library
- `GET /admin/outbound/recipes` manages approved signal recipes, ICP tuning, and delivery destinations
- `GET /admin/outbound/performance` shows post-sourcing Instantly performance

The 7:00 AM America/Denver weekday job runs all active recipes, persists every
recipe run, deduplicates companies by domain into one immutable daily batch, and
then delivers that exact CSV as an email attachment and Slack file. Re-running
the scheduled trigger for the same business date is idempotent. Legacy outbound
page URLs redirect to the appropriate new workspace.
  the saved artifact without calling StoreLeads again.
- `GET /admin/outbound/leads` provides the persistent company library and bulk
  CSV export.

Database schema setup runs through `init_database`, including the deployment
pre-start migration. A successful pull response includes `X-Outbound-Run-Id`
and `X-Correlation-Id` headers for operational tracing.

### Review-gated Building catalog import

The Canva-derived draft catalog lives at
`config/building_catalog_canva_draft.json`. It records source evidence but
keeps all spaces private and unavailable, all offerings unpublished, and all
public price fields blank until an owner reviews current inventory and terms.

Preview and validate the import without network writes:

```bash
python scripts/import_building_catalog.py
```

Applying the draft is intentionally explicit and uses the audited internal API:

```bash
SALES_AGENT_INTERNAL_API_KEY=... \
python scripts/import_building_catalog.py \
  --apply \
  --confirm IMPORT_UNPUBLISHED_CANVA_DRAFT
```

Importing the draft does not publish inventory. Operators still review and
activate spaces, offerings, availability, and rate plans in the Building
control room.
- `GET /api/internal/building/calendar/projections`
- `POST /api/internal/building/calendar/sync`
- `GET /api/internal/building/checklists`
- `POST /api/internal/building/checklists/{checklist_id}/items`
- `POST /api/internal/building/checklists/items/{item_id}/status`
- `GET /api/internal/building/service-requests`
- `POST /api/internal/building/service-requests`
- `POST /api/internal/building/service-requests/{request_id}/transition`
- `PUT /api/internal/building/billing/accounts/{account_id}`
- `PUT /api/internal/building/billing/schedules/{schedule_id}`
- `POST /api/internal/building/billing/schedules/{schedule_id}/approve`
- `POST /api/internal/building/billing/invoices`
- `GET /api/internal/building/billing/adjustments`
- `POST /api/internal/building/billing/adjustments`
- `POST /api/internal/building/billing/adjustments/{adjustment_id}/approve`
- `POST /api/internal/building/billing/adjustments/{adjustment_id}/evidence`
- `GET /api/internal/building/billing/qbo-export`
- `PUT /api/internal/building/billing/invoices/{invoice_id}/accounting-link`
- `POST /api/integrations/stripe/webhook`
- `GET /api/public/building/content`
- `GET /api/internal/building/content`
- `PUT /api/internal/building/content/{kind}/{record_id}`
- `POST /api/internal/building/content/{kind}/{record_id}/review`
- `GET /api/internal/building/offerings/{offering_id}/publication-readiness`

Protected POST routes accept `X-Internal-Api-Key` when `SALES_AGENT_INTERNAL_API_KEY` is configured.

### Finance planned items

Fin Bot keeps upcoming money on the Today page by writing `cash_events` rows
with `source=finbot`. The header is `X-Internal-Api-Key`. The sales key is
`SALES_AGENT_INTERNAL_API_KEY` on the sales-support-agent service (Vercel
project `anata-agent-staging`). These planned-item routes also read
`FINBOT_INTERNAL_API_KEY` from the environment and accept it in the same
header. That second key works only on these routes. When it is unset, it is
ignored and the sales key behaves as before. Do not send a browser session
cookie, and do not copy either value into chat or a pull request.

An optional `pay_url` is a pay link. Startup reads the `cash_events` columns
that exist and writes only those. `account_key`, `counterparty_account_key`,
`certainty`, and `pay_url` are kept in the existing `notes` JSON when their
columns are missing, so a planned item is still saved. The table owner can add
the columns with `sales_support_agent/migrations/20261205_cash_register_columns.sql`.
The application role cannot. The same page can suggest repeating MACU bills,
add an unmatched bank charge to the plan, and list last week's unmatched
planned items. Nothing is added until someone chooses.

- `PUT /api/internal/finance/planned-items/{source_id}` creates or updates one
  planned item. Repeat calls with the same `source_id` update the row.
- `POST /api/internal/finance/planned-items/batch` upserts many items under an
  `idempotency_key`. One bad item does not undo the others.
- `GET /api/internal/finance/planned-items?from=YYYY-MM-DD&to=YYYY-MM-DD`
  lists Fin Bot rows.

Amounts are signed integer cents. `account_key` is `MACU`, `CITI`, `WISE`,
`CHASE`, `CASH`, or `TAX`. `certainty` is `certain`, `likely`, or `maybe`.
`status` is `planned`, `done`, or `skipped`. The feed will not change a
`source=plaid` or `source=qbo` row.

## Anata Building Operations

`/admin/building` is the internal Building Control Room. It brings together:

- sellable spaces, public offerings, and conservative availability;
- workspace, tour, and event inquiries;
- contacts with multiple relationships such as tenant, prospect, event host,
  and community member;
- marketing permission and suppression state;
- explainable audience segments;
- campaign draft, preview, test-send, approval, recipient snapshot, immediate or
  scheduled hourly delivery, retry, and unsubscribe state.
- workspace and event workflows with expiring holds, conflict checks, agreement
  evidence, deposit evidence, confirmation gates, and inventory release.
- native billing accounts and approved schedules, preview-first Stripe invoice
  creation, provider-confirmed payment evidence, and an explicit QBO accounting
  handoff state.

The production root entrypoint (`main.py`) and the modular Agent entrypoint
share `api/building_routes.py` as the single Building route registrar. Any new
Building admin, public, internal, webhook, or provider route must be added
there so both deployments expose the same operating surface.

Authorized building operators can create or update reviewed spaces and
offerings, add deduplicated CRM relationships, record explicit marketing
permission, define explainable audiences, and move campaigns through draft,
preview, test-send, approval, and immediate or scheduled delivery without
editing code. Scheduled times are entered in `America/Denver`; delivery runs on
the next hourly operator cycle. Permission and suppression are rechecked at
delivery time, and stable Resend idempotency keys protect recipient retries from
duplicate sends within the provider's idempotency window. Approval also freezes
the reviewed sender identity; immediate, scheduled, and retry delivery use that
snapshot even if the service-level sender configuration changes later.
Reviewed tenant, employee, event-host, and community rosters can also be pasted
as CSV. The preview normalizes and deduplicates up to 500 rows, reports new
versus matched contacts, and changes nothing until an operator types the exact
`IMPORT {id}` confirmation. A subscribed row requires a documented
`marketing_source`; existing unsubscribe state and populated profile fields are
never overwritten by the bulk import.
They can also create reservations, move them through the permitted booking
states, attach agreement and deposit evidence, create billing accounts and
draft schedules, approve schedules, and intentionally create a Stripe invoice
from the same control room. Browser-entered reservation times are interpreted
in `America/Denver` and stored in UTC. Invoice creation requires the operator to
type `INVOICE {schedule_id}` and is still blocked when the schedule is not yet
due, has not been approved, or Stripe is not configured.
Browser writes are same-origin and session-token protected; consequential
changes retain the signed-in operator in the audit trail.

### Building tenant directory

`/admin/building/tenants` is the operational directory for people in the
building. It is separate from CRM contacts: those records track prospects,
consent, and campaigns, and the live relationship list is prospects rather than
a suite-and-lock roster. Each directory row is one person, so a company can
have several contacts. Fields are name, company, email, phone, office or suite,
August lock (blank, `yes`, or a lock name), active, notes, and whether the
person receives building notices. Notices default on. Store the Fondell
Industrial and Boulder Ranch owner team with notices off.

The page lists, searches, adds, edits, and deactivates contacts. CSV import
accepts a header row close to `name, email, phone, company, office`, including
a UniFi Access user export (`First Name`, `Last Name`, `Email`, `User Group`).
The preview marks duplicates by email and writes nothing until the operator
confirms. Confirming adds only new emails.

Active contacts with notices on are available to the building manager bot at:

`GET /api/internal/building/tenant-directory/notice-recipients`

Send `X-Internal-Api-Key` with the same `SALES_AGENT_INTERNAL_API_KEY` used by
the other Building internal routes. The JSON body is `count`, `emails`, and
`recipients` (name, company, email, phone, office, August lock). The same
payload is available to a signed-in building operator at
`GET /admin/building/tenants/notice-recipients`, which the Copy notice
recipients button uses.

The table is created by
`supabase/migrations/20261110205000_building_tenant_directory.sql`. The
migration is additive: it creates `building_tenant_directory_contacts` and does
not change existing tables. Apply it before using the page on a database that
skips boot-time schema changes.

### Front desk reviews

`/review` (and `/building/review`) is the public page behind the front-desk QR
code at 1657 N State Street. There is no login. A visitor taps 1–5 stars. Four
and five stars show a short thank-you and open the Google review link. One to
three stars keep that star selection and ask for a private note. Every star
tap is stored in `building_visitor_reviews`, including people sent to Google.
Private notes alert the same Slack channel as new Building inquiries and, when
Resend is configured, email `building@anatainc.com`. Recent taps are listed on
`/admin/building/operations`.

Vercel does not create tables at boot. Apply
`supabase/migrations/20261123193000_building_visitor_reviews.sql` before the
page is used in production. The migration is additive and idempotent. Local
SQLite and the Render pre-deploy command create the same table from the model.

### Building public content and publication readiness

`/admin/building/content` is the review workspace for lifestyle media, tenant
logos, and testimonials/reviews. Content starts as a draft and moves through
`needs_review` before approval. Approval requires a current review-expiry date,
source evidence, consent evidence, safe public URLs where applicable, accessible
alt text for visual assets, and complete public attribution for testimonials.
Approved records are locked until an operator deliberately returns them to
review; retiring a record removes it from public projection without erasing its
history.

`GET /api/public/building/content` exposes only approved, unexpired allow-listed
fields. It never returns evidence references, consent records, internal notes,
reviewer identity, or draft/rejected content. Public fields containing private
tenant-benefit language are rejected and are also filtered defensively at
projection time. Truthful public references to Boom Fitness Culture remain
allowed; claims about complimentary or tenant-only membership do not.

Publishing an offering now runs deterministic readiness checks. A publish is
blocked unless it has public description and conversion wording, a linked
public space with description and a reviewed availability state, at least one
approved accessible room asset, and either reviewed public pricing or a current
approved rate plan. Use
`GET /api/internal/building/offerings/{offering_id}/publication-readiness` to
show the exact blockers before attempting publication. Existing public catalog
response shapes remain unchanged.

The narrow `building.content.manage` permission controls the content workspace,
while `building.publish` represents publication authority for subsequent
publication-bundle work. The legacy `building.manage` grant remains compatible
during the permission transition. Every content create, edit, and review-state
change writes a Building audit event.

Approved holds and confirmed reservations enter a durable calendar projection
queue. The dedicated Anata Events calendar is authoritative for date occupancy;
Agent remains authoritative for commercial and customer evidence. Building
Control and the internal API are dry-run by default. Set a dedicated
`BUILDING_GOOGLE_CALENDAR_ID` (never
`primary`) and `BUILDING_GOOGLE_CALENDAR_SERVICE_ACCOUNT_JSON`, then share only
that calendar with the service-account email. The separate
`BUILDING_GOOGLE_CALENDAR_WRITES_ENABLED` gate defaults to false. Stable event
IDs, committed claims, reconciliation evidence, and retry backoff prevent
duplicate delivery and keep provider failures visible.
If Workspace policy blocks direct write access for service accounts, authorize
the service account OAuth client for only the Google Calendar scope and set
`BUILDING_GOOGLE_CALENDAR_DELEGATED_SUBJECT` to the approved Anata calendar
operator that already has write access to the dedicated calendar.
After a controlled read/write/delete verification, enable
`BUILDING_GOOGLE_CALENDAR_AVAILABILITY_AUTHORITY`. Event review then checks the
full setup-through-teardown window and writes the hold synchronously, failing
closed without creating an Agent hold when Calendar is unavailable.

Confirming an event creates an event-readiness and closeout checklist.
Confirming a workspace creates a move-in checklist, and moving an occupied
workspace to renewal or move-out creates a separate renewal or move-out
checklist. Defaults cover the common handoffs without claiming that insurance,
access, refund, or safety requirements have been satisfied. Operators can add
booking-specific items.
Checklist completion is derived from its required items; waiving a required
item requires a reason and records the signed-in operator in the audit trail.

Maintenance and tenant-service work uses its own deterministic queue rather
than being hidden in booking notes. Requests may link to a space, contact, or
reservation and carry category, priority, owner, response due time, source, and
resolution evidence. High and urgent work requires an owner; urgent work also
requires a due time. Active work cannot be completed without a resolution, and
reopening completed work retains the original audit trail. Building Control's
operator queue ranks urgent or overdue service work alongside new leads,
calendar failures, and incomplete booking-readiness tasks.

The public building website uses `BUILDING_SITE_INTAKE_KEY`, a dedicated
server-to-server secret. Campaign delivery additionally requires
`BUILDING_CAMPAIGN_TOKEN_SECRET` so unsubscribe links can be signed and verified.
Marketing messages only include currently subscribed, unsuppressed recipients.
Required operational notices may only target active tenant, tenant-employee,
or event-host relationships. They are not disabled by a marketing unsubscribe,
but still honor operational-email permission and an all-email suppression.
Record-specific transactional tenant and booking messages remain separate from
the bulk campaign workflow.

Active tenant-employee and community-member relationships also require a named
list owner and a review-through date. Missing or overdue roster reviews exclude
the relationship from campaign audiences until an operator renews the review
or marks the relationship inactive; every review is retained in the audit log.

Building offerings may now carry versioned commercial rate plans. Drafts hold
internal unit pricing, public wording, minimum units, deposits, included items,
add-ons, cancellation terms, and effective dates. Approval requires complete
commercial terms and locks the version; replacement terms require a new version.
The public catalog exposes only the currently effective approved projection,
while proposals can retain the complete approved rate-plan snapshot used for
the quote.

Overdue Building invoices can be refreshed into audited collection cases with
an owner, next action, notes, promise/dispute state, and resolution. Reminder
emails are never automatic: a finance-authorized operator must use the exact
typed confirmation, the invoice must still have an outstanding balance and a
secure Stripe link, and an all-email suppression blocks delivery. Stripe paid,
void, and uncollectible events close matching cases with provider evidence.

Workspace occupancy is also connected to CRM identity. A workspace cannot move
to occupied without an active linked contact. Occupancy creates an audited
tenant relationship scoped to that reservation and space; renewal refreshes the
same relationship instead of duplicating it. Completing move-out closes only
that tenancy and adds a former-tenant relationship, preserving any other active
tenant or event-host relationships the person may have.

Website and assisted-source inquiries remain durable even when HubSpot is
unavailable. A partial contact or note failure changes the inquiry to
`crm_sync_needed`, stores the latest error and attempt count, and exposes a
Retry HubSpot action in Building Control. Retry looks up the contact by exact
email before creating one and reuses any stored HubSpot contact ID, preventing
an ordinary retry from creating an uncontrolled duplicate. Success returns the
inquiry to the new-lead queue and preserves the sync audit history.

Building website attribution preserves first- and latest-touch UTMs plus
Google click identifiers (`gclid`, `gbraid`, and `wbraid`) on the inquiry and
contact. After the browser queues the Google Ads conversion, the website sends
an authenticated receipt to Agent. Agent records that dispatch exactly once by
inquiry ID and labels provider acceptance as unconfirmed; the receipt proves
our code attempted the conversion, not that Google accepted or attributed it.

Building Control also provides assisted intake for Facebook Marketplace,
Eventective, referrals, phone calls, walk-ins, and direct inquiries. External
platform leads require the original listing or message reference and follow the
same contact deduplication, attribution, consent, HubSpot sync, and retry path
as website leads. Re-entering the same source reference and email is
idempotent. Promotional consent remains a separate explicit checkbox and is
never inferred from permission to answer the inquiry.

An inquiry is not a booking. Event and workspace reservations begin in
`inquiry` and can move only through their approved state transitions. A
confirmed reservation requires signed-agreement evidence and, when configured,
verified deposit evidence. Cancelling, expiring, or completing the workflow
releases the linked availability block while retaining the audit history.

Billing schedules begin as editable drafts and become immutable after approval.
Invoice creation defaults to a no-write preview and requires an explicit
`execute: true` request plus an idempotency key. Stripe writes fail closed unless
`STRIPE_SECRET_KEY` is configured. Webhooks require
`STRIPE_WEBHOOK_SECRET`, reject stale or invalid signatures, and deduplicate
provider events. A Stripe-paid invoice is provider-confirmed evidence; it is not
described as bank-posted cash. Each invoice remains `pending_qbo` until the
accounting bridge records the reviewed QBO result. The QBO export endpoint
provides controlled invoice facts, and the accounting-link endpoint requires a
QBO invoice reference before an item can be called synced or reconciled.

Refunds, credits, and write-offs use a separate financial-exception workflow.
The browser controls require both Building and Finance access. A request must
include a reviewed reason and cannot exceed provider-confirmed paid value for a
refund or the remaining invoice balance for a credit/write-off. The requester
cannot approve their own adjustment. Final provider or QBO evidence is recorded
as a separate step after approval; an approved request alone is never presented
as completed money movement or formal accounting.

## Example Requests

Discovery:

```bash
curl -X POST http://127.0.0.1:8010/api/discovery/clickup-schema \
  -H "Content-Type: application/json" \
  -H "X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY" \
  -d '{"sample_size": 5}'
```

Stale-lead dry run:

```bash
curl -X POST http://127.0.0.1:8010/api/jobs/stale-leads/run \
  -H "Content-Type: application/json" \
  -H "X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY" \
  -d '{"dry_run": true}'
```

Gmail mailbox sync:

```bash
curl -X POST http://127.0.0.1:8010/api/jobs/gmail-sync/run \
  -H "Content-Type: application/json" \
  -H "X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY" \
  -d '{"dry_run": true, "max_messages": 10}'
```

Daily digest:

```bash
curl -X POST http://127.0.0.1:8010/api/jobs/daily-digest/run \
  -H "Content-Type: application/json" \
  -H "X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY" \
  -d '{"include_stale": true, "include_mailbox": true}'
```

Communication event:

```bash
curl -X POST http://127.0.0.1:8010/api/communications/events \
  -H "Content-Type: application/json" \
  -H "X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY" \
  -d '{
    "task_id": "abc123",
    "event_type": "outbound_email_sent",
    "summary": "Sent first follow-up email after initial interest.",
    "recommended_next_action": "Check for reply tomorrow."
  }'
```

Instantly webhook:

```bash
curl -X POST http://127.0.0.1:8010/api/integrations/instantly/webhook \
  -H "Content-Type: application/json" \
  -H "X-Instantly-Webhook-Secret: $INSTANTLY_WEBHOOK_SECRET" \
  -d '{
    "event_type": "reply_received",
    "timestamp": "2026-03-13T16:00:00Z",
    "lead_email": "owner@example.com",
    "reply_text": "Interested. Can we speak next week?"
  }'
```

Deck generation:

```bash
curl -X POST http://127.0.0.1:8010/api/admin/generate-deck \
  -H "X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY" \
  -F "target_product_input=https://www.amazon.com/dp/B0ABC12345" \
  -F "channels=amazon" \
  -F "channels=shopify" \
  -F "competitor_xray_csv=@/path/to/Helium_10_Xray.csv" \
  -F "keyword_xray_csv=@/path/to/Xray_Keyword.csv"
```

## Deck Output Notes

- The current deck workflow is Amazon-first.
- Canva and Google Sheets are no longer required for deck generation.
- Generated decks are fixed-layout HTML exports that reuse the shared Anata brand package.
- Public deck routes use the named slug format:
  - `GET /decks/{deck_slug}/{run_id}/{token}`
- Deck run metadata is stored in `automation_runs.summary_json`, including:
  - output type
  - stable deck URL
  - selected channels
  - total views
  - first viewed at
  - last viewed at

## System Diagram

```mermaid
flowchart LR
    ClickUp["ClickUp CRM List"] --> Sync["ClickUp Sync Service"]
    Sync --> Mirror["SQLite Mirror + Audit DB"]
    Instantly["Instantly Webhooks"] --> Updates["Activity Update Service"]
    Gmail["Gmail Mailbox Polling"] --> Updates
    Events["Manual Communication Event API"] --> Updates
    Updates --> ClickUp
    Updates --> Mirror
    Mirror --> Rules["Status + Meaningful-Touch Rules"]
    Rules --> Job["Stale Lead Job"]
    Job --> Slack["Urgent Slack Alerts"]
    Job --> Digest["Daily Email Digest"]
    Job --> ClickUp
```

## Active Status Logic

- Active enforcement: `NEW LEAD`, `CONTACTED COLD`, `CONTACTED WARM`, `WORKING QUALIFIED`, `WORKING NEEDS OFFER`, `WORKING OFFERED`, `WORKING NEGOTIATING`
- Excluded from enforcement: `WON - ACTIVE`, `LOST`, `LOST - NOT QUALIFIED`, `WON - CANCELED`

## Notes

- ClickUp remains the source of truth.
- The local database exists only for audit logs, dedupe, and automation memory.
- Phase 1 uses Monday-Friday business-day logic and does not implement holiday calendars.
- Instantly can push conversation events directly into the native webhook endpoint.
- Gmail polling is safe-triage-first: unmatched emails are surfaced in the daily digest and are not auto-created as leads.

## Team SOP

See the implementation and rollout playbook in [`sales_support_agent/TEAM_SOP.md`](/Users/davidnarayan/Documents/Playground/Lead-scraper/sales_support_agent/TEAM_SOP.md).

For a click-by-click production launch guide using the same stack pattern as the lead builder app, see [`sales_support_agent/LIVE_ROLLOUT_GUIDE.md`](/Users/davidnarayan/Documents/Playground/Lead-scraper/sales_support_agent/LIVE_ROLLOUT_GUIDE.md).

For the Amazon-first deck workflow and shared brand package usage, see [`sales_support_agent/docs/amazon_first_sales_deck.md`](/Users/davidnarayan/Documents/Playground/Lead-scraper/sales_support_agent/docs/amazon_first_sales_deck.md).
## Authoritative event estimates

`POST /api/public/building/event-estimates` is the deterministic, non-binding
calculator used by the Anata Building website. It accepts only a published
event offering and the single current, effective, approved Agent rate plan. It
fails closed with `409` when no eligible plan exists or approval evidence is
missing. Marketing copy is never parsed or used as a price source.

Example request:

```json
{
  "offering_id": "arena-events",
  "units": 4,
  "attendance": 80,
  "addons": [{"addon_id": "extra-cleaning", "quantity": 1}]
}
```

The response contains `estimate.currency`, `booking_unit`, `billable_units`,
`attendance`, itemized `line_items`, `subtotal_cents`, nullable
`estimated_tax_cents`, `estimated_total_cents`, `deposit_cents`, `tax_note`,
`is_binding: false`, a stable `calculation_fingerprint`, and the approved rate
plan ID/version/effective dates. Approval evidence itself remains internal.

Pricing operators manage drafts in `/admin/building` with
`building.pricing.manage`. A draft may be submitted as `in_review`; a separate
operator with `building.pricing.approve` provides review evidence and types
`APPROVE {rate_plan_id}`. Approved plans are immutable. Retirement separately
requires `RETIRE {rate_plan_id}`. The legacy `building.manage` permission
remains compatible during access migration.

Plans support booking-unit pricing, a minimum unit count, flat/per-guest/
per-unit add-ons, fixed or percentage deposits, and explicit tax handling:

- `taxable`: calculate the reviewed basis-point rate;
- `non_taxable`: return zero estimated tax;
- `review_required`: return `null` tax and the reviewed customer note.

Rollout:

1. Deploy the additive schema and code without entering real rates.
2. Grant draft and approval permissions to the intended operators.
3. Create the Arena draft from reviewed commercial terms.
4. Submit it for review and approve it with evidence; approved effective dates
   may not overlap.
5. Verify a non-production offering against the website request contract.
6. Publish real pricing only after Agent and website results are reviewed
   together.

# Anata HR and payroll control room

The `/admin/hr` section is a right-sized people and payroll operating system for
Anata's Utah team. It is intentionally provider-independent:

- Agent records employment setup, secure onboarding, W-4 elections, I-9 review,
  policy acknowledgements, exact time, corrections, PTO, and paid holidays.
- Employee sign-in is provider-neutral. A confirmed Gmail, Yahoo, Outlook,
  iCloud, business, or other valid address receives a hashed, single-use
  passwordless link. The link expires after 15 minutes for returning sign-in;
  onboarding invitations expire after seven days and become unusable after
  acceptance. Google sign-in remains optional. Unknown and suspended addresses
  receive the same non-identifying request confirmation, and repeated requests
  are rate-limited.
- Payroll is semimonthly: the 1st–15th is paid on the 20th; the 16th–month end
  is paid on the following 5th. Saturday pay dates move to Friday and Sunday pay
  dates move to Monday. The overtime week is Sunday–Saturday.
- The calculation engine uses effective-dated 2026 IRS Publication 15/15-T and
  Utah Publication 14 rules. A qualified payroll/tax reviewer must confirm the
  setup before the application will prepare payroll.
- Preparation creates an immutable calculation version. Another authorized
  person must type the approval statement. Preparation and approval never move
  money or represent taxes as paid.
- Manual checks create employee-only pay statements. Tax liabilities remain
  due until payment and filing confirmations are recorded and reconciled.
- Contractor records keep country, engagement dates, approved flat-fee terms,
  currency, contract reference, tax-form status, and an opaque Wise recipient
  reference. Wise payment obligations are prepared, independently approved,
  evidenced, and reconciled separately from W-2 payroll. Agent does not store
  contractor bank credentials, call the Wise API, or initiate transfers.
- Offboarding preserves the employee and payroll history. Completing the
  checklist requires a final-pay reference and evidence note before Agent
  deactivates the employee record or suspends application access.
- Finance/Plaid is not part of this implementation. No Finance records are
  created or changed by HR.

The approved launch mode is manual controlled payroll. There is no external
payroll provider integration, and Plaid is not a payroll provider. Agent
prepares an independently reviewed estimate and immutable approval packet;
David approves it; David or Val issues checks and completes government portal
payments and filings with confirmation evidence. Square, bank transfer, and
automatic submission remain disabled. A future internal payroll service can
receive approved snapshots only after it declares and proves its authority and
security capabilities under the versioned provider contract.

Set `HR_PII_SECRET` to a long, production-only secret before collecting W-4
information. Without it, W-4 storage fails closed. Existing databases receive
additive HR tables and columns at startup.

`HR_PAYROLL_ADMIN_EMAILS` controls the recipients of the privacy-safe HR action
digest (David and Val by default). The existing operator cron invokes
`POST /api/jobs/hr-reminders/run`; one digest per recipient per day is sent only
when onboarding, time, contractor-document, I-9-expiration, or payroll-liability
items need review. The email contains no compensation, SSN, tax-election, or
pay-statement details.

Before the first live payroll, open `/admin/hr/setup`. It is the live,
evidence-backed checklist for Val and David: completed steps reflect current HR
records, unresolved steps link to the exact page that owns the work, and
recovered Base44 opening-balance drafts are reviewed rather than re-entered.
The checklist never marks portal access, independent review, or government
outcomes complete without the corresponding record.

Before August 1, 2026, the Setup and Payroll pages default to the approved first
live period, August 1–15, instead of treating an earlier July period as the
launch run. An authorized operator can still select another period explicitly.

Use the checklist to:

1. enter reviewed 2026 opening balances for every W-2 employee;
2. enter the Utah unemployment rate from the employer notice;
3. verify EFTPS, Utah TAP, and Utah unemployment portal access;
4. have a qualified reviewer confirm the 2026 calculations;
5. complete each employee's employment setup and W-4;
6. resolve open punches, corrections that can change the selected period, and
   payroll inputs. Older corrections remain a separate human review task but do
   not block an unrelated payroll period.

## Authoritative event review

Qualified event inquiries can move through one atomic, idempotent date review
into a temporary Agent hold and versioned internal quote draft. Availability
uses the complete setup-through-teardown window while guest times remain
separately visible. Approved pricing and reviewed terms are frozen into the
quote version; contract, signature, payment, and confirmation remain explicit
gates. See `../docs/building-event-review-lifecycle.md`.

## Agreement and payment readiness

An active event hold with a frozen quote can now produce an immutable,
provider-neutral agreement package on the existing agreement record plus a
separate payment-request readiness outbox. Approved template versions use a
fixed merge-field allow-list; package and payment evidence carry independent
checksums and prepare/review/approve states. No provider object or success state
is created. See `../docs/building-agreement-payment-readiness.md`.

## Event customer communications

Evidence-backed event milestones create an idempotent, versioned transactional
message record. The message is sent through the configured Building sender only
when the matching quote, signed agreement, QuickBooks invoice/payment, booking,
or completion evidence exists. Provider delivery webhooks update the exact
message record; delivery failures remain visible and retryable without changing
booking state. Confirmed customers are added to the dedicated Building calendar
projection, while holds never invite customers.

Signed customer status links expose only safe current documents and accept
questions, reschedule requests, and cancellation requests. These requests create
staff work and never mutate the booking or availability directly. The hourly
operator cron invokes
`POST /api/internal/building/bookings/communications/run` for the idempotent
seven-day event reminder.

## Event operations and synthetic monitoring

Confirmed event checklists assign every required item an owner and due date.
Completion requires evidence notes and a reference; waivers require an explicit
reason. Overdue and unowned required work is surfaced in Building performance.
The checklist includes vendor/access planning, a run sheet, onsite ownership,
and incident, damage, security-deposit, and closeout evidence.

The daily `building-synthetic-journey` Render cron runs the real isolated
event-billing and customer-communication lifecycle tests. It never points at the
production database or providers, reports that provider mode as a dry run, and
fails unless every created test database is removed and cleanup is verified.
Render therefore alerts on the first failed handoff without leaving a live hold,
invoice, message, calendar event, or customer artifact.


### Fulfillment proposals: draft, review, publish, share

The fulfillment sales workbench works without HubSpot credentials, a deal, or a
quote. Public funnel assets start as **Shipping teasers** (carrier postage only).
Use **Prepare fulfillment proposal** on a DFY teaser to include customer service
fees and an estimated invoice in the private draft. The existing run and share
URL are retained. Shipping OS remains postage-only.

**Save draft** saves inputs and rebuilds only the private customer preview.
Review that preview, then use **Approve saved pricing** and **Publish proposal**
(or **Update live proposal**). Publication requires current signed warehouse
costs, current pricing approval, valid customer prices, live rates, waiver
reasons, and any configured margin exception approval. It requires no HubSpot
connection. Sharing the published link or printing/saving PDF completes the flow.

Published content is a separate snapshot. Draft edits and admin re-quotes never
change the shared version; publication copies the reviewed saved content without
refreshing rates. Any relevant edit invalidates pricing review. Stale concurrent
forms must be reloaded and reconciled; failed rendering leaves saved inputs and
the prior live snapshot intact. Signed cost submissions apply to their recorded
cost values, not arbitrary later edits. Cost forms remain warehouse-only.

Existing published runs are lazily snapshotted under a row lock on their first
write. This preserves the currently served content and existing token/URL; it
cannot reconstruct older content that was overwritten before this change.
Teasers are never automatically converted based on entered prices. Pipeline
rows with teaser pricing point Sales to the explicit conversion action.

HubSpot quote creation is temporarily disabled while revision-safe syncing is
repaired. Existing quote links remain available in the optional integration
section and may be stale; core proposal actions do not write to HubSpot. Do not
re-enable quote creation until it consumes an immutable published revision and
handles idempotency and accepted quotes safely.

Published fulfillment links include a branded 1200×630 PNG preview and Open Graph / large-image Twitter metadata. The token-gated `/rate-sheets/{slug}/{run_id}/{token}/share.png` image uses the published recipient and document type only, never draft names or prices. Existing published HTML receives metadata at read time without regenerating or republishing the proposal. Preview fonts are bundled under the shared brand package with their OFL license; no external image service or HubSpot connection is required.
