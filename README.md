# Lead Scraper Repo

This repo now contains two FastAPI services:

- the original lead-scraper service in [`main.py`](/Users/davidnarayan/Documents/Playground/Lead-scraper/main.py)
- the new post-creation ClickUp sales support agent in [`sales_support_agent/main.py`](/Users/davidnarayan/Documents/Playground/Lead-scraper/sales_support_agent/main.py)

## Lead Scraper Service

The original service builds outbound lead lists for ecommerce brands.

It:

- queries StoreLeads for domains that match a fixed ICP
- enriches those domains with contact data from Apollo
- filters for personal emails that match the store domain
- generates CSV output for Instantly and LinkedIn workflows
- uploads the generated CSV files to Slack
- posts a summary message to Slack

## Environment Variables

Copy `.env.example` to `.env` or export the variables directly in your shell before starting the API.

Required:

- `STORELEADS_API_KEY`: authenticates requests to StoreLeads when fetching domains that match the ICP
- `APOLLO_API_KEY`: authenticates requests to Apollo when enriching domains with contact data
- `SLACK_BOT_TOKEN`: authenticates Slack API calls for file uploads and summary messages
- `SLACK_CHANNEL_ID`: Slack channel that receives uploaded CSV files and the run summary

Optional:

- `INSTANTLY_CAMPAIGN_ID`: included in the generated Instantly CSV rows as the campaign ID field
- `INSTANTLY_API_KEY`: when set with `INSTANTLY_CAMPAIGN_ID`, the app also pushes accepted leads directly into the Instantly campaign API
- `OUTBOUND_REENGAGE_TOPUP_ENABLED`: Monday re-engage top-up. Off unless set to `true`. A live run moves an existing Instantly lead into abby_reengage instead of creating a second record.
- `OUTBOUND_RICH_PERSONALIZATION_ENABLED`: richer StoreLeads opener lines. Off unless set to `true`. Leave it off until the sample in `docs/outbound/personalization_sample.md` is approved. Apply `sales_support_agent/migrations/20261110_outbound_store_profiles.sql` in the Supabase SQL editor before turning it on. If that table is missing, leads are kept and a category filler is not sent.
- `OUTBOUND_SALES_ORG_ENABLED`: sales-org segment. Off unless set to `true`. Any US brand can qualify, and the contact must be a sales title. It does not run while this is off.
- `OUTBOUND_SALES_ORG_CAMPAIGN_ID`: Instantly campaign for that segment. Leave it empty until the campaign exists. The sequence draft is `docs/outbound/18-sales-org-sequence.md`. Do not point this at another recipe's campaign.
- `INSTANTLY_AI`: supported as an alias for `INSTANTLY_API_KEY` if your existing deployment already uses that env var name
- `HEYREACH_API_KEY`: when set with `HEYREACH_CAMPAIGN_ID`, the app also pushes accepted leads with valid LinkedIn URLs directly into HeyReach
- `HEYREACH_CAMPAIGN_ID`: HeyReach campaign that receives accepted leads; the campaign should be launched once in HeyReach before API adds are used
- `HEYREACH_ADD_LEADS_TO_CAMPAIGN_URL`: optional override for the HeyReach public add-to-campaign endpoint if their API path changes
- `DAILY_NEW_LEAD_LIMIT`: caps how many new leads can be added to Instantly in a single day; recommended production default is `15`
- `ENABLE_WEEKDAY_ONLY_IMPORTS`: when `true`, blocks scheduled imports on Saturday and Sunday
- `STATE_BACKEND`: state storage backend for processed domains and daily import counts; use `github` to avoid Render local-disk resets
- `GITHUB_STATE_TOKEN`: GitHub token with contents write access, required when `STATE_BACKEND=github`
- `GITHUB_STATE_REPO`: repo used for durable state storage, for example `david-anata/Lead-scraper`
- `GITHUB_STATE_BRANCH`: branch used only for state commits; recommended value is `state`
- `GITHUB_STATE_BASE_BRANCH`: branch to copy from if the state branch does not exist yet; usually `main`
- `GITHUB_STATE_PROCESSED_DOMAINS_PATH`: path of the processed-domain CSV on the state branch
- `GITHUB_STATE_DAILY_IMPORTS_PATH`: path of the daily import counter CSV on the state branch
- `GITHUB_STATE_HEYREACH_LEADS_PATH`: path of the processed HeyReach lead state on the state branch
- `PROCESSED_DOMAINS_FILE`: optional override for the temporary processed-domain state file
- `DAILY_IMPORT_LOG_FILE`: optional override for the temporary daily import counter file
- `HEYREACH_PROCESSED_LEADS_FILE`: optional override for the temporary processed HeyReach lead state file

If any required variables are missing, the app fails clearly at startup.

## Project Structure

- `main.py`: original lead-scraper FastAPI application entrypoint and all service logic
- `sales_support_agent/`: modular ClickUp sales support agent
- `requirements.txt`: shared Python dependencies

## Run Locally

1. Create and activate a virtual environment.
2. Install dependencies from `requirements.txt`.
3. Copy `.env.example` to `.env` or export the required environment variables.
4. Start the FastAPI server with Uvicorn.

Example:

```bash
cd /Users/davidnarayan/Documents/Playground/Lead-scraper
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env

export STORELEADS_API_KEY="your-storeleads-key"
export APOLLO_API_KEY="your-apollo-key"
export SLACK_BOT_TOKEN="your-slack-bot-token"
export SLACK_CHANNEL_ID="your-slack-channel-id"
export INSTANTLY_CAMPAIGN_ID="your-instantly-campaign-id"
export INSTANTLY_API_KEY="your-instantly-api-key"
# or, if your deploy already uses this name:
export INSTANTLY_AI="your-instantly-api-key"
export HEYREACH_API_KEY="your-heyreach-api-key"
export HEYREACH_CAMPAIGN_ID="your-heyreach-campaign-id"
export DAILY_NEW_LEAD_LIMIT="15"
export ENABLE_WEEKDAY_ONLY_IMPORTS="true"
export STATE_BACKEND="github"
export GITHUB_STATE_TOKEN="your-github-token"
export GITHUB_STATE_REPO="david-anata/Lead-scraper"
export GITHUB_STATE_BRANCH="state"
export GITHUB_STATE_BASE_BRANCH="main"
```

## Start the FastAPI Server

Run:

```bash
cd /Users/davidnarayan/Documents/Playground/Lead-scraper
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

Available endpoints:

- `GET /`
- `GET /health`
- `POST /run-lead-build`

## Call `/run-lead-build`

Send a JSON body with:

- `date`: string used in output filenames and LinkedIn rows
- `max_domains`: optional integer, defaults to `150`

Example request:

```bash
curl -X POST "http://127.0.0.1:8000/run-lead-build" \
  -H "Content-Type: application/json" \
  -d '{
    "date": "2026-03-11",
    "max_domains": 150
  }'
```

## Expected Output

Successful run with contacts found:

- returns a CSV response as the HTTP body
- response content type is `text/csv`
- response includes a `Content-Disposition` header with a filename like `instantly_upload_2026-03-11.csv`
- uploads the Instantly CSV to Slack
- posts a Slack summary with scanned domain counts, pacing information, scheduler source, and Instantly/HeyReach import counts

Successful run with no valid personal contacts found:

- returns JSON like:

```json
{
  "status": "ok",
  "message": "No valid personal contacts found for this run.",
  "domains_scanned": 0,
  "icp_matches": 0,
  "apollo_contacts_found": 0,
  "personal_contacts_found": 0
}
```

Health check:

```bash
curl http://127.0.0.1:8000/health
```

Response:

```json
{
  "status": "ok"
}
```

## Anata Building operations

Agent is the operational source of truth for Anata Building inventory, CRM,
bookings, agreements, billing evidence, campaigns, and lifecycle checklists.

Confirmed bookings also maintain CRM relationships automatically:

- a workspace becomes an active tenant relationship when occupancy begins and
  is closed when move-out completes
- an event must have an active responsible contact before confirmation
- confirming the event creates a reservation-scoped `event_host` relationship
- completing or cancelling the event closes that relationship while preserving
  its history for future event-host audiences
- event and workspace inquiries remain prospects until their commercial
  workflow closes; an event inquiry alone is never treated as a confirmed host
- new inquiries receive an owner and response deadline immediately; configure
  `BUILDING_DEFAULT_LEAD_OWNER` and `BUILDING_RESPONSE_SLA_HOURS` (default `4`)
  to match the operating team
- every Building form fill is projected into the configured ClickUp sales list;
  repeat submissions for the same email reuse one lead task and are appended as
  comments, while Eventective and Marketplace source references prevent
  provider retries from creating duplicate inquiries
- the hourly Building lead job retries unsynced historical inquiries, including
  organic and AI-referred leads, so a temporary ClickUp outage cannot silently
  strand them outside the outreach pipeline
- the hourly operator job expires due soft holds, releases their availability,
  queues calendar cleanup, and preserves an audit record
- private-office availability published to the website is derived from active
  Agent holds and occupancy; known release dates are exposed without customer
  or contract details
- future-office submissions create an explainable `waitlist` relationship
  rather than mixing those contacts into ordinary office prospects
- approved campaign snapshots can be sent immediately or scheduled in Mountain
  Time; the hourly operator job delivers due campaigns and rechecks permission
  and suppression at delivery time
- approval freezes the reviewed sender identity as well as content and
  recipients, so later configuration changes cannot alter who the message is
  sent from
- tenant and community rosters can be staged from a reviewed CSV, compared
  against existing contacts, and applied only after typed confirmation;
  existing profile data and marketing opt-outs are preserved
- failed campaign deliveries can be retried without resending successful
  recipients; Resend idempotency keys reduce duplicate sends during retries

## Daily Automation

Recommended production scheduler:

- primary: Render Cron
- backup/manual rerun: GitHub Actions

### Website Ops query and citation intelligence

Website Ops runs query collection daily and broader outcome review monthly
through the existing scheduler. Generative SEO work is owned by a
once-per-workday Codex routine in production; the Agent retains inventory,
measurement, verification, and reporting responsibilities without calling a
model API.

Configure:

```txt
OPENAI_API_KEY=your-openai-project-key
WEBSITE_OPS_CONTENT_EXECUTION_MODE=codex
WEBSITE_OPS_CITATION_TESTING_ENABLED=false
WEBSITE_OPS_CITATION_PROVIDER=auto
WEBSITE_OPS_OPENAI_CITATION_MODEL=gpt-5-mini
WEBSITE_OPS_ANTHROPIC_CITATION_MODEL=claude-sonnet-4-6
WEBSITE_OPS_CITATION_MAX_CLUSTERS=5
```

With the production values above, article generation and citation-model calls
cannot originate from Agent even when a provider key exists for another Agent
feature. `WEBSITE_OPS_CONTENT_EXECUTION_MODE=api` is an explicit rollback mode
and must not be enabled while the Codex routine is active. Missing citation
evidence remains unavailable and cannot produce zero-valued citation claims.

## HeyReach Setup

To enable LinkedIn automation in parallel with email:

1. In HeyReach, launch the target campaign at least once.
2. Add `HEYREACH_API_KEY` and `HEYREACH_CAMPAIGN_ID` to your Render web service.
3. Redeploy the app.
4. Run a small `/run-lead-build` test.
5. Check Slack for:
   - `HeyReach import status`
   - `HeyReach leads attempted`
   - `HeyReach leads added`
   - `HeyReach leads skipped`
   - `HeyReach missing LinkedIn URLs`

The app only sends accepted leads that have a valid `linkedin_url`, and it keeps a separate processed-lead state so the same LinkedIn profile is not re-added to the same HeyReach campaign across runs.

### Render Cron

Configure Render Cron to send:

- method: `POST`
- URL: `https://agent.anatainc.com/run-lead-build?scheduler_source=render_cron`
- body:

```json
{
  "date": "YYYY-MM-DD",
  "max_domains": 150
}
```

Recommended schedule:

- weekdays at `8:00 AM America/Denver`

The app will still enforce:

- `DAILY_NEW_LEAD_LIMIT=15`
- `ENABLE_WEEKDAY_ONLY_IMPORTS=true`

### Durable State Without Postgres

Render free services do not provide durable local disk for the processed-domain and daily import counters. To keep moving forward through new domains without paying for Postgres, switch the app to GitHub-backed state:

```txt
STATE_BACKEND=github
GITHUB_STATE_TOKEN=your-github-token-with-contents-write-access
GITHUB_STATE_REPO=david-anata/Lead-scraper
GITHUB_STATE_BRANCH=state
GITHUB_STATE_BASE_BRANCH=main
```

Recommended setup:

- create a fine-grained GitHub token with repository contents read/write access
- store state on a dedicated `state` branch so routine state commits do not touch `main`
- let the app auto-create the `state` branch from `main` if it does not exist yet

### GitHub Actions Backup Runner

The repo includes a manual/backup workflow at [`.github/workflows/daily-lead-build.yml`](/Users/davidnarayan/Documents/Playground/Lead-scraper/.github/workflows/daily-lead-build.yml).

Set this GitHub Actions secret exactly:

```txt
LEAD_BUILD_URL=https://lead-scraper-jb3u.onrender.com
```

## Sales Support Agent

The sales support agent works only after a lead already exists in ClickUp. It monitors existing lead tasks, tracks meaningful touches, updates existing follow-up fields when available, logs append-only task comments, and reminds the assigned AE when a lead is untouched or stale.

Run it separately:

```bash
cd /Users/davidnarayan/Documents/Playground/Lead-scraper
uvicorn sales_support_agent.main:app --host 0.0.0.0 --port 8010 --reload
```

See the dedicated setup and system diagram in [`sales_support_agent/README.md`](/Users/davidnarayan/Documents/Playground/Lead-scraper/sales_support_agent/README.md).

## Click to sign

Staff send agreements from Building → Click to sign (`/admin/building/click-to-sign`). The signer opens a private expiring link, reviews the PDF, types their name, and checks a box consenting to electronic signature. Anata countersigns on a second private link. Both parties are then emailed the signed PDF, which includes an audit page.

The audit record stores the time, the SHA-256 of the PDF that was reviewed, the signer's email, IP address, and browser, and the consent text. Built-in Arena, equipment rental, and tenant/parking templates are placeholders, not final legal terms. Outside PDFs and Google Docs (exported to PDF when the Building service account can read the Doc) use the same flow. Amendments stay on the original agreement's history.

Signing-link emails go only to the person who must sign. The completed PDF follows the usual Building mail rule and also copies Val. This does not notarize an agreement or check a government ID. The schema is created with the normal Building database update and was not applied to production from this change.

No quotes, no trailing slash, and no extra spaces.

## Replay an unfinished outbound morning batch

The daily job is `GET` or `POST` `/api/jobs/outbound-morning/run`. It only pulls when the America/Denver hour matches the saved pull hour (7 by default). `?rerun=1` is the same job outside that hour.

Without a date, the business date is America/Denver today. After midnight Denver, name the unfinished batch explicitly. `business_date` and `batch_id` are accepted only with `rerun=1`, and only a `running` or `failed` scheduled batch is reopened. A finished batch (`ready`, `needs_review`, or `delivered`) is refused. The call does not create a new batch for that date.

Do not delete or reset the batch row first.

Auth is unchanged: `Authorization: Bearer $CRON_SECRET` or `X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY`.

On 2026-11-11 the 14:00Z run left batch 12 `running` after `outbound_daily_batch_runs_pkey` rejected a second `plan_upgrade` row. Sourcing had already saved 42 `amz_on` companies in `outbound_contacted_domains` (`source` `campaign:amz_on`). None of those domains have an enriched contact or an Instantly `pushed_at`. The 2026-11-12 batch already finished, so the recovery call has to name 2026-11-11. Deploy this change first, then:

```bash
curl --fail --silent --show-error --max-time 3500 \
  -X POST "https://agent.anatainc.com/api/jobs/outbound-morning/run?rerun=1&business_date=2026-11-11" \
  -H "X-Internal-Api-Key: $SALES_AGENT_INTERNAL_API_KEY"
```

`batch_id=12` instead of `business_date` is the same reopen. `GET` with `Authorization: Bearer $CRON_SECRET` is the same call. One runner at a time. If the response says the routine is already running or complete, the lease for `2026-11-11` is still held. Do not delete batch 12.

The rerun puts those 42 companies on batch 12. A domain already on another batch stays on that batch. A domain already pushed to Instantly is left off the file. This does not change send caps, campaign status, or copy.

The Daily Leads button uses the same routine and the same lease for today. It stays available while today's batch is `running` or `failed`. The November 11 file is the dated URL above.
