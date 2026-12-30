# 3SVK Week 1 — B2B Lead Enrichment & Verification Funnel (`workflow.gs`)

Google Apps Script module that normalizes, dedupes, scores and routes synthetic B2B leads.
Data policy: synthetic/public/anonymized only; no scraping; no secrets in code. All sample domains use the reserved `.example` TLD (RFC 2606), so none can resolve to a real site.

Test Google Sheet (view access): `https://docs.google.com/spreadsheets/d/1ZLtGprXd3QQSia7u8_LDHINoPlctgF7YFzLP2V4OYv0/edit?usp=sharing`

## Sheet tabs
| Tab | Purpose |
|---|---|
| `Raw_Sample_Leads` | 20 synthetic rows (input). `Status` column makes reruns idempotent. |
| `Leads_Master` | Existing known leads used for dedup (seeded with 2 rows for testing). |
| `Clean_Leads` | Validated, deduped, scored leads with tier and score breakdown. |
| `Review_Needed` | Incomplete / invalid / duplicate / conflicting rows, each with a reason. |
| `Run_Logs` | One row per run: counts, status, duration, error, lookups used today. |

## Setup
1. Create a Google Sheet, open Extensions > Apps Script, paste `workflow.gs`.
2. Run `runTestPipeline()` and approve permissions.
3. Check the five tabs and the execution log. Set sharing to "Anyone with the link can view" and submit the link.
4. Optional Script Properties: `ENRICH_WEBHOOK_URL`, `ENRICH_API_KEY`, `MAX_DAILY_LOOKUPS`, `VERIFY_BASE_URL`, `REFERRAL_SALT`.

## Scoring (0-100, deterministic)
| Component | Max | Rule |
|---|---|---|
| Org-type fit | 40 | Training/workshop 40, EdTech/college 35, MSME/SaaS 30, other 10 |
| Team size | 30 | <5: 5, <20: 12, <100: 22, 100+: 30, unknown: 0 |
| Automation readiness | 30 | 8 points per keyword (sheets, excel, zapier, crm, api, workflow, automation, webhook, manual), capped |

Tiers: `Workshop_Sponsor` (training, score >= 50), `Partner_Referral` (EdTech/college, >= 50), `Workflow_Audit` (MSME/SaaS, >= 45), else `Watchlist`.

**Worked example:** "Acme EdTech", team 45, signals "google sheets, zapier" -> 35 + 22 + 16 = **73 -> Partner_Referral**.

## Edge cases handled
- Extra whitespace, mixed casing, uppercase emails, `Pvt/Ltd/LLP` suffixes
- Invalid emails, missing company, missing email
- Free-mail (gmail/outlook etc.) ignored for domain; falls back to website, else routed to review
- Multi-part TLDs (`co.in`, `ac.in`, `co.uk`) and subdomains (`mail.x.co.uk` -> `x.co.uk`)
- Duplicates vs `Leads_Master` (email, or domain + company key) and within the same batch
- Domain conflict: same domain, different company -> review, never silently merged
- Team size ranges (`10-50` -> 30) and `200+`; blank handled
- Reruns skip rows already marked `CLEAN` / `REVIEW`

## Resilience & quota strategy
- `LockService.getScriptLock()` with 30s wait; on timeout the run exits and logs `LOCK_TIMEOUT`.
- `withRetry_`: 4 attempts, exponential backoff (500ms, 1s, 2s... capped 8s) plus jitter. Only HTTP 429/5xx retry; other 4xx fail fast.
- Daily lookup counter in Script Properties (`LOOKUPS_yyyyMMdd`) vs `MAX_DAILY_LOOKUPS`; over cap means enrichment is skipped, pipeline continues.
- 5-minute soft time limit stops cleanly (`PARTIAL_TIME_LIMIT`) before the 6-minute hard limit.
- Batched `setValues` writes; try/catch/finally always logs the run and releases the lock.

## Verification funnel mapping
Internal sheets hold PII (`Contact_Name`, `Email`, `Website`, `Lead_ID`). Public `certificates.json` only holds `certificate_id`, `program`, `cohort`, `issue_date`, `verify_url`. The only bridge is a one-way `referral_token` (HMAC-SHA256 of Lead_ID, salt in Script Properties) kept internal. `assertNoPII_()` blocks forbidden keys and email-like values.

## Outreach & Pitch Brief Template (research/copy only; no cold-calling, no commission targets)
| # | Segment / Tier | Angle | Value proposition | Proof point to prepare | Suggested asset |
|---|---|---|---|---|---|
| 1 | MSME/SaaS — `Workflow_Audit` | Find the manual steps | A 60-minute workflow audit that maps repetitive spreadsheet work and proposes 2-3 automations | Before/after of this lead-cleaning pipeline (dedupe + scoring) | One-page audit checklist |
| 2 | College / EdTech — `Partner_Referral` | Skills that show up on a verified certificate | Hands-on automation workshop with publicly verifiable certificates for students | Public verification portal demo (no PII exposed) | Workshop outline + sample certificate page |
| 3 | Training academy — `Workshop_Sponsor` | Co-host a technical session | Joint workshop on Apps Script automation; sponsor gets a mention and learner reach | Syllabus and learning outcomes | Sponsor-friendly session brief |
| 4 | Ecosystem sponsorship | Back an open learning ecosystem | Sponsor visibility across workshops and the verification ecosystem | Cohort size and activity summary | Sponsorship one-pager |
| 5 | Referral partner | Simple, privacy-safe referrals | Partners refer via an opaque referral token; no personal data in public records | Funnel mapping diagram | Referral explainer |

## What was tested
20 synthetic rows via `runTestPipeline()` plus 16 self-test assertions (normalization, domain extraction, company key, team size, org classification, scoring, PII guard).



---

# Week 2 — Automated Outreach Dispatch, Webhook Ingestion & SLA Escalation (`outreach_webhook_engine.gs`)

Extends the Week 1 workbook. Add `outreach_webhook_engine.gs` as a **second file** in the same Apps Script project. All Week 2 names are prefixed `W2` / `w2...`, so nothing collides with `workflow.gs`, and Week 2 does not call any Week 1 function.

## State machine (`Outreach_Status` column on `Clean_Leads`)
```
NEW -> QUEUED -> DISPATCHED -> REPLIED
                            -> ESCALATED -> REPLIED
                            -> BOUNCED   (from DISPATCHED or ESCALATED)
```
Only leads with `Score >= 70` and a tier that has a template (`Workflow_Audit`, `Workshop_Sponsor`, `Partner_Referral`) are queued. `Watchlist` leads are skipped. Invalid transitions are rejected, and a same-state update is a harmless no-op.

## New tabs and columns
| Tab / column | Purpose |
|---|---|
| `Clean_Leads` + `Outreach_Status`, `Status_Updated_At`, `Dispatched_At`, `Dispatch_Mode`, `Last_Event` | Status columns appended to the right; existing Week 1 columns untouched. Blank status is backfilled to `NEW`. |
| `Outreach_Queue` | Rendered subject/body per lead, `Dispatch_Key`, `Queue_Status`, attempts, mode. Dry-run output lands here. |
| `Escalations` | Leads with no response after 48h, plus `Digest_Status`. |
| `Webhook_Log` | One row per webhook call with a safe payload summary. |
| `Run_Logs` | Same tab as Week 1, with `Pipeline` and `Metrics_JSON` columns added. |

## How duplicate sends are prevented (at-most-once)
1. **Deterministic `Dispatch_Key`** = hash of `Lead_ID + Tier`. A key can appear only once in `Outreach_Queue`.
2. **Queue row first, status second.** If a run crashes between the two writes, the next run "reconciles" (moves the lead to `QUEUED`) instead of queueing again.
3. **`SENDING` marker before every live send.** If a run dies mid-send, that row becomes `UNCERTAIN_NEEDS_REVIEW` and is never resent automatically.
4. **`LockService`** around every state change (dispatch, SLA, webhook), so overlapping triggers cannot interleave.
5. **Safe defaults.** `DRY_RUN` is on unless the property is exactly `false`; reserved test domains (`.example`, `.test`, `.invalid`) are blocked in live mode; optional `ALLOWED_RECIPIENT_DOMAINS` allowlist.

## Script properties (Project Settings > Script properties)
| Property | Purpose |
|---|---|
| `DRY_RUN` | `true` (default) logs to `Outreach_Queue`; `false` sends via `MailApp` |
| `WEBHOOK_TOKEN` | Shared secret for `doPost`. If missing, every webhook is rejected (fail closed) |
| `SENDER_NAME`, `ALERT_EMAIL`, `ALLOWED_RECIPIENT_DOMAINS`, `SLA_HOURS` | Optional |

## Webhook contract (`doPost`)
Deploy: **Deploy > New deployment > Web app**, execute as *Me*, access *Anyone*. Apps Script cannot read custom headers, so the token goes in the JSON body (or `?token=`).

| Field | Rule |
|---|---|
| `token` | must match `WEBHOOK_TOKEN` (constant-time compare) |
| `event_id` | 6-64 chars `[A-Za-z0-9_-]`; replays return `DUPLICATE_EVENT` |
| `lead_id` | `L-` + 6-12 alphanumerics |
| `event` | `partner_reply`, `meeting_booked`, or `bounce` |
| `note` | optional string, max 200 chars; emails are redacted in logs |

Response codes: `OK`, `NOOP`, `DUPLICATE_EVENT`, `UNAUTHORIZED`, `NOT_CONFIGURED`, `BAD_JSON`, `BAD_REQUEST`, `PAYLOAD_TOO_LARGE`, `VALIDATION_FAILED`, `NOT_FOUND`, `INVALID_TRANSITION`, `RATE_LIMITED`, `BUSY`, `SERVER_ERROR`. Rate limit: 30 requests/minute. Payload limit: 5000 characters. Logs never contain the token or the raw body.

```bash
curl -L -X POST "<WEB_APP_URL>" -H "Content-Type: application/json" \
  -d '{"token":"<WEBHOOK_TOKEN>","event_id":"evt-100001","lead_id":"<LEAD_ID>","event":"partner_reply","note":"Interested"}'
```
More payloads: see `test_payloads.json`.

## SLA escalation
`checkSlaBreaches()` finds `DISPATCHED` leads with no response after 48h, writes one row per lead to `Escalations` (`ESC-<Lead_ID>`, so never twice), moves them to `ESCALATED`, and sends **one digest** (to `ALERT_EMAIL` in live mode; logged to `Outreach_Queue` in dry-run). Run `installSlaTrigger()` once to schedule it hourly.

## Resilience and quotas
- `MailApp.getRemainingDailyQuota()` is checked before sending; sending stops with a 10-email reserve and a 20-email per-run cap.
- Retry with exponential backoff and jitter (3 attempts); quota/limit errors are not retried.
- 3 failed attempts mark a queue row `FAILED`; the lead stays `QUEUED` and nothing loops.
- Every run writes a `Run_Logs` row (status, counts, duration, mail quota) from a `finally` block.

## Testing
Run `runWeek2Pipeline()` (dry-run only; it refuses to run if `DRY_RUN=false`). It runs 16 unit checks, dispatches twice (second run queues 0), runs the SLA check twice (second run escalates 0), and calls `doPost` with 10 simulated requests covering auth, malformed JSON, validation, unknown lead, invalid transition, valid reply, replay, no-op and terminal state.
