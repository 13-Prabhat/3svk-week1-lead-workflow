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
