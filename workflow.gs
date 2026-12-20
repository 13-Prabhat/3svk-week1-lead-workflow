/**
 * workflow.gs — B2B Lead Enrichment, Deduplication & Verification Funnel
 * Project : 3SVK Ecosystem Platform — Week 1 (TSK-DCF9295F)
 * Runtime : Google Apps Script (V8). Bind to a Google Sheet or run standalone.
 *
 * WHAT IT DOES
 *   1. Normalizes raw B2B lead rows (whitespace, casing, email, root domain).
 *   2. Dedupes against Leads_Master (email OR domain+company key) and within the batch.
 *   3. Routes good rows -> Clean_Leads, problem rows -> Review_Needed (with a reason).
 *   4. Scores each clean lead 0-100 (deterministic, explainable) and assigns a tier.
 *   5. Protects runs with LockService, retry/backoff, daily quota counter, soft time limit.
 *   6. Documents how partner touchpoints stay decoupled from public certificates.json (no PII).
 *
 * HOW TO RUN
 *   - Run runTestPipeline() once: it creates all tabs, seeds 20 synthetic rows, runs the
 *     pipeline and executes self-tests. Check Run_Logs and the execution log.
 *   - Optional script properties (Project Settings > Script properties). NEVER hardcode:
 *       ENRICH_WEBHOOK_URL  (optional lookup endpoint)   ENRICH_API_KEY (optional)
 *       MAX_DAILY_LOOKUPS   (optional, default 100)      VERIFY_BASE_URL (optional)
 *       REFERRAL_SALT       (auto-generated if missing)
 *
 * DATA POLICY: synthetic / public / anonymized data only. No scraping of gated sites.
 */

// ============================== CONFIG ==============================

const CFG = {
  SHEETS: {
    RAW: 'Raw_Sample_Leads',
    MASTER: 'Leads_Master',
    CLEAN: 'Clean_Leads',
    REVIEW: 'Review_Needed',
    LOGS: 'Run_Logs'
  },
  HEADERS: {
    RAW: ['Company', 'Contact_Name', 'Email', 'Website', 'Org_Type', 'Team_Size', 'Automation_Signals', 'Source', 'Status'],
    MASTER: ['Company', 'Email', 'Domain', 'Company_Key', 'Added_On'],
    CLEAN: ['Lead_ID', 'Company', 'Contact_Name', 'Email', 'Domain', 'Org_Type', 'Team_Size', 'Score', 'Tier', 'Score_Breakdown', 'Source', 'Processed_At'],
    REVIEW: ['Raw_Row', 'Company', 'Contact_Name', 'Email', 'Website', 'Org_Type', 'Team_Size', 'Reason', 'Processed_At'],
    LOGS: ['Timestamp', 'Run_ID', 'Rows_In', 'Clean', 'Review', 'Lookups_Used_Today', 'Status', 'Duration_ms', 'Error']
  },
  FREE_MAIL: ['gmail.com', 'googlemail.com', 'yahoo.com', 'yahoo.in', 'yahoo.co.in', 'outlook.com', 'hotmail.com',
    'live.com', 'rediffmail.com', 'icloud.com', 'proton.me', 'protonmail.com', 'aol.com', 'zoho.com', 'gmx.com'],
  // Second-level labels used with 2-letter country TLDs (co.in, ac.in, co.uk ...)
  SECOND_LEVEL: ['co', 'com', 'org', 'net', 'ac', 'edu', 'gov', 'nic', 'res'],
  COMPANY_STOPWORDS: ['pvt', 'ltd', 'llp', 'inc', 'llc', 'private', 'limited', 'corp', 'co'],
  ACRONYMS: ['ai', 'it', 'hr', 'llp', 'msme', 'saas', 'api', 'crm', 'erp', 'iot', 'ml'],
  AUTOMATION_SIGNALS: ['google sheets', 'spreadsheet', 'excel', 'zapier', 'crm', 'api', 'workflow', 'automation', 'webhook', 'manual'],
  DEFAULT_MAX_DAILY_LOOKUPS: 100,
  RETRY: { MAX_ATTEMPTS: 4, BASE_MS: 500, CAP_MS: 8000 },
  LOCK_WAIT_MS: 30000,
  SOFT_TIME_LIMIT_MS: 5 * 60 * 1000,   // stop cleanly before Apps Script's 6-min hard limit
  DEFAULT_VERIFY_BASE_URL: 'https://3svk-ai-automation.github.io/3svk-ai-automation-certificate-verify/verify.html'
};

// ============================ ENTRY POINTS ============================

/** Sample runner: seeds synthetic data, runs the pipeline, runs self-tests. */
function runTestPipeline() {
  seedSampleData_();
  const summary = runPipeline();
  Logger.log('Pipeline summary: ' + JSON.stringify(summary));
  const tests = runSelfTests_();
  Logger.log('Self-tests: ' + tests.passed + ' passed, ' + tests.failed + ' failed');
  Logger.log('Funnel mapping: ' + JSON.stringify(getVerificationFunnelMapping()));
  return { summary: summary, tests: tests };
}

/** Production entry point (attach to a time-driven trigger if needed). */
function runPipeline() {
  const t0 = Date.now();
  const stats = { run_id: Utilities.getUuid().slice(0, 8), rows_in: 0, clean: 0, review: 0, status: 'OK', error: '' };
  const lock = LockService.getScriptLock();

  if (!lock.tryLock(CFG.LOCK_WAIT_MS)) {
    stats.status = 'LOCK_TIMEOUT';
    stats.error = 'Another run holds the lock; skipped to avoid concurrent-edit collisions.';
    logRun_(stats, Date.now() - t0);
    return stats;
  }

  try {
    const raw = getSheet_(CFG.SHEETS.RAW, CFG.HEADERS.RAW);
    const master = getSheet_(CFG.SHEETS.MASTER, CFG.HEADERS.MASTER);
    const clean = getSheet_(CFG.SHEETS.CLEAN, CFG.HEADERS.CLEAN);
    const review = getSheet_(CFG.SHEETS.REVIEW, CFG.HEADERS.REVIEW);

    const index = buildMasterIndex_(master);
    const values = raw.getDataRange().getValues();
    const rows = values.slice(1);
    const now = nowStamp_();

    const cleanOut = [], reviewOut = [], masterOut = [];
    const statusCol = rows.map(function (r) { return [r[8] || '']; });

    for (let i = 0; i < rows.length; i++) {
      if (isBlankRow_(rows[i]) || rows[i][8]) continue;            // skip empty or already processed (idempotent)
      if (Date.now() - t0 > CFG.SOFT_TIME_LIMIT_MS) { stats.status = 'PARTIAL_TIME_LIMIT'; break; }

      stats.rows_in++;
      const rec = normalizeRecord_(rows[i]);
      const rawRowNumber = i + 2;
      const reason = validateAndDedupe_(rec, index);

      if (reason) {
        reviewOut.push([rawRowNumber, rec.company, rec.contact, rec.email, rec.website, rec.orgTypeRaw, rec.teamSizeRaw, reason, now]);
        statusCol[i][0] = 'REVIEW';
        stats.review++;
        continue;
      }

      if (rec.teamSize === null && rec.domain) {                    // optional enrichment, quota-guarded
        const enriched = enrichTeamSize_(rec.domain);
        if (enriched) rec.teamSize = enriched;
      }

      const scored = scoreLead_(rec);
      const leadId = 'L-' + sha256Hex_(rec.email + '|' + rec.domain + '|' + rec.companyKey).slice(0, 10);

      cleanOut.push([leadId, rec.company, rec.contact, rec.email, rec.domain, rec.orgTypeLabel,
        rec.teamSize === null ? '' : rec.teamSize, scored.score, scored.tier, scored.breakdown, rec.source, now]);
      masterOut.push([rec.company, rec.email, rec.domain, rec.companyKey, now]);
      registerInIndex_(rec, index);
      statusCol[i][0] = 'CLEAN';
      stats.clean++;
    }

    // Batched writes (one call per sheet) keep us far below Sheets service quotas.
    appendRows_(clean, cleanOut);
    appendRows_(review, reviewOut);
    appendRows_(master, masterOut);
    if (rows.length) raw.getRange(2, 9, rows.length, 1).setValues(statusCol);
    SpreadsheetApp.flush();

  } catch (e) {
    stats.status = 'ERROR';
    stats.error = String(e && e.message ? e.message : e);
  } finally {
    try { logRun_(stats, Date.now() - t0); } catch (ignore) { /* logging must never mask the real error */ }
    lock.releaseLock();
  }
  return stats;
}

// ===================== 1. DATA HYGIENE & NORMALIZATION =====================

function normalizeRecord_(row) {
  const company = toTitleCase_(collapseSpaces_(row[0]));
  const contact = toTitleCase_(collapseSpaces_(row[1]));
  const email = normalizeEmail_(row[2]);
  const emailValid = isValidEmail_(email);
  const website = collapseSpaces_(row[3]);
  const emailDomain = emailValid ? email.split('@')[1] : '';
  const isFree = CFG.FREE_MAIL.indexOf(emailDomain) !== -1;

  let domain = '';
  if (emailValid && !isFree) domain = extractRootDomain_(emailDomain);   // company mail wins
  if (!domain && website) domain = extractRootDomain_(website);          // else fall back to website

  const orgTypeRaw = collapseSpaces_(row[4]);
  const orgType = classifyOrgType_(orgTypeRaw);

  return {
    company: company,
    contact: contact,
    email: email,
    emailValid: emailValid,
    isFreeMail: isFree,
    website: website,
    domain: domain,
    companyKey: makeCompanyKey_(company),
    orgTypeRaw: orgTypeRaw,
    orgType: orgType,
    orgTypeLabel: orgType,
    teamSizeRaw: collapseSpaces_(row[5]),
    teamSize: parseTeamSize_(row[5]),
    signals: collapseSpaces_(row[6]).toLowerCase(),
    source: collapseSpaces_(row[7])
  };
}

function collapseSpaces_(v) {
  return String(v === null || v === undefined ? '' : v).replace(/\s+/g, ' ').trim();
}

function toTitleCase_(s) {
  if (!s) return '';
  return s.toLowerCase().split(' ').map(function (w) {
    if (!w) return w;
    if (CFG.ACRONYMS.indexOf(w) !== -1) return w.toUpperCase();
    return w.charAt(0).toUpperCase() + w.slice(1);
  }).join(' ');
}

function normalizeEmail_(v) {
  return String(v === null || v === undefined ? '' : v).replace(/\s+/g, '').toLowerCase();
}

function isValidEmail_(e) {
  if (!e || e.length > 254 || e.indexOf('..') !== -1) return false;
  return /^[a-z0-9._%+\-]+@[a-z0-9\-]+(\.[a-z0-9\-]+)*\.[a-z]{2,}$/.test(e);
}

/** Accepts a URL, bare host, or email domain and returns the registrable root domain. */
function extractRootDomain_(input) {
  let h = String(input || '').toLowerCase().trim();
  if (!h) return '';
  h = h.replace(/^[a-z]+:\/\//, '').replace(/^.*@/, '').split(/[\/?#:]/)[0].replace(/^www\./, '');
  const parts = h.split('.').filter(Boolean);
  if (parts.length < 2) return '';
  const tld = parts[parts.length - 1];
  const sld = parts[parts.length - 2];
  if (tld.length === 2 && CFG.SECOND_LEVEL.indexOf(sld) !== -1 && parts.length >= 3) {
    return parts.slice(-3).join('.');            // acme.co.in, nfce.ac.in
  }
  return parts.slice(-2).join('.');              // acme.com
}

/** "Acme EdTech Pvt. Ltd." -> "acmeedtech" (stable key for matching). */
function makeCompanyKey_(company) {
  const words = String(company || '').toLowerCase().replace(/&/g, ' and ').replace(/[^a-z0-9\s]/g, ' ')
    .split(/\s+/).filter(function (w) { return w && CFG.COMPANY_STOPWORDS.indexOf(w) === -1; });
  return words.join('');
}

/** "10-50" -> 30, "200+" -> 200, "45" -> 45, "" -> null. */
function parseTeamSize_(v) {
  const nums = String(v === null || v === undefined ? '' : v).match(/\d+/g);
  if (!nums) return null;
  if (nums.length >= 2) return Math.round((Number(nums[0]) + Number(nums[1])) / 2);
  return Number(nums[0]);
}

function classifyOrgType_(t) {
  const s = String(t || '').toLowerCase();
  if (/training|workshop|bootcamp|academy/.test(s)) return 'TRAINING_SPONSOR';
  if (/edtech|college|university|institute|school/.test(s)) return 'EDTECH_PARTNER';
  if (/saas|msme|software|startup|agency|small business|retail/.test(s)) return 'MSME_SAAS';
  return 'OTHER';
}

// ===================== 2. DEDUPLICATION & ROUTING =====================

function buildMasterIndex_(masterSheet) {
  const idx = {
    masterEmails: {}, masterDomainKey: {}, masterDomainToKey: {},
    batchEmails: {}, batchDomainKey: {}, batchDomainToKey: {}
  };
  const data = masterSheet.getDataRange().getValues().slice(1);
  data.forEach(function (r) {
    const email = normalizeEmail_(r[1]);
    const domain = String(r[2] || '').toLowerCase();
    const key = String(r[3] || '');
    if (email) idx.masterEmails[email] = true;
    if (domain && key) { idx.masterDomainKey[domain + '|' + key] = true; idx.masterDomainToKey[domain] = key; }
  });
  return idx;
}

function registerInIndex_(rec, idx) {
  idx.batchEmails[rec.email] = true;
  if (rec.domain && rec.companyKey) {
    idx.batchDomainKey[rec.domain + '|' + rec.companyKey] = true;
    idx.batchDomainToKey[rec.domain] = rec.companyKey;
  }
}

/** Returns '' when the record is clean, otherwise a human-readable reason code. */
function validateAndDedupe_(rec, idx) {
  if (!rec.company) return 'INCOMPLETE: company_missing';
  if (!rec.email) return 'INCOMPLETE: email_missing';
  if (!rec.emailValid) return 'INVALID_EMAIL: ' + rec.email;
  if (!rec.domain) return 'FREE_MAIL_NO_DOMAIN: free-mail address and no website to derive a company domain';

  const dk = rec.domain + '|' + rec.companyKey;
  if (idx.masterEmails[rec.email]) return 'DUPLICATE_MASTER: email already in Leads_Master';
  if (idx.masterDomainKey[dk]) return 'DUPLICATE_MASTER: domain + company key already in Leads_Master';
  if (idx.masterDomainToKey[rec.domain] && idx.masterDomainToKey[rec.domain] !== rec.companyKey) {
    return 'CONFLICT: domain ' + rec.domain + ' exists in Leads_Master under a different company';
  }
  if (idx.batchEmails[rec.email]) return 'DUPLICATE_IN_BATCH: email seen earlier in this run';
  if (idx.batchDomainKey[dk]) return 'DUPLICATE_IN_BATCH: domain + company key seen earlier in this run';
  if (idx.batchDomainToKey[rec.domain] && idx.batchDomainToKey[rec.domain] !== rec.companyKey) {
    return 'CONFLICT: domain ' + rec.domain + ' used by a different company earlier in this run';
  }
  return '';
}

// ===================== 3. REVENUE-FIT SCORING (NON-SALES) =====================

/**
 * Score = Org-type fit (max 40) + Team-size signal (max 30) + Automation readiness (max 30).
 * Fully deterministic: same input -> same score. The breakdown string explains every point.
 */
function scoreLead_(rec) {
  const orgPts = { TRAINING_SPONSOR: 40, EDTECH_PARTNER: 35, MSME_SAAS: 30, OTHER: 10 }[rec.orgType] || 10;

  let teamPts = 0;
  const n = rec.teamSize;
  if (n !== null) teamPts = n < 5 ? 5 : n < 20 ? 12 : n < 100 ? 22 : 30;

  let matched = [];
  CFG.AUTOMATION_SIGNALS.forEach(function (kw) {
    // whole-word match so 'api' does not fire inside 'zapier'
    if (new RegExp('\\b' + kw + '\\b').test(rec.signals)) matched.push(kw);
  });
  const sigPts = Math.min(30, matched.length * 8);

  const score = Math.min(100, orgPts + teamPts + sigPts);

  let tier = 'Watchlist';
  if (rec.orgType === 'TRAINING_SPONSOR' && score >= 50) tier = 'Workshop_Sponsor';
  else if (rec.orgType === 'EDTECH_PARTNER' && score >= 50) tier = 'Partner_Referral';
  else if (rec.orgType === 'MSME_SAAS' && score >= 45) tier = 'Workflow_Audit';

  const breakdown = 'org=' + orgPts + ' (' + rec.orgType + '); team=' + teamPts + ' (' + (n === null ? 'unknown' : n) + '); ' +
    'automation=' + sigPts + ' [' + (matched.join(', ') || 'none') + ']';
  return { score: score, tier: tier, breakdown: breakdown };
}

// ===================== 4. RESILIENCE & QUOTA GUARDS =====================

/** Exponential backoff with jitter. fn must throw to signal a retryable failure. */
function withRetry_(fn, label) {
  const c = CFG.RETRY;
  let lastErr;
  for (let attempt = 0; attempt < c.MAX_ATTEMPTS; attempt++) {
    try {
      return fn();
    } catch (e) {
      lastErr = e;
      if (attempt === c.MAX_ATTEMPTS - 1) break;
      const wait = Math.min(c.CAP_MS, c.BASE_MS * Math.pow(2, attempt)) + Math.floor(Math.random() * 250);
      Logger.log('[retry] ' + label + ' attempt ' + (attempt + 1) + ' failed: ' + e.message + ' -> waiting ' + wait + 'ms');
      Utilities.sleep(wait);
    }
  }
  throw lastErr;
}

/** Optional enrichment. Returns a team size or null. Never throws. */
function enrichTeamSize_(domain) {
  const url = getProp_('ENRICH_WEBHOOK_URL');
  if (!url) return null;                                  // enrichment is optional
  if (!reserveLookup_()) return null;                     // daily quota guard: degrade gracefully
  const key = getProp_('ENRICH_API_KEY');
  try {
    const body = withRetry_(function () {
      const res = UrlFetchApp.fetch(url + (url.indexOf('?') === -1 ? '?' : '&') + 'domain=' + encodeURIComponent(domain), {
        method: 'get',
        muteHttpExceptions: true,
        headers: key ? { Authorization: 'Bearer ' + key } : {}
      });
      const code = res.getResponseCode();
      if (code === 429 || code >= 500) throw new Error('RETRYABLE_HTTP_' + code);   // retry these
      if (code >= 400) return null;                                                   // permanent: do not retry
      return JSON.parse(res.getContentText());
    }, 'enrich:' + domain);
    const emp = body ? Number(body.employees) : NaN;
    return isFinite(emp) && emp > 0 ? emp : null;
  } catch (e) {
    Logger.log('[enrich] failed for ' + domain + ': ' + e.message);
    return null;
  }
}

/** Reads secrets/config from Script Properties only (never hardcoded). */
function getProp_(name) {
  return PropertiesService.getScriptProperties().getProperty(name) || '';
}

function todayKey_() {
  return 'LOOKUPS_' + Utilities.formatDate(new Date(), Session.getScriptTimeZone(), 'yyyyMMdd');
}

function getDailyLookups_() {
  return Number(getProp_(todayKey_()) || 0);
}

/** Increments the daily counter if under the cap. Safe because callers hold the script lock. */
function reserveLookup_() {
  const cap = Number(getProp_('MAX_DAILY_LOOKUPS')) || CFG.DEFAULT_MAX_DAILY_LOOKUPS;
  const used = getDailyLookups_();
  if (used >= cap) return false;
  PropertiesService.getScriptProperties().setProperty(todayKey_(), String(used + 1));
  return true;
}

function logRun_(stats, durationMs) {
  const sh = getSheet_(CFG.SHEETS.LOGS, CFG.HEADERS.LOGS);
  sh.appendRow([nowStamp_(), stats.run_id, stats.rows_in, stats.clean, stats.review,
    getDailyLookups_(), stats.status, durationMs, stats.error || '']);
}

// ===================== 5. VERIFICATION FUNNEL MAPPING =====================

/**
 * Documents the separation between INTERNAL partner/lead data (contains PII, lives in Sheets only)
 * and PUBLIC certificate data (certificates.json, contains zero PII).
 */
function getVerificationFunnelMapping() {
  return {
    internal_sheet_fields_pii: ['Contact_Name', 'Email', 'Website', 'Lead_ID'],
    public_certificates_json_fields: ['certificate_id', 'program', 'cohort', 'issue_date', 'verify_url'],
    bridge: 'referral_token = first 12 hex of HMAC-SHA256(REFERRAL_SALT, Lead_ID). One-way; stays on the internal side only.',
    rules: [
      'No Email, Contact_Name, Website or Lead_ID is ever written to certificates.json.',
      'Partner/referral touchpoints are tracked by referral_token in an internal sheet, never in the public file.',
      'Public verification resolves certificate_id -> program/cohort/date only.',
      'assertNoPII_() blocks any public record containing email-like values or forbidden keys.'
    ]
  };
}

function buildReferralToken_(leadId) {
  let salt = getProp_('REFERRAL_SALT');
  if (!salt) {                                            // auto-provision once; secret lives in Script Properties
    salt = Utilities.getUuid() + Utilities.getUuid();
    PropertiesService.getScriptProperties().setProperty('REFERRAL_SALT', salt);
  }
  const sig = Utilities.computeHmacSha256Signature(leadId, salt);
  return toHex_(sig).slice(0, 12);
}

/** Builds a public-safe certificate record. Throws if anything PII-like slips in. */
function buildPublicCertificateRecord_(certId, program, cohort, issueDate) {
  const base = getProp_('VERIFY_BASE_URL') || CFG.DEFAULT_VERIFY_BASE_URL;
  const rec = {
    certificate_id: String(certId),
    program: String(program),
    cohort: String(cohort),
    issue_date: String(issueDate),
    verify_url: base + '?id=' + encodeURIComponent(certId)
  };
  assertNoPII_(rec);
  return rec;
}

function assertNoPII_(obj) {
  const forbidden = ['email', 'contact', 'contact_name', 'phone', 'name', 'lead_id', 'website'];
  Object.keys(obj).forEach(function (k) {
    if (forbidden.indexOf(k.toLowerCase()) !== -1) throw new Error('PII key blocked in public record: ' + k);
    if (/[^\s@]+@[^\s@]+\.[^\s@]+/.test(String(obj[k]))) throw new Error('Email-like value blocked in field: ' + k);
  });
  return true;
}

// ============================ SHEET HELPERS ============================

function getSheet_(name, headers) {
  const ss = SpreadsheetApp.getActiveSpreadsheet() || SpreadsheetApp.openById(getProp_('SHEET_ID'));
  let sh = ss.getSheetByName(name);
  if (!sh) sh = ss.insertSheet(name);
  if (sh.getLastRow() === 0) {
    sh.getRange(1, 1, 1, headers.length).setValues([headers]).setFontWeight('bold');
    sh.setFrozenRows(1);
  }
  return sh;
}

function appendRows_(sheet, rows) {
  if (!rows.length) return;
  sheet.getRange(sheet.getLastRow() + 1, 1, rows.length, rows[0].length).setValues(rows);
}

function isBlankRow_(r) {
  return r.every(function (c) { return String(c === null || c === undefined ? '' : c).trim() === ''; });
}

function nowStamp_() {
  return Utilities.formatDate(new Date(), Session.getScriptTimeZone(), 'yyyy-MM-dd HH:mm:ss');
}

function toHex_(bytes) {
  return bytes.map(function (b) { return ('0' + (b & 0xff).toString(16)).slice(-2); }).join('');
}

function sha256Hex_(s) {
  return toHex_(Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, s, Utilities.Charset.UTF_8));
}

// ============================ TEST SUPPORT ============================

/** Resets working tabs and loads 20 synthetic rows covering the edge cases. Logs tab is kept. */
function seedSampleData_() {
  [CFG.SHEETS.RAW, CFG.SHEETS.MASTER, CFG.SHEETS.CLEAN, CFG.SHEETS.REVIEW].forEach(function (name) {
    const key = Object.keys(CFG.SHEETS).filter(function (k) { return CFG.SHEETS[k] === name; })[0];
    const sh = getSheet_(name, CFG.HEADERS[key]);
    if (sh.getLastRow() > 1) sh.getRange(2, 1, sh.getLastRow() - 1, sh.getLastColumn()).clearContent();
  });

  const master = getSheet_(CFG.SHEETS.MASTER, CFG.HEADERS.MASTER);
  appendRows_(master, [
    ['Helix Robotics', 'founder@helix.example', 'helix.example', 'helixrobotics', '2026-12-01 10:00:00'],
    ['Lumenlearn', 'lumen@lumenlearn.example', 'lumenlearn.example', 'lumenlearn', '2026-12-02 10:00:00']
  ]);

  // All domains use the reserved .example TLD (RFC 2606): they can never resolve to a real site.
  const S = 'Synthetic';
  const rows = [
    ['  acme  edtech PVT ltd ', 'riya SHARMA', ' Riya.Sharma@AcmeEdtech.example ', 'https://www.acmeedtech.example/about', 'EdTech', '45', 'uses google sheets and zapier for onboarding', S, ''],
    ['Northfield College of Engineering', 'dr. anil mehta', 'anil.mehta@nfce.example', 'nfce.example', 'College partner', '250', 'manual attendance spreadsheets; wants workflow automation', S, ''],
    ['BrightPath Training Academy', 'Sana Iqbal', 'sana@brightpathacademy.example', 'www.brightpathacademy.example', 'Training / Workshop sponsor', '30', 'crm, email automation, api', S, ''],
    ['CloudNimbus SaaS', 'Vikram Rao', 'vikram@cloudnimbus.example', 'https://cloudnimbus.example', 'SaaS', '120', 'api, zapier, crm, workflow', S, ''],
    ['TinyMart MSME', 'Pooja Nair', 'synthetic.lead01@gmail.com', '', 'MSME', '6', 'manual excel', S, ''],
    ['Greenleaf Agro MSME', 'Karan Patel', 'karan@greenleafagro.example', 'greenleafagro.example', 'MSME', '12', 'spreadsheet', S, ''],
    ['Acme Edtech Private Limited', 'Riya Sharma', 'riya.sharma@acmeedtech.example', '', 'EdTech', '45', '', S, ''],
    ['SkillForge Workshops', 'Dev Anand', 'dev.anand@skillforge', 'skillforge.example', 'Workshop sponsor', '18', '', S, ''],
    ['', 'Meera Iyer', 'meera@orbitlabs.example', 'orbitlabs.example', 'SaaS', '15', 'api', S, ''],
    ['Helix Foods', 'Tara Menon', 'tara@helix.example', 'helix.example', 'MSME', '25', '', S, ''],
    ['HELIX ROBOTICS PVT LTD', 'Arun Das', 'arun@helix.example', 'helix.example', 'MSME', '60', 'api', S, ''],
    ['LumenLearn', 'Isha Roy', 'Lumen@LumenLearn.example', '', 'EdTech', '35', 'workflow', S, ''],
    ['Solo Automation Studio', 'Rahul Jain', 'synthetic.lead02@outlook.com', 'https://soloauto.example', 'SaaS', '3', 'zapier, api', S, ''],
    ['Kestrel Skills Pvt Ltd', 'Nidhi Rao', 'nidhi@mail.kestrelskills.example', '', 'Training', '80', 'crm', S, ''],
    ['Pixel Pe EdTech', 'Aman Gupta', 'aman@pixelpe.example', 'pixelpe.example', 'EdTech', '10-50', 'google sheets', S, ''],
    ['Zenith Consulting', 'Lina Dsouza', 'lina@zenithconsulting.example', 'zenithconsulting.example', 'Consulting', '200+', '', S, ''],
    ['DataBridge Analytics', 'Omar Sheikh', 'omar@databridge.example', 'databridge.example', 'SaaS', '', 'api, workflow, crm', S, ''],
    ['Horizon Institute of Technology', 'Prof. Leela Menon', 'leela@hit.example', 'hit.example', 'University', '500', 'manual, spreadsheet', S, ''],
    ['  SPARK   workshops  llp ', 'kabir  SINGH', 'kabir@sparkworkshops.example', 'sparkworkshops.example', 'Bootcamp / workshop', '22', 'email automation', S, ''],
    ['BlueOcean Retail MSME', 'Anita Verma', 'anita@blueoceanretail.example', 'blueoceanretail.example', 'Small business', '9', 'excel, manual, zapier', S, '']
  ];
  appendRows_(getSheet_(CFG.SHEETS.RAW, CFG.HEADERS.RAW), rows);
  SpreadsheetApp.flush();
}

/** Minimal assertion harness so reviewers can see the helpers are verified. */
function runSelfTests_() {
  let passed = 0, failed = 0;
  function eq(name, actual, expected) {
    if (actual === expected) { passed++; } else { failed++; Logger.log('FAIL ' + name + ': got ' + actual + ', expected ' + expected); }
  }
  eq('email normalize', normalizeEmail_(' A.B@Corp.COM '), 'a.b@corp.com');
  eq('email invalid', isValidEmail_('dev@skillforge'), false);
  eq('email valid', isValidEmail_('x@y.co.in'), true);
  eq('domain url', extractRootDomain_('https://www.acme.com/about?x=1'), 'acme.com');
  eq('domain co.in', extractRootDomain_('mail.acme.co.in'), 'acme.co.in');
  eq('domain ac.in', extractRootDomain_('anil@nfce.ac.in'), 'nfce.ac.in');
  eq('company key', makeCompanyKey_('Acme EdTech Pvt. Ltd.'), 'acmeedtech');
  eq('title case', toTitleCase_('riya SHARMA'), 'Riya Sharma');
  eq('team range', parseTeamSize_('10-50'), 30);
  eq('team plus', parseTeamSize_('200+'), 200);
  eq('team blank', parseTeamSize_(''), null);
  eq('org training', classifyOrgType_('Bootcamp / workshop'), 'TRAINING_SPONSOR');
  eq('org edtech', classifyOrgType_('University'), 'EDTECH_PARTNER');
  const s = scoreLead_({ orgType: 'EDTECH_PARTNER', teamSize: 45, signals: 'google sheets zapier' });
  eq('score value', s.score, 35 + 22 + 16);
  eq('score tier', s.tier, 'Partner_Referral');
  let blocked = false;
  try { assertNoPII_({ certificate_id: 'C1', note: 'a@b.com' }); } catch (e) { blocked = true; }
  eq('pii blocked', blocked, true);
  return { passed: passed, failed: failed };
}
