/**
 * outreach_webhook_engine.gs — Automated Outreach Dispatch, Webhook Ingestion & SLA Escalation
 * Project : 3SVK Ecosystem Platform — Week 2 (TSK-FACFFF7F)
 * Runtime : Google Apps Script (V8). Add as a SECOND file in the same project as Week 1 workflow.gs.
 *           All names here are prefixed (W2 / w2...) so they never collide with Week 1 code,
 *           and this file does not call any Week 1 function.
 *
 * STATE MACHINE (column Outreach_Status on Clean_Leads)
 *   NEW -> QUEUED -> DISPATCHED -> REPLIED
 *                               -> ESCALATED -> REPLIED
 *                               -> BOUNCED (from DISPATCHED / ESCALATED)
 *
 * NO-DOUBLE-SEND DESIGN (outreach is at-most-once)
 *   1. Each lead+tier gets a deterministic Dispatch_Key. A key can exist only once in Outreach_Queue.
 *   2. A lead is only picked when its status is NEW; the queue row is written BEFORE the status moves
 *      to QUEUED, and a rerun after a crash "reconciles" instead of queueing again.
 *   3. Before a live send the queue row is set to SENDING. If a run dies mid-send, the row is never
 *      resent automatically: it becomes UNCERTAIN_NEEDS_REVIEW for a human to check.
 *   4. All state changes happen inside LockService, so two triggers/webhooks cannot interleave.
 *
 * SAFETY DEFAULTS
 *   - DRY_RUN is ON unless the Script Property DRY_RUN is exactly "false".
 *   - Live mode refuses reserved test domains (.example/.test/.invalid) and, if
 *     ALLOWED_RECIPIENT_DOMAINS is set, anything outside that list.
 *   - Synthetic data only. Never point this at real external addresses while testing.
 *
 * SCRIPT PROPERTIES (Project Settings > Script properties; never hardcode secrets)
 *   DRY_RUN                  "true" (default) | "false"
 *   WEBHOOK_TOKEN            shared secret for doPost (required; missing = all webhooks rejected)
 *   SENDER_NAME              optional, default "3SVK Ecosystem Team"
 *   ALERT_EMAIL              optional, where the single SLA digest is sent in live mode
 *   ALLOWED_RECIPIENT_DOMAINS optional, comma list, e.g. "mycollege.edu"
 *   SLA_HOURS                optional, default 48
 *
 * HOW TO RUN
 *   runWeek2Pipeline()   sample runner (dry-run only): seeds, dispatches twice, SLA check twice, webhook tests
 *   dispatchOutreach()   production dispatch (attach a time trigger if wanted)
 *   checkSlaBreaches()   production SLA check (installSlaTrigger() schedules it hourly)
 *   doPost(e)            web app endpoint (Deploy > New deployment > Web app)
 */

// ============================== CONFIG ==============================

const W2 = {
  SHEETS: { CLEAN: 'Clean_Leads', QUEUE: 'Outreach_Queue', ESC: 'Escalations', WEBHOOK: 'Webhook_Log', LOGS: 'Run_Logs' },
  LEAD_BASE_HEADERS: ['Lead_ID', 'Company', 'Contact_Name', 'Email', 'Domain', 'Org_Type', 'Team_Size', 'Score', 'Tier',
    'Score_Breakdown', 'Source', 'Processed_At'],
  LEAD_ADDED_HEADERS: ['Outreach_Status', 'Status_Updated_At', 'Dispatched_At', 'Dispatch_Mode', 'Last_Event'],
  QUEUE_HEADERS: ['Queue_ID', 'Dispatch_Key', 'Lead_ID', 'Tier', 'To_Email', 'Subject', 'Body', 'Queue_Status',
    'Attempts', 'Mode', 'Created_At', 'Updated_At', 'Error'],
  ESC_HEADERS: ['Escalation_ID', 'Lead_ID', 'Company', 'Tier', 'Dispatched_At', 'Hours_Waiting', 'Escalated_At',
    'Digest_Status', 'Digest_Sent_At'],
  WEBHOOK_HEADERS: ['Received_At', 'Event_ID', 'Lead_ID', 'Event', 'Result', 'Code', 'Payload_Summary'],
  LOG_HEADERS: ['Timestamp', 'Run_ID', 'Rows_In', 'Clean', 'Review', 'Lookups_Used_Today', 'Status', 'Duration_ms', 'Error',
    'Pipeline', 'Metrics_JSON'],
  DATE_COLUMNS: {
    Clean_Leads: ['Status_Updated_At', 'Dispatched_At'],
    Outreach_Queue: ['Created_At', 'Updated_At'],
    Escalations: ['Dispatched_At', 'Escalated_At', 'Digest_Sent_At'],
    Webhook_Log: ['Received_At']
  },

  MIN_SCORE: 70,
  SLA_HOURS_DEFAULT: 48,
  MAX_SENDS_PER_RUN: 20,
  MAIL_QUOTA_RESERVE: 10,
  MAX_SEND_ATTEMPTS: 3,
  SENDING_STALE_MS: 10 * 60 * 1000,
  SOFT_TIME_LIMIT_MS: 5 * 60 * 1000,
  RETRY: { MAX_ATTEMPTS: 3, BASE_MS: 500, CAP_MS: 6000 },
  LOCK_WAIT_MS: 30000,
  WEBHOOK_LOCK_WAIT_MS: 10000,
  WEBHOOK_MAX_CHARS: 5000,
  WEBHOOK_RATE_PER_MIN: 30,

  // Allowed transitions. Same-state updates are treated as harmless no-ops (idempotent).
  TRANSITIONS: {
    NEW: ['QUEUED'],
    QUEUED: ['DISPATCHED'],
    DISPATCHED: ['REPLIED', 'ESCALATED', 'BOUNCED'],
    ESCALATED: ['REPLIED', 'BOUNCED'],
    REPLIED: [],
    BOUNCED: []
  },
  EVENT_TO_STATUS: { partner_reply: 'REPLIED', meeting_booked: 'REPLIED', bounce: 'BOUNCED' },

  // The 3 tier templates from Week 1's pitch brief. {{placeholders}} are filled from partner metadata.
  TEMPLATES: {
    Workflow_Audit: {
      subject: 'Idea: a 60-minute workflow audit for {{company}}',
      body: [
        'Hi {{first_name}},',
        '',
        'I am {{sender_name}} from the 3SVK Ecosystem Platform. We run a short workflow audit that maps repetitive',
        'spreadsheet and manual steps and proposes 2-3 practical automations.',
        '',
        'Would a 60-minute walkthrough for {{company}} ({{domain}}) be useful?',
        '',
        'If this is not relevant, reply "no thanks" and I will not follow up.',
        '',
        'Thanks,',
        '{{sender_name}}'
      ].join('\n')
    },
    Workshop_Sponsor: {
      subject: 'Co-host a technical automation workshop with {{company}}?',
      body: [
        'Hi {{first_name}},',
        '',
        'I am {{sender_name}} from the 3SVK Ecosystem Platform. We are planning hands-on workshops on Apps Script',
        'automation and are looking for partners such as {{company}} to co-host or sponsor a session.',
        'Sponsors get a mention and reach to our learner community.',
        '',
        'Open to a short chat about whether this fits?',
        '',
        'If this is not relevant, reply "no thanks" and I will not follow up.',
        '',
        'Thanks,',
        '{{sender_name}}'
      ].join('\n')
    },
    Partner_Referral: {
      subject: 'Verified certificates for {{company}} learners',
      body: [
        'Hi {{first_name}},',
        '',
        'I am {{sender_name}} from the 3SVK Ecosystem Platform. Our automation workshops come with publicly',
        'verifiable certificates, and referral partners like {{company}} can send learners our way through a',
        'privacy-safe referral link (no personal data appears in public records).',
        '',
        'Would you like a short overview?',
        '',
        'If this is not relevant, reply "no thanks" and I will not follow up.',
        '',
        'Thanks,',
        '{{sender_name}}'
      ].join('\n')
    }
  }
};

// ============================ ENTRY POINTS ============================

/** Sample runner. Dry-run only. Demonstrates idempotency, SLA escalation and doPost validation. */
function runWeek2Pipeline() {
  if (!w2IsDryRun_()) {
    throw new Error('runWeek2Pipeline() is a test runner and refuses to run while DRY_RUN is false.');
  }
  w2EnsureTestToken_();
  const out = { units: w2RunUnitTests_() };

  w2WithLock_(W2.LOCK_WAIT_MS, function () {
    w2EnsureSchema_();
    out.seeded_leads = w2SeedLeadsIfNeeded_();
  });

  out.dispatch_run1 = w2Brief_(dispatchOutreach());
  out.dispatch_run2 = w2Brief_(dispatchOutreach());       // must queue 0: proves no duplicates on rerun

  let demoLeadId = '';
  w2WithLock_(W2.LOCK_WAIT_MS, function () { demoLeadId = w2SeedSlaDemo_(); });
  out.sla_run1 = w2Brief_(checkSlaBreaches());            // escalates the 72h-old simulated lead
  out.sla_run2 = w2Brief_(checkSlaBreaches());            // must escalate 0: proves no duplicate escalations

  out.webhook_tests = w2RunWebhookTests_(demoLeadId);
  Logger.log('Week 2 summary: ' + JSON.stringify(out));
  return out;
}

/** Phase 1: queue NEW high-score leads. Phase 2: send (live mode only). Safe to rerun any time. */
function dispatchOutreach() {
  return w2RunGuarded_('dispatch', w2DispatchBody_);
}

/** Flags DISPATCHED leads with no response after SLA_HOURS and sends ONE digest. */
function checkSlaBreaches() {
  return w2RunGuarded_('sla', w2SlaBody_);
}

/** Creates the hourly time-driven trigger for checkSlaBreaches() once. */
function installSlaTrigger() {
  const exists = ScriptApp.getProjectTriggers().some(function (t) { return t.getHandlerFunction() === 'checkSlaBreaches'; });
  if (exists) return 'EXISTS';
  ScriptApp.newTrigger('checkSlaBreaches').timeBased().everyHours(1).create();
  return 'CREATED';
}

/** Health check only. Returns no data. */
function doGet() {
  return w2Json_({ ok: true, service: '3svk-outreach-webhook', method: 'POST JSON to this URL' });
}

// ===================== 1. OUTREACH STATE MACHINE + 2. TEMPLATES =====================

function w2DispatchBody_(stats) {
  const dry = w2IsDryRun_();
  stats.metrics.mode = dry ? 'DRY_RUN' : 'LIVE';
  stats.metrics.mail_quota_remaining = w2MailQuota_();
  stats.metrics.queued_new = 0;
  stats.metrics.reconciled = 0;
  stats.metrics.no_template = 0;

  const leadSheet = w2Sheet_(W2.SHEETS.CLEAN, W2.LEAD_BASE_HEADERS.concat(W2.LEAD_ADDED_HEADERS));
  const queueSheet = w2Sheet_(W2.SHEETS.QUEUE, W2.QUEUE_HEADERS);
  const leads = w2ReadTable_(leadSheet);
  const queue = w2ReadTable_(queueSheet);

  const keys = {};
  queue.rows.forEach(function (q) { if (q.Dispatch_Key) keys[q.Dispatch_Key] = true; });

  const sender = w2Prop_('SENDER_NAME') || '3SVK Ecosystem Team';
  const now = new Date();
  const newQueueRows = [];
  const leadUpdates = [];

  // ---- Phase 1: NEW + Score >= 70  ->  rendered queue row, lead becomes QUEUED
  leads.rows.forEach(function (lead) {
    if (!lead.Lead_ID || lead.Outreach_Status !== 'NEW') return;
    if (Number(lead.Score) < W2.MIN_SCORE) return;
    stats.candidates++;

    const key = w2DispatchKey_(lead.Lead_ID, lead.Tier);
    if (keys[key]) {                                         // queue row exists but status never advanced (crash recovery)
      leadUpdates.push({ row: lead._row, set: { Outreach_Status: 'QUEUED', Status_Updated_At: now } });
      stats.metrics.reconciled++;
      return;
    }
    if (!W2.TEMPLATES[lead.Tier]) { stats.metrics.no_template++; stats.skipped++; return; }
    if (!w2IsValidEmail_(String(lead.Email || ''))) { stats.skipped++; stats.errors.push(lead.Lead_ID + ': invalid email'); return; }

    let msg;
    try {
      msg = w2Render_(lead.Tier, {
        first_name: w2FirstName_(lead.Contact_Name),
        company: lead.Company,
        domain: lead.Domain,
        sender_name: sender
      });
    } catch (e) {
      stats.skipped++;
      stats.errors.push(lead.Lead_ID + ': ' + e.message);
      return;
    }

    keys[key] = true;
    newQueueRows.push({
      Queue_ID: 'Q-' + key.slice(2, 12), Dispatch_Key: key, Lead_ID: lead.Lead_ID, Tier: lead.Tier,
      To_Email: lead.Email, Subject: msg.subject, Body: msg.body,
      Queue_Status: dry ? 'DRY_RUN_RENDERED' : 'READY', Attempts: 0, Mode: dry ? 'DRY_RUN' : 'LIVE',
      Created_At: now, Updated_At: now, Error: ''
    });
    leadUpdates.push({ row: lead._row, set: { Outreach_Status: 'QUEUED', Status_Updated_At: now } });
    stats.metrics.queued_new++;
  });

  // Order matters: queue rows first, lead status second. A crash in between is repaired by the reconcile branch above.
  w2AppendRows_(queueSheet, newQueueRows);
  leadUpdates.forEach(function (u) { w2SetCells_(leadSheet, leads, u.row, u.set); });
  stats.ok += leadUpdates.length;

  // ---- Phase 2: live sending only
  if (dry) { stats.metrics.phase2 = 'skipped (DRY_RUN)'; return; }
  w2SendPhase_(stats, leadSheet, queueSheet);
}

function w2SendPhase_(stats, leadSheet, queueSheet) {
  const t0 = Date.now();
  const leads = w2ReadTable_(leadSheet);
  const queue = w2ReadTable_(queueSheet);
  const leadById = {};
  leads.rows.forEach(function (l) { if (l.Lead_ID) leadById[l.Lead_ID] = l; });

  // Recover from a run that died mid-send: never resend automatically.
  queue.rows.forEach(function (q) {
    if (q.Queue_Status === 'SENDING' && Date.now() - w2ToDate_(q.Updated_At).getTime() > W2.SENDING_STALE_MS) {
      w2SetCells_(queueSheet, queue, q._row, { Queue_Status: 'UNCERTAIN_NEEDS_REVIEW', Updated_At: new Date(),
        Error: 'Run ended while sending; verify in Sent mail before any manual resend.' });
      stats.metrics.uncertain = (stats.metrics.uncertain || 0) + 1;
    }
  });

  const quota = w2MailQuota_();
  let budget = Math.min(W2.MAX_SENDS_PER_RUN, quota - W2.MAIL_QUOTA_RESERVE);
  if (budget <= 0) { stats.metrics.quota_guard = 'STOPPED: remaining quota ' + quota; return; }

  const pending = queue.rows.filter(function (q) {
    return q.Lead_ID !== 'DIGEST' && (q.Queue_Status === 'READY' || q.Queue_Status === 'DRY_RUN_RENDERED') &&
      Number(q.Attempts) < W2.MAX_SEND_ATTEMPTS && leadById[q.Lead_ID] && leadById[q.Lead_ID].Outreach_Status === 'QUEUED';
  });
  stats.metrics.send_candidates = pending.length;

  for (let i = 0; i < pending.length; i++) {
    if (budget <= 0) { stats.metrics.quota_guard = 'PER_RUN_CAP_OR_QUOTA_RESERVE'; break; }
    if (Date.now() - t0 > W2.SOFT_TIME_LIMIT_MS) { stats.status = 'PARTIAL_TIME_LIMIT'; break; }
    const q = pending[i];
    const lead = leadById[q.Lead_ID];

    const blocked = w2RecipientBlocked_(q.To_Email);
    if (blocked) {
      w2SetCells_(queueSheet, queue, q._row, { Queue_Status: 'BLOCKED_RECIPIENT', Updated_At: new Date(), Error: blocked });
      stats.skipped++;
      continue;
    }

    // Mark SENDING first (flush) so a crash can never lead to a second send.
    w2SetCells_(queueSheet, queue, q._row, { Queue_Status: 'SENDING', Mode: 'LIVE', Attempts: Number(q.Attempts) + 1, Updated_At: new Date() });
    SpreadsheetApp.flush();

    try {
      w2WithRetry_(function () {
        MailApp.sendEmail({ to: q.To_Email, subject: q.Subject, body: q.Body, name: w2Prop_('SENDER_NAME') || '3SVK Ecosystem Team' });
      }, 'send ' + q.Queue_ID, w2IsRetryableMailError_);
      const sentAt = new Date();
      w2SetCells_(queueSheet, queue, q._row, { Queue_Status: 'SENT', Updated_At: sentAt, Error: '' });
      w2SetCells_(leadSheet, leads, lead._row, { Outreach_Status: 'DISPATCHED', Status_Updated_At: sentAt, Dispatched_At: sentAt, Dispatch_Mode: 'LIVE' });
      stats.ok++;
      budget--;
    } catch (e) {
      const attempts = Number(q.Attempts) + 1;
      w2SetCells_(queueSheet, queue, q._row, {
        Queue_Status: attempts >= W2.MAX_SEND_ATTEMPTS ? 'FAILED' : 'READY',
        Updated_At: new Date(), Error: String(e.message || e).slice(0, 200)
      });
      stats.skipped++;
      stats.errors.push(q.Queue_ID + ': ' + String(e.message || e).slice(0, 80));
      if (/quota|too many|limit/i.test(String(e.message))) { stats.metrics.quota_guard = 'MAIL_SERVICE_LIMIT'; break; }
    }
  }
}

/** Fills {{placeholders}}. Throws if any placeholder is left unresolved or the tier has no template. */
function w2Render_(tier, vars) {
  const tpl = W2.TEMPLATES[tier];
  if (!tpl) throw new Error('NO_TEMPLATE_FOR_TIER: ' + tier);
  const missing = [];
  function fill(text, isHeader) {
    return text.replace(/\{\{(\w+)\}\}/g, function (m, name) {
      let v = vars[name];
      if (v === undefined || v === null || String(v).trim() === '') { missing.push(name); return m; }
      v = String(v).replace(/[\r\n]+/g, ' ').trim();          // strip newlines: blocks header injection
      return v;
    });
  }
  const subject = fill(tpl.subject, true);
  const body = fill(tpl.body, false);
  if (missing.length) throw new Error('UNRESOLVED_PLACEHOLDER: ' + missing.join(','));
  return { subject: subject, body: body };
}

function w2FirstName_(full) {
  const t = String(full || '').trim().split(/\s+/)[0];
  return t ? t.charAt(0).toUpperCase() + t.slice(1).toLowerCase() : 'there';
}

function w2DispatchKey_(leadId, tier) {
  return 'K-' + w2Sha256Hex_(leadId + '|' + tier + '|outreach-v1').slice(0, 16);
}

/** Returns '' when the recipient is allowed, otherwise the reason it is blocked (live mode only). */
function w2RecipientBlocked_(email) {
  const domain = String(email || '').toLowerCase().split('@')[1] || '';
  if (!domain) return 'NO_DOMAIN';
  if (/\.(example|test|invalid|localhost)$/.test(domain) || /^example\.(com|org|net)$/.test(domain)) {
    return 'RESERVED_TEST_DOMAIN: ' + domain;
  }
  const allow = w2Prop_('ALLOWED_RECIPIENT_DOMAINS');
  if (allow) {
    const list = allow.toLowerCase().split(',').map(function (s) { return s.trim(); }).filter(String);
    if (list.indexOf(domain) === -1) return 'NOT_IN_ALLOWLIST: ' + domain;
  }
  return '';
}

// ===================== 3. WEBHOOK INGESTION (doPost) =====================

/**
 * Accepts JSON: { "token": "...", "event_id": "evt-123456", "lead_id": "L-ab12cd34ef",
 *                 "event": "partner_reply" | "meeting_booked" | "bounce", "note": "optional" }
 * Apps Script web apps cannot read custom headers, so the shared token travels in the body (or ?token=).
 * Responses are always JSON. Rejections never echo internals back to the caller.
 */
function doPost(e) {
  let lock = null;
  let locked = false;
  try {
    if (w2RateLimited_()) return w2Json_({ ok: false, code: 'RATE_LIMITED', retry: true });

    const raw = e && e.postData && e.postData.contents ? String(e.postData.contents) : '';
    if (!raw) return w2WebhookReject_('BAD_REQUEST', { chars: 0 });
    if (raw.length > W2.WEBHOOK_MAX_CHARS) return w2WebhookReject_('PAYLOAD_TOO_LARGE', { chars: raw.length });

    let body;
    try { body = JSON.parse(raw); } catch (err) { return w2WebhookReject_('BAD_JSON', { chars: raw.length }); }
    if (!body || typeof body !== 'object' || Array.isArray(body)) return w2WebhookReject_('BAD_REQUEST', { chars: raw.length });

    const expected = w2Prop_('WEBHOOK_TOKEN');
    if (!expected) return w2WebhookReject_('NOT_CONFIGURED', w2PayloadSummary_(body, raw));   // fail closed
    const supplied = String(body.token || (e.parameter && e.parameter.token) || '');
    if (!supplied || !w2SafeEqual_(supplied, expected)) return w2WebhookReject_('UNAUTHORIZED', w2PayloadSummary_(body, raw));

    const bad = [];
    if (!/^[A-Za-z0-9_\-]{6,64}$/.test(String(body.event_id || ''))) bad.push('event_id');
    if (!/^L-[A-Za-z0-9]{6,12}$/.test(String(body.lead_id || ''))) bad.push('lead_id');
    if (!W2.EVENT_TO_STATUS[String(body.event || '')]) bad.push('event');
    if (body.note !== undefined && (typeof body.note !== 'string' || body.note.length > 200)) bad.push('note');
    if (bad.length) {
      w2LogWebhook_(body.event_id, body.lead_id, body.event, 'REJECTED', 'VALIDATION_FAILED', w2PayloadSummary_(body, raw));
      return w2Json_({ ok: false, code: 'VALIDATION_FAILED', fields: bad });
    }

    lock = LockService.getScriptLock();
    locked = lock.tryLock(W2.WEBHOOK_LOCK_WAIT_MS);
    if (!locked) return w2Json_({ ok: false, code: 'BUSY', retry: true });   // caller should retry later

    w2EnsureSchema_();
    const summary = w2PayloadSummary_(body, raw);

    if (w2EventAlreadyApplied_(body.event_id)) {                              // replay of a delivered callback
      w2LogWebhook_(body.event_id, body.lead_id, body.event, 'DUPLICATE', 'DUPLICATE_EVENT', summary);
      return w2Json_({ ok: true, duplicate: true, code: 'DUPLICATE_EVENT' });
    }

    const leadSheet = w2Sheet_(W2.SHEETS.CLEAN, W2.LEAD_BASE_HEADERS.concat(W2.LEAD_ADDED_HEADERS));
    const leads = w2ReadTable_(leadSheet);
    const lead = leads.rows.filter(function (r) { return r.Lead_ID === body.lead_id; })[0];
    if (!lead) {
      w2LogWebhook_(body.event_id, body.lead_id, body.event, 'REJECTED', 'NOT_FOUND', summary);
      return w2Json_({ ok: false, code: 'NOT_FOUND' });
    }

    const target = W2.EVENT_TO_STATUS[body.event];
    const current = lead.Outreach_Status || 'NEW';
    const now = new Date();

    if (current === target) {                                                  // same state: record the event, change nothing else
      w2SetCells_(leadSheet, leads, lead._row, { Last_Event: body.event });
      w2LogWebhook_(body.event_id, body.lead_id, body.event, 'NOOP', 'NOOP', summary);
      return w2Json_({ ok: true, code: 'NOOP', status: current });
    }
    if (!w2CanTransition_(current, target)) {
      w2LogWebhook_(body.event_id, body.lead_id, body.event, 'REJECTED', 'INVALID_TRANSITION', summary);
      return w2Json_({ ok: false, code: 'INVALID_TRANSITION', from: current, to: target });
    }

    w2SetCells_(leadSheet, leads, lead._row, { Outreach_Status: target, Status_Updated_At: now, Last_Event: body.event });
    w2LogWebhook_(body.event_id, body.lead_id, body.event, 'APPLIED', 'OK', summary);
    return w2Json_({ ok: true, code: 'OK', status: target });

  } catch (err) {
    try { w2LogWebhook_('-', '-', '-', 'ERROR', 'SERVER_ERROR', { error: String(err && err.message ? err.message : err).slice(0, 120) }); } catch (ignore) { /* never mask */ }
    return w2Json_({ ok: false, code: 'SERVER_ERROR', retry: true });
  } finally {
    if (locked) lock.releaseLock();
  }
}

function w2WebhookReject_(code, summary) {
  w2LogWebhook_('-', '-', '-', 'REJECTED', code, summary);
  return w2Json_({ ok: false, code: code });
}

/** Safe summary for logs: key names, size, event, redacted/truncated note. Never the token, never raw body. */
function w2PayloadSummary_(body, raw) {
  const keys = Object.keys(body || {}).filter(function (k) { return k !== 'token'; })
    .slice(0, 10).map(function (k) { return String(k).replace(/[^\w]/g, '').slice(0, 20); });
  return { chars: raw.length, keys: keys, event: String(body.event || '').slice(0, 20), note: w2Redact_(body.note, 80) };
}

function w2LogWebhook_(eventId, leadId, event, result, code, summary) {
  const sh = w2Sheet_(W2.SHEETS.WEBHOOK, W2.WEBHOOK_HEADERS);
  const clean = function (v) { return String(v === undefined || v === null ? '-' : v).replace(/[^\w\-]/g, '').slice(0, 64) || '-'; };
  sh.appendRow([new Date(), clean(eventId), clean(leadId), clean(event), result, code, JSON.stringify(summary || {}).slice(0, 400)]);
}

function w2EventAlreadyApplied_(eventId) {
  const sh = w2Sheet_(W2.SHEETS.WEBHOOK, W2.WEBHOOK_HEADERS);
  const lastRow = sh.getLastRow();
  if (lastRow < 2) return false;
  const start = Math.max(2, lastRow - 1999);                                   // scan the most recent 2000 events
  const vals = sh.getRange(start, 1, lastRow - start + 1, W2.WEBHOOK_HEADERS.length).getValues();
  return vals.some(function (r) { return r[1] === eventId && (r[5] === 'OK' || r[5] === 'NOOP'); });
}

/** Rate limit: at most WEBHOOK_RATE_PER_MIN requests per minute across the endpoint (CacheService counter). */
function w2RateLimited_() {
  const cache = CacheService.getScriptCache();
  const key = 'wh_rate_' + Math.floor(Date.now() / 60000);
  const n = Number(cache.get(key) || 0) + 1;
  cache.put(key, String(n), 120);
  return n > W2.WEBHOOK_RATE_PER_MIN;
}

function w2CanTransition_(from, to) {
  return (W2.TRANSITIONS[from] || []).indexOf(to) !== -1;
}

/** Constant-time string comparison so token checks do not leak length/prefix timing. */
function w2SafeEqual_(a, b) {
  const x = String(a), y = String(b);
  let diff = x.length ^ y.length;
  for (let i = 0; i < Math.max(x.length, y.length); i++) {
    diff |= (x.charCodeAt(i) || 0) ^ (y.charCodeAt(i) || 0);
  }
  return diff === 0;
}

/** Removes email-like strings and control characters, then truncates. */
function w2Redact_(s, max) {
  if (s === undefined || s === null) return '';
  return String(s).replace(/[^\s@]+@[^\s@]+\.[^\s@]+/g, '[email]').replace(/[\u0000-\u001f]/g, ' ').slice(0, max);
}

function w2Json_(obj) {
  return ContentService.createTextOutput(JSON.stringify(obj)).setMimeType(ContentService.MimeType.JSON);
}

// ===================== 4. SLA ESCALATION =====================

function w2SlaBody_(stats) {
  const dry = w2IsDryRun_();
  const hours = Number(w2Prop_('SLA_HOURS')) || W2.SLA_HOURS_DEFAULT;
  stats.metrics.mode = dry ? 'DRY_RUN' : 'LIVE';
  stats.metrics.sla_hours = hours;
  stats.metrics.bad_dates = 0;

  const leadSheet = w2Sheet_(W2.SHEETS.CLEAN, W2.LEAD_BASE_HEADERS.concat(W2.LEAD_ADDED_HEADERS));
  const escSheet = w2Sheet_(W2.SHEETS.ESC, W2.ESC_HEADERS);
  const leads = w2ReadTable_(leadSheet);
  const esc = w2ReadTable_(escSheet);
  const known = {};
  esc.rows.forEach(function (r) { known[r.Escalation_ID] = true; });

  const now = new Date();
  const cutoff = now.getTime() - hours * 3600 * 1000;
  const newEsc = [];
  const breached = [];

  leads.rows.forEach(function (lead) {
    if (lead.Outreach_Status !== 'DISPATCHED') return;
    const d = w2ToDate_(lead.Dispatched_At);
    if (isNaN(d.getTime())) { stats.metrics.bad_dates++; return; }
    if (d.getTime() > cutoff) return;                                         // still inside the SLA window
    stats.candidates++;

    const escId = 'ESC-' + lead.Lead_ID;
    if (!known[escId]) {                                                      // one escalation row per lead, ever
      newEsc.push({
        Escalation_ID: escId, Lead_ID: lead.Lead_ID, Company: lead.Company, Tier: lead.Tier, Dispatched_At: d,
        Hours_Waiting: Math.round((now.getTime() - d.getTime()) / 3600000), Escalated_At: now,
        Digest_Status: 'PENDING', Digest_Sent_At: ''
      });
      known[escId] = true;
    }
    breached.push(lead);
  });

  // Escalation rows are written before leads move, so a crash cannot lose the alert (reruns pick up DISPATCHED leads again).
  w2AppendRows_(escSheet, newEsc);
  breached.forEach(function (lead) {
    if (!w2CanTransition_('DISPATCHED', 'ESCALATED')) return;
    w2SetCells_(leadSheet, leads, lead._row, { Outreach_Status: 'ESCALATED', Status_Updated_At: now, Last_Event: 'sla_breach' });
    stats.ok++;
  });

  // ---- one digest for everything still PENDING (includes leftovers from earlier crashed runs)
  const escNow = w2ReadTable_(escSheet);
  const pending = escNow.rows.filter(function (r) { return r.Digest_Status === 'PENDING'; });
  stats.metrics.digest_items = pending.length;
  if (!pending.length) return;

  const lines = pending.map(function (r) {
    return '- ' + r.Lead_ID + ' | ' + r.Company + ' | ' + r.Tier + ' | waiting ' + r.Hours_Waiting + 'h';
  });
  const subject = 'SLA digest: ' + pending.length + ' outreach lead(s) with no response after ' + hours + 'h';
  const body = ['The following dispatched leads have not responded within ' + hours + ' hours:', ''].concat(lines)
    .concat(['', 'See the Escalations tab for details.']).join('\n');

  if (dry) {
    const queueSheet = w2Sheet_(W2.SHEETS.QUEUE, W2.QUEUE_HEADERS);
    const key = 'DIGEST|' + w2Sha256Hex_(pending.map(function (r) { return r.Escalation_ID; }).join(',')).slice(0, 12);
    w2AppendRows_(queueSheet, [{
      Queue_ID: 'DIGEST-' + stats.run_id, Dispatch_Key: key, Lead_ID: 'DIGEST', Tier: 'SLA_DIGEST',
      To_Email: w2Prop_('ALERT_EMAIL') || 'alerts@placeholder.example', Subject: subject, Body: body,
      Queue_Status: 'DRY_RUN_RENDERED', Attempts: 0, Mode: 'DRY_RUN', Created_At: now, Updated_At: now, Error: ''
    }]);
    pending.forEach(function (r) { w2SetCells_(escSheet, escNow, r._row, { Digest_Status: 'DRY_RUN_LOGGED', Digest_Sent_At: now }); });
    stats.metrics.digest = 'DRY_RUN_LOGGED';
    return;
  }

  const alertTo = w2Prop_('ALERT_EMAIL');
  if (!alertTo) { stats.metrics.digest = 'NO_ALERT_EMAIL (left PENDING)'; return; }
  if (w2MailQuota_() <= W2.MAIL_QUOTA_RESERVE) { stats.metrics.digest = 'QUOTA_GUARD (left PENDING)'; return; }
  try {
    w2WithRetry_(function () { MailApp.sendEmail({ to: alertTo, subject: subject, body: body }); }, 'digest', w2IsRetryableMailError_);
    pending.forEach(function (r) { w2SetCells_(escSheet, escNow, r._row, { Digest_Status: 'SENT', Digest_Sent_At: new Date() }); });
    stats.metrics.digest = 'SENT';
  } catch (e) {
    stats.errors.push('digest: ' + String(e.message || e).slice(0, 80));
    stats.metrics.digest = 'FAILED (left PENDING)';
  }
}

// ===================== 5. RESILIENCE, LOCKING, LOGGING =====================

/** Wraps a pipeline in LockService + try/catch/finally and always writes a Run_Logs row. */
function w2RunGuarded_(name, fn) {
  const t0 = Date.now();
  const stats = { run_id: Utilities.getUuid().slice(0, 8), pipeline: name, candidates: 0, ok: 0, skipped: 0,
    status: 'OK', error: '', errors: [], metrics: {} };
  const lock = LockService.getScriptLock();
  if (!lock.tryLock(W2.LOCK_WAIT_MS)) {
    stats.status = 'LOCK_TIMEOUT';
    stats.error = 'Another run holds the lock; skipped to avoid concurrent-edit collisions.';
    try { w2LogRun_(stats, Date.now() - t0); } catch (ignore) { /* logging must not throw */ }
    return stats;
  }
  try {
    w2EnsureSchema_();
    fn(stats);
  } catch (e) {
    stats.status = 'ERROR';
    stats.error = String(e && e.message ? e.message : e);
  } finally {
    try { w2LogRun_(stats, Date.now() - t0); } catch (ignore) { /* logging must never mask the real error */ }
    lock.releaseLock();
  }
  return stats;
}

function w2WithLock_(waitMs, fn) {
  const lock = LockService.getScriptLock();
  if (!lock.tryLock(waitMs)) throw new Error('LOCK_TIMEOUT');
  try { return fn(); } finally { lock.releaseLock(); }
}

/** Exponential backoff with jitter. shouldRetry(err) can veto retries for permanent errors. */
function w2WithRetry_(fn, label, shouldRetry) {
  const c = W2.RETRY;
  let lastErr;
  for (let attempt = 0; attempt < c.MAX_ATTEMPTS; attempt++) {
    try {
      return fn();
    } catch (e) {
      lastErr = e;
      if (attempt === c.MAX_ATTEMPTS - 1 || (shouldRetry && !shouldRetry(e))) break;
      const wait = Math.min(c.CAP_MS, c.BASE_MS * Math.pow(2, attempt)) + Math.floor(Math.random() * 250);
      Logger.log('[retry] ' + label + ' attempt ' + (attempt + 1) + ' failed: ' + e.message + ' -> waiting ' + wait + 'ms');
      Utilities.sleep(wait);
    }
  }
  throw lastErr;
}

/** Quota / daily-limit errors are permanent for today, so do not hammer the mail service. */
function w2IsRetryableMailError_(e) {
  return !/quota|too many|limit|invalid email|invalid argument/i.test(String(e && e.message ? e.message : e));
}

function w2MailQuota_() {
  try { return MailApp.getRemainingDailyQuota(); } catch (e) { return 0; }       // unknown quota = assume none (fail safe)
}

function w2LogRun_(stats, durationMs) {
  const sh = w2Sheet_(W2.SHEETS.LOGS, W2.LOG_HEADERS);
  w2AppendRows_(sh, [{
    Timestamp: new Date(), Run_ID: stats.run_id, Rows_In: stats.candidates, Clean: stats.ok, Review: stats.skipped,
    Lookups_Used_Today: '', Status: stats.status, Duration_ms: durationMs, Error: stats.error || stats.errors.slice(0, 3).join(' | '),
    Pipeline: 'WEEK2:' + stats.pipeline, Metrics_JSON: JSON.stringify(stats.metrics).slice(0, 500)
  }]);
}

function w2Brief_(s) {
  return { pipeline: s.pipeline, status: s.status, candidates: s.candidates, ok: s.ok, skipped: s.skipped, metrics: s.metrics };
}

// ============================ SHEET + PROPERTY HELPERS ============================

function w2Prop_(name) { return PropertiesService.getScriptProperties().getProperty(name) || ''; }

function w2IsDryRun_() { return w2Prop_('DRY_RUN').toLowerCase() !== 'false'; }   // anything but "false" keeps dry-run ON

function w2EnsureTestToken_() {
  if (!w2Prop_('WEBHOOK_TOKEN')) {
    PropertiesService.getScriptProperties().setProperty('WEBHOOK_TOKEN', Utilities.getUuid() + Utilities.getUuid());
  }
}

/** Gets or creates a tab, and appends any required header that is missing (keeps Week 1 columns intact). */
function w2Sheet_(name, requiredHeaders) {
  const ss = SpreadsheetApp.getActiveSpreadsheet() || SpreadsheetApp.openById(w2Prop_('SHEET_ID'));
  let sh = ss.getSheetByName(name);
  if (!sh) sh = ss.insertSheet(name);
  if (sh.getLastRow() === 0) {
    sh.getRange(1, 1, 1, requiredHeaders.length).setValues([requiredHeaders]).setFontWeight('bold');
    sh.setFrozenRows(1);
    return sh;
  }
  const lastCol = sh.getLastColumn();
  const existing = sh.getRange(1, 1, 1, lastCol).getValues()[0];
  const missing = requiredHeaders.filter(function (h) { return existing.indexOf(h) === -1; });
  if (missing.length) sh.getRange(1, lastCol + 1, 1, missing.length).setValues([missing]).setFontWeight('bold');
  return sh;
}

/** Creates all tabs/columns, backfills blank statuses with NEW, and applies date formats. Call inside the lock. */
function w2EnsureSchema_() {
  const leadSheet = w2Sheet_(W2.SHEETS.CLEAN, W2.LEAD_BASE_HEADERS.concat(W2.LEAD_ADDED_HEADERS));
  w2Sheet_(W2.SHEETS.QUEUE, W2.QUEUE_HEADERS);
  w2Sheet_(W2.SHEETS.ESC, W2.ESC_HEADERS);
  w2Sheet_(W2.SHEETS.WEBHOOK, W2.WEBHOOK_HEADERS);
  w2Sheet_(W2.SHEETS.LOGS, W2.LOG_HEADERS);

  const t = w2ReadTable_(leadSheet);
  const now = new Date();
  t.rows.forEach(function (r) {
    if (r.Lead_ID && !r.Outreach_Status) w2SetCells_(leadSheet, t, r._row, { Outreach_Status: 'NEW', Status_Updated_At: now });
  });

  Object.keys(W2.DATE_COLUMNS).forEach(function (tab) {
    const sh = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(tab);
    if (!sh) return;
    const headers = sh.getRange(1, 1, 1, sh.getLastColumn()).getValues()[0];
    W2.DATE_COLUMNS[tab].forEach(function (h) {
      const c = headers.indexOf(h) + 1;
      if (c > 0) sh.getRange(2, c, Math.max(1, sh.getMaxRows() - 1), 1).setNumberFormat('yyyy-mm-dd hh:mm:ss');
    });
  });
}

/** Reads a tab into {headers, col:{name:1-based}, rows:[{_row, <header>: value}]}. */
function w2ReadTable_(sheet) {
  const lastRow = sheet.getLastRow();
  const lastCol = sheet.getLastColumn();
  const headers = sheet.getRange(1, 1, 1, lastCol).getValues()[0];
  const col = {};
  headers.forEach(function (h, i) { if (h) col[h] = i + 1; });
  const rows = [];
  if (lastRow > 1) {
    sheet.getRange(2, 1, lastRow - 1, lastCol).getValues().forEach(function (vals, i) {
      const o = { _row: i + 2 };
      headers.forEach(function (h, j) { if (h) o[h] = vals[j]; });
      rows.push(o);
    });
  }
  return { headers: headers, col: col, rows: rows };
}

function w2SetCells_(sheet, table, rowNum, obj) {
  Object.keys(obj).forEach(function (k) {
    if (!table.col[k]) throw new Error('Unknown column: ' + k);
    sheet.getRange(rowNum, table.col[k]).setValue(obj[k]);
  });
}

/** Appends many row-objects in ONE write, mapped by header name. */
function w2AppendRows_(sheet, objs) {
  if (!objs.length) return;
  const lastCol = sheet.getLastColumn();
  const headers = sheet.getRange(1, 1, 1, lastCol).getValues()[0];
  const grid = objs.map(function (o) {
    return headers.map(function (h) { return Object.prototype.hasOwnProperty.call(o, h) ? o[h] : ''; });
  });
  sheet.getRange(sheet.getLastRow() + 1, 1, grid.length, lastCol).setValues(grid);
}

/** Sheets may hand back a Date or a string, so accept both. Invalid input returns an Invalid Date. */
function w2ToDate_(v) {
  if (v instanceof Date) return v;
  const s = String(v || '').trim();
  const m = s.match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})/);
  if (m) return new Date(Number(m[1]), Number(m[2]) - 1, Number(m[3]), Number(m[4]), Number(m[5]), Number(m[6]));
  return new Date(s);
}

function w2IsValidEmail_(e) {
  const s = String(e || '').toLowerCase();
  if (!s || s.length > 254 || s.indexOf('..') !== -1) return false;
  return /^[a-z0-9._%+\-]+@[a-z0-9\-]+(\.[a-z0-9\-]+)*\.[a-z]{2,}$/.test(s);
}

function w2Sha256Hex_(s) {
  const bytes = Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, s, Utilities.Charset.UTF_8);
  return bytes.map(function (b) { return ('0' + (b & 0xff).toString(16)).slice(-2); }).join('');
}

// ============================ TEST SUPPORT ============================

/** Adds 3 synthetic high-score leads only if no eligible NEW lead exists. Returns how many were added. */
function w2SeedLeadsIfNeeded_() {
  const sh = w2Sheet_(W2.SHEETS.CLEAN, W2.LEAD_BASE_HEADERS.concat(W2.LEAD_ADDED_HEADERS));
  const t = w2ReadTable_(sh);
  const eligible = t.rows.filter(function (r) {
    return r.Lead_ID && r.Outreach_Status === 'NEW' && Number(r.Score) >= W2.MIN_SCORE && W2.TEMPLATES[r.Tier];
  });
  if (eligible.length) return 0;
  const now = new Date();
  const mk = function (id, company, contact, email, domain, tier, score) {
    return { Lead_ID: id, Company: company, Contact_Name: contact, Email: email, Domain: domain, Org_Type: 'SYNTHETIC',
      Team_Size: 40, Score: score, Tier: tier, Score_Breakdown: 'w2 seed', Source: 'W2_TEST', Processed_At: now,
      Outreach_Status: 'NEW', Status_Updated_At: now };
  };
  w2AppendRows_(sh, [
    mk('L-W2SEED0001', 'Seed Audit Co', 'Asha Verma', 'asha@seed-audit.example', 'seed-audit.example', 'Workflow_Audit', 84),
    mk('L-W2SEED0002', 'Seed Workshop Academy', 'Ravi Menon', 'ravi@seed-workshop.example', 'seed-workshop.example', 'Workshop_Sponsor', 78),
    mk('L-W2SEED0003', 'Seed Partner College', 'Neha Roy', 'neha@seed-partner.example', 'seed-partner.example', 'Partner_Referral', 73)
  ]);
  return 3;
}

/** Adds one synthetic lead that was "dispatched" 72h ago so the SLA check has something to escalate. */
function w2SeedSlaDemo_() {
  const sh = w2Sheet_(W2.SHEETS.CLEAN, W2.LEAD_BASE_HEADERS.concat(W2.LEAD_ADDED_HEADERS));
  const id = 'L-S' + Utilities.getUuid().replace(/-/g, '').slice(0, 8);      // unique per run, fits the L-<6..12 chars> format
  const now = new Date();
  w2AppendRows_(sh, [{
    Lead_ID: id, Company: 'SLA Demo Co', Contact_Name: 'Demo Contact', Email: 'demo@sla-demo.example', Domain: 'sla-demo.example',
    Org_Type: 'SYNTHETIC', Team_Size: 30, Score: 80, Tier: 'Workflow_Audit', Score_Breakdown: 'w2 sla demo', Source: 'W2_TEST',
    Processed_At: now, Outreach_Status: 'DISPATCHED', Status_Updated_At: now,
    Dispatched_At: new Date(now.getTime() - 72 * 3600 * 1000), Dispatch_Mode: 'SIMULATED'
  }]);
  return id;
}

function w2CallDoPost_(payload, rawOverride) {
  const raw = rawOverride !== undefined ? rawOverride : JSON.stringify(payload);
  const out = doPost({ postData: { contents: raw, type: 'application/json' }, parameter: {} });
  return JSON.parse(out.getContent());
}

/** Simulates webhook calls (the editor cannot send HTTP). Each case checks the exact response code. */
function w2RunWebhookTests_(demoLeadId) {
  const token = w2Prop_('WEBHOOK_TOKEN');
  const tag = Utilities.getUuid().slice(0, 6);
  const results = [];
  function check(name, got, expectedCode, extra) {
    const pass = got.code === expectedCode && (extra ? extra(got) : true);
    results.push({ name: name, expected: expectedCode, got: got.code, pass: pass });
  }
  const queuedLead = w2ReadTable_(w2Sheet_(W2.SHEETS.CLEAN, W2.LEAD_BASE_HEADERS.concat(W2.LEAD_ADDED_HEADERS)))
    .rows.filter(function (r) { return r.Outreach_Status === 'QUEUED'; })[0];

  check('missing token', w2CallDoPost_({ event_id: 'evt-' + tag + '-1', lead_id: demoLeadId, event: 'partner_reply' }), 'UNAUTHORIZED');
  check('wrong token', w2CallDoPost_({ token: 'nope', event_id: 'evt-' + tag + '-2', lead_id: demoLeadId, event: 'partner_reply' }), 'UNAUTHORIZED');
  check('malformed JSON', w2CallDoPost_(null, '{not json'), 'BAD_JSON');
  check('validation failure', w2CallDoPost_({ token: token, event_id: 'x', lead_id: 'bad id', event: 'launch_rocket' }), 'VALIDATION_FAILED');
  check('unknown lead', w2CallDoPost_({ token: token, event_id: 'evt-' + tag + '-3', lead_id: 'L-NOSUCH0001', event: 'partner_reply' }), 'NOT_FOUND');
  if (queuedLead) {
    check('reply before dispatch (QUEUED -> REPLIED)', w2CallDoPost_({ token: token, event_id: 'evt-' + tag + '-4', lead_id: queuedLead.Lead_ID, event: 'partner_reply' }), 'INVALID_TRANSITION');
  }
  check('valid reply on escalated lead', w2CallDoPost_({ token: token, event_id: 'evt-' + tag + '-5', lead_id: demoLeadId, event: 'partner_reply', note: 'Interested, contact me at someone@real.example' }), 'OK',
    function (r) { return r.status === 'REPLIED'; });
  check('replayed event id', w2CallDoPost_({ token: token, event_id: 'evt-' + tag + '-5', lead_id: demoLeadId, event: 'partner_reply' }), 'DUPLICATE_EVENT',
    function (r) { return r.duplicate === true; });
  check('meeting booked after reply (no-op)', w2CallDoPost_({ token: token, event_id: 'evt-' + tag + '-6', lead_id: demoLeadId, event: 'meeting_booked' }), 'NOOP');
  check('bounce after reply (terminal)', w2CallDoPost_({ token: token, event_id: 'evt-' + tag + '-7', lead_id: demoLeadId, event: 'bounce' }), 'INVALID_TRANSITION');

  const passed = results.filter(function (r) { return r.pass; }).length;
  return { passed: passed, failed: results.length - passed, results: results };
}

function w2RunUnitTests_() {
  let passed = 0, failed = 0;
  function eq(name, actual, expected) {
    if (actual === expected) { passed++; } else { failed++; Logger.log('FAIL ' + name + ': got ' + actual + ', expected ' + expected); }
  }
  const msg = w2Render_('Workflow_Audit', { first_name: 'Asha', company: 'Seed Audit Co', domain: 'seed-audit.example', sender_name: 'Team' });
  eq('render subject', msg.subject, 'Idea: a 60-minute workflow audit for Seed Audit Co');
  eq('render no placeholders left', /\{\{/.test(msg.body), false);
  let threw = false;
  try { w2Render_('Workflow_Audit', { first_name: 'A', company: '', domain: 'd', sender_name: 'T' }); } catch (e) { threw = /UNRESOLVED_PLACEHOLDER/.test(e.message); }
  eq('render rejects missing value', threw, true);
  eq('render blocks header injection', w2Render_('Partner_Referral', { first_name: 'A', company: 'Evil\nBcc: x@y.com', domain: 'd', sender_name: 'T' }).subject.indexOf('\n'), -1);
  eq('transition ok', w2CanTransition_('DISPATCHED', 'REPLIED'), true);
  eq('transition blocked', w2CanTransition_('NEW', 'DISPATCHED'), false);
  eq('terminal state', w2CanTransition_('REPLIED', 'BOUNCED'), false);
  eq('dispatch key stable', w2DispatchKey_('L-1', 'Workflow_Audit'), w2DispatchKey_('L-1', 'Workflow_Audit'));
  eq('dispatch key differs by tier', w2DispatchKey_('L-1', 'Workflow_Audit') === w2DispatchKey_('L-1', 'Partner_Referral'), false);
  eq('safeEqual same', w2SafeEqual_('abc123', 'abc123'), true);
  eq('safeEqual diff', w2SafeEqual_('abc123', 'abc124'), false);
  eq('safeEqual length', w2SafeEqual_('abc', 'abcd'), false);
  eq('redact email', w2Redact_('mail me a@b.com now', 80), 'mail me [email] now');
  eq('blocked test domain', w2RecipientBlocked_('x@firm.example').indexOf('RESERVED_TEST_DOMAIN'), 0);
  eq('first name fallback', w2FirstName_('  '), 'there');
  eq('date parse', w2ToDate_('2026-12-24 10:00:00').getFullYear(), 2026);
  return { passed: passed, failed: failed };
}
