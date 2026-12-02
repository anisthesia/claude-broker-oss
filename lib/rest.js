// REST endpoints: body parsing, hit counter, /health, /metrics, /inbox, /messages, /cursors, /namespaces/:ns/adopt, DELETE /namespaces/:ns, /verifications, /workers, /cost, /rate-limits.
import express from "express";
import { TELEMETRY_CHANNEL, RATE_LIMIT_CHANNEL, WORKERS_TMUX_SESSION, startedAt } from "./config.js";
import { auth, dashboardAuth, requestContext, orchestratorTokenOk, reservedSenderRefusal, orchestratorTrust, isTrustNamespace, orchestratorNames, verifierTokenOk, verifierRequired, verifierTrust } from "./auth.js";
import { loadWorkerDefs, workerRunningInfos, startWorker, stopWorker, stoppedInfo } from "./workers.js";
import { db, metrics, histQuantile, stmtInsert, stmtChans, stmtHasMessages, stmtHasMessagesExcluding, stmtCostEndpointRows, stmtRlEndpointRows, stmtCursorList, stmtCursorGet, stmtCursorSet, stmtCursorRewindChannel, stmtCursorRewindConsumer,
  stmtVerifyUpsert, stmtVerifyByResult, stmtVerifyByTask, stmtVerifyCandidates, stmtTrustedDispatch, stmtMsgGet, nsPrefixOf, messagesPerTask, idleChurn } from "./db.js";
import { validateContent } from "./validate.js";
import { isValidChannelName, messageBus, compactTelemetry, contentSizeError, holdRefusal } from "./messages.js";
import { handoffRewind, rewindFilterCursors } from "./cursors.js";
import { adoptNamespace } from "./adoption.js";
import { deleteNamespace } from "./namespace-delete.js";
import { getNamespace } from "./namespaces.js";
import { parseObj, parseArr } from "./util.js";
import { app } from "./app.js";
import { planApproval, verificationVerdict, ENV_REASONS, SKIP_REASON_MAX } from "./tools/sprint.js";

app.use(express.json({ limit: "1mb" }));

// Run the rest of the request (REST routes and /mcp tool handlers) in a context that records whether
// it presented the orchestrator credential (the message insert path reads it, lib/auth.js) and the URL's
// self-declared ?ns=&as= identity, with or without role= (holdRefusal reads it, lib/messages.js).
const queryName = (v) => (typeof v === "string" && v ? v : undefined);
app.use((req, _res, next) => requestContext.run({ orchestrator: orchestratorTokenOk(req.get("x-orchestrator-token")), ns: queryName(req.query?.ns), as: queryName(req.query?.as) }, next));

// Per-route hit counter (path only — no query strings, so tokens never land in metrics).
app.use((req, _res, next) => {
  const key = `${req.method} ${req.path.replace(/^\/workers\/[^/]+\//, "/workers/:name/")}`;
  metrics.http[key] = (metrics.http[key] || 0) + 1;
  next();
});

// orchestrator_trust: whether the orchestrator credential is enforced, and for which namespaces (docs/protocol-v3.md).
app.get("/health", (_req, res) => res.json({ ok: true, ts: Date.now(), uptime_s: Math.floor((Date.now() - startedAt) / 1000), orchestrator_trust: orchestratorTrust(), verifier_trust: verifierTrust() }));

// messages_per_task and idle_churn scan weeks of messages, so each is computed at most once a minute.
const MPT_CACHE_S = 60;
function cachedMetric(fn) {
  let cache = null;
  return () => {
    if (cache && Date.now() - cache.at < MPT_CACHE_S * 1000) return cache.value;
    const t0 = Date.now(), m = fn(t0);
    cache = { at: t0, value: { ...m, compute_ms: Date.now() - t0, cache_s: MPT_CACHE_S, computed_at: new Date(t0).toISOString() } };
    return cache.value;
  };
}
const messagesPerTaskCached = cachedMetric(messagesPerTask);
const idleChurnCached = cachedMetric(idleChurn);

// In-memory counters since process start. Answers "which tools are actually used, how often
// do long-polls wake vs time out, what's slow" without guessing.
app.get("/metrics", auth, (_req, res) => {
  // Per tool: the original counters (ms rounded), avg_ms, p50/p95/p99 from the bucket histogram,
  // per-caller call counts, and long_poll: true where the duration is time spent waiting.
  const tools = Object.fromEntries(Object.entries(metrics.tools).map(([k, { hist, callers, long_poll, ...v }]) => [k, {
    ...v, total_ms: Math.round(v.total_ms), max_ms: Math.round(v.max_ms),
    avg_ms: v.calls ? Math.round(v.total_ms / v.calls) : 0,
    p50_ms: histQuantile({ ...v, hist }, 0.5), p95_ms: histQuantile({ ...v, hist }, 0.95), p99_ms: histQuantile({ ...v, hist }, 0.99),
    long_poll, callers: { ...callers },
  }]));
  const db_rows = stmtChans.all().reduce((s, r) => s + r.n, 0);
  res.json({
    uptime_s: Math.floor((Date.now() - metrics.started_at) / 1000),
    messages_inserted: metrics.messages_inserted,
    db_rows,
    long_polls: { active: metrics.long_polls_active, total: metrics.long_polls_total, woken: metrics.long_polls_woken },
    cursor_reads: metrics.cursor_reads, tail_reads: metrics.tail_reads, cursor_rewinds: metrics.cursor_rewinds,
    guard_refusals: metrics.guard_refusals,
    tools,
    http: metrics.http,
    messages_per_task: messagesPerTaskCached(),
    idle_churn: idleChurnCached(),
  });
});

// Lightweight inbox pre-check — no Claude session needed.
// Returns {pending, count, max_id} so watchdog can avoid starting Claude when idle.
// Optional wait_ms (max 60000): long-poll — respond as soon as a message lands on the channel
// instead of making the watchdog sleep-and-retry. Response shape is identical.
// Optional exclude_sender (comma list): those senders' messages do not count toward pending/count
// (max_id still covers them) — the watchdog passes the worker's own names so its posts never wake it.
// A post by an excluded sender whose JSON 'from' names someone else still counts (see stmtHasMessagesExcluding).
app.get("/inbox", auth, (req, res) => {
  const { channel, since_id = "0" } = req.query;
  if (!channel || typeof channel !== "string") return res.status(400).json({ error: "channel required" });
  const sinceId = parseInt(since_id, 10);
  if (isNaN(sinceId)) return res.status(400).json({ error: "since_id must be numeric" });
  const waitMs = Math.min(Math.max(parseInt(req.query.wait_ms, 10) || 0, 0), 60000);
  const excluded = typeof req.query.exclude_sender === "string"
    ? [...new Set(req.query.exclude_sender.split(",").map((s) => s.trim()).filter(Boolean))] : [];
  const count = excluded.length
    ? () => stmtHasMessagesExcluding.get({ channel, since_id: sinceId, excluded: JSON.stringify(excluded) })
    : () => stmtHasMessages.get(channel, sinceId);
  const reply = () => {
    const row = count();
    return { channel, since_id: sinceId, pending: row.n > 0, count: row.n, max_id: row.max_id };
  };
  const first = reply();
  if (first.pending || waitMs === 0) return res.json(first);

  req.socket.setTimeout(0);
  const event = `msg:${channel}`;
  let done = false;
  let timer = null;
  const finish = (woken) => {
    if (done) return;
    done = true;
    clearTimeout(timer);
    messageBus.off(event, onMsg);
    metrics.long_polls_active--;
    if (woken) metrics.long_polls_woken++;
    if (!res.writableEnded && !res.destroyed) res.json(reply());
  };
  const onMsg = () => { if (count().n > 0) finish(true); };
  metrics.long_polls_total++; metrics.long_polls_active++;
  messageBus.on(event, onMsg);
  res.on("close", () => finish(false));
  timer = setTimeout(() => finish(false), waitMs);
});

// Batch inbox pre-check — single round-trip for N channels.
// POST body: { "channel-name": since_id, ... }
// Response:  { "channel-name": { pending, count, max_id }, ... }
app.post("/inbox/batch", auth, (req, res) => {
  const body = req.body;
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    return res.status(400).json({ error: "body must be an object mapping channel to since_id" });
  }
  const result = {};
  for (const [channel, rawSinceId] of Object.entries(body)) {
    const sinceId = parseInt(rawSinceId, 10);
    if (isNaN(sinceId)) { result[channel] = { error: "since_id must be numeric" }; continue; }
    const row = stmtHasMessages.get(channel, sinceId);
    result[channel] = { pending: row.n > 0, count: row.n, max_id: row.max_id };
  }
  res.json(result);
});

// REST send endpoint — lets non-MCP clients (watchdog.sh, scripts) post messages.
// POST /messages  body: { channel, sender, content }
// Auth required when SHARED_SECRET is set (set BROKER_SECRET in watchdog env to match).
app.post("/messages", auth, (req, res) => {
  const { channel, sender, content } = req.body || {};
  if (!channel || !sender || content === undefined)
    return res.status(400).json({ error: "channel, sender, content required" });
  if (!isValidChannelName(channel))
    return res.status(400).json({ error: `invalid channel name: control characters are not allowed` });
  const contentStr = typeof content === "string" ? content : JSON.stringify(content);
  const refusal = reservedSenderRefusal(channel, sender) ?? holdRefusal(channel, sender, contentStr);
  if (refusal) return res.status(403).json({ error: `refused on '${channel}': ${refusal}` });
  const tooBig = contentSizeError(contentStr);
  if (tooBig) return res.status(413).json({ error: `rejected on '${channel}': ${tooBig}` });
  // Enforce channel schemas exactly like MCP send_message: strict → reject, warn-only → log + accept.
  const check = validateContent(channel, contentStr);
  if (!check.ok && check.strict) {
    return res.status(400).json({ error: `schema validation failed on '${channel}': ${check.errors}` });
  }
  if (!check.ok && !check.strict) {
    console.warn(`[claude-broker] WARN schema mismatch on '${channel}' (POST /messages): ${check.errors}`);
  }
  const row = stmtInsert.run(channel, sender, contentStr, Date.now());
  compactTelemetry(channel, sender, row.lastInsertRowid);
  handoffRewind(sender, contentStr);
  messageBus.emit(`msg:${channel}`, { id: row.lastInsertRowid, channel, sender, content: contentStr });
  const out = { id: row.lastInsertRowid, channel, sender };
  if (!check.ok && !check.strict) out.warn = `schema mismatch: ${check.errors}`;
  res.json(out);
});

// ── Server-side read cursors (REST) ───────────────────────────────────────────
// GET /cursors?worker=<name>            → that consumer's cursors
// PUT /cursors {channel, last_id, worker?} → rewind: lowers cursors above last_id on the channel
//   (every consumer, or just `worker`, together with that worker's per-filter cursors). The watchdog calls
//   it before relaunching a session whose predecessor took its inbox batch but never posted anything, so the
//   retry sees the batch again. last_id must be a non-negative integer (400 otherwise) and is clamped to the
//   channel's highest message id, so no cursor can be pointed past messages that do not exist yet.
//   force:true never moves an existing cursor forward: it only creates a worker's cursor that does not exist
//   yet (seeding, clamped like any value); on an existing cursor it is the same lower-only rewind.
app.get("/cursors", auth, (req, res) => {
  const { worker } = req.query;
  if (!worker || typeof worker !== "string") return res.status(400).json({ error: "worker required" });
  res.json({ worker, cursors: stmtCursorList.all(worker) });
});
app.put("/cursors", auth, (req, res) => {
  const { channel, last_id, worker, force } = req.body || {};
  const asked = typeof last_id === "string" && /^\d+$/.test(last_id.trim()) ? Number(last_id) : last_id;
  if (!channel || typeof channel !== "string" || !Number.isSafeInteger(asked) || asked < 0)
    return res.status(400).json({ error: "channel and a non-negative integer last_id required" });
  if (worker != null && (typeof worker !== "string" || !worker)) return res.status(400).json({ error: "worker must be a non-empty string" });
  const max    = stmtHasMessages.get(channel, 0).max_id;
  const target = Math.min(asked, max);
  const now = Date.now();
  let changed;
  if (worker) {
    if (force && !stmtCursorGet.get(worker, channel)) { stmtCursorSet.run(worker, channel, target, now); changed = 1; }
    else changed = stmtCursorRewindConsumer.run(target, now, worker, channel, target).changes;
    changed += rewindFilterCursors(worker, channel, target, now);
  }
  else changed = stmtCursorRewindChannel.run(target, now, channel, target).changes;   // every consumer, filter cursors included
  if (changed) metrics.cursor_rewinds += changed;
  res.json({ channel, last_id: target, ...(target !== asked ? { requested_last_id: asked, clamped: true } : {}), ...(worker ? { worker } : {}), rewound: changed });
});

// v3 adoption for a namespace (same as the admin-only adopt_namespace tool).
// Body: { dry_run?: bool, revert?: bool, admin_token?: string } (or an X-Admin-Token header).
// Adopt/revert: 403 without admin_token == ADMIN_SECRET, 503 when ADMIN_SECRET is unset; dry_run
// needs neither. 409 when the namespace has no registered manifest.
app.post("/namespaces/:ns/adopt", auth, async (req, res) => {
  const { dry_run, revert, admin_token } = req.body || {};
  try { res.json(await adoptNamespace(req.params.ns, { dry_run: dry_run === true, revert: revert === true, admin_token: admin_token ?? req.get("x-admin-token") })); }
  catch (e) { res.status(e.status || 500).json({ error: e.message }); }
});

// Remove an unused namespace (same as the admin-only delete_namespace tool). Flags in the body or the
// query string: { dry_run?, force?, purge_messages?: bool, admin_token?: string } (or X-Admin-Token).
// force/purge_messages are on only for true/"true"/"1"; dry_run is the opposite, on unless false/"false"/"0"/absent
// (dryRunFlag), so a malformed flag never turns into a real delete or a forced one.
// 400 when ns is not a manifest name; 403/503 as adopt; 409 when WORKERS_CONFIG has an entry or a message is
// under 7 days old (no force); 404 when it owns no rows. A refusal still carries the report.
app.delete("/namespaces/:ns", auth, async (req, res) => {
  const b = req.body || {}, q = req.query || {};
  const on = (k) => b[k] === true || q[k] === "true" || q[k] === "1";
  try {
    res.json(await deleteNamespace(req.params.ns, { dry_run: "dry_run" in b ? b.dry_run : q.dry_run, force: on("force"), purge_messages: on("purge_messages"),
      admin_token: b.admin_token ?? req.get("x-admin-token") }));
  } catch (e) { res.status(e.status || 500).json({ error: e.message, ...(e.report ? { report: e.report } : {}) }); }
});

// ── Harness-verified checks (verify-result.mjs) ──────────────────────────────
// A worker's result self-reports required_checks; the verifier re-runs the task's dispatch checks[]
// at the result's commit and stamps the outcome here. Checks come only from the dispatch message in
// a namespace inbox whose DB sender is a credential-bound orchestrator of the namespace — never from the
// result body, which the worker writes.
// Credential-bound = the broker enforces the orchestrator credential (ORCHESTRATOR_TOKEN_SHA256) for the namespace
// (ORCHESTRATOR_TRUST_NAMESPACES), and the name is one of orchestratorNames(ns): 'orchestrator' plus every
// manifest worker with role 'orchestrator' (dx-orch once dx.json declares it). reservedSenderRefusal refuses a
// write under any of those names without X-Orchestrator-Token, which worker sessions do not hold, so a worker
// cannot plant its own checks. Outside a trust namespace no name is bound (send_message takes sender= freely):
// nothing is trusted there, and each result gets one recorded SKIP 'namespace has no orchestrator credential'.
function trustedOrchestrators(ns) {
  if (!ns || !orchestratorTrust().enabled || !isTrustNamespace(ns)) return [];
  return [...orchestratorNames(ns)];
}
const NO_CREDENTIAL = "namespace has no orchestrator credential";
// The first trusted dispatch of task_id at or before result id rid, over every trusted name (stmtTrustedDispatch
// is per sender; the lowest id wins, as with a single name).
function trustedDispatch(prefix, names, task_id, rid) {
  let best = null;
  for (const n of names) { const d = stmtTrustedDispatch.get(prefix, n, task_id, rid); if (d && (!best || d.id < best.id)) best = d; }
  return best;
}
const shaOf = (body) => {
  const commits = Array.isArray(body?.commits) ? body.commits : [];
  const c = commits[commits.length - 1];
  return c && typeof c.sha === "string" ? c.sha : null;
};
// The tree a commitless result says it tested (a read-only qa run on another worker's ref): body.sha_tested, else
// head_sha, else tested_ref — the first that is a 7-40 hex sha, else null. Only this string leaves the body.
const testedShaOf = (body) => {
  for (const k of ["sha_tested", "head_sha", "tested_ref"]) {
    const v = body?.[k];
    if (typeof v === "string" && /^[0-9a-f]{7,40}$/i.test(v.trim())) return v.trim().toLowerCase();
  }
  return null;
};
// Re-verification of an ENV outcome: a row whose verdict is null because of an ENV check (the verifier's
// environment failed, not the commit) re-enters the pending list once it is VERIFY_ENV_RETRY_S old (default 6h),
// whatever the caller's since_id, at most VERIFY_ENV_RETRY_MAX times (default 3, counted from the row's history),
// and only while it is still the task's newest result. SKIP-only rows (no trusted dispatch) never re-enter: a
// dispatch that becomes trusted later is reachable by --result-id only. --result-id re-verifies any row at once.
const ENV_RETRY_S = Math.max(0, parseInt(process.env.VERIFY_ENV_RETRY_S ?? "21600", 10) || 0);
const ENV_RETRY_MAX = Math.max(0, parseInt(process.env.VERIFY_ENV_RETRY_MAX ?? "3", 10) || 0);
const stmtEnvRetry = db.prepare(`SELECT result_id, checks, history FROM verifications
  WHERE status_channel = ? AND verified = 0 AND created_at <= ? AND instr(checks, '"status":"ENV"') > 0 ORDER BY result_id ASC LIMIT 50`);
const stmtNewerResult = db.prepare(`SELECT 1 FROM messages WHERE channel = ? AND id > ? AND json_valid(content)
  AND json_extract(content, '$.type') = 'result' AND json_extract(content, '$.task_id') = ? LIMIT 1`);
function envRetryRows(status_channel, worker) {
  if (!ENV_RETRY_MAX) return [];
  const out = [];
  for (const v of stmtEnvRetry.all(status_channel, Date.now() - ENV_RETRY_S * 1000)) {
    const checks = parseArr(v.checks), hist = parseArr(v.history);
    if (!checks.length) continue;
    if (verificationVerdict(checks) !== null) continue;
    const retries = hist.filter(h => h.verified === null && Array.isArray(h.checks) && h.checks.some(c => c.status === "ENV")).length;
    if (retries >= ENV_RETRY_MAX) continue;
    const r = stmtMsgGet.get(v.result_id, status_channel);
    if (!r || (worker && r.sender !== worker)) continue;
    const p = parseObj(r.content); if (!p) continue;
    if (typeof p.task_id !== "string" || !p.task_id || stmtNewerResult.get(status_channel, r.id, p.task_id)) continue;
    out.push({ r, p, retry: retries + 1 });
  }
  return out;
}

// GET /verifications/pending?status_channel=<ns>-status&worker=<name>[&since_id=N][&result_id=N]
// result_id: exactly that result, even if already verified (a re-verify; POST /verifications keeps the old outcome in history).
// result_id with a worker who did not post it → 409 naming the sender (the verifier exits 1 rather than verify nothing).
// → { orchestrator, orchestrators, candidates: [{task_id, result_id, dispatch_id, dispatched_at, sender, sha, tested_sha, branch, plan_approved, checks, env_retry?}],
//     skipped: [{task_id, result_id, reason, record?}], pool_full, pool_last_id }
// orchestrators: the credential-bound names whose dispatches count ([] outside a trust namespace); orchestrator is the
// first of them, or null. skipped[].record: true for a skip for lack of a trusted dispatch on a result with no
// verification row yet — the verifier stores it as one SKIP check 'dispatch' (verified null), so the skip shows in
// GET /verifications and the ledger instead of a stderr line only, and the next pass does not report it again.
// pool_full: the after-since_id pool hit its row cap (stmtVerifyCandidates LIMIT, already-verified rows included), so
// results after pool_last_id (the last row examined) were not looked at: a cursor must advance to pool_last_id, not further.
// Candidates: the latest result per task (after since_id, from `worker` when given) with body.commits, or
// with no commits and a summary starting PASS, not yet verified (or due an ENV retry, env_retry: retry n of VERIFY_ENV_RETRY_MAX — see
// envRetryRows; those come from before since_id too), whose trusted dispatch has a non-empty
// checks[]. sha is the last commit's, else null. tested_sha (only when sha is null): the sha the result body says it
// tested (testedShaOf), else null — the verifier checks that one out, and never falls back to a branch HEAD. sender is the result's DB sender; branch
// is where the sha must be (the dispatch's own top-level branch string if it names one, else worker/<sender>).
// checks[]: each dispatch check's name, run, pass_condition, timeout_s, and expect only when exactly 'fail' or 'pass'.
// plan_approved: null outside the plan gate, else whether the task's plan is approved (planApproval); the
// verifier fails an unapproved one without running its checks.
const VERIFY_POOL_LIMIT = 200; // = stmtVerifyCandidates LIMIT (lib/db.js)
app.get("/verifications/pending", auth, (req, res) => {
  const { status_channel, worker } = req.query;
  if (!status_channel || typeof status_channel !== "string") return res.status(400).json({ error: "status_channel required" });
  const sinceId = parseInt(req.query.since_id ?? "0", 10);
  if (isNaN(sinceId) || sinceId < 0) return res.status(400).json({ error: "since_id must be a non-negative integer" });
  const prefix = nsPrefixOf(status_channel);
  const ns = prefix.slice(0, -1);
  const orchestrators = trustedOrchestrators(ns);
  const latest = new Map();
  const only = req.query.result_id === undefined ? null : parseInt(req.query.result_id, 10);
  if (only !== null && (isNaN(only) || only <= 0)) return res.status(400).json({ error: "result_id must be a positive integer" });
  const pool = only === null ? stmtVerifyCandidates.all(status_channel, sinceId) : stmtVerifyCandidates.all(status_channel, only - 1).filter(r => r.id === only);
  if (only !== null && !pool.length) return res.status(404).json({ error: `no type:result #${only} to verify on '${status_channel}' (needs body.commits, or a summary starting PASS)` });
  if (only !== null && worker && pool[0].sender !== worker)
    return res.status(409).json({ error: `result #${only} was posted by '${pool[0].sender}', not '${worker}'` });
  const manifest = getNamespace(ns);
  for (const r of pool) {
    const p = parseObj(r.content); if (!p) continue;
    if (typeof p.task_id !== "string" || !p.task_id) continue;
    if (worker && r.sender !== worker) continue;
    latest.set(p.task_id, { r, p });
  }
  const todo = [];
  for (const [task_id, { r, p }] of latest) {
    const row = stmtVerifyByResult.get(status_channel, r.id);
    if (only === null && row) continue;
    todo.push({ task_id, r, p, verified_row: !!row });
  }
  if (only === null) {
    const seen = new Set(todo.map(t => t.task_id));
    for (const { r, p, retry } of envRetryRows(status_channel, worker))
      if (!seen.has(p.task_id)) { seen.add(p.task_id); todo.push({ task_id: p.task_id, r, p, verified_row: true, env_retry: retry }); }
  }
  const candidates = [], skipped = [];
  for (const { task_id, r, p, verified_row, env_retry } of todo) {
    const d = orchestrators.length ? trustedDispatch(prefix, orchestrators, task_id, r.id) : null;
    if (!d) {
      const reason = orchestrators.length ? `no dispatch from ${orchestrators.map(n => `'${n}'`).join(" or ")} in a ${prefix}* inbox` : `${NO_CREDENTIAL} ('${ns}' is not in ORCHESTRATOR_TRUST_NAMESPACES): no dispatch is trusted`;
      skipped.push({ task_id, result_id: r.id, reason: reason.slice(0, SKIP_REASON_MAX), ...(!verified_row && { record: true }) });
      continue;
    }
    const task = parseObj(d.content) || {};
    const checks = (Array.isArray(task.checks) ? task.checks : [])
      .filter(c => c && typeof c.run === "string" && c.run.trim())
      .map((c, i) => ({ name: typeof c.name === "string" && c.name ? c.name : `check-${i + 1}`, run: c.run,
                        ...(typeof c.pass_condition === "string" && { pass_condition: c.pass_condition }),
                        ...(Number.isInteger(c.timeout_s) && c.timeout_s > 0 && { timeout_s: c.timeout_s }),
                        ...((c.expect === "fail" || c.expect === "pass") && { expect: c.expect }) }));
    if (!checks.length) { skipped.push({ task_id, result_id: r.id, reason: "dispatch has no checks[]" }); continue; }
    const sha = shaOf(p.body);
    const tested_sha = sha === null ? testedShaOf(p.body) : null;
    const gate = planApproval(manifest, status_channel, task_id);
    const branch = typeof task.branch === "string" && task.branch.trim() ? task.branch.trim() : `worker/${r.sender}`;
    candidates.push({ task_id, result_id: r.id, dispatch_id: d.id, dispatch_channel: d.channel, dispatched_at: new Date(d.created_at).toISOString(), sender: r.sender, sha, tested_sha, branch,
                      plan_approved: gate.required ? gate.approved : null, checks, ...(env_retry && { env_retry }) });
  }
  res.json({ status_channel, orchestrator: orchestrators[0] ?? null, orchestrators, candidates, skipped,
             pool_full: only === null && pool.length >= VERIFY_POOL_LIMIT, pool_last_id: pool.length ? pool[pool.length - 1].id : null });
});

// POST /verifications { status_channel, result_id, dispatch_id?, sha?, checks: [{name, status: PASS|FAIL|ENV|SKIP, env_reason?, skip_reason?, exit_code, tail?, duration_ms?, timed_out?}] }
// Stores (or replaces) the verification of one result message. verified (verificationVerdict) ignores SKIP rows:
// true = every other check PASS, false = any FAIL, null = the only non-PASS checks are ENV (the verifier's
// environment failed, not the commit) or every check is SKIP. The column is NOT NULL, so it keeps 0 for those;
// readers derive null from checks.
// In a VERIFIER_TRUST_NAMESPACES namespace the request needs X-Verifier-Token (lib/auth.js verifierRequired), else 403.
app.post("/verifications", auth, (req, res) => {
  const { status_channel, result_id, dispatch_id, sha, checks } = req.body || {};
  const rid = parseInt(result_id, 10);
  if (!status_channel || typeof status_channel !== "string" || isNaN(rid))
    return res.status(400).json({ error: "status_channel and numeric result_id required" });
  const vns = verifierRequired(status_channel);
  if (vns && !verifierTokenOk(req.get("x-verifier-token")))
    return res.status(403).json({ error: `verifications in namespace '${vns}' (VERIFIER_TRUST_NAMESPACES) need an X-Verifier-Token header whose sha256 ` +
      `matches the broker's VERIFIER_TOKEN_SHA256 — only the standalone verifier (verify-result.mjs --watch) holds it` });
  if (!Array.isArray(checks) || checks.length === 0 || checks.length > 50)
    return res.status(400).json({ error: "checks must be a non-empty array (max 50)" });
  const row = stmtMsgGet.get(rid, status_channel);
  const p = row ? parseObj(row.content) : null;
  if (!p || p.type !== "result" || typeof p.task_id !== "string")
    return res.status(404).json({ error: `no type:result #${rid} on '${status_channel}'` });
  const clean = [];
  for (const c of checks) {
    if (!c || typeof c.name !== "string" || !c.name || !["PASS", "FAIL", "ENV", "SKIP"].includes(c.status))
      return res.status(400).json({ error: "each check needs name and status PASS|FAIL|ENV|SKIP" });
    if (c.status === "ENV" && !ENV_REASONS.includes(c.env_reason))
      return res.status(400).json({ error: `an ENV check needs env_reason ${ENV_REASONS.join("|")}` });
    if (c.skip_reason != null && (c.status !== "SKIP" || typeof c.skip_reason !== "string" || c.skip_reason.length > SKIP_REASON_MAX))
      return res.status(400).json({ error: `skip_reason is a string of at most ${SKIP_REASON_MAX} chars, on a SKIP check only` });
    clean.push({ name: c.name.slice(0, 120), status: c.status, ...(c.status === "ENV" && { env_reason: c.env_reason }),
                 ...(c.status === "SKIP" && c.skip_reason && { skip_reason: c.skip_reason }), exit_code: Number.isInteger(c.exit_code) ? c.exit_code : null,
                 ...(c.timed_out === true && { timed_out: true }),
                 ...(Number.isFinite(c.duration_ms) && { duration_ms: Math.round(c.duration_ms) }),
                 ...(typeof c.tail === "string" && { tail: c.tail.slice(-2000) }) });
  }
  const verified = verificationVerdict(clean);
  const now = Date.now();
  const did = parseInt(dispatch_id, 10);
  // A re-verify replaces the row; the outcome it replaces moves into history (names and statuses, not tails).
  const prev = stmtVerifyByResult.get(status_channel, rid);
  let history = null;
  if (prev) {
    const h = parseArr(prev.history);
    const prevChecks = parseArr(prev.checks).filter(c => c && typeof c === "object");
    h.push({ verified: verificationVerdict(prevChecks), sha: prev.sha, at: new Date(prev.created_at).toISOString(),
             checks: prevChecks.map(c => ({ name: c.name, status: c.status, ...(c.env_reason && { env_reason: c.env_reason }), ...(c.skip_reason && { skip_reason: c.skip_reason }), exit_code: c.exit_code })) });
    history = JSON.stringify(h.slice(-10));
  }
  stmtVerifyUpsert.run(status_channel, p.task_id, rid, isNaN(did) ? null : did, typeof sha === "string" ? sha.slice(0, 64) : null,
                       verified === true ? 1 : 0, JSON.stringify(clean), now, history);
  res.json({ status_channel, task_id: p.task_id, result_id: rid, verified, checks: clean.map(c => ({ name: c.name, status: c.status, ...(c.env_reason && { env_reason: c.env_reason }), ...(c.skip_reason && { skip_reason: c.skip_reason }) })),
             ...(prev && { replaced: { verified: verificationVerdict(parseArr(prev.checks)) } }) });
});

// GET /verifications?status_channel=&task_id= → every stored verification of the task, newest result first.
app.get("/verifications", auth, (req, res) => {
  const { status_channel, task_id } = req.query;
  if (!status_channel || !task_id || typeof status_channel !== "string" || typeof task_id !== "string")
    return res.status(400).json({ error: "status_channel and task_id required" });
  res.json({ status_channel, task_id, verifications: stmtVerifyByTask.all(status_channel, task_id).map(v => {
    const checks = parseArr(v.checks);
    return { ...v, verified: verificationVerdict(checks), checks, history: parseArr(v.history), created_at: new Date(v.created_at).toISOString() };
  }) });
});

// ── Worker control endpoints ───────────────────────────────────────────────────

// One async tmux listing per request (cached 3s), never a spawnSync per def: this route is polled.
app.get("/workers", auth, async (_req, res) => {
  let defs, infos;
  try { defs = loadWorkerDefs(); infos = await workerRunningInfos(defs.map(w => w.name)); }
  catch (e) { return res.status(500).json({ error: e.message }); }
  res.json(defs.map(w => {
    const info = infos.get(w.name);
    return {
      name:      w.name,
      ns:        w.ns   || null,
      args:      w.args || [],
      model:     w.model || null,
      running:   !!info,
      pid:       info?.pid       ?? null,
      startedAt: info?.startedAt ?? null,
      ...(info?.tmux && { tmux: `${WORKERS_TMUX_SESSION}:${w.name}` }),
      stopped_on_purpose: info ? null : stoppedInfo(w.name),
    };
  }));
});

app.post("/workers/:name/start", auth, (req, res) => {
  const { name } = req.params;
  const model = typeof req.body?.model === "string" && req.body.model.trim() ? req.body.model.trim() : undefined;
  // Unknown worker → 404 before the WATCHDOG_BIN 503 check: a missing binary means nothing can start regardless.
  if (!loadWorkerDefs().some(w => w.name === name)) return res.status(404).json({ error: `Worker "${name}" not in config` });
  try {
    const r = startWorker(name, { model });
    if (r.already) return res.status(409).json({ error: `Worker "${name}" already running (pid ${r.pid ?? "?"})` });
    res.json({ ok: true, name, pid: r.pid, ...(r.tmux && { tmux: `${WORKERS_TMUX_SESSION}:${name}` }), ...(model && { model }) });
  } catch (e) {
    res.status(e.status || 500).json({ error: e.message });
  }
});

app.post("/workers/:name/stop", auth, (req, res) => {
  const { name } = req.params;
  try {
    const r = stopWorker(name, { via: "rest" });
    res.json({ ok: true, name, pid: r.pid });
  } catch (e) {
    res.status(e.status || 500).json({ error: e.message });
  }
});

// GET /cost?since=<ISO-date> — aggregate session costs from telemetry.
// Returns { total_usd, sessions, by_worker: [{worker, sessions, total_usd}] }
app.get("/cost", dashboardAuth, (req, res) => {
  let since = Date.now() - 24 * 60 * 60 * 1000; // default: last 24h
  if (req.query.since) {
    const parsed = new Date(req.query.since).getTime();
    if (isNaN(parsed)) return res.status(400).json({ error: "Invalid since date" });
    since = parsed;
  }

  const rows = stmtCostEndpointRows.all(TELEMETRY_CHANNEL, since);

  const byWorker = {};
  for (const row of rows) {
    const hb = parseObj(row.content); if (!hb) continue;  // null, empty or non-JSON content: skip the row
    const usd = parseFloat(hb.cost_since_start?.estimated_usd ?? 0);
    if (!usd || isNaN(usd)) continue;
    const w = row.sender;
    if (!byWorker[w]) byWorker[w] = { worker: w, sessions: 0, total_usd: 0 };
    byWorker[w].sessions++;
    byWorker[w].total_usd = Math.round((byWorker[w].total_usd + usd) * 10000) / 10000;
  }

  const workers = Object.values(byWorker).sort((a, b) => b.total_usd - a.total_usd);
  const total_usd = Math.round(workers.reduce((s, w) => s + w.total_usd, 0) * 10000) / 10000;
  res.json({ total_usd, sessions: workers.reduce((s, w) => s + w.sessions, 0), since: new Date(since).toISOString(), by_worker: workers });
});

// GET /rate-limits?since=<ISO-date>&worker=<name>
// Returns rate limit hit log from rate-limits channel.
// { total_hits, by_worker: [{worker, hits, models, total_backoff_s, last_hit}], events: [...] }
app.get("/rate-limits", dashboardAuth, (req, res) => {
  let since = Date.now() - 7 * 24 * 60 * 60 * 1000; // default: last 7 days
  if (req.query.since) {
    const parsed = new Date(req.query.since).getTime();
    if (isNaN(parsed)) return res.status(400).json({ error: "Invalid since date" });
    since = parsed;
  }

  const rows = stmtRlEndpointRows.all(RATE_LIMIT_CHANNEL, since);

  const byWorker = {};
  const events = [];
  for (const row of rows) {
    const r = parseObj(row.content); if (!r) continue;  // null, empty or non-JSON content: skip the row
    const w = row.sender;
    if (!byWorker[w]) byWorker[w] = { worker: w, hits: 0, models: {}, total_backoff_s: 0, last_hit: null };
    byWorker[w].hits++;
    byWorker[w].total_backoff_s += r.backoff_s || 0;
    byWorker[w].last_hit = r.ts || new Date(row.created_at).toISOString();
    const model = r.model || 'unknown';
    byWorker[w].models[model] = (byWorker[w].models[model] || 0) + 1;
    events.push({ worker: w, ts: r.ts, model, backoff_s: r.backoff_s, start_reason: r.start_reason, restart_count: r.restart_count });
  }

  const workers = Object.values(byWorker).sort((a, b) => b.hits - a.hits);
  res.json({ total_hits: workers.reduce((s, w) => s + w.hits, 0), since: new Date(since).toISOString(), by_worker: workers, events });
});
