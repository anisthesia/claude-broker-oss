// Usage ledger: one JSON line per runner session, appended to <dir>/<YYYY-MM-DD>.jsonl (local date).
//
// Row (v 1): the token counts and cost come from the session's final result event. Without a result
// (the SDK threw, the session was stopped) they are null and the row still lands, so a failed
// session stays visible.
//
//   {"v":1,"ts":"<ISO UTC>","source":"claude","ref":"<session id>","ns":"mg","worker":"analytics",
//    "brand":"acme"|null,"task_id":"…"|null,"task_ids":[…],"model":"<configured model>","session_id":"<uuid>",
//    "input_tokens":18,"cache_read":34962,"cache_create":7514,"output_tokens":141,"cost_usd":0.0192472,
//    "model_usage":{"<model>":{"input_tokens":…,"output_tokens":…,"cache_read":…,"cache_create":…,"cost_usd":…}},
//    "is_error":false,"exit_code":0,"num_turns":2,"duration_ms":8986,"launcher":"sdk"}
//
// source and ref make a row idempotent on (source, ref); a later row kind (voice minutes, TTS
// characters) adds its own source and ref and a `units` object without changing this shape.
// No message content and no tool output goes into a row: only ids, counts and the brand slug.
//
// Attribution, from the session's own broker traffic:
//   task_ids  every task_id the session wrote a result or an ask for (mcp__broker__post_result /
//             ask, or send_message of a type result), in order
//   task_id   the first of those; else the one task envelope the session read, when it read exactly one
//   brand     the `brand` of that task's envelope as read from the broker; else a top-level `brand`
//             on a broker write of the session (post_result body, note, send_message content); else null
//
// Directory: --usage-dir, else RUNNER_USAGE_DIR, else <repo root>/ops/usage when that directory
// exists; else no ledger. A failed write never changes the exit code: one stderr line.

import { appendFileSync, mkdirSync, existsSync, statSync, readFileSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const BROKER_TOOL = /^mcp__broker__(.+)$/;
const RESULT_TOOLS = new Set(["post_result", "ask"]);
const MAX_DEPTH = 8;

export function resolveLedgerDir({ usageDir = "", repoRoot = "" } = {}, env = process.env) {
  if (usageDir) return { dir: resolve(usageDir), create: true };
  if (env.RUNNER_USAGE_DIR) return { dir: resolve(env.RUNNER_USAGE_DIR), create: true };
  if (repoRoot) {
    const d = join(repoRoot, "ops", "usage");
    if (existsSync(d) && statSync(d).isDirectory()) return { dir: d, create: false };
  }
  return null;
}

function tryJson(s) {
  if (typeof s !== "string") return undefined;
  const t = s.trim();
  if (!t.startsWith("{") && !t.startsWith("[")) return undefined;
  try { return JSON.parse(t); } catch { return undefined; }
}

// Every object reachable from v, following strings that are themselves JSON (broker message content).
function* objects(v, depth = 0) {
  if (depth > MAX_DEPTH || v === null || v === undefined) return;
  if (typeof v === "string") { const j = tryJson(v); if (j !== undefined) yield* objects(j, depth + 1); return; }
  if (Array.isArray(v)) { for (const x of v) yield* objects(x, depth + 1); return; }
  if (typeof v !== "object") return;
  yield v;
  for (const x of Object.values(v)) yield* objects(x, depth + 1);
}

// Text of a tool result: a string, or the text blocks of a content array. Broker tools answer with
// JSON, or with "[#id] ts <sender>: {json}" lines; both are reduced to parsed values.
function resultValues(content) {
  const texts = typeof content === "string" ? [content]
    : Array.isArray(content) ? content.filter((b) => b && b.type === "text" && typeof b.text === "string").map((b) => b.text) : [];
  const out = [];
  for (const t of texts) {
    const whole = tryJson(t);
    if (whole !== undefined) { out.push(whole); continue; }
    for (const line of t.split("\n")) {
      const i = line.indexOf("{");
      if (i < 0) continue;
      const j = tryJson(line.slice(i));
      if (j !== undefined) out.push(j);
    }
  }
  return out;
}

const slug = (s) => (typeof s === "string" && /^[A-Za-z0-9_.-]{1,64}$/.test(s) ? s : null);

export class Attribution {
  constructor() {
    this.tasksRead = new Map();  // task_id -> brand | null, as read from task envelopes
    this.written = [];           // task ids the session posted a result or ask for
    this.writeBrand = null;      // first top-level brand on a broker write
    this.brokerTools = new Map(); // tool_use id -> broker tool name
  }

  observe(msg) {
    if (!msg || typeof msg !== "object" || msg.parent_tool_use_id) return;
    const content = msg.message && Array.isArray(msg.message.content) ? msg.message.content : [];
    if (msg.type === "assistant") {
      for (const b of content) {
        if (!b || b.type !== "tool_use" || typeof b.name !== "string") continue;
        const m = b.name.match(BROKER_TOOL);
        if (!m) continue;
        this.brokerTools.set(b.id, m[1]);
        this.observeWrite(m[1], b.input || {});
      }
    } else if (msg.type === "user") {
      for (const b of content) {
        if (!b || b.type !== "tool_result" || !this.brokerTools.has(b.tool_use_id)) continue;
        for (const v of resultValues(b.content)) {
          for (const o of objects(v)) {
            if (o.type === "task" && slug(o.task_id) && !this.tasksRead.has(o.task_id)) this.tasksRead.set(o.task_id, slug(o.brand));
          }
        }
      }
    }
  }

  observeWrite(tool, input) {
    let env = input;
    if (tool === "send_message") env = tryJson(input.content) || {};
    else if (!["post_result", "ask", "post_note"].includes(tool)) return;
    const taskId = slug(env.task_id);
    if (taskId && (RESULT_TOOLS.has(tool) || (tool === "send_message" && env.type === "result")) && !this.written.includes(taskId)) this.written.push(taskId);
    if (!this.writeBrand) {
      const body = env.body && typeof env.body === "object" ? env.body : {};
      this.writeBrand = slug(env.brand) || slug(body.brand);
    }
  }

  resolve() {
    let taskId = this.written[0] || null;
    if (!taskId && this.tasksRead.size === 1) taskId = [...this.tasksRead.keys()][0];
    const brand = (taskId && this.tasksRead.get(taskId)) || this.writeBrand || null;
    return { task_id: taskId, task_ids: [...this.written], brand };
  }
}

const n = (x) => (typeof x === "number" && Number.isFinite(x) ? x : null);

export function buildRow({ session, identity, result, sessionId, attribution, exitCode, now = new Date() }) {
  const u = (result && result.usage) || {};
  const modelUsage = result && result.modelUsage && typeof result.modelUsage === "object"
    ? Object.fromEntries(Object.entries(result.modelUsage).map(([m, x]) => [m, {
        input_tokens: n(x && x.inputTokens), output_tokens: n(x && x.outputTokens),
        cache_read: n(x && x.cacheReadInputTokens), cache_create: n(x && x.cacheCreationInputTokens), cost_usd: n(x && x.costUSD),
      }]))
    : null;
  const sid = (result && result.session_id) || sessionId || null;
  const a = attribution.resolve();
  return {
    v: 1, ts: now.toISOString(), source: "claude", ref: sid,
    ns: identity.ns, worker: identity.as, brand: a.brand, task_id: a.task_id, task_ids: a.task_ids,
    model: session.model, session_id: sid,
    input_tokens: n(u.input_tokens), cache_read: n(u.cache_read_input_tokens), cache_create: n(u.cache_creation_input_tokens),
    output_tokens: n(u.output_tokens), cost_usd: result ? n(result.total_cost_usd) : null, model_usage: modelUsage,
    is_error: result ? Boolean(result.is_error) : true, exit_code: exitCode,
    num_turns: result ? n(result.num_turns) : null, duration_ms: result ? n(result.duration_ms) : null, launcher: "sdk",
  };
}

// Local calendar date, so the file name matches the machine's day (the fleet runs on IST).
export function ledgerFile(dir, now = new Date()) {
  const p = (x) => String(x).padStart(2, "0");
  return join(dir, `${now.getFullYear()}-${p(now.getMonth() + 1)}-${p(now.getDate())}.jsonl`);
}

// Appends the row. Returns the file written, or throws (the caller logs and carries on).
export function appendRow(target, row, now = new Date()) {
  if (target.create) mkdirSync(target.dir, { recursive: true });
  const file = ledgerFile(target.dir, now);
  appendFileSync(file, JSON.stringify(row) + "\n");
  return file;
}

// ── watchdog sessions (claude CLI launcher) ───────────────────────────────────
// watchdog.sh books a CLI session from its captured stream-json output: the same row, launcher "watchdog",
// plus started_at / ended_at (the session's wall-clock span; ts = ended_at). The SDK launcher keeps booking
// its own row in run-worker.mjs, so the watchdog writes one only for the CLI launcher.
//
//   node runner/usage-ledger.mjs watchdog-row --output <file> --ns <ns> --worker <as> --model <model>
//        --exit-code <n> --started <ISO> --ended <ISO> [--end-reason <r>] [--repo-root <dir>] [--usage-dir <dir>] [--no-write]
//
// Prints the session's total_cost_usd (or "null") on stdout for the session-end heartbeat; when there is
// no result event and an estimate could be made, a second line "estimated <usd>". Never exits non-zero for
// a missing or unparsable cost or a failed write: one WARN line on stderr, row cost null.
// --end-reason (timeout | kill-rotation | crash | rate-limited | no-result) lands in the row only when
// there is no result event. Prices for the estimate: see "estimated cost" below.

// ── estimated cost for a session with no result event ────────────────────────
// A session killed by the watchdog (timeout, rotation kill) or one that crashed never prints its result
// event, so total_cost_usd is unknown. Its stream still carries the usage of every API call: each
// `type: assistant` line has message.id, message.model and message.usage, and one API message is spread
// over several lines (one per content block) whose output_tokens grow. Keeping the largest value of each
// field per message id and summing per model gives the session's tokens; pricing them gives an estimate.
// It is a lower bound: a message cut off mid-stream reports fewer output tokens than were billed, and
// calls the CLI makes outside the stream are not seen.
//
// Prices ($ per million tokens, per model, for input / output / cache_read / cache_create) are never
// hard-coded. They are calibrated from the ledger itself: every normal row's model_usage carries a
// model's four token counts with the cost the CLI billed for them, so a least-squares fit per model
// (non-negative, at least CALIBRATION_MIN_ROWS rows) recovers its rates. USAGE_PRICES_FILE (JSON
// {"<model>": {"input": $, "output": $, "cache_read": $, "cache_create": $}}) overrides per model. A model
// with neither goes to unpriced_models and is left out of the sum, never guessed.
//
// The estimate never lands in cost_usd (that stays the billed cost, null here): the row gains
// cost_estimated_usd, cost_estimate {method, prices, messages, unpriced_models, lower_bound, calibration}
// and end_reason. A row with a result event is unchanged.

export const PRICE_FIELDS = ["input", "output", "cache_read", "cache_create"];
const ROW_FIELDS = { input: "input_tokens", output: "output_tokens", cache_read: "cache_read", cache_create: "cache_create" };
export const CALIBRATION_MIN_ROWS = 8;
const STREAM_FIELDS = { input: "input_tokens", output: "output_tokens", cache_read: "cache_read_input_tokens", cache_create: "cache_creation_input_tokens" };

// Per message id: the model and the largest value of each usage field seen on its lines.
function observeUsage(usage, m) {
  const msg = m.message;
  if (!msg || typeof msg !== "object" || typeof msg.id !== "string" || !msg.usage || typeof msg.usage !== "object") return;
  const cur = usage.get(msg.id) || { model: null, input: 0, output: 0, cache_read: 0, cache_create: 0 };
  if (typeof msg.model === "string" && msg.model) cur.model = msg.model;
  for (const f of PRICE_FIELDS) { const v = n(msg.usage[STREAM_FIELDS[f]]); if (v !== null && v > cur[f]) cur[f] = v; }
  usage.set(msg.id, cur);
}

// Solves the square system A x = b (Gauss-Jordan with partial pivoting); null when singular.
function solveLinear(A, b) {
  const k = b.length, M = A.map((r, i) => [...r, b[i]]);
  for (let i = 0; i < k; i++) {
    let p = i;
    for (let r = i + 1; r < k; r++) if (Math.abs(M[r][i]) > Math.abs(M[p][i])) p = r;
    [M[i], M[p]] = [M[p], M[i]];
    if (Math.abs(M[i][i]) < 1e-12) return null;
    for (let r = 0; r < k; r++) if (r !== i) { const f = M[r][i] / M[i][i]; for (let c = i; c <= k; c++) M[r][c] -= f * M[i][c]; }
  }
  return M.map((r, i) => r[k] / r[i]);
}

// Non-negative least squares by elimination: fit, drop the most negative rate (it is set to 0), refit.
// A rate dropped this way, or one whose token type never appears, is not identifiable from the rows.
function fitRates(xs, ys) {
  let active = PRICE_FIELDS.map((_, i) => i).filter(i => xs.some(x => x[i] > 0));
  while (active.length) {
    const A = active.map(i => active.map(j => xs.reduce((a, x) => a + x[i] * x[j], 0)));
    const b = active.map(i => xs.reduce((a, x, r) => a + x[i] * ys[r], 0));
    const w = solveLinear(A, b);
    if (!w) return null;
    const worst = w.reduce((m, v, i) => (v < w[m] ? i : m), 0);
    if (w[worst] >= 0) {
      const rates = Object.fromEntries(PRICE_FIELDS.map(f => [f, 0]));
      active.forEach((i, k) => { rates[PRICE_FIELDS[i]] = w[k]; });
      return rates;
    }
    active = active.filter((_, k) => k !== worst);
  }
  return null;
}

const round6 = (x) => Math.round(x * 1e6) / 1e6;

// Calibrated $/MTok per model from ledger rows that carry a billed cost. Each model also gets the
// fit's median and 95th-percentile relative error on its own rows (rows billed >= $0.01).
export function calibratePrices(rows) {
  const byModel = new Map();
  for (const r of rows) {
    if (!r || n(r.cost_usd) === null || !r.model_usage || typeof r.model_usage !== "object") continue;
    for (const [model, u] of Object.entries(r.model_usage)) {
      const cost = n(u && u.cost_usd);
      if (cost === null) continue;
      const x = PRICE_FIELDS.map(f => (n(u[ROW_FIELDS[f]]) || 0) / 1e6);
      if (!byModel.has(model)) byModel.set(model, { xs: [], ys: [] });
      byModel.get(model).xs.push(x); byModel.get(model).ys.push(cost);
    }
  }
  const out = {};
  for (const [model, { xs, ys }] of byModel) {
    if (xs.length < CALIBRATION_MIN_ROWS) continue;
    const rates = fitRates(xs, ys);
    if (!rates) continue;
    const errs = xs.map((x, r) => (ys[r] >= 0.01 ? Math.abs(PRICE_FIELDS.reduce((a, f, i) => a + x[i] * rates[f], 0) - ys[r]) / ys[r] : null))
      .filter(e => e !== null).sort((a, b) => a - b);
    const pct = (q) => (errs.length ? round6(errs[Math.min(errs.length - 1, Math.floor(errs.length * q))] * 100) : null);
    out[model] = { ...Object.fromEntries(PRICE_FIELDS.map(f => [f, round6(rates[f])])), rows: xs.length, median_err_pct: pct(0.5), p95_err_pct: pct(0.95) };
  }
  return out;
}

// Every row of every *.jsonl in dir (bad lines skipped).
export function readLedgerRows(dir) {
  const rows = [];
  let files = [];
  try { files = readdirSync(dir).filter(f => f.endsWith(".jsonl")); } catch { return rows; }
  for (const f of files) {
    let text = "";
    try { text = readFileSync(join(dir, f), "utf8"); } catch { continue; }
    for (const line of text.split("\n")) { if (!line.trim()) continue; try { rows.push(JSON.parse(line)); } catch { /* skip */ } }
  }
  return rows;
}

// The price table for an estimate: calibrated from the ledger dir, overridden per model by
// USAGE_PRICES_FILE. `source` names what went in ("calibrated", "file:<path>", both, or "none").
export function loadPrices({ ledgerDir = null, pricesFile = "" } = {}, warn = () => {}) {
  const table = {}, sources = [];
  if (ledgerDir) {
    const cal = calibratePrices(readLedgerRows(ledgerDir));
    if (Object.keys(cal).length) { Object.assign(table, cal); sources.push("calibrated"); }
  }
  if (pricesFile) {
    try {
      const j = JSON.parse(readFileSync(pricesFile, "utf8"));
      let used = 0;
      for (const [model, p] of Object.entries(j && typeof j === "object" ? j : {})) {
        if (!p || PRICE_FIELDS.some(f => n(p[f]) === null || p[f] < 0)) { warn(`USAGE_PRICES_FILE: ${model} needs non-negative numbers for ${PRICE_FIELDS.join(", ")} — ignored`); continue; }
        table[model] = { ...Object.fromEntries(PRICE_FIELDS.map(f => [f, p[f]])), source: "file" };
        used++;
      }
      if (used) sources.push(`file:${pricesFile}`);
    } catch (e) { warn(`USAGE_PRICES_FILE not readable (${pricesFile}): ${e.code || e.message}`); }
  }
  return { table, source: sources.join("+") || "none" };
}

// Rates for a model id: exact, else without a date suffix (-YYYYMMDD) or a [1m] context tag.
export function priceFor(table, model) {
  if (!model) return null;
  if (table[model]) return table[model];
  const base = model.replace(/\[[^\]]*\]$/, "").replace(/-\d{8}$/, "");
  if (table[base]) return table[base];
  for (const [k, v] of Object.entries(table)) if (k.replace(/-\d{8}$/, "") === base) return v;
  return null;
}

// usage: Map(message id → {model, input, output, cache_read, cache_create}) from scanSessionOutput.
export function estimateCost(usage, prices) {
  const byModel = {};
  for (const u of usage.values()) {
    const m = u.model || "unknown";
    const t = byModel[m] || (byModel[m] = { messages: 0, input: 0, output: 0, cache_read: 0, cache_create: 0 });
    t.messages++;
    for (const f of PRICE_FIELDS) t[f] += u[f];
  }
  let usd = 0, priced = 0;
  const unpriced = [], perModel = {};
  for (const [m, t] of Object.entries(byModel)) {
    const p = priceFor(prices.table, m);
    if (!p) { unpriced.push(m); perModel[m] = null; continue; }
    const c = PRICE_FIELDS.reduce((a, f) => a + t[f] * p[f] / 1e6, 0);
    perModel[m] = round6(c); usd += c; priced++;
  }
  return { usd: priced ? round6(usd) : null, messages: usage.size, unpriced_models: unpriced.sort(), by_model: byModel, per_model_usd: perModel };
}

// The session's result event, attribution and per-message usage from stream-json text (one JSON object per line).
export function scanSessionOutput(text) {
  const attribution = new Attribution();
  const usage = new Map();
  let result = null, sessionId = null;
  for (const line of String(text || "").split("\n")) {
    if (line[0] !== "{") continue;
    let m; try { m = JSON.parse(line); } catch { continue; }
    if (!m || typeof m !== "object") continue;
    if (typeof m.session_id === "string" && /^[\w-]+$/.test(m.session_id)) sessionId = m.session_id;
    if (m.type === "result") result = m;
    else { attribution.observe(m); if (m.type === "assistant") observeUsage(usage, m); }
  }
  return { result, sessionId, attribution, usage };
}

// Every reason watchdog.sh record_session_cost passes; done-idle covers both the post-result grace end and
// the headless orchestrator idle end (WATCHDOG_ORCH_IDLE_S), which the watchdog books as DONE_IDLE too.
export const END_REASONS = new Set(["timeout", "kill-rotation", "crash", "rate-limited", "transient", "no-result", "done-idle"]);

// prices: loadPrices() output, or a function returning it; consulted only when there is no result event.
export function buildWatchdogRow({ text, ns, worker, model, exitCode, startedAt, endedAt, endReason = null, prices = null }) {
  const { result, sessionId, attribution, usage } = scanSessionOutput(text);
  const ended = new Date(endedAt), started = new Date(startedAt);
  const row = buildRow({ session: { model }, identity: { ns, as: worker }, result, sessionId, attribution, exitCode, now: ended });
  const out = { ...row, launcher: "watchdog", started_at: isNaN(started) ? null : started.toISOString(), ended_at: row.ts };
  if (result) return out;
  if (typeof prices === "function") prices = prices();
  // No result event: token counts from the stream (still counts), cost_usd stays null, the estimate beside it.
  const est = estimateCost(usage, prices || { table: {}, source: "none" });
  if (usage.size) {
    const tot = (f) => Object.values(est.by_model).reduce((a, t) => a + t[f], 0);
    out.input_tokens = tot("input"); out.cache_read = tot("cache_read"); out.cache_create = tot("cache_create"); out.output_tokens = tot("output");
    out.model_usage = Object.fromEntries(Object.entries(est.by_model).map(([m, t]) => [m, {
      input_tokens: t.input, output_tokens: t.output, cache_read: t.cache_read, cache_create: t.cache_create, cost_usd: null, cost_estimated_usd: est.per_model_usd[m],
    }]));
  }
  const calibration = {};
  for (const m of Object.keys(est.by_model)) {
    const p = prices ? priceFor(prices.table, m) : null;
    if (p) calibration[m] = p.source === "file" ? { source: "file" } : { rows: p.rows, median_err_pct: p.median_err_pct, p95_err_pct: p.p95_err_pct };
  }
  out.cost_estimated_usd = est.usd;
  out.cost_estimate = {
    method: "stream-usage x per-model rates", prices: prices ? prices.source : "none", messages: est.messages,
    unpriced_models: est.unpriced_models, lower_bound: true, calibration,
  };
  out.end_reason = END_REASONS.has(endReason) ? endReason : null;
  return out;
}

function cli(argv) {
  const opt = (name) => { const i = argv.indexOf(`--${name}`); return i >= 0 && i + 1 < argv.length ? argv[i + 1] : ""; };
  const warn = (m) => process.stderr.write(`[usage-ledger] WARN: ${m}\n`);
  if (argv[0] !== "watchdog-row") { process.stderr.write("usage: usage-ledger.mjs watchdog-row --output <file> --ns <ns> --worker <as> --model <m> --exit-code <n> --started <ISO> --ended <ISO> [--end-reason <r>] [--repo-root <dir>] [--usage-dir <dir>] [--no-write]\n"); return 2; }
  let text = "";
  try { text = readFileSync(opt("output"), "utf8"); } catch (e) { warn(`session output not readable (${opt("output")}): ${e.code || e.message}`); }
  const exit = parseInt(opt("exit-code"), 10);
  const target = resolveLedgerDir({ usageDir: opt("usage-dir"), repoRoot: opt("repo-root") });
  // Calibration reads the ledger the row goes to (also under --no-write: the sdk launcher only reads the cost).
  const prices = () => loadPrices({ ledgerDir: target && existsSync(target.dir) ? target.dir : null, pricesFile: process.env.USAGE_PRICES_FILE || "" }, warn);
  const row = buildWatchdogRow({ text, ns: opt("ns"), worker: opt("worker"), model: opt("model") || null,
    exitCode: Number.isInteger(exit) ? exit : null, startedAt: opt("started"), endedAt: opt("ended") || new Date().toISOString(),
    endReason: opt("end-reason") || null, prices });
  if (row.cost_usd === null) {
    warn("no total_cost_usd in the session output (no result event) — cost recorded as null");
    const e = row.cost_estimate;
    if (row.cost_estimated_usd !== null) warn(`estimated cost $${row.cost_estimated_usd} from ${e.messages} streamed message(s), prices ${e.prices}${e.unpriced_models.length ? `, unpriced: ${e.unpriced_models.join(",")}` : ""} — booked as cost_estimated_usd`);
    else if (e.messages) warn(`no estimate: no price for ${e.unpriced_models.join(",")} (prices ${e.prices}; set USAGE_PRICES_FILE)`);
  }
  process.stdout.write(`${row.cost_usd === null ? "null" : row.cost_usd}\n`);
  if (row.cost_usd === null && typeof row.cost_estimated_usd === "number") process.stdout.write(`estimated ${row.cost_estimated_usd}\n`);
  if (argv.includes("--no-write")) return 0;
  if (!target) return 0;
  try { appendRow(target, row, new Date(row.ts)); } catch (e) { warn(`usage ledger write failed (${target.dir}): ${e.code || e.message}`); }
  return 0;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) process.exitCode = cli(process.argv.slice(2));
