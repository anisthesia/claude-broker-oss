// Spend patrol: once an hour, compares each opted-in namespace's spend in the last complete hour with the
// trailing 7-day average of the same hour of day, and tells the namespace when it jumps.
//
//   > 3x the average   one type:finding on <ns>-notes (valid against schemas/notes.json)
//   >= 10x             also one type:question on <ns>-orchestrator
//   both need the hour's spend >= SPEND_PATROL_MIN_USD (default $2): a jump from cents to cents is not news
//   no baseline        under 7 days of history, or a zero average: never alerts (there is no ratio to judge)
//
// Each alert is deduped per namespace per hour by its task_id, spend-patrol-<ns>-<YYYY-MM-DDTHH> (UTC hour
// start), looked up on the target channel before posting, so a rerun of the same hour posts nothing new.
//
// Sources (docs: runner/README.md "Spend patrol"):
//   1. usage ledger JSONL dirs (SPEND_PATROL_LEDGER_DIRS, colon list; runner/usage-ledger.mjs rows): primary.
//      A row is one session's total cost_usd, spread over the session's span [started_at, ts] in proportion to
//      the time spent in each hour (no started_at: ts - duration_ms; neither: all of it in the hour of ts).
//      A session with no result event (killed or crashed) has cost_usd null and, when its stream allowed one,
//      cost_estimated_usd: that counts too and is shown apart (est$). A row with neither is reported as uncosted.
//   2. <ns>-telemetry heartbeats with cost_since_start.estimated_usd: last hour only, a supplement that covers
//      in-flight sessions (no ledger row yet). The value is cumulative per session, so the hour's spend is the
//      latest value in the hour minus the session's value at the hour's start, never a sum of totals. That
//      start value is the latest beat before the hour; without one (upsert_heartbeat and telemetry compaction
//      often leave a single row per sender) it is interpolated linearly from the session's start, bounded by
//      the worker's previous session end (a session-end/idle-exit beat or a ledger row); with no bound at all
//      the whole cumulative cost lands in the hour. A session that has a ledger row is skipped here, so it is
//      never counted twice. Telemetry is pruned at 48h and compacted, so it never feeds the baseline.
//
// It never stops a worker, touches a key or restarts anything. Its only writes are those notes/questions,
// through the broker (POST /messages); reads go through MCP read_messages with no worker= (no cursor moves).
//
// Env: SPEND_PATROL_NAMESPACES (comma list; empty = exit 0, nothing done), SPEND_PATROL_LEDGER_DIRS,
//      SPEND_PATROL_MIN_USD, BROKER_URL (default http://localhost:8080), BROKER_SECRET (else SHARED_SECRET).
// Flags: --dry-run (print the table, write nothing), --now=<ISO> (pretend it is then), --json (table as JSON).
// Exit: 0 ok; 1 the broker failed while an alert had to be posted; 2 bad arguments.
import { readdirSync, readFileSync, existsSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { brokerBase, parseRows } from "./orchestrate.mjs";

export const PATROL_SENDER = "spend-patrol";
export const HOUR = 3600_000;
export const DAY = 24 * HOUR;
export const BASELINE_DAYS = 7;
export const FINDING_RATIO = 3;
export const QUESTION_RATIO = 10;
export const DEFAULT_MIN_USD = 2;

const round = (x, d = 4) => Math.round(x * 10 ** d) / 10 ** d;
const num = (x) => (typeof x === "number" && Number.isFinite(x) ? x : typeof x === "string" && x.trim() && Number.isFinite(+x) ? +x : null);

// ── config ────────────────────────────────────────────────────────────────────

export function parseConfig(argv = process.argv.slice(2), env = process.env) {
  const cfg = {
    namespaces: String(env.SPEND_PATROL_NAMESPACES || "").split(",").map(s => s.trim()).filter(Boolean),
    ledgerDirs: String(env.SPEND_PATROL_LEDGER_DIRS || "").split(":").map(s => s.trim()).filter(Boolean),
    minUsd: DEFAULT_MIN_USD,
    brokerUrl: env.BROKER_URL || "http://localhost:8080",
    secret: env.BROKER_SECRET || env.SHARED_SECRET || "",
    dryRun: false, json: false, now: new Date(),
  };
  if (env.SPEND_PATROL_MIN_USD !== undefined && env.SPEND_PATROL_MIN_USD !== "") {
    const m = num(env.SPEND_PATROL_MIN_USD);
    if (m === null || m < 0) throw new Error(`SPEND_PATROL_MIN_USD must be a number >= 0, got '${env.SPEND_PATROL_MIN_USD}'`);
    cfg.minUsd = m;
  }
  for (const a of argv) {
    if (a === "--dry-run") cfg.dryRun = true;
    else if (a === "--json") cfg.json = true;
    else if (a.startsWith("--now=")) {
      const t = new Date(a.slice(6));
      if (isNaN(t.getTime())) throw new Error(`bad --now: ${a.slice(6)}`);
      cfg.now = t;
    } else throw new Error(`unknown argument: ${a}`);
  }
  return cfg;
}

// The last complete hour: [start, start + 1h). Hours are aligned to the epoch (UTC), which for IST
// (+05:30) means hh:30 local; the same hour on earlier days is start - d * 24h.
export const lastHourStart = (now) => Math.floor(now.getTime() / HOUR) * HOUR - HOUR;
export const hourKey = (ms) => new Date(ms).toISOString().slice(0, 13);
export const alertTaskId = (ns, hourStart) => `spend-patrol-${ns}-${hourKey(hourStart)}`;

// ── sources ───────────────────────────────────────────────────────────────────

// Usage-ledger rows with a cost, deduped on (source, ref) (else session_id), from every *.jsonl in the dirs.
// The cost is the billed cost_usd, else cost_estimated_usd (a session with no result event: timeout, rotation
// kill, crash; usage-ledger.mjs) with `estimated: true`. A claude session row with neither is not dropped: it
// goes to `uncosted` (same shape, cost null) so the report can show it. Bad lines, unreadable files and
// cost-less rows of other sources (voice units) are skipped (counted in `skipped`).
export function readLedger(dirs) {
  const seen = new Set(), rows = [], uncosted = [];
  let skipped = 0;
  for (const dir of dirs) {
    let files = [];
    try { files = readdirSync(dir).filter(f => f.endsWith(".jsonl")).sort(); } catch { skipped++; continue; }
    for (const f of files) {
      let text = "";
      try { text = readFileSync(join(dir, f), "utf8"); } catch { skipped++; continue; }
      for (const line of text.split("\n")) {
        if (!line.trim()) continue;
        let r; try { r = JSON.parse(line); } catch { skipped++; continue; }
        const ts = Date.parse(r?.ts);
        if (!r || typeof r.ns !== "string" || isNaN(ts)) { skipped++; continue; }
        const billed = num(r.cost_usd), est = billed === null ? num(r.cost_estimated_usd) : null;
        // Uncosted is a claude session concern; another source's row without a cost (voice units) is skipped as before.
        if (billed === null && est === null && (r.source || "claude") !== "claude") { skipped++; continue; }
        const key = `${r.source || "claude"}:${r.ref || r.session_id || `${f}:${rows.length + uncosted.length}`}`;
        if (seen.has(key)) continue;
        seen.add(key);
        const started = Date.parse(r.started_at), dur = num(r.duration_ms);
        const start = Math.min(ts, !isNaN(started) ? started : dur !== null && dur > 0 ? ts - dur : ts);
        const out = { ns: r.ns, ts, start, cost: billed ?? est, estimated: est !== null, session_id: r.session_id || r.ref || null,
          worker: r.worker || null, end_reason: typeof r.end_reason === "string" ? r.end_reason : null };
        (out.cost === null ? uncosted : rows).push(out);
      }
    }
  }
  return { rows, skipped, uncosted };
}

// The part of a ledger row's cost that falls in [a, b): prorated over [start, ts]; a row without a span
// (start missing or equal to ts) counts whole in the window that holds its ts.
export function costIn(r, a, b) {
  const start = typeof r.start === "number" && r.start < r.ts ? r.start : r.ts;
  if (start === r.ts) return r.ts >= a && r.ts < b ? r.cost : 0;
  const overlap = Math.min(b, r.ts) - Math.max(a, start);
  return overlap > 0 ? r.cost * overlap / (r.ts - start) : 0;
}

const END_STATES = new Set(["session-end", "idle-exit"]);

// Heartbeats [{sender, content}] → per-session cost spent inside [start, end). Keyed by session_id, else sender.
// Sessions in `exclude` (ledger session ids) are skipped. `priorEnds` (worker → [ms]) adds session ends known
// from elsewhere (the ledger) as bounds on when a session without an earlier beat started.
export function telemetryDeltas(heartbeats, start, end, exclude = new Set(), priorEnds = new Map()) {
  const bySession = new Map(), ends = new Map();
  const addEnd = (w, ts) => { if (!ends.has(w)) ends.set(w, []); ends.get(w).push(ts); };
  for (const [w, list] of priorEnds) for (const ts of list) addEnd(w, ts);
  for (const h of heartbeats) {
    const c = h.content;
    if (!c || typeof c !== "object") continue;
    const ts = Date.parse(c.ts || c.at);
    if (isNaN(ts) || ts >= end) continue;
    const worker = c.from || h.sender;
    // The usage ledger's name for this worker when it is not the heartbeat sender (watchdog.sh LEDGER_ALIAS).
    const alias = typeof c.context?.ledger_worker === "string" && c.context.ledger_worker !== worker ? c.context.ledger_worker : null;
    if (END_STATES.has(c.activity?.state ?? c.state)) addEnd(worker, ts);
    const usd = num(c.cost_since_start?.estimated_usd);
    if (usd === null) continue;
    const key = c.session_id || `sender:${h.sender}`;
    if (c.session_id && exclude.has(c.session_id)) continue;
    const s = bySession.get(key) || { key, worker, alias, startedAt: null, before: null, first: null, last: null };
    s.alias ||= alias;
    const started = Date.parse(c.context?.started_at); // session launch, sent with every cost (watchdog.sh emit_heartbeat)
    if (!isNaN(started) && started <= ts && ts >= start) s.startedAt = Math.max(s.startedAt ?? -Infinity, started);
    if (ts < start) { if (!s.before || ts > s.before.ts) s.before = { ts, usd }; }
    else {
      if (!s.first || ts < s.first.ts) s.first = { ts, usd };
      if (!s.last || ts > s.last.ts) s.last = { ts, usd };
    }
    bySession.set(key, s);
  }
  const out = [];
  for (const s of bySession.values()) {
    if (!s.last) continue;
    if (s.before && s.before.usd <= s.last.usd) { out.push({ key: s.key, worker: s.worker, usd: s.last.usd - s.before.usd }); continue; }
    // No beat before the hour, or a drop (a new session reused the sender key): the value at the hour's start
    // is unknown, so assume linear spend since the session began. It began after the worker's latest known
    // session end before its first beat (a dropped-from beat is one too); with no such bound, at or after start.
    // Ends count under the heartbeat sender and under its ledger_worker alias (ledger rows use that name).
    let bound = s.before ? s.before.ts : -Infinity;
    for (const ts of [...(ends.get(s.worker) || []), ...(s.alias ? ends.get(s.alias) || [] : [])]) if (ts < s.first.ts && ts > bound) bound = ts;
    // A beat's started_at is the session's exact launch: it bounds tighter than any earlier end.
    if (s.startedAt !== null && s.startedAt > bound) bound = s.startedAt;
    const usd = Number.isFinite(bound) && bound < start ?s.last.usd * (s.last.ts - start) / (s.last.ts - bound) : s.last.usd;
    out.push({ key: s.key, worker: s.worker, usd: Math.max(0, usd) });
  }
  return out;
}

// ── the computation ───────────────────────────────────────────────────────────

// One namespace: spend in the hour, the 7 same-hour spends before it, coverage and the decision.
// Estimated ledger rows (no result event) count like billed ones and are also reported apart as
// estimated_usd. Uncosted rows (neither figure) cannot be summed: they are reported as sessions and
// wall-minutes in the hour (span overlap), plus the namespace's total over the whole ledger.
export function evaluate({ ns, ledgerRows, uncostedRows = [], telemetry = [], telemetryOk = true, hourStart, minUsd = DEFAULT_MIN_USD }) {
  const mine = ledgerRows.filter(r => r.ns === ns);
  const hourSpend = (s) => mine.reduce((a, r) => a + costIn(r, s, s + HOUR), 0);
  const ledgerSpend = hourSpend(hourStart);
  const estimatedSpend = mine.filter(r => r.estimated).reduce((a, r) => a + costIn(r, hourStart, hourStart + HOUR), 0);
  const unc = uncostedRows.filter(r => r.ns === ns);
  const hourEnd = hourStart + HOUR;
  const uncHour = unc.filter(r => (r.start < r.ts ? r.start < hourEnd && r.ts > hourStart : r.ts >= hourStart && r.ts < hourEnd));
  const uncMinutes = uncHour.reduce((a, r) => a + Math.max(0, Math.min(hourEnd, r.ts) - Math.max(hourStart, r.start)), 0) / 60000;
  const ledgerSessions = new Set(mine.map(r => r.session_id).filter(Boolean));
  const telemetrySpend = telemetry.reduce((a, t) => a + t.usd, 0);
  const spend = ledgerSpend + telemetrySpend;

  const earliest = mine.length ? Math.min(...mine.map(r => r.ts)) : null;
  const historyDays = earliest === null ? 0 : Math.max(0, (hourStart - earliest) / DAY);
  const days = [];
  for (let d = 1; d <= BASELINE_DAYS; d++) days.push(hourSpend(hourStart - d * DAY));
  const hasHistory = earliest !== null && earliest <= hourStart - BASELINE_DAYS * DAY;
  const avg = hasHistory ? days.reduce((a, x) => a + x, 0) / BASELINE_DAYS : null;
  const ratio = avg ? spend / avg : null;

  const d = decide({ spend, avg, minUsd });
  const sources = [mine.length ? "ledger" : null, telemetry.length ? "telemetry" : null].filter(Boolean);
  return {
    ns, hour: hourKey(hourStart), spend_usd: round(spend), ledger_usd: round(ledgerSpend), estimated_usd: round(estimatedSpend), telemetry_usd: round(telemetrySpend),
    avg_usd: avg === null ? null : round(avg), ratio: ratio === null ? null : round(ratio, 2), same_hour_usd: days.map(x => round(x)),
    coverage: { history_days: round(historyDays, 1), ledger_rows: mine.length, ledger_sessions: ledgerSessions.size,
      telemetry_sessions: telemetry.length, telemetry: telemetryOk ? "read" : "unavailable", sources: sources.length ? sources : ["none"] },
    uncosted: { hour_sessions: uncHour.length, hour_wall_min: round(uncMinutes, 1), total_sessions: unc.length,
      end_reasons: [...new Set(uncHour.map(r => r.end_reason || "unknown"))].sort() },
    level: d.level, reason: d.reason,
  };
}

// level: ok | no-baseline | below-floor | finding | question (question implies a finding too).
export function decide({ spend, avg, minUsd = DEFAULT_MIN_USD }) {
  if (avg === null || avg === undefined) return { level: "no-baseline", reason: `under ${BASELINE_DAYS} days of history` };
  if (!(avg > 0)) return { level: "no-baseline", reason: "zero same-hour average" };
  const ratio = spend / avg;
  if (ratio <= FINDING_RATIO) return { level: "ok", reason: `${ratio.toFixed(2)}x` };
  if (spend < minUsd) return { level: "below-floor", reason: `${ratio.toFixed(2)}x but $${spend.toFixed(2)} < floor $${minUsd}` };
  if (ratio >= QUESTION_RATIO) return { level: "question", reason: `${ratio.toFixed(2)}x >= ${QUESTION_RATIO}x` };
  return { level: "finding", reason: `${ratio.toFixed(2)}x > ${FINDING_RATIO}x` };
}

// ── envelopes ─────────────────────────────────────────────────────────────────

const evidenceOf = (r) => `spend-patrol ${r.hour}:00Z ns=${r.ns} spend=$${r.spend_usd} (ledger $${r.ledger_usd} + telemetry $${r.telemetry_usd}) ` +
  `avg7=$${r.avg_usd} ratio=${r.ratio}x same-hour=[${r.same_hour_usd.join(",")}] history=${r.coverage.history_days}d ` +
  `sources=${r.coverage.sources.join("+")} ledger_sessions=${r.coverage.ledger_sessions} telemetry_sessions=${r.coverage.telemetry_sessions}` +
  (r.estimated_usd ? ` estimated=$${r.estimated_usd}` : "") +
  (r.uncosted?.hour_sessions ? ` uncosted=${r.uncosted.hour_sessions} session(s) ${r.uncosted.hour_wall_min}min` : "");

export function findingEnvelope(r, hourStart) {
  return {
    type: "finding", from: PATROL_SENDER, to: "orchestrator",
    subject: `Spend jump: ${r.ns} $${r.spend_usd.toFixed(2)} in hour ${r.hour}Z, ${r.ratio}x the 7-day same-hour average`.slice(0, 120),
    summary: `Namespace ${r.ns} spent $${r.spend_usd.toFixed(2)} in the hour from ${r.hour}:00Z against a trailing 7-day same-hour average of $${r.avg_usd.toFixed(2)} (${r.ratio}x). Check which sessions ran and whether a worker is looping.`.slice(0, 400),
    scope: [r.ns, "spend"],
    evidence: evidenceOf(r).slice(0, 1000),
    confidence: "confirmed",
    task_id: alertTaskId(r.ns, hourStart),
  };
}

export function questionEnvelope(r, hourStart) {
  return {
    type: "question", task_id: alertTaskId(r.ns, hourStart), from: PATROL_SENDER, to: "orchestrator",
    subject: `Spend ${r.ratio}x normal in ${r.ns} (hour ${r.hour}Z): stop or keep going?`,
    body: {
      question: `Namespace ${r.ns} spent $${r.spend_usd.toFixed(2)} in the hour from ${r.hour}:00Z, ${r.ratio}x its 7-day same-hour average ($${r.avg_usd.toFixed(2)}). The patrol stops nothing: is this spend expected, or should a worker be stopped?`,
      spend_usd: r.spend_usd, avg_usd: r.avg_usd, ratio: r.ratio, coverage: r.coverage,
    },
  };
}

// ── broker client ─────────────────────────────────────────────────────────────

export async function connectBroker({ url, secret }) {
  const base = brokerBase(url);
  const headers = secret ? { Authorization: `Bearer ${secret}` } : {};
  const client = new Client({ name: PATROL_SENDER, version: "1.0.0" });
  await client.connect(new StreamableHTTPClientTransport(new URL(`${base}/mcp`), { requestInit: { headers } }));
  const read = async (args) => {
    const r = await client.callTool({ name: "read_messages", arguments: args });
    const text = r.content?.[0]?.text ?? "";
    if (r.isError) throw new Error(`read_messages ${args.channel}: ${text}`);
    return parseRows(text);
  };
  return {
    base,
    // Newest 500 heartbeats; no worker=, so no cursor is created or moved.
    telemetry: (ns) => read({ channel: `${ns}-telemetry`, limit: 500 }),
    // Whether the patrol already posted this task_id as `type` on the channel.
    posted: async (channel, type, taskId) => (await read({ channel, filter_sender: PATROL_SENDER, filter_type: type, limit: 500 }))
      .some(m => m.content?.task_id === taskId),
    post: async (channel, content) => {
      const res = await fetch(`${base}/messages`, {
        method: "POST", headers: { ...headers, "Content-Type": "application/json" },
        body: JSON.stringify({ channel, sender: PATROL_SENDER, content: JSON.stringify(content) }),
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(`POST /messages ${channel}: ${res.status} ${data.error || ""}`.trim());
      return data;
    },
    close: () => client.close().catch(() => {}),
  };
}

// ── run ───────────────────────────────────────────────────────────────────────

// Returns { rows, posts, errors }. `broker` may be null (unreachable): telemetry is then "unavailable"
// and any alert that has to be posted becomes an error.
export async function patrol(cfg, broker, log = () => {}) {
  const hourStart = lastHourStart(cfg.now);
  const ledger = readLedger(cfg.ledgerDirs);
  if (ledger.skipped) log(`ledger: skipped ${ledger.skipped} unreadable line(s)/file(s)`);
  const est = ledger.rows.filter(r => r.estimated).length;
  if (est) log(`ledger: ${est} row(s) costed from an estimate (no result event)`);
  if (ledger.uncosted.length) log(`ledger: ${ledger.uncosted.length} session row(s) with no billed or estimated cost (see the uncosted column)`);
  const rows = [], posts = [], errors = [];
  for (const ns of cfg.namespaces) {
    let telemetry = [], telemetryOk = false;
    if (broker) {
      try {
        const mine = ledger.rows.filter(r => r.ns === ns);
        const exclude = new Set(mine.filter(r => r.session_id).map(r => r.session_id));
        const priorEnds = new Map();
        for (const r of mine) if (r.worker) priorEnds.set(r.worker, [...(priorEnds.get(r.worker) || []), r.ts]);
        telemetry = telemetryDeltas(await broker.telemetry(ns), hourStart, hourStart + HOUR, exclude, priorEnds).filter(t => t.usd > 0);
        telemetryOk = true;
      } catch (e) { log(`telemetry ${ns}: ${e.message}`); }
    }
    const r = evaluate({ ns, ledgerRows: ledger.rows, uncostedRows: ledger.uncosted, telemetry, telemetryOk, hourStart, minUsd: cfg.minUsd });
    rows.push(r);
    if (cfg.dryRun || (r.level !== "finding" && r.level !== "question")) continue;
    const wanted = [{ channel: `${ns}-notes`, type: "finding", env: findingEnvelope(r, hourStart) }];
    if (r.level === "question") wanted.push({ channel: `${ns}-orchestrator`, type: "question", env: questionEnvelope(r, hourStart) });
    for (const w of wanted) {
      try {
        if (!broker) throw new Error("broker unreachable");
        if (await broker.posted(w.channel, w.type, w.env.task_id)) { posts.push({ channel: w.channel, type: w.type, task_id: w.env.task_id, deduped: true }); continue; }
        const out = await broker.post(w.channel, w.env);
        posts.push({ channel: w.channel, type: w.type, task_id: w.env.task_id, id: out.id, ...(out.warn ? { warn: out.warn } : {}) });
      } catch (e) { errors.push(`${w.channel} ${w.type}: ${e.message}`); }
    }
  }
  return { hour: hourKey(hourStart), rows, posts, errors };
}

export function formatTable(result) {
  // est$: the part of ledger$ that is estimated (sessions with no result event). uncosted: sessions in the hour
  // with no billed or estimated cost, as count/wall-minutes, then the namespace's ledger total after the slash.
  const head = ["ns", "hour(UTC)", "spend$", "ledger$", "est$", "telem$", "avg7$", "ratio", "level", "history_d", "sources", "sessions(l/t)", "telemetry", "uncosted(h/min/all)"];
  const lines = result.rows.map(r => [r.ns, r.hour, r.spend_usd.toFixed(2), r.ledger_usd.toFixed(2), (r.estimated_usd ?? 0).toFixed(2), r.telemetry_usd.toFixed(2),
    r.avg_usd === null ? "-" : r.avg_usd.toFixed(2), r.ratio === null ? "-" : `${r.ratio}x`, r.level, String(r.coverage.history_days),
    r.coverage.sources.join("+"), `${r.coverage.ledger_sessions}/${r.coverage.telemetry_sessions}`, r.coverage.telemetry,
    r.uncosted ? `${r.uncosted.hour_sessions}/${r.uncosted.hour_wall_min}/${r.uncosted.total_sessions}` : "-"]);
  const w = head.map((h, i) => Math.max(h.length, ...lines.map(l => l[i].length)));
  const fmt = (l) => l.map((c, i) => c.padEnd(w[i])).join("  ").trimEnd();
  return [fmt(head), ...lines.map(fmt)].join("\n");
}

async function main() {
  let cfg;
  try { cfg = parseConfig(); } catch (e) { console.error(`[spend-patrol] ${e.message}`); process.exit(2); }
  const log = (m) => console.error(`[spend-patrol] ${m}`);
  if (!cfg.namespaces.length) { log("SPEND_PATROL_NAMESPACES is empty: nothing to do"); return 0; }
  for (const d of cfg.ledgerDirs) if (!existsSync(d)) log(`ledger dir missing: ${d}`);
  let broker = null;
  try { broker = await connectBroker({ url: cfg.brokerUrl, secret: cfg.secret }); }
  catch (e) { log(`broker ${brokerBase(cfg.brokerUrl)} unreachable: ${e.message}`); }
  try {
    const result = await patrol(cfg, broker, log);
    if (cfg.json) console.log(JSON.stringify({ dry_run: cfg.dryRun, ...result }));
    else {
      console.log(formatTable(result));
      if (cfg.dryRun) console.log("(dry run: nothing posted)");
      for (const p of result.posts) console.log(`${p.deduped ? "already posted" : `posted #${p.id}`}: ${p.type} ${p.channel} ${p.task_id}${p.warn ? ` (${p.warn})` : ""}`);
    }
    for (const e of result.errors) log(`ERROR ${e}`);
    return result.errors.length ? 1 : 0;
  } finally { if (broker) await broker.close(); }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().then(code => process.exit(code), e => { console.error(`[spend-patrol] FATAL: ${e.message}`); process.exit(1); });
}
