// Message bus, read formatting, filtered fetches, open-question scan and background pruning.
import { EventEmitter } from "events";
import { MAX_CONTENT_BYTES, PRUNE_INTERVAL_MS, PRUNE_MAX_AGE_MS, PRUNE_EXEMPT, PRUNE_SIGNAL_TYPES, PRUNE_SIGNAL_MAX_AGE_MS, REPLY_TYPES, HEARTBEAT_TRANSIENT_STATES } from "./config.js";
import { metrics, setInsertGuard, stmtSelect, stmtSelectFilter, getMultiSenderStmt, stmtPruneAllOld, stmtPruneSignalOld, stmtDeleteTransientHeartbeats, stmtQuestions, stmtQuestionReplyRows, stmtQuestionPointers, stmtQuestionTaskRows, stmtChannelHasRows, getFeedStmt, db, JC } from "./db.js";
import { nsOf } from "./util.js";
import { getNamespace } from "./namespaces.js";
import { requestContext, orchestratorNames } from "./auth.js";

// ── Helpers ───────────────────────────────────────────────────────────────────

// Reject channel names containing control characters or newlines (prevents log injection).
export function isValidChannelName(ch) {
  return /^[^\x00-\x1f\x7f]+$/.test(ch);
}

// ── Message bus ───────────────────────────────────────────────────────────────

export const messageBus = new EventEmitter();
messageBus.setMaxListeners(0);

// Write-size cap shared by every write path. Returns an error string, or null when content fits.
export function contentSizeError(content) {
  const bytes = Buffer.byteLength(content, "utf8");
  if (bytes <= MAX_CONTENT_BYTES) return null;
  return `content is ${bytes} bytes, over the broker cap MAX_CONTENT_BYTES=${MAX_CONTENT_BYTES}. Put large output in a file (body.output_ref) or the repo and reference it (refs), and keep the envelope to headline fields — readers fetch single fields with get_message(channel, id, path).`;
}

// Resolve a dot/bracket path ("body.commits[0].sha", 'body["a.b"]', optional leading "$.") against a
// parsed value. Returns { ok:true, value } or { ok:false, error } naming the first missing segment.
export function resolvePath(root, path) {
  const segs = [];
  const re = /\.?([^.[\]]+)|\[(\d+)\]|\[\s*(["'])((?:\\.|(?!\3).)*)\3\s*\]/gy;
  let src = path.trim().replace(/^\$\.?/, ""), m;
  re.lastIndex = 0;
  while (re.lastIndex < src.length) {
    const at = re.lastIndex;
    if (!(m = re.exec(src)) || m.index !== at) return { ok: false, error: `invalid path '${path}' at offset ${at}: use dot keys and [index] or ["key"] brackets` };
    segs.push(m[1] ?? (m[2] != null ? Number(m[2]) : m[4].replace(/\\(.)/g, "$1")));
  }
  let cur = root, walked = "$";
  for (const seg of segs) {
    const has = cur !== null && typeof cur === "object" && Object.prototype.hasOwnProperty.call(cur, seg);
    if (!has) {
      const keys = cur !== null && typeof cur === "object" ? Object.keys(cur) : [];
      const hint = Array.isArray(cur) ? ` (array of length ${cur.length})`
        : keys.length ? ` (keys: ${keys.slice(0, 20).join(", ")}${keys.length > 20 ? ", …" : ""})`
        : ` (${cur === null ? "null" : typeof cur} has no fields)`;
      return { ok: false, error: `path '${path}' not found: '${seg}' missing at ${walked}${hint}` };
    }
    cur = cur[seg];
    walked += typeof seg === "number" ? `[${seg}]` : `.${seg}`;
  }
  return { ok: true, value: cur };
}

// Hold mode: a manifest worker with mode "hold" (a hold-only judge) may write only held judgments on
// <ns>-notes, type:status on <ns>-status and its telemetry (<ns>-telemetry, <ns>-rate-limits), and may not
// delete. The sender counts as hold-only when its own manifest entry says so, or when the request's URL
// identity (?ns=&as=) does: that catches a write under another sender name or into another namespace.
// Names match case-insensitively and with a leading '<ns>-' ignored ('Judge', 'ca-judge' are the judge).
function holdWorker(ns, name) {
  if (!ns || !name) return null;
  ns = ns.toLowerCase();
  const m = getNamespace(ns);
  if (!m) return null;
  let lc = name.toLowerCase();
  if (lc.startsWith(`${ns}-`)) lc = lc.slice(ns.length + 1);
  for (const [n, w] of m.workers) if (w.mode === "hold" && n.toLowerCase() === lc) return n;
  return null;
}

// { ns, who } when this write/delete on `channel` as `sender` comes from a hold-only worker, else null.
export function holdIdentity(channel, sender) {
  if (typeof channel !== "string") return null;
  const ctx = requestContext.getStore();
  const own = nsOf(channel), mine = holdWorker(own, sender);
  if (mine) return { ns: own.toLowerCase(), who: mine };
  const viaUrl = holdWorker(ctx?.ns, ctx?.as);
  return viaUrl ? { ns: ctx.ns.toLowerCase(), who: viaUrl } : null;
}

const holdText = ({ ns, who }) => `'${who}' is hold-only in namespace '${ns}' (manifest workers[].mode "hold"): ` +
  `it may write only type:judgment with verdict "held" on ${ns}-notes, type:status on ${ns}-status, and ${ns}-telemetry / ${ns}-rate-limits, and may not delete. ` +
  `Hold the question in a judgment row instead; the orchestrator or the human answers it.`;

// Telemetry channels a hold-only worker may write anything to (heartbeats + watchdog backoff events).
export const isHoldTelemetry = (h, channel) => channel === `${h.ns}-telemetry` || channel === `${h.ns}-rate-limits`;

// Refusal text or null; uncounted. The insert guard (lib/db.js stmtInsert) counts its own refusals.
function holdCheck(channel, sender, content) {
  const h = holdIdentity(channel, sender);
  if (!h || isHoldTelemetry(h, channel)) return null;
  let p = null;
  try { p = JSON.parse(content); } catch {}
  if (channel === `${h.ns}-notes` && p?.type === "judgment" && p.verdict === "held") return null;
  if (channel === `${h.ns}-status` && p?.type === "status") return null;
  return holdText(h);
}
setInsertGuard(holdCheck);

// Per-tool up-front check (clearer errors, batch refused whole): refusal text (counted in guard_refusals) or null.
export function holdRefusal(channel, sender, content) {
  const refusal = holdCheck(channel, sender, content);
  if (refusal) metrics.guard_refusals++;
  return refusal;
}

// A hold-only worker may not delete (a deleted question drops out of open_questions): refusal text (counted) or null.
export function holdDeleteRefusal(channel, sender) {
  const h = holdIdentity(channel, sender);
  if (!h) return null;
  metrics.guard_refusals++;
  return holdText(h);
}

const SUMMARY_FIELD_MAX = 300;

// Compact view of a message for projection="summary": envelope headline fields only.
// Lets an orchestrator scan 30 results in ~3 KB instead of ~150 KB, then open the ones it needs.
export function summarizeContent(content) {
  const bytes = Buffer.byteLength(content, "utf8");
  try {
    const p = JSON.parse(content);
    if (!p || typeof p !== "object") throw 0;
    const out = { bytes };
    for (const k of ["type", "task_id", "from", "to", "subject", "summary"]) if (p[k] != null) out[k] = p[k];
    if (typeof p.verdict === "string") out.verdict = p.verdict.slice(0, 40); // judgment rows: held / decided / returned
    // A summary line is a headline, not a body: clip runaway subject/summary so a scan stays cheap.
    for (const k of ["subject", "summary"]) {
      if (typeof out[k] === "string" && out[k].length > SUMMARY_FIELD_MAX) {
        out[k] = out[k].slice(0, SUMMARY_FIELD_MAX - 1) + "…";
        out.truncated = true;
      }
    }
    if (Array.isArray(p.depends_on) && p.depends_on.length) out.depends_on = p.depends_on;
    if (Array.isArray(p.affected_files)) out.affected_files_count = p.affected_files.length;
    return out;
  } catch {
    return { bytes, text: content.length > 120 ? content.slice(0, 120) + "…" : content };
  }
}

export function formatRows(rows, channel, sinceId, projection, meta) {
  const via = meta?.source === "cursor" ? ", resumed from server cursor" : "";
  if (rows.length === 0) return { content: [{ type: "text", text: `No new messages on '${channel}' (since_id=${sinceId}${via}).` }] };
  const lines = rows.map(r => `[#${r.id}] ${new Date(r.created_at).toISOString()} <${r.sender}>: ${projection === "summary" ? JSON.stringify(summarizeContent(r.content)) : r.content}`);
  if (meta?.source === "tail" && meta.skipped > 0)
    lines.unshift(`(newest ${rows.length} of ${rows.length + meta.skipped} on '${channel}'; ${meta.skipped} older not shown — pass since_id to page back)`);
  lines.push(`\n(next since_id: ${rows[rows.length - 1].id})${meta?.remaining ? ` (${meta.remaining} more pending beyond limit)` : ""}${via ? " (resumed from server cursor)" : ""}`);
  return { content: [{ type: "text", text: lines.join("\n") }] };
}

export function fetchFiltered(channel, sinceId, lim, filterSender, filterType) {
  if (filterSender && filterSender.includes(",")) {
    const senders = filterSender.split(",").map(s => s.trim()).filter(Boolean);
    const stmt = getMultiSenderStmt(senders.length, !!filterType);
    const params = [channel, sinceId, ...senders, ...(filterType ? [filterType] : []), lim];
    return stmt.all(...params);
  }
  if (filterSender || filterType) {
    return stmtSelectFilter.all(
      channel, sinceId,
      filterSender ?? null, filterSender ?? null,
      filterType   ?? null, filterType   ?? null,
      lim
    );
  }
  return stmtSelect.all(channel, sinceId, lim);
}

function fetchFeedRows(channels, signalOnly, limit) {
  if (channels.length === 0) return [];
  return getFeedStmt(channels.length, signalOnly).all(...channels, limit);
}

// The orchestration loop's broker sender (runner/orchestrate.mjs LOOP_SENDER). Its "loop wake: question <task_id>"
// notes on <ns>-orchestrator carry the question's task_id; they are never an answer to an orchestrator question.
const LOOP_SENDER = "orchestration-loop";
// The watched inbox of an orchestrator asker, from the namespace manifest (prefix "dx-" → manifest "dx"):
// the orchestrator-role worker named like the asker, else like the broker sender, else 'orchestrator',
// else the first one. null when the asker is not an orchestrator or the namespace has no such worker.
function manifestOrchestratorInbox(prefix, asker, sender) {
  const ns = prefix.endsWith("-") ? prefix.slice(0, -1) : "";
  if (!ns) return null;
  let names, m;
  try { names = orchestratorNames(ns); m = getNamespace(ns); } catch { return null; }
  if (!m || !(names.has(asker) || names.has(sender))) return null;
  const orch = [...m.workers].filter(([, w]) => w.role === "orchestrator" && typeof w.inbox === "string" && w.inbox);
  if (!orch.length) return null;
  const pick = [asker, sender, "orchestrator"].map(n => orch.find(([name]) => name === n)).find(Boolean) || orch[0];
  return pick[1].inbox;
}

// A question is open when nothing later on its reply channel carries its task_id (exact) or its id as
// ref_id, nothing later anywhere under the prefix answers it (ref_id / body.answers_to /
// body.question_id = its id, or type:answer with its task_id), and
// the asker has not posted a result for it. Shared by open_questions and get_task_ledger.
//
// Cost: the candidate answer rows are fetched once per scan (rows after the oldest question) and indexed
// in memory; each question is then a few Map lookups. Never one SQL scan per question (see lib/db.js).
const pushTo = (map, key, v) => { const a = map.get(key); if (a) a.push(v); else map.set(key, [v]); };
export function scanOpenQuestions(prefix, max_age_ms) {
  const now  = Date.now();
  const rows = stmtQuestions.all(`${prefix}%`)
    .filter(r => !(max_age_ms && now - r.created_at > max_age_ms));
  const open = [];
  const orchInbox = new Map();   // `${asker}\0${sender}` → manifest inbox | null, once per scan
  let answered = 0;
  if (!rows.length) return { open, answered };
  const binds = { prefix: `${prefix}%`, min: rows[0].id };   // stmtQuestions is ORDER BY id ASC
  // Pointers at a question id (ref_id / body.answers_to / body.question_id): String(id) → [{id, sender}]
  const pointers = new Map();
  for (const p of stmtQuestionPointers.iterate(binds)) if (p.v != null) pushTo(pointers, p.v, p);
  // type:answer by task_id → newest id; the asker's own type:result by `${sender}\0${task_id}` → newest id
  const answerAt = new Map(), resultAt = new Map();
  for (const t of stmtQuestionTaskRows.iterate(binds)) {
    const [m, key] = t.type === "answer" ? [answerAt, t.task] : [resultAt, `${t.sender}\0${t.task}`];
    if (!(m.get(key) > t.id)) m.set(key, t.id);
  }
  // Reply-channel rows, fetched once per channel: `t\0<task_id>` / `r\0<ref>` → [{id, sender}]
  const replyRows = new Map();
  const channelIndex = (ch) => {
    let idx = replyRows.get(ch);
    if (!idx) {
      idx = new Map();
      for (const x of stmtQuestionReplyRows.iterate(ch, binds.min)) {
        if (x.task != null) pushTo(idx, `t\0${x.task}`, x);
        if (x.ref != null) pushTo(idx, `r\0${x.ref}`, x);
      }
      replyRows.set(ch, idx);
    }
    return idx;
  };
  const later = (list, qid, ok) => !!list && list.some(x => x.id > qid && ok(x));
  for (const r of rows) {
    let q = {};
    try { q = JSON.parse(r.content); } catch { continue; }
    // A watchdog rate-limit-cap notice is not a question anyone must answer: retries continue on their own
    // (watchdog.sh now posts it as type:status). Older ones posted as type:question are neither open nor
    // answered, so they never mark a task blocked in the ledger nor wake the orchestrator loop.
    if (q.body && q.body.source === "watchdog" && q.body.reason === "rate-limit-cap") continue;
    const asker  = typeof q.from === "string" && q.from ? q.from : r.sender;
    const taskId = typeof q.task_id === "string" && q.task_id ? q.task_id : null;
    // Reply channel, first match wins:
    //  1. named: ask() may name one (body.expected_reply_channel, or reply_channel)
    //  2. manifest: an orchestrator asker (asker or broker sender is an orchestrator name) replies on the
    //     manifest's orchestrator-role inbox, the channel its watcher watches. Not decided by which channel
    //     has rows: a stale alias '<ns><asker>' (dx-dx-orch) fills up with misdirected answers and would win
    //     (cb-orchestrator #216235). Answers on the aliases '<ns><asker>' / '<ns><sender>' still count, and
    //     the loop's wake notes on the inbox never do.
    //  3. sender-inbox: no manifest, '<ns><from>' has no row and the broker sender's inbox does (renamed sender)
    //  4. asker-inbox: '<ns><from>'.
    // Never a blanket <prefix>orchestrator fallback for worker askers: the loop's wake notes there carry a
    // worker question's task_id and would close it.
    const b      = q.body && typeof q.body === "object" ? q.body : {};
    const named  = [b.expected_reply_channel, b.reply_channel, q.expected_reply_channel, q.reply_channel].find(c => typeof c === "string" && c) || "";
    const own    = `${prefix}${asker}`;
    const key    = `${asker}\0${r.sender}`;
    if (!named && !orchInbox.has(key)) orchInbox.set(key, manifestOrchestratorInbox(prefix, asker, r.sender));
    const mInbox = named ? null : orchInbox.get(key);
    const [source, inbox] = named ? ["named", named]
      : mInbox ? ["manifest", mInbox]
      : r.sender !== asker && !stmtChannelHasRows.get(own) && stmtChannelHasRows.get(`${prefix}${r.sender}`) ? ["sender-inbox", `${prefix}${r.sender}`]
      : ["asker-inbox", own];
    // On the reply channel: task_id equal (a JSON string) or CAST(ref_id AS TEXT) = id; on the manifest
    // inbox not from the loop (sender IS NOT LOOP_SENDER).
    const sid      = String(r.id);
    const notLoop  = source === "manifest" ? (x) => x.sender !== LOOP_SENDER : () => true;
    const replyOn  = (ch) => { const idx = channelIndex(ch);
      return (taskId !== null && later(idx.get(`t\0${taskId}`), r.id, notLoop)) || later(idx.get(`r\0${sid}`), r.id, notLoop); };
    const channels = source === "manifest" ? [...new Set([inbox, own, `${prefix}${r.sender}`])] : [inbox];
    const reply  = channels.some(ch => replyOn(ch))
                || later(pointers.get(sid), r.id, (x) => x.sender !== r.sender)
                || (taskId !== null && answerAt.get(taskId) > r.id);
    const self   = taskId !== null && resultAt.get(`${r.sender}\0${taskId}`) > r.id;
    if (reply || self) { answered++; continue; }
    open.push({
      id: r.id, channel: r.channel, from: asker, to: q.to ?? null, task_id: taskId,
      subject: typeof q.subject === "string" ? q.subject : null,
      asked_at: new Date(r.created_at).toISOString(),
      age_min: Math.round((now - r.created_at) / 60000),
      expected_reply_channel: inbox, reply_channel_source: source,
    });
  }
  return { open, answered };
}

// ── Background auto-pruning ───────────────────────────────────────────────────

function runAutoPrune() {
  const now = Date.now();
  const exemptJson = JSON.stringify(PRUNE_EXEMPT);
  const signalJson = JSON.stringify(PRUNE_SIGNAL_TYPES);
  const replyJson  = JSON.stringify(REPLY_TYPES);
  const r1 = stmtPruneAllOld.run(exemptJson, now - PRUNE_MAX_AGE_MS, signalJson, replyJson);
  const r2 = stmtPruneSignalOld.run(exemptJson, now - PRUNE_SIGNAL_MAX_AGE_MS, signalJson, replyJson);
  if (r1.changes > 0 || r2.changes > 0) {
    console.log(`[claude-broker] auto-pruned ${r1.changes} chatter msgs older than ${PRUNE_MAX_AGE_MS / 3600000}h and ${r2.changes} signal/reply msgs older than ${Math.round(PRUNE_SIGNAL_MAX_AGE_MS / 86400000)}d (exempt: ${PRUNE_EXEMPT.join(", ") || "none"})`);
  }
}

// Evict a telemetry sender's older transient-state rows after a new row lands.
export function compactTelemetry(channel, sender, newId) {
  if (!channel.endsWith("-telemetry") || HEARTBEAT_TRANSIENT_STATES.length === 0) return 0;
  return stmtDeleteTransientHeartbeats.run(channel, sender, newId, JSON.stringify(HEARTBEAT_TRANSIENT_STATES)).changes;
}
setInterval(runAutoPrune, PRUNE_INTERVAL_MS).unref();
