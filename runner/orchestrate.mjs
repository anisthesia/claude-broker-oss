#!/usr/bin/env node
// Orchestration loop: the deterministic part of an orchestrator's turn, run as code instead of
// re-executed by a model every turn (docs/protocol-v3.md "Orchestration loop").
//
//   node runner/orchestrate.mjs --ns <ns> [--once] [--interval-ms 15000] [--state <file>] [--dry-run]
//                               [--max-starts-per-hour 3] [--start-cooldown-ms 120000]
//                               [--model <worker>=<id>]... [--reviewer reviewer] [--since-id <id>]
//                               [--sender orchestrator] [--review-head <ref>] [--review-base main] [--force-ns]
//                               [--wake-idle] [--service] [--lock <file>]
//   node runner/orchestrate.mjs --ns <ns> --answer <question_id> --text "<answer>" [--answer-from human]
//
// Each tick reads the broker (get_task_ledger, open_questions, <ns>-held, GET /workers), computes the
// actions as a pure function of that snapshot + the state file (planActions), then applies them:
//   release  a task parked on <ns>-held (type held-task, envelope in body.task) is posted verbatim to its
//            inbox once every depends_on task has a done/skipped result (depends_on entries may carry the
//            documented ':worker' suffix; a dependency outside the sprint window is looked up in the whole
//            ledger), and a held-release record (schemas/cb-held.json) is written to <ns>-held. Only a held-task whose DB sender and
//            content.from (and task.from) are the configured --sender is released, and only to a known worker
//            inbox of this namespace (`${ns}-${task.to}`, which body.inbox may only repeat); any other is never
//            released and wakes the orchestrator instead: a worker cannot launder a dispatch through the loop
//   start    a stopped worker with an open ledger row (pending/in-progress/handoff/planning) is started,
//            at most --max-starts-per-hour per worker and not within --start-cooldown-ms of the last start
//   review   once every task dispatched since the last sprint-close review is done/skipped, one review
//            task goes to <ns>-<reviewer> — only with an explicit --review-head (or ORCHESTRATION_LOOP_REVIEW_HEAD):
//            without one the loop wakes the orchestrator with "ready for review" and dispatches nothing
//   wake     a decision only the orchestrator can take: an open question, a plan awaiting decision, a
//            FAIL/BLOCK (or harness-failed) result, an APPROVE/ADVISE/PASS on a sprint-close review (merge
//            approval; never FAIL, BLOCK or SKIP, never a non-review task), a start backoff, a release the broker rejected, a held-task refused, a sprint ready
//            for review with no review head; with --wake-idle also a worker that went idle (every task it was
//            given this sprint has a done/skipped result, nothing parked for it) while the sprint is still open:
//            the point where the orchestrator hands it the next task. A PASS on any other task never wakes
// A wake is written to stdout as one JSON line, posted as a type:note to <ns>-orchestrator, recorded in
// the state file (never surfaced twice), and the loop exits 0: the orchestrator's background shell
// returns and its session takes the decision. The loop never merges, purges, stops a worker, restarts
// the broker, decides a plan or answers a question. No LLM call is made here.
//
// Service mode (--service, runner/orchestrator-service.sh): the loop does not exit on a wake. Each wake is
// still posted once as a note on <ns>-orchestrator (the headless orchestrator's inbox, so its watchdog
// launches it) and recorded in the state file; the loop keeps ticking.
//
// Human gate: an open type:question with to === "human" runs ORCHESTRATION_NOTIFY_CMD (an executable path,
// unset = no notification) once per question, via execFile with argv [ns, task_id, subject (≤120 chars),
// question_id] and a scrubbed env (PATH/HOME/USER/LANG/TMPDIR only): no shell, no message body, no secret.
// A failed run is retried on the next ticks, NOTIFY_ATTEMPTS times in all. In service mode such a question
// is never an orchestrator wake; in watch mode (an interactive orchestrator, a human at the terminal) it
// still wakes as before. A wake note for the same task_id is posted under the loop's task_id instead, so
// the loop's own note on <ns>-orchestrator cannot close the human's question.
// Answer path: `--answer <id> --text "…"` (orchestrator-service.sh answer) posts a type:note from "human"
// carrying the question's task_id to its expected_reply_channel, which closes it in open_questions and
// launches the asker. A question with no task_id gets a type:answer with ref_id instead.
//
// One loop per namespace: a pid lock beside the state file (orchestrate-<ns>.lock, {pid, mode}, created by link(2),
// a dead pid is stale and taken over under a per-holder guard, so racing loops yield one winner). A watch run that finds a live service writes orchestrate-<ns>.preempt and waits
// for the service to release; the service stands down while the watcher lives and for
// ORCHESTRATE_PREEMPT_HOLD_MS (default 30 min) after it last exited, so an interactive orchestrator that
// re-arms after acting keeps the namespace. A second watcher is refused (exit 2); a second service waits.
//
// Opt-in: refuses (exit 2) unless --ns is listed in ORCHESTRATION_LOOP_NAMESPACES or --force-ns is given.
// Broker: BROKER_URL (base URL, a trailing /mcp is accepted) + BROKER_SECRET (else SHARED_SECRET).
// ORCHESTRATOR_TOKEN, when set, is sent as X-Orchestrator-Token so a broker that reserves the
// orchestrator sender (ORCHESTRATOR_TRUST_NAMESPACES) accepts the loop's releases and reviews.
// State: --state, default ~/.claude-broker/orchestrate-<ns>.json (mode 600).
import { readFileSync, writeFileSync, renameSync, mkdirSync, existsSync, chmodSync, openSync, closeSync, writeSync, unlinkSync, linkSync } from "node:fs";
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

export const LOOP_SENDER = "orchestration-loop";
const OPEN_STATES = new Set(["pending", "in-progress", "handoff", "planning"]);
const FINISHED_OK = new Set(["done", "skipped"]);
const HOUR = 3600_000;
const HELD_PAGE = 100, HELD_PAGES = 10;
export const NOTIFY_ATTEMPTS = 3;
const DEFAULT_CHECKLIST = ["Secrets", "File ownership", "Test coverage", "No force-push markers", "No TODO/FIXME blocking"];

// A sprint-close review result that asks for the merge: APPROVE, ADVISE or PASS (incl. "PASS (with
// advisories)", "PASS — …"), as a whole word. FAIL/BLOCK wake as a result instead; SKIP never wakes.
export const MERGE_APPROVAL_RE = /^(APPROVE|ADVISE|PASS)\b/;
export const isReviewTask =(taskId) => /-review-sprint-close(-\d+)?$/.test(taskId || "");
// depends_on entries are 'task_id' or the documented 'task_id:worker' (task ids never contain ':').
export const depTaskId = (d) => String(d).split(":")[0];
const clip = (s, n) => (s = String(s ?? "")).length > n ? s.slice(0, n - 1) + "…" : s;

// ── Broker client ─────────────────────────────────────────────────────────────

export function brokerBase(url) {
  return String(url || "http://localhost:8080").replace(/\/+$/, "").replace(/\/mcp$/, "");
}

// Transient = the broker or the network, not the request: retried with backoff, never fatal.
//   MCP -32001 RequestTimeout and -32000 ConnectionClosed; a Streamable HTTP status 404/408/429/5xx;
//   a socket/DNS error code (ECONNRESET, ECONNREFUSED, EPIPE, ETIMEDOUT, EAI_AGAIN, ENOTFOUND, UND_ERR_*);
//   "fetch failed" / "socket hang up" / "other side closed"; an AbortError or TimeoutError.
// A tool error (isError → toolError) is the broker refusing the call and is never transient; nor is 401/403.
const TRANSIENT_CODES = /^(ECONNRESET|ECONNREFUSED|ECONNABORTED|EPIPE|ETIMEDOUT|EAI_AGAIN|ENOTFOUND|EHOSTUNREACH|ENETUNREACH|UND_ERR_\w+)$/;
export function isTransient(e) {
  if (!e || e.toolError) return false;
  if (e.code === -32001 || e.code === -32000) return true;
  if (e.name === "AbortError" || e.name === "TimeoutError") return true;
  if (typeof e.code === "number" && e.name !== "McpError" && /Streamable HTTP error/.test(e.message || ""))
    return e.code === 404 || e.code === 408 || e.code === 429 || e.code >= 500 || e.code === -1;
  for (let c = e, i = 0; c && i < 5; c = c.cause, i++) {
    if (typeof c.code === "string" && TRANSIENT_CODES.test(c.code)) return true;
    if (/fetch failed|socket hang up|other side closed|ECONNRESET|ECONNREFUSED/i.test(c.message || "")) return true;
  }
  return false;
}

// Bounded retry: `attempts` tries, backoff base·2^n (capped at 30s). Before each retry `onRetry` runs
// (the MCP client reconnects there). After the bound the last error is rethrown, marked transient.
export async function withRetry(fn, { attempts = 4, baseMs = 1000, onRetry = async () => {}, label = "call", sleep = (ms) => new Promise(r => setTimeout(r, ms)) } = {}) {
  for (let n = 0; ; n++) {
    try { return await fn(); }
    catch (e) {
      if (!isTransient(e)) throw e;
      if (n + 1 >= attempts) { e.transient = true; throw e; }
      const ms = Math.min(30_000, baseMs * 2 ** n);
      log(`${label}: transient error (${clip(e.message, 160)}), retry ${n + 1}/${attempts - 1} in ${ms}ms`);
      await sleep(ms);
      try { await onRetry(e); } catch (re) { log(`${label}: reconnect failed (${clip(re.message, 160)})`); }
    }
  }
}

// MCP (v2 tools, no role) for messages and the ledger; REST for the worker list and starts.
// `contacted` holds every origin this client reached, so tests can prove nothing else was touched.
// Every call has an explicit timeout (ORCHESTRATE_CALL_TIMEOUT_MS, default 120s; the SDK default is 60s)
// and is retried on a transient error; before a retry the MCP client is rebuilt, so a dropped
// connection or a restarted broker is re-established. Loop state lives in the caller, not here.
export async function connectBroker({ url, secret, orchestratorToken, callTimeoutMs, retry = {} }) {
  const base = brokerBase(url);
  const headers = { ...(secret ? { Authorization: `Bearer ${secret}` } : {}), ...(orchestratorToken ? { "X-Orchestrator-Token": orchestratorToken } : {}) };
  const contacted = new Set([new URL(base).origin]);
  const timeout = callTimeoutMs ?? (Number(process.env.ORCHESTRATE_CALL_TIMEOUT_MS) || 120_000);
  const open = async () => {
    const c = new Client({ name: LOOP_SENDER, version: "1.0.0" });
    await c.connect(new StreamableHTTPClientTransport(new URL(`${base}/mcp`), { requestInit: { headers } }), { timeout });
    return c;
  };
  let client = await withRetry(open, { ...retry, label: "connect" });
  const reconnect = async () => { const old = client; client = null; old?.close().catch(() => {}); client = await open(); };
  const call = (name, args) => withRetry(async () => {
    if (!client) client = await open();
    const r = await client.callTool({ name, arguments: args }, undefined, { timeout });
    const text = r.content?.[0]?.text ?? "";
    if (r.isError) { const e = new Error(`${name}: ${text}`); e.toolError = true; throw e; }
    return text;
  }, { ...retry, label: name, onRetry: reconnect });
  const json = async (name, args) => JSON.parse(await call(name, args));
  const rest = (method, path, body) => withRetry(async () => {
    const res = await fetch(`${base}${path}`, {
      method, headers: { ...headers, ...(body ? { "Content-Type": "application/json" } : {}) },
      body: body ? JSON.stringify(body) : undefined, signal: AbortSignal.timeout(timeout),
    });
    const data = await res.json().catch(() => ({}));
    return { status: res.status, data };
  }, { ...retry, label: `${method} ${path}` });
  return {
    base, contacted,
    ledger: (ns, since_id) => json("get_task_ledger", { status_channel: `${ns}-status`, since_id }),
    openQuestions: (ns) => json("open_questions", { prefix: `${ns}-` }),
    checkResult: (ns, task_id) => json("check_result", { channel: `${ns}-status`, task_id }),
    maxId: (channel) => json("has_messages", { channel, since_id: 0 }).then(r => r.max_id ?? 0),
    // Paged: 100 held-tasks per call, at most HELD_PAGES calls per tick; held_seen carries the rest to
    // the next tick. A cold start (since_id 0) reads the newest 100 and pages forward from there.
    readHeld: async (ns, since_id) => {
      const out = [];
      let since = since_id > 0 ? since_id : 0;
      for (let page = 0; page < HELD_PAGES; page++) {
        const rows = parseRows(await call("read_messages", {
          channel: `${ns}-held`, filter_type: "held-task", limit: HELD_PAGE, ...(since > 0 ? { since_id: since } : {}),
        }));
        out.push(...rows);
        if (rows.length < HELD_PAGE) break;
        since = rows[rows.length - 1].id;
      }
      return out;
    },
    send: async (channel, sender, content) => {
      const text = await call("send_message", { channel, sender, content: JSON.stringify(content) });
      const m = /^Sent #(\d+)/.exec(text);
      return { id: m ? Number(m[1]) : null, text };
    },
    workers: async () => { const r = await rest("GET", "/workers"); return Array.isArray(r.data) ? r.data : []; },
    startWorker: (name, model) => rest("POST", `/workers/${encodeURIComponent(name)}/start`, model ? { model } : {}),
    close: () => (client ? client.close().catch(() => {}) : Promise.resolve()),
  };
}

// read_messages text → [{id, sender, content}] (content parsed as JSON when it is JSON).
export function parseRows(text) {
  const rows = [];
  for (const line of String(text).split("\n")) {
    const m = /^\[#(\d+)\] \S+ <([^>]*)>: (.*)$/.exec(line);
    if (m) rows.push({ id: Number(m[1]), sender: m[2], raw: m[3] });
    else if (rows.length && line && !line.startsWith("(next since_id")) rows[rows.length - 1].raw += "\n" + line;
  }
  return rows.map(r => { let content = null; try { content = JSON.parse(r.raw); } catch {} return { id: r.id, sender: r.sender, content }; });
}

// ── State ─────────────────────────────────────────────────────────────────────

export const defaultStatePath = (ns) => join(homedir(), ".claude-broker", `orchestrate-${ns}.json`);

export function loadState(file) {
  if (!file || !existsSync(file)) return null;
  return JSON.parse(readFileSync(file, "utf8"));
}

export function saveState(file, state) {
  mkdirSync(dirname(file), { recursive: true });
  const tmp = `${file}.tmp-${process.pid}`;
  writeFileSync(tmp, JSON.stringify(state, null, 2) + "\n", { mode: 0o600 });
  renameSync(tmp, file);
  chmodSync(file, 0o600);
}

// First run: the sprint marker is the latest sprint-close review dispatch (tasks before it belong to a
// reviewed sprint), and results already on the status channel never wake. --since-id overrides both.
export async function initState(broker, ns, sinceId) {
  const state = { ns, sprint_marker: 0, last_review: null, result_baseline: 0, held_seen: 0, held: {}, surfaced: [], starts: {}, released: [], reviews: [] };
  if (sinceId != null) { state.sprint_marker = sinceId; state.result_baseline = sinceId; return state; }
  const full = await broker.ledger(ns, 0);
  for (const t of full.tasks) if (isReviewTask(t.task_id) && t.dispatch_id != null && t.dispatch_id > state.sprint_marker) {
    state.sprint_marker = t.dispatch_id; state.last_review = t.task_id;
  }
  state.result_baseline = await broker.maxId(`${ns}-status`);
  return state;
}

// ── Snapshot + pure planning ──────────────────────────────────────────────────

// The ledger window starts at the sprint marker; a held task may depend on one finished in an earlier
// sprint, so dependencies missing from the window are resolved against the whole ledger (depRows).
export async function snapshot(broker, ns, state) {
  const [ledger, questions, workers, held] = await Promise.all([
    broker.ledger(ns, Math.max(0, (state.sprint_marker || 0) - 1)),
    broker.openQuestions(ns),
    broker.workers(),
    broker.readHeld(ns, state.held_seen || 0),
  ]);
  const inWindow = new Set((ledger.tasks || []).map(r => r.task_id));
  const tasks = [...Object.values(state.held || {}).map(h => h.task), ...held.map(m => m.content?.body?.task)];
  const missing = new Set();
  for (const t of tasks) for (const d of Array.isArray(t?.depends_on) ? t.depends_on : []) if (!inWindow.has(depTaskId(d))) missing.add(depTaskId(d));
  const depRows = {};
  if (missing.size) for (const r of (await broker.ledger(ns, 0)).tasks || []) if (missing.has(r.task_id)) depRows[r.task_id] = r;
  return { now: Date.now(), ledger, questions: questions.open || [], workers: workers.filter(w => w.ns === ns), held, depRows };
}

// The ledger names a worker by the task's `to` (or the inbox suffix); the config by its entry name.
export function workerDefFor(worker, defs, ns) {
  const inboxOf = (d) => { const a = d.args || []; const i = a.indexOf("--inbox-channel"); return i >= 0 ? a[i + 1] : null; };
  return defs.find(d => inboxOf(d) === `${ns}-${worker}`) || defs.find(d => d.name === worker) || defs.find(d => d.name === `${ns}-${worker}`) || null;
}

// Inboxes of this namespace's configured workers (GET /workers entries with ns === ns).
export function knownInboxes(defs, ns) {
  const out = new Set();
  for (const d of defs || []) {
    const a = d.args || []; const i = a.indexOf("--inbox-channel");
    const inbox = i >= 0 ? a[i + 1] : (String(d.name).startsWith(`${ns}-`) ? d.name : `${ns}-${d.name}`);
    if (typeof inbox === "string" && inbox.startsWith(`${ns}-`)) out.add(inbox);
  }
  return out;
}

// Why a held-task may not be released (null = it may). The release is posted as the orchestrator, so it
// must have come from the orchestrator (DB sender, the field send_message stores; and the envelope's from)
// and may only go to a known worker inbox of this namespace.
export function heldRefusal(h, cfg, inboxes) {
  const t = h.task || {};
  if (h.sender !== cfg.sender) return `sender '${h.sender ?? "?"}' is not the orchestrator '${cfg.sender}'`;
  if (h.from !== cfg.sender) return `held-task from '${h.from ?? "?"}' is not the orchestrator '${cfg.sender}'`;
  if (t.from !== cfg.sender) return `task.from '${t.from ?? "?"}' is not the orchestrator '${cfg.sender}'`;
  if (typeof t.to !== "string" || !/^[a-z0-9][a-z0-9_.-]*$/i.test(t.to)) return `task.to ${JSON.stringify(t.to ?? null)} is not a worker name`;
  const inbox = `${cfg.ns}-${t.to}`;
  if (h.inbox != null && h.inbox !== inbox) return `body.inbox '${clip(h.inbox, 80)}' is not ${inbox}`;
  if (!inboxes.has(inbox)) return `${inbox} is not a known worker inbox of ${cfg.ns}`;
  return null;
}

// Returns { held, actions, sprint_marker, last_review }: `held` is the pending held queue after this snapshot
// and the sprint fields the marker it saw (state to carry), `actions` what to do. Pure: no I/O, no clock beyond snap.now.
export function planActions(snap, state, cfg) {
  const { ns } = cfg;
  const rows = snap.ledger.tasks || [];
  const byTask = new Map(rows.map(r => [r.task_id, r]));
  const depRow = (d) => byTask.get(depTaskId(d)) ?? snap.depRows?.[depTaskId(d)];
  const surfaced = new Set(state.surfaced || []);
  const actions = [];
  // Human gate: a question to "human" notifies the user (once per question, see applyActions); in service
  // mode it is never a wake. Wake notes go to <ns>-orchestrator, so one naming the task_id of a human
  // question answered there would close it: those notes carry the loop's task_id (note_task_id).
  const humanTasks = new Set();
  for (const q of snap.questions) {
    if (q.to !== "human") continue;
    if (q.task_id && (q.expected_reply_channel ?? `${ns}-orchestrator`) === `${ns}-orchestrator`) humanTasks.add(q.task_id);
    const key = `human:${q.id}`;
    if (!surfaced.has(key)) actions.push({ kind: "notify", key, question_id: q.id, task_id: q.task_id ?? null,
                                           args: [ns, q.task_id ?? "", clip(String(q.subject ?? "").replace(/[\u0000-\u001f\u007f]+/g, " "), 120), String(q.id)] });
  }
  const wake = (key, w) => {
    if (surfaced.has(key)) return;
    surfaced.add(key);
    actions.push({ kind: "wake", key, wake: { ns, ...w, ...(humanTasks.has(w.task_id) ? { note_task_id: `${ns}-orchestration-loop` } : {}) } });
  };

  // Held queue: carried entries + new held-task messages (keyed by the parked task_id). Every entry is
  // (re)checked against heldRefusal before release, so a state file written by an older loop cannot bypass it.
  const held = { ...(state.held || {}) };
  const inboxes = knownInboxes(snap.workers, ns);
  const refuse = (h, why) => wake(`held-refused:${h.held_id}`, {
    wake: "held-refused", id: h.held_id, task_id: h.task?.task_id ?? null, channel: `${ns}-held`,
    line: `held-task #${h.held_id} (${clip(h.task?.task_id ?? "?", 80)}) not released: ${why}`,
  });
  for (const m of snap.held) {
    const t = m.content?.body?.task;
    if (m.content?.type !== "held-task" || !t || typeof t.task_id !== "string") continue;
    if ((state.released || []).includes(t.task_id)) continue;
    const h = { held_id: m.id, sender: m.sender, from: m.content.from, inbox: m.content.body.inbox ?? null, task: t };
    const why = heldRefusal(h, cfg, inboxes);
    if (why) { refuse(h, why); continue; }
    held[t.task_id] = h;
  }
  for (const [taskId, h] of Object.entries(held)) {
    if (byTask.get(taskId)?.dispatch_id != null) { delete held[taskId]; continue; } // dispatched by hand meanwhile
    const why = heldRefusal(h, cfg, inboxes);
    if (why) { delete held[taskId]; refuse(h, why); continue; }
    const deps = Array.isArray(h.task.depends_on) ? h.task.depends_on : [];
    if (deps.every(d => FINISHED_OK.has(depRow(d)?.state) && depRow(d)?.result_id != null)) {
      actions.push({ kind: "release", task_id: taskId, held_id: h.held_id, inbox: `${ns}-${h.task.to}`, envelope: h.task,
                     depends_on: deps.map(d => ({ task_id: depTaskId(d), result_id: depRow(d).result_id })) });
    }
  }

  // Decisions.
  for (const q of snap.questions) if (!(cfg.service && q.to === "human")) wake(`question:${q.id}`, {
    wake: "question", id: q.id, task_id: q.task_id ?? null, channel: q.channel ?? null,
    line: `question #${q.id} from ${q.from} on ${q.task_id ?? "(no task)"}: ${clip(q.subject, 100)}`,
  });
  for (const p of snap.ledger.plans_awaiting_decision || []) wake(`plan:${p.id}`, {
    wake: "plan", id: p.id, task_id: p.task_id, channel: p.channel,
    line: `plan #${p.id} from ${p.from} on ${p.task_id} awaits decide_plan`,
  });
  for (const r of rows) {
    if (r.result_id == null || r.result_id <= (state.result_baseline || 0)) continue;
    const s = r.summary || "";
    if (r.state === "failed" || /^(FAIL|BLOCK)/.test(s)) wake(`result:${r.result_id}`, {
      wake: "result", id: r.result_id, task_id: r.task_id, channel: `${ns}-status`,
      line: `result #${r.result_id} on ${r.task_id} from ${r.worker}: ${clip(s, 140)}${r.verification_failed ? ` (harness failed: ${r.verification_failed.join(", ")})` : ""}`,
    });
    else if (isReviewTask(r.task_id) && MERGE_APPROVAL_RE.test(s)) wake(`merge:${r.result_id}`, {
      wake: "merge-approval", id: r.result_id, task_id: r.task_id, channel: `${ns}-status`,
      line: `sprint-close review ${r.task_id} ${s.split(/\s/)[0]}: merge needs your approval — ${clip(s, 120)}`,
    });
  }

  // Idle workers (--wake-idle): one wake per worker per latest result, never while the whole sprint is finished
  // (ready-for-review / the review dispatch below covers that) and never for a worker with a parked task.
  if (cfg.wakeIdle) {
    const windowRows = rows.filter(r => r.dispatch_id != null && r.dispatch_id > (state.sprint_marker || 0) && r.worker);
    const sprintOpen = windowRows.some(r => !FINISHED_OK.has(r.state));
    const parkedFor = new Set(Object.values(held).map(h => h.task?.to));
    const byWorker = new Map();
    for (const r of windowRows) (byWorker.get(r.worker) || byWorker.set(r.worker, []).get(r.worker)).push(r);
    for (const [worker, wr] of byWorker) {
      if (!sprintOpen || parkedFor.has(worker) || !wr.every(r => FINISHED_OK.has(r.state) && r.result_id != null)) continue;
      const last = wr.reduce((a, b) => (b.result_id > a.result_id ? b : a));
      if (last.result_id <= (state.result_baseline || 0)) continue;
      wake(`idle:${worker}:${last.result_id}`, {
        wake: "worker-idle", id: last.result_id, task_id: last.task_id, channel: `${ns}-status`,
        line: `${worker} is idle: ${wr.length} task(s) finished, last #${last.result_id} on ${last.task_id}: ${clip(last.summary || "", 120)}`,
      });
    }
  }

  // Start / relaunch.
  const started = new Set();
  for (const r of rows) {
    if (r.dispatch_id == null || !OPEN_STATES.has(r.state)) continue;
    const def = workerDefFor(r.worker, snap.workers, ns);
    if (!def || def.running || started.has(def.name)) continue;
    started.add(def.name);
    // Stopped through stop_worker (MCP or REST): stays down until start_worker clears the marker.
    // One log line per stop, no wake. A watchdog that exited by itself has no marker and restarts below.
    if (def.stopped_on_purpose) {
      const key = `stopped:${def.name}:${def.stopped_on_purpose.at ?? "?"}`;
      if (!surfaced.has(key)) {
        surfaced.add(key);
        actions.push({ kind: "skip-stopped", key, worker: def.name, task_id: r.task_id, stopped_on_purpose: def.stopped_on_purpose });
      }
      continue;
    }
    const history = (state.starts?.[def.name] || []).filter(ts => snap.now - ts < HOUR);
    if (history.length && snap.now - history[history.length - 1] < cfg.startCooldownMs) continue;
    if (history.length >= cfg.maxStartsPerHour) {
      wake(`backoff:${def.name}:${history[0]}`, {
        wake: "start-backoff", id: null, task_id: r.task_id, channel: r.worker ? `${ns}-${r.worker}` : null,
        line: `${def.name} started ${history.length}x in the last hour and is stopped again with ${r.task_id} ${r.state}: not starting it again`,
      });
      continue;
    }
    actions.push({ kind: "start", worker: def.name, model: cfg.models?.[def.name] || cfg.models?.[r.worker] || def.model || null, task_id: r.task_id });
  }

  // Sprint close: every task dispatched after the marker finished, nothing still held, last review answered.
  // A review the orchestrator dispatched by hand (the no-review-head path) moves the marker like the loop's own.
  let sprintMarker = state.sprint_marker || 0, lastReview = state.last_review || null;
  for (const r of rows) if (isReviewTask(r.task_id) && r.dispatch_id != null && r.dispatch_id > sprintMarker) {
    sprintMarker = r.dispatch_id; lastReview = r.task_id;
  }
  const sprint = rows.filter(r => r.dispatch_id != null && r.dispatch_id > sprintMarker && !isReviewTask(r.task_id));
  const lastReviewOpen = lastReview && byTask.get(lastReview)?.result_id == null;
  if (sprint.length && sprint.every(r => FINISHED_OK.has(r.state)) && !Object.keys(held).length && !lastReviewOpen && !cfg.reviewHead) {
    // Worker commits sit on worker/* branches until someone names the branch to review: never guess one.
    const last = Math.max(...sprint.map(r => r.dispatch_id));
    wake(`ready-for-review:${last}`, {
      wake: "ready-for-review", id: last, task_id: null, channel: `${ns}-status`,
      line: `sprint ready for review: every task since #${sprintMarker} has a result (${clip(sprint.map(r => r.task_id).join(", "), 300)}); no --review-head set, so no review was dispatched — build the review branch and dispatch it`,
    });
  } else if (sprint.length && sprint.every(r => FINISHED_OK.has(r.state)) && !Object.keys(held).length && !lastReviewOpen) {
    const date = new Date(snap.now).toISOString().slice(0, 10);
    const base = `${ns}-${date}-review-sprint-close`;
    const taken = new Set([...(state.reviews || []), ...rows.map(r => r.task_id)]);
    let taskId = base;
    for (let n = 2; taken.has(taskId); n++) taskId = `${base}-${n}`;
    actions.push({
      kind: "review", task_id: taskId, inbox: `${ns}-${cfg.reviewer}`,
      envelope: {
        type: "task", task_id: taskId, from: cfg.sender, to: cfg.reviewer, subject: "Sprint close review",
        context: `Dispatched by the orchestration loop: every task since #${sprintMarker} has a result (${sprint.map(r => r.task_id).join(", ")}).`,
        body: { base: cfg.reviewBase || "main", head: cfg.reviewHead, checklist: cfg.checklist || DEFAULT_CHECKLIST },
      },
    });
  }
  return { held, actions, sprint_marker: sprintMarker, last_review: lastReview };
}

// ── Apply ─────────────────────────────────────────────────────────────────────

// The held-release record (schemas/cb-held.json) for a posted release: which held-task went where, when.
export function releaseRecord(a, messageId, cfg, now = new Date()) {
  const subject = typeof a.envelope?.subject === "string" && a.envelope.subject.length >= 3 ? a.envelope.subject : null;
  return {
    type: "held-release", task_id: a.task_id, from: LOOP_SENDER, to: a.envelope?.to ?? cfg.sender,
    ...(subject && { subject }), released_at: now.toISOString(), target_channel: a.inbox,
    body: { held_id: a.held_id, message_id: messageId, released_as: cfg.sender, depends_on: a.depends_on ?? [] },
  };
}

// Applies actions in order (releases, starts, review, then wakes), mutating state. Returns the wakes.
export async function applyActions(broker, actions, state, cfg) {
  const wakes = [];
  const surface = async (key, w) => {
    if ((state.surfaced ||= []).includes(key)) return;
    state.surfaced.push(key);
    wakes.push(w);
    try {
      await broker.send(`${cfg.ns}-orchestrator`, LOOP_SENDER, {
        type: "note", task_id: w.note_task_id || w.task_id || `${cfg.ns}-orchestration-loop`, from: LOOP_SENDER, to: "orchestrator",
        subject: clip(`loop wake: ${w.wake}${w.task_id ? ` ${w.task_id}` : ""}`, 120), body: w.line,
      });
    } catch (e) { w.note_error = clip(e.message, 300); }
  };
  const order = { release: 0, "skip-stopped": 1, start: 1, review: 2, notify: 3, wake: 3 };
  for (const a of [...actions].sort((x, y) => order[x.kind] - order[y.kind])) {
    if (a.kind === "release") {
      try {
        const r = await broker.send(a.inbox, cfg.sender, a.envelope);
        (state.released ||= []).push(a.task_id);
        delete state.held[a.task_id];
        log(`released ${a.task_id} → ${a.inbox} #${r.id}`);
        try { await broker.send(`${cfg.ns}-held`, LOOP_SENDER, releaseRecord(a, r.id, cfg)); }
        catch (e) { log(`held-release record for ${a.task_id} not written: ${clip(e.message, 200)}`); }
      } catch (e) {
        await surface(`release-failed:${a.held_id}`, { ns: cfg.ns, wake: "release-failed", id: a.held_id, task_id: a.task_id, channel: `${cfg.ns}-held`, line: `release of ${a.task_id} to ${a.inbox} rejected: ${clip(e.message, 200)}` });
      }
    } else if (a.kind === "start") {
      const r = await broker.startWorker(a.worker, a.model);
      ((state.starts ||= {})[a.worker] ||= []).push(Date.now());
      state.starts[a.worker] = state.starts[a.worker].filter(ts => Date.now() - ts < HOUR);
      log(`start ${a.worker}${a.model ? ` [${a.model}]` : ""} for ${a.task_id}: HTTP ${r.status}${r.data?.error ? ` ${r.data.error}` : ""}`);
    } else if (a.kind === "skip-stopped") {
      if (!(state.surfaced ||= []).includes(a.key)) state.surfaced.push(a.key);
      const s = a.stopped_on_purpose || {};
      log(`stopped-on-purpose ${a.worker}: not starting it for ${a.task_id} (stopped ${s.at ?? "?"}${s.via ? ` via ${s.via}` : ""}; start_worker clears it)`);
    } else if (a.kind === "review") {
      try {
        const r = await broker.send(a.inbox, cfg.sender, a.envelope);
        state.sprint_marker = r.id ?? state.sprint_marker;
        state.last_review = a.task_id;
        (state.reviews ||= []).push(a.task_id);
        log(`dispatched ${a.task_id} → ${a.inbox} #${r.id}`);
      } catch (e) {
        await surface(`review-failed:${a.task_id}`, { ns: cfg.ns, wake: "review-failed", id: null, task_id: a.task_id, channel: a.inbox, line: `sprint-close review dispatch rejected: ${clip(e.message, 200)}` });
      }
    } else if (a.kind === "notify") {
      if ((state.surfaced ||= []).includes(a.key)) continue;
      const cmd = cfg.notifyCmd ?? process.env.ORCHESTRATION_NOTIFY_CMD ?? "";
      if (!cmd) {
        // Not recorded: setting ORCHESTRATION_NOTIFY_CMD later still notifies the open question once.
        if (!notifySkipLogged.has(a.key)) { notifySkipLogged.add(a.key); log(`human question #${a.question_id} on ${a.task_id ?? "(no task)"}: no ORCHESTRATION_NOTIFY_CMD, not notified`); }
        continue;
      }
      const tries = (state.notify ||= {});
      try {
        await (cfg.runNotify || runNotify)(cmd, a.args);
        state.surfaced.push(a.key); delete tries[a.key];
        log(`notified human: question #${a.question_id} on ${a.task_id ?? "(no task)"}`);
      } catch (e) {
        tries[a.key] = (tries[a.key] || 0) + 1;
        if (tries[a.key] >= NOTIFY_ATTEMPTS) { state.surfaced.push(a.key); delete tries[a.key]; }
        log(`notify for question #${a.question_id} failed (${clip(String(e.message).replace(/\s+/g, " "), 160)}), attempt ${tries[a.key] ?? NOTIFY_ATTEMPTS}/${NOTIFY_ATTEMPTS}${tries[a.key] ? "" : ": giving up"}`);
      }
    } else if (a.kind === "wake") {
      await surface(a.key, a.wake);
    }
  }
  state.surfaced ||= [];
  if (state.surfaced.length > 2000) state.surfaced = state.surfaced.slice(-2000);
  return wakes;
}

let log = (msg) => process.stderr.write(`[orchestrate] ${msg}\n`);
export function setLogger(fn) { log = fn; }
const notifySkipLogged = new Set();

// The notify command's environment: enough to run a notifier, nothing from the broker's .env.
export function notifyEnv(env = process.env) {
  const out = {};
  for (const k of ["PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR"]) if (env[k] != null) out[k] = env[k];
  return out;
}

// execFile, never a shell: argv is [ns, task_id, subject, question_id]. 30s timeout, output discarded.
export function runNotify(cmd, args, { timeoutMs = 30_000, env = notifyEnv() } = {}) {
  return new Promise((res, rej) => execFile(cmd, args, { env, timeout: timeoutMs, maxBuffer: 64 * 1024 }, (e) => (e ? rej(e) : res())));
}

// ── One loop per namespace ────────────────────────────────────────────────────

export const lockPathFor = (stateFile, ns) => join(dirname(stateFile), `orchestrate-${ns}.lock`);
export const preemptPathFor = (lockFile) => lockFile.replace(/\.lock$/, "") + ".preempt";

export function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try { process.kill(pid, 0); return true; } catch (e) { return e.code === "EPERM"; }
}
const readJson = (f) => { try { return JSON.parse(readFileSync(f, "utf8")); } catch { return null; } };

const readRaw = (f) => { try { return readFileSync(f, "utf8"); } catch { return null; } };
const parseJson = (s) => { try { return JSON.parse(s); } catch { return null; } };
const sleepSync = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
let tmpSeq = 0;

// Create `file` holding `content`, atomically and exclusively: the content is written to a private
// temp file first and published with link(2), which fails with EEXIST if the name exists. A reader
// therefore never sees an empty or half-written lock (which it would otherwise judge stale).
function createExclusive(file, content) {
  const tmp = `${file}.tmp.${process.pid}.${++tmpSeq}.${Math.random().toString(36).slice(2)}`;
  const fd = openSync(tmp, "wx", 0o600);
  try { writeSync(fd, content); } finally { closeSync(fd); }
  try { linkSync(tmp, file); return true; }
  catch (e) { if (e.code === "EEXIST") return false; throw e; }
  finally { try { unlinkSync(tmp); } catch {} }
}

// Remove `file` only if it still holds exactly `raw` (a stale holder). The unlink is serialised by
// an exclusive guard named after that content, so of N processes that saw the same stale holder
// only one removes it, and it re-reads the file under the guard first: a fresh lock written by a
// faster peer is never unlinked. A guard left by a dead process is itself stale and removed the
// same way (depth-bounded). Returns "removed" | "gone" (no longer that content) | "busy" (a live
// peer holds the guard — it is mid-takeover).
function removeIfUnchanged(file, raw, depth = 0) {
  const guard = `${file}.takeover.${createHash("sha1").update(raw).digest("hex").slice(0, 16)}`;
  for (let i = 0; i < 2; i++) {
    if (createExclusive(guard, JSON.stringify({ pid: process.pid, at: new Date().toISOString() }) + "\n")) {
      try {
        if (readRaw(file) !== raw) return "gone";
        try { unlinkSync(file); } catch {}
        return "removed";
      } finally { try { unlinkSync(guard); } catch {} }
    }
    const graw = readRaw(guard);
    if (graw === null) continue;                       // guard released meanwhile: retry it
    const g = parseJson(graw);
    if (g && pidAlive(g.pid)) return "busy";
    if (depth >= 3 || removeIfUnchanged(guard, graw, depth + 1) === "busy") return "busy";
  }
  return "busy";
}

// Exclusive create of {pid, mode, at}. A lock whose pid is dead (or unreadable) is stale and taken
// over through removeIfUnchanged, so racing acquirers against one dead holder yield one winner.
// Returns { ok: true } or { ok: false, holder }.
export function acquireLock(file, mode, pid = process.pid) {
  mkdirSync(dirname(file), { recursive: true });
  const content = JSON.stringify({ pid, mode, at: new Date().toISOString() }) + "\n";
  for (let i = 0; i < 200; i++) {
    if (createExclusive(file, content)) return { ok: true };
    const raw = readRaw(file);
    if (raw === null) continue;                        // released between link and read: retry
    const holder = parseJson(raw);
    if (holder && holder.pid === pid) return { ok: true };
    if (holder && pidAlive(holder.pid)) return { ok: false, holder };
    if (removeIfUnchanged(file, raw) === "busy") sleepSync(10);   // a peer is taking over: let it finish
  }
  return { ok: false, holder: readJson(file) };
}

export function releaseLock(file, pid = process.pid) {
  const holder = readJson(file);
  if (holder && holder.pid === pid) try { unlinkSync(file); } catch {}
}

// A watcher's claim on the namespace: {pid, at} while it runs, {pid: null, released_at} after it exits.
// Active while the pid lives, or for holdMs after released_at.
export function preemptActive(file, holdMs, now = Date.now()) {
  const p = readJson(file);
  if (!p) return false;
  if (p.pid && pidAlive(p.pid)) return true;
  const t = Date.parse(p.released_at || p.at || "");
  return Number.isFinite(t) && now - t < holdMs;
}
const writePreempt = (file, content) => { mkdirSync(dirname(file), { recursive: true }); writeFileSync(file, JSON.stringify(content) + "\n", { mode: 0o600 }); };

// The human's answer to an open question (open_questions row q): a type:note on the question's reply
// channel carrying its task_id (accepted by the cb v2 inbox schemas, which have no type:answer), which
// closes it; with no task_id a type:answer with ref_id (open_questions' namespace-wide match).
export function answerEnvelope(q, text, from = "human") {
  const subject = clip(`answer: ${q.subject || `question #${q.id}`}`, 120);
  if (q.task_id) return { type: "note", task_id: q.task_id, from, to: q.from || "orchestrator", subject, body: { answer: text, question_id: q.id }, refs: [`${q.channel}#${q.id}`] };
  return { type: "answer", task_id: `question-${q.id}`, ref_id: q.id, from, to: q.from || "orchestrator", subject, body: { answer: text, question_id: q.id } };
}

// One tick: snapshot → plan → apply (or, with dryRun, only plan). State is mutated in place.
export async function tick(broker, state, cfg) {
  const snap = await snapshot(broker, cfg.ns, state);
  const { held, actions, sprint_marker, last_review } = planActions(snap, state, cfg);
  if (cfg.dryRun) return { actions, wakes: actions.filter(a => a.kind === "wake").map(a => a.wake) };
  state.held = held;
  state.sprint_marker = sprint_marker; state.last_review = last_review;
  state.held_seen = Math.max(state.held_seen || 0, ...snap.held.map(m => m.id));
  const wakes = await applyActions(broker, actions, state, cfg);
  return { actions, wakes };
}

// ── CLI ───────────────────────────────────────────────────────────────────────

export function parseArgs(argv) {
  const cfg = { once: false, dryRun: false, forceNs: false, intervalMs: 15000, maxStartsPerHour: 3, startCooldownMs: 120000, models: {}, reviewer: "reviewer", sender: "orchestrator", sinceId: null, state: null, reviewHead: null, reviewBase: "main", wakeIdle: false, service: false, lock: null, answer: null, text: null, answerFrom: "human" };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i], v = () => { if (i + 1 >= argv.length) throw new Error(`${a} needs a value`); return argv[++i]; };
    const int = () => { const n = Number(v()); if (!Number.isInteger(n) || n < 0) throw new Error(`${a} needs a non-negative integer`); return n; };
    if (a === "--ns") cfg.ns = v();
    else if (a === "--once") cfg.once = true;
    else if (a === "--dry-run") cfg.dryRun = true;
    else if (a === "--wake-idle") cfg.wakeIdle = true;
    else if (a === "--force-ns") cfg.forceNs = true;
    else if (a === "--service") cfg.service = true;
    else if (a === "--lock") cfg.lock = resolve(v());
    else if (a === "--answer") { const n = Number(v()); if (!Number.isInteger(n) || n <= 0) throw new Error("--answer needs a question id"); cfg.answer = n; }
    else if (a === "--text") cfg.text = v();
    else if (a === "--answer-from") cfg.answerFrom = v();
    else if (a === "--interval-ms") cfg.intervalMs = Math.max(1000, int());
    else if (a === "--max-starts-per-hour") cfg.maxStartsPerHour = int();
    else if (a === "--start-cooldown-ms") cfg.startCooldownMs = int();
    else if (a === "--since-id") cfg.sinceId = int();
    else if (a === "--state") cfg.state = resolve(v());
    else if (a === "--reviewer") cfg.reviewer = v();
    else if (a === "--sender") cfg.sender = v();
    else if (a === "--review-head") cfg.reviewHead = v();
    else if (a === "--review-base") cfg.reviewBase = v();
    else if (a === "--model") { const [w, ...m] = v().split("="); if (!w || !m.length) throw new Error("--model takes <worker>=<model-id>"); cfg.models[w] = m.join("="); }
    else throw new Error(`unknown argument ${a}`);
  }
  if (!cfg.ns || !/^[a-z0-9][a-z0-9-]*$/i.test(cfg.ns)) throw new Error("--ns <namespace> is required");
  if (cfg.answer != null && !(cfg.text && cfg.text.trim())) throw new Error("--answer needs --text \"<answer>\"");
  if (cfg.text != null && cfg.answer == null) throw new Error("--text is only for --answer");
  if (cfg.service && (cfg.once || cfg.dryRun)) throw new Error("--service cannot be combined with --once or --dry-run");
  if (!/^[a-z0-9][a-z0-9_.-]*$/i.test(cfg.answerFrom)) throw new Error("--answer-from must be a sender name");
  return cfg;
}

export function optedIn(ns, env = process.env) {
  return (env.ORCHESTRATION_LOOP_NAMESPACES || "").split(",").map(s => s.trim()).filter(Boolean).includes(ns);
}

async function main() {
  let cfg;
  try { cfg = parseArgs(process.argv.slice(2)); }
  catch (e) { console.error(`orchestrate: ${e.message}`); process.exit(2); }
  if (!cfg.forceNs && !optedIn(cfg.ns)) {
    console.error(`orchestrate: namespace ${cfg.ns} is not opted in (ORCHESTRATION_LOOP_NAMESPACES, or --force-ns)`);
    process.exit(2);
  }
  cfg.state ||= defaultStatePath(cfg.ns);
  cfg.reviewHead ||= process.env.ORCHESTRATION_LOOP_REVIEW_HEAD || null;
  let broker;
  while (!broker) {
    try { broker = await connectBroker({ url: process.env.BROKER_URL, secret: process.env.BROKER_SECRET || process.env.SHARED_SECRET,
                                         orchestratorToken: process.env.ORCHESTRATOR_TOKEN || null }); }
    catch (e) {
      if (!e.transient || cfg.once || cfg.dryRun) throw e;
      log(`connect failed: ${clip(e.message, 200)}; retrying in ${cfg.intervalMs}ms`);
      await new Promise(r => setTimeout(r, cfg.intervalMs));
    }
  }
  if (cfg.answer != null) {
    try { await answerQuestion(broker, cfg); } finally { await broker.close(); }
    return;
  }

  const lock = cfg.lock || lockPathFor(cfg.state, cfg.ns);
  const preempt = preemptPathFor(lock);
  const holdMs = Number(process.env.ORCHESTRATE_PREEMPT_HOLD_MS ?? 30 * 60_000);
  let held = false, preempting = false;
  const release = () => {
    if (held) { releaseLock(lock); held = false; }
    if (preempting) { writePreempt(preempt, { pid: null, released_at: new Date().toISOString() }); preempting = false; }
  };
  for (const sig of ["SIGTERM", "SIGINT", "SIGHUP"]) process.on(sig, () => { release(); process.exit(0); });
  const sleep = (ms) => new Promise(r => setTimeout(r, ms));
  // A service sleeps in 1s steps so a watcher's preempt takes effect within a second, not a whole interval.
  const nap = async (ms) => {
    for (const end = Date.now() + ms; Date.now() < end;) {
      if (cfg.service && held && preemptActive(preempt, holdMs)) return;
      await sleep(Math.min(1000, end - Date.now()));
    }
  };
  const loadOrInit = async () => {
    let state = loadState(cfg.state);
    while (!state) {
      try { state = await initState(broker, cfg.ns, cfg.sinceId); }
      catch (e) {
        if (!e.transient || cfg.once || cfg.dryRun) throw e;
        log(`init skipped: ${clip(e.message, 200)}; retrying in ${cfg.intervalMs}ms`);
        await sleep(cfg.intervalMs);
        continue;
      }
      if (!cfg.dryRun) saveState(cfg.state, state);
    }
    return state;
  };

  try {
    if (!cfg.dryRun && !cfg.service) {
      // Watch mode: the interactive orchestrator owns the namespace. Claim it, make a running service stand down.
      let r = acquireLock(lock, "watch");
      if (r.ok || r.holder?.mode === "service") { writePreempt(preempt, { pid: process.pid, at: new Date().toISOString() }); preempting = true; }
      if (!r.ok && r.holder?.mode === "service") {
        log(`service loop pid ${r.holder.pid} holds ${cfg.ns}: asking it to stand down`);
        const deadline = Date.now() + Math.max(120_000, 4 * cfg.intervalMs);
        while (!r.ok && r.holder?.mode === "service" && Date.now() < deadline) { await sleep(500); r = acquireLock(lock, "watch"); }
      }
      if (!r.ok) {
        const e = new Error(`namespace ${cfg.ns} is held by pid ${r.holder?.pid ?? "?"} (${r.holder?.mode ?? "?"} mode, ${lock}): one orchestration loop per namespace`);
        e.exitCode = 2; throw e;
      }
      held = true;
    }
    let state = cfg.service ? null : await loadOrInit();
    let standbyLogged = null;
    for (;;) {
      if (cfg.service) {
        if (held && preemptActive(preempt, holdMs)) {
          saveState(cfg.state, state); releaseLock(lock); held = false; state = null;
          log(`interactive watcher claimed ${cfg.ns}: service standing down`);
        }
        if (!held) {
          let why = preemptActive(preempt, holdMs) ? "an interactive watcher holds it (or exited less than ORCHESTRATE_PREEMPT_HOLD_MS ago)" : null;
          if (!why) { const r = acquireLock(lock, "service"); if (r.ok) held = true; else why = `pid ${r.holder?.pid ?? "?"} (${r.holder?.mode ?? "?"}) holds ${lock}`; }
          if (!held) {
            if (standbyLogged !== why) { log(`service standby for ${cfg.ns}: ${why}`); standbyLogged = why; }
            await sleep(cfg.intervalMs);
            continue;
          }
          standbyLogged = null;
          log(`service loop holds ${cfg.ns} (pid ${process.pid})`);
          state = await loadOrInit(); // re-read: a watcher may have advanced it meanwhile
        }
      }
      let out;
      try { out = await tick(broker, state, cfg); }
      catch (e) {
        // Broker/network still failing after the per-call retries: skip this tick, try again next one.
        // The in-memory state keeps whatever the tick already applied (a release done before the failure stays
        // recorded, so it is not sent twice) and is saved; surfaced wakes carry over. --once has no next tick.
        if (!e.transient || cfg.once || cfg.dryRun) throw e;
        log(`tick skipped: ${clip(e.message, 200)}; next tick in ${cfg.intervalMs}ms`);
        saveState(cfg.state, state);
        await nap(cfg.intervalMs);
        continue;
      }
      const { actions, wakes } = out;
      if (cfg.dryRun) { for (const a of actions) console.log(JSON.stringify({ dry_run: true, ...a })); return; }
      saveState(cfg.state, state);
      for (const w of wakes) { const { note_task_id, ...line } = w; console.log(JSON.stringify(line)); }
      if (cfg.once || (wakes.length && !cfg.service)) return;
      await nap(cfg.intervalMs);
    }
  } finally {
    release();
    await broker.close();
  }
}

// --answer: close an open question as the human. The reply goes to the question's expected_reply_channel
// (for the headless orchestrator, <ns>-orchestrator: its watchdog then launches it with the answer).
export async function answerQuestion(broker, cfg) {
  const { open = [] } = await broker.openQuestions(cfg.ns);
  const q = open.find(x => x.id === cfg.answer);
  if (!q) { const e = new Error(`question #${cfg.answer} is not open in ${cfg.ns}- (answered already, or not a question)`); e.exitCode = 1; throw e; }
  if (q.to !== "human") log(`question #${q.id} is addressed to ${q.to ?? "(nobody)"}, not human; answering anyway`);
  const channel = q.expected_reply_channel || `${cfg.ns}-${q.from}`;
  const r = await broker.send(channel, cfg.answerFrom, answerEnvelope(q, cfg.text, cfg.answerFrom));
  if (!r.id) throw new Error(`answer not posted: ${clip(r.text, 300)}`);
  console.log(JSON.stringify({ answered: q.id, task_id: q.task_id, channel, message_id: r.id }));
  return r.id;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().then(() => process.exit(0), (e) => { console.error(`orchestrate: ${e.exitCode ? e.message : e.stack || e.message}`); process.exit(e.exitCode ?? 1); });
}
