#!/usr/bin/env node
// Orchestration loop: the deterministic part of an orchestrator's turn, run as code instead of
// re-executed by a model every turn (docs/protocol-v3.md "Orchestration loop").
//
//   node runner/orchestrate.mjs --ns <ns> [--once] [--interval-ms 15000] [--state <file>] [--dry-run]
//                               [--max-starts-per-hour 3] [--start-cooldown-ms 120000]
//                               [--model <worker>=<id>]... [--reviewer reviewer] [--since-id <id>]
//                               [--sender orchestrator] [--review-head <ref>] [--review-base main] [--force-ns]
//                               [--wake-idle] [--service] [--headless] [--lock <file>]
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
//            FAIL/BLOCK (or harness-failed) result, an APPROVE/ADVISE/PASS on a sprint-close review or on any
//            per-branch review the --reviewer posted ('…-review-<worker>-<sha>'; merge approval; never FAIL, BLOCK or SKIP, never
//            another worker's task, whatever its task_id), a start backoff, a release the broker rejected, a held-task refused, a sprint ready
//            for review with no review head; with --wake-idle also a worker that went idle (every task it was
//            given this sprint has a done/skipped/failed result, its newest not failed — that one already woke —
//            nothing parked for it) while some task of the sprint is still open:
//            the point where the orchestrator hands it the next task. A PASS on any other task never wakes
// A wake is written to stdout as one JSON line, posted as a type:note to <ns>-orchestrator, recorded in
// the state file (never surfaced twice), and the loop exits 0: the orchestrator's background shell
// returns and its session takes the decision. The loop never merges, purges, stops a worker, restarts
// the broker, decides a plan or answers a question. No LLM call is made here.
//
// Service mode (--service, runner/orchestrator-service.sh): the loop does not exit on a wake. Each wake is
// still posted once as a note on <ns>-orchestrator (the headless orchestrator's inbox, so its watchdog
// launches it) and recorded in the state file; the loop keeps ticking.
// A service never exits 0 (cb-2026-11-15-loop-silent-exit; its plist sets KeepAlive true, and an older plist with
// KeepAlive {SuccessfulExit: false} relaunches only a non-zero exit): SIGTERM/SIGINT/SIGHUP release the lock and
// exit 128+signo (143/130/129), and an event loop that drains while the loop is pending, or a main() that returns,
// exits 1. Each such exit logs an ISO-timestamped line. A tick that still fails transiently after the per-call
// retries backs off intervalMs·2^(n-1), capped at ORCHESTRATE_MAX_BACKOFF_MS (default 5 min), reset on success.
// Silent-down alert: in standby, when no live loop holds the namespace (no live watcher pid, no live lock holder),
// it has been so for ORCHESTRATE_SILENT_ALERT_MS (default 15 min), and <ns>-orchestrator's max id grew since, the
// service logs it and posts one type:note from orchestration-loop to <ns>-orchestrator (which also wakes a
// headless orchestrator): once per down episode, at most once per ORCHESTRATE_SILENT_ALERT_REPEAT_MS (default 1h).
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
// re-arms after acting keeps the namespace. A --headless watch run (a watchdog-launched orchestrator session
// arming the watcher itself; orchestrator-watch.sh passes it) preempts only while it lives: its marker carries
// headless:true and gets no post-exit hold, so the service resumes on its next tick. A second watcher is
// refused (exit 2); a second service waits.
// Progress, not just a pid: the holder stamps tick_at (+ seen_id, the newest result/plan/question id its tick
// evaluated) into its lock after every tick and every completed broker call (≤ once per 15s). A standby service
// whose live holder has not stamped for ORCHESTRATE_TAKEOVER_MS (default 20 min) while a type result/question/plan
// newer than seen_id sits on <ns>-status takes the lock over (content-checked under the holder's guard, one
// winner), marks the preempt released and logs "service takeover for <ns>: holder pid P (mode) made no progress
// for N min while #ID (type) waits; taking over". It never signals the holder. Every loop re-checks the lock
// before each action and before saving state; one that lost it logs "lost <ns> to pid P" and stops: a watcher
// exits 2, a service returns to standby. A holder that keeps ticking is never taken over, wake or no wake.
// Stale code: a service whose orchestrate.mjs changed on disk since it started logs it and posts one note to
// <ns>-orchestrator naming the launchd label to restart (checked every 10 min; it never restarts itself).
//
// Opt-in: refuses (exit 2) unless --ns is listed in ORCHESTRATION_LOOP_NAMESPACES or --force-ns is given.
// Broker: BROKER_URL (base URL, a trailing /mcp is accepted) + BROKER_SECRET (else SHARED_SECRET).
// ORCHESTRATOR_TOKEN, when set, is sent as X-Orchestrator-Token so a broker that reserves the
// orchestrator sender (ORCHESTRATOR_TRUST_NAMESPACES) accepts the loop's releases and reviews.
// State: --state, default ~/.claude-broker/orchestrate-<ns>.json (mode 600).
import { readFileSync, writeFileSync, renameSync, mkdirSync, existsSync, chmodSync, openSync, closeSync, writeSync, unlinkSync, linkSync, statSync } from "node:fs";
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
const FINISHED_ANY = new Set(["done", "skipped", "failed"]);
const HOUR = 3600_000;
const HELD_PAGE = 100, HELD_PAGES = 10;
export const NOTIFY_ATTEMPTS = 3;
const DEFAULT_CHECKLIST = ["Secrets", "File ownership", "Test coverage", "No force-push markers", "No TODO/FIXME blocking"];

// A sprint-close review result that asks for the merge: APPROVE, ADVISE or PASS (incl. "PASS (with
// advisories)", "PASS — …"), as a whole word. FAIL/BLOCK wake as a result instead; SKIP never wakes.
export const MERGE_APPROVAL_RE = /^(APPROVE|ADVISE|PASS)\b/;
export const isReviewTask =(taskId) => /-review-sprint-close(-\d+)?$/.test(taskId || "");
// A per-branch review: '<ns>-<date>-review-<worker>-<sha>' (dx), the reviewer's verdict on one worker's head.
export const isBranchReviewTask = (taskId) => /-review-[a-z0-9][a-z0-9-]*-[0-9a-f]{7,40}$/.test(taskId || "");
// A ledger row whose result the reviewer posted (the ledger's worker is the inbox suffix, e.g. 'reviewer' for dx-reviewer).
export const isReviewerRow = (r, cfg) => !!r?.worker && (r.worker === (cfg.reviewer || "reviewer") || r.worker === `${cfg.ns}-${cfg.reviewer || "reviewer"}`);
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
export async function connectBroker({ url, secret, orchestratorToken, callTimeoutMs, retry = {}, onCall = () => {} }) {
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
    onCall(name);
    return text;
  }, { ...retry, label: name, onRetry: reconnect });
  const json = async (name, args) => JSON.parse(await call(name, args));
  const rest = (method, path, body) => withRetry(async () => {
    const res = await fetch(`${base}${path}`, {
      method, headers: { ...headers, ...(body ? { "Content-Type": "application/json" } : {}) },
      body: body ? JSON.stringify(body) : undefined, signal: AbortSignal.timeout(timeout),
    });
    const data = await res.json().catch(() => ({}));
    onCall(`${method} ${path}`);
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
    // broker-feedback reports on <ns>-orchestrator (other namespaces' bug/issue/suggestion reports), one page.
    // since_id 0 (cold start) returns the newest page, which only sets the baseline (planActions).
    readFeedback: async (ns, since_id) => parseRows(await call("read_messages", {
      channel: `${ns}-orchestrator`, filter_type: "broker-feedback", limit: HELD_PAGE, ...(since_id > 0 ? { since_id } : {}),
    })),
    // The oldest decision-class message (type result, question or plan) on <ns>-status after since_id, or null:
    // one filtered page of 1 per type, no long poll. Used only by a standby service deciding on a takeover.
    firstDecision: async (ns, since_id) => {
      let first = null;
      for (const type of ["result", "question", "plan"]) {
        const [m] = parseRows(await call("read_messages", { channel: `${ns}-status`, filter_type: type, limit: 1, since_id: Math.max(1, since_id) }));
        if (m && (!first || m.id < first.id)) first = { id: m.id, type };
      }
      return first;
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

// Wake classes whose decision is immutable once the result lands (task_id, worker, summary), each with its own
// baseline in state.wake_baselines. A class a state file has not evaluated yet is 'pending': its first tick
// baselines it to the newest result it sees and wakes on none of them, so adding a class never replays history
// (dx: ~117 stale merge-approval wakes from a result_baseline that no sprint-close review ever advanced).
// 'result' is the high-water mark for FAIL/BLOCK/failed result wakes: a row at or below it never wakes again, even
// if the ledger re-derives it failed later (dx 11-22: #258320 then #241122, days-old merged PASS rows flipped by the
// plan prune) — except a harness FAIL (verification_failed) on a result completed within ORCHESTRATE_LATE_VERIFY_MS.
export const WAKE_CLASSES = ["merge_sprint", "merge_branch", "result"];
// The verifier grades a result after it lands: its FAIL may arrive after the result baseline moved past the row.
export const LATE_VERIFY_MS = () => Number(process.env.ORCHESTRATE_LATE_VERIFY_MS ?? 6 * 3600_000);

export function loadState(file) {
  if (!file || !existsSync(file)) return null;
  const state = JSON.parse(readFileSync(file, "utf8"));
  const known = new Set(state.wake_classes || []);
  for (const cls of WAKE_CLASSES) if (!known.has(cls)) (state.wake_baselines ||= {})[cls] = "pending";
  state.wake_classes = [...WAKE_CLASSES];
  return state;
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
  // feedback_seen null: the first tick baselines it to the newest broker-feedback without waking.
  const state = { ns, sprint_marker: 0, last_review: null, result_baseline: 0, held_seen: 0, feedback_seen: null, held: {}, surfaced: [], starts: {}, released: [], reviews: [] };
  const classBaselines = (id) => { state.wake_classes = [...WAKE_CLASSES]; state.wake_baselines = Object.fromEntries(WAKE_CLASSES.map(c => [c, id])); };
  if (sinceId != null) { state.sprint_marker = sinceId; state.result_baseline = sinceId; state.feedback_seen = sinceId; classBaselines(sinceId); return state; }
  const full = await broker.ledger(ns, 0);
  for (const t of full.tasks) if (isReviewTask(t.task_id) && t.dispatch_id != null && t.dispatch_id > state.sprint_marker) {
    state.sprint_marker = t.dispatch_id; state.last_review = t.task_id;
  }
  state.result_baseline = await broker.maxId(`${ns}-status`);
  classBaselines(state.result_baseline);
  return state;
}

// ── Snapshot + pure planning ──────────────────────────────────────────────────

// The ledger window starts at the sprint marker; a held task may depend on one finished in an earlier
// sprint, so dependencies missing from the window are resolved against the whole ledger (depRows).
export async function snapshot(broker, ns, state) {
  const [ledger, questions, workers, held, feedback] = await Promise.all([
    broker.ledger(ns, Math.max(0, (state.sprint_marker || 0) - 1)),
    broker.openQuestions(ns),
    broker.workers(),
    broker.readHeld(ns, state.held_seen || 0),
    broker.readFeedback ? broker.readFeedback(ns, state.feedback_seen || 0) : [],
  ]);
  const inWindow = new Set((ledger.tasks || []).map(r => r.task_id));
  const tasks = [...Object.values(state.held || {}).map(h => h.task), ...held.map(m => m.content?.body?.task)];
  const missing = new Set();
  for (const t of tasks) for (const d of Array.isArray(t?.depends_on) ? t.depends_on : []) if (!inWindow.has(depTaskId(d))) missing.add(depTaskId(d));
  const depRows = {};
  if (missing.size) for (const r of (await broker.ledger(ns, 0)).tasks || []) if (missing.has(r.task_id)) depRows[r.task_id] = r;
  return { now: Date.now(), ledger, questions: questions.open || [], workers: workers.filter(w => w.ns === ns), held, feedback, depRows };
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
  // mode it is never a wake. Wake notes go to <ns>-orchestrator, so one naming the task_id of any open
  // question answered there would close it — a human question, or one asked by an orchestrator under a
  // renamed sender, whatever its target: those notes carry the loop's task_id (note_task_id).
  const humanTasks = new Set();
  for (const q of snap.questions) {
    if (q.task_id && (q.expected_reply_channel ?? `${ns}-orchestrator`) === `${ns}-orchestrator`) humanTasks.add(q.task_id);
    if (q.to !== "human") continue;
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
  // Broker-feedback bug reports wake once per message id; issue/suggestion never wake (read at turn start).
  // Nothing wakes until feedback_seen has a baseline (first tick, or a state file from an older loop).
  if (state.feedback_seen != null) for (const m of snap.feedback || []) {
    const c = m.content, b = c?.body;
    if (c?.type !== "broker-feedback" || !(m.id > state.feedback_seen) || b?.kind !== "bug") continue;
    // The manifest is warn-only and the sender may be cross-namespace: every field in the line is untrusted.
    const oneLine = (v, n) => clip(String(v).replace(/[\u0000-\u001f\u007f]+/g, " "), n);
    const from = oneLine(typeof c.from === "string" && c.from ? c.from : m.sender, 32);
    const severity = typeof b.severity === "string" && b.severity ? oneLine(b.severity, 32) : null;
    const subject = oneLine(c.subject ?? c.summary ?? "(no subject)", 120);
    wake(`feedback:${m.id}`, {
      wake: "broker-feedback", id: m.id, from, ns: typeof b.ns === "string" ? b.ns : null, severity, task_id: null,
      channel: `${ns}-orchestrator`, line: `bug from ${from}${severity ? ` (${severity})` : ""}: ${subject}`,
    });
  }
  for (const p of snap.ledger.plans_awaiting_decision || []) wake(`plan:${p.id}`, {
    wake: "plan", id: p.id, task_id: p.task_id, channel: p.channel,
    line: `plan #${p.id} from ${p.from} on ${p.task_id} awaits decide_plan`,
  });
  // Per-class merge baselines: a state without wake_baselines (raw/old) uses result_baseline; 'pending' (a class
  // new to this file, see loadState) takes the newest result in this snapshot and wakes on nothing at or below it.
  const maxResult = rows.reduce((m, r) => (r.result_id != null && r.result_id > m ? r.result_id : m), state.result_baseline || 0);
  const classBase = {};
  for (const cls of WAKE_CLASSES) {
    const b = state.wake_baselines?.[cls];
    classBase[cls] = b === "pending" ? maxResult : (typeof b === "number" ? b : (state.result_baseline || 0));
  }
  // Each class advances to the newest result evaluated, but never past a merge wake that is not surfaced yet
  // (its notify may fail and must be re-planned next tick). This keeps a namespace without '-review-sprint-close'
  // from carrying an ever-older merge baseline, and makes merge wakes immune to the surfaced trim.
  const nextBase = Object.fromEntries(WAKE_CLASSES.map(c => [c, Math.max(classBase[c], maxResult)]));
  for (const r of rows) {
    if (r.result_id == null) continue;
    const s = r.summary || "";
    const mergeCls = MERGE_APPROVAL_RE.test(s) && !(r.state === "failed" || /^(FAIL|BLOCK)/.test(s))
      ? (isReviewTask(r.task_id) ? "merge_sprint" : (isReviewerRow(r, cfg) && isBranchReviewTask(r.task_id) ? "merge_branch" : null)) : null;
    if (mergeCls) {
      if (r.result_id <= classBase[mergeCls]) continue;
      if (!surfaced.has(`merge:${r.result_id}`)) nextBase[mergeCls] = Math.min(nextBase[mergeCls], r.result_id - 1);
    } else if (r.result_id <= (state.result_baseline || 0)) continue;
    const failedRow = r.state === "failed" || /^(FAIL|BLOCK)/.test(s);
    if (!mergeCls && failedRow) {
      if (r.result_id <= classBase.result) {
        const done = r.completed_at ? Date.parse(r.completed_at) : NaN;
        if (!(r.verification_failed?.length && snap.now - done <= LATE_VERIFY_MS())) continue;
      } else if (!surfaced.has(`result:${r.result_id}`)) nextBase.result = Math.min(nextBase.result, r.result_id - 1);
    }
    if (failedRow) wake(`result:${r.result_id}`, {
      wake: "result", id: r.result_id, task_id: r.task_id, channel: `${ns}-status`,
      line: `result #${r.result_id} on ${r.task_id} from ${r.worker}: ${clip(s, 140)}${r.verification_failed ? ` (harness failed: ${r.verification_failed.join(", ")})` : ""}`,
    });
    // A per-branch review (dx dispatches '<ns>-<date>-review-<worker>-<sha>', never '-review-sprint-close') is a
    // merge decision too, but only when the reviewer itself posted it: a '-review-' task_id alone is not enough
    // (a writer's cb-…-review-advisories), and neither is the reviewer alone (its PASS on any other task stays plain).
    else if (mergeCls) wake(`merge:${r.result_id}`, {
      wake: "merge-approval", id: r.result_id, task_id: r.task_id, channel: `${ns}-status`,
      line: `${isReviewTask(r.task_id) ? "sprint-close review" : "review"} ${r.task_id} ${s.split(/\s/)[0]}: merge needs your approval — ${clip(s, 120)}`,
    });
  }

  // Idle workers (--wake-idle): one wake per worker per latest result, never while the whole sprint is finished
  // (ready-for-review / the review dispatch below covers that) and never for a worker with a parked task.
  if (cfg.wakeIdle) {
    // A 'failed' row is finished too (it already woke as a result): a namespace that never dispatches a
    // '-review-sprint-close' task keeps sprint_marker 0, so its window is the whole history, and one old failed
    // (often harness-failed PASS) row per worker used to keep every worker from ever going idle (dx, 2026-11-16).
    const windowRows = rows.filter(r => r.dispatch_id != null && r.dispatch_id > (state.sprint_marker || 0) && r.worker);
    const sprintOpen = windowRows.some(r => !FINISHED_ANY.has(r.state));
    const parkedFor = new Set(Object.values(held).map(h => h.task?.to));
    const byWorker = new Map();
    for (const r of windowRows) (byWorker.get(r.worker) || byWorker.set(r.worker, []).get(r.worker)).push(r);
    for (const [worker, wr] of byWorker) {
      if (!sprintOpen || parkedFor.has(worker) || !wr.every(r => FINISHED_ANY.has(r.state) && r.result_id != null)) continue;
      const last = wr.reduce((a, b) => (b.result_id > a.result_id ? b : a));
      // A failed latest result already woke as a result: no second wake for the same message.
      if (last.result_id <= (state.result_baseline || 0) || last.state === "failed") continue;
      // Trim-proof: once a worker's idle wake on a result surfaced (state.idle_seen), never again at or below it.
      if (last.result_id <= (state.idle_seen?.[worker] ?? 0)) continue;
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
  return { held, actions, sprint_marker: sprintMarker, last_review: lastReview, wake_baselines: nextBase };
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
    if (w.wake === "worker-idle" && key.startsWith("idle:")) {
      const worker = key.slice(5, key.lastIndexOf(":"));
      (state.idle_seen ||= {})[worker] = Math.max(state.idle_seen[worker] ?? 0, w.id);
    }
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
    // One loop acts per namespace: a loop whose lock was taken over (standby takeover) stops before its next write.
    if (cfg.ownsLock && !cfg.ownsLock()) { const e = new Error(`lost the ${cfg.ns} lock before ${a.kind}${a.task_id ? ` ${a.task_id}` : ""}`); e.lostLock = true; throw e; }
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
      const line = `start ${a.worker}${a.model ? ` [${a.model}]` : ""} for ${a.task_id}: HTTP ${r.status}${r.data?.error ? ` ${r.data.error}` : ""}`;
      const running = (state.already_running ||= {});
      if (r.status >= 200 && r.status < 300) {
        // Only a real start counts toward --max-starts-per-hour (and so toward start-backoff).
        ((state.starts ||= {})[a.worker] ||= []).push(Date.now());
        state.starts[a.worker] = state.starts[a.worker].filter(ts => Date.now() - ts < HOUR);
        delete running[a.worker];
        log(line);
      } else if (r.status === 409) {
        // "already running": the worker is up (GET /workers lagged), nothing was started. Not counted,
        // logged once per worker per running pid (cb-2026-11-15-loop-409-not-a-start).
        const pid = /\(pid ([^)]+)\)/.exec(r.data?.error || "")?.[1] ?? "?";
        if (running[a.worker] !== pid) { running[a.worker] = pid; log(`${line} (running; not counted as a start)`); }
      } else {
        // Any other failure (404/500/503...) still counts, so --start-cooldown-ms and start-backoff apply
        // instead of a retry every tick (cb-2026-11-15-loop-count-failed-starts).
        ((state.starts ||= {})[a.worker] ||= []).push(Date.now());
        state.starts[a.worker] = state.starts[a.worker].filter(ts => Date.now() - ts < HOUR);
        log(line);
      }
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

// Every line carries an ISO time (lines that already start with one keep it), so an incident has a timeline.
let log = (msg) => process.stderr.write(`[orchestrate] ${/^\d{4}-\d\d-\d\dT/.test(msg) ? "" : new Date().toISOString() + " "}${msg}\n`);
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

// Progress stamp: the holder rewrites its own lock as {pid, mode, at, tick_at, ...extra}. Serialised with a
// takeover by the same content-named guard removeIfUnchanged uses, so a stamp never overwrites a lock another
// loop has just taken, and a taker that read the old content sees it changed ("gone") and backs off.
// Returns true while `pid` still holds the lock, false once it lost it (another pid's lock, or none).
export function touchLock(file, extra = {}, pid = process.pid, now = new Date()) {
  const raw = readRaw(file);
  const cur = raw === null ? null : parseJson(raw);
  if (!cur || cur.pid !== pid) return false;
  const guard = `${file}.takeover.${createHash("sha1").update(raw).digest("hex").slice(0, 16)}`;
  if (!createExclusive(guard, JSON.stringify({ pid, at: now.toISOString() }) + "\n")) return true;  // a taker is mid-check: stamp next time
  try {
    if (readRaw(file) !== raw) return readJson(file)?.pid === pid;
    const tmp = `${file}.tmp.${pid}.${++tmpSeq}`;
    writeFileSync(tmp, JSON.stringify({ ...cur, ...extra, pid, tick_at: now.toISOString() }) + "\n", { mode: 0o600 });
    renameSync(tmp, file);
    return true;
  } finally { try { unlinkSync(guard); } catch {} }
}

// The holder's last progress: tick_at (stamped by a loop with this code), else the lock's own `at`.
export function lockProgressAt(holder) {
  const t = Date.parse(holder?.tick_at || holder?.at || "");
  return Number.isFinite(t) ? t : null;
}

// Take the lock from a live holder that made no progress (service standby takeover). Only succeeds if the lock
// still holds exactly `raw` (the stalled holder's content, re-checked under its guard): a holder that stamped
// meanwhile, or a peer that took it first, wins. → true when this pid now holds the lock.
export function takeOverLock(file, raw, mode, pid = process.pid) {
  if (removeIfUnchanged(file, raw) !== "removed") return false;
  return createExclusive(file, JSON.stringify({ pid, mode, at: new Date().toISOString() }) + "\n") || readJson(file)?.pid === pid;
}

export function releaseLock(file, pid = process.pid) {
  const holder = readJson(file);
  if (holder && holder.pid === pid) try { unlinkSync(file); } catch {}
}

// A watcher's claim on the namespace: {pid, at, headless} while it runs, {pid: null, released_at, headless} after
// it exits. Active while the pid lives, or for holdMs after released_at — except a headless watcher's, which
// ends with its pid (no hold: nobody re-arms interactively after it).
export function preemptActive(file, holdMs, now = Date.now()) {
  const p = readJson(file);
  if (!p) return false;
  if (p.pid && pidAlive(p.pid)) return true;
  if (p.headless === true) return false;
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
  const { held, actions, sprint_marker, last_review, wake_baselines } = planActions(snap, state, cfg);
  if (cfg.dryRun) return { actions, wakes: actions.filter(a => a.kind === "wake").map(a => a.wake) };
  state.held = held;
  state.wake_classes = [...WAKE_CLASSES]; state.wake_baselines = wake_baselines;
  state.sprint_marker = sprint_marker; state.last_review = last_review;
  state.held_seen = Math.max(state.held_seen || 0, ...snap.held.map(m => m.id));
  if (snap.feedback) state.feedback_seen = Math.max(state.feedback_seen || 0, ...snap.feedback.map(m => m.id));
  const wakes = await applyActions(broker, actions, state, cfg);
  // The newest decision-class id this tick evaluated (results, plans, questions): stamped in the lock as seen_id.
  const ids = [...(snap.ledger.tasks || []).map(r => r.result_id), ...(snap.ledger.plans_awaiting_decision || []).map(p => p.id), ...snap.questions.map(q => q.id)];
  const seen_id = ids.reduce((m, id) => (Number.isInteger(id) && id > m ? id : m), 0);
  return { actions, wakes, seen_id };
}

// ── CLI ───────────────────────────────────────────────────────────────────────

export function parseArgs(argv) {
  const cfg = { once: false, dryRun: false, forceNs: false, intervalMs: 15000, maxStartsPerHour: 3, startCooldownMs: 120000, models: {}, reviewer: "reviewer", sender: "orchestrator", sinceId: null, state: null, reviewHead: null, reviewBase: "main", wakeIdle: false, service: false, lock: null, answer: null, text: null, answerFrom: "human", headless: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i], v = () => { if (i + 1 >= argv.length) throw new Error(`${a} needs a value`); return argv[++i]; };
    const int = () => { const n = Number(v()); if (!Number.isInteger(n) || n < 0) throw new Error(`${a} needs a non-negative integer`); return n; };
    if (a === "--ns") cfg.ns = v();
    else if (a === "--once") cfg.once = true;
    else if (a === "--dry-run") cfg.dryRun = true;
    else if (a === "--wake-idle") cfg.wakeIdle = true;
    else if (a === "--force-ns") cfg.forceNs = true;
    else if (a === "--service") cfg.service = true;
    else if (a === "--headless") cfg.headless = true;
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
  if (cfg.service && cfg.headless) throw new Error("--headless is for a watch run, not --service");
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
  // Progress stamp hook (set once the loop holds its lock): every completed broker call counts as progress.
  let onProgress = () => {};
  let broker;
  while (!broker) {
    try { broker = await connectBroker({ url: process.env.BROKER_URL, secret: process.env.BROKER_SECRET || process.env.SHARED_SECRET,
                                         orchestratorToken: process.env.ORCHESTRATOR_TOKEN || null, onCall: () => onProgress() }); }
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
    if (preempting) { writePreempt(preempt, { pid: null, released_at: new Date().toISOString(), headless: cfg.headless }); preempting = false; }
  };
  const iso = () => new Date().toISOString();
  for (const [sig, signo] of [["SIGTERM", 15], ["SIGINT", 2], ["SIGHUP", 1]]) process.on(sig, () => {
    release();
    if (!cfg.service) process.exit(0);
    // Never exit 0 in service mode: launchd relaunches any non-zero exit (launchctl bootout stops it for good).
    log(`${iso()} service ${cfg.ns} pid ${process.pid} got ${sig}: lock released, exit ${128 + signo}`);
    process.exit(128 + signo);
  });
  if (cfg.service) process.on("beforeExit", () => {
    // Nothing left to run while main() is still pending (it never resolves in service mode): not a clean stop.
    log(`${iso()} service ${cfg.ns} pid ${process.pid}: event loop drained while the loop was running, exit 1`);
    release();
    process.exit(1);
  });
  const sleep = (ms) => new Promise(r => setTimeout(r, ms));
  const envMs = (k, d) => { const n = Number(process.env[k]); return Number.isFinite(n) && n > 0 ? n : d; };
  const maxBackoffMs = Math.max(cfg.intervalMs, envMs("ORCHESTRATE_MAX_BACKOFF_MS", 5 * 60_000));
  const silentMs = envMs("ORCHESTRATE_SILENT_ALERT_MS", 15 * 60_000);
  const silentRepeatMs = envMs("ORCHESTRATE_SILENT_ALERT_REPEAT_MS", HOUR);
  // A loop that lives: a watcher whose pid runs, or a lock holder (other than this service) whose pid runs.
  const liveLoop = () => {
    const p = readJson(preempt);
    if (p?.pid && pidAlive(p.pid)) return true;
    const h = readJson(lock);
    return !!(h?.pid && h.pid !== process.pid && pidAlive(h.pid));
  };
  // Silent-down episode while the service is in standby: { since, baseline (max id of <ns>-orchestrator), alerted, checkedAt }.
  let down = null, lastSilentAlert = 0;
  const checkSilentDown = async () => {
    if (liveLoop()) { down = null; return; }
    const now = Date.now();
    if (!down) {
      // A released watcher's marker dates the start of the gap; otherwise it starts now.
      const rel = Date.parse(readJson(preempt)?.released_at || "");
      down = { since: Number.isFinite(rel) && rel < now ? rel : now, baseline: null, alerted: false, checkedAt: 0 };
    }
    try {
      if (down.baseline == null) { down.baseline = await broker.maxId(`${cfg.ns}-orchestrator`); return; }
      if (down.alerted || now - down.since < silentMs || now - lastSilentAlert < silentRepeatMs || now - down.checkedAt < 60_000) return;
      down.checkedAt = now;
      const max = await broker.maxId(`${cfg.ns}-orchestrator`);
      if (!(max > down.baseline)) return;
      const mins = Math.round((now - down.since) / 60_000);
      const line = `no orchestration loop has run for ${cfg.ns} for ${mins} min (since ${new Date(down.since).toISOString()}) and ${cfg.ns}-orchestrator got messages after #${down.baseline} (newest #${max}); the service is in standby because the namespace is still preempted. Re-arm the watcher, or let the hold (ORCHESTRATE_PREEMPT_HOLD_MS) expire`;
      log(`${iso()} silent-down alert: ${line}`);
      await broker.send(`${cfg.ns}-orchestrator`, LOOP_SENDER, {
        type: "note", task_id: `${cfg.ns}-orchestration-loop`, from: LOOP_SENDER, to: "orchestrator",
        subject: clip(`orchestration loop down ${mins}m with unread messages`, 120), body: line,
      });
      down.alerted = true; lastSilentAlert = now;   // a failed post is retried on the next check (≥ 60s)
    } catch (e) { log(`silent-down check failed: ${clip(e.message, 200)}`); }
  };
  // Progress + ownership. The holder stamps tick_at (and seen_id, the newest decision id its last tick evaluated)
  // into its lock after every tick and after a completed broker call (at most every 15s), so a loop whose calls
  // hang stops advancing it. Before each action it re-reads the lock (cfg.ownsLock); a loop that lost it stops.
  const takeoverMs = envMs("ORCHESTRATE_TAKEOVER_MS", 20 * 60_000);
  let lastStamp = 0, seenId = null, lost = false;
  cfg.ownsLock = () => !lost && readJson(lock)?.pid === process.pid;
  const stamp = (force = false) => {
    if (!held || cfg.dryRun || (!force && Date.now() - lastStamp < 15_000)) return;
    lastStamp = Date.now();
    try { if (!touchLock(lock, seenId != null ? { seen_id: seenId } : {})) lost = true; }
    catch (e) { log(`lock stamp failed: ${clip(e.message, 160)}`); }
  };
  onProgress = () => stamp();
  // A loop whose lock another loop took: log it; a watcher exits 2 (orchestrator-watch.sh passes it through, as
  // for "namespace held"), a service goes back to standby. Its unsaved state is dropped: the new holder re-read it.
  const lostLock = () => {
    const h = readJson(lock);
    log(`${iso()} lost ${cfg.ns} to pid ${h?.pid ?? "?"} (${h?.mode ?? "?"}): ${cfg.service ? "back to standby" : "exiting"} without acting`);
    held = false; lost = false; preempting = cfg.service ? preempting : false;
    if (!cfg.service) { const e = new Error(`namespace ${cfg.ns} was taken over by pid ${h?.pid ?? "?"} (${h?.mode ?? "?"} mode, ${lock})`); e.exitCode = 2; throw e; }
  };
  // Standby takeover: { pid, raw, baseline } of the live holder being watched (baseline = <ns>-status max id when
  // its stall was first seen, for a holder that stamps no seen_id).
  let stalled = null;
  const tryTakeover = async () => {
    const raw = readRaw(lock), h = raw && parseJson(raw);
    if (!h?.pid || h.pid === process.pid || !pidAlive(h.pid)) { stalled = null; return false; }
    const p = readJson(preempt);
    if (p?.pid && pidAlive(p.pid) && p.pid !== h.pid) { stalled = null; return false; }   // a different live watcher claims it
    const since = lockProgressAt(h), now = Date.now();
    if (since == null || now - since < takeoverMs) { stalled = null; return false; }
    try {
      if (stalled?.pid !== h.pid) stalled = { pid: h.pid, baseline: Number.isInteger(h.seen_id) ? h.seen_id : await broker.maxId(`${cfg.ns}-status`) };
      const d = await broker.firstDecision(cfg.ns, Number.isInteger(h.seen_id) ? h.seen_id : stalled.baseline);
      if (!d) return false;
      if (readRaw(lock) !== raw) return false;   // the holder stamped (or let go) while we asked: not stalled
      const mins = Math.round((now - since) / 60_000);
      if (!takeOverLock(lock, raw, "service")) return false;
      writePreempt(preempt, { pid: null, released_at: iso(), headless: true, superseded_by: process.pid, superseded_pid: h.pid });
      log(`${iso()} service takeover for ${cfg.ns}: holder pid ${h.pid} (${h.mode ?? "?"}) made no progress for ${mins} min while #${d.id} (${d.type}) waits; taking over (ORCHESTRATE_TAKEOVER_MS=${takeoverMs})`);
      stalled = null;
      return true;
    } catch (e) { log(`takeover check failed: ${clip(e.message, 200)}`); return false; }
  };
  // Stale code: launchd keeps a service on the orchestrate.mjs it started with (dx ran 11-15 code through 11-22,
  // missing the 11-16 idle-wake fix). Once the file on disk changes, log it and post one note to <ns>-orchestrator.
  const selfFile = fileURLToPath(import.meta.url);
  const mtime = () => { try { return statSync(selfFile).mtimeMs; } catch { return null; } };
  const startedAt = iso(), loadedMtime = mtime();
  let codeCheckedAt = 0, codeAlerted = false;
  const checkStaleCode = async () => {
    if (!cfg.service || codeAlerted || loadedMtime == null || Date.now() - codeCheckedAt < 10 * 60_000) return;
    codeCheckedAt = Date.now();
    const m = mtime();
    if (m == null || m === loadedMtime) return;
    const line = `service pid ${process.pid} for ${cfg.ns} runs runner/orchestrate.mjs as loaded at ${startedAt}; the file changed on ${new Date(m).toISOString()}, so fixes since then are not live. Restart com.claude.broker.orchestrate.${cfg.ns} (human-approved) to load them`;
    log(`${iso()} stale code: ${line}`);
    try {
      await broker.send(`${cfg.ns}-orchestrator`, LOOP_SENDER, { type: "note", task_id: `${cfg.ns}-orchestration-loop`, from: LOOP_SENDER, to: "orchestrator",
                                                                subject: clip(`orchestration service runs stale code (loaded ${startedAt})`, 120), body: line });
      codeAlerted = true;
    } catch (e) { log(`stale-code note not posted: ${clip(e.message, 200)}`); }
  };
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
      if (r.ok || r.holder?.mode === "service") { writePreempt(preempt, { pid: process.pid, at: new Date().toISOString(), headless: cfg.headless }); preempting = true; }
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
    let standbyLogged = null, failStreak = 0;
    for (;;) {
      if (held && !cfg.dryRun && !cfg.ownsLock()) { lostLock(); state = null; }
      if (cfg.service) {
        await checkStaleCode();
        if (held && preemptActive(preempt, holdMs)) {
          saveState(cfg.state, state); releaseLock(lock); held = false; state = null;
          log(`${iso()} ${readJson(preempt)?.headless === true ? "headless" : "interactive"} watcher claimed ${cfg.ns}: service standing down`);
        }
        if (!held) {
          let why = preemptActive(preempt, holdMs) ? "a watcher holds it (or an interactive one exited less than ORCHESTRATE_PREEMPT_HOLD_MS ago)" : null;
          if (!why) { const r = acquireLock(lock, "service"); if (r.ok) held = true; else why = `pid ${r.holder?.pid ?? "?"} (${r.holder?.mode ?? "?"}) holds ${lock}`; }
          // A live holder that made no progress for ORCHESTRATE_TAKEOVER_MS while a decision waits loses the namespace.
          if (!held && await tryTakeover()) held = true;
          if (!held) {
            if (standbyLogged !== why) { log(`${iso()} service standby for ${cfg.ns}: ${why}`); standbyLogged = why; }
            await checkSilentDown();
            await sleep(cfg.intervalMs);
            continue;
          }
          standbyLogged = null; down = null;
          log(`service loop holds ${cfg.ns} (pid ${process.pid})`);
          state = await loadOrInit(); // re-read: a watcher may have advanced it meanwhile
        }
      }
      let out;
      try { out = await tick(broker, state, cfg); }
      catch (e) {
        if (e.lostLock) { lostLock(); state = null; continue; }   // service only: a watcher threw above
        // Broker/network still failing after the per-call retries: skip this tick, try again next one.
        // The in-memory state keeps whatever the tick already applied (a release done before the failure stays
        // recorded, so it is not sent twice) and is saved; surfaced wakes carry over. --once has no next tick.
        if (!e.transient || cfg.once || cfg.dryRun) throw e;
        // A service backs off while the broker keeps failing (intervalMs·2^(n-1), capped); watch mode keeps its interval.
        failStreak++;
        const wait = cfg.service ? Math.min(maxBackoffMs, cfg.intervalMs * 2 ** Math.min(failStreak - 1, 20)) : cfg.intervalMs;
        log(`tick skipped: ${clip(e.message, 200)}; next tick in ${wait}ms${failStreak > 1 ? ` (${failStreak} in a row)` : ""}`);
        if (held && !cfg.ownsLock()) continue;   // taken over meanwhile: never save over the new holder's state
        saveState(cfg.state, state);
        stamp(true);
        await nap(wait);
        continue;
      }
      if (failStreak) { log(`${iso()} tick ok again after ${failStreak} transient failure(s)`); failStreak = 0; }
      const { actions, wakes } = out;
      if (cfg.dryRun) { for (const a of actions) console.log(JSON.stringify({ dry_run: true, ...a })); return; }
      if (held && !cfg.ownsLock()) continue;     // taken over during the tick: the top of the loop handles it
      saveState(cfg.state, state);
      if (out.seen_id) seenId = Math.max(seenId || 0, out.seen_id);
      stamp(true);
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
  // A --service main() never returns; if it ever does, exit 1 so launchd relaunches it (never a silent exit 0).
  const service = process.argv.includes("--service");
  main().then(() => {
    if (service) { log(`${new Date().toISOString()} service main() returned: exit 1`); process.exit(1); }
    process.exit(0);
  }, (e) => {
    console.error(`orchestrate: ${service ? `${new Date().toISOString()} ` : ""}${e.exitCode ? e.message : e.stack || e.message}`);
    process.exit(e.exitCode || 1);
  });
}
