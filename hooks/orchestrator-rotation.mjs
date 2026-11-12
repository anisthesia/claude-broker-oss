#!/usr/bin/env node
// Rotation for interactive orchestrator sessions (docs/protocol-v3.md "Orchestrator rotation").
//
// hooks/rotation.mjs covers headless workers: the watchdog measures their stream-json and writes a flag.
// An orchestrator you run yourself has no watchdog, so nothing measured it and nothing told it to hand
// off (Nov 2026 review: 38 of 46 orchestrator sessions went past 150k, max 761k). This hook does both:
//
//   post-tool   PostToolUse. Reads the session's own transcript tail (hook input transcript_path) and
//               takes the context size from the last assistant usage (input + cache read + cache
//               creation). At ORCHESTRATOR_ROTATE_AT_TOKENS (default 150000, 0 = off) it hands the session
//               a ROTATE NOW instruction: post an `orchestrator handoff` note on <ns>-orchestrator, then ask
//               the user to /clear. Throttled like rotation.mjs (1st, 6th, 11th … call over the threshold).
//               Without --always it only fires once the session has acted as an orchestrator (dispatch_task,
//               start_worker, stop_worker, decide_plan, or a send_message carrying a task), so it can sit
//               at a repo root that is also used for ad-hoc sessions.
//   session-start  SessionStart (startup | clear). Injects the newest `orchestrator handoff` note on
//               <ns>-orchestrator from --as (read-only from broker.db) if it is younger than --max-age-h
//               (default 72) and this hook has not injected it before, so the fresh session resumes from it.
//
//   node hooks/orchestrator-rotation.mjs post-tool     --ns <ns> [--as orchestrator] [--always] [--at <tokens>]
//   node hooks/orchestrator-rotation.mjs session-start --ns <ns> [--as orchestrator] [--db <broker.db>] [--max-age-h 72]
//
// Interactive only: the same orchestrators/<name>/ directories host the watchdog's headless orchestrators
// (claude -p, entrypoint sdk-cli), which rotation.mjs already covers. A session whose CLAUDE_CODE_ENTRYPOINT
// or transcript entrypoint starts with "sdk" gets nothing from either mode.
//
// State: ~/.claude-broker/orch-rotation/<session_id>.json (post-tool) and <ns>-<as>.injected (session-start);
// ORCH_ROTATION_STATE_DIR overrides the directory. The hook never blocks: any error = no output, exit 0.
import { readFileSync, writeFileSync, mkdirSync, openSync, readSync, fstatSync, closeSync } from "fs";
import { homedir } from "os";
import { dirname, join, resolve } from "path";
import { fileURLToPath } from "url";
import { EVERY } from "./rotation.mjs";

const HERE = dirname(fileURLToPath(import.meta.url));
export const HANDOFF_SUBJECT = "orchestrator handoff";
export const DEFAULT_AT = 150000;
const TAIL_BYTES = 512 * 1024;
const MAX_INJECT = 8000;
const ORCH_TOOL = /(^|__)(dispatch_task|start_worker|stop_worker|decide_plan)$/;

export const stateDir = () => process.env.ORCH_ROTATION_STATE_DIR || join(homedir(), ".claude-broker", "orch-rotation");

export function parseArgs(argv) {
  const o = { mode: argv[0], ns: null, as: "orchestrator", always: false, at: null, db: null, maxAgeH: 72 };
  for (let i = 1; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--ns") o.ns = argv[++i];
    else if (a === "--as") o.as = argv[++i];
    else if (a === "--always") o.always = true;
    else if (a === "--at") o.at = Number(argv[++i]);
    else if (a === "--db") o.db = argv[++i];
    else if (a === "--max-age-h") o.maxAgeH = Number(argv[++i]);
  }
  return o;
}

export function threshold(opts, env = process.env) {
  const v = opts.at ?? (env.ORCHESTRATOR_ROTATE_AT_TOKENS != null && env.ORCHESTRATOR_ROTATE_AT_TOKENS !== "" ? Number(env.ORCHESTRATOR_ROTATE_AT_TOKENS) : DEFAULT_AT);
  return Number.isFinite(v) && v >= 0 ? v : DEFAULT_AT;
}

// Context size of the last assistant turn in a transcript tail (JSONL), or 0.
export function contextFromTail(text) {
  const lines = String(text).split("\n");
  for (let i = lines.length - 1; i >= 0; i--) {
    const l = lines[i];
    if (!l.includes('"usage"')) continue;
    try {
      const o = JSON.parse(l);
      const u = o?.message?.usage;
      if (o.type !== "assistant" || !u) continue;
      const n = (u.input_tokens || 0) + (u.cache_read_input_tokens || 0) + (u.cache_creation_input_tokens || 0);
      if (n > 0) return n;
    } catch {} // the first line of a tail is usually cut mid-record
  }
  return 0;
}

export function readTail(path, bytes = TAIL_BYTES) {
  const fd = openSync(path, "r");
  try {
    const size = fstatSync(fd).size, len = Math.min(size, bytes);
    const buf = Buffer.alloc(len);
    readSync(fd, buf, 0, len, size - len);
    return buf.toString("utf8");
  } finally { closeSync(fd); }
}

// True for a headless session (claude -p / Agent SDK): entrypoint sdk-cli, sdk-ts …
export function isHeadless(env = process.env, tail = "") {
  if (/^sdk/.test(env.CLAUDE_CODE_ENTRYPOINT || "")) return true;
  const m = String(tail).match(/"entrypoint":"([^"]*)"(?![\s\S]*"entrypoint":")/);
  return !!(m && /^sdk/.test(m[1]));
}

// True when this tool call is something only an orchestrator does.
export function isOrchestratorCall(toolName, toolInput) {
  if (ORCH_TOOL.test(String(toolName || ""))) return true;
  if (/(^|__)send_message(_batch)?$/.test(String(toolName || ""))) {
    return /\\?"type\\?"\s*:\s*\\?"task\\?"/.test(JSON.stringify(toolInput ?? ""));
  }
  return false;
}

export function rotateText({ size, at, ns, as }) {
  const content = JSON.stringify({ type: "note", task_id: `${ns}-orchestrator-handoff`, from: as, to: "orchestrator", subject: HANDOFF_SUBJECT, body: "<handoff>" });
  return `ROTATE NOW (orchestrator): context ${size} >= ${at} tokens. Every further turn re-sends all of it. ` +
    `Finish the step you are on (do not start a new dispatch or investigation), then post your handoff with ` +
    `send_message(channel="${ns}-orchestrator", sender="${as}", content='${content}') where body is plain text: ` +
    `sprint goal, tasks in flight (task_id → worker, state), decisions taken this session and why, open questions to ` +
    `the user, background watchers running, and the next step. Then tell the user: "Context is at ${Math.round(size / 1000)}k — ` +
    `run /clear; the fresh session resumes from the handoff." Do not keep working after the handoff.`;
}

// PostToolUse: returns the hook output or null. Mutates the per-session state file.
export function postTool(input, opts, env = process.env) {
  const at = threshold(opts, env);
  if (!at || !opts.ns || !input?.session_id || !input?.transcript_path || isHeadless(env)) return null;
  const dir = stateDir();
  const file = join(dir, `${String(input.session_id).replace(/[^A-Za-z0-9_-]/g, "_")}.json`);
  let st = {};
  try { st = JSON.parse(readFileSync(file, "utf8")); } catch {}
  const before = JSON.stringify(st);
  if (!st.orchestrator && (opts.always || isOrchestratorCall(input.tool_name, input.tool_input))) st.orchestrator = true;
  let out = null;
  if (st.orchestrator) {
    const tail = readTail(input.transcript_path);
    const size = isHeadless(env, tail) ? 0 : contextFromTail(tail);
    if (size >= at) {
      st.count = (st.count || 0) + 1;
      st.size = size;
      if ((st.count - 1) % EVERY === 0) {
        out = { hookSpecificOutput: { hookEventName: "PostToolUse", additionalContext: rotateText({ size, at, ns: opts.ns, as: opts.as }) } };
      }
    }
  }
  if (JSON.stringify(st) !== before) {
    mkdirSync(dir, { recursive: true });
    writeFileSync(file, JSON.stringify(st) + "\n", { mode: 0o600 });
  }
  return out;
}

// The newest handoff note for (ns, as): { id, created_at, body } or null. Read-only.
export async function latestHandoff(dbPath, ns, as) {
  const { default: Database } = await import("better-sqlite3");
  const db = new Database(dbPath, { readonly: true, fileMustExist: true });
  try {
    const rows = db.prepare(
      `SELECT id, content, created_at FROM messages WHERE channel = ? AND sender = ? AND content LIKE ? ORDER BY id DESC LIMIT 20`,
    ).all(`${ns}-orchestrator`, as, `%${HANDOFF_SUBJECT}%`);
    for (const r of rows) {
      let c; try { c = JSON.parse(r.content); } catch { continue; }
      if (c?.subject !== HANDOFF_SUBJECT) continue;
      const body = typeof c.body === "string" ? c.body : JSON.stringify(c.body ?? c.handoff_notes ?? "", null, 1);
      return { id: r.id, created_at: r.created_at, body };
    }
    return null;
  } finally { db.close(); }
}

// SessionStart: returns the hook output or null.
export async function sessionStart(input, opts, now = Date.now(), env = process.env) {
  if (!opts.ns || isHeadless(env)) return null;
  if (input?.source && !["startup", "clear"].includes(input.source)) return null;
  const db = opts.db || join(HERE, "..", "broker.db");
  const h = await latestHandoff(db, opts.ns, opts.as);
  if (!h || now - h.created_at > opts.maxAgeH * 3600_000) return null;
  const mark = join(stateDir(), `${opts.ns}-${opts.as}.injected`);
  let seen = 0;
  try { seen = parseInt(readFileSync(mark, "utf8"), 10) || 0; } catch {}
  if (seen >= h.id) return null;
  mkdirSync(stateDir(), { recursive: true });
  writeFileSync(mark, `${h.id}\n`);
  const age = Math.round((now - h.created_at) / 60000);
  const body = h.body.length > MAX_INJECT ? h.body.slice(0, MAX_INJECT) + "…" : h.body;
  return { hookSpecificOutput: { hookEventName: "SessionStart", additionalContext:
    `The previous ${opts.ns} orchestrator session rotated ${age} min ago and left this handoff (#${h.id} on ${opts.ns}-orchestrator). ` +
    `Resume from it; confirm the live state with get_task_ledger(status_channel="${opts.ns}-status", only_open=true) rather than re-reading channels.\n\n${body}` } };
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const opts = parseArgs(process.argv.slice(2));
  let raw = "";
  process.stdin.on("data", (d) => { raw += d; }).on("end", async () => {
    try {
      let input = {}; try { input = JSON.parse(raw || "{}"); } catch {}
      const out = opts.mode === "post-tool" ? postTool(input, opts) : opts.mode === "session-start" ? await sessionStart(input, opts) : null;
      if (out) process.stdout.write(JSON.stringify(out) + "\n");
    } catch {}
    process.exitCode = 0;
  }).on("error", () => { process.exitCode = 0; });
}
