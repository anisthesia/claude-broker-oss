// Watchdog stalled-session detection (core 31e1387; WATCHDOG_STALL_S / WATCHDOG_STALL_KILL), driven through the
// real watchdog.sh against a stub `claude` and a throwaway broker (run-tests.js starts one):
//   [A] report-only: a session whose stream stops growing with a Bash tool open keeps activity.state 'working', its
//       heartbeat gains context.stall {idle_s, since, open_tool} and activity.last_tool_call_ts; exactly one
//       type:status note (source watchdog-stall, no handoff_notes) lands on <ns>-status; the session is NOT killed
//   [B] the stall clears when the stream grows again (next heartbeat has no context.stall, log line), and a second
//       stall after that posts a second note (one per stall)
//   [C] a by-design wait (open wait_for_messages) is not a stall — no heartbeat field, no note
//   [D] WATCHDOG_STALL_S=0 disables detection
//   [E] WATCHDOG_STALL_KILL=1 ends the session after STALL_S + grace: exit 124, session-end context.end_reason
//       'stalled', activity.exit_code 124
// The watchdog under test is a COPY of watchdog.sh with its slot directory and idle delay rewritten, so a run never
// touches the live /tmp/watchdog-concurrent semaphore. Small STALL_S values keep the file to ~1 minute; the five
// cases run in parallel on separate namespaces. Needs no network and no claude binary.

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { spawn } from "child_process";
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, chmodSync, existsSync, rmSync, symlinkSync } from "fs";
import { tmpdir } from "os";
import { dirname, join } from "path";
import { fileURLToPath } from "url";
import { scratchBrokerUrl } from "./test-lib/hermetic.js";

const ROOT       = dirname(fileURLToPath(import.meta.url));
const BROKER_URL = scratchBrokerUrl();
const BASE_URL   = BROKER_URL.replace(/\/mcp\/?$/, "");
const SECRET     = process.env.SHARED_SECRET || "";
const TAG        = Date.now().toString(36);

let passed = 0, failed = 0;
function expect(cond, label, detail) {
  if (cond) { passed++; console.log(`  ✓ ${label}`); return true; }
  failed++; console.error(`  ✗ ${label}`); if (detail !== undefined) console.error(`     detail: ${String(typeof detail === "string" ? detail : JSON.stringify(detail)).slice(0, 1800)}`);
  process.exitCode = 1; return false;
}
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const until = async (fn, ms = 20_000) => { const end = Date.now() + ms; while (Date.now() < end) { if (await fn()) return true; await sleep(200); } return !!(await fn()); };

async function connect(name) {
  const transport = new StreamableHTTPClientTransport(new URL(BROKER_URL), {
    requestInit: SECRET ? { headers: { Authorization: `Bearer ${SECRET}` } } : {},
  });
  const client = new Client({ name, version: "1.0.0" });
  await client.connect(transport);
  return client;
}

const SCRATCH = mkdtempSync(join(tmpdir(), "wdst-"));
const SLOTS   = join(SCRATCH, "slots");
const WD_BIN  = join(SCRATCH, "wd", "watchdog.sh");
// STALL_WATCHDOG_SRC points the copy at another watchdog.sh (the mutation check uses one with the stall branch disabled).
function prepareWatchdogCopy(bin = WD_BIN) {
  mkdirSync(dirname(bin), { recursive: true });
  let src = readFileSync(process.env.STALL_WATCHDOG_SRC || join(ROOT, "watchdog.sh"), "utf8");
  const before = src;
  src = src.replace('_CONCURRENT_DIR="/tmp/watchdog-concurrent"', `_CONCURRENT_DIR="${SLOTS}"`).replace(/^DELAY_IDLE=10;/m, "DELAY_IDLE=2;")
    .replace(/^USAGE_LEDGER=.*$/m, `USAGE_LEDGER="${join(ROOT, "runner", "usage-ledger.mjs")}"`);
  if (src === before || !src.includes(SLOTS) || !/^DELAY_IDLE=2;/m.test(src)) throw new Error("watchdog.sh: slot dir / DELAY_IDLE lines moved — update prepareWatchdogCopy()");
  writeFileSync(bin, src); chmodSync(bin, 0o755);
  for (const n of ["runner", "hooks", "schemas", "lib", "node_modules", "verify-result.mjs"]) if (existsSync(join(ROOT, n)) && !existsSync(join(dirname(bin), n))) symlinkSync(join(ROOT, n), join(dirname(bin), n));
  return bin;
}

// A stand-in for the claude CLI; each launch runs FAKE_PLAN (comma-separated, last repeats):
//   tool:<s>     one stream line with an open Bash tool_use (a hung vitest), then quiet for <s> seconds
//   waitfor:<s>  the same with an open mcp__broker__wait_for_messages call (a by-design wait)
//   resume       an open Bash tool_use, quiet for $FAKE_GAP seconds, one more stream line (output resumes), quiet for 60 s
function writeFakeClaude(dir) {
  const bin = join(dir, "fake-claude");
  writeFileSync(bin, `#!/usr/bin/env bash
if [[ "\${1:-}" == "--help" ]]; then echo "  --strict-mcp-config   Only use MCP servers from --mcp-config"; exit 0; fi
n=$(( $(cat "$FAKE_DIR/count" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$FAKE_DIR/count"
IFS=, read -ra plan <<< "$FAKE_PLAN"
idx=$(( n - 1 )); [[ $idx -ge \${#plan[@]} ]] && idx=$(( \${#plan[@]} - 1 ))
act="\${plan[$idx]}"
echo "launch $n $act" >> "$FAKE_DIR/launches"
case "$act" in
  tool:*) echo '{"type":"assistant","message":{"id":"msg_t","content":[{"type":"tool_use","id":"tu_t","name":"Bash","input":{"command":"node run-tests.js"}}]}}'; exec sleep "\${act#*:}" ;;
  waitfor:*) echo '{"type":"assistant","message":{"id":"msg_f","content":[{"type":"tool_use","id":"tu_f","name":"mcp__broker__wait_for_messages","input":{"channel":"x"}}]}}'; exec sleep "\${act#*:}" ;;
  resume) echo '{"type":"assistant","message":{"id":"msg_r","content":[{"type":"tool_use","id":"tu_r","name":"Bash","input":{"command":"node run-tests.js"}}]}}'
    sleep "\${FAKE_GAP:-6}"; echo '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"tu_r","content":"ok"}]}}'; : > "$FAKE_DIR/resumed"; exec sleep 60 ;;
esac
exit 0
`);
  chmodSync(bin, 0o755);
  return bin;
}
function freshDir() {
  const dir = mkdtempSync(join(SCRATCH, "w-"));
  writeFileSync(join(dir, "CLAUDE.md"), "# fake role\n");
  writeFakeClaude(dir);
  return dir;
}

function startWatchdog({ ns, dir, plan, env = {}, bin = WD_BIN, name = "backend" }) {
  const base = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(WATCHDOG_|FOLLOWUP_|ORCHESTRATOR_|VERIFIER_|ROTATE_|MAX_SESSION|MAX_CONCURRENT|NET_BACKOFF)/.test(k) && !["RUNNER_USAGE_DIR", "USAGE_PRICES_FILE", "PORT", "DB_PATH", "ADMIN_SECRET"].includes(k)));
  const p = spawn("bash", [bin, name, "--work-dir", dir, "--inbox-channel", `${ns}-${name}`], {
    env: {
      ...base, BROKER_URL: BASE_URL, BROKER_SECRET: SECRET, CLAUDE_BIN: join(dir, "fake-claude"),
      FAKE_DIR: dir, FAKE_PLAN: plan, RUNNER_USAGE_DIR: join(dir, "usage"), WATCHDOG_USAGE_DIR: "", USAGE_PRICES_FILE: "",
      WATCHDOG_JITTER_MAX: "0", WATCHDOG_HEARTBEAT_INTERVAL: "1", WATCHDOG_MCP: "0", WATCHDOG_DELAY_CRASH: "1",
      WATCHDOG_DONE_GRACE_S: "0", ROTATE_AT_TOKENS: "0", MAX_SESSION_SECONDS: "120", ...env,
    },
  });
  let out = "";
  p.stdout.on("data", d => { out += d; }); p.stderr.on("data", d => { out += d; });
  let exited = false; p.on("exit", () => { exited = true; });
  const waitFor = async (re, ms = 30_000) => {
    const end = Date.now() + ms;
    while (Date.now() < end) { if (re.test(out)) return true; if (exited) return re.test(out); await sleep(150); }
    return re.test(out);
  };
  const stop = async () => {
    if (!exited) { p.kill("SIGTERM"); const end = Date.now() + 8000; while (!exited && Date.now() < end) await sleep(100); if (!exited) p.kill("SIGKILL"); }
  };
  return { log: () => out, waitFor, stop };
}

const launches = (dir) => existsSync(join(dir, "launches")) ? readFileSync(join(dir, "launches"), "utf8").trim().split("\n").filter(Boolean) : [];
const parse = (text) => text.split("\n").filter(l => l.startsWith("[#")).map(l => { try { return JSON.parse(l.slice(l.indexOf("{"))); } catch { return null; } }).filter(Boolean);
const channelMsgs = async (client, channel) => parse((await client.callTool({ name: "read_messages", arguments: { channel, since_id: 0, limit: 300 } })).content?.[0]?.text || "");
// The broker keeps one (the latest) heartbeat per worker, so the beats are sampled while the case runs: every distinct one is kept in order.
function sampleHeartbeats(client, ns) {
  const seen = []; let stop = false, last = "";
  const loop = (async () => {
    while (!stop) {
      try { for (const m of (await channelMsgs(client, `${ns}-telemetry`)).filter(m => m.type === "heartbeat")) { const j = JSON.stringify(m); if (j !== last) { last = j; seen.push(m); } } } catch {}
      await sleep(250);
    }
  })();
  return { seen, stop: async () => { stop = true; await loop; } };
}
const stallNotes = async (client, ns) => (await channelMsgs(client, `${ns}-status`)).filter(m => m.body?.source === "watchdog-stall");
async function dispatch(client, ns, taskId) {
  await client.callTool({ name: "send_message", arguments: { channel: `${ns}-backend`, sender: "orchestrator",
    content: JSON.stringify({ type: "task", task_id: taskId, from: "orchestrator", to: "backend", subject: "fake task" }) } });
}
const hasStall = (h) => h.context && "stall" in h.context;
const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/;

// ─── cases ─────────────────────────────────────────────────────────────────────

async function caseReportOnly(client, bin = WD_BIN, tag = "a") {
  const ns = `s${tag}${TAG}`, dir = freshDir(), task = `${ns}-t1`;
  const out = { ns, dir };
  await dispatch(client, ns, task);
  const hb = sampleHeartbeats(client, ns);
  const w = startWatchdog({ ns, dir, plan: "tool:90", bin, env: { WATCHDOG_STALL_S: "4" } });
  try {
    out.logged = await w.waitFor(/session stalled — no output for \d+s \(since \S+, open tool: Bash\)/, 25_000);
    out.hb = await until(async () => hb.seen.some(hasStall), 10_000);
    await sleep(5000);   // well past a second heartbeat beat and a second STALL_S: still one note, still alive
    await hb.stop();
    const hbs = hb.seen, stalled = hbs.filter(hasStall);
    const notes = await stallNotes(client, ns);
    Object.assign(out, { hbs, stalled, notes, log: w.log(), launches: launches(dir) });
  } finally { await hb.stop(); await w.stop(); }
  return out;
}

async function caseResume(client) {
  const ns = `sb${TAG}`, dir = freshDir(), task = `${ns}-t1`;
  const out = { ns, dir };
  await dispatch(client, ns, task);
  // gap 6 s: stall at ~4 s, output resumes at 6 s, the new quiet period stalls again at ~10 s.
  const hb = sampleHeartbeats(client, ns);
  const w = startWatchdog({ ns, dir, plan: "resume", env: { WATCHDOG_STALL_S: "4", FAKE_GAP: "6" } });
  try {
    out.cleared = await w.waitFor(/session output resumed — stall cleared/, 30_000);
    out.second = await until(async () => (await stallNotes(client, ns)).length >= 2, 25_000);
    await sleep(2500);
    await hb.stop();
    Object.assign(out, { hbs: hb.seen, notes: await stallNotes(client, ns), log: w.log() });
  } finally { await hb.stop(); await w.stop(); }
  return out;
}

async function caseNoStall(client, tag, plan, env) {
  const ns = `s${tag}${TAG}`, dir = freshDir();
  await dispatch(client, ns, `${ns}-t1`);
  const hb = sampleHeartbeats(client, ns);
  const w = startWatchdog({ ns, dir, plan, env });
  try {
    const launched = await until(() => launches(dir).length >= 1, 15_000);
    await sleep(9000);   // 2x+ the 4 s threshold, plenty of heartbeat beats
    await hb.stop();
    return { ns, dir, launched, hbs: hb.seen, notes: await stallNotes(client, ns), log: w.log() };
  } finally { await hb.stop(); await w.stop(); }
}

async function caseKill(client) {
  const ns = `sk${TAG}`, dir = freshDir(), task = `${ns}-t1`;
  await dispatch(client, ns, task);
  const hb = sampleHeartbeats(client, ns);
  const w = startWatchdog({ ns, dir, plan: "tool:90", env: { WATCHDOG_STALL_S: "3", WATCHDOG_STALL_KILL: "1", WATCHDOG_STALL_KILL_GRACE_S: "3", WATCHDOG_RELAUNCH_CAP: "0" } });
  try {
    const killed = await w.waitFor(/session stalled \d+s >= 6s \(WATCHDOG_STALL_KILL=1\) — terminating/, 30_000);
    const ended = await until(async () => hb.seen.some(h => h.activity?.state === "session-end"), 20_000);
    await hb.stop();
    return { ns, dir, killed, ended, hbs: hb.seen, log: w.log() };
  } finally { await hb.stop(); await w.stop(); }
}

// ─── assertions ────────────────────────────────────────────────────────────────

function checkReportOnly(r, tag) {
  const t = (s) => `${tag}${s}`;
  expect(r.logged, t("log: 'session stalled — no output for Ns (since …, open tool: Bash)' once the quiet stream passes STALL_S"), r.log?.slice(-1200));
  const s = r.stalled?.[0];
  expect(r.hb && !!s, t("a heartbeat carries context.stall"), r.hbs?.map(h => [h.activity?.state, h.context?.stall]));
  expect(s?.activity?.state === "working", t("…and activity.state is still 'working' (report-only)"), s?.activity);
  expect(Number.isInteger(s?.context?.stall?.idle_s) && s.context.stall.idle_s >= 4 && ISO.test(s.context.stall.since || "") && s.context.stall.open_tool === "Bash",
    t("context.stall = {idle_s >= 4, since ISO, open_tool 'Bash'} — an open Bash does not exempt"), s?.context?.stall);
  expect(ISO.test(s?.activity?.last_tool_call_ts || "") && s?.activity?.last_tool_call_ts === s?.context?.stall?.since, t("activity.last_tool_call_ts is the ISO time the stream last grew (== stall.since)"), s?.activity);
  const first = r.hbs?.[0];
  expect(first && !hasStall(first) && !("last_tool_call_ts" in (first.activity || {})), t("the earliest heartbeat (session younger than STALL_S) has neither field"), first);
  expect(r.notes?.length === 1, t("exactly one stall note on <ns>-status although the stall lasted several beats"), r.notes?.length);
  const n = r.notes?.[0] || {};
  expect(n.type === "status" && n.from === "backend" && n.to === "orchestrator" && n.body?.source === "watchdog-stall" && !("handoff_notes" in (n.body || {})),
    t("note: type status, from the worker, to orchestrator, source watchdog-stall, no handoff_notes"), n);
  expect(n.body?.stall?.open_tool === "Bash" && n.body.stall.idle_s >= 4 && ISO.test(n.body.stall.since || "") && Number.isInteger(n.body.pid)
    && /^stalled: no session output for \d+s \(open tool: Bash\)$/.test(n.subject || "") && /^(\S+-t1|stall-\d{4}-\d{2}-\d{2})$/.test(n.task_id || ""),
    t("note: body.stall {idle_s, since, open_tool}, pid, subject 'stalled: no session output for Ns (open tool: Bash)', task_id the in-flight task"), n);
  expect(r.launches?.length === 1 && !/terminating|stalled \d+s >=/.test(r.log || ""), t("the session is NOT killed (one launch, no terminate line, WATCHDOG_STALL_KILL off by default)"), { launches: r.launches, log: r.log?.slice(-600) });
}

function checkResume(r) {
  expect(r.cleared, "B: log 'session output resumed — stall cleared' when the stream grows again", r.log?.slice(-1200));
  const i1 = r.hbs.findIndex(hasStall);
  const i2 = i1 < 0 ? -1 : r.hbs.findIndex((h, i) => i > i1 && !hasStall(h) && h.activity?.state === "working");
  const i3 = i2 < 0 ? -1 : r.hbs.findIndex((h, i) => i > i2 && hasStall(h));
  expect(i1 >= 0 && i2 > i1 && i3 > i2, "B: heartbeats go stalled → clear (state working, no context.stall) → stalled again", r.hbs.map(h => [h.activity?.state, h.context?.stall?.idle_s ?? null]));
  expect(i2 > i1 && !("last_tool_call_ts" in (r.hbs[i2].activity || {})), "B: the cleared heartbeat drops activity.last_tool_call_ts too", r.hbs[i2]?.activity);
  expect(r.second && r.notes.length === 2, "B: a second stall after the resume posts a second note — one per stall, re-armed when output resumed", r.notes.length);
  expect(r.notes.length === 2 && r.notes[1].body.stall.since !== r.notes[0].body.stall.since, "B: the second note has a later stall.since", r.notes.map(n => n.body?.stall?.since));
}

function checkNoStall(r, label) {
  expect(r.launched, `${label}: the session launched`, r.log?.slice(-800));
  expect(!/session stalled/.test(r.log) && !r.hbs.some(hasStall) && !r.hbs.some(h => "last_tool_call_ts" in (h.activity || {})), `${label}: no stall log line, no context.stall, no last_tool_call_ts on ${r.hbs.length} heartbeats`, r.hbs.map(h => [h.activity, h.context?.stall]));
  expect(r.notes.length === 0, `${label}: no stall note on <ns>-status`, r.notes);
  expect(r.hbs.length >= 3, `${label}: heartbeats were flowing (the check had something to see)`, r.hbs.length);
}

function checkKill(r) {
  expect(r.killed, "E: log 'session stalled Ns >= 6s (WATCHDOG_STALL_KILL=1) — terminating' after STALL_S 3 + grace 3", r.log?.slice(-1200));
  const end = r.hbs.find(h => h.activity?.state === "session-end");
  expect(r.ended && !!end, "E: a session-end heartbeat follows", r.hbs.map(h => h.activity?.state));
  expect(end?.activity?.exit_code === 124, "E: activity.exit_code 124 (the timeout path)", end?.activity);
  expect(end?.context?.end_reason === "stalled", "E: context.end_reason 'stalled'", end?.context);
  expect(r.hbs.some(hasStall), "E: stalled heartbeats were reported before the kill", r.hbs.length);
}

async function main() {
  console.log(`[watchdog-stall] broker: ${BROKER_URL}  tag: ${TAG}`);
  prepareWatchdogCopy();
  const client = await connect("watchdog-stall-test");
  const t0 = Date.now();
  try {
    const [a, b, c, d, e] = await Promise.all([
      caseReportOnly(client),
      caseResume(client),
      caseNoStall(client, "c", "waitfor:90", { WATCHDOG_STALL_S: "4" }),
      caseNoStall(client, "d", "tool:90", { WATCHDOG_STALL_S: "0" }),
      caseKill(client),
    ]);
    console.log("\n[A] report-only stall: heartbeat field + one note, session left alone"); checkReportOnly(a, "A: ");
    console.log("\n[B] stall clears when output resumes; a later stall is a new note"); checkResume(b);
    console.log("\n[C] an open wait_for_messages is a by-design wait, not a stall"); checkNoStall(c, "C");
    console.log("\n[D] WATCHDOG_STALL_S=0 disables detection (an open Bash, quiet, no stall)"); checkNoStall(d, "D");
    console.log("\n[E] WATCHDOG_STALL_KILL=1 ends the session after the grace"); checkKill(e);
  } finally {
    await client.close().catch(() => {});
    try { for (const f of (await import("fs")).readdirSync("/tmp")) if (f.startsWith("watchdog-backend-") && f.includes(TAG)) rmSync(join("/tmp", f), { force: true }); } catch {}
    rmSync(SCRATCH, { recursive: true, force: true });
  }
  console.log(`\n[watchdog-stall] ${passed} passed, ${failed} failed (${Math.round((Date.now() - t0) / 1000)}s)`);
  process.exit(failed ? 1 : 0);
}

main().catch(e => { console.error("[watchdog-stall] FATAL:", e); rmSync(SCRATCH, { recursive: true, force: true }); process.exit(1); });
