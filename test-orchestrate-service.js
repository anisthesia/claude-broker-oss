// Orchestration loop, service mode + human gate (runner/orchestrate.mjs --service / --answer,
// runner/orchestrator-service.sh; docs/protocol-v3.md "Orchestration loop"), against its own throwaway broker
// (free port, temp DB). Every loop process is `node runner/orchestrate.mjs` with an explicit scratch env: the
// shell wrapper sources the live .env, so only its argument-free subcommands (plist, usage) are exercised, and
// no launchd plist is ever installed. Scenarios use their own namespaces and run side by side:
//   S1 --service does not exit on a wake; each wake is posted once as a note on <ns>-orchestrator
//   S2 a question to=human runs ORCHESTRATION_NOTIFY_CMD once, argv [ns, task_id, subject, question_id], a child env
//      without any broker secret; in service mode it is not a wake (an ordinary question still is)
//   S3 an unset command = no notification, nothing recorded; setting it later still notifies
//   S4 in watch mode a human question is a wake (and notifies); its wake note must not carry the question's task_id
//   S5 the answer subcommand: reply channel, question leaves open_questions, second answer exits 1, argument errors
//   S6 pid lock: second watcher exits 2, second service stands by, a watcher preempts a live service, the resumed
//      service does not re-post the watcher's wake, a stale or unreadable lock is taken over
//   S7 under the strict cb-* schemas (setup-schemas-cb.js): the to=human question, the loop's wake note and the
//      human's answer note are all accepted
//   S8 a --headless watcher (watchdog-launched orchestrator) preempts a live service while it runs, but leaves no
//      ORCHESTRATE_PREEMPT_HOLD_MS hold: with a 10-min hold the service still takes the namespace back on its next tick
//   S9 --service never exits 0: SIGTERM -> 143 with the lock released and a timestamped log line; watch mode still exits 0
//   S10 a service whose broker goes away backs off (wait doubles, capped by ORCHESTRATE_MAX_BACKOFF_MS) and logs
//      'tick ok again' once the broker is back (broker behind an in-test TCP proxy that is closed and reopened)
//   S11 silent-down: a dead-pid preempt keeps the service in standby; a message on <ns>-orchestrator past
//      ORCHESTRATE_SILENT_ALERT_MS posts exactly one note from orchestration-loop, not repeated within the repeat window
//   S12 standby takeover (core 0aaef5d, ORCHESTRATE_TAKEOVER_MS): a live holder with no lock stamp while a result waits on <ns>-status
//       loses the namespace to the standby service (takeover log line, never signalled); S13 a holder that stamps every tick keeps it
//       (and loses it once it stops); S14 a stale holder with nothing decision-class waiting keeps it until a result lands
//   S15 two standbys racing for one stale lock: exactly one takeover; S16 a holder that lost its lock does not act or save state
//       (service: back to standby; watcher: exit 2); S17 stale code: orchestrate.mjs changed on disk after start -> one note on
//       <ns>-orchestrator, not repeated (runs a scratch copy of orchestrate.mjs with the 10-min check interval shortened to 1 s)
//   plus the lock race (8 real processes x 12 rounds per scenario: stale / dead-guard / live holder, core e8bd6c3), and pure checks of notifyEnv / planActions / answerEnvelope / parseArgs / the lock helpers / notify retries.
import { spawn, spawnSync } from "child_process";
import { mkdtempSync, writeFileSync, readFileSync, existsSync, statSync, chmodSync, rmSync, readdirSync, mkdirSync, symlinkSync, utimesSync, realpathSync } from "fs";
import { startScratchBroker } from "./test-lib-broker.js";
import "./test-lib/hermetic.js";
import { tmpdir } from "os";
import net from "net";
import { dirname, join } from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import {
  connectBroker, initState, tick, setLogger, planActions, parseArgs, answerEnvelope, notifyEnv, NOTIFY_ATTEMPTS,
  lockPathFor, preemptPathFor, acquireLock, releaseLock, preemptActive, optedIn, LOOP_SENDER, touchLock,
} from "./runner/orchestrate.mjs";

const ROOT = dirname(fileURLToPath(import.meta.url));
const TAG = Date.now().toString(36);
const SECRET = `orch-svc-${process.pid}-${TAG}`;
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const NS = Object.fromEntries(["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r"].map(k => [k, `os${TAG}${k}`]));
const ALL_NS = [...Object.values(NS), "cb"];

let passed = 0, failed = 0;
function expect(cond, label, detail) {
  if (cond) { passed++; console.log(`  ✓ ${label}`); return true; }
  failed++; console.error(`  ✗ ${label}`);
  if (detail !== undefined) console.error(`     detail: ${String(typeof detail === "string" ? detail : JSON.stringify(detail)).slice(0, 1500)}`);
  process.exitCode = 1; return false;
}
// Nothing from the session running this suite may leak into the broker or the loop processes.
function cleanEnv(extra = {}) {
  const e = { ...process.env };
  for (const k of Object.keys(e)) if (/^(WATCHDOG|BROKER|FOLLOWUP|ORCHESTRATION|ORCHESTRATE|ORCHESTRATOR|VERIFIER)_/.test(k) || ["PORT", "DB_PATH", "TEST_PORT", "CLAUDE_MODEL", "WORKERS_CONFIG", "SHARED_SECRET", "ADMIN_SECRET"].includes(k)) delete e[k];
  return { ...e, ...extra };
}
for (const k of Object.keys(process.env)) if (/^(WATCHDOG|BROKER|ORCHESTRAT)\w*_/.test(k) || k === "PORT") delete process.env[k];

const dir = mkdtempSync(join(tmpdir(), "orch-svc-"));
writeFileSync(join(dir, "workers.json"), "[]");
const stubWatchdog = join(dir, "watchdog-stub.sh");
writeFileSync(stubWatchdog, "#!/bin/sh\nexit 0\n"); chmodSync(stubWatchdog, 0o755);

// ── scratch broker ────────────────────────────────────────────────────────────
let brokerProc, BASE, brokerLog = "";
async function startBroker() {
  const h = await startScratchBroker({ root: ROOT, onData: d => { brokerLog += d; },
    env: (port) => cleanEnv({ DOTENV_CONFIG_PATH: "/dev/null", PORT: String(port), DB_PATH: join(dir, "broker.db"), SHARED_SECRET: SECRET, ADMIN_SECRET: `${SECRET}-a`,
      WATCHDOG_BIN: stubWatchdog, WORKERS_CONFIG: join(dir, "workers.json"), WORKERS_LOG_DIR: join(dir, "logs"), WORKERS_TMUX_SESSION: "", TMUX_BIN: "", PRUNE_EXEMPT: "" }) });
  brokerProc = h.proc; BASE = h.base;
}

let admin;
async function call(name, args) {
  const r = await admin.callTool({ name, arguments: args });
  return { text: r.content?.[0]?.text ?? "", isError: !!r.isError };
}
async function post(channel, sender, obj) {
  const r = await call("send_message", { channel, sender, content: JSON.stringify(obj) });
  if (r.isError) throw new Error(`post to ${channel} failed: ${r.text}`);
  return Number(/Sent #(\d+)/.exec(r.text)?.[1] ?? NaN);
}
async function messages(channel, type) {
  const r = await call("read_messages", { channel, since_id: 0, limit: 500, ...(type ? { filter_type: type } : {}) });
  return r.text.split("\n").filter(l => /^\[#\d+\]/.test(l)).map(l => {
    const m = /^\[#(\d+)\] \S+ <([^>]*)>: (.*)$/.exec(l);
    return { id: Number(m[1]), sender: m[2], content: JSON.parse(m[3]) };
  });
}
const openQuestions = async (ns) => JSON.parse((await call("open_questions", { prefix: `${ns}-` })).text).open;
const loopNotes = async (ns, taskId) => (await messages(`${ns}-orchestrator`, "note")).filter(m => m.sender === LOOP_SENDER && m.content.task_id === taskId);
const question = (ns, o) => post(`${ns}-status`, o.from, { type: "question", task_id: o.task_id, from: o.from, to: o.to, subject: o.subject, body: o.body ?? "which one?" });
async function regNs(ns) {
  const r = await call("register_namespace", { manifest: JSON.stringify({ ns, version: "3.0", strict: false,
    workers: [["orchestrator", "orchestrator"], ["core", "worker"]].map(([name, role]) => ({ name, inbox: `${ns}-${name}`, role })),
    channels: [{ name: `${ns}-core`, kind: "worker-inbox", types: ["task", "plan-decision"] }, { name: `${ns}-status`, kind: "status", types: ["result", "status", "question", "plan"] }] }) });
  if (r.isError) throw new Error(`register_namespace ${ns}: ${r.text}`);
}

// ── loop processes ────────────────────────────────────────────────────────────
const handles = [];
const envFor = (extra = {}) => ({ BROKER_URL: BASE, BROKER_SECRET: SECRET, ORCHESTRATION_LOOP_NAMESPACES: ALL_NS.join(","), ORCHESTRATE_PREEMPT_HOLD_MS: "2500", ...extra });
// ORCH_SRC runs another orchestrate.mjs (the mutation check uses a copy with tryTakeover disabled); a copy is written next to a
// node_modules symlink so its imports resolve.
function scratchOrch(d, src) {
  mkdirSync(join(d, "runner"), { recursive: true });
  const f = join(d, "runner", "orchestrate.mjs");
  writeFileSync(f, src);
  if (!existsSync(join(d, "node_modules"))) symlinkSync(join(ROOT, "node_modules"), join(d, "node_modules"));
  return realpathSync(f);   // the script runs main() only when argv[1] equals its realpath (macOS tmpdir is a symlink)
}
const ORCH_BIN = process.env.ORCH_SRC ? scratchOrch(join(dir, "orch-src"), readFileSync(process.env.ORCH_SRC, "utf8")) : join(ROOT, "runner", "orchestrate.mjs");
function spawnLoop(args, extra = {}, bin = ORCH_BIN) {
  const p = spawn(process.execPath, [bin, ...args], { env: cleanEnv(envFor(extra)), cwd: ROOT, stdio: ["ignore", "pipe", "pipe"] });
  const h = { p, out: "", err: "", code: undefined };
  p.stdout.on("data", d => { h.out += d; }); p.stderr.on("data", d => { h.err += d; });
  h.exited = new Promise(r => p.once("exit", (c) => { h.code = c; r(c); }));
  h.alive = () => p.exitCode === null && !p.signalCode;
  h.wakes = () => h.out.split("\n").filter(Boolean).map(l => { try { return JSON.parse(l); } catch { return null; } }).filter(Boolean);
  h.stop = async () => { if (h.alive()) { p.kill("SIGTERM"); await Promise.race([h.exited, sleep(3000)]); if (h.alive()) p.kill("SIGKILL"); } };
  handles.push(h);
  return h;
}
const until = async (cond, ms = 20_000, step = 100) => { for (const end = Date.now() + ms; Date.now() < end;) { if (await cond()) return true; await sleep(step); } return !!(await cond()); };
const readJson = (f) => { try { return JSON.parse(readFileSync(f, "utf8")); } catch { return null; } };
const mode600 = (f) => existsSync(f) && (statSync(f).mode & 0o777) === 0o600;
const scenarioDir = (name) => { const d = join(dir, name); mkdirSync(d, { recursive: true }); return d; };
const svcArgs = (ns, d, extra = []) => ["--ns", ns, "--service", "--interval-ms", "1000", "--state", join(d, "state.json"), ...extra];
const watchArgs = (ns, d, extra = []) => ["--ns", ns, "--interval-ms", "1000", "--state", join(d, "state.json"), ...extra];

// A notifier that records its argv and env per invocation (<dir>/argv-<pid>, <dir>/env-<pid>).
function makeNotifier(d) {
  const f = join(d, "notify.sh");
  writeFileSync(f, `#!/bin/sh\nd="$(dirname "$0")"\n{ printf '%s\\n' "$#"; for a in "$@"; do printf '%s\\n' "$a"; done; } > "$d/argv-$$"\nenv > "$d/env-$$"\n`);
  chmodSync(f, 0o755);
  const runs = () => readdirSync(d).filter(n => n.startsWith("argv-"));
  const argv = (file) => readFileSync(join(d, file), "utf8").split("\n").slice(1, -1);
  const envOf = (file) => Object.fromEntries(readFileSync(join(d, file.replace("argv-", "env-")), "utf8").split("\n").filter(l => l.includes("=")).map(l => [l.slice(0, l.indexOf("=")), l.slice(l.indexOf("=") + 1)]));
  return { file: f, runs, argv, envOf };
}
const LEAKY = { SHARED_SECRET: SECRET, ADMIN_SECRET: `${SECRET}-a`, ORCHESTRATOR_TOKEN: `tok-${TAG}`, BROKER_SECRET: SECRET };

// ── S1 ────────────────────────────────────────────────────────────────────────
async function s1() {
  const ns = NS.a, d = scenarioDir("s1");
  await regNs(ns);
  const svc = spawnLoop(svcArgs(ns, d));
  expect(await until(() => readJson(lockPathFor(join(d, "state.json"), ns))?.mode === "service"), "S1: service holds the lock (mode service)", svc.err);
  const q1 = await question(ns, { from: "core", to: "orchestrator", task_id: `${ns}-t1`, subject: "A or B?" });
  const q2 = await question(ns, { from: "core", to: "orchestrator", task_id: `${ns}-t2`, subject: "C or D?" });
  expect(await until(() => svc.wakes().length >= 2), "S1: two wakes printed as JSON lines", { out: svc.out, err: svc.err });
  expect(svc.alive(), "S1: the service does not exit on a wake", { code: svc.code });
  await sleep(3500);
  const wk = svc.wakes();
  expect(wk.length === 2 && wk.some(w => w.wake === "question" && w.id === q1) && wk.some(w => w.wake === "question" && w.id === q2), "S1: each question woke exactly once over 3+ more ticks", wk);
  expect(!wk.some(w => w.note_error), "S1: no wake note failed to post", wk);
  const n1 = await loopNotes(ns, `${ns}-t1`), n2 = await loopNotes(ns, `${ns}-t2`);
  expect(n1.length === 1 && n2.length === 1 && n1[0].content.to === "orchestrator" && /loop wake: question/.test(n1[0].content.subject), "S1: one note per wake on <ns>-orchestrator (from orchestration-loop)", { n1, n2 });
  const st = readJson(join(d, "state.json"));
  expect(st?.surfaced?.includes(`question:${q1}`) && st?.surfaced?.includes(`question:${q2}`) && mode600(join(d, "state.json")), "S1: wakes recorded in the 0600 state file", st);
  expect(svc.alive(), "S1: still running at the end");
  await svc.stop();
  expect(!existsSync(lockPathFor(join(d, "state.json"), ns)), "S1: SIGTERM releases the lock");
}

// ── S2 ────────────────────────────────────────────────────────────────────────
async function s2() {
  const ns = NS.b, d = scenarioDir("s2");
  await regNs(ns);
  const nt = makeNotifier(d);
  const svc = spawnLoop(svcArgs(ns, d), { ...LEAKY, ORCHESTRATION_NOTIFY_CMD: nt.file });
  expect(await until(() => readJson(lockPathFor(join(d, "state.json"), ns))?.mode === "service"), "S2: service started", svc.err);
  const subject = "Ship v3?\tnow\nplease " + "x".repeat(200);
  const hq = await question(ns, { from: "orchestrator", to: "human", task_id: `${ns}-h1`, subject });
  expect(await until(() => nt.runs().length >= 1), "S2: the notifier ran for the human question", { err: svc.err });
  const hq2 = await question(ns, { from: "orchestrator", to: "human", subject: "No task id here" });
  const cq = await question(ns, { from: "core", to: "orchestrator", task_id: `${ns}-c1`, subject: "ordinary question" });
  expect(await until(() => nt.runs().length >= 2 && svc.wakes().some(w => w.id === cq)), "S2: second human question (no task_id) notified; the ordinary question woke", { runs: nt.runs(), out: svc.out });
  await sleep(3500);
  const runs = nt.runs();
  expect(runs.length === 2, "S2: exactly one notification per human question after 3+ more ticks", runs);
  const argvs = runs.map(r => nt.argv(r));
  const a1 = argvs.find(a => a[1] === `${ns}-h1`), a2 = argvs.find(a => a[1] === "" && a[3] === String(hq2));
  expect(a1?.length === 4 && a1[0] === ns && a1[3] === String(hq), "S2: argv is [ns, task_id, subject, question_id]", argvs);
  expect(a1?.[2].length === 120 && a1[2].endsWith("…") && a1[2].startsWith("Ship v3? now please x") && !/[\u0000-\u001f]/.test(a1[2]), "S2: subject clipped to 120 chars, control characters stripped", a1?.[2]);
  expect(a2?.length === 4 && a2[0] === ns && a2[2] === "No task id here", "S2: a question without task_id passes an empty task_id", argvs);
  const env = nt.envOf(runs[0]);
  const leaked = Object.keys(env).filter(k => /SECRET|TOKEN|BROKER|ORCHESTRAT|WATCHDOG/.test(k) || Object.values(LEAKY).includes(env[k]));
  const allowed = new Set(["PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR", "PWD", "SHLVL", "_", "OLDPWD"]);
  expect(leaked.length === 0 && Object.keys(env).every(k => allowed.has(k)), "S2: the child env holds no SHARED_SECRET / BROKER_SECRET / ADMIN_SECRET / ORCHESTRATOR_TOKEN (only PATH/HOME/USER/LANG/TMPDIR-class vars)", { keys: Object.keys(env), leaked });
  const wk = svc.wakes();
  expect(!wk.some(w => w.id === hq || w.id === hq2) && wk.filter(w => w.id === cq).length === 1, "S2: service mode: a human question is not a wake, an ordinary one is (once)", wk);
  const notes = (await messages(`${ns}-orchestrator`, "note")).filter(m => m.sender === LOOP_SENDER);
  expect(!notes.some(m => m.content.task_id === `${ns}-h1` || m.content.task_id === `${ns}-orchestration-loop`) && notes.some(m => m.content.task_id === `${ns}-c1`), "S2: no wake note for the human question; one for the ordinary question", notes.map(m => m.content.task_id));
  expect(svc.alive(), "S2: service still running");
  await svc.stop();
}

// ── S3 ────────────────────────────────────────────────────────────────────────
async function s3() {
  const ns = NS.c, d = scenarioDir("s3");
  await regNs(ns);
  const nt = makeNotifier(d);
  const hq = await question(ns, { from: "orchestrator", to: "human", task_id: `${ns}-h1`, subject: "Approve the merge?" });
  const svc = spawnLoop(svcArgs(ns, d));   // ORCHESTRATION_NOTIFY_CMD unset
  expect(await until(() => /no ORCHESTRATION_NOTIFY_CMD, not notified/.test(svc.err)), "S3: unset command → logged, not notified", svc.err);
  await sleep(3500);
  expect(nt.runs().length === 0 && svc.err.match(/no ORCHESTRATION_NOTIFY_CMD/g).length === 1, "S3: unset command: nothing ran, the skip is logged once", svc.err);
  expect(!readJson(join(d, "state.json"))?.surfaced?.includes(`human:${hq}`) && svc.wakes().length === 0, "S3: the skipped question is not recorded as surfaced and is not a wake", readJson(join(d, "state.json")));
  await svc.stop();
  const svc2 = spawnLoop(svcArgs(ns, d), { ORCHESTRATION_NOTIFY_CMD: nt.file });
  expect(await until(() => nt.runs().length >= 1), "S3: the command set later still notifies the open question", svc2.err);
  await sleep(2500);
  const argv = nt.runs().map(r => nt.argv(r));
  expect(nt.runs().length === 1 && argv[0][3] === String(hq) && readJson(join(d, "state.json"))?.surfaced?.includes(`human:${hq}`), "S3: notified exactly once, recorded as surfaced", { argv, state: readJson(join(d, "state.json")) });
  await svc2.stop();
}

// ── S4 ────────────────────────────────────────────────────────────────────────
async function s4() {
  const ns = NS.d, d = scenarioDir("s4");
  await regNs(ns);
  const nt = makeNotifier(d);
  const hq = await question(ns, { from: "orchestrator", to: "human", task_id: `${ns}-h1`, subject: "Purge cb-backlog?" });
  const watch = spawnLoop(watchArgs(ns, d), { ORCHESTRATION_NOTIFY_CMD: nt.file });
  const code = await Promise.race([watch.exited, sleep(20_000).then(() => "timeout")]);
  const wk = watch.wakes();
  expect(code === 0 && wk.length === 1 && wk[0].wake === "question" && wk[0].id === hq, "S4: watch mode: a to=human question is a wake (exit 0, one JSON line)", { code, out: watch.out, err: watch.err });
  expect(nt.runs().length === 1 && nt.argv(nt.runs()[0])[3] === String(hq), "S4: watch mode also notifies the human, once", nt.runs());
  const notes = (await messages(`${ns}-orchestrator`, "note")).filter(m => m.sender === LOOP_SENDER);
  expect(notes.length === 1 && notes[0].content.task_id === `${ns}-orchestration-loop`, "S4: the wake note carries the loop's task_id, not the human question's (it must not close it)", notes.map(m => m.content));
  expect((await openQuestions(ns)).some(q => q.id === hq), "S4: the question is still open after the wake");
  expect(!wk[0].note_task_id, "S4: note_task_id is internal, not printed on the wake line", wk[0]);
}

// ── S5 ────────────────────────────────────────────────────────────────────────
async function s5() {
  const ns = NS.e, d = scenarioDir("s5");
  await regNs(ns);
  const q1 = await question(ns, { from: "orchestrator", to: "human", task_id: `${ns}-h1`, subject: "Merge sprint 12?" });
  const q2 = await question(ns, { from: "orchestrator", to: "human", task_id: `${ns}-h2`, subject: "Restart the broker?" });
  const q3 = await question(ns, { from: "orchestrator", to: "human", subject: "A question with no task id" });
  const answer = (id, text, extra = []) => new Promise((res) => {
    const p = spawn(process.execPath, [join(ROOT, "runner", "orchestrate.mjs"), "--ns", ns, "--answer", String(id), ...(text == null ? [] : ["--text", text]), ...extra],
      { env: cleanEnv(envFor()), cwd: ROOT, stdio: ["ignore", "pipe", "pipe"] });
    let out = "", err = ""; p.stdout.on("data", x => { out += x; }); p.stderr.on("data", x => { err += x; });
    p.on("exit", code => res({ code, out, err }));
  });
  const r1 = await answer(q1, "yes, merge it");
  const j1 = (() => { try { return JSON.parse(r1.out.trim()); } catch { return {}; } })();
  expect(r1.code === 0 && j1.answered === q1 && j1.task_id === `${ns}-h1` && j1.channel === `${ns}-orchestrator` && j1.message_id > 0, "S5: answer exits 0 and prints {answered, task_id, channel, message_id} (reply channel <ns>-orchestrator)", r1);
  const posted = (await messages(`${ns}-orchestrator`)).find(m => m.id === j1.message_id);
  const c = posted?.content || {};
  expect(posted?.sender === "human" && c.type === "note" && c.from === "human" && c.to === "orchestrator" && c.task_id === `${ns}-h1` && c.body?.answer === "yes, merge it" && c.body?.question_id === q1
    && c.subject === "answer: Merge sprint 12?" && JSON.stringify(c.refs) === JSON.stringify([`${ns}-status#${q1}`]), "S5: the answer is a type:note from human carrying the question's task_id, answer text, question_id and a ref", posted);
  let open = (await openQuestions(ns)).map(q => q.id);
  expect(!open.includes(q1) && open.includes(q2) && open.includes(q3), "S5: the answered question left open_questions; the others stayed open", open);
  const again = await answer(q1, "twice");
  expect(again.code === 1 && /not open/.test(again.err), "S5: a second answer exits 1 ('not open')", again);
  expect((await messages(`${ns}-orchestrator`, "note")).filter(m => m.sender === "human").length === 1, "S5: the refused second answer posted nothing");
  const r3 = await answer(q3, "no task id: ref_id answer");
  const j3 = (() => { try { return JSON.parse(r3.out.trim()); } catch { return {}; } })();
  const c3 = (await messages(`${ns}-orchestrator`)).find(m => m.id === j3.message_id)?.content || {};
  open = (await openQuestions(ns)).map(q => q.id);
  expect(r3.code === 0 && c3.type === "answer" && c3.ref_id === q3 && c3.body?.answer === "no task id: ref_id answer" && !open.includes(q3) && open.includes(q2), "S5: a question without task_id gets a type:answer with ref_id, and closes", { r3, c3, open });
  const r2 = await answer(q2, "not now", ["--answer-from", "ops"]);
  const m2 = (await messages(`${ns}-orchestrator`, "note")).find(m => m.content.task_id === `${ns}-h2`);
  expect(r2.code === 0 && m2?.sender === "ops" && m2.content.from === "ops", "S5: --answer-from sets the sender", { r2, m2 });
  const noText = await answer(q2, null);
  expect(noText.code === 2 && /--answer needs --text/.test(noText.err), "S5: --answer without --text exits 2", noText);
  const bad = await answer("abc", "x");
  expect(bad.code === 2 && /question id/.test(bad.err), "S5: a non-numeric question id exits 2", bad);
  const unknown = await answer(999999, "x");
  expect(unknown.code === 1 && /not open/.test(unknown.err), "S5: an unknown question id exits 1", unknown);
  // orchestrator-service.sh: the subcommands that never touch .env or the broker
  const sh = join(ROOT, "runner", "orchestrator-service.sh");
  const plist = spawnSync("/bin/bash", [sh, "plist", "cb"], { encoding: "utf8", env: cleanEnv() });
  expect(plist.status === 0 && /<string>com\.claude\.broker\.orchestrate\.cb<\/string>/.test(plist.stdout) && /<string>run<\/string>\s*<string>cb<\/string>/.test(plist.stdout)
    && /not installed/.test(plist.stderr) && plist.stdout.includes("<key>KeepAlive</key><true/>"), "S5: orchestrator-service.sh plist prints a launchd plist for the ns (<key>KeepAlive</key><true/>: relaunch after any exit) and says it is not installed", plist);
  const usage = spawnSync("/bin/bash", [sh, "run", "Bad_NS!"], { encoding: "utf8", env: cleanEnv() });
  expect(usage.status === 2, "S5: orchestrator-service.sh with an invalid namespace exits 2 before reading any .env", usage);
  void d;
}

// ── S6 ────────────────────────────────────────────────────────────────────────
async function s6() {
  const ns = NS.f, d = scenarioDir("s6"), state = join(d, "state.json");
  const lock = lockPathFor(state, ns), preempt = preemptPathFor(lock);
  await regNs(ns);
  // a. a second watcher is refused
  const w1 = spawnLoop(watchArgs(ns, d));
  expect(await until(() => readJson(lock)?.mode === "watch" && readJson(lock)?.pid === w1.p.pid), "S6a: first watcher holds the lock (mode watch)", w1.err);
  const w2 = spawnLoop(watchArgs(ns, d));
  const c2 = await Promise.race([w2.exited, sleep(15_000).then(() => "timeout")]);
  expect(c2 === 2 && /one orchestration loop per namespace/.test(w2.err), "S6a: a second watcher exits 2 ('one orchestration loop per namespace')", { c2, err: w2.err });
  expect(readJson(lock)?.pid === w1.p.pid && w1.alive(), "S6a: the first watcher keeps the lock");
  await w1.stop();
  const pre0 = readJson(preempt);
  expect(!existsSync(lock) && pre0?.pid === null && !isNaN(Date.parse(pre0?.released_at)), "S6a: stopping the watcher removes the lock and leaves the preempt file as {pid: null, released_at} (a watcher always claims the namespace)", pre0);
  rmSync(preempt, { force: true });

  // b. a second service stands by
  const s1 = spawnLoop(svcArgs(ns, d));
  expect(await until(() => readJson(lock)?.mode === "service" && readJson(lock)?.pid === s1.p.pid), "S6b: service holds the lock (mode service)", s1.err);
  const s2p = spawnLoop(svcArgs(ns, d));
  expect(await until(() => /service standby/.test(s2p.err)), "S6b: a second service logs 'service standby'", s2p.err);
  expect(s2p.alive() && readJson(lock)?.pid === s1.p.pid, "S6b: the second service stays alive (waiting) and the first keeps the lock", { alive: s2p.alive(), lock: readJson(lock) });
  await s2p.stop();
  expect(readJson(lock)?.pid === s1.p.pid, "S6b: the standby service's exit does not release the first one's lock");

  // c. a watcher preempts the live service
  const w3 = spawnLoop(watchArgs(ns, d));
  expect(await until(() => readJson(lock)?.mode === "watch" && readJson(lock)?.pid === w3.p.pid, 25_000), "S6c: the watcher took the lock from the live service", { lock: readJson(lock), err: w3.err });
  expect(readJson(preempt)?.pid === w3.p.pid, "S6c: the watcher wrote the preempt file {pid}", readJson(preempt));
  expect(s1.alive() && /interactive watcher claimed/.test(s1.err), "S6c: the service stood down (still alive, in standby), logging 'interactive watcher claimed'", s1.err);

  // d. the watcher wakes on a new question; the resumed service does not post that wake again
  const q = await question(ns, { from: "core", to: "orchestrator", task_id: `${ns}-t1`, subject: "which branch?" });
  const c3 = await Promise.race([w3.exited, sleep(20_000).then(() => "timeout")]);
  expect(c3 === 0 && w3.wakes().length === 1 && w3.wakes()[0].id === q, "S6d: the watcher exits 0 on the question wake", { c3, out: w3.out, err: w3.err });
  expect((await loopNotes(ns, `${ns}-t1`)).length === 1, "S6d: one wake note posted by the watcher");
  const pre = readJson(preempt);
  expect(pre && pre.pid === null && !isNaN(Date.parse(pre.released_at)), "S6d: on exit the watcher rewrote the preempt file as {pid: null, released_at}", pre);
  expect(await until(() => readJson(lock)?.mode === "service" && readJson(lock)?.pid === s1.p.pid, 25_000), "S6d: the service took the namespace back after ORCHESTRATE_PREEMPT_HOLD_MS", { lock: readJson(lock), err: s1.err });
  await sleep(3500);
  expect((s1.err.match(/service loop holds/g) || []).length === 2, "S6d: the service logged the lock twice (start, resume)", s1.err);
  expect((await loopNotes(ns, `${ns}-t1`)).length === 1 && !s1.wakes().some(w => w.id === q), "S6d: the resumed service did not re-post the watcher's wake (state reloaded)", { out: s1.out });
  await s1.stop();
  expect(!existsSync(lock), "S6d: the service's SIGTERM released the lock");

  // e. stale and unreadable locks are taken over
  rmSync(preempt, { force: true });
  const dead = spawnSync(process.execPath, ["-e", "0"]).pid;
  writeFileSync(lock, JSON.stringify({ pid: dead, mode: "watch", at: new Date().toISOString() }) + "\n");
  const s3p = spawnLoop(svcArgs(ns, d));
  expect(await until(() => readJson(lock)?.pid === s3p.p.pid && readJson(lock)?.mode === "service"), "S6e: a lock held by a dead pid is stale: the service takes it over", { lock: readJson(lock), err: s3p.err });
  await s3p.stop();
  writeFileSync(lock, "this is not json\n");
  const w4 = spawnLoop(watchArgs(ns, d, ["--once"]));
  const c4 = await Promise.race([w4.exited, sleep(20_000).then(() => "timeout")]);
  expect(c4 === 0 && !/held by/.test(w4.err), "S6e: an unreadable lock file counts as stale: a watcher runs", { c4, err: w4.err });
  expect(!existsSync(lock), "S6e: the lock is released at exit");
}

// ── S8 ────────────────────────────────────────────────────────────────────────
async function s8() {
  const ns = NS.h, d = scenarioDir("s8"), state = join(d, "state.json");
  const lock = lockPathFor(state, ns), preempt = preemptPathFor(lock);
  const LONG = { ORCHESTRATE_PREEMPT_HOLD_MS: String(10 * 60_000) };
  await regNs(ns);
  const svc = spawnLoop(svcArgs(ns, d), LONG);
  expect(await until(() => readJson(lock)?.mode === "service" && readJson(lock)?.pid === svc.p.pid), "S8: service holds the lock", svc.err);
  const w = spawnLoop(watchArgs(ns, d, ["--headless"]), LONG);
  expect(await until(() => readJson(lock)?.mode === "watch" && readJson(lock)?.pid === w.p.pid, 25_000), "S8: a headless watcher still preempts the live service", { lock: readJson(lock), err: w.err });
  const pre = readJson(preempt);
  expect(pre?.pid === w.p.pid && pre?.headless === true, "S8: the headless watcher's preempt marker is {pid, headless: true}", pre);
  expect(await until(() => /headless watcher claimed/.test(svc.err)) && svc.alive(), "S8: the service stood down, logging 'headless watcher claimed'", svc.err);
  const q = await question(ns, { from: "core", to: "orchestrator", task_id: `${ns}-t1`, subject: "headless wake" });
  const c = await Promise.race([w.exited, sleep(20_000).then(() => "timeout")]);
  expect(c === 0 && w.wakes().some(x => x.id === q), "S8: the headless watcher exits 0 on its wake", { c, out: w.out, err: w.err });
  const rel = readJson(preempt);
  expect(rel?.pid === null && rel?.headless === true && !isNaN(Date.parse(rel?.released_at)), "S8: on exit the marker is {pid: null, released_at, headless: true}", rel);
  const t0 = Date.now();
  expect(await until(() => readJson(lock)?.mode === "service" && readJson(lock)?.pid === svc.p.pid, 10_000), "S8: with a 10-min ORCHESTRATE_PREEMPT_HOLD_MS the service takes the namespace back within seconds (no hold after a headless watcher)", { ms: Date.now() - t0, lock: readJson(lock), err: svc.err });
  await sleep(2500);
  expect((await loopNotes(ns, `${ns}-t1`)).length === 1, "S8: the resumed service did not re-post the headless watcher's wake");
  await svc.stop();
  rmSync(preempt, { force: true });
}

// ── S9 ────────────────────────────────────────────────────────────────────────
async function s9() {
  const ns = NS.i, d = scenarioDir("s9"), state = join(d, "state.json"), lock = lockPathFor(state, ns);
  await regNs(ns);
  const svc = spawnLoop(svcArgs(ns, d));
  expect(await until(() => readJson(lock)?.pid === svc.p.pid && readJson(lock)?.mode === "service"), "S9: service holds the lock", svc.err);
  svc.p.kill("SIGTERM");
  const c = await Promise.race([svc.exited, sleep(10_000).then(() => "timeout")]);
  expect(c === 143, "S9: --service exits 143 (128+SIGTERM), never 0, so launchd relaunches it", { c, err: svc.err });
  expect(!existsSync(lock), "S9: the service's SIGTERM released the lock");
  expect(/\d{4}-\d\d-\d\dT[\d:.]+Z service \S+ pid \d+ got SIGTERM: lock released, exit 143/.test(svc.err), "S9: an ISO-timestamped 'got SIGTERM ... exit 143' line was logged", svc.err);
  // watch mode keeps exit 0 on a signal
  const w = spawnLoop(watchArgs(ns, d));
  expect(await until(() => readJson(lock)?.pid === w.p.pid && readJson(lock)?.mode === "watch"), "S9: watcher holds the lock", w.err);
  w.p.kill("SIGTERM");
  const cw = await Promise.race([w.exited, sleep(10_000).then(() => "timeout")]);
  expect(cw === 0 && !existsSync(lock), "S9: watch mode still exits 0 on SIGTERM and releases the lock", { cw, err: w.err });
}

// ── S10 ───────────────────────────────────────────────────────────────────────
// The service talks to the scratch broker through a TCP proxy this test can close (every connection destroyed) and reopen.
async function s10() {
  const ns = NS.j, d = scenarioDir("s10"), state = join(d, "state.json"), lock = lockPathFor(state, ns);
  await regNs(ns);
  const target = new URL(BASE), conns = new Set();
  const mk = () => net.createServer(c => {
    const u = net.connect(Number(target.port), target.hostname); conns.add(c); conns.add(u);
    c.pipe(u); u.pipe(c);
    for (const x of [c, u]) { x.on("error", () => {}); x.on("close", () => { conns.delete(x); c.destroy(); u.destroy(); }); }
  });
  let proxy = mk(); await new Promise(r => proxy.listen(0, "127.0.0.1", r));
  const port = proxy.address().port;
  const svc = spawnLoop(svcArgs(ns, d), { BROKER_URL: `http://127.0.0.1:${port}`, ORCHESTRATE_MAX_BACKOFF_MS: "2000" });
  expect(await until(() => readJson(lock)?.pid === svc.p.pid && readJson(lock)?.mode === "service" && existsSync(state)), "S10: service runs through the proxy", svc.err);
  await new Promise(r => { proxy.close(r); for (const c of conns) c.destroy(); });
  const waits = () => [...svc.err.matchAll(/tick skipped: .*?next tick in (\d+)ms/g)].map(m => Number(m[1]));
  expect(await until(() => waits().length >= 3, 120_000), "S10: transient tick failures are skipped, not fatal", svc.err.slice(-1500));
  const w = waits();
  expect(w[0] === 1000 && w[1] === 2000 && w.slice(1).every(x => x === 2000), "S10: the wait grows (1000, 2000) and is capped at ORCHESTRATE_MAX_BACKOFF_MS", w);
  expect(/next tick in 2000ms \(2 in a row\)/.test(svc.err) && svc.alive(), "S10: the log counts failures in a row and the service stays alive", svc.err.slice(-1500));
  proxy = mk(); await new Promise((res, rej) => { proxy.once("error", rej); proxy.listen(port, "127.0.0.1", res); });
  expect(await until(() => /tick ok again after \d+ transient failure/.test(svc.err), 60_000), "S10: a later successful tick logs 'tick ok again after N transient failure(s)'", svc.err.slice(-1500));
  const n = waits().length;
  await sleep(3500);
  expect(waits().length === n && svc.alive(), "S10: no further skipped ticks after recovery", svc.err.slice(-800));
  await svc.stop();
  proxy.close(); for (const c of conns) c.destroy();
}

// ── S11 ───────────────────────────────────────────────────────────────────────
async function s11() {
  const ns = NS.k, d = scenarioDir("s11"), state = join(d, "state.json"), lock = lockPathFor(state, ns), preempt = preemptPathFor(lock);
  await regNs(ns);
  const dead = spawnSync(process.execPath, ["-e", "0"]).pid;
  // a watcher that died without releasing: dead pid, interactive, claimed just now -> the hold keeps the service in standby
  mkdirSync(dirname(preempt), { recursive: true });
  writeFileSync(preempt, JSON.stringify({ pid: dead, at: new Date().toISOString(), headless: false }) + "\n");
  const svc = spawnLoop(svcArgs(ns, d), { ORCHESTRATE_PREEMPT_HOLD_MS: String(10 * 60_000), ORCHESTRATE_SILENT_ALERT_MS: "8000" });
  expect(await until(() => /service standby/.test(svc.err)), "S11: the service stands by behind the dead watcher's hold", svc.err);
  await sleep(4000);   // the first standby tick records the <ns>-orchestrator baseline. Post inside (baseline, threshold): the first check past ORCHESTRATE_SILENT_ALERT_MS (8s) is the only one for 60s, so a message posted before the baseline tick (late under load 20+) is not news and one posted after that check is never alerted
  const quiet = (await loopNotes(ns, `${ns}-orchestration-loop`)).length;
  await post(`${ns}-orchestrator`, "core", { type: "task", task_id: `${ns}-x1`, from: "core", to: "orchestrator", subject: "unread", body: "x" });
  expect(await until(async () => (await loopNotes(ns, `${ns}-orchestration-loop`)).length === quiet + 1, 30_000), "S11: a message past the threshold posts one note from orchestration-loop", { err: svc.err });
  const notes = await loopNotes(ns, `${ns}-orchestration-loop`);
  expect(notes.length === 1 && notes[0].content.type === "note" && notes[0].content.to === "orchestrator" && /orchestration loop down \d+m with unread messages/.test(notes[0].content.subject), "S11: the note is a type:note to the orchestrator naming the gap", notes);
  expect(/silent-down alert: no orchestration loop has run for/.test(svc.err), "S11: the alert is logged", svc.err);
  await post(`${ns}-orchestrator`, "core", { type: "task", task_id: `${ns}-x2`, from: "core", to: "orchestrator", subject: "unread 2", body: "y" });
  await sleep(4000);
  expect((await loopNotes(ns, `${ns}-orchestration-loop`)).length === 1 && (svc.err.match(/silent-down alert:/g) || []).length === 1, "S11: not repeated within the repeat window (once per episode)", { err: svc.err });
  await svc.stop();
}

// ── S7 ────────────────────────────────────────────────────────────────────────
async function s7() {
  const ns = "cb", d = scenarioDir("s7");
  const setup = spawnSync(process.execPath, [join(ROOT, "setup-schemas-cb.js")], { cwd: ROOT, encoding: "utf8", timeout: 60_000,
    env: cleanEnv({ BROKER_URL: `${BASE}/mcp`, SHARED_SECRET: SECRET, STRICT: "1", DOTENV_CONFIG_PATH: "/dev/null" }) });
  expect(setup.status === 0 && /Registered schema for 'cb-status'/.test(setup.stdout) && /Registered schema for 'cb-orchestrator'/.test(setup.stdout), "S7: setup-schemas-cb.js (STRICT=1) registered the cb schemas on the scratch broker", setup.stdout + setup.stderr);
  let rej = null;
  try { await post("cb-status", "core", { type: "question", from: "core", to: "orchestrator" }); } catch (e) { rej = e.message; }
  expect(rej && /schema|invalid|reject|required/i.test(rej), "S7: cb-status is strict (an envelope without task_id/subject is refused)", rej);
  const nt = makeNotifier(d);
  const svc = spawnLoop(svcArgs(ns, d), { ORCHESTRATION_NOTIFY_CMD: nt.file });
  expect(await until(() => readJson(lockPathFor(join(d, "state.json"), ns))?.mode === "service"), "S7: service on ns cb started", svc.err);
  let hq, cq, err7 = null;
  try {
    hq = await question(ns, { from: "orchestrator", to: "human", task_id: "cb-2026-11-12-svc-human", subject: "Approve the cb merge?", body: { question: "Merge worker/core into main?" } });
    cq = await question(ns, { from: "core", to: "orchestrator", task_id: "cb-2026-11-12-svc-ask", subject: "Which of A or B?", body: { question: "A or B?" } });
  } catch (e) { err7 = e.message; }
  expect(!err7 && hq > 0 && cq > 0, "S7: STRICT cb-status accepts the to=human question and an ordinary question", err7);
  expect(await until(() => nt.runs().length >= 1 && svc.wakes().some(w => w.id === cq)), "S7: the human question notified and the ordinary one woke under strict cb schemas", { runs: nt.runs(), out: svc.out, err: svc.err });
  const wk = svc.wakes();
  expect(!wk.some(w => w.note_error) && !wk.some(w => w.id === hq), "S7: the loop's wake note was accepted by the strict cb orchestrator-inbox schema; the human question is no wake", wk);
  expect((await loopNotes(ns, "cb-2026-11-12-svc-ask")).length === 1, "S7: the wake note is on cb-orchestrator");
  const ans = await new Promise((res) => {
    const p = spawn(process.execPath, [join(ROOT, "runner", "orchestrate.mjs"), "--ns", ns, "--answer", String(hq), "--text", "approved"], { env: cleanEnv(envFor()), cwd: ROOT, stdio: ["ignore", "pipe", "pipe"] });
    let out = "", er = ""; p.stdout.on("data", x => { out += x; }); p.stderr.on("data", x => { er += x; });
    p.on("exit", code => res({ code, out, err: er }));
  });
  const hn = (await messages("cb-orchestrator", "note")).find(m => m.sender === "human");
  expect(ans.code === 0 && hn?.content.task_id === "cb-2026-11-12-svc-human" && hn.content.body?.answer === "approved", "S7: the human's answer note is accepted by the strict cb orchestrator-inbox schema", { ans, hn });
  expect(!(await openQuestions(ns)).some(q => q.id === hq) && (await openQuestions(ns)).some(q => q.id === cq), "S7: the human question closed; the ordinary one stays open", await openQuestions(ns));
  await sleep(2500);
  expect(nt.runs().length === 1 && svc.alive(), "S7: notified once in total, service still running");
  await svc.stop();
}

// ── S12-S17: standby takeover, preempted holder, stale code (core 0aaef5d) ────
// The "holder" is a real live process (sleep) whose lock stamp the test controls; ORCHESTRATE_TAKEOVER_MS is small.
function liveHolder() {
  const p = spawn("sleep", ["300"], { stdio: "ignore" });
  const h = { p, alive: () => p.exitCode === null && !p.signalCode };
  handles.push(h);
  return h;
}
const hourAgo = () => new Date(Date.now() - 3600_000).toISOString();
const writeLock = (file, o) => writeFileSync(file, JSON.stringify(o) + "\n", { mode: 0o600 });
const resultOn = (ns, id) => post(`${ns}-status`, "core", { type: "result", task_id: `${ns}-${id}`, from: "core", to: "orchestrator", subject: "done", summary: "PASS — done" });
const takeoverRe = (ns, pid, mode) => new RegExp(`service takeover for ${ns}: holder pid ${pid} \\(${mode}\\) made no progress for (\\d+) min while #(\\d+) \\(result\\) waits; taking over \\(ORCHESTRATE_TAKEOVER_MS=\\d+\\)`);

async function s12() {
  const ns = NS.l, d = scenarioDir("s12"), state = join(d, "state.json"), lock = lockPathFor(state, ns), preempt = preemptPathFor(lock);
  await regNs(ns);
  const holder = liveHolder();
  writeLock(lock, { pid: holder.p.pid, mode: "watch", at: hourAgo(), tick_at: hourAgo(), seen_id: 0 });
  const rid = await resultOn(ns, "t1");
  const svc = spawnLoop(svcArgs(ns, d), { ORCHESTRATE_TAKEOVER_MS: "2000" });
  expect(await until(() => readJson(lock)?.pid === svc.p.pid && readJson(lock)?.mode === "service", 25_000), "S12: a live holder with no stamp for ORCHESTRATE_TAKEOVER_MS while a result waits loses the lock to the standby service", { lock: readJson(lock), err: svc.err });
  const m = takeoverRe(ns, holder.p.pid, "watch").exec(svc.err);
  expect(!!m && Number(m[1]) >= 59 && Number(m[2]) === rid, "S12: the takeover log line names the holder pid and mode, the minutes without progress (~60) and the waiting result id", svc.err);
  expect(holder.alive(), "S12: the holder is never signalled (still alive)");
  const pre = readJson(preempt);
  expect(pre?.pid === null && pre?.headless === true && pre?.superseded_by === svc.p.pid && pre?.superseded_pid === holder.p.pid, "S12: the preempt file records {pid null, headless, superseded_by, superseded_pid}", pre);
  expect(svc.alive() && await until(() => existsSync(state), 10_000), "S12: the service runs as holder (alive, state saved)", svc.err);
}

async function s13() {
  const ns = NS.m, d = scenarioDir("s13"), state = join(d, "state.json"), lock = lockPathFor(state, ns);
  await regNs(ns);
  const holder = liveHolder();
  writeLock(lock, { pid: holder.p.pid, mode: "watch", at: new Date().toISOString(), tick_at: new Date().toISOString(), seen_id: 0 });
  await resultOn(ns, "t1");
  // the holder stamps from before the service starts (a slow start under load must not look like a stall)
  let stamped = true;
  const stamper = setInterval(() => { try { stamped = touchLock(lock, { seen_id: 0 }, holder.p.pid) && stamped; } catch { stamped = false; } }, 400);
  const svc = spawnLoop(svcArgs(ns, d), { ORCHESTRATE_TAKEOVER_MS: "3000" });
  expect(await until(() => /service standby/.test(svc.err), 20_000), "S13: the service stands by behind the live holder", svc.err);
  await sleep(8000);   // well past 2 x ORCHESTRATE_TAKEOVER_MS with a result waiting the whole time
  expect(stamped && readJson(lock)?.pid === holder.p.pid && !/service takeover/.test(svc.err), "S13: a holder that stamps every tick is never taken over, although a result waits", { stamped, lock: readJson(lock), err: svc.err });
  clearInterval(stamper);
  expect(await until(() => readJson(lock)?.pid === svc.p.pid && /service takeover/.test(svc.err), 20_000), "S13: once the holder stops stamping, the standby takes the lock after ORCHESTRATE_TAKEOVER_MS", { lock: readJson(lock), err: svc.err });
}

async function s14() {
  const ns = NS.n, d = scenarioDir("s14"), state = join(d, "state.json"), lock = lockPathFor(state, ns);
  await regNs(ns);
  const holder = liveHolder();
  writeLock(lock, { pid: holder.p.pid, mode: "watch", at: hourAgo(), tick_at: hourAgo() });   // an older holder: no seen_id
  await post(`${ns}-status`, "core", { type: "status", task_id: `${ns}-t0`, from: "core", to: "orchestrator", subject: "working", body: "going" });
  const svc = spawnLoop(svcArgs(ns, d), { ORCHESTRATE_TAKEOVER_MS: "1500" });
  expect(await until(() => /service standby/.test(svc.err), 15_000), "S14: the service stands by behind the stale holder", svc.err);
  await sleep(5000);   // stale for 60 min, takeover threshold 1.5 s, several ticks
  expect(readJson(lock)?.pid === holder.p.pid && !/service takeover/.test(svc.err), "S14: a stale holder with only a status message waiting (nothing decision-class) keeps the lock", { lock: readJson(lock), err: svc.err });
  const rid = await resultOn(ns, "t1");
  expect(await until(() => readJson(lock)?.pid === svc.p.pid, 20_000), "S14: a result landing after the stall was first seen triggers the takeover", { lock: readJson(lock), err: svc.err });
  const m = takeoverRe(ns, holder.p.pid, "watch").exec(svc.err);
  expect(!!m && Number(m[2]) === rid, "S14: the log names that result (#id)", svc.err);
}

async function s15() {
  const ns = NS.o, d = scenarioDir("s15"), state = join(d, "state.json"), lock = lockPathFor(state, ns);
  await regNs(ns);
  const holder = liveHolder();
  writeLock(lock, { pid: holder.p.pid, mode: "watch", at: hourAgo(), tick_at: hourAgo(), seen_id: 0 });
  await resultOn(ns, "t1");
  const a = spawnLoop(svcArgs(ns, d), { ORCHESTRATE_TAKEOVER_MS: "2000" }), b = spawnLoop(svcArgs(ns, d), { ORCHESTRATE_TAKEOVER_MS: "2000" });
  expect(await until(() => [a.p.pid, b.p.pid].includes(readJson(lock)?.pid), 25_000), "S15: one of two racing standbys takes the stale lock", { lock: readJson(lock), a: a.err, b: b.err });
  await sleep(4000);   // the loser keeps checking: the winner stamps every tick, so it never takes over in turn
  const won = readJson(lock)?.pid === a.p.pid ? a : b, lost = won === a ? b : a;
  const count = (a.err.match(/service takeover for/g) || []).length + (b.err.match(/service takeover for/g) || []).length;
  expect(count === 1 && /service takeover for/.test(won.err) && !/service takeover for/.test(lost.err), "S15: exactly one takeover line in total, in the winner's log", { a: a.err, b: b.err });
  expect(readJson(lock)?.pid === won.p.pid && lost.alive() && /service standby/.test(lost.err), "S15: the loser stays alive in standby and the winner keeps the lock", { lock: readJson(lock), lost: lost.err });
}

async function s16() {
  // a. a service whose lock was taken over stops acting and saving state, and goes back to standby
  const ns = NS.p, d = scenarioDir("s16a"), state = join(d, "state.json"), lock = lockPathFor(state, ns);
  await regNs(ns);
  const svc = spawnLoop(svcArgs(ns, d));
  expect(await until(() => readJson(lock)?.pid === svc.p.pid && existsSync(state), 20_000), "S16a: the service holds the lock and has saved state", svc.err);
  const holder = liveHolder();
  const before = readFileSync(state, "utf8");
  writeLock(lock, { pid: holder.p.pid, mode: "watch", at: new Date().toISOString() });   // another loop takes the lock over
  expect(await until(() => new RegExp(`lost ${ns} to pid ${holder.p.pid} \\(watch\\): back to standby without acting`).test(svc.err), 15_000), "S16a: the service logs 'lost <ns> to pid P (mode): back to standby without acting'", svc.err);
  const q = await question(ns, { from: "core", to: "orchestrator", task_id: `${ns}-t1`, subject: "which one?" });
  await sleep(4500);
  expect(svc.alive() && svc.wakes().length === 0 && (await loopNotes(ns, `${ns}-t1`)).length === 0, `S16a: the preempted service stays alive but does not act: no wake, no wake note for question #${q}`, { out: svc.out, err: svc.err });
  expect(readFileSync(state, "utf8") === before && readJson(lock)?.pid === holder.p.pid, "S16a: it saved no state and left the new holder's lock alone", { lock: readJson(lock) });

  // b. a watcher whose lock was taken over exits 2
  const ns2 = NS.q, d2 = scenarioDir("s16b"), state2 = join(d2, "state.json"), lock2 = lockPathFor(state2, ns2);
  await regNs(ns2);
  const w = spawnLoop(watchArgs(ns2, d2));
  expect(await until(() => readJson(lock2)?.pid === w.p.pid && readJson(lock2)?.mode === "watch", 20_000), "S16b: the watcher holds the lock", w.err);
  const h2 = liveHolder();
  // The watcher stamps its own lock by rename; a plain write can lose to that, so retry until ours is the file on disk.
  for (let i = 0; i < 10 && readJson(lock2)?.pid !== h2.p.pid; i++) {
    writeLock(lock2, { pid: h2.p.pid, mode: "service", at: new Date().toISOString() });
    await sleep(100);
  }
  const code = await Promise.race([w.exited, sleep(15_000).then(() => "timeout")]);
  expect(code === 2 && new RegExp(`lost ${ns2} to pid ${h2.p.pid} \\(service\\): exiting without acting`).test(w.err) && /was taken over by pid/.test(w.err), "S16b: a preempted watcher logs 'lost … exiting without acting' and exits 2", { code, err: w.err });
  expect(w.wakes().length === 0 && readJson(lock2)?.pid === h2.p.pid, "S16b: it printed no wake and left the new holder's lock alone", { out: w.out, lock: readJson(lock2) });
}

async function s17() {
  const ns = NS.r, d = scenarioDir("s17"), state = join(d, "state.json"), lock = lockPathFor(state, ns);
  await regNs(ns);
  const src = readFileSync(join(ROOT, "runner", "orchestrate.mjs"), "utf8");
  const want = "Date.now() - codeCheckedAt < 10 * 60_000";
  if (!src.includes(want)) throw new Error("orchestrate.mjs: the stale-code check interval moved — update s17()");
  const copy = scratchOrch(join(dir, "s17-copy"), src.replace(want, "Date.now() - codeCheckedAt < 1000"));
  const svc = spawnLoop(svcArgs(ns, d), {}, copy);
  expect(await until(() => readJson(lock)?.pid === svc.p.pid, 20_000), "S17: the service (scratch copy of orchestrate.mjs) holds the lock", svc.err);
  await sleep(3000);   // several checks with the file unchanged
  expect((await loopNotes(ns, `${ns}-orchestration-loop`)).length === 0 && !/stale code/.test(svc.err), "S17: no note while orchestrate.mjs is unchanged on disk", { err: svc.err });
  const t = new Date(Date.now() - 3600_000);
  utimesSync(copy, t, t);   // the file "changed" after the service loaded it
  expect(await until(async () => (await loopNotes(ns, `${ns}-orchestration-loop`)).length >= 1, 20_000), "S17: once the file's mtime changed, a note lands on <ns>-orchestrator", svc.err);
  const notes = await loopNotes(ns, `${ns}-orchestration-loop`), n = notes[0]?.content || {};
  expect(n.type === "note" && n.to === "orchestrator" && /stale code/.test(n.subject || "") && String(n.body).includes(`com.claude.broker.orchestrate.${ns}`) && String(n.body).includes(`pid ${svc.p.pid}`),
    "S17: the note (from orchestration-loop) says the service runs stale code and names the launchd label to restart and the pid", n);
  expect(/stale code: service pid \d+ for /.test(svc.err), "S17: the same text is in the service log", svc.err);
  await sleep(3500);   // 3+ further checks
  const again = (await loopNotes(ns, `${ns}-orchestration-loop`)).length;
  expect(again === 1 && (svc.err.match(/stale code:/g) || []).length === 1 && svc.alive(), "S17: not repeated on the next checks (one note, one log line), the service keeps running", { notes: again, err: svc.err });
}

// ── pure ──────────────────────────────────────────────────────────────────────
async function pure(broker) {
  console.log("\npure: notifyEnv / planActions / answerEnvelope / parseArgs / locks / notify retries");
  const e = notifyEnv({ PATH: "/bin", HOME: "/h", USER: "u", LOGNAME: "u", LANG: "C", LC_ALL: "C", TMPDIR: "/t", SHARED_SECRET: "s", BROKER_SECRET: "b", ADMIN_SECRET: "a", ORCHESTRATOR_TOKEN: "t", FOO: "x" });
  expect(Object.keys(e).sort().join() === "HOME,LANG,LC_ALL,LOGNAME,PATH,TMPDIR,USER", "notifyEnv keeps only PATH/HOME/USER/LOGNAME/LANG/LC_ALL/TMPDIR", e);
  expect(notifyEnv({}) && Object.keys(notifyEnv({})).length === 0, "notifyEnv of an empty env is empty");

  const cfg = (extra = {}) => ({ ns: "cb", sender: "orchestrator", reviewer: "reviewer", maxStartsPerHour: 3, startCooldownMs: 0, models: {}, ...extra });
  const hq = (id, o = {}) => ({ id, channel: "cb-status", from: "orchestrator", to: "human", task_id: `cb-h${id}`, subject: `question ${id}`, expected_reply_channel: "cb-orchestrator", ...o });
  const snapQ = (questions) => ({ now: Date.now(), ledger: { tasks: [] }, questions, workers: [], held: [] });
  const kinds = (p) => p.actions.map(a => a.kind + (a.wake ? `:${a.wake.wake}` : "")).join();
  let p = planActions(snapQ([hq(5)]), { surfaced: [], released: [] }, cfg({ service: true }));
  expect(kinds(p) === "notify" && JSON.stringify(p.actions[0].args) === JSON.stringify(["cb", "cb-h5", "question 5", "5"]) && p.actions[0].key === "human:5", "planActions (service): human question → one notify [ns, task_id, subject, id], no wake", p.actions);
  p = planActions(snapQ([hq(5)]), { surfaced: [], released: [] }, cfg());
  expect(kinds(p) === "notify,wake:question", "planActions (watch): human question → notify and a wake", p.actions);
  expect(p.actions[1].wake.note_task_id === "cb-orchestration-loop", "planActions: the wake note for a human question answered on <ns>-orchestrator uses the loop's task_id", p.actions[1]);
  p = planActions(snapQ([hq(5, { expected_reply_channel: "cb-core" })]), { surfaced: [], released: [] }, cfg());
  expect(!p.actions.find(a => a.wake)?.wake.note_task_id, "planActions: a human question answered elsewhere keeps its own task_id on the wake note");
  p = planActions(snapQ([hq(5)]), { surfaced: ["human:5"], released: [] }, cfg({ service: true }));
  expect(p.actions.length === 0, "planActions: a surfaced human question is not notified again");
  p = planActions(snapQ([hq(6, { task_id: null, subject: "a\u0007b\tc\n" + "y".repeat(300) })]), { surfaced: [], released: [] }, cfg({ service: true }));
  expect(p.actions[0].args[1] === "" && p.actions[0].args[2].length === 120 && !/[\u0000-\u001f\u007f]/.test(p.actions[0].args[2]) && p.actions[0].args[2].startsWith("a b c y"), "planActions: no task_id → '', control characters → spaces, subject clipped to 120", p.actions[0].args);
  p = planActions(snapQ([hq(7, { to: "orchestrator" })]), { surfaced: [], released: [] }, cfg({ service: true }));
  expect(kinds(p) === "wake:question", "planActions (service): a question to anyone else is still a wake, not a notify", p.actions);

  const q = { id: 9, channel: "cb-status", from: "orchestrator", task_id: "cb-x", subject: "pick one" };
  const ae = answerEnvelope(q, "A");
  expect(ae.type === "note" && ae.task_id === "cb-x" && ae.from === "human" && ae.to === "orchestrator" && ae.body.answer === "A" && ae.body.question_id === 9 && ae.refs[0] === "cb-status#9" && ae.subject === "answer: pick one", "answerEnvelope: task_id → type:note, from human, to the asker, ref to the question", ae);
  const an = answerEnvelope({ ...q, task_id: null }, "B", "ops");
  expect(an.type === "answer" && an.ref_id === 9 && an.task_id === "question-9" && an.from === "ops", "answerEnvelope: no task_id → type:answer with ref_id", an);
  expect(answerEnvelope({ ...q, subject: "s".repeat(300) }, "x").subject.length === 120, "answerEnvelope: subject clipped to 120");

  const bad = (argv) => { try { parseArgs(argv); return null; } catch (er) { return er.message; } };
  expect(/needs --text/.test(bad(["--ns", "cb", "--answer", "3"])) && /only for --answer/.test(bad(["--ns", "cb", "--text", "x"])), "parseArgs: --answer needs --text and --text needs --answer");
  expect(/cannot be combined/.test(bad(["--ns", "cb", "--service", "--once"])) && /cannot be combined/.test(bad(["--ns", "cb", "--service", "--dry-run"])), "parseArgs: --service cannot be combined with --once / --dry-run");
  expect(/question id/.test(bad(["--ns", "cb", "--answer", "x", "--text", "t"])) && /question id/.test(bad(["--ns", "cb", "--answer", "0", "--text", "t"])), "parseArgs: --answer needs a positive integer");
  expect(/sender name/.test(bad(["--ns", "cb", "--answer", "1", "--text", "t", "--answer-from", "bad name"])), "parseArgs: --answer-from must be a sender name");
  const ok = parseArgs(["--ns", "cb", "--service", "--lock", "/tmp/x.lock"]);
  expect(ok.service === true && ok.lock === "/tmp/x.lock" && parseArgs(["--ns", "cb"]).service === false && parseArgs(["--ns", "cb"]).answerFrom === "human", "parseArgs: --service / --lock parsed; defaults off / human");
  expect(parseArgs(["--ns", "cb", "--headless"]).headless === true && parseArgs(["--ns", "cb"]).headless === false, "parseArgs: --headless parsed; default off");
  expect(/not --service/.test(bad(["--ns", "cb", "--service", "--headless"])), "parseArgs: --headless with --service is refused");
  expect(optedIn("cb", { ORCHESTRATION_LOOP_NAMESPACES: " dx , cb" }) && !optedIn("cb", { ORCHESTRATION_LOOP_NAMESPACES: "cbx" }) && !optedIn("cb", {}), "optedIn: comma list, exact match, empty = off");

  // lock helpers
  const ld = scenarioDir("locks"), lf = join(ld, "orchestrate-x.lock"), pf = preemptPathFor(lf);
  expect(lockPathFor(join(ld, "state.json"), "x") === lf && pf === join(ld, "orchestrate-x.preempt"), "lockPathFor / preemptPathFor: orchestrate-<ns>.lock / .preempt beside the state file", { lf, pf });
  expect(acquireLock(lf, "service").ok && mode600(lf) && readJson(lf).pid === process.pid && readJson(lf).mode === "service", "acquireLock: O_EXCL create of {pid, mode, at}, mode 0600");
  expect(acquireLock(lf, "service").ok, "acquireLock: the holder's own pid re-acquires");
  const foreign = acquireLock(lf, "watch", process.pid + 1_000_003);
  expect(foreign.ok === false && foreign.holder.pid === process.pid, "acquireLock: a live holder (another pid) refuses", foreign);
  releaseLock(lf, process.pid + 1); expect(existsSync(lf), "releaseLock: only the holder's own pid removes it");
  releaseLock(lf); expect(!existsSync(lf), "releaseLock: removes our own lock");
  const deadPid = spawnSync(process.execPath, ["-e", "0"]).pid;
  writeFileSync(lf, JSON.stringify({ pid: deadPid, mode: "service" }));
  expect(acquireLock(lf, "watch").ok && readJson(lf).mode === "watch", "acquireLock: a dead pid is stale and taken over");
  releaseLock(lf);
  writeFileSync(lf, "garbage");
  expect(acquireLock(lf, "watch").ok, "acquireLock: an unreadable lock is stale and taken over");
  releaseLock(lf);
  writeFileSync(lf, JSON.stringify({ pid: process.ppid, mode: "service" }));
  expect(acquireLock(lf, "watch").ok === false, "acquireLock: another live pid (our parent) holds the lock", readJson(lf));
  rmSync(lf, { force: true });
  const now = Date.now();
  writeFileSync(pf, JSON.stringify({ pid: process.pid, at: new Date(now).toISOString() }));
  expect(preemptActive(pf, 1000, now + 10 * 60_000), "preemptActive: a live watcher pid is active however long ago it started");
  writeFileSync(pf, JSON.stringify({ pid: null, released_at: new Date(now).toISOString() }));
  expect(preemptActive(pf, 5000, now + 4000) && !preemptActive(pf, 5000, now + 6000), "preemptActive: after exit, active for the hold time only");
  writeFileSync(pf, JSON.stringify({ pid: deadPid, at: new Date(now).toISOString() }));
  expect(preemptActive(pf, 5000, now + 1000) && !preemptActive(pf, 5000, now + 9000), "preemptActive: a dead watcher pid counts from its 'at' for the hold time");
  writeFileSync(pf, JSON.stringify({ pid: process.pid, at: new Date(now).toISOString(), headless: true }));
  expect(preemptActive(pf, 5000, now + 10 * 60_000), "preemptActive: a live headless watcher pid is active (it still preempts while it runs)");
  writeFileSync(pf, JSON.stringify({ pid: null, released_at: new Date(now).toISOString(), headless: true }));
  expect(!preemptActive(pf, 30 * 60_000, now + 1), "preemptActive: a released headless marker gets no hold (service resumes next tick)");
  writeFileSync(pf, JSON.stringify({ pid: deadPid, at: new Date(now).toISOString(), headless: true }));
  expect(!preemptActive(pf, 30 * 60_000, now + 1), "preemptActive: a dead headless watcher pid gets no hold");
  writeFileSync(pf, JSON.stringify({ pid: null, released_at: new Date(now).toISOString(), headless: false }));
  expect(preemptActive(pf, 30 * 60_000, now + 60_000), "preemptActive: headless:false keeps the interactive hold");
  rmSync(pf, { force: true });
  expect(!preemptActive(pf, 5000) && !preemptActive(join(ld, "none.preempt"), 5000), "preemptActive: no file = not active");

  // notify retries (in-process, real tick against the scratch broker)
  const ns = NS.g;
  await regNs(ns);
  const h1 = await question(ns, { from: "orchestrator", to: "human", task_id: `${ns}-h1`, subject: "fails always" });
  const h2 = await question(ns, { from: "orchestrator", to: "human", task_id: `${ns}-h2`, subject: "works" });
  const calls = [];
  const state = await initState(broker, ns, 0);
  const tcfg = { ns, service: true, maxStartsPerHour: 3, startCooldownMs: 0, models: {}, reviewer: "reviewer", sender: "orchestrator", notifyCmd: "/fake/notify",
    runNotify: async (cmd, args) => { calls.push({ cmd, args }); if (args[3] === String(h1)) throw new Error("exit 1"); } };
  setLogger(() => {});
  await tick(broker, state, tcfg);
  expect(calls.length === 2 && calls.every(c => c.cmd === "/fake/notify") && state.surfaced.includes(`human:${h2}`) && !state.surfaced.includes(`human:${h1}`), "notify: a success is recorded at once; a failure is not (retried next tick)", { calls, surfaced: state.surfaced });
  await tick(broker, state, tcfg); await tick(broker, state, tcfg);
  const f1 = calls.filter(c => c.args[3] === String(h1)).length;
  expect(NOTIFY_ATTEMPTS === 3 && f1 === 3 && state.surfaced.includes(`human:${h1}`), "notify: a failing command is tried NOTIFY_ATTEMPTS (3) times, then given up and recorded", { f1, surfaced: state.surfaced });
  await tick(broker, state, tcfg);
  expect(calls.length === 4 && calls.filter(c => c.args[3] === String(h2)).length === 1, "notify: nothing is run again after success or give-up", calls.map(c => c.args[3]));
  expect(!state.notify || Object.keys(state.notify).length === 0, "notify: attempt counters cleared", state.notify);
}

// ── lock race (core e8bd6c3) ──────────────────────────────────────────────────
// N real processes call acquireLock on ONE lock file at the same instant. Each child imports the module, reports
// "ready", then blocks on a one-byte stdin read; the parent releases every child with back-to-back writes once all
// are ready, so the start does not depend on spawn speed (stable under load, no sleeps). A child that won keeps
// running until the parent closes its stdin, so its lock stays live for the late losers.
//   stale:      a dead-pid holder      -> exactly one winner, the lock names it, losers report that winner as holder
//   dead-guard: the same, with a leftover takeover guard of a dead process on that holder -> still exactly one winner
//   live:       the live parent holds  -> nobody wins, the lock is untouched (a live holder is never displaced)
// A round leaves no file but the lock itself (no temp or guard files).
const RACE_CHILD = `
import { readSync } from "node:fs";
const { acquireLock } = await import(process.argv[1]);
const file = process.argv[2];
process.stdout.write("ready\\n");
readSync(0, Buffer.alloc(1));
const r = acquireLock(file, "service");
process.stdout.write(JSON.stringify({ pid: process.pid, ok: r.ok, holder: r.holder?.pid ?? null }) + "\\n");
process.stdin.resume();
`;
const RACE_TAKEOVER_CHILD = `
import { readSync, readFileSync } from "node:fs";
const { takeOverLock } = await import(process.argv[1]);
const file = process.argv[2], raw = readFileSync(file, "utf8");
process.stdout.write("ready\\n");
readSync(0, Buffer.alloc(1));
const ok = takeOverLock(file, raw, "service");
process.stdout.write(JSON.stringify({ pid: process.pid, ok, holder: null }) + "\\n");
process.stdin.resume();
`;
async function raceRound(scenario, n, rd) {
  const { createHash } = await import("crypto");
  mkdirSync(rd, { recursive: true });
  const file = join(rd, "orchestrate-race.lock");
  const dead = spawnSync(process.execPath, ["-e", "0"]).pid;
  const staleRaw = JSON.stringify({ pid: dead, mode: "service", at: "2026-01-01T00:00:00.000Z" }) + "\n";
  if (scenario === "live") writeFileSync(file, JSON.stringify({ pid: process.pid, mode: "service", at: new Date().toISOString() }) + "\n");
  else if (scenario === "takeover") writeFileSync(file, JSON.stringify({ pid: process.pid, mode: "watch", at: new Date().toISOString(), tick_at: "2026-01-01T00:00:00.000Z" }) + "\n");
  else writeFileSync(file, staleRaw);
  if (scenario === "dead-guard") writeFileSync(`${file}.takeover.${createHash("sha1").update(staleRaw).digest("hex").slice(0, 16)}`, JSON.stringify({ pid: dead, at: "x" }) + "\n");
  const kids = Array.from({ length: n }, () => {
    const p = spawn(process.execPath, ["--input-type=module", "-e", scenario === "takeover" ? RACE_TAKEOVER_CHILD : RACE_CHILD, pathToFileURL(join(ROOT, "runner", "orchestrate.mjs")).href, file], { stdio: ["pipe", "pipe", "pipe"] });
    const k = { p, buf: "", err: "" };
    k.ready = new Promise(res => { k.onReady = res; });
    k.done = new Promise(res => { k.onDone = res; });
    p.stdout.on("data", d => { k.buf += d; if (/ready\n/.test(k.buf)) k.onReady(); if (/\{.*\}\n/.test(k.buf)) k.onDone(); });
    p.stderr.on("data", d => { k.err += d; });
    p.on("exit", () => { k.onReady(); k.onDone(); });
    return k;
  });
  try {
    await Promise.all(kids.map(k => k.ready));
    for (const k of kids) k.p.stdin.write("g");
    await Promise.all(kids.map(k => k.done));
    const outs = kids.map(k => { const m = /(\{.*\})\n/.exec(k.buf); return m ? JSON.parse(m[1]) : { pid: k.p.pid, error: k.err || k.buf || "no result" }; });
    const lockPid = (() => { try { return JSON.parse(readFileSync(file, "utf8")).pid; } catch { return null; } })();
    const winners = outs.filter(o => o.ok);
    const errors = outs.filter(o => o.error);
    const loserHolders = outs.filter(o => !o.ok && !o.error).map(o => o.holder);
    const leftovers = readdirSync(rd).filter(f => f !== "orchestrate-race.lock");
    return { scenario, winners: winners.length, errors, lockPid, winnerPid: winners[0]?.pid ?? null, loserHolders, leftovers, livePid: process.pid };
  } finally { for (const k of kids) { try { k.p.stdin.end(); k.p.kill("SIGKILL"); } catch {} } }
}
async function lockRace() {
  console.log("\nlock race: concurrent acquirers against one lock (real processes)");
  const N = 8, ROUNDS = 12;
  for (const scenario of ["stale", "dead-guard", "live", "takeover"]) {
    const bad = [];
    for (let i = 0; i < ROUNDS; i++) {
      const r = await raceRound(scenario, N, join(scenarioDir(`race-${scenario}`), `r${i}`));
      const want = scenario === "live" ? 0 : 1;
      const lockOk = scenario === "live" ? r.lockPid === r.livePid : (r.winnerPid !== null && r.lockPid === r.winnerPid);
      const losersOk = scenario === "takeover" || r.loserHolders.every(h => h === r.lockPid);
      if (r.winners !== want || r.errors.length || !lockOk || !losersOk || r.leftovers.length) bad.push({ round: i, ...r });
    }
    const label = { stale: "a stale (dead-pid) lock", "dead-guard": "a stale lock with a dead process's takeover guard on it", takeover: "a live holder's no-progress lock (takeOverLock, every racer read the same content)", live: "a lock held by a live process" }[scenario];
    expect(bad.length === 0, scenario === "live"
      ? `lock race: ${N} acquirers x ${ROUNDS} rounds against ${label}: nobody wins, the lock is untouched, no stray files`
      : `lock race: ${N} acquirers x ${ROUNDS} rounds against ${label}: exactly one winner, the lock names it, losers see it as holder, no stray files`, bad.slice(0, 2));
  }
}

async function main() {
  await startBroker();
  console.log(`scratch broker ${BASE}`);
  admin = new Client({ name: "orch-svc-test", version: "1.0.0" });
  await admin.connect(new StreamableHTTPClientTransport(new URL(`${BASE}/mcp?role=admin`), { requestInit: { headers: { Authorization: `Bearer ${SECRET}` } } }));
  expect(!Object.keys(process.env).some(k => /^(WATCHDOG|BROKER)_/.test(k) || k === "PORT"), "isolation: BROKER_* / WATCHDOG_* / PORT scrubbed from this process");
  expect(!BASE.endsWith(":8080"), `isolation: scratch broker on a free port (${BASE}), not 8080`);
  const broker = await connectBroker({ url: BASE, secret: SECRET });
  expect([...broker.contacted].every(o => o === new URL(BASE).origin), "isolation: the in-process loop client talks to the scratch broker only", [...broker.contacted]);

  await pure(broker);
  await lockRace();
  console.log("\nscenarios S1-S17 (loop processes, run side by side)");
  const results = await Promise.allSettled([s1(), s2(), s3(), s4(), s5(), s6(), s7(), s8(), s9(), s10(), s11(), s12(), s13(), s14(), s15(), s16(), s17()]);
  results.forEach((r, i) => { if (r.status === "rejected") { failed++; process.exitCode = 1; console.error(`  ✗ S${i + 1} threw: ${r.reason?.stack || r.reason}`); } });
  await broker.close();
}

main()
  .catch(e => { failed++; process.exitCode = 1; console.error("FATAL:", e.stack || e.message, "\n", brokerLog.slice(-2000)); })
  .finally(async () => {
    for (const h of handles) { try { if (h.alive()) h.p.kill("SIGKILL"); } catch {} }
    try { await admin?.close(); } catch {}
    try { brokerProc?.kill("SIGTERM"); } catch {}
    console.log(`\n${passed} passed, ${failed} failed`);
    if (!process.env.TEST_KEEP) try { rmSync(dir, { recursive: true, force: true }); } catch {}
    process.exit(failed ? 1 : 0);
  });
