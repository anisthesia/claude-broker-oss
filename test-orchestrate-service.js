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
//   plus the lock race (8 real processes x 12 rounds per scenario: stale / dead-guard / live holder, core e8bd6c3), and pure checks of notifyEnv / planActions / answerEnvelope / parseArgs / the lock helpers / notify retries.
import { spawn, spawnSync } from "child_process";
import { mkdtempSync, writeFileSync, readFileSync, existsSync, statSync, chmodSync, rmSync, readdirSync, mkdirSync } from "fs";
import { startScratchBroker } from "./test-lib-broker.js";
import "./test-lib/hermetic.js";
import { tmpdir } from "os";
import { dirname, join } from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import {
  connectBroker, initState, tick, setLogger, planActions, parseArgs, answerEnvelope, notifyEnv, NOTIFY_ATTEMPTS,
  lockPathFor, preemptPathFor, acquireLock, releaseLock, preemptActive, optedIn, LOOP_SENDER,
} from "./runner/orchestrate.mjs";

const ROOT = dirname(fileURLToPath(import.meta.url));
const TAG = Date.now().toString(36);
const SECRET = `orch-svc-${process.pid}-${TAG}`;
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const NS = Object.fromEntries(["a", "b", "c", "d", "e", "f", "g"].map(k => [k, `os${TAG}${k}`]));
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
function spawnLoop(args, extra = {}) {
  const p = spawn(process.execPath, [join(ROOT, "runner", "orchestrate.mjs"), ...args], { env: cleanEnv(envFor(extra)), cwd: ROOT, stdio: ["ignore", "pipe", "pipe"] });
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
    && /not installed/.test(plist.stderr) && /SuccessfulExit/.test(plist.stdout), "S5: orchestrator-service.sh plist prints a launchd plist for the ns and says it is not installed", plist);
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
async function raceRound(scenario, n, rd) {
  const { createHash } = await import("crypto");
  mkdirSync(rd, { recursive: true });
  const file = join(rd, "orchestrate-race.lock");
  const dead = spawnSync(process.execPath, ["-e", "0"]).pid;
  const staleRaw = JSON.stringify({ pid: dead, mode: "service", at: "2026-01-01T00:00:00.000Z" }) + "\n";
  if (scenario === "live") writeFileSync(file, JSON.stringify({ pid: process.pid, mode: "service", at: new Date().toISOString() }) + "\n");
  else writeFileSync(file, staleRaw);
  if (scenario === "dead-guard") writeFileSync(`${file}.takeover.${createHash("sha1").update(staleRaw).digest("hex").slice(0, 16)}`, JSON.stringify({ pid: dead, at: "x" }) + "\n");
  const kids = Array.from({ length: n }, () => {
    const p = spawn(process.execPath, ["--input-type=module", "-e", RACE_CHILD, pathToFileURL(join(ROOT, "runner", "orchestrate.mjs")).href, file], { stdio: ["pipe", "pipe", "pipe"] });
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
  for (const scenario of ["stale", "dead-guard", "live"]) {
    const bad = [];
    for (let i = 0; i < ROUNDS; i++) {
      const r = await raceRound(scenario, N, join(scenarioDir(`race-${scenario}`), `r${i}`));
      const want = scenario === "live" ? 0 : 1;
      const lockOk = scenario === "live" ? r.lockPid === r.livePid : (r.winnerPid !== null && r.lockPid === r.winnerPid);
      const losersOk = r.loserHolders.every(h => h === r.lockPid);
      if (r.winners !== want || r.errors.length || !lockOk || !losersOk || r.leftovers.length) bad.push({ round: i, ...r });
    }
    const label = { stale: "a stale (dead-pid) lock", "dead-guard": "a stale lock with a dead process's takeover guard on it", live: "a lock held by a live process" }[scenario];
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
  console.log("\nscenarios S1-S7 (loop processes, run side by side)");
  const results = await Promise.allSettled([s1(), s2(), s3(), s4(), s5(), s6(), s7()]);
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
