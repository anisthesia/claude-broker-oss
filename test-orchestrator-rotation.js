// Orchestrator context economy (docs/protocol-v3.md "Orchestrator rotation", "Orchestration loop"). No broker:
//   1. post-tool hook: context measured from the transcript tail; silent below the threshold, before the session
//      has acted as an orchestrator (unless --always) and with the threshold at 0; ROTATE NOW on the 1st, 6th …
//      call over it, naming <ns>-orchestrator and the sender; the CLI form prints it and never fails
//   2. session-start hook: injects the newest handoff note from the sender once, not a stale one, not on resume
//   3. installer: idempotent, keeps foreign hooks, --remove leaves only them
//   4. orchestration loop --wake-idle: one wake per idle worker per result while the sprint is open; none when
//      the flag is off, the worker still has open work or a parked task, or the sprint is finished
import { spawnSync } from "child_process";
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from "fs";
import { tmpdir } from "os";
import { dirname, join } from "path";
import { fileURLToPath } from "url";
import Database from "better-sqlite3";
import { postTool, sessionStart, contextFromTail, isOrchestratorCall, isHeadless, HANDOFF_SUBJECT } from "./hooks/orchestrator-rotation.mjs";
import { install } from "./hooks/install-orchestrator-hooks.mjs";
import { planActions, parseArgs } from "./runner/orchestrate.mjs";

const ROOT = dirname(fileURLToPath(import.meta.url));
const dir = mkdtempSync(join(tmpdir(), "orch-rot-"));
process.env.ORCH_ROTATION_STATE_DIR = join(dir, "state");
process.env.CLAUDE_CODE_ENTRYPOINT = "cli";
delete process.env.ORCHESTRATOR_ROTATE_AT_TOKENS;

let passed = 0, failed = 0;
function expect(cond, label, detail) {
  if (cond) { passed++; console.log(`  ✓ ${label}`); return true; }
  failed++; console.error(`  ✗ ${label}`); if (detail !== undefined) console.error(`     detail: ${JSON.stringify(detail).slice(0, 800)}`);
  process.exitCode = 1; return false;
}

const turn = (n) => JSON.stringify({ type: "assistant", message: { id: `m${n}`, usage: { input_tokens: 10, cache_read_input_tokens: n - 30, cache_creation_input_tokens: 20 } } });
function transcript(name, size) {
  const f = join(dir, `${name}.jsonl`);
  writeFileSync(f, ["x".repeat(600 * 1024), turn(1000), JSON.stringify({ type: "user", message: { content: "hi" } }), turn(size), JSON.stringify({ type: "user", message: { content: [{ type: "tool_result" }] } })].join("\n") + "\n");
  return f;
}

console.log("1. post-tool hook");
expect(contextFromTail(`{"cut\n${turn(1000)}\n${turn(2000)}\n`) === 2000, "context = last assistant usage (input + cache read + cache creation)");
expect(isOrchestratorCall("mcp__broker__dispatch_task", {}) && isOrchestratorCall("mcp__broker__send_message", { content: JSON.stringify({ type: "task" }) })
  && !isOrchestratorCall("mcp__broker__send_message", { content: JSON.stringify({ type: "note" }) }) && !isOrchestratorCall("Bash", { command: "ls" }),
  "orchestrator calls: dispatch_task, a task send; not a note send or Bash");
const big = transcript("big", 200000), small = transcript("small", 90000);
const opts = { ns: "zz", as: "orchestrator", at: null };
const call = (sid, tool, input, o = opts, f = big) => postTool({ session_id: sid, transcript_path: f, tool_name: tool, tool_input: input }, o);
expect(call("s1", "Bash", {}) === null, "silent before the session has dispatched");
const first = call("s1", "mcp__broker__dispatch_task", {});
const txt = first?.hookSpecificOutput?.additionalContext || "";
expect(first?.hookSpecificOutput?.hookEventName === "PostToolUse" && /ROTATE NOW \(orchestrator\): context 200000 >= 150000/.test(txt)
  && txt.includes('channel="zz-orchestrator"') && txt.includes('sender="orchestrator"') && txt.includes(HANDOFF_SUBJECT) && txt.includes("/clear"),
  "first call over 150k after a dispatch: ROTATE NOW naming the channel, sender, subject and /clear", txt);
const outs = [2, 3, 4, 5, 6].map(() => call("s1", "Bash", {}));
expect(outs.slice(0, 4).every(o => o === null) && outs[4] !== null, "throttled: next instruction on the 6th call over the threshold");
expect(call("s2", "Bash", {}, { ...opts, always: true }) !== null, "--always: no dispatch needed");
expect(call("s3", "mcp__broker__dispatch_task", {}, opts, small) === null, "silent below the threshold");
expect(call("s4", "mcp__broker__dispatch_task", {}, { ...opts, at: 0 }) === null, "threshold 0 = off");
process.env.ORCHESTRATOR_ROTATE_AT_TOKENS = "80000";
expect(call("s5", "mcp__broker__dispatch_task", {}, opts, small) !== null, "ORCHESTRATOR_ROTATE_AT_TOKENS lowers the threshold");
delete process.env.ORCHESTRATOR_ROTATE_AT_TOKENS;
expect(postTool({ session_id: "h1", transcript_path: big, tool_name: "mcp__broker__dispatch_task" }, opts, { CLAUDE_CODE_ENTRYPOINT: "sdk-cli" }) === null,
  "headless session (CLAUDE_CODE_ENTRYPOINT=sdk-cli): silent");
const sdkTail = transcript("sdk", 200000);
writeFileSync(sdkTail, readFileSync(sdkTail, "utf8") + JSON.stringify({ type: "user", entrypoint: "sdk-cli", message: { content: "x" } }) + "\n");
expect(postTool({ session_id: "h2", transcript_path: sdkTail, tool_name: "mcp__broker__dispatch_task" }, opts, {}) === null,
  "headless session by transcript entrypoint sdk-cli: silent");
expect(call("h3", "mcp__broker__dispatch_task", {}, opts) !== null && isHeadless({ CLAUDE_CODE_ENTRYPOINT: "cli" }, '"entrypoint":"sdk-cli"\n"entrypoint":"cli"') === false,
  "interactive (entrypoint cli, latest wins) still rotates");
const node = process.execPath, HOOK = join(ROOT, "hooks", "orchestrator-rotation.mjs");
const env = { ...process.env, CLAUDE_CODE_ENTRYPOINT: "cli", ORCH_ROTATION_STATE_DIR: join(dir, "state-cli") };
let r = spawnSync(node, [HOOK, "post-tool", "--ns", "zz", "--always"], { input: JSON.stringify({ session_id: "cli", transcript_path: big, tool_name: "Read" }), env, encoding: "utf8" });
expect(r.status === 0 && JSON.parse(r.stdout).hookSpecificOutput.additionalContext.startsWith("ROTATE NOW"), "CLI: prints the hook JSON, exit 0", r);
r = spawnSync(node, [HOOK, "post-tool", "--ns", "zz", "--always"], { input: "not json", env, encoding: "utf8" });
expect(r.status === 0 && r.stdout === "", "CLI: bad input = no output, exit 0", r);
r = spawnSync(node, [HOOK, "post-tool", "--ns", "zz", "--always"], { input: JSON.stringify({ session_id: "gone", transcript_path: join(dir, "missing.jsonl") }), env, encoding: "utf8" });
expect(r.status === 0 && r.stdout === "", "CLI: missing transcript = no output, exit 0", r);

console.log("2. session-start hook");
const dbPath = join(dir, "broker.db");
const db = new Database(dbPath);
db.exec("CREATE TABLE messages (id INTEGER PRIMARY KEY AUTOINCREMENT, channel TEXT NOT NULL, sender TEXT NOT NULL, content TEXT NOT NULL, created_at INTEGER NOT NULL)");
const ins = db.prepare("INSERT INTO messages (channel, sender, content, created_at) VALUES (?, ?, ?, ?)");
const note = (body, extra = {}) => JSON.stringify({ type: "note", task_id: "zz-orchestrator-handoff", from: "orchestrator", to: "orchestrator", subject: HANDOFF_SUBJECT, body, ...extra });
const now = Date.now();
ins.run("zz-orchestrator", "orchestrator", note("OLD handoff"), now - 100 * 3600_000);
ins.run("zz-orchestrator", "orchestrator", note("NEW handoff: core on zz-x"), now - 60_000);
ins.run("zz-orchestrator", "core", note("forged by a worker"), now - 1000);
ins.run("zz-orchestrator", "orchestrator", JSON.stringify({ type: "note", subject: "something else", body: "orchestrator handoff mentioned" }), now - 500);
ins.run("yy-orchestrator", "orchestrator", note("stale only"), now - 100 * 3600_000);
db.close();
const sopts = { ns: "zz", as: "orchestrator", db: dbPath, maxAgeH: 72 };
const ss = await sessionStart({ source: "clear" }, sopts, now);
const sctx = ss?.hookSpecificOutput?.additionalContext || "";
expect(ss?.hookSpecificOutput?.hookEventName === "SessionStart" && sctx.includes("NEW handoff: core on zz-x") && !sctx.includes("forged") && sctx.includes("get_task_ledger"),
  "injects the newest handoff from the orchestrator sender (a worker's note and other subjects ignored)", sctx);
expect(await sessionStart({ source: "startup" }, sopts, now) === null, "the same handoff is injected only once");
expect(await sessionStart({ source: "startup" }, { ...sopts, ns: "yy" }, now) === null, "a handoff older than --max-age-h is not injected");
expect(await sessionStart({ source: "clear" }, { ...sopts, ns: "zz" }, now + 1, { CLAUDE_CODE_ENTRYPOINT: "sdk-cli" }) === null, "headless session start: nothing injected");
expect(await sessionStart({ source: "resume" }, { ...sopts, ns: "yy", maxAgeH: 1000 }, now) === null, "resume is not a fresh session: nothing injected");
r = spawnSync(node, [HOOK, "session-start", "--ns", "zz", "--db", join(dir, "nope.db")], { input: "{}", env, encoding: "utf8" });
expect(r.status === 0 && r.stdout === "", "CLI: missing DB = no output, exit 0", r);

console.log("3. installer");
const foreign = { matcher: "Bash", hooks: [{ type: "command", command: "jq . guard" }] };
let s = install({ permissions: { allow: ["x"] }, hooks: { PreToolUse: [foreign], PostToolUse: [foreign] } }, { ns: "zz", always: true, node: "/n/node" });
s = install(s, { ns: "zz", always: true, node: "/n/node" });
const ours = (ev) => (s.hooks[ev] || []).filter(e => e.hooks.some(h => h.command.includes("orchestrator-rotation.mjs")));
expect(ours("PostToolUse").length === 1 && ours("SessionStart").length === 1 && s.hooks.PostToolUse.includes(foreign) && s.hooks.PreToolUse[0] === foreign && s.permissions.allow[0] === "x",
  "idempotent; foreign hooks and permissions kept", s);
expect(/^"\/n\/node" ".*orchestrator-rotation\.mjs" post-tool --ns zz --always$/.test(ours("PostToolUse")[0].hooks[0].command) && ours("SessionStart")[0].matcher === "startup|clear",
  "commands: absolute node + hook, post-tool --always, session-start on startup|clear", ours("PostToolUse")[0]);
s = install(s, { remove: true });
expect(!s.hooks.SessionStart && s.hooks.PostToolUse.length === 1 && s.hooks.PostToolUse[0] === foreign, "--remove leaves only foreign hooks", s);

console.log("4. orchestration loop --wake-idle");
const cfg = { ...parseArgs(["--ns", "zz", "--wake-idle"]), startCooldownMs: 0, maxStartsPerHour: 3 };
expect(cfg.wakeIdle === true && parseArgs(["--ns", "zz"]).wakeIdle === false, "--wake-idle parsed, off by default");
const row = (task_id, worker, state, dispatch_id, result_id = null, summary = null) => ({ task_id, worker, state, dispatch_id, result_id, summary });
const snap = (tasks) => ({ now: Date.now(), ledger: { tasks }, questions: [], workers: [], held: [] });
const st = () => ({ surfaced: [], released: [], result_baseline: 100, sprint_marker: 0 });
const idle = (p) => p.actions.filter(a => a.kind === "wake" && a.wake.wake === "worker-idle").map(a => a.key);
const open = [row("zz-a1", "a", "done", 110, 120, "PASS — a1"), row("zz-a2", "a", "done", 111, 125, "PASS — a2"), row("zz-b1", "b", "in-progress", 112)];
expect(idle(planActions(snap(open), st(), cfg)).join() === "idle:a:125", "a finished both tasks while b works: one wake keyed on a's latest result");
expect(idle(planActions(snap(open), { ...st(), surfaced: ["idle:a:125"] }, cfg)).length === 0, "surfaced once");
expect(idle(planActions(snap(open), st(), { ...cfg, wakeIdle: false })).length === 0, "flag off: no idle wake (a PASS never wakes)");
expect(idle(planActions(snap([row("zz-a1", "a", "done", 110, 120, "PASS"), row("zz-a3", "a", "pending", 113), ...open.slice(2)]), st(), cfg)).length === 0, "a still has a pending task: no wake");
expect(idle(planActions(snap([row("zz-a1", "a", "done", 110, 90, "PASS"), ...open.slice(2)]), st(), cfg)).length === 0, "result before the baseline: no wake");
expect(idle(planActions(snap(open.slice(0, 2)), st(), cfg)).length === 0, "whole sprint finished: ready-for-review covers it, no idle wake");
const parked = { ...st(), held: { "zz-a9": { held_id: 5, sender: "orchestrator", from: "orchestrator", inbox: null, task: { task_id: "zz-a9", from: "orchestrator", to: "a", depends_on: ["zz-b1"] } } } };
expect(idle(planActions({ ...snap(open), workers: [{ name: "zz-a", ns: "zz", running: true, args: ["--inbox-channel", "zz-a"] }] }, parked, { ...cfg, sender: "orchestrator" })).length === 0, "a has a parked task waiting on b: no wake");

rmSync(dir, { recursive: true, force: true });
console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
