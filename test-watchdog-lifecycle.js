// Watchdog session lifecycle, cost booking and relaunch caps (core 67fe0ce, dd43cd7, abd6f6e), driven
// through the real watchdog.sh against a stub `claude` and a throwaway broker (run-tests.js starts one):
//   [1] cost of a session with no result event: a timeout and a crash each book a usage row with
//       cost_usd null, cost_estimated_usd > 0 (stream usage x rates), cost_estimate and an end_reason;
//       USAGE_PRICES_FILE changes the estimate; a session WITH a result event keeps cost_usd and gets no estimate
//   [2] relaunch cap (WATCHDOG_RELAUNCH_CAP, default 3): the third consecutive no-progress crash posts exactly
//       one type:question (reason relaunch-cap) to the orchestrator inbox and nothing is launched again until
//       new inbox work; a watchdog fallback handoff counts as no progress; a session that posted a result
//       resets the streak
//   [2b] transient model-API failures: 403 Cloudflare / API Error 500 exits are booked 'transient' (no relaunch
//       streak, no fallback handoff, backoff); WATCHDOG_TRANSIENT_CAP stops with one provider-outage question;
//       session_scan books only the terminal error (a recovered api_retry 5xx + a real crash is a crash) and never
//       a 401 / expired OAuth token — both reach the relaunch cap at 3; TRANSIENT_RE carries the bare-5xx alternative
//   [3] done-idle (WATCHDOG_DONE_GRACE_S): case A a finished session is ended after the grace, as a clean exit,
//       no fallback handoff, no relaunch; case B a second pending task keeps it running; case C a
//       FORCE_START survives all slots being busy and launches once a slot frees
//   [4] headless orchestrator idle end (core 2b88455; WATCHDOG_ORCH_IDLE_S / WATCHDOG_ORCH_IDLE_END_S): see testOrchIdle
//   [5] worker key != inbox suffix (core c633e51): dir code-reviewer on <ns>-reviewer, no role URL — done-idle and the
//       follow-up query the ledger by every name the worker has, so two tasks in one batch are not ended after the first
//       result and a silent exit with a task open relaunches; [6] a get_task_ledger failure (HTTP 500, isError) never
//       ends a session done-idle; [7] an orchestrator streaming one long message (deltas) is not ended mid-generation,
//       and WATCHDOG_STREAM_JSON=0 turns the orchestrator idle end off
// The watchdog under test is a COPY of watchdog.sh with its slot directory and idle delay rewritten, so a
// run never touches the live /tmp/watchdog-concurrent semaphore; usage rows go to a private dir (never the
// production ledger). Needs no network and no claude binary.

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { spawn, spawnSync } from "child_process";
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, readdirSync, chmodSync, existsSync, rmSync, symlinkSync } from "fs";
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

async function connect(name) {
  const transport = new StreamableHTTPClientTransport(new URL(BROKER_URL), {
    requestInit: SECRET ? { headers: { Authorization: `Bearer ${SECRET}` } } : {},
  });
  const client = new Client({ name, version: "1.0.0" });
  await client.connect(transport);
  return client;
}

// ─── the watchdog copy ─────────────────────────────────────────────────────────

const SCRATCH = mkdtempSync(join(tmpdir(), "wdlc-"));
const SLOTS   = join(SCRATCH, "slots");
const WD_BIN  = join(SCRATCH, "wd", "watchdog.sh");
function prepareWatchdogCopy() {
  mkdirSync(join(SCRATCH, "wd"), { recursive: true });
  let src = readFileSync(join(ROOT, "watchdog.sh"), "utf8");
  const before = src;
  // usage-ledger.mjs only runs its CLI when argv[1] is its real path, so it is addressed directly, not through the runner/ symlink.
  src = src.replace('_CONCURRENT_DIR="/tmp/watchdog-concurrent"', `_CONCURRENT_DIR="${SLOTS}"`).replace(/^DELAY_IDLE=10;/m, "DELAY_IDLE=2;")
    .replace(/^USAGE_LEDGER=.*$/m, `USAGE_LEDGER="${join(ROOT, "runner", "usage-ledger.mjs")}"`);
  if (src === before || !src.includes(SLOTS) || !/^DELAY_IDLE=2;/m.test(src) || !src.includes(join(ROOT, "runner", "usage-ledger.mjs"))) throw new Error("watchdog.sh: slot dir / DELAY_IDLE / USAGE_LEDGER lines moved — update prepareWatchdogCopy()");
  writeFileSync(WD_BIN, src); chmodSync(WD_BIN, 0o755);
  for (const n of ["runner", "hooks", "schemas", "lib", "node_modules", "verify-result.mjs"]) if (existsSync(join(ROOT, n))) symlinkSync(join(ROOT, n), join(SCRATCH, "wd", n));
}

// A stand-in for the claude CLI. Each launch takes the next action from FAKE_PLAN (comma-separated, last repeats):
//   fail            exit 3 at once                         failresult   post a PASS result for FAKE_TASK, then exit 3
//   cfail           the dx 403 Cloudflare auth error on stderr, exit 1   xfail  an is_error result "API Error: 500 … api_error", exit 1
//   afail           an expired-OAuth 401 'Failed to authenticate. API Error' on stderr, exit 1 (permanent, not transient)
//   rfail           an api_retry 503 the session recovers from (a streamed assistant turn follows), then a crash on stderr, exit 1
//   resultsleep:<s> post a PASS result, sleep <s> seconds  progress:<s> post an in-progress status, sleep
//   usagefail       one streamed assistant message (usage below, no result event), exit 3
//   usagehang:<s>   the same message, then sleep <s> seconds (ended by MAX_SESSION_SECONDS)
//   usageresult     the same message plus a result event billing $0.05, exit 0
//   idle:<s>        one stream line, then a quiet stream for <s> seconds (an orchestrator that ended its turn)
//   watcher:<s>     an open Bash tool call running orchestrator-watch.sh (waiting, not working), quiet for <s> seconds
//   waitfor:<s>     an open mcp__broker__wait_for_messages call, quiet for <s> seconds
//   tool:<s>        an open Bash tool call 'node run-tests.js' (a foreground job: working), quiet for <s> seconds
//   progressexit   post an in-progress status for FAKE_TASK, exit 0 (a silent exit with the task still open)
//   tworesults:<s> post a PASS result for FAKE_TASK, wait for the file $FAKE_DIR/go2, post one for FAKE_TASK2, sleep <s>
//   gen:<s>        an orchestrator generating one long message for <s> seconds: with --include-partial-messages in argv one
//                  stream_event delta per second (like the real CLI), without it nothing until the message is done; then
//                  $FAKE_DIR/gen-done is written and the session sleeps
// Results and statuses are posted as $FAKE_SENDER (default backend); every launch's argv is appended to $FAKE_DIR/argv.
// The streamed message: model claude-test-model, input 1,000,000 and output 500,000 tokens.
function writeFakeClaude(dir) {
  const bin = join(dir, "fake-claude");
  writeFileSync(bin, `#!/usr/bin/env bash
if [[ "\${1:-}" == "--help" ]]; then echo "  --strict-mcp-config   Only use MCP servers from --mcp-config"; exit 0; fi
n=$(( $(cat "$FAKE_DIR/count" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$FAKE_DIR/count"
IFS=, read -ra plan <<< "$FAKE_PLAN"
idx=$(( n - 1 )); [[ $idx -ge \${#plan[@]} ]] && idx=$(( \${#plan[@]} - 1 ))
act="\${plan[$idx]}"
echo "launch $n $act" >> "$FAKE_DIR/launches"
echo "$*" >> "$FAKE_DIR/argv"
snd="\${FAKE_SENDER:-backend}"
post() { node -e 'fetch(process.env.BROKER_URL+"/messages",{method:"POST",headers:{"content-type":"application/json",authorization:"Bearer "+process.env.BROKER_SECRET},body:JSON.stringify({channel:process.argv[1],sender:process.argv[3],content:process.argv[2]})})' "$1" "$2" "$snd"; }
res() { post "$FAKE_STATUS" "{\\"type\\":\\"result\\",\\"task_id\\":\\"\${1:-$FAKE_TASK}\\",\\"from\\":\\"$snd\\",\\"to\\":\\"orchestrator\\",\\"subject\\":\\"fake\\",\\"summary\\":\\"PASS — fake\\"}"; }
usage() { echo "{\\"type\\":\\"assistant\\",\\"session_id\\":\\"sess-$n\\",\\"message\\":{\\"id\\":\\"msg_$n\\",\\"model\\":\\"claude-test-model\\",\\"usage\\":{\\"input_tokens\\":1000000,\\"output_tokens\\":500000,\\"cache_read_input_tokens\\":0,\\"cache_creation_input_tokens\\":0}}}"; }
case "$act" in
  fail) exit 3 ;;
  failresult) res; exit 3 ;;
  cfail) echo 'Failed to authenticate. API Error: 403 Attention Required! | Cloudflare' >&2; exit 1 ;;
  xfail) echo '{"type":"result","subtype":"success","is_error":true,"session_id":"sess-x","result":"API Error: 500 {\\"type\\":\\"error\\",\\"error\\":{\\"type\\":\\"api_error\\",\\"message\\":\\"Internal server error\\"}}"}'; exit 1 ;;
  afail) echo 'Failed to authenticate. API Error: 401 {"type":"error","error":{"type":"authentication_error","message":"OAuth token has expired."}}' >&2; exit 1 ;;
  rfail) echo '{"type":"system","subtype":"api_retry","error_status":503,"session_id":"sess-rf"}'; usage; echo 'tool process crashed' >&2; exit 1 ;;
  resultsleep:*) res; exec sleep "\${act#*:}" ;;
  progress:*) post "$FAKE_STATUS" "{\\"type\\":\\"status\\",\\"task_id\\":\\"$FAKE_TASK\\",\\"from\\":\\"$snd\\",\\"to\\":\\"orchestrator\\",\\"subject\\":\\"working\\",\\"body\\":\\"going\\"}"; exec sleep "\${act#*:}" ;;
  progressexit) post "$FAKE_STATUS" "{\\"type\\":\\"status\\",\\"task_id\\":\\"$FAKE_TASK\\",\\"from\\":\\"$snd\\",\\"to\\":\\"orchestrator\\",\\"subject\\":\\"working\\",\\"body\\":\\"going\\"}"; exit 0 ;;
  tworesults:*) res; while [[ ! -f "$FAKE_DIR/go2" ]]; do sleep 0.2; done; res "$FAKE_TASK2"; exec sleep "\${act#*:}" ;;
  gen:*) echo '{"type":"system","subtype":"init","session_id":"sess-gen"}'
    if [[ " $* " == *" --include-partial-messages "* ]]; then
      for (( i = 0; i < \${act#*:}; i++ )); do echo '{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"x"}}}'; sleep 1; done
    else sleep "\${act#*:}"; fi
    echo '{"type":"assistant","message":{"id":"msg_g","content":[{"type":"text","text":"done"}]}}'; : > "$FAKE_DIR/gen-done"; exec sleep 60 ;;
  usagefail) usage; exit 3 ;;
  usagehang:*) usage; exec sleep "\${act#*:}" ;;
  idle:*) echo '{"type":"system","subtype":"init","session_id":"sess-idle"}'; exec sleep "\${act#*:}" ;;
  watcher:*) echo '{"type":"assistant","message":{"id":"msg_w","content":[{"type":"tool_use","id":"tu_w","name":"Bash","input":{"command":"runner/orchestrator-watch.sh cb"}}]}}'; exec sleep "\${act#*:}" ;;
  waitfor:*) echo '{"type":"assistant","message":{"id":"msg_f","content":[{"type":"tool_use","id":"tu_f","name":"mcp__broker__wait_for_messages","input":{"channel":"x"}}]}}'; exec sleep "\${act#*:}" ;;
  tool:*) echo '{"type":"assistant","message":{"id":"msg_t","content":[{"type":"tool_use","id":"tu_t","name":"Bash","input":{"command":"node run-tests.js"}}]}}'; exec sleep "\${act#*:}" ;;
  usageresult) usage; echo '{"type":"result","subtype":"success","is_error":false,"session_id":"sess-r","total_cost_usd":0.05,"num_turns":1,"duration_ms":10,"usage":{"input_tokens":1000000,"output_tokens":500000,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}'; exit 0 ;;
esac
exit 0
`);
  chmodSync(bin, 0o755);
  return bin;
}

function freshDir({ git = false, dirty = false } = {}) {
  const dir = mkdtempSync(join(SCRATCH, "w-"));
  writeFileSync(join(dir, "CLAUDE.md"), "# fake role\n");
  writeFakeClaude(dir);
  if (git) {
    writeFileSync(join(dir, ".gitignore"), "count\nlaunches\nfake-claude\nusage/\nprices*.json\n");
    const g = (...a) => spawnSync("git", ["-C", dir, "-c", "user.email=t@t", "-c", "user.name=t", ...a], { encoding: "utf8" });
    g("init", "-q", "-b", "wip-branch"); g("add", "-A"); g("commit", "-q", "-m", "base");
    if (dirty) { writeFileSync(join(dir, "half-done.js"), "// wip\n"); writeFileSync(join(dir, "CLAUDE.md"), "# fake role\nedited\n"); }
  }
  return dir;
}

function startWatchdog({ ns, dir, plan, env = {}, task = "", args = [], name = "backend", inbox = name }) {
  // An operator / watchdog-launched shell exports WATCHDOG_* (namespace, ledger dir ...): never let those steer the copy.
  const base = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(WATCHDOG_|FOLLOWUP_|ORCHESTRATOR_|VERIFIER_|ROTATE_|MAX_SESSION|MAX_CONCURRENT|NET_BACKOFF)/.test(k) && !["RUNNER_USAGE_DIR", "USAGE_PRICES_FILE", "PORT", "DB_PATH", "ADMIN_SECRET"].includes(k)));
  const p = spawn("bash", [WD_BIN, name, "--work-dir", dir, "--inbox-channel", `${ns}-${inbox}`, ...args], {
    env: {
      ...base, BROKER_URL: BASE_URL, BROKER_SECRET: SECRET, CLAUDE_BIN: join(dir, "fake-claude"),
      FAKE_DIR: dir, FAKE_PLAN: plan, FAKE_STATUS: `${ns}-status`, FAKE_TASK: task,
      RUNNER_USAGE_DIR: join(dir, "usage"), WATCHDOG_USAGE_DIR: "", USAGE_PRICES_FILE: "",
      WATCHDOG_JITTER_MAX: "0", WATCHDOG_HEARTBEAT_INTERVAL: "1", WATCHDOG_MCP: "0",
      WATCHDOG_DELAY_CRASH: "1", WATCHDOG_DONE_GRACE_S: "0", ROTATE_AT_TOKENS: "0", ...env,
    },
  });
  let out = "";
  p.stdout.on("data", d => { out += d; }); p.stderr.on("data", d => { out += d; });
  let exited = false; p.on("exit", () => { exited = true; });
  const waitFor = async (re, ms = 30_000) => {
    const until = Date.now() + ms;
    while (Date.now() < until) { if (re.test(out)) return true; if (exited) return re.test(out); await sleep(150); }
    return re.test(out);
  };
  const stop = async () => {
    if (!exited) { p.kill("SIGTERM"); const until = Date.now() + 8000; while (!exited && Date.now() < until) await sleep(100); if (!exited) p.kill("SIGKILL"); }
  };
  return { log: () => out, waitFor, stop };
}

const launches = (dir) => existsSync(join(dir, "launches")) ? readFileSync(join(dir, "launches"), "utf8").trim().split("\n").filter(Boolean) : [];
const usageRows = (dir) => { const d = join(dir, "usage"); return existsSync(d) ? readdirSync(d).flatMap(f => readFileSync(join(d, f), "utf8").split("\n").filter(Boolean).map(l => JSON.parse(l))) : []; };
const waitRows = async (dir, n, ms = 20_000) => { const until = Date.now() + ms; while (Date.now() < until && usageRows(dir).length < n) await sleep(200); return usageRows(dir); };

async function post(client, channel, sender, obj) {
  const r = await client.callTool({ name: "send_message", arguments: { channel, sender, content: JSON.stringify(obj) } });
  return parseInt((r.content?.[0]?.text.match(/Sent #(\d+)/) || [])[1] || "0", 10);
}
const dispatch = (client, ns, taskId, to = "backend") => post(client, `${ns}-${to}`, "orchestrator", { type: "task", task_id: taskId, from: "orchestrator", to, subject: "fake task" });
const hasResult = async (client, ns, taskId) => (await channelMsgs(client, `${ns}-status`)).some(m => m.type === "result" && m.task_id === taskId);
const until = async (fn, ms = 20_000) => { const end = Date.now() + ms; while (Date.now() < end) { if (await fn()) return true; await sleep(150); } return !!(await fn()); };
const parse = (text) => text.split("\n").filter(l => l.startsWith("[#")).map(l => { try { return JSON.parse(l.slice(l.indexOf("{"))); } catch { return null; } }).filter(Boolean);
const channelMsgs = async (client, channel) => parse((await client.callTool({ name: "read_messages", arguments: { channel, since_id: 0, limit: 200 } })).content?.[0]?.text || "");
const questions = async (client, ns) => (await channelMsgs(client, `${ns}-orchestrator`)).filter(m => m.type === "question");
const cleanup = (...ps) => { for (const p of ps) rmSync(p, { recursive: true, force: true }); };

// ─── 1. cost of sessions without a result event ───────────────────────────────

async function testCost(client) {
  console.log("\n[1] timed-out / crashed sessions are booked with an estimate, cost_usd stays null");
  const ns = `wc${TAG}`;

  const dirT = freshDir(); const pricesT = join(dirT, "prices.json");
  writeFileSync(pricesT, JSON.stringify({ "claude-test-model": { input: 1, output: 2, cache_read: 0, cache_create: 0 } }));
  await dispatch(client, ns, `${ns}-t1`);
  const wT = startWatchdog({ ns, dir: dirT, plan: "usagehang:60", task: `${ns}-t1`, env: { MAX_SESSION_SECONDS: "3", USAGE_PRICES_FILE: pricesT, WATCHDOG_RELAUNCH_CAP: "0" } });
  try {
    expect(await wT.waitFor(/max-session reached — terminating/, 20_000), "timeout: the session is terminated at MAX_SESSION_SECONDS", wT.log());
    const rows = await waitRows(dirT, 1);
    const r = rows[0] || {};
    expect(rows.length >= 1 && r.cost_usd === null, "timeout: a usage row exists with cost_usd null", rows.length ? r : wT.log().slice(-1500));
    expect(r.cost_estimated_usd === 2, "timeout: cost_estimated_usd = 1M input x $1 + 0.5M output x $2 = 2 (> 0)", r.cost_estimated_usd);
    expect(r.end_reason === "timeout", "timeout: end_reason 'timeout'", r.end_reason);
    expect(r.cost_estimate?.messages === 1 && r.cost_estimate?.lower_bound === true && /file:/.test(r.cost_estimate?.prices || ""), "timeout: cost_estimate {messages: 1, lower_bound, prices from the file}", r.cost_estimate);
    expect(r.input_tokens === 1_000_000 && r.output_tokens === 500_000, "timeout: token counts come from the stream", r);
  } finally { await wT.stop(); }

  const dirC = freshDir(); const pricesC = join(dirC, "prices.json");
  writeFileSync(pricesC, JSON.stringify({ "claude-test-model": { input: 1, output: 2, cache_read: 0, cache_create: 0 } }));
  const wC = startWatchdog({ ns, dir: dirC, plan: "usagefail", task: `${ns}-t1`, env: { USAGE_PRICES_FILE: pricesC, WATCHDOG_RELAUNCH_CAP: "0" } });
  try {
    const rows = await waitRows(dirC, 1);
    const r = rows[0] || {};
    expect(r.cost_usd === null && r.cost_estimated_usd === 2 && r.end_reason === "crash", "crash: cost_usd null, cost_estimated_usd 2, end_reason 'crash'", r);
  } finally { await wC.stop(); }

  // USAGE_PRICES_FILE decides the estimate: doubled rates, doubled estimate; no rates, no estimate (never guessed).
  const dirP = freshDir(); const pricesP = join(dirP, "prices.json");
  writeFileSync(pricesP, JSON.stringify({ "claude-test-model": { input: 2, output: 4, cache_read: 0, cache_create: 0 } }));
  const wP = startWatchdog({ ns, dir: dirP, plan: "usagefail", task: `${ns}-t1`, env: { USAGE_PRICES_FILE: pricesP, WATCHDOG_RELAUNCH_CAP: "0" } });
  try {
    const r = (await waitRows(dirP, 1))[0] || {};
    expect(r.cost_estimated_usd === 4, "USAGE_PRICES_FILE with doubled rates: the estimate doubles (4)", r.cost_estimated_usd);
  } finally { await wP.stop(); }
  const dirN = freshDir();
  const wN = startWatchdog({ ns, dir: dirN, plan: "usagefail", task: `${ns}-t1`, env: { WATCHDOG_RELAUNCH_CAP: "0" } });
  try {
    const r = (await waitRows(dirN, 1))[0] || {};
    expect(r.cost_usd === null && r.cost_estimated_usd === null && r.cost_estimate?.unpriced_models?.includes("claude-test-model"), "no rates for the model (no file, nothing to calibrate from): no estimate, model listed as unpriced", r);
  } finally { await wN.stop(); }

  // A session that reports its own cost is untouched: cost_usd stays, no estimate fields.
  const dirR = freshDir();
  await dispatch(client, `${ns}r`, `${ns}r-t1`);
  const wR = startWatchdog({ ns: `${ns}r`, dir: dirR, plan: "usageresult", task: `${ns}r-t1`, env: { WATCHDOG_RELAUNCH_CAP: "0" } });
  try {
    const r = (await waitRows(dirR, 1))[0] || {};
    expect(r.cost_usd === 0.05 && !("cost_estimated_usd" in r) && !("end_reason" in r), "a session with a result event keeps cost_usd (0.05) and gets no estimate / end_reason", r);
  } finally { await wR.stop(); cleanup(dirT, dirC, dirP, dirN, dirR); }
}

// ─── 2. relaunch cap ───────────────────────────────────────────────────────────

async function testRelaunchCap(client) {
  console.log("\n[2] relaunch cap: 3 consecutive no-progress crashes → one question, then idle until new inbox work");
  const ns = `wk${TAG}`, dir = freshDir(), task = `${ns}-t1`;
  await dispatch(client, ns, task);
  const w = startWatchdog({ ns, dir, plan: "fail", task });
  try {
    expect(await w.waitFor(/relaunch cap reached \(3 in a row: crash,crash,crash\)/, 40_000), "the third crash reaches the cap (default 3)", w.log());
    const qs = await questions(client, ns);
    expect(qs.length === 1, "exactly one question on <ns>-orchestrator", qs.length);
    const q = qs[0] || {};
    expect(q.body?.reason === "relaunch-cap" && q.body?.count === 3 && q.to === "orchestrator" && q.task_id === task && q.body?.source === "watchdog"
      && q.body?.expected_reply_channel === `${ns}-backend` && JSON.stringify(q.body?.exit_codes) === "[3,3,3]",
      "question: reason relaunch-cap, count 3, exit_codes [3,3,3], task_id the in-flight task, reply channel the worker inbox", q);
    await sleep(6000);
    expect(launches(dir).length === 3, "no further launch while capped (3 launches after 6s of idling)", launches(dir));
    expect((await questions(client, ns)).length === 1, "…and no second question", await questions(client, ns));
    await dispatch(client, ns, `${ns}-t2`);
    expect(await w.waitFor(/new inbox work above #\d+ — leaving the capped state/, 15_000), "new inbox work lifts the cap", w.log());
    const until = Date.now() + 15_000; while (Date.now() < until && launches(dir).length < 4) await sleep(200);
    expect(launches(dir).length >= 4, "…and a fresh session launches", launches(dir));
  } finally { await w.stop(); cleanup(dir); }

  // A watchdog fallback handoff (dirty worktree crash) is not progress: the streak still reaches the cap.
  console.log("   fallback handoffs count as no progress");
  const ns2 = `wf${TAG}`, dir2 = freshDir({ git: true, dirty: true }), task2 = `${ns2}-t1`;
  await dispatch(client, ns2, task2);
  const w2 = startWatchdog({ ns: ns2, dir: dir2, plan: "fail", task: task2 });
  try {
    expect(await w2.waitFor(/relaunch cap reached \(3 in a row/, 45_000), "dirty-worktree crash loop caps at 3 although a fallback handoff was posted", w2.log());
    const st = await channelMsgs(client, `${ns2}-status`);
    expect(st.some(m => m.body?.source === "watchdog" && m.body?.handoff_notes), "a watchdog fallback handoff (body.source 'watchdog') is on the status channel", st.map(m => [m.type, m.body?.source]));
    expect(launches(dir2).length === 3 && (await questions(client, ns2)).length === 1, "3 launches, one question", { launches: launches(dir2), q: (await questions(client, ns2)).length });
  } finally { await w2.stop(); cleanup(dir2); }

  // A session that posts a result (even if it then crashes) resets the streak: fail,fail,failresult,fail,fail,fail caps on the 6th.
  console.log("   a session with progress resets the streak");
  const ns3 = `wr${TAG}`, dir3 = freshDir(), task3 = `${ns3}-t1`;
  await dispatch(client, ns3, task3);
  const w3 = startWatchdog({ ns: ns3, dir: dir3, plan: "fail,fail,failresult,fail,fail,fail", task: task3 });
  try {
    expect(await w3.waitFor(/relaunch cap reached \(3 in a row/, 60_000), "the cap is reached", w3.log());
    expect(launches(dir3).length === 6, "…only on the 6th launch (the result on launch 3 reset the streak)", launches(dir3));
    expect(/relaunch streak \(2\) reset/.test(w3.log()), "log: 'session made progress — relaunch streak (2) reset'", w3.log());
    expect((await questions(client, ns3)).length === 1, "one question", await questions(client, ns3));
  } finally { await w3.stop(); cleanup(dir3); }
}

// ─── 2b. transient model-API failures (WATCHDOG_TRANSIENT_CAP) ─────────────────

async function testTransient(client) {
  console.log("\n[2b] transient API errors: the dx case (3× 403 Cloudflare) does not trip the relaunch cap; the transient cap stops with a provider-outage question");
  const tEnv = { WATCHDOG_TRANSIENT_DELAY: "1", WATCHDOG_TRANSIENT_MAX_S: "2" };
  const ns = `wt${TAG}`, dir = freshDir({ git: true, dirty: true }), task = `${ns}-t1`;
  await dispatch(client, ns, task);
  const w = startWatchdog({ ns, dir, plan: "cfail,xfail,cfail,resultsleep:30", task, env: tEnv });
  try {
    expect(await until(() => hasResult(client, ns, task), 45_000), "the 4th (normal) session runs and posts its result after 3 transient failures", { launches: launches(dir), log: w.log().slice(-1500) });
    expect(launches(dir).length === 4, "4 launches", launches(dir));
    expect(/transient streak 3\/6, not a crash/.test(w.log()) && /Cloudflare/.test(w.log()) && /api_error|API Error: 500|Internal server error/.test(w.log()),
      "log: each failure booked transient (streak 3/6), Cloudflare (stderr) and API Error 500 (is_error result) both matched", w.log());
    expect(!/relaunch streak|relaunch cap|non-zero exit|fallback handoff/.test(w.log()), "not a crash: no relaunch streak, no fallback handoff (dirty worktree)", w.log());
    expect((await questions(client, ns)).length === 0, "no question (no relaunch-cap, no provider-outage)", await questions(client, ns));
    const st = await channelMsgs(client, `${ns}-status`);
    expect(!st.some(m => m.body?.source === "watchdog"), "no watchdog fallback handoff on the status channel", st.map(m => [m.type, m.body?.source]));
    // The xfail session has a result event, so its row (if any) is billed from it and carries no end_reason.
    const rows = await waitRows(dir, 2);
    expect(rows.filter(r => r.end_reason === "transient").length === 2 && !rows.some(r => r.end_reason === "crash"), "usage ledger: both result-less (cfail) sessions book end_reason 'transient', none 'crash'", rows.map(r => r.end_reason));
    const tel = JSON.stringify(await channelMsgs(client, `${ns}-telemetry`));
    expect(tel.includes('"end_reason":"transient"') && tel.includes('"reason":"transient","attempt":3'), "session-end heartbeats carry end_reason transient and backoff {reason transient, attempt 3}", tel.slice(0, 800));
  } finally { await w.stop(); cleanup(dir); }

  console.log("   a permanent auth failure stops at WATCHDOG_TRANSIENT_CAP with one provider-outage question");
  const ns2 = `wu${TAG}`, dir2 = freshDir(), task2 = `${ns2}-t1`;
  await dispatch(client, ns2, task2);
  const w2 = startWatchdog({ ns: ns2, dir: dir2, plan: "cfail", task: task2, env: { ...tEnv, WATCHDOG_TRANSIENT_CAP: "4" } });
  try {
    expect(await w2.waitFor(/transient cap reached \(4 in a row\) — provider outage, capped/, 45_000), "the 4th transient failure reaches the transient cap (above the relaunch cap of 3)", w2.log());
    const qs = await questions(client, ns2);
    expect(qs.length === 1, "exactly one question", qs.length);
    const q = qs[0] || {};
    expect(q.body?.reason === "provider-outage" && /provider outage/.test(q.subject || "") && !/crash/i.test((q.subject || "").replace("not a crash loop", ""))
      && q.body?.count === 4 && JSON.stringify(q.body?.exit_codes) === "[1,1,1,1]" && /Cloudflare/.test(q.body?.matched || "")
      && q.body?.expected_reply_channel === `${ns2}-backend` && q.task_id === task2 && q.body?.backoff_s?.length === 4,
      "question: reason provider-outage, subject says 'provider outage', count 4, exit_codes, matched text, backoff history, reply channel the inbox", q);
    expect(!/relaunch cap/.test(w2.log()), "no relaunch-cap", w2.log());
    await sleep(5000);
    expect(launches(dir2).length === 4 && (await questions(client, ns2)).length === 1, "capped: no 5th launch, no second question", { launches: launches(dir2), q: (await questions(client, ns2)).length });
    await dispatch(client, ns2, `${ns2}-t2`);
    expect(await w2.waitFor(/leaving the capped state/, 15_000), "new inbox work lifts the cap", w2.log());
  } finally { await w2.stop(); cleanup(dir2); }

  // session_scan itself (extracted from the watchdog copy): transient = the TERMINAL error only, never a 401.
  console.log("   session_scan: only a terminal error is transient; a 401 / expired OAuth token never is");
  const sdir = mkdtempSync(join(SCRATCH, "scan-"));
  const fnSrc = (readFileSync(WD_BIN, "utf8").match(/^session_scan\(\) \{[\s\S]*?^\}$/m) || [])[0];
  expect(!!fnSrc, "session_scan() found in watchdog.sh");
  const fnFile = join(sdir, "session_scan.sh"); writeFileSync(fnFile, (fnSrc || "") + "\n");
  const scan = (name, lines) => {
    const f = join(sdir, name); writeFileSync(f, lines.join("\n") + "\n");
    const r = spawnSync("bash", ["-c", 'source "$1"; session_scan "$2" | head -n 1', "scan", fnFile, f], { encoding: "utf8" });
    return `${r.stdout || ""}${r.stderr || ""}`.trim().split(" ");   // [size, read, create, sid, is_error, rate_limited, transient]
  };
  const retry503 = '{"type":"system","subtype":"api_retry","error_status":503,"session_id":"s1"}';
  const turn = '{"type":"assistant","session_id":"s1","message":{"id":"m1","usage":{"input_tokens":10}}}';
  const auth401 = 'Failed to authenticate. API Error: 401 {"type":"error","error":{"type":"authentication_error","message":"OAuth token has expired."}}';
  const cases = [
    ["recovered api_retry 503, then an unrelated crash on stderr", [retry503, turn, "tool process crashed"], "0"],
    ["api_retry 503 not recovered, then an is_error result", [turn, retry503, '{"type":"result","is_error":true,"subtype":"error_during_execution","session_id":"s1"}'], "1"],
    ["the dx 403 Cloudflare auth error on stderr", ["Failed to authenticate. API Error: 403 Attention Required! | Cloudflare"], "1"],
    ["a 401 expired-OAuth 'Failed to authenticate. API Error' on stderr", [auth401], "0"],
    ["a 401 is_error result (authentication_error)", ['{"type":"result","is_error":true,"subtype":"success","session_id":"s1","result":"API Error: 401 authentication_error Invalid bearer token"}'], "0"],
    ["an error event with error_status 401", ['{"type":"system","subtype":"api_retry","error_status":401,"session_id":"s1"}'], "0"],
    ["a 502 status line on stderr (the bare-5xx alternative)", ["upstream 502 status from api"], "1"],
  ];
  for (const [label, lines, want] of cases) { const r = scan(`c${cases.findIndex(c => c[0] === label)}`, lines); expect(r[6] === want, `scan: ${label} → transient ${want}`, r.join(" ")); }

  // TRANSIENT_RE (grep form) carries the bare-5xx alternative, so 'matched' is populated for such a session.
  const re = (readFileSync(WD_BIN, "utf8").match(/^TRANSIENT_RE='(.*)'$/m) || [])[1] || "";
  const g = spawnSync("grep", ["-oiE", re], { input: "upstream 502 status from api\n", encoding: "utf8" });
  expect(g.status === 0 && /502/.test(g.stdout), "TRANSIENT_RE matches the bare-5xx alternative (502 … status)", { re, out: g.stdout });
  cleanup(sdir);

  // End to end: neither a 401 nor a recovered retry + crash is booked transient — both reach the relaunch cap at 3.
  for (const [act, label] of [["afail", "an expired-OAuth 401"], ["rfail", "a recovered api_retry 503 + a real crash"]]) {
    console.log(`   ${label} is a crash: relaunch-cap at 3, not provider-outage`);
    const ns3 = `wp${act[0]}${TAG}`, dir3 = freshDir(), task3 = `${ns3}-t1`;
    await dispatch(client, ns3, task3);
    const w3 = startWatchdog({ ns: ns3, dir: dir3, plan: act, task: task3, env: tEnv });
    try {
      expect(await w3.waitFor(/relaunch cap reached \(3 in a row: crash,crash,crash\)/, 45_000), `${act}: the third session reaches the relaunch cap (3), not the transient cap`, w3.log());
      expect(!/transient streak|provider outage/.test(w3.log()), `${act}: no session booked transient`, w3.log());
      const qs = await questions(client, ns3);
      expect(qs.length === 1 && qs[0].body?.reason === "relaunch-cap" && JSON.stringify(qs[0].body?.exit_codes) === "[1,1,1]", `${act}: one relaunch-cap question, exit_codes [1,1,1]`, qs);
      expect(launches(dir3).length === 3, `${act}: 3 launches`, launches(dir3));
    } finally { await w3.stop(); cleanup(dir3); }
  }
}

// ─── 3. done-idle and FORCE_START ──────────────────────────────────────────────

async function testLifecycle(client) {
  console.log("\n[3] done-idle end of a finished session; FORCE_START kept while slots are busy");
  // A: result posted, nothing left, session lingers (sleeps 60 s) → ended after the grace, clean, not relaunched.
  const nsA = `wa${TAG}`, dirA = freshDir(), taskA = `${nsA}-t1`;
  await dispatch(client, nsA, taskA);
  const wA = startWatchdog({ ns: nsA, dir: dirA, plan: "resultsleep:60", task: taskA, env: { WATCHDOG_DONE_GRACE_S: "3" } });
  try {
    expect(await wA.waitFor(/session done — result\/plan\/question posted, no open task, inbox empty — ended after 3s grace/, 25_000), "A: the lingering session is ended after the 3 s grace", wA.log());
    expect(await wA.waitFor(/clean exit \(done-idle\)/, 15_000), "A: handled as a clean exit (done-idle)", wA.log());
    expect(!/non-zero exit|session timeout|fallback handoff|relaunch streak/.test(wA.log()), "A: not a crash or timeout: no fallback handoff, no relaunch streak", wA.log());
    await sleep(5000);
    expect(launches(dirA).length === 1, "A: not relaunched (1 launch)", launches(dirA));
    const tel = await channelMsgs(client, `${nsA}-telemetry`);
    expect(JSON.stringify(tel).includes('"end_reason":"done-idle"'), "A: the session-end heartbeat carries end_reason done-idle", tel.map(m => m.activity?.state));
  } finally { await wA.stop(); }

  // B: a second task is pending after the result for the first: the session is not ended; it exits on its own.
  const nsB = `wb${TAG}`, dirB = freshDir(), taskB = `${nsB}-t1`;
  await dispatch(client, nsB, taskB); await dispatch(client, nsB, `${nsB}-t2`);
  const wB = startWatchdog({ ns: nsB, dir: dirB, plan: "resultsleep:9", task: taskB, env: { WATCHDOG_DONE_GRACE_S: "3" } });
  try {
    expect(await wB.waitFor(/clean exit/, 25_000), "B: the session runs to its own exit", wB.log());
    expect(!/ending the session in|session done —|done-idle/.test(wB.log()), "B: never ended as done (t2 still open)", wB.log());
  } finally { await wB.stop(); }

  // C: MAX_CONCURRENT=1 with the only slot held by someone else: the start is deferred ("start kept"), not dropped,
  // and happens once the slot frees.
  const nsC = `wd${TAG}`, dirC = freshDir(), taskC = `${nsC}-t1`;
  await dispatch(client, nsC, taskC);
  mkdirSync(SLOTS, { recursive: true });
  const holder = spawn("sleep", ["8"]);
  writeFileSync(join(SLOTS, "slot-1"), String(holder.pid));
  const wC = startWatchdog({ ns: nsC, dir: dirC, plan: "resultsleep:1", task: taskC, env: { MAX_CONCURRENT: "1" } });
  try {
    expect(await wC.waitFor(/all 1 slots busy — retrying in 2s \(startup-followup start kept\)/, 15_000), "C: slots busy: the startup follow-up start is kept", wC.log());
    expect(launches(dirC).length === 0, "C: nothing launched while the slot is held", launches(dirC));
    holder.kill();
    const until = Date.now() + 20_000; while (Date.now() < until && launches(dirC).length < 1) await sleep(200);
    expect(launches(dirC).length >= 1, "C: the session launches once the slot frees", { launches: launches(dirC), log: wC.log() });
  } finally { holder.kill(); await wC.stop(); cleanup(dirA, dirB, dirC); }
}

// ─── 4. headless orchestrator idle end ─────────────────────────────────────────
// core 2b88455: an orchestrator-role session whose stream has been quiet WATCHDOG_ORCH_IDLE_S seconds with no open
// foreground tool (an open wait_for_messages or orchestrator-watch.sh counts as waiting) is ended as a clean done-idle
// when a non-self inbox message above its launch max id AND its own broker cursor is waiting; with none it is ended
// after WATCHDOG_ORCH_IDLE_END_S (0 = off). Cases run side by side, each in its own namespace.

const ORCH_ENV = { WATCHDOG_ROLE: "orchestrator", MAX_CONCURRENT: "20", WATCHDOG_ORCH_IDLE_S: "3", WATCHDOG_ORCH_IDLE_END_S: "0", MAX_SESSION_SECONDS: "14" };
const waitLaunch = async (dir, n = 1, ms = 20_000) => { const until = Date.now() + ms; while (Date.now() < until && launches(dir).length < n) await sleep(150); return launches(dir).length >= n; };
const cursorOf = (log) => { const m = /clean exit[^\n]*cursor=(\d+)/.exec(log); return m ? Number(m[1]) : null; };
const noFailAccounting = (log) => !/non-zero exit|session timeout|max-session reached|fallback handoff|relaunch streak|relaunch cap/.test(log);

async function testOrchIdle(client) {
  console.log("\n[4] headless orchestrator idle end (WATCHDOG_ORCH_IDLE_S / WATCHDOG_ORCH_IDLE_END_S)");
  const mk = async (tag, plan, env = {}, args = ["--once"]) => {
    const ns = `o${tag}${TAG}`, dir = freshDir();
    // an orchestrator inbox carries notes, results and questions, not ledger tasks: a note launches it with nothing open
    const launchId = await post(client, `${ns}-backend`, "orchestrator", { type: "note", task_id: `${ns}-t0`, from: "orchestrator", to: "backend", subject: "launch", body: "x" });
    const w = startWatchdog({ ns, dir, plan, env: { ...ORCH_ENV, ...env }, args });
    return { ns, dir, w, launchId };
  };
  const c1 = await mk("a", "watcher:60,idle:60", {}, []);           // C1: armed orchestrator-watch.sh + new inbox message; not --once: it must relaunch
  const c2 = await mk("b", "waitfor:60");                            // C2: blocked in wait_for_messages
  const c3 = await mk("c", "tool:60", { MAX_SESSION_SECONDS: "10" }); // C3: foreground tool open
  const c4 = await mk("d", "idle:60", { WATCHDOG_ORCH_IDLE_END_S: "5" }); // C4: idle, no inbox message
  const c4b = await mk("e", "idle:60", { MAX_SESSION_SECONDS: "10" });    // C4b: END_S=0, no inbox message: off
  const c5 = await mk("f", "idle:60", { MAX_SESSION_SECONDS: "10" });     // C5: message already read by the session itself
  const c6 = await mk("g", "idle:60", { WATCHDOG_ROLE: "worker", MAX_SESSION_SECONDS: "10", WATCHDOG_ORCH_IDLE_END_S: "5" }); // C6: role=worker
  const all = [c1, c2, c3, c4, c4b, c5, c6];
  try {
    for (const c of all) expect(await waitLaunch(c.dir), `${c.ns}: the session launched`, c.w.log());
    // every case but C4/C4b gets one new message from the orchestrator after launch
    const mid = {};
    for (const c of [c1, c2, c3, c5, c6]) mid[c.ns] = await post(client, `${c.ns}-backend`, "orchestrator", { type: "note", task_id: `${c.ns}-t1`, from: "orchestrator", to: "backend", subject: "wake", body: "x" });
    // C5: the session read it itself (its own cursor moves past it before the idle threshold)
    await client.callTool({ name: "read_messages", arguments: { channel: `${c5.ns}-backend`, worker: "backend" } });

    // C1 — idle, watcher armed, new message → done-idle (idle_end inbox), clean, cursor left, relaunched, no fail accounting
    expect(await c1.w.waitFor(/orchestrator idle \d+s with a new inbox message/, 25_000), "C1: idle after arming the watcher + new inbox message: the session is ended", c1.w.log());
    expect(await c1.w.waitFor(/clean exit \(done-idle, orchestrator idle: inbox\)/, 15_000), "C1: handled as a clean exit (done-idle, orchestrator idle: inbox), exit 0", c1.w.log());
    expect(cursorOf(c1.w.log()) === c1.launchId && cursorOf(c1.w.log()) < mid[c1.ns], "C1: the cursor is left at the launch max id, so the new message is still pending", { cursor: cursorOf(c1.w.log()), launch: c1.launchId, msg: mid[c1.ns] });
    expect(await waitLaunch(c1.dir, 2, 25_000), "C1: relaunched on the pending message (2 launches)", { l: launches(c1.dir), log: c1.w.log() });
    expect(noFailAccounting(c1.w.log()), "C1: no timeout, crash, fallback handoff or fail streak", c1.w.log());
    expect((await questions(client, c1.ns)).length === 0, "C1: nothing counted toward the relaunch cap (no cap question)");
    const tel = JSON.stringify(await channelMsgs(client, `${c1.ns}-telemetry`));
    expect(tel.includes('"end_reason":"done-idle"') && tel.includes('"idle_end":"inbox"'), "C1: the session-end heartbeat carries end_reason done-idle and idle_end inbox", tel.slice(0, 600));
    await c1.w.stop();

    // C2 — same while blocked in wait_for_messages
    expect(await c2.w.waitFor(/clean exit \(done-idle, orchestrator idle: inbox\)/, 25_000), "C2: blocked in wait_for_messages + new inbox message: ended done-idle (idle_end inbox)", c2.w.log());
    expect(noFailAccounting(c2.w.log()), "C2: a clean end, not a timeout", c2.w.log());

    // C3 — an open foreground tool is work, not idle
    expect(await c3.w.waitFor(/max-session reached/, 25_000), "C3: an open foreground tool (node run-tests.js) is never ended by the idle rule: runs to max-session", c3.w.log());
    expect(!/orchestrator idle/.test(c3.w.log()), "C3: no idle-end line", c3.w.log());

    // C4 — idle with no inbox message: ended after ORCH_IDLE_END_S (idle_end no-inbox)
    expect(await c4.w.waitFor(/orchestrator idle \d+s, no new inbox message/, 25_000), "C4: idle with no new inbox message: ended after WATCHDOG_ORCH_IDLE_END_S", c4.w.log());
    expect(await c4.w.waitFor(/clean exit \(done-idle, orchestrator idle: no-inbox\)/, 15_000), "C4: a clean done-idle exit (idle_end no-inbox)", c4.w.log());
    expect(noFailAccounting(c4.w.log()), "C4: not counted as a timeout or crash", c4.w.log());
    const tel4 = JSON.stringify(await channelMsgs(client, `${c4.ns}-telemetry`));
    expect(tel4.includes('"end_reason":"done-idle"') && tel4.includes('"idle_end":"no-inbox"'), "C4: the session-end heartbeat carries end_reason done-idle and idle_end no-inbox", tel4.slice(0, 600));
    // C4b — END_S=0 turns the no-inbox end off
    expect(await c4b.w.waitFor(/max-session reached/, 25_000), "C4b: WATCHDOG_ORCH_IDLE_END_S=0 turns the no-inbox end off: runs to max-session", c4b.w.log());
    expect(!/orchestrator idle/.test(c4b.w.log()), "C4b: no idle-end line", c4b.w.log());

    // C5 — a message the session read itself is not new
    expect(await c5.w.waitFor(/max-session reached/, 25_000), "C5: a message already read by the session itself (own cursor past it) does not end it: runs to max-session", c5.w.log());
    expect(!/orchestrator idle/.test(c5.w.log()), "C5: no idle-end line", c5.w.log());

    // C6 — role=worker unchanged
    expect(await c6.w.waitFor(/max-session reached/, 25_000), "C6: role=worker is unchanged by the rule (idle stream, new message, END_S=5: runs to max-session)", c6.w.log());
    expect(!/orchestrator idle/.test(c6.w.log()), "C6: no idle-end line for a worker", c6.w.log());
  } finally { for (const c of all) await c.w.stop(); cleanup(...all.map(c => c.dir)); }
}

// ─── 5. worker key != inbox suffix (core c633e51, review BLOCK #208665) ────────
// workers/code-reviewer on <ns>-reviewer: the watchdog's WORKER_KEY is the dir basename (code-reviewer), the inbox
// suffix and the tasks' 'to' are 'reviewer'. The ledger matches a task's 'to' or inbox suffix, so a query by
// WORKER_KEY alone finds nothing: a session reads as done after its first result with tasks still open, and a silent
// exit with a task open is never followed up. No role URL (WATCHDOG_MCP=0, no WATCHDOG_ROLE_NAMESPACES), as in the live
// entries that were hit. Both cases run side by side.

async function testKeyMismatch(client) {
  console.log("\n[5] worker key != inbox suffix (dir code-reviewer on <ns>-reviewer): done-idle and follow-up find the tasks");
  const ns = `wm${TAG}`, dirA = freshDir(), t1 = `${ns}-t1`, t2 = `${ns}-t2`;
  const ids = { name: "code-reviewer", inbox: "reviewer" };
  const sender = { FAKE_SENDER: "reviewer" };
  // A: two tasks in one batch. The session posts t1's result and keeps working; t2 stays pending until it posts it.
  await dispatch(client, ns, t1, "reviewer"); await dispatch(client, ns, t2, "reviewer");
  const wA = startWatchdog({ ns, dir: dirA, plan: "tworesults:60", task: t1, ...ids, env: { ...sender, FAKE_TASK2: t2, WATCHDOG_DONE_GRACE_S: "3" } });
  // B: one task; the session posts an in-progress status and exits 0 (silent exit, task still open) → follow-up launch.
  const nsB = `wn${TAG}`, dirB = freshDir(), tB = `${nsB}-t1`;
  await dispatch(client, nsB, tB, "reviewer");
  const wB = startWatchdog({ ns: nsB, dir: dirB, plan: "progressexit,resultsleep:1", task: tB, ...ids, env: sender });
  try {
    expect(await wA.waitFor(/identity: role=\S+ as=reviewer key=code-reviewer/, 20_000), "A: the entry has key code-reviewer, as reviewer (key != as)", wA.log());
    expect(await until(() => hasResult(client, ns, t1), 25_000), "A: the session posted t1's result", wA.log());
    await sleep(10_000);   // > 3x the 3 s grace: the old key query would have ended it ~4 s after the result
    expect(!/ending the session in|session done —|done-idle/.test(wA.log()), "A: not ended after the first result: t2 is still open for 'reviewer' (queried by key + as + inbox suffix)", wA.log());
    expect(launches(dirA).length === 1 && !existsSync(join(dirA, "go2")), "A: one launch, still running", launches(dirA));
    writeFileSync(join(dirA, "go2"), "");
    expect(await until(() => hasResult(client, ns, t2), 15_000), "A: the session posted t2's result", wA.log());
    expect(await wA.waitFor(/session done — result\/plan\/question posted, no open task, inbox empty — ended after 3s grace/, 25_000), "A: ended done-idle after the second result (nothing left open)", wA.log());
    expect(await wA.waitFor(/clean exit \(done-idle\)/, 15_000), "A: handled as a clean exit (done-idle)", wA.log());
    expect(launches(dirA).length === 1 && noFailAccounting(wA.log()), "A: not a crash or timeout, not relaunched", { l: launches(dirA), log: wA.log() });

    expect(await wB.waitFor(/clean exit — cursor=\d+, 1 open task\(s\) in the ledger — follow-up launch 1\/3/, 30_000), "B: a silent exit with the task open: the follow-up finds it in the ledger (key != inbox suffix)", wB.log());
    expect(await waitLaunch(dirB, 2, 25_000), "B: the follow-up relaunches the session (2 launches)", { l: launches(dirB), log: wB.log() });
  } finally { await wA.stop(); await wB.stop(); cleanup(dirA, dirB); }
}

// ─── 6. a ledger failure never ends a session ──────────────────────────────────
// core c633e51: get_task_ledger answering with an error reads as busy. A proxy between the watchdog and the scratch
// broker answers that one tool with HTTP 500, an isError result whose text is ledger-shaped ({"tasks":[]}: an error
// body parsed as data would read "nothing open"), or a plain isError; every other call passes through. The session
// has posted its only result, so with a working ledger it is ended done-idle after the grace; the proxy is switched to
// pass-through only after the observation window (positive control: the guard was the error, not something else).

async function startLedgerProxy() {
  const { createServer } = await import("http");
  const px = { mode: "500", calls: 0 };
  const srv = createServer(async (req, res) => {
    const chunks = []; for await (const c of req) chunks.push(c);
    const body = Buffer.concat(chunks);
    if (req.method === "POST" && req.url.startsWith("/mcp") && body.toString().includes("get_task_ledger") && px.mode !== "ok") {
      px.calls++;
      if (px.mode === "500") { res.writeHead(500, { "content-type": "text/plain" }); return res.end("boom"); }
      const text = px.mode === "iserror-json" ? '{"tasks":[]}' : "get_task_ledger failed: boom";
      res.writeHead(200, { "content-type": "application/json" });
      return res.end(JSON.stringify({ jsonrpc: "2.0", id: 1, result: { isError: true, content: [{ type: "text", text }] } }));
    }
    const headers = { ...req.headers }; delete headers.host; delete headers["content-length"];
    const r = await fetch(`${BASE_URL}${req.url}`, { method: req.method, headers, body: ["GET", "HEAD"].includes(req.method) ? undefined : body });
    res.writeHead(r.status, { "content-type": r.headers.get("content-type") || "application/json" });
    res.end(Buffer.from(await r.arrayBuffer()));
  });
  await new Promise(r => srv.listen(0, "127.0.0.1", r));
  px.url = `http://127.0.0.1:${srv.address().port}`; px.close = () => srv.close();
  return px;
}

async function testLedgerErrors(client) {
  console.log("\n[6] get_task_ledger failing (HTTP 500 / isError) never ends a session done-idle");
  const cases = [["500", "HTTP 500"], ["iserror-json", "isError with a ledger-shaped body"], ["iserror-text", "isError with a plain message"]];
  const runs = [];
  for (const [i, [mode, label]] of cases.entries()) {
    const ns = `we${i}${TAG}`, dir = freshDir(), task = `${ns}-t1`, px = await startLedgerProxy(); px.mode = mode;
    await dispatch(client, ns, task);
    const w = startWatchdog({ ns, dir, plan: "resultsleep:90", task, env: { BROKER_URL: px.url, WATCHDOG_DONE_GRACE_S: "3" } });
    runs.push({ mode, label, ns, dir, task, px, w });
  }
  try {
    for (const r of runs) expect(await until(() => hasResult(client, r.ns, r.task), 30_000), `${r.label}: the session posted its result`, r.w.log());
    await sleep(10_000);   // > 3x the grace: with a readable (empty) ledger the session is ended ~4 s after the result
    for (const r of runs) {
      expect(r.px.calls > 0, `${r.label}: the ledger was actually queried through the failing proxy`, r.px.calls);
      expect(!/ending the session in|session done —|done-idle/.test(r.w.log()), `${r.label}: the session is not ended while the ledger cannot be read`, r.w.log());
    }
    for (const r of runs) r.px.mode = "ok";
    for (const r of runs) expect(await r.w.waitFor(/session done — result\/plan\/question posted, no open task, inbox empty — ended after 3s grace/, 25_000), `${r.label}: once the ledger answers, the same session is ended done-idle`, r.w.log());
  } finally { for (const r of runs) { await r.w.stop(); r.px.close(); cleanup(r.dir); } }
}

// ─── 7. orchestrator idle end: long generation, WATCHDOG_STREAM_JSON=0 ─────────
// core c633e51: the idle end reads "the stream file has not grown" as idle, which is wrong while the model writes one
// long assistant message (the CLI emits nothing between the start and the end of a message). An orchestrator-role cli
// session is therefore launched with --include-partial-messages (one stream_event delta per chunk, ignored by
// session_scan and the idle open-tool scan), and with WATCHDOG_STREAM_JSON=0 the idle end is off altogether. The fake
// emits deltas only when it is given the flag, like the real CLI.

async function testOrchStream(client) {
  console.log("\n[7] orchestrator generating one long message is not ended mid-generation; WATCHDOG_STREAM_JSON=0 → no idle end");
  const mk = async (tag, plan, env = {}) => {
    const ns = `o${tag}${TAG}`, dir = freshDir();
    const launchId = await post(client, `${ns}-backend`, "orchestrator", { type: "note", task_id: `${ns}-t0`, from: "orchestrator", to: "backend", subject: "launch", body: "x" });
    const w = startWatchdog({ ns, dir, plan, env: { ...ORCH_ENV, MAX_SESSION_SECONDS: "60", ...env }, args: ["--once"] });
    return { ns, dir, w, launchId };
  };
  const g1 = await mk("h", "gen:12");                                     // G1: deltas for 12 s (4x the 3 s idle threshold), new inbox message
  const g2 = await mk("i", "idle:60", { WATCHDOG_STREAM_JSON: "0", MAX_SESSION_SECONDS: "12" });  // G2: stream-json off: idle end off
  const g3 = await mk("j", "idle:60", { WATCHDOG_ROLE: "worker", MAX_SESSION_SECONDS: "12" });    // G3: role=worker is launched without the flag
  const all = [g1, g2, g3];
  try {
    for (const g of all) expect(await waitLaunch(g.dir), `${g.ns}: the session launched`, g.w.log());
    for (const g of all) await post(client, `${g.ns}-backend`, "orchestrator", { type: "note", task_id: `${g.ns}-t1`, from: "orchestrator", to: "backend", subject: "wake", body: "x" });
    const argv = (g) => readFileSync(join(g.dir, "argv"), "utf8");
    expect(/(^| )--include-partial-messages( |$)/m.test(argv(g1)) && /--output-format stream-json/.test(argv(g1)), "G1: an orchestrator-role session is launched with --output-format stream-json and --include-partial-messages", argv(g1));
    expect(!/--include-partial-messages/.test(argv(g2)), "G2: WATCHDOG_STREAM_JSON=0: no --include-partial-messages", argv(g2));
    expect(!/--include-partial-messages/.test(argv(g3)), "G3: a worker-role session is launched without --include-partial-messages", argv(g3));

    // G1 — a new inbox message is waiting the whole time; the idle end must wait for the generation to finish
    expect(await until(() => existsSync(join(g1.dir, "gen-done")), 40_000), "G1: the session finished its 12 s generation", g1.w.log());
    expect(!/orchestrator idle/.test(g1.w.log()) && noFailAccounting(g1.w.log()), "G1: not ended while it was generating (deltas kept the stream growing, a message was waiting)", g1.w.log());
    expect(await g1.w.waitFor(/orchestrator idle \d+s with a new inbox message/, 25_000), "G1: once the deltas stop and nothing is open, the idle end applies (the rule is live)", g1.w.log());
    expect(await g1.w.waitFor(/clean exit \(done-idle, orchestrator idle: inbox\)/, 15_000), "G1: a clean done-idle exit", g1.w.log());

    // G2 — stream-json off: the stream cannot show activity, so the orchestrator is never ended as idle
    expect(await g2.w.waitFor(/max-session reached/, 25_000), "G2: WATCHDOG_STREAM_JSON=0 with a new message and an idle stream: runs to max-session (no idle end at all)", g2.w.log());
    expect(!/orchestrator idle/.test(g2.w.log()), "G2: no idle-end line", g2.w.log());
    expect(await g3.w.waitFor(/max-session reached/, 25_000) && !/orchestrator idle/.test(g3.w.log()), "G3: role=worker is unaffected (runs to max-session, no idle-end line)", g3.w.log());
  } finally { for (const g of all) await g.w.stop(); cleanup(...all.map(g => g.dir)); }
}

async function main() {
  console.log(`[watchdog-lifecycle] broker: ${BROKER_URL}  tag: ${TAG}`);
  prepareWatchdogCopy();
  const client = await connect("watchdog-lifecycle-test");
  const t0 = Date.now();
  try {
    await testCost(client);
    await testRelaunchCap(client);
    await testTransient(client);
    await testLifecycle(client);
    await testOrchIdle(client);
    await testKeyMismatch(client);
    await testLedgerErrors(client);
    await testOrchStream(client);
  } finally {
    await client.close().catch(() => {});
    try { for (const f of readdirSync("/tmp")) if (f.startsWith("watchdog-backend-") && f.includes(TAG)) rmSync(join("/tmp", f), { force: true }); } catch {}
    cleanup(SCRATCH);
  }
  console.log(`\n[watchdog-lifecycle] ${passed} passed, ${failed} failed (${Math.round((Date.now() - t0) / 1000)}s)`);
  process.exit(failed ? 1 : 0);
}

main().catch(e => { console.error("[watchdog-lifecycle] FATAL:", e); cleanup(SCRATCH); process.exit(1); });
