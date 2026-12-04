// Watchdog after a rate-limit streak (cb-2026-11-19-watchdog-silent-after-ratelimit; dx broker-feedback #229079):
// dx-qa's watchdog went silent for 2.5h after rate-limit restart #76 — no 6th launch, no heartbeat, no log line —
// and ignored 4 new inbox tasks until stop_worker + start_worker. Cause: the idle loop's inbox check
// (check_channel_for_work: `_curl -sf … 2>/dev/null || echo ""`) turns any persistent failure into "no work", and
// `if [[ -z "$START_REASON" ]]; then sleep $DELAY_IDLE; continue; fi` then idles forever without a word.
//   [A] a plain streak: every rate-limited session is retried no later than its scheduled retry time, a task posted
//       mid-streak is picked up, and the streak ends in one session that posts both results
//   [B] (red before the fix) the watchdog's curl config vanishes during a rate-limit backoff while a new task lands:
//       the watchdog rebuilds it (mode 600, logged, the secret never printed) and launches at the retry time
//   [C] the broker answers the inbox check with HTTP 503 during the backoff: one 'failing (curl exit 22)' line and one
//       'rate-limit retry was due' line (not one per poll), an idle-polling heartbeat with context.inbox_check.ok
//       false, nothing launched while it fails, then 'recovered' and the task launches; WATCHDOG_IDLE_HEARTBEAT_S=0 = off
//   [D] a usage limit that names its reset time is waited out; [E] WATCHDOG_WAKE_SETTLE_S
//   [F] (cb-2026-12-03-watchdog-limit-wake-tests) a 600 s usage-limit backoff ends early on SIGUSR1 (at once) or on a
//       <WATCHDOG_WAKE_DIR>/ns-<ns> or /<worker> file newer than its start (next 60 s tick), and the session is retried
//       once; a stale wake file does not end it; SIGUSR1 while a session runs neither cuts it short nor relaunches it.
//       Every case points WATCHDOG_WAKE_DIR at the scratch dir, never the real /tmp/watchdog-wake.
// Driven through a COPY of the real watchdog.sh (own slot dir, DELAY_IDLE=2, no rate-limit jitter) against a stub
// claude that exits on a 429. Needs no network and no claude binary. Standalone (`node test-watchdog-ratelimit.js`)
// it starts its own throwaway broker (free port, temp DB); under run-tests.js it uses the scratch BROKER_URL.
// RL_TEST_WATCHDOG=<path> runs the same cases against another watchdog.sh (e.g. the pre-fix one, to see them fail).

import { checkEnv } from "./test-lib/hermetic.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { spawn } from "child_process";
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, readdirSync, chmodSync, existsSync, rmSync, symlinkSync, statSync, utimesSync } from "fs";
import { createServer, request } from "http";
import { createServer as netServer } from "net";
import { tmpdir } from "os";
import { dirname, join } from "path";
import { fileURLToPath } from "url";

checkEnv();
const ROOT = dirname(fileURLToPath(import.meta.url));
const TAG  = Date.now().toString(36);
let BASE_URL, SECRET, ownBroker = null;

let passed = 0, failed = 0;
function expect(cond, label, detail) {
  if (cond) { passed++; console.log(`  ✓ ${label}`); return true; }
  failed++; console.error(`  ✗ ${label}`); if (detail !== undefined) console.error(`     detail: ${String(typeof detail === "string" ? detail : JSON.stringify(detail)).slice(-2000)}`);
  process.exitCode = 1; return false;
}
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const freePort = () => new Promise((res, rej) => { const s = netServer().once("error", rej).listen(0, () => { const p = s.address().port; s.close(() => res(p)); }); });

// ─── broker: run-tests.js's scratch broker, else our own throwaway one ─────────

const SCRATCH = mkdtempSync(join(tmpdir(), "wdrl-"));
async function startBroker() {
  if (process.env.BROKER_URL) { BASE_URL = process.env.BROKER_URL.replace(/\/mcp\/?$/, ""); SECRET = process.env.SHARED_SECRET || ""; return; }
  const port = await freePort();
  SECRET = `rl-secret-${process.pid}-${TAG}`;
  writeFileSync(join(SCRATCH, "workers.json"), JSON.stringify({ workers: [] }));
  BASE_URL = `http://localhost:${port}`;
  const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(WATCHDOG_|FOLLOWUP_|BROKER_|ORCHESTRATOR_|VERIFY_|VERIFIER_)/.test(k) && !["PORT", "DB_PATH", "ADMIN_SECRET", "PRUNE_EXEMPT", "WORKERS_CONFIG", "WORKERS_LOG_DIR", "RUNNER_USAGE_DIR"].includes(k)));
  ownBroker = spawn(process.execPath, [join(ROOT, "server.js")], {
    cwd: ROOT, stdio: ["ignore", "pipe", "pipe"],
    env: { ...env, DOTENV_CONFIG_PATH: "/dev/null", PORT: String(port), DB_PATH: join(SCRATCH, "broker.db"), SHARED_SECRET: SECRET,
           ADMIN_SECRET: `${SECRET}-admin`, WATCHDOG_BIN: "", WORKERS_TMUX_SESSION: "", TMUX_BIN: "",
           WORKERS_CONFIG: join(SCRATCH, "workers.json"), WORKERS_LOG_DIR: join(SCRATCH, "worker-logs") },
  });
  let out = ""; ownBroker.stdout.on("data", d => { out += d; }); ownBroker.stderr.on("data", d => { out += d; });
  const until = Date.now() + 15_000;
  while (Date.now() < until) {
    try { const r = await fetch(`${BASE_URL}/health`); if (r.ok) { console.log(`[watchdog-ratelimit] own scratch broker on :${port}`); return; } } catch {}
    if (ownBroker.exitCode !== null) break;
    await sleep(200);
  }
  throw new Error(`scratch broker did not start (exit ${ownBroker.exitCode}): ${out.slice(-1500)}`);
}

async function connect() {
  const transport = new StreamableHTTPClientTransport(new URL(`${BASE_URL}/mcp`), { requestInit: SECRET ? { headers: { Authorization: `Bearer ${SECRET}` } } : {} });
  const client = new Client({ name: "watchdog-ratelimit-test", version: "1.0.0" });
  await client.connect(transport);
  return client;
}
async function post(client, channel, sender, obj) {
  const r = await client.callTool({ name: "send_message", arguments: { channel, sender, content: JSON.stringify(obj) } });
  return parseInt((r.content?.[0]?.text.match(/Sent #(\d+)/) || [])[1] || "0", 10);
}
const dispatch = (client, ns, taskId) => post(client, `${ns}-qa`, "orchestrator", { type: "task", task_id: taskId, from: "orchestrator", to: "qa", subject: "fake task" });
const parse = (text) => text.split("\n").filter(l => l.startsWith("[#")).map(l => { try { return JSON.parse(l.slice(l.indexOf("{"))); } catch { return null; } }).filter(Boolean);
const channelMsgs = async (client, channel) => parse((await client.callTool({ name: "read_messages", arguments: { channel, since_id: 0, limit: 300 } })).content?.[0]?.text || "");
const results = async (client, ns) => (await channelMsgs(client, `${ns}-status`)).filter(m => m.type === "result").map(m => m.task_id);

// ─── the watchdog copy and the stub claude ─────────────────────────────────────

const SLOTS  = join(SCRATCH, "slots");
const WD_BIN = join(SCRATCH, "wd", "watchdog.sh");
function prepareWatchdogCopy() {
  mkdirSync(join(SCRATCH, "wd"), { recursive: true });
  let src = readFileSync(process.env.RL_TEST_WATCHDOG || join(ROOT, "watchdog.sh"), "utf8");
  src = src.replace('_CONCURRENT_DIR="/tmp/watchdog-concurrent"', `_CONCURRENT_DIR="${SLOTS}"`).replace(/^DELAY_IDLE=10;/m, "DELAY_IDLE=2;")
    .replace("JIT=$(( RANDOM % 16 ))", "JIT=0")
    .replace(/^USAGE_LEDGER=.*$/m, `USAGE_LEDGER="${join(ROOT, "runner", "usage-ledger.mjs")}"`);
  if (!src.includes(SLOTS) || !/^DELAY_IDLE=2;/m.test(src) || !src.includes("JIT=0;")) throw new Error("watchdog.sh: slot dir / DELAY_IDLE / rate-limit jitter lines moved — update prepareWatchdogCopy()");
  writeFileSync(WD_BIN, src); chmodSync(WD_BIN, 0o755);
  for (const n of ["runner", "hooks", "schemas", "lib", "node_modules", "verify-result.mjs"]) if (existsSync(join(ROOT, n))) symlinkSync(join(ROOT, n), join(SCRATCH, "wd", n));
}

// Each launch takes the next action from FAKE_PLAN (comma-separated, last repeats):
//   rl     a 429 rate_limit_error on stderr, exit 1
//   rlreset / rlweek  the usage-limit wording with a reset time 15-75 s ahead (the next whole minute UTC after now+15s):
//          "You've hit your 5-hour limit · resets 5:21am (UTC)" / "You've hit your weekly limit · resets Dec 2, 5:21am (UTC)",
//          as an is_error result on stdout, exit 1; the reset epoch ms goes to $FAKE_DIR/reset
//   rlrm   the same, after deleting this watchdog's curl config: the /tmp/watchdog-curl-* file holding BROKER_SECRET that did
//          not exist when the test launched the watchdog (the names it saw are in $FAKE_DIR/curl-before). In a full run every
//          suite shares one secret, so other watchdogs' configs (leftovers, or still running) hold it too — never touch those.
//   ok     post a PASS result for every task id in $FAKE_TASKS (space-separated), exit 0
//   slow   append "start <ms>" to $FAKE_DIR/slow, sleep 6 s, append "end <ms>", then as ok (a session still running)
// Every launch appends "launch <n> <action> <epoch ms>" to $FAKE_DIR/launches.
function freshDir() {
  const dir = mkdtempSync(join(SCRATCH, "w-"));
  writeFileSync(join(dir, "CLAUDE.md"), "# fake qa\n");
  writeFileSync(join(dir, "fake-claude"), `#!/usr/bin/env bash
if [[ "\${1:-}" == "--help" ]]; then echo "  --strict-mcp-config   Only use MCP servers from --mcp-config"; exit 0; fi
n=$(( $(cat "$FAKE_DIR/count" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$FAKE_DIR/count"
IFS=, read -ra plan <<< "$FAKE_PLAN"
idx=$(( n - 1 )); [[ $idx -ge \${#plan[@]} ]] && idx=$(( \${#plan[@]} - 1 ))
act="\${plan[$idx]}"
echo "launch $n $act $(node -e 'process.stdout.write(String(Date.now()))')" >> "$FAKE_DIR/launches"
rl() { echo 'API Error: 429 {"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your rate limit"}}' >&2; exit 1; }
rlreset() { node -e '
  const at = Math.ceil((Date.now() + 15000) / 60000) * 60000, d = new Date(at), h = d.getUTCHours();
  const t = (h % 12 || 12) + ":" + String(d.getUTCMinutes()).padStart(2, "0") + (h < 12 ? "am" : "pm");
  const mon = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"][d.getUTCMonth()];
  const text = process.argv[1] === "week" ? "You\\x27ve hit your weekly limit · resets " + mon + " " + d.getUTCDate() + ", " + t + " (UTC)"
                                         : "You\\x27ve hit your 5-hour limit · resets " + t + " (UTC)";
  require("fs").writeFileSync(process.env.FAKE_DIR + "/reset", String(at));
  console.log(JSON.stringify({ type: "result", subtype: "success", is_error: true, result: text }));' "$1"; exit 1; }
ok() { for t in $FAKE_TASKS; do
        node -e 'fetch(process.env.BROKER_URL+"/messages",{method:"POST",headers:{"content-type":"application/json",authorization:"Bearer "+process.env.BROKER_SECRET},body:JSON.stringify({channel:process.argv[1],sender:"qa",content:JSON.stringify({type:"result",task_id:process.argv[2],from:"qa",to:"orchestrator",subject:"fake",summary:"PASS — fake"})})}).then(r=>process.exit(r.ok?0:1))' "$FAKE_STATUS" "$t"
      done; exit 0; }
case "$act" in
  rl) rl ;;
  rlreset) rlreset hour ;;
  rlweek) rlreset week ;;
  rlrm) for f in /tmp/watchdog-curl-*; do [[ -f "$f" ]] && ! grep -qxF "$f" "$FAKE_DIR/curl-before" && grep -qF "$BROKER_SECRET" "$f" && rm -f "$f" && echo "$f" > "$FAKE_DIR/removed"; done; rl ;;
  ok) ok ;;
  slow) echo "start $(node -e 'process.stdout.write(String(Date.now()))')" >> "$FAKE_DIR/slow"; sleep 6
        echo "end $(node -e 'process.stdout.write(String(Date.now()))')" >> "$FAKE_DIR/slow"; ok ;;
esac
exit 0
`);
  chmodSync(join(dir, "fake-claude"), 0o755);
  return dir;
}

function startWatchdog({ ns, dir, plan, tasks, brokerUrl = BASE_URL, env = {} }) {
  const base = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(WATCHDOG_|FOLLOWUP_|ORCHESTRATOR_|VERIFIER_|ROTATE_|MAX_SESSION|MAX_CONCURRENT|NET_BACKOFF)/.test(k) && !["RUNNER_USAGE_DIR", "USAGE_PRICES_FILE", "PORT", "DB_PATH", "ADMIN_SECRET"].includes(k)));
  // Name the curl configs that exist before this watchdog starts (the fake claude's rlrm leaves those alone).
  writeFileSync(join(dir, "curl-before"), readdirSync("/tmp").filter(f => f.startsWith("watchdog-curl-")).map(f => `/tmp/${f}\n`).join(""));
  const p = spawn("bash", [WD_BIN, "qa", "--work-dir", dir, "--inbox-channel", `${ns}-qa`], {
    env: {
      ...base, BROKER_URL: brokerUrl, BROKER_SECRET: SECRET, CLAUDE_BIN: join(dir, "fake-claude"),
      FAKE_DIR: dir, FAKE_PLAN: plan, FAKE_STATUS: `${ns}-status`, FAKE_TASKS: tasks,
      RUNNER_USAGE_DIR: join(dir, "usage"), WATCHDOG_USAGE_DIR: "", USAGE_PRICES_FILE: "",
      WATCHDOG_JITTER_MAX: "0", WATCHDOG_HEARTBEAT_INTERVAL: "1", WATCHDOG_MCP: "0", WATCHDOG_DONE_GRACE_S: "0", ROTATE_AT_TOKENS: "0",
      WATCHDOG_DELAY_RATE_LIMIT: "1", WATCHDOG_RATE_LIMIT_MAX_S: "3", WATCHDOG_RATE_LIMIT_CAP: "0", WATCHDOG_DELAY_CRASH: "1",
      WATCHDOG_WAKE_DIR: join(SCRATCH, "wake-default"),   // never the real /tmp/watchdog-wake
      ...env,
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
  return { pid: p.pid, alive: () => !exited, log: () => out, waitFor, stop };
}

const launches = (dir) => existsSync(join(dir, "launches")) ? readFileSync(join(dir, "launches"), "utf8").trim().split("\n").filter(Boolean).map(l => { const [, n, act, ms] = l.split(" "); return { n: +n, act, ms: +ms }; }) : [];
const waitLaunches = async (dir, n, ms) => { const end = Date.now() + ms; while (Date.now() < end && launches(dir).length < n) await sleep(100); return launches(dir); };
// The scheduled retry times the watchdog logs ("next retry at HH:MM:SSZ"), as epoch ms (UTC, today; a run never spans midnight
// by more than the case's own minute, so a time far in the future is yesterday's).
const retryTimes = (log) => [...log.matchAll(/next retry at (\d\d):(\d\d):(\d\d)Z/g)].map(m => {
  const d = new Date(); d.setUTCHours(+m[1], +m[2], +m[3], 0); let t = d.getTime(); if (t > Date.now() + 3600_000) t -= 86400_000; return t; });
// Criterion: after rate-limited launch k, launch k+1 starts no later than its scheduled retry time (+ the second the log
// rounds down, + one idle poll, + slack for the loop-top inbox check under load).
function retriedOnTime(ls, retries, label, log) {
  const SLACK_MS = 1000 + 2000 + 3000;
  for (let k = 0; k < retries.length && k + 1 < ls.length; k++) {
    const late = ls[k + 1].ms - retries[k];
    if (late > SLACK_MS) return expect(false, label, { k, late_ms: late, retry_at: new Date(retries[k]).toISOString(), log: log.slice(-1500) });
  }
  return expect(retries.length > 0 && ls.length > retries.length, label, { launches: ls, retries, log: log.slice(-1500) });
}

// ─── A. plain streak ───────────────────────────────────────────────────────────

async function testStreak(client) {
  console.log("\n[A] a rate-limit streak keeps its retry schedule and picks up a task posted mid-streak");
  const ns = `ra${TAG}`, dir = freshDir();
  await dispatch(client, ns, `${ns}-t1`);
  const w = startWatchdog({ ns, dir, plan: "rl,rl,rl,ok", tasks: `${ns}-t1 ${ns}-t2` });
  try {
    await waitLaunches(dir, 2, 20_000);
    await dispatch(client, ns, `${ns}-t2`);
    const ls = await waitLaunches(dir, 4, 90_000);
    expect(ls.length >= 4 && ls[3].act === "ok", "the streak (3 rate-limited sessions) ends in a 4th launch", { ls, log: w.log().slice(-1500) });
    retriedOnTime(ls, retryTimes(w.log()).slice(0, 3), "every rate-limited session is retried no later than its scheduled retry time", w.log());
    const done = await (async () => { const end = Date.now() + 10_000; let r = []; while (Date.now() < end) { r = await results(client, ns); if (r.includes(`${ns}-t2`)) break; await sleep(200); } return r; })();
    expect(done.includes(`${ns}-t1`) && done.includes(`${ns}-t2`), "the task posted mid-streak is handled by the session after the streak", done);
    expect(!/inbox check .* failing/.test(w.log()), "a healthy streak logs no inbox-check failure", w.log().slice(-800));
  } finally { await w.stop(); }
}

// ─── B. curl config vanishes during the backoff (the dx-qa silent state) ───────

async function testCurlCfgGone(client) {
  console.log("\n[B] the curl config vanishes during a rate-limit backoff: rebuilt, and the retry still launches on time");
  const ns = `rb${TAG}`, dir = freshDir();
  // Full-run condition: another watchdog's curl config holding the same secret already sits in /tmp (it sorts after any
  // mktemp name, so the old "remove every match, record the last" stub would have named it). It must survive.
  const decoy = `/tmp/watchdog-curl-zzzzzzzz-${process.pid}`;
  writeFileSync(decoy, `header = "Authorization: Bearer ${SECRET}"\n`, { mode: 0o600 });
  await dispatch(client, ns, `${ns}-t1`);
  const w = startWatchdog({ ns, dir, plan: "rl,rlrm,rl,ok", tasks: `${ns}-t1 ${ns}-t2` });
  try {
    await waitLaunches(dir, 2, 20_000);
    const rmEnd = Date.now() + 10_000; while (Date.now() < rmEnd && !existsSync(join(dir, "removed"))) await sleep(100);
    const removed = existsSync(join(dir, "removed")) ? readFileSync(join(dir, "removed"), "utf8").trim() : "";
    expect(removed.startsWith("/tmp/watchdog-curl-") && removed !== decoy, "the stub removed the watchdog's curl config during the streak", removed || w.log().slice(-800));
    await dispatch(client, ns, `${ns}-t2`);   // new inbox work above the cursor while the config is gone
    const ls = await waitLaunches(dir, 4, 90_000);
    expect(ls.length >= 3, "after the config vanished the watchdog still launches (pre-fix: silent 'sleep 10' polls forever, no launch)", { ls, log: w.log().slice(-1500) });
    retriedOnTime(ls, retryTimes(w.log()).slice(0, 3), "each rate-limited session is retried no later than its scheduled retry time", w.log());
    // The stat used to run once, right after the launches: on a loaded host it could land before the watchdog's idle loop
    // rebuilt the file. The watchdog writes the file (umask 077, then chmod 600) BEFORE it logs "rebuilt", so once the log
    // line is there the file must exist with mode 600 — wait for that (deadline), then stat. No watchdog race: the file is
    // never observable half-built or world-readable after the log line.
    const rbEnd = Date.now() + 30_000;
    while (Date.now() < rbEnd && !(/curl config \S+ was missing — rebuilt/.test(w.log()) && existsSync(removed))) await sleep(100);
    expect(/WARN: curl config \/tmp\/watchdog-curl-\S+ was missing — rebuilt \(mode 600\)/.test(w.log()), "the rebuild is logged", w.log().slice(-1500));
    let mode = null; try { mode = statSync(removed).mode & 0o777; } catch {}
    const rebuilt = (w.log().match(/curl config (\S+) was missing/) || [])[1];
    expect(rebuilt === removed && mode === 0o600, "the rebuilt config is the same file, mode 600", { removed, rebuilt, mode: mode === null ? "missing" : mode.toString(8) });
    const done = await (async () => { const end = Date.now() + 10_000; let r = []; while (Date.now() < end) { r = await results(client, ns); if (r.includes(`${ns}-t2`)) break; await sleep(200); } return r; })();
    expect(done.includes(`${ns}-t1`) && done.includes(`${ns}-t2`), "both tasks reach a result after the streak", done);
    expect(SECRET.length > 8 && !w.log().includes(SECRET), "BROKER_SECRET never appears in the watchdog's stdout/stderr");
    expect(existsSync(decoy), "another watchdog's curl config (the decoy) was left alone", decoy);
  } finally { await w.stop(); rmSync(decoy, { force: true }); }
}

// ─── C. the broker answers the inbox check with an error ───────────────────────

// Pass-through proxy to the broker; while failInbox is set, GET /inbox answers 503 (everything else still passes,
// so heartbeats get through — the case where only the wake check is broken).
function startProxy() {
  const state = { failInbox: false, inboxHits: 0 };
  const target = new URL(BASE_URL);
  const srv = createServer((req, res) => {
    if (req.url.startsWith("/inbox")) state.inboxHits++;
    if (state.failInbox && req.method === "GET" && req.url.startsWith("/inbox")) { res.writeHead(503, { "content-type": "text/plain" }); return res.end("unavailable"); }
    const up = request({ host: target.hostname, port: target.port, path: req.url, method: req.method, headers: req.headers }, (r) => { res.writeHead(r.statusCode, r.headers); r.pipe(res); });
    up.on("error", () => { res.writeHead(502); res.end(); });
    req.pipe(up);
  });
  return new Promise(res => srv.listen(0, "127.0.0.1", () => res({ url: `http://127.0.0.1:${srv.address().port}`, state, close: () => new Promise(r => srv.close(r)) })));
}

async function testInboxErrors(client) {
  console.log("\n[C] the inbox check fails after a rate-limited session: logged once, heartbeat says so, launch on recovery");
  const ns = `rc${TAG}`, dir = freshDir(), proxy = await startProxy();
  await dispatch(client, ns, `${ns}-t1`);
  const w = startWatchdog({ ns, dir, plan: "rl,ok", tasks: `${ns}-t1`, brokerUrl: proxy.url, env: { WATCHDOG_IDLE_HEARTBEAT_S: "1" } });
  try {
    await waitLaunches(dir, 1, 20_000);
    proxy.state.failInbox = true;
    expect(await w.waitFor(/WARN: inbox check on \S+ failing \(curl exit 22\)/, 15_000), "a failing inbox check is logged with the curl exit code", w.log().slice(-1500));
    expect(await w.waitFor(/WARN: rate-limit retry was due at \S+ but the inbox check is failing \(curl exit 22\)/, 15_000), "a due rate-limit retry that cannot happen is logged", w.log().slice(-1500));
    const hits = proxy.state.inboxHits;
    const end = Date.now() + 15_000; while (Date.now() < end && proxy.state.inboxHits < hits + 3) await sleep(200);
    expect((w.log().match(/inbox check on \S+ failing/g) || []).length === 1 && (w.log().match(/rate-limit retry was due/g) || []).length === 1,
      "logged once per transition, not once per poll (3+ more failed polls)", w.log().slice(-1500));
    expect(launches(dir).length === 1, "nothing is launched while the check fails", launches(dir));
    const hb = (await channelMsgs(client, `${ns}-telemetry`)).filter(m => m.activity?.state === "idle-polling");
    const bad = hb.find(m => m.context?.inbox_check?.ok === false);
    expect(!!bad && bad.context.inbox_check.error === "curl exit 22" && Number.isInteger(bad.context.inbox_check.failing_since_s) && typeof bad.context.rotation_recommended === "boolean",
      "an idle-polling heartbeat carries context.inbox_check {ok: false, error, failing_since_s} (CAPPED-branch shape otherwise)", hb.slice(-3));
    proxy.state.failInbox = false;
    expect(await w.waitFor(/inbox check on \S+ recovered after \d+ failed poll\(s\)/, 15_000), "recovery is logged", w.log().slice(-1500));
    const ls = await waitLaunches(dir, 2, 15_000);
    expect(ls.length >= 2 && ls[1].act === "ok", "the task launches as soon as the check answers again", ls);
    const end2 = Date.now() + 10_000; let ok = []; while (Date.now() < end2) { ok = (await channelMsgs(client, `${ns}-telemetry`)).filter(m => m.activity?.state === "idle-polling" && m.context?.inbox_check?.ok === true); if (ok.length) break; await sleep(300); }
    expect(ok.length >= 1, "a later idle heartbeat reports inbox_check.ok true", ok.length);
    expect(!w.log().includes(SECRET), "BROKER_SECRET never appears in the watchdog's stdout/stderr");
  } finally { await w.stop(); await proxy.close(); }

  // WATCHDOG_IDLE_HEARTBEAT_S=0: no idle heartbeats at all.
  const ns0 = `rd${TAG}`, dir0 = freshDir();
  const w0 = startWatchdog({ ns: ns0, dir: dir0, plan: "ok", tasks: "", env: { WATCHDOG_IDLE_HEARTBEAT_S: "0" } });
  try {
    await w0.waitFor(/starting —/, 10_000); await sleep(5000);
    const hb0 = (await channelMsgs(client, `${ns0}-telemetry`)).filter(m => m.activity?.state === "idle-polling");
    expect(hb0.length === 0, "WATCHDOG_IDLE_HEARTBEAT_S=0 turns the idle heartbeat off", hb0.length);
  } finally { await w0.stop(); }
}

// ─── D. the usage limit names its reset time ───────────────────────────────────

async function testResetWait(client) {
  console.log("\n[D] a usage limit that names its reset time is waited out, not probed every backoff (5-hour and weekly wording)");
  const run = async (kind) => {
    const ns = `${kind === "rlweek" ? "rw" : "rh"}${TAG}`, dir = freshDir();
    await dispatch(client, ns, `${ns}-t1`);
    const w = startWatchdog({ ns, dir, plan: `${kind},ok`, tasks: `${ns}-t1`,
      env: { WATCHDOG_RATE_LIMIT_RESET_PAD_S: "0", WATCHDOG_RATE_LIMIT_RESET_JITTER_S: "0", WATCHDOG_IDLE_HEARTBEAT_S: "2" } });
    try {
      const ls = await waitLaunches(dir, 2, 110_000);
      const reset = +readFileSync(join(dir, "reset"), "utf8");
      expect(/usage limit resets at \S+Z — waiting \d+s/.test(w.log()), `${kind}: the reset time is read from the error and logged`, w.log().slice(-1500));
      // Old behaviour: relaunch after WATCHDOG_DELAY_RATE_LIMIT (1 s here). The date -u log rounds to the second.
      expect(ls.length >= 2 && ls[1].ms >= reset - 1000, `${kind}: the next launch waits for the reset time`, { reset: new Date(reset).toISOString(), ls });
      expect(ls.length >= 2 && ls[1].ms <= reset + 8000 && ls[1].act === "ok", `${kind}: and launches promptly once it has passed`, { reset: new Date(reset).toISOString(), ls });
      const hb = (await channelMsgs(client, `${ns}-telemetry`)).filter(m => m.activity?.state === "idle-polling" && m.context?.backoff?.reason === "usage-limit");
      expect(hb.length >= 1 && typeof hb[0].context.backoff.resume_at === "string", `${kind}: idle-polling heartbeats carry context.backoff usage-limit while waiting`, hb.slice(-2));
      const ev = (await channelMsgs(client, `${ns}-rate-limits`)).filter(m => m.type === "rate-limit");
      expect(ev.length === 1 && ev[0].backoff_s >= 10, `${kind}: one rate-limit event whose backoff_s is the whole wait`, ev);
    } finally { await w.stop(); }
  };
  await Promise.all([run("rlreset"), run("rlweek")]);
}

// ─── E. wake settle ────────────────────────────────────────────────────────────

async function testWakeSettle(client) {
  console.log("\n[E] WATCHDOG_WAKE_SETTLE_S: two messages landing while idle wake one session, after the settle window");
  const ns = `re${TAG}`, dir = freshDir();
  const w = startWatchdog({ ns, dir, plan: "ok", tasks: `${ns}-t1 ${ns}-t2`, env: { WATCHDOG_WAKE_SETTLE_S: "6" } });
  try {
    await w.waitFor(/starting —/, 10_000); await sleep(5000);   // past the first idle pass (DELAY_IDLE=2): armed
    const t0 = Date.now();
    await dispatch(client, ns, `${ns}-t1`);
    await sleep(2500);
    await dispatch(client, ns, `${ns}-t2`);
    const ls = await waitLaunches(dir, 1, 30_000);
    await sleep(4000);
    expect(/inbox work arrived — settling up to 6s/.test(w.log()), "the settle is logged", w.log().slice(-1200));
    expect(ls.length >= 1 && ls[0].ms - t0 >= 5000, "the launch waits out the settle window", { waited_ms: ls[0] && ls[0].ms - t0 });
    expect(launches(dir).length === 1, "both messages share one session", launches(dir));
    const done = await results(client, ns);
    expect(done.includes(`${ns}-t1`) && done.includes(`${ns}-t2`), "that session handles both tasks", done);
  } finally { await w.stop(); }
}

// ─── F. waking a usage-limit backoff early ─────────────────────────────────────

// A 600 s backoff (WATCHDOG_DELAY_RATE_LIMIT=600, no jitter) that only a wake can end within the case. _rl_wait sleeps in
// ticks of at most 60 s: SIGUSR1 ends the tick at once, a wake file is seen at the end of the first tick (~60 s). All
// sub-cases run in parallel, each with its own WATCHDOG_WAKE_DIR, so the case costs one tick, not one per sub-case.
async function testBackoffWake(client) {
  console.log("\n[F] a usage-limit backoff ends early on SIGUSR1 or a fresh wake file, retries once; a stale file or a USR1 mid-session changes nothing");
  const LONG = { WATCHDOG_DELAY_RATE_LIMIT: "600", WATCHDOG_RATE_LIMIT_MAX_S: "600" };
  const wakeDir = (tag) => { const d = join(SCRATCH, `wake-${tag}`); mkdirSync(d, { recursive: true }); return d; };
  const backingOff = (w) => w.waitFor(/RATE LIMITED — backing off 600s/, 20_000);
  // bash 3.2's -nt compares whole seconds: a touch in the second the backoff mark is made would not count, so touch later.
  const afterMark = () => sleep(2000);
  const doneTasks = async (ns, id) => { const end = Date.now() + 10_000; let r = []; while (Date.now() < end) { r = await results(client, ns); if (r.includes(id)) break; await sleep(200); } return r; };

  const signal = async () => {
    const ns = `rs${TAG}`, dir = freshDir(), wake = wakeDir("usr1");
    await dispatch(client, ns, `${ns}-t1`);
    const w = startWatchdog({ ns, dir, plan: "rl,ok", tasks: `${ns}-t1`, env: { ...LONG, WATCHDOG_WAKE_DIR: wake } });
    try {
      expect(await backingOff(w), "usr1: the rate-limited session backs off 600s", w.log().slice(-1200));
      await afterMark();
      // The documented command: kill -USR1 "$(cat /tmp/watchdog-<worker>-<inbox>.lock)".
      const lock = `/tmp/watchdog-qa-${ns}-qa.lock`;
      const pid = existsSync(lock) ? parseInt(readFileSync(lock, "utf8"), 10) : NaN;
      expect(pid === w.pid, "usr1: the lock file holds the watchdog's PID", { lock, pid, wd: w.pid });
      const t0 = Date.now(); process.kill(pid, "SIGUSR1");
      const ls = await waitLaunches(dir, 2, 20_000);
      expect(/usage-limit backoff ended early \(SIGUSR1\) — retrying the session once/.test(w.log()), "usr1: the early end is logged with its reason", w.log().slice(-1200));
      expect(ls.length >= 2 && ls[1].act === "ok" && ls[1].ms - t0 < 10_000, "usr1: the session is retried within seconds, not after 600s", { waited_ms: ls[1] && ls[1].ms - t0, ls });
      const done = await doneTasks(ns, `${ns}-t1`);
      expect(done.includes(`${ns}-t1`), "usr1: the retried session handles the task", done);
      await sleep(3000);
      expect(launches(dir).length === 2 && w.alive(), "usr1: retried once (2 launches in all), the watchdog keeps running", { ls: launches(dir), alive: w.alive() });
    } finally { await w.stop(); }
  };

  const wakeFile = async (kind) => {
    const ns = `${kind === "ns" ? "rn" : "rk"}${TAG}`, dir = freshDir(), wake = wakeDir(kind);
    const file = join(wake, kind === "ns" ? `ns-${ns}` : "qa");
    await dispatch(client, ns, `${ns}-t1`);
    const w = startWatchdog({ ns, dir, plan: "rl,ok", tasks: `${ns}-t1`, env: { ...LONG, WATCHDOG_WAKE_DIR: wake } });
    try {
      expect(await backingOff(w), `${kind} file: the rate-limited session backs off 600s`, w.log().slice(-1200));
      await afterMark();
      const t0 = Date.now(); writeFileSync(file, "");
      const ls = await waitLaunches(dir, 2, 80_000);
      const why = new RegExp(`usage-limit backoff ended early \\(wake file ${file.replace(/[.*+?^${}()|[\]\\/]/g, "\\$&")}\\)`);
      expect(why.test(w.log()), `${kind} file: the early end is logged with the file`, w.log().slice(-1200));
      expect(ls.length >= 2 && ls[1].act === "ok" && ls[1].ms - t0 < 75_000, `${kind} file: the session is retried at the next tick (<= ~60s), not after 600s`, { waited_ms: ls[1] && ls[1].ms - t0, ls });
      const done = await doneTasks(ns, `${ns}-t1`);
      expect(done.includes(`${ns}-t1`), `${kind} file: the retried session handles the task`, done);
      expect(existsSync(file), `${kind} file: the wake file is not consumed`, file);
      await sleep(3000);
      expect(launches(dir).length === 2, `${kind} file: retried once (2 launches in all)`, launches(dir));
    } finally { await w.stop(); }
  };

  const stale = async () => {
    const ns = `rz${TAG}`, dir = freshDir(), wake = wakeDir("stale");
    // Both names a wake would match, two minutes older than any backoff start.
    const old = new Date(Date.now() - 120_000);
    for (const f of [join(wake, `ns-${ns}`), join(wake, "qa")]) { writeFileSync(f, ""); utimesSync(f, old, old); }
    await dispatch(client, ns, `${ns}-t1`);
    const w = startWatchdog({ ns, dir, plan: "rl,ok", tasks: `${ns}-t1`, env: { ...LONG, WATCHDOG_WAKE_DIR: wake } });
    try {
      expect(await backingOff(w), "stale file: the rate-limited session backs off 600s", w.log().slice(-1200));
      await sleep(70_000);   // past the first 60 s tick, where a fresh file would have ended it
      expect(!/backoff ended early/.test(w.log()) && launches(dir).length === 1, "stale file: wake files older than the backoff start do not end it", { ls: launches(dir), log: w.log().slice(-800) });
    } finally { await w.stop(); }
  };

  const midSession = async () => {
    const ns = `rm${TAG}`, dir = freshDir(), wake = wakeDir("live");
    await dispatch(client, ns, `${ns}-t1`);
    const w = startWatchdog({ ns, dir, plan: "slow", tasks: `${ns}-t1`, env: { ...LONG, WATCHDOG_WAKE_DIR: wake } });
    try {
      const slowLines = () => existsSync(join(dir, "slow")) ? readFileSync(join(dir, "slow"), "utf8") : "";
      const s0 = Date.now() + 20_000; while (Date.now() < s0 && !/^start /m.test(slowLines())) await sleep(100);
      expect(/^start /m.test(slowLines()), "mid-session: the slow session started", w.log().slice(-800));
      await sleep(1500);
      const cut = w.log().length;
      process.kill(w.pid, "SIGUSR1");
      expect(await w.waitFor(/clean exit/, 20_000), "mid-session: the session ends with its own clean exit", w.log().slice(cut));
      const [st, en] = ["start", "end"].map(k => +((slowLines().match(new RegExp(`^${k} (\\d+)`, "m")) || [])[1] || 0));
      expect(en > 0 && en - st >= 5900, "mid-session: the session ran to its end (not cut short)", { start: st, end: en });
      await sleep(4000);
      const after = w.log().slice(cut);
      expect(launches(dir).length === 1, "mid-session: no second session is launched", launches(dir));
      expect(!/crash|exit 138|backoff ended early/i.test(after) && w.alive(), "mid-session: no crash read from the interrupted wait, the watchdog keeps running", after.slice(-1200));
      const done = await doneTasks(ns, `${ns}-t1`);
      expect(done.includes(`${ns}-t1`), "mid-session: the session's result is posted", done);
    } finally { await w.stop(); }
  };

  await Promise.all([signal(), wakeFile("ns"), wakeFile("worker"), stale(), midSession()]);
}

async function main() {
  await startBroker();
  console.log(`[watchdog-ratelimit] broker: ${BASE_URL}  tag: ${TAG}${process.env.RL_TEST_WATCHDOG ? `  watchdog: ${process.env.RL_TEST_WATCHDOG}` : ""}`);
  prepareWatchdogCopy();
  const client = await connect();
  const t0 = Date.now();
  try {
    await testStreak(client);
    await testCurlCfgGone(client);
    await testInboxErrors(client);
    await testResetWait(client);
    await testWakeSettle(client);
    await testBackoffWake(client);
  } finally {
    await client.close().catch(() => {});
    try { for (const f of readdirSync("/tmp")) if (f.startsWith("watchdog-qa-") && f.includes(TAG)) rmSync(join("/tmp", f), { force: true }); } catch {}
    if (ownBroker) ownBroker.kill("SIGTERM");
    rmSync(SCRATCH, { recursive: true, force: true });
  }
  console.log(`\n[watchdog-ratelimit] ${passed} passed, ${failed} failed (${Math.round((Date.now() - t0) / 1000)}s)`);
  process.exit(failed ? 1 : 0);
}

main().catch(e => { console.error("[watchdog-ratelimit] FATAL:", e); if (ownBroker) ownBroker.kill("SIGTERM"); rmSync(SCRATCH, { recursive: true, force: true }); process.exit(1); });
