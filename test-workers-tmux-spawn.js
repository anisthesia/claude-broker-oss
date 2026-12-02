#!/usr/bin/env node
// GET /workers, list_workers and /dashboard in tmux mode: at most ONE tmux spawn per request for any
// number of worker defs (cb-2026-11-14-workers-list-async). Before, each request ran a spawnSync
// `list-windows` per def plus a `display-message` per running one (~200+ on the live broker), which
// blocked the event loop for seconds.
//
// A stub TMUX_BIN appends each call's argv to a log and answers from a fixture file of
// "<window>\t<pid>" lines (the session's windows); FAKE_NO_SESSION makes list-windows exit 1.
// Runs its own scratch broker (own PORT/DB_PATH); never touches the live one.
import "./test-lib/hermetic.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { mkdtempSync, writeFileSync, readFileSync, chmodSync, existsSync, rmSync } from "fs";
import { tmpdir } from "os";
import { dirname, join } from "path";
import { fileURLToPath } from "url";
import { startScratchBroker } from "./test-lib-broker.js";

const ROOT = dirname(fileURLToPath(import.meta.url));
const N_DEFS = 200;
const SESSION = "spawn-test";
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

let pass = 0, fail = 0;
function expect(cond, label, detail) {
  if (cond) { pass++; console.log(`  PASS  ${label}`); }
  else { fail++; console.log(`  FAIL  ${label}${detail !== undefined ? `\n        ${String(detail).slice(0, 600)}` : ""}`); }
  return cond;
}

const tmp = mkdtempSync(join(tmpdir(), "cb-tmux-spawn-"));
const callLog = join(tmp, "tmux-calls.log");
const fixture = join(tmp, "windows.tsv");
const noSession = join(tmp, "no-session");
const noUtf8 = join(tmp, "no-utf8"); // FAKE_NO_UTF8: tmux without a UTF-8 locale prints the format tab as "_"
const tmux = join(tmp, "fake-tmux");
// One line per call: the argv joined by spaces. new-window/kill-window edit the fixture so a later
// list-windows sees the change (pid for a new window: 50000 + line count).
writeFileSync(tmux, `#!/usr/bin/env bash
echo "$*" >> "${callLog}"
case "$1" in
  -V) echo "tmux 3.4" ;;
  has-session|new-session) exit 0 ;;
  list-windows) [ -e "${noSession}" ] && { echo "can't find session: ${SESSION}" >&2; exit 1; }
    case "$*" in *pane_pid*) if [ -e "${noUtf8}" ]; then tr '\\t' '_' < "${fixture}" 2>/dev/null; else cat "${fixture}" 2>/dev/null; fi ;; *) cut -f1 "${fixture}" 2>/dev/null ;; esac ;;
  display-message) t="\${3#*:}"; awk -F'\\t' -v n="$t" '$1==n{print $2; f=1} END{exit !f}' "${fixture}" ;;
  new-window) shift; name=""; while [[ $# -gt 0 ]]; do case "$1" in -n) name="$2"; shift 2 ;; -t|-e) shift 2 ;; *) shift ;; esac; done
    n=$(wc -l < "${fixture}" | tr -d ' '); printf '%s\\t%s\\n' "$name" "$((50000 + n))" >> "${fixture}" ;;
  kill-window) t="\${3#*:}"; awk -F'\\t' -v n="$t" '$1!=n' "${fixture}" > "${fixture}.tmp" && mv "${fixture}.tmp" "${fixture}" ;;
  *) exit 0 ;;
esac
`);
chmodSync(tmux, 0o755);
const stubWatchdog = join(tmp, "stub-watchdog");
writeFileSync(stubWatchdog, "#!/usr/bin/env bash\nexit 0\n");
chmodSync(stubWatchdog, 0o755);

const names = Array.from({ length: N_DEFS }, (_, i) => `w${String(i).padStart(3, "0")}`);
const cfg = join(tmp, "workers.json");
const UTF8_DEFS = ["cb_x_1", "core"]; // section 8: a name holding "_" and a plain one
const TOTAL = N_DEFS + UTF8_DEFS.length;
writeFileSync(cfg, JSON.stringify([...names, ...UTF8_DEFS].map(n => ({ name: n, ns: "tsp", args: [n] }))));
// Three of the 200 run: w000, w007, w199 (plus a window that is not a worker).
writeFileSync(fixture, "w000\t41000\nw007\t41007\nw199\t41199\nzsh\t40000\n");

const calls = () => existsSync(callLog) ? readFileSync(callLog, "utf8").split("\n").filter(Boolean) : [];
const resetCalls = () => writeFileSync(callLog, "");
const secret = `tsp-${process.pid}-${Date.now().toString(36)}`;
const H = { authorization: `Bearer ${secret}` };

const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(WATCHDOG|BROKER|ORCHESTRATOR|RUNNER|WORKERS)_/.test(k) && !["PORT", "DB_PATH", "ADMIN_SECRET", "TMUX_BIN"].includes(k)));
let log = "";
const h = await startScratchBroker({ root: ROOT, onData: d => { log += d; }, env: (port) => ({ ...env, DOTENV_CONFIG_PATH: "/dev/null",
  PORT: String(port), DB_PATH: join(tmp, "b.db"), SHARED_SECRET: secret, WATCHDOG_BIN: stubWatchdog, WORKERS_CONFIG: cfg,
  WORKERS_LOG_DIR: join(tmp, "logs"), WORKERS_TMUX_SESSION: SESSION, TMUX_BIN: tmux, PRUNE_EXEMPT: "" }) });

const getWorkers = async () => {
  const r = await fetch(`${h.base}/workers`, { headers: H });
  return { status: r.status, body: await r.json() };
};
const byName = (body) => Object.fromEntries(body.map(w => [w.name, w]));
const TTL_WAIT = 3200; // just past the 3s snapshot TTL

try {
  console.log(`\n1. GET /workers with ${N_DEFS} defs (tmux mode)`);
  await sleep(TTL_WAIT); resetCalls();
  let r = await getWorkers();
  let c = calls();
  expect(r.status === 200 && r.body.length === TOTAL, `200 with ${TOTAL} rows`, `${r.status} ${JSON.stringify(r.body).slice(0, 200)}`);
  expect(c.length === 1 && /^list-windows -t spawn-test -F #\{window_name\}\t#\{pane_pid\}$/.test(c[0]),
    "exactly 1 tmux spawn per request: one list-windows for all defs", `${c.length} calls: ${c.slice(0, 5).join(" | ")}`);
  console.log(`        spawns_per_request: ${c.length} (${N_DEFS} defs, 3 running)`);
  let w = byName(r.body);
  expect(w.w000.running && w.w000.pid === 41000 && w.w007.pid === 41007 && w.w199.pid === 41199 && w.w000.tmux === `${SESSION}:w000`,
    "running defs report their window's pane pid and tmux target", JSON.stringify([w.w000, w.w007, w.w199]));
  expect(!w.w001.running && w.w001.pid === null && !("tmux" in w.w001) && w.w001.stopped_on_purpose === null,
    "a def without a window: stopped, pid null, response shape unchanged", JSON.stringify(w.w001));
  expect(r.body.filter(x => x.running).length === 3, "only the 3 fixture windows count as running (the non-worker window is ignored)");
  const keys = Object.keys(w.w000).sort().join(",");
  expect(keys === "args,model,name,ns,pid,running,startedAt,stopped_on_purpose,tmux", "row fields unchanged", keys);

  console.log("\n2. Cache: inside the TTL and concurrent requests");
  resetCalls();
  r = await getWorkers();
  expect(r.status === 200 && calls().length === 0, "second GET inside the 3s TTL: 0 tmux spawns", calls().join(" | "));
  await sleep(TTL_WAIT); resetCalls();
  const many = await Promise.all(Array.from({ length: 5 }, getWorkers));
  expect(many.every(x => x.status === 200 && x.body.length === TOTAL) && calls().length === 1,
    "5 concurrent GETs after the TTL share 1 tmux spawn", `${calls().length} calls`);

  console.log("\n3. Event loop stays free while tmux runs");
  const t0 = Date.now(); await fetch(`${h.base}/health`); const healthMs = Date.now() - t0;
  expect(healthMs < 1000, `/health answers promptly (${healthMs}ms)`);

  console.log("\n4. start/stop invalidate the cache");
  r = await fetch(`${h.base}/workers/w050/start`, { method: "POST", headers: { ...H, "content-type": "application/json" }, body: "{}" });
  const started = await r.json();
  expect(r.status === 200 && started.ok && started.pid === 50004, "POST start w050 → 200 with the new window's pid", JSON.stringify(started) + log.slice(-300));
  resetCalls();
  r = await getWorkers(); w = byName(r.body);
  expect(w.w050.running && w.w050.pid === 50004 && typeof w.w050.startedAt === "number" && calls().length === 1,
    "next GET (inside the old TTL) shows w050 running with pid + startedAt: cache was invalidated", `${JSON.stringify(w.w050)} calls=${calls().length}`);
  r = await fetch(`${h.base}/workers/w050/stop`, { method: "POST", headers: H });
  expect(r.status === 200, "POST stop w050 → 200", await r.text());
  r = await getWorkers(); w = byName(r.body);
  expect(!w.w050.running && w.w050.pid === null && w.w050.stopped_on_purpose?.via === "rest",
    "next GET shows w050 stopped (stopped_on_purpose via rest)", JSON.stringify(w.w050));

  console.log("\n5. list_workers MCP tool");
  const transport = new StreamableHTTPClientTransport(new URL(`${h.base}/mcp`), { requestInit: { headers: { Authorization: `Bearer ${secret}` } } });
  const client = new Client({ name: "tsp", version: "1.0.0" });
  await client.connect(transport);
  try {
    await client.callTool({ name: "start_worker", arguments: { name: "w060" } });
    resetCalls();
    const lw = await client.callTool({ name: "list_workers", arguments: {} });
    const text = lw.content?.[0]?.text || "";
    const line = (n) => text.split("\n").find(l => l.startsWith(`${n}\t`)) || "";
    expect(/^w060\trunning {2}pid=\d+ {2}uptime=\d+s {2}tmux=spawn-test:w060$/.test(line("w060")),
      "list_workers: started worker shows pid, uptime and tmux target", line("w060"));
    expect(/^w000\trunning {2}pid=41000 {2}uptime=\? {2}tmux=spawn-test:w000$/.test(line("w000")),
      "list_workers: a window the broker did not start shows its pid, uptime ?", line("w000"));
    expect(line("w001") === "w001\tstopped" && line("w050").startsWith("w050\tstopped  stopped_on_purpose="),
      "list_workers: stopped rows unchanged (incl. stopped_on_purpose)", `${line("w001")} | ${line("w050")}`);
    expect(calls().length === 1 && calls()[0].startsWith("list-windows"), `list_workers over ${N_DEFS} defs: 1 tmux spawn`, calls().join(" | "));
    resetCalls();
    await client.callTool({ name: "stop_worker", arguments: { name: "w060" } });
    const lw2 = await client.callTool({ name: "list_workers", arguments: {} });
    expect((lw2.content?.[0]?.text || "").split("\n").find(l => l.startsWith("w060\t"))?.startsWith("w060\tstopped"),
      "list_workers after stop_worker: stopped (cache invalidated)");
  } finally { await client.close().catch(() => {}); }

  console.log("\n6. /dashboard");
  await sleep(TTL_WAIT); resetCalls();
  r = await fetch(`${h.base}/dashboard?token=${encodeURIComponent(secret)}`);
  const html = await r.text();
  expect(r.status === 200 && /<!DOCTYPE html>/.test(html), "/dashboard renders 200", `${r.status} ${html.slice(0, 200)}`);
  expect(calls().filter(l => !l.startsWith("list-windows")).length === 0 && calls().length <= 1,
    "/dashboard: at most 1 tmux spawn (list-windows), none per worker row", calls().join(" | "));

  console.log("\n7. No tmux session → nothing running, not an error");
  writeFileSync(noSession, "");
  await sleep(TTL_WAIT); resetCalls();
  r = await getWorkers();
  expect(r.status === 200 && r.body.length === TOTAL && r.body.every(x => !x.running && x.pid === null) && calls().length === 1,
    "list-windows exit 1 → 200, every worker stopped, 1 spawn", `${r.status} running=${r.body.filter?.(x => x.running).length} calls=${calls().length}`);
  rmSync(noSession);

  console.log("\n8. No UTF-8 locale: tmux prints the format tab as '_' (launchd); list and start must agree");
  writeFileSync(noUtf8, "");
  writeFileSync(fixture, "cb_x_1\t50001\ncore\t50002\nzsh\t40000\n");
  await sleep(TTL_WAIT); resetCalls();
  r = await getWorkers(); w = byName(r.body);
  expect(calls().length === 1 && /^list-windows .*#\{pane_pid\}$/.test(calls()[0]), "still exactly 1 list-windows spawn", calls().join(" | "));
  expect(w.core?.running === true && w.core.pid === 50002 && w.core.tmux === `${SESSION}:core`,
    "GET /workers: plain 'core' running with pid 50002", JSON.stringify(w.core));
  expect(w.cb_x_1?.running === true && w.cb_x_1.pid === 50001,
    "GET /workers: 'cb_x_1' (name holds '_') running with pid 50001", JSON.stringify(w.cb_x_1));
  expect(r.body.filter(x => x.running).length === 2 && !w.w000.running, "only the two fixture workers run (zsh ignored, w000 gone)",
    r.body.filter(x => x.running).map(x => x.name).join(","));
  const t2 = new StreamableHTTPClientTransport(new URL(`${h.base}/mcp`), { requestInit: { headers: { Authorization: `Bearer ${secret}` } } });
  const c2 = new Client({ name: "tsp8", version: "1.0.0" });
  await c2.connect(t2);
  try {
    const lw = await c2.callTool({ name: "list_workers", arguments: {} });
    const text = lw.content?.[0]?.text || "";
    const line = (n) => text.split("\n").find(l => l.startsWith(`${n}\t`)) || "";
    expect(/^core\trunning {2}pid=50002 /.test(line("core")) && /^cb_x_1\trunning {2}pid=50001 /.test(line("cb_x_1")),
      "list_workers: both report running with the right pid", `${line("core")} | ${line("cb_x_1")}`);
  } finally { await c2.close().catch(() => {}); }
  for (const [n, pid] of [["core", 50002], ["cb_x_1", 50001]]) {
    r = await fetch(`${h.base}/workers/${n}/start`, { method: "POST", headers: { ...H, "content-type": "application/json" }, body: "{}" });
    const b = await r.json().catch(() => ({}));
    expect(r.status === 409 && String(b.error).includes(`pid ${pid})`), `POST start ${n}: 409 with the same pid ${pid} as the list`, `${r.status} ${JSON.stringify(b)}`);
  }
  rmSync(noUtf8);
} catch (e) {
  expect(false, "suite threw", e.stack || e.message);
} finally {
  h.proc.kill("SIGTERM");
  await new Promise(r => h.proc.once("close", r));
  rmSync(tmp, { recursive: true, force: true });
}

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
