/**
 * test-ledger-redispatch.js — get_task_ledger when a task_id is dispatched again (core 5b8f298, 5f4af88).
 *   A re-dispatch after a PASS result (verification not failed) is a re-ping: the row stays done; redoing a
 *   PASS task takes a new task_id. After a FAIL/SKIP result or a failed verification a re-dispatch reopens
 *   the row: that result, and any status or question posted between the first and the newest dispatch,
 *   belongs to an earlier round and is ignored. The row's worker is the newest dispatch's `to`, dispatch_count
 *   counts every dispatch, dispatch_id/dispatched_at stay the first dispatch's, last_dispatch_id is the newest's.
 *   A result or status posted after the newest dispatch counts again. A result that only predates the
 *   FIRST dispatch is not a re-dispatch artefact and still counts. Plain-text rows in the inbox and
 *   status channels do not break the ledger.
 *   Sections 6-7 (core 6afafbc): the unacknowledged-task flag (row.unacknowledged_min, top-level unacknowledged_count).
 *   LEDGER_UNACKED_MIN is a broker env read per call, so these two sections start their own scratch brokers
 *   (own port + DB under a tmp dir): one with 0.02 (1.2 s) so a task goes stale after a short sleep, one with 0 (off).
 *   Nothing waits for real minutes; a slow host only makes tasks older, which cannot unflag any case below.
 *
 * Runs against BROKER_URL (set by run-tests.js; no default) with SHARED_SECRET.
 * Uses throwaway channels prefixed "tlr<run>-" and purges them at the end.
 */
import { scratchBrokerUrl } from "./test-lib/hermetic.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { startScratchBroker } from "./test-lib-broker.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const BROKER_URL = scratchBrokerUrl();
const SECRET     = process.env.SHARED_SECRET || "";
const RUN        = Date.now().toString(36);
const P          = `tlr${RUN}-`;
const hdr        = SECRET ? { Authorization: `Bearer ${SECRET}` } : {};

let passed = 0, failed = 0;
function assert(cond, label, extra = "") {
  if (cond) { passed++; console.log(`  ✓ ${label}`); }
  else      { failed++; console.log(`  ✗ ${label}${extra ? ": " + extra : ""}`); }
}

const client = new Client({ name: "test-ledger-redispatch", version: "1.0" });
await client.connect(new StreamableHTTPClientTransport(new URL(BROKER_URL), { requestInit: { headers: hdr } }));
const call = async (name, args) => { const r = await client.callTool({ name, arguments: args }); return { text: r.content?.[0]?.text ?? "", isError: !!r.isError }; };
const sendRaw = async (channel, sender, content) => {
  const r = await call("send_message", { channel, sender, content });
  if (r.isError) throw new Error(`send to ${channel} failed: ${r.text}`);
  return Number(/#(\d+)/.exec(r.text)?.[1]);
};
const send   = (channel, sender, obj) => sendRaw(channel, sender, JSON.stringify(obj));
const status = `${P}status`;
const dispatch = (id, to) => send(`${P}${to}`, "orchestrator", { type: "task", task_id: id, from: "orchestrator", to, subject: `s ${id}` });
const result   = (id, from, summary) => send(status, from, { type: "result", task_id: id, from, to: "orchestrator", subject: `s ${id}`, summary });
const progress = (id, from) => send(status, from, { type: "status", task_id: id, from, to: "orchestrator", subject: `working ${id}` });
const ask      = (id, from) => send(status, from, { type: "question", task_id: id, from, to: "orchestrator", subject: `q ${id}` });
const ledger = async (extra = {}) => {
  const r = await call("get_task_ledger", { status_channel: status, prefix: P, ...extra });
  assert(!r.isError, "get_task_ledger does not error", r.text.slice(0, 200));
  const led = JSON.parse(r.text);
  return { led, rows: new Map(led.tasks.map(t => [t.task_id, t])) };
};

console.log(`\n[test-ledger-redispatch] url=${BROKER_URL} prefix=${P}\n`);

const BASE = BROKER_URL.replace(/\/mcp\/?$/, "");
const verify = async (resultId, checkStatus) => {
  const r = await fetch(`${BASE}/verifications`, { method: "POST", headers: { ...hdr, "content-type": "application/json" },
    body: JSON.stringify({ status_channel: status, result_id: resultId, checks: [{ name: "test", status: checkStatus, exit_code: checkStatus === "PASS" ? 0 : 1 }] }) });
  if (!r.ok) throw new Error(`POST /verifications ${r.status}: ${await r.text()}`);
};

console.log("1a. a re-dispatch after a PASS result is a re-ping: the row stays done (core 5f4af88)");
const d1 = await dispatch("rd-done", "core");
const res1 = await result("rd-done", "core", "PASS — round one");
{
  const { rows } = await ledger();
  const t = rows.get("rd-done");
  assert(t?.state === "done" && t?.result_id === res1, "before the re-ping: done with the round-one result", JSON.stringify(t));
  assert(t?.last_dispatch_id === d1, "a single dispatch: last_dispatch_id = dispatch_id", JSON.stringify(t));
}
const d1b = await dispatch("rd-done", "core");
{
  const { rows, led } = await ledger();
  const t = rows.get("rd-done");
  assert(t?.state === "done", "after the re-ping: still done, not pending", JSON.stringify(t));
  assert(t?.result_id === res1 && t?.summary === "PASS — round one" && t?.completed_at !== null, "the PASS result is still applied", JSON.stringify(t));
  assert(t?.dispatch_count === 2 && t?.dispatch_id === d1 && t?.last_dispatch_id === d1b, "dispatch_count 2, dispatch_id first, last_dispatch_id newest", JSON.stringify(t));
  assert(led.counts.done === 1 && led.counts.pending === 0, "counts follow the row (done 1, pending 0)", JSON.stringify(led.counts));
  const open = (await ledger({ only_open: true })).rows;
  assert(!open.has("rd-done"), "only_open does not list the re-pinged PASS task");
}
const d1c = await dispatch("rd-done", "core");
{
  const t = (await ledger()).rows.get("rd-done");
  assert(t?.state === "done" && t?.result_id === res1 && t?.dispatch_count === 3 && t?.last_dispatch_id === d1c, "a second re-ping: still done, count 3, last_dispatch_id follows", JSON.stringify(t));
}

console.log("\n1b. a re-dispatch after a FAIL result reopens the row");
const d2 = await dispatch("rd-fail", "core");
await result("rd-fail", "core", "FAIL — round one");
{
  const t = (await ledger()).rows.get("rd-fail");
  assert(t?.state === "failed", "before the re-dispatch: the FAIL result applies", JSON.stringify(t));
}
const d2b = await dispatch("rd-fail", "core");
{
  const { rows } = await ledger();
  const t = rows.get("rd-fail");
  assert(t?.state === "pending", "after the re-dispatch: pending", JSON.stringify(t));
  assert(t?.result_id === null && t?.summary === null && t?.completed_at === null, "the FAIL result is not applied (result_id/summary/completed_at null)", JSON.stringify(t));
  assert(t?.dispatch_count === 2 && t?.dispatch_id === d2 && t?.last_dispatch_id === d2b, "reopened row: dispatch_id first, last_dispatch_id = newest dispatch", JSON.stringify(t));
  assert((await ledger({ only_open: true })).rows.get("rd-fail")?.last_dispatch_id === d2b, "only_open lists the reopened task with last_dispatch_id");
}
const res2 = await result("rd-fail", "core", "PASS — round two");
{
  const t = (await ledger()).rows.get("rd-fail");
  assert(t?.state === "done" && t?.result_id === res2 && t?.summary === "PASS — round two", "a result after the newest dispatch counts again", JSON.stringify(t));
}

console.log("\n1c. a re-dispatch after a SKIP result reopens the row");
await dispatch("rd-skip", "core");
await result("rd-skip", "core", "SKIP — blocked on core");
const d3b = await dispatch("rd-skip", "core");
{
  const t = (await ledger()).rows.get("rd-skip");
  assert(t?.state === "pending" && t?.result_id === null && t?.last_dispatch_id === d3b, "SKIP then re-dispatch: pending, result dropped, last_dispatch_id newest", JSON.stringify(t));
}

console.log("\n1d. failed verification reopens a PASS row on re-dispatch; a passed one does not");
try {
  await dispatch("rd-vfail", "core");
  const rv = await result("rd-vfail", "core", "PASS — claims green");
  await verify(rv, "FAIL");
  const d4b = await dispatch("rd-vfail", "core");
  const t = (await ledger()).rows.get("rd-vfail");
  assert(t?.state === "pending" && t?.result_id === null && t?.last_dispatch_id === d4b, "PASS + failed verification, re-dispatched: pending", JSON.stringify(t));
  await dispatch("rd-vpass", "core");
  const rp = await result("rd-vpass", "core", "PASS — verified");
  await verify(rp, "PASS");
  await dispatch("rd-vpass", "core");
  const u = (await ledger()).rows.get("rd-vpass");
  assert(u?.state === "done" && u?.result_id === rp && u?.verified === true, "PASS + passed verification, re-pinged: stays done, verified true", JSON.stringify(u));
} catch (e) { assert(false, "section 1d ran", String(e?.message ?? e).slice(0, 400)); }

console.log("\n2. worker is the newest dispatch's `to`");
await dispatch("rd-move", "core");
await dispatch("rd-move", "docs");
{
  const t = (await ledger()).rows.get("rd-move");
  assert(t?.worker === "docs" && t?.dispatch_count === 2, "re-dispatched core -> docs: worker docs", JSON.stringify(t));
}

console.log("\n3. status and question from the earlier round are ignored");
await dispatch("rd-stale", "core");
await progress("rd-stale", "core");
await ask("rd-stale", "core");
await dispatch("rd-stale", "core");
{
  const t = (await ledger()).rows.get("rd-stale");
  assert(t?.state === "pending", "stale status + stale question: pending (not in-progress, not blocked)", JSON.stringify(t));
  assert(t?.last_status === null, "stale status is not last_status", JSON.stringify(t?.last_status));
  assert(t?.open_question === null, "stale question is not open_question", JSON.stringify(t?.open_question));
}
await progress("rd-stale", "core");
{
  const t = (await ledger()).rows.get("rd-stale");
  assert(t?.state === "in-progress" && t?.last_status?.id, "a status after the newest dispatch counts", JSON.stringify(t));
}
const qid = await ask("rd-stale", "core");
{
  const t = (await ledger()).rows.get("rd-stale");
  assert(t?.state === "blocked" && t?.open_question?.id === qid, "a question after the newest dispatch blocks the row", JSON.stringify(t));
}

console.log("\n4. a result before the FIRST dispatch is not an earlier round");
const early = await result("rd-early", "core", "PASS — posted before any dispatch");
await dispatch("rd-early", "core");
{
  const t = (await ledger()).rows.get("rd-early");
  assert(t?.state === "done" && t?.result_id === early, "result older than the only dispatch still counts", JSON.stringify(t));
}

console.log("\n5. plain-text rows do not break the ledger");
await sendRaw(`${P}core`, "orchestrator", "plain text on an inbox, not JSON");
await sendRaw(status, "core", "plain text on the status channel");
await sendRaw(`${P}core`, "orchestrator", "{ broken json");
{
  const { rows } = await ledger();
  assert(rows.get("rd-done")?.state === "done" && rows.get("rd-move")?.worker === "docs", "rows unchanged with plain-text rows present");
}

// ── 6-7: the unacknowledged flag, on brokers with their own LEDGER_UNACKED_MIN ──
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const ROOT = dirname(fileURLToPath(import.meta.url));
const tmp = mkdtempSync(join(tmpdir(), "ledger-unacked-"));
const extra = [];
async function brokerWith(label, minutes) {
  const h = await startScratchBroker({ root: ROOT, env: (port) => {
    const e = { ...process.env };
    for (const k of Object.keys(e)) if (/^(WATCHDOG|BROKER|FOLLOWUP|VERIFY|VERIFIER|ORCHESTRATOR)_/.test(k) || ["PORT", "DB_PATH", "TEST_PORT", "LEDGER_UNACKED_MIN"].includes(k)) delete e[k];
    return { ...e, PORT: String(port), DB_PATH: join(tmp, `${label}.db`), SHARED_SECRET: SECRET, ADMIN_SECRET: `${SECRET}-a`, LEDGER_UNACKED_MIN: String(minutes),
      DOTENV_CONFIG_PATH: "/dev/null", WORKERS_CONFIG: "", WORKERS_TMUX_SESSION: "", PRUNE_EXEMPT: "" };
  } });
  const c = new Client({ name: `test-ledger-unacked-${label}`, version: "1.0" });
  await c.connect(new StreamableHTTPClientTransport(new URL(`${h.base}/mcp`), { requestInit: { headers: hdr } }));
  extra.push({ h, c });
  const cl = async (name, args) => { const r = await c.callTool({ name, arguments: args }); return { text: r.content?.[0]?.text ?? "", isError: !!r.isError }; };
  const put = async (channel, sender, obj) => { const r = await cl("send_message", { channel, sender, content: JSON.stringify(obj) }); if (r.isError) throw new Error(r.text); return Number(/#(\d+)/.exec(r.text)?.[1]); };
  const disp = (id, to) => put(`${P}${to}`, "orchestrator", { type: "task", task_id: id, from: "orchestrator", to, subject: `s ${id}` });
  const prog = (id, from) => put(status, from, { type: "status", task_id: id, from, to: "orchestrator", subject: `working ${id}` });
  const beat = (from, state) => put(`${P}telemetry`, from, { type: "heartbeat", from, activity: { state } });
  const led = async () => { const r = await cl("get_task_ledger", { status_channel: status, prefix: P }); assert(!r.isError, "get_task_ledger does not error", r.text.slice(0, 200)); const l = JSON.parse(r.text); return { l, rows: new Map(l.tasks.map(t => [t.task_id, t])) }; };
  return { disp, prog, beat, led };
}
const flagged = (t) => !!t && Number.isInteger(t.unacknowledged_min) && t.unacknowledged_min >= 0;
const unflagged = (t) => !!t && !("unacknowledged_min" in t);

console.log("\n6. unacknowledged flag (LEDGER_UNACKED_MIN=0.02)");
try {
  const A = await brokerWith("on", 0.02);
  await A.disp("ua-stale", "w-stale");                                   // nothing ever acknowledges it
  await A.disp("ua-run", "w-busy"); await A.prog("ua-run", "w-busy");    // in progress
  await A.disp("ua-queued", "w-busy");                                   // queued behind ua-run
  await A.disp("ua-live", "w-live"); await A.beat("w-live", "working");  // live session, heartbeat after the dispatch
  await A.disp("ua-end", "w-end"); await A.beat("w-end", "working"); await A.beat("w-end", "session-end"); // newest beat is session-end
  await A.disp("ua-idle", "w-idle"); await A.beat("w-idle", "idle-exit");
  await sleep(1800);                                                     // > 1.2 s threshold; a slower host only ages them more
  const { l, rows } = await A.led();
  const st = rows.get("ua-stale");
  assert(flagged(st) && st.state === "pending", "a stale pending task nobody acknowledged gets an integer unacknowledged_min", JSON.stringify(st));
  assert(unflagged(rows.get("ua-run")) && rows.get("ua-run")?.state === "in-progress", "the in-progress task has no unacknowledged_min", JSON.stringify(rows.get("ua-run")));
  assert(unflagged(rows.get("ua-queued")) && rows.get("ua-queued")?.state === "pending", "a task queued behind the same worker's in-progress task is not flagged", JSON.stringify(rows.get("ua-queued")));
  assert(unflagged(rows.get("ua-live")), "a worker with a live 'working' heartbeat newer than the dispatch is not flagged", JSON.stringify(rows.get("ua-live")));
  assert(flagged(rows.get("ua-end")), "a session-end heartbeat does not count as live (task flagged)", JSON.stringify(rows.get("ua-end")));
  assert(flagged(rows.get("ua-idle")), "an idle-exit heartbeat does not count as live (task flagged)", JSON.stringify(rows.get("ua-idle")));
  assert(l.unacknowledged_count === 3 && l.tasks.filter(flagged).length === 3, "unacknowledged_count (3) equals the flagged rows", JSON.stringify({ n: l.unacknowledged_count, rows: l.tasks.filter(flagged).map(t => t.task_id) }));
  await A.prog("ua-stale", "w-stale");                                   // now acknowledged
  const after = await A.led();
  assert(unflagged(after.rows.get("ua-stale")) && after.l.unacknowledged_count === 2, "a status on the task clears its flag (count 2)", JSON.stringify({ n: after.l.unacknowledged_count, t: after.rows.get("ua-stale") }));
  await A.beat("w-end", "working");                                      // a fresh live heartbeat, newer than the dispatch
  const live2 = await A.led();
  assert(unflagged(live2.rows.get("ua-end")) && live2.l.unacknowledged_count === 1, "a working heartbeat after the session-end one makes that worker live (count 1)", JSON.stringify({ n: live2.l.unacknowledged_count }));
} catch (e) { assert(false, "section 6 ran", String(e?.message ?? e).slice(0, 400)); }

console.log("\n7. LEDGER_UNACKED_MIN=0 turns the flag off; unflagged rows carry no key");
try {
  const B = await brokerWith("off", 0);
  await B.disp("ua-off", "w-stale");
  await B.disp("ua-off-2", "w-other");
  await sleep(1800);
  const { l, rows } = await B.led();
  assert(rows.get("ua-off")?.state === "pending" && rows.get("ua-off-2")?.state === "pending", "both tasks are old and still pending", JSON.stringify(l.counts));
  assert(l.tasks.every(unflagged), "no row has an unacknowledged_min key", JSON.stringify(l.tasks));
  assert(l.unacknowledged_count === 0, "unacknowledged_count is 0 (present, not omitted)", JSON.stringify(l.unacknowledged_count));
} catch (e) { assert(false, "section 7 ran", String(e?.message ?? e).slice(0, 400)); }
for (const { h, c } of extra) { try { await c.close(); } catch {} h.proc.kill("SIGKILL"); }
rmSync(tmp, { recursive: true, force: true });

await call("purge_channels_by_prefix", { prefix: P });
await client.close();
console.log(`\n  passed: ${passed}   failed: ${failed}\n`);
process.exit(failed ? 1 : 0);
