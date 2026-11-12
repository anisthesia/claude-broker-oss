/**
 * test-ledger-redispatch.js — get_task_ledger when a task_id is dispatched again (core 5b8f298).
 *   A re-dispatch reopens the row: a result, status or question posted between the first and the newest
 *   dispatch belongs to an earlier round and is ignored, the row's worker is the newest dispatch's `to`,
 *   dispatch_count counts every dispatch and dispatch_id/dispatched_at stay the first dispatch's.
 *   A result or status posted after the newest dispatch counts again. A result that only predates the
 *   FIRST dispatch is not a re-dispatch artefact and still counts. Plain-text rows in the inbox and
 *   status channels do not break the ledger.
 *
 * Runs against BROKER_URL (set by run-tests.js; no default) with SHARED_SECRET.
 * Uses throwaway channels prefixed "tlr<run>-" and purges them at the end.
 */
import { scratchBrokerUrl } from "./test-lib/hermetic.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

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

console.log("1. a re-dispatch reopens a finished row");
const d1 = await dispatch("rd-done", "core");
const res1 = await result("rd-done", "core", "PASS — round one");
{
  const { rows } = await ledger();
  assert(rows.get("rd-done")?.state === "done" && rows.get("rd-done")?.result_id === res1, "before the re-dispatch: done with the round-one result", JSON.stringify(rows.get("rd-done")));
}
await dispatch("rd-done", "core");
{
  const { rows, led } = await ledger();
  const t = rows.get("rd-done");
  assert(t?.state === "pending", "after the re-dispatch: pending, not done", JSON.stringify(t));
  assert(t?.result_id === null && t?.summary === null && t?.completed_at === null, "the round-one result is not applied (result_id/summary/completed_at null)", JSON.stringify(t));
  assert(t?.dispatch_count === 2 && t?.dispatch_id === d1, "dispatch_count 2, dispatch_id stays the first dispatch", JSON.stringify(t));
  assert(led.counts.done === 0 && led.counts.pending === 1, "counts follow the row (done 0, pending 1)", JSON.stringify(led.counts));
  const open = (await ledger({ only_open: true })).rows;
  assert(open.has("rd-done"), "only_open lists the reopened task");
}
const res2 = await result("rd-done", "core", "PASS — round two");
{
  const t = (await ledger()).rows.get("rd-done");
  assert(t?.state === "done" && t?.result_id === res2 && t?.summary === "PASS — round two", "a result after the newest dispatch counts again", JSON.stringify(t));
}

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

await call("purge_channels_by_prefix", { prefix: P });
await client.close();
console.log(`\n  passed: ${passed}   failed: ${failed}\n`);
process.exit(failed ? 1 : 0);
