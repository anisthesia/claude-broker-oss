/**
 * test-guards.js — durable-channel guards (2026-10-01).
 *   purge_channel on a PRUNE_EXEMPT channel: refused without force; refused with force but no/wrong
 *     admin_token; allowed with force + admin_token = ADMIN_SECRET
 *   purge_channels_by_prefix: still skips exempt channels; prefix is LIKE-escaped
 *   delete_message on an exempt channel: refused without sender / with another sender; own sender ok
 *   non-exempt channels: unchanged
 *   sender binding (6a86ddf): on a connection with ?as= every write tool refuses a sender other than as=; no as= is
 *     unchanged; upsert_heartbeat is refused on an exempt channel; delete_message on an exempt channel works only for
 *     the row's own sender (the connection's as=), and the refusal never names that sender
 *
 * Expects the broker to list TEST_EXEMPT_CHANNEL (default "tst-exempt") in PRUNE_EXEMPT and to have
 * ADMIN_SECRET set to the value in env ADMIN_SECRET — run-tests.js arranges both.
 */
import { scratchBrokerUrl } from "./test-lib/hermetic.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

const BROKER_URL = scratchBrokerUrl();
const HTTP       = BROKER_URL.replace(/\/mcp$/, "");
const SECRET     = process.env.SHARED_SECRET || "";
const ADMIN      = process.env.ADMIN_SECRET || "";
const EXEMPT     = process.env.TEST_EXEMPT_CHANNEL || "tst-exempt";
const RUN        = Date.now().toString(36);
const P          = `tgrd${RUN}-`;
const hdr        = SECRET ? { Authorization: `Bearer ${SECRET}` } : {};

let passed = 0, failed = 0;
function assert(cond, label, extra = "") {
  if (cond) { passed++; console.log(`  ✓ ${label}`); }
  else      { failed++; console.log(`  ✗ ${label}${extra ? ": " + String(extra).slice(0, 300) : ""}`); }
}
const client = new Client({ name: "test-guards", version: "1.0" });
await client.connect(new StreamableHTTPClientTransport(new URL(BROKER_URL), { requestInit: { headers: hdr } }));
const call = async (name, args) => { const r = await client.callTool({ name, arguments: args }); return { text: r.content?.[0]?.text ?? "", isError: !!r.isError }; };
const send = async (channel, sender, obj) => {
  const r = await call("send_message", { channel, sender, content: JSON.stringify(obj) });
  return parseInt((r.text.match(/#(\d+)/) || [])[1], 10);
};
const count = async (channel) => { const r = await call("read_messages", { channel, limit: 500 }); return [...r.text.matchAll(/^\[#\d+\]/gm)].length; };

console.log(`\n[test-guards] url=${BROKER_URL} exempt=${EXEMPT} admin=${ADMIN ? "set" : "UNSET"}\n`);
if (!ADMIN) console.log("  (ADMIN_SECRET not in env — the force+admin_token success case will be skipped)");

// Precondition: EXEMPT must really be exempt on this broker, otherwise the suite proves nothing.
{
  const r = await call("purge_channel", { channel: EXEMPT });
  assert(r.isError && /PRUNE_EXEMPT/.test(r.text), `precondition: '${EXEMPT}' is in the broker's PRUNE_EXEMPT`, r.text);
}

console.log("\n1. purge_channel on an exempt channel");
{
  const before = await count(EXEMPT);
  const id = await send(EXEMPT, "worker-a", { type: "finding", subject: "keep me", summary: "durable" });
  const r1 = await call("purge_channel", { channel: EXEMPT, force: true });
  assert(r1.isError && /admin_token|ADMIN_SECRET/.test(r1.text), "force=true without admin_token → refused", r1.text);
  const r2 = await call("purge_channel", { channel: EXEMPT, force: true, admin_token: "wrong" });
  assert(r2.isError, "force=true with wrong admin_token → refused", r2.text);
  const r3 = await call("purge_channel", { channel: EXEMPT, admin_token: ADMIN || "x" });
  assert(r3.isError, "admin_token without force → refused", r3.text);
  assert((await count(EXEMPT)) === before + 1, "nothing was deleted by the refused calls");
  if (ADMIN) {
    const r4 = await call("purge_channel", { channel: EXEMPT, force: true, admin_token: ADMIN, older_than_ms: 1 });
    await new Promise(r => setTimeout(r, 5));
    assert(!r4.isError && /Pruned/.test(r4.text), "force=true + correct admin_token → allowed", r4.text);
  }
  await call("delete_message", { channel: EXEMPT, id, sender: "worker-a" }).catch(() => {});
}

console.log("\n2. delete_message on an exempt channel");
{
  const id = await send(EXEMPT, "worker-a", { type: "finding", subject: "mine", summary: "x" });
  const r1 = await call("delete_message", { channel: EXEMPT, id });
  assert(r1.isError && /Only its sender/.test(r1.text) && /resolved/.test(r1.text), "no sender → refused, points to type:resolved", r1.text);
  const r2 = await call("delete_message", { channel: EXEMPT, id, sender: "worker-b" });
  assert(r2.isError && /was not posted by 'worker-b'/.test(r2.text) && !/worker-a/.test(r2.text), "another sender → refused, does not name the real sender (it would tell the caller whom to claim)", r2.text);
  const r3 = await call("delete_message", { channel: EXEMPT, id, sender: "worker-a" });
  assert(!r3.isError && /Deleted/.test(r3.text), "own sender → deleted", r3.text);
  const r4 = await call("delete_message", { channel: EXEMPT, id: 999999999, sender: "worker-a" });
  assert(r4.isError && /not found/.test(r4.text), "unknown id → not found (not a guard refusal)", r4.text);
}

console.log("\n3. non-exempt channels unchanged");
{
  const ch = `${P}plain`;
  const id = await send(ch, "worker-a", { type: "note", subject: "x" });
  const r1 = await call("delete_message", { channel: ch, id });
  assert(!r1.isError, "delete without sender works on a normal channel", r1.text);
  await send(ch, "worker-a", { type: "note", subject: "y" });
  const r2 = await call("purge_channel", { channel: ch });
  assert(!r2.isError && /Purged 1/.test(r2.text), "purge without force works on a normal channel", r2.text);
}

console.log("\n4. purge_channels_by_prefix");
{
  const a = `${P}x_y`, b = `${P}xZy`;   // "_" in the prefix must not act as a wildcard
  await send(a, "s", { type: "note" }); await send(b, "s", { type: "note" });
  const r = JSON.parse((await call("purge_channels_by_prefix", { prefix: `${P}x_` })).text);
  assert(r.purged.some(p => p.channel === a) && !r.purged.some(p => p.channel === b), "underscore in prefix is literal (LIKE-escaped)", JSON.stringify(r));
  await call("purge_channel", { channel: b });
  const id = await send(EXEMPT, "worker-a", { type: "finding", subject: "survive prefix purge", summary: "x" });
  const r2 = JSON.parse((await call("purge_channels_by_prefix", { prefix: EXEMPT.slice(0, 4) })).text);
  assert(r2.skipped_exempt.includes(EXEMPT), "prefix purge still skips the exempt channel", JSON.stringify(r2));
  await call("delete_message", { channel: EXEMPT, id, sender: "worker-a" });
}

// ─── sender binding (core 6a86ddf) ────────────────────────────────────────────
// A connection with ?as=<name> may only write as <name>. Connections here have no role=, so they see the v2 tools.
async function connectAs(query) {
  const c = new Client({ name: "test-guards-as", version: "1.0" });
  await c.connect(new StreamableHTTPClientTransport(new URL(`${BROKER_URL}${query}`), { requestInit: { headers: hdr } }));
  const callAs = async (name, args) => { const r = await c.callTool({ name, arguments: args }); return { text: r.content?.[0]?.text ?? "", isError: !!r.isError }; };
  return { c, callAs };
}
const BOUND = (as, claimed) => new RegExp(`this connection is '${as}' \\(\\?as=\\); sender '${claimed}' does not match`);

console.log("\n4b. sender binding: send_message / send_message_batch / post_gated_message / upsert_heartbeat");
{
  const { c, callAs } = await connectAs(`?as=core&ns=cb`);
  const ch = `${P}bound`, hb = `${P}hb`;
  let r = await callAs("send_message", { channel: ch, sender: "reviewer", content: JSON.stringify({ type: "note" }) });
  assert(r.isError && BOUND("core", "reviewer").test(r.text), "send_message: foreign sender refused, text names the expected sender 'core'", r.text);
  assert((await count(ch)) === 0, "send_message: the refused write did not land");
  r = await callAs("send_message", { channel: ch, sender: "core", content: JSON.stringify({ type: "note" }) });
  assert(!r.isError && /Sent #/.test(r.text), "send_message: sender equal to as= lands", r.text);

  r = await callAs("send_message_batch", { messages: [
    { channel: ch, sender: "core", content: JSON.stringify({ type: "note", n: 1 }) },
    { channel: ch, sender: "reviewer", content: JSON.stringify({ type: "note", n: 2 }) } ] });
  assert(r.isError && /message 2\/2/.test(r.text) && BOUND("core", "reviewer").test(r.text), "send_message_batch: one foreign sender refuses the whole batch (names message 2/2)", r.text);
  assert((await count(ch)) === 1, "send_message_batch: nothing from the refused batch landed");
  r = await callAs("send_message_batch", { messages: [
    { channel: ch, sender: "core", content: JSON.stringify({ type: "note", n: 3 }) },
    { channel: ch, sender: "core", content: JSON.stringify({ type: "note", n: 4 }) } ] });
  assert(!r.isError && (await count(ch)) === 3, "send_message_batch: all senders equal to as= land", r.text);

  r = await callAs("post_gated_message", { channel: ch, sender: "reviewer", content: JSON.stringify({ type: "note" }), depends_on: [`${P}never:1`], timeout_ms: 1000 });
  assert(r.isError && BOUND("core", "reviewer").test(r.text), "post_gated_message: foreign sender refused up front, before any wait", r.text);

  r = await callAs("upsert_heartbeat", { channel: hb, sender: "reviewer", content: JSON.stringify({ type: "heartbeat" }) });
  assert(r.isError && BOUND("core", "reviewer").test(r.text), "upsert_heartbeat: mismatching sender refused", r.text);
  r = await callAs("upsert_heartbeat", { channel: hb, sender: "core", content: JSON.stringify({ type: "heartbeat" }) });
  assert(!r.isError, "upsert_heartbeat: matching sender lands", r.text);
  assert((await count(hb)) === 1, "upsert_heartbeat: exactly one row after the matching call");

  console.log("\n4c. PRUNE_EXEMPT: upsert_heartbeat and delete_message");
  const before = await count(EXEMPT);
  r = await callAs("upsert_heartbeat", { channel: EXEMPT, sender: "core", content: JSON.stringify({ type: "finding", subject: "x", summary: "y" }) });
  assert(r.isError && /durable channel \(PRUNE_EXEMPT\)/.test(r.text) && /send_message/.test(r.text), "upsert_heartbeat on an exempt channel refused, points to send_message", r.text);
  assert((await count(EXEMPT)) === before, "the refused heartbeat deleted and inserted nothing");
  r = await callAs("upsert_heartbeat", { channel: hb, sender: "core", content: JSON.stringify({ type: "heartbeat", pad: "x".repeat(40000) }) });
  assert(r.isError && /MAX_CONTENT_BYTES/.test(r.text), "upsert_heartbeat: a 40 KB payload is refused (size cap applies)", r.text.slice(0, 200));
  assert((await count(hb)) === 1, "the oversize heartbeat did not replace the earlier row");

  const { c: c2, callAs: asOther } = await connectAs(`?as=other&ns=cb`);
  const id = await send(EXEMPT, "core", { type: "finding", subject: "mine", summary: "durable" });
  r = await asOther("delete_message", { channel: EXEMPT, id });
  assert(r.isError && /was not posted by 'other'/.test(r.text) && !/core/.test(r.text), "delete_message: foreign connection refused, refusal does not name 'core'", r.text);
  r = await asOther("delete_message", { channel: EXEMPT, id, sender: "core" });
  assert(r.isError && BOUND("other", "core").test(r.text), "delete_message: claiming sender=core from as=other refused (binding)", r.text);
  assert((await count(EXEMPT)) === before + 1, "the row survived both refused deletes");
  r = await callAs("delete_message", { channel: EXEMPT, id });
  assert(!r.isError && /Deleted/.test(r.text), "delete_message: the row's own connection (as=core, no sender=) deletes it", r.text);
  assert((await count(EXEMPT)) === before, "the row is gone");
  await c2.close();

  console.log("\n4d. no as=: unchanged");
  r = await call("send_message", { channel: ch, sender: "anyone", content: JSON.stringify({ type: "note" }) });
  assert(!r.isError && /as 'anyone'/.test(r.text), "send_message without as=: any sender lands", r.text);
  r = await call("upsert_heartbeat", { channel: hb, sender: "anyone", content: JSON.stringify({ type: "heartbeat" }) });
  assert(!r.isError, "upsert_heartbeat without as=: any sender lands", r.text);
  await c.close();
}

console.log("\n5. metrics");
{
  const m = await (await fetch(`${HTTP}/metrics`, { headers: hdr })).json();
  assert(typeof m.guard_refusals === "number" && m.guard_refusals >= 5, "metrics.guard_refusals counts the refusals", String(m.guard_refusals));
}

await call("purge_channels_by_prefix", { prefix: P }).catch(() => {});
console.log(`\n[test-guards] ${passed} passed, ${failed} failed\n`);
await client.close();
process.exit(failed ? 1 : 0);
