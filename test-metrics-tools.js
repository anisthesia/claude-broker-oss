// GET /metrics tools.<name> entries (4435be7): percentile timings, long_poll flag, per-caller counts.
//   - shape: numeric calls/errors/total_ms/max_ms/avg_ms/p50_ms/p95_ms/p99_ms, boolean long_poll, object callers,
//     no raw hist exposed; p50 <= p95 <= p99 <= max; sum(callers) === calls
//   - caller attribution: ?role=worker&ns=&as= -> "<ns>:<as>", no role -> "anon", ?role=admin&ns= (no as) -> "<ns>:anon"
//   - long_poll: wait_for_messages true (p50 >= ~1s, lower bound only), has_messages false
//   - cap: 60 distinct as= names on one tool -> at most 51 keys, the overflow counted under "other"
// Runs on the scratch broker run-tests.js started. Metrics are process-wide and other suites share the broker,
// so every assertion reads only this run's own keys (unique namespace) or relations that hold regardless.

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { scratchBrokerUrl } from "./test-lib/hermetic.js";

const BROKER_URL = scratchBrokerUrl();
const BASE_URL   = BROKER_URL.replace(/\/mcp\/?$/, "");
const SECRET     = process.env.SHARED_SECRET || "";
const TAG        = Date.now().toString(36);
const NS         = `mt${TAG}`;
const CHAN       = `${NS}-chan`;

let passed = 0, failed = 0;
function expect(cond, label, detail) {
  if (cond) { passed++; console.log(`  ✓ ${label}`); return true; }
  failed++; console.error(`  ✗ ${label}`); if (detail !== undefined) console.error(`     detail: ${JSON.stringify(detail).slice(0, 700)}`);
  process.exitCode = 1; return false;
}

async function withClient(query, fn) {
  const transport = new StreamableHTTPClientTransport(new URL(`${BROKER_URL}${query}`), {
    requestInit: SECRET ? { headers: { Authorization: `Bearer ${SECRET}` } } : {},
  });
  const client = new Client({ name: "test-metrics-tools", version: "1.0.0" });
  await client.connect(transport);
  try { return await fn(client); } finally { await client.close().catch(() => {}); }
}
const metrics = async () => (await fetch(`${BASE_URL}/metrics`, { headers: SECRET ? { authorization: `Bearer ${SECRET}` } : {} })).json();
const num = (v) => typeof v === "number" && Number.isFinite(v);

async function main() {
  console.log("\n[1] callers attribution by connection identity");
  await withClient(`?role=worker&ns=${NS}&as=w1`, c => c.callTool({ name: "has_messages", arguments: { channel: CHAN } }));
  await withClient("", c => c.callTool({ name: "has_messages", arguments: { channel: CHAN } }));
  await withClient(`?role=admin&ns=${NS}`, c => c.callTool({ name: "has_messages", arguments: { channel: CHAN } }));
  let m = await metrics();
  const hm = m.tools?.has_messages || {};
  expect(hm.callers?.[`${NS}:w1`] === 1, "?role=worker&ns&as= increments callers['<ns>:<as>']", hm.callers);
  expect((hm.callers?.anon || 0) >= 1, "a no-role call increments callers.anon", hm.callers);
  expect(hm.callers?.[`${NS}:anon`] === 1, "?role=admin&ns= (no as) increments callers['<ns>:anon']", hm.callers);

  console.log("\n[2] long_poll flag and a lower-bound timing");
  const t0 = performance.now();
  await withClient(`?role=worker&ns=${NS}&as=waiter`, c => c.callTool({ name: "wait_for_messages", arguments: { channel: CHAN, since_id: 0, timeout_ms: 1000 } }));
  const waited = performance.now() - t0;
  m = await metrics();
  const wf = m.tools?.wait_for_messages || {};
  expect(wf.long_poll === true, "wait_for_messages.long_poll === true", wf);
  expect(waited >= 900 && (wf.max_ms || 0) >= 900, "wait_for_messages blocked ~timeout_ms: client-side and max_ms lower bounds only (>= 900 ms)", { waited, max_ms: wf.max_ms });
  expect(wf.callers?.[`${NS}:waiter`] === 1, "the waiter is attributed to its own ns:as", wf.callers);
  expect(m.tools?.has_messages?.long_poll === false, "has_messages.long_poll === false", m.tools?.has_messages);

  console.log("\n[3] shape and invariants on every tool entry");
  const entries = Object.entries(m.tools || {});
  expect(entries.length > 0, "tools has entries", m.tools);
  const bad = (pred) => entries.filter(([, t]) => !pred(t)).map(([k]) => k);
  const keys = ["calls", "errors", "total_ms", "max_ms", "avg_ms", "p50_ms", "p95_ms", "p99_ms"];
  expect(bad(t => keys.every(k => num(t[k]))).length === 0, "numeric calls/errors/total_ms/max_ms/avg_ms/p50_ms/p95_ms/p99_ms on every tool", bad(t => keys.every(k => num(t[k]))));
  expect(bad(t => typeof t.long_poll === "boolean" && t.callers && typeof t.callers === "object" && !Array.isArray(t.callers)).length === 0,
    "boolean long_poll and object callers on every tool");
  expect(bad(t => t.p50_ms <= t.p95_ms && t.p95_ms <= t.p99_ms && t.p99_ms <= t.max_ms).length === 0,
    "p50_ms <= p95_ms <= p99_ms <= max_ms on every tool", entries.filter(([, t]) => !(t.p50_ms <= t.p95_ms && t.p95_ms <= t.p99_ms && t.p99_ms <= t.max_ms)).map(([k, t]) => [k, t.p50_ms, t.p95_ms, t.p99_ms, t.max_ms]));
  expect(bad(t => Object.values(t.callers).reduce((s, n) => s + n, 0) === t.calls).length === 0,
    "sum of callers values === calls on every tool", bad(t => Object.values(t.callers).reduce((s, n) => s + n, 0) === t.calls));
  expect(bad(t => !("hist" in t)).length === 0, "no hist key is exposed in a tool entry", bad(t => !("hist" in t)));

  console.log("\n[4] caller cap: 60 distinct as= names on one tool");
  for (let i = 0; i < 60; i++) await withClient(`?role=worker&ns=${NS}&as=cap${i}`, c => c.callTool({ name: "has_messages", arguments: { channel: CHAN } }));
  m = await metrics();
  const cap = m.tools?.has_messages || {};
  const nKeys = Object.keys(cap.callers || {}).length;
  expect(nKeys <= 51, "has_messages callers has at most 51 keys (50 names + other)", nKeys);
  expect((cap.callers?.other || 0) >= 10, "the overflow is counted under callers.other (>= 10 of the 60)", cap.callers?.other);
  expect(Object.values(cap.callers || {}).reduce((s, n) => s + n, 0) === cap.calls, "sum of callers still === calls after the cap", { calls: cap.calls });
  expect(!("hist" in cap), "no hist key after the cap run");

  console.log(`\n[metrics-tools] ${passed} passed, ${failed} failed`);
}
main().catch(e => { console.error(e); process.exit(1); });
