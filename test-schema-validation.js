// Smoke test for channel schema validation.
// Assumes setup-schemas.js has already registered the example schemas.
// Uses unique channel names per run; safe to run against a live broker.

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { readFileSync, mkdtempSync, rmSync } from "fs";
import { spawnSync } from "child_process";
import { tmpdir } from "os";
import { join } from "path";
import { scratchBrokerUrl } from "./test-lib/hermetic.js";

const BROKER_URL = scratchBrokerUrl();
const SECRET     = process.env.SHARED_SECRET || "";

const RUN_TAG = Date.now().toString(36);
const TEST_CHANNEL = `validator-smoke-${RUN_TAG}`;

async function connect(name) {
  const transport = new StreamableHTTPClientTransport(new URL(BROKER_URL), {
    requestInit: SECRET ? { headers: { Authorization: `Bearer ${SECRET}` } } : {},
  });
  const client = new Client({ name, version: "1.0.0" });
  await client.connect(transport);
  return { client, transport };
}

function expect(cond, label, detail) {
  if (cond) { console.log(`  ✓ ${label}`); return true; }
  console.error(`  ✗ ${label}`);
  if (detail) console.error(`     detail: ${detail}`);
  process.exitCode = 1;
  return false;
}

async function main() {
  console.log(`[smoke] broker: ${BROKER_URL}`);
  console.log(`[smoke] channel: ${TEST_CHANNEL}\n`);

  const { client, transport } = await connect("smoke");

  // Use the worker-inbox schema for the test channel
  const workerInbox = readFileSync("schemas/worker-inbox.json", "utf-8");

  console.log("[step 1] register schema in warn-only mode");
  let r = await client.callTool({
    name: "register_channel_schema",
    arguments: { channel: TEST_CHANNEL, schema: workerInbox, strict: false },
  });
  expect(/Registered schema/.test(r.content[0].text), "schema registered (warn-only)", r.content[0].text);

  console.log("\n[step 2] send VALID message — should succeed, no warn");
  const validEnvelope = JSON.stringify({
    type: "task",
    task_id: "smoke-2026-05-27-validator-01",
    from: "orchestrator",
    to: "backend",
    subject: "smoke test valid envelope",
    body: "hello",
  });
  r = await client.callTool({
    name: "send_message",
    arguments: { channel: TEST_CHANNEL, sender: "orchestrator", content: validEnvelope },
  });
  expect(!/WARN/.test(r.content[0].text), "valid envelope: no warning emitted", r.content[0].text);

  console.log("\n[step 3] send MALFORMED message (missing 'task_id') — warn-only, should still send but warn");
  const malformedEnvelope = JSON.stringify({
    type: "task",
    from: "orchestrator",
    to: "backend",
    subject: "smoke test missing task_id",
  });
  r = await client.callTool({
    name: "send_message",
    arguments: { channel: TEST_CHANNEL, sender: "orchestrator", content: malformedEnvelope },
  });
  expect(/WARN/.test(r.content[0].text), "malformed envelope: warning emitted in warn-only", r.content[0].text);
  expect(/Sent #/.test(r.content[0].text), "malformed envelope: still stored (warn-only)", r.content[0].text);

  console.log("\n[step 4] flip channel to STRICT mode, send same malformed envelope — should reject");
  r = await client.callTool({
    name: "register_channel_schema",
    arguments: { channel: TEST_CHANNEL, schema: workerInbox, strict: true },
  });
  expect(/Registered schema/.test(r.content[0].text), "schema re-registered (strict)", r.content[0].text);

  r = await client.callTool({
    name: "send_message",
    arguments: { channel: TEST_CHANNEL, sender: "orchestrator", content: malformedEnvelope },
  });
  expect(/schema validation failed/.test(r.content[0].text), "malformed envelope rejected under strict", r.content[0].text);

  console.log("\n[step 5] valid envelope under STRICT — should still pass");
  r = await client.callTool({
    name: "send_message",
    arguments: { channel: TEST_CHANNEL, sender: "orchestrator", content: validEnvelope },
  });
  expect(/Sent #/.test(r.content[0].text) && !/WARN/.test(r.content[0].text),
    "valid envelope passes under strict", r.content[0].text);

  console.log("\n[step 6] non-JSON content under STRICT — should reject (a schema channel expects JSON envelopes)");
  r = await client.callTool({
    name: "send_message",
    arguments: { channel: TEST_CHANNEL, sender: "orchestrator", content: "just a plain string" },
  });
  expect(r.isError === true && /not valid JSON/.test(r.content[0].text), "non-JSON content rejected under strict", r.content[0].text);

  console.log("\n[step 7] enum violation (type: 'invalid-type') — should reject");
  const wrongCase = JSON.stringify({
    type: "invalid-type",
    task_id: "smoke-2026-05-27-validator-02",
    from: "orchestrator",
    to: "backend",
    subject: "bad type enum value",
  });
  r = await client.callTool({
    name: "send_message",
    arguments: { channel: TEST_CHANNEL, sender: "orchestrator", content: wrongCase },
  });
  expect(/schema validation failed/.test(r.content[0].text), "enum violation rejected (invalid type value)", r.content[0].text);

  console.log("\n[step 8] registered v2 schema that cannot compile — strict rejects, warn accepts with a warning; never falls to the manifest");
  // register_channel_schema refuses such a schema, so plant it in a private DB and call validateContent in-process.
  const dir = mkdtempSync(join(tmpdir(), "broken-schema-"));
  const probe = `
    import { db } from "./lib/db.js";
    import { validateContent } from "./lib/validate.js";
    const put = db.prepare("INSERT INTO channel_schemas (channel, schema, strict, updated_at) VALUES (?,?,?,?)");
    put.run("zz-broken", JSON.stringify({ type: "nonsense" }), 1, Date.now());
    put.run("zz-broken-warn", JSON.stringify({ type: "nonsense" }), 0, Date.now());
    console.log(JSON.stringify(validateContent("zz-broken", JSON.stringify({ type: "task" }))));
    console.log(JSON.stringify(validateContent("zz-broken", "plain text")));
    console.log(JSON.stringify(validateContent("zz-broken-warn", JSON.stringify({ type: "task" }))));`;
  const pr = spawnSync(process.execPath, ["--input-type=module", "-e", probe], { cwd: process.cwd(), encoding: "utf-8", env: { ...process.env, DB_PATH: join(dir, "b.db") } });
  const outs = (pr.stdout || "").trim().split("\n").slice(-3);
  const parsed = outs.map(l => { try { return JSON.parse(l); } catch { return null; } });
  expect(outs.length === 3 && parsed.slice(0, 2).every(o => o?.ok === false && o.strict === true && /^schema does not compile: /.test(o.errors)),
    "broken strict schema rejects messages ('schema does not compile')", pr.stdout + pr.stderr);
  expect(outs[2] === '{"ok":true}', "broken warn schema accepts messages (no manifest fall-through)", pr.stdout + pr.stderr);
  expect(/schema compile error 'zz-broken'.*rejecting \(strict\)/.test(pr.stderr || "") && /schema compile error 'zz-broken-warn'.*accepting messages unvalidated/.test(pr.stderr || ""),
    "compile errors are logged (strict: rejecting, warn: accepting)", pr.stderr);
  rmSync(dir, { recursive: true, force: true });

  console.log("\n[step 9] telemetry replay: real heartbeat shapes vs the repo *-telemetry schemas (private DB, in-process)");
  // Shapes are scrubbed copies of broker.db rows (ca-telemetry #187498, mg-telemetry #188422: what watchdog.sh
  // emit_heartbeat posts, incl. context.model_reason) plus the in-session shape the ca role files document
  // (activity.last_action). cb was clean and must stay exactly as strict as before.
  const hbDir = mkdtempSync(join(tmpdir(), "hb-replay-"));
  const hbProbe = `
    import { readFileSync } from "node:fs";
    import { db } from "./lib/db.js";
    import { validateContent } from "./lib/validate.js";
    const put = db.prepare("INSERT INTO channel_schemas (channel, schema, strict, updated_at) VALUES (?,?,?,?)");
    for (const ns of ["cb", "ca"]) put.run(ns + "-telemetry", readFileSync("schemas/" + ns + "-telemetry.json", "utf8"), 1, Date.now());
    put.run("zz-base-hb", readFileSync("schemas/base/heartbeat.json", "utf8"), 1, Date.now());
    const ctx = { size_tokens: 61902, cache_read: 61378, cache_create: 522, tier_threshold_pct: 41, rotation_recommended: false };
    const wd = { type: "heartbeat", from: "judge", ts: "2026-10-31T02:52:02Z", model: "claude-opus-5-5", session_id: "e6e382a3-4c1e-4776-b116-67113ebab837",
      context: { ...ctx, model_reason: "pinned" }, activity: { state: "session-end", exit_code: 0 } };
    const backoff = { ...wd, activity: { state: "idle-polling" }, context: { ...ctx, backoff: { reason: "api-unreachable", attempt: 2, delay_s: 30, resume_at: "2026-10-31T03:00:00Z" } } };
    const lastAction = { ...wd, activity: { state: "working", current_task_id: null, last_action: "ran test-v2" } };
    const bogus = { ...wd, activity: { state: "working", bogus_key: 1 } };
    const out = {};
    for (const ch of ["cb", "ca"].map(n => n + "-telemetry")) {
      out[ch] = [wd, backoff, lastAction, bogus].map(m => validateContent(ch, JSON.stringify(m)).ok);
    }
    out.base = [wd, backoff, lastAction, bogus].map(m => validateContent("zz-base-hb", JSON.stringify(m)).ok);
    console.log("RESULT " + JSON.stringify(out));`;
  const hp = spawnSync(process.execPath, ["--input-type=module", "-e", hbProbe], { cwd: process.cwd(), encoding: "utf-8", env: { ...process.env, DB_PATH: join(hbDir, "h.db") } });
  let hb = null;
  try { hb = JSON.parse(((hp.stdout || "").split("\n").find(l => l.startsWith("RESULT ")) || "").slice(7)); } catch {}
  const eq = (a, b) => JSON.stringify(a) === JSON.stringify(b);
  expect(hb !== null, "telemetry replay probe ran", hp.stdout + hp.stderr);
  if (hb) {
    // columns: [watchdog session-end, watchdog context.backoff, activity.last_action, unknown activity key]
    expect(eq(hb["cb-telemetry"], [true, true, false, false]), "cb-telemetry unchanged: watchdog shapes pass, last_action and unknown keys still rejected", JSON.stringify(hb["cb-telemetry"]));
    expect(eq(hb["ca-telemetry"], [true, true, true, false]), "ca-telemetry accepts activity.last_action, still rejects unknown activity keys", JSON.stringify(hb["ca-telemetry"]));
    expect(eq(hb.base, [true, true, true, true]), "base/heartbeat stays open (model_reason, backoff, last_action, extra activity keys)", JSON.stringify(hb.base));
  }
  rmSync(hbDir, { recursive: true, force: true });

  console.log("\n[step 10] reviewer-inbox accepts a dispatch_task-shaped envelope (private DB, in-process)");
  const rvDir = mkdtempSync(join(tmpdir(), "rv-envelope-"));
  const rvProbe = `
    import { readFileSync } from "node:fs";
    import { db } from "./lib/db.js";
    import { validateContent } from "./lib/validate.js";
    db.prepare("INSERT INTO channel_schemas (channel, schema, strict, updated_at) VALUES (?,?,?,?)")
      .run("cb-reviewer", readFileSync("schemas/reviewer-inbox.json", "utf8"), 1, Date.now());
    const body = { base: "main", head: "worker/core", checklist: ["diff base..head"] };
    // every field dispatch_task can emit (lib/tools/typed.js), with the types its zod schema gives them
    const typed = { type: "task", task_id: "cb-2026-11-04-review-x", from: "orchestrator", to: "reviewer", subject: "Review sprint close",
      context: "why", background: "deeper", scope: "small", depends_on: ["cb-2026-11-04-a"], files: { read: ["a.js"], write: [] },
      constraints: ["do not write"], checks: [{ name: "test", run: "node run-tests.js", pass_condition: "all pass" }],
      acceptance_criteria: ["0 blocking"], result_template: { summary: "APPROVE" }, plan_required: false, refs: ["main@312eb2c"], body };
    const v = (m) => validateContent("cb-reviewer", JSON.stringify(m)).ok;
    console.log("RESULT " + JSON.stringify([
      v(typed),
      v({ ...typed, surprise: 1 }),
      v({ ...typed, body: { ...body, extra: 1 } }),
      v({ ...typed, body: { base: "main", head: "HEAD" } }),
      v({ ...typed, scope: "huge" }),
      v({ type: "task", task_id: "cb-2026-11-04-review-y", from: "orchestrator", to: "reviewer", subject: "Legacy shape", body }),
    ]));`;
  const rp = spawnSync(process.execPath, ["--input-type=module", "-e", rvProbe], { cwd: process.cwd(), encoding: "utf-8", env: { ...process.env, DB_PATH: join(rvDir, "r.db") } });
  let rv = null;
  try { rv = JSON.parse(((rp.stdout || "").split("\n").find(l => l.startsWith("RESULT ")) || "").slice(7)); } catch {}
  expect(rv !== null, "reviewer-inbox probe ran", rp.stdout + rp.stderr);
  if (rv) {
    expect(rv[0] === true, "reviewer-inbox: dispatch_task-shaped envelope (scope, acceptance_criteria, constraints, background, checks, result_template, refs, plan_required) validates", JSON.stringify(rv));
    expect(rv[1] === false, "reviewer-inbox: unknown top-level key still rejected", JSON.stringify(rv));
    expect(rv[2] === false, "reviewer-inbox: unknown body key still rejected", JSON.stringify(rv));
    expect(rv[3] === false, "reviewer-inbox: body.checklist stays required", JSON.stringify(rv));
    expect(rv[4] === false, "reviewer-inbox: scope outside small|medium|large rejected", JSON.stringify(rv));
    expect(rv[5] === true, "reviewer-inbox: the old base/head/checklist-only task still validates", JSON.stringify(rv));
  }
  rmSync(rvDir, { recursive: true, force: true });

  console.log("\n[step 11] cb-orchestrator accepts broker-feedback from any namespace (private DB, in-process)");
  const bfDir = mkdtempSync(join(tmpdir(), "bf-envelope-"));
  const bfProbe = `
    import { readFileSync } from "node:fs";
    import { db, stmtNsUpsert } from "./lib/db.js";
    import { validateContent } from "./lib/validate.js";
    import { validateManifestContent } from "./lib/namespaces.js";
    // v2 path: the strict channel schema. manifest path: cb manifest, channel with no v2 schema.
    db.prepare("INSERT INTO channel_schemas (channel, schema, strict, updated_at) VALUES (?,?,?,?)")
      .run("cb-orchestrator", readFileSync("schemas/cb-orchestrator-inbox.json", "utf8"), 1, Date.now());
    stmtNsUpsert.run("cb", readFileSync("schemas/manifests/cb.json", "utf8"), null, Date.now());
    const fb = (body, o = {}) => ({ type: "broker-feedback", task_id: "dx-feedback-2026-11-14-x", from: "dx-api", to: "orchestrator", subject: "wait_for_messages drops a message", body, ...o });
    const bug = { kind: "bug", ns: "dx", details: "d", severity: "high", tool: "wait_for_messages", evidence: "e", workaround: "w" };
    const cases = [
      fb(bug),                                                          // 0 bug from a foreign ns
      fb({ kind: "issue", ns: "dx", details: "d", endpoint: "GET /inbox" }),   // 1
      fb({ kind: "suggestion", ns: "voice", details: "d" }, { from: "voice-backend", task_id: "voice-2026-11-14-y" }), // 2
      fb({ kind: "bug", ns: "dx", details: "d" }),                      // 3 bug without severity
      fb({ ...bug, kind: "rant" }),                                     // 4 unknown kind
      fb({ kind: "issue", ns: "dx" }),                                  // 5 no details
      fb({ kind: "issue", details: "d" }),                              // 6 no ns
      fb({ ...bug, details: "x".repeat(2001) }),                        // 7 details too long
      fb({ ...bug, evidence: "x".repeat(2001) }),                       // 8 evidence too long
      fb({ ...bug, severity: "urgent" }),                               // 9 bad severity
      fb({ ...bug, extra: 1 }),                                         // 10 unknown body key
      fb(undefined),                                                    // 11 no body
      fb(bug, { subject: "s".repeat(121) }),                            // 12 subject too long
      { type: "question", task_id: "cb-2026-11-14-q", from: "core", to: "orchestrator", subject: "Which one?", body: { q: 1 } },   // 13 unchanged
      { type: "note", task_id: "cb-2026-11-14-n", from: "protocol-qa", to: "orchestrator", subject: "A note" },                  // 14
      { type: "status", task_id: "cb-2026-11-14-s", from: "core", to: "orchestrator", subject: "Status", body: {}, refs: [] },   // 15
    ];
    console.log("RESULT " + JSON.stringify({
      v2: cases.map(m => validateContent("cb-orchestrator", JSON.stringify(m)).ok),
    }));
    db.prepare("DELETE FROM channel_schemas WHERE channel = ?").run("cb-orchestrator");
    console.log("RESULT2 " + JSON.stringify({
      manifest: cases.map(m => validateManifestContent("cb-orchestrator", JSON.stringify(m)).ok),
    }));`;
  const bp = spawnSync(process.execPath, ["--input-type=module", "-e", bfProbe], { cwd: process.cwd(), encoding: "utf-8", env: { ...process.env, DB_PATH: join(bfDir, "b.db") } });
  const grab = (tag) => { try { return JSON.parse(((bp.stdout || "").split("\n").find(l => l.startsWith(tag + " ")) || "").slice(tag.length + 1)); } catch { return null; } };
  const bfV2 = grab("RESULT")?.v2, bfMf = grab("RESULT2")?.manifest;
  expect(!!bfV2 && !!bfMf, "broker-feedback probe ran", bp.stdout + bp.stderr);
  for (const [label, r] of [["v2 channel schema", bfV2], ["cb manifest", bfMf]]) {
    if (!r) continue;
    const badIdx = [3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
    expect(r.slice(0, 3).every(x => x === true), `${label}: broker-feedback bug/issue/suggestion from a non-cb sender (dx-api, voice-backend) validates`, JSON.stringify(r));
    expect(r[3] === false, `${label}: a bug without severity is rejected`, JSON.stringify(r));
    expect(r[4] === false, `${label}: an unknown kind is rejected`, JSON.stringify(r));
    expect(badIdx.slice(2).every(i => r[i] === false), `${label}: missing details/ns/body, oversize details/evidence/subject, bad severity and unknown body key are rejected`, JSON.stringify(r));
    expect(r.slice(13).every(x => x === true), `${label}: question/note/status envelopes still validate unchanged`, JSON.stringify(r));
  }
  rmSync(bfDir, { recursive: true, force: true });

  console.log("\n[cleanup] purge test channel + clear its schema");
  await client.callTool({ name: "purge_channel", arguments: { channel: TEST_CHANNEL } });
  await client.callTool({ name: "clear_channel_schema", arguments: { channel: TEST_CHANNEL } });

  await transport.close();
  console.log(`\n[smoke] ${process.exitCode ? "FAIL" : "OK"}`);
}

main().catch(e => { console.error("[smoke] FAIL:", e); process.exit(1); });
