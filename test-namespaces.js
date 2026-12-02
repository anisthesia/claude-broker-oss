// v3 namespace loader tests: base schemas, register_namespace / get_namespace, hot-reload,
// roles.<role>.summary_prefixes, v2 channel-schema precedence, warn-only vs strict, that every
// error names its field and its [source], that replacing a plan-gated manifest needs admin_token, and the
// manifest format v2 keys (channel_groups, extends, envelope_required, $workers/$role tokens, default_from_to).
// Exercises a live (scratch) broker over MCP.
// Safe to run multiple times — uses a unique namespace per run.

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { scratchBrokerUrl } from "./test-lib/hermetic.js";
import { readFileSync, writeFileSync, readdirSync, statSync, existsSync, mkdtempSync, rmSync } from "fs";
import { execFileSync } from "child_process";
import { tmpdir } from "os";
import { join } from "path";
import Database from "better-sqlite3";
import Ajv from "ajv";

const BROKER_URL = scratchBrokerUrl();
const SECRET     = process.env.SHARED_SECRET || "";
const RUN_TAG    = Date.now().toString(36);
const NS         = `tn${RUN_TAG}`;

async function connect(name) {
  const transport = new StreamableHTTPClientTransport(new URL(`${BROKER_URL}?role=admin`), {
    requestInit: SECRET ? { headers: { Authorization: `Bearer ${SECRET}` } } : {},
  });
  const client = new Client({ name, version: "1.0.0" });
  await client.connect(transport);
  return { client, transport };
}

let passed = 0;
let failed = 0;

function expect(cond, label, detail) {
  if (cond) {
    console.log(`  ✓ ${label}`);
    passed++;
    return true;
  }
  console.error(`  ✗ ${label}`);
  if (detail !== undefined) console.error(`     detail: ${JSON.stringify(detail)}`);
  failed++;
  process.exitCode = 1;
  return false;
}

async function call(client, name, args) {
  const r = await client.callTool({ name, arguments: args });
  return { text: r.content?.[0]?.text ?? "", isError: !!r.isError };
}

const send = (client, channel, content, sender = "test-namespaces") =>
  call(client, "send_message", { channel, sender, content: JSON.stringify(content) });
const register = (client, manifest) => call(client, "register_namespace", { manifest: JSON.stringify(manifest) });
const accepted = (r) => !r.isError && /Sent #/.test(r.text) && !/WARN/.test(r.text);

const ch = (kind) => `${NS}-${kind}`;

function manifest(over = {}) {
  return {
    ns: NS,
    version: "3.0",
    strict: false,
    roles: { reviewer: { summary_prefixes: ["APPROVE", "ADVISE", "BLOCK"] } },
    workers: [
      { name: "boss", inbox: ch("boss"), role: "orchestrator" },
      { name: "wk",   inbox: ch("wk"),   role: "worker" },
      { name: "rev",  inbox: ch("rev"),  role: "reviewer" },
    ],
    channels: [
      { name: ch("status"), kind: "status", types: ["result", "status"] },
      { name: ch("wk"),     kind: "worker-inbox", types: ["task"] },
    ],
    ...over,
  };
}

const result = (over = {}) => ({
  type: "result", task_id: "t-0001", from: "wk", to: "boss", subject: "did the thing",
  summary: "PASS — did the thing", ...over,
});

// ─── base schemas ─────────────────────────────────────────────────────────────

async function testBase(client) {
  console.log("\n── base schemas loaded at boot ──");
  const r = await call(client, "get_namespace", {});
  expect(!r.isError, "get_namespace() with no ns lists namespaces", r.text);
  const m = /Base types: (.*)/.exec(r.text);
  const types = m ? m[1].split(", ") : [];
  for (const t of ["task", "result", "status", "question", "finding", "decision", "heartbeat", "approval-token", "deferred", "resolved"])
    expect(types.includes(t), `base type '${t}' is loaded`, types);
}

// ─── register_namespace rejects bad manifests ────────────────────────────────

async function testRegisterRejects(client) {
  console.log("\n── register_namespace rejections ──");
  let r = await call(client, "register_namespace", { manifest: "{not json" });
  expect(r.isError && /not valid JSON/.test(r.text), "malformed JSON rejected", r.text);

  r = await register(client, { ns: NS, workers: [] });
  expect(r.isError && /does not match manifest\.schema\.json/.test(r.text) && /channels/.test(r.text),
    "missing required 'channels' rejected, names the field and manifest.schema", r.text);

  r = await register(client, manifest({ channels: [{ name: "other-status", kind: "status", types: ["result"] }] }));
  expect(r.isError && /outside namespace/.test(r.text), "channel outside '<ns>-' rejected", r.text);

  r = await register(client, manifest({ channels: [{ name: ch("status"), kind: "status", types: ["nonesuch"] }] }));
  expect(r.isError && /unknown type 'nonesuch'/.test(r.text), "unknown channel type rejected", r.text);

  r = await register(client, manifest({ channels: [
    { name: ch("status"), kind: "status", types: ["result"] },
    { name: ch("status"), kind: "status", types: ["status"] },
  ] }));
  expect(r.isError && /declared twice/.test(r.text), "duplicate channel rejected", r.text);

  r = await register(client, manifest({ extensions: { nonesuch: { required: ["x"] } } }));
  expect(r.isError && /extensions\.nonesuch: unknown type/.test(r.text), "extension for unknown type rejected", r.text);

  r = await register(client, manifest({ local_types: { result: { required: ["x"] } } }));
  expect(r.isError && /shadows a base type/.test(r.text), "local type shadowing a base type rejected", r.text);

  r = await register(client, manifest({ roles: { janitor: { summary_prefixes: ["X"] } } }));
  expect(r.isError, "unknown role name rejected", r.text);

  r = await register(client, manifest({ roles: { reviewer: { summary_prefixes: ["lowercase"] } } }));
  expect(r.isError, "summary_prefixes must be upper-case tokens", r.text);

  r = await register(client, manifest({ extensions: { result: { patterns: { task_id: "([" } } } }));
  expect(r.isError && /does not compile/.test(r.text), "uncompilable fragment rejected", r.text);

  r = await call(client, "get_namespace", { ns: NS });
  expect(/No manifest registered/.test(r.text), "rejected manifests leave nothing registered", r.text);
}

// ─── base validation, error shape, hot-reload ────────────────────────────────

async function testValidationAndReload(client) {
  console.log("\n── validation against base + manifest ──");
  let r = await register(client, manifest());
  expect(!r.isError && /Registered namespace/.test(r.text), "valid manifest registered", r.text);
  expect(/All channels warn-only/.test(r.text) && /No v2 channel schemas shadow/.test(r.text),
    "registration reports warn-only and no v2 shadowing", r.text);

  r = await call(client, "get_namespace", { ns: NS });
  expect(new RegExp(`Active channels: ${ch("status")}, ${ch("wk")}`).test(r.text) && /Shadowed by v2 schema: \(none\)/.test(r.text),
    "get_namespace shows both channels active", r.text);
  expect(r.text.includes(`"ns":"${NS}"`) || r.text.includes(`"ns": "${NS}"`), "get_namespace returns the manifest JSON", r.text);

  r = await call(client, "get_namespace", {});
  expect(r.text.includes(NS), "get_namespace() lists the new namespace", r.text);

  r = await send(client, ch("status"), result());
  expect(accepted(r), "valid result accepted with no warn", r.text);

  // Error names the field and the source.
  r = await send(client, ch("status"), result({ summary: "done" }));
  expect(/WARN/.test(r.text) && /\/summary/.test(r.text) && /\[base\/result\]/.test(r.text),
    "bad summary: warn names /summary and [base/result]", r.text);
  expect(/Sent #/.test(r.text), "warn-only: mismatching message is still stored", r.text);
  expect(r.text.includes(`get_namespace('${NS}')`), "error points at get_namespace", r.text);

  const { summary, ...noSummary } = result();
  r = await send(client, ch("status"), noSummary);
  expect(/WARN/.test(r.text) && /\/summary/.test(r.text) && /\[base\/result\]/.test(r.text),
    "missing summary: warn names /summary and [base/result]", r.text);

  r = await send(client, ch("status"), result({ task_id: "x" }));
  expect(/\/task_id/.test(r.text) && /\[base\/result\]/.test(r.text), "task_id minLength: names /task_id and source", r.text);

  r = await send(client, ch("status"), { type: "task", task_id: "t-0002", from: "wk", to: "boss", subject: "no such type here" });
  expect(/WARN/.test(r.text) && /not accepted on/.test(r.text) && /result\|status/.test(r.text),
    "type not accepted on the channel: warn lists accepted types", r.text);

  r = await send(client, ch("status"), { task_id: "t-0003" });
  expect(/WARN/.test(r.text) && /\/type is required/.test(r.text), "missing type: warn says /type is required", r.text);

  let raw = await call(client, "send_message", { channel: ch("status"), sender: "test-namespaces", content: "plain text" });
  expect(/WARN/.test(raw.text) && /not valid JSON/.test(raw.text), "non-JSON content: warn says not valid JSON", raw.text);

  raw = await call(client, "send_message", { channel: ch("status"), sender: "test-namespaces", content: JSON.stringify([1, 2]) });
  expect(/WARN/.test(raw.text) && /JSON object envelope/.test(raw.text), "JSON array content: warn says object envelope required", raw.text);

  // A channel the manifest does not declare is not governed.
  r = await send(client, ch("undeclared"), { anything: true });
  expect(accepted(r), "undeclared channel in the namespace is not validated", r.text);

  console.log("\n── hot-reload: re-register changes behaviour with no restart ──");
  const idMsg = result({ task_id: "other-7" });
  r = await send(client, ch("status"), idMsg);
  expect(accepted(r), "before: task_id 'other-7' accepted", r.text);

  r = await register(client, manifest({ extensions: { result: { patterns: { task_id: `^${NS}-\\d+$` } } } }));
  expect(!r.isError, "manifest with a task_id pattern re-registered", r.text);
  r = await send(client, ch("status"), idMsg);
  expect(/WARN/.test(r.text) && /\/task_id/.test(r.text) && r.text.includes(`[manifest ${NS} extensions.result]`),
    "after: same message warns, naming /task_id and [manifest <ns> extensions.result]", r.text);
  r = await send(client, ch("status"), result({ task_id: `${NS}-12` }));
  expect(accepted(r), "after: conforming task_id accepted", r.text);

  r = await register(client, manifest());
  r = await send(client, ch("status"), idMsg);
  expect(accepted(r), "re-registering the loose manifest relaxes it again", r.text);

  // Extension fragments are ANDed with base: they cannot loosen it.
  r = await register(client, manifest({ extensions: { result: { properties: { summary: { type: "string" } } } } }));
  r = await send(client, ch("status"), result({ summary: "done" }));
  expect(/WARN/.test(r.text) && /\[base\/result\]/.test(r.text), "an extension cannot widen the base summary pattern", r.text);

  console.log("\n── channel-level, required, closed ──");
  r = await register(client, manifest({
    channels: [
      { name: ch("status"), kind: "status", types: ["result"], extensions: { result: { required: ["body"] } } },
      { name: ch("wk"), kind: "worker-inbox", types: ["task"] },
    ],
  }));
  r = await send(client, ch("status"), result());
  expect(/WARN/.test(r.text) && /\/body/.test(r.text) && r.text.includes(`[manifest ${NS} channel ${ch("status")} extensions.result]`),
    "channel extension 'required': names /body and the channel source", r.text);

  r = await register(client, manifest({ closed: true }));
  r = await send(client, ch("status"), result({ surprise: 1 }));
  expect(/WARN/.test(r.text) && /\/surprise is not allowed/.test(r.text) && r.text.includes(`[manifest ${NS} closed (result)]`),
    "closed: unknown field is 'not allowed' with the closed source", r.text);
  r = await send(client, ch("status"), result());
  expect(accepted(r), "closed: declared fields still pass", r.text);

  r = await register(client, manifest({ extensions: { result: { fields: ["task_id", "from", "to", "subject", "summary"] } } }));
  r = await send(client, ch("status"), result({ body: { x: 1 } }));
  expect(/\/body is not allowed/.test(r.text) && r.text.includes(`[manifest ${NS} fields (result)]`),
    "'fields' is an exact allow-list", r.text);
}

// ─── local types ──────────────────────────────────────────────────────────────

async function testLocalTypes(client) {
  console.log("\n── local_types ──");
  let r = await register(client, manifest({
    local_types: {
      ping:  { required: ["nonce"], properties: { nonce: { type: "string" } } },
      blob:  { envelope: false, required: ["blob"] },
    },
    channels: [{ name: ch("status"), kind: "status", types: ["ping", "blob"] }],
  }));
  expect(!r.isError, "manifest with local types registered", r.text);

  r = await send(client, ch("status"), { type: "ping", task_id: "t-0001", from: "wk", to: "boss", subject: "ping it", nonce: "n1" });
  expect(accepted(r), "local type with the implied envelope accepted", r.text);

  r = await send(client, ch("status"), { type: "ping", task_id: "t-0001", from: "wk", to: "boss", subject: "ping it" });
  expect(/WARN/.test(r.text) && /\/nonce/.test(r.text) && r.text.includes(`[manifest ${NS} local_types.ping]`),
    "local type: missing declared field names /nonce and the local_types source", r.text);

  r = await send(client, ch("status"), { type: "ping", nonce: "n1" });
  expect(/WARN/.test(r.text) && /\[base envelope\]/.test(r.text), "local type: missing envelope fields cite [base envelope]", r.text);

  r = await send(client, ch("status"), { type: "blob", blob: 1 });
  expect(accepted(r), "envelope:false local type needs no envelope fields", r.text);
}

// ─── role summary prefixes ────────────────────────────────────────────────────

async function testSummaryPrefixes(client) {
  console.log("\n── roles.<role>.summary_prefixes ──");
  let r = await register(client, manifest());
  expect(!r.isError, "manifest with reviewer prefixes registered", r.text);

  for (const p of ["APPROVE", "ADVISE", "BLOCK"]) {
    r = await send(client, ch("status"), result({ from: "rev", summary: `${p} — looks fine` }));
    expect(accepted(r), `reviewer may use ${p}`, r.text);
  }
  r = await send(client, ch("status"), result({ from: "rev", summary: "PASS — also fine" }));
  expect(accepted(r), "reviewer still may use PASS", r.text);

  r = await send(client, ch("status"), result({ from: "wk", summary: "APPROVE — looks fine" }));
  expect(/WARN/.test(r.text) && /\/summary/.test(r.text) && /\[base\/result\]/.test(r.text),
    "worker may NOT use APPROVE (prefix is role-scoped)", r.text);

  r = await send(client, ch("status"), result({ from: "boss", summary: "BLOCK — no" }));
  expect(/WARN/.test(r.text), "orchestrator may NOT use BLOCK", r.text);

  r = await send(client, ch("status"), result({ from: "stranger", summary: "APPROVE — hi" }));
  expect(/WARN/.test(r.text), "a sender with no declared role gets the base prefixes only", r.text);

  r = await send(client, ch("status"), result({ from: "rev", summary: "PARTIAL — half" }));
  expect(/WARN/.test(r.text), "a prefix the role does not list is rejected (PARTIAL)", r.text);

  r = await send(client, ch("status"), result({ from: "rev", summary: "APPROVED — typo" }));
  expect(/WARN/.test(r.text), "prefix match is word-bounded (APPROVED != APPROVE)", r.text);

  r = await send(client, ch("status"), result({ from: "rev", summary: "BLOCK — no", task_id: "x" }));
  expect(/\/task_id/.test(r.text) && r.text.includes("summary_prefixes"),
    "widened-validator errors cite '<base file> + manifest roles.<role>.summary_prefixes'", r.text);

  r = await register(client, manifest({ roles: { reviewer: { summary_prefixes: ["APPROVE"] } } }));
  r = await send(client, ch("status"), result({ from: "rev", summary: "BLOCK — no" }));
  expect(/WARN/.test(r.text), "hot-reload: dropping BLOCK from the manifest rejects it", r.text);
  r = await send(client, ch("status"), result({ from: "rev", summary: "APPROVE — ok" }));
  expect(accepted(r), "hot-reload: APPROVE still accepted", r.text);
}

// ─── strict ───────────────────────────────────────────────────────────────────

async function testStrict(client) {
  console.log("\n── warn-only vs strict ──");
  let r = await register(client, manifest({ strict: true }));
  expect(/strict=on/.test(r.text) && /Strict channels:/.test(r.text), "namespace strict=true reports strict channels", r.text);
  r = await send(client, ch("status"), result({ summary: "done" }));
  expect(r.isError && /schema validation failed/.test(r.text) && /\/summary/.test(r.text) && /\[base\/result\]/.test(r.text),
    "strict: mismatching message rejected, names field and source", r.text);
  r = await send(client, ch("status"), result());
  expect(accepted(r), "strict: valid message accepted", r.text);

  // Strict messages are not stored.
  const before = await call(client, "read_last", { channel: ch("status"), n: 1 });
  await send(client, ch("status"), result({ summary: "nope", subject: "should-not-store" }));
  const after = await call(client, "read_last", { channel: ch("status"), n: 1 });
  expect(before.text === after.text && !after.text.includes("should-not-store"), "strict: rejected message is not stored", after.text);

  r = await register(client, manifest({
    strict: false,
    channels: [
      { name: ch("status"), kind: "status", types: ["result"], strict: true },
      { name: ch("wk"), kind: "worker-inbox", types: ["task"] },
    ],
  }));
  expect(new RegExp(`Strict channels: ${ch("status")}$`, "m").test(r.text), "channel-level strict only flags that channel", r.text);
  r = await send(client, ch("status"), result({ summary: "done" }));
  expect(r.isError, "channel strict: rejects on the strict channel", r.text);
  r = await send(client, ch("wk"), { type: "task", from: "boss" });
  expect(!r.isError && /WARN/.test(r.text), "channel strict: sibling channel stays warn-only", r.text);

  r = await register(client, manifest({
    strict: true,
    channels: [{ name: ch("status"), kind: "status", types: ["result"], strict: false }],
  }));
  r = await send(client, ch("status"), result({ summary: "done" }));
  expect(!r.isError && /WARN/.test(r.text), "channel strict:false overrides namespace strict:true", r.text);

  // send_message_batch and REST honour manifests too.
  r = await register(client, manifest({ strict: true }));
  const b = await call(client, "send_message_batch", { messages: [
    { channel: ch("status"), sender: "test-namespaces", content: JSON.stringify(result()) },
    { channel: ch("status"), sender: "test-namespaces", content: JSON.stringify(result({ summary: "done" })) },
  ] });
  expect(b.isError && /schema validation failed/.test(b.text) && /message 2\/2/.test(b.text), "batch: strict failure on message 2 rejects the batch", b.text);

  const res = await fetch(BROKER_URL.replace(/\/mcp$/, "/messages"), {
    method: "POST",
    headers: { "content-type": "application/json", ...(SECRET ? { authorization: `Bearer ${SECRET}` } : {}) },
    body: JSON.stringify({ channel: ch("status"), sender: "test-namespaces", content: result({ summary: "done" }) }),
  });
  expect(res.status === 400, "REST POST /messages: strict manifest mismatch → 400", res.status);
}

// ─── v2 precedence ────────────────────────────────────────────────────────────

async function testV2Precedence(client) {
  console.log("\n── v2 channel schema takes precedence ──");
  let r = await register(client, manifest({ strict: true }));
  r = await send(client, ch("status"), result({ summary: "done" }));
  expect(r.isError, "baseline: manifest rejects the bad summary", r.text);

  // A deliberately permissive v2 schema on the same channel.
  const permissive = { type: "object", required: ["type"], properties: { type: { type: "string" } } };
  r = await call(client, "register_channel_schema", { channel: ch("status"), schema: JSON.stringify(permissive), strict: true });
  expect(!r.isError && /Registered schema/.test(r.text), "v2 schema registered on a manifest channel", r.text);

  r = await send(client, ch("status"), result({ summary: "done" }));
  expect(accepted(r), "v2 schema wins: message the manifest would reject is accepted", r.text);

  // And a strict v2 schema's own errors are v2-shaped, not manifest-shaped.
  r = await send(client, ch("status"), { no_type: true });
  expect(r.isError && /schema validation failed/.test(r.text) && !/\[base\//.test(r.text) && !/\[manifest/.test(r.text),
    "v2 errors carry no manifest/base source tags", r.text);

  r = await register(client, manifest({ strict: true }));
  expect(new RegExp(`v2 schema still registered.*${ch("status")}`).test(r.text), "register_namespace reports the shadowed channel", r.text);
  r = await call(client, "get_namespace", { ns: NS });
  expect(new RegExp(`Shadowed by v2 schema: ${ch("status")}`).test(r.text) && new RegExp(`Active channels: ${ch("wk")}`).test(r.text),
    "get_namespace splits active vs shadowed", r.text);

  // The sibling channel without a v2 schema is still governed by the manifest.
  r = await send(client, ch("wk"), { type: "task", from: "boss" });
  expect(r.isError && /\[base\/task\]/.test(r.text), "unshadowed sibling still validated by the manifest", r.text);

  r = await call(client, "clear_channel_schema", { channel: ch("status") });
  expect(!r.isError, "clear_channel_schema removes the v2 schema", r.text);
  r = await send(client, ch("status"), result({ summary: "done" }));
  expect(r.isError && /\[base\/result\]/.test(r.text), "after clear: manifest governs the channel again (hot, no restart)", r.text);
  r = await call(client, "get_namespace", { ns: NS });
  expect(/Shadowed by v2 schema: \(none\)/.test(r.text), "after clear: nothing shadowed", r.text);
}

async function cleanup(client) {
  for (const k of ["status", "wk", "undeclared"]) {
    await call(client, "clear_channel_schema", { channel: ch(k) });
    await call(client, "purge_channel", { channel: ch(k) });
  }
}

// ─── a plan-gated manifest is only replaced with a credential (review-6 #2) ─────
// role=admin is self-asserted and the plan gate reads the manifest, so a worker could turn plan_gate off.
// The run-tests broker has ADMIN_SECRET and no orchestrator trust (enforcement off).
async function testManifestCredential(client) {
  console.log("\n── register_namespace: plan-gated manifest needs admin_token ──");
  const G = `${NS}g`, gch = (k) => `${G}-${k}`;
  const gated = (plan_gate) => ({ ns: G, version: "3.0", strict: false, plan_gate,
    workers: [{ name: "boss", inbox: gch("boss"), role: "orchestrator" }, { name: "wk", inbox: gch("wk"), role: "worker" }],
    channels: [{ name: gch("status"), kind: "status", types: ["result", "status", "plan"] }, { name: gch("wk"), kind: "worker-inbox", types: ["task", "plan-decision"] }] });
  let r = await register(client, gated(true));
  expect(!r.isError, "first registration of a plan-gated namespace: no token needed", r.text);
  r = await register(client, gated(false));
  expect(r.isError && /guarded because its registered manifest has plan_gate: true/.test(r.text) && /admin_token/.test(r.text),
    "replacing it with plan_gate off, no token: refused, naming admin_token", r.text);
  r = await call(client, "get_namespace", { ns: G });
  expect(/"plan_gate":\s*true/.test(r.text), "... and the registered manifest still has plan_gate: true", r.text.slice(-300));
  r = await call(client, "register_namespace", { manifest: JSON.stringify(gated(false)), admin_token: "not-the-admin-secret" });
  expect(r.isError && /guarded/.test(r.text), "wrong admin_token: refused", r.text);
  if (process.env.ADMIN_SECRET) {
    r = await call(client, "register_namespace", { manifest: JSON.stringify(gated(false)), admin_token: process.env.ADMIN_SECRET });
    expect(!r.isError, "with admin_token: accepted", r.text);
    r = await register(client, gated(false));
    expect(!r.isError, "once plan_gate is off, re-registering needs no token (non-guarded namespaces unchanged)", r.text);
  } else console.log("  - ADMIN_SECRET not set: admin_token acceptance cases skipped");
}

// ─── pg manifest (schemas/manifests/pg.json) ──────────────────────────────────

// One message per channel/type that pg's v2 schemas accept; none may warn under the manifest.
const PG_V2_VALID = [
  ["pg-orchestrator", { type: "question", task_id: "pg-2026-10-29-x", from: "core", to: "orchestrator", subject: "which option", body: "A or B?" }],
  ["pg-orchestrator", { type: "status", task_id: "pg-2026-10-29-x", from: "devops", to: "orchestrator", subject: "progress", body: { done: 1 } }],
  ["pg-control", { type: "sprint-start", task_id: "pg-2026-10-29-s", sprint_id: "s1", from: "orchestrator", to: "*", subject: "sprint one" }],
  ["pg-control", { type: "rotate", task_id: "pg-2026-10-29-r", from: "orchestrator", to: "core", subject: "rotate now" }],
  ["pg-status", { type: "result", task_id: "pg-2026-10-29-x", from: "core", to: "orchestrator", subject: "did it", summary: "PASS — did it",
    body: { commits: [{ sha: "abc1234", branch: "worker/core", message: "m" }], consent_basis: "orchestrator-dispatch-only" }, affected_files: ["a.js"] }],
  ["pg-status", { type: "result", task_id: "pg-2026-10-29-y", from: "reviewer", to: "orchestrator", subject: "reviewed", summary: "APPROVE — 0 blocking" }],
  ["pg-status", { type: "handoff", task_id: "pg-2026-10-29-x", from: "core", to: "orchestrator", subject: "rotating", body: { done: "a", pending: "b" } }],
  ["pg-telemetry", { type: "heartbeat", from: "core", ts: new Date().toISOString(),
    context: { size_tokens: 1000, tier_threshold_pct: 50, rotation_recommended: false }, activity: { state: "working" } }],
  ["pg-core", { type: "task", task_id: "pg-2026-10-29-t", from: "orchestrator", to: "core", subject: "do the thing", body: "what and why",
    context: "why", background: "more", scope: "small", files: { read: ["a"], write: ["b"] },
    constraints: ["no x"], required_checks: ["test"], acceptance_criteria: ["works"],
    checks: [{ name: "test", run: "npm test", pass_condition: "passes" }] }],
  ["pg-devops", { type: "note", task_id: "pg-2026-10-29-n", from: "orchestrator", to: "devops", subject: "fyi" }],
  ["pg-reviewer", { type: "task", task_id: "pg-2026-10-29-rv", from: "orchestrator", to: "reviewer", subject: "review it",
    body: { base: "main", head: "worker/core", checklist: ["tests"] } }],
];

async function testPgManifest(client) {
  console.log("\n── pg manifest: shape, v2-valid traffic, real-message replay ──");
  if (/:8080\b/.test(BROKER_URL)) { console.log("  (skipped: refusing to register the real pg namespace on port 8080)"); return; }
  const manifestPath = "schemas/manifests/pg.json";
  const pg = JSON.parse(readFileSync(manifestPath, "utf-8"));
  const asNames = pg.workers.map(w => `${w.name}:${w.inbox}:${w.role}`).sort();
  expect(JSON.stringify(asNames) === JSON.stringify(["core:pg-core:worker", "devops:pg-devops:worker", "orchestrator:pg-orchestrator:orchestrator", "reviewer:pg-reviewer:reviewer"]),
    "pg workers: as= name is the inbox minus 'pg-', reviewer has role reviewer", asNames);
  expect(pg.strict === false, "pg manifest is warn-only (strict false)");

  const setup = readFileSync("setup-schemas-pg.js", "utf-8");
  const v2Channels = [...setup.matchAll(/channel:\s*"(pg-[a-z-]+)"/g)].map(m => m[1]).sort();
  expect(JSON.stringify(v2Channels) === JSON.stringify(pg.channels.map(c => c.name).sort()),
    "pg manifest declares exactly the channels setup-schemas-pg.js registers", v2Channels);

  let r = await register(client, pg);
  expect(!r.isError, "pg.json registers", r.text);

  for (const [channel, msg] of PG_V2_VALID) {
    r = await send(client, channel, msg, msg.from);
    expect(accepted(r), `v2-valid ${msg.type} on ${channel} accepted with no warning`, r.text);
  }

  // The replay source is a fixture the test builds (the pg messages above, as a messages table), never the live
  // broker's DB; PG_REPLAY_DB is an explicit opt-in to replay a copy of some other DB.
  const dir = mkdtempSync(join(tmpdir(), "pg-replay-"));
  let src = process.env.PG_REPLAY_DB;
  if (!src) {
    src = join(dir, "fixture.db");
    const fx = new Database(src);
    fx.exec("CREATE TABLE messages (id INTEGER PRIMARY KEY AUTOINCREMENT, channel TEXT, sender TEXT, content TEXT)");
    const ins = fx.prepare("INSERT INTO messages (channel, sender, content) VALUES (?, ?, ?)");
    for (const [channel, msg] of PG_V2_VALID) ins.run(channel, msg.from, JSON.stringify(msg));
    fx.close();
  }
  try {
    const ro = new Database(src, { readonly: true, fileMustExist: true });
    await ro.backup(join(dir, "copy.db"));
    ro.close();
    const copy = new Database(join(dir, "copy.db"), { readonly: true });
    const rows = copy.prepare("SELECT channel, sender, content FROM messages WHERE channel LIKE 'pg-%' ORDER BY id DESC LIMIT 50").all().reverse();
    copy.close();
    // channel -> the v2 schema setup-schemas-pg.js registers for it
    const v2File = Object.fromEntries([...setup.matchAll(/channel:\s*"(pg-[a-z-]+)",\s*file:\s*"([^"]+)"/g)].map(m => [m[1], m[2]]));
    const ajv = new Ajv({ allErrors: true, strict: false, validateFormats: false });
    const v2 = {};
    const v2Valid = (channel, content) => {
      v2[channel] ??= ajv.compile(JSON.parse(readFileSync(v2File[channel], "utf-8")));
      return v2[channel](JSON.parse(content));
    };
    let rejected = 0, warned = 0, regressions = 0;
    for (const row of rows) {
      const rr = await call(client, "send_message", { channel: row.channel, sender: row.sender, content: row.content });
      if (rr.isError) { rejected++; console.error(`     rejected ${row.channel}: ${rr.text.slice(0, 200)}`); }
      else if (/WARN/.test(rr.text)) {
        warned++;
        const parity = !v2Valid(row.channel, row.content);   // v2 flags it too: not a manifest regression
        if (!parity) regressions++;
        console.log(`     warn ${row.channel} (${parity ? "v2 warns too" : "v2 ACCEPTS"}): ${rr.text.replace(/^.*\[WARN/, "[WARN").slice(0, 160)}`);
      }
    }
    console.log(`  replayed ${rows.length} real pg messages: rejected=${rejected} warned=${warned} (manifest-only warnings=${regressions})`);
    expect(rejected === 0, `real pg replay (${rows.length} messages): zero rejections`);
    expect(regressions === 0, `real pg replay: every warning is one the v2 schema raises too (no manifest-only warnings)`);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

// ─── manifest format v2 ───────────────────────────────────────────────────────
// channel_groups, extends, envelope_required, $workers/$role tokens and default_from_to are resolved by
// resolveManifest (lib/namespaces.js) into the v1 shape before compiling. Each case registers its own
// namespace `${NS}<tag>` and judges by what the broker does with a message (accepted vs WARN).

const v2m = (tag, over = {}) => {
  const n = `${NS}${tag}`, c = (k) => `${n}-${k}`;
  return { ns: n, version: "3.0", strict: false,
    workers: [{ name: "boss", inbox: c("boss"), role: "orchestrator" }, { name: "wk", inbox: c("wk"), role: "worker" }],
    channels: [{ name: c("status"), kind: "status", types: ["result", "status"] }],
    ...over };
};
const v2c = (tag, k) => `${NS}${tag}-${k}`;
const stMsg = (over = {}) => ({ type: "status", task_id: "t-0001", from: "wk", to: "boss", subject: "status ok", ...over });
const warned = (r) => !r.isError && /WARN/.test(r.text);

async function testChannelGroups(client) {
  console.log("\n── manifest v2: channel_groups ──");
  const grp = { names: [v2c("a", "x"), v2c("a", "y")], kind: "worker-inbox", types: ["task"], extensions: { task: { required: ["scope"] } } };
  let r = await register(client, v2m("a", { channel_groups: [grp] }));
  expect(!r.isError, "a manifest with channel_groups registers", r.text);
  const task = (over = {}) => ({ type: "task", task_id: "t-0001", from: "boss", to: "wk", subject: "do it", ...over });
  for (const k of ["x", "y"]) {
    r = await send(client, v2c("a", k), task());
    expect(warned(r) && /\/?scope/.test(r.text), `group channel '${k}' got the group's extension (missing scope warns)`, r.text);
    r = await send(client, v2c("a", k), task({ scope: "small" }));
    expect(accepted(r), `group channel '${k}' accepts a task with scope`, r.text);
  }
  r = await send(client, v2c("a", "status"), stMsg());
  expect(accepted(r), "channels[] entries still work next to channel_groups", r.text);

  r = await register(client, v2m("a", { channel_groups: [{ ...grp, names: [v2c("a", "status")] }] }));
  expect(r.isError && /declared twice/.test(r.text), "a group name that is also in channels[] is rejected as 'declared twice'", r.text);
  r = await register(client, v2m("a", { channel_groups: [grp, { ...grp, names: [v2c("a", "y")] }] }));
  expect(r.isError && /declared twice/.test(r.text), "a name in two groups is rejected as 'declared twice'", r.text);
  const { names: _n, ...noNames } = grp;
  r = await register(client, v2m("a", { channel_groups: [noNames] }));
  expect(r.isError && /names/.test(r.text), "a group without names is rejected, naming the field", r.text);
  r = await register(client, v2m("a", { channel_groups: [{ ...grp, names: [] }] }));
  expect(r.isError, "a group with an empty names list is rejected", r.text);
  r = await register(client, v2m("a", { channel_groups: [{ ...grp, name: v2c("a", "z") }] }));
  expect(r.isError, "a group may not carry a single 'name' (additionalProperties)", r.text);
}

async function testExtends(client) {
  console.log("\n── manifest v2: extends ──");
  const B = `${NS}b`, C = `${NS}c`;
  let r = await register(client, v2m("b", {
    channels: [{ name: v2c("b", "status"), kind: "status", types: ["result", "status", "ping"] },
               { name: v2c("b", "wk"), kind: "worker-inbox", types: ["task"] }],
    local_types: { ping: { required: ["nonce"] } },
  }));
  expect(!r.isError, "base manifest registers", r.text);

  const derived = (over = {}) => ({ ns: C, version: "3.0", strict: false, extends: B, workers: [{ name: "wk2", inbox: v2c("c", "wk2"), role: "worker" }], ...over });
  r = await register(client, derived());
  expect(!r.isError, "a manifest with only workers[] and extends registers (channels are inherited)", r.text);
  const ping = (over = {}) => ({ type: "ping", task_id: "t-0001", from: "wk", to: "boss", subject: "ping ok", ...over });
  r = await send(client, v2c("c", "status"), ping());
  expect(warned(r) && /\/nonce/.test(r.text) && r.text.includes(`[manifest ${C} local_types.ping]`),
    "base channel is re-prefixed to the derived ns and inherits the base local type (source names the derived ns)", r.text);
  r = await send(client, v2c("c", "status"), ping({ nonce: "n" }));
  expect(accepted(r), "inherited local type accepts a valid message", r.text);
  r = await send(client, v2c("c", "wk"), { type: "task", task_id: "t-0001", from: "boss", to: "wk", subject: "task ok" });
  expect(accepted(r), "a second inherited channel (<ns>-wk) is declared", r.text);
  r = await send(client, v2c("c", "wk2"), { type: "task", task_id: "t-0001", from: "boss", to: "wk", subject: "task ok" });
  expect(accepted(r) && !r.isError, "(a worker alone does not declare a channel: <ns>-wk2 stays undeclared)", r.text);

  r = await register(client, derived({ local_types: { ping: { required: ["other"] } } }));
  expect(!r.isError, "derived manifest overriding a local type registers", r.text);
  r = await send(client, v2c("c", "status"), ping());
  expect(warned(r) && /\/other/.test(r.text) && !/\/nonce/.test(r.text), "local_types entry replaces the base entry whole (other required, nonce no longer)", r.text);

  r = await register(client, derived({ channels: [{ name: v2c("c", "status"), kind: "status", types: ["status"] }] }));
  expect(!r.isError, "derived manifest redeclaring an inherited channel registers", r.text);
  r = await send(client, v2c("c", "status"), { type: "result", task_id: "t-0001", from: "wk", to: "boss", subject: "result ok", summary: "PASS — ok" });
  expect(warned(r), "channels merge by name: the local channel replaces the base one (result no longer accepted)", r.text);
  r = await send(client, v2c("c", "wk"), { type: "task", task_id: "t-0001", from: "boss", to: "wk", subject: "task ok" });
  expect(accepted(r), "... and the other base channel is kept", r.text);

  r = await register(client, derived({ strict: true }));
  expect(!r.isError, "derived scalars win (strict: true over the base's false)", r.text);
  r = await send(client, v2c("c", "status"), ping());
  expect(r.isError, "strict from the derived manifest rejects an invalid message", r.text);

  r = await register(client, derived({ ns: `${NS}c2`, extends: `${NS}nobase` }));
  expect(r.isError && /not registered/.test(r.text), "extends a namespace that is not registered: rejected", r.text);

  // cycle: P, then Q extends P, then P extends Q
  const P = `${NS}p`, Q = `${NS}q`;
  r = await register(client, v2m("p"));
  expect(!r.isError, "cycle setup: P registers", r.text);
  r = await register(client, { ...v2m("q"), extends: P });
  expect(!r.isError, "cycle setup: Q extends P registers", r.text);
  r = await register(client, { ...v2m("p"), extends: Q });
  expect(r.isError && /extends: cycle/.test(r.text) && r.text.includes(P) && r.text.includes(Q), "P extends Q (which extends P): rejected as a cycle, naming both", r.text);
  r = await register(client, { ...v2m("p"), extends: P });
  expect(r.isError && /extends: cycle/.test(r.text), "a manifest extending itself: rejected as a cycle", r.text);

  // depth: d0 <- d1 <- ... ; the chain cap is 8
  let first = null;
  for (let k = 0; k <= 10 && !first; k++) {
    r = await register(client, k === 0 ? v2m("d0") : { ...v2m(`d${k}`), extends: `${NS}d${k - 1}` });
    if (r.isError) first = { k, text: r.text };
  }
  expect(first && first.k === 9 && /deeper than 8/.test(first.text), "extends chain: 8 levels register, the 9th is rejected ('deeper than 8')", first);
}

async function testEnvelopeRequired(client) {
  console.log("\n── manifest v2: envelope_required ──");
  const E = `${NS}e`;
  const loose = ["type", "task_id", "subject"];
  let r = await register(client, v2m("e", {
    channels: [{ name: v2c("e", "status"), kind: "status", types: ["ping", "result", "status"] },
               { name: v2c("e", "wk"), kind: "worker-inbox", types: ["ping"] },
               { name: v2c("e", "wk2"), kind: "worker-inbox", types: ["ping"],
                 extensions: { ping: { envelope_required: ["type"] } } }],
    local_types: { ping: { envelope_required: loose, required: ["nonce"] } },
  }));
  expect(!r.isError, "local_types.<t>.envelope_required registers", r.text);
  r = await send(client, v2c("e", "status"), { type: "ping", task_id: "t-0001", subject: "ping ok", nonce: "n" });
  expect(accepted(r), "a local type without from/to is accepted when envelope_required leaves them out", r.text);
  r = await send(client, v2c("e", "status"), { type: "ping", task_id: "t-0001", nonce: "n" });
  expect(warned(r) && /\[base envelope\]/.test(r.text) && /subject/.test(r.text), "a field that envelope_required keeps is still required (subject)", r.text);
  r = await send(client, v2c("e", "status"), { type: "ping", subject: "ping ok", nonce: "n" });
  expect(warned(r) && /task_id/.test(r.text), "... task_id likewise", r.text);
  r = await send(client, v2c("e", "wk"), { type: "ping", nonce: "n" });
  expect(warned(r), "the local_types list applies on every channel without an override", r.text);
  r = await send(client, v2c("e", "wk2"), { type: "ping", nonce: "n" });
  expect(accepted(r), "channel-level extensions.<t>.envelope_required overrides the local_types list", r.text);
  r = await send(client, v2c("e", "wk2"), { nonce: "n" });
  expect(warned(r), "'type' stays required even when the list is only [type] (no type: unknown type)", r.text);

  r = await register(client, v2m("e", {
    channels: [{ name: v2c("e", "status"), kind: "status", types: ["ping"] }],
    local_types: { ping: { required: ["nonce"] } },
    extensions: { ping: { envelope_required: ["type", "task_id"] } },
  }));
  expect(!r.isError, "namespace-level extensions.<t>.envelope_required registers", r.text);
  r = await send(client, v2c("e", "status"), { type: "ping", task_id: "t-0001", nonce: "n" });
  expect(accepted(r), "namespace-level envelope_required loosens the implied envelope", r.text);

  const bad = async (label, over, re) => {
    const x = await register(client, v2m("e", { local_types: { ping: { required: ["nonce"] } }, channels: [{ name: v2c("e", "status"), kind: "status", types: ["ping", "result"] }], ...over }));
    expect(x.isError && re.test(x.text), label, x.text);
  };
  await bad("envelope_required on a base type (extensions.result) is rejected", { extensions: { result: { envelope_required: ["type"] } } }, /extensions\.result\.envelope_required: only for a local_types entry/);
  await bad("envelope_required on a base type at channel level is rejected",
    { channels: [{ name: v2c("e", "status"), kind: "status", types: ["ping", "result"], extensions: { result: { envelope_required: ["type"] } } }] },
    /channel '[^']+' extensions\.result\.envelope_required: only for a local_types entry/);
  await bad("envelope_required under roles.<role>.extensions is rejected",
    { roles: { worker: { extensions: { ping: { envelope_required: ["type"] } } } } }, /roles\.worker\.extensions\.ping\.envelope_required/);
  await bad("envelope_required with envelope:false is rejected",
    { local_types: { ping: { envelope: false, envelope_required: ["type"], required: ["type"] } } }, /local_types\.ping: envelope_required needs the implied envelope/);
  await bad("envelope_required on a channel extension of an envelope:false type is rejected",
    { local_types: { ping: { envelope: false, required: ["type"] } },
      channels: [{ name: v2c("e", "status"), kind: "status", types: ["ping"], extensions: { ping: { envelope_required: ["type"] } } }] },
    /envelope_required: only for a local_types entry with the implied envelope/);
  await bad("a field outside type/task_id/from/to/subject is rejected",
    { local_types: { ping: { envelope_required: ["type", "nonce"] } } }, /envelope_required/);
  await bad("duplicate entries are rejected", { local_types: { ping: { envelope_required: ["type", "type"] } } }, /envelope_required/);
}

async function testTokensAndDefaults(client) {
  console.log("\n── manifest v2: $workers / $role tokens, default_from_to ──");
  const workers = (tag) => [
    { name: "boss", inbox: v2c(tag, "boss"), role: "orchestrator" },
    { name: "wk", inbox: v2c(tag, "wk"), role: "worker" },
    { name: "wk2", inbox: v2c(tag, "wk2"), role: "worker" },
    { name: "rev", inbox: v2c(tag, "rev"), role: "reviewer" },
  ];
  const tok = (tag, ext, over = {}) => v2m(tag, { workers: workers(tag), extensions: { status: { enums: ext } }, ...over });
  const S = (tag) => v2c(tag, "status");

  let r = await register(client, tok("t", { from: ["$role:worker"], to: ["$role:orchestrator", "*"] }));
  expect(!r.isError, "$role tokens in enums.from / enums.to register", r.text);
  for (const [from, to, ok, label] of [["wk", "boss", true, "worker -> orchestrator"], ["wk2", "*", true, "second worker -> literal '*'"],
      ["rev", "boss", false, "reviewer is not a $role:worker"], ["wk", "rev", false, "reviewer is not a $role:orchestrator"], ["stranger", "boss", false, "unknown sender"]]) {
    r = await send(client, S("t"), stMsg({ from, to }));
    expect(ok ? accepted(r) : warned(r), `$role tokens: ${label} ${ok ? "accepted" : "warns"}`, r.text);
  }
  r = await send(client, S("t"), stMsg({ from: "wk", to: "boss" }));
  expect(accepted(r), "$role tokens expand against workers[] (control)", r.text);

  r = await register(client, tok("w", { from: ["$workers"] }));
  expect(!r.isError, "$workers registers", r.text);
  for (const f of ["boss", "wk", "wk2", "rev"]) {
    r = await send(client, S("w"), stMsg({ from: f }));
    expect(accepted(r), `$workers: ${f} accepted`, r.text);
  }
  r = await send(client, S("w"), stMsg({ from: "stranger" }));
  expect(warned(r), "$workers: a non-worker sender warns", r.text);

  r = await register(client, tok("m", { from: ["$role:reviewer", "ops"] }));
  expect(!r.isError, "a token mixes with a literal", r.text);
  for (const [f, ok] of [["rev", true], ["ops", true], ["wk", false]]) {
    r = await send(client, S("m"), stMsg({ from: f }));
    expect(ok ? accepted(r) : warned(r), `mixed list: ${f} ${ok ? "accepted" : "warns"}`, r.text);
  }

  r = await register(client, tok("u", { from: ["$workers", "$nobody"] }));
  expect(r.isError && /unknown token '\$nobody'/.test(r.text) && /extensions\.status\.enums\.from/.test(r.text), "an unknown token is rejected, naming the token and its path", r.text);
  r = await register(client, tok("u", { from: ["$nobdy"] }));
  expect(r.isError && /unknown token '\$nobdy'/.test(r.text), "a bare unknown $token (no other token in the manifest) is rejected, not taken as a literal", r.text);
  r = await register(client, v2m("v1desc", { workers: workers("v1desc"), channels: [{ name: S("v1desc"), kind: "status", types: ["status"] }],
    extensions: { status: { properties: { note: { type: "string", description: "$workers post this" } } } } }));
  expect(!r.isError, "a v1 manifest with '$workers' in a description compiles as v1, not treating $ as a token", r.text);
  r = await register(client, tok("u", { to: ["$role:janitor"] }));
  expect(r.isError && /unknown token '\$role:janitor'/.test(r.text), "an unknown $role is rejected", r.text);
  r = await register(client, tok("u", { from: ["$workers"] }, { channels: [{ name: S("u"), kind: "status", types: ["status"],
    extensions: { status: { enums: { to: ["$role:nope"] } } } }] }));
  expect(r.isError && /channel '[^']+' extensions\.status\.enums\.to/.test(r.text), "tokens are checked in channel-level extensions too", r.text);
  r = await register(client, tok("u", { from: ["$workers"] }, { roles: { worker: { extensions: { status: { enums: { from: ["$bogus"] } } } } } }));
  expect(r.isError && /roles\.worker\.extensions\.status\.enums\.from/.test(r.text), "... and in role-level extensions", r.text);

  // default_from_to
  const dft = (tag, over = {}) => v2m(tag, { default_from_to: true, workers: workers(tag),
    channels: [{ name: S(tag), kind: "status", types: ["status", "result", "blob"] }],
    local_types: { blob: { envelope: false, required: ["blob"] } }, ...over });
  r = await register(client, v2m("n", { workers: workers("n") }));
  expect(!r.isError, "control manifest (no default_from_to) registers", r.text);
  r = await send(client, S("n"), stMsg({ from: "stranger", to: "nobody" }));
  expect(accepted(r), "without default_from_to any from/to is accepted (opt-in)", r.text);

  r = await register(client, dft("f"));
  expect(!r.isError, "default_from_to: true registers", r.text);
  for (const [from, to, ok] of [["wk", "boss", true], ["boss", "*", true], ["rev", "wk2", true], ["stranger", "boss", false], ["wk", "nobody", false]]) {
    r = await send(client, S("f"), stMsg({ from, to }));
    expect(ok ? accepted(r) : warned(r), `default_from_to: from=${from} to=${to} ${ok ? "accepted" : "warns"}`, r.text);
  }
  r = await send(client, S("f"), { type: "result", task_id: "t-0001", from: "stranger", to: "boss", subject: "result ok", summary: "PASS — ok" });
  expect(warned(r) && /\/from/.test(r.text), "default_from_to applies to every base type on the channel (result)", r.text);
  r = await send(client, S("f"), { type: "blob", blob: 1, from: "stranger", to: "nobody" });
  expect(accepted(r), "default_from_to skips envelope:false local types", r.text);

  r = await register(client, dft("g", { extensions: { status: { enums: { from: ["stranger"] } } } }));
  expect(!r.isError, "default_from_to with an explicit from enum registers", r.text);
  r = await send(client, S("g"), stMsg({ from: "stranger", to: "boss" }));
  expect(accepted(r), "a field already constrained in extensions is skipped (default not ANDed in): from 'stranger' accepted", r.text);
  r = await send(client, S("g"), stMsg({ from: "wk", to: "boss" }));
  expect(warned(r), "... and the explicit enum is the one that applies (wk is not in ['stranger'])", r.text);
  r = await send(client, S("g"), stMsg({ from: "stranger", to: "nobody" }));
  expect(warned(r), "... while the unconstrained field (to) still gets the default", r.text);

  r = await register(client, dft("h", { channels: [{ name: S("h"), kind: "status", types: ["status"], extensions: { status: { patterns: { to: "^b" } } } }] }));
  expect(!r.isError, "default_from_to with a channel-level pattern on 'to' registers", r.text);
  r = await send(client, S("h"), stMsg({ from: "wk", to: "bxyz" }));
  expect(accepted(r), "a pattern-constrained field is skipped too ('bxyz' is not a worker but matches ^b)", r.text);
}

// ─── v2 addendum: duplicates under extends, same-name replacement, base from/to ──

async function testV2Addendum(client) {
  console.log("\n── manifest v2: duplicates under extends, same-name replacement, base from/to ──");
  const B = `${NS}ab`, C = `${NS}ac`;
  let r = await register(client, v2m("ab", {
    channels: [{ name: v2c("ab", "status"), kind: "status", types: ["result", "status"] }, { name: v2c("ab", "wk"), kind: "worker-inbox", types: ["task"] }],
  }));
  expect(!r.isError, "addendum setup: base registers", r.text);
  const derived = (over = {}) => ({ ns: C, version: "3.0", strict: false, extends: B, workers: [{ name: "wk2", inbox: v2c("ac", "wk2"), role: "worker" }], ...over });
  const twice = v2c("ac", "twice");
  const chan = { name: twice, kind: "worker-inbox", types: ["task"] };

  r = await register(client, derived({ channels: [chan], channel_groups: [{ names: [twice], kind: "worker-inbox", types: ["task"] }] }));
  expect(r.isError && /channel '[^']*twice' declared twice/.test(r.text), "extends: the same channel in channels[] and channel_groups is rejected 'declared twice'", r.text);
  r = await register(client, derived({ channel_groups: [{ names: [twice], kind: "worker-inbox", types: ["task"] }, { names: [twice], kind: "worker-inbox", types: ["task"] }] }));
  expect(r.isError && /declared twice/.test(r.text), "extends: a channel in two groups is rejected 'declared twice'", r.text);
  r = await register(client, derived({ channels: [chan, chan] }));
  expect(r.isError && /declared twice/.test(r.text), "extends: a channel twice in channels[] is rejected 'declared twice'", r.text);
  const w = { name: "wk2", inbox: v2c("ac", "wk2"), role: "worker" };
  r = await register(client, derived({ workers: [w, w] }));
  expect(r.isError && /worker 'wk2' declared twice/.test(r.text), "extends: a local worker declared twice is rejected 'declared twice'", r.text);

  // A local entry with a base entry's name replaces it (no duplicate error): channel kind and worker role change.
  r = await register(client, derived({
    channels: [{ name: v2c("ac", "wk"), kind: "worker-inbox", types: ["question"] }],
    workers: [{ name: "wk", inbox: v2c("ac", "wk"), role: "reviewer" }, w],
  }));
  expect(!r.isError, "extends: a local channel and a local worker replacing base entries of the same name still register", r.text);
  r = await send(client, v2c("ac", "wk"), { type: "task", task_id: "t-0001", from: "boss", to: "wk", subject: "task ok" });
  expect(warned(r), "... the local channel replaced the base one (task no longer accepted on it)", r.text);
  r = await send(client, v2c("ac", "wk"), { type: "question", task_id: "t-0001", from: "boss", to: "wk", subject: "question ok" });
  expect(accepted(r), "... and its new type is accepted", r.text);
  r = await call(client, "get_namespace", { ns: C });
  const wkRole = JSON.parse(r.text.slice(r.text.indexOf("{"), r.text.lastIndexOf("}") + 1)).workers?.find?.(x => x.name === "wk")?.role;
  expect(wkRole === "reviewer", "... and the local worker replaced the base worker (role reviewer)", r.text.slice(0, 300));

  // default_from_to reads base schemas' top-level properties only: pin which types it can constrain.
  const dir = new URL("./schemas/base/", import.meta.url).pathname;
  const noTo = ["heartbeat", "resolved"];
  const typesOf = (s) => (s.properties?.type?.const ? [s.properties.type.const] : s.properties?.type?.enum || []);
  const files = readdirSync(dir).filter(f => f.endsWith(".json"));
  const missingFrom = [], missingTo = [];
  for (const f of files) {
    const s = JSON.parse(readFileSync(join(dir, f), "utf8"));
    for (const t of typesOf(s)) {
      if (!s.properties?.from) missingFrom.push(t);
      if (!s.properties?.to) missingTo.push(t);
    }
  }
  expect(files.length > 0 && missingFrom.length === 0, "every base type declares `from` at the top level of its schema (default_from_to sees top-level properties only)", missingFrom);
  expect(JSON.stringify(missingTo.sort()) === JSON.stringify(noTo),
    `the only base types without a top-level \`to\` are ${noTo.join(", ")} (default_from_to skips them; revisit it if this set changes)`, missingTo);
}

// ─── dx / tally: manifest v2 rewrite is equivalent to the 03eceb7 originals ───

const MIGRATION_BASE = "03eceb7";
// Child process: a private DB_PATH, one manifest registered, then verdicts for a fixture list. No broker, no port.
const REPLAY_SCRIPT = `
import { readFileSync, writeFileSync } from "fs";
const { dir, libUrl } = JSON.parse(process.env.REPLAY_ARGS);
process.env.DB_PATH = dir + "/replay.db";
const { stmtNsUpsert } = await import(libUrl.replace("namespaces.js", "db.js"));
const lib = await import(libUrl);
const { manifest, fixtures } = JSON.parse(readFileSync(dir + "/in.json", "utf8"));
const compiled = lib.compileManifest(manifest);
stmtNsUpsert.run(manifest.ns, JSON.stringify(manifest), manifest.version ?? null, Date.now());
const verdicts = fixtures.map(([channel, content]) => lib.validateManifestContent(channel, content));
const r = compiled.resolved;
const sortBy = (a) => [...a].sort((x, y) => x.name < y.name ? -1 : 1);
writeFileSync(dir + "/out.json", JSON.stringify({ verdicts, resolved: { ...r, channels: sortBy(r.channels) } }));
`;

function replayManifest(manifest, fixtures) {
  const dir = mkdtempSync(join(tmpdir(), "tn-replay-"));
  try {
    writeFileSync(join(dir, "in.json"), JSON.stringify({ manifest, fixtures }));
    // lib/db.js wants a secret at import; a dummy one, never the real one.
    const env = { ...process.env, SHARED_SECRET: "replay-dummy", REPLAY_ARGS: JSON.stringify({ dir, libUrl: new URL("./lib/namespaces.js", import.meta.url).href }) };
    execFileSync(process.execPath, ["--input-type=module", "-e", REPLAY_SCRIPT], { env, stdio: ["ignore", "ignore", "pipe"], maxBuffer: 1 << 26 });
    return JSON.parse(readFileSync(join(dir, "out.json"), "utf8"));
  } finally { rmSync(dir, { recursive: true, force: true }); }
}

// Fixtures are generated from the ORIGINAL manifest in two steps. Calibration: for every (channel, type) try candidate
// messages (required fields from the base schema and the manifest, a few plausible values) until the original accepts
// one: that is the seed. Mutation: from each seed vary from/to over every worker, '*' and a stranger, delete or mistype
// each field, add an unknown field, change the summary prefix and task_id; plus an unaccepted type and malformed content.
const FIXTURE_VALUES = {
  task_id: (ns) => `${ns}-2026-11-05-fixture`, subject: () => "fixture subject", summary: () => "PASS — fixture ok", context: () => "why", background: () => "more",
  ts: () => "2026-11-05T00:00:00.000Z", sprint_id: () => "s1", wire_compat: () => "additive", constraints: () => ["c"], refs: () => ["r"], evidence: () => "e",
  confidence: () => "confirmed", files: () => ({ read: ["a"], write: ["b"] }), checks: () => [{ name: "t", run: "r", pass_condition: "p" }],
  affected_files: () => ["a"], required_checks: () => ["t"], acceptance_criteria: () => ["ok"], question: () => "which one?", reason: () => "r", decision: () => "approve",
  context_hb: () => ({ size_tokens: 1, tier_threshold_pct: 50, rotation_recommended: false }), activity: () => ({ state: "working" }),
};
const baseRequired = (type) => {
  const dir = new URL("./schemas/base/", import.meta.url).pathname;
  for (const f of readdirSync(dir).filter(f => f.endsWith(".json"))) {
    const s = JSON.parse(readFileSync(join(dir, f), "utf8"));
    const t = s.properties?.type;
    if ((t?.const ?? t?.enum) && [].concat(t.const ?? t.enum).includes(type)) return [...(s.required || []), ...(s.allOf || []).flatMap(a => a.required || [])];
  }
  return [];
};
function seedCandidates(old, ch, type) {
  const names = old.workers.map(w => w.name), orch = old.workers.find(w => w.role === "orchestrator").name, rev = old.workers.find(w => w.role === "reviewer")?.name ?? names[1];
  const exts = [old.extensions?.[type], ch.extensions?.[type], old.local_types?.[type]];
  const need = [...new Set([...baseRequired(type), ...exts.flatMap(e => e?.required || [])])];
  const val = (k, scope, body) => k === "scope" ? scope : k === "body" ? body : k === "context" && type === "heartbeat" ? FIXTURE_VALUES.context_hb() : FIXTURE_VALUES[k]?.(old.ns) ?? "x";
  const out = [];
  for (const base of [["type", "task_id", "from", "to", "subject"], ["type", "from", "ts", "context", "activity"], ["type", "from", "to"]])
    for (const extra of [[], ["summary"], ["summary", "body"], ["body"], ["context", "background"], ["summary", "scope", "evidence", "confidence"], ["scope"]])
      for (const scope of ["small", ["a.js"]]) for (const body of [{ done: "x" }, "text"])
        for (const from of [orch, names[1], rev]) for (const to of [names[1], "*", orch]) {
          const m = {};
          for (const k of [...base, ...extra, ...need]) m[k] = k === "type" ? type : k === "from" ? from : k === "to" ? to : val(k, scope, body);
          if (type === "heartbeat" || m.ts) { m.ts ??= val("ts"); m.context = FIXTURE_VALUES.context_hb(); m.activity = FIXTURE_VALUES.activity(); }
          out.push(JSON.stringify(m));
        }
  return [...new Set(out)];
}

function migrationFixtures(old) {
  const names = old.workers.map(w => w.name), orch = old.workers.find(w => w.role === "orchestrator").name;
  const pairs = old.channels.flatMap(ch => ch.types.map(type => ({ ch, type, cands: seedCandidates(old, ch, type) })));
  const calib = pairs.flatMap((p, i) => p.cands.map(c => [i, [p.ch.name, c]]));
  const seen = replayManifest(old, calib.map(([, f]) => f)).verdicts;
  const seeds = new Map();
  calib.forEach(([i, f], k) => { if (seen[k].ok && !seeds.has(i)) seeds.set(i, JSON.parse(f[1])); });
  const out = [];
  pairs.forEach(({ ch, type }, i) => {
    const seed = seeds.get(i) ?? { type, from: orch, to: names[1] };
    const mk = (over) => JSON.stringify({ ...seed, ...over });
    out.push([ch.name, JSON.stringify(seed)]);
    for (const from of [...names, `${old.ns}-orch`, "nobody"]) out.push([ch.name, mk({ from })]);
    for (const to of [...names, "*", "nobody"]) out.push([ch.name, mk({ to })]);
    for (const k of Object.keys(seed)) {
      const gone = { ...seed }; delete gone[k];
      out.push([ch.name, JSON.stringify(gone)]);
      out.push([ch.name, mk({ [k]: typeof seed[k] === "number" ? "x" : 12345 })]);
      out.push([ch.name, mk({ [k]: null })]);
    }
    out.push([ch.name, mk({ zz_unknown_field: 1 })]);
    for (const s of ["PASS — fixture ok", "FAIL — x", "SKIP — x", "APPROVE — x", "ADVISE — x", "BLOCK — x", "nope"]) out.push([ch.name, mk({ summary: s })]);
    out.push([ch.name, mk({ task_id: "bad id" })]);
    out.push([ch.name, mk({ subject: "" })]);
  });
  for (const ch of old.channels) {
    out.push([ch.name, JSON.stringify({ type: "not-a-type", from: orch, to: names[1] })]);
    out.push([ch.name, "{not json"]); out.push([ch.name, "[]"]); out.push([ch.name, "{}"]);
  }
  return { fixtures: out, seeded: seeds.size, pairs: pairs.length };
}

const canon = (o) => JSON.stringify(o, (_k, v) => (v && typeof v === "object" && !Array.isArray(v) ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1))) : v));

// cb-2026-11-14-dx-plan-gate (orchestrator-approved #216179): dx.json intentionally gained exactly two type-list
// additions after 03eceb7 — `plan` on dx-status and `plan-decision` on the worker inboxes (plus the plan_gate flag,
// which is not part of verdicts). Apply only those to the baseline so every other part of the manifest stays pinned.
function applyDxPlanGateToBaseline(old, now) {
  const inboxes = new Set(now.channel_groups.find((g) => g.kind === "worker-inbox" && g.names.length > 1)?.names ?? []);
  // 14 = the 11 of 03eceb7 plus dx-commerce, dx-workforce and dx-vision (see applyDxCommerceToBaseline, applyDxWorkerAfterToBaseline)
  expect(inboxes.size === 14 && inboxes.has("dx-commerce") && inboxes.has("dx-workforce") && inboxes.has("dx-vision"), "dx: found the 14 worker inboxes of the worker-inbox group (11 + dx-commerce + dx-workforce + dx-vision)", [...inboxes]);
  old.plan_gate = true;
  for (const c of old.channels) {
    if (c.name === "dx-status") c.types = [...c.types, "plan"];
    else if (inboxes.has(c.name)) c.types = [...c.types, "plan-decision"];
  }
}

// cb-2026-11-20-dx-commerce-worker (a692459): dx.json intentionally gained worker `commerce` (inbox dx-commerce).
// The delta applied to the 03eceb7 baseline is exactly: (1) worker `commerce` right after `kisan`, (2) channel
// `dx-commerce`, a copy of dx-kisan, right after it, (3) `commerce` right after `kisan` in every string list that
// names workers (the `to` enums) and in the depends_on task-id pattern. Nothing else may differ. Must run after
// applyDxPlanGateToBaseline so dx-commerce inherits dx-kisan's plan-decision type.
function applyDxCommerceToBaseline(old) {
  const addAfterKisan = (list, make) => { const i = list.findIndex((x) => make.match(x)); list.splice(i + 1, 0, make.add(list[i])); };
  addAfterKisan(old.workers, { match: (w) => w.name === "kisan", add: () => ({ name: "commerce", inbox: "dx-commerce", role: "worker" }) });
  addAfterKisan(old.channels, { match: (c) => c.name === "dx-kisan", add: (c) => ({ ...structuredClone(c), name: "dx-commerce" }) });
  const walk = (v) => {
    if (Array.isArray(v)) {
      if (v.includes("kisan") && !v.includes("commerce")) v.splice(v.indexOf("kisan") + 1, 0, "commerce");
      v.forEach(walk);
    } else if (v && typeof v === "object") {
      for (const [k, x] of Object.entries(v)) {
        if (typeof x === "string" && x.includes("|kisan|qa|")) v[k] = x.replace("|kisan|qa|", "|kisan|commerce|qa|");
        else walk(x);
      }
    }
  };
  walk(old);
}

// cb-2026-11-23-dx-workforce-worker / cb-2026-11-24-dx-vision-worker: dx.json intentionally gained worker `workforce`
// (inbox dx-workforce) after `commerce`, then worker `vision` (inbox dx-vision) after `workforce`, each the same delta as
// commerce: (1) worker <name> after <prev>, (2) channel dx-<name>, a copy of dx-<prev>, after it, (3) <name> after <prev>
// in every worker string list and in the depends_on task-id pattern. Nothing else may differ. Apply in order, after
// applyDxCommerceToBaseline.
function applyDxWorkerAfterToBaseline(old, prev, name) {
  const addAfter = (list, match, add) => { const i = list.findIndex(match); list.splice(i + 1, 0, add(list[i])); };
  addAfter(old.workers, (w) => w.name === prev, () => ({ name, inbox: `dx-${name}`, role: "worker" }));
  addAfter(old.channels, (c) => c.name === `dx-${prev}`, (c) => ({ ...structuredClone(c), name: `dx-${name}` }));
  const walk = (v) => {
    if (Array.isArray(v)) {
      if (v.includes(prev) && !v.includes(name)) v.splice(v.indexOf(prev) + 1, 0, name);
      v.forEach(walk);
    } else if (v && typeof v === "object") {
      for (const [k, x] of Object.entries(v)) {
        if (typeof x === "string" && x.includes(`|${prev}|qa|`)) v[k] = x.replace(`|${prev}|qa|`, `|${prev}|${name}|qa|`);
        else walk(x);
      }
    }
  };
  walk(old);
}

function testManifestMigration() {
  console.log(`\n── dx / tally: manifest v2 rewrite == ${MIGRATION_BASE} originals (verdicts, error text, resolved form) ──`);
  for (const n of ["dx", "tally"]) {
    const file = `schemas/manifests/${n}.json`;
    if (!existsSync(file)) { console.log(`  - SKIP ${n}: ${file} is not in this checkout (project manifest not shipped) — equivalence NOT checked`); continue; }
    let before;
    try { before = execFileSync("git", ["show", `${MIGRATION_BASE}:${file}`], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"], maxBuffer: 1 << 26 }); }
    catch { console.log(`  - SKIP ${n}: ${MIGRATION_BASE}:${file} is not reachable in this checkout (shallow clone?) — equivalence NOT checked`); continue; }
    const old = JSON.parse(before), now = JSON.parse(readFileSync(file, "utf8"));
    if (n === "dx") { applyDxPlanGateToBaseline(old, now); applyDxCommerceToBaseline(old); applyDxWorkerAfterToBaseline(old, "commerce", "workforce"); applyDxWorkerAfterToBaseline(old, "workforce", "vision"); }
    expect(now.channel_groups?.length > 0 && now.ns === n && now.strict === false && now.closed === old.closed,
      `${n}: uses channel_groups, keeps ns, strict:false and closed`, { groups: now.channel_groups?.length, strict: now.strict });
    expect(!Object.hasOwn(now, "extends"), `${n}: does not use extends`);
    expect(Buffer.byteLength(JSON.stringify(now)) * 2 < Buffer.byteLength(JSON.stringify(old)), `${n}: at least halves the manifest (${Buffer.byteLength(before)} -> ${statSync(file).size} bytes)`);

    const { fixtures, seeded, pairs } = migrationFixtures(old);
    expect(seeded >= pairs * 0.6, `${n}: calibration found an accepted seed message for ${seeded} of ${pairs} (channel, type) pairs`, { seeded, pairs });
    const a = replayManifest(old, fixtures), b = replayManifest(now, fixtures);
    expect(a.verdicts.length === fixtures.length && b.verdicts.length === fixtures.length, `${n}: replayed ${fixtures.length} generated fixtures on both`);
    const diffs = fixtures.map((f, i) => [i, canon(a.verdicts[i]) === canon(b.verdicts[i])]).filter(([, same]) => !same).map(([i]) => ({ fixture: fixtures[i], old: a.verdicts[i], now: b.verdicts[i] }));
    expect(diffs.length === 0, `${n}: identical verdicts and error text on every fixture`, diffs.slice(0, 2));
    const ok = a.verdicts.filter(v => v.ok).length, errTexts = new Set(a.verdicts.filter(v => !v.ok).map(v => v.errors));
    expect(ok > 100 && ok < fixtures.length - 100 && errTexts.size > 50, `${n}: the fixtures are not vacuous (${ok} accepted, ${fixtures.length - ok} rejected, ${errTexts.size} distinct error texts)`);
    expect(canon(a.resolved) === canon(b.resolved), `${n}: both resolve to the same v1 manifest (channels compared by name)`);
    const count = (m) => `${m.channels.length} channels, ${m.workers.length} workers, ${Object.keys(m.local_types || {}).length} local types, ${Object.keys(m.extensions || {}).length} extension types`;
    expect(count(a.resolved) === count(old) &&count(b.resolved) === count(old), `${n}: nothing dropped (${count(old)})`, [count(a.resolved), count(b.resolved)]);
  }
}

// ─── main ─────────────────────────────────────────────────────────────────────

async function main() {
  console.log(`[test-namespaces]  broker=${BROKER_URL}  ns=${NS}`);
  const { client, transport } = await connect("test-namespaces");
  try {
    await testBase(client);
    await testRegisterRejects(client);
    await testValidationAndReload(client);
    await testLocalTypes(client);
    await testSummaryPrefixes(client);
    await testStrict(client);
    await testV2Precedence(client);
    await testManifestCredential(client);
    await testPgManifest(client);
    await testChannelGroups(client);
    await testExtends(client);
    await testEnvelopeRequired(client);
    await testTokensAndDefaults(client);
    await testV2Addendum(client);
  } finally {
    await cleanup(client);
    await transport.close();
  }
  // After the client is closed: the replays block the event loop for seconds, which would let the idle keep-alive socket die.
  testManifestMigration();

  console.log(`\n──────────────────────────────────────────────────────`);
  console.log(`[test-namespaces]  passed=${passed}  failed=${failed}`);
  if (failed === 0) console.log("  ALL TESTS PASSED");
  else { console.error("  SOME TESTS FAILED"); process.exitCode = 1; }
}

main().catch(e => { console.error("[test-namespaces] FATAL:", e); process.exit(1); });
