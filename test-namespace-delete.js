// delete_namespace / DELETE /namespaces/:ns (lib/namespace-delete.js) against its own throwaway broker:
//   - dry_run needs no token, reports rows per table and writes nothing
//   - real delete: token required (none/wrong -> 403, header or body), 503 with no ADMIN_SECRET
//   - 409 when WORKERS_CONFIG has an entry or a message is under 7 days old, unless force=true;
//     a dry run reports that as would_refuse with 200
//   - removes manifest, adoption row, cursors, channel schemas, verifications; messages stay unless
//     purge_messages=true; 404 once nothing is left
//   - exact prefix: d<tag> never touches d<tag>b (a vs ab)
//   - fail closed: dry_run is a dry run unless false/"false"/"0"/absent (body "true", ?dry_run=yes|TRUE);
//     ns must be a manifest name (^[a-z][a-z0-9]{0,15}$): d_<tag>, dv-sprint, uppercase, 17 chars -> 400
//   - the tool is admin-only: absent from every profile and from the no-role list
// Seeding the tables the API cannot reach (adoption, verifications, old created_at) writes the scratch
// DB directly. The live broker.db, port 8080 and the live workers file are never touched.

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { mkdtempSync, writeFileSync, rmSync } from "fs";
import { tmpdir } from "os";
import { dirname, join } from "path";
import { fileURLToPath } from "url";
import Database from "better-sqlite3";
import { startScratchBroker } from "./test-lib-broker.js";

const ROOT   = dirname(fileURLToPath(import.meta.url));
const TAG    = Date.now().toString(36);
const NS     = `d${TAG}`;     // deleted in this run
const UND    = `d_${TAG}`;    // not a manifest ns ('_'): rejected before it can match anything
const WILD   = `dx${TAG}`;    // matches UND if '_' were a LIKE wildcard: must not change
const LONGER = `${NS}b`;      // NS is its prefix (a vs ab): must not change
const INUSE  = `dw${TAG}`;    // has a WORKERS_CONFIG entry
const FRESH  = `dr${TAG}`;    // has a message from today
const SECRET = `nsdel-secret-${process.pid}-${TAG}`;
const ADMIN  = `nsdel-admin-${process.pid}-${TAG}`;
const OLD    = Date.now() - 30 * 86400000;

let passed = 0, failed = 0;
function expect(cond, label, detail) {
  if (cond) { passed++; console.log(`  ✓ ${label}`); return true; }
  failed++; console.error(`  ✗ ${label}`);
  if (detail !== undefined) console.error(`     detail: ${String(typeof detail === "string" ? detail : JSON.stringify(detail)).slice(0, 700)}`);
  process.exitCode = 1; return false;
}

// ── scratch broker ───────────────────────────────────────────────────────────

const dir = mkdtempSync(join(tmpdir(), "nsdel-test-"));
const DB = join(dir, "broker.db");
const workersConfig = join(dir, "workers.json");
writeFileSync(workersConfig, JSON.stringify([{ name: `${INUSE}-backend`, ns: INUSE, args: ["backend", "--inbox-channel", `${INUSE}-backend`] }], null, 2));

let broker, brokerOut = "", BASE, MCP;
async function startBroker(env = {}) {
  brokerOut = "";
  const h = await startScratchBroker({ root: ROOT, onData: d => { brokerOut += d; }, env: (port) => {
    const e = { ...process.env, PORT: String(port), DB_PATH: DB, SHARED_SECRET: SECRET, ADMIN_SECRET: ADMIN,
      WORKERS_CONFIG: workersConfig, WORKERS_LOG_DIR: join(dir, "logs"), WORKERS_TMUX_SESSION: "", TMUX_BIN: "", PRUNE_EXEMPT: "", ...env };
    for (const k of Object.keys(e)) if (/^WATCHDOG_/.test(k) || /^BROKER_(URL|SECRET)$/.test(k)) delete e[k];
    if (env.ADMIN_SECRET === "") delete e.ADMIN_SECRET;
    return e;
  } });
  broker = h.proc; BASE = h.base; MCP = `${BASE}/mcp`;
}
async function stopBroker() {
  if (!broker) return;
  const b = broker; broker = null;
  await new Promise(r => { b.once("exit", r); b.kill("SIGTERM"); setTimeout(() => b.kill("SIGKILL"), 2000).unref(); });
}

// ── helpers ──────────────────────────────────────────────────────────────────

async function api(method, path, body, headers = {}) {
  const r = await fetch(`${BASE}${path}`, { method, headers: { authorization: `Bearer ${SECRET}`, "content-type": "application/json", ...headers },
    body: body === undefined ? undefined : JSON.stringify(body) });
  let json = null; try { json = await r.json(); } catch {}
  return { status: r.status, json };
}
const del = (ns, body = {}, headers = {}, query = "") => api("DELETE", `/namespaces/${ns}${query}`, body, headers);

async function connect(query) {
  const transport = new StreamableHTTPClientTransport(new URL(`${MCP}${query}`), { requestInit: { headers: { Authorization: `Bearer ${SECRET}` } } });
  const client = new Client({ name: "test-namespace-delete", version: "1.0.0" });
  await client.connect(transport);
  return client;
}
const text = (r) => r.content?.[0]?.text ?? "";

const manifest = (ns) => JSON.stringify({
  ns, version: "3.0", strict: false,
  workers: [{ name: "boss", inbox: `${ns}-boss`, role: "orchestrator" }, { name: "backend", inbox: `${ns}-backend`, role: "worker" }],
  channels: [{ name: `${ns}-status`, kind: "status", types: ["result", "status"] }, { name: `${ns}-backend`, kind: "worker-inbox", types: ["task"] }],
});

// Rows per table a namespace owns, read straight from the scratch DB (exact prefix, like the server).
function rowsOf(ns) {
  const db = new Database(DB, { readonly: true });
  try {
    const lo = `${ns}-`, hi = `${ns}.`;
    const n = (sql, ...a) => db.prepare(sql).get(...a).n;
    return {
      namespaces: n("SELECT COUNT(*) AS n FROM namespaces WHERE ns = ?", ns),
      namespace_adoption: n("SELECT COUNT(*) AS n FROM namespace_adoption WHERE ns = ?", ns),
      cursors: n("SELECT COUNT(*) AS n FROM cursors WHERE channel >= ? AND channel < ?", lo, hi),
      channel_schemas: n("SELECT COUNT(*) AS n FROM channel_schemas WHERE channel >= ? AND channel < ?", lo, hi),
      verifications: n("SELECT COUNT(*) AS n FROM verifications WHERE status_channel >= ? AND status_channel < ?", lo, hi),
      messages: n("SELECT COUNT(*) AS n FROM messages WHERE channel >= ? AND channel < ?", lo, hi),
    };
  } finally { db.close(); }
}
const SEEDED = { namespaces: 1, namespace_adoption: 1, cursors: 2, channel_schemas: 1, verifications: 1, messages: 3 };

async function seed(admin, ns, { old = true } = {}) {
  const r = await admin.callTool({ name: "register_namespace", arguments: { manifest: manifest(ns) } });
  if (r.isError) throw new Error(`register_namespace ${ns}: ${text(r)}`);
  const s = await admin.callTool({ name: "register_channel_schema", arguments: { channel: `${ns}-backend`, schema: JSON.stringify({ type: "object" }) } });
  if (s.isError) throw new Error(`register_channel_schema ${ns}: ${text(s)}`);
  for (const ch of [`${ns}-status`, `${ns}-status`, `${ns}-backend`]) {
    await api("POST", "/messages", { channel: ch, sender: "seed", content: JSON.stringify({ type: "status", task_id: `${ns}-t`, from: "seed", to: "boss", subject: "s", body: {} }) });
  }
  await api("PUT", "/cursors", { worker: "backend", channel: `${ns}-backend`, last_id: 1, force: true });
  await api("PUT", "/cursors", { worker: "boss", channel: `${ns}-status`, last_id: 1, force: true });
  const db = new Database(DB);
  try {
    const now = Date.now();
    db.prepare("INSERT INTO namespace_adoption (ns, adopted, adopted_at, reverted_at, updated_at, report) VALUES (?, 1, ?, NULL, ?, NULL)").run(ns, now, now);
    db.prepare("INSERT INTO verifications (status_channel, task_id, result_id, verified, checks, created_at) VALUES (?, ?, 1, 1, '[]', ?)").run(`${ns}-status`, `${ns}-t`, now);
    if (old) db.prepare("UPDATE messages SET created_at = ? WHERE channel >= ? AND channel < ?").run(OLD, `${ns}-`, `${ns}.`);
  } finally { db.close(); }
}

// ── tests ────────────────────────────────────────────────────────────────────

async function testSeeded() {
  console.log("\n── seeded rows ──");
  for (const ns of [NS, WILD, LONGER, INUSE, FRESH]) expect(JSON.stringify(rowsOf(ns)) === JSON.stringify(SEEDED), `${ns}: seeded one row per table (+2 cursors, 3 messages)`, rowsOf(ns));
}

async function testDryRun() {
  console.log("\n── dry run: no token, nothing written ──");
  const before = JSON.stringify([NS, WILD, LONGER].map(rowsOf));
  const r = await del(NS, { dry_run: true });
  expect(r.status === 200 && r.json?.dry_run === true && r.json?.rows_deleted === 0, "dry_run without a token -> 200, rows_deleted 0", r);
  expect(JSON.stringify(r.json?.rows) === JSON.stringify(SEEDED), "dry_run reports the rows per table it would remove", r.json?.rows);
  expect(r.json?.messages_kept === 3 && !r.json?.would_refuse, "dry_run: messages kept by default, no guard tripped (messages 30 days old, no workers entry)", r.json);
  expect(JSON.stringify([NS, WILD, LONGER].map(rowsOf)) === before, "dry_run wrote nothing");
  const q = await del(NS, undefined, {}, "?dry_run=true&purge_messages=1");
  expect(q.status === 200 && q.json?.dry_run && q.json?.purge_messages && q.json?.messages_kept === 0, "flags also work as query parameters", q.json);
  const bad = await del("bad ns!", { dry_run: true });
  expect(bad.status === 400, "invalid ns -> 400", bad);
}

async function testToken() {
  console.log("\n── token gate ──");
  let r = await del(NS);
  expect(r.status === 403 && /admin_token .* is required/.test(r.json?.error), "no admin_token -> 403", r);
  r = await del(NS, { admin_token: "wrong" });
  expect(r.status === 403 && /does not match/.test(r.json?.error), "wrong admin_token -> 403", r);
  r = await del(NS, {}, { "x-admin-token": "wrong" });
  expect(r.status === 403, "wrong X-Admin-Token -> 403", r);
  expect(JSON.stringify(rowsOf(NS)) === JSON.stringify(SEEDED), "refused deletes wrote nothing");
}

async function testGuards() {
  console.log("\n── 409 guard: WORKERS_CONFIG entry, recent messages; force ──");
  let r = await del(INUSE, { dry_run: true });
  expect(r.status === 200 && /409 without force=true: WORKERS_CONFIG has 1 entry/.test(r.json?.would_refuse), "dry_run on a WORKERS_CONFIG namespace -> 200 with would_refuse", r.json);
  r = await del(INUSE, { admin_token: ADMIN });
  expect(r.status === 409 && /WORKERS_CONFIG/.test(r.json?.error) && r.json?.report?.rows?.namespaces === 1, "real delete of a WORKERS_CONFIG namespace -> 409 with the report", r);
  expect(rowsOf(INUSE).namespaces === 1, "409 wrote nothing");
  r = await del(FRESH, { admin_token: ADMIN });
  expect(r.status === 409 && /3 message\(s\) .* last 7 days/.test(r.json?.error), "a namespace with a message under 7 days old -> 409", r);
  r = await del(FRESH, { admin_token: ADMIN, force: true });
  expect(r.status === 200 && r.json?.guard?.overridden === true && r.json?.messages_kept === 3, "force=true overrides the recent-message guard; messages kept", r.json);
  expect(JSON.stringify(rowsOf(FRESH)) === JSON.stringify({ ...SEEDED, namespaces: 0, namespace_adoption: 0, cursors: 0, channel_schemas: 0, verifications: 0 }), "forced delete removed every row but the messages", rowsOf(FRESH));
  r = await del(INUSE, { admin_token: ADMIN }, {}, "?force=true");
  expect(r.status === 200 && r.json?.rows_deleted === 6, "force=true overrides the WORKERS_CONFIG guard", r.json);
}

async function testDelete() {
  console.log("\n── real delete: exact prefix, messages kept, 404 after ──");
  const others = JSON.stringify([WILD, LONGER].map(rowsOf));
  const r = await del(NS, {}, { "x-admin-token": ADMIN });
  expect(r.status === 200 && r.json?.dry_run === false && r.json?.rows_deleted === 6, "X-Admin-Token -> 200, 6 rows deleted", r.json);
  expect(JSON.stringify(r.json?.deleted) === JSON.stringify({ ...SEEDED, cursors: 2, messages: 0 }), "deleted per table: manifest, adoption, 2 cursors, schema, verification; 0 messages", r.json?.deleted);
  expect(JSON.stringify(rowsOf(NS)) === JSON.stringify({ namespaces: 0, namespace_adoption: 0, cursors: 0, channel_schemas: 0, verifications: 0, messages: 3 }), "only the messages are left", rowsOf(NS));
  expect(JSON.stringify([WILD, LONGER].map(rowsOf)) === others, `${WILD} and ${LONGER} (a vs ab) are untouched`, [WILD, LONGER].map(rowsOf));
  const again = await del(NS, { admin_token: ADMIN });
  expect(again.status === 404 && /owns no rows .*3 message/.test(again.json?.error), "a second delete -> 404 naming the kept messages", again);
}

async function testNsPattern() {
  console.log("\n── ns must be a manifest name ──");
  const ch = `${UND}-status`;
  const w = await api("POST", "/messages", { channel: ch, sender: "seed", content: JSON.stringify({ type: "status", task_id: "u", from: "seed", to: "boss", subject: "s", body: {} }) });
  expect(w.status === 200 || w.status === 201, `seeded a message on ${ch}`, w);
  await api("PUT", "/cursors", { worker: "boss", channel: ch, last_id: 1, force: true });
  const sprint = await api("POST", "/messages", { channel: "dv-sprint-x", sender: "seed", content: JSON.stringify({ type: "status", task_id: "s", from: "seed", to: "boss", subject: "s", body: {} }) });
  expect(sprint.status === 200 || sprint.status === 201, "seeded a message on dv-sprint-x", sprint);
  const wild = JSON.stringify(rowsOf(WILD)), und = JSON.stringify(rowsOf(UND)), dv = JSON.stringify(rowsOf("dv-sprint"));
  for (const bad of [UND, "dv-sprint", `D${TAG}`, `1${TAG}`, `a${"b".repeat(16)}`]) {
    const dry = await del(bad, { dry_run: true });
    const r = await del(bad, { admin_token: ADMIN, force: true, purge_messages: true });
    expect(dry.status === 400 && r.status === 400 && /must match/.test(r.json?.error), `ns '${bad}' -> 400 (dry run and forced real delete)`, { dry, r });
  }
  expect(`a${"b".repeat(15)}`.length === 16 && (await del(`a${"b".repeat(15)}`, { dry_run: true })).status === 200, "a 16-char ns is accepted");
  expect(JSON.stringify(rowsOf(UND)) === und && JSON.stringify(rowsOf("dv-sprint")) === dv && JSON.stringify(rowsOf(WILD)) === wild,
    `nothing changed: ${UND}, dv-sprint-*, ${WILD}`, [rowsOf(UND), rowsOf("dv-sprint")]);
  const admin = await connect("?role=admin");
  try {
    const t = await admin.callTool({ name: "delete_namespace", arguments: { ns: "dv-sprint", admin_token: ADMIN, force: true } });
    expect(t.isError && /invalid ns 'dv-sprint'/.test(text(t)), "tool: delete_namespace(\"dv-sprint\") rejected", text(t));
  } finally { await admin.close().catch(() => {}); }
}

async function testDryRunFailsClosed() {
  console.log("\n── dry_run fails closed ──");
  const before = JSON.stringify(rowsOf(LONGER));
  const auth = { "X-Admin-Token": ADMIN };
  const cases = [
    ["body string \"true\"", { dry_run: "true", force: true }, ""],
    ["body \"yes\"", { dry_run: "yes", force: true }, ""],
    ["body 1", { dry_run: 1, force: true }, ""],
    ["body null", { dry_run: null, force: true }, ""],
    ["?dry_run=yes", { force: true }, "?dry_run=yes"],
    ["?dry_run=TRUE", { force: true }, "?dry_run=TRUE"],
    ["?dry_run= (empty)", { force: true }, "?dry_run="],
  ];
  for (const [label, body, query] of cases) {
    const r = await del(LONGER, body, auth, query);
    expect(r.status === 200 && r.json?.dry_run === true && r.json?.rows_deleted === 0, `${label} with the admin token -> dry run`, r.json);
  }
  expect(JSON.stringify(rowsOf(LONGER)) === before, `${LONGER} unchanged after every dry run`, rowsOf(LONGER));
  const admin = await connect("?role=admin");
  try {
    for (const v of ["true", "yes"]) {
      const t = await admin.callTool({ name: "delete_namespace", arguments: { ns: LONGER, dry_run: v, force: true, admin_token: ADMIN } });
      expect(!t.isError && JSON.parse(text(t)).dry_run === true, `tool dry_run="${v}" with the admin token -> dry run`, text(t));
    }
  } finally { await admin.close().catch(() => {}); }
  expect(JSON.stringify(rowsOf(LONGER)) === before, `${LONGER} still unchanged`, rowsOf(LONGER));
  for (const [label, body, query] of [["?dry_run=false", {}, "?dry_run=false"], ["?dry_run=0", {}, "?dry_run=0"], ["body \"false\"", { dry_run: "false" }, ""], ["body false", { dry_run: false }, ""]]) {
    const r = await del(LONGER, body, {}, query);
    expect(r.status === 403, `${label} without a token -> a real delete attempt (403)`, r);
  }
}

async function testTool() {
  console.log("\n── delete_namespace tool: admin-only, purge_messages ──");
  const admin = await connect("?role=admin");
  const names = async (q) => { const c = await connect(q); try { return (await c.listTools()).tools.map(t => t.name); } finally { await c.close().catch(() => {}); } };
  expect((await admin.listTools()).tools.some(t => t.name === "delete_namespace"), "role=admin lists delete_namespace");
  for (const q of ["", "?role=worker&ns=cb&as=core", "?role=reviewer&ns=cb&as=reviewer", "?role=orchestrator&ns=cb"]) {
    expect(!(await names(q)).includes("delete_namespace"), `${q || "no role"}: delete_namespace hidden`);
  }
  const blocked = await (await connect("?role=orchestrator&ns=cb")).callTool({ name: "delete_namespace", arguments: { ns: NS, dry_run: true } }).catch(e => ({ isError: true, content: [{ text: e.message }] }));
  expect(blocked.isError, "a call from role=orchestrator is rejected", text(blocked));
  let r = await admin.callTool({ name: "delete_namespace", arguments: { ns: LONGER, dry_run: true } });
  expect(!r.isError && JSON.parse(text(r)).rows.namespaces === 1, "tool dry_run reports rows", text(r));
  r = await admin.callTool({ name: "delete_namespace", arguments: { ns: LONGER } });
  expect(r.isError && /admin_token .* is required/.test(text(r)), "tool without admin_token -> refused", text(r));
  const wild = JSON.stringify(rowsOf(WILD));
  r = await admin.callTool({ name: "delete_namespace", arguments: { ns: NS, purge_messages: true, admin_token: ADMIN } });
  expect(!r.isError && JSON.parse(text(r)).deleted.messages === 3, "purge_messages=true deletes the namespace's messages", text(r));
  expect(rowsOf(NS).messages === 0 && JSON.stringify(rowsOf(WILD)) === wild && rowsOf(LONGER).messages === 3, "other namespaces' messages are untouched");
  await admin.close().catch(() => {});
}

async function testNoAdminSecret() {
  console.log("\n── no ADMIN_SECRET -> 503 ──");
  await stopBroker();
  await startBroker({ ADMIN_SECRET: "" });
  const dry = await del(WILD, { dry_run: true });
  expect(dry.status === 200, "dry_run still works with no ADMIN_SECRET", dry);
  const r = await del(WILD, { admin_token: ADMIN });
  expect(r.status === 503 && /no ADMIN_SECRET/.test(r.json?.error), "delete with no ADMIN_SECRET configured -> 503", r);
}

(async () => {
  try {
    await startBroker();
    const admin = await connect("?role=admin");
    for (const ns of [NS, WILD, LONGER, INUSE]) await seed(admin, ns);
    await seed(admin, FRESH, { old: false });
    await admin.close().catch(() => {});
    await testSeeded();
    await testDryRun();
    await testToken();
    await testGuards();
    await testDelete();
    await testNsPattern();
    await testDryRunFailsClosed();
    await testTool();
    await testNoAdminSecret();
  } catch (e) {
    failed++; process.exitCode = 1;
    console.error("FATAL:", e?.stack || e, "\n" + brokerOut.slice(-1500));
  } finally {
    await stopBroker();
    rmSync(dir, { recursive: true, force: true });
  }
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})();
