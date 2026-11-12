/**
 * test-open-questions.js — when is a type:question answered (open_questions and get_task_ledger)?
 *   - unchanged: a later message on the asker's inbox (<prefix><from>) naming the task_id, or the
 *     asker's own result for it
 *   - a later message anywhere under the prefix with ref_id = the question's id (number or string)
 *   - a later type:answer anywhere under the prefix with the same task_id
 *   - body.expected_reply_channel / body.reply_channel name the reply channel
 *   - not answered: a text mention of the id, a ref_id/answer outside the prefix, an earlier answer,
 *     a non-answer note on a side channel
 *   - get_task_ledger's open_question / blocked state follow the same rule
 *   - (core 5b8f298) the inbox match is exact: a later task_id that merely contains the question's
 *     (x-fix-tests vs x-fix) does not answer it; a plain-text row on the inbox does not break the scan
 *   - (core 5b8f298) answers, plan-decisions, resolved, notes and statuses on an inbox are pruned at
 *     PRUNE_SIGNAL_MAX_AGE_MS like the question (REPLY_TYPES; REPLY_TYPES= restores the 48 h prune)
 *
 * Runs against BROKER_URL (set by run-tests.js; no default) with SHARED_SECRET.
 * Uses throwaway channels prefixed "toq<run>-" and purges them at the end.
 * Section 5 opens its own temp SQLite file (never the broker's).
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execFileSync } from "node:child_process";
import { scratchBrokerUrl } from "./test-lib/hermetic.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

const BROKER_URL = scratchBrokerUrl();
const SECRET     = process.env.SHARED_SECRET || "";
const RUN        = Date.now().toString(36);
const P          = `toq${RUN}-`;
const OTHER      = `toqx${RUN}-`;              // a different namespace
const hdr        = SECRET ? { Authorization: `Bearer ${SECRET}` } : {};

let passed = 0, failed = 0;
function assert(cond, label, extra = "") {
  if (cond) { passed++; console.log(`  ✓ ${label}`); }
  else      { failed++; console.log(`  ✗ ${label}${extra ? ": " + extra : ""}`); }
}

const client = new Client({ name: "test-open-questions", version: "1.0" });
await client.connect(new StreamableHTTPClientTransport(new URL(BROKER_URL), { requestInit: { headers: hdr } }));
const call = async (name, args) => { const r = await client.callTool({ name, arguments: args }); return { text: r.content?.[0]?.text ?? "", isError: !!r.isError }; };
const send = async (channel, sender, obj) => {
  const r = await call("send_message", { channel, sender, content: JSON.stringify(obj) });
  if (r.isError) throw new Error(`send to ${channel} failed: ${r.text}`);
  return Number(/#(\d+)/.exec(r.text)?.[1]);
};
const q = (task_id, from, extra = {}) => ({ type: "question", task_id, from, to: "orchestrator", subject: `question ${task_id}`, ...extra });

console.log(`\n[test-open-questions] url=${BROKER_URL} prefix=${P}\n`);
const status = `${P}status`;
const side   = `${P}assessment-reply`;

console.log("1. answered on another channel");
// An answer that predates the question does not close it.
await send(side, "orchestrator", { type: "answer", task_id: "t-early", from: "orchestrator", subject: "too early" });
const ids = {};
for (const t of ["t-ref", "t-refstr", "t-answer", "t-inbox", "t-self", "t-early", "t-mention", "t-note", "t-foreign", "t-named", "t-reply-ch", "t-named-miss"]) {
  const extra = t === "t-named" ? { body: { question: "?", expected_reply_channel: side } }
              : t === "t-reply-ch" ? { body: { question: "?", reply_channel: side } }
              : t === "t-named-miss" ? { body: { question: "?", reply_channel: side } } : {};
  ids[t] = await send(t === "t-ref" || t === "t-refstr" ? `${P}orchestrator` : status, "assessor", q(t, "assessor", extra));
}
// ref_id = question id, on a side channel, with a different task_id (closes by id alone)
await send(side, "orchestrator", { type: "note", task_id: "unrelated", from: "orchestrator", ref_id: ids["t-ref"], subject: "re" });
await send(side, "orchestrator", { type: "note", from: "orchestrator", ref_id: String(ids["t-refstr"]), subject: "re (string ref)" });
// type:answer with the same task_id, no ref_id
await send(`${P}elsewhere`, "orchestrator", { type: "answer", task_id: "t-answer", from: "orchestrator", subject: "yes" });
// unchanged: a reply on the asker's inbox naming the task_id; the asker's own result
await send(`${P}assessor`, "orchestrator", { type: "note", task_id: "t-inbox", from: "orchestrator", subject: "re" });
await send(status, "assessor", { type: "result", task_id: "t-self", from: "assessor", summary: "PASS — went ahead" });
// not answers: a text mention of the id; a non-answer note naming the task_id on a side channel; a
// ref_id / answer in another namespace
await send(`${P}notes`, "orchestrator", { type: "decision", from: "orchestrator", subject: `approved #${ids["t-mention"]}`, summary: `see #${ids["t-mention"]} (t-mention)` });
await send(side, "orchestrator", { type: "note", task_id: "t-note", from: "orchestrator", subject: "noted" });
await send(`${OTHER}assessment-reply`, "orchestrator", { type: "answer", task_id: "t-foreign", from: "orchestrator", ref_id: ids["t-foreign"], subject: "yes" });
// named reply channel: any message there naming the task_id closes it
await send(side, "orchestrator", { type: "note", task_id: "t-named", from: "orchestrator", subject: "re" });
await send(side, "orchestrator", { type: "note", task_id: "t-reply-ch", from: "orchestrator", subject: "re" });
// t-named-miss names side as reply channel but the reply went to the asker's default inbox: still open
await send(`${P}assessor`, "orchestrator", { type: "note", task_id: "t-named-miss", from: "orchestrator", subject: "re" });

const r = JSON.parse((await call("open_questions", { prefix: P })).text);
const open = new Set(r.open.map(o => o.task_id));
for (const t of ["t-ref", "t-refstr", "t-answer", "t-inbox", "t-self", "t-named", "t-reply-ch"])
  assert(!open.has(t), `${t} is answered`, JSON.stringify(r.open.find(o => o.task_id === t)));
for (const t of ["t-early", "t-mention", "t-note", "t-foreign", "t-named-miss"])
  assert(open.has(t), `${t} is still open`);
assert(r.open_count === 5 && r.answered_count === 7, `counts open=5 answered=7 (got ${r.open_count}/${r.answered_count})`);
assert(r.open.find(o => o.task_id === "t-named-miss")?.expected_reply_channel === side, "body.reply_channel is reported as expected_reply_channel");
assert(r.open.find(o => o.task_id === "t-early")?.expected_reply_channel === `${P}assessor`, "default reply channel is still the asker's inbox");

console.log("\n2. get_task_ledger uses the same rule");
{
  await send(`${P}core`, "orchestrator", { type: "task", task_id: "l-answered", from: "orchestrator", to: "core", subject: "a" });
  await send(`${P}core`, "orchestrator", { type: "task", task_id: "l-open", from: "orchestrator", to: "core", subject: "b" });
  const qa = await send(status, "core", q("l-answered", "core"));
  await send(status, "core", q("l-open", "core"));
  await send(side, "orchestrator", { type: "answer", from: "orchestrator", ref_id: qa, subject: "go ahead" });
  const led = JSON.parse((await call("get_task_ledger", { status_channel: status, prefix: P })).text);
  const rows = new Map((led.tasks ?? led.rows ?? []).map(t => [t.task_id, t]));
  const a = rows.get("l-answered"), o = rows.get("l-open");
  assert(a && a.open_question === null && a.state !== "blocked", "answered elsewhere: no open_question, not blocked", JSON.stringify(a));
  assert(o && o.open_question?.id && o.state === "blocked", "unanswered: open_question set, blocked", JSON.stringify(o));
}

console.log("\n3. get_task_ledger row.brain (shared-memory pilot field)");
{
  const bstatus = `${P}bstatus`;
  const task = (id) => send(`${P}core`, "orchestrator", { type: "task", task_id: id, from: "orchestrator", to: "core", subject: `s ${id}` });
  const result = (id, body) => send(bstatus, "core", { type: "result", task_id: id, from: "core", to: "orchestrator", subject: `s ${id}`, summary: "PASS — done", ...(body ? { body } : {}) });
  for (const id of ["b-full", "b-extra", "b-none", "b-nores", "b-plain"]) await task(id);
  await result("b-full", { brain: { recalled: 5, used: false, remembered: 1 } });
  await result("b-extra", { brain: { recalled: 2, used: true, remembered: 0, secret: "x", nested: { a: 1 } } });
  await result("b-none", { required_checks: { test: "PASS" } });
  await result("b-plain", { required_checks: { test: "PASS" }, brain: { recalled: 9, used: true, remembered: 3 } });
  // an orphan result (no dispatch row in this ledger scan) goes through the other row literal
  await result("b-orphan", { brain: { recalled: 1, used: true, remembered: 1 } });
  await result("b-orphan-none");
  const led = JSON.parse((await call("get_task_ledger", { status_channel: bstatus, prefix: P })).text);
  const rows = new Map((led.tasks ?? led.rows ?? []).map(t => [t.task_id, t]));
  const eq = (a, b) => JSON.stringify(a) === JSON.stringify(b);
  assert(eq(rows.get("b-full")?.brain, { recalled: 5, used: false, remembered: 1 }), "result brain {5,false,1} appears exactly under row.brain", JSON.stringify(rows.get("b-full")));
  assert(eq(rows.get("b-extra")?.brain, { recalled: 2, used: true, remembered: 0 }), "extra keys in the brain block are dropped", JSON.stringify(rows.get("b-extra")?.brain));
  assert(rows.get("b-none")?.brain === null, "result without a brain block: brain null");
  assert(rows.get("b-nores")?.brain === null && rows.get("b-nores")?.state === "pending", "task with no result: brain null, still pending");
  assert(eq(rows.get("b-orphan")?.brain, { recalled: 1, used: true, remembered: 1 }), "orphan-result row carries brain too", JSON.stringify(rows.get("b-orphan")));
  assert(rows.get("b-orphan-none")?.brain === null, "orphan-result row without a block: brain null");
  // other keys and derived state are unchanged by the block
  const strip = (row) => { const { brain, task_id, subject, dispatch_id, dispatched_at, result_id, completed_at, ...rest } = row ?? {}; return rest; };
  assert(eq(strip(rows.get("b-plain")), strip(rows.get("b-none"))) && rows.get("b-plain")?.state === "done" && rows.get("b-plain")?.summary === "PASS — done",
    "brain block does not change state, summary or other row keys", JSON.stringify([strip(rows.get("b-plain")), strip(rows.get("b-none"))]));
  assert(Object.keys(rows.get("b-none") ?? {}).includes("brain") && Object.keys(rows.get("b-orphan-none") ?? {}).includes("brain"), "brain key present on every row shape");
}

console.log("\n4. exact task_id match on the asker's inbox; plain-text rows");
{
  const inbox = `${P}core`;
  const raw = (ch, text) => call("send_message", { channel: ch, sender: "orchestrator", content: text });
  const qx = await send(status, "core", q("x-fix", "core"));   // a longer task_id on its inbox must not answer it
  const qy = await send(status, "core", q("y-fix", "core"));   // answered by an exact task_id
  const qz = await send(status, "core", q("z-fix", "core"));   // answered by ref_id alone, other task_id
  const qw = await send(status, "core", q("w-fix", "core"));   // stays open past the plain-text rows
  await send(inbox, "orchestrator", { type: "task", task_id: "x-fix-tests", from: "orchestrator", to: "core", subject: "follow-up, not an answer" });
  await send(inbox, "orchestrator", { type: "note", task_id: "pre-x-fix", from: "orchestrator", subject: "contains x-fix" });
  await send(inbox, "orchestrator", { type: "note", from: "orchestrator", subject: "mentions x-fix in text only", summary: "x-fix" });
  await send(inbox, "orchestrator", { type: "note", task_id: "y-fix", from: "orchestrator", subject: "re" });
  await send(inbox, "orchestrator", { type: "note", task_id: "other", from: "orchestrator", ref_id: qz, subject: "re (ref only)" });
  await raw(inbox, "plain text on the asker inbox"); await raw(inbox, "{ not json"); await raw(status, "plain text on status");
  const r4 = await call("open_questions", { prefix: P });
  assert(!r4.isError, "open_questions does not error with plain-text rows on the inbox", r4.text.slice(0, 200));
  const open4 = new Set((r4.isError ? { open: [] } : JSON.parse(r4.text)).open.map(o => `${o.task_id}#${o.id}`));
  assert(open4.has(`x-fix#${qx}`), "x-fix stays open: x-fix-tests / pre-x-fix / a text mention do not answer it");
  assert(!open4.has(`y-fix#${qy}`), "y-fix is answered by a message with exactly task_id y-fix");
  assert(!open4.has(`z-fix#${qz}`), "z-fix is answered by ref_id = its id on the inbox, whatever the task_id");
  assert(open4.has(`w-fix#${qw}`), "w-fix stays open past the plain-text rows");
  const led = await call("get_task_ledger", { status_channel: status, prefix: P });
  assert(!led.isError, "get_task_ledger does not error with plain-text rows on the inbox and status channel", led.text.slice(0, 200));
}

console.log("\n5. replies are pruned at the signal cutoff, not 48 h (own DB, the broker's prune statements)");
{
  const dir = mkdtempSync(join(tmpdir(), "toq-prune-"));
  const savedDb = process.env.DB_PATH;
  process.env.DB_PATH = join(dir, "prune.db");
  try {
    const { db, stmtPruneAllOld, stmtPruneSignalOld } = await import("./lib/db.js");
    const cfg = await import("./lib/config.js");
    const DAY = 86400000, now = Date.now();
    const ins = db.prepare("INSERT INTO messages (channel, sender, content, created_at) VALUES (?, ?, ?, ?)");
    const put = (channel, obj, ageMs) => Number(ins.run(channel, "t", typeof obj === "string" ? obj : JSON.stringify(obj), now - ageMs).lastInsertRowid);
    const d5 = 5 * DAY, d40 = 40 * DAY;
    const rows = {
      answerStatus:   put("pr-status", { type: "answer", task_id: "a" }, d5),     // answer: kept on any channel
      decisionInbox:  put("pr-core", { type: "plan-decision", task_id: "a" }, d5),
      resolvedInbox:  put("pr-core", { type: "resolved", task_id: "a" }, d5),
      noteInbox:      put("pr-core", { type: "note", task_id: "a" }, d5),
      statusInbox:    put("pr-core", { type: "status", task_id: "a" }, d5),
      noteStatusCh:   put("pr-status", { type: "note", task_id: "a" }, d5),       // not a reply channel: 48 h
      statusStatusCh: put("pr-status", { type: "status", task_id: "a" }, d5),
      telemetryNote:  put("pr-telemetry", { type: "note" }, d5),
      controlNote:    put("pr-control", { type: "note" }, d5),
      heartbeat:      put("pr-core", { type: "heartbeat" }, d5),                  // chatter: 48 h
      plain:          put("pr-core", "plain text", d5),
      oldAnswer:      put("pr-core", { type: "answer", task_id: "a" }, d40),      // past the signal cutoff
      oldQuestion:    put("pr-status", { type: "question", task_id: "a" }, d40),
      fresh:          put("pr-core", { type: "heartbeat" }, 1000),
    };
    const prune = (replyTypes) => {
      const exempt = JSON.stringify([]), sig = JSON.stringify(cfg.PRUNE_SIGNAL_TYPES), rep = JSON.stringify(replyTypes);
      stmtPruneAllOld.run(exempt, now - cfg.PRUNE_MAX_AGE_MS, sig, rep);
      stmtPruneSignalOld.run(exempt, now - cfg.PRUNE_SIGNAL_MAX_AGE_MS, sig, rep);
    };
    const alive = () => new Set(db.prepare("SELECT id FROM messages").all().map(r => Number(r.id)));
    const REPLIES = ["answerStatus", "decisionInbox", "resolvedInbox", "noteInbox", "statusInbox"];
    assert(JSON.stringify(cfg.REPLY_TYPES) === JSON.stringify(["answer", "plan-decision", "resolved", "note", "status"]), "REPLY_TYPES default is answer,plan-decision,resolved,note,status", JSON.stringify(cfg.REPLY_TYPES));
    prune(cfg.REPLY_TYPES);
    const a = alive();
    for (const k of REPLIES) assert(a.has(rows[k]), `${k}: a 5-day-old reply survives the prune`);
    for (const k of ["noteStatusCh", "statusStatusCh", "telemetryNote", "controlNote", "heartbeat", "plain"])
      assert(!a.has(rows[k]), `${k}: a 5-day-old non-reply row is pruned at 48 h`);
    for (const k of ["oldAnswer", "oldQuestion"]) assert(!a.has(rows[k]), `${k}: a 40-day-old row is pruned at the signal cutoff`);
    assert(a.has(rows.fresh), "a fresh row is kept");
    // REPLY_TYPES= (empty list) restores the 48 h prune for replies
    prune([]);
    const b = alive();
    for (const k of REPLIES) assert(!b.has(rows[k]), `REPLY_TYPES empty: ${k} is pruned at 48 h again`);
    // the env var is read at import: empty parses to no reply types, a list to that list
    const probe = (v) => JSON.parse(execFileSync(process.execPath, ["--input-type=module", "-e", "import('./lib/config.js').then(c => console.log(JSON.stringify(c.REPLY_TYPES)))"],
      { env: { ...process.env, DB_PATH: join(dir, "probe.db"), REPLY_TYPES: v }, cwd: new URL(".", import.meta.url).pathname }).toString());
    assert(probe("").length === 0, "REPLY_TYPES= (empty) parses to no reply types");
    assert(JSON.stringify(probe("answer, note")) === JSON.stringify(["answer", "note"]), "REPLY_TYPES=answer, note parses to [answer, note]");
    db.close();
  } finally {
    if (savedDb === undefined) delete process.env.DB_PATH; else process.env.DB_PATH = savedDb;
    rmSync(dir, { recursive: true, force: true });
  }
}

await call("purge_channels_by_prefix", { prefix: P });
await call("purge_channels_by_prefix", { prefix: OTHER });
await client.close();
console.log(`\n  passed: ${passed}   failed: ${failed}\n`);
process.exit(failed ? 1 : 0);
