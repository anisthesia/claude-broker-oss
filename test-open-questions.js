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
 *   - (cb-2026-11-13-open-questions-reply-channel, dx #211916) a renamed asker (from 'dx-orch', no
 *     'dx-dx-orch' channel) falls back to <ns>orchestrator as reply channel; body.answers_to (number or
 *     array) / body.question_id / ref_id array close a question whatever the reply's task_id
 *   - (cb-2026-11-14-open-questions-orch-reply-channel, cb-orchestrator #216235) an orchestrator asker's
 *     reply channel is its namespace manifest's orchestrator-role inbox (source 'manifest') even when the
 *     alias '<ns><asker>' has rows; answers on the alias still count; the loop's wake notes never do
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
const DX         = `toqd${RUN}-`;              // section 6: a namespace with no inbox for the renamed asker
const MNS        = `toqm${RUN}`;               // section 7: a namespace with a registered manifest
const MX         = `${MNS}-`;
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
  const strip = (row) => { const { brain, task_id, subject, dispatch_id, dispatched_at, result_id, completed_at, last_dispatch_id, ...rest } = row ?? {}; return rest; };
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

console.log("\n6. dx #211916: renamed asker, answers pointing at the question id");
{
  // dx-orch's sender was renamed to 'orchestrator' but its questions still say from 'dx-orch': there is
  // no <ns>dx-orch channel, the human answers on <ns>orchestrator, often one answer for several questions
  // under another task_id (#211755 answers_to [211550, 211514], #211847 answers_to [211759, 211781]).
  const st = `${DX}status`, orch = `${DX}orchestrator`;
  const hq = (task_id, extra = {}) => send(st, "orchestrator", { type: "question", task_id, from: "dx-orch", to: "human", subject: `question ${task_id}`, body: { question: "?" }, ...extra });
  const qNote   = await hq("d-note");     // human note on <ns>orchestrator with its task_id (orchestrate --answer)
  const qArr1   = await hq("d-arr1");     // one answer, answers_to [qArr1, qArr2], other task_id
  const qArr2   = await hq("d-arr2");
  const qInt    = await hq("d-int");      // answers_to as a single number
  const qQid    = await hq("d-qid");      // body.question_id on another channel
  const qRefArr = await hq("d-refarr");   // ref_id as an array
  const qOpen   = await hq("d-open");     // no answer at all (#203238 / #203277): stays open
  // same sender and asker, no inbox of its own: stays on <ns>ghost (no blanket <ns>orchestrator fallback,
  // whose wake notes carry worker question task_ids)
  const qGhost  = await send(st, "ghost", { type: "question", task_id: "d-ghost", from: "ghost", to: "human", subject: "q ghost" });
  const qNamed  = await hq("d-named", { body: { question: "?", expected_reply_channel: `${DX}side` } });
  await send(orch, "human", { type: "note", task_id: "d-note", from: "human", to: "dx-orch", subject: "answer" });
  await send(orch, "human", { type: "answer", task_id: "d-merge-gate", from: "human", subject: "both", body: { answers_to: [qArr1, qArr2], answer: "go" } });
  await send(orch, "human", { type: "answer", task_id: "d-merge-db", from: "human", subject: "one", body: { answers_to: qInt } });
  await send(`${DX}side2`, "human", { type: "note", from: "human", subject: "by id", body: { question_id: String(qQid) } });
  await send(orch, "human", { type: "note", task_id: "d-x", from: "human", subject: "ref arr", ref_id: [qRefArr, 1] });
  await send(orch, "human", { type: "note", task_id: "d-named", from: "human", subject: "wrong channel for a named reply" });
  await send(orch, "human", { type: "note", task_id: "d-y", from: "human", subject: "text only", summary: `answers #${qOpen}`, body: { answers_to: "#" + qOpen } });
  const r6 = JSON.parse((await call("open_questions", { prefix: DX })).text);
  const byId = new Map(r6.open.map(o => [o.id, o]));
  for (const [id, label] of [[qNote, "note with its task_id on <ns>orchestrator (renamed asker)"], [qArr1, "answers_to array, 1st"], [qArr2, "answers_to array, 2nd"],
                             [qInt, "answers_to number"], [qQid, "body.question_id string, other channel"], [qRefArr, "ref_id array"]])
    assert(!byId.has(id), `answered: ${label}`, JSON.stringify(byId.get(id)));
  assert(byId.has(qOpen), "unanswered question stays open ('#N' text in answers_to does not count)");
  assert(byId.has(qNamed) && byId.get(qNamed).expected_reply_channel === `${DX}side` && byId.get(qNamed).reply_channel_source === "named",
    "named reply channel still wins: a reply on <ns>orchestrator does not close it", JSON.stringify(byId.get(qNamed)));
  assert(byId.get(qOpen)?.expected_reply_channel === orch && byId.get(qOpen)?.reply_channel_source === "sender-inbox",
    "renamed asker with no <ns><from> channel: expected_reply_channel is the broker sender's inbox <ns>orchestrator", JSON.stringify(byId.get(qOpen)));
  assert(byId.get(qGhost)?.expected_reply_channel === `${DX}ghost` && byId.get(qGhost)?.reply_channel_source === "asker-inbox",
    "asker = sender with no inbox: expected_reply_channel stays <ns><from>, not <ns>orchestrator", JSON.stringify(byId.get(qGhost)));
  await send(orch, "orchestration-loop", { type: "note", task_id: "d-ghost", from: "orchestration-loop", subject: "wake" });
  assert(JSON.parse((await call("open_questions", { prefix: DX })).text).open.some(o => o.id === qGhost),
    "a wake note on <ns>orchestrator with the task_id does not close a worker question");
  assert(r6.open_count === 3 && r6.answered_count === 6, `counts open=3 answered=6 (got ${r6.open_count}/${r6.answered_count})`);
  // review advisory 1 (cb-status #213888): the asker's own later message pointing at its question (a re-ping
  // carrying question_id / ref_id / answers_to) is not an answer; the same pointer from anyone else is.
  const qSelf = await hq("d-self"), qOther = await hq("d-other");
  await send(st, "orchestrator", { type: "note", task_id: "d-reping", from: "dx-orch", subject: "re-ping", ref_id: qSelf, body: { question_id: qSelf, answers_to: [qSelf] } });
  await send(`${DX}side3`, "orchestrator", { type: "status", task_id: "d-reping2", from: "dx-orch", subject: "still waiting", ref_id: [qSelf] });
  await send(`${DX}side3`, "human", { type: "note", task_id: "d-reping3", from: "human", subject: "answer", body: { question_id: qOther } });
  const rSelf = JSON.parse((await call("open_questions", { prefix: DX })).text);
  assert(rSelf.open.some(o => o.id === qSelf), "the asker's own re-ping (ref_id / question_id / answers_to) does not close its question", JSON.stringify(rSelf.open.map(o => o.id)));
  assert(!rSelf.open.some(o => o.id === qOther), "the same question_id pointer from another sender still closes it");
  // an asker whose inbox exists keeps it, reported as asker-inbox
  const r1 = JSON.parse((await call("open_questions", { prefix: P })).text);
  assert(r1.open.find(o => o.task_id === "t-early")?.reply_channel_source === "asker-inbox", "existing asker inbox: reply_channel_source asker-inbox");
}

console.log("\n7. #216235: orchestrator asker replies on the manifest's orchestrator inbox");
{
  const admin = new Client({ name: "test-open-questions-admin", version: "1.0" });
  await admin.connect(new StreamableHTTPClientTransport(new URL(`${BROKER_URL}?role=admin`), { requestInit: { headers: hdr } }));
  const reg = await admin.callTool({ name: "register_namespace", arguments: { manifest: JSON.stringify({
    ns: MNS, version: "3.0", strict: false,
    workers: [{ name: "orchestrator", inbox: `${MX}orchestrator`, role: "orchestrator" }, { name: "w1", inbox: `${MX}w1`, role: "worker" }],
    channels: [{ name: `${MX}status`, kind: "status", types: ["result", "status", "question"] }],
  }) } });
  assert(!reg.isError, "register a throwaway manifest", reg.content?.[0]?.text);
  const st = `${MX}status`, orch = `${MX}orchestrator`, alias = `${MX}dx-orch`;
  // the stale alias already holds rows from people who followed the old '<ns><asker>' hint
  await send(alias, "human", { type: "note", task_id: "m-seed", from: "human", to: "dx-orch", subject: "misdirected answer" });
  const oq = (task_id, extra = {}) => send(st, "orchestrator", { type: "question", task_id, from: "dx-orch", to: "human", subject: `question ${task_id}`, body: { question: "?" }, ...extra });
  const qOpen  = await oq("m-open");                                   // (a) no answer
  const qPlain = await send(st, "orchestrator", q("m-plain", "orchestrator"));   // (a) asker = sender = orchestrator
  const qAlias = await oq("m-alias");                                  // (b) answered on the alias
  const qInbox = await oq("m-inbox");                                  // (c) answered on the manifest inbox
  const qWork  = await send(st, "w1", q("m-worker", "w1"));            // (d) worker asker
  const qNamed = await oq("m-named", { body: { question: "?", expected_reply_channel: `${MX}side` } });   // (e)
  const qLoop  = await oq("m-loop");                                   // (f) only a loop wake note
  const qLoop2 = await oq("m-loop2");                                  // (f) loop wake note, then a real answer
  await send(alias, "human", { type: "note", task_id: "m-alias", from: "human", to: "dx-orch", subject: "answer on alias" });
  await send(orch, "human", { type: "note", task_id: "m-inbox", from: "human", to: "dx-orch", subject: "answer" });
  await send(orch, "human", { type: "note", task_id: "m-named", from: "human", subject: "wrong channel for a named reply" });
  for (const t of ["m-worker", "m-loop", "m-loop2"])
    await send(orch, "orchestration-loop", { type: "note", task_id: t, from: "orchestration-loop", to: "orchestrator", subject: `loop wake: question ${t}` });
  await send(alias, "orchestration-loop", { type: "note", task_id: "m-loop", from: "orchestration-loop", subject: "loop wake on the alias" });
  await send(orch, "human", { type: "note", task_id: "m-loop2", from: "human", to: "dx-orch", subject: "answer after the wake note" });
  const r7 = JSON.parse((await call("open_questions", { prefix: MX })).text);
  const by = new Map(r7.open.map(o => [o.id, o]));
  const is = (id, ch, src) => by.get(id)?.expected_reply_channel === ch && by.get(id)?.reply_channel_source === src;
  assert(is(qOpen, orch, "manifest"), "(a) orchestrator asker: reply channel is the manifest inbox, source 'manifest', though the alias has rows", JSON.stringify(by.get(qOpen)));
  assert(is(qPlain, orch, "manifest"), "(a) asker = sender = orchestrator: manifest inbox", JSON.stringify(by.get(qPlain)));
  assert(!by.has(qAlias), "(b) an answer on the stale alias '<ns><asker>' still closes it");
  assert(!by.has(qInbox), "(c) an answer on the manifest inbox closes it");
  assert(is(qWork, `${MX}w1`, "asker-inbox"), "(d) worker asker: reply channel stays <ns><worker>", JSON.stringify(by.get(qWork)));
  assert(by.has(qWork), "(d) a loop wake note on <ns>orchestrator does not close a worker question");
  assert(is(qNamed, `${MX}side`, "named"), "(e) named reply channel still wins over the manifest", JSON.stringify(by.get(qNamed)));
  assert(by.has(qLoop), "(f) a loop wake note with the task_id (inbox or alias) does not close an orchestrator question");
  assert(!by.has(qLoop2), "(f) a real answer after the loop wake note still closes it");
  assert(r7.open_count === 5 && r7.answered_count === 3, `counts open=5 answered=3 (got ${r7.open_count}/${r7.answered_count})`);
  await admin.callTool({ name: "delete_namespace", arguments: { ns: MNS, force: true, admin_token: process.env.ADMIN_SECRET || "" } }).catch(() => {});
  await admin.close();
}

console.log("\n8. cb-2026-11-16-open-questions-stall: one scan of 300 questions over ~3600 rows (800-byte bodies) stays well under 1 s (own DB)");
{
  // The live broker stalled for minutes: scanOpenQuestions ran one json_each scan of every later namespace row
  // per question (dx: 191 questions, ~3.3 s a call, called in loops). A child process gets its own module graph,
  // so DB_PATH points lib/db.js at a temp file; it seeds, times one cold scan and prints the result.
  const dir = mkdtempSync(join(tmpdir(), "toq-perf-"));
  const root = new URL(".", import.meta.url).pathname;
  const script = `
    const { db } = await import(${JSON.stringify(root + "lib/db.js")});
    const { scanOpenQuestions } = await import(${JSON.stringify(root + "lib/messages.js")});
    const ins = db.prepare("INSERT INTO messages (channel, sender, content, created_at) VALUES (?, ?, ?, ?)");
    const now = Date.now(), pad = "x".repeat(800);
    const put = (ch, sender, obj) => Number(ins.run(ch, sender, JSON.stringify(obj), now).lastInsertRowid);
    const filler = (i) => { for (let k = 0; k < 10; k++)
      put(k % 2 ? "pf-status" : "pf-w" + (k % 10), "w" + (k % 10), { type: "status", task_id: "pf-f" + i + "-" + k, from: "w" + k, subject: "filler", body: { pad, n: [i, k] } }); };
    const qs = [];
    db.transaction(() => {
      for (let i = 0; i < 300; i++) {
        const w = "w" + (i % 10), task = "pf-t" + i;
        qs.push({ id: put("pf-status", w, { type: "question", task_id: task, from: w, to: "orchestrator", subject: "q" + i, body: { question: "?" } }), i, w, task });
        filler(i);
      }
      for (const q of qs) {
        const k = q.i % 6;
        if (k === 0) put("pf-" + q.w, "orchestrator", { type: "note", task_id: q.task, from: "orchestrator", to: q.w, subject: "answer on the inbox" });
        if (k === 1) put("pf-side", "orchestrator", { type: "note", task_id: "pf-other", ref_id: q.id, subject: "ref_id answer" });
        if (k === 2) put("pf-orchestrator", "human", { type: "note", task_id: "pf-other", body: { answers_to: [q.id, 1] } });
        if (k === 3) put("pf-status", q.w, { type: "result", task_id: q.task, from: q.w, summary: "PASS — self" });
        if (k === 4) put("pf-side", "human", { type: "answer", task_id: q.task, body: { text: "a" } });
        if (k === 5) {   // decoys: the asker's own re-ping pointing at its id, a text mention, a non-answer elsewhere
          put("pf-orchestrator", q.w, { type: "note", task_id: "pf-ping", body: { question_id: q.id } });
          put("pf-side", "orchestrator", { type: "note", task_id: q.task, subject: "see #" + q.id });
        }
      }
    })();
    const rows = db.prepare("SELECT COUNT(*) AS n FROM messages").get().n;
    const t = performance.now();
    const r = scanOpenQuestions("pf-", undefined);
    const ms = performance.now() - t;
    console.log(JSON.stringify({ rows, ms, answered: r.answered, open: r.open.map(o => o.id),
      expected: qs.filter(q => q.i % 6 === 5).map(q => q.id) }));
    process.exit(0);`;
  try {
    const env = { ...process.env, DB_PATH: join(dir, "perf.db") };
    delete env.BROKER_URL; delete env.PORT;
    const out = execFileSync(process.execPath, ["--input-type=module", "-e", script], { env, cwd: root, timeout: 120000 }).toString();
    const res = JSON.parse(out.trim().split("\n").pop());
    assert(res.rows > 3000 && res.open.length + res.answered === 300, `seeded 300 questions over ${res.rows} rows`);
    assert(JSON.stringify(res.open) === JSON.stringify(res.expected), `the 50 unanswered (decoys only) questions stay open, the other 250 answered (open=${res.open.length} answered=${res.answered})`);
    assert(res.ms < 1000, `scanOpenQuestions over 300 questions takes well under 1 s (${Math.round(res.ms)} ms)`);
  } catch (e) {
    assert(false, "perf scan child ran", String(e.stderr || e.message).slice(0, 400));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

await call("purge_channels_by_prefix", { prefix: P });
await call("purge_channels_by_prefix", { prefix: MX });
await call("purge_channels_by_prefix", { prefix: OTHER });
await call("purge_channels_by_prefix", { prefix: DX });
await client.close();
console.log(`\n  passed: ${passed}   failed: ${failed}\n`);
process.exit(failed ? 1 : 0);
