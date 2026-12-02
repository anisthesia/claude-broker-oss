// tests/runner — orchestration loop wakes across a watcher → service handover (cb-2026-11-16-loop-resume-wakes).
// dx 2026-11-16 03:15-03:30Z: 8 results landed while a headless watcher held dx and right after the service retook it;
// only the 2 harness-failed ones woke. Per-branch reviewer PASSes ('dx-…-review-<worker>-<sha>') were not merge
// approvals, and --wake-idle never fired because sprint_marker stayed 0 and every worker had an old 'failed' row.
// Pure + fake broker: no network, no live broker. Run: node --test tests/runner/orchestrate-wakes.test.mjs
import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { planActions, tick, initState, loadState, saveState, setLogger } from "../../runner/orchestrate.mjs";

setLogger(() => {});
const TMP = mkdtempSync(join(tmpdir(), "orchestrate-wakes-"));
process.on("exit", () => rmSync(TMP, { recursive: true, force: true }));

const NS = "dx";
const cfg = { ns: NS, wakeIdle: true, service: false, reviewer: "reviewer", sender: "orchestrator", maxStartsPerHour: 3, startCooldownMs: 0, models: {} };
const row = (task_id, worker, state, dispatch_id, result_id = null, summary = null, extra = {}) => ({ task_id, worker, state, dispatch_id, result_id, summary, ...extra });

// History as dx had it: no '-review-sprint-close' task ever (sprint_marker 0), each worker with an old harness-failed row,
// one long-pending task, all before the loop's baseline.
const HISTORY = [
  row("dx-2026-10-12-api-old", "api", "failed", 1000, 1010, "PASS — old", { verification_failed: ["test"] }),
  row("dx-2026-10-12-migration-old", "migration", "failed", 1001, 1011, "PASS — old", { verification_failed: ["lint"] }),
  row("dx-2026-10-12-qa-old", "qa", "failed", 1002, 1012, "PASS — old", { verification_failed: ["e2e"] }),
  row("dx-2026-10-12-reviewer-old", "reviewer", "done", 1003, 1013, "PASS — old"),
  row("dx-2026-10-13-ops-stuck", "ops", "pending", 1004),
];
const BASELINE = 2000;

// The 03:13-03:30Z rows (ids from dx-status), dispatched after the baseline.
const WINDOW = [
  row("dx-2026-11-16-migration-reconcile-thresholds-loader-tests", "migration", "failed", 225000, 225121, "PASS — ecaad4d", { verification_failed: ["typecheck", "lint", "test"] }),
  row("dx-2026-11-16-migration-cutover-runbook-refresh", "migration", "done", 225001, 225185, "PASS — runbook refreshed"),
  row("dx-2026-11-16-review-payments-4400cbb", "reviewer", "done", 225002, 225223, "PASS (with advisories) — 8 files reviewed, 0 blocking"),
  row("dx-2026-11-16-migration-cutover-unpaid-legacy-gate", "migration", "failed", 225003, 225232, "PASS — gate", { verification_failed: ["typecheck", "lint", "test"] }),
  row("dx-2026-11-16-review-api-18bcef7", "reviewer", "done", 225004, 225265, "PASS (with advisories) — 5 files reviewed"),
  row("dx-2026-11-16-review-web-99a1a3b", "reviewer", "done", 225005, 225318, "PASS (with advisories) — 24 files reviewed"),
  row("dx-2026-11-16-review-ops-5ae1ccd", "reviewer", "done", 225006, 225322, "PASS (with advisories) — 4 files reviewed"),
  row("dx-2026-11-16-qa-premerge-batch", "qa", "done", 225007, 225330, "PASS — all 4 heads green"),
  row("dx-2026-11-16-qa-premerge-migration-91ecafa", "qa", "done", 225008, 225341, "PASS — migration 91ecafa green"),
  row("dx-2026-11-16-review-migration-91ecafa", "reviewer", "done", 225009, 225356, "PASS (with advisories) — 15 files reviewed"),
];

// Fake broker: the ledger is whatever `rows` holds when a tick reads it; sends are recorded.
function fakeBroker(rows) {
  const sent = [];
  let id = 300000;
  return {
    sent, rows,
    ledger: async () => ({ tasks: rows.slice(), plans_awaiting_decision: [] }),
    openQuestions: async () => [],
    workers: async () => [],
    readHeld: async () => [],
    readFeedback: async () => [],
    maxId: async () => Math.max(BASELINE, ...rows.map(r => r.result_id ?? 0)),
    send: async (channel, sender, content) => { sent.push({ channel, sender, content }); return { id: ++id, text: `Sent #${id}` }; },
    startWorker: async () => ({ status: 200, data: {} }),
  };
}
const keys = (p) => p.actions.filter(a => a.kind === "wake" && a.wake.wake !== "ready-for-review").map(a => a.key).sort();

test("per-branch reviewer PASS wakes as merge-approval; a '-review-' task_id from another worker does not", () => {
  const st = { surfaced: [], released: [], result_baseline: BASELINE, sprint_marker: 0 };
  const p = planActions({ now: Date.now(), ledger: { tasks: [...HISTORY, ...WINDOW] }, questions: [], workers: [], held: [] }, st, cfg);
  const merges = p.actions.filter(a => a.kind === "wake" && a.wake.wake === "merge-approval").map(a => a.wake.id).sort();
  assert.deepEqual(merges, [225223, 225265, 225318, 225322, 225356]);
  assert.match(p.actions.find(a => a.key === "merge:225223").wake.line, /^review dx-2026-11-16-review-payments-4400cbb PASS: merge needs your approval/);
  // Negative: a writer's task whose id contains '-review-' (cb-2026-10-21-review-advisories) is a plain PASS.
  const writer = planActions({ now: Date.now(), ledger: { tasks: [row("cb-2026-10-21-review-advisories", "core", "done", 2100, 2101, "PASS — advisories applied")] }, questions: [], workers: [], held: [] },
    { ...st }, { ...cfg, ns: "cb", wakeIdle: false });
  assert.deepEqual(keys(writer), []);
  // Negative: the reviewer's PASS on a task that is not '…-review-<worker>-<sha>' is a plain PASS too.
  const other = planActions({ now: Date.now(), ledger: { tasks: [
    row("dx-2026-11-16-reviewer-triage", "reviewer", "done", 2100, 2101, "PASS — triaged"),
    row("dx-2026-11-16-review-sprint-close-extra", "reviewer", "done", 2102, 2103, "PASS — x"),
  ] }, questions: [], workers: [], held: [] }, { ...st }, { ...cfg, wakeIdle: false });
  assert.deepEqual(keys(other), []);
  // FAIL/BLOCK from the reviewer stays a result wake; SKIP never wakes.
  const verdicts = planActions({ now: Date.now(), ledger: { tasks: [
    row("dx-r1", "reviewer", "failed", 2100, 2101, "BLOCK — secret in diff"), row("dx-r2", "reviewer", "skipped", 2102, 2103, "SKIP — nothing"),
  ] }, questions: [], workers: [], held: [] }, { ...st }, { ...cfg, wakeIdle: false });
  assert.deepEqual(keys(verdicts), ["result:2101"]);
});

test("--wake-idle fires with sprint_marker 0 and old failed rows; a failed newest result does not wake twice", () => {
  const st = { surfaced: [], released: [], result_baseline: BASELINE, sprint_marker: 0 };
  const p = planActions({ now: Date.now(), ledger: { tasks: [...HISTORY, ...WINDOW] }, questions: [], workers: [], held: [] }, st, cfg);
  const idle = keys(p).filter(k => k.startsWith("idle:"));
  // qa and reviewer finished everything (qa's old row is failed); migration's newest (225232) is failed → its result wake covers it;
  // ops still has a pending task; api's only row is before the baseline.
  assert.deepEqual(idle, ["idle:qa:225341", "idle:reviewer:225356"]);
  assert.ok(keys(p).includes("result:225232") && keys(p).includes("result:225121"));
  assert.ok(!idle.some(k => k.startsWith("idle:migration:")));
  // Still strict: a worker with an open task is never idle.
  const busy = planActions({ now: Date.now(), ledger: { tasks: [...HISTORY, ...WINDOW, row("dx-2026-11-16-qa-next", "qa", "in-progress", 225400)] }, questions: [], workers: [], held: [] }, { ...st }, cfg);
  assert.ok(!keys(busy).some(k => k.startsWith("idle:qa:")));
});

test("watcher holds dx, results land, watcher releases, service resumes: every wake once, none skipped", async () => {
  const file = join(TMP, "orchestrate-dx.json");
  const rows = [...HISTORY];
  const broker = fakeBroker(rows);
  // Cold start: baseline at the newest status id — history never wakes.
  const cold = await initState(broker, NS, null);
  assert.equal(cold.result_baseline, BASELINE);
  saveState(file, cold);
  const first = await tick(broker, loadState(file), cfg);
  assert.deepEqual(first.wakes, [], "cold start floods nothing");

  // Watcher (watch mode) holds the namespace; 03:13Z row lands, watcher wakes on it and exits (state saved).
  let w = loadState(file);
  rows.push(WINDOW[0]);
  const watch = await tick(broker, w, cfg);
  saveState(file, w);
  assert.deepEqual(watch.wakes.map(x => x.id), [225121]);

  // While the watcher's session acts, the rest land; then the watcher releases and the service retakes dx,
  // re-reading the shared state file (orchestrate.mjs main: state = await loadOrInit()).
  rows.push(...WINDOW.slice(1));
  const svcState = loadState(file);
  const svc = await tick(broker, svcState, { ...cfg, service: true });
  saveState(file, svcState);
  const got = svc.wakes.map(x => `${x.wake}:${x.id}`).sort();
  assert.deepEqual(got, [
    "merge-approval:225223", "merge-approval:225265", "merge-approval:225318", "merge-approval:225322", "merge-approval:225356",
    "result:225232", "worker-idle:225341", "worker-idle:225356",
  ].sort());
  // Each wake also posted once on dx-orchestrator; the next tick (and a re-armed watcher) repeats none.
  assert.equal(broker.sent.filter(s => s.channel === "dx-orchestrator").length, 1 + got.length);
  const again = await tick(broker, loadState(file), { ...cfg, service: true });
  assert.deepEqual(again.wakes, []);
  const rewatch = await tick(broker, loadState(file), cfg);
  assert.deepEqual(rewatch.wakes, []);
});
