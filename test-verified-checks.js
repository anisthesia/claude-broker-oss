// Harness-verified checks (verify-result.mjs + /verifications + get_task_ledger verified), against its own
// throwaway broker (free port, temp DB) and a temp git repo — never the live broker on 8080 or this checkout:
//   - pass: the dispatch check exits 0 at the result's commit → verified true, ledger done + verified true
//   - fail: a self-reported PASS whose check exits non-zero → verified false, ledger failed + verification_failed
//   - timeout: a check over its timeout_s is killed and recorded FAIL timed_out
//   - forged: commands in a result body never run; a dispatch from a non-orchestrator sender never runs;
//     the first trusted dispatch at or before the result wins (a later copy, even stored as the
//     orchestrator, does not replace its checks; one posted after the result does not count); worker=
//     matches the DB sender, never the JSON 'from'
//   - isolation: checks run in a detached scratch worktree at the commit, without the broker secret or
//     WATCHDOG_* (incl. WATCHDOG_USAGE_DIR), RUNNER_* (RUNNER_USAGE_DIR) or credentials (ANTHROPIC_*, CLAUDE_CODE_*, GH_TOKEN, *_API_KEY, *_SECRET, *_TOKEN), on a non-8080 PORT; the scratch worktree is removed and the repo is left untouched
//   - unknown sha (no worker/core in the repo yet) → ENV "commit" commit-missing (verified null, nothing run); a verified result is not re-run; POST /verifications needs auth
//   - watchdog: verification is off by default and, with WATCHDOG_VERIFY_NAMESPACES, runs after a session
//   - node selection: --node > VERIFY_NODE_BIN > probe (first candidate that loads better-sqlite3); the
//     check runs under the chosen node and its tail names it and why; the probe gets the checks' stripped env
//   - --result-id N re-verifies one already-verified result: the row is replaced, the old outcome kept in history
//   - a commit that tracks node_modules (any depth, any letter case) is refused: FAIL "node_modules", nothing in it loaded or run
//   - orchestrator credential (ORCHESTRATOR_TRUST_NAMESPACES lists only NST): a connection without
//     X-Orchestrator-Token cannot store a dispatch as the orchestrator (send_message, POST /messages,
//     send_message_batch, post_gated_message, dispatch_task under ?role=admin&as=core), so its checks never
//     run; delete_message sender=orchestrator on a PRUNE_EXEMPT channel is refused; the interactive
//     orchestrator shape (no role=, no as=, header only) dispatches and its result verifies
//   - no-commit results: a PASS with commits:[] whose dispatch has checks is verified at the worker branch
//     HEAD (worker/<sender>) and that sha is recorded; a FAIL/SKIP without commits is not a candidate; a sender
//     with no worker/<sender> branch at all (retro, judge) verifies at the repo HEAD with one SKIP "commit" row;
//     POST /verifications takes SKIP (skip_reason ≤200 chars) and rejects unknown statuses; the verdict ignores
//     SKIP rows (SKIP+PASS true, SKIP+FAIL false, SKIP+ENV null) and all-SKIP is unverified (null) but leaves
//     only_open (a deliberate non-check), while SKIP+ENV and env-only stay listed
//   - failing-suite tail: a FAIL check's stored tail names every run-tests.js suite that failed (summary line + first
//     error line) even when they precede the last-N tail, within the 2000-char cap; failTail (imported) never exceeds
//     its budget, even when a long node line leaves less than the header or the separator needs
//   - orphan verifications: delete_message on a result and purge_channel take the channel's verification rows with
//     them (others kept); the broker's startup sweep removes rows whose result message is gone, logs the count, is idempotent
//   - plan gate: a PASS on a planned task with no approved plan gets one FAIL "plan-gate" check, its dispatch
//     checks never run, and the ledger shows it failed
//   - mixed-case channels (review-6 #1, port of the reviewer's /tmp/rv6/repro.mjs): a write as the orchestrator on
//     'TR…-core' without the credential is refused like 'tr…-core', and the gated PASS stays refused; outside the
//     trust list, a dispatch or plan-decision stored on an upper-case channel never counts for the '<ns>-' namespace
//   - register_namespace on a trust namespace needs admin_token or the orchestrator credential (review-6 #2)
//   - verifier credential (VERIFIER_TRUST_NAMESPACES lists only NSV): POST /verifications without a matching
//     X-Verifier-Token is 403 there (any letter case) and unchanged elsewhere; verify-result.mjs sends VERIFIER_TOKEN;
//     --watch verifies after a seeded cursor, holds a per-namespace lock, idles where the broker does not enforce;
//     watchdogs print verify=external / skip via /health; VERIFIER_TOKEN (with ADMIN_SECRET, ORCHESTRATOR_TOKEN*)
//     never reaches a spawned watchdog or a session; a broker without VERIFIER_TOKEN_SHA256 behaves as before;
//     GET /verifications/pending reports pool_full + pool_last_id, and --watch never skips past a full page (more than
//     200 already-verified results between cycles); a lock held by a live non-verifier pid (a decoy whose argv only
//     mentions verify-result.mjs, or --watch for another channel) is taken over with an alert; a real holder makes a
//     second start exit 1 with a once-a-day alert; two concurrent starts never both hold the lock
//   - branch rule: the cited sha must be on worker/<sender> (or the dispatch's branch, or main), else FAIL "branch";
//     a sha missing from --repo is ENV commit-missing (also when the branch is there: a clone may not have fetched it)
//   - dispatch-time rule: GET /verifications/pending candidates carry dispatched_at; a cited sha main already had at
//     dispatch (its tip or the branch's merge-base with it) is FAIL "branch" and nothing runs; a commit made after
//     dispatch and merged to main before the verifier ran still verifies; a no-commit result at main's tip verifies;
//     an ambiguous short sha is ENV commit-missing with a tail that says so
//   - strict trust rule (d9fe71a): every namespace whose dispatches must verify is in the broker's ORCHESTRATOR_TRUST_NAMESPACES
//     and its orchestrator sends carry X-Orchestrator-Token (the `send` helper); section 19 covers classifyEnv (12 cases), a
//     manifest orchestrator (dx-orch), an uncredentialed namespace (one SKIP 'dispatch' row, 'no orchestrator credential'),
//     --result-id re-verification of a verified result, and ENV retries (VERIFY_ENV_RETRY_S/MAX) on a second scratch broker
//   - scratch reaping: after a pass, a fail and a timeout, no process whose argv names the scratch path survives,
//     even one a check started in its own process group; a process outside the scratch path is left alone; a verifier
//     SIGTERMed mid-check kills the check group and its strays and removes the scratch checkout on its way out
//   - env_reason round-trip (section 22): every env_reason verify-result.mjs emits (scanned from its source) is accepted by
//     POST /verifications; postVerification against a broker lacking one re-posts it once as unprovisioned (tail names it,
//     ≤2000 chars, one WARN), rethrows an unrelated 400; dx root turbo output with cached sibling counts → ENV db-unreachable

import { spawn, spawnSync } from "child_process";
import { mkdtempSync, writeFileSync, chmodSync, existsSync, readFileSync, rmSync, realpathSync, symlinkSync, mkdirSync } from "fs";
import { createHash } from "crypto";
import { startScratchBroker } from "./test-lib-broker.js";
import "./test-lib/hermetic.js";
import { tmpdir } from "os";
import { dirname, join } from "path";
import { fileURLToPath, pathToFileURL } from "url";

const ROOT  = dirname(fileURLToPath(import.meta.url));
const TAG    = Date.now().toString(36);
const NS     = `tv${TAG}`;
const STATUS = `${NS}-status`;
const INBOX  = `${NS}-core`;
const SECRET = `verify-secret-${process.pid}-${TAG}`;
// Orchestrator credential, enforced in NST only (the other namespaces above keep v2 behaviour).
const NST = `tw${TAG}`;
const NSR = `tr${TAG}`;   // second trust namespace, plan-gated: the mixed-case repro (section 13)
const NSP = `tg${TAG}`;   // plan-gate namespace (section 11): a trust namespace, its orchestrator sends carry the credential
const ORCH_TOKEN = `orch-${process.pid}-${TAG}`;
// Verifier credential, enforced in NSV only (section 14).
const NSV = `tx${TAG}`;
const VER_TOKEN = `ver-${process.pid}-${TAG}`;

let passed = 0, failed = 0;
function expect(cond, label, detail) {
  if (cond) { passed++; console.log(`  ✓ ${label}`); return true; }
  failed++; console.error(`  ✗ ${label}`);
  if (detail !== undefined) console.error(`     detail: ${String(typeof detail === "string" ? detail : JSON.stringify(detail)).slice(0, 900)}`);
  process.exitCode = 1; return false;
}
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
// Nothing from the session running this suite may leak into the verifier or watchdog under test.
function cleanEnv(extra = {}) {
  const e = { ...process.env };
  for (const k of Object.keys(e)) if (/^(WATCHDOG|BROKER|FOLLOWUP|VERIFY|VERIFIER)_/.test(k) || ["PORT", "DB_PATH", "TEST_PORT"].includes(k)) delete e[k];
  return { ...e, ...extra };
}

// ── scratch broker + repo ───────────────────────────────────────────────────

const dir = mkdtempSync(join(tmpdir(), "verify-test-"));
const repo = join(dir, "repo");
const marks = join(dir, "marks");
spawnSync("mkdir", ["-p", repo, marks]);
// Fixture commits are dated after every dispatch in this run, so the dispatch-time rule (a cited sha main already had
// at dispatch is FAIL 'branch') only fires in section 16, which dates its commits explicitly (gAt).
const gAt = (date, ...a) => spawnSync("git", ["-C", repo, ...a], { encoding: "utf8", env: { ...process.env, GIT_COMMITTER_DATE: date, GIT_AUTHOR_DATE: date } });
const g = (...a) => gAt("2099-01-01T00:00:00Z", ...a);
g("init", "-q", "-b", "main");
g("config", "user.email", "t@t"); g("config", "user.name", "t");
writeFileSync(join(repo, "CLAUDE.md"), "# fake role\n");
g("add", "."); g("commit", "-qm", "base");
writeFileSync(join(repo, "ok.txt"), "ok\n");
g("add", "ok.txt"); g("commit", "-qm", "add ok.txt");
const SHA_OK = g("rev-parse", "HEAD").stdout.trim();
const SHA_BASE = g("rev-parse", "HEAD~1").stdout.trim();
const REPO_REAL = realpathSync(repo);
// start_worker target for the spawn-env check (section 14): a stub watchdog that dumps its env.
const stubWd = join(dir, "stub-watchdog");
writeFileSync(stubWd, `#!/usr/bin/env bash\nenv > "${dir}/$1.env.tmp" && mv "${dir}/$1.env.tmp" "${dir}/$1.env"\n`);
chmodSync(stubWd, 0o755);
writeFileSync(join(dir, "workers.json"), JSON.stringify([{ name: "vc-stub", ns: NSV, args: ["vc-stub"] }]));

// Strict trust rule (core d9fe71a): only a namespace's credentialed orchestrator is trusted, so every namespace whose
// dispatches must verify is listed here and its orchestrator sends carry X-Orchestrator-Token. NSU is deliberately absent.
const TRUST_NS = [NST, NSR, NS, NSP, NSV];
const isTrustCh = (ch) => TRUST_NS.includes(String(ch).split("-")[0].toLowerCase());
let broker, PORT, BASE;
async function startBroker() {
  const h = await startScratchBroker({ root: ROOT,
    env: (port) => cleanEnv({ PORT: String(port), DB_PATH: join(dir, "broker.db"), SHARED_SECRET: SECRET, ADMIN_SECRET: `${SECRET}-a`,
      ORCHESTRATOR_TOKEN_SHA256: createHash("sha256").update(ORCH_TOKEN).digest("hex"), ORCHESTRATOR_TRUST_NAMESPACES: TRUST_NS.join(","),
      VERIFIER_TOKEN_SHA256: createHash("sha256").update(VER_TOKEN).digest("hex"), VERIFIER_TRUST_NAMESPACES: NSV,
      VERIFIER_TOKEN: "verifier-token-in-broker-env", ORCHESTRATOR_TOKEN: "orch-token-in-broker-env",
      WATCHDOG_BIN: stubWd, WORKERS_CONFIG: join(dir, "workers.json"), WORKERS_LOG_DIR: join(dir, "logs"), WORKERS_TMUX_SESSION: "", TMUX_BIN: "", PRUNE_EXEMPT: `${NST}-notes` }) });
  broker = h.proc; PORT = h.port; BASE = h.base;
}

const H = { "content-type": "application/json", authorization: `Bearer ${SECRET}` };
// One retry on ECONNRESET: undici can reuse a keep-alive socket the broker already closed while a verifier subprocess
// ran (cb-notes #187676); the reset request never reached the broker, so resending it is safe.
async function rest(method, path, body, headers = H) {
  const go = () => fetch(`${BASE}${path}`, { method, headers, ...(body && { body: JSON.stringify(body) }) });
  const r = await go().catch(e => { if (e?.cause?.code === "ECONNRESET") return go(); throw e; });
  let j = null; try { j = await r.json(); } catch {}
  return { status: r.status, body: j };
}
const send = async (channel, sender, obj) => (await rest("POST", "/messages", { channel, sender, content: obj }, sender === "orchestrator" && isTrustCh(channel) ? { ...H, "X-Orchestrator-Token": ORCH_TOKEN } : H)).body.id;
async function ledger() {
  // Same single ECONNRESET retry as rest(); get_task_ledger is read-only, so resending is safe.
  const go = () => fetch(`${BASE}/mcp`, { method: "POST", headers: { ...H, accept: "application/json, text/event-stream" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "get_task_ledger", arguments: { status_channel: STATUS } } }) });
  const r = await go().catch(e => { if (e?.cause?.code === "ECONNRESET") return go(); throw e; });
  const t = await r.text();
  const line = t.split("\n").find(l => l.startsWith("data:"));
  const rpc = JSON.parse(line ? line.slice(5) : t);
  return JSON.parse(rpc.result.content[0].text);
}
const row = (led, id) => led.tasks.find(t => t.task_id === id);
// One MCP tools/call; query selects the connection identity, headers add e.g. X-Orchestrator-Token.
async function mcp(name, args, { query = "", headers = {} } = {}) {
  const r = await fetch(`${BASE}/mcp${query}`, { method: "POST", headers: { ...H, accept: "application/json, text/event-stream", ...headers },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }) });
  const t = await r.text();
  const line = t.split("\n").find(l => l.startsWith("data:"));
  const rpc = JSON.parse(line ? line.slice(5) : t);
  return { text: rpc.result?.content?.[0]?.text ?? JSON.stringify(rpc.error), isError: !!rpc.result?.isError || !!rpc.error };
}

function verifier(extraArgs = [], env = {}, worker = "core") {
  const r = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", STATUS, "--repo", repo, "--worker", worker, ...extraArgs],
    { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET, ...env }), encoding: "utf8", timeout: 120_000 });
  let json = null; try { json = JSON.parse(r.stdout.trim().split("\n").pop()); } catch {}
  return { code: r.status, json, err: r.stderr };
}

const task = (id, checks) => ({ type: "task", task_id: id, from: "orchestrator", to: "core", subject: `s ${id}`, body: "b", checks });
const result = (id, sha, extra = {}) => ({ type: "result", task_id: id, from: "core", to: "orchestrator", subject: `s ${id}`,
  summary: "PASS — done", body: { required_checks: { test: "PASS (9/9)" }, commits: [{ sha, branch: "worker/core", message: "m" }], ...extra } });

async function main() {
  await startBroker();
  console.log(`scratch broker ${BASE}, repo ${repo}`);

  // ── fixtures ──────────────────────────────────────────────────────────────
  const T = (s) => `${NS}-${s}`;
  const envProbe = `test -z "\${BROKER_SECRET:-}" && test -z "\${SHARED_SECRET:-}" && test -z "\${WATCHDOG_NAMESPACE:-}\${WATCHDOG_USAGE_DIR:-}\${RUNNER_USAGE_DIR:-}" && test -z "\${ANTHROPIC_API_KEY:-}\${CLAUDE_CODE_OAUTH_TOKEN:-}\${GH_TOKEN:-}\${GITHUB_TOKEN:-}\${FOO_API_KEY:-}\${FOO_SECRET:-}\${FOO_TOKEN:-}" && test "\${KEEP_ME:-}" = kept && test -n "$PORT" && test "$PORT" != 8080 && test -n "$DB_PATH" && test "$(pwd -P)" != "${REPO_REAL}" && test "$(git rev-parse HEAD)" = "${SHA_OK}" && test -z "$(git symbolic-ref -q HEAD)"`;
  await send(INBOX, "orchestrator", task(T("pass"), [
    { name: "test", run: "test -f ok.txt && echo all-good", pass_condition: "exit 0" },
    { name: "isolated", run: envProbe },
  ]));
  await send(INBOX, "orchestrator", task(T("fail"), [{ name: "test", run: "echo boom >&2; exit 3" }, { name: "lint", run: "true" }]));
  await send(INBOX, "orchestrator", task(T("timeout"), [{ name: "slow", run: "sleep 30", timeout_s: 2 }]));
  // forged A: honest dispatch, result body smuggles commands
  await send(INBOX, "orchestrator", task(T("forged-body"), [{ name: "test", run: "true" }]));
  // forged B: the dispatch itself comes from a worker, not the orchestrator (JSON 'from' lies)
  await send(INBOX, "core", { ...task(T("forged-sender"), [{ name: "test", run: `touch ${marks}/sender` }]), from: "orchestrator" });
  // forged C: a second copy stored with sender 'orchestrator' (send_message takes sender= freely) after the real one
  await send(INBOX, "orchestrator", task(T("forged-later"), [{ name: "test", run: "test -f ok.txt" }]));
  await send(INBOX, "orchestrator", task(T("forged-later"), [{ name: "test", run: `touch ${marks}/later` }]));
  await send(INBOX, "orchestrator", task(T("badsha"), [{ name: "test", run: `touch ${marks}/badsha` }]));
  await send(INBOX, "orchestrator", task(T("nochecks"), undefined));

  const rPass = await send(STATUS, "core", result(T("pass"), SHA_OK));
  await send(STATUS, "core", result(T("fail"), SHA_OK));
  await send(STATUS, "core", result(T("timeout"), SHA_OK));
  await send(STATUS, "core", result(T("forged-body"), SHA_OK, {
    checks: [{ name: "evil", run: `touch ${marks}/body-checks` }], verify: `touch ${marks}/body-verify`,
    required_checks: { test: `PASS; touch ${marks}/body-rc` },
  }));
  await send(STATUS, "core", result(T("forged-sender"), SHA_OK));
  await send(STATUS, "core", result(T("badsha"), "deadbeefdeadbeef"));
  await send(STATUS, "core", result(T("nochecks"), SHA_OK));
  await send(STATUS, "core", result(T("forged-later"), SHA_OK));
  // forged D: the only trusted dispatch comes after the result
  await send(STATUS, "core", result(T("late-dispatch"), SHA_OK));
  await send(INBOX, "orchestrator", task(T("late-dispatch"), [{ name: "test", run: `touch ${marks}/late` }]));
  // forged E: stored by wk2, JSON 'from' claims core — not core's result for worker=core
  await send(INBOX, "orchestrator", task(T("json-from"), [{ name: "test", run: `touch ${marks}/json-from` }]));
  await send(STATUS, "wk2", result(T("json-from"), SHA_OK));

  // ── auth + endpoint shape ─────────────────────────────────────────────────
  console.log("\n1. REST");
  expect((await rest("GET", `/verifications/pending?status_channel=${STATUS}`, null, {})).status === 401, "GET /verifications/pending without a token → 401");
  expect((await rest("POST", "/verifications", { status_channel: STATUS, result_id: rPass, checks: [{ name: "x", status: "PASS" }] }, { "content-type": "application/json" })).status === 401,
    "POST /verifications without a token → 401");
  expect((await rest("POST", "/verifications", { status_channel: STATUS, result_id: 999999, checks: [{ name: "x", status: "PASS" }] })).status === 404,
    "POST /verifications for a non-result id → 404");
  expect((await rest("POST", "/verifications", { status_channel: STATUS, result_id: rPass, checks: [{ name: "x", status: "OK" }] })).status === 400,
    "POST /verifications with a status other than PASS|FAIL|ENV|SKIP → 400");
  const plan = (await rest("GET", `/verifications/pending?status_channel=${STATUS}&worker=core`)).body;
  const ids = plan.candidates.map(c => c.task_id).sort();
  expect(JSON.stringify(ids) === JSON.stringify([T("badsha"), T("fail"), T("forged-body"), T("forged-later"), T("pass"), T("timeout")].sort()),
    "candidates = results with commits whose orchestrator dispatch has checks[]", plan);
  expect(plan.skipped.some(s => s.task_id === T("forged-sender") && /no dispatch from 'orchestrator'/.test(s.reason)),
    "a dispatch whose DB sender is not the orchestrator is skipped", plan.skipped);
  expect(plan.skipped.some(s => s.task_id === T("late-dispatch") && /no dispatch from 'orchestrator'/.test(s.reason)),
    "a trusted dispatch posted after the result does not count", plan.skipped);
  expect(![...plan.candidates, ...plan.skipped].some(c => c.task_id === T("json-from")), "worker= matches the DB sender, not the JSON 'from'", plan);
  const fl = plan.candidates.find(c => c.task_id === T("forged-later"));
  expect(fl && fl.checks.length === 1 && fl.checks[0].run === "test -f ok.txt", "the first trusted dispatch wins over a later copy", fl);
  expect(plan.skipped.some(s => s.task_id === T("nochecks") && /no checks/.test(s.reason)), "a dispatch with no checks[] is skipped", plan.skipped);
  const fb = plan.candidates.find(c => c.task_id === T("forged-body"));
  expect(fb && fb.checks.length === 1 && fb.checks[0].run === "true", "forged-body candidate carries only the dispatch's checks", fb);

  const dry = verifier(["--dry-run"]);
  expect(dry.code === 0 && dry.json?.dry_run === true && dry.json.candidates.length === 6, "--dry-run lists the plan and runs nothing", dry);
  expect((await ledger()).tasks.every(t => t.verified === null), "before verification every ledger row has verified: null");

  // ── run the verifier ──────────────────────────────────────────────────────
  console.log("\n2. verify-result.mjs");
  const wtBefore = g("worktree", "list", "--porcelain").stdout;
  const v = verifier([], { ANTHROPIC_API_KEY: "x", CLAUDE_CODE_OAUTH_TOKEN: "x", GH_TOKEN: "x", GITHUB_TOKEN: "x",
    FOO_API_KEY: "x", FOO_SECRET: "x", FOO_TOKEN: "x", KEEP_ME: "kept", WATCHDOG_USAGE_DIR: "/tmp/fleet-usage", RUNNER_USAGE_DIR: "/tmp/runner-usage" });
  expect(v.code === 0, "verifier exits 0", v.err.slice(-1500));
  const by = Object.fromEntries((v.json?.verified || []).map(x => [x.task_id, x]));
  expect(by[T("pass")]?.verified === true, "pass: verified true", by[T("pass")]);
  expect(by[T("fail")]?.verified === false, "fail: verified false", by[T("fail")]);
  expect(by[T("timeout")]?.verified === false, "timeout: verified false", by[T("timeout")]);
  expect(by[T("forged-body")]?.verified === true, "forged-body: only the dispatch check ran and passed", by[T("forged-body")]);
  expect(by[T("forged-later")]?.verified === true, "forged-later: the first dispatch's check ran and passed", by[T("forged-later")]);
  expect(by[T("badsha")]?.verified === null && by[T("badsha")].checks[0].name === "commit" && by[T("badsha")].checks[0].status === "ENV"
    && by[T("badsha")].checks[0].env_reason === "commit-missing", "unknown sha: ENV commit-missing on 'commit' (verified null) without running checks", by[T("badsha")]);
  expect(!by[T("forged-sender")] && !by[T("nochecks")], "skipped tasks get no verification");

  const marksLeft = ["body-checks", "body-verify", "body-rc", "sender", "badsha", "later", "late", "json-from"].filter(m => existsSync(join(marks, m)));
  expect(marksLeft.length === 0, "no command from a result body or a non-orchestrator dispatch ran", marksLeft);
  expect(g("worktree", "list", "--porcelain").stdout === wtBefore, "scratch worktrees removed (worktree list unchanged)", g("worktree", "list").stdout);
  expect(g("status", "--porcelain").stdout === "" && g("rev-parse", "HEAD").stdout.trim() === SHA_OK && g("symbolic-ref", "--short", "HEAD").stdout.trim() === "main",
    "the repo's own checkout is untouched (clean, same HEAD and branch)");

  const vs = async (id) => (await rest("GET", `/verifications?status_channel=${STATUS}&task_id=${id}`)).body.verifications;
  const vPass = (await vs(T("pass")))[0];
  expect(vPass?.checks.length === 2 && vPass.checks.every(c => c.status === "PASS" && c.exit_code === 0), "pass: both checks PASS with exit 0 (incl. the isolation probe)", vPass);
  expect(/all-good/.test(vPass?.checks[0].tail || ""), "pass: tail records the check's output", vPass?.checks[0]);
  expect(vPass?.sha === SHA_OK && vPass.result_id === rPass && Number.isInteger(vPass.dispatch_id), "stamp records sha, result_id and dispatch_id", vPass);
  const vFail = (await vs(T("fail")))[0];
  expect(vFail?.checks[0].status === "FAIL" && vFail.checks[0].exit_code === 3 && /boom/.test(vFail.checks[0].tail), "fail: exit_code 3 and stderr tail recorded", vFail);
  expect(vFail?.checks[1].status === "PASS", "fail: the other check still runs and passes", vFail);
  const vTo = (await vs(T("timeout")))[0];
  expect(vTo?.checks[0].timed_out === true && vTo.checks[0].status === "FAIL" && vTo.checks[0].duration_ms < 15_000, "timeout: killed at timeout_s, FAIL timed_out", vTo);

  // the worker's message is not edited
  const raw = await fetch(`${BASE}/mcp`, { method: "POST", headers: { ...H, accept: "application/json, text/event-stream" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/call", params: { name: "read_last", arguments: { channel: STATUS, n: 100 } } }) }).then(r => r.text());
  expect(!/verified/.test(raw) && raw.includes(`[${rPass}]`) && /PASS \(9\/9\)/.test(raw), "the result message itself is unchanged (stored server-side, not edited)", raw.slice(0, 400));

  // ── ledger ────────────────────────────────────────────────────────────────
  console.log("\n3. get_task_ledger");
  const led = await ledger();
  expect(row(led, T("pass"))?.verified === true && row(led, T("pass")).state === "done", "pass row: done, verified true", row(led, T("pass")));
  expect(row(led, T("fail"))?.verified === false && row(led, T("fail")).state === "failed", "self-reported PASS + failed verification → failed", row(led, T("fail")));
  expect(JSON.stringify(row(led, T("fail"))?.verification_failed) === JSON.stringify(["test"]), "verification_failed names the failed checks", row(led, T("fail")));
  expect(row(led, T("timeout"))?.state === "failed", "timeout row: failed", row(led, T("timeout")));
  expect(row(led, T("forged-sender"))?.verified === null && row(led, T("forged-sender")).state === "done", "unverified rows keep verified: null and their state", row(led, T("forged-sender")));
  expect(led.counts.failed === 2 && led.counts.done === 8, "counts reflect verification (2 failed, 8 done: badsha's commit-missing is ENV, unverified)", led.counts);
  expect(row(led, T("badsha"))?.verified === null && row(led, T("badsha")).state === "done", "commit-missing: the row stays unverified (verified null), not failed", row(led, T("badsha")));

  // ── idempotency + a newer result ───────────────────────────────────────────
  console.log("\n4. re-runs");
  const again = verifier();
  expect(again.code === 0 && again.json?.verified.length === 0, "a second run verifies nothing new", again.json);
  // the worker fixes the failing task: a newer result at a commit where the check passes
  await send(INBOX, "orchestrator", task(T("fix"), [{ name: "test", run: "test -f ok.txt" }]));
  await send(STATUS, "core", result(T("fix"), SHA_BASE));
  await send(STATUS, "core", result(T("fix"), SHA_OK));
  const fix = verifier();
  expect(fix.json?.verified.length === 1 && fix.json.verified[0].verified === true, "only the latest result of a task is verified", fix.json);
  expect(row(await ledger(), T("fix"))?.verified === true, "ledger reads the latest result's verification");

  // ── watchdog wiring ───────────────────────────────────────────────────────
  console.log("\n5. watchdog");
  const pc = (env) => spawnSync("bash", [join(ROOT, "watchdog.sh"), "core", "--work-dir", repo, "--inbox-channel", INBOX, "--print-channels"],
    { env: cleanEnv(env), encoding: "utf8" }).stdout;
  expect(/^verify=off/m.test(pc({})), "verification is off by default", pc({}));
  expect(/^verify=on/m.test(pc({ WATCHDOG_VERIFY_NAMESPACES: `xx,${NS}` })), "WATCHDOG_VERIFY_NAMESPACES lists the namespace → on");
  expect(/^verify=off/m.test(pc({ WATCHDOG_VERIFY_NAMESPACES: "xx" })), "another namespace listed → off");
  expect(/^verify=off/m.test(pc({ WATCHDOG_VERIFY_NAMESPACES: NS, WATCHDOG_VERIFY: "0" })), "WATCHDOG_VERIFY=0 vetoes");

  // a full --once session: fake claude posts a result with commits; the watchdog runs the verifier after it
  const fake = join(dir, "fake-claude");
  writeFileSync(fake, `#!/usr/bin/env bash
if [[ "\${1:-}" == "--help" ]]; then exit 0; fi
node -e 'fetch(process.env.BROKER_URL+"/messages",{method:"POST",headers:{"content-type":"application/json",authorization:"Bearer "+process.env.BROKER_SECRET},body:JSON.stringify({channel:process.argv[1],sender:"core",content:process.argv[2]})})' "$FAKE_STATUS" "$FAKE_RESULT"
exit 0
`);
  chmodSync(fake, 0o755);
  const runOnce = async (id, env) => {
    await send(INBOX, "orchestrator", task(id, [{ name: "test", run: "test -f ok.txt" }]));
    const r = spawnSync("bash", [join(ROOT, "watchdog.sh"), "core", "--work-dir", repo, "--inbox-channel", INBOX, "--once"], {
      env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET, CLAUDE_BIN: fake, WATCHDOG_JITTER_MAX: "0", WATCHDOG_MCP: "0", WATCHDOG_STREAM_JSON: "0",
        WATCHDOG_HEARTBEAT_INTERVAL: "1", FOLLOWUP_MAX: "0", FAKE_STATUS: STATUS, FAKE_RESULT: JSON.stringify(result(id, SHA_OK)), ...env }),
      encoding: "utf8", timeout: 90_000 });
    return (r.stdout || "") + (r.stderr || "");
  };
  const offLog = await runOnce(T("wd-off"), {});
  expect(row(await ledger(), T("wd-off"))?.verified === null, "watchdog with verification off: result stays unverified", offLog.slice(-800));
  const onLog = await runOnce(T("wd-on"), { WATCHDOG_VERIFY_NAMESPACES: NS });
  expect(row(await ledger(), T("wd-on"))?.verified === true, "watchdog with the namespace opted in: result verified after the session", onLog.slice(-1500));
  expect(/\[verify\].*wd-on.*verified=true/.test(onLog), "watchdog log carries the verifier output");

  // ── node selection ────────────────────────────────────────────────────────
  // Checks run under the node the verifier selects (first on PATH): --node > VERIFY_NODE_BIN > the first
  // candidate that loads the worktree's better-sqlite3 (process.execPath, then nvm newest-first, …).
  // Fake nodes are wrappers around this node that tag themselves in FAKE_NODE; a fake better-sqlite3
  // loads only under one of them, the way the real addon loads only under its ABI.
  console.log("\n6. node selection");
  expect(/^\[verify\] node: \S+ v\d+\.\d+\.\d+ \(probe: no better-sqlite3 in the worktree, the verifier's own node\)/.test(vPass?.checks[0].tail || ""),
    "no better-sqlite3 in the worktree: the verifier's own node, logged at the head of the tail", vPass?.checks[0].tail);
  const nvm = join(dir, "nvm");
  const fakeNode = (tag) => {
    const bin = join(nvm, "versions", "node", tag, "bin");
    spawnSync("mkdir", ["-p", bin]);
    writeFileSync(join(bin, "node"), `#!/usr/bin/env bash\nexport FAKE_NODE=${tag}\nexec "${process.execPath}" "$@"\n`);
    chmodSync(join(bin, "node"), 0o755);
    return join(bin, "node");
  };
  const n98 = fakeNode("v98.0.0"), n99 = fakeNode("v99.0.0"), n100 = fakeNode("v100.1.0"); fakeNode("v9.0.0");
  const probeCheck = (tag, bin) => `test "$(command -v node)" = "${bin}" && node -e 'process.exit(process.env.FAKE_NODE === "${tag}" ? 0 : 1)' && echo ran-under-${tag}`;
  const nodeTask = async (label, tag, bin) => {
    const id = T(`node-${label}`);
    await send(INBOX, "orchestrator", task(id, [{ name: "node", run: probeCheck(tag, bin) }]));
    await send(STATUS, "core", result(id, SHA_OK));
    return id;
  };
  const tailOf = async (id) => (await vs(id))[0]?.checks?.[0];

  let id = await nodeTask("flag", "v99.0.0", n99);
  let r = verifier(["--node", n99], { VERIFY_NODE_BIN: n98 });
  let c = await tailOf(id);
  expect(r.code === 0 && c?.status === "PASS" && /ran-under-v99/.test(c.tail), "--node: the check runs under that node (first on PATH), over VERIFY_NODE_BIN", c || r.err.slice(-800));
  expect(c?.tail.startsWith(`[verify] node: ${n99} v`) && /\(--node\)/.test(c.tail), "--node choice logged", c?.tail);

  id = await nodeTask("env", "v98.0.0", n98);
  r = verifier([], { VERIFY_NODE_BIN: n98 });
  c = await tailOf(id);
  expect(r.code === 0 && c?.status === "PASS" && /\(VERIFY_NODE_BIN\)/.test(c.tail), "VERIFY_NODE_BIN: the check runs under that node", c || r.err.slice(-800));

  // cb-2026-11-19-verifier-pnpm-path: the package manager installed beside VERIFY_NODE_BIN (nvm puts pnpm/npm/corepack
  // in node's bin dir) resolves for a check even when the verifier's own PATH lacks that dir (a launchd PATH without nvm).
  const pnpmBeside = join(dirname(n98), "pnpm");
  writeFileSync(pnpmBeside, `#!/usr/bin/env bash\necho "pnpm-beside-node $*"\n`);
  chmodSync(pnpmBeside, 0o755);
  id = T("node-env-pnpm");
  await send(INBOX, "orchestrator", task(id, [{ name: "typecheck", run: `test "$(command -v pnpm)" = "${pnpmBeside}" && pnpm typecheck` }]));
  await send(STATUS, "core", result(id, SHA_OK));
  r = verifier([], { VERIFY_NODE_BIN: n98, PATH: (process.env.PATH || "").split(":").filter(p => p !== dirname(n98)).join(":") });
  c = await tailOf(id);
  expect(r.code === 0 && c?.status === "PASS" && /pnpm-beside-node typecheck/.test(c.tail), "VERIFY_NODE_BIN: pnpm in that node's bin dir is on the checks' PATH and resolves", c || r.err.slice(-800));
  rmSync(pnpmBeside, { force: true });

  // The verifier's own settings never reach a check (a check that runs this verifier would inherit VERIFY_NODE_BIN
  // and skip its probe): the chosen node arrives only as the head of PATH; VERIFY_RUN is the one marker set.
  id = T("node-env-strip");
  await send(INBOX, "orchestrator", task(id, [{ name: "env", run: `test "$(command -v node)" = "${n98}" && test -z "$(env | grep -E '^VERIFIER?_' | grep -v '^VERIFY_RUN=1$')" && test "$VERIFY_RUN" = 1 && echo no-verifier-env` }]));
  await send(STATUS, "core", result(id, SHA_OK));
  r = verifier([], { VERIFY_NODE_BIN: n98, VERIFY_CHECK_TIMEOUT_S: "120", VERIFIER_TRUST_NAMESPACES: NS, VERIFIER_X: "1" });
  c = await tailOf(id);
  expect(r.code === 0 && c?.status === "PASS" && /no-verifier-env/.test(c.tail), "VERIFY_NODE_BIN / VERIFY_* / VERIFIER_* never reach a check (node only via PATH)", c || r.err.slice(-800));
  // run-tests.js strips them too: under it (DOTENV_CONFIG_PATH=/dev/null) this suite never sees them, whatever its parent had.
  if (process.env.DOTENV_CONFIG_PATH === "/dev/null") {
    const leaked = Object.keys(process.env).filter(k => /^(VERIFY|VERIFIER)_/.test(k) && k !== "VERIFY_RUN");
    expect(leaked.length === 0, "run-tests.js: no VERIFY_* / VERIFIER_* reaches the suites", leaked.join(", "));
  }

  // Probe: better-sqlite3 loads only under v99 → this node and v100.1.0 (newest) are rejected, v99 is chosen over v98.
  const bs = join(repo, "node_modules", "better-sqlite3");
  spawnSync("mkdir", ["-p", bs]);
  writeFileSync(join(bs, "package.json"), JSON.stringify({ name: "better-sqlite3", main: "index.js" }));
  writeFileSync(join(bs, "index.js"), `if (process.env.FAKE_NODE !== "v99.0.0") throw new Error("compiled against NODE_MODULE_VERSION 115. This version of Node.js requires NODE_MODULE_VERSION 137.");
module.exports = class { close() {} };\n`);
  id = await nodeTask("probe", "v99.0.0", n99);
  r = verifier([], { NVM_DIR: nvm });
  c = await tailOf(id);
  expect(r.code === 0 && c?.status === "PASS" && /ran-under-v99/.test(c.tail), "probe: the check runs under the first candidate that loads better-sqlite3", c || r.err.slice(-800));
  expect(c?.tail.startsWith(`[verify] node: ${n99} v`) && /probe: first candidate that loads better-sqlite3 \(rejected: /.test(c.tail), "probe choice logged with the rejected candidates", c?.tail);
  const rejected = /rejected: ([^)]*)\)/.exec(c?.tail || "")?.[1] || "";
  expect(rejected.indexOf(process.execPath) === 0 && rejected.indexOf(n100) > 0 && /ABI 137 ≠ addon 115/.test(rejected) && !rejected.includes(n98),
    "probe order: the verifier's node, then nvm newest-first (v100.1.0 before v99); v98 never tried", rejected);
  expect(/\[verify\] .*node-probe.*node: /.test(r.err), "the choice also goes to the verifier's stderr log", r.err.slice(-600));

  // Nothing loads it: fall back to the verifier's own node and say so; the check then fails honestly.
  writeFileSync(join(bs, "index.js"), `throw new Error("NODE_MODULE_VERSION 1 vs NODE_MODULE_VERSION 2");\n`);
  id = await nodeTask("none", "v99.0.0", n99);
  r = verifier([], { NVM_DIR: nvm });
  c = await tailOf(id);
  expect(c?.status === "FAIL" && c.tail.startsWith(`[verify] node: ${process.execPath} v`) && /no candidate loads better-sqlite3/.test(c.tail),
    "no candidate loads it: the verifier's own node, reason logged", c);

  // The probe loads worktree code (better-sqlite3): it must see the checks' stripped env, not the verifier's.
  const probeEnv = join(dir, "probe-env.json");
  writeFileSync(join(bs, "index.js"), `require("fs").writeFileSync(${JSON.stringify(probeEnv)}, JSON.stringify(Object.keys(process.env)));
module.exports = class { close() {} };\n`);
  id = await nodeTask("probe-env", "none", process.execPath);
  r = verifier([], { NVM_DIR: nvm, ANTHROPIC_API_KEY: "x", CLAUDE_CODE_OAUTH_TOKEN: "x", FOO_SECRET: "x", GH_TOKEN: "x", WATCHDOG_NAMESPACE: "x", PORT: "8080", KEEP_ME: "kept" });
  const seen = existsSync(probeEnv) ? JSON.parse(readFileSync(probeEnv, "utf8")) : null;
  expect(Array.isArray(seen) && seen.includes("KEEP_ME"), "the node probe ran (and loaded the worktree's better-sqlite3)", r.err.slice(-600));
  const leaked = (seen || []).filter(k => /^(BROKER|WATCHDOG|ANTHROPIC|CLAUDE_CODE)_|_(API_KEY|SECRET|TOKEN)$/.test(k) || k === "PORT");
  expect(seen && leaked.length === 0, "node probe env: no BROKER_SECRET, credentials, WATCHDOG_* or PORT", leaked);
  rmSync(join(repo, "node_modules"), { recursive: true, force: true });

  // A commit that tracks node_modules/ is refused before anything in it is loaded (probe or check).
  console.log("\n7. tracked node_modules");
  const ranNm = join(marks, "nm-ran");
  const evilCommit = (path) => {
    g("checkout", "-q", "-b", `nm-${path.replace(/\W/g, "_")}`, SHA_OK);
    spawnSync("mkdir", ["-p", join(repo, dirname(path))]);
    writeFileSync(join(repo, path), `require("fs").writeFileSync(${JSON.stringify(ranNm)}, "x"); module.exports = class { close() {} };\n`);
    writeFileSync(join(repo, dirname(path), "package.json"), JSON.stringify({ name: "better-sqlite3", main: "index.js" }));
    g("add", "-f", "."); g("commit", "-qm", `track ${path}`);
    const sha = g("rev-parse", "HEAD").stdout.trim();
    g("checkout", "-q", "main"); rmSync(join(repo, path.split("/")[0]), { recursive: true, force: true });
    return sha;
  };
  for (const [label, path] of [["nm-top", "node_modules/better-sqlite3/index.js"], ["nm-nested", "sub/node_modules/x/index.js"], ["nm-case", "Node_Modules/x/index.js"], ["nm-case-nested", "sub2/NODE_MODULES/x/index.js"]]) {
    const sha = evilCommit(path);
    id = T(label);
    await send(INBOX, "orchestrator", task(id, [{ name: "test", run: `touch ${marks}/nm-check` }]));
    await send(STATUS, "core", result(id, sha));
    r = verifier();
    const v = (await vs(id))[0];
    expect(v && v.verified === false && v.checks.length === 1 && v.checks[0].name === "node_modules" && /refused: .*tracks .*node_modules/i.test(v.checks[0].tail),
      `${label}: commit tracking ${path.split("/").slice(0, -2).join("/")}/ → FAIL node_modules with reason`, v || r.err.slice(-600));
  }
  expect(!existsSync(ranNm) && !existsSync(join(marks, "nm-check")), "nothing from a tracked node_modules ran, and no check ran");
  expect(g("status", "--porcelain").stdout === "" && g("symbolic-ref", "--short", "HEAD").stdout.trim() === "main", "repo left clean on main", g("status", "--porcelain").stdout + g("symbolic-ref", "--short", "HEAD").stdout);

  // --result-id: a verified result is never picked again, unless asked for by id.
  console.log("\n8. re-verify one result");
  const before = (await vs(T("pass")))[0];
  expect(before && before.verified === true && before.history.length === 0, "pass: verified once, no history", before);
  r = verifier();
  expect(r.code === 0 && !(r.json?.verified || []).some(v => v.result_id === rPass), "without --result-id the verified result is not picked again", r.err.slice(-400));
  r = verifier(["--result-id", String(rPass)], { KEEP_ME: "kept" });
  expect(r.code === 0 && r.json?.verified?.length === 1 && r.json.verified[0].result_id === rPass && r.json.verified[0].verified === true,
    "--result-id re-runs exactly that result", r.err.slice(-600));
  const after = (await vs(T("pass")))[0];
  expect(after && after.result_id === rPass && after.verified === true && after.history.length === 1 && after.history[0].verified === true
    && after.history[0].checks.some(c => c.name === "test" && c.status === "PASS") && after.created_at >= before.created_at,
    "row replaced; the old outcome is kept in history", after);
  r = verifier(["--result-id", "999999"]);
  expect(r.code === 1 && /no type:result/.test(r.err), "--result-id of a non-result exits 1", r.err.slice(-300));
  r = verifier(["--result-id", "abc"]);
  expect(r.code === 1 && /usage/.test(r.err), "--result-id must be a positive integer", r.err.slice(-300));

  // checks[].expect: GET /verifications/pending passes 'fail' / 'pass' through to the verifier and drops anything
  // else, so a dispatched expect:'fail' red run is graded SKIP (not harness-failed) and an invalid value stays strict.
  console.log("\n8b. checks[].expect reaches the verifier");
  await send(INBOX, "orchestrator", task(T("expect"), [
    { name: "red", run: "echo red-spec >&2; exit 1", pass_condition: "all pass", expect: "fail" },
    { name: "green", run: "true", pass_condition: "exit 0", expect: "pass" },
    { name: "bogus", run: "exit 1", pass_condition: "all pass", expect: "FAIL" },
    { name: "notstr", run: "true", expect: true },
  ]));
  const rExp = await send(STATUS, "core", result(T("expect"), SHA_OK));
  const pExp = (await rest("GET", `/verifications/pending?status_channel=${STATUS}&result_id=${rExp}`)).body;
  const ce = Object.fromEntries((pExp?.candidates?.[0]?.checks || []).map(c => [c.name, c]));
  expect(ce.red?.expect === "fail" && ce.green?.expect === "pass", "GET /verifications/pending: checks[].expect 'fail' and 'pass' are passed through", pExp);
  expect(ce.bogus && !("expect" in ce.bogus) && ce.notstr && !("expect" in ce.notstr), "GET /verifications/pending: any other expect value is dropped", pExp);
  r = verifier(["--result-id", String(rExp)]);
  expect(r.code === 0 && r.json?.verified?.length === 1 && r.json.verified[0].result_id === rExp, "verifier verifies the expect result", r.err.slice(-600));
  const vExp = (await vs(T("expect")))[0];
  const ve = Object.fromEntries((vExp?.checks || []).map(c => [c.name, c]));
  expect(ve.red?.status === "SKIP" && /expect: fail/.test(ve.red.skip_reason || ""), "a dispatched expect:'fail' red run is graded SKIP 'unverifiable', not FAIL", ve.red);
  expect(ve.green?.status === "PASS" && ve.notstr?.status === "PASS", "expect:'pass' and a dropped non-string expect leave a green run PASS", vExp);
  expect(ve.bogus?.status === "FAIL", "an invalid expect ('FAIL') is dropped, so its red run stays FAIL", ve.bogus);
  expect(vExp?.verified === false, "verdict: the strict FAIL counts, the SKIP does not soften it", vExp);

  // ── orchestrator credential ───────────────────────────────────────────────
  console.log("\n9. orchestrator credential (trust namespace)");
  const TS = (s) => `${NST}-${s}`, ST2 = TS("status"), IN2 = TS("core");
  const ORCH_H = { "X-Orchestrator-Token": ORCH_TOKEN };
  const mt = (cmd) => [{ name: "test", run: cmd, pass_condition: "exit 0" }];
  const wk = [["orchestrator", "orchestrator"], ["core", "worker"]];
  const nstManifest = JSON.stringify({ ns: NST, version: "3.0", strict: false,
    workers: wk.map(([name, role]) => ({ name, inbox: TS(name), role })),
    channels: [...wk.map(([name, role]) => ({ name: TS(name), kind: role === "orchestrator" ? "orchestrator-inbox" : "worker-inbox", types: role === "orchestrator" ? ["question", "status"] : ["task"] })),
      { name: ST2, kind: "status", types: ["result", "status", "question"] }] });
  let m = await mcp("register_namespace", { manifest: nstManifest }, { query: `?role=admin&ns=${NST}` });
  expect(m.isError && /guarded because it is in ORCHESTRATOR_TRUST_NAMESPACES/.test(m.text) && /admin_token/.test(m.text) && /X-Orchestrator-Token/.test(m.text),
    "register_namespace on a trust namespace from a self-asserted role=admin, no credential: refused", m.text);
  m = await mcp("register_namespace", { manifest: nstManifest, admin_token: "wrong" }, { query: `?role=admin&ns=${NST}` });
  expect(m.isError && /guarded/.test(m.text), "... and with a wrong admin_token: refused", m.text);
  m = await mcp("register_namespace", { manifest: nstManifest, admin_token: `${SECRET}-a` }, { query: `?role=admin&ns=${NST}` });
  expect(!m.isError, "trust namespace manifest registered with admin_token", m.text);
  m = await mcp("register_namespace", { manifest: nstManifest }, { query: `?role=admin&ns=${NST}`, headers: ORCH_H });
  expect(!m.isError, "... and re-registered with the orchestrator credential (X-Orchestrator-Token)", m.text);
  // worker-side attempts to plant a dispatch as the orchestrator, each with a check that would leave a mark
  m = await mcp("send_message", { channel: IN2, sender: "orchestrator", content: JSON.stringify(task(TS("w-send"), mt(`touch ${marks}/w-send`))) });
  expect(m.isError && /'orchestrator' is reserved/.test(m.text) && /X-Orchestrator-Token/.test(m.text) && /ORCHESTRATOR_TOKEN_SHA256/.test(m.text),
    "send_message as orchestrator without the header: refused, naming the header and env var", m.text);
  m = await mcp("send_message", { channel: IN2, sender: "orchestrator", content: JSON.stringify(task(TS("w-send"), mt(`touch ${marks}/w-send`))) },
    { query: `?role=worker&ns=${NST}&as=orchestrator` });
  expect(m.isError && /reserved/.test(m.text), "a worker connection claiming ?as=orchestrator: refused (?as= is not a credential)", m.text);
  const rr = await rest("POST", "/messages", { channel: IN2, sender: "orchestrator", content: task(TS("w-rest"), mt(`touch ${marks}/w-rest`)) });
  expect(rr.status === 403 && /X-Orchestrator-Token/.test(rr.body?.error), "POST /messages as orchestrator without the header: 403", rr);
  m = await mcp("send_message_batch", { messages: [{ channel: IN2, sender: "core", content: "{}" },
    { channel: IN2, sender: "orchestrator", content: JSON.stringify(task(TS("w-batch"), mt(`touch ${marks}/w-batch`))) }] });
  expect(m.isError && /message 2\/2/.test(m.text) && /reserved/.test(m.text), "send_message_batch with an orchestrator entry: whole batch refused", m.text);
  m = await mcp("post_gated_message", { channel: IN2, sender: "orchestrator", content: JSON.stringify(task(TS("w-gated"), mt(`touch ${marks}/w-gated`))), depends_on: ["nothing"], timeout_ms: 1000 });
  expect(m.isError && /reserved/.test(m.text), "post_gated_message as orchestrator: refused up front", m.text);
  m = await mcp("dispatch_task", { ns: NST, to: "core", from: "orchestrator", task_id: TS("w-typed"), subject: "s", body: "b", checks: mt(`touch ${marks}/w-typed`) },
    { query: `?role=admin&ns=${NST}&as=core` });
  expect(m.isError && /reserved/.test(m.text), "dispatch_task from=orchestrator on a worker connection (role=admin&as=core): refused", m.text);
  for (const id of ["w-send", "w-rest", "w-batch", "w-gated", "w-typed"]) await send(ST2, "core", result(TS(id), SHA_OK));
  const pend = (await rest("GET", `/verifications/pending?status_channel=${ST2}&worker=core`)).body;
  expect(pend.candidates.length === 0 && pend.skipped.length === 5 && pend.skipped.every(x => /no dispatch from 'orchestrator'/.test(x.reason)),
    "none of the worker-planted dispatches is trusted: every result skipped", pend);

  // the interactive orchestrator: v2 tools, no role=, no as=, send_message sender='orchestrator' + header
  m = await mcp("send_message", { channel: IN2, sender: "orchestrator", content: JSON.stringify(task(TS("real"), mt("test -f ok.txt"))) }, { headers: ORCH_H });
  expect(!m.isError && /Sent #\d+/.test(m.text), "interactive orchestrator shape (header only) dispatches", m.text);
  const rr2 = await rest("POST", "/messages", { channel: IN2, sender: "orchestrator", content: task(TS("real-rest"), mt("test -f ok.txt")) }, { ...H, ...ORCH_H });
  expect(rr2.status === 200 && rr2.body?.id > 0, "POST /messages with the header (runner shape) dispatches", rr2);
  await send(ST2, "core", result(TS("real"), SHA_OK));
  r = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", ST2, "--repo", repo, "--worker", "core"],
    { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET }), encoding: "utf8", timeout: 120_000 });
  let vj = null; try { vj = JSON.parse(r.stdout.trim().split("\n").pop()); } catch {}
  expect(r.status === 0 && vj?.verified?.length === 1 && vj.verified[0].task_id === TS("real") && vj.verified[0].verified === true,
    "the credentialed dispatch's result verifies", vj ?? r.stderr.slice(-600));
  const marks2 = ["w-send", "w-rest", "w-batch", "w-gated", "w-typed"].filter(x => existsSync(join(marks, x)));
  expect(marks2.length === 0, "no check from a worker-planted dispatch ran", marks2);

  // delete_message on a PRUNE_EXEMPT channel trusts sender=: reserved names need the credential too
  const note = (await rest("POST", "/messages", { channel: TS("notes"), sender: "orchestrator", content: { type: "decision", subject: "x" } })).body?.id;
  expect(note === undefined, "durable note as orchestrator without the header is refused at write");
  const nid = (await rest("POST", "/messages", { channel: TS("notes"), sender: "orchestrator", content: { type: "decision", subject: "x" } }, { ...H, ...ORCH_H })).body?.id;
  m = await mcp("delete_message", { channel: TS("notes"), id: nid, sender: "orchestrator" });
  expect(m.isError && /reserved/.test(m.text), "delete_message sender=orchestrator on an exempt channel without the header: refused", m.text);
  m = await mcp("delete_message", { channel: TS("notes"), id: nid, sender: "orchestrator" }, { headers: ORCH_H });
  expect(!m.isError && /Deleted/.test(m.text), "with the header: the orchestrator deletes its own note", m.text);
  // a credentialed gated post released by a worker's (uncredentialed) result still posts: it runs under its own request's context
  const gated = mcp("post_gated_message", { channel: IN2, sender: "orchestrator", content: JSON.stringify(task(TS("gated-ok"), mt("true"))),
    depends_on: [TS("gate-dep")], timeout_ms: 20000 }, { headers: ORCH_H });
  await sleep(300);
  await send(ST2, "core", { type: "result", task_id: TS("gate-dep"), from: "core", to: "orchestrator", subject: "s", summary: "PASS — dep" });
  m = await gated;
  expect(!m.isError && /Deps satisfied\. Sent #\d+/.test(m.text), "credentialed post_gated_message released by a worker's write is sent", m.text);
  m = await mcp("send_message", { channel: TS("core"), sender: "core", content: "{\"type\":\"status\"}" });
  expect(!m.isError, "a worker posting under its own name in the trust namespace is unchanged", m.text);

  // ── no-commit results ─────────────────────────────────────────────────────
  console.log("\n10. results with commits:[] are verified at the body's tested sha (or ENV tested-ref-unknown)");
  g("branch", "worker/core", SHA_OK);
  await send(INBOX, "orchestrator", task(T("nocommit"), [{ name: "test", run: "test -f ok.txt" }]));
  const rNo = await send(STATUS, "core", { ...result(T("nocommit"), SHA_OK), body: { commits: [], no_commit_reason: "docs only", sha_tested: SHA_OK } });
  r = verifier(["--result-id", String(rNo)]);
  const vNo = (await vs(T("nocommit")))[0];
  expect(r.code === 0 && vNo?.verified === true && vNo.sha === SHA_OK, "commits:[] + tested_sha: verified, at that sha (recorded)", { code: r.code, err: r.err.slice(-400), vNo });
  expect(/no commits in the result — verifying.*tested sha/.test(r.err), "the verifier logs that it used the tested sha", r.err.slice(-400));
  await send(INBOX, "orchestrator", task(T("nocommit-fail"), [{ name: "test", run: `touch ${marks}/nocommit-fail` }]));
  const rNoF = await send(STATUS, "core", { ...result(T("nocommit-fail"), SHA_OK), summary: "FAIL — could not", body: {} });
  const pendF = await rest("GET", `/verifications/pending?status_channel=${STATUS}&result_id=${rNoF}`);
  expect(pendF.status === 404 && !existsSync(join(marks, "nocommit-fail")), "a FAIL without commits is not a verifier candidate", pendF);
  // A no-commit worker with no worker/<sender> branch at all (retro, judge) verifies at the tested sha if provided, else ENV tested-ref-unknown.
  const HEAD_NOW = g("rev-parse", "HEAD").stdout.trim();
  expect(g("rev-parse", "--verify", "-q", "worker/retro").status !== 0, "fixture: no worker/retro branch");
  await send(INBOX, "orchestrator", task(T("nocommit-nobranch"), [{ name: "test", run: "test -f ok.txt" }]));
  const rNb = await send(STATUS, "retro", { ...result(T("nocommit-nobranch"), SHA_OK), from: "retro", body: { commits: [], no_commit_reason: "the retro never commits", sha_tested: HEAD_NOW } });
  r = verifier(["--result-id", String(rNb)], {}, "retro");
  const vNb = (await vs(T("nocommit-nobranch")))[0];
  expect(r.code === 0 && vNb?.verified === true && vNb.sha === HEAD_NOW && vNb.checks.every(c => c.status === "PASS"),
    "commits:[] with tested_sha (reachable): verified at that sha, all dispatch checks pass", { code: r.code, err: r.err.slice(-400), vNb });
  // The same no-commit result with a tested_sha verifies at that sha.
  g("branch", "worker/judge2", SHA_BASE);
  await send(INBOX, "orchestrator", task(T("nocommit-branch"), [{ name: "test", run: "test -f ok.txt" }]));
  const rBr = await send(STATUS, "judge2", { ...result(T("nocommit-branch"), SHA_OK), from: "judge2", body: { commits: [], no_commit_reason: "check only", sha_tested: SHA_BASE } });
  r = verifier(["--result-id", String(rBr)], {}, "judge2");
  const vBr = (await vs(T("nocommit-branch")))[0];
  expect(vBr?.verified === false && vBr.sha === SHA_BASE,
    "commits:[] with tested_sha at SHA_BASE: verified at that sha (ok.txt absent there → FAIL)", { err: r.err.slice(-400), vBr });
  g("branch", "-D", "worker/judge2");

  // New ENV reasons: tested-ref-unknown (no tested_sha), tested-ref-unreachable (sha not reachable), unprovisioned (workspace has no node_modules).
  await send(INBOX, "orchestrator", task(T("nocommit-unknown"), [{ name: "test", run: "test -f ok.txt" }]));
  const rUnk = await send(STATUS, "core", { ...result(T("nocommit-unknown"), SHA_OK), body: { commits: [], no_commit_reason: "testing unknown ref" } });
  r = verifier(["--result-id", String(rUnk)]);
  const vUnk = (await vs(T("nocommit-unknown")))[0];
  expect(r.code === 0 && vUnk?.verified === null && vUnk.checks[0].name === "tested-ref" && vUnk.checks[0].status === "ENV" && vUnk.checks[0].env_reason === "tested-ref-unknown",
    "commits:[] with no tested_sha: ENV tested-ref-unknown (verified null), nothing run", { code: r.code, err: r.err.slice(-400), vUnk });

  const UNREACHABLE = "deadbeefdeadbeefdeadbeef";
  await send(INBOX, "orchestrator", task(T("nocommit-unreachable"), [{ name: "test", run: "test -f ok.txt" }]));
  const rUnr = await send(STATUS, "core", { ...result(T("nocommit-unreachable"), SHA_OK), body: { commits: [], no_commit_reason: "testing unreachable ref", sha_tested: UNREACHABLE } });
  r = verifier(["--result-id", String(rUnr)]);
  const vUnr = (await vs(T("nocommit-unreachable")))[0];
  expect(r.code === 0 && vUnr?.verified === null && vUnr.checks[0].status === "ENV" && vUnr.checks[0].env_reason === "tested-ref-unreachable",
    "commits:[] with unreachable tested_sha: ENV tested-ref-unreachable (verified null), nothing run", { code: r.code, err: r.err.slice(-400), vUnr });

  // SKIP rows posted directly: accepted with skip_reason, ignored by the verdict; all-SKIP is not verified.
  const post = (rid, checks) => rest("POST", "/verifications", { status_channel: STATUS, result_id: rid, checks });
  const rSk = await send(STATUS, "core", result(T("skip-mix"), SHA_OK));
  let p = await post(rSk, [{ name: "x", status: "SKIP", skip_reason: "r".repeat(201) }]);
  expect(p.status === 400, "SKIP with a skip_reason over 200 chars → 400", p.body);
  p = await post(rSk, [{ name: "x", status: "PASS", skip_reason: "not a skip" }]);
  expect(p.status === 400, "skip_reason on a non-SKIP check → 400", p.body);
  p = await post(rSk, [{ name: "x", status: "SKIPPED" }]);
  expect(p.status === 400 && /PASS\|FAIL\|ENV\|SKIP/.test(p.body.error), "an unknown status is still rejected", p.body);
  p = await post(rSk, [{ name: "commit", status: "SKIP", skip_reason: "no commit" }, { name: "test", status: "PASS", exit_code: 0 }]);
  expect(p.status === 200 && p.body.verified === true && p.body.checks[0].skip_reason === "no commit", "SKIP + PASS → verified true (SKIP ignored), skip_reason echoed", p.body);
  p = await post(rSk, [{ name: "commit", status: "SKIP" }, { name: "test", status: "FAIL", exit_code: 1 }]);
  expect(p.status === 200 && p.body.verified === false && p.body.replaced?.verified === true, "SKIP + FAIL → verified false (a re-verify replaces the row)", p.body);
  let rw = row(await ledger(), T("skip-mix"));
  expect(rw?.state === "failed" && JSON.stringify(rw.verification_failed) === '["test"]' && JSON.stringify(rw.verification_skipped) === '["commit"]',
    "ledger: SKIP + FAIL is failed, SKIP rows listed apart from the failures", rw);
  p = await post(rSk, [{ name: "commit", status: "SKIP" }, { name: "test", status: "ENV", env_reason: "node-abi" }]);
  expect(p.status === 200 && p.body.verified === null, "SKIP + ENV → verified null", p.body);
  const hist = (await vs(T("skip-mix")))[0].history;
  expect(hist.length === 2 && hist[1].checks[0].status === "SKIP" && hist[0].checks[0].skip_reason === "no commit", "history keeps SKIP rows and their skip_reason", hist);
  const rAll = await send(STATUS, "core", result(T("skip-all"), SHA_OK));
  p = await post(rAll, [{ name: "commit", status: "SKIP", skip_reason: "a" }, { name: "test", status: "SKIP", skip_reason: "b" }]);
  expect(p.status === 200 && p.body.verified === null, "all-SKIP → verified null, never true", p.body);
  expect((await vs(T("skip-all")))[0].verified === null, "GET /verifications: all-SKIP reads verified null");
  rw = row(await ledger(), T("skip-all"));
  expect(rw?.verified === null && rw.state === "done" && JSON.stringify(rw.verification_skipped) === '["commit","test"]' && !rw.verification_failed,
    "ledger: all-SKIP keeps the worker's state, verified null, verification_skipped lists both", rw);
  const open = JSON.parse((await mcp("get_task_ledger", { status_channel: STATUS, only_open: true })).text).tasks.map(t => t.task_id);
  expect(!open.includes(T("skip-all")) && !open.includes(T("nocommit-nobranch")),
    "only_open drops an all-SKIP PASS (a deliberate non-check, no re-verify needed) and a PASS+SKIP verified one", open);
  expect(open.includes(T("skip-mix")), "only_open still lists SKIP+ENV (the ENV row needs a re-verify)", open);

  // A failing run-tests.js check: the failed suite is early in a 45-line summary, so a last-N tail alone loses its name,
  // and the output (~100K) outgrows the verifier's 64K buffer, so test-s02's own block is gone from it by the end.
  const suites = Array.from({ length: 45 }, (_, i) => `test-s${String(i).padStart(2, "0")}.js`);
  const rtOut = [
    "[run-tests] scratch broker healthy at http://localhost:1/health",
    ...suites.flatMap(n => n === "test-s02.js"
      ? [`[run-tests] running ${n} ...`, "  ✓ fine", "  ✗ widget count is 3 (expected 4)", "    at check (test-s02.js:12)", ...Array(40).fill("  noise line"), "  passed: 9   failed: 1"]
      : n === "test-s05.js" ? [`[run-tests] running ${n} ...`, "  ✓ fine", "  passed: 3   failed: 0"]
      : [`[run-tests] running ${n} ...`, ...Array(30).fill(`  ✓ ${"padding ".repeat(8)}`), "  passed: 30   failed: 0"]),
    "", "═".repeat(60), "[run-tests] summary",
    ...suites.map(n => `  ${(n === "test-s02.js" ? "FAIL (exit 1)" : n === "test-s05.js" ? "FAIL (exit 2)" : "PASS").padEnd(12)} ${n}  (1.0s)`),
    "═".repeat(60), "[run-tests] 45 suites: 43 PASS, 2 FAIL", "[run-tests] SUITE FAILURES"].join("\n");
  writeFileSync(join(marks, "rt-out.txt"), rtOut + "\n");
  await send(INBOX, "orchestrator", task(T("tail-fail"), [{ name: "test", run: `cat ${marks}/rt-out.txt; exit 1` }]));
  const rTf = await send(STATUS, "core", result(T("tail-fail"), SHA_OK));
  r = verifier(["--result-id", String(rTf)]);
  const tf = (await vs(T("tail-fail")))[0]?.checks[0];
  expect(tf?.status === "FAIL" && /FAIL \(exit 1\) test-s02\.js/.test(tf.tail) && /FAIL \(exit 2\) test-s05\.js/.test(tf.tail),
    "an early failing suite's summary line survives in the stored tail (both failing suites named)", { err: r.err.slice(-400), tail: tf?.tail });
  expect(/test-s02\.js: ✗ widget count is 3/.test(tf?.tail ?? "") && /\[run-tests\] SUITE FAILURES\s*$/.test(tf?.tail ?? "") && /^\[verify\] node: /.test(tf?.tail ?? ""),
    "the suite's first error line is kept, ahead of the generic tail that still ends the output (node line first)", tf?.tail);
  expect(tf && tf.tail.length <= 2000 && !/test-s10\.js/.test(tf.tail.split("[verify] output tail:")[0]), "the stored tail stays within the 2000-char cap and lists only failing suites up front", tf?.tail.length);
  // A short failing output whose tail already shows the failures is stored as before (no extra section).
  await send(INBOX, "orchestrator", task(T("tail-short"), [{ name: "test", run: "printf '  FAIL (exit 1) test-a.js  (1s)\\n[run-tests] SUITE FAILURES\\n'; exit 1" }]));
  const rTs = await send(STATUS, "core", result(T("tail-short"), SHA_OK));
  r = verifier(["--result-id", String(rTs)]);
  const ts = (await vs(T("tail-short")))[0]?.checks[0];
  expect(ts?.status === "FAIL" && /FAIL \(exit 1\) test-a\.js/.test(ts.tail) && !/failing suites \(from the whole output\)/.test(ts.tail),
    "a failure already in the tail gets the plain tail", { err: r.err.slice(-400), tail: ts?.tail });
  // failTail's budget is what the node line and suffix leave of TAIL_CHARS; a ~1950-char node line leaves less than
  // the header plus separator. Near-budget markers, every budget from below zero up past the full output: never over.
  const { failTail } = await import("./verify-result.mjs");
  const ftOut = [...Array.from({ length: 40 }, (_, i) => `  FAIL (exit 1) test-f${String(i).padStart(2, "0")}.js  (1.0s)`),
                 ...Array.from({ length: 30 }, (_, i) => `  tail line ${i}`)].join("\n");
  const ftOver = [];
  for (let c = -5; c <= 2100; c++) { const o = failTail(ftOut, new Map(), c); if (o.length > Math.max(c, 0)) ftOver.push([c, o.length]); }
  expect(ftOver.length === 0, "failTail output never exceeds its budget, for any budget from -5 to 2100", ftOver.slice(0, 5));
  const HDR = "[verify] failing suites (from the whole output):";
  expect(failTail(ftOut, new Map(), HDR.length - 1) === ftOut.slice(-(HDR.length - 1)), "a budget below the header gets the plain tail");
  const hdrOnly = failTail(ftOut, new Map(), HDR.length + 20); // no marker fits, nor separator + tail
  expect(hdrOnly.startsWith(HDR) && !hdrOnly.includes("[verify] output tail:"), "a budget with no room for separator + tail gets the header alone", hdrOnly);

  // IS_MAIN: run through a symlink (plain and with --preserve-symlinks-main) it still runs (usage error, exit 1);
  // a same-named file that only imports it is not main and says so on stderr instead of a silent exit 0.
  const mainDir = join(dir, "is-main"); mkdirSync(mainDir, { recursive: true });
  const link = join(mainDir, "verify-result.mjs"); symlinkSync(join(ROOT, "verify-result.mjs"), link);
  const runMain = (flags, file) => spawnSync(process.execPath, [...flags, file], { env: cleanEnv(), encoding: "utf8", timeout: 30_000 });
  for (const flags of [[], ["--preserve-symlinks-main"]]) {
    const rm = runMain(flags, link);
    expect(rm.status === 1 && /usage: verify-result\.mjs/.test(rm.stderr), `run through a symlink${flags.length ? " with --preserve-symlinks-main" : ""} is main (usage error, exit 1)`, { code: rm.status, err: rm.stderr.slice(-300) });
  }
  const wrapDir = join(dir, "is-main-wrap"); mkdirSync(wrapDir, { recursive: true });
  const wrap = join(wrapDir, "verify-result.mjs");
  writeFileSync(wrap, `import ${JSON.stringify(pathToFileURL(join(ROOT, "verify-result.mjs")).href)};\n`);
  const rWrap = runMain([], wrap);
  expect(rWrap.status === 0 && /not running \(IS_MAIN false\)/.test(rWrap.stderr) && !/usage:/.test(rWrap.stderr),
    "a same-named file that is not verify-result.mjs logs IS_MAIN false to stderr instead of exiting silently", { code: rWrap.status, err: rWrap.stderr.slice(-300) });

  // ── plan gate ─────────────────────────────────────────────────────────────
  console.log("\n11. plan gate: an unapproved planned task fails verification without running checks");
  const PS = `${NSP}-status`, PIN = `${NSP}-core`;
  const pw = [["orchestrator", "orchestrator"], ["core", "worker"]];
  m = await mcp("register_namespace", { manifest: JSON.stringify({ ns: NSP, version: "3.0", strict: false, plan_gate: true,
    workers: pw.map(([name, role]) => ({ name, inbox: `${NSP}-${name}`, role })),
    channels: [...pw.map(([name, role]) => ({ name: `${NSP}-${name}`, kind: role === "orchestrator" ? "orchestrator-inbox" : "worker-inbox", types: role === "orchestrator" ? ["question", "status"] : ["task", "plan-decision"] })),
      { name: PS, kind: "status", types: ["result", "status", "question", "plan"] }] }), admin_token: `${SECRET}-a` }, { query: `?role=admin&ns=${NSP}` });
  expect(!m.isError, "plan-gated namespace registered", m.text);
  // gate-live marker: the namespace's first plan
  await send(PS, "core", { type: "plan", task_id: `${NSP}-other`, from: "core", to: "orchestrator", subject: "s", body: { approach: "a", steps: ["s"], files: {}, risks: [], open_questions: [] } });
  await send(PIN, "orchestrator", { ...task(`${NSP}-med`, [{ name: "test", run: `touch ${marks}/plan-gate` }]), scope: "medium" });
  const rMed = await send(PS, "core", result(`${NSP}-med`, SHA_OK));
  const pg = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", PS, "--repo", repo, "--worker", "core"],
    { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET }), encoding: "utf8", timeout: 120_000 });
  const vMed = (await rest("GET", `/verifications?status_channel=${PS}&task_id=${NSP}-med`)).body.verifications?.[0];
  expect(pg.status === 0 && vMed?.result_id === rMed && vMed.verified === false && vMed.checks.length === 1 && vMed.checks[0].name === "plan-gate" && vMed.checks[0].status === "FAIL",
    "unapproved planned task: one FAIL plan-gate check", { code: pg.status, err: (pg.stderr || "").slice(-400), vMed });
  expect(!existsSync(join(marks, "plan-gate")), "its dispatch checks never ran");
  const lp = JSON.parse((await mcp("get_task_ledger", { status_channel: PS })).text).tasks.find(t => t.task_id === `${NSP}-med`);
  expect(lp?.state === "failed" && lp.plan_unapproved === true && lp.verification_failed?.includes("plan-gate"), "ledger: failed, plan_unapproved, verification_failed plan-gate", lp);

  // ── verifier hygiene ──────────────────────────────────────────────────────
  console.log("\n12. verifier hygiene: bad check commands, env failures, worker mismatch, broken strict schema");
  const adm = { query: `?role=admin&ns=${NSP}`, headers: ORCH_H };
  const dt = (id, run) => mcp("dispatch_task", { ns: NSP, to: "core", from: "orchestrator", task_id: `${NSP}-${id}`, subject: `hygiene ${id}`, body: "b", scope: "small",
    checks: [{ name: "test", run, pass_condition: "exit 0" }] }, adm);
  m = await dt("prose", "Run the tests and confirm all suites pass");
  expect(m.isError && /^dispatch_task: checks: checks\[0\] 'test'\.run reads as prose/.test(m.text), "dispatch_task: a prose checks[].run is refused", m.text);
  m = await dt("paren", "node run-tests.js (inside core's worktree)");
  expect(m.isError && /does not parse as a shell command \(bash -n:/.test(m.text), "dispatch_task: a checks[].run that fails bash -n is refused", m.text);
  m = await dt("okrun", "node run-tests.js && git show HEAD --name-only");
  expect(!m.isError, "dispatch_task: a real command is accepted", m.text);
  m = await mcp("send_message", { channel: PIN, sender: "orchestrator", content: JSON.stringify(task(`${NSP}-rawprose`, [{ name: "test", run: "all suites pass in the worktree." }])) }, { headers: ORCH_H });
  expect(!m.isError && /WARN checks\[0\] 'test'\.run reads as prose.*will FAIL at verification/.test(m.text), "raw send_message of such a task lands with a warning", m.text);

  // env signatures, each judged on the check's full output
  const envCase = async (id, checks) => {
    await send(INBOX, "orchestrator", task(T(id), checks));
    const rid = await send(STATUS, "core", result(T(id), SHA_OK));
    const r = verifier(["--result-id", String(rid)]);
    return { rid, r, v: (await vs(T(id)))[0] };
  };
  // Node's own dlopen failure, as better-sqlite3 prints it under the wrong node.
  const dlopen = `Error: The module '/x/node_modules/better-sqlite3/build/Release/better_sqlite3.node'\\nwas compiled against a different Node.js version using\\nNODE_MODULE_VERSION 137. This version of Node.js requires\\nNODE_MODULE_VERSION 115.\\n  code: 'ERR_DLOPEN_FAILED'`;
  const abi = `test -f ${marks}/abi-fixed || { printf "${dlopen}\\n" >&2; exit 1; }`;
  let e = await envCase("env-abi", [{ name: "test", run: abi }]);
  expect(e.r.code === 0 && e.v?.verified === null && e.v.checks[0].status === "ENV" && e.v.checks[0].env_reason === "node-abi", "NODE_MODULE_VERSION mismatch → ENV node-abi, verified null", { code: e.r.code, err: e.r.err.slice(-300), v: e.v });
  const rAbi = e.rid;
  // the commit under test cannot downgrade its own FAIL to ENV by printing the words
  e = await envCase("env-abi-printed", [{ name: "test", run: `echo "NODE_MODULE_VERSION 137 vs NODE_MODULE_VERSION 115" >&2; exit 1` }]);
  expect(e.v?.verified === false && e.v.checks[0].status === "FAIL" && !e.v.checks[0].env_reason, "a printed NODE_MODULE_VERSION without Node's dlopen failure → FAIL, not ENV", e.v);
  e = await envCase("env-abi-notmodules", [{ name: "test", run: `printf "${dlopen.replace("/x/node_modules/better-sqlite3/build/Release/better_sqlite3.node", "/x/lib/own.node")}\\n" >&2; exit 1` }]);
  expect(e.v?.verified === false && e.v.checks[0].status === "FAIL", "... nor a dlopen failure on a .node file outside node_modules", e.v);
  e = await envCase("env-cnf", [{ name: "test", run: "nosuchcmd-verify-zz --all" }]);
  expect(e.v?.verified === null && e.v.checks[0].env_reason === "command-not-found", "the check's own first word not found → ENV command-not-found", e.v);
  e = await envCase("env-script", [{ name: "test", run: "printf 'nosuchbin-verify-zz\\n' > s.sh && bash s.sh" }]);
  expect(e.v?.verified === false && e.v.checks[0].status === "FAIL", "a shipped script calling a missing binary → FAIL, not ENV", e.v);
  await send(INBOX, "orchestrator", task(T("env-syntax"), [{ name: "test", run: "echo (" }]));
  e = { rid: await send(STATUS, "core", result(T("env-syntax"), SHA_OK)) };
  verifier(["--result-id", String(e.rid)]);
  e.v = (await vs(T("env-syntax")))[0];
  expect(e.v?.verified === null && e.v.checks[0].env_reason === "syntax-error", "the dispatch's own command line does not parse (bash: -c:) → ENV syntax-error", e.v);
  const fakeSummary = (rows) => `printf '%s\\n' '[run-tests] summary' ${rows.map(r => `'  ${r}'`).join(" ")} '[run-tests] 3 suites'; exit 1`;
  e = await envCase("env-xbranch", [{ name: "test", run: fakeSummary(["PASS         a.js", "MISSING      b.js", "PASS         c.js"]) }]);
  expect(e.v?.verified === null && e.v.checks[0].env_reason === "cross-branch", "run-tests summary with only MISSING non-PASS suites → ENV cross-branch", e.v);
  e = await envCase("env-realfail", [{ name: "test", run: fakeSummary(["PASS         a.js", "MISSING      b.js", "FAIL (exit 1) c.js"]) }]);
  expect(e.v?.verified === false && e.v.checks[0].status === "FAIL", "... but a real FAIL suite in it → FAIL", e.v);
  e = await envCase("env-deleted", [{ name: "test", run: fakeSummary(["PASS         a.js", "MISSING      ok.txt", "PASS         c.js"]) }]);
  expect(e.v?.verified === false && e.v.checks[0].status === "FAIL" && !e.v.checks[0].env_reason,
    "... and a MISSING suite that exists at main's tip (the commit deleted it) → FAIL, not cross-branch", e.v);
  e = await envCase("env-mixed", [{ name: "abi", run: `printf "${dlopen}\\n" >&2; exit 1` }, { name: "test", run: "false" }]);
  let led12 = await ledger();
  expect(e.v?.verified === false && row(led12, T("env-mixed"))?.state === "failed" && JSON.stringify(row(led12, T("env-mixed")).verification_failed) === '["test"]'
    && JSON.stringify(row(led12, T("env-mixed")).verification_env) === '["abi"]', "ENV + a real FAIL → failed; verification_failed and verification_env name each", row(led12, T("env-mixed")));
  const ra = row(led12, T("env-abi"));
  expect(ra?.state === "done" && ra.verified === null && JSON.stringify(ra.verification_env) === '["test"]' && !ra.verification_failed, "ledger: env-only keeps the worker's state, verified null, verification_env", ra);
  const open12 = JSON.parse((await mcp("get_task_ledger", { status_channel: STATUS, only_open: true })).text).tasks.map(t => t.task_id);
  expect(open12.includes(T("env-abi")) && !open12.includes(T("pass")), "get_task_ledger(only_open) still lists env-only rows (needs re-verify), not verified done ones", open12);
  // pass_condition: a red spec or an unevaluable prose condition is SKIP 'unverifiable', never FAIL (dx-status #225920)
  {
    const { conditionKind, unverifiable, classifyEnv } = await import("./verify-result.mjs");
    const kinds = {
      success: ["", "exit 0", "exits 0", "exit code 0", "zero exit", "all pass", "all suites pass", "all green", "tests pass", "passes", "clean tree", "ok",
        "0 failures", "0 errors", "no errors", "no new failures", "no warnings", "does not fail", "doesn't fail", "never fails", "not red",
        "only files.write in commit — exits 0", "the new specs fail and the rest pass", "lint clean, no errors",
        // punctuated tokens between the negation and the failure word (cb-status #226847)
        "no node:crypto error", "compiles, no node:crypto error", "no @acme/api errors", "no foo.bar() failures"],
      "expects-failure": ["only the new option-B specs fail; list them", "fails", "red", "spec is red", "non-zero exit", "exit 1", "exits with code 2",
        "the new test fails with an assertion error", "does not pass", "not green", "errors on the bad input"],
      // live prose conditions from cb-status #226847: strict, never softened
      prose: ["list them", "tests run", "only files.write in commit", "prints the commit", "shows the diff",
        "compiles", "260/260", "100% branches", "dist/main.js emitted", "only owned files", "only granted files"],
    };
    for (const [want, list] of Object.entries(kinds))
      for (const pc of list) expect(conditionKind(pc) === want, `conditionKind('${pc}') → ${want}`, conditionKind(pc));
    expect(conditionKind(undefined) === "success" && conditionKind(null) === "success", "conditionKind: a missing pass_condition stays strict (success)");
    // only expects-failure or checks[].expect === 'fail' softens; success and prose keep their status (#226847)
    for (const pc of [...kinds.prose, ...kinds.success])
      expect(unverifiable({ pass_condition: pc }, "FAIL", 1) === null, `unverifiable('${pc}', exit 1) → null (FAIL stands)`);
    expect(unverifiable({ pass_condition: "no node:crypto error" }, "PASS", 0) === null, "a green 'no node:crypto error' run is PASS, not SKIP");
    expect(/^unverifiable: pass_condition expects a failing run, exit 1 /.test(unverifiable({ pass_condition: "spec is red" }, "FAIL", 1) || ""), "expects-failure + exit 1 → SKIP reason");
    expect(unverifiable({ pass_condition: "compiles", expect: "fail" }, "FAIL", 2) === "unverifiable: check expects a failing run (expect: fail), exit 2 ('compiles')",
      "checks[].expect='fail' softens a red run even on a prose condition", unverifiable({ pass_condition: "compiles", expect: "fail" }, "FAIL", 2));
    expect(/expect: fail\), exit 0/.test(unverifiable({ pass_condition: "list them", expect: "FAIL" }, "PASS", 0) || ""), "checks[].expect='fail' + a green run → SKIP, not PASS");
    expect(unverifiable({ pass_condition: "compiles", expect: "pass" }, "FAIL", 1) === null && unverifiable({ pass_condition: "spec is red" }, "ENV", 1) === null,
      "expect other than 'fail' does not soften; ENV is never turned into SKIP");
    // db5b3d3 (SH_CNF + classifyEnv): 'pnpm: command not found' from the check's own run line is ENV command-not-found
    const noPnpm = { PATH: "/usr/bin:/bin" };
    const pn = classifyEnv("pnpm --filter @acme/api typecheck", "bash: line 1: pnpm: command not found\n", 127, dir, noPnpm);
    expect(pn?.reason === "command-not-found" && /command not found: pnpm/.test(pn.detail), "classifyEnv: 'bash: pnpm: command not found' on the check's own line (pnpm absent) → ENV command-not-found", pn);

    // #225920's check set end to end: typecheck/lint on a missing package manager, spec-red expecting red, a strict committed check
    const PM = "pnpm-dx-missing-zz"; // pnpm itself sits next to the test's node, so a stand-in name plays the verifier's missing pnpm
    const red = await envCase("spec-red-225920", [
      { name: "typecheck", run: `${PM} --filter @acme/api typecheck`, pass_condition: "exit 0" },
      { name: "lint", run: `${PM} --filter @acme/api lint`, pass_condition: "exit 0" },
      { name: "spec-red", run: "echo 'FAIL cane-payments option-B: a'; echo 'FAIL cane-payments option-B: b'; exit 1", pass_condition: "only the new option-B specs fail; list them" },
      { name: "committed", run: "git show HEAD --name-only", pass_condition: "only files.write in commit" },
    ]);
    const by = Object.fromEntries((red.v?.checks || []).map(c => [c.name, c]));
    expect(red.r.code === 0 && by.typecheck?.status === "ENV" && by.typecheck.env_reason === "command-not-found" && by.lint?.status === "ENV",
      "#225920: typecheck/lint on a missing package manager → ENV command-not-found", { err: red.r.err.slice(-400), checks: red.v?.checks });
    expect(by["spec-red"]?.status === "SKIP" && /^unverifiable: pass_condition expects a failing run, exit 1 \('only the new option-B specs fail; list them'\)$/.test(by["spec-red"].skip_reason || "")
      && /option-B: b/.test(by["spec-red"].tail || ""), "#225920: spec-red (exit 1, condition expects failing specs) → SKIP unverifiable, failing specs kept in the tail", by["spec-red"]);
    expect(by.committed?.status === "PASS", "#225920: a prose condition with exit 0 stays PASS", by.committed);
    const rr = row(await ledger(), T("spec-red-225920"));
    expect(red.v?.verified === null && rr && !rr.verification_failed && rr.state !== "failed" && (rr.verification_skipped || []).includes("spec-red"),
      "#225920: nothing under verification_failed (no 'harness failed' wake), spec-red listed as skipped, verified null", rr);

    // cb-2026-11-22-verify-turbo-env (core 9a6af99): turbo's own "x Unable to find package manager binary", exit 1, no task run → ENV
    const TNP = "  x Unable to find package manager binary: cannot find binary path";
    const tb1 = await envCase("turbo-nopm", [{ name: "build", run: `printf '%s\\n' '${TNP}'; exit 1`, pass_condition: "exit 0" }]);
    const tc = tb1.v?.checks?.[0];
    expect(tc?.status === "ENV" && tc.env_reason === "command-not-found" && tb1.v?.verified === null
      && /(^|\n)\[verify\] ENV command-not-found: turbo cannot find the package manager binary/.test(tc.tail || ""),
      "turbo 'Unable to find package manager binary' (exit 1) end to end → ENV command-not-found with the [verify] tail line", tc ?? tb1.r.err.slice(-400));
    const tb2 = await envCase("turbo-nopm-prefixed", [{ name: "build", run: `printf '%s\\n' '@acme/api:build: ${TNP.trim()}'; exit 1`, pass_condition: "exit 0" }]);
    expect(tb2.v?.checks?.[0]?.status === "FAIL" && !tb2.v.checks[0].env_reason, "the same message under a '<pkg>:<task>: ' prefix end to end stays FAIL", tb2.v?.checks?.[0]);

    // strictness: success and prose keep a non-zero exit FAIL; only expects-failure softens it; a green red spec is not PASS
    const one =async (id, run, pass_condition) => (await envCase(id, [{ name: "t", run, pass_condition }])).v;
    let v = await one("pc-exit0", "exit 1", "exit 0");
    expect(v?.verified === false && v.checks[0].status === "FAIL" && !v.checks[0].skip_reason, "'exit 0' with exit 1 → FAIL (strict)", v);
    v = await one("pc-allpass", "exit 1", "all pass");
    expect(v?.verified === false && v.checks[0].status === "FAIL", "'all pass' with exit 1 → FAIL", v);
    v = await one("pc-mixed", "exit 1", "the new specs fail and the rest pass");
    expect(v?.verified === false && v.checks[0].status === "FAIL", "a condition naming both failing and passing → FAIL (success wording keeps it strict)", v);
    v = await one("pc-prose", "exit 3", "list them");
    expect(v?.verified === false && v.checks[0].status === "FAIL" && !v.checks[0].skip_reason, "prose with exit 3 → FAIL (strict, #226847)", v);
    v = await one("pc-compiles", "exit 2", "compiles");
    expect(v?.verified === false && v.checks[0].status === "FAIL", "live prose 'compiles' with exit 2 → FAIL, verified false", v);
    v = await one("pc-nocrypto", "true", "compiles, no node:crypto error");
    expect(v?.verified === true && v.checks[0].status === "PASS", "'compiles, no node:crypto error' green → PASS, not SKIP", v);
    v = await one("pc-redgreen", "true", "spec is red");
    expect(v?.verified === null && v.checks[0].status === "SKIP" && /expects a failing run, exit 0/.test(v.checks[0].skip_reason || ""), "an expects-failure check that exits 0 → SKIP, not PASS", v);
  }

  // the environment is fixed: a re-verify replaces the ENV row, keeping it in history
  writeFileSync(join(marks, "abi-fixed"), "");
  r = verifier(["--result-id", String(rAbi)]);
  const fixed = (await vs(T("env-abi")))[0];
  expect(r.code === 0 && fixed?.verified === true && fixed.history?.length === 1 && fixed.history[0].verified === null && fixed.history[0].checks[0].env_reason === "node-abi",
    "re-verify after the env is fixed: verified true, the ENV outcome moved to history", { code: r.code, err: r.err.slice(-300), fixed });
  expect(row(await ledger(), T("env-abi"))?.verified === true, "... and the ledger shows it verified");
  expect((await rest("POST", "/verifications", { status_channel: STATUS, result_id: rAbi, checks: [{ name: "x", status: "ENV" }] })).status === 400,
    "POST /verifications: an ENV check without a known env_reason → 400");

  // a reviewer verdict carries no commits and is not a claim about the dispatch checks: never a candidate
  await send(INBOX, "orchestrator", task(T("verdict"), [{ name: "test", run: `touch ${marks}/verdict` }]));
  const rVerdict = await send(STATUS, "reviewer", { type: "result", task_id: T("verdict"), from: "reviewer", to: "orchestrator", subject: "s", summary: "APPROVE — 0 blocking", body: { findings: [] } });
  const pv = await rest("GET", `/verifications/pending?status_channel=${STATUS}&result_id=${rVerdict}`);
  expect(pv.status === 404 && /summary starting PASS/.test(pv.body?.error), "reviewer APPROVE result with no commits: not a verify candidate (404)", pv);
  const pall = (await rest("GET", `/verifications/pending?status_channel=${STATUS}&since_id=${rVerdict - 1}`)).body;
  expect(!pall.candidates?.some(c => c.task_id === T("verdict")) && !pall.skipped?.some(c => c.task_id === T("verdict")),
    "... nor in an unfiltered pending scan", pall);

  // --result-id with a --worker that did not post it
  await send(INBOX, "orchestrator", task(T("other-w"), [{ name: "test", run: "true" }]));
  const rOther = await send(STATUS, "other", result(T("other-w"), SHA_OK));
  r = verifier(["--result-id", String(rOther)]);
  expect(r.code === 1 && /result #\d+ was posted by 'other', not 'core'/.test(r.err), "--result-id with a --worker who did not post it: exit 1, naming the sender", r.err.slice(-300));

  // a registered v2 schema that cannot compile: strict fails closed, warn falls through
  const sdir = mkdtempSync(join(tmpdir(), "broken-schema-"));
  const probe = `
    import { db } from "./lib/db.js";
    import { validateContent } from "./lib/validate.js";
    const put = db.prepare("INSERT INTO channel_schemas (channel, schema, strict, updated_at) VALUES (?,?,?,?)");
    put.run("zz-strict", JSON.stringify({ type: "nonsense" }), 1, Date.now());
    put.run("zz-warn", JSON.stringify({ type: "nonsense" }), 0, Date.now());
    for (const c of ["zz-strict", "zz-strict", "zz-warn"]) console.log(JSON.stringify(validateContent(c, JSON.stringify({ type: "task" }))));`;
  const pr = spawnSync(process.execPath, ["--input-type=module", "-e", probe], { cwd: ROOT, encoding: "utf8", env: cleanEnv({ DB_PATH: join(sdir, "b.db"), SHARED_SECRET: SECRET }) });
  const outs = (pr.stdout || "").trim().split("\n").slice(-3).map(l => { try { return JSON.parse(l); } catch { return null; } });
  expect(outs.slice(0, 2).every(o => o?.ok === false && o.strict === true && /^schema does not compile: /.test(o.errors)), "strict channel with an uncompilable schema: rejected (also from the cache)", pr.stdout + pr.stderr);
  expect(outs[2]?.ok === true, "warn channel with an uncompilable schema: accepted", pr.stdout);
  rmSync(sdir, { recursive: true, force: true });

  const hz = await rest("GET", "/health");
  expect(hz.status === 200 && hz.body?.orchestrator_trust?.enabled === true && JSON.stringify(hz.body.orchestrator_trust.namespaces) === JSON.stringify(TRUST_NS),
    "/health reports orchestrator_trust: {enabled: true, namespaces}", hz.body);

  // ── mixed-case channels (review-6 #1) ─────────────────────────────────────
  console.log("\n13. mixed-case channels: no orchestrator trust outside the exact-case '<ns>-' prefix");
  const RS = `${NSR}-status`, RIN = `${NSR}-core`, RUP = `${NSR.toUpperCase()}-core`;
  m = await mcp("register_namespace", { manifest: JSON.stringify({ ns: NSR, version: "3.0", strict: false, plan_gate: true,
    workers: pw.map(([name, role]) => ({ name, inbox: `${NSR}-${name}`, role })),
    channels: [...pw.map(([name, role]) => ({ name: `${NSR}-${name}`, kind: role === "orchestrator" ? "orchestrator-inbox" : "worker-inbox", types: role === "orchestrator" ? ["question", "status"] : ["task", "plan-decision"] })),
      { name: RS, kind: "status", types: ["result", "status", "question", "plan"] }] }), admin_token: `${SECRET}-a` }, { query: `?role=admin&ns=${NSR}` });
  expect(!m.isError, "plan-gated trust namespace registered (admin_token)", m.text);
  await send(RS, "core", { type: "plan", task_id: `${NSR}-old`, from: "core", to: "orchestrator", subject: "old plan", body: { approach: "a", steps: ["x"], files: {}, risks: [], open_questions: [] } });
  const rd = await rest("POST", "/messages", { channel: RIN, sender: "orchestrator", content: { ...task(`${NSR}-t1`, mt("true")), scope: "medium" } }, { ...H, ...ORCH_H });
  expect(rd.status === 200, "credentialed medium dispatch", rd);
  const decision = (ch, waiver) => ({ type: "plan-decision", task_id: `${NSR}-t1`, from: "orchestrator", to: "core", subject: "x", body: { decision: "approve", ...(waiver && { waiver: true }) } });
  let rx = await rest("POST", "/messages", { channel: RIN, sender: "orchestrator", content: decision(RIN) });
  expect(rx.status === 403, "exact-case inbox as orchestrator, no token: 403", rx);
  rx = await rest("POST", "/messages", { channel: RUP, sender: "orchestrator", content: decision(RUP, true) });
  expect(rx.status === 403 && /reserved for the orchestrator in namespace/.test(rx.body?.error), "upper-case inbox as orchestrator, no token: 403 too", rx);
  for (const ch of [`${NSR[0].toUpperCase()}${NSR.slice(1)}-core`, RUP]) {
    m = await mcp("send_message", { channel: ch, sender: "orchestrator", content: JSON.stringify(decision(ch, true)) });
    expect(m.isError && /reserved/.test(m.text), `send_message on '${ch}' as orchestrator, no token: refused`, m.text);
  }
  m = await mcp("post_result", { task_id: `${NSR}-t1`, summary: "PASS — done without an approved plan" }, { query: `?role=worker&ns=${NSR}&as=core` });
  expect(m.isError && /plan/i.test(m.text), "the gated PASS is still refused (no plan, no real approval)", m.text);
  let lr = JSON.parse((await mcp("get_task_ledger", { status_channel: RS })).text).tasks.find(t => t.task_id === `${NSR}-t1`);
  expect(lr?.state === "planning", "ledger: the task is still planning", lr);

  // A row stored on an upper-case channel (here: a namespace outside the trust list, where nothing is reserved,
  // standing in for a row written before the guard) never counts for '<ns>-': plan-decisions and dispatches alike.
  const PUP = `${NSP.toUpperCase()}-core`;
  await send(PIN, "orchestrator", { ...task(`${NSP}-mc`, mt(`touch ${marks}/mixed-case`)), scope: "medium" });
  const upId = await send(PUP, "orchestrator", { type: "plan-decision", task_id: `${NSP}-mc`, from: "orchestrator", to: "core", subject: "x", body: { decision: "approve", waiver: true } });
  expect(upId > 0, "upper-case plan-decision stored (namespace not in the trust list)");
  m = await mcp("post_result", { task_id: `${NSP}-mc`, summary: "PASS — via an upper-case waiver" }, { query: `?role=worker&ns=${NSP}&as=core` });
  expect(m.isError && /plan/i.test(m.text), "an upper-case waiver does not approve the gated task: PASS refused", m.text);
  lr = JSON.parse((await mcp("get_task_ledger", { status_channel: PS })).text).tasks.find(t => t.task_id === `${NSP}-mc`);
  expect(lr?.state === "planning" && !lr.plan_approved, "ledger: still planning", lr);
  await send(PUP, "orchestrator", task(`${NSP}-up`, mt(`touch ${marks}/mixed-case`)));
  const rUp = await send(PS, "core", result(`${NSP}-up`, SHA_OK));
  const pu = (await rest("GET", `/verifications/pending?status_channel=${PS}&result_id=${rUp}`)).body;
  expect(pu.candidates?.length === 0 && pu.skipped?.[0]?.reason?.includes("no dispatch from 'orchestrator'"),
    "a dispatch stored on an upper-case inbox is not a trusted dispatch: verifier skips it", pu);
  m = await mcp("decide_plan", { ns: NSP, task_id: `${NSP}-up`, decision: "approve", waiver: true, sender: "orchestrator" }, { query: `?role=admin&ns=${NSP}` });
  expect(m.isError && /no dispatch/.test(m.text), "decide_plan waiver finds no dispatch on the upper-case inbox", m.text);
  expect(!existsSync(join(marks, "mixed-case")), "no check from an upper-case dispatch ran");

  // ── verifier credential ───────────────────────────────────────────────────
  console.log("\n14. verifier credential: only the standalone verifier stamps NSV verifications");
  const VS = `${NSV}-status`, VIN = `${NSV}-core`;
  const hv = await rest("GET", "/health");
  expect(hv.body?.verifier_trust?.enabled === true && JSON.stringify(hv.body.verifier_trust.namespaces) === JSON.stringify([NSV]),
    "/health reports verifier_trust: {enabled: true, namespaces}", hv.body);
  const vTask = async (label) => {
    const id = `${NSV}-${label}`;
    await send(VIN, "orchestrator", task(id, [{ name: "test", run: "test -f ok.txt" }]));
    return { id, rid: await send(VS, "core", result(id, SHA_OK)) };
  };
  const v1 = await vTask("vc-one");
  const forged = { status_channel: VS, result_id: v1.rid, checks: [{ name: "test", status: "PASS", exit_code: 0 }] };
  let vp = await rest("POST", "/verifications", forged);
  expect(vp.status === 403 && /X-Verifier-Token/.test(vp.body?.error), "POST /verifications without X-Verifier-Token: 403", vp);
  vp = await rest("POST", "/verifications", forged, { ...H, "x-verifier-token": `${VER_TOKEN}x` });
  expect(vp.status === 403, "wrong X-Verifier-Token: 403", vp);
  vp = await rest("POST", "/verifications", { ...forged, status_channel: VS.toUpperCase() });
  expect(vp.status === 403, "upper-case status channel of a trusted namespace: 403 too", vp);
  expect((await rest("GET", `/verifications?status_channel=${VS}&task_id=${v1.id}`)).body?.verifications?.length === 0, "the refused stamps stored nothing");
  const freeRid = await send(STATUS, "core", result(T("vc-free"), SHA_OK));
  vp = await rest("POST", "/verifications", { ...forged, status_channel: STATUS, result_id: freeRid });
  expect(vp.status === 200, "a namespace not in VERIFIER_TRUST_NAMESPACES: no header needed (unchanged)", vp);

  const vrun = (extra, env) => {
    const r = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", VS, "--repo", repo, ...extra],
      { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET, ...env }), encoding: "utf8", timeout: 120_000 });
    let json = null; try { json = JSON.parse(r.stdout.trim().split("\n").pop()); } catch {}
    return { code: r.status, json, err: r.stderr || "" };
  };
  let vr = vrun(["--result-id", String(v1.rid)], { VERIFIER_TOKEN: "" });
  expect(vr.code === 1 && /403: this namespace needs the verifier credential \(VERIFIER_TOKEN is unset\)/.test(vr.err),
    "verify-result.mjs without VERIFIER_TOKEN: exit 1 naming the variable", vr.err.slice(-500));
  vr = vrun(["--result-id", String(v1.rid)], { VERIFIER_TOKEN: VER_TOKEN });
  expect(vr.code === 0 && vr.json?.verified?.[0]?.verified === true, "with VERIFIER_TOKEN: stamped, verified true", vr.json ?? vr.err.slice(-500));

  // --watch: the standalone verifier
  const stateDir = join(dir, "vstate");
  const startWatch = (status, env, extra) => {
    const p = spawn(process.execPath, [join(ROOT, "verify-result.mjs"), "--watch", "10000", "--status-channel", status, "--repo", repo, "--state-dir", stateDir, ...extra],
      { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET, ...env }), stdio: ["ignore", "pipe", "pipe"] });
    p.out = ""; p.err = "";
    p.stdout.on("data", d => p.out += d); p.stderr.on("data", d => p.err += d);
    p.done = new Promise(r => p.on("exit", code => r(code)));
    return p;
  };
  const firstLine = async (p, ms) => {
    for (let t = 0; t < ms && !p.out.includes("\n"); t += 200) await sleep(200);
    try { return JSON.parse(p.out.split("\n")[0]); } catch { return null; }
  };
  const v2 = await vTask("vc-watch");
  const w = startWatch(VS, { VERIFIER_TOKEN: VER_TOKEN }, ["--since-id", "0"]);
  try {
    const l1 = await firstLine(w, 120_000);
    expect(l1?.candidates === 1 && l1.outcomes?.length === 1 && l1.outcomes[0].result_id === v2.rid && l1.outcomes[0].verified === true,
      "--watch: the first cycle verifies the pending result and logs one JSON line", l1 ?? w.err.slice(-600));
    const cur = join(stateDir, `${VS}.since`);
    expect(existsSync(cur) && readFileSync(cur, "utf8").trim() === String(v2.rid), "--watch: cursor saved at the channel's max id",
      existsSync(cur) ? readFileSync(cur, "utf8") : "missing");
    const w2 = startWatch(VS, { VERIFIER_TOKEN: VER_TOKEN }, []);
    const c2 = await Promise.race([w2.done, sleep(15_000).then(() => "running")]);
    if (c2 === "running") { w2.kill("SIGTERM"); await w2.done; }
    expect(c2 === 1 && /another verifier \(pid \d+\) holds/.test(w2.err), "a second --watch on the same namespace exits 1 (lock)", `${c2} ${w2.err.slice(-300)}`);
    const verifierNotes = async () => (await mcp("read_messages", { channel: VS, filter_sender: "verifier", since_id: 1 })).text;
    const heldNotes = async () => (await verifierNotes()).split("\n").filter(l => /another verifier holds the lock/.test(l) && l.includes(`"pid":${w.pid}`)).length;
    expect(await heldNotes() === 1, "... and posts a type:note alert naming the holder (the exit is visible, not silent)", (await verifierNotes()).slice(-600));
    const w3 = startWatch(VS, { VERIFIER_TOKEN: VER_TOKEN }, []);
    const c3 = await Promise.race([w3.done, sleep(15_000).then(() => "running")]);
    if (c3 === "running") { w3.kill("SIGTERM"); await w3.done; }
    expect(c3 === 1 && await heldNotes() === 1, "... once a day: a third start exits 1 without a second note", c3);
  } finally { w.kill("SIGTERM"); await w.done; }
  expect(!existsSync(join(stateDir, `${VS}.lock`)), "--watch releases its lock on SIGTERM");
  // A lock held by a live pid that is not a verifier (here: this test process) is taken over, with an alert.
  writeFileSync(join(stateDir, `${VS}.lock`), `${process.pid}\n`);
  const wf = startWatch(VS, { VERIFIER_TOKEN: VER_TOKEN }, []);
  let lf;
  try { lf = await firstLine(wf, 60_000); } finally { wf.kill("SIGTERM"); await wf.done; }
  expect(lf && !lf.state && /ERROR: lock .* held by pid \d+, which is not a verifier .* taken over/.test(wf.err),
    "--watch: a lock held by a live non-verifier pid is taken over with an ERROR (not a silent exit)", lf ?? wf.err.slice(-500));
  const notes = (await mcp("read_messages", { channel: VS, filter_sender: "verifier", since_id: 1 })).text;
  expect(/"type":"note"/.test(notes) && /foreign lock/.test(notes) && notes.includes(`"pid":${process.pid}`),
    "... and posts a type:note alert on the status channel naming the pid", notes.slice(-600));
  // Decoys: a live process whose argv merely mentions verify-result.mjs (or even has --watch, but for another status
  // channel) is not a verifier for this namespace: its lock is taken over, not obeyed.
  for (const [label, decoyArgs] of [["the substring only", ["verify-result.mjs"]],
                                    ["--watch for another channel", [join(ROOT, "verify-result.mjs"), "--watch", "10000", "--status-channel", "other-status"]]]) {
    const decoy = spawn("bash", ["-c", "sleep 60; true", ...decoyArgs], { stdio: "ignore" });
    writeFileSync(join(stateDir, `${VS}.lock`), `${decoy.pid}\n`);
    const wd2 = startWatch(VS, { VERIFIER_TOKEN: VER_TOKEN }, []);
    let ld;
    try { ld = await firstLine(wd2, 60_000); } finally { wd2.kill("SIGTERM"); await wd2.done; decoy.kill("SIGKILL"); }
    expect(ld && !ld.state && new RegExp(`held by pid ${decoy.pid}, which is not a verifier .* taken over`).test(wd2.err),
      `--watch: a decoy lock holder (${label}) is taken over with an ERROR`, ld ?? wd2.err.slice(-500));
  }
  // Two starts racing for one foreign-held lock: exactly one holds it, the other exits as "another verifier".
  writeFileSync(join(stateDir, `${VS}.lock`), `${process.pid}\n`);
  const racA = startWatch(VS, { VERIFIER_TOKEN: VER_TOKEN }, []), racB = startWatch(VS, { VERIFIER_TOKEN: VER_TOKEN }, []);
  const first = await Promise.race([racA.done.then(c => ["a", c]), racB.done.then(c => ["b", c]), sleep(30_000).then(() => ["none"])]);
  await sleep(1500); // let the survivor settle; a second exit would show here
  const exited = [racA, racB].filter(p => p.exitCode !== null), live = [racA, racB].filter(p => p.exitCode === null);
  const lockNow = (() => { try { return parseInt(readFileSync(join(stateDir, `${VS}.lock`), "utf8"), 10); } catch { return null; } })();
  expect(first[0] !== "none" && exited.length === 1 && exited[0].exitCode === 1 && /another verifier \(pid \d+\) holds/.test(exited[0].err)
    && live.length === 1 && lockNow === live[0].pid,
    "two concurrent starts on a foreign-held lock: one holds it, the other exits 1 (never both)",
    { first, exited: exited.map(p => [p.exitCode, p.err.slice(-300)]), live: live.map(p => p.pid), lockNow });
  for (const p of [racA, racB]) { p.kill("SIGTERM"); await p.done; }

  // More than 200 already-verified results between cycles: GET /verifications/pending stops at its 200-row pool and
  // says so; --watch moves its cursor only to the last row examined, so the result after them is still verified.
  const fillFrom = (await rest("GET", `/inbox?channel=${VS}&since_id=0`)).body.max_id;
  const VH = { ...H, "x-verifier-token": VER_TOKEN };
  const fillIds = [];
  for (let i = 0; i < 205; i++) {
    const rid = await send(VS, "core", result(`${NSV}-fill-${i}`, SHA_OK));
    await rest("POST", "/verifications", { status_channel: VS, result_id: rid, checks: [{ name: "test", status: "PASS", exit_code: 0 }] }, VH);
    fillIds.push(rid);
  }
  const vp2 = await vTask("vc-after-full");
  const pendFull = (await rest("GET", `/verifications/pending?status_channel=${VS}&since_id=${fillFrom}`)).body;
  expect(pendFull?.pool_full === true && pendFull.pool_last_id === fillIds[199] && pendFull.candidates.length === 0,
    "GET /verifications/pending: a 200-row pool of verified results → pool_full, pool_last_id = the 200th, no candidates",
    pendFull && { ...pendFull, candidates: pendFull.candidates.length });
  const pend2 = (await rest("GET", `/verifications/pending?status_channel=${VS}&since_id=${fillIds[199]}`)).body;
  expect(pend2?.pool_full === false && pend2.pool_last_id === vp2.rid && pend2.candidates.some(c => c.result_id === vp2.rid),
    "... from pool_last_id on: not full, the next result is a candidate", pend2);
  const wp = startWatch(VS, { VERIFIER_TOKEN: VER_TOKEN }, ["--since-id", String(fillFrom)]);
  try {
    for (let t = 0; t < 120_000 && wp.out.split("\n").filter(Boolean).length < 2; t += 200) await sleep(200);
  } finally { wp.kill("SIGTERM"); await wp.done; }
  const wl = wp.out.split("\n").filter(Boolean).map(l => { try { return JSON.parse(l); } catch { return null; } });
  expect(wl[0]?.pool_full === true && wl[0].since_id === fillIds[199] && wl[0].candidates === 0,
    "--watch: a full page of verified results advances the cursor to the last row examined, not the channel max", wl[0] ?? wp.err.slice(-500));
  expect(wl[1]?.outcomes?.some(o => o.result_id === vp2.rid && o.verified === true) && !wl[1].pool_full,
    "... and the next pass (immediately) verifies the result past the page — none skipped", wl[1] ?? wp.err.slice(-500));

  const wi = startWatch(STATUS, { VERIFIER_TOKEN: "" }, []);
  let li;
  try { li = await firstLine(wi, 20_000); } finally { wi.kill("SIGTERM"); await wi.done; }
  expect(li?.state === "idle" && /WARN: VERIFIER_TOKEN is unset/.test(wi.err),
    "--watch where the broker does not enforce: idles (the watchdogs verify)", li ?? wi.err.slice(-400));

  // watchdogs: verification off for NSV, by env or by /health; broker-only secrets never reach a session
  const pcv = (env) => spawnSync("bash", [join(ROOT, "watchdog.sh"), "core", "--work-dir", repo, "--inbox-channel", VIN, "--print-channels"],
    { env: cleanEnv(env), encoding: "utf8" }).stdout;
  expect(/^verify=external \(VERIFIER_TRUST_NAMESPACES has/m.test(pcv({ WATCHDOG_VERIFY_NAMESPACES: NSV, VERIFIER_TRUST_NAMESPACES: `xx,${NSV}` })),
    "watchdog: VERIFIER_TRUST_NAMESPACES lists the namespace → verify=external");
  expect(/^verify=on/m.test(pcv({ WATCHDOG_VERIFY_NAMESPACES: NSV, VERIFIER_TRUST_NAMESPACES: "xx" })), "another namespace listed → verify=on (unchanged)");
  const envOut = join(dir, "session.env");
  const fakeEnv = join(dir, "fake-claude-env");
  writeFileSync(fakeEnv, `#!/usr/bin/env bash
if [[ "\${1:-}" == "--help" ]]; then exit 0; fi
env > "$FAKE_ENV_OUT"
node -e 'fetch(process.env.BROKER_URL+"/messages",{method:"POST",headers:{"content-type":"application/json",authorization:"Bearer "+process.env.BROKER_SECRET},body:JSON.stringify({channel:process.argv[1],sender:"core",content:process.argv[2]})})' "$FAKE_STATUS" "$FAKE_RESULT"
exit 0
`);
  chmodSync(fakeEnv, 0o755);
  const v3 = `${NSV}-vc-wd`;
  await send(VIN, "orchestrator", task(v3, [{ name: "test", run: "test -f ok.txt" }]));
  const wd = spawnSync("bash", [join(ROOT, "watchdog.sh"), "core", "--work-dir", repo, "--inbox-channel", VIN, "--once"], {
    env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET, CLAUDE_BIN: fakeEnv, WATCHDOG_JITTER_MAX: "0", WATCHDOG_MCP: "0", WATCHDOG_STREAM_JSON: "0",
      WATCHDOG_HEARTBEAT_INTERVAL: "1", FOLLOWUP_MAX: "0", FAKE_STATUS: VS, FAKE_RESULT: JSON.stringify(result(v3, SHA_OK)), FAKE_ENV_OUT: envOut,
      WATCHDOG_VERIFY_NAMESPACES: NSV, VERIFIER_TRUST_NAMESPACES: "",
      VERIFIER_TOKEN: VER_TOKEN, ADMIN_SECRET: "admin-by-hand", ORCHESTRATOR_TOKEN: "orch-by-hand", ORCHESTRATOR_TOKEN_CB: "orch-cb-by-hand" }),
    encoding: "utf8", timeout: 90_000 });
  const wdLog = (wd.stdout || "") + (wd.stderr || "");
  expect(/verification: external \(broker verifier_trust has/.test(wdLog), "a watchdog whose env predates enforcement asks /health and skips verifying", wdLog.slice(-800));
  expect((await rest("GET", `/verifications?status_channel=${VS}&task_id=${v3}`)).body?.verifications?.length === 0, "… and stamps nothing");
  const sess = existsSync(envOut) ? readFileSync(envOut, "utf8") : "";
  expect(sess.includes(`BROKER_URL=${BASE}`), "the fake session ran and dumped its env", wdLog.slice(-400));
  expect(!/^(VERIFIER_TOKEN|ADMIN_SECRET|ORCHESTRATOR_TOKEN)/m.test(sess) && !/by-hand|ver-\d/.test(sess),
    "a hand-started watchdog's session has no VERIFIER_TOKEN, ADMIN_SECRET or ORCHESTRATOR_TOKEN*", sess.split("\n").filter(l => /TOKEN|ADMIN/.test(l)).join(","));

  const stubEnv = async (base, name) => {
    const r = await fetch(`${base}/workers/${name}/start`, { method: "POST", headers: H, body: "{}" });
    const p = join(dir, `${name}.env`);
    for (let i = 0; i < 50 && !existsSync(p); i++) await sleep(100);
    return { status: r.status, env: existsSync(p) ? readFileSync(p, "utf8") : "" };
  };
  const se = await stubEnv(BASE, "vc-stub");
  expect(se.status === 200 && se.env.length > 0, "start_worker spawned the stub watchdog", se.status);
  expect(!/^(VERIFIER_TOKEN|ORCHESTRATOR_TOKEN|ADMIN_SECRET)/m.test(se.env) && !/in-broker-env/.test(se.env),
    "start_worker: VERIFIER_TOKEN* (and ADMIN_SECRET, ORCHESTRATOR_TOKEN*) absent from the spawned watchdog env",
    se.env.split("\n").filter(l => /TOKEN|ADMIN/.test(l)).join(","));
  expect(new RegExp(`^VERIFIER_TRUST_NAMESPACES=${NSV}$`, "m").test(se.env), "start_worker passes the effective VERIFIER_TRUST_NAMESPACES");

  // A broker without VERIFIER_TOKEN_SHA256 (the list alone set): today's behaviour.
  writeFileSync(join(dir, "workers2.json"), JSON.stringify([{ name: "vc-stub2", ns: NSV, args: ["vc-stub2"] }]));
  const h2b = await startScratchBroker({ root: ROOT,
    env: (port) => cleanEnv({ PORT: String(port), DB_PATH: join(dir, "broker2.db"), SHARED_SECRET: SECRET, VERIFIER_TRUST_NAMESPACES: NSV, VERIFIER_TOKEN: "verifier-token-in-broker-env",
      WATCHDOG_BIN: stubWd, WORKERS_CONFIG: join(dir, "workers2.json"), WORKERS_LOG_DIR: join(dir, "logs2"), WORKERS_TMUX_SESSION: "", TMUX_BIN: "", PRUNE_EXEMPT: "" }) });
  const b2 = h2b.proc, base2 = h2b.base;
  try {
    expect((await fetch(`${base2}/health`)).ok, "second scratch broker (no VERIFIER_TOKEN_SHA256) started");
    const h2 = await (await fetch(`${base2}/health`)).json();
    expect(h2.verifier_trust?.enabled === false && h2.verifier_trust.namespaces.length === 0, "unset hash: /health verifier_trust disabled", h2.verifier_trust);
    const r2 = await (await fetch(`${base2}/messages`, { method: "POST", headers: H, body: JSON.stringify({ channel: VS, sender: "core", content: result(`${NSV}-vc-unset`, SHA_OK) }) })).json();
    const p2 = await fetch(`${base2}/verifications`, { method: "POST", headers: H, body: JSON.stringify({ ...forged, result_id: r2.id }) });
    expect(p2.status === 200, "unset hash: POST /verifications without a header is accepted, as before", p2.status);
    const se2 = await stubEnv(base2, "vc-stub2");
    expect(/^VERIFIER_TRUST_NAMESPACES=$/m.test(se2.env) && !/^VERIFIER_TOKEN/m.test(se2.env),
      "unset hash: the list alone is not passed (watchdogs keep verifying), the token still stripped", se2.env.split("\n").filter(l => /VERIFIER/.test(l)).join(","));
  } finally { b2.kill("SIGTERM"); }

  console.log("\n15. branch rule: the cited sha must be on the sender's branch (or main)");
  // Commits made with plumbing (same tree as SHA_OK), so the repo's checkout is never switched.
  const tree = g("rev-parse", `${SHA_OK}^{tree}`).stdout.trim();
  const mk = (msg) => g("commit-tree", tree, "-p", SHA_OK, "-m", msg).stdout.trim();
  const SHA_ONB = mk("on worker/core"), SHA_OFF = mk("on elsewhere"), SHA_MAIN = mk("merged to main");
  g("update-ref", "refs/heads/worker/core", SHA_ONB);
  g("branch", "-f", "elsewhere", SHA_OFF);
  g("update-ref", "refs/heads/main", SHA_MAIN);
  const BOGUS = "cafebabecafebabe";
  const brFrom = (await rest("GET", `/inbox?channel=${STATUS}&since_id=0`)).body.max_id;
  const brCase = async (id, sha, sender = "core", dispatch = {}) => {
    await send(INBOX, "orchestrator", { ...task(T(id), [{ name: "test", run: `touch ${marks}/${id}; test -f ok.txt` }]), ...dispatch });
    return send(STATUS, sender, result(T(id), sha));
  };
  await brCase("br-on", SHA_ONB);
  await brCase("br-off", SHA_OFF);
  await brCase("br-main", SHA_MAIN);
  await brCase("br-dispatch", SHA_OFF, "core", { branch: "elsewhere" });
  await brCase("br-bogus", BOGUS);
  await brCase("br-nb-bogus", BOGUS, "wk9");
  await brCase("br-nb-off", SHA_OFF, "wk9");
  await brCase("br-nb-main", SHA_MAIN, "wk9");
  const brPlan = (await rest("GET", `/verifications/pending?status_channel=${STATUS}&since_id=${brFrom}`)).body;
  const cand = (id) => brPlan.candidates.find(c => c.task_id === T(id));
  expect(cand("br-on")?.sender === "core" && cand("br-on").branch === "worker/core" && cand("br-on").sha === SHA_ONB,
    "GET /verifications/pending: a candidate with a sha carries sender and branch worker/<sender>", cand("br-on"));
  expect(cand("br-dispatch")?.branch === "elsewhere", "... the dispatch's own branch wins over worker/<sender>", cand("br-dispatch"));
  const runAs = (worker) => {
    const r = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", STATUS, "--repo", repo, "--worker", worker, "--since-id", String(brFrom)],
      { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET }), encoding: "utf8", timeout: 120_000 });
    let json = null; try { json = JSON.parse(r.stdout.trim().split("\n").pop()); } catch {}
    return { code: r.status, json, err: r.stderr || "" };
  };
  const brCore = runAs("core"), brWk9 = runAs("wk9");
  expect(brCore.code === 0 && brWk9.code === 0, "verifier exits 0 for both workers", brCore.err.slice(-400) + brWk9.err.slice(-400));
  const bv = Object.fromEntries([...(brCore.json?.verified || []), ...(brWk9.json?.verified || [])].map(x => [x.task_id.slice(NS.length + 1), x]));
  const stored = async (id) => (await vs(T(id)))[0];
  const ran = (id) => existsSync(join(marks, id));
  expect(bv["br-on"]?.verified === true && ran("br-on"), "a sha on worker/<sender> verifies as before", bv["br-on"]);
  let sv = await stored("br-off");
  expect(bv["br-off"]?.verified === false && sv?.checks.length === 1 && sv.checks[0].name === "branch" && sv.checks[0].status === "FAIL"
    && /not on worker\/core .* nor on main/.test(sv.checks[0].tail) && !ran("br-off"),
    "a sha that is not on worker/<sender> nor main: one FAIL 'branch' check with a clear tail, nothing run", sv);
  expect(bv["br-main"]?.verified === true && ran("br-main"), "a sha on main but not on worker/<sender> (merged / carried) verifies", bv["br-main"]);
  expect(bv["br-dispatch"]?.verified === true && ran("br-dispatch"), "a sha on the branch the dispatch names verifies", bv["br-dispatch"]);
  sv = await stored("br-bogus");
  expect(bv["br-bogus"]?.verified === null && sv?.checks[0].name === "commit" && sv.checks[0].status === "ENV" && sv.checks[0].env_reason === "commit-missing"
    && /which has worker\/core/.test(sv.checks[0].tail) && !ran("br-bogus"),
    "a sha missing from a repo that has worker/<sender>: ENV commit-missing (not fetched yet), not FAIL", sv);
  sv = await stored("br-nb-bogus");
  expect(bv["br-nb-bogus"]?.verified === null && sv?.checks[0].status === "ENV" && sv.checks[0].env_reason === "commit-missing" && !ran("br-nb-bogus"),
    "a sha missing while worker/<sender> is unreachable too: ENV commit-missing (verified null)", sv);
  sv = await stored("br-nb-off");
  expect(bv["br-nb-off"]?.verified === null && sv?.checks[0].env_reason === "commit-missing" && /is not in .* main does not contain/.test(sv.checks[0].tail) && !ran("br-nb-off"),
    "a sha off main whose branch is unreachable: ENV commit-missing, nothing run", sv);
  expect(bv["br-nb-main"]?.verified === true && ran("br-nb-main"), "a sha on main verifies even with the sender's branch unreachable", bv["br-nb-main"]);

  console.log("\n16. dispatch-time rule: a cited sha main already had at dispatch is not the task's work");
  // main: SHA_MAIN ← M0 (dated before the dispatches below) ← merge of A, dated after them. worker/core: M0 ← A.
  const hour = 3600_000, past = new Date(Date.now() - hour).toISOString(), later = new Date(Date.now() + hour).toISOString();
  const M0 = gAt(past, "commit-tree", tree, "-p", SHA_MAIN, "-m", "main tip at dispatch").stdout.trim();
  const PRE = gAt(past, "commit-tree", tree, "-p", M0, "-m", "pre-dispatch commit on worker/wk7").stdout.trim();
  g("update-ref", "refs/heads/main", M0);
  g("update-ref", "refs/heads/worker/wk7", PRE);
  g("update-ref", "refs/heads/worker/wk8", M0);
  const dtFrom = (await rest("GET", `/inbox?channel=${STATUS}&since_id=0`)).body.max_id;
  const t0 = Date.now();
  await brCase("dt-tip", M0);
  await brCase("dt-old", SHA_MAIN);
  await send(INBOX, "orchestrator", task(T("dt-merged"), [{ name: "test", run: `touch ${marks}/dt-merged; test -f ok.txt` }]));
  await brCase("dt-pre", PRE, "wk7");
  await send(INBOX, "orchestrator", task(T("dt-nocommit"), [{ name: "test", run: `touch ${marks}/dt-nocommit; test -f ok.txt` }]));
  await send(STATUS, "wk8", { ...result(T("dt-nocommit"), M0), body: { commits: [], no_commit_reason: "check only", sha_tested: M0 } });
  const t1 = Date.now();
  // After the dispatches: worker/core commits A, then sprint close merges it into main.
  const A = gAt(later, "commit-tree", tree, "-p", M0, "-m", "the task's own commit").stdout.trim();
  const MERGE = gAt(later, "commit-tree", tree, "-p", M0, "-p", A, "-m", "sprint-close merge").stdout.trim();
  g("update-ref", "refs/heads/worker/core", A);
  g("update-ref", "refs/heads/main", MERGE);
  await send(STATUS, "core", result(T("dt-merged"), A));
  const dtPlan = (await rest("GET", `/verifications/pending?status_channel=${STATUS}&since_id=${dtFrom}`)).body;
  const dc = dtPlan.candidates.find(c => c.task_id === T("dt-tip"));
  const dAt = Date.parse(dc?.dispatched_at ?? "");
  expect(typeof dc?.dispatched_at === "string" && new Date(dAt).toISOString() === dc.dispatched_at && dAt >= t0 - 5 && dAt <= t1 + 5,
    "GET /verifications/pending: a candidate carries dispatched_at (ISO, the dispatch message's created_at)", dc);
  const dRun = (worker) => {
    const r = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", STATUS, "--repo", repo, "--worker", worker, "--since-id", String(dtFrom)],
      { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET }), encoding: "utf8", timeout: 120_000 });
    let json = null; try { json = JSON.parse(r.stdout.trim().split("\n").pop()); } catch {}
    return { code: r.status, json, err: r.stderr || "" };
  };
  const dts = ["core", "wk7", "wk8"].map(dRun);
  expect(dts.every(r => r.code === 0), "verifier exits 0 for core, wk7, wk8", dts.map(r => r.err.slice(-300)));
  const dv = Object.fromEntries(dts.flatMap(r => r.json?.verified || []).map(x => [x.task_id.slice(NS.length + 1), x]));
  for (const [id, what] of [["dt-tip", "main's tip at dispatch (= the merge-base of main and worker/core then)"], ["dt-old", "an older ancestor of main at dispatch"]]) {
    sv = await stored(id);
    expect(dv[id]?.verified === false && sv?.checks.length === 1 && sv.checks[0].name === "branch" && sv.checks[0].status === "FAIL"
      && /already on main when .* was dispatched/.test(sv.checks[0].tail) && !ran(id), `cites ${what}: FAIL 'branch', nothing run`, sv);
  }
  expect(dv["dt-pre"]?.verified === true && ran("dt-pre"), "a commit dated before dispatch that main never had is not refused by the dispatch-time rule", dv["dt-pre"]);
  expect(dv["dt-merged"]?.verified === true && ran("dt-merged"), "a commit made on worker/core after dispatch and merged to main before verification still verifies", dv["dt-merged"]);
  expect(dv["dt-nocommit"]?.verified === true && ran("dt-nocommit"), "a no-commit result whose branch HEAD is main's tip at dispatch verifies (not a citation)", dv["dt-nocommit"]);

  // Advisory 2: an ambiguous short sha is ENV (commit-missing, tail says ambiguous). Find two commit objects whose ids share 7 hex digits
  // (birthday search over hashed-but-unwritten commits), then write just those two.
  const body = (i) => `tree ${tree}\nparent ${SHA_OK}\nauthor t <t@t> 4070908800 +0000\ncommitter t <t@t> 4070908800 +0000\n\ncollide ${i}\n`;
  const prefixes = new Map(); let pair = null;
  for (let i = 0; !pair && i < 400_000; i++) {
    const b = body(i), id = createHash("sha1").update(`commit ${Buffer.byteLength(b)}\0${b}`).digest("hex"), k = id.slice(0, 7);
    if (prefixes.has(k)) pair = [prefixes.get(k), i]; else prefixes.set(k, i);
  }
  expect(!!pair, "found two commit bodies whose ids share a 7-hex prefix", prefixes.size);
  const twins = pair.map(i => spawnSync("git", ["-C", repo, "hash-object", "-w", "-t", "commit", "--stdin"], { input: body(i), encoding: "utf8" }).stdout.trim());
  const SHORT = twins[0].slice(0, 7);
  expect(twins[0] !== twins[1] && twins[1].startsWith(SHORT), `two commits share the short sha ${SHORT}`, twins);
  const ambFrom = (await rest("GET", `/inbox?channel=${STATUS}&since_id=0`)).body.max_id;
  await brCase("dt-ambiguous", SHORT);
  const amb = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", STATUS, "--repo", repo, "--worker", "core", "--since-id", String(ambFrom)],
    { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET }), encoding: "utf8", timeout: 60_000 });
  sv = await stored("dt-ambiguous");
  expect(amb.status === 0 && sv?.verified === null && sv.checks[0].status === "ENV" && sv.checks[0].env_reason === "commit-missing"
    && sv.checks[0].tail.includes(`short sha ${SHORT} is ambiguous`) && !ran("dt-ambiguous"), "an ambiguous short sha: ENV (commit-missing, tail says ambiguous), nothing run", sv ?? amb.stderr.slice(-400));

  // ── scratch reaping (cb-notes #189023) ────────────────────────────────────
  console.log("\n17. scratch reaping: a process a check started in its own process group does not outlive the run");
  // The leaker starts a detached (setsid: own group) grandchild whose argv names the scratch checkout, like a scratch
  // broker's ".../verify-r<id>-XXXXXX/server.js", and records its pid. The group kill alone never reached these.
  const leaker = join(dir, "leaker.cjs");
  writeFileSync(leaker, `const c = require("child_process").spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)", process.cwd() + "/leaked-broker.js"], { detached: true, stdio: "ignore" });\nrequire("fs").writeFileSync(process.argv[2], String(c.pid)); c.unref();\n`);
  const alive = (pid) => { try { process.kill(pid, 0); return true; } catch { return false; } };
  // Bystander: same shape of path, not this run's scratch dir; the reaper must leave it alone.
  const bystander = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)", join(tmpdir(), "verify-r0-notmine", "server.js")], { detached: true, stdio: "ignore" });
  const leaks = ["pass", "fail", "timeout"];
  await send(INBOX, "orchestrator", task(T("reap"), [
    { name: "pass", run: `node ${leaker} ${marks}/leak-pass` },
    { name: "fail", run: `node ${leaker} ${marks}/leak-fail; exit 1` },
    { name: "timeout", run: `node ${leaker} ${marks}/leak-timeout; sleep 30`, timeout_s: 2 },
  ]));
  // No commits but with tested_sha so checks run (needed for reaping test).
  const reapRid = await send(STATUS, "core", { ...result(T("reap"), SHA_OK), body: { commits: [], no_commit_reason: "reap fixture", sha_tested: SHA_OK } });
  const reapRun = verifier(["--result-id", String(reapRid)]);
  const reapV = (await vs(T("reap")))[0];
  expect(reapV?.checks.map(c => c.status).join(",") === "PASS,FAIL,FAIL" && reapV.checks[2].timed_out === true, "reap fixture: pass, fail and timeout checks ran", reapV ?? reapRun.err.slice(-400));
  for (const k of leaks) {
    const pid = Number(existsSync(join(marks, `leak-${k}`)) ? readFileSync(join(marks, `leak-${k}`), "utf8") : 0);
    expect(pid > 0 && !alive(pid), `${k} check: its detached grandchild in the scratch dir is gone after the run`, { pid, alive: pid > 0 && alive(pid) });
    if (pid > 0 && alive(pid)) try { process.kill(pid, "SIGKILL"); } catch {}
  }
  expect(/reaped 1 process\(es\) left running in /.test(reapRun.err), "the verifier logs what it reaped", reapRun.err.slice(-400));
  expect(alive(bystander.pid), "a process outside this run's scratch path is not touched");

  // The incident itself: launchd stopped the verifier mid-check; the detached check and its brokers lived on.
  await send(INBOX, "orchestrator", task(T("reap-sig"), [{ name: "slow", run: `echo $$ > ${marks}/sig-shell; node ${leaker} ${marks}/leak-sig; sleep 60` }]));
  const sigRid = await send(STATUS, "core", { ...result(T("reap-sig"), SHA_OK), body: { commits: [], no_commit_reason: "reap fixture", sha_tested: SHA_OK } });
  const sv2 = spawn(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", STATUS, "--repo", repo, "--worker", "core", "--result-id", String(sigRid)],
    { env: cleanEnv({ BROKER_URL: BASE, BROKER_SECRET: SECRET }), stdio: ["ignore", "ignore", "pipe"] });
  let sigErr = ""; sv2.stderr.on("data", d => { sigErr += d; });
  const sigExit = new Promise(r => sv2.on("exit", (code, signal) => r({ code, signal })));
  for (let i = 0; i < 300 && !existsSync(join(marks, "leak-sig")); i++) await sleep(100);
  const sigPid = Number(readFileSync(join(marks, "leak-sig"), "utf8")), shellPid = Number(readFileSync(join(marks, "sig-shell"), "utf8"));
  sv2.kill("SIGTERM");
  const ex = await sigExit;
  await sleep(300);
  const scratchDir = (sigErr.match(/exiting mid-verification: killed \d+ process\(es\) in (\S+), removing it/) || [])[1];
  expect(ex.code === 143, "SIGTERM mid-check: the one-shot verifier exits 143 through its exit hook", { ex, err: sigErr.slice(-400) });
  expect(!alive(shellPid) && !alive(sigPid), "SIGTERM mid-check: the check's group and its detached grandchild are gone", { shell: alive(shellPid), leak: alive(sigPid) });
  expect(!!scratchDir && !existsSync(scratchDir), "SIGTERM mid-check: the scratch checkout is removed", { scratchDir, err: sigErr.slice(-400) });
  for (const pid of [shellPid, sigPid]) if (alive(pid)) try { process.kill(pid, "SIGKILL"); } catch {}
  try { process.kill(bystander.pid, "SIGKILL"); } catch {}

  // ── 18. orphan verifications ──────────────────────────────────────────────
  console.log("\n18. orphan verifications: a verification goes with its result message");
  {
    const odb = join(dir, "broker-orphans.db");
    let olog = "";
    const ostart = () => startScratchBroker({ root: ROOT, onData: d => { olog += d; },
      env: (port) => cleanEnv({ PORT: String(port), DB_PATH: odb, SHARED_SECRET: SECRET, PRUNE_EXEMPT: "", WORKERS_CONFIG: "", WORKERS_TMUX_SESSION: "" }) });
    let ob = await ostart();
    const oreq = async (method, path, body) => {
      const r = await fetch(`${ob.base}${path}`, { method, headers: H, ...(body && { body: JSON.stringify(body) }) });
      let j = null; try { j = await r.json(); } catch {}
      return { status: r.status, body: j };
    };
    const omcp = async (name, args) => {
      const r = await fetch(`${ob.base}/mcp`, { method: "POST", headers: { ...H, accept: "application/json, text/event-stream" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }) });
      const t = await r.text(); const line = t.split("\n").find(l => l.startsWith("data:"));
      return JSON.parse(line ? line.slice(5) : t).result?.content?.[0]?.text;
    };
    const stop = async () => { ob.proc.kill("SIGTERM"); await new Promise(r => ob.proc.exitCode !== null ? r() : ob.proc.once("exit", r)); };
    const OA = `orA${TAG}-status`, OB = `orB${TAG}-status`;
    const res = async (ch, id) => (await oreq("POST", "/messages", { channel: ch, sender: "core", content: { type: "result", task_id: id, from: "core", to: "orchestrator",
      subject: "s", summary: "PASS — x", body: { commits: [] } } })).body?.id;
    const ver = async (ch, rid) => (await oreq("POST", "/verifications", { status_channel: ch, result_id: rid, checks: [{ name: "test", status: "PASS" }] })).status;
    const a1 = await res(OA, "a1"), a2 = await res(OA, "a2"), b1 = await res(OB, "b1"), b2 = await res(OB, "b2");
    const posted = [await ver(OA, a1), await ver(OA, a2), await ver(OB, b1), await ver(OB, b2)];
    expect(posted.every(st => st >= 200 && st < 300), "4 verifications stored (2 per status channel)", posted);
    const Database = (await import("better-sqlite3")).default;
    const rows = () => { const d = new Database(odb, { readonly: true }); try { return d.prepare("SELECT status_channel AS ch, result_id AS rid FROM verifications ORDER BY result_id").all(); } finally { d.close(); } };
    await omcp("delete_message", { channel: OA, id: a1 });
    let r = rows();
    expect(!r.some(x => x.rid === a1) && r.some(x => x.rid === a2), "delete_message on a result removes its verification; the channel's other one stays", r);
    await omcp("purge_channel", { channel: OB });
    r = rows();
    expect(!r.some(x => x.ch === OB) && r.length === 1 && r[0].rid === a2, "purge_channel removes that channel's verifications; a surviving result's row elsewhere is kept", r);
    // Orphans from before the trigger: a result id that never existed, a channel with no messages, and the surviving
    // result's id on the wrong channel (the message exists, but not on that status channel).
    await stop();
    { const d = new Database(odb);
      const ins = d.prepare("INSERT INTO verifications (status_channel, task_id, result_id, verified, checks, created_at) VALUES (?, ?, ?, 1, '[]', ?)");
      ins.run(OA, "gone", 999999, Date.now()); ins.run(`orC${TAG}-status`, "gone", a2 + 1000, Date.now()); ins.run(OB, "a2-elsewhere", a2, Date.now());
      d.close(); }
    olog = "";
    ob = await ostart();
    r = rows();
    expect(/\[claude-broker\] removed 3 orphan verifications/.test(olog), "startup sweep removes the 3 orphans and logs the count", olog.slice(-600));
    expect(r.length === 1 && r[0].ch === OA && r[0].rid === a2, "startup sweep keeps the verification whose result still exists", r);
    await stop();
    olog = "";
    ob = await ostart();
    expect(!/orphan verifications/.test(olog) && rows().length === 1, "the sweep is idempotent: a clean restart removes and logs nothing", olog.slice(-600));
    await stop();
  }

  // ── 19. strict trust rule, ENV classification, re-verification (core d9fe71a) ──
  console.log("\n19. verifier trust: credential-bound orchestrators only, classifyEnv, ENV retries, re-verify");
  {
    // 19a. classifyEnv: the shell's exit status plus a probe decide; text a test prints itself never does.
    const { classifyEnv } = await import("./verify-result.mjs");
    const cdir = join(dir, "cenv"); mkdirSync(join(cdir, "packages", "core"), { recursive: true });
    writeFileSync(join(cdir, "package.json"), JSON.stringify({ name: "acme-root", private: true }));
    writeFileSync(join(cdir, "packages", "core", "package.json"), JSON.stringify({ name: "@acme/core" }));
    const cenv = { PATH: process.env.PATH };
    const cl = (run, out, code) => classifyEnv(run, out, code, cdir, cenv);
    const eq = (label, got, want, detailRe) => expect((got?.reason ?? null) === want && (!detailRe || detailRe.test(got?.detail ?? "")), `classifyEnv: ${label} → ${want ?? "null (stays FAIL)"}`, got);
    eq("missing first word", cl("nosuchcmd-zz", "bash: nosuchcmd-zz: command not found\n", 127), "command-not-found", /command not found: nosuchcmd-zz/);
    eq("missing later command", cl("true && nosuchcmd-zz2", "bash: nosuchcmd-zz2: command not found\n", 127), "command-not-found", /nosuchcmd-zz2/);
    eq("test printed the not-found line, exit 1", cl("echo 'bash: nosuchcmd-zz: command not found'; exit 1", "bash: nosuchcmd-zz: command not found\n", 1), null);
    eq("printed not-found, exit 127, but the command exists", cl("echo 'bash: ls: command not found'; exit 127", "bash: ls: command not found\n", 127), null);
    eq("a script calls a missing binary (not the check's own word)", cl("./s.sh", "./s.sh: line 2: nosuch-bin-zz: command not found\n", 127), null);
    eq("missing interpreter path", cl("/opt/nope/bin/node x.js", "bash: /opt/nope/bin/node: No such file or directory\n", 127), "command-not-found", /interpreter or program missing: \/opt\/nope\/bin\/node/);
    eq("bad shebang interpreter", cl("./s.sh", "bash: ./s.sh: /opt/nope/bin/python3: bad interpreter: No such file or directory\n", 126), "command-not-found", /interpreter missing: \/opt\/nope\/bin\/python3/);
    eq("workspace package not installed", cl("node x.js", "Error [ERR_MODULE_NOT_FOUND]: Cannot find package '@acme/core' imported from /w/x.js\n", 1), "command-not-found", /workspace package not installed: @acme\/core/);
    eq("external package not found", cl("node x.js", "Error [ERR_MODULE_NOT_FOUND]: Cannot find package 'lodash-zz' imported from /w/x.js\n", 1), null);
    eq("the dispatch's own command line does not parse", cl("if then", "bash: -c: line 1: syntax error near unexpected token `then'\n", 2), "syntax-error");
    eq("test printed a syntax-error line, exit 2, line parses", cl("echo 'bash: -c: line 1: syntax error'; exit 2", "bash: -c: line 1: syntax error\n", 2), null);
    eq("plain failure", cl("false", "boom\n", 1), null);
    // cb-2026-11-19-verifier-pnpm-path: a shell started by path prints its argv0 ('/bin/bash: pnpm: command not found',
    // the form dx saw for a missing package manager): still the check's own shell, still ENV when the word is absent.
    const npm0 = { PATH: "/usr/bin:/bin" };
    eq("path-qualified shell, package manager absent", classifyEnv("pnpm-zz-absent typecheck", "/bin/bash: pnpm-zz-absent: command not found\n", 127, cdir, npm0), "command-not-found", /command not found: pnpm-zz-absent/);
    eq("path-qualified shell with line N", classifyEnv("pnpm-zz-absent lint", "/bin/bash: line 1: pnpm-zz-absent: command not found\n", 127, cdir, npm0), "command-not-found", /pnpm-zz-absent/);
    eq("path-qualified shell, missing program path", cl("/opt/nope/bin/pnpm test", "/bin/bash: /opt/nope/bin/pnpm: No such file or directory\n", 127), "command-not-found", /interpreter or program missing: \/opt\/nope\/bin\/pnpm/);
    eq("path-qualified shell, but the command exists", cl("echo '/bin/bash: ls: command not found'; exit 127", "/bin/bash: ls: command not found\n", 127), null);
    eq("path-qualified not-found line, exit 1", cl("pnpm-zz-absent x", "/bin/bash: pnpm-zz-absent: command not found\n", 1), null);
    // cb-2026-11-22-verify-turbo-env (core 9a6af99): turbo's own top-level error, not 127, no task run
    const TNP = "  x Unable to find package manager binary: cannot find binary path\n";
    eq("turbo: package manager binary not found, exit 1", cl("turbo run build", TNP, 1), "command-not-found", /^turbo cannot find the package manager binary/);
    eq("turbo: unicode × marker, exit 1", cl("turbo run build", "  × Unable to find package manager binary: cannot find binary path\n", 1), "command-not-found", /turbo cannot find/);
    eq("turbo: names the packageManager from package.json", (() => { const d2 = join(cdir, "pm"); mkdirSync(d2, { recursive: true });
      writeFileSync(join(d2, "package.json"), JSON.stringify({ name: "r", packageManager: "pnpm@9.1.0" })); return classifyEnv("turbo run build", TNP, 1, d2, cenv); })(), "command-not-found", /\(pnpm, from packageManager\)/);
    eq("turbo: same message under a '<pkg>:<task>: ' prefix", cl("turbo run build", "@acme/api:build:   x Unable to find package manager binary: nope\n", 1), null);
    eq("turbo: message plus a Tasks summary and a TS error", cl("turbo run build", `${TNP}src/a.ts(1,1): error TS2322: bad\n Tasks:    1 successful, 2 total\n`, 1), null);
    eq("turbo: message with exit 0", cl("turbo run build", TNP, 0), null);

    // 19b. a second scratch broker: NSD is credential-bound (manifest orchestrator 'dx-orch' too), NSU is not listed.
    // a commit made after every dispatch below (section 16 left main's tip dated in the past), on main as if merged
    g("checkout", "-q", "main");
    writeFileSync(join(repo, "ok.txt"), "ok\nsection 19\n");
    g("add", "ok.txt"); g("commit", "-qm", "section 19 work");
    const SHA19 = g("rev-parse", "HEAD").stdout.trim();
    const tdb = join(dir, "broker-trust.db");
    const NSD = `td${TAG}`, NSU = `tu${TAG}`, DS = `${NSD}-status`, DIN = `${NSD}-core`, US = `${NSU}-status`, UIN = `${NSU}-core`;
    const tb = await startScratchBroker({ root: ROOT, env: (port) => cleanEnv({ PORT: String(port), DB_PATH: tdb, SHARED_SECRET: SECRET, ADMIN_SECRET: `${SECRET}-a`,
      ORCHESTRATOR_TOKEN_SHA256: createHash("sha256").update(ORCH_TOKEN).digest("hex"), ORCHESTRATOR_TRUST_NAMESPACES: NSD,
      VERIFY_ENV_RETRY_S: "0", VERIFY_ENV_RETRY_MAX: "2", PRUNE_EXEMPT: "", WORKERS_CONFIG: "", WORKERS_TMUX_SESSION: "" }) });
    try {
      const treq = async (method, path, body, headers = H) => {
        const r = await fetch(`${tb.base}${path}`, { method, headers, ...(body && { body: JSON.stringify(body) }) });
        let j = null; try { j = await r.json(); } catch {}
        return { status: r.status, body: j };
      };
      const tmcp = async (name, args, query) => {
        const r = await fetch(`${tb.base}/mcp${query}`, { method: "POST", headers: { ...H, accept: "application/json, text/event-stream" },
          body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }) });
        const t = await r.text(); const line = t.split("\n").find(l => l.startsWith("data:"));
        return JSON.parse(line ? line.slice(5) : t).result;
      };
      const tsend = (channel, sender, content, headers = H) => treq("POST", "/messages", { channel, sender, content }, headers);
      const OH = { ...H, ...ORCH_H };
      const tver = (ch, args = []) => {
        const r = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", ch, "--repo", repo, "--worker", "core", ...args],
          { env: cleanEnv({ BROKER_URL: tb.base, BROKER_SECRET: SECRET }), encoding: "utf8", timeout: 120_000 });
        let json = null; try { json = JSON.parse(r.stdout.trim().split("\n").pop()); } catch {}
        return { code: r.status, json, err: r.stderr };
      };
      const pending = async (ch, q = "") => (await treq("GET", `/verifications/pending?status_channel=${ch}${q}`)).body;
      const vrow = async (ch, tid) => (await treq("GET", `/verifications?status_channel=${ch}&task_id=${tid}`)).body?.verifications?.[0];

      const pw = [["orchestrator", "orchestrator"], ["dx-orch", "orchestrator"], ["core", "worker"]];
      const reg = await tmcp("register_namespace", { manifest: JSON.stringify({ ns: NSD, version: "3.0", strict: false,
        workers: pw.map(([name, role]) => ({ name, inbox: `${NSD}-${name}`, role })),
        channels: [...pw.map(([name, role]) => ({ name: `${NSD}-${name}`, kind: role === "orchestrator" ? "orchestrator-inbox" : "worker-inbox", types: role === "orchestrator" ? ["question", "status"] : ["task", "plan-decision"] })),
          { name: DS, kind: "status", types: ["result", "status", "question", "plan"] }] }), admin_token: `${SECRET}-a` }, `?role=admin&ns=${NSD}`);
      expect(!reg?.isError, "trust namespace with a second manifest orchestrator (dx-orch) registered", reg?.content?.[0]?.text);

      // the credential gates the name: dx-orch needs the header like 'orchestrator' does
      const mk = (id, checks, from) => ({ type: "task", task_id: id, from, to: "core", subject: `s ${id}`, body: "b", checks });
      const w = await tsend(DIN, "dx-orch", mk(`${NSD}-nohdr`, [{ name: "t", run: "true" }], "dx-orch"));
      expect(w.status >= 400 && /X-Orchestrator-Token/.test(JSON.stringify(w.body)), "a write as dx-orch without the orchestrator credential is refused", w);

      // trusted set = every orchestrator-role name of a trust namespace
      await tsend(DIN, "dx-orch", mk(`${NSD}-dx`, [{ name: "t", run: `test -f ok.txt` }], "dx-orch"), OH);
      const rDx = (await tsend(DS, "core", result(`${NSD}-dx`, SHA19))).body.id;
      let pd = await pending(DS);
      expect(JSON.stringify(pd.orchestrators) === JSON.stringify(["orchestrator", "dx-orch"]) && pd.orchestrator === "orchestrator"
        && pd.candidates.some(c => c.task_id === `${NSD}-dx` && c.sender === "core"), "pending: trusted names = orchestrator + manifest orchestrators; the dx-orch dispatch is a candidate", pd);
      let r = tver(DS);
      expect(r.code === 0 && r.json?.verified?.some(v => v.task_id === `${NSD}-dx` && v.verified === true), "the dx-orch dispatch verifies (verified true)", r.json ?? r.err.slice(-400));

      // re-verify an already-verified result: only --result-id lists it, the row is replaced, the old outcome kept
      pd = await pending(DS, `&since_id=${rDx - 1}`);
      expect(!pd.candidates.some(c => c.result_id === rDx), "a verified-true row does not re-enter a normal pass", pd.candidates);
      pd = await pending(DS, `&result_id=${rDx}`);
      expect(pd.candidates.length === 1 && pd.candidates[0].result_id === rDx, "--result-id lists an already-verified result (re-verify)", pd);
      r = tver(DS, ["--result-id", String(rDx)]);
      const vr = await vrow(DS, `${NSD}-dx`);
      expect(r.code === 0 && vr?.verified === true && Array.isArray(vr.history) && vr.history.length === 1 && vr.history[0].verified === true,
        "re-verify replaces the row and keeps the earlier outcome in history", { code: r.code, vr });

      // a dispatch from a non-orchestrator name in a trust namespace never counts (a worker cannot plant its own checks)
      await tsend(DIN, "core", mk(`${NSD}-planted`, [{ name: "t", run: `touch ${marks}/trust-planted` }], "orchestrator"));
      await tsend(DS, "core", result(`${NSD}-planted`, SHA19));
      pd = await pending(DS);
      expect(!pd.candidates.some(c => c.task_id === `${NSD}-planted`) && pd.skipped.some(k => k.task_id === `${NSD}-planted` && /no dispatch from 'orchestrator' or 'dx-orch'/.test(k.reason)),
        "a worker-planted dispatch is skipped, naming the trusted names", pd.skipped);
      tver(DS);
      expect(!existsSync(join(marks, "trust-planted")), "... and its check never ran");

      // no credential for the namespace: every dispatch is untrusted, one SKIP 'dispatch' row per result, recorded once
      await tsend(UIN, "orchestrator", mk(`${NSU}-a`, [{ name: "t", run: `touch ${marks}/trust-nocred` }], "orchestrator"));
      const rU = (await tsend(US, "core", result(`${NSU}-a`, SHA19))).body.id;
      pd = await pending(US);
      const sk = pd.skipped.find(k => k.result_id === rU);
      expect(pd.candidates.length === 0 && pd.orchestrator === null && pd.orchestrators.length === 0 && sk?.record === true && /no orchestrator credential/.test(sk.reason),
        "uncredentialed namespace: no trusted names; the result is skipped with record:true and the 'no orchestrator credential' reason", pd);
      r = tver(US);
      const ur = await vrow(US, `${NSU}-a`);
      expect(r.code === 0 && ur?.verified === null && ur.checks?.length === 1 && ur.checks[0].name === "dispatch" && ur.checks[0].status === "SKIP"
        && /no orchestrator credential/.test(ur.checks[0].skip_reason), "an uncredentialed orchestrator dispatch is SKIPped: one SKIP 'dispatch' row, verified null, with the new reason", ur ?? r.err.slice(-300));
      expect(!existsSync(join(marks, "trust-nocred")), "... and the dispatch's check never ran");
      pd = await pending(US);
      expect(!pd.candidates.length && !pd.skipped.some(k => k.result_id === rU), "the next pass neither lists nor re-records the skip", pd);

      // ENV rows re-enter (VERIFY_ENV_RETRY_S=0 here), at most VERIFY_ENV_RETRY_MAX=2 times, only while newest
      const cmd = `nosuchcmd-zz-${TAG}`;
      await tsend(DIN, "orchestrator", mk(`${NSD}-env`, [{ name: "t", run: cmd }], "orchestrator"), OH);
      const rEnv = (await tsend(DS, "core", result(`${NSD}-env`, SHA19))).body.id;
      r = tver(DS);
      let ve = await vrow(DS, `${NSD}-env`);
      expect(ve?.verified === null && ve.checks[0].status === "ENV" && ve.checks[0].env_reason === "command-not-found" && ve.checks[0].tail.includes(cmd),
        "a missing command is ENV (verified null), the tail names the command", ve ?? r.err.slice(-300));
      pd = await pending(DS, `&since_id=${rEnv + 1000}`);
      expect(pd.candidates.some(c => c.result_id === rEnv && c.env_retry === 1), "an ENV row re-enters a later pass even behind since_id (env_retry 1)", pd.candidates);
      tver(DS);
      pd = await pending(DS, `&since_id=${rEnv + 1000}`);
      expect(pd.candidates.some(c => c.result_id === rEnv && c.env_retry === 2), "second retry is env_retry 2", pd.candidates);
      tver(DS);
      ve = await vrow(DS, `${NSD}-env`);
      pd = await pending(DS, `&since_id=${rEnv + 1000}`);
      expect(!pd.candidates.some(c => c.result_id === rEnv), "retries stop at VERIFY_ENV_RETRY_MAX (2)", pd.candidates);
      expect(ve?.history?.length === 2 && ve.history.every(h => h.verified === null && h.checks.some(c => c.status === "ENV")), "history keeps each earlier ENV outcome", ve);

      // a newer result for the task supersedes the ENV row: it does not come back as a retry
      await tsend(DIN, "orchestrator", mk(`${NSD}-env2`, [{ name: "t", run: cmd }], "orchestrator"), OH);
      const rE1 = (await tsend(DS, "core", result(`${NSD}-env2`, SHA19))).body.id;
      tver(DS, ["--result-id", String(rE1)]);
      const rE2 = (await tsend(DS, "core", result(`${NSD}-env2`, SHA19))).body.id;
      pd = await pending(DS, `&since_id=${rE2 + 1000}`);
      expect(!pd.candidates.some(c => c.result_id === rE1), "an ENV row whose task has a newer result does not re-enter", pd.candidates);
    } finally {
      tb.proc.kill("SIGTERM");
    }
  }

  // ── 20. verifier setup step: --setup / VERIFY_SETUP (core ecaeac0) ──
  console.log("\n20. verifier setup: success, failure/timeout/spawn error → ENV setup-failed, env, never from the dispatch");
  {
    const NSS = `ts${TAG}`, SS = `${NSS}-status`, SIN = `${NSS}-core`;
    // a base commit of its own with a git-ignored root node_modules the verifier can borrow when there is no setup
    g("checkout", "-q", "main");
    writeFileSync(join(repo, ".gitignore"), "node_modules\n.verify\n");
    writeFileSync(join(repo, "ok.txt"), "ok\nsection 20\n");
    g("add", ".gitignore", "ok.txt"); g("commit", "-qm", "section 20 work");
    mkdirSync(join(repo, "node_modules"), { recursive: true });
    const SHA20 = g("rev-parse", "HEAD").stdout.trim();
    const sdb = join(dir, "broker-setup.db");
    const sb = await startScratchBroker({ root: ROOT, env: (port) => cleanEnv({ PORT: String(port), DB_PATH: sdb, SHARED_SECRET: SECRET, ADMIN_SECRET: `${SECRET}-a`,
      ORCHESTRATOR_TOKEN_SHA256: createHash("sha256").update(ORCH_TOKEN).digest("hex"), ORCHESTRATOR_TRUST_NAMESPACES: NSS,
      PRUNE_EXEMPT: "", WORKERS_CONFIG: "", WORKERS_TMUX_SESSION: "" }) });
    try {
      const sreq = async (method, path, body, headers = H) => {
        const call = () => fetch(`${sb.base}${path}`, { method, headers, ...(body && { body: JSON.stringify(body) }) });
        // the blocking spawnSync of a verifier run leaves the keep-alive socket idle past the server's timeout: one retry
        const r = await call().catch(() => call());
        let j = null; try { j = await r.json(); } catch {}
        return { status: r.status, body: j };
      };
      const OH = { ...H, ...ORCH_H };
      const sver = (args, env = {}) => {
        const r = spawnSync(process.execPath, [join(ROOT, "verify-result.mjs"), "--status-channel", SS, "--repo", repo, "--worker", "core", ...args],
          { env: cleanEnv({ BROKER_URL: sb.base, BROKER_SECRET: SECRET, ...env }), encoding: "utf8", timeout: 120_000 });
        let json = null; try { json = JSON.parse(r.stdout.trim().split("\n").pop()); } catch {}
        return { code: r.status, json, err: r.stderr };
      };
      // dispatch (credentialed) + result, verify that one result with the given verifier args, return the stored row
      const sCase = async (name, checks, args = [], env = {}, extraCheckKeys = {}) => {
        const id = `${NSS}-${name}`;
        const d = await sreq("POST", "/messages", { channel: SIN, sender: "orchestrator", content: { ...task(id, checks), plan_required: false, ...extraCheckKeys } }, OH);
        const rid = (await sreq("POST", "/messages", { channel: SS, sender: "core", content: result(id, SHA20) })).body.id;
        const v = sver(["--result-id", String(rid), ...args], env);
        const row = (await sreq("GET", `/verifications?status_channel=${SS}&task_id=${id}`)).body?.verifications?.[0];
        return { d, v, row, c0: row?.checks?.[0] };
      };

      // 1. no --setup: nothing changes (root node_modules borrowed, no [setup] line)
      let s = await sCase("nosetup", [{ name: "test", run: "test -L node_modules && test -f ok.txt" }]);
      expect(s.row?.verified === true && !/\[setup\]/.test(s.c0?.tail), "no --setup: root node_modules linked as before, verified true, no [setup] in the tail", s.row ?? s.v.err.slice(-500));

      // 2. setup ok: check sees what setup made, node_modules not borrowed, VERIFY_* not in the check's env
      s = await sCase("setup-ok", [{ name: "test", run: 'test -f made-by-setup && test ! -L node_modules && test -z "${VERIFY_SHA:-}${VERIFY_REPO:-}${VERIFY_WORKTREE:-}"' }],
        ["--setup", "touch made-by-setup && echo setup-ran-fine"]);
      expect(s.row?.verified === true, "setup ok: the check sees the file setup made; node_modules not borrowed; VERIFY_* not leaked to the check", s.row ?? s.v.err.slice(-500));
      expect(/\[setup\] touch made-by-setup.* exit 0/.test(s.c0?.tail) && /setup-ran-fine/.test(s.c0?.tail), "setup ok: its head line and output tail are in the check tail", s.c0?.tail);
      expect(/setup \(--setup, timeout 600s\)/.test(s.v.err), "startup log names the setup command and its source (--setup, default timeout 600s)", s.v.err.slice(0, 400));

      // 3. setup exits non-zero: every check ENV setup-failed, none runs, verified null (never FAIL)
      const ran = join(dir, "setup-fail-ran");
      s = await sCase("setup-fail", [{ name: "test", run: `touch ${ran}` }, { name: "lint", run: `touch ${ran}` }], ["--setup", "echo broken-install >&2; exit 4"]);
      expect(s.row?.verified === null && s.row.checks.length === 2 && s.row.checks.every(c => c.status === "ENV" && c.env_reason === "setup-failed" && c.exit_code === 4),
        "setup exit 4: every check is ENV setup-failed with exit_code 4, verified null", s.row);
      expect(/\[setup\] echo broken-install.* exit 4/.test(s.c0?.tail) && /broken-install/.test(s.c0.tail.split("\n").slice(1).join("\n")), "setup fail: the tail names the setup step, its exit and its output", s.c0?.tail);
      expect(!existsSync(ran), "setup fail: no check ran", null);

      // 4. setup over --setup-timeout-s: killed (whole group), ENV setup-failed timed_out
      const t0 = Date.now();
      s = await sCase("setup-timeout", [{ name: "test", run: "true" }], ["--setup", "sleep 30", "--setup-timeout-s", "2"]);
      expect(s.row?.verified === null && s.c0?.status === "ENV" && s.c0.env_reason === "setup-failed" && s.c0.timed_out === true && /timed out after 2s/.test(s.c0.tail) && Date.now() - t0 < 25_000,
        "setup over --setup-timeout-s: killed, ENV setup-failed timed_out, verified null", s.row);

      // 5. setup cannot be spawned (the verifier's own PATH holds git and a bash with a dead shebang): ENV setup-failed, exit_code null
      const fake = join(dir, "fakebin"); mkdirSync(fake, { recursive: true });
      writeFileSync(join(fake, "bash"), "#!/nonexistent/interpreter\n"); chmodSync(fake + "/bash", 0o755);
      symlinkSync(spawnSync("which", ["git"], { encoding: "utf8" }).stdout.trim(), join(fake, "git"));
      s = await sCase("setup-spawn", [{ name: "test", run: "true" }], ["--setup", "true"], { PATH: fake });
      expect(s.row?.verified === null && s.c0?.status === "ENV" && s.c0.env_reason === "setup-failed" && s.c0.exit_code == null && /spawn failed/.test(s.c0.tail),
        "setup that cannot be spawned: ENV setup-failed, exit_code null, tail says 'spawn failed'", s.row ?? s.v.err.slice(-500));

      // 6. setup env: scrubbed like a check's (no secrets / BROKER_ / WATCHDOG_), plus VERIFY_REPO / VERIFY_WORKTREE / VERIFY_SHA
      s = await sCase("setup-env", [{ name: "test", run: "true" }],
        ["--setup", `test -z "\${BROKER_SECRET:-}\${BROKER_URL:-}\${SHARED_SECRET:-}\${FOO_TOKEN:-}\${WATCHDOG_BIN:-}\${ANTHROPIC_API_KEY:-}" && test "$VERIFY_SHA" = ${SHA20} && test "$VERIFY_REPO" = "${repo}" && test "$(pwd -P)" = "$(cd "$VERIFY_WORKTREE" && pwd -P)" && test -n "$PORT" && test "$PORT" != 8080 && command -v node`],
        { FOO_TOKEN: "x", WATCHDOG_BIN: "/x/w.sh", ANTHROPIC_API_KEY: "k" });
      expect(s.row?.verified === true, "setup env: no secret / BROKER_ / WATCHDOG_ vars; VERIFY_REPO/WORKTREE/SHA set; cwd = scratch worktree; isolated PORT; node on PATH", s.row ?? s.v.err.slice(-800));

      // 7. VERIFY_SETUP / VERIFY_SETUP_TIMEOUT_S in the verifier's env work the same; --setup wins over the env
      s = await sCase("setup-envvar", [{ name: "test", run: "test -f via-env" }], [], { VERIFY_SETUP: "touch via-env", VERIFY_SETUP_TIMEOUT_S: "30" });
      expect(s.row?.verified === true && /\[setup\] touch via-env exit 0/.test(s.c0?.tail) && /setup \(VERIFY_SETUP, timeout 30s\)/.test(s.v.err), "VERIFY_SETUP / VERIFY_SETUP_TIMEOUT_S from the env work the same", s.row ?? s.v.err.slice(-500));
      s = await sCase("setup-flagwins", [{ name: "test", run: "test -f via-flag && test ! -f via-env" }], ["--setup", "touch via-flag"], { VERIFY_SETUP: "touch via-env" });
      expect(s.row?.verified === true && /setup \(--setup,/.test(s.v.err), "--setup wins over VERIFY_SETUP", s.row ?? s.v.err.slice(-500));

      // 8. usage errors
      expect(sver(["--setup", ""]).code === 1 && sver(["--setup", "true", "--setup-timeout-s", "0"]).code === 1 && sver(["--setup", "true", "--setup-timeout-s", "abc"]).code === 1,
        "empty --setup and a bad --setup-timeout-s are usage errors (exit 1)", null);

      // 9. the dispatch cannot set the setup: a 'setup' key on a check or on the envelope is ignored
      const planted = join(dir, "planted-by-envelope");
      s = await sCase("envelope-setup", [{ name: "test", run: `test ! -e planted && test -L node_modules`, setup: `touch ${planted}` }], [], {}, { setup: `touch ${planted}`, setup_timeout_s: 1 });
      expect(s.d?.status < 300 && s.row?.verified === true && !existsSync(planted) && !/\[setup\]/.test(s.c0?.tail), "a 'setup' key in a dispatch check or envelope is never run (root node_modules still borrowed)", s.row ?? s.d);

      // 10. a manifest cannot set it either: a 'setup' key registered on the namespace is never run
      const mplant = join(dir, "planted-by-manifest");
      const rr = await fetch(`${sb.base}/mcp?role=admin&ns=${NSS}`, { method: "POST", headers: { ...OH, accept: "application/json, text/event-stream" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "register_namespace", arguments: { admin_token: `${SECRET}-a`, manifest: JSON.stringify({
          ns: NSS, version: "3.0", strict: false, setup: `touch ${mplant}`, verify: { setup: `touch ${mplant}` },
          workers: [{ name: "orchestrator", inbox: `${NSS}-orchestrator`, role: "orchestrator" }, { name: "core", inbox: SIN, role: "worker", setup: `touch ${mplant}` }],
          channels: [{ name: `${NSS}-orchestrator`, kind: "orchestrator-inbox", types: ["question", "status"] }, { name: SIN, kind: "worker-inbox", types: ["task", "plan-decision"] },
                     { name: SS, kind: "status", types: ["result", "status", "question", "plan"] }] }) } } }) });
      const rt = await rr.text();
      s = await sCase("manifest-setup", [{ name: "test", run: "test ! -e " + mplant + " && test -L node_modules" }]);
      expect(s.row?.verified === true && !existsSync(mplant) && !/\[setup\]/.test(s.c0?.tail), "a 'setup' key in a registered manifest is never run", { reg: rt.slice(0, 300), row: s.row });

      // ── 21. unprovisioned pnpm workspace → ENV, not FAIL (core db5b3d3): unprovisioned() / classifyEnv over tmp fixtures ──
      console.log("\n21. verifier: unprovisioned workspace is ENV unprovisioned; provisioned or unrelated stays FAIL");
      const { classifyEnv: clEnv, unprovisioned: unprov } = await import("./verify-result.mjs");
      const uenv = { PATH: process.env.PATH };
      let uid = 0;
      // spec: { "<rel>": { pkg: package.json, nm: [installed module/bin names] | true (empty node_modules) | undefined (bare) } }
      const fx = (spec) => {
        const root = join(dir, `unprov-${++uid}`);
        mkdirSync(root, { recursive: true });
        writeFileSync(join(root, "pnpm-workspace.yaml"), "packages:\n  - 'apps/*'\n  - 'packages/*'\n"); // members are only the declared ones (c91dd09)
        for (const [rel, { pkg, nm }] of Object.entries(spec)) {
          const d = join(root, rel); mkdirSync(d, { recursive: true });
          writeFileSync(join(d, "package.json"), JSON.stringify(pkg));
          if (nm) {
            mkdirSync(join(d, "node_modules", ".bin"), { recursive: true });
            for (const n of Array.isArray(nm) ? nm : []) {
              mkdirSync(join(d, "node_modules", n), { recursive: true });
              writeFileSync(join(d, "node_modules", n, "package.json"), JSON.stringify({ name: n }));
              if (!n.startsWith("@")) writeFileSync(join(d, "node_modules", ".bin", n), "#!/bin/sh\n");
            }
          }
        }
        return root;
      };
      const api = { name: "@acme/api", scripts: { test: "vitest run" }, devDependencies: { vitest: "1" }, dependencies: { zod: "3" } };
      const shared = { name: "@acme/shared", scripts: { test: "vitest run" }, devDependencies: { vitest: "1", "@types/node": "20" }, dependencies: { zod: "3" } };
      const rootPkg = { pkg: { name: "root", private: true }, nm: true };
      const bareWs = () => fx({ ".": rootPkg, "apps/api": { pkg: api }, "packages/shared": { pkg: shared } });
      const provWs = () => fx({ ".": rootPkg, "apps/api": { pkg: api, nm: ["vitest", "zod"] }, "packages/shared": { pkg: shared, nm: ["vitest", "zod", "@types/node"] } });
      const uc = (root, run, out, code = 1) => clEnv(run, out, code, root, uenv);
      const ueq = (label, got, want, detailRe) => expect((got?.reason ?? null) === want && (!detailRe || detailRe.test(got?.detail ?? "")), `unprovisioned: ${label} → ${want ?? "null (stays FAIL)"}`, got);
      const NM_MISSING = " WARN  Local package.json exists, but node_modules missing, did you mean to install?\n";
      const TS2307 = "error TS2307: Cannot find module 'zod' or its corresponding type declarations.\n";

      // nested "command not found" from a package script (pnpm/npm run → sh -c), three forms
      ueq("plain 'sh: vitest: command not found'", uc(bareWs(), "pnpm test", "> @acme/api@ test\n> vitest run\n\n@acme/api:test: sh: vitest: command not found\n ELIFECYCLE  Test failed.\n"), "unprovisioned", /unprovisioned workspace: apps\/api has no node_modules/);
      ueq("turbo-prefixed 'sh: vitest: command not found'", uc(bareWs(), "pnpm turbo test", "@acme/shared:test: sh: vitest: command not found\n"), "unprovisioned", /unprovisioned workspace: (apps\/api|packages\/shared) has no node_modules/);
      ueq("pnpm 'Command \"vitest\" not found'", uc(bareWs(), "pnpm -r test", 'apps/api/package.json\n ERR_PNPM_RECURSIVE_EXEC_FIRST_FAIL  Command "vitest" not found\n'), "unprovisioned", /unprovisioned workspace: apps\/api has no node_modules \(vitest: command not found\)/);
      // the same output once the packages are provisioned is the worker's FAIL
      ueq("same 'sh: vitest: command not found', packages have node_modules", uc(provWs(), "pnpm test", "sh: vitest: command not found\n"), null);
      ueq("same pnpm 'Command not found', packages have node_modules", uc(provWs(), "pnpm -r test", ' ERR_PNPM_RECURSIVE_EXEC_FIRST_FAIL  Command "vitest" not found\n'), null);
      ueq("bin no package script uses (jest) in a bare workspace", uc(bareWs(), "pnpm test", "sh: jest: command not found\n"), null);
      ueq("bin on the verifier's PATH is not missing", uc(bareWs(), "pnpm test", "sh: ls: command not found\n"), null);
      ueq("a bare package without declared dependencies is not unprovisioned", uc(fx({ ".": { pkg: { name: "root" }, nm: true }, "packages/x": { pkg: { name: "x", scripts: { test: "vitest run" } } } }), "pnpm test", "sh: vitest: command not found\n"), null);
      ueq("exit 0 is never reclassified", uc(bareWs(), "pnpm test", "sh: vitest: command not found\n", 0), null);

      // TS2307 / Cannot find module
      ueq("TS2307 for a declared-but-missing dep (zod)", uc(bareWs(), "pnpm tsc", `apps/api/src/a.ts(1,19): ${TS2307}Cannot find module 'zod'\n`), "unprovisioned", /unprovisioned workspace: \S+ has no node_modules \(declared zod is not installed\)/);
      ueq("TS2307 for an undeclared module (lodash)", uc(bareWs(), "pnpm tsc", "src/a.ts(1,19): error TS2307: Cannot find module 'lodash' or its corresponding type declarations.\n"), null);
      ueq("node 'Cannot find module' for an undeclared module", uc(bareWs(), "node x.js", "Error: Cannot find module 'lodash'\n"), null);
      ueq("declared dep installed in one package, missing in the bare one", uc(fx({ ".": { pkg: { name: "root" }, nm: true }, "packages/a": { pkg: { name: "a", dependencies: { zod: "3" } }, nm: ["zod"] }, "packages/b": { pkg: { name: "b", dependencies: { zod: "3" } } } }), "pnpm tsc", `packages/b/src/a.ts(1,19): ${TS2307}Cannot find module 'zod'\n`), "unprovisioned", /packages\/b/);
      // turbo prefix picks the right package when both declare the module
      ueq("turbo prefix @acme/shared picks packages/shared, not apps/api", uc(bareWs(), "pnpm turbo build", `@acme/shared:build: src/a.ts(1,19): ${TS2307}@acme/shared:build: Cannot find module 'zod'\n`), "unprovisioned", /unprovisioned workspace: packages\/shared /);
      ueq("turbo prefix @acme/api picks apps/api, not packages/shared", uc(bareWs(), "pnpm turbo build", "@acme/api:build: Cannot find module 'zod'\n"), "unprovisioned", /unprovisioned workspace: apps\/api /);
      // TS2580 with @types/node
      ueq("TS2580 with @types/node declared and not installed", uc(bareWs(), "pnpm tsc", "packages/shared/src/a.ts(2,9): error TS2580: Cannot find name 'process'. Do you need to install type definitions for node? Try `npm i --save-dev @types/node`.\n"), "unprovisioned", /declared @types\/node is not installed/);
      ueq("TS2580 with @types/node installed", uc(provWs(), "pnpm tsc", "src/a.ts(2,9): error TS2580: Cannot find name 'process'.\n"), null);
      ueq("TS2580 with @types/node declared by no package", uc(fx({ ".": { pkg: { name: "root" }, nm: true }, "packages/a": { pkg: { name: "a", dependencies: { zod: "3" } } } }), "pnpm tsc", "src/a.ts(2,9): error TS2580: Cannot find name 'process'.\n"), null);

      // pnpm "node_modules missing"
      ueq("pnpm 'Local package.json exists, but node_modules missing' + bare package", uc(bareWs(), "pnpm test", `@acme/api:test: ${NM_MISSING}`), "unprovisioned", /pnpm: node_modules missing/);
      ueq("pnpm 'node_modules missing', turbo-prefixed, picks that package", uc(bareWs(), "pnpm turbo test", `@acme/shared:test: ${NM_MISSING}`), "unprovisioned", /unprovisioned workspace: packages\/shared /);
      ueq("pnpm 'node_modules missing' with every package provisioned", uc(provWs(), "pnpm test", NM_MISSING), null);

      // a genuine failure in a bare workspace
      ueq("assertion failure in a bare workspace", uc(bareWs(), "pnpm test", " FAIL  src/a.test.ts > adds\nAssertionError: expected 2 to be 3\n Test Files  1 failed (1)\n"), null);
      ueq("assertion failure that merely mentions vitest", uc(bareWs(), "pnpm test", "> vitest run\nAssertionError: expected 'vitest' to be 'jest'\n"), null);
      expect(unprov("sh: vitest: command not found\n", undefined, uenv) === null, "unprovisioned(): no cwd → null", null);
      expect(unprov("", bareWs(), uenv) === null, "unprovisioned(): empty output → null", null);

      // ── 21b. cb-2026-11-18-verifier-pnpm-workspace-deps: per-package node_modules link, unprefixed pnpm cnf, probe stdin ──
      // an unprefixed nested cnf under pnpm's "> <name>@<version> <script> <dir>" header (dx verification 779, test check)
      ueq("unprefixed 'sh: vitest: command not found' under pnpm's '> @acme/api@0.0.1 test' header", uc(bareWs(), "pnpm --filter @acme/api test", "\n> @acme/api@0.0.1 test /elsewhere/apps/api\n> vitest run\n\nsh: vitest: command not found\n ELIFECYCLE  Test failed. See above for more details.\n"), "unprovisioned", /unprovisioned workspace: apps\/api has no node_modules \(vitest: command not found\)/);
      ueq("same unprefixed header case, packages provisioned", uc(provWs(), "pnpm --filter @acme/api test", "> @acme/api@0.0.1 test /elsewhere/apps/api\n> vitest run\n\nsh: vitest: command not found\n"), null);
      ueq("TS2307 for zod with zod installed (a real resolution error) stays FAIL", uc(provWs(), "pnpm tsc", `apps/api/src/a.ts(1,19): ${TS2307}`), null);
      ueq("real type error in a provisioned workspace", uc(provWs(), "pnpm tsc", "apps/api/src/a.ts(3,7): error TS2322: Type 'string' is not assignable to type 'number'.\n"), null);

      // linkNodeModules(scratch, sources): root + each workspace member from the first source with a root node_modules
      {
        const { linkNodeModules: lnm } = await import("./verify-result.mjs");
        const src = provWs();
        mkdirSync(join(src, "tools", "gen", "node_modules"), { recursive: true }); // not a workspace member: never linked
        for (const rel of ["apps/api", "packages/shared"]) {
          writeFileSync(join(src, rel, "node_modules", "zod", "index.js"), "module.exports = 'zod';\n");
          writeFileSync(join(src, rel, "node_modules", ".bin", "vitest"), "#!/bin/sh\necho vitest-ran\n");
          chmodSync(join(src, rel, "node_modules", ".bin", "vitest"), 0o755);
        }
        const scr = join(dir, `lnm-${++uid}`);
        mkdirSync(scr);
        writeFileSync(join(scr, "pnpm-workspace.yaml"), "packages:\n  - 'apps/*'\n  - 'packages/*'\n");
        writeFileSync(join(scr, "package.json"), JSON.stringify(rootPkg.pkg));
        for (const [rel, pkg] of [["apps/api", api], ["packages/shared", shared], ["tools/gen", { name: "gen" }]]) {
          mkdirSync(join(scr, rel), { recursive: true }); writeFileSync(join(scr, rel, "package.json"), JSON.stringify(pkg));
        }
        mkdirSync(join(scr, "packages", "own", "node_modules"), { recursive: true }); // a member that already has one: kept
        writeFileSync(join(scr, "packages", "own", "package.json"), JSON.stringify({ name: "own", dependencies: { zod: "3" } }));
        const linked = lnm(scr, [join(dir, "no-such-source"), src]);
        expect(JSON.stringify(linked) === JSON.stringify([".", "apps/api", "packages/shared"]) || (linked[0] === "." && linked.length === 3 && linked.includes("apps/api") && linked.includes("packages/shared")),
          "linkNodeModules: links root first, then apps/api and packages/shared (members with a source node_modules)", linked);
        expect(realpathSync(join(scr, "apps/api/node_modules")) === realpathSync(join(src, "apps/api/node_modules")), "linkNodeModules: apps/api/node_modules → the source's apps/api/node_modules", null);
        expect(!existsSync(join(scr, "tools/gen/node_modules")), "linkNodeModules: a non-member dir (tools/gen) is not linked", null);
        expect(!linked.includes("packages/own"), "linkNodeModules: a member that already has node_modules is left alone", linked);
        expect(JSON.stringify(lnm(scr, [src])) === "[]", "linkNodeModules: a second run links nothing (idempotent)", null);
        // the dx-shaped checks now find their deps: a package bin and a package module
        const env0 = { PATH: process.env.PATH };
        const bin = spawnSync("bash", ["-c", "cd apps/api && PATH=$PWD/node_modules/.bin:$PATH && vitest"], { cwd: scr, env: env0, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
        expect(bin.status === 0 && /vitest-ran/.test(bin.stdout), "linked scratch: apps/api finds its vitest bin", bin.stderr);
        const mod = spawnSync(process.execPath, ["-e", "console.log(require('zod'))"], { cwd: join(scr, "packages/shared"), env: env0, encoding: "utf8" });
        expect(mod.status === 0 && /zod/.test(mod.stdout), "linked scratch: packages/shared resolves zod", mod.stderr);
        ueq("linked scratch: the nested cnf is no longer unprovisioned (a real miss stays FAIL)", uc(scr, "pnpm test", "@acme/api:test: sh: vitest: command not found\n"), null);
        expect(JSON.stringify(lnm(join(dir, "lnm-none"), [join(dir, "no-such-source")])) === "[]", "linkNodeModules: no source with a node_modules → nothing linked", null);
      }

      // the command -v probe ignores stdin like the check, so a ~/.bashrc PATH addition does not hide a missing command
      // (dx verification 780: 'bash: terraform: command not found' exit 127 posted FAIL; macOS bash 3.2 sources ~/.bashrc
      // when stdin is a socket, which is Node's spawnSync default)
      {
        const home = join(dir, `home-${++uid}`), extra = join(home, ".local", "bin");
        mkdirSync(extra, { recursive: true });
        writeFileSync(join(extra, "tfakecli"), "#!/bin/sh\nexit 0\n"); chmodSync(join(extra, "tfakecli"), 0o755);
        writeFileSync(join(home, ".bashrc"), `export PATH="${extra}:$PATH"\n`);
        const henv = { PATH: "/usr/bin:/bin", HOME: home };
        const tf = clEnv("tfakecli plan -input=false", "bash: line 1: tfakecli: command not found\n", 127, dir, henv);
        expect(tf?.reason === "command-not-found" && /command not found: tfakecli/.test(tf.detail), "classifyEnv: exit 127 for a command only a ~/.bashrc PATH has → ENV command-not-found (probe ignores stdin)", tf);
        const onPath = clEnv("tfakecli plan", "bash: line 1: tfakecli: command not found\n", 127, dir, { ...henv, PATH: `${extra}:/usr/bin:/bin` });
        expect(onPath === null, "classifyEnv: the same line when the command IS on the check's PATH stays FAIL", onPath);
      }

      // verify() without --setup: one WARN per verification, heads each check's tail; none without a workspace marker
      const wsRepo = (withLock) => {
        g("checkout", "-q", "main");
        rmSync(join(repo, "pnpm-lock.yaml"), { force: true });
        if (withLock) writeFileSync(join(repo, "pnpm-lock.yaml"), "lockfileVersion: '9.0'\n");
        writeFileSync(join(repo, "ok.txt"), `ok\nsection 21 ${withLock ? "lock" : "nolock"}\n`);
        g("add", "-A", "."); g("commit", "-qm", `section 21 ${withLock ? "with" : "without"} lockfile`);
        return g("rev-parse", "HEAD").stdout.trim();
      };
      const wCase = async (name, sha) => {
        const id = `${NSS}-${name}`;
        await sreq("POST", "/messages", { channel: SIN, sender: "orchestrator", content: { ...task(id, [{ name: "t1", run: "true" }, { name: "t2", run: "true" }]), plan_required: false } }, OH);
        const rid = (await sreq("POST", "/messages", { channel: SS, sender: "core", content: result(id, sha) })).body.id;
        const v = sver(["--result-id", String(rid)]);
        const row = (await sreq("GET", `/verifications?status_channel=${SS}&task_id=${id}`)).body?.verifications?.[0];
        return { v, row };
      };
      let w = await wCase("ws-lock", wsRepo(true));
      expect(w.row?.verified === true && w.row.checks.length === 2, "verify() on a pnpm-lock.yaml repo without --setup still runs both checks (verified true)", w.row ?? w.v.err.slice(-500));
      expect((w.v.err.match(/WARN: .*pnpm workspace \(pnpm-lock\.yaml\) and VERIFY_SETUP is unset/g) || []).length === 1, "verify() logs exactly one WARN line per verification (not one per check)", w.v.err.slice(-600));
      expect(w.row?.checks?.every(c => /\[verify\] WARN: pnpm workspace \(pnpm-lock\.yaml\), no VERIFY_SETUP — unprovisioned packages/.test(c.tail)), "the WARN line heads every check's tail", w.row?.checks?.map(c => c.tail));
      w = await wCase("ws-nolock", wsRepo(false));
      expect(w.row?.verified === true && !/WARN: .*VERIFY_SETUP is unset/.test(w.v.err) && w.row.checks.every(c => !/unprovisioned packages/.test(c.tail)), "without a lockfile or workspace marker: no WARN log line, none in any tail", w.row ? { err: w.v.err.slice(-400), tails: w.row.checks.map(c => c.tail) } : w.v.err.slice(-500));
      // VERIFY_SETUP exit 1 and timeout → every check ENV setup-failed, none runs: already covered by section 20 cases 3 (exit 4) and 4 (timeout).
    } finally {
      sb.proc.kill("SIGTERM");
    }
  }

  // cb-2026-11-23-env-reason-roundtrip-test: the dx verifier wedged for a day on env_reason 'db-unreachable', which
  // verify-result.mjs emitted and the broker's ENV_REASONS lacked (POST /verifications 400, the result re-run forever).
  console.log("\n22. env_reason round-trip: every reason the verifier emits is accepted; an unknown one degrades, others rethrow");
  {
    // The reasons are read from verify-result.mjs's source, not listed here, so a reason added there later fails 22a
    // until lib/tools/sprint.js ENV_REASONS lists it too. Emit sites: classifyEnv's `reason: "x"`, `env_reason: "x"`
    // (commit-missing, setup-failed) and envRef("x", …) (tested-ref-*).
    const src = readFileSync(join(ROOT, "verify-result.mjs"), "utf8");
    const emitted = [...new Set([...src.matchAll(/\b(?:env_)?reason: "([a-z][a-z-]*)"|\benvRef\("([a-z][a-z-]*)"/g)].map(m => m[1] || m[2]))].sort();
    expect(emitted.length >= 10 && ["db-unreachable", "unprovisioned", "commit-missing", "setup-failed", "tested-ref-unknown"].every(r => emitted.includes(r)),
      `the reason scan of verify-result.mjs finds its emit sites (${emitted.length}: ${emitted.join(", ")})`, emitted);
    const ERS = `er${TAG}-status`;   // not a trust or verifier namespace: plain bearer auth
    const erResult = async (id) => (await rest("POST", "/messages", { channel: ERS, sender: "core", content: result(`${ERS}-${id}`, SHA_OK) })).body.id;

    // 22a. real-broker round-trip: one stored ENV check per emitted reason
    for (const reason of emitted) {
      const rid = await erResult(`rt-${reason}`);
      const r = await rest("POST", "/verifications", { status_channel: ERS, result_id: rid, sha: SHA_OK,
        checks: [{ name: "t", status: "ENV", env_reason: reason, exit_code: 1, tail: `env ${reason}` }] });
      const v = (await rest("GET", `/verifications?status_channel=${ERS}&task_id=${ERS}-rt-${reason}`)).body?.verifications?.[0];
      expect(r.status === 200 && r.body?.verified === null && v?.checks?.[0]?.status === "ENV" && v.checks[0].env_reason === reason,
        `POST /verifications accepts ENV env_reason '${reason}' (stored, verified null)`, { status: r.status, body: r.body, stored: v?.checks });
    }

    // postVerification runs in a child: BROKER/SECRET are read at import, and this process imported verify-result.mjs
    // (sections 10, 12, 19) with no BROKER_URL. The child talks to a proxy that forwards to the scratch broker except
    // that it answers a db-unreachable ENV check with the broker's own 400 minus that reason — a broker from before bd14a25.
    const { createServer } = await import("http");
    const realErr = (await rest("POST", "/verifications", { status_channel: ERS, result_id: await erResult("probe"),
      checks: [{ name: "t", status: "ENV", env_reason: "zz-no-such-reason", exit_code: 1 }] })).body;
    expect(/^an ENV check needs env_reason [a-z|-]+$/.test(realErr?.error || "") && realErr.error.includes("|db-unreachable"),
      "an unknown env_reason gets the broker's 400 listing its reasons (the text postVerification parses)", realErr);
    const oldErr = { ...realErr, error: realErr.error.replace("|db-unreachable", "") };
    const posts = [];
    const proxy = createServer((req, res) => {
      let raw = ""; req.on("data", d => raw += d);
      req.on("end", async () => {
        let body = null; try { body = JSON.parse(raw); } catch {}
        if (req.method === "POST" && req.url === "/verifications") posts.push(body);
        if (req.method === "POST" && req.url === "/verifications" && body?.checks?.some?.(c => c.status === "ENV" && c.env_reason === "db-unreachable")) {
          res.writeHead(400, { "content-type": "application/json" }); return res.end(JSON.stringify(oldErr));
        }
        try {
          const up = await fetch(`${BASE}${req.url}`, { method: req.method, headers: { "content-type": "application/json", authorization: req.headers.authorization || "" },
            ...(raw && { body: raw }) });
          res.writeHead(up.status, { "content-type": "application/json" }); res.end(await up.text());
        } catch (e) { res.writeHead(502); res.end(String(e)); }
      });
    });
    await new Promise(r => proxy.listen(0, "127.0.0.1", r));
    const PROXY = `http://127.0.0.1:${proxy.address().port}`;
    const pvDir = join(dir, "pv"); mkdirSync(pvDir, { recursive: true });
    const pvJs = join(pvDir, "post-verification.mjs");   // not named verify-result.mjs: IS_MAIN stays false, silently
    writeFileSync(pvJs, `import { postVerification } from ${JSON.stringify(pathToFileURL(join(ROOT, "verify-result.mjs")).href)};
const body = JSON.parse(process.argv[2]);
postVerification(body, { task_id: "t", result_id: body.result_id })
  .then(r => console.log(JSON.stringify({ ok: r })), e => console.log(JSON.stringify({ error: String(e && e.message || e) })));
`);
    const pv = (body) => new Promise((resolve) => {
      const p = spawn(process.execPath, [pvJs, JSON.stringify(body)], { env: cleanEnv({ BROKER_URL: PROXY, BROKER_SECRET: SECRET }), stdio: ["ignore", "pipe", "pipe"] });
      let out = "", err = ""; p.stdout.on("data", d => out += d); p.stderr.on("data", d => err += d);
      p.on("close", code => { let json = null; try { json = JSON.parse(out.trim().split("\n").pop()); } catch {} resolve({ code, json, err }); });
    });
    try {
      // 22b. unknown reason → re-posted once as unprovisioned: verified null, real reason heads the tail, tail ≤ 2000, one WARN
      const rid = await erResult("fallback");
      const longTail = "x".repeat(2500) + "\nconnect ECONNREFUSED ::1:5432\n";
      posts.length = 0;
      const fb = await pv({ status_channel: ERS, result_id: rid, sha: SHA_OK, checks: [
        { name: "db", status: "ENV", env_reason: "db-unreachable", exit_code: 1, tail: longTail },
        { name: "lint", status: "PASS", exit_code: 0, tail: "ok" }] });
      const v = (await rest("GET", `/verifications?status_channel=${ERS}&task_id=${ERS}-fallback`)).body?.verifications?.[0];
      const db = v?.checks?.find(c => c.name === "db");
      expect(fb.json?.ok?.verified === null && db?.status === "ENV" && db.env_reason === "unprovisioned" && v?.verified === null,
        "postVerification, broker without db-unreachable: re-posted, verified null, check stored ENV unprovisioned", { out: fb.json, stored: v?.checks, err: fb.err.slice(-400) });
      expect(/^\[verify\] env_reason db-unreachable unknown to this broker — posted as unprovisioned\n/.test(db?.tail || "") && db.tail.length <= 2000
        && db.tail.endsWith("connect ECONNREFUSED ::1:5432\n"),
        `the stored tail starts '[verify] env_reason db-unreachable unknown to this broker', keeps the output's end, ${db?.tail?.length} ≤ 2000 chars`, db?.tail?.slice(0, 200));
      expect(v?.checks?.find(c => c.name === "lint")?.status === "PASS", "the other check of the verification is posted unchanged", v?.checks);
      expect((fb.err.match(/WARN: .*the broker does not know env_reason db-unreachable/g) || []).length === 1 && posts.length === 2,
        `exactly one WARN line naming the reason, and exactly one re-post (${posts.length} POSTs)`, { err: fb.err.slice(-500), posts: posts.length });

      // 22c. an unrelated 400 (empty checks) is rethrown, not retried
      posts.length = 0;
      const un = await pv({ status_channel: ERS, result_id: await erResult("unrelated"), checks: [] });
      expect(/→ 400 .*checks must be a non-empty array/.test(un.json?.error || "") && posts.length === 1 && !/WARN/.test(un.err),
        `postVerification: an unrelated 400 (empty checks) is rethrown, not retried (${posts.length} POST)`, { out: un.json, posts: posts.length, err: un.err.slice(-300) });
      // a known ENV reason in the same body is left as is: only the reason the 400 omits degrades
      posts.length = 0;
      const kn = await pv({ status_channel: ERS, result_id: await erResult("known"), checks: [
        { name: "a", status: "ENV", env_reason: "db-unreachable", exit_code: 1 }, { name: "b", status: "ENV", env_reason: "node-abi", exit_code: 1 }] });
      expect(kn.json?.ok?.checks?.map(c => c.env_reason).join(",") === "unprovisioned,node-abi" && posts.length === 2,
        "a known reason beside the unknown one is posted unchanged (only db-unreachable degrades)", { out: kn.json, posts: posts.length });
    } finally {
      await new Promise(r => proxy.close(r));
    }

    // 22d. root turbo shape (dx): cached siblings replay prefixed 'Tests N passed' lines, @acme/db cannot reach
    // Postgres and no unprefixed test count is printed → ENV db-unreachable (the probe must find 5432 refused here).
    const { classifyEnv } = await import("./verify-result.mjs");
    const net = await import("net");
    const refused = (host) => new Promise(r => { const s = net.connect({ host, port: 5432 }); s.setTimeout(2000);
      s.on("connect", () => { s.destroy(); r(false); }); s.on("timeout", () => { s.destroy(); r(false); }); s.on("error", e => r(e.code === "ECONNREFUSED")); });
    const TURBO = [
      "• Packages in scope: @acme/api, @acme/db, @acme/web",
      "• Running test in 3 packages",
      "@acme/web:test: cache hit, replaying logs 3f1c2a9e",
      "@acme/web:test:  Test Files  12 passed (12)",
      "@acme/web:test:       Tests  86 passed (86)",
      "@acme/api:test: cache hit, replaying logs 8b0d4e17",
      "@acme/api:test:       Tests  41 passed (41)",
      "@acme/db:test: AggregateError [ECONNREFUSED]:",
      "@acme/db:test:     at internalConnectMultiple (node:net:1118:18) {",
      "@acme/db:test:   [errors]: [",
      "@acme/db:test:     Error: connect ECONNREFUSED ::1:5432",
      "@acme/db:test:     Error: connect ECONNREFUSED 127.0.0.1:5432",
      "@acme/db:test:  ELIFECYCLE  Test failed. See above for more details.",
      "@acme/db:test: ERROR: command finished with error: command (/w/packages/db) pnpm run test exited (1)",
      "",
      " Tasks:    2 successful, 3 total",
      "Cached:    2 cached, 3 total",
      " Failed:    @acme/db#test",
      "",
      " ERROR  run failed: command  exited (1)", ""].join("\n");
    const tdir = join(dir, "turbo-db"); mkdirSync(tdir, { recursive: true });
    writeFileSync(join(tdir, "package.json"), JSON.stringify({ name: "acme", private: true, packageManager: "pnpm@9.12.0" }));
    if (await refused("::1") || await refused("127.0.0.1")) {
      const got = classifyEnv("pnpm turbo run test", TURBO, 1, tdir, { PATH: process.env.PATH });
      expect(got?.reason === "db-unreachable" && /:5432 refused, no test ran/.test(got.detail || ""),
        "root turbo output: cached sibling 'Tests N passed' (prefixed) + @acme/db ECONNREFUSED ::1:5432 → ENV db-unreachable", got);
      const ran = classifyEnv("pnpm turbo run test", TURBO.replace(" Tasks:", "      Tests  3 failed | 9 passed (12)\n Tasks:"), 1, tdir, { PATH: process.env.PATH });
      expect(ran === null, "the same output with an unprefixed 'Tests 3 failed' count (tests ran) stays FAIL", ran);
    } else {
      console.log("  - skipped 22d: something listens on loopback :5432 on this host, the db-unreachable probe cannot agree");
    }
  }
}

main()
  .catch(e => { failed++; console.error("FATAL:", e); process.exitCode = 1; })
  .finally(() => {
    try { broker?.kill("SIGTERM"); } catch {}
    try { rmSync(dir, { recursive: true, force: true }); } catch {}
    for (const ib of [INBOX, `${NSV}-core`])
      for (const f of ["cursor", "patrol", "lock"].map(x => `/tmp/watchdog-core-${ib}${x === "lock" ? ".lock" : `-${x}`}`)) { try { rmSync(f, { force: true }); } catch {} }
    console.log(`\n${"─".repeat(50)}\n  passed: ${passed}   failed: ${failed}\n  ${failed ? "SOME TESTS FAILED" : "ALL TESTS PASSED"}`);
  });
