#!/usr/bin/env node
// Harness-verified checks: re-run a task's dispatch checks[] at the commit its result names, and stamp
// the outcome on the broker (POST /verifications) — the worker's self-reported required_checks are
// never trusted, and its message is never edited.
//
//   node verify-result.mjs --status-channel cb-status --repo <git dir> [--worker core] [--since-id N]
//                          [--broker http://localhost:8080] [--timeout-s 900] [--node <path>] [--dry-run]
//                          [--result-id N] [--setup <cmd>] [--setup-timeout-s 600]
//   node verify-result.mjs --watch <ms> --status-channel cb-status --repo <git dir> [--state-dir <dir>] ...
//
// --watch <ms> (min 10000) is the standalone verifier: a long-running loop, meant for a launchd job outside
// every worker's process tree (runner/com.claude.broker.verifier.plist.example), that holds VERIFIER_TOKEN.
// Each cycle it asks GET /health whether the broker requires the verifier credential for this namespace
// (verifier_trust); if not, it idles (the watchdogs still verify). Otherwise it fetches the repo, verifies every
// pending result since its saved cursor (<state-dir>/<status>.since; first start = the channel's current max id)
// and logs one JSON line per cycle to stdout. A lock file (<state-dir>/<status>.lock) keeps two verifiers off one
// namespace. A live holder counts as a verifier only if its argv has verify-result.mjs, --watch and --status-channel
// <this channel>; then this start exits 1 and posts a type:note alert on the status channel (once a day). Any other
// live holder (a reused pid, a decoy) is taken over, with an ERROR and the same note posted after the lock is ours.
// Breaking a lock happens under <lock>.takeover (wx), so two concurrent starts never both hold it.
// --since-id seeds the cursor; --worker, --result-id and --dry-run are one-shot only.
//
// --result-id N re-verifies that one result even if it already has a verification (a false harness FAIL,
// a fixed environment): the new outcome replaces the row and the old one is kept in its history field
// (GET /verifications). Without it, verified results are never picked again. With --worker too, the result
// must be that worker's: a result posted by someone else is an error (exit 1), not a silent no-op.
//
// The broker (GET /verifications/pending) picks the candidates: the latest result per task with
// body.commits (or with no commits and a summary starting PASS: verified at the worker branch HEAD,
// origin/<branch> first, and that sha is recorded), not yet verified, whose first dispatch in a namespace inbox at or before the result
// was stored with a credential-bound orchestrator of the namespace as sender and has checks[]. That sender is the DB
// column, and it counts only in a namespace listed in the broker's ORCHESTRATOR_TRUST_NAMESPACES: there every
// orchestrator name ('orchestrator' plus each manifest worker with role orchestrator, e.g. dx-orch) needs
// X-Orchestrator-Token to write (lib/auth.js), so a worker cannot plant its own checks. Outside those namespaces nothing
// is trusted. A result skipped for lack of a trusted dispatch is stored as one SKIP check 'dispatch' (skip_reason says
// why, verified null) so it is visible in GET /verifications and the ledger. An ENV outcome re-enters the pending list
// after the broker's VERIFY_ENV_RETRY_S (default 6h, up to VERIFY_ENV_RETRY_MAX times). Only those dispatch commands run — never a
// command found in a result body. Each candidate is checked out detached in a scratch worktree under the OS temp dir
// (never the worker's live worktree), each check runs there with `bash -c` under a timeout and an
// isolated PORT / TEST_PORT / DB_PATH with the broker credentials, WATCHDOG_*, RUNNER_* (a check that
// spawns a watchdog or runner must not book rows in the fleet usage ledger) and other credentials
// (ANTHROPIC_*, CLAUDE_CODE_*, *_API_KEY, *_SECRET, *_TOKEN) removed, and the
// worktree is removed afterwards. A check passes iff it exits 0 within its timeout; pass_condition
// is prose and is recorded, not evaluated.
// A failing check whose full output (not only the tail) shows the verifier's environment, not the commit, as
// the cause is posted status ENV with env_reason (classifyEnv): node-abi (ERR_DLOPEN_FAILED on a node_modules .node file),
// syntax-error (exit 2, bash: -c: … and bash -n agrees — the dispatch's own command line does not parse), command-not-found
// (exit 127/126 from the check's own shell for a word of the check line that is really absent: a command, a program or
// interpreter path, a script's shebang interpreter; or a workspace package of the worktree that is not installed — the
// tail names which), cross-branch (a run-tests summary whose
// only non-PASS suites are MISSING and absent at main's tip too). The broker stores a run whose non-PASS checks
// are all ENV as verified null; one real FAIL makes it false.
// Branch rule: the sha must be an ancestor of the candidate's branch (the broker's, never the result body's:
// worker/<result sender>, or the dispatch's own branch), origin/<branch> or <branch>, or of main (origin/main, main:
// merged or carried commits); otherwise one FAIL "branch" check, nothing runs. A cited sha main already contained at
// dispatch (an ancestor of main's newest first-parent commit dated <= dispatched_at) is FAIL "branch" too: citing
// main's tip is not the task's work. A sha not in --repo is ENV commit-missing (a clone may not have fetched it yet),
// as is a sha whose branch is unreachable and which main does not contain, and a short sha matching several commits
// (the tail says ambiguous; the broker's env_reason list has no separate value). A candidate without branch or dispatched_at (a broker older than these rules) skips them, with a WARN.
// Plan gate: a candidate whose task needs a plan that is not approved (plan_approved: false) gets one FAIL
// "plan-gate" check without any checkout — the same rule post_result enforces (lib/tools/sprint.js planApproval).
//
// A commit that tracks node_modules/ (at any depth, any letter case) is refused with a FAIL "node_modules" before checkout.
// Checks run under one chosen node, first on their PATH: --node / VERIFY_NODE_BIN when set, else the first
// candidate that loads the worktree's better-sqlite3 (its native addon is built for one ABI, so the wrong
// node fails every check that opens a DB; the probe runs with the checks' stripped env): this process's node, ~/.nvm/versions/node/*/bin/node newest
// first, /opt/homebrew/bin/node, /usr/local/bin/node. The choice and why heads every check's tail.
//
// Provisioning: --setup <shell cmd> (or VERIFY_SETUP) runs once per verification with `bash -c` in the scratch
// worktree, after checkout and before any check, under --setup-timeout-s (VERIFY_SETUP_TIMEOUT_S, default 600), with
// the checks' scrubbed env plus VERIFY_REPO (--repo), VERIFY_WORKTREE and VERIFY_SHA; the --node / VERIFY_NODE_BIN
// node, else the verifier's own, heads its PATH. It installs the worktree's own dependencies, so root node_modules
// is then not borrowed; without it (cb) nothing changes. A non-zero exit or a timeout runs no check: each dispatch
// check is posted ENV setup-failed with the setup's tail (verified null, retried like any ENV), never a FAIL against
// the worker. A passed setup's last lines head every check's tail. Trust: the setup runs with the verifier's
// privileges, outside the guardrail hook, so it is read only from this process's argv and env, i.e. the launchd
// plist in ~/Library/LaunchAgents (outside every worktree, unwritable by worker sessions, read by launchd only at load)
// — never from a manifest (register_namespace is an MCP call), the task envelope, a result or the commit's own files.
// Install cost is the package manager's shared cache (pnpm store, pip cache); no per-key worktree cache is kept,
// so each verification's node_modules / .venv is its own and goes with the scratch worktree.
//
// Env: BROKER_URL, BROKER_SECRET (bearer for the broker; never passed to checks),
//      VERIFIER_TOKEN (sent as X-Verifier-Token: required by a broker with VERIFIER_TOKEN_SHA256 for the namespaces
//      in VERIFIER_TRUST_NAMESPACES; never passed to checks — STRIP_ENV drops *_TOKEN),
//      VERIFY_CHECK_TIMEOUT_S (default 900; a dispatch check's own timeout_s wins),
//      VERIFY_NODE_BIN (node for the checks; --node wins),
//      VERIFY_SETUP / VERIFY_SETUP_TIMEOUT_S (--setup / --setup-timeout-s win; see Provisioning).
// Exit: 0 when every candidate was stamped (pass or fail), 1 on a usage or broker error.
// stdout: one JSON line {verified: [{task_id, result_id, verified, checks}], skipped: [...]}.

import { spawn, spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, existsSync, symlinkSync, mkdirSync, readdirSync, realpathSync, readFileSync, writeFileSync, unlinkSync, statSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir, homedir } from "node:os";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const args = process.argv.slice(2);
const opt = (name, def) => { const i = args.indexOf(`--${name}`); return i >= 0 && i + 1 < args.length ? args[i + 1] : def; };
const flag = (name) => args.includes(`--${name}`);

const BROKER = (opt("broker", process.env.BROKER_URL || "http://localhost:8080")).replace(/\/mcp\/?$/, "").replace(/\/$/, "");
const SECRET = process.env.BROKER_SECRET || "";
const VERIFIER_TOKEN = process.env.VERIFIER_TOKEN || "";
const STATUS = opt("status-channel");
const WORKER = opt("worker");
const REPO = opt("repo");
const SINCE = parseInt(opt("since-id", "0"), 10);
const TIMEOUT_S = parseInt(opt("timeout-s", process.env.VERIFY_CHECK_TIMEOUT_S || "900"), 10);
const NODE_FLAG = opt("node", ""), NODE_ENV = process.env.VERIFY_NODE_BIN || "";
const DRY = flag("dry-run");
const RESULT_ID = opt("result-id", "");
const WATCH_MS = flag("watch") ? parseInt(opt("watch", ""), 10) : null;
const STATE_DIR = opt("state-dir", join(homedir(), ".claude-broker", "verifier"));
// Per-namespace provisioning (see the header): read once, from argv / the verifier's own env only.
const SETUP = opt("setup", process.env.VERIFY_SETUP || "");
const SETUP_TIMEOUT_S = parseInt(opt("setup-timeout-s", process.env.VERIFY_SETUP_TIMEOUT_S || "600"), 10);
const TAIL_LINES = 20, TAIL_CHARS = 2000, BUF_CHARS = 64 * 1024;

const log = (m) => console.error(`[verify] ${m}`);
// Imported (a test reaching failTail) rather than run: no usage check, no run, no exit hooks.
// Both sides realpath'd: under --preserve-symlinks-main import.meta.url is the symlink, not its target.
const IS_MAIN = (() => { try { return realpathSync(fileURLToPath(import.meta.url)) === realpathSync(process.argv[1]); } catch { return false; } })();
// Run by name but not detected as main would exit 0 having done nothing; say so instead.
if (!IS_MAIN && process.argv[1] && basename(process.argv[1]) === basename(fileURLToPath(import.meta.url)))
  console.error(`[verify] ${process.argv[1]} resolves to neither ${fileURLToPath(import.meta.url)} nor its target; not running (IS_MAIN false)`);
if (IS_MAIN && (!STATUS || !REPO || isNaN(SINCE) || isNaN(TIMEOUT_S) || TIMEOUT_S <= 0 || (RESULT_ID !== "" && !/^[1-9]\d*$/.test(RESULT_ID))
    || isNaN(SETUP_TIMEOUT_S) || SETUP_TIMEOUT_S <= 0 || (args.includes("--setup") && !SETUP.trim())
    || (WATCH_MS !== null && (isNaN(WATCH_MS) || WATCH_MS < 10000 || WORKER || RESULT_ID || DRY)))) {
  console.error("usage: verify-result.mjs --status-channel <ns>-status --repo <git dir> [--worker <name>] [--since-id N] [--result-id N] [--timeout-s S] [--node <path>] [--setup <cmd> [--setup-timeout-s S]] [--dry-run]\n" +
                "       verify-result.mjs --watch <ms ≥ 10000> --status-channel <ns>-status --repo <git dir> [--state-dir <dir>] [--since-id N] [--timeout-s S] [--node <path>] [--setup <cmd> [--setup-timeout-s S]]");
  process.exit(1);
}
if (IS_MAIN && SETUP) console.error(`[verify] setup (${opt("setup") !== undefined ? "--setup" : "VERIFY_SETUP"}, timeout ${SETUP_TIMEOUT_S}s): ${SETUP}`);

async function broker(method, path, body) {
  const res = await fetch(`${BROKER}${path}`, {
    method, signal: AbortSignal.timeout(15000),
    headers: { "Content-Type": "application/json", ...(SECRET && { Authorization: `Bearer ${SECRET}` }),
               ...(VERIFIER_TOKEN && { "X-Verifier-Token": VERIFIER_TOKEN }) },
    ...(body && { body: JSON.stringify(body) }),
  });
  const text = await res.text();
  if (res.status === 403 && path.startsWith("/verifications"))
    throw new Error(`${method} ${path} → 403: this namespace needs the verifier credential (VERIFIER_TOKEN ${VERIFIER_TOKEN ? "does not match" : "is unset"}) — ${text.slice(0, 200)}`);
  if (!res.ok) throw new Error(`${method} ${path} → ${res.status} ${text.slice(0, 300)}`);
  return JSON.parse(text);
}

const git = (...a) => spawnSync("git", ["-C", REPO, ...a], { encoding: "utf8" });

function freePort() {
  return new Promise((res, rej) => {
    const s = createServer();
    s.once("error", rej);
    s.listen(0, "127.0.0.1", () => { const { port } = s.address(); s.close(() => res(port)); });
  });
}

// Node for the checks: { bin, why }. Probed in the scratch worktree, so the addon tried is the one the checks load.
const NODE_PROBE = `let p; try { p = require.resolve("better-sqlite3"); } catch { process.exit(3); } new (require(p))(":memory:").close();`;
function nodeCandidates() {
  const nvm = join(process.env.NVM_DIR || join(homedir(), ".nvm"), "versions", "node");
  let vers = [];
  try { vers = readdirSync(nvm).filter(v => /^v\d+\.\d+\.\d+$/.test(v)); } catch {}
  const num = (v) => v.slice(1).split(".").map(Number);
  vers.sort((a, b) => { const x = num(a), y = num(b); return y[0] - x[0] || y[1] - x[1] || y[2] - x[2]; });
  const seen = new Set(), out = [];
  for (const c of [process.execPath, ...vers.map(v => join(nvm, v, "bin", "node")), "/opt/homebrew/bin/node", "/usr/local/bin/node"]) {
    let r; try { r = realpathSync(c); } catch { continue; }
    if (!seen.has(r)) { seen.add(r); out.push(c); }
  }
  return out;
}
function selectNode(cwd) {
  if (NODE_FLAG) return { bin: NODE_FLAG, why: "--node" };
  if (NODE_ENV) return { bin: NODE_ENV, why: "VERIFY_NODE_BIN" };
  const tried = [];
  for (const bin of nodeCandidates()) {
    // The probe loads the worktree's better-sqlite3, i.e. commit code: it gets the checks' stripped env.
    const r = spawnSync(bin, ["-e", NODE_PROBE], { cwd, env: strippedEnv(), encoding: "utf8", timeout: 15000 });
    if (r.status === 3) return { bin: process.execPath, why: "probe: no better-sqlite3 in the worktree, the verifier's own node" };
    if (r.status === 0) return { bin, why: `probe: first candidate that loads better-sqlite3${tried.length ? ` (rejected: ${tried.join(", ")})` : ""}` };
    const abi = /NODE_MODULE_VERSION (\d+)[\s\S]*?NODE_MODULE_VERSION (\d+)/.exec(r.stderr || "");
    tried.push(`${bin}${abi ? ` ABI ${abi[2]} ≠ addon ${abi[1]}` : ` exit ${r.status ?? r.signal}`}`);
  }
  return { bin: process.execPath, why: `probe: no candidate loads better-sqlite3 (${tried.join(", ")}), the verifier's own node` };
}

// Why a failed check is the environment's fault, or null: see the header. out is the whole buffered output.
// node-abi and cross-branch must not be reachable by the commit under test: node-abi needs Node's own dlopen
// failure on a node_modules .node file (not a printed NODE_MODULE_VERSION), and cross-branch needs every MISSING
// suite to be absent at main's tip too (added on another branch), so deleting a suite stays a FAIL.
const DLOPEN_ABI = /The module '[^'\n]*[\\/]node_modules[\\/][^'\n]*\.node'\s+was compiled against a different Node\.js version using\s+NODE_MODULE_VERSION \d+/;
function mainTip() {
  for (const ref of ["origin/main", "main"]) if (git("rev-parse", "--verify", "-q", `${ref}^{commit}`).status === 0) return ref;
  return null;
}
// The candidate words of the dispatch's own command line: whitespace tokens with surrounding quotes and shell
// punctuation stripped. ENV for a missing command or interpreter needs the name to be one of them.
const runWords = (run) => new Set(String(run).split(/\s+/).map(w => w.replace(/^[({'"`]+|[)}'";|&`]+$/g, "")).filter(Boolean));
// Workspace package names: every package.json "name" in the worktree (depth ≤ 3, no node_modules or dot dirs).
function workspacePackages(root) {
  const names = new Set();
  const walk = (dir, depth) => {
    try { const n = JSON.parse(readFileSync(join(dir, "package.json"), "utf8")).name; if (typeof n === "string" && n) names.add(n); } catch {}
    if (depth >= 3) return;
    let ents = []; try { ents = readdirSync(dir, { withFileTypes: true }); } catch {}
    for (const e of ents) if (e.isDirectory() && e.name !== "node_modules" && !e.name.startsWith(".")) walk(join(dir, e.name), depth + 1);
  };
  walk(root, 0);
  return names;
}
// Whether package `name` is installed in a node_modules at or above dir (inside root).
function installed(name, dir, root) {
  for (let d = dir; ; d = dirname(d)) {
    if (existsSync(join(d, "node_modules", name, "package.json"))) return true;
    if (d === root || dirname(d) === d) return false;
  }
}
const pkgName = (spec) => spec.startsWith("@") ? spec.split("/").slice(0, 2).join("/") : spec.split("/")[0];
// Shell error lines the check's own bash -c prints for its command line (a script's errors carry the script's name).
const SH_CNF = /^bash: (?:line \d+: )?(\S+): command not found$/gm;
const SH_NOENT = /^bash: (?:line \d+: )?(\S+): No such file or directory$/gm;
const SH_BADINT = /^bash: (?:line \d+: )?(\S+): (\S+): bad interpreter: No such file or directory$/gm;
const NODE_NOMOD = /\bCannot find (?:module|package) '([^'\n]+)'/g;

// Text is only a candidate; the shell's own exit status plus a probe of the verifier's environment decide, so a test
// that prints one of these lines (and exits 1, or names something that does exist) stays FAIL.
//   syntax-error: exit 2, `bash: -c: line N: syntax error …`, and `bash -n -c <run>` fails too.
//   command-not-found: exit 127 with `bash: X: command not found` where X is a word of the check line that
//     `command -v` cannot find in the check's env; or (detail in the tail) exit 127 `bash: X: No such file or directory`
//     for a path X of the check line that does not exist; exit 126 `bash: X: I: bad interpreter` for a script X of the
//     check line whose interpreter I does not exist; or `Cannot find module|package 'P'` (MODULE_NOT_FOUND /
//     ERR_MODULE_NOT_FOUND) for a workspace package P of the worktree that is not installed in it.
// → { reason, detail } or null. cwd/env: the check's (worktree, stripped env); when absent the probes run in ours.
function classifyEnv(run, out, exitCode, cwd, env) {
  if (DLOPEN_ABI.test(out) && /\bERR_DLOPEN_FAILED\b/.test(out)) return { reason: "node-abi" };
  if (exitCode === 2 && /^bash: -c: (?:line \d+: )?syntax error/m.test(out) && spawnSync("bash", ["-n", "-c", run], { encoding: "utf8" }).status !== 0)
    return { reason: "syntax-error" };
  const words = runWords(run);
  const opts = { cwd, env, encoding: "utf8" };
  const at = (p) => cwd ? join(cwd, p) : p;
  if (exitCode === 127) {
    for (const m of out.matchAll(SH_CNF)) {
      const x = m[1];
      if (words.has(x) && !x.includes("/") && spawnSync("bash", ["-c", 'command -v -- "$1" >/dev/null', "_", x], opts).status !== 0)
        return { reason: "command-not-found", detail: `command not found: ${x}` };
    }
    for (const m of out.matchAll(SH_NOENT)) {
      const x = m[1];
      if (words.has(x) && x.includes("/") && !existsSync(x.startsWith("/") ? x : at(x)))
        return { reason: "command-not-found", detail: `interpreter or program missing: ${x}` };
    }
  }
  if (exitCode === 126) {
    for (const m of out.matchAll(SH_BADINT)) {
      const [, script, interp] = m;
      if (words.has(script) && interp.startsWith("/") && !existsSync(interp))
        return { reason: "command-not-found", detail: `interpreter missing: ${interp} (shebang of ${script})` };
    }
  }
  if (exitCode !== 0 && /\b(?:ERR_)?MODULE_NOT_FOUND\b/.test(out) && cwd) {
    let ws = null;
    for (const m of out.matchAll(NODE_NOMOD)) {
      const spec = m[1];
      if (spec.startsWith(".") || spec.startsWith("/") || spec.startsWith("node:")) continue;
      const name = pkgName(spec);
      ws ??= workspacePackages(cwd);
      if (ws.has(name) && !installed(name, cwd, cwd)) return { reason: "command-not-found", detail: `workspace package not installed: ${name}` };
    }
  }
  const i = out.lastIndexOf("[run-tests] summary");
  if (i >= 0) {
    const rows = out.slice(i).split("\n").slice(1).filter(l => /^ {2}\S/.test(l)).map(l => l.trim().split(/\s+/));
    const st = rows.map(r => r[0]), missing = rows.filter(r => r[0] === "MISSING").map(r => r[1]).filter(Boolean);
    if (missing.length && st.includes("PASS") && st.every(s => s === "PASS" || s === "MISSING")) {
      const main = mainTip();
      if (main && missing.every(f => git("cat-file", "-e", `${main}:${f}`).status !== 0)) return { reason: "cross-branch" };
    }
  }
  return null;
}
export { classifyEnv };

const tail = (s, lines = TAIL_LINES, chars = TAIL_CHARS) => chars > 0 ? s.split("\n").slice(-lines - 1).join("\n").trimEnd().slice(-chars) : "";

// A failing run-tests.js check names its failed suites in a summary list ("  FAIL (exit 1) test-x.js  (3.1s)",
// "  MISSING test-y.js") that is 45+ lines long, so a last-N tail can end at "SUITE FAILURES" with the names cut off.
// Those lines, plus the first error lines of each failed suite's own block ("[run-tests] running test-x.js ..." up
// to the next suite), go ahead of the generic tail, which is trimmed so the total stays within `chars`. Suite
// blocks are scanned as the output streams (suiteScanner), since an early suite is long gone from the BUF_CHARS
// buffer by the time the summary arrives. Output that is not run-tests-shaped, or whose failures the tail already
// shows, gets the plain tail.
const SUITE_FAIL = /^\s*(?:FAIL \([^)]*\)|MISSING)\s+(\S+\.[cm]?js)\b/;
const SUITE_ERR = /✗|\bFAIL\b|Error\b|\bfailed: [1-9]|not ok\b/;
const SUITE_ERR_LINES = 3, FAIL_LINE_CHARS = 200, SUITE_BLOCKS_MAX = 500;
function suiteScanner() {
  const blocks = new Map(); // suite → { hit: first error lines, last: last 2 lines }
  let cur = null, partial = "";
  const feed = (chunk) => {
    const lines = (partial + chunk).split("\n");
    partial = lines.pop().slice(-BUF_CHARS);
    for (const raw of lines) {
      const l = raw.trim();
      const m = l.match(/^\[run-tests\] running (\S+) \.\.\.$/);
      if (m) { cur = blocks.size < SUITE_BLOCKS_MAX ? m[1] : null; if (cur) blocks.set(cur, { hit: [], last: [] }); continue; }
      if (/^\[run-tests\] summary/.test(l) || /^═{10,}/.test(l)) { cur = null; continue; }
      if (!cur || !l) continue;
      const b = blocks.get(cur), line = l.slice(0, FAIL_LINE_CHARS);
      if (SUITE_ERR.test(l) && b.hit.length < SUITE_ERR_LINES) b.hit.push(line);
      b.last = [...b.last, line].slice(-2);
    }
  };
  return { feed, blocks };
}
function failureLines(out, blocks) {
  const markers = out.split("\n").filter(l => SUITE_FAIL.test(l)).map(l => l.trim()).filter((l, i, a) => a.indexOf(l) === i);
  const errs = [];
  for (const m of markers) {
    const suite = m.match(SUITE_FAIL)[1], b = blocks.get(suite);
    if (b) for (const l of (b.hit.length ? b.hit : b.last)) errs.push(`${suite}: ${l}`.slice(0, FAIL_LINE_CHARS));
  }
  return { markers: markers.map(l => l.slice(0, FAIL_LINE_CHARS)), errs };
}
function failTail(out, blocks, chars) {
  const plain = tail(out, TAIL_LINES, chars);
  const { markers, errs } = failureLines(out, blocks);
  if (!markers.length || markers.every(l => plain.includes(l))) return plain;
  // Failure lines take priority: every marker that fits, then error lines that fit, then the generic tail gets the rest.
  // A long node line can leave almost no budget: a header that does not fit falls back to the plain tail, and
  // one that leaves no room for the separator and a tail is returned alone, so the result never exceeds `chars`.
  const head = ["[verify] failing suites (from the whole output):"];
  if (head[0].length > chars) return plain;
  let used = head[0].length;
  for (const l of [...markers, ...errs]) if (used + 1 + l.length <= chars) { head.push(l); used += 1 + l.length; }
  const sep = "\n[verify] output tail:\n";
  const room = chars - used - sep.length;
  const rest = room > 0 ? tail(out, Math.max(3, TAIL_LINES - head.length + 1), room) : "";
  return rest ? `${head.join("\n")}${sep}${rest}` : head.join("\n");
}
export { failTail };

// What a check may see of our environment: nothing that reaches the live broker or steers a watchdog,
// no credentials (Anthropic / Claude Code / GitHub tokens, any *_API_KEY, *_SECRET, *_TOKEN), and none of
// the verifier's own VERIFY_* / VERIFIER_* settings (a VERIFY_NODE_BIN reaching a check that runs this verifier
// overrides its node probe); the chosen node reaches the checks only as the head of PATH.
const STRIP_ENV = /^(WATCHDOG|BROKER|FOLLOWUP|ANTHROPIC|CLAUDE_CODE|VERIFY|VERIFIER|RUNNER)_|_(API_KEY|SECRET|TOKEN)$/;
function strippedEnv() {
  const env = { ...process.env };
  for (const k of Object.keys(env)) {
    if (STRIP_ENV.test(k) || ["PORT", "TEST_PORT", "DB_PATH", "WORKERS_CONFIG"].includes(k)) delete env[k];
  }
  return env;
}
function checkEnv(scratch, port, testPort, nodeBin) {
  const env = strippedEnv();
  const data = join(scratch, ".verify");
  mkdirSync(data, { recursive: true });
  return { ...env, PORT: String(port), TEST_PORT: String(testPort), DB_PATH: join(data, "broker.db"),
           VERIFY_RUN: "1", PATH: `${dirname(nodeBin)}:${env.PATH || "/usr/bin:/bin"}` };
}

function runCheck(check, cwd, env, nodeLog) {
  const limit = (check.timeout_s || TIMEOUT_S) * 1000;
  return new Promise((done) => {
    const started = Date.now();
    let out = "", timedOut = false, killer = null;
    // detached: its own process group, so a timeout kills the whole tree (a check's scratch broker too).
    const child = spawn("bash", ["-c", check.run], { cwd, env, detached: true, stdio: ["ignore", "pipe", "pipe"] });
    if (child.pid) live.groups.add(child.pid);
    const scan = suiteScanner();
    const onData = (d) => { out += d; scan.feed(d); if (out.length > BUF_CHARS) out = out.slice(-BUF_CHARS); };
    child.stdout.setEncoding("utf8"); child.stderr.setEncoding("utf8"); // a multi-byte char (✗) split across chunks stays whole
    child.stdout.on("data", onData); child.stderr.on("data", onData);
    const kill = (sig) => { try { process.kill(-child.pid, sig); } catch {} };
    const timer = setTimeout(() => { timedOut = true; kill("SIGTERM"); killer = setTimeout(() => kill("SIGKILL"), 5000); }, limit);
    child.on("close", (code, signal) => {
      clearTimeout(timer); clearTimeout(killer);
      kill("SIGKILL"); // stragglers that outlived the shell
      live.groups.delete(child.pid);
      const exit_code = Number.isInteger(code) ? code : null;
      const hit = !timedOut && exit_code !== 0 ? classifyEnv(check.run, out, exit_code, cwd, env) : null;
      const env_reason = hit?.reason ?? null;
      const status = !timedOut && exit_code === 0 ? "PASS" : env_reason ? "ENV" : "FAIL";
      // A failed check keeps its failing-suite lines; the whole stored tail (node line + suffix too) stays within TAIL_CHARS.
      const suffix = timedOut ? `\n[verify] timed out after ${limit / 1000}s` : signal ? `\n[verify] killed by ${signal}` : "";
      const why = hit?.detail ? `\n[verify] ENV ${hit.reason}: ${hit.detail}`.slice(0, 300) : "";
      const t = status === "PASS" ? tail(out) : failTail(out, scan.blocks, TAIL_CHARS - nodeLog.length - why.length - 1 - suffix.length);
      done({ name: check.name, status, ...(env_reason && { env_reason }), exit_code, ...(timedOut && { timed_out: true }), duration_ms: Date.now() - started,
             tail: `${nodeLog}${why}\n${t}${suffix}`.trim() });
    });
    child.on("error", (e) => { clearTimeout(timer); live.groups.delete(child.pid); done({ name: check.name, status: "FAIL", exit_code: null, duration_ms: Date.now() - started, tail: `${nodeLog}\n[verify] spawn failed: ${e.message}` }); });
  });
}

// Scratch brokers outlived runs by days (cb-notes #189023): a launchd restart stopped the verifier mid-check, node
// exited without the finally in verify(), and the check, detached into its own group, escaped launchd's group
// cleanup with its run-tests.js and scratch brokers. The group kill also never reaches what a check starts in
// another group (setsid, a nested verifier's checks). So: after each check and in finally, reap every process whose
// argv names the scratch path (either spelling: macOS tmpdir is a /private symlink), SIGTERM then SIGKILL; and on
// exit (signals included) kill the live check group, reap and remove the scratch checkout. Keyed strictly on the
// path, so nothing outside this verification is touched.
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const live = { groups: new Set(), scratches: new Set() };
function scratchPids(paths) {
  const ps = spawnSync("ps", ["-axww", "-o", "pid=,command="], { encoding: "utf8", maxBuffer: 16 * 1024 * 1024 });
  if (ps.status !== 0) return [];
  const hit = (cmd) => paths.some(p => { const i = cmd.indexOf(p); return i >= 0 && /^($|[\/\s])/.test(cmd.slice(i + p.length)); });
  return ps.stdout.split("\n").map(l => l.trim().match(/^(\d+)\s+(.*)$/)).filter(Boolean)
    .filter(([, pid, cmd]) => Number(pid) !== process.pid && hit(cmd)).map(([, pid]) => Number(pid));
}
function scratchPaths(scratch) {
  const paths = [scratch];
  try { const real = realpathSync(scratch); if (real !== scratch) paths.push(real); } catch {}
  return paths;
}
function removeScratch(scratch) {
  git("worktree", "remove", "--force", scratch);
  rmSync(scratch, { recursive: true, force: true });
  git("worktree", "prune");
}
if (IS_MAIN) process.on("exit", () => {
  for (const pg of live.groups) { try { process.kill(-pg, "SIGKILL"); } catch {} }
  for (const scratch of live.scratches) {
    const pids = scratchPids(scratchPaths(scratch));
    for (const pid of pids) { try { process.kill(pid, "SIGKILL"); } catch {} }
    log(`exiting mid-verification: killed ${pids.length} process(es) in ${scratch}, removing it`);
    try { removeScratch(scratch); } catch {}
  }
});
async function reapScratch(scratch) {
  const paths = scratchPaths(scratch);
  let pids = scratchPids(paths);
  if (!pids.length) return 0;
  const n = pids.length;
  for (const pid of pids) { try { process.kill(pid, "SIGTERM"); } catch {} }
  for (let i = 0; i < 20 && (pids = scratchPids(paths)).length; i++) await sleep(100);
  for (const pid of pids) { try { process.kill(pid, "SIGKILL"); } catch {} }
  log(`reaped ${n} process(es) left running in ${scratch}${pids.length ? ` (${pids.length} needed SIGKILL)` : ""}`);
  return n;
}

// The namespace's setup step (--setup / VERIFY_SETUP) in the scratch worktree, before any check: { ok, exit_code,
// timed_out, duration_ms, tail }. Same scrubbed env as the checks (no credentials, isolated PORT/DB_PATH) plus
// VERIFY_REPO / VERIFY_WORKTREE / VERIFY_SHA, its own timeout, its own process group (killed whole on timeout).
function runSetup(scratch, sha, env) {
  const limit = SETUP_TIMEOUT_S * 1000;
  return new Promise((done) => {
    const started = Date.now();
    let out = "", timedOut = false, killer = null, settled = false;
    const finish = (r) => { if (settled) return; settled = true; done({ ...r, duration_ms: Date.now() - started }); };
    const child = spawn("bash", ["-c", SETUP], { cwd: scratch, env: { ...env, VERIFY_REPO: REPO, VERIFY_WORKTREE: scratch, VERIFY_SHA: sha },
                                                 detached: true, stdio: ["ignore", "pipe", "pipe"] });
    if (child.pid) live.groups.add(child.pid);
    const onData = (d) => { out += d; if (out.length > BUF_CHARS) out = out.slice(-BUF_CHARS); };
    child.stdout.setEncoding("utf8"); child.stderr.setEncoding("utf8");
    child.stdout.on("data", onData); child.stderr.on("data", onData);
    const kill = (sig) => { try { process.kill(-child.pid, sig); } catch {} };
    const timer = setTimeout(() => { timedOut = true; kill("SIGTERM"); killer = setTimeout(() => kill("SIGKILL"), 5000); }, limit);
    child.on("close", (code, signal) => {
      clearTimeout(timer); clearTimeout(killer);
      kill("SIGKILL");
      live.groups.delete(child.pid);
      const exit_code = Number.isInteger(code) ? code : null;
      const suffix = timedOut ? `\n[setup] timed out after ${SETUP_TIMEOUT_S}s` : signal ? `\n[setup] killed by ${signal}` : "";
      finish({ ok: !timedOut && exit_code === 0, exit_code, ...(timedOut && { timed_out: true }), out, suffix });
    });
    child.on("error", (e) => { clearTimeout(timer); live.groups.delete(child.pid); finish({ ok: false, exit_code: null, out: "", suffix: `\n[setup] spawn failed: ${e.message}` }); });
  });
}

// node_modules is untracked (a commit that tracks it is refused), so a fresh worktree has none: borrow the
// repo's (worker worktree, else main). Not under --setup: there the setup installs the worktree's own.
function linkNodeModules(scratch) {
  if (existsSync(join(scratch, "node_modules"))) return;
  const top = git("rev-parse", "--show-toplevel").stdout.trim();
  const common = git("rev-parse", "--path-format=absolute", "--git-common-dir").stdout.trim();
  for (const dir of [top, common && dirname(common)]) {
    if (dir && existsSync(join(dir, "node_modules"))) { try { symlinkSync(join(dir, "node_modules"), join(scratch, "node_modules")); } catch {} return; }
  }
}

// The commit to verify: the result's own sha, else (a result with no commits) the worker branch HEAD (verify()
// falls back to the repo HEAD when worker/<sender> does not exist at all).
function resolveSha(c) {
  if (c.sha !== null || typeof c.branch !== "string" || !c.branch) return c.sha;
  for (const ref of [`origin/${c.branch}`, c.branch]) {
    const r = git("rev-parse", "--verify", "-q", `${ref}^{commit}`);
    if (r.status === 0) return r.stdout.trim();
  }
  return null;
}

// The refs of a branch that resolve in --repo, origin/<branch> first.
const refsOf = (branch) => [`origin/${branch}`, branch].filter(ref => git("rev-parse", "--verify", "-q", `${ref}^{commit}`).status === 0);

async function verify(c) {
  const fail = (name, msg) => [{ name, status: "FAIL", exit_code: null, tail: msg }];
  const envMissing = (msg) => [{ name: "commit", status: "ENV", env_reason: "commit-missing", exit_code: null, tail: msg }];
  if (c.plan_approved === false) return fail("plan-gate", `refused: ${c.task_id} needs an approved plan and has none — checks not run`);
  const hasBranch = typeof c.branch === "string" && c.branch !== "";
  if (!hasBranch) log(`WARN: ${c.task_id} #${c.result_id}: the broker sent no branch (older than the branch rule) — not checking that ${c.sha} is on the sender's branch`);
  const branchRefs = hasBranch ? refsOf(c.branch) : [];
  const cited = c.sha !== null;
  // A no-commit worker that never gets a worker/<sender> branch (retro, judge: they run in the shared checkout and
  // never commit) verifies at --repo's HEAD, the checkout it runs in, and records the skipped commit check as one
  // SKIP row (with skip_reason) ahead of the dispatch checks; the broker's verdict ignores it. A dispatch that names
  // its own branch, or a sender whose branch exists, keeps the branch rule.
  let skipCommit = null;
  if (c.sha === null && c.branch) {
    c.sha = resolveSha(c);
    if (!c.sha && c.sender && c.branch === `worker/${c.sender}`) {
      const head = git("rev-parse", "--verify", "-q", "HEAD^{commit}");
      if (head.status === 0) {
        c.sha = head.stdout.trim();
        skipCommit = { name: "commit", status: "SKIP", skip_reason: `no-commit worker, no ${c.branch} branch: checks ran at the repo HEAD ${c.sha.slice(0, 12)}`.slice(0, 200),
                     exit_code: null, tail: `[verify] commit: SKIP — no-commit worker, no branch (${c.branch} is not in ${REPO}, local or origin): checks ran at the repo HEAD ${c.sha.slice(0, 12)}` };
        log(`${c.task_id} #${c.result_id}: no commits and no ${c.branch} — verifying the repo HEAD ${c.sha.slice(0, 12)} (commit check SKIP)`);
      }
    }
    if (!c.sha) return fail("commit", `result has no commits and branch ${c.branch} is not in ${REPO} (origin/${c.branch} or ${c.branch})`);
    if (!skipCommit) log(`${c.task_id} #${c.result_id}: no commits in the result — verifying ${c.branch} HEAD ${c.sha.slice(0, 12)}`);
  }
  if (typeof c.sha !== "string" || !/^[0-9a-f]{7,40}$/i.test(c.sha)) return fail("commit", `result has no valid body.commits[].sha (${JSON.stringify(c.sha)})`);
  const full = git("rev-parse", "--verify", "-q", `${c.sha}^{commit}`);
  // Not in --repo: ENV either way, so the result stays unverified (null), never verified. A --repo clone may not have
  // fetched the commit yet even when it has the branch ref, and a short sha can match several commits.
  if (full.status !== 0) {
    const commits = c.sha.length < 40
      ? git("rev-parse", `--disambiguate=${c.sha}`).stdout.split("\n").filter(o => o && git("cat-file", "-t", o).stdout.trim() === "commit") : [];
    if (commits.length > 1)
      return envMissing(`short sha ${c.sha} is ambiguous: it matches ${commits.length} commits in ${REPO} (${commits.map(o => o.slice(0, 12)).join(", ")}) — cite the full sha`);
    return envMissing(`commit ${c.sha} not found in ${REPO}${branchRefs.length ? `, which has ${branchRefs[0]}` : hasBranch ? ` and ${c.branch} is not there either` : " and no branch to check"} (not fetched or never pushed) — re-verify with --result-id once it is there`);
  }
  const sha = full.stdout.trim();
  // A tracked node_modules/ would replace the borrowed one and run commit code on require (the node probe
  // included): refuse the commit outright rather than trust any module in it.
  const tree = spawnSync("git", ["-C", REPO, "ls-tree", "-r", "-t", "-z", "--name-only", sha], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
  if (tree.status !== 0) return fail("commit", `git ls-tree ${sha} failed: ${(tree.stderr || "").trim().slice(-300)}`);
  const nm = tree.stdout.split("\0").find(p => /(^|\/)node_modules$/i.test(p)); // dir, file or symlink; any case (macOS/Windows checkouts fold it onto the borrowed one)
  if (nm) return fail("node_modules", `refused: commit ${sha.slice(0, 12)} tracks ${nm} — node_modules is never taken from a commit`);
  // The sha must be on the sender's branch (or main): otherwise a worker could cite any passing commit.
  if (hasBranch && !skipCommit) {
    const main = ["origin/main", "main"].filter(ref => git("rev-parse", "--verify", "-q", `${ref}^{commit}`).status === 0);
    const on = [...branchRefs, ...main].find(ref => git("merge-base", "--is-ancestor", sha, ref).status === 0);
    if (!on && !branchRefs.length)
      return envMissing(`${c.branch} (origin/${c.branch} or ${c.branch}) is not in ${REPO} and main does not contain ${sha.slice(0, 12)} — cannot check the commit is ${c.sender ? `${c.sender}'s` : "the sender's"}; re-verify with --result-id once it is there`);
    if (!on) return fail("branch", `refused: commit ${sha.slice(0, 12)} is not on ${c.branch} (${branchRefs.join(", ")}) nor on main — a result must cite a commit of ${c.sender ? `${c.sender}'s` : "its sender's"} branch; checks not run`);
    // A cited commit main already had when the task was dispatched is not the task's work, even though it is on
    // every branch cut from main. Main at dispatch = the newest first-parent commit dated at or before dispatched_at
    // (sprint-close merges are dated when they land). A commit made after dispatch and merged since is not under it.
    // A no-commit result verifies the branch HEAD, which may well be main's tip: not a citation, so not refused.
    const at = Date.parse(c.dispatched_at ?? "");
    if (!Number.isFinite(at)) log(`WARN: ${c.task_id} #${c.result_id}: the broker sent no dispatched_at (older than the dispatch-time rule) — not checking that ${sha.slice(0, 12)} postdates the dispatch`);
    else if (cited) {
      for (const ref of main) {
        const tip = git("rev-list", "-1", "--first-parent", `--before=${Math.floor(at / 1000)}`, ref).stdout.trim();
        if (tip && git("merge-base", "--is-ancestor", sha, tip).status === 0)
          return fail("branch", `refused: commit ${sha.slice(0, 12)} was already on ${ref} when ${c.task_id} was dispatched (${c.dispatched_at}; ${ref} was at ${tip.slice(0, 12)}) — a result must cite the task's own commit; checks not run`);
      }
    }
  }
  // Named by result id, not task_id: a check sees its checkout path (resolve(".")), and a task_id puts "<ns>-" in it.
  const scratch = mkdtempSync(join(tmpdir(), `verify-r${c.result_id}-`));
  live.scratches.add(scratch);
  try {
    const add = git("worktree", "add", "--detach", scratch, sha);
    if (add.status !== 0) return fail("checkout", `git worktree add ${sha} failed: ${(add.stderr || "").trim().slice(-500)}`);
    let setupLog = "";
    if (!SETUP) linkNodeModules(scratch);
    else {
      // The node a forced --node / VERIFY_NODE_BIN names, else ours, heads the setup's PATH (corepack lives beside it);
      // the probe below then picks the checks' node against what the setup installed.
      const setupNode = NODE_FLAG || NODE_ENV || process.execPath;
      log(`${c.task_id} #${c.result_id} @${sha.slice(0, 8)}: setup — ${SETUP}`);
      const s = await runSetup(scratch, sha, checkEnv(scratch, await freePort(), await freePort(), setupNode));
      await reapScratch(scratch);
      log(`  setup ${s.ok ? "ok" : "FAILED"} (exit ${s.exit_code}${s.timed_out ? ", timed out" : ""}, ${Math.round(s.duration_ms / 1000)}s)`);
      const head = `[setup] ${SETUP.length > 200 ? `${SETUP.slice(0, 200)}…` : SETUP} exit ${s.exit_code ?? "null"}${s.timed_out ? " (timed out)" : ""}, ${Math.round(s.duration_ms / 1000)}s`;
      if (!s.ok) {
        // The namespace's provisioning failed, not the commit: every dispatch check is ENV setup-failed, none runs.
        const t = `${head}\n${tail(s.out, TAIL_LINES, TAIL_CHARS - head.length - s.suffix.length - 1)}${s.suffix}`.trim();
        return [...(skipCommit ? [skipCommit] : []),
                ...c.checks.map(check => ({ name: check.name, status: "ENV", env_reason: "setup-failed", exit_code: s.exit_code,
                                            ...(s.timed_out && { timed_out: true }), duration_ms: s.duration_ms, tail: t }))];
      }
      // A passed setup keeps a short tail in every check's tail (the checks' own output gets the rest of TAIL_CHARS).
      const ok = tail(s.out, 3, 300);
      setupLog = `\n${head}${ok ? `\n${ok}` : ""}`;
    }
    const node = selectNode(scratch);
    const version = spawnSync(node.bin, ["--version"], { encoding: "utf8" }).stdout?.trim() || "?";
    const nodeLog = `[verify] node: ${node.bin} ${version} (${node.why})${setupLog}`;
    log(`${c.task_id} #${c.result_id}: ${nodeLog.slice(9)}`);
    const results = skipCommit ? [skipCommit] : [];
    for (const check of c.checks) {
      const env = checkEnv(scratch, await freePort(), await freePort(), node.bin);
      log(`${c.task_id} #${c.result_id} @${sha.slice(0, 8)}: ${check.name} — ${check.run}`);
      const r = await runCheck(check, scratch, env, nodeLog);
      await reapScratch(scratch);
      log(`  ${r.status}${r.env_reason ? ` ${r.env_reason}` : ""} (exit ${r.exit_code}${r.timed_out ? ", timed out" : ""}, ${Math.round(r.duration_ms / 1000)}s)`);
      results.push(r);
    }
    return results;
  } finally {
    await reapScratch(scratch);
    removeScratch(scratch);
    live.scratches.delete(scratch);
  }
}

// One pass: verify every pending candidate after `since` and stamp it.
async function verifyPending(since) {
  const q = new URLSearchParams({ status_channel: STATUS, since_id: String(since), ...(WORKER && { worker: WORKER }), ...(RESULT_ID && { result_id: RESULT_ID }) });
  const plan = await broker("GET", `/verifications/pending?${q}`);
  for (const s of plan.skipped) log(`skip ${s.task_id} #${s.result_id}: ${s.reason}`);
  if (DRY) return { plan };
  // A skip for lack of a trusted dispatch (record: true — the result has no verification row yet) is stored as one SKIP
  // check, so it shows in GET /verifications and the ledger (verified null) rather than in this stderr only, and the
  // next pass does not list it again. A failed store is logged, not fatal: the next pass retries it.
  for (const s of plan.skipped) {
    if (s.record !== true) continue;
    try {
      await broker("POST", "/verifications", { status_channel: STATUS, result_id: s.result_id,
        checks: [{ name: "dispatch", status: "SKIP", skip_reason: String(s.reason).slice(0, 200), exit_code: null }] });
      s.recorded = true;
    } catch (e) { log(`skip ${s.task_id} #${s.result_id}: could not record the SKIP (${e.message})`); }
  }
  if (WATCH_MS !== null && plan.candidates.length) {
    const f = git("fetch", "--quiet", "origin");
    if (f.status !== 0) log(`git fetch origin failed (verifying with what ${REPO} has): ${(f.stderr || "").trim().slice(-200)}`);
  }
  const out = [];
  for (const c of plan.candidates) {
    const checks = await verify(c);
    const r = await broker("POST", "/verifications", { status_channel: STATUS, result_id: c.result_id, dispatch_id: c.dispatch_id, sha: c.sha, checks });
    log(`${c.task_id} #${c.result_id}: verified=${r.verified}`);
    out.push({ task_id: c.task_id, result_id: c.result_id, verified: r.verified, checks: r.checks });
  }
  return { verified: out, skipped: plan.skipped, candidates: plan.candidates.length, pool_full: plan.pool_full === true, pool_last_id: plan.pool_last_id };
}

async function main() {
  const r = await verifyPending(SINCE);
  if (DRY) { console.log(JSON.stringify({ dry_run: true, orchestrator: r.plan.orchestrator, candidates: r.plan.candidates, skipped: r.plan.skipped })); return; }
  console.log(JSON.stringify({ verified: r.verified, skipped: r.skipped }));
}

// ── --watch: the standalone verifier ──────────────────────────────────────────
const stateBase = () => join(STATE_DIR, STATUS.replace(/[^A-Za-z0-9_.-]/g, "_"));
const alive = (pid) => { try { process.kill(pid, 0); return true; } catch (e) { return e.code === "EPERM"; } };
// The command line of a live pid ("" when ps cannot see it).
const commandOf = (pid) => (spawnSync("ps", ["-o", "command=", "-p", String(pid)], { encoding: "utf8" }).stdout || "").trim();
// A holder is a verifier for this namespace only if its argv runs verify-result.mjs with --watch and
// --status-channel <STATUS> (tokens, not a substring: `bash -c 'sleep 1e9' verify-result.mjs` is not one).
function isVerifierCmd(cmd) {
  const t = cmd.split(/\s+/), i = t.indexOf("--status-channel");
  return t.some(a => /(^|\/)verify-result\.mjs$/.test(a)) && t.includes("--watch") && i >= 0 && t[i + 1] === STATUS;
}
// A type:note alert on the status channel for the orchestrator (one task_id per day). kind "held": another
// verifier holds the lock and this start exits; posted once a day per namespace (<state>.alerted), since launchd
// restarts it every cycle. kind "takeover": a lock held by a live non-verifier pid (pid 1 reads as alive, a reused
// pid, a decoy) was taken over; posted only once this process holds the lock.
async function lockAlert(kind, lock, pid, cmd) {
  const day = new Date().toISOString().slice(0, 10);
  const shown = cmd ? JSON.stringify(cmd.slice(0, 200)) : "command not visible";
  const msg = kind === "held" ? `lock ${lock} held by verifier pid ${pid} (${shown}) — this verifier (pid ${process.pid}) exits`
                              : `lock ${lock} held by pid ${pid}, which is not a verifier (${shown}) — taken over`;
  log(`ERROR: ${msg}`);
  const mark = `${stateBase()}.alerted`;
  if (kind === "held") {
    let seen = ""; try { seen = readFileSync(mark, "utf8"); } catch {}
    if (seen.trim() === day) return;
  }
  const content = { type: "note", task_id: `verifier-lock-${day}`, from: "verifier", to: "orchestrator",
                    subject: kind === "held" ? `verifier: another verifier holds the lock on ${STATUS}` : `verifier: foreign lock on ${STATUS}`,
                    summary: msg, body: { kind, lock, pid, command: cmd.slice(0, 200), verifier_pid: process.pid } };
  try {
    await broker("POST", "/messages", { channel: STATUS, sender: "verifier", content });
    if (kind === "held") writeFileSync(mark, `${day}\n`);
  } catch (e) { log(`ERROR: could not post the lock alert to ${STATUS}: ${e.message}`); }
}
const lockPid = (lock) => { try { return parseInt(readFileSync(lock, "utf8"), 10) || 0; } catch { return 0; } };
const ageMs = (f) => { try { return Date.now() - statSync(f).mtimeMs; } catch { return Infinity; } };
const pause = (ms) => new Promise(res => setTimeout(res, ms));
async function takeLock() {
  mkdirSync(STATE_DIR, { recursive: true });
  const lock = `${stateBase()}.lock`, guard = `${lock}.takeover`;
  let foreign = null;
  const create = () => { try { writeFileSync(lock, `${process.pid}\n`, { flag: "wx" }); return true; } catch (e) { if (e.code !== "EEXIST") throw e; return false; } };
  for (let i = 0; i < 50; i++) {
    if (create()) break;
    const pid = lockPid(lock);
    // No readable pid in a fresh lock is a starter between its wx create and its write: not stale yet.
    if (!pid && ageMs(lock) < 2000) { await pause(100); continue; }
    if (pid && pid !== process.pid && alive(pid)) {
      const cmd = commandOf(pid);
      if (isVerifierCmd(cmd)) { await lockAlert("held", lock, pid, cmd); throw new Error(`another verifier (pid ${pid}) holds ${lock}`); }
      foreign = { pid, cmd };
    } else log(`removing stale lock ${lock} (pid ${pid || "?"} is gone)`);
    // Break the lock only under the takeover guard (wx), and only if it still holds the pid judged above: two
    // starters that saw the same stale or foreign lock cannot both remove-and-create; the loser re-reads the winner.
    try { writeFileSync(guard, `${process.pid}\n`, { flag: "wx" }); }
    catch (e) {
      if (e.code !== "EEXIST") throw e;
      if (ageMs(guard) > 30000) { try { unlinkSync(guard); } catch {} } // a starter that died mid-takeover
      await pause(100); continue;
    }
    let ok;
    try { if (lockPid(lock) === pid) { try { unlinkSync(lock); } catch {} } ok = create(); }
    finally { try { unlinkSync(guard); } catch {} }
    if (ok) break;
  }
  if (lockPid(lock) !== process.pid) throw new Error(`could not take ${lock}`);
  if (foreign) await lockAlert("takeover", lock, foreign.pid, foreign.cmd); // only once the lock is ours
  return lock;
}
// Whether the broker requires the verifier credential for this status channel (GET /health verifier_trust).
async function enforced() {
  const t = (await broker("GET", "/health")).verifier_trust;
  const lc = STATUS.toLowerCase();
  return !!(t && t.enabled && t.namespaces.some(n => lc.startsWith(`${n.toLowerCase()}-`)));
}
const channelMax = async () => (await broker("GET", `/inbox?${new URLSearchParams({ channel: STATUS, since_id: "0" })}`)).max_id || 0;

async function watch() {
  const lock = await takeLock();
  process.on("exit", () => { try { if (readFileSync(lock, "utf8").trim() === String(process.pid)) unlinkSync(lock); } catch {} });
  const sinceFile = `${stateBase()}.since`;
  const save = (n) => writeFileSync(sinceFile, `${n}\n`);
  let since = args.includes("--since-id") ? SINCE : (() => { try { return parseInt(readFileSync(sinceFile, "utf8"), 10); } catch { return NaN; } })();
  if (!VERIFIER_TOKEN) log("WARN: VERIFIER_TOKEN is unset — a broker that enforces the verifier credential refuses every stamp (403)");
  log(`watching ${STATUS} every ${WATCH_MS / 1000}s (repo ${REPO}, cursor ${sinceFile}, lock ${lock})`);
  const line = (o) => console.log(JSON.stringify({ at: new Date().toISOString(), status_channel: STATUS, ...o }));
  for (;;) {
    try {
      if (isNaN(since)) { since = await channelMax(); save(since); log(`no cursor yet — starting after #${since} (the channel's current max)`); }
      if (!(await enforced())) line({ since_id: since, state: "idle", reason: "broker /health verifier_trust does not list this namespace — its watchdogs verify" });
      else {
        const max = await channelMax(); // every result ≤ max is in this pass's pool, unless the pool is full
        const r = await verifyPending(since);
        // A full pool (200 rows, verified ones included) stopped at pool_last_id: resume right after it, never at max.
        const next = r.pool_full ? r.pool_last_id : max;
        if (next > since) { since = next; save(since); }
        line({ since_id: since, candidates: r.candidates, skipped: r.skipped.length, ...(r.pool_full && { pool_full: true }),
               outcomes: r.verified.map(v => ({ task_id: v.task_id, result_id: v.result_id, verified: v.verified })) });
        if (r.pool_full) continue; // more pending past the page (pool_last_id > the old since): next pass now, not after WATCH_MS
      }
    } catch (e) { line({ since_id: since, state: "error", error: e.message }); }
    await new Promise(res => setTimeout(res, WATCH_MS));
  }
}

// A signal must reach the exit hooks (scratch cleanup, lock release): node's default handling exits without them.
// Watch mode keeps exit 0 (a launchd stop); a one-shot run exits 128+n, as a shell reports a signal.
if (IS_MAIN) {
  for (const [sig, n] of [["SIGTERM", 15], ["SIGINT", 2], ["SIGHUP", 1]]) process.on(sig, () => process.exit(WATCH_MS !== null ? 0 : 128 + n));
  (WATCH_MS !== null ? watch() : main()).catch((e) => { log(`ERROR: ${e.message}`); process.exit(1); });
}
