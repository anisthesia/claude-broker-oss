// Worker definitions (WORKERS_CONFIG) and watchdog lifecycle: spawn (subprocess or tmux), adopt, stop.
import { spawn, spawnSync, execFile } from "child_process";
import { readFileSync, writeFileSync, renameSync, mkdirSync, openSync, closeSync, accessSync, readdirSync, statSync, unlinkSync, constants as fsConstants } from "fs";
import { basename, resolve as resolvePath } from "path";
import { PORT, SHARED_SECRET, WATCHDOG_BIN, WORKERS_CONFIG, WORKERS_LOG_DIR, WORKERS_TMUX_SESSION, TMUX_BIN,
         MODEL_ID_RE, SCOPES, MODEL_BY_SCOPE, REVIEWER_MODEL } from "./config.js";
import { stmtAdoptGet } from "./db.js";
import { verifierTrust, isTrustNamespace } from "./auth.js";
import { getNamespace } from "./namespaces.js";

// Worker names become filesystem paths (log files) and tmux window names, so they must
// not contain path separators, "..", or shell/control characters. Reject anything unsafe.
const WORKER_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
export function assertSafeWorkerName(name) {
  if (typeof name !== "string" || !WORKER_NAME_RE.test(name) || name.includes("..")) {
    throw new Error(`invalid worker name "${name}" — allowed: letters, digits, dot, dash, underscore (max 64, no "..")`);
  }
  return name;
}

// Worker definitions loaded from WORKERS_CONFIG JSON file.
// Format: [{ "name": "backend", "ns": "dv", "args": ["backend"] }, ...]
// ns is optional — if set, worker appears only on that namespace tab.
// args are passed directly to WATCHDOG_BIN.
export function loadWorkerDefs() {
  if (!WORKERS_CONFIG) return [];
  try {
    const defs = JSON.parse(readFileSync(WORKERS_CONFIG, "utf8"));
    if (!Array.isArray(defs)) throw new Error("top-level value is not an array");
    return defs.filter(d => d && typeof d.name === "string" && d.name);
  } catch (e) {
    console.warn(`[claude-broker] WORKERS_CONFIG load failed: ${e.message}`);
    return [];
  }
}

// Write WORKERS_CONFIG atomically (temp file + rename) so a crash mid-write
// can never leave a truncated file that loadWorkerDefs would read as "no workers".
export function saveWorkerDefs(defs) {
  const tmp = `${WORKERS_CONFIG}.tmp-${process.pid}`;
  writeFileSync(tmp, JSON.stringify(defs, null, 2) + "\n", "utf8");
  renameSync(tmp, WORKERS_CONFIG);
}

// ── Model routing (precedence in config.js) ──────────────────────────────────
// The watchdog resolves the model per session (it alone knows the next task's scope); the broker
// tells it what only the config knows: whether the model is pinned, the entry's own scope map, and
// whether the entry is a reviewer (role "reviewer" or a name ending in -reviewer).
// An orchestrator entry: named *-orch / *-orchestrator, or launched on an orchestrators/<x> dir.
export const isOrchDef = (d) => /(^|-)orch(estrator)?$/.test(d.name || "") || (d.args || []).some(a => /^orchestrators\//.test(String(a)));
export const isReviewerDef = (def) => def.role === "reviewer" || /-reviewer$/.test(def.name || "");
// Entry "model_by_scope": { small, medium, large } -> "small=…,large=…" (invalid ids dropped).
export function entryModelByScope(def) {
  const m = def.model_by_scope;
  if (!m || typeof m !== "object") return "";
  return SCOPES.filter(k => typeof m[k] === "string" && MODEL_ID_RE.test(m[k])).map(k => `${k}=${m[k]}`).join(",");
}
// The model an entry runs a typical (medium) task on — what the same-model warning compares.
export function typicalModel(def, model) {
  const pinned = model || def.model;
  if (pinned) return { model: pinned, reason: "pinned" };
  if (isReviewerDef(def)) return { model: REVIEWER_MODEL, reason: "reviewer" };
  const own = def.model_by_scope?.medium;
  return { model: typeof own === "string" && MODEL_ID_RE.test(own) ? own : MODEL_BY_SCOPE.medium, reason: "scope:medium" };
}
// One warning per namespace whose reviewer runs on the same model as one of its writers
// (orchestrators, judges and retros excluded: they write no code): the review is then the writer's own blind spots, re-run.
export function sameModelWarnings(defs = loadWorkerDefs()) {
  const byNs = new Map();
  for (const d of defs) {
    if (!d.ns) continue;
    if (!byNs.has(d.ns)) byNs.set(d.ns, []);
    byNs.get(d.ns).push(d);
  }
  const isNonWriter = (d) => /-(judge|retro)$/.test(d.name) || (d.args || []).some(a => /^workers\/(.+-)?(judge|retro)$/.test(String(a)));
  const out = [];
  for (const [ns, list] of byNs) {
    for (const r of list.filter(isReviewerDef)) {
      const rm = typicalModel(r).model;
      const same = list.filter(w => !isReviewerDef(w) && !isOrchDef(w) && !isNonWriter(w) && typicalModel(w).model === rm).map(w => w.name);
      if (same.length) out.push({ ns, reviewer: r.name, model: rm, writers: same,
        message: `namespace ${ns}: reviewer ${r.name} and writer(s) ${same.join(", ")} resolve to the same model ${rm}` });
    }
  }
  return out;
}
// Env every spawn path sets — always all four, so no inherited value leaks in.
function modelRoutingEnv(def, model) {
  const warn = sameModelWarnings().filter(w => w.reviewer === def.name || w.writers.includes(def.name));
  return {
    WATCHDOG_MODEL_PINNED: model ? "1" : "0",
    WATCHDOG_ENTRY_MODEL_BY_SCOPE: entryModelByScope(def),
    WATCHDOG_REVIEWER: isReviewerDef(def) ? "1" : "0",
    WATCHDOG_MODEL_WARNING: warn.map(w => w.message).join("; "),
  };
}

// ── Tool lists and guardrails ────────────────────────────────────────────────
// Entry "allowed_tools" / "disallowed_tools" (permission rules: "Read", "Bash(git *)", "mcp__tally") and
// "guardrails": { "extra_deny": [...] } reach the watchdog as JSON arrays; it passes them to both launch
// paths (docs/protocol-v3.md "Guardrails"). Whether the guardrail hook runs at all is the namespace
// opt-in (WATCHDOG_GUARDRAIL_NAMESPACES / WATCHDOG_GUARDRAILS), read from the broker env, except that
// "guardrails": { "enabled": false } sets WATCHDOG_GUARDRAILS=0 for that entry alone (e.g. a headless
// orchestrator that must push main in an opted-in namespace). Absent or true sets nothing, so the
// namespace opt-in and any broker-env WATCHDOG_GUARDRAILS still decide exactly as before.
// "guardrails": { "allow_push_protected": true } sets WATCHDOG_GUARDRAILS_ALLOW_PUSH_PROTECTED=1: the hook then lets
// a plain, non-force push to main/master from the entry's own repo root through (rule git-push-protected only; every
// other rule stays). Always set ("" without it) so a broker-env value never applies to every entry.
const isRuleList = (v) => Array.isArray(v) && v.length > 0 && v.every(x => typeof x === "string" && x.trim() && !/[\r\n]/.test(x));
const isDenyList = (v) => Array.isArray(v) && v.length > 0 && v.every(x => typeof x === "string" || (x && typeof x === "object" && typeof x.pattern === "string"));
// Entry "mcp_servers": ["name", ...] reaches the watchdog as WATCHDOG_MCP_SERVERS: the session gets the broker
// plus exactly those servers from user/local/project scope, overriding WATCHDOG_MCP_INHERIT; [] = broker only.
// "" (absent) keeps the inherit behaviour; always set so a broker-env value never applies to every entry.
const isServerList = (v) => Array.isArray(v) && v.every(x => typeof x === "string" && /^[A-Za-z0-9._-]+$/.test(x));
export function entryToolsEnv(def) {
  const out = { WATCHDOG_ALLOWED_TOOLS: "", WATCHDOG_DISALLOWED_TOOLS: "", WATCHDOG_GUARDRAILS_EXTRA_DENY: "", WATCHDOG_GUARDRAILS_ALLOW_PUSH_PROTECTED: "", WATCHDOG_MCP_SERVERS: "" };
  // Entry "wake_settle_s": seconds an inbox wake waits for more messages (watchdog WATCHDOG_WAKE_SETTLE_S). Set only
  // when present, so a broker-env WATCHDOG_WAKE_SETTLE_S still applies to entries without one.
  if (def.wake_settle_s !== undefined) {
    if (Number.isInteger(def.wake_settle_s) && def.wake_settle_s >= 0 && def.wake_settle_s <= 3600) out.WATCHDOG_WAKE_SETTLE_S = String(def.wake_settle_s);
    else console.warn(`[claude-broker] worker "${def.name}": wake_settle_s must be an integer 0..3600 — ignored`);
  }
  if (def.mcp_servers !== undefined) {
    if (isServerList(def.mcp_servers)) out.WATCHDOG_MCP_SERVERS = JSON.stringify(def.mcp_servers);
    else console.warn(`[claude-broker] worker "${def.name}": mcp_servers must be an array of server names ([] = broker only) — ignored`);
  }
  for (const [field, key] of [["allowed_tools", "WATCHDOG_ALLOWED_TOOLS"], ["disallowed_tools", "WATCHDOG_DISALLOWED_TOOLS"]]) {
    if (def[field] === undefined) continue;
    if (isRuleList(def[field])) out[key] = JSON.stringify(def[field]);
    else console.warn(`[claude-broker] worker "${def.name}": ${field} must be a non-empty array of tool names — ignored`);
  }
  const extra = def.guardrails?.extra_deny;
  if (extra !== undefined) {
    if (isDenyList(extra)) out.WATCHDOG_GUARDRAILS_EXTRA_DENY = JSON.stringify(extra);
    else console.warn(`[claude-broker] worker "${def.name}": guardrails.extra_deny must be an array of regex strings or { pattern, tool?, reason? } — ignored`);
  }
  const allowPush = def.guardrails?.allow_push_protected;
  if (allowPush === true) out.WATCHDOG_GUARDRAILS_ALLOW_PUSH_PROTECTED = "1";
  else if (allowPush !== undefined && allowPush !== false) console.warn(`[claude-broker] worker "${def.name}": guardrails.allow_push_protected must be a boolean — ignored`);
  const enabled = def.guardrails?.enabled;
  if (enabled === false) out.WATCHDOG_GUARDRAILS = "0";
  else if (enabled !== undefined && enabled !== true) console.warn(`[claude-broker] worker "${def.name}": guardrails.enabled must be a boolean — ignored`);
  return out;
}
// Broker-only credentials a spawned watchdog (and the sessions it launches) must never hold: ADMIN_SECRET
// unlocks exempt-channel purges, ORCHESTRATOR_TOKEN* the reserved orchestrator senders, VERIFIER_TOKEN* the
// verification stamp (POST /verifications). BROKER_SECRET stays.
const isBrokerOnlySecret = (k) => k === "ADMIN_SECRET" || /^(ORCHESTRATOR|VERIFIER)_TOKEN(_|$)/.test(k);
// Not a secret: the namespaces whose results the standalone verifier stamps, so their watchdogs do not verify.
// The broker's effective list (empty unless VERIFIER_TOKEN_SHA256 is set too), never the raw variable: a list
// without a hash would switch watchdog verification off while nothing else verifies.
const verifierNamespaces = () => (verifierTrust().enabled ? verifierTrust().namespaces.join(",") : "");
// Per entry only, never inherited from the broker env: the orchestrator-credential grant below.
const isEntryOnlyKey = (k) => k === "WATCHDOG_ORCH_CREDENTIAL" || k === "WATCHDOG_ORCH_CREDENTIAL_REFUSED";
export function spawnEnv(base = process.env) {
  return Object.fromEntries(Object.entries(base).filter(([k]) => !isBrokerOnlySecret(k) && !isEntryOnlyKey(k)));
}

// ── Headless orchestrator credential ─────────────────────────────────────────
// Entry "orchestrator_credential": true opts a watchdog-launched orchestrator into the identity and credential
// an interactive one has. Granted only when the entry's namespace manifest declares it with role "orchestrator"
// (matched on the entry's --inbox-channel, else its name): the session connects with
// role=orchestrator&ns=<ns>&as=<manifest name>, and in an ORCHESTRATOR_TRUST_NAMESPACES namespace
// WATCHDOG_ORCH_CREDENTIAL=1 tells watchdog.sh to read the token from its mode-600 file (never env or argv) into
// the session's MCP config and its own curl config, both in a 0700 dir under the guard base (WATCHDOG_GUARD_DIR).
// Any other entry carrying the key gets only WATCHDOG_ORCH_CREDENTIAL_REFUSED=<reason>, logged by broker and
// watchdog. Entries without the key get no key at all: their env is exactly what it was.
const entryInbox = (def) => {
  const a = (def.args || []).map(String), i = a.indexOf("--inbox-channel");
  return i >= 0 ? a[i + 1] : undefined;
};
export function orchestratorCredential(def) {
  if (def.orchestrator_credential === undefined) return { env: {}, status: null };
  const refuse = (why) => ({ env: { WATCHDOG_ORCH_CREDENTIAL_REFUSED: why }, status: `refused: ${why}` });
  if (def.orchestrator_credential !== true) return refuse("orchestrator_credential must be true");
  if (!def.ns) return refuse("entry has no ns");
  const m = getNamespace(def.ns);
  if (!m) return refuse(`no manifest registered for namespace '${def.ns}'`);
  const inbox = entryInbox(def);
  const decl = (inbox && [...m.workers.values()].find(w => w.inbox === inbox)) || m.workers.get(def.name);
  if (!decl) return refuse(`not declared in the '${def.ns}' manifest (inbox ${inbox || "-"}, name ${def.name})`);
  if (decl.role !== "orchestrator") return refuse(`manifest role is ${decl.role || "unset"} (worker '${decl.name}')`);
  const trusted = isTrustNamespace(def.ns);
  return {
    env: { WATCHDOG_ROLE: "orchestrator", WATCHDOG_AS: decl.name, WATCHDOG_ROLE_URL: "1", WATCHDOG_ORCH_CREDENTIAL: trusted ? "1" : "0" },
    status: trusted ? `granted: role=orchestrator as=${decl.name}`
                    : `identity only: role=orchestrator as=${decl.name} (namespace '${def.ns}' not in ORCHESTRATOR_TRUST_NAMESPACES, no token)`,
  };
}

// Everything per entry a spawn sets — always every key, so no value from the broker env leaks in.
const entryEnv = (def, model) => ({ ...modelRoutingEnv(def, model), ...entryToolsEnv(def), ...orchestratorCredential(def).env });

if (WORKERS_CONFIG) {
  console.log(`[claude-broker] WORKERS_CONFIG=${WORKERS_CONFIG} (hot-reload enabled)`);
  for (const w of sameModelWarnings()) console.warn(`[claude-broker] WARN model routing: ${w.message}`);
}

// name → { pid, proc, startedAt }
// Spawned watchdog processes are detached (own process group) so killing -pid kills the full tree.
const watchdogProcs = new Map();

const pidFilePath = (name) => `${WORKERS_LOG_DIR}/${name}.pid`;
// A deliberate stop (stop_worker / POST /workers/:name/stop) leaves <name>.stopped beside the pidfile
// until start_worker clears it, so the orchestration loop can tell it apart from a watchdog that fell over.
const stoppedFilePath = (name) => `${WORKERS_LOG_DIR}/${name}.stopped`;
function markStopped(name, via) {
  try {
    mkdirSync(WORKERS_LOG_DIR, { recursive: true });
    writeFileSync(stoppedFilePath(name), JSON.stringify({ at: new Date().toISOString(), via }) + "\n", { encoding: "utf8", mode: 0o600 });
  } catch (e) { console.warn(`[claude-broker] could not write stop marker for "${name}": ${e.message}`); }
}
// { at, via } if the worker was stopped on purpose and not started since, else null.
export function stoppedInfo(name) {
  let raw; try { raw = readFileSync(stoppedFilePath(name), "utf8"); } catch { return null; }
  try { const j = JSON.parse(raw); return { at: typeof j.at === "string" ? j.at : null, via: typeof j.via === "string" ? j.via : null }; }
  catch { return { at: null, via: null }; }
}

// A watchdog that should be running leaves <name>.running beside the pidfile: written by every successful
// start_worker (and seeded by the supervisor for a live watchdog that predates this file), removed only by
// stop_worker. It is the set the supervisor restores after a broker restart or a silent watchdog death
// (cb-2026-11-16-restart-keeps-watchdogs). { at, model, restarts: [epoch ms], down_since?, alerted_for?, last_error? }
const runningFilePath = (name) => `${WORKERS_LOG_DIR}/${name}.running`;
// The record, {} if the file exists but is unreadable, null if absent.
export function runningRecord(name) {
  let raw; try { raw = readFileSync(runningFilePath(name), "utf8"); } catch (e) { return e.code === "ENOENT" ? null : {}; }
  try { const j = JSON.parse(raw); return j && typeof j === "object" && !Array.isArray(j) ? j : {}; } catch { return {}; }
}
function writeRunning(name, rec) {
  try {
    mkdirSync(WORKERS_LOG_DIR, { recursive: true });
    const p = runningFilePath(name), tmp = `${p}.tmp-${process.pid}`;
    writeFileSync(tmp, JSON.stringify(rec) + "\n", { encoding: "utf8", mode: 0o600 });
    renameSync(tmp, p);
  } catch (e) { console.warn(`[claude-broker] could not write run marker for "${name}": ${e.message}`); }
}
const clearRunning = (name) => { if (WORKER_NAME_RE.test(String(name)) && !String(name).includes("..")) try { unlinkSync(runningFilePath(name)); } catch {} };
// Records that the "orchestrator watchdog down" alert went out for this down episode (keyed by down_since),
// in the file that holds the episode: .stopped for a deliberate stop, else .running. Survives a broker restart.
export function markDownAlerted(name, reason, downSince) {
  if (reason === "stopped") {
    let j = {}; try { j = JSON.parse(readFileSync(stoppedFilePath(name), "utf8")) || {}; } catch {}
    j.alerted_for = downSince;
    try { writeFileSync(stoppedFilePath(name), JSON.stringify(j) + "\n", { encoding: "utf8", mode: 0o600 }); } catch {}
    return;
  }
  const rec = runningRecord(name);
  if (rec) writeRunning(name, { ...rec, alerted_for: downSince });
}
const stoppedAlertedFor = (name) => { try { return JSON.parse(readFileSync(stoppedFilePath(name), "utf8")).alerted_for ?? null; } catch { return null; } };
function isAlive(pid) { try { process.kill(pid, 0); return true; } catch (e) { return e.code === "EPERM"; } }
// Detached watchdogs outlive a broker restart. Each subprocess spawn records its pid in
// WORKERS_LOG_DIR; at startup every pidfile whose process is still alive *and* still runs the
// watchdog binary is re-adopted, so list_workers/stop_worker keep working and start_worker
// cannot launch a duplicate next to the survivor. Stale pidfiles are removed.
export function adoptOrphanWatchdogs() {
  if (!WATCHDOG_BIN || WORKERS_TMUX_SESSION) return;
  let files = [];
  try { files = readdirSync(WORKERS_LOG_DIR).filter(f => f.endsWith(".pid")); } catch { return; }
  for (const f of files) {
    const name = f.slice(0, -4);
    const p = `${WORKERS_LOG_DIR}/${f}`;
    let pid = NaN; try { pid = parseInt(readFileSync(p, "utf8"), 10); } catch {}
    const cmd = Number.isInteger(pid) && pid > 1 && isAlive(pid)
      ? (spawnSync("ps", ["-o", "command=", "-p", String(pid)], { encoding: "utf8" }).stdout || "")
      : "";
    if (cmd.includes(basename(WATCHDOG_BIN))) {
      let startedAt = Date.now(); try { startedAt = statSync(p).mtimeMs; } catch {}
      watchdogProcs.set(name, { pid, startedAt, adopted: true });
      console.log(`[claude-broker] adopted running watchdog "${name}" (pid ${pid}) from ${p}`);
    } else {
      try { unlinkSync(p); } catch {}
    }
  }
}

// Expand ${VAR_NAME} placeholders in watchdog args using process.env, so the workers
// config can use ${REPO_ROOT}/backend instead of hardcoded absolute paths.
export function expandArgs(args) {
  return args.map(a => String(a).replace(/\$\{([^}]+)\}/g, (_, k) => process.env[k] ?? `\${${k}}`));
}

// "1" when adopt_namespace has adopted ns, else "0" (also for an entry with no ns) — read at every
// spawn, so adopt/revert needs no restart, and always set so no inherited value reaches the watchdog.
const nsAdopted = (ns) => (ns && stmtAdoptGet.get(ns)?.adopted ? "1" : "0");

// Shared watchdog spawn logic. Throws on failure; callers handle errors.
// model: optional model ID to pin for this watchdog's sessions.
// Precedence: explicit model arg > "model" field on the worker's config entry (both pinned) >
// the watchdog's per-session routing (see Model routing above).
function spawnWatchdogProc(def, { model } = {}) {
  model = model || def.model;
  assertSafeWorkerName(def.name);
  // spawn() reports a missing or non-executable binary asynchronously as an 'error' event;
  // check up front so the caller gets a clear tool error instead of a crash.
  try { accessSync(WATCHDOG_BIN, fsConstants.X_OK); }
  catch { throw new Error(`WATCHDOG_BIN is not an executable file: ${WATCHDOG_BIN}`); }
  mkdirSync(WORKERS_LOG_DIR, { recursive: true });
  const outFd = openSync(`${WORKERS_LOG_DIR}/${def.name}.out.log`, "a");
  const errFd = openSync(`${WORKERS_LOG_DIR}/${def.name}.err.log`, "a");
  // Give the watchdog the credentials it needs to reach an authenticated broker
  // (/inbox polling + heartbeat writes). Existing env values win if already set — except
  // WATCHDOG_NAMESPACE, which is always the config entry's ns (the watchdog derives the session's
  // MCP identity from it). WATCHDOG_ROLE_URL / WATCHDOG_ROLE_NAMESPACES (role= opt-in) ride along
  // in process.env. WATCHDOG_NS_ADOPTED is always set — the namespace's adoption state at this
  // moment (adopt_namespace), "0" with no ns — never an inherited value.
  const env = {
    ...spawnEnv(),
    BROKER_URL: process.env.BROKER_URL || `http://localhost:${PORT}`,
    BROKER_SECRET: process.env.BROKER_SECRET || SHARED_SECRET,
    ...(model ? { CLAUDE_MODEL: model } : {}),
    ...entryEnv(def, model),
    ...(def.ns ? { WATCHDOG_NAMESPACE: def.ns } : {}),
    WATCHDOG_NS_ADOPTED: nsAdopted(def.ns),
    VERIFIER_TRUST_NAMESPACES: verifierNamespaces(),
  };
  let proc;
  try {
    proc = spawn(WATCHDOG_BIN, expandArgs(def.args || []), { stdio: ["ignore", outFd, errFd], detached: true, env });
  } finally {
    closeSync(outFd);
    closeSync(errFd);
  }
  proc.unref();
  // Belt and braces: an unhandled 'error' event on a ChildProcess is an uncaught exception.
  proc.on("error", (e) => {
    console.error(`[claude-broker] watchdog "${def.name}" spawn error: ${e.message}`);
    watchdogProcs.delete(def.name);
  });
  proc.on("exit", (code) => {
    console.log(`[claude-broker] watchdog "${def.name}" exited (code ${code ?? "?"})`);
    watchdogProcs.delete(def.name);
    try { unlinkSync(pidFilePath(def.name)); } catch {}
    if (code === 0) clearRunning(def.name);   // a clean exit is the watchdog's own decision: do not supervise it back
  });
  watchdogProcs.set(def.name, { pid: proc.pid, proc, startedAt: Date.now() });
  try { writeFileSync(pidFilePath(def.name), `${proc.pid}\n`, "utf8"); } catch (e) { console.warn(`[claude-broker] could not write pidfile for "${def.name}": ${e.message}`); }
  console.log(`[claude-broker] started watchdog "${def.name}" (pid ${proc.pid}) → logs: ${WORKERS_LOG_DIR}/${def.name}.{out,err}.log`);
  return proc;
}

// ── tmux helpers (used only when WORKERS_TMUX_SESSION is set) ────────────────

let _tmuxEnvFlag = null;
function tmuxSupportsEnvFlag() {
  if (_tmuxEnvFlag !== null) return _tmuxEnvFlag;
  const out = (spawnSync(TMUX_BIN, ["-V"], { encoding: "utf8" }).stdout || "").trim(); // "tmux 3.6b"
  const m = out.match(/(\d+)\.(\d+)/);
  _tmuxEnvFlag = !!m && (Number(m[1]) > 3 || (Number(m[1]) === 3 && Number(m[2]) >= 2));
  return _tmuxEnvFlag;
}

function tmuxWindowExists(winName) {
  try {
    const r = spawnSync(TMUX_BIN, ["list-windows", "-t", WORKERS_TMUX_SESSION, "-F", "#{window_name}"], { encoding: "utf8" });
    return (r.stdout || "").split("\n").some(l => l.trim() === winName);
  } catch { return false; }
}

function tmuxPanePid(winName) {
  try {
    const r = spawnSync(TMUX_BIN, ["display-message", "-t", `${WORKERS_TMUX_SESSION}:${winName}`, "-p", "#{pane_pid}"], { encoding: "utf8" });
    const pid = parseInt((r.stdout || "").trim(), 10);
    return isNaN(pid) ? null : pid;
  } catch { return null; }
}

// Read path (GET /workers, list_workers, /dashboard): ONE async `tmux list-windows` gives every
// window → pane_pid of the session, shared by all defs, instead of a spawnSync per def (the live
// broker had ~200 defs, so each poll blocked the event loop for seconds). The snapshot is cached
// for TMUX_LIST_TTL_MS and concurrent callers share one in-flight call; start/stop invalidate it.
// A non-zero exit (no tmux server / no session) means nothing is running.
const TMUX_LIST_TTL_MS = 3000;
let _tmuxSnap = null;      // { takenAt, windows: Map(name → pid|null), reliable }
let _tmuxInflight = null;  // Promise of the snapshot being taken
let _tmuxGen = 0;          // bumped by invalidateTmuxCache so an older in-flight call is not cached
export function invalidateTmuxCache() { _tmuxSnap = null; _tmuxInflight = null; _tmuxGen++; }

function tmuxWindowSnapshot() {
  if (_tmuxSnap && Date.now() - _tmuxSnap.takenAt < TMUX_LIST_TTL_MS) return Promise.resolve(_tmuxSnap);
  if (_tmuxInflight) return _tmuxInflight;
  const gen = _tmuxGen, takenAt = Date.now();
  const p = new Promise((resolve) => {
    execFile(TMUX_BIN, ["list-windows", "-t", WORKERS_TMUX_SESSION, "-F", "#{window_name}\t#{pane_pid}"],
      { encoding: "utf8", timeout: 10000 }, (err, stdout) => {
        const windows = new Map();
        if (!err) {
          for (const line of String(stdout || "").split("\n")) {
            // Without a UTF-8 locale (launchd sets no LANG/LC_*) tmux prints the tab in the format as
            // "_", so the line reads "core_83729": the pid is then the digits after the LAST "_" (a name
            // may hold "_", a pid never does). Before this every worker listed as not running under
            // launchd while start_worker's own check saw it (cb-2026-11-15-workers-running-false).
            let tab = line.indexOf("\t");
            if (tab < 0) { const m = /_\d+\s*$/.exec(line); if (m) tab = m.index; }
            const name = (tab < 0 ? line : line.slice(0, tab)).trim();
            if (!name || windows.has(name)) continue;
            const pid = tab < 0 ? NaN : parseInt(line.slice(tab + 1).trim(), 10);
            windows.set(name, isNaN(pid) ? null : pid);
          }
        }
        // Timed out / killed: the listing says nothing about what runs, so do not drop in-memory entries.
        const snap = { takenAt, windows, reliable: !(err && (err.killed || err.signal)) };
        if (gen === _tmuxGen) { _tmuxInflight = null; if (snap.reliable) _tmuxSnap = snap; }
        resolve(snap);
      });
  });
  _tmuxInflight = p;
  return p;
}

function spawnWatchdogTmux(def, { model } = {}) {
  model = model || def.model;
  assertSafeWorkerName(def.name);
  // Ensure target session exists
  const hasSession = spawnSync(TMUX_BIN, ["has-session", "-t", WORKERS_TMUX_SESSION], { encoding: "utf8" });
  if (hasSession.status !== 0) {
    spawnSync(TMUX_BIN, ["new-session", "-d", "-s", WORKERS_TMUX_SESSION], { encoding: "utf8" });
  }
  const routing = entryEnv(def, model);
  const explicit = [
    ["BROKER_SECRET", SHARED_SECRET],
    ["BROKER_URL",    process.env.BROKER_URL || `http://localhost:${PORT}`],
    ["CLAUDE_BIN",    process.env.CLAUDE_BIN],
    ["CLAUDE_MODEL",  model || process.env.CLAUDE_MODEL],
    ["WATCHDOG_NAMESPACE", def.ns],
    ["WATCHDOG_NS_ADOPTED", nsAdopted(def.ns)],
    ["VERIFIER_TRUST_NAMESPACES", verifierNamespaces()],
    ...Object.entries(routing),
  ].filter(([, v]) => v);
  // Routing and tool keys are per entry: an empty one must not be refilled from the broker env below.
  const routingKeys = new Set(Object.keys(routing));
  // A tmux window does not inherit the broker's env (it gets the tmux server's), so every
  // WATCHDOG_* knob (WATCHDOG_REPO_ROOT, WATCHDOG_MCP_INHERIT, WATCHDOG_ROLE_URL, WATCHDOG_USAGE_DIR, …) is passed
  // explicitly — parity with the subprocess path's ...process.env. Explicit entries win, so
  // WATCHDOG_NAMESPACE is always the config entry's ns and WATCHDOG_NS_ADOPTED its adoption state.
  const explicitKeys = new Set(explicit.map(([k]) => k));
  const envParts = [
    ...explicit,
    ...Object.entries(process.env)
      .filter(([k, v]) => /^WATCHDOG_/.test(k) && v && !explicitKeys.has(k) && !routingKeys.has(k) && !isBrokerOnlySecret(k) && !isEntryOnlyKey(k))
      .sort(([a], [b]) => a.localeCompare(b)),
  ];
  const shellQ = v => "'" + String(v).replace(/'/g, "'\\''") + "'";
  const args = expandArgs(def.args || []);
  // Single-quote every arg (and the binary path) so shell metacharacters in worker
  // config / register_worker input can never break out of the tmux new-window command.
  const shellCmd = `${shellQ(WATCHDOG_BIN)} ${args.map(shellQ).join(" ")}`;
  // Credentials go through tmux's per-window environment (-e, tmux >= 3.2) rather than a
  // KEY=VALUE prefix on the shell command, which would leave the secret in the pane's start
  // command (`tmux list-windows -F '#{pane_start_command}'`). Older tmux falls back to the
  // prefix with a warning.
  let tmuxArgs;
  if (tmuxSupportsEnvFlag()) {
    tmuxArgs = ["new-window", "-t", WORKERS_TMUX_SESSION, "-n", def.name, ...envParts.flatMap(([k, v]) => ["-e", `${k}=${v}`]), shellCmd];
  } else {
    console.warn(`[claude-broker] tmux < 3.2: passing worker credentials on the command line (visible in the pane start command). Upgrade tmux to avoid this.`);
    const envPrefix = envParts.map(([k, v]) => `${k}=${shellQ(v)}`).join(" ") + (envParts.length ? " " : "");
    tmuxArgs = ["new-window", "-t", WORKERS_TMUX_SESSION, "-n", def.name, `${envPrefix}${shellCmd}`];
  }
  // The pane's output goes to <name>.tmux.log (previous run kept as .tmux.log.1): a tmux pane closes with its
  // process, so without this a watchdog that dies on its own leaves no trace of why.
  const paneLog = resolvePath(WORKERS_LOG_DIR, `${def.name}.tmux.log`);
  try { mkdirSync(WORKERS_LOG_DIR, { recursive: true }); renameSync(paneLog, `${paneLog}.1`); } catch {}
  const r = spawnSync(TMUX_BIN, tmuxArgs, { encoding: "utf8" });
  invalidateTmuxCache();
  if (r.status !== 0) throw new Error((r.stderr || "").trim() || "tmux new-window failed");
  const pp = spawnSync(TMUX_BIN, ["pipe-pane", "-o", "-t", `${WORKERS_TMUX_SESSION}:${def.name}`, `cat >> ${shellQ(paneLog)}`], { encoding: "utf8" });
  if (pp.status !== 0) console.warn(`[claude-broker] tmux pipe-pane for "${def.name}" failed: ${(pp.stderr || "").trim() || "unknown error"}`);
  const pid = tmuxPanePid(def.name);
  watchdogProcs.set(def.name, { pid, startedAt: Date.now(), tmux: true });
  console.log(`[claude-broker] started watchdog "${def.name}" in tmux ${WORKERS_TMUX_SESSION}:${def.name} (pid ${pid})`);
  return { pid };
}

// ── Worker lifecycle (shared by MCP tools and REST routes) ───────────────────
// Both surfaces must agree on tmux vs subprocess mode — the dashboard buttons call
// the REST routes, so a REST-only subprocess spawn in tmux mode would duplicate a
// worker already running in a tmux window and never be stoppable.

class WorkerError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

// Returns { pid, startedAt, tmux } if running, else null. Reconciles the in-memory map in tmux mode.
export function workerRunningInfo(name) {
  if (WORKERS_TMUX_SESSION) {
    if (!tmuxWindowExists(name)) { watchdogProcs.delete(name); return null; }
    const entry = watchdogProcs.get(name);
    return { pid: tmuxPanePid(name), startedAt: entry?.startedAt ?? null, tmux: true };
  }
  const entry = watchdogProcs.get(name);
  if (!entry) return null;
  // Adopted entries have no ChildProcess handle, so there is no 'exit' event — poll instead.
  if (entry.adopted && !isAlive(entry.pid)) {
    watchdogProcs.delete(name);
    try { unlinkSync(pidFilePath(name)); } catch {}
    return null;
  }
  return { pid: entry.pid, startedAt: entry.startedAt, tmux: false };
}

// Batch form for the read paths: Map(name → workerRunningInfo-shaped info | null). In tmux mode it
// costs at most one async tmux spawn for all names (0 inside the TTL); pid-file mode is the sync code.
export async function workerRunningInfos(names) {
  const out = new Map();
  if (!WORKERS_TMUX_SESSION) { for (const n of names) out.set(n, workerRunningInfo(n)); return out; }
  const snap = await tmuxWindowSnapshot();
  for (const n of names) {
    if (out.has(n)) continue;
    const entry = watchdogProcs.get(n);
    if (!snap.windows.has(n)) {
      // Reconcile like workerRunningInfo, but never drop an entry started after the snapshot was taken.
      if (snap.reliable && entry && !(entry.startedAt > snap.takenAt)) watchdogProcs.delete(n);
      out.set(n, null);
      continue;
    }
    out.set(n, { pid: snap.windows.get(n), startedAt: entry?.startedAt ?? null, tmux: true });
  }
  return out;
}

// Returns { pid, tmux, already } — already=true means it was running and nothing was spawned.
// restarts: the supervisor's restart timestamps carried into the new run marker (a manual start resets them).
// carry: the down episode (down_since / alerted_for) a supervisor restart keeps until the watchdog is seen
// live by a later pass, so a crash loop raises one alert, not one per hour.
export function startWorker(name, { model, restarts, carry } = {}) {
  if (!WATCHDOG_BIN) throw new WorkerError(503, "WATCHDOG_BIN not configured on broker — cannot start workers.");
  const def = loadWorkerDefs().find(w => w.name === name);
  if (!def) throw new WorkerError(404, `Worker "${name}" not found in config. Use list_workers to see available workers.`);
  try { unlinkSync(stoppedFilePath(name)); } catch {}
  const running = workerRunningInfo(name);
  const marker = () => isOneShot(def) || writeRunning(name, { at: new Date().toISOString(), model: model || null, restarts: Array.isArray(restarts) ? restarts : [], ...(carry || {}) });
  if (running) {
    if (!runningRecord(name)) marker();
    return { pid: running.pid, tmux: running.tmux, already: true };
  }
  const cred = orchestratorCredential(def).status;
  if (cred) (cred.startsWith("refused") ? console.warn : console.log)(`[claude-broker] orchestrator_credential for "${name}": ${cred}`);
  const extra = cred ? { orchestrator_credential: cred } : {};
  try {
    if (WORKERS_TMUX_SESSION) {
      const { pid } = spawnWatchdogTmux(def, { model });
      marker();
      return { pid, tmux: true, already: false, ...extra };
    }
    const proc = spawnWatchdogProc(def, { model });
    marker();
    return { pid: proc.pid, tmux: false, already: false, ...extra };
  } catch (e) {
    throw new WorkerError(500, `Failed to start "${name}": ${e.message}`);
  }
}

// Returns { pid, tmux }. Throws WorkerError(404) if not running, (500) if the kill failed.
// via ("mcp" | "rest") is recorded in the stop marker.
// A stop request always clears the run marker (even on 404): the caller wants it down, so the supervisor
// must not bring it back.
export function stopWorker(name, { via = "mcp" } = {}) {
  clearRunning(name);
  if (WORKERS_TMUX_SESSION) {
    if (!tmuxWindowExists(name)) {
      watchdogProcs.delete(name);
      throw new WorkerError(404, `Worker "${name}" is not running (no tmux window found in ${WORKERS_TMUX_SESSION}).`);
    }
    const pid = tmuxPanePid(name);
    const r = spawnSync(TMUX_BIN, ["kill-window", "-t", `${WORKERS_TMUX_SESSION}:${name}`], { encoding: "utf8" });
    invalidateTmuxCache();
    watchdogProcs.delete(name);
    if (r.status !== 0) throw new WorkerError(500, `tmux kill-window failed: ${(r.stderr || "").trim() || "unknown error"}`);
    markStopped(name, via);
    console.log(`[claude-broker] stopped watchdog "${name}" via tmux kill-window`);
    return { pid, tmux: true };
  }
  const entry = watchdogProcs.get(name);
  if (!entry) throw new WorkerError(404, `Worker "${name}" is not running.`);
  watchdogProcs.delete(name);
  try {
    process.kill(-entry.pid, "SIGTERM"); // kill entire process group (watchdog + in-flight claude)
  } catch (e) {
    throw new WorkerError(500, `kill failed: ${e.message}`);
  }
  try { unlinkSync(pidFilePath(name)); } catch {}
  markStopped(name, via);
  console.log(`[claude-broker] stopped watchdog "${name}" (pid ${entry.pid})`);
  return { pid: entry.pid, tmux: false };
}

// ── Supervisor (cb-2026-11-16-restart-keeps-watchdogs) ───────────────────────
// Runs at broker startup and every WATCHDOG_SUPERVISE_MS (server.js). For every config entry:
//   live, no .running, no .stopped → seed .running (a watchdog started before the marker existed)
//   dead, .running, no .stopped    → restart it with its recorded model, at most SUPERVISE_CAP per hour
// Only stop_worker / POST /workers/:name/stop is a deliberate stop. A window killed by hand (tmux kill-window)
// comes back within one pass; WATCHDOG_SUPERVISE_MS=0 turns supervision off.
// Returns { restarted, seeded, down }: down lists orchestrator entries (isOrchDef, with an ns) still not running
// after the pass that the broker has reason to expect running (a .running or .stopped marker); an entry never
// started through the broker is not supervised and not reported. alerted = the alert for this down episode
// already went out (markDownAlerted).
// A --once entry runs one session and exits by design: never supervised.
const isOneShot = (def) => (def.args || []).some(a => String(a) === "--once");
export const SUPERVISE_CAP = 3;
const SUPERVISE_WINDOW_MS = 3600_000;
let _superviseBusy = false;
export async function superviseWatchdogs({ now = Date.now() } = {}) {
  const out = { restarted: [], seeded: [], down: [] };
  if (!WATCHDOG_BIN || _superviseBusy) return out;
  _superviseBusy = true;
  try {
    const defs = loadWorkerDefs().filter(d => WORKER_NAME_RE.test(d.name) && !d.name.includes("..") && !isOneShot(d));
    let live;
    if (WORKERS_TMUX_SESSION) {
      invalidateTmuxCache();
      const snap = await tmuxWindowSnapshot();
      if (!snap.reliable) return out;   // tmux timed out: says nothing about what runs, so restart nothing
      live = (n) => snap.windows.has(n);
    } else live = (n) => !!workerRunningInfo(n);
    const iso = new Date(now).toISOString();
    for (const def of defs) {
      const name = def.name;
      const rec = runningRecord(name);
      const stopped = stoppedInfo(name);
      if (live(name)) {
        if (!rec && !stopped) { writeRunning(name, { at: iso, model: null, restarts: [], seeded: true }); out.seeded.push(name); }
        else if (rec && (rec.down_since || rec.alerted_for)) {
          const { down_since, alerted_for, ...rest } = rec;   // up again: re-arm the alert
          writeRunning(name, rest);
        }
        continue;
      }
      let reason, downSince, alertedFor;
      if (stopped) {
        reason = "stopped"; downSince = stopped.at || "stopped"; alertedFor = stoppedAlertedFor(name);
      } else if (rec) {
        const recent = (Array.isArray(rec.restarts) ? rec.restarts : []).filter(t => typeof t === "number" && now - t < SUPERVISE_WINDOW_MS);
        const next = { ...rec, restarts: recent, down_since: rec.down_since || iso };
        if (recent.length < SUPERVISE_CAP) {
          recent.push(now);
          try {
            const r = startWorker(name, { model: typeof rec.model === "string" && rec.model ? rec.model : undefined, restarts: recent,
                                     carry: { down_since: next.down_since, ...(next.alerted_for ? { alerted_for: next.alerted_for } : {}) } });
            if (!r.already) {
              console.log(`[claude-broker] supervisor: restarted watchdog "${name}" (was dead, last start ${rec.at || "?"}; ${recent.length}/${SUPERVISE_CAP} this hour)`);
              out.restarted.push(name);
            }
            continue;
          } catch (e) {
            console.warn(`[claude-broker] supervisor: restart of watchdog "${name}" failed: ${e.message}`);
            next.last_error = String(e.message).slice(0, 300);
            reason = "restart-failed";
          }
        } else {
          if (!rec.down_since) console.warn(`[claude-broker] supervisor: watchdog "${name}" died ${SUPERVISE_CAP} times within an hour — not restarting it again before ${new Date(recent[0] + SUPERVISE_WINDOW_MS).toISOString()}`);
          reason = "restart-cap";
        }
        writeRunning(name, next);
        downSince = next.down_since; alertedFor = next.alerted_for ?? null;
      } else continue;   // never started through the broker (or stopped and since forgotten): not supervised
      if (isOrchDef(def) && def.ns) {
        out.down.push({ name, ns: def.ns, inbox: entryInbox(def) || null, reason, down_since: downSince,
                        stopped: stopped || null, alerted: alertedFor === downSince });
      }
    }
    return out;
  } finally { _superviseBusy = false; }
}
