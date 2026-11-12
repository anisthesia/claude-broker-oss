// Headless orchestrator credential (core 0a569c2): an entry with "orchestrator_credential": true whose namespace
// manifest declares it with role "orchestrator" gets role=orchestrator&as=<manifest name> and, in an
// ORCHESTRATOR_TRUST_NAMESPACES namespace, the X-Orchestrator-Token header read from WATCHDOG_ORCH_TOKEN_FILE.
//
// Runs the real watchdog.sh (as WATCHDOG_BIN of a scratch broker with orchestrator trust on, and directly) against a
// stub `claude` that dumps its argv, env, a ps snapshot and its MCP config, then tries a write as 'orchestrator'
// with exactly the headers that config carries. Scratch broker, temp token file: never the real
// ~/.config/claude-broker/orchestrator.token, never the live broker.
//
//   - opted-in orchestrator entry (start_worker): URL role=orchestrator&ns=<ns>&as=orchestrator, MCP config in a
//     0700 dir / 0600 file carrying Authorization + X-Orchestrator-Token, broker log says "granted", the write as
//     orchestrator is accepted, the token is in no argv, env or ps line, the dir is gone after the session
//   - token file refused when mode is not 600, when a symlink, when inside the work dir/repo, when missing: the
//     session still runs (identity, no token), its write as orchestrator is rejected, the log says why
//   - a worker entry (manifest role worker) with the key: broker log "refused", no role/token, write rejected
//   - an entry without the key: no WATCHDOG_ORCH_* / role / as in its session, no token, nothing logged
//   - an entry in a namespace without a manifest: refused
//
// Requires nothing running (it starts its own scratch broker); never touches claude or the network.

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { spawn } from "child_process";
import { createHash } from "crypto";
import { mkdtempSync, mkdirSync, writeFileSync, chmodSync, existsSync, readFileSync, readdirSync, rmSync, symlinkSync, statSync } from "fs";
import { tmpdir } from "os";
import { dirname, join } from "path";
import { fileURLToPath } from "url";
import { startScratchBroker } from "./test-lib-broker.js";

const ROOT = dirname(fileURLToPath(import.meta.url));
const TAG  = Date.now().toString(36);
const NS   = `hoc${TAG}`;
const NS2  = `hon${TAG}`;               // no manifest
const TOKEN = `orch-tok-${TAG}-${"x".repeat(24)}`;
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

let passed = 0, failed = 0;
function expect(cond, label, detail) {
  if (cond) { passed++; console.log(`  ✓ ${label}`); return true; }
  failed++; console.error(`  ✗ ${label}`); if (detail !== undefined) console.error(`     detail: ${String(typeof detail === "string" ? detail : JSON.stringify(detail)).slice(0, 700)}`);
  process.exitCode = 1; return false;
}

// Stub claude. cwd is the entry's work dir: everything it records goes to ./dump (last line "done=1").
function writeFakeClaude(dir) {
  const bin = join(dir, "fake-claude");
  writeFileSync(bin, `#!/usr/bin/env bash
if [[ "\${1:-}" == "--help" ]]; then echo "  --strict-mcp-config   Only use MCP servers from --mcp-config"; exit 0; fi
d="$PWD"
cfg=""; i=1; while [[ $i -le $# ]]; do [[ "\${!i}" == "--mcp-config" ]] && { j=$((i+1)); cfg="\${!j}"; }; i=$((i+1)); done
env > "$d/env.txt"; ps -ww -axo command > "$d/ps.txt"; echo "$*" > "$d/argv.txt"
{
  echo "cfgpath=$cfg"
  if [[ -n "$cfg" ]]; then
    cp "$cfg" "$d/mcp.json"
    echo "cfgmode=$(stat -f %Lp "$cfg" 2>/dev/null || stat -c %a "$cfg")"
    echo "dirmode=$(stat -f %Lp "$(dirname "$cfg")" 2>/dev/null || stat -c %a "$(dirname "$cfg")")"
    tok=$(sed -n 's/.*"X-Orchestrator-Token":"\\([^"]*\\)".*/\\1/p' "$cfg")
  fi
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BROKER_URL/messages" -H "Authorization: Bearer $BROKER_SECRET" \\
    \${tok:+-H "X-Orchestrator-Token: $tok"} -H 'content-type: application/json' \\
    -d '{"channel":"${NS}-status","sender":"orchestrator","content":"{\\"type\\":\\"status\\",\\"task_id\\":\\"hoc-probe\\",\\"subject\\":\\"probe\\"}"}')
  echo "postcode=$code"
  echo "done=1"
} > "$d/dump"
exit 0
`);
  chmodSync(bin, 0o755);
  return bin;
}

function parseDump(p) {
  const out = {};
  if (!existsSync(p)) return out;
  for (const line of readFileSync(p, "utf8").split("\n")) { const i = line.indexOf("="); if (i > 0) out[line.slice(0, i)] = line.slice(i + 1); }
  return out;
}
const read = (p) => (existsSync(p) ? readFileSync(p, "utf8") : "");

// What a session left behind in its work dir.
function session(workDir) {
  const d = parseDump(join(workDir, "dump"));
  let mcp = null; try { mcp = JSON.parse(read(join(workDir, "mcp.json"))); } catch {}
  const b = mcp?.mcpServers?.broker;
  return { d, url: b?.url || "", headers: b?.headers || {}, env: read(join(workDir, "env.txt")), ps: read(join(workDir, "ps.txt")), argv: read(join(workDir, "argv.txt")) };
}
const leaks = (s) => ({ argv: s.argv.includes(TOKEN), env: s.env.includes(TOKEN), ps: s.ps.includes(TOKEN) });

async function until(fn, ms = 60000) { const t = Date.now(); while (Date.now() - t < ms) { if (fn()) return true; await sleep(150); } return false; }

async function main() {
  const tmp = mkdtempSync(join(tmpdir(), "hoc-"));
  const guard = join(tmp, "guard");
  const tokDir = join(tmp, "tok"); mkdirSync(tokDir, { mode: 0o700 });
  const goodTok = join(tokDir, "orchestrator.token");
  writeFileSync(goodTok, TOKEN + "\n"); chmodSync(goodTok, 0o600);
  const fake = writeFakeClaude(tmp);
  const bsecret = `hoc-${TAG}-secret`, admin = `hoc-${TAG}-admin`;
  const mkWork = (name) => { const d = join(tmp, name); mkdirSync(d); writeFileSync(join(d, "CLAUDE.md"), "# stub\n"); return d; };
  const W = Object.fromEntries(["orch", "core", "plain", "nomf"].map(n => [n, mkWork(n)]));
  const entryArgs = (n, ns, inbox) => [n, "--work-dir", W[n], "--inbox-channel", `${ns}-${inbox}`, "--once"];
  const cfgPath = join(tmp, "workers.json");
  writeFileSync(cfgPath, JSON.stringify([
    { name: "hoc-orch", ns: NS, args: entryArgs("orch", NS, "orchestrator"), orchestrator_credential: true },
    { name: "hoc-core", ns: NS, args: entryArgs("core", NS, "core"), orchestrator_credential: true },       // a worker: refused
    { name: "hoc-plain", ns: NS, args: entryArgs("plain", NS, "orchestrator") },                             // no key
    { name: "hoc-nomf", ns: NS2, args: entryArgs("nomf", NS2, "orchestrator"), orchestrator_credential: true }, // no manifest
  ]));

  const baseEnv = Object.fromEntries(Object.entries(process.env).filter(([k]) =>
    !/^(WATCHDOG|BROKER|ORCHESTRATOR|VERIFIER|RUNNER)_?/.test(k) && !["PORT", "DB_PATH", "ADMIN_SECRET", "SHARED_SECRET", "CLAUDE_BIN", "NODE_BIN"].includes(k)));
  let log = "";
  const h = await startScratchBroker({ root: ROOT, onData: d => { log += d; }, env: (port) => ({ ...baseEnv, DOTENV_CONFIG_PATH: "/dev/null", PORT: String(port), DB_PATH: join(tmp, "b.db"),
    SHARED_SECRET: bsecret, BROKER_SECRET: bsecret, ADMIN_SECRET: admin, PRUNE_EXEMPT: "",
    ORCHESTRATOR_TRUST_NAMESPACES: NS, ORCHESTRATOR_TOKEN_SHA256: createHash("sha256").update(TOKEN).digest("hex"),
    WATCHDOG_BIN: join(ROOT, "watchdog.sh"), WORKERS_CONFIG: cfgPath, WORKERS_LOG_DIR: join(tmp, "logs"), WORKERS_TMUX_SESSION: "", TMUX_BIN: "",
    CLAUDE_BIN: fake, NODE_BIN: process.execPath, WATCHDOG_GUARD_DIR: guard, WATCHDOG_ORCH_TOKEN_FILE: goodTok, WATCHDOG_JITTER_MAX: "0",
    WATCHDOG_USAGE_DIR: join(tmp, "usage"), RUNNER_USAGE_DIR: join(tmp, "usage") }) });
  const { proc: broker, base } = h;
  const rest = (path, method = "GET", body, headers = {}) => fetch(`${base}${path}`, { method, headers: { authorization: `Bearer ${bsecret}`, "content-type": "application/json", ...headers }, body: body && JSON.stringify(body) });
  const seed = (ns, inbox) => rest("/messages", "POST", { channel: `${ns}-${inbox}`, sender: "seed", content: JSON.stringify({ type: "task", task_id: `${ns}-2026-11-12-x`, from: "seed", to: inbox, subject: "go", body: "go" }) });
  try {
    expect(true, "scratch broker started (orchestrator trust on)");
    const h0 = await (await fetch(`${base}/health`)).json();
    expect(h0.orchestrator_trust?.enabled && h0.orchestrator_trust.namespaces.includes(NS), "broker enforces the orchestrator credential for the test namespace", h0.orchestrator_trust);

    // Manifest: orchestrator + core worker. register_namespace on a guarded namespace needs the admin token.
    const transport = new StreamableHTTPClientTransport(new URL(`${base}/mcp?role=admin`), { requestInit: { headers: { Authorization: `Bearer ${bsecret}` } } });
    const client = new Client({ name: "hoc", version: "1.0.0" });
    await client.connect(transport);
    const manifest = { ns: NS, version: "3.0", strict: false,
      workers: [{ name: "orchestrator", inbox: `${NS}-orchestrator`, role: "orchestrator" }, { name: "core", inbox: `${NS}-core`, role: "worker" }],
      channels: [{ name: `${NS}-status`, kind: "status", types: ["status", "result", "question", "task"] }] };
    const reg = await client.callTool({ name: "register_namespace", arguments: { manifest: JSON.stringify(manifest), admin_token: admin } });
    const regText = reg.content?.[0]?.text ?? "";
    await client.close();
    if (!expect(!reg.isError, "manifest registered", regText)) return;

    // The reserved-sender guard itself, so the cases below mean something.
    const noTok = await rest("/messages", "POST", { channel: `${NS}-status`, sender: "orchestrator", content: "{}" });
    const withTok = await rest("/messages", "POST", { channel: `${NS}-status`, sender: "orchestrator", content: "{}" }, { "x-orchestrator-token": TOKEN });
    expect(noTok.status >= 400 && withTok.ok, "baseline: a write as 'orchestrator' needs the token (rejected without, accepted with)", `${noTok.status}/${withTok.status}`);

    const start = async (name, ns, inbox) => {
      await seed(ns, inbox);
      const r = await rest(`/workers/${name}/start`, "POST", {});
      const body = await r.json().catch(() => ({}));
      const wd = W[name.replace("hoc-", "")];
      const done = await until(() => parseDump(join(wd, "dump")).done === "1");
      const alive = () => { try { process.kill(body.pid, 0); return true; } catch { return false; } };
      await until(() => !alive(), 60000); // the watchdog's exit cleanup (--once ends it after the session)
      return { status: r.status, body, done, wd, s: session(wd) };
    };
    const orchDirs = () => (existsSync(guard) ? readdirSync(guard).filter(n => /-orch-/.test(n)) : []);

    // ── 1. opted-in orchestrator entry ─────────────────────────────────────────
    console.log("\n── opted-in orchestrator entry (start_worker) ──");
    const a = await start("hoc-orch", NS, "orchestrator");
    expect(a.status === 200 && a.done, "start_worker spawned the real watchdog; the stub session ran", `${a.status} ${JSON.stringify(a.body)} ${log.slice(-400)}`);
    // Divergence from core's result #207661 (posted as a finding): the status is only in the broker log, not in the reply.
    expect(/orchestrator_credential for "hoc-orch": granted: role=orchestrator as=orchestrator/.test(log), "broker logs: orchestrator_credential granted", log.slice(-500));
    expect(a.s.url.includes(`/mcp?role=orchestrator&ns=${NS}&as=orchestrator`), "MCP URL carries role=orchestrator&ns=<ns>&as=<manifest orchestrator>", a.s.url);
    expect(a.s.headers["X-Orchestrator-Token"] === TOKEN && a.s.headers.Authorization === `Bearer ${bsecret}`, "MCP config carries Authorization and X-Orchestrator-Token", Object.keys(a.s.headers).join(","));
    expect(a.s.d.cfgmode === "600" && a.s.d.dirmode === "700", "config file is mode 600 in a 0700 dir", `${a.s.d.cfgmode}/${a.s.d.dirmode}`);
    expect(a.s.d.cfgpath?.startsWith(guard + "/") && /-orch-/.test(a.s.d.cfgpath), "config lives in <WATCHDOG_GUARD_DIR>/<as>-orch-XXXXXX, not /tmp", a.s.d.cfgpath);
    expect(a.s.d.postcode === "200", "the session's write as 'orchestrator' is accepted by the trust broker", a.s.d.postcode);
    const lk = leaks(a.s);
    expect(!lk.argv && !lk.env && !lk.ps, "token appears in no argv, env or process list of the session", lk);
    expect(/WATCHDOG_ORCH_CREDENTIAL=1/.test(a.s.env) && /WATCHDOG_AS=orchestrator/.test(a.s.env) && !a.s.env.includes("WATCHDOG_ORCH_TOKEN="), "env carries the switch and identity, never the token itself");
    expect(orchDirs().length === 0, "the 0700 dir is removed when the watchdog exits", orchDirs());
    expect(!read(join(tmp, "logs", "hoc-orch.log")).includes(TOKEN) && !log.includes(TOKEN), "token is not in the worker log or the broker log");

    // ── 2. refusal cases (watchdog run directly, same trust broker) ────────────
    console.log("\n── token file refusals: the session runs without the token ──");
    const direct = async (label, tokenFile, work) => {
      await seed(NS, "orchestrator");
      const wd = mkWork(work);
      const env = { ...baseEnv, BROKER_URL: base, BROKER_SECRET: bsecret, CLAUDE_BIN: fake, NODE_BIN: process.execPath, WATCHDOG_JITTER_MAX: "0",
        WATCHDOG_USAGE_DIR: join(tmp, "usage"), WATCHDOG_GUARD_DIR: guard, WATCHDOG_NAMESPACE: NS, WATCHDOG_ROLE: "orchestrator", WATCHDOG_AS: "orchestrator",
        WATCHDOG_ROLE_URL: "1", WATCHDOG_ORCH_CREDENTIAL: "1", WATCHDOG_ORCH_TOKEN_FILE: tokenFile(wd) };
      const out = await new Promise((resolve) => {
        const p = spawn("bash", [join(ROOT, "watchdog.sh"), "orch", "--work-dir", wd, "--inbox-channel", `${NS}-orchestrator`, "--once"], { env });
        let o = ""; p.stdout.on("data", d => { o += d; }); p.stderr.on("data", d => { o += d; });
        const t = setTimeout(() => p.kill("SIGTERM"), 90_000);
        p.on("exit", () => { clearTimeout(t); resolve(o); });
      });
      const s = session(wd);
      expect(s.d.done === "1", `${label}: the session still ran`, out.slice(-500));
      expect(s.url.includes("role=orchestrator") && !("X-Orchestrator-Token" in s.headers) && !s.ps.includes(TOKEN) && !s.env.includes(TOKEN), `${label}: no token in the config, env or ps`, s.headers);
      expect(s.d.postcode && s.d.postcode !== "200" && Number(s.d.postcode) >= 400, `${label}: its write as 'orchestrator' is rejected`, s.d.postcode);
      expect(orchDirs().length === 0, `${label}: no 0700 dir left behind`, orchDirs());
      return out;
    };
    const mode644 = join(tokDir, "mode644.token"); writeFileSync(mode644, TOKEN + "\n"); chmodSync(mode644, 0o644);
    let out = await direct("mode 644", () => mode644, "d-mode");
    expect(/refused: token file .* has mode 644, needs 600/.test(out), "mode 644: log says 'has mode 644, needs 600'", out.split("\n").filter(l => /refus|token/i.test(l)).join(" | "));
    const link = join(tokDir, "link.token"); symlinkSync(goodTok, link);
    out = await direct("symlink", () => link, "d-link");
    expect(/refused: token file .* is not a regular file \(symlinks refused\)/.test(out), "symlink: log says symlinks refused", out.split("\n").filter(l => /refus|token/i.test(l)).join(" | "));
    out = await direct("inside the work dir", (wd) => { const f = join(wd, "orchestrator.token"); writeFileSync(f, TOKEN + "\n"); chmodSync(f, 0o600); return f; }, "d-inside");
    expect(/refused: token file .* is inside /.test(out), "inside the work dir/repo: log says 'is inside'", out.split("\n").filter(l => /refus|token/i.test(l)).join(" | "));
    out = await direct("missing file", () => join(tokDir, "nope.token"), "d-missing");
    expect(/refused: token file .* not found/.test(out), "missing file: log says not found");
    out = await direct("relative path", () => "orchestrator.token", "d-rel");
    expect(/refused: token file .* is not an absolute path/.test(out), "relative path: log says not an absolute path");

    // ── 3. worker entry carrying the key ───────────────────────────────────────
    console.log("\n── worker entry with the key is refused ──");
    const w = await start("hoc-core", NS, "core");
    expect(w.status === 200 && w.done, "start_worker still launches the worker entry", `${w.status} ${JSON.stringify(w.body)}`);
    expect(/orchestrator_credential for "hoc-core": refused: manifest role is worker/.test(log), "broker logs: refused, manifest role is worker", log.slice(-400));
    expect(!w.s.url.includes("role=orchestrator") && !("X-Orchestrator-Token" in w.s.headers) && !leaks(w.s).env && !leaks(w.s).ps, "its session has no orchestrator role and no token", { url: w.s.url, h: Object.keys(w.s.headers) });
    expect(/WATCHDOG_ORCH_CREDENTIAL_REFUSED=manifest role is worker/.test(w.s.env) && !/WATCHDOG_ORCH_CREDENTIAL=1/.test(w.s.env), "env carries only the REFUSED reason, not the grant");
    expect(w.s.d.postcode && Number(w.s.d.postcode) >= 400, "its write as 'orchestrator' is rejected", w.s.d.postcode);
    expect(orchDirs().length === 0, "no 0700 dir created for the refused worker", orchDirs());
    const n = await start("hoc-nomf", NS2, "orchestrator");
    expect(/orchestrator_credential for "hoc-nomf": refused: no manifest registered for namespace/.test(log), "entry in a namespace with no manifest: refused", log.slice(-400));
    expect(!JSON.stringify(n.s.headers).includes("X-Orchestrator-Token") && !leaks(n.s).env, "…and its session has no token");

    // ── 4. an entry without the key is unchanged ───────────────────────────────
    console.log("\n── entry without the key: unchanged ──");
    const p = await start("hoc-plain", NS, "orchestrator");
    expect(p.status === 200 && p.done, "start_worker launched the plain entry", `${p.status}`);
    expect(!/orchestrator_credential for "hoc-plain"/.test(log), "broker logs nothing about orchestrator_credential for it", log.slice(-300));
    expect(!/WATCHDOG_ORCH_CREDENTIAL|WATCHDOG_AS=|WATCHDOG_ROLE=|WATCHDOG_ROLE_URL=|WATCHDOG_ORCH_TOKEN/.test(p.s.env.replace(/WATCHDOG_ORCH_TOKEN_FILE=.*/g, "")), "env has no WATCHDOG_ORCH_CREDENTIAL(_REFUSED), AS, ROLE or ROLE_URL", p.s.env.split("\n").filter(l => /ORCH|WATCHDOG_(AS|ROLE)/.test(l)).join(","));
    expect(p.s.url.endsWith(`/mcp?ns=${NS}&as=orchestrator`) && !("X-Orchestrator-Token" in p.s.headers), "URL is the plain ns&as form and has no token header", p.s.url);
    expect(Number(p.s.d.postcode) >= 400, "its write as 'orchestrator' is rejected (no credential)", p.s.d.postcode);
    expect(orchDirs().length === 0 && !leaks(p.s).ps, "no 0700 dir, no token in ps");
  } finally {
    broker.kill("SIGTERM");
    await sleep(300);
    rmSync(tmp, { recursive: true, force: true });
  }
}

main().then(() => {
  console.log(`\n[headless-orch-credential] ${passed} passed, ${failed} failed — ${failed ? "FAIL" : "OK"}`);
}).catch(e => { console.error("[headless-orch-credential] FAIL:", e); process.exit(1); });
