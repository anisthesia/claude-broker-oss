#!/usr/bin/env node
// Installs hooks/orchestrator-rotation.mjs into an orchestrator directory's .claude/settings.local.json
// (per machine: the command carries absolute paths). Idempotent: entries whose command runs
// orchestrator-rotation.mjs are replaced, everything else in the file is kept.
//
//   node hooks/install-orchestrator-hooks.mjs <dir> --ns <ns> [--as orchestrator] [--always] [--node <bin>] [--remove]
//
// --always: the directory only ever hosts the orchestrator (orchestrators/<name>/); without it the hook
// waits until the session dispatches before measuring (repo roots used for ad-hoc sessions too).
import { readFileSync, writeFileSync, mkdirSync, existsSync } from "fs";
import { dirname, join, resolve } from "path";
import { fileURLToPath } from "url";

const HOOK = join(dirname(fileURLToPath(import.meta.url)), "orchestrator-rotation.mjs");
const OURS = (e) => (e?.hooks || []).some((h) => String(h?.command || "").includes("orchestrator-rotation.mjs"));
const q = (s) => `"${String(s).replace(/(["\\$`])/g, "\\$1")}"`;

export function install(settings, { ns, as = "orchestrator", always = false, node = process.execPath, remove = false }) {
  const s = settings && typeof settings === "object" ? settings : {};
  s.hooks = s.hooks || {};
  for (const ev of ["PostToolUse", "SessionStart"]) {
    s.hooks[ev] = (s.hooks[ev] || []).filter((e) => !OURS(e));
    if (!s.hooks[ev].length) delete s.hooks[ev];
  }
  if (!remove) {
    const base = `${q(node)} ${q(HOOK)}`;
    const id = `--ns ${ns}${as !== "orchestrator" ? ` --as ${as}` : ""}`;
    (s.hooks.PostToolUse ||= []).push({ matcher: "*", hooks: [{ type: "command", command: `${base} post-tool ${id}${always ? " --always" : ""}`, timeout: 10 }] });
    (s.hooks.SessionStart ||= []).push({ matcher: "startup|clear", hooks: [{ type: "command", command: `${base} session-start ${id}`, timeout: 10 }] });
  }
  if (!Object.keys(s.hooks).length) delete s.hooks;
  return s;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const argv = process.argv.slice(2);
  const opt = (n) => { const i = argv.indexOf(n); return i >= 0 ? argv[i + 1] : undefined; };
  const dir = argv[0], ns = opt("--ns");
  if (!dir || dir.startsWith("--") || !existsSync(dir)) { console.error("usage: install-orchestrator-hooks.mjs <dir> --ns <ns> [--as name] [--always] [--node bin] [--remove]"); process.exit(2); }
  if (!ns && !argv.includes("--remove")) { console.error("--ns <ns> is required"); process.exit(2); }
  if (ns && !/^[a-z0-9][a-z0-9-]*$/i.test(ns)) { console.error(`bad namespace ${ns}`); process.exit(2); }
  const file = join(resolve(dir), ".claude", "settings.local.json");
  let cur = {};
  if (existsSync(file)) {
    try { cur = JSON.parse(readFileSync(file, "utf8")); }
    catch { console.error(`${file} is not valid JSON — not touching it`); process.exit(1); }
  }
  const next = install(cur, { ns, as: opt("--as") || "orchestrator", always: argv.includes("--always"), node: opt("--node") || process.execPath, remove: argv.includes("--remove") });
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, JSON.stringify(next, null, 2) + "\n");
  console.log(`${argv.includes("--remove") ? "removed from" : "installed in"} ${file}`);
}
