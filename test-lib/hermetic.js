// Shared guard for suites that register namespaces or write channels: they run on a scratch broker
// (own PORT + DB_PATH), never the live one, and never load .env (so no live SHARED_SECRET leaks in).
// Import it instead of "dotenv/config". Importing refuses a live port or the repo DB;
// scratchBrokerUrl() also refuses the old "|| http://localhost:8080/mcp" fallback.
// LIVE_BROKER_OK=1 overrides, on purpose, for a human who really means it.
import { resolve, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

export const LIVE_PORT = "8080";
const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..");
const suite = () => (process.argv[1] || "suite").replace(/^.*\//, "");
const allowed = () => process.env.LIVE_BROKER_OK === "1";

function refuse(why) {
  console.error(`[${suite()}] refusing to run: ${why}. Run via node run-tests.js (scratch broker), or set LIVE_BROKER_OK=1 if you mean the live broker.`);
  process.exit(1);
}

export function isLivePort(url) {
  try { const u = new URL(url); return (u.port || (u.protocol === "https:" ? "443" : "80")) === LIVE_PORT; } catch { return false; }
}

export function checkEnv(env = process.env) {
  if (allowed()) return;
  if (env.BROKER_URL && isLivePort(env.BROKER_URL)) refuse(`BROKER_URL ${env.BROKER_URL} is the live broker port ${LIVE_PORT}`);
  if (env.PORT === LIVE_PORT) refuse(`PORT=${LIVE_PORT} is the live broker port`);
  if (env.DB_PATH) {
    const db = resolve(env.DB_PATH), repoDb = resolve(ROOT, "broker.db");
    if (db === repoDb || db === resolve("broker.db")) refuse(`DB_PATH ${env.DB_PATH} is the repo's broker.db`);
  }
}

// The MCP URL a suite should talk to: BROKER_URL from run-tests.js, never a default.
export function scratchBrokerUrl() {
  const url = process.env.BROKER_URL;
  if (!url && !allowed()) refuse("BROKER_URL is not set (no default: the old fallback was the live broker on 8080)");
  return url || `http://localhost:${LIVE_PORT}/mcp`;
}

checkEnv();
