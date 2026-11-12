#!/usr/bin/env node
import "dotenv/config";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { VERSION, PORT, SHARED_SECRET, PRUNE_MAX_AGE_MS, PRUNE_EXEMPT } from "./lib/config.js";
import { auth } from "./lib/auth.js";
import { adoptOrphanWatchdogs } from "./lib/workers.js";
import { db } from "./lib/db.js";
import { app } from "./lib/app.js";
import { buildServer } from "./lib/tools/index.js";
import { identityFromQuery } from "./lib/profiles.js";
// Route modules register on the shared app at import time — keep this order (it is the route order).
import "./lib/rest.js";
import "./lib/dashboard/index.js";
import "./lib/dashboard/channel.js";

// Auth middleware
if (SHARED_SECRET) {
  app.use("/mcp", auth);
} else {
  console.warn("[claude-broker] WARNING: SHARED_SECRET is not set — broker is UNAUTHENTICATED (BROKER_ALLOW_NO_AUTH=1). Do not expose to any untrusted network.");
}

// Stateless transport: there is no SSE stream to open (GET) or session to close (DELETE).
// Answer with a JSON-RPC-shaped 405 instead of Express's HTML 404 so probing clients see why.
const mcpMethodNotAllowed = (_req, res) => res.status(405).set("Allow", "POST")
  .json({ jsonrpc: "2.0", error: { code: -32000, message: "Method not allowed: this broker runs the stateless Streamable HTTP transport — use POST /mcp" }, id: null });
app.get("/mcp", mcpMethodNotAllowed);
app.delete("/mcp", mcpMethodNotAllowed);

app.post("/mcp", async (req, res) => {
  // Disable socket inactivity timeout so long-polling tools (wait_for_messages up to 300s)
  // don't get dropped mid-call by Node.js's default socket timeout.
  req.socket.setTimeout(0);
  // Connection identity (/mcp?role=&ns=&as=) scopes tools/list to a role profile; none = all tools.
  const { identity, error } = identityFromQuery(req.query);
  if (error) return res.status(400).json({ jsonrpc: "2.0", error: { code: -32602, message: `Invalid MCP URL: ${error}` }, id: null });
  try {
    const server    = buildServer(identity);
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined });
    res.on("close", () => { transport.close(); server.close(); });
    await server.connect(transport);
    await transport.handleRequest(req, res, req.body);
  } catch (err) {
    console.error("[claude-broker] handler error:", err);
    if (!res.headersSent) res.status(500).json({ jsonrpc: "2.0", error: { code: -32603, message: "Internal error" }, id: null });
  }
});

// Bind address (docs/SECURITY.md "Transport"). HOST unset → loopback only, on both families: 127.0.0.1
// plus ::1 (best effort), so a client whose `localhost` resolves to ::1 first still connects. HOST set →
// exactly that address (HOST=0.0.0.0 every IPv4 interface, HOST=:: every interface, IPv4 and IPv6, which is
// what the broker did before HOST existed).
const HOST = (process.env.HOST || "").trim();
const servers = [];
function listenOn(host, port, onReady, optional = false) {
  const s = app.listen({ port, host }, () => onReady(s));
  s.requestTimeout = 0; // Disable server-level request timeout: long-poll tools can legitimately take up to 300s.
  if (optional) s.once("error", (e) => {
    console.warn(`[claude-broker] not listening on ${host}:${port} (${e.code || e.message}) — IPv6 loopback skipped, IPv4 loopback only`);
    const i = servers.indexOf(s); if (i >= 0) servers.splice(i, 1);
  });
  servers.push(s);
  return s;
}
const fmtAddr = (a) => (a.family === "IPv6" || a.family === 6 ? `[${a.address}]:${a.port}` : `${a.address}:${a.port}`);
listenOn(HOST || "127.0.0.1", PORT, (s) => {
  const port = s.address().port;
  const ready = () => {
    const bound = servers.filter(x => x.listening).map(x => fmtAddr(x.address())).join(", ");
    console.log(`[claude-broker] v${VERSION} listening on ${bound}  auth:${SHARED_SECRET ? "on" : "OFF"}  prune:${PRUNE_MAX_AGE_MS / 3600000}h  exempt:[${PRUNE_EXEMPT.join(",")}]`);
    console.log(`[claude-broker] dashboard: http://localhost:${port}/dashboard`);
  };
  // Second loopback listener on the port actually bound (PORT=0 picks one), so both families share it.
  if (!HOST) {
    const v6 = listenOn("::1", port, ready, true);
    v6.once("error", ready);
  } else ready();
});

adoptOrphanWatchdogs();

// ── Graceful shutdown ────────────────────────────────────────────────────────
// Close the listener, checkpoint the WAL, and close the DB so no data is lost and
// the -wal file doesn't grow unbounded across restarts.
let shuttingDown = false;
function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[claude-broker] ${signal} received — shutting down`);
  let open = servers.length;
  const done = () => {
    if (--open > 0) return;
    try { db.pragma("wal_checkpoint(TRUNCATE)"); } catch { /* best effort */ }
    try { db.close(); } catch { /* already closed */ }
    console.log("[claude-broker] shutdown complete");
    process.exit(0);
  };
  for (const s of [...servers]) s.close(done);
  // Force-exit if connections don't drain in time.
  setTimeout(() => {
    console.warn("[claude-broker] forced exit after timeout");
    try { db.pragma("wal_checkpoint(TRUNCATE)"); db.close(); } catch { /* best effort */ }
    process.exit(1);
  }, 10000).unref();
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT",  () => shutdown("SIGINT"));
