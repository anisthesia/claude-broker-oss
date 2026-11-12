// delete_namespace / DELETE /namespaces/:ns — the inverse of register_namespace, for namespaces nobody
// uses any more (suites that leaked throwaway namespaces into a live broker). Removes the rows the
// namespace owns: its manifest (namespaces), its adoption row (namespace_adoption), cursors on its
// '<ns>-*' channels, channel schemas with that prefix and verifications on those status channels.
// Messages stay unless purge_messages=true (otherwise purge_channels_by_prefix is the path for them).
//
// Same gate as adopt_namespace (lib/adoption.js): dry_run needs no token and writes nothing; a real
// delete needs admin_token == ADMIN_SECRET (403 wrong/missing, 503 when ADMIN_SECRET is unset).
// Guard against deleting a namespace in use: 409 when WORKERS_CONFIG has an entry for it or one of
// its channels has a message from the last 7 days, unless force=true. A dry run reports a tripped
// guard as would_refuse instead of failing, so the report is always visible.
//
// Both fail closed because the operator runs the live cleanup by hand: dry_run is a dry run unless it is
// exactly false, "false", "0" or absent (a typo such as "yes" or "TRUE" never becomes a real delete), and
// ns must be a manifest namespace name (NS_PATTERN), so a channel-like 'dv-sprint' can never reach the
// '<ns>-*' range deletes.
import { db, nsDeleteStmts } from "./db.js";
import { loadWorkerDefs } from "./workers.js";
import { adminConfigured, adminTokenMatches } from "./auth.js";
import { invalidateNamespace } from "./namespaces.js";

export const RECENT_DAYS = 7;
const TABLES = ["namespaces", "namespace_adoption", "cursors", "channel_schemas", "verifications", "messages"];
const BY_NS = new Set(["namespaces", "namespace_adoption"]);
export const NS_PATTERN = /^[a-z][a-z0-9]{0,15}$/; // = a manifest's ns (schemas/manifest.schema.json)

// undefined | false | "false" | "0" -> false; anything else (true, "true", "yes", "TRUE", 0, null ...) -> true.
export const dryRunFlag = (v) => !(v === undefined || v === false || v === "false" || v === "0");

class NamespaceDeleteError extends Error {
  constructor(status, message, report) { super(message); this.status = status; if (report) this.report = report; }
}

// [<ns>-, <ns>.): exactly the channels named <ns>-* (see nsDeleteStmts).
const range = (ns) => [`${ns}-`, `${ns}.`];
const args = (table, ns) => (BY_NS.has(table) ? [ns] : range(ns));

const removeRows = db.transaction((ns, purgeMessages) => {
  const deleted = {};
  for (const t of TABLES) deleted[t] = t === "messages" && !purgeMessages ? 0 : nsDeleteStmts.del[t].run(...args(t, ns)).changes;
  return deleted;
});

export async function deleteNamespace(ns, { dry_run = false, force = false, purge_messages = false, admin_token, now = Date.now() } = {}) {
  if (typeof ns !== "string" || !NS_PATTERN.test(ns)) throw new NamespaceDeleteError(400, `invalid ns '${ns}': must match ${NS_PATTERN.source} (a manifest namespace, not a channel prefix)`);
  dry_run = dryRunFlag(dry_run);
  if (!dry_run) {
    if (!adminConfigured()) throw new NamespaceDeleteError(503, "delete refused: the broker has no ADMIN_SECRET configured, so delete_namespace is disabled (dry_run still works)");
    if (!adminTokenMatches(admin_token)) {
      throw new NamespaceDeleteError(403, `delete refused: ${admin_token ? "admin_token does not match ADMIN_SECRET" : "admin_token (the broker's ADMIN_SECRET) is required"} — worker sessions do not hold it; ask a human (dry_run needs no token)`);
    }
  }
  const rows = Object.fromEntries(TABLES.map(t => [t, nsDeleteStmts.count[t].get(...args(t, ns)).n]));
  const workers = loadWorkerDefs().filter(d => d.ns === ns).map(d => d.name);
  const newest = nsDeleteStmts.newestMessage.get(...range(ns)).at;
  const recent = nsDeleteStmts.recentMessages.get(...range(ns), now - RECENT_DAYS * 86400000).n;
  const reasons = [];
  if (workers.length) reasons.push(`WORKERS_CONFIG has ${workers.length} entr${workers.length === 1 ? "y" : "ies"} for '${ns}' (${workers.join(", ")})`);
  if (recent) reasons.push(`${recent} message(s) on '${ns}-*' in the last ${RECENT_DAYS} days (newest ${new Date(newest).toISOString()})`);
  const report = {
    ns, action: "delete", dry_run, force: !!force, purge_messages: !!purge_messages,
    guard: {
      workers_config_entries: workers,
      newest_message_at: newest ? new Date(newest).toISOString() : null,
      recent_messages: recent,
      ...(reasons.length ? { tripped: reasons, overridden: !!force } : {}),
    },
    rows,
    nothing_to_delete: TABLES.every(t => (t === "messages" && !purge_messages) || rows[t] === 0),
    rows_deleted: 0,
    messages_kept: purge_messages ? 0 : rows.messages,
  };
  if (reasons.length && !force) {
    if (dry_run) return { ...report, would_refuse: `409 without force=true: ${reasons.join("; ")}` };
    throw new NamespaceDeleteError(409, `delete refused: ${reasons.join("; ")} — pass force=true if '${ns}' really is unused`, report);
  }
  if (dry_run) return report;
  if (report.nothing_to_delete) throw new NamespaceDeleteError(404, `namespace '${ns}' owns no rows${rows.messages ? ` (its ${rows.messages} message(s) stay unless purge_messages=true)` : ""}`, report);
  const deleted = removeRows(ns, !!purge_messages);
  invalidateNamespace(ns);
  return { ...report, rows_deleted: Object.values(deleted).reduce((a, b) => a + b, 0), deleted, at: new Date(now).toISOString() };
}
