// Server-side read cursors: where a read starts, cursor advance, and handoff rewinds.
import { db, metrics, stmtCursorGet, stmtCursorAdvance, stmtCursorRewindConsumer, stmtTaskDispatchForConsumer, tailStmts } from "./db.js";
import { fetchFiltered } from "./messages.js";

// Filtered reads keep their own cursor per (worker, channel, filter), stored in the cursors table under a derived
// consumer key, so a filtered wait resumes without moving the worker's main cursor past rows it did not return.
// The separator is a control character a worker name cannot contain in practice; the filter is normalised so
// "b, a" and "a,b" share one cursor.
const FILTER_SEP = "\u001ff:";
export function filterKey(consumer, filterSender, filterType) {
  if (!consumer || (!filterSender && !filterType)) return consumer;
  const senders = filterSender ? [...new Set(filterSender.split(",").map(s => s.trim()).filter(Boolean))].sort() : [];
  if (!senders.length && !filterType) return consumer;
  return `${consumer}${FILTER_SEP}s=${senders.join(",")};t=${filterType ?? ""}`;
}

// Lower every filter cursor of `consumer` on `channel` to `target` (never raises one). Every rewind of a main cursor
// must call this too: a filtered read resumes from max(filter cursor, main cursor), so a filter cursor left high
// would skip the re-delivered rows. Returns the number of cursors changed.
const stmtFilterCursorRewind = db.prepare(
  "UPDATE cursors SET last_id = ?, updated_at = ? WHERE channel = ? AND substr(consumer, 1, ?) = ? AND last_id > ?");
export function rewindFilterCursors(consumer, channel, target, now = Date.now()) {
  if (!consumer) return 0;
  const prefix = consumer + FILTER_SEP;
  return stmtFilterCursorRewind.run(target, now, channel, prefix.length, prefix, target).changes;
}

// Where does a read start? Precedence:
//   1. an explicit since_id > 0                      → exactly that (paging, in-session cursors);
//   2. the consumer's stored cursor on this channel  → resume where the previous session stopped;
//      a filtered read resumes from max(its filter cursor, the main cursor): rows an unfiltered read already
//      delivered never come back through a later filtered read, and a first filtered read never replays history;
//   3. otherwise the newest `lim` messages (tail)     → a cold start never pages through history.
// since_id=0 is treated like "omitted" because every role file told fresh sessions to pass 0.
export function resolveSince({ channel, sinceId, consumer, lim, filterSender, filterType }) {
  const senders = filterSender ? filterSender.split(",").map(s => s.trim()).filter(Boolean) : [];
  const params  = [channel, ...senders, ...(filterType ? [filterType] : [])];
  const t       = tailStmts(senders.length, !!filterType);
  const cursorKey = filterKey(consumer, filterSender, filterType);
  const ctx     = { channel, consumer, cursorKey, lim, filterSender, filterType, params, t, skipped: 0 };
  if (Number.isInteger(sinceId) && sinceId > 0) { ctx.since = sinceId; ctx.source = "explicit"; return ctx; }
  const main = consumer ? stmtCursorGet.get(consumer, channel) : undefined;
  const fcur = cursorKey && cursorKey !== consumer ? stmtCursorGet.get(cursorKey, channel) : undefined;
  if (main || fcur) {
    ctx.since = Math.max(main ? main.last_id : 0, fcur ? fcur.last_id : 0);
    ctx.source = "cursor"; metrics.cursor_reads++; return ctx;
  }
  const start = t.start.get(...params, lim).id;
  ctx.since = start ? start - 1 : 0; ctx.source = "tail"; metrics.tail_reads++;
  if (start) ctx.skipped = t.before.get(...params, start).n;
  return ctx;
}

// Fetch rows for a resolved context, report how many remain beyond the limit, and advance the
// cursor. A filtered read advances only its own filter cursor, never the main one: skipping non-matching messages
// there would hide them from the next unfiltered read.
export function deliverRows(ctx) {
  const rows   = fetchFiltered(ctx.channel, ctx.since, ctx.lim, ctx.filterSender, ctx.filterType);
  const lastId = rows.length ? rows[rows.length - 1].id : ctx.since;
  const remaining = rows.length >= ctx.lim ? ctx.t.after.get(...ctx.params, lastId).n : 0;
  const key = ctx.cursorKey ?? ctx.consumer;
  if (key && rows.length) stmtCursorAdvance.run(key, ctx.channel, lastId, Date.now());
  return { rows, remaining, next_id: lastId };
}

export function resolveRead(args) {
  const ctx = resolveSince(args);
  return { ...ctx, ...deliverRows(ctx) };
}

// A worker that rotates mid-task posts `type: status` with body.handoff_notes and exits. Its
// replacement session must see the task again, so pull the worker's inbox cursor back to just
// before the task's dispatch message. Only status messages carrying handoff_notes pay for this.
export function handoffRewind(sender, content) {
  let p; try { p = JSON.parse(content); } catch { return; }
  if (!p || p.type !== "status" || p.task_id == null || !(p.body && p.body.handoff_notes)) return;
  const d = stmtTaskDispatchForConsumer.get(sender, String(p.task_id));
  if (!d) return;
  const now = Date.now();
  const r = stmtCursorRewindConsumer.run(d.id - 1, now, sender, d.channel, d.id - 1);
  const f = rewindFilterCursors(sender, d.channel, d.id - 1, now);
  if (r.changes || f) metrics.cursor_rewinds++;
}
