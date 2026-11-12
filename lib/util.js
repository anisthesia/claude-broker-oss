// Small shared helpers: namespace of a channel, relative time, HTML escaping, tolerant JSON parsing.

export function nsOf(channel) {
  const idx = channel.indexOf("-");
  return idx > 0 ? channel.slice(0, idx) : channel;
}
export function agoStr(ts) {
  const s = Math.floor((Date.now() - ts) / 1000);
  return s < 60 ? `${s}s ago` : s < 3600 ? `${Math.floor(s/60)}m ago` : `${Math.floor(s/3600)}h ago`;
}
// Namespace query params are interpolated into HTML and hrefs — allow only [A-Za-z0-9_.-].
export function safeNs(v) {
  return typeof v === "string" && /^[A-Za-z0-9_.-]{1,64}$/.test(v) ? v : "all";
}
// Escapes for HTML text and for single- or double-quoted attributes.
export function escHtml(s) {
  return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;").replace(/'/g,"&#39;");
}
// Stored message content as a plain object, or null: content that is not JSON, or JSON that is not an
// object (null, a number, a string, an array), must not reach a `x.field` read on a REST or dashboard page.
export function parseObj(s) {
  if (typeof s !== "string" || !s) return null;
  try { const v = JSON.parse(s); return v && typeof v === "object" && !Array.isArray(v) ? v : null; } catch { return null; }
}
// A stored JSON array (capabilities owns/channels, verification checks), or [] if it is anything else.
export function parseArr(s) {
  if (typeof s !== "string" || !s) return [];
  try { const v = JSON.parse(s); return Array.isArray(v) ? v : []; } catch { return []; }
}
