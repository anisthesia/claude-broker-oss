#!/usr/bin/env bash
# Background watcher for an interactive orchestrator: runs the orchestration loop until it has a decision
# for the model, prints the wake line(s) and exits. Run it with Bash run_in_background; the session is
# re-invoked only on a decision (question, plan, FAIL/BLOCK, merge approval, start backoff, ready for
# review, idle worker), never on a routine PASS and never on a timer. Re-arm it after acting.
#
#   runner/orchestrator-watch.sh <ns> [orchestrate.mjs flags…]     (default flags: --wake-idle)
#
# Sources the broker's .env (secrets, ORCHESTRATION_LOOP_NAMESPACES, ORCHESTRATOR_TOKEN), picks a node
# binary (VERIFY_NODE_BIN, else node on PATH), and appends the loop's stderr to
# ~/.claude-broker/orchestrate-<ns>.log so the session only sees the wake.
#
# Headless: run from a watchdog-launched session (WATCHDOG_NAMESPACE inherited from start_worker's watchdog,
# read before .env is sourced so .env cannot fake it), it passes --headless: the watch still preempts a
# running service while it lives, but leaves no ORCHESTRATE_PREEMPT_HOLD_MS hold behind, so the service resumes
# on its next tick. ORCHESTRATE_WATCH_HEADLESS=1|0 forces it either way.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NS="${1:-}"; shift || true
[[ "$NS" =~ ^[a-z0-9][a-z0-9-]*$ ]] || { echo "usage: $0 <ns> [orchestrate.mjs flags…]" >&2; exit 2; }
case "${ORCHESTRATE_WATCH_HEADLESS:-}" in
  1) HEADLESS=1 ;; 0) HEADLESS=0 ;;
  *) [[ -n "${WATCHDOG_NAMESPACE:-}" ]] && HEADLESS=1 || HEADLESS=0 ;;
esac
if [[ -f "$ROOT/.env" ]]; then set -a; . "$ROOT/.env"; set +a; fi
[[ -f "$HOME/.config/claude-broker/orchestrator.token" && -z "${ORCHESTRATOR_TOKEN:-}" ]] && ORCHESTRATOR_TOKEN="$(cat "$HOME/.config/claude-broker/orchestrator.token")" && export ORCHESTRATOR_TOKEN
NODE="${VERIFY_NODE_BIN:-$(command -v node || true)}"
[[ -x "$NODE" ]] || { echo "orchestrator-watch: no node binary (set VERIFY_NODE_BIN)" >&2; exit 2; }
export BROKER_URL="${BROKER_URL:-http://localhost:${PORT:-8080}}"
LOG="$HOME/.claude-broker/orchestrate-$NS.log"; mkdir -p "$(dirname "$LOG")"
[[ $# -eq 0 ]] && set -- --wake-idle
[[ $HEADLESS == 1 ]] && set -- "$@" --headless
echo "--- $(date -u +%FT%TZ) watch$([[ $HEADLESS == 1 ]] && echo " (headless)") $NS $*" >> "$LOG"
exec "$NODE" "$ROOT/runner/orchestrate.mjs" --ns "$NS" "$@" 2>>"$LOG"
