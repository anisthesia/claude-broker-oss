#!/usr/bin/env bash
# Orchestration loop as a long-running service: no interactive orchestrator needed. Pair it with a headless
# orchestrator watchdog entry (orchestrator_credential): every wake is posted once as a note on
# <ns>-orchestrator, which launches that session; the loop itself keeps running (orchestrate.mjs --service).
#
#   runner/orchestrator-service.sh [run] <ns> [orchestrate.mjs flags…]   (default flags: --wake-idle)
#   runner/orchestrator-service.sh answer <ns> <question_id> <answer text…>
#   runner/orchestrator-service.sh plist <ns>        print a launchd plist (never installed or loaded)
#
# Human gate: a type:question with to=human runs ORCHESTRATION_NOTIFY_CMD (an executable; argv is
# ns, task_id, subject, question_id; no shell, scrubbed env), once per question. Unset = no notification.
# The human answers with the `answer` subcommand: a type:note from "human" with the question's task_id
# lands on the question's reply channel, closing it and waking the asker.
#
# One loop per namespace: a runner/orchestrator-watch.sh for the same ns preempts this service (it stands
# down while the watcher runs, and ORCHESTRATE_PREEMPT_HOLD_MS after an interactive one exits; a headless
# watch run from a watchdog-launched session leaves no hold, so the service resumes on its next tick).
#
# Lifecycle: the plist sets KeepAlive true (ThrottleInterval 60), so launchd relaunches the service after any
# exit. The service itself never exits 0 (orchestrate.mjs --service): SIGTERM/SIGINT/SIGHUP release the lock
# and exit 128+signo, a fatal error exits 1. A `launchctl kill` or `kill` therefore only restarts it; to stop it
# on purpose, `launchctl bootout gui/$(id -u)/com.claude.broker.orchestrate.<ns>`. A plist generated before this
# rule (KeepAlive {SuccessfulExit: false}) still relaunches it, since the exit is never 0.
# Silent-down alert: when the service has not held the loop for ORCHESTRATE_SILENT_ALERT_MS (default 15 min),
# no live loop runs for the ns and <ns>-orchestrator got messages meanwhile, it posts one note there
# (rate-limited, see orchestrate.mjs).
#
# Sources the broker's .env like orchestrator-watch.sh and appends stdout+stderr to
# ~/.claude-broker/orchestrate-<ns>.log (answer prints to the terminal).
#
# PATH: launchd starts the service with a minimal PATH, so the plist's PATH and the run/answer PATH are both
# the base PATH, then $HOME/.local/bin, then the resolved node's dir, then each WATCHDOG_EXTRA_PATH dir
# (from the environment or the broker .env): appended only if the dir exists and is not already an entry,
# existing entries first and in order — the same rule as watchdog.sh's session PATH. run extends its own
# PATH too, so a plist generated before this rule gets the dirs on the service's next launch.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Same rule as _extend_path in watchdog.sh; keep the two in step.
_extend_path() {
  local _d
  for _d in "$@"; do
    [[ -n "$_d" && -d "$_d" ]] || continue
    case ":${PATH}:" in *":${_d}:"*) continue ;; esac
    PATH="${PATH:+$PATH:}$_d"
  done
}
# node: VERIFY_NODE_BIN, then PATH, then the usual install dirs, then the newest nvm version.
_find_node() {
  local _c
  for _c in "${VERIFY_NODE_BIN:-}" "$(command -v node 2>/dev/null || true)" /usr/local/bin/node /opt/homebrew/bin/node \
            $(ls -d "$HOME"/.nvm/versions/node/v*/bin/node 2>/dev/null | sort -V -r 2>/dev/null); do
    [[ -n "$_c" && -x "$_c" ]] && { printf '%s' "$_c"; return 0; }
  done
  return 0
}
_extra_dirs() { local IFS=':'; EXTRA_DIRS=(); [[ -n "${1:-}" ]] && read -r -a EXTRA_DIRS <<< "$1"; return 0; }
usage() { sed -n '6,8p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2; exit 2; }
CMD="run"
case "${1:-}" in run|answer|plist) CMD="$1"; shift ;; esac
NS="${1:-}"; shift || true
[[ "$NS" =~ ^[a-z0-9][a-z0-9-]*$ ]] || usage

if [[ "$CMD" == "plist" ]]; then
  LABEL="com.claude.broker.orchestrate.$NS"
  # Only WATCHDOG_EXTRA_PATH is taken from the .env, in a subshell: nothing else from it reaches the output.
  _EXTRA="$( if [[ -f "$ROOT/.env" ]]; then set -a; . "$ROOT/.env" >/dev/null 2>&1; set +a; fi; printf '%s' "${WATCHDOG_EXTRA_PATH:-}" )"
  _NODE_FOR_PLIST="$(_find_node)"
  _extra_dirs "$_EXTRA"
  PLIST_PATH="$( PATH=/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin
    _extend_path "$HOME/.local/bin" "${_NODE_FOR_PLIST:+$(dirname "$_NODE_FOR_PLIST")}" ${EXTRA_DIRS[@]+"${EXTRA_DIRS[@]}"}
    printf '%s' "$PATH" )"
  cat <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/bash</string>
    <string>$ROOT/runner/orchestrator-service.sh</string>
    <string>run</string>
    <string>$NS</string>
  </array>
  <key>WorkingDirectory</key><string>$ROOT</string>
  <key>RunAtLoad</key><true/>
  <!-- KeepAlive true, not {SuccessfulExit: false}: a service that ends with exit 0 must be relaunched too
       (cb-2026-11-15-loop-silent-exit). Stop it for good with launchctl bootout, not kill. -->
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>60</integer>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key><string>$PLIST_PATH</string>
  </dict>
  <key>StandardErrorPath</key><string>$HOME/.claude-broker/orchestrate-$NS.launchd.log</string>
</dict>
</plist>
EOF
  echo "# not installed: copy to ~/Library/LaunchAgents/$LABEL.plist and launchctl bootstrap gui/\$(id -u) it yourself" >&2
  exit 0
fi

if [[ -f "$ROOT/.env" ]]; then set -a; . "$ROOT/.env"; set +a; fi
[[ -f "$HOME/.config/claude-broker/orchestrator.token" && -z "${ORCHESTRATOR_TOKEN:-}" ]] && ORCHESTRATOR_TOKEN="$(cat "$HOME/.config/claude-broker/orchestrator.token")" && export ORCHESTRATOR_TOKEN
NODE="$(_find_node)"
[[ -n "$NODE" && -x "$NODE" ]] || { echo "orchestrator-service: no node binary (set VERIFY_NODE_BIN)" >&2; exit 2; }
_extra_dirs "${WATCHDOG_EXTRA_PATH:-}"
_extend_path "$HOME/.local/bin" "$(dirname "$NODE")" ${EXTRA_DIRS[@]+"${EXTRA_DIRS[@]}"}
export PATH
export BROKER_URL="${BROKER_URL:-http://localhost:${PORT:-8080}}"

if [[ "$CMD" == "answer" ]]; then
  QID="${1:-}"; shift || true
  [[ "$QID" =~ ^[0-9]+$ && $# -gt 0 ]] || usage
  exec "$NODE" "$ROOT/runner/orchestrate.mjs" --ns "$NS" --answer "$QID" --text "$*"
fi

LOG="$HOME/.claude-broker/orchestrate-$NS.log"; mkdir -p "$(dirname "$LOG")"
[[ $# -eq 0 ]] && set -- --wake-idle
echo "--- $(date -u +%FT%TZ) service $NS $*" >> "$LOG"
exec "$NODE" "$ROOT/runner/orchestrate.mjs" --ns "$NS" --service "$@" >>"$LOG" 2>&1
