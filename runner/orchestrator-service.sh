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
# One loop per namespace: an interactive runner/orchestrator-watch.sh for the same ns preempts this
# service (it stands down while the watcher runs and ORCHESTRATE_PREEMPT_HOLD_MS after it exits).
#
# Sources the broker's .env like orchestrator-watch.sh and appends stdout+stderr to
# ~/.claude-broker/orchestrate-<ns>.log (answer prints to the terminal).
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
usage() { sed -n '6,8p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2; exit 2; }
CMD="run"
case "${1:-}" in run|answer|plist) CMD="$1"; shift ;; esac
NS="${1:-}"; shift || true
[[ "$NS" =~ ^[a-z0-9][a-z0-9-]*$ ]] || usage

if [[ "$CMD" == "plist" ]]; then
  LABEL="com.claude.broker.orchestrate.$NS"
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
  <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
  <key>ThrottleInterval</key><integer>60</integer>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key><string>/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin</string>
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
NODE="${VERIFY_NODE_BIN:-$(command -v node || true)}"
[[ -x "$NODE" ]] || { echo "orchestrator-service: no node binary (set VERIFY_NODE_BIN)" >&2; exit 2; }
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
