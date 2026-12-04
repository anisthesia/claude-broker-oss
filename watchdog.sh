#!/usr/bin/env bash
# claude-broker worker watchdog — on-demand mode.
#
# Pre-checks a worker's broker inbox and only launches a Claude Code session when
# there is pending work (or a patrol interval elapses). The worker drains its inbox
# and exits; the watchdog restarts it when new work arrives. This is what turns a set
# of channels into an autonomous, hands-off worker fleet.
#
# The broker spawns this via start_worker (WATCHDOG_BIN=./watchdog.sh), passing the
# args from your workers.json. You can also run it directly:
#
#   ./watchdog.sh <worker> --repo-root <path> --inbox-channel <channel> [options]
#
# Options:
#   --repo-root <path>                Project root; the session runs in <repo-root>/<worker>. Omitted:
#                                     WATCHDOG_REPO_ROOT, else cwd / this script's dir / its parent,
#                                     whichever holds <worker>.
#   --inbox-channel <channel>         The channel this worker reads (e.g. team-backend). Omitted:
#                                     <ns>-<worker> (orchestrators/<x>: <ns>-<x>-orch), ns from
#                                     WATCHDOG_NAMESPACE — with neither, the watchdog exits with an error.
#   --patrol-interval <seconds>       Periodically wake an always-on worker (reviewer, QA).
#   --patrol-watch-channel <channel>  Channel checked for new content before a patrol fires
#                                     (default: "<namespace>-status", derived from the inbox channel).
#   --max-session-minutes <minutes>   Hard ceiling on a session's duration (default: 45).
#   --print-channels                  Print the derived sibling channels (telemetry, status,
#                                     rate-limits, patrol-watch), identity (role, as, MCP query) and
#                                     the verification switch, and exit — for tests and debugging.
#   --once                            Run at most one session, then exit (tests / one-shot runs).
#   --launcher <cli|sdk>              Session launcher for this worker; overrides WATCHDOG_LAUNCHER
#                                     (start_worker has no per-entry env, so this goes in the entry's args).
#
# Environment:
#   BROKER_URL      broker base URL (default http://localhost:8080) — injected by start_worker
#   BROKER_SECRET   bearer token; must match the broker SHARED_SECRET — injected by start_worker
#   CLAUDE_BIN      path to the claude binary (default: resolved from PATH)
#   CLAUDE_MODEL    pinned model for every session (start_worker sets it from model= or the entry's
#                   "model", with WATCHDOG_MODEL_PINNED=1). With WATCHDOG_MODEL_PINNED=0 it is only the
#                   default for unpinned sessions. Unpinned sessions are routed per launch — see
#                   "Model routing" below.
#   WATCHDOG_MODEL_PINNED  1/0, set by start_worker. Unset (a hand-run watchdog): CLAUDE_MODEL pins.
#   WATCHDOG_MODEL_BY_SCOPE  scope -> model for the next open task's scope (default
#                   small=claude-sonnet-5-5,medium=claude-sonnet-5-5,large=claude-opus-5-5)
#   WATCHDOG_ENTRY_MODEL_BY_SCOPE  the config entry's "model_by_scope", set by start_worker; wins per scope
#   WATCHDOG_REVIEWER  1/0, set by start_worker (entry role "reviewer" or name *-reviewer). Unset: the
#                   derived role below.
#   WATCHDOG_REVIEWER_MODEL  unpinned reviewer sessions (default claude-opus-5-5)
#   WATCHDOG_NO_TASK_MODEL   patrol sessions and sessions with no open task (default claude-haiku-4-5-20251001)
#   WATCHDOG_MODEL_WARNING   set by start_worker when this namespace's reviewer and a writer resolve to
#                   the same model; logged at startup and printed by --print-channels
#   NODE_BIN        node binary for JSON parsing (default: PATH, then /usr/local/bin, /opt/homebrew/bin,
#                   newest ~/.nvm version — a launchd-started broker passes a PATH without node)
#   WATCHDOG_EXTRA_PATH  colon-separated dirs appended to every session's PATH (claude -p, the sdk runner,
#                   the verifier). The session PATH is the inherited PATH, then $HOME/.local/bin, then the
#                   dir of the resolved NODE_BIN, then these dirs: existing entries keep their order and
#                   come first, a dir is appended only if it exists and is not already on PATH (the same
#                   rule as runner/orchestrator-service.sh's plist PATH). Read at watchdog start: a running
#                   watchdog needs stop_worker + start_worker to pick a change up.
#   MAX_SESSION_SECONDS / MAX_CONCURRENT  session ceiling when --max-session-minutes is absent
#                   (default 2700) / fleet-wide concurrent sessions (default 8)
#   WATCHDOG_MCP    1 (default): hand every session its own MCP config pointing at
#                   BROKER_URL/mcp?ns=&as= (+role= when opted in; --mcp-config, plus --strict-mcp-config when
#                   supported) so a worker never depends on a .mcp.json in its checkout or a
#                   user-scope registration — and can never silently attach to a different broker. 0: launch with no MCP flags.
#   WATCHDOG_NAMESPACE  the worker's namespace — exported by start_worker from the config entry's
#                   "ns"; else taken from the --inbox-channel prefix
#   WATCHDOG_ROLE / WATCHDOG_AS  override the derived MCP identity (role: worker|reviewer|
#                   orchestrator|admin; as: the session's sender name) — see "Identity" below.
#                   An explicit WATCHDOG_ROLE also puts role= in the URL.
#   WATCHDOG_SELF_SENDERS  extra comma list of sender names this worker posts as; with WATCHDOG_AS and the
#                   worker path basename they are excluded from the inbox and patrol wake checks
#   WATCHDOG_ROLE_URL 1: put role= in every session's MCP URL. Default 0: only ns=&as=, which the
#                   broker treats as no identity (pre-v3 tool list). Opting in also switches the
#                   heartbeat sender / cursor / ledger key from the worker path basename to WATCHDOG_AS.
#   WATCHDOG_ROLE_NAMESPACES  comma list of namespaces whose sessions get role= (per-namespace
#                   adoption); start_worker passes it through from the broker env. Default empty.
#   WATCHDOG_NS_ADOPTED  1: the namespace is adopted (adopt_namespace) — role= on, keys on WORKER_AS.
#                   start_worker always sets it from the broker DB at spawn time. An explicit
#                   WATCHDOG_ROLE_URL=0 overrides it.
#   WATCHDOG_MCP_INHERIT 1: also carry the user/local/project-scope MCP servers into that config
#                   (strict mode drops them otherwise). Unset or anything else: the broker only.
#   WATCHDOG_MCP_SERVERS  JSON array of MCP server names (the entry's "mcp_servers", set by start_worker):
#                   broker + exactly those servers from user/local/project scope, overriding
#                   WATCHDOG_MCP_INHERIT; [] = broker only. Unset/empty: WATCHDOG_MCP_INHERIT decides.
#   WATCHDOG_JITTER_MAX  start-up jitter ceiling in seconds (default 20; 0 in tests)
#   WATCHDOG_STREAM_JSON 1 (default): launch with --output-format stream-json --verbose so the
#                   watchdog can read the session's real context size from its own stdout. 0: plain
#                   text output (context size is then reported as 0, as before; orchestrator idle end is off).
#                   Orchestrator-role entries on the cli launcher also get --include-partial-messages.
#   WATCHDOG_HEARTBEAT_INTERVAL  seconds between in-session heartbeats (default 30)
#   WATCHDOG_IDLE_HEARTBEAT_S  seconds between heartbeats while the watchdog idles between sessions (default 300;
#                   0 = off): state idle-polling, context.inbox_check {ok, error, failing_since_s}. A failing inbox
#                   check (curl error, unparseable reply) is logged once when it starts and once when it recovers,
#                   and a vanished curl config is rebuilt before the next check.
#   WATCHDOG_DONE_GRACE_S  a session that has posted its result (or plan or question), has no open task left in the
#                   ledger (plan-review / blocked do not count) and no new inbox message is ended this many
#                   seconds later if that still holds — a clean end (end_reason done-idle), not a timeout:
#                   no fallback handoff, no relaunch, not counted toward WATCHDOG_RELAUNCH_CAP.
#                   Checked on the heartbeat beat. Default 120; 0 = off (wait for the session to exit).
#   WATCHDOG_ORCH_IDLE_S  orchestrator-role entries on the cli launcher with WATCHDOG_STREAM_JSON=1 only (launched with
#                   --include-partial-messages so the stream grows while the model generates): a session is idle when its stream has written nothing for this
#                   many seconds and no foreground tool call is open (an open wait_for_messages or a Bash running
#                   orchestrator-watch.sh / orchestrate.mjs counts as waiting, not working). An idle session with a
#                   non-self inbox message above both its launch max id and its own broker cursor is ended (clean,
#                   end_reason done-idle, not counted toward WATCHDOG_RELAUNCH_CAP) and relaunched with reason inbox.
#                   Checked on the heartbeat beat. Default 120; 0 = off.
#   WATCHDOG_ORCH_IDLE_END_S  orchestrator-role entries only: an idle session with no new inbox message is ended the same
#                   way once idle this long, so it never holds a slot until MAX_SESSION_SECONDS; the next inbox
#                   message (the service loop relays every wake as one) launches the next session. Default 900; 0 = off.
#   WATCHDOG_STALL_S  every role, wherever the session writes a JSON stream (sdk launcher, or cli with
#                   WATCHDOG_STREAM_JSON=1): a session whose stream has not grown for this many seconds is stalled, unless
#                   the only open tool calls are waits by design (wait_for_messages, orchestrator-watch.sh, orchestrate.mjs).
#                   An open Bash (a hung test run) does not exempt it. While stalled, in-session heartbeats keep
#                   activity.state "working" (the strict *-telemetry enums have no stalled value) and add
#                   activity.last_tool_call_ts (when the stream last grew) and context.stall {idle_s, since, open_tool}.
#                   Once per stall (re-armed when the stream grows again) one type:status goes to <ns>-status:
#                   subject "stalled: no session output for <N>s (open tool: <name>)", body {stall, pid, source
#                   "watchdog-stall"}, no handoff_notes (rewinds nothing). Default 2700 (45 min); 0 = off.
#   WATCHDOG_STALL_KILL  1 = end a session stalled for WATCHDOG_STALL_S + WATCHDOG_STALL_KILL_GRACE_S (default 900)
#                   through the timeout path: exit 124, fallback handoff "timeout", inbox cursor rewound, counted
#                   toward WATCHDOG_RELAUNCH_CAP; the session-end heartbeat carries context.end_reason "stalled".
#                   Default 0: detect and report only, never kill.
#   ROTATE_AT_TOKENS     context size at which heartbeats carry rotation_recommended:true
#                   (default 150000; 0 disables rotation)
#   ROTATE_KILL_AFTER_S  a session still over ROTATE_AT_TOKENS this many seconds after crossing it is
#                   terminated and relaunched fresh (default 300; 0 = only recommend, never kill)
#   WATCHDOG_ROTATION_HOOK  path to rotation.mjs (default: hooks/ next to this script). Installed for
#                   every namespace while ROTATE_AT_TOKENS > 0; missing = WARN, sessions run without it
#   NET_BACKOFF_BASE / NET_BACKOFF_MAX  exponential relaunch backoff, in seconds, after a session
#                   dies because the API is unreachable (ENOTFOUND, connection errors) —
#                   default 15 / 600; reset by the next successful session
#   WATCHDOG_LAUNCHER  cli (default): sessions run as `claude -p`. sdk: sessions run through
#                   runner/run-worker.mjs (Claude Agent SDK, API-key billing; see runner/README.md)
#                   with the same cwd, model, MCP config file and env. Any other value: exit 2.
#   WATCHDOG_RUNNER    path to run-worker.mjs for the sdk launcher (default: runner/ next to this script)
#   RUNNER_USAGE_DIR   usage-ledger directory (default <repo root>/ops/usage when it exists, else no ledger).
#   WATCHDOG_USAGE_DIR the same for the whole fleet (set in the broker .env; reaches tmux watchdogs, which
#                   RUNNER_USAGE_DIR does not); used when RUNNER_USAGE_DIR is unset.
#                   At session end runner/usage-ledger.mjs books one row (launcher "watchdog", cost from the
#                   session's result event, null when missing); the sdk launcher books its own row, so
#                   there the watchdog only reads the cost. The session-end heartbeat carries it as
#                   cost_since_start.estimated_usd. A session with no result event (timeout, rotation
#                   kill, crash) is booked with cost_usd null plus cost_estimated_usd, cost_estimate and
#                   end_reason (rates calibrated from the ledger; USAGE_PRICES_FILE overrides), and its
#                   heartbeat adds context.cost_estimated: true.
#   WATCHDOG_VERIFY_NAMESPACES  comma list of namespaces whose results are harness-verified: after each
#                   session, verify-result.mjs re-runs the dispatch checks[] of every new result with
#                   body.commits in a scratch worktree at its commit and stamps the outcome on the broker
#                   (get_task_ledger verified column). WATCHDOG_VERIFY=1 turns it on for any namespace,
#                   WATCHDOG_VERIFY=0 off for all. Default: off.
#                   VERIFIER_TRUST_NAMESPACES (or the broker's /health verifier_trust) lists namespaces
#                   verified by the standalone verifier instead (verify-result.mjs --watch): off here.
#   WATCHDOG_VERIFIER  path to verify-result.mjs (default: next to this script)
#   WATCHDOG_GUARDRAIL_NAMESPACES  comma list of namespaces whose sessions run with the guardrail
#                   PreToolUse hook (hooks/guardrails.mjs): denies force pushes, pushes to main/master,
#                   reset --hard / clean -f / rm -r outside the worktree, credential reads, --no-verify,
#                   killing, launchctl-cycling or starting the broker on BROKER_URL's port, and any write
#                   (file tools or Bash) outside the worktree and tmp.
#   WATCHDOG_GUARD_DIR  where the guardrail config, settings and deny log go, one 0700 dir per watchdog
#                   (default: ~/.config/claude-broker/guard, which sessions can neither read nor write)
#                   WATCHDOG_GUARDRAILS=1 turns it on for any namespace, WATCHDOG_GUARDRAILS=0 off for all.
#                   Default: off. Denies are copied into this log after each session.
#   WATCHDOG_ORCH_CREDENTIAL  1: set by start_worker only for an entry with "orchestrator_credential": true that its
#                   namespace manifest declares as the orchestrator (trust namespace): the session and this
#                   watchdog send X-Orchestrator-Token, read from WATCHDOG_ORCH_TOKEN_FILE (default
#                   ~/.config/claude-broker/orchestrator.token, mode 600, outside the repo). Never inherited.
#   WATCHDOG_GUARDRAILS_HOOK  path to guardrails.mjs (default: hooks/ next to this script)
#   WATCHDOG_GUARDRAILS_EXTRA_DENY  the config entry's guardrails.extra_deny (JSON array), set by start_worker
#   WATCHDOG_GUARDRAILS_ALLOW_PUSH_PROTECTED  1: the config entry has guardrails.allow_push_protected: true (set by
#                   start_worker): the hook allows a plain non-force push to main/master from this worker's own repo
#                   root (rule git-push-protected only). Any other value: unchanged.
#   WATCHDOG_ALLOWED_TOOLS / WATCHDOG_DISALLOWED_TOOLS  the config entry's allowed_tools / disallowed_tools
#                   (JSON arrays), set by start_worker: --allowedTools / --disallowedTools (sdk: the
#                   runner's allowedTools / disallowedTools). With guardrails on, allowed_tools is enforced
#                   as a strict allowlist by the hook (bypass mode makes --allowedTools pre-approve only).
#   WATCHDOG_RELAUNCH_CAP  consecutive failed sessions (timeout, rotation kill or crash) that posted no
#                   type:result and no handoff_notes of their own before the watchdog stops relaunching
#                   (default 3; 0 = no cap). A watchdog fallback handoff (body.source "watchdog") is no
#                   progress. A session that posts a result, writes its own handoff_notes or exits 0
#                   resets the count; rate-limited, API-unreachable and transient sessions leave it unchanged. At
#                   the cap the watchdog posts one type:question (body.reason "relaunch-cap": worker,
#                   task_id, count, exit_codes) to the orchestrator's inbox, then stays alive (heartbeat state
#                   "blocked-on-question" + context.capped): no launches, no patrols, until an inbox message newer than the cap arrives
#                   (the answer or a new task) or the watchdog is restarted (start_worker).
#   WATCHDOG_RATE_LIMIT_CAP  consecutive rate-limited sessions before a notice is posted: a type:status (not a
#                   question: nothing waits on an answer) on the status channel with body.reason "rate-limit-cap",
#                   source "watchdog" and the backoff history (default 6, about 25 minutes at the default delays;
#                   0 = never). Retries go on at WATCHDOG_RATE_LIMIT_MAX_S; one notice per streak, reset by a
#                   session that is not rate-limited. open_questions ignores older ones posted as questions.
#                   After NO_OUTPUT_MAX (3) clean exits that post nothing, the cursor never moves past a task the
#                   ledger has in flight: a fallback handoff (why "no-output") is posted instead, and after
#                   WATCHDOG_RELAUNCH_CAP such rounds a type:result "FAIL — watchdog: ..." closes the task.
#   WATCHDOG_RATE_LIMIT_MAX_S  ceiling of the doubling rate-limit backoff, in seconds (default 300)
#   WATCHDOG_WAKE_SETTLE_S  seconds an inbox wake waits for more messages before launching (default 0 = off; workers.json
#                   entry "wake_settle_s"). Only work that lands while the watchdog is idle waits; anything already pending
#                   when a session ends, a follow-up or rotation start, and the first pass after startup launch at once.
#                   Meant for orchestrators woken by every worker result: a burst of results becomes one session.
#   WATCHDOG_RATE_LIMIT_RESET  1 (default): when the rate-limit error names when the usage limit lifts ("You've hit your
#                   5-hour limit · resets 1:20am (UTC)", "resets Dec 5, 3pm"), wait until that time instead of
#                   probing every WATCHDOG_RATE_LIMIT_MAX_S: plus WATCHDOG_RATE_LIMIT_RESET_PAD_S (default 30) and a random
#                   0..WATCHDOG_RATE_LIMIT_RESET_JITTER_S (default 120) so the namespace's watchdogs do not all relaunch in the
#                   same second. While waiting: an idle-polling heartbeat with context.backoff {reason "usage-limit", resume_at}
#                   every WATCHDOG_IDLE_HEARTBEAT_S. A reset no later than the normal backoff, or none named, keeps the
#                   doubling backoff. 0 = always the doubling backoff.
#   Waking a usage-limit backoff early (e.g. after switching accounts): the wait ends within ~60s, the session is retried
#                   once, and a limit still in force backs off again as usual. Either:
#                     kill -USR1 "$(cat /tmp/watchdog-<worker>-<inbox>.lock)"   one watchdog (the lock file holds its PID)
#                     mkdir -p /tmp/watchdog-wake && touch /tmp/watchdog-wake/ns-<ns>   every watchdog of namespace <ns>
#                     touch /tmp/watchdog-wake/<worker>                               one watchdog, by name
#                   A wake file counts when it is newer than the backoff's start, so it is never consumed: one touch wakes
#                   every watchdog backing off at that moment, and a stale file wakes none. SIGUSR1 outside a backoff is
#                   ignored (it no longer kills the watchdog).
#   WATCHDOG_WAKE_DIR  directory of those wake files (default /tmp/watchdog-wake; created by the watchdog at the first
#                   backoff, so a seat may need the mkdir -p above before its first touch)
#   WATCHDOG_RATE_LIMIT_ACCOUNT_CHECK  1: during a usage-limit backoff, every ~5 min compare `claude auth status`
#                   (email + orgId) with the account at backoff start and end the wait if it changed (10s time box; an
#                   unreadable status is skipped). Default 0: auth status is never called.
#                   "overloaded" (HTTP 529) is a rate limit, on this path — not a transient error below.
#   WATCHDOG_TRANSIENT_CAP  consecutive sessions that failed (non-zero exit or an is_error result) on a transient
#                   model-API error before the watchdog stops (default 6; 0 = never). Matched on error text only
#                   (stderr, error events, an is_error result — never tool output): "Failed to authenticate.
#                   API Error", 403 "Attention Required! | Cloudflare", "API Error: 403/5xx", 500/502/503/504
#                   status, Internal server error / Bad gateway / Service unavailable / Gateway timeout,
#                   "api_error". Only the terminal error counts: one the session recovered from (a later model
#                   turn, e.g. after a Claude Code api_retry) does not. Never transient: 401, authentication_error,
#                   an expired/revoked OAuth token, an invalid API key (those reach WATCHDOG_RELAUNCH_CAP).
#                   Precedence: rate limit, then API unreachable (ECONNRESET etc.), then transient.
#                   Such a session is booked end_reason "transient" (usage ledger + session-end heartbeat with
#                   backoff.reason "transient"), gets no fallback handoff and leaves WATCHDOG_RELAUNCH_CAP's
#                   streak alone; it is retried after WATCHDOG_TRANSIENT_DELAY doubling per attempt up to
#                   WATCHDOG_TRANSIENT_MAX_S, plus up to 25% jitter. At the cap it posts one type:question
#                   (body.reason "provider-outage", subject says "provider outage": exit_codes, backoff_s, matched)
#                   and is capped like relaunch-cap until newer inbox work. Any other session resets the streak.
#   WATCHDOG_TRANSIENT_DELAY / WATCHDOG_TRANSIENT_MAX_S  first transient backoff / its ceiling, seconds (30 / 300)
#   WATCHDOG_ESCALATE_CHANNEL / WATCHDOG_ESCALATE_TO  where the cap question goes and its "to". Default:
#                   the role "orchestrator" worker of schemas/manifests/<ns>.json next to this script,
#                   else <ns>-orchestrator / "orchestrator".
#
# Stop: Ctrl+C (or stop_worker from the broker).

set -euo pipefail

# Broker-only credentials never reach a session, even from a watchdog started by hand in a shell that
# holds them (start_worker already strips them, lib/workers.js spawnEnv): ADMIN_SECRET (exempt purges),
# ORCHESTRATOR_TOKEN* (reserved orchestrator senders), VERIFIER_TOKEN* (POST /verifications).
unset ADMIN_SECRET ${!ORCHESTRATOR_TOKEN@} ${!VERIFIER_TOKEN@}

# ── Parse args ────────────────────────────────────────────────────────────────

WORKER=${1:-}
if [[ -z "$WORKER" ]]; then
  echo "Usage: $0 <worker> --repo-root <path> --inbox-channel <channel> [--patrol-interval <s>] [--max-session-minutes <m>]"
  exit 1
fi
shift

INBOX_CHANNEL=""
PATROL_INTERVAL=""
PATROL_WATCH_CHANNEL=""      # default derived from the inbox namespace below
REPO_ROOT_OVERRIDE=""
WORK_DIR_OVERRIDE=""         # explicit session working dir (e.g. an isolated worktree)
MAX_SESSION_MINUTES=""
PRINT_CHANNELS=0
ONCE=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --inbox-channel)          INBOX_CHANNEL="$2";          shift 2 ;;
    --patrol-interval)        PATROL_INTERVAL="$2";        shift 2 ;;
    --patrol-watch-channel)   PATROL_WATCH_CHANNEL="$2";   shift 2 ;;
    --repo-root)              REPO_ROOT_OVERRIDE="$2";     shift 2 ;;
    --work-dir)               WORK_DIR_OVERRIDE="$2";      shift 2 ;;
    --max-session-minutes)    MAX_SESSION_MINUTES="$2";    shift 2 ;;
    --print-channels)         PRINT_CHANNELS=1;            shift ;;
    --once)                   ONCE=1;                      shift ;;
    --launcher)               WATCHDOG_LAUNCHER="$2";      shift 2 ;;
    *) echo "[watchdog:$WORKER] Unknown option: $1"; exit 1 ;;
  esac
done

LAUNCHER="${WATCHDOG_LAUNCHER:-cli}"
case "$LAUNCHER" in
  cli) ;;
  sdk) RUNNER="${WATCHDOG_RUNNER:-$(cd "$(dirname "$0")" && pwd)/runner/run-worker.mjs}" ;;
  *) echo "[watchdog:$WORKER] ERROR: WATCHDOG_LAUNCHER='$LAUNCHER' — expected cli or sdk." >&2; exit 2 ;;
esac
USAGE_LEDGER="$(cd "$(dirname "$0")" && pwd)/runner/usage-ledger.mjs"
# WATCHDOG_USAGE_DIR is the fleet ledger dir from the broker .env: start_worker forwards every WATCHDOG_* to tmux
# windows, never RUNNER_USAGE_DIR. Handed to the cli row and the sdk runner as --usage-dir (an operator's
# RUNNER_USAGE_DIR still wins) and un-exported, so neither it nor a derived value reaches the session: a
# session's own tests or checks that spawn a watchdog would otherwise book rows in the fleet ledger.
_USAGE_DIR_ARGS=()
if [[ -n "${WATCHDOG_USAGE_DIR:-}" && -z "${RUNNER_USAGE_DIR:-}" ]]; then _USAGE_DIR_ARGS=(--usage-dir "$WATCHDOG_USAGE_DIR"); fi
export -n WATCHDOG_USAGE_DIR 2>/dev/null || true

# ── Identity ──────────────────────────────────────────────────────────────────
# Derived once and used everywhere: the session's MCP URL (/mcp?[role=&]ns=&as=), and (as WORKER_KEY,
# see below) the broker cursor rewind, the ledger follow-up and the heartbeat sender.
#   ns    WATCHDOG_NAMESPACE (start_worker exports the workers-config entry's "ns"), else the
#         --inbox-channel prefix. With neither there is nothing to derive from — error, never guess.
#   inbox --inbox-channel, else <ns>-<worker> (orchestrators/<x>: <ns>-<x>-orch), as the original
#         client project's original watchdog did for its workers.json entries that never pass the flag.
#   as    WATCHDOG_AS, else the inbox minus "<ns>-" (cb-reviewer -> reviewer, cb-core -> core).
#   role  WATCHDOG_ROLE, else orchestrator for orchestrators/* or an *-orch / *-orchestrator inbox,
#         reviewer when the inbox or worker path names a reviewer, else worker. Sent as role= only
#         when opted in (WATCHDOG_ROLE, WATCHDOG_ROLE_URL=1, WATCHDOG_ROLE_NAMESPACES or WATCHDOG_NS_ADOPTED=1).
NAMESPACE="${WATCHDOG_NAMESPACE:-}"
if [[ -z "$INBOX_CHANNEL" ]]; then
  if [[ -z "$NAMESPACE" ]]; then
    echo "[watchdog:$WORKER] ERROR: no --inbox-channel and no WATCHDOG_NAMESPACE — cannot derive the inbox." >&2
    echo "  Pass --inbox-channel <ns>-<name>, set WATCHDOG_NAMESPACE, or start it with start_worker (exports the config entry's ns)." >&2
    exit 1
  fi
  case "$WORKER" in
    orchestrators/*) INBOX_CHANNEL="${NAMESPACE}-${WORKER#orchestrators/}-orch" ;;
    *)               INBOX_CHANNEL="${NAMESPACE}-${WORKER//\//-}" ;;
  esac
  INBOX_CHANNEL="${INBOX_CHANNEL//\//-}"
  [[ "$PRINT_CHANNELS" -eq 1 ]] || echo "[watchdog:$WORKER] no --inbox-channel — derived: $INBOX_CHANNEL"
fi
[[ -z "$NAMESPACE" ]] && NAMESPACE="${INBOX_CHANNEL%%-*}"
if [[ "$INBOX_CHANNEL" != "${NAMESPACE}-"?* ]]; then
  echo "[watchdog:$WORKER] ERROR: inbox '$INBOX_CHANNEL' is not in namespace '$NAMESPACE' (expected '${NAMESPACE}-<name>')." >&2
  exit 1
fi
WORKER_AS="${WATCHDOG_AS:-${INBOX_CHANNEL#"${NAMESPACE}"-}}"
if [[ -n "${WATCHDOG_ROLE:-}" ]]; then
  WORKER_ROLE="$WATCHDOG_ROLE"
else
  case "$WORKER|$INBOX_CHANNEL" in
    orchestrators\|*|orchestrators/*|*-orch|*-orchestrator) WORKER_ROLE=orchestrator ;;
    *reviewer*)                                            WORKER_ROLE=reviewer ;;
    *)                                                     WORKER_ROLE=worker ;;
  esac
fi
case "$WORKER_ROLE" in
  worker|reviewer|orchestrator|admin) ;;
  *) echo "[watchdog:$WORKER] ERROR: role '$WORKER_ROLE' — expected worker, reviewer, orchestrator or admin." >&2; exit 1 ;;
esac
for _id in "$NAMESPACE" "$WORKER_AS"; do
  if [[ ! "$_id" =~ ^[A-Za-z0-9_.-]{1,64}$ ]]; then
    echo "[watchdog:$WORKER] ERROR: identity '$_id' — letters, digits, _ . - only (max 64)." >&2; exit 1
  fi
done
# role= goes into the URL only when opted in — a role profile hides tools that role prompts may
# still instruct, so roles switch on per namespace at its adoption step. Without role= the session
# keeps the full tool list; ns= and as= are always sent.
ROLE_URL=0; ROLE_URL_REASON="off (set WATCHDOG_ROLE_URL=1 or list '$NAMESPACE' in WATCHDOG_ROLE_NAMESPACES)"
if [[ -n "${WATCHDOG_ROLE:-}" ]]; then
  ROLE_URL=1; ROLE_URL_REASON="on (WATCHDOG_ROLE set)"
elif [[ "${WATCHDOG_ROLE_URL:-0}" == "1" ]]; then
  ROLE_URL=1; ROLE_URL_REASON="on (WATCHDOG_ROLE_URL=1)"
elif [[ ",${WATCHDOG_ROLE_NAMESPACES// /}," == *",${NAMESPACE},"* ]]; then
  ROLE_URL=1; ROLE_URL_REASON="on (WATCHDOG_ROLE_NAMESPACES has '$NAMESPACE')"
elif [[ "${WATCHDOG_NS_ADOPTED:-0}" == "1" && "${WATCHDOG_ROLE_URL:-}" != "0" ]]; then
  ROLE_URL=1; ROLE_URL_REASON="on (namespace '$NAMESPACE' adopted — adopt_namespace)"
fi
# Harness verification (verify-result.mjs, see verify_results): opt-in per namespace, default off.
VERIFY=0; VERIFY_REASON="off (set WATCHDOG_VERIFY=1 or list '$NAMESPACE' in WATCHDOG_VERIFY_NAMESPACES)"
if [[ "${WATCHDOG_VERIFY:-}" == "1" ]]; then
  VERIFY=1; VERIFY_REASON="on (WATCHDOG_VERIFY=1)"
elif [[ "${WATCHDOG_VERIFY:-}" == "0" ]]; then
  VERIFY_REASON="off (WATCHDOG_VERIFY=0)"
elif [[ ",${WATCHDOG_VERIFY_NAMESPACES// /}," == *",${NAMESPACE},"* ]]; then
  VERIFY=1; VERIFY_REASON="on (WATCHDOG_VERIFY_NAMESPACES has '$NAMESPACE')"
fi
# A namespace whose verifications need the verifier credential is verified outside every worker's process
# tree (verify-result.mjs --watch, which holds VERIFIER_TOKEN); this watchdog would only get 403s.
if [[ "$VERIFY" -eq 1 && ",${VERIFIER_TRUST_NAMESPACES// /}," == *",${NAMESPACE},"* ]]; then
  VERIFY=0; VERIFY_REASON="external (VERIFIER_TRUST_NAMESPACES has '$NAMESPACE': the standalone verifier stamps results)"
fi
# Guardrail hook (hooks/guardrails.mjs, see setup_guardrails): opt-in per namespace, default off.
GUARDRAILS=0; GUARDRAILS_REASON="off (set WATCHDOG_GUARDRAILS=1 or list '$NAMESPACE' in WATCHDOG_GUARDRAIL_NAMESPACES)"
if [[ "${WATCHDOG_GUARDRAILS:-}" == "1" ]]; then
  GUARDRAILS=1; GUARDRAILS_REASON="on (WATCHDOG_GUARDRAILS=1)"
elif [[ "${WATCHDOG_GUARDRAILS:-}" == "0" ]]; then
  GUARDRAILS_REASON="off (WATCHDOG_GUARDRAILS=0)"
elif [[ ",${WATCHDOG_GUARDRAIL_NAMESPACES// /}," == *",${NAMESPACE},"* ]]; then
  GUARDRAILS=1; GUARDRAILS_REASON="on (WATCHDOG_GUARDRAIL_NAMESPACES has '$NAMESPACE')"
fi
# Other MCP servers reach the session only through the entry's list or an explicit WATCHDOG_MCP_INHERIT=1.
if [[ "${WATCHDOG_MCP:-1}" != "1" ]]; then MCP_INHERIT_REASON="n/a (WATCHDOG_MCP=0: no MCP flags, the session loads its own servers)"
elif [[ -n "${WATCHDOG_MCP_SERVERS:-}" ]]; then
  _l="${WATCHDOG_MCP_SERVERS//\"/}"; MCP_INHERIT_REASON="list ${_l// /} (entry mcp_servers; overrides WATCHDOG_MCP_INHERIT)"
elif [[ "${WATCHDOG_MCP_INHERIT:-}" == "1" ]]; then MCP_INHERIT_REASON="on (WATCHDOG_MCP_INHERIT=1)"
else MCP_INHERIT_REASON="off (broker only; WATCHDOG_MCP_INHERIT=1 to inherit)"; fi
# ── Model routing ─────────────────────────────────────────────────────────────
# Precedence, highest first: pinned (start_worker model= > entry "model", as CLAUDE_MODEL) > reviewer >
# scope of the next open task, else of a blocked / plan-review one (entry model_by_scope, then
# WATCHDOG_MODEL_BY_SCOPE) > no-task (patrol, or no task of this worker's open in the ledger) > default. Resolved before every launch (resolve_model);
# the model and its reason ride on every heartbeat (model, context.model_reason).
_MODEL_RE='^[A-Za-z0-9._:@/-]{1,100}$'
MODEL_PINNED=0
[[ "${WATCHDOG_MODEL_PINNED:-}" != "0" && -n "${CLAUDE_MODEL:-}" ]] && MODEL_PINNED=1
DEFAULT_MODEL="claude-sonnet-5-5"
[[ "$MODEL_PINNED" -eq 0 && -n "${CLAUDE_MODEL:-}" ]] && DEFAULT_MODEL="$CLAUDE_MODEL"
REVIEWER_MODEL="${WATCHDOG_REVIEWER_MODEL:-claude-opus-5-5}"
NO_TASK_MODEL="${WATCHDOG_NO_TASK_MODEL:-claude-haiku-4-5-20251001}"
SCOPE_MAP="small=claude-sonnet-5-5,medium=claude-sonnet-5-5,large=claude-opus-5-5"
IS_REVIEWER="${WATCHDOG_REVIEWER:-}"
[[ -z "$IS_REVIEWER" ]] && { [[ "$WORKER_ROLE" == "reviewer" ]] && IS_REVIEWER=1 || IS_REVIEWER=0; }
# Model for key $2 in "k=v,k=v" $1 (last wins), or empty — an invalid model id counts as absent.
_map_get() {
  local part v="" IFS=,
  for part in $1; do part="${part// /}"; [[ "${part%%=*}" == "$2" ]] && v="${part#*=}"; done
  [[ "$v" =~ $_MODEL_RE ]] && printf '%s' "$v"
  return 0
}
# Sets SESSION_MODEL / MODEL_REASON. $1 = start reason, $2 = scope of the next open task ("" = none, "-" = unscoped).
resolve_model() {
  local start="${1:-}" scope="${2:-}" m=""
  if [[ "$MODEL_PINNED" -eq 1 ]]; then SESSION_MODEL="$CLAUDE_MODEL"; MODEL_REASON="pinned"
  elif [[ "$IS_REVIEWER" == "1" ]]; then SESSION_MODEL="$REVIEWER_MODEL"; MODEL_REASON="reviewer"
  elif [[ "$start" == "patrol" || -z "$scope" ]]; then SESSION_MODEL="$NO_TASK_MODEL"; MODEL_REASON="no-task"
  else
    if [[ "$scope" != "-" ]]; then
      m=$(_map_get "${WATCHDOG_ENTRY_MODEL_BY_SCOPE:-}" "$scope")
      [[ -z "$m" ]] && m=$(_map_get "${WATCHDOG_MODEL_BY_SCOPE:-}" "$scope")
      [[ -z "$m" ]] && m=$(_map_get "$SCOPE_MAP" "$scope")
    fi
    if [[ -n "$m" ]]; then SESSION_MODEL="$m"; MODEL_REASON="scope:$scope"
    else SESSION_MODEL="$DEFAULT_MODEL"; MODEL_REASON="default"; fi
  fi
  if [[ ! "$SESSION_MODEL" =~ $_MODEL_RE ]]; then
    echo "[watchdog:$WORKER] WARN: model '$SESSION_MODEL' ($MODEL_REASON) is not a valid id — using claude-sonnet-5-5"
    SESSION_MODEL="claude-sonnet-5-5"; MODEL_REASON="default"
  fi
  return 0
}
if [[ "$MODEL_PINNED" -eq 1 ]]; then MODEL_ROUTE="pinned:$CLAUDE_MODEL"
elif [[ "$IS_REVIEWER" == "1" ]]; then MODEL_ROUTE="reviewer:$REVIEWER_MODEL"
else
  MODEL_ROUTE="scope("
  for _s in small medium large; do resolve_model inbox "$_s"; MODEL_ROUTE+="$_s=$SESSION_MODEL,"; done
  MODEL_ROUTE+="no-task=$NO_TASK_MODEL,default=$DEFAULT_MODEL)"
fi
SESSION_MODEL=""; MODEL_REASON=""

MCP_QUERY="ns=${NAMESPACE}&as=${WORKER_AS}"
[[ "$ROLE_URL" -eq 1 ]] && MCP_QUERY="role=${WORKER_ROLE}&${MCP_QUERY}"
# The name the broker knows this worker by: heartbeat/rate-limit sender, inbox cursor and ledger
# workers=. Not opted in: the worker path basename, exactly as the original per-project watchdog keyed them, so
# existing cursors and dashboards carry over. Opted in: WORKER_AS, the same name the session uses.
REGISTRY_NAME="${WORKER##*/}"
WORKER_KEY="$REGISTRY_NAME"
[[ "$ROLE_URL" -eq 1 ]] && WORKER_KEY="$WORKER_AS"
# The usage ledger books sessions under WORKER_AS (record_session_cost; run-worker.mjs books identity.as);
# heartbeats go out as WORKER_KEY. Where the two differ (not opted in, and the worker dir basename is not the
# inbox suffix, e.g. workers/code-reviewer on cb-reviewer), every heartbeat names the ledger's worker in
# context.ledger_worker, so the spend patrol bounds an in-flight session by that worker's last ledger row.
LEDGER_ALIAS=""
[[ "$WORKER_AS" != "$WORKER_KEY" ]] && LEDGER_ALIAS=$(printf ',"ledger_worker":"%s"' "$WORKER_AS")
# Every name the ledger may know this worker by, as the get_task_ledger workers= JSON array (ledger_open,
# session_done_idle): WORKER_KEY, WORKER_AS and the inbox suffix, deduplicated. The ledger matches a task's 'to' or
# its inbox suffix, so asking by WORKER_KEY alone (the dir basename when not opted in: code-reviewer on cb-reviewer)
# finds nothing, and a multi-task session would read as done after its first result.
LEDGER_WORKERS=""
for _n in "$WORKER_KEY" "$WORKER_AS" "${INBOX_CHANNEL#"${NAMESPACE}"-}"; do
  [[ "$_n" =~ ^[A-Za-z0-9_.-]{1,64}$ && ",$LEDGER_WORKERS," != *",\"$_n\","* ]] && LEDGER_WORKERS="${LEDGER_WORKERS:+$LEDGER_WORKERS,}\"$_n\""
done
LEDGER_WORKERS="[${LEDGER_WORKERS}]"
# Every name this worker posts as, passed as exclude_sender on the inbox and patrol checks so its own
# messages never count as pending work (a patrol on <ns>-status would otherwise wake on its own patrol
# status, forever). WORKER_AS is the MCP as= (the session's default sender), REGISTRY_NAME the heartbeat /
# rate-limit sender when not opted in; the judge (entry cb-judge, workers/judge, inbox cb-judge) is
# 'judge' under both. Names the session uses beyond these (a role file's hard-coded from/sender, the
# manifest worker name if it differs) go in WATCHDOG_SELF_SENDERS (comma list).
SELF_SENDERS=""
IFS=',' read -r -a _extra <<<"${WATCHDOG_SELF_SENDERS:-}"
for _n in "$WORKER_AS" "$REGISTRY_NAME" "$WORKER_KEY" ${_extra[@]+"${_extra[@]}"}; do
  _n="${_n#"${_n%%[![:space:]]*}"}"; _n="${_n%"${_n##*[![:space:]]}"}"   # trim
  [[ "$_n" =~ ^[A-Za-z0-9_.-]{1,64}$ && ",$SELF_SENDERS," != *",$_n,"* ]] && SELF_SENDERS="${SELF_SENDERS:+$SELF_SENDERS,}$_n"
done

# Sibling channels sit at the namespace root.
[[ -z "$PATROL_WATCH_CHANNEL" ]] && PATROL_WATCH_CHANNEL="${NAMESPACE}-status"
TELEMETRY_CHANNEL="${NAMESPACE}-telemetry"
STATUS_CHANNEL="${NAMESPACE}-status"
RATE_LIMIT_CHANNEL="${NAMESPACE}-rate-limits"

# Multi-hyphen inbox names (cb-protocol-qa, dv-backend-services) must map to the namespace ROOT
# channels; --print-channels exposes the derivation (channels and identity) so tests can pin it.
if [[ "$PRINT_CHANNELS" -eq 1 ]]; then
  printf 'namespace=%s\ntelemetry=%s\nstatus=%s\nrate_limits=%s\npatrol_watch=%s\ninbox=%s\nrole=%s\nas=%s\nkey=%s\nrole_url=%s\nmcp_query=%s\nverify=%s\nmodel_route=%s\nmodel_warning=%s\nguardrails=%s\nmcp_inherit=%s\nallowed_tools=%s\ndisallowed_tools=%s\nself_senders=%s\n' \
    "$NAMESPACE" "$TELEMETRY_CHANNEL" "$STATUS_CHANNEL" "$RATE_LIMIT_CHANNEL" "$PATROL_WATCH_CHANNEL" "$INBOX_CHANNEL" \
    "$WORKER_ROLE" "$WORKER_AS" "$WORKER_KEY" "$ROLE_URL_REASON" "$MCP_QUERY" "$VERIFY_REASON" "$MODEL_ROUTE" "${WATCHDOG_MODEL_WARNING:-none}" \
    "$GUARDRAILS_REASON" "$MCP_INHERIT_REASON" "${WATCHDOG_ALLOWED_TOOLS:-none}" "${WATCHDOG_DISALLOWED_TOOLS:-none}" "$SELF_SENDERS"
  exit 0
fi

# ── Paths ─────────────────────────────────────────────────────────────────────

# No --repo-root: WATCHDOG_REPO_ROOT, else the first of cwd / this script's dir / its parent that
# holds <worker> (the parent is where the original scripts/watchdog.sh resolved it), else cwd.
if [[ -n "$REPO_ROOT_OVERRIDE" ]]; then
  REPO_ROOT="$REPO_ROOT_OVERRIDE"
elif [[ -n "${WATCHDOG_REPO_ROOT:-}" ]]; then
  REPO_ROOT="$WATCHDOG_REPO_ROOT"
else
  REPO_ROOT="$(pwd)"
  _SELF_DIR="$(cd "$(dirname "$0")" && pwd)"
  for _cand in "$(pwd)" "$_SELF_DIR" "$(dirname "$_SELF_DIR")"; do
    if [[ -d "$_cand/$WORKER" ]]; then REPO_ROOT="$_cand"; break; fi
  done
fi
# --work-dir wins (isolated-worktree mode: the session runs at the worktree root).
# Otherwise the session runs in <repo-root>/<worker>.
if [[ -n "$WORK_DIR_OVERRIDE" ]]; then
  WORKER_DIR="$WORK_DIR_OVERRIDE"
else
  WORKER_DIR="$REPO_ROOT/$WORKER"
fi
CLAUDE="${CLAUDE_BIN:-$(command -v claude 2>/dev/null || echo "$HOME/.local/bin/claude")}"
BROKER_URL="${BROKER_URL:-http://localhost:8080}"
BROKER_SECRET="${BROKER_SECRET:-}"

# ── Orchestrator credential (entry "orchestrator_credential", lib/workers.js orchestratorCredential) ──
# start_worker sets WATCHDOG_ORCH_CREDENTIAL=1 only for an entry its namespace manifest declares with role
# orchestrator, in an ORCHESTRATOR_TRUST_NAMESPACES namespace (with WATCHDOG_ROLE=orchestrator, WATCHDOG_AS=<the
# manifest name>). node reads the token from WATCHDOG_ORCH_TOKEN_FILE (default ~/.config/claude-broker/
# orchestrator.token; absolute, outside the repo, a regular file owned by this user, mode 600) straight into this
# watchdog's curl config (its heartbeats go out as the orchestrator) and the session's MCP config, as an
# X-Orchestrator-Token header. Both files then live in a 0700 dir under the guard base (WATCHDOG_GUARD_DIR)
# instead of /tmp. The token is never in argv, in this shell's variables or in any environment. A failed
# check: the session runs without it (its writes as the orchestrator are refused) and the log says why.
ORCH_CRED=0; _ORCH_DIR=""
if [[ -n "${WATCHDOG_ORCH_CREDENTIAL_REFUSED:-}" ]]; then
  ORCH_CRED_REASON="refused by start_worker: $WATCHDOG_ORCH_CREDENTIAL_REFUSED"
elif [[ "${WATCHDOG_ORCH_CREDENTIAL:-0}" != "1" ]]; then
  ORCH_CRED_REASON="off"
elif [[ "$WORKER_ROLE" != "orchestrator" ]]; then
  ORCH_CRED_REASON="refused: role is $WORKER_ROLE, not orchestrator"
else
  _ORCH_BASE="${WATCHDOG_GUARD_DIR:-$HOME/.config/claude-broker/guard}"
  if mkdir -p "$_ORCH_BASE" && chmod 700 "$_ORCH_BASE" \
     && _ORCH_DIR=$(mktemp -d "$_ORCH_BASE/${WORKER_AS//[^A-Za-z0-9_.-]/-}-orch-XXXXXX") && chmod 700 "$_ORCH_DIR"; then
    ORCH_CRED=1; ORCH_CRED_REASON="pending"
  else
    _ORCH_DIR=""; ORCH_CRED_REASON="refused: cannot create a 0700 dir under $_ORCH_BASE"
  fi
fi
# A mode-600 file for a config that carries a credential: in the orchestrator dir when there is one, else /tmp.
_secret_file() { if [[ -n "$_ORCH_DIR" ]]; then : > "$_ORCH_DIR/$1" && printf '%s' "$_ORCH_DIR/$1"; else mktemp "/tmp/watchdog-$1-XXXXXX"; fi; }

# The bearer token travels in a curl config file (mode 600), never on curl's argv where any
# local user could read it from `ps`.
_CURL_CFG=""
if [[ -n "$BROKER_SECRET" ]]; then
  _CURL_CFG=$(_secret_file curl); chmod 600 "$_CURL_CFG"
  printf 'header = "Authorization: Bearer %s"\n' "$BROKER_SECRET" > "$_CURL_CFG"
fi
_curl() { if [[ -n "$_CURL_CFG" ]]; then curl -K "$_CURL_CFG" "$@"; else curl "$@"; fi; }
# Self-heal: a curl config that vanished under a long-running watchdog (a /tmp cleaner, a stray rm) made every
# broker call fail with curl exit 26 — the inbox check read that as "no work" forever (dx-qa, 2026-11-18). The
# idle loop calls this before each check and rewrites the same file (mode 600, umask 077 so it is never
# world-readable, not even for an instant). The secret never reaches the log. An orchestrator credential
# header is not restored here: the session config still has it, this watchdog's own calls run without it.
_ensure_curl_cfg() {
  [[ -n "$BROKER_SECRET" && -n "$_CURL_CFG" && ! -s "$_CURL_CFG" ]] || return 0
  if [[ ! -d "$(dirname "$_CURL_CFG")" ]]; then _CURL_CFG=$(mktemp "/tmp/watchdog-curl-XXXXXX") || return 0; fi
  ( umask 077; printf 'header = "Authorization: Bearer %s"\n' "$BROKER_SECRET" > "$_CURL_CFG" ) || return 0
  chmod 600 "$_CURL_CFG"
  echo "[watchdog:$WORKER] WARN: curl config $_CURL_CFG was missing — rebuilt (mode 600)$([[ $ORCH_CRED -eq 1 ]] && echo "; the orchestrator credential header is not restored until stop_worker + start_worker")"
}

# Every session gets the broker as an explicit MCP server. Without this a headless worker only
# has broker tools if its checkout happens to carry a .mcp.json (worktrees do not) or the machine
# has a user-scope registration — which may point at a *different* broker. The config lives in a
# mode-600 temp file (it carries the bearer token) and is removed on exit.
_MCP_CFG=""; _MCP_ARGS=()
if [[ "${WATCHDOG_MCP:-1}" == "1" ]]; then
  _MCP_CFG=$(_secret_file mcp); chmod 600 "$_MCP_CFG"
  if [[ -n "$BROKER_SECRET" ]]; then
    printf '{"mcpServers":{"broker":{"type":"http","url":"%s/mcp?%s","headers":{"Authorization":"Bearer %s"}}}}\n' "$BROKER_URL" "$MCP_QUERY" "$BROKER_SECRET" > "$_MCP_CFG"
  else
    printf '{"mcpServers":{"broker":{"type":"http","url":"%s/mcp?%s"}}}\n' "$BROKER_URL" "$MCP_QUERY" > "$_MCP_CFG"
  fi
  _MCP_ARGS=(--mcp-config "$_MCP_CFG")
fi

if [[ ! -d "$WORKER_DIR" ]]; then
  echo "[watchdog:$WORKER] ERROR: directory not found: $WORKER_DIR"
  exit 1
fi
if [[ ! -f "$WORKER_DIR/CLAUDE.md" ]]; then
  echo "[watchdog:$WORKER] WARN: no CLAUDE.md in $WORKER_DIR — the session runs without a role file."
  echo "  Place this worker's role file there (e.g. from 'npm run setup --scaffold-roles')."
fi
if [[ ! -x "$CLAUDE" ]]; then
  echo "[watchdog:$WORKER] ERROR: claude binary not found at '$CLAUDE'"
  echo "  Install Claude Code, or set CLAUDE_BIN to its path."
  exit 1
fi
# node parses JSON below. A broker started by launchd hands its watchdogs a bare
# /usr/bin:/bin:/usr/sbin:/sbin PATH, so look past PATH too: NODE_BIN, then the usual install
# locations, then the newest nvm version.
NODE_BIN="${NODE_BIN:-$(command -v node 2>/dev/null || true)}"
if [[ -z "$NODE_BIN" ]]; then
  for _cand in /usr/local/bin/node /opt/homebrew/bin/node $(ls -d "$HOME"/.nvm/versions/node/v*/bin/node 2>/dev/null | sort -V -r 2>/dev/null); do
    if [[ -x "$_cand" ]]; then NODE_BIN="$_cand"; break; fi
  done
fi
if [[ -z "$NODE_BIN" || ! -x "$NODE_BIN" ]]; then
  echo "[watchdog:$WORKER] ERROR: node is required (used for JSON parsing) — not on PATH; set NODE_BIN"; exit 1
fi
node() { "$NODE_BIN" "$@"; }

# Session PATH. A launchd broker hands its watchdogs a minimal PATH, so sessions missed tools a human
# shell has (~/.local/bin/terraform, nvm's node). Append — never reorder or drop — each dir that exists
# and is not already an entry: $HOME/.local/bin, the node dir, then WATCHDOG_EXTRA_PATH. Pure bash
# (no grep pipelines: set -euo pipefail). Same rule as _extend_path in runner/orchestrator-service.sh;
# keep the two in step.
_extend_path() {
  local _d _added=""
  for _d in "$@"; do
    [[ -n "$_d" && -d "$_d" ]] || continue
    case ":${PATH}:" in *":${_d}:"*) continue ;; esac
    PATH="${PATH:+$PATH:}$_d"; _added="${_added:+$_added:}$_d"
  done
  PATH_ADDED="$_added"
}
_EXTRA_DIRS=()
IFS=':' read -r -a _EXTRA_DIRS <<< "${WATCHDOG_EXTRA_PATH:-}" || true
_extend_path "${HOME:+$HOME/.local/bin}" "$(dirname "$NODE_BIN")" ${_EXTRA_DIRS[@]+"${_EXTRA_DIRS[@]}"}
export PATH
[[ -n "$PATH_ADDED" ]] && echo "[watchdog:$WORKER] session PATH += $PATH_ADDED"

# vitest pool floor. A worktree's untracked .claude/settings.local.json may cap VITEST_MAX_FORKS/THREADS (dx: 3, a
# host-load cap written by an operator script on 2026-11-20, not by this repo); Claude Code applies that env block to
# the session's Bash tool but sets no minimum, and vitest 2.x defaults min to cpus-1 (11 on a 12-CPU host) > 3, so a
# bare `vitest run` aborts "minThreads and maxThreads must not conflict" with 0 tests. 1 is <= any max; an operator
# value wins. Sessions (claude -p and the sdk runner) inherit it; the verifier runs under launchd with neither set.
export VITEST_MIN_FORKS="${VITEST_MIN_FORKS:-1}" VITEST_MIN_THREADS="${VITEST_MIN_THREADS:-1}"

# Orchestrator credential (see above): checks the token file and adds the header to both configs.
if [[ "$ORCH_CRED" -eq 1 ]]; then
  _ORCH_TOP=$(git -C "$WORKER_DIR" rev-parse --show-toplevel 2>/dev/null || true)
  if ! ORCH_CRED_REASON=$(node -e '
    const fs = require("fs"), path = require("path");
    const [file, curlCfg, mcpCfg, ...roots] = process.argv.slice(1);
    const fail = (m) => { process.stdout.write("refused: " + m); process.exit(3); };
    if (!path.isAbsolute(file)) fail(`token file ${file} is not an absolute path`);
    let st; try { st = fs.lstatSync(file); } catch { fail(`token file ${file} not found`); }
    if (!st.isFile()) fail(`token file ${file} is not a regular file (symlinks refused)`);
    if (st.uid !== process.getuid()) fail(`token file ${file} is not owned by this user`);
    if ((st.mode & 0o777) !== 0o600) fail(`token file ${file} has mode ${(st.mode & 0o777).toString(8)}, needs 600`);
    const real = fs.realpathSync(file);
    for (const r of roots.filter(Boolean)) {
      let rr; try { rr = fs.realpathSync(r); } catch { continue; }
      if (real === rr || real.startsWith(rr + path.sep)) fail(`token file ${file} is inside ${r}`);
    }
    const tok = fs.readFileSync(file, "utf8").trim();
    if (!/^[\x21-\x7e]{8,}$/.test(tok) || /["\\]/.test(tok)) fail(`token file ${file} does not hold one printable token`);
    if (curlCfg) fs.appendFileSync(curlCfg, `header = "X-Orchestrator-Token: ${tok}"\n`);
    if (mcpCfg) {
      const c = JSON.parse(fs.readFileSync(mcpCfg, "utf8"));
      c.mcpServers.broker.headers = { ...(c.mcpServers.broker.headers || {}), "X-Orchestrator-Token": tok };
      fs.writeFileSync(mcpCfg, JSON.stringify(c) + "\n");
    }
    process.stdout.write(`on: X-Orchestrator-Token from ${file} in the ${[curlCfg && "watchdog curl", mcpCfg && "session MCP"].filter(Boolean).join(" + ") || "no"} config`);
  ' "${WATCHDOG_ORCH_TOKEN_FILE:-$HOME/.config/claude-broker/orchestrator.token}" "$_CURL_CFG" "$_MCP_CFG" "$REPO_ROOT" "$WORKER_DIR" "$_ORCH_TOP" 2>&1); then
    ORCH_CRED=0
  fi
fi

# Other MCP servers in the config (user scope and local scope from ~/.claude.json, project scope from
# <work-dir>/.mcp.json, project wins), since --strict-mcp-config would otherwise drop them. "broker" is
# always ours. WATCHDOG_MCP_SERVERS (entry list) picks exactly the named ones and reports names found in
# no scope; else WATCHDOG_MCP_INHERIT=1 carries all of them; else the broker only.
if [[ -n "$_MCP_CFG" && ( -n "${WATCHDOG_MCP_SERVERS:-}" || "${WATCHDOG_MCP_INHERIT:-0}" == "1" ) ]]; then
  if _missing=$(node -e '
    const fs = require("fs"), [cfgPath, claudeJson, workDir, list] = process.argv.slice(1);
    const rd = (p) => { try { return JSON.parse(fs.readFileSync(p, "utf8")); } catch { return {}; } };
    const user = rd(claudeJson), cfg = rd(cfgPath);
    const all = { ...(user.mcpServers || {}), ...(((user.projects || {})[workDir] || {}).mcpServers || {}),
                  ...(rd(workDir + "/.mcp.json").mcpServers || {}) };
    let servers = all, missing = [];
    if (list) {
      const names = JSON.parse(list);
      if (!Array.isArray(names)) throw new Error("WATCHDOG_MCP_SERVERS is not a JSON array");
      servers = {};
      for (const n of names) if (n !== "broker") { if (all[n]) servers[n] = all[n]; else missing.push(n); }
    }
    fs.writeFileSync(cfgPath, JSON.stringify({ mcpServers: { ...servers, broker: cfg.mcpServers.broker } }) + "\n");
    process.stdout.write(missing.join(","));
  ' "$_MCP_CFG" "${CLAUDE_CONFIG_DIR:-$HOME}/.claude.json" "$(cd "$WORKER_DIR" && pwd)" "${WATCHDOG_MCP_SERVERS:-}"); then
    if [[ -n "$_missing" ]]; then
      MCP_INHERIT_REASON="${MCP_INHERIT_REASON/ (entry/ missing [$_missing] (entry}"
      echo "[watchdog:$WORKER] WARN: mcp_servers name(s) found in no MCP scope: $_missing — session starts without them"
    fi
  else
    echo "[watchdog:$WORKER] WARN: could not merge other MCP servers ($MCP_INHERIT_REASON); broker only"
  fi
fi
# --strict-mcp-config ignores every other MCP source (user/project scope) so the session sees
# exactly one broker. Older CLIs lack the flag; fall back to --mcp-config alone.
if [[ -n "$_MCP_CFG" ]] && "$CLAUDE" --help 2>/dev/null | grep -q -- "--strict-mcp-config"; then
  _MCP_ARGS+=(--strict-mcp-config)
fi

# ── Tool lists and guardrails ─────────────────────────────────────────────────
# The config entry's allowed_tools / disallowed_tools arrive as JSON arrays (start_worker always sets
# both, "" when the entry has none). cli: --allowedTools / --disallowedTools, one argv per rule;
# sdk: the arrays go to the runner as they are. An invalid value is ignored with a warning.
_json_list() {  # $1 = label, $2 = JSON array of strings; prints one item per line, empty on invalid
  [[ -z "$2" ]] && return 0
  node -e 'try { const a = JSON.parse(process.argv[1]); if (!Array.isArray(a) || a.some(x => typeof x !== "string" || !x.trim() || /[\n\r]/.test(x))) throw 0;
             process.stdout.write(a.map(x => x.trim() + "\n").join("")); } catch { process.exit(3); }' "$2" \
    || echo "[watchdog:$WORKER] WARN: $1 is not a JSON array of tool names — ignored: $2" >&2
}
_TOOL_ARGS=(); _SDK_TOOL_ARGS=(); ALLOWED_JSON=""
for _pair in "allowedTools:${WATCHDOG_ALLOWED_TOOLS:-}" "disallowedTools:${WATCHDOG_DISALLOWED_TOOLS:-}"; do
  _flag="${_pair%%:*}"; _items=()
  while IFS= read -r _it; do [[ -n "$_it" ]] && _items+=("$_it"); done < <(_json_list "WATCHDOG_${_flag}" "${_pair#*:}")
  [[ ${#_items[@]} -eq 0 ]] && continue
  _TOOL_ARGS+=("--$_flag" "${_items[@]}")
  _SDK_TOOL_ARGS+=("--$( [[ "$_flag" == allowedTools ]] && echo allowed-tools || echo disallowed-tools )" "${_pair#*:}")
  [[ "$_flag" == allowedTools ]] && ALLOWED_JSON="${_pair#*:}"
done

# Guardrails on: one config (worker, worktree root, deny log, broker port, extra_deny, allowed_tools) read by the hook
# on both launch paths. cli gets it through a --settings file whose hooks.PreToolUse runs the hook; sdk
# through the runner's --guardrails flag. Opted in but no hook file: refuse to run unguarded.
_GUARD_CFG=""; _GUARD_LOG=""; _GUARD_SETTINGS=""; _GUARD_DIR=""; _GUARD_ARGS=(); GUARD_DENIES=0
if [[ "$GUARDRAILS" -eq 1 ]]; then
  GUARD_HOOK="${WATCHDOG_GUARDRAILS_HOOK:-$(cd "$(dirname "$0")" && pwd)/hooks/guardrails.mjs}"
  if [[ ! -f "$GUARD_HOOK" ]]; then
    echo "[watchdog:$WORKER] ERROR: guardrails $GUARDRAILS_REASON but the hook is missing: $GUARD_HOOK" >&2; exit 1
  fi
  _GUARD_ROOT=$(git -C "$WORKER_DIR" rev-parse --show-toplevel 2>/dev/null || (cd "$WORKER_DIR" && pwd))
  # Config, settings and deny log live in a 0700 dir under ~/.config/claude-broker/guard (WATCHDOG_GUARD_DIR):
  # the hook denies sessions every read and write there, and /tmp is writable by any session. The CLI hook
  # command carries the config inline (--cfg-b64), so nothing the session writes later changes its rules; the
  # SDK runner reads the cfg file once at launch. The config holds no secret (worker, root, log, broker_port,
  # extra_deny, allowed_tools, allow_push_protected): the --cfg-b64 argument is visible in ps.
  _GUARD_BASE="${WATCHDOG_GUARD_DIR:-$HOME/.config/claude-broker/guard}"
  if ! { mkdir -p "$_GUARD_BASE" && chmod 700 "$_GUARD_BASE" && _GUARD_DIR=$(mktemp -d "$_GUARD_BASE/${WORKER_AS//[^A-Za-z0-9_.-]/-}-XXXXXX"); }; then
    echo "[watchdog:$WORKER] ERROR: guardrails $GUARDRAILS_REASON but the guard dir cannot be created under $_GUARD_BASE" >&2; exit 1
  fi
  chmod 700 "$_GUARD_DIR"
  _GUARD_CFG="$_GUARD_DIR/config.json"; _GUARD_LOG="$_GUARD_DIR/deny.log"; _GUARD_SETTINGS="$_GUARD_DIR/settings.json"
  : > "$_GUARD_LOG"; : > "$_GUARD_CFG"; : > "$_GUARD_SETTINGS"; chmod 600 "$_GUARD_CFG" "$_GUARD_SETTINGS" "$_GUARD_LOG"
  node -e '
    const fs = require("fs"), [cfgPath, setPath, worker, root, log, extra, allowed, nodeBin, hook, brokerUrl, allowPush] = process.argv.slice(1);
    const arr = (s, label) => { if (!s) return []; try { const a = JSON.parse(s); if (Array.isArray(a)) return a; } catch {}
                                console.error(`WARN: ${label} is not a JSON array — ignored`); return []; };
    let broker_port = 8080; try { const u = new URL(brokerUrl); broker_port = Number(u.port) || (u.protocol === "https:" ? 443 : 80); } catch {}
    const cfg = JSON.stringify({ worker, root, log, broker_port, extra_deny: arr(extra, "WATCHDOG_GUARDRAILS_EXTRA_DENY"), allowed_tools: arr(allowed, "WATCHDOG_ALLOWED_TOOLS"),
                               ...(allowPush === "1" ? { allow_push_protected: true } : {}) });
    fs.writeFileSync(cfgPath, cfg + "\n");
    const q = (s) => "\x27" + String(s).replace(/\x27/g, "\x27\\\x27\x27") + "\x27";
    const command = [nodeBin, hook, "--cfg-b64", Buffer.from(cfg).toString("base64")].map(q).join(" ");
    fs.writeFileSync(setPath, JSON.stringify({ hooks: { PreToolUse: [{ matcher: "*", hooks: [{ type: "command", command, timeout: 30 }] }] } }) + "\n");
  ' "$_GUARD_CFG" "$_GUARD_SETTINGS" "$WORKER_AS" "$_GUARD_ROOT" "$_GUARD_LOG" "${WATCHDOG_GUARDRAILS_EXTRA_DENY:-}" "$ALLOWED_JSON" "$NODE_BIN" "$GUARD_HOOK" "$BROKER_URL" "${WATCHDOG_GUARDRAILS_ALLOW_PUSH_PROTECTED:-}" 2>&1 \
    | while IFS= read -r _l; do echo "[watchdog:$WORKER] $_l"; done
  _GUARD_ARGS=(--settings "$_GUARD_SETTINGS")
fi
# Copy this session's denies (one line each, from the hook) into the watchdog log; GUARD_DENIES = count.
flush_guard_log() {
  GUARD_DENIES=0
  [[ -n "$_GUARD_LOG" && -s "$_GUARD_LOG" ]] || return 0
  GUARD_DENIES=$(wc -l < "$_GUARD_LOG" | tr -d ' ')
  while IFS= read -r _l; do echo "[watchdog:$WORKER] guardrail $_l"; done < "$_GUARD_LOG"
  : > "$_GUARD_LOG"
}

# ── Cursor / lock files ───────────────────────────────────────────────────────

SAFE_NAME="${WORKER//\//-}"
_SAFE_CHANNEL="${INBOX_CHANNEL//[^a-zA-Z0-9]/-}"
CURSOR_FILE="/tmp/watchdog-${SAFE_NAME}-${_SAFE_CHANNEL}-cursor"
PATROL_CURSOR_FILE="/tmp/watchdog-${SAFE_NAME}-${_SAFE_CHANNEL}-patrol"
LOCK_FILE="/tmp/watchdog-${SAFE_NAME}-${_SAFE_CHANNEL}.lock"
HEARTBEAT_INTERVAL=${WATCHDOG_HEARTBEAT_INTERVAL:-30}
ROTATE_AT_TOKENS=${ROTATE_AT_TOKENS:-150000}
ROTATE_KILL_AFTER_S=${ROTATE_KILL_AFTER_S:-300}
# Rotation signal: when rotation_due first fires in a session, the heartbeat loop writes this flag
# {size, threshold, crossed_at, status_base}; hooks/rotation.mjs (PostToolUse, every namespace,
# independent of guardrails) reads it and tells the session to hand off and exit. Deleted, with its
# .count, before every launch.
ROTATE_FLAG="/tmp/watchdog-${SAFE_NAME}-${_SAFE_CHANNEL}-rotate-flag"
_ROTATION_ON=0
if [[ "$ROTATE_AT_TOKENS" -gt 0 ]]; then
  ROTATION_HOOK="${WATCHDOG_ROTATION_HOOK:-$(cd "$(dirname "$0")" && pwd)/hooks/rotation.mjs}"
  if [[ -f "$ROTATION_HOOK" ]]; then _ROTATION_ON=1
  else echo "[watchdog:$WORKER] WARN: rotation hook missing ($ROTATION_HOOK) — sessions get no ROTATE NOW signal"; fi
fi
# cli: one --settings file carries the guardrail PreToolUse hook (if on) and the rotation PostToolUse
# hook (if on). sdk: the runner gets --guardrails / --rotation-flag instead.
if [[ $_ROTATION_ON -eq 1 ]]; then
  [[ -z "$_GUARD_SETTINGS" ]] && { _GUARD_SETTINGS=$(mktemp /tmp/watchdog-hook-settings-XXXXXX); chmod 600 "$_GUARD_SETTINGS"; echo '{}' > "$_GUARD_SETTINGS"; }
  node -e '
    const fs = require("fs"), [setPath, nodeBin, hook, flag] = process.argv.slice(1);
    const q = (s) => "\x27" + String(s).replace(/\x27/g, "\x27\\\x27\x27") + "\x27";
    const set = JSON.parse(fs.readFileSync(setPath, "utf8") || "{}"); set.hooks = set.hooks || {};
    set.hooks.PostToolUse = [{ matcher: "*", hooks: [{ type: "command", command: [nodeBin, hook, flag].map(q).join(" "), timeout: 10 }] }];
    fs.writeFileSync(setPath, JSON.stringify(set) + "\n");
  ' "$_GUARD_SETTINGS" "$NODE_BIN" "$ROTATION_HOOK" "$ROTATE_FLAG"
fi
[[ -n "$_GUARD_SETTINGS" ]] && _GUARD_ARGS=(--settings "$_GUARD_SETTINGS")
_ROT_SDK_ARGS=(); [[ $_ROTATION_ON -eq 1 ]] && _ROT_SDK_ARGS=(--rotation-flag "$ROTATE_FLAG")
_OUT_ARGS=()
[[ "${WATCHDOG_STREAM_JSON:-1}" == "1" ]] && _OUT_ARGS=(--output-format stream-json --verbose)
# Orchestrator idle end (orch_session_activity) reads "the stream has not grown" as idle. Without partial messages
# nothing reaches the stream while the model thinks or writes one assistant message, so a long turn would read as idle;
# --include-partial-messages streams every delta (type stream_event, which session_scan and the usage ledger skip).
# The idle end needs that signal: it is on only for the cli launcher with stream-json (_ORCH_STREAM=1).
_ORCH_STREAM=0
if [[ "$WORKER_ROLE" == "orchestrator" && "$LAUNCHER" != "sdk" && "${WATCHDOG_STREAM_JSON:-1}" == "1" ]]; then
  _OUT_ARGS+=(--include-partial-messages); _ORCH_STREAM=1
fi

read_cursor()          { [[ -f "$CURSOR_FILE" ]] && cat "$CURSOR_FILE" || echo "0"; }
write_cursor()         { echo "$1" > "$CURSOR_FILE"; }
read_patrol_cursor()   { [[ -f "$PATROL_CURSOR_FILE" ]] && cat "$PATROL_CURSOR_FILE" || echo "0"; }
write_patrol_cursor()  { echo "$1" > "$PATROL_CURSOR_FILE"; }

# ── JSON helpers (Node — guaranteed present, no python3 dependency) ────────────

json_pending() {  # exit 0 if .pending truthy
  [[ -z "$1" ]] && return 1
  printf '%s' "$1" | node -e 'let d="";process.stdin.on("data",c=>d+=c).on("end",()=>{try{process.exit(JSON.parse(d).pending?0:1)}catch{process.exit(1)}})'
}
json_max_id() {
  [[ -z "$1" ]] && { echo "0"; return; }
  printf '%s' "$1" | node -e 'let d="";process.stdin.on("data",c=>d+=c).on("end",()=>{try{console.log(JSON.parse(d).max_id||0)}catch{console.log(0)}})'
}
json_encode() {  # JSON-string-encode stdin
  node -e 'let d="";process.stdin.on("data",c=>d+=c).on("end",()=>process.stdout.write(JSON.stringify(d)))'
}

# Context size comes from the session's own stream-json stdout (captured in $TMPOUT): each
# top-level assistant event carries the usage of the request that produced it, and
# input + cache_read + cache_creation of the LATEST one is exactly the prompt the model just saw.
# Not the transcript JSONL: its path depends on CLAUDE_CONFIG_DIR and an undocumented cwd-slug
# rule, and it interleaves sidechains. Not the final result event: its usage is the session SUM.
# Subagent turns (parent_tool_use_id set) run in their own context and are skipped.
# Line 1: "<size> <cache_read> <cache_create> <session_id|-> <result_is_error 0|1> <rate_limited 0|1> <transient 0|1> <reset_at>".
# reset_at: epoch seconds the usage limit lifts, parsed from the rate-limit error text ("You've hit your 5-hour limit ·
# resets 1:20am (UTC)", "resets Dec 5, 3pm (UTC)"), else 0. A time with no date is its next occurrence in that
# zone (the host zone when none is named); anything in the past or more than 8 days ahead is 0.
# transient: a transient model-API failure (403 Cloudflare / "Failed to authenticate. API Error", 5xx, api_error),
# judged on the same error-only text as the rate limit, and only if terminal: a later top-level assistant turn (the
# model answered after a retry) clears it. A 401 / authentication_error / expired OAuth token is never transient.
# The end-of-session logic gives a rate limit precedence.
# With a second arg "diag", the rest is the text error classification greps: non-JSON lines
# (stderr, plain-text output) plus the result/error/retry events — never tool output, which
# stream-json also carries and which would false-match "429" or "ENOTFOUND".
session_scan() {  # $1 = output file, $2 = "diag" to append diagnostic text
  node -e '
    const fs = require("fs"); let s = ""; try { s = fs.readFileSync(process.argv[1], "utf8"); } catch {}
    const diag = process.argv[2] === "diag", out = [];
    // A rate limit is judged on error text only (stderr lines, error events, an is_error result),
    // never on a successful result or tool output: "429" in a message id or a worker discussing
    // rate limits is not one. The diag text (NET_DOWN) keeps its wider net.
    const RL = /rate.limit|\b429\b|too many requests|overloaded|capacity|hit your (?:[\w-]+ )?limit|usage limit|resets (?:[0-9]|[A-Za-z]{3,9}\.? \d)/i;
    // Transient provider failures ("overloaded" stays a rate limit, above). Keep in step with TRANSIENT_RE below.
    const TR = /Failed to authenticate\.? *API Error|Attention Required!? *\| *Cloudflare|API Error:? *(403|5[0-9][0-9])\b|\b(500|502|503|504)\b[^\n]{0,40}(error|status)|Internal server error|Bad gateway|Service unavailable|Gateway time-?out|"api_error"/i;
    // A permanent auth failure (401, authentication_error, expired/revoked OAuth token, bad API key) is never
    // transient, even inside "Failed to authenticate. API Error": it must reach WATCHDOG_RELAUNCH_CAP at 3.
    const PERM = /\b401\b|authentication_error|OAuth token (has )?(expired|been revoked)|invalid.?(x-)?api.?key/i;
    // tr is judged on the TERMINAL error only: transient text from stderr / an error event / an is_error result
    // is pending until the session shows it recovered (a later top-level assistant turn), which clears it —
    // a recovered api_retry 5xx followed by an unrelated crash is a crash, not a provider outage.
    let u = null, sid = "", isErr = 0, rl = 0, tr = 0, perm = 0, resetAt = 0;
    const MON = ["jan","feb","mar","apr","may","jun","jul","aug","sep","oct","nov","dec"];
    const RESET = /resets\s+(?:(?:on\s+)?([A-Za-z]{3,9})\.?\s+(\d{1,2}),?\s+(?:at\s+)?)?(\d{1,2})(?::(\d{2}))?\s*(am|pm)?(?:\s*\(([^)]+)\))?/i;
    const parseReset = (t) => {
      const m = RESET.exec(t); if (!m) return 0;
      let h = +m[3]; const min = m[4] ? +m[4] : 0, ap = (m[5] || "").toLowerCase();
      if (!ap && !m[4]) return 0;                                   // a bare number ("resets 3") is not a time
      if (ap) { if (h < 1 || h > 12) return 0; h = h % 12 + (ap === "pm" ? 12 : 0); } else if (h > 23) return 0;
      if (min > 59) return 0;
      let tz = m[6] ? m[6].trim() : undefined;
      try { new Intl.DateTimeFormat("en-US", { timeZone: tz }); } catch { tz = undefined; }
      const now = Date.now();
      // Wall clock of an instant in tz, read back as if it were UTC: its difference from the instant is the zone offset.
      const wall = (ms) => { const p = Object.fromEntries(new Intl.DateTimeFormat("en-US", { timeZone: tz, hourCycle: "h23",
        year: "numeric", month: "numeric", day: "numeric", hour: "numeric", minute: "numeric", second: "numeric" })
        .formatToParts(new Date(ms)).map(x => [x.type, +x.value || 0]));
        return Date.UTC(p.year, p.month - 1, p.day, p.hour % 24, p.minute, p.second); };
      const off = Math.round((wall(now) - now) / 60e3) * 60e3, today = new Date(wall(now));
      let mon = today.getUTCMonth(), day = today.getUTCDate(), year = today.getUTCFullYear();
      const dated = !!m[1];
      if (dated) { mon = MON.indexOf(m[1].slice(0, 3).toLowerCase()); day = +m[2]; if (mon < 0 || day < 1 || day > 31) return 0; }
      let at = Date.UTC(year, mon, day, h, min) - off;
      if (!dated && at <= now) at += 86400e3;                       // "resets 1:20am" seen at 23:00 is tomorrow
      if (dated && at < now - 86400e3) at = Date.UTC(year + 1, mon, day, h, min) - off;   // "Jan 2" seen on Dec 30
      return at > now && at - now <= 8 * 86400e3 ? Math.round(at / 1000) : 0;
    };
    const errText = (t) => { if (typeof t !== "string") return; if (RL.test(t)) { rl = 1; if (!resetAt) resetAt = parseReset(t); }
                             if (PERM.test(t)) perm = 1; else if (TR.test(t)) tr = 1; };
    const status429 = (p) => { const st = [p.api_error_status, p.error_status, p.status]; if (st.includes(429)) rl = 1;
                               if (st.includes(401)) perm = 1; else if (st.some(v => [403, 500, 502, 503, 504].includes(v))) tr = 1; };
    for (const l of s.split("\n")) {
      if (!l || l.startsWith("{\"type\":\"stream_event\"")) continue;   // partial-message deltas: no usage, result or error
      let p = null;
      if (l[0] === "{") { try { p = JSON.parse(l); } catch {} }
      if (!p || typeof p !== "object") { errText(l); if (diag) out.push(l); continue; }
      if (typeof p.session_id === "string" && /^[\w-]+$/.test(p.session_id)) sid = p.session_id;
      if (p.type === "assistant" && !p.parent_tool_use_id && !p.error) { tr = 0; perm = 0; }   // the model answered: earlier API errors were recovered
      if (p.type === "assistant" && !p.parent_tool_use_id && p.message && p.message.usage) u = p.message.usage;
      if (p.type === "result") {
        if (p.is_error) { isErr = 1; status429(p); errText(p.result); errText(p.subtype); }
        if (p.errors) errText(JSON.stringify(p.errors));
        if (diag) { if (typeof p.result === "string") out.push(p.result); if (p.errors) out.push(JSON.stringify(p.errors)); if (p.is_error) out.push(String(p.subtype || "")); }
      } else if (p.error || /error|retry/i.test(String(p.subtype || ""))) {
        status429(p); errText(JSON.stringify({ error: p.error, subtype: p.subtype }));
        if (p.error && p.message && Array.isArray(p.message.content)) for (const c of p.message.content) if (c && c.type === "text") errText(c.text);
        if (diag) out.push(JSON.stringify(p));
      }
    }
    const n = (v) => Number.isInteger(v) && v > 0 ? v : 0;
    const read = u ? n(u.cache_read_input_tokens) : 0, create = u ? n(u.cache_creation_input_tokens) : 0;
    const size = u ? n(u.input_tokens) + read + create : 0;
    process.stdout.write(`${size} ${read} ${create} ${sid || "-"} ${isErr} ${rl} ${tr && !perm ? 1 : 0} ${resetAt}\n` + (diag ? out.join("\n") + "\n" : ""));
  ' "$1" "${2:-}" 2>/dev/null || echo "0 0 0 - 0 0 0 0"
}
# Sets CTX_SIZE / CTX_READ / CTX_CREATE / CTX_SID / RESULT_ERR / RATE_ERR / TRANSIENT_ERR / RL_RESET_AT from a session_scan header line.
set_usage() { read -r CTX_SIZE CTX_READ CTX_CREATE CTX_SID RESULT_ERR RATE_ERR TRANSIENT_ERR RL_RESET_AT <<<"$1"; [[ "$CTX_SID" == "-" ]] && CTX_SID=""; TRANSIENT_ERR=${TRANSIENT_ERR:-0}
  [[ "${RL_RESET_AT:-}" =~ ^[0-9]+$ ]] || RL_RESET_AT=0; return 0; }
CTX_SIZE=0; CTX_READ=0; CTX_CREATE=0; CTX_SID=""; RESULT_ERR=0; RATE_ERR=0; TRANSIENT_ERR=0; RL_RESET_AT=0
rotation_due() { [[ "$ROTATE_AT_TOKENS" -gt 0 && "${CTX_SIZE:-0}" -ge "$ROTATE_AT_TOKENS" ]]; }

# ── Broker checks (authenticated — /inbox requires the bearer token) ───────────

check_channel() {
  local channel="$1" since_id="$2"
  _curl -sf --max-time 5 "${BROKER_URL}/inbox?channel=${channel}&since_id=${since_id}" 2>/dev/null || echo ""
}
# Wake checks: the worker's own posts (SELF_SENDERS) do not count as pending; max_id still covers them.
check_channel_for_work() {
  _curl -sf --max-time 5 "${BROKER_URL}/inbox?channel=${1}&since_id=${2}&exclude_sender=${SELF_SENDERS}" 2>/dev/null || echo ""
}
check_inbox() { check_channel_for_work "$INBOX_CHANNEL" "$1"; }

# The idle loop's inbox check. check_inbox turns every failure into "" (= no work), so a check that fails for
# good (curl config gone, broker answering 401/5xx, node unusable) used to idle the watchdog silently forever:
# no launch, no heartbeat, no log line (dx-qa after rate-limit restart #76, 2026-11-18). This one runs in the
# main shell and tells the two apart. Callers fetch with check_inbox (unchanged: "" on failure, rc 0, safe under
# set -e) into INBOX_JSON, then call this with the same since_id: it sets INBOX_CHECK_ERR ("" = the broker answered
# with valid JSON; else "curl exit N" / "unparseable reply") and clears INBOX_JSON on failure. Only a failed check
# repeats the request, to learn curl's exit code. Logs once per transition (failing / recovered), not per poll.
INBOX_CHECK_ERR=""; INBOX_CHECK_FAIL_SINCE=0; INBOX_CHECK_FAILS=0
inbox_classify() {  # $1 = the since_id INBOX_JSON was fetched with
  local rc=0
  if printf '%s' "$INBOX_JSON" | node -e 'let d="";process.stdin.on("data",c=>d+=c).on("end",()=>{try{const j=JSON.parse(d);process.exit(j&&typeof j==="object"&&"pending" in j?0:1)}catch{process.exit(1)}})' 2>/dev/null; then
    INBOX_CHECK_ERR=""
  else
    INBOX_JSON=""
    _curl -sf --max-time 5 -o /dev/null "${BROKER_URL}/inbox?channel=${INBOX_CHANNEL}&since_id=${1}&exclude_sender=${SELF_SENDERS}" 2>/dev/null || rc=$?
    if [[ $rc -ne 0 ]]; then INBOX_CHECK_ERR="curl exit $rc"; else INBOX_CHECK_ERR="unparseable reply"; fi
  fi
  if [[ -n "$INBOX_CHECK_ERR" ]]; then
    INBOX_CHECK_FAILS=$((INBOX_CHECK_FAILS + 1))
    if [[ $INBOX_CHECK_FAIL_SINCE -eq 0 ]]; then
      INBOX_CHECK_FAIL_SINCE=$(date +%s)
      echo "[watchdog:$WORKER] WARN: inbox check on $INBOX_CHANNEL failing ($INBOX_CHECK_ERR) — no launch can happen until it answers; retrying every ${DELAY_IDLE}s"
    fi
  elif [[ $INBOX_CHECK_FAIL_SINCE -ne 0 ]]; then
    echo "[watchdog:$WORKER] inbox check on $INBOX_CHANNEL recovered after $INBOX_CHECK_FAILS failed poll(s) / $(( $(date +%s) - INBOX_CHECK_FAIL_SINCE ))s"
    INBOX_CHECK_FAIL_SINCE=0; INBOX_CHECK_FAILS=0
  fi
  return 0
}

# The broker keeps a server-side read cursor per (worker, channel); a session's turn_start advances
# it as soon as the inbox batch is delivered. When we relaunch because the previous session took the
# batch but never finished (silent exit, timeout, crash), pull every cursor on the inbox back to our
# own cursor so the retry sees the same messages again. Best effort; older brokers return 404.
rewind_broker_cursor() {  # $1 = last inbox id the previous session had already handled
  _curl -sf -X PUT "${BROKER_URL}/cursors" -H "Content-Type: application/json" \
    -d "{\"channel\":\"${INBOX_CHANNEL}\",\"last_id\":${1:-0}}" >/dev/null 2>&1 || true
}

# Pull only this worker's cursor on the inbox back to $1 (lower-only). Used before a follow-up
# launch so turn_start re-delivers tasks that are still open in the ledger.
rewind_worker_cursor() {  # $1 = last_id
  _curl -sf -X PUT "${BROKER_URL}/cursors" -H "Content-Type: application/json" \
    -d "{\"channel\":\"${INBOX_CHANNEL}\",\"worker\":\"${WORKER_KEY}\",\"last_id\":${1:-0}}" >/dev/null 2>&1 || true
}

# Open tasks for this worker per get_task_ledger (MCP — the ledger has no REST twin; the broker's
# transport is stateless, so a bare tools/call works). Counts pending / planning / in-progress / handoff;
# blocked tasks wait on an answer and plan-review tasks on a plan-decision, not on a session — the
# answer or decision lands on the inbox, which launches the next session. Prints "<count> <min_dispatch_id> <scope>" (min over open rows of each newest dispatch) — scope of
# that oldest open task, "-" when it has none. With nothing open, scope is that of the oldest blocked or plan-review task
# (the session answering it is still task work and routes by its scope, never no-task), "none" when there is none either,
# and "0 0 none" when the broker is unreachable or predates the ledger. A 4th field names the in-flight task
# (the fallback handoff's task_id): first by state in-progress, handoff, plan-review, planning, pending, blocked,
# then oldest dispatch_id; "-" when none. blocked is last so a task waiting on its own question is picked only
# when nothing else is in flight, but a task whose only news is a question (a rate-limit notice) is still found. A 5th field lists every task in those states as
# <dispatch_id>:<task_id>,... ("-" when none) for the fallback handoff's files-touched pick.
ledger_open() {
  local body
  body=$(printf '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_task_ledger","arguments":{"status_channel":"%s","prefix":"%s-","only_open":true,"workers":%s}}}' \
    "$STATUS_CHANNEL" "$NAMESPACE" "$LEDGER_WORKERS")
  _curl -sf --max-time 10 -X POST "${BROKER_URL}/mcp" -H "Content-Type: application/json" \
    -H "Accept: application/json, text/event-stream" -d "$body" 2>/dev/null | node -e '
      let d=""; process.stdin.on("data",c=>d+=c).on("end",()=>{ try {
        const line = d.split("\n").find(l => l.startsWith("data:")); const rpc = JSON.parse(line ? line.slice(5) : d);
        const led = JSON.parse(rpc.result.content[0].text);
        const open = led.tasks.filter(t => ["pending","planning","in-progress","handoff"].includes(t.state) && t.dispatch_id);
        const next = open.reduce((a, t) => (!a || t.dispatch_id < a.dispatch_id ? t : a), null);
        const waiting = led.tasks.filter(t => ["blocked","plan-review"].includes(t.state) && t.dispatch_id);
        const route = next || waiting.reduce((a, t) => (!a || t.dispatch_id < a.dispatch_id ? t : a), null);
        const scope = !route ? "none" : /^(small|medium|large)$/.test(route.scope || "") ? route.scope : "-";
        const oldest = (s) => led.tasks.filter(t => t.state === s && t.dispatch_id).reduce((a, t) => (!a || t.dispatch_id < a.dispatch_id ? t : a), null);
        const live = ["in-progress","handoff","plan-review","planning","pending","blocked"].map(oldest).find(Boolean);
        const cands = led.tasks.filter(t => ["in-progress","handoff","plan-review","planning","pending","blocked"].includes(t.state) && t.dispatch_id)
          .map(t => t.dispatch_id + ":" + t.task_id).join(",");
        // Field 2 is the follow-up rewind point: each open row newest dispatch (last_dispatch_id; a pre-v3.x broker
        // lacks it, so dispatch_id), so a re-dispatched open task replays from its latest dispatch, not its first.
        const rewind = open.reduce((m, t) => Math.min(m, t.last_dispatch_id || t.dispatch_id), Infinity);
        console.log(open.length + " " + (open.length ? rewind : 0) + " " + scope + " " + (live ? live.task_id : "-") + " " + (cands || "-"));
      } catch { console.log("0 0 none - -"); } })' 2>/dev/null || echo "0 0 none - -"
}

# First crossing of ROTATE_AT_TOKENS in a session: write the flag hooks/rotation.mjs reads (atomic).
# status_base = the status channel's max id at crossing, so the fallback looks for a handoff after it.
write_rotate_flag() {
  local sb; sb=$(json_max_id "$(check_channel "$STATUS_CHANNEL" 0)")
  printf '{"size":%s,"threshold":%s,"crossed_at":"%s","status_base":%s}\n' "${CTX_SIZE:-0}" "$ROTATE_AT_TOKENS" \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${sb:-0}" > "$ROTATE_FLAG.tmp" && mv -f "$ROTATE_FLAG.tmp" "$ROTATE_FLAG"
}

# Text of an MCP tools/call on the broker ($1 = tool, $2 = arguments JSON); empty on any failure, a tool error
# (result.isError) included, so a caller never parses an error message as data.
mcp_tool_text() {
  _curl -sf --max-time 10 -X POST "${BROKER_URL}/mcp" -H "Content-Type: application/json" -H "Accept: application/json, text/event-stream" \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"$1\",\"arguments\":$2}}" 2>/dev/null | node -e '
      let d=""; process.stdin.on("data",c=>d+=c).on("end",()=>{ try {
        const line = d.split("\n").find(l => l.startsWith("data:")); const rpc = JSON.parse(line ? line.slice(5) : d);
        if (!rpc.result.isError) process.stdout.write(rpc.result.content[0].text || "");
      } catch {} })' 2>/dev/null || true
}

# The open task whose files.write overlaps the worker repo's dirty paths most ($1 = repo root,
# $2 = ledger_open's <dispatch_id>:<task_id>,... list). files.write comes from the dispatches on the inbox
# (one v2 read_messages: the watchdog connects without role=, so get_message is not on its profile); an
# entry matches a dirty path exactly or as its directory. Prints nothing when nothing is dirty, nothing
# overlaps or the top score ties, so the caller keeps the ledger-state pick.
handoff_pick_by_files() {
  local root="$1" cands="$2" dirty min
  [[ -z "$root" || -z "$cands" || "$cands" == "-" ]] && return 0
  dirty=$(git -C "$root" status --porcelain -uall 2>/dev/null)
  [[ -z "$dirty" ]] && return 0
  min=$(tr ',' '\n' <<<"$cands" | cut -d: -f1 | sort -n | head -1)
  mcp_tool_text read_messages "{\"channel\":\"${INBOX_CHANNEL}\",\"since_id\":$((min - 1)),\"filter_type\":\"task\",\"limit\":500}" | node -e '
    let d=""; process.stdin.on("data",c=>d+=c).on("end",()=>{ try {
      const [dirtyRaw, candsRaw] = process.argv.slice(1);
      const dirty = dirtyRaw.split("\n").filter(Boolean).map(l => { const p = l.slice(3), i = p.indexOf(" -> ");
        return (i >= 0 ? p.slice(i + 4) : p).replace(/^"|"$/g, ""); });
      const norm = (w) => String(w).replace(/^\.\//, "").replace(/\/+$/, "");
      const write = new Map();
      for (const l of d.split("\n")) { const m = /^\[#(\d+)\] \S+ <[^>]*>: (.*)$/.exec(l); if (!m) continue;
        try { const fw = JSON.parse(m[2]).files?.write; if (Array.isArray(fw)) write.set(Number(m[1]), fw.map(norm).filter(Boolean)); } catch {} }
      const scored = candsRaw.split(",").map(c => { const i = c.indexOf(":"), fw = write.get(Number(c.slice(0, i))) || [];
        return { tid: c.slice(i + 1), n: dirty.filter(p => fw.some(w => p === w || p.startsWith(w + "/"))).length }; })
        .sort((a, b) => b.n - a.n);
      if (scored[0]?.n > 0 && scored[1]?.n !== scored[0].n) console.log(scored[0].tid);
    } catch {} })' "$dirty" "$cands" 2>/dev/null || true
}

# A session killed for rotation or timeout, or one that crashed leaving its worktree dirty, often dies
# without handoff_notes. If it posted none (as WORKER_KEY / WORKER_AS) since crossing the threshold
# (session start when it never crossed), post one for it: sender = WORKER_KEY, task_id = the ledger's
# in-flight task, notes built from the worker repo's git state. The broker's handoff rewind then pulls
# the inbox cursor back to the dispatch, so the next session re-reads the task and knows work is uncommitted.
# At most one per (task, git HEAD, git status): when WORKER_KEY's newest status for the task is already a
# watchdog fallback with the same git.head and status_short (from this or any earlier session), nothing is
# posted, so a crash loop on a dirty worktree does not flood the status channel or keep rewinding the cursor.
fallback_handoff() {  # $1 = kill-rotation | timeout | crash | no-output (NO_OUTPUT_MAX clean exits, nothing posted)
  local why="$1" base="${STATUS_BASE:-0}" fb root="" task cands pick posted body res prev dup
  if [[ -f "$ROTATE_FLAG" ]]; then
    fb=$(node -e 'try{console.log(JSON.parse(require("fs").readFileSync(process.argv[1],"utf8")).status_base||0)}catch{console.log(0)}' "$ROTATE_FLAG" 2>/dev/null)
    [[ "${fb:-0}" -gt 0 ]] && base=$fb
  fi
  root=$(git -C "$WORKER_DIR" rev-parse --show-toplevel 2>/dev/null || true)
  if [[ "$why" == "crash" ]] && { [[ -z "$root" ]] || [[ -z "$(git -C "$root" status --short 2>/dev/null)" ]]; }; then return 0; fi
  posted=$(mcp_tool_text read_messages "{\"channel\":\"${STATUS_CHANNEL}\",\"since_id\":${base},\"filter_type\":\"status\",\"limit\":500}" | node -e '
    let d=""; process.stdin.on("data",c=>d+=c).on("end",()=>{ const who = process.argv.slice(1);
      const hit = d.split("\n").some(l => { const m = /^\[#\d+\] \S+ <([^>]*)>: (.*)$/.exec(l); if (!m || !who.includes(m[1])) return false;
        try { const p = JSON.parse(m[2]); return !!(p.body && p.body.handoff_notes); } catch { return false; } });
      console.log(hit ? 1 : 0); })' "$WORKER_KEY" "$WORKER_AS" 2>/dev/null)
  if [[ "$posted" == "1" ]]; then echo "[watchdog:$WORKER] session posted its own handoff_notes — no fallback handoff"; return 0; fi
  read -r _ _ _ task cands _ <<<"$(ledger_open)"
  if [[ -z "$task" || "$task" == "-" ]]; then echo "[watchdog:$WORKER] $why with no handoff_notes, but no in-flight task in the ledger — no fallback handoff"; return 0; fi
  pick=$(handoff_pick_by_files "$root" "$cands")
  if [[ -n "$pick" && "$pick" != "$task" ]]; then
    echo "[watchdog:$WORKER] $why: dirty files match $pick's files.write, not ledger pick $task — handing off $pick"
    task=$pick
  fi
  body=$(node -e '
    const [channel, sender, task, why, size, branch, head, status, stat] = process.argv.slice(1);
    const cap = (s, lines, bytes) => { const a = String(s || "").split("\n").filter(Boolean); const more = a.length > lines ? [`… ${a.length - lines} more`] : [];
                                       return a.slice(0, lines).concat(more).join("\n").slice(0, bytes); };
    const st = cap(status, 60, 6000);
    const files = st.split("\n").filter(l => l && !l.startsWith("…")).map(l => l.slice(3));
    const content = { type: "status", task_id: task, from: sender, to: "orchestrator",
      subject: `watchdog fallback handoff — ${why} at ${size} tokens`,
      body: { handoff_notes: { done: [], pending: ["session ended (" + why + ") before posting handoff_notes; see git state"],
                               files_touched: files, next_step: `inspect uncommitted work on ${branch || "the worker branch"} and continue the task` },
              git: { branch, head, status_short: st, diff_stat: cap(stat, 40, 3000) }, source: "watchdog" } };
    process.stdout.write(JSON.stringify({ channel, sender, content: JSON.stringify(content) }));
  ' "$STATUS_CHANNEL" "$WORKER_KEY" "$task" "$why" "${CTX_SIZE:-0}" \
    "$([[ -n "$root" ]] && git -C "$root" rev-parse --abbrev-ref HEAD 2>/dev/null)" "$([[ -n "$root" ]] && git -C "$root" rev-parse --short HEAD 2>/dev/null)" \
    "$([[ -n "$root" ]] && git -C "$root" status --short 2>/dev/null)" "$([[ -n "$root" ]] && git -C "$root" diff --stat HEAD 2>/dev/null)")
  prev=$(mcp_tool_text read_messages "{\"channel\":\"${STATUS_CHANNEL}\",\"filter_sender\":\"${WORKER_KEY}\",\"filter_type\":\"status\",\"limit\":100}")
  if [[ -z "$prev" ]]; then
    echo "[watchdog:$WORKER] WARN: could not read $STATUS_CHANNEL to dedupe the fallback handoff for $task — posting anyway"
  else
    dup=$(printf '%s' "$prev" | node -e '
      let d=""; process.stdin.on("data",c=>d+=c).on("end",()=>{ try {
        const want = JSON.parse(JSON.parse(process.argv[1]).content), g = want.body.git;
        let last = null;
        for (const l of d.split("\n")) { const m = /^\[#\d+\] \S+ <[^>]*>: (.*)$/.exec(l); if (!m) continue;
          try { const p = JSON.parse(m[1]); if (p.task_id === want.task_id) last = p; } catch {} }
        const lg = last?.body?.git;
        console.log(last?.body?.source === "watchdog" && lg && lg.head === g.head && lg.status_short === g.status_short ? 1 : 0);
      } catch { console.log(0); } })' "$body" 2>/dev/null)
    if [[ "$dup" == "1" ]]; then
      echo "[watchdog:$WORKER] $why: newest status for $task is already a watchdog fallback at the same git HEAD and status — not posting another"
      return 0
    fi
  fi
  res=$(_curl -sf --max-time 10 -X POST "${BROKER_URL}/messages" -H "Content-Type: application/json" -d "$body" 2>/dev/null || true)
  if [[ -n "$res" ]]; then echo "[watchdog:$WORKER] fallback handoff posted for $task ($why, no handoff_notes from the session): $res"
  else echo "[watchdog:$WORKER] WARN: fallback handoff for $task ($why) could not be posted"; fi
  return 0
}

# Heartbeat with the session's real context usage (CTX_* — see session_scan). $3 is an optional
# extra member for the context object (e.g. ',"backoff":{...}'): context is the one open object in
# the strict *-telemetry schemas, so watchdog annotations travel there.
emit_heartbeat() {
  local state="$1" exit_code="${2:-}" extra="${3:-}"
  local ts hb pct=0 rec=false sid="" act
  ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  if [[ "$ROTATE_AT_TOKENS" -gt 0 ]]; then pct=$(( ${CTX_SIZE:-0} * 100 / ROTATE_AT_TOKENS )); fi
  rotation_due && rec=true
  [[ -n "${CTX_SID:-}" ]] && sid=$(printf ',"session_id":"%s"' "$CTX_SID")
  # HB_ACT_EXTRA: extra activity members, set only by the session monitor while stalled (',"last_tool_call_ts":"…"').
  if [[ -n "$exit_code" ]]; then act=$(printf '{"state":"%s","exit_code":%s%s}' "$state" "$exit_code" "${HB_ACT_EXTRA:-}")
  else act=$(printf '{"state":"%s"%s}' "$state" "${HB_ACT_EXTRA:-}"); fi
  local cost=""
  [[ "$state" == "session-end" && "${SESSION_COST:-null}" != "null" ]] && cost=$(printf ',"cost_since_start":{"estimated_usd":%s}' "$SESSION_COST")
  # context.started_at (session launch, ISO 8601 UTC) rides with every cost so the spend patrol can prorate it over
  # the session's span when no earlier beat or prior session end bounds it (spend-patrol.mjs telemetryDeltas).
  # In context, not top level: the strict v2 *-telemetry schemas close the top level.
  local started=""
  [[ -n "$cost" && -n "${SESSION_STARTED:-}" ]] && started=$(printf ',"started_at":"%s"' "$SESSION_STARTED")
  # The session had no result event: the cost is the ledger's stream-usage estimate, not a billed figure.
  [[ -n "$cost" && "${SESSION_COST_ESTIMATED:-false}" == "true" ]] && started="${started},\"cost_estimated\":true"
  [[ -n "$MODEL_REASON" ]] && extra=$(printf ',"model_reason":"%s"%s' "$MODEL_REASON" "$extra")
  hb=$(printf '{"type":"heartbeat","from":"%s","ts":"%s","model":"%s"%s,"context":{"size_tokens":%s,"cache_read":%s,"cache_create":%s,"tier_threshold_pct":%s,"rotation_recommended":%s%s%s%s},"activity":%s%s}' \
    "$WORKER_KEY" "$ts" "${SESSION_MODEL:-$DEFAULT_MODEL}" "$sid" "${CTX_SIZE:-0}" "${CTX_READ:-0}" "${CTX_CREATE:-0}" "$pct" "$rec" "$LEDGER_ALIAS" "$started" "$extra" "$act" "$cost")
  _curl -sf -X POST "${BROKER_URL}/messages" -H "Content-Type: application/json" \
    -d "{\"channel\":\"${TELEMETRY_CHANNEL}\",\"sender\":\"${WORKER_KEY}\",\"content\":$(printf '%s' "$hb" | json_encode)}" \
    >/dev/null 2>&1 || true
}

# Session cost from $TMPOUT (the result event's total_cost_usd): one usage-ledger row (cli launcher;
# run-worker.mjs books its own) and SESSION_COST for the session-end heartbeat. Never fails the loop:
# a missing cost or ledger error is a WARN line and SESSION_COST=null.
# A session with no result event (timeout, rotation kill, crash) gets an estimate from the per-message usage
# in its stream (usage-ledger.mjs "estimated cost"): the row books it as cost_estimated_usd with end_reason,
# cost_usd stays null, and SESSION_COST carries it to the heartbeat with SESSION_COST_ESTIMATED=true.
# Needs EXIT_CODE, ROTATED, DONE_IDLE, RATE_ERR and TRANSIENT of the session that just ended.
record_session_cost() {
  local out billed est reason nowrite=()
  [[ "$LAUNCHER" == "sdk" ]] && nowrite=(--no-write)
  if [[ "${ROTATED:-false}" == "true" ]]; then reason=kill-rotation
  elif [[ "${DONE_IDLE:-false}" == "true" ]]; then reason=done-idle
  elif [[ "${RATE_ERR:-0}" == "1" ]]; then reason=rate-limited
  elif [[ "${TRANSIENT:-false}" == "true" ]]; then reason=transient
  elif [[ "${EXIT_CODE:-0}" -eq 124 ]]; then reason=timeout
  elif [[ "${EXIT_CODE:-0}" -ne 0 ]]; then reason=crash
  else reason=no-result; fi
  out=$("$NODE_BIN" "$USAGE_LEDGER" watchdog-row --output "$TMPOUT" --ns "$NAMESPACE" --worker "$WORKER_AS" \
    --model "${SESSION_MODEL:-$DEFAULT_MODEL}" --exit-code "${EXIT_CODE:-0}" --started "$SESSION_STARTED" \
    --ended "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --end-reason "$reason" --repo-root "$REPO_ROOT" \
    ${_USAGE_DIR_ARGS[@]+"${_USAGE_DIR_ARGS[@]}"} ${nowrite[@]+"${nowrite[@]}"}) || out=""
  # Line 1: billed cost or "null"; optional line 2: "estimated <usd>" (no result event).
  billed=$(head -n 1 <<<"$out"); [[ "$billed" =~ ^[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$ ]] || billed=""
  est=$(sed -n 's/^estimated \([0-9][0-9.eE+-]*\)$/\1/p' <<<"$out")
  SESSION_COST_ESTIMATED=false
  if [[ -n "$billed" ]]; then SESSION_COST="$billed"
  elif [[ "$est" =~ ^[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$ ]]; then SESSION_COST="$est"; SESSION_COST_ESTIMATED=true
  else SESSION_COST=null; fi
  return 0
}

# Rate-limit event for the broker's /rate-limits view and dashboard panel.
emit_rate_limit() {  # $1 = backoff seconds
  local ts ev
  ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  ev=$(printf '{"type":"rate-limit","from":"%s","ts":"%s","model":"%s","backoff_s":%s,"start_reason":"%s","restart_count":%s}' \
    "$WORKER_KEY" "$ts" "${SESSION_MODEL:-$DEFAULT_MODEL}" "$1" "${START_REASON:-unknown}" "$RESTART_COUNT")
  _curl -sf -X POST "${BROKER_URL}/messages" -H "Content-Type: application/json" \
    -d "{\"channel\":\"${RATE_LIMIT_CHANNEL}\",\"sender\":\"${WORKER_KEY}\",\"content\":$(printf '%s' "$ev" | json_encode)}" \
    >/dev/null 2>&1 || true
}

# What the session that just ended posted on the status channel after $1 (STATUS_BASE), as WORKER_KEY or
# WORKER_AS: "<result 0|1> <own_handoff 0|1>". own_handoff = a status with body.handoff_notes that is not a
# watchdog fallback (body.source "watchdog"). An unreadable channel prints "0 0": the session counts as no progress.
session_progress() {
  mcp_tool_text read_messages "{\"channel\":\"${STATUS_CHANNEL}\",\"since_id\":${1:-0},\"limit\":500}" | node -e '
    let d=""; process.stdin.on("data",c=>d+=c).on("end",()=>{ const who = process.argv.slice(1); let r = 0, h = 0;
      for (const l of d.split("\n")) { const m = /^\[#\d+\] \S+ <([^>]*)>: (.*)$/.exec(l); if (!m || !who.includes(m[1])) continue;
        let p; try { p = JSON.parse(m[2]); } catch { continue; } if (!p || typeof p !== "object") continue;
        if (p.type === "result") r = 1;
        if (p.type === "status" && p.body && p.body.handoff_notes && p.body.source !== "watchdog") h = 1; }
      console.log(r + " " + h); })' "$WORKER_KEY" "$WORKER_AS" 2>/dev/null || echo "0 0"
}

# Whether the running session is finished but has not exited ($1 = STATUS_BASE, $2 = inbox max id it was
# launched with): prints "done" only when (a) it posted a result, plan or question on the status channel after $1 as
# WORKER_KEY/WORKER_AS, (b) get_task_ledger answers and holds no pending / planning / in-progress / handoff
# task for any name in LEDGER_WORKERS (plan-review and blocked wait on the orchestrator, not on this session) and (c) the
# inbox has no non-self message above $2. Anything unreadable prints "busy": never end a session on a guess.
session_done_idle() {
  local led inbox
  inbox=$(check_inbox "${2:-0}")
  [[ -n "$inbox" ]] || { echo busy; return 0; }
  json_pending "$inbox" && { echo busy; return 0; }
  led=$(mcp_tool_text get_task_ledger "$(printf '{"status_channel":"%s","prefix":"%s-","only_open":true,"workers":%s}' "$STATUS_CHANNEL" "$NAMESPACE" "$LEDGER_WORKERS")")
  [[ -n "$led" ]] || { echo busy; return 0; }
  { printf '%s\n\x1e\n' "$led"; mcp_tool_text read_messages "{\"channel\":\"${STATUS_CHANNEL}\",\"since_id\":${1:-0},\"limit\":500}"; } | node -e '
    let d=""; process.stdin.on("data",c=>d+=c).on("end",()=>{ const who = process.argv.slice(1);
      const i = d.indexOf("\n\x1e\n"); let led; try { led = JSON.parse(d.slice(0, i)); } catch { return console.log("busy"); }
      if (!led || !Array.isArray(led.tasks)) return console.log("busy");
      if (led.tasks.some(t => ["pending","planning","in-progress","handoff"].includes(t.state))) return console.log("busy");
      let posted = false;
      for (const l of d.slice(i + 3).split("\n")) { const m = /^\[#\d+\] \S+ <([^>]*)>: (.*)$/.exec(l); if (!m || !who.includes(m[1])) continue;
        let p; try { p = JSON.parse(m[2]); } catch { continue; }
        if (p && ["result","plan","question"].includes(p.type)) posted = true; }
      console.log(posted ? "done" : "busy"); })' "$WORKER_KEY" "$WORKER_AS" 2>/dev/null || echo busy
}

# Orchestrator idle detection ($1 = the session's stream file): prints "<idle_seconds> <open 0|1>". idle_seconds =
# time since the stream file last grew (stream-json with --include-partial-messages writes every event and every
# delta, so a session that thinks, writes, calls a tool or gets a tool result writes; see _ORCH_STREAM). open = a foreground tool_use with no tool_result yet (a long test run, a subagent), which is work
# even though the stream is quiet; an open wait_for_messages, or a Bash running orchestrator-watch.sh / orchestrate.mjs,
# is the session waiting and does not count. Unreadable prints "0 1 0 - -": never end a session on a guess.
# Fields 3-5 serve WATCHDOG_STALL_S (every role): waiting = 1 when tool calls are open and every one is such a wait;
# the open tool's name (the newest non-waiting one, else the newest open one, "-" when none); the ISO time the
# stream file last grew.
orch_session_activity() {
  node -e '
    const fs = require("fs"); let st, s;
    try { st = fs.statSync(process.argv[1]); s = fs.readFileSync(process.argv[1], "utf8"); } catch { console.log("0 1 0 - -"); process.exit(0); }
    const open = new Map();
    for (const l of s.split("\n")) {
      if (l[0] !== "{" || l.startsWith("{\"type\":\"stream_event\"")) continue; let p; try { p = JSON.parse(l); } catch { continue; }
      const c = p && p.message && Array.isArray(p.message.content) ? p.message.content : [];
      for (const x of c) {
        if (!x || typeof x !== "object") continue;
        if (p.type === "assistant" && x.type === "tool_use" && x.id) open.set(x.id, x);
        else if (x.type === "tool_result" && x.tool_use_id) open.delete(x.tool_use_id);
      }
    }
    const waiting = (t) => /(^|__)wait_for_messages$/.test(String(t.name || "")) ||
      (t.name === "Bash" && /orchestrator-watch\.sh|orchestrate\.mjs/.test(String((t.input || {}).command || "")));
    const all = [...open.values()], busy = all.filter(t => !waiting(t));
    const tool = (busy.length ? busy : all).slice(-1).map(t => String(t.name || "").replace(/[^A-Za-z0-9_.:-]/g, "").slice(0, 80))[0] || "-";
    console.log(Math.max(0, Math.floor((Date.now() - st.mtimeMs) / 1000)) + " " + (busy.length ? 1 : 0) + " " +
      (all.length && !busy.length ? 1 : 0) + " " + tool + " " + new Date(Math.floor(st.mtimeMs / 1000) * 1000).toISOString().replace(".000Z", "Z"));
  ' "$1" 2>/dev/null || echo "0 1 0 - -"
}

# One type:status per stall on the status channel (WATCHDOG_STALL_S): $1 idle_s, $2 since (ISO), $3 open tool or "-",
# $4 session pid. task_id = the ledger's in-flight task (as fallback_handoff picks it), else stall-<date>.
# No handoff_notes: it rewinds no cursor. body.source "watchdog-stall" keeps it out of the fallback handoff dedupe.
post_stall_note() {
  local task body res
  read -r _ _ _ task _ <<<"$(ledger_open)"
  [[ -z "$task" || "$task" == "-" ]] && task="stall-$(date -u +%Y-%m-%d)"
  body=$(node -e '
    const [channel, sender, task, idle, since, tool, pid] = process.argv.slice(1);
    const t = tool === "-" ? null : tool;
    const content = { type: "status", task_id: task, from: sender, to: "orchestrator",
      subject: `stalled: no session output for ${idle}s (open tool: ${t || "none"})`,
      body: { stall: { idle_s: Number(idle), since, open_tool: t }, pid: Number(pid), source: "watchdog-stall" } };
    process.stdout.write(JSON.stringify({ channel, sender, content: JSON.stringify(content) }));
  ' "$STATUS_CHANNEL" "$WORKER_KEY" "$task" "$1" "$2" "$3" "$4")
  res=$(_curl -sf --max-time 10 -X POST "${BROKER_URL}/messages" -H "Content-Type: application/json" -d "$body" 2>/dev/null || true)
  if [[ -n "$res" ]]; then echo "[watchdog:$WORKER] stall note posted for $task: $res"
  else echo "[watchdog:$WORKER] WARN: stall note for $task could not be posted"; fi
  return 0
}

# Inbox id an orchestrator session has already seen ($1 = launch max id): the higher of $1 and the session's own
# broker cursor on the inbox (WORKER_AS / WORKER_KEY), so a message it read itself mid-session is not "new".
orch_seen_inbox_id() {
  local base="${1:-0}" k c
  for k in "$WORKER_AS" "$WORKER_KEY"; do
    c=$(_curl -sf --max-time 5 "${BROKER_URL}/cursors?worker=${k}" 2>/dev/null | node -e '
      let d=""; process.stdin.on("data",x=>d+=x).on("end",()=>{ try { const r = (JSON.parse(d).cursors || []).find(c => c.channel === process.argv[1]);
        console.log(r && Number.isInteger(r.last_id) ? r.last_id : 0); } catch { console.log(0); } })' "$INBOX_CHANNEL" 2>/dev/null || echo 0)
    [[ "$c" =~ ^[0-9]+$ && "$c" -gt "$base" ]] && base=$c
  done
  echo "$base"
}

# Where a cap question goes: "<channel> <to>". WATCHDOG_ESCALATE_CHANNEL / _TO win; else the manifest's
# role "orchestrator" worker (schemas/manifests/<ns>.json next to this script); else <ns>-orchestrator.
escalate_target() {
  local ch="${WATCHDOG_ESCALATE_CHANNEL:-}" to="${WATCHDOG_ESCALATE_TO:-}" m
  if [[ -z "$ch" || -z "$to" ]]; then
    m=$(node -e 'try { const w = (JSON.parse(require("fs").readFileSync(process.argv[1], "utf8")).workers || []).find(x => x && x.role === "orchestrator");
        if (w && /^[\w.-]+$/.test(w.inbox || "") && /^[\w.-]+$/.test(w.name || "")) console.log(w.inbox + " " + w.name); } catch {}' \
        "$(cd "$(dirname "$0")" && pwd)/schemas/manifests/${NAMESPACE}.json" 2>/dev/null || true)
    [[ -z "$ch" ]] && ch="${m%% *}"; [[ -z "$to" && -n "$m" ]] && to="${m#* }"
  fi
  echo "${ch:-${NAMESPACE}-orchestrator} ${to:-orchestrator}"
}

# Post a cap question to the orchestrator inbox ($1 = relaunch-cap | rate-limit-cap | provider-outage, $2 = count,
# $3 = JSON object merged into body). The task_id is the ledger's in-flight task, else a per-day watchdog id.
# The answer is expected on this worker's inbox, which is what lifts the capped state.
# rate-limit-cap is a notice, not a question (retries continue, nothing waits on an answer): it goes out as
# type:status on the status channel with body.reason, so open_questions and the ledger never show the task
# as blocked on it and the orchestrator loop does not wake for it. It carries no handoff_notes (no rewind).
escalate() {
  local reason="$1" count="$2" extra="${3:-}" task ch to body res kind=question
  [[ -z "$extra" ]] && extra='{}'
  read -r _ _ _ task _ <<<"$(ledger_open)"
  [[ -z "$task" || "$task" == "-" ]] && task="${NAMESPACE}-watchdog-${SAFE_NAME}-$(date -u +%Y-%m-%d)"
  read -r ch to <<<"$(escalate_target)"
  [[ "$reason" == "rate-limit-cap" ]] && { ch="$STATUS_CHANNEL"; kind=status; }
  body=$(node -e '
    const [channel, sender, to, task, reason, count, extra, reply, worker] = process.argv.slice(1);
    let x = {}; try { x = JSON.parse(extra) || {}; } catch {}
    const what = reason === "relaunch-cap"
      ? `${count} sessions ended ${(x.end_reasons || []).join("/") || "failed"} without a result on ${task} — stopped relaunching`
      : reason === "provider-outage"
      ? `provider outage — ${count} sessions in a row failed on transient model-API errors (${x.matched || "API error"}) on ${task}, not a crash loop — stopped relaunching`
      : `${count} rate-limited sessions in a row on ${task} — still retrying every ${x.backoff_max_s}s`;
    const content = reason === "rate-limit-cap"
      ? { type: "status", task_id: task, from: sender, to, subject: `${worker}: ${what}`.slice(0, 200),
          body: { reason, worker: sender, task_id: task, count: Number(count), ...x,
                  note: "Notice only, nothing to answer: retries continue at the backoff ceiling. Stop the worker or switch its model if the limit will not lift.",
                  source: "watchdog" } }
      : { type: "question", task_id: task, from: sender, to,
          subject: `${worker}: ${what}`.slice(0, 200),
          body: { reason, worker: sender, task_id: task, count: Number(count), ...x, expected_reply_channel: reply,
                  question: reason === "relaunch-cap"
                    ? "The watchdog launches nothing for this worker until a message lands on its inbox: answer here, re-dispatch, or stop the worker."
                    : "The model API (or its credentials) kept failing — this is a provider outage, not a task crash. The watchdog launches nothing for this worker until a message lands on its inbox: answer here once the API is back, or stop the worker if the credentials need fixing.",
                  source: "watchdog" } };
    process.stdout.write(JSON.stringify({ channel, sender, content: JSON.stringify(content) }));
  ' "$ch" "$WORKER_KEY" "$to" "$task" "$reason" "$count" "$extra" "$INBOX_CHANNEL" "$WORKER")
  res=$(_curl -sf --max-time 10 -X POST "${BROKER_URL}/messages" -H "Content-Type: application/json" -d "$body" 2>/dev/null || true)
  if [[ -n "$res" ]]; then echo "[watchdog:$WORKER] $reason: $kind posted to $ch for $task: $res"
  else echo "[watchdog:$WORKER] WARN: $reason $kind to $ch for $task could not be posted"; fi
  return 0
}

# Give up on an in-flight task after WATCHDOG_RELAUNCH_CAP rounds of silent clean exits ($1 = task_id,
# $2 = sessions). A type:result FAIL (source watchdog) on the status channel, so the ledger shows the task
# failed instead of the cursor skipping it silently; the orchestrator re-dispatches to reopen it.
give_up_result() {
  local task="$1" n="$2" body res
  body=$(node -e '
    const [channel, sender, task, n, worker] = process.argv.slice(1);
    const content = { type: "result", task_id: task, from: sender, to: "orchestrator",
      subject: `${worker}: gave up on ${task}`.slice(0, 200),
      summary: `FAIL — watchdog: ${n} sessions exited without a result on ${task}`,
      body: { reason: "no-output-cap", sessions: Number(n), source: "watchdog",
              next_step: "re-dispatch the task (or answer on the worker inbox) to reopen it" } };
    process.stdout.write(JSON.stringify({ channel, sender, content: JSON.stringify(content) }));
  ' "$STATUS_CHANNEL" "$WORKER_KEY" "$task" "$n" "$WORKER")
  res=$(_curl -sf --max-time 10 -X POST "${BROKER_URL}/messages" -H "Content-Type: application/json" -d "$body" 2>/dev/null || true)
  if [[ -n "$res" ]]; then echo "[watchdog:$WORKER] no-output cap: FAIL result posted for $task: $res"
  else echo "[watchdog:$WORKER] WARN: no-output cap FAIL result for $task could not be posted"; fi
  [[ -n "$res" ]]
}

# ── Restart delays / limits ───────────────────────────────────────────────────

# WATCHDOG_DELAY_CRASH / WATCHDOG_DELAY_RATE_LIMIT exist for the tests (crash loops in seconds, not minutes).
DELAY_IDLE=10; DELAY_NORMAL=2; DELAY_CRASH=${WATCHDOG_DELAY_CRASH:-15}
DELAY_RATE_LIMIT=${WATCHDOG_DELAY_RATE_LIMIT:-60}; RATE_LIMIT_MAX=${WATCHDOG_RATE_LIMIT_MAX_S:-300}
DONE_GRACE_S=${WATCHDOG_DONE_GRACE_S:-120}; [[ "$DONE_GRACE_S" =~ ^[0-9]+$ ]] || DONE_GRACE_S=120
ORCH_IDLE_S=${WATCHDOG_ORCH_IDLE_S:-120}; [[ "$ORCH_IDLE_S" =~ ^[0-9]+$ ]] || ORCH_IDLE_S=120
ORCH_IDLE_END_S=${WATCHDOG_ORCH_IDLE_END_S:-900}; [[ "$ORCH_IDLE_END_S" =~ ^[0-9]+$ ]] || ORCH_IDLE_END_S=900
STALL_S=${WATCHDOG_STALL_S:-2700}; [[ "$STALL_S" =~ ^[0-9]+$ ]] || STALL_S=2700
STALL_KILL=0; [[ "${WATCHDOG_STALL_KILL:-0}" == "1" ]] && STALL_KILL=1
STALL_KILL_GRACE_S=${WATCHDOG_STALL_KILL_GRACE_S:-900}; [[ "$STALL_KILL_GRACE_S" =~ ^[0-9]+$ ]] || STALL_KILL_GRACE_S=900
RELAUNCH_CAP=${WATCHDOG_RELAUNCH_CAP:-3}; RATE_LIMIT_CAP=${WATCHDOG_RATE_LIMIT_CAP:-6}
# Streaks (see WATCHDOG_RELAUNCH_CAP): failed sessions with no progress, rate-limited sessions.
FAIL_STREAK=0; FAIL_CODES=""; FAIL_REASONS=""; RL_STREAK=0; RL_WAITS=""; RL_ESCALATED=0
# Transient model-API failures (WATCHDOG_TRANSIENT_CAP): their own streak, never FAIL_STREAK.
TRANSIENT_CAP=${WATCHDOG_TRANSIENT_CAP:-6}; [[ "$TRANSIENT_CAP" =~ ^[0-9]+$ ]] || TRANSIENT_CAP=6
DELAY_TRANSIENT=${WATCHDOG_TRANSIENT_DELAY:-30}; [[ "$DELAY_TRANSIENT" =~ ^[0-9]+$ ]] || DELAY_TRANSIENT=30
TRANSIENT_MAX=${WATCHDOG_TRANSIENT_MAX_S:-300}; [[ "$TRANSIENT_MAX" =~ ^[0-9]+$ ]] || TRANSIENT_MAX=300
TR_STREAK=0; TR_WAITS=""; TR_CODES=""; TR_MATCHED=""
# grep -E form of session_scan's TR (for the matched text in the log and the provider-outage question): same
# alternatives, in the same order. grep works per line, so the JS [^\n]{0,40} is .{0,40} here.
TRANSIENT_RE='Failed to authenticate\.? *API Error|Attention Required!? *\| *Cloudflare|API Error:? *(403|5[0-9][0-9])\b|\b(500|502|503|504)\b.{0,40}(error|status)|Internal server error|Bad gateway|Service unavailable|Gateway time-?out|"api_error"'
CAPPED=0; CAPPED_AT=0; CAPPED_HB=0; CAPPED_INFO=""
# Idle heartbeat interval (WATCHDOG_IDLE_HEARTBEAT_S, default 300, 0 = off) and the pending rate-limit retry time (epoch s).
IDLE_HB_S=${WATCHDOG_IDLE_HEARTBEAT_S:-300}; [[ "$IDLE_HB_S" =~ ^[0-9]+$ ]] || IDLE_HB_S=300
IDLE_HB_AT=$(date +%s); RL_RETRY_AT=0
# Wake settle (WATCHDOG_WAKE_SETTLE_S, default 0 = off; entry "wake_settle_s"). WAKE_ARMED: the last pass was idle.
WAKE_SETTLE_S=${WATCHDOG_WAKE_SETTLE_S:-0}; [[ "$WAKE_SETTLE_S" =~ ^[0-9]+$ ]] || WAKE_SETTLE_S=0
WAKE_ARMED=0; WAKE_PENDING_SINCE=0; WAKE_SETTLING=0
# Usage-limit reset (WATCHDOG_RATE_LIMIT_RESET, default 1): a rate-limited session whose error names the reset time
# waits until then + WATCHDOG_RATE_LIMIT_RESET_PAD_S (default 30) + up to WATCHDOG_RATE_LIMIT_RESET_JITTER_S (default 120).
RL_RESET_ON=1; [[ "${WATCHDOG_RATE_LIMIT_RESET:-1}" == "0" ]] && RL_RESET_ON=0
RL_RESET_PAD=${WATCHDOG_RATE_LIMIT_RESET_PAD_S:-30}; [[ "$RL_RESET_PAD" =~ ^[0-9]+$ ]] || RL_RESET_PAD=30
RL_RESET_JITTER=${WATCHDOG_RATE_LIMIT_RESET_JITTER_S:-120}; [[ "$RL_RESET_JITTER" =~ ^[0-9]+$ ]] || RL_RESET_JITTER=120
if [[ -n "$MAX_SESSION_MINUTES" ]]; then MAX_SESSION_SECONDS=$(( MAX_SESSION_MINUTES * 60 )); else MAX_SESSION_SECONDS=${MAX_SESSION_SECONDS:-2700}; fi
MAX_CONCURRENT=${MAX_CONCURRENT:-8}
_CONCURRENT_DIR="/tmp/watchdog-concurrent"
_SLOT_FILE=""

# ── Instance lock ─────────────────────────────────────────────────────────────
_try_lock() {
  if ( set -o noclobber; echo $$ > "$LOCK_FILE" ) 2>/dev/null; then return 0; fi
  local ex; ex=$(cat "$LOCK_FILE" 2>/dev/null || echo "")
  if [[ -n "$ex" ]] && kill -0 "$ex" 2>/dev/null; then
    echo "[watchdog:$WORKER] already running (pid $ex) — exiting"; exit 1
  fi
  echo "[watchdog:$WORKER] removing stale lock (pid ${ex:-?})"; rm -f "$LOCK_FILE"
  ( set -o noclobber; echo $$ > "$LOCK_FILE" ) 2>/dev/null || { echo "[watchdog:$WORKER] lock race — exiting"; exit 1; }
}
_try_lock

# ── Concurrency semaphore ─────────────────────────────────────────────────────
_acquire_slot() {
  mkdir -p "$_CONCURRENT_DIR"
  local i sf spid
  for i in $(seq 1 "$MAX_CONCURRENT"); do
    sf="$_CONCURRENT_DIR/slot-${i}"
    if [[ -f "$sf" ]]; then
      spid=$(cat "$sf" 2>/dev/null || echo "")
      { [[ -z "$spid" ]] || ! kill -0 "$spid" 2>/dev/null; } && rm -f "$sf"
    fi
    if ( set -o noclobber; echo $$ > "$sf" ) 2>/dev/null; then _SLOT_FILE="$sf"; return 0; fi
  done
  return 1
}
_release_slot() { [[ -n "$_SLOT_FILE" ]] && rm -f "$_SLOT_FILE"; _SLOT_FILE=""; }

_cleanup() { rm -f "$LOCK_FILE" "$_CURL_CFG" "$_MCP_CFG" "$_GUARD_CFG" "$_GUARD_LOG" "$_GUARD_SETTINGS" "$ROTATE_FLAG" "$ROTATE_FLAG.count" ${_WAKE_MARK:+"$_WAKE_MARK"}; [[ -n "$_GUARD_DIR" ]] && rm -rf "$_GUARD_DIR"; [[ -n "$_ORCH_DIR" ]] && rm -rf "$_ORCH_DIR"; _release_slot; }
trap '_cleanup; echo "[watchdog:$WORKER] stopping"; exit 0' INT TERM
# After a session: with --once, exit instead of waiting for the next one.
_pause() { if [[ $ONCE -eq 1 ]]; then _cleanup; echo "[watchdog:$WORKER] --once: session complete — exiting"; exit 0; fi; sleep "$1"; }

# ── Usage-limit backoff wake (header: "Waking a usage-limit backoff early") ───
WAKE_DIR="${WATCHDOG_WAKE_DIR:-/tmp/watchdog-wake}"
RL_ACCOUNT_CHECK=0; [[ "${WATCHDOG_RATE_LIMIT_ACCOUNT_CHECK:-0}" == "1" ]] && RL_ACCOUNT_CHECK=1
_WAKE=0; _WAKE_WHY=""; _WAKE_MARK=""
trap '_WAKE=1' USR1
# "email|orgId" of the logged-in account ("" when unknown), time-boxed to 10s.
_rl_account() {
  [[ -n "$NODE_BIN" ]] || return 0
  "$NODE_BIN" -e 'const r = require("child_process").spawnSync(process.argv[1], ["auth", "status"], { encoding: "utf8", timeout: 10000 });
    try { const j = JSON.parse(r.stdout); if (j.email || j.orgId) process.stdout.write(`${j.email || ""}|${j.orgId || ""}`); } catch {}' "$CLAUDE" 2>/dev/null
}
# Sleep out a usage-limit backoff of $1 seconds in ticks of at most 60s. $2=1: also emit the idle-polling heartbeat
# (context.backoff, resume_at $3) every IDLE_HB_S, as the named-reset wait always has. Returns 0 when the time ran out,
# 1 when woken early (SIGUSR1, a wake file newer than the start, or WATCHDOG_RATE_LIMIT_ACCOUNT_CHECK), reason in _WAKE_WHY.
_rl_wait() {
  local until=$(( $(date +%s) + $1 )) hb=$2 resume=$3 hb_s=$IDLE_HB_S next_hb=0 n=0 acct="" now left t
  [[ $hb_s -gt 0 ]] || hb_s=300
  _WAKE=0; _WAKE_WHY=""
  mkdir -p "$WAKE_DIR" 2>/dev/null
  _WAKE_MARK=$(mktemp "${TMPDIR:-/tmp}/watchdog-wake-mark.XXXXXX" 2>/dev/null) || _WAKE_MARK=""
  [[ $RL_ACCOUNT_CHECK -eq 1 ]] && acct=$(_rl_account)
  while :; do
    now=$(date +%s); left=$(( until - now )); [[ $left -gt 0 ]] || break
    if [[ $hb -eq 1 && $IDLE_HB_S -gt 0 && $now -ge $next_hb ]]; then
      emit_heartbeat "idle-polling" "" "$(printf ',"backoff":{"reason":"usage-limit","resume_at":"%s"}' "$resume")"; next_hb=$(( now + hb_s ))
    fi
    t=$left; [[ $t -gt 60 ]] && t=60; [[ $hb -eq 1 && $IDLE_HB_S -gt 0 && $(( next_hb - now )) -lt $t ]] && t=$(( next_hb - now ))
    [[ $t -gt 0 ]] || t=1
    sleep "$t" & local _slp=$!; wait "$_slp" 2>/dev/null; { kill "$_slp" && wait "$_slp"; } 2>/dev/null
    if [[ $_WAKE -eq 1 ]]; then _WAKE_WHY="SIGUSR1"; break; fi
    if [[ -n "$_WAKE_MARK" ]]; then
      if [[ -n "$NAMESPACE" && "$WAKE_DIR/ns-$NAMESPACE" -nt "$_WAKE_MARK" ]]; then _WAKE_WHY="wake file $WAKE_DIR/ns-$NAMESPACE"; break; fi
      if [[ "$WAKE_DIR/$SAFE_NAME" -nt "$_WAKE_MARK" ]]; then _WAKE_WHY="wake file $WAKE_DIR/$SAFE_NAME"; break; fi
    fi
    n=$(( n + 1 ))
    if [[ $RL_ACCOUNT_CHECK -eq 1 && $(( n % 5 )) -eq 0 ]]; then
      local cur; cur=$(_rl_account)
      if [[ -n "$cur" && -n "$acct" && "$cur" != "$acct" ]]; then _WAKE_WHY="claude account changed"; break; fi
      [[ -z "$acct" ]] && acct=$cur
    fi
  done
  rm -f "$_WAKE_MARK"; _WAKE_MARK=""; _WAKE=0
  if [[ -n "$_WAKE_WHY" ]]; then
    echo "[watchdog:$WORKER] usage-limit backoff ended early ($_WAKE_WHY) — retrying the session once"; return 1
  fi
  return 0
}

_JMAX=${WATCHDOG_JITTER_MAX:-20}
if [[ "$_JMAX" -gt 0 ]]; then _JITTER=$(( RANDOM % _JMAX )); [[ $_JITTER -gt 0 ]] && sleep "$_JITTER"; fi

echo "[watchdog:$WORKER] starting — dir: $WORKER_DIR  inbox: $INBOX_CHANNEL  max-session: $(( MAX_SESSION_SECONDS / 60 ))min"
echo "[watchdog:$WORKER] identity: role=$WORKER_ROLE as=$WORKER_AS key=$WORKER_KEY — role= $ROLE_URL_REASON"
[[ "$ORCH_CRED_REASON" != "off" ]] && echo "[watchdog:$WORKER] orchestrator credential: $ORCH_CRED_REASON"
echo "[watchdog:$WORKER] model routing: $MODEL_ROUTE"
echo "[watchdog:$WORKER] guardrails: $GUARDRAILS_REASON — MCP inherit: $MCP_INHERIT_REASON"
[[ ${#_TOOL_ARGS[@]} -gt 0 ]] && echo "[watchdog:$WORKER] tools: ${_TOOL_ARGS[*]}"
[[ -n "${WATCHDOG_MODEL_WARNING:-}" ]] && echo "[watchdog:$WORKER] WARN model routing: $WATCHDOG_MODEL_WARNING"
[[ -n "$PATROL_INTERVAL" ]] && echo "[watchdog:$WORKER] patrol every ${PATROL_INTERVAL}s (watch: $PATROL_WATCH_CHANNEL)"

RESTART_COUNT=0; RATE_LIMIT_BACKOFF=$DELAY_RATE_LIMIT
NO_OUTPUT_RUNS=0; NO_OUTPUT_MAX=3
# Rounds of NO_OUTPUT_MAX silent exits on the same in-flight task (capped by WATCHDOG_RELAUNCH_CAP, min 1).
NO_OUTPUT_TASK=""; NO_OUTPUT_ROUNDS=0
LAST_PATROL_START=0; PATROL_JSON=""
# API unreachable (DNS / connection failures): exponential backoff, reset by a successful session.
NET_BACKOFF_BASE=${NET_BACKOFF_BASE:-15}; NET_BACKOFF_MAX=${NET_BACKOFF_MAX:-600}; NET_FAILS=0
NET_DOWN_RE="ENOTFOUND|EAI_AGAIN|ECONNREFUSED|ECONNRESET|ETIMEDOUT|ENETUNREACH|EHOSTUNREACH|getaddrinfo|Connection error|Unable to connect|fetch failed|network is unreachable"
# Follow-up launches: a session that exits cleanly while the ledger still holds open tasks for
# this worker (it rotated with handoff_notes, or stopped before idle pickup) is relaunched instead
# of idling until the next inbox message. Capped so a task that cannot progress does not loop.
FORCE_START=""; FOLLOWUP_RUNS=0; FOLLOWUP_MAX=${FOLLOWUP_MAX:-3}; PREV_OPEN=0
# A follow-up or rotation launch whose session failed is retried after the failure's delay — an
# idle inbox would otherwise strand it.
_keep_forced_start() { case "$START_REASON" in followup|startup-followup|rotate) FORCE_START="$START_REASON" ;; esac; }

VERIFIER="${WATCHDOG_VERIFIER:-$(cd "$(dirname "$0")" && pwd)/verify-result.mjs}"
# Re-run the dispatch checks[] of results this session posted (status ids > $1). Never fatal: a broken
# verifier leaves those results unverified (verified: null), it does not stop the worker.
verify_results() {  # $1 = status max id before the session
  [[ "$VERIFY" -eq 1 ]] || return 0
  if [[ ! -f "$VERIFIER" ]]; then echo "[watchdog:$WORKER] WARN: verification on but $VERIFIER is missing — skipped"; return 0; fi
  # The broker may have started enforcing the verifier credential after this watchdog started (its env
  # predates VERIFIER_TRUST_NAMESPACES): ask /health so the switch-over needs no watchdog restart.
  if _curl -s --max-time 5 "$BROKER_URL/health" 2>/dev/null | NS="$NAMESPACE" node -e 'let d="";process.stdin.on("data",c=>d+=c).on("end",()=>{try{const t=JSON.parse(d).verifier_trust;process.exit(t&&t.enabled&&t.namespaces.some(n=>n.toLowerCase()===process.env.NS.toLowerCase())?0:1)}catch{process.exit(1)}})'; then
    echo "[watchdog:$WORKER] verification: external (broker verifier_trust has '$NAMESPACE') — skipped"; return 0
  fi
  local out
  out=$(cd "$WORKER_DIR" && BROKER_URL="$BROKER_URL" BROKER_SECRET="$BROKER_SECRET" "$NODE_BIN" "$VERIFIER" \
        --status-channel "$STATUS_CHANNEL" --worker "$WORKER_AS" --repo "$WORKER_DIR" --since-id "${1:-0}" 2>&1) \
    || echo "[watchdog:$WORKER] WARN: verifier failed — results stay unverified"
  [[ -n "$out" ]] && while IFS= read -r _l; do echo "[watchdog:$WORKER] $_l"; done <<<"$out"
  return 0
}

# Startup follow-up: a fresh watchdog whose cursor already equals the inbox max would otherwise idle
# with a task still open for it (a restart mid-task, an adoption restart). Same ledger check, key
# and FOLLOWUP_MAX budget as the post-exit follow-up; an unreachable broker reads as "0 0" — skip.
read -r OPEN_N OPEN_MIN _ <<<"$(ledger_open)"
PREV_OPEN=$OPEN_N
if [[ "$OPEN_N" -gt 0 && $FOLLOWUP_RUNS -lt $FOLLOWUP_MAX ]]; then
  FOLLOWUP_RUNS=$((FOLLOWUP_RUNS + 1))
  rewind_worker_cursor $(( OPEN_MIN - 1 ))
  FORCE_START="startup-followup"
  echo "[watchdog:$WORKER] startup — $OPEN_N open task(s) in the ledger — follow-up launch $FOLLOWUP_RUNS/$FOLLOWUP_MAX"
fi

while true; do
  CURSOR=$(read_cursor); NOW=$(date +%s); START_REASON=""

  # Capped (relaunch cap hit): launch nothing — no follow-up, no patrol, no retry of the old inbox batch —
  # until a non-self message lands on the inbox above the id it had at the cap.
  if [[ $CAPPED -eq 1 ]]; then
    _ensure_curl_cfg; INBOX_JSON=$(check_inbox "$CAPPED_AT"); inbox_classify "$CAPPED_AT"
    if json_pending "$INBOX_JSON"; then
      echo "[watchdog:$WORKER] new inbox work above #$CAPPED_AT — leaving the capped state, relaunch streak reset"
      CAPPED=0; FAIL_STREAK=0; FAIL_CODES=""; FAIL_REASONS=""; FOLLOWUP_RUNS=0
      TR_STREAK=0; TR_WAITS=""; TR_CODES=""; TR_MATCHED=""
    else
      FORCE_START=""
      if [[ $(( NOW - CAPPED_HB )) -ge 300 ]]; then emit_heartbeat "blocked-on-question" "" "$CAPPED_INFO"; CAPPED_HB=$NOW; fi
      sleep $DELAY_IDLE; continue
    fi
  fi

  _ensure_curl_cfg; INBOX_JSON=$(check_inbox "$CURSOR"); inbox_classify "$CURSOR"
  json_pending "$INBOX_JSON" && START_REASON="inbox"
  # A rate-limit retry that is due but cannot happen (the inbox check fails) is said once, never silent.
  if [[ $RL_RETRY_AT -gt 0 && $NOW -ge $RL_RETRY_AT ]]; then
    [[ -n "$INBOX_CHECK_ERR" ]] && echo "[watchdog:$WORKER] WARN: rate-limit retry was due at $(date -u -r "$RL_RETRY_AT" +%H:%M:%SZ 2>/dev/null || echo "#$RL_RETRY_AT") but the inbox check is failing ($INBOX_CHECK_ERR) — retrying the check every ${DELAY_IDLE}s"
    RL_RETRY_AT=0
  fi
  # A forced start (follow-up / rotation) stays set until a slot is held: a busy semaphore defers it, never drops it.
  [[ -n "$FORCE_START" && -z "$START_REASON" ]] && START_REASON="$FORCE_START"
  # Wake settle (WATCHDOG_WAKE_SETTLE_S): inbox work that arrived while the watchdog sat idle waits up to that long for
  # more, so a burst of results wakes one session instead of one per message. Not a forced start, not work that was
  # already waiting when a session ended (WAKE_ARMED is set only by an idle pass with nothing pending).
  WAKE_SETTLING=0
  if [[ "$START_REASON" == "inbox" && $WAKE_SETTLE_S -gt 0 && $WAKE_ARMED -eq 1 && -z "$FORCE_START" ]]; then
    if [[ $WAKE_PENDING_SINCE -eq 0 ]]; then
      WAKE_PENDING_SINCE=$NOW; echo "[watchdog:$WORKER] inbox work arrived — settling up to ${WAKE_SETTLE_S}s so further messages share one session"
    fi
    if [[ $(( NOW - WAKE_PENDING_SINCE )) -lt $WAKE_SETTLE_S ]]; then START_REASON=""; WAKE_SETTLING=1; fi
  fi
  [[ "$START_REASON" == "inbox" ]] && FOLLOWUP_RUNS=0

  if [[ -z "$START_REASON" && -n "$PATROL_INTERVAL" && $WAKE_SETTLING -eq 0 ]]; then
    if [[ $(( NOW - LAST_PATROL_START )) -ge $PATROL_INTERVAL ]]; then
      PATROL_JSON=$(check_channel_for_work "$PATROL_WATCH_CHANNEL" "$(read_patrol_cursor)")
      if json_pending "$PATROL_JSON"; then START_REASON="patrol"; else LAST_PATROL_START=$NOW; fi
    fi
  fi

  if [[ -z "$START_REASON" ]]; then
    # Idle heartbeat (WATCHDOG_IDLE_HEARTBEAT_S): an idle watchdog is visible in get_latest_heartbeats, and a
    # failing inbox check shows as context.inbox_check.ok false instead of only in the tmux pane.
    if [[ $IDLE_HB_S -gt 0 && $(( NOW - IDLE_HB_AT )) -ge $IDLE_HB_S ]]; then
      if [[ -n "$INBOX_CHECK_ERR" ]]; then _IC=$(printf ',"inbox_check":{"ok":false,"error":"%s","failing_since_s":%s}' "$INBOX_CHECK_ERR" $(( NOW - INBOX_CHECK_FAIL_SINCE )))
      else _IC=',"inbox_check":{"ok":true}'; fi
      emit_heartbeat "idle-polling" "" "$_IC"; IDLE_HB_AT=$NOW
    fi
    [[ $WAKE_SETTLING -eq 0 && -z "$INBOX_CHECK_ERR" ]] && WAKE_ARMED=1
    sleep $DELAY_IDLE; continue
  fi

  if ! _acquire_slot; then
    echo "[watchdog:$WORKER] all $MAX_CONCURRENT slots busy — retrying in ${DELAY_IDLE}s${FORCE_START:+ ($FORCE_START start kept)}"; sleep $DELAY_IDLE; continue
  fi
  FORCE_START=""; WAKE_ARMED=0; WAKE_PENDING_SINCE=0

  MAX_ID=$(json_max_id "$INBOX_JSON")
  # Remember where the status channel stood, so a clean exit can be checked for actual output.
  STATUS_BASE=$(json_max_id "$(check_channel "$STATUS_CHANNEL" 0)")
  # The next open task's scope routes the model (a blocked or plan-review task's when nothing else is
  # open); pinned and reviewer sessions skip the lookup.
  NEXT_SCOPE=""
  if [[ "$MODEL_PINNED" -eq 0 && "$IS_REVIEWER" != "1" && "$START_REASON" != "patrol" ]]; then
    read -r _N _MIN NEXT_SCOPE _ <<<"$(ledger_open)"
    [[ "$NEXT_SCOPE" == "none" ]] && NEXT_SCOPE=""
  fi
  resolve_model "$START_REASON" "$NEXT_SCOPE"
  echo "[watchdog:$WORKER] --- restart #$RESTART_COUNT [reason: $START_REASON, inbox_max_id: $MAX_ID] --- model: $SESSION_MODEL ($MODEL_REASON)"
  RESTART_COUNT=$((RESTART_COUNT + 1))
  [[ "$START_REASON" == "patrol" ]] && LAST_PATROL_START=$NOW

  TMPOUT=$(mktemp /tmp/watchdog-${SAFE_NAME}-XXXXXX)
  SESSION_STARTED=$(date -u +%Y-%m-%dT%H:%M:%SZ); SESSION_COST=null; SESSION_COST_ESTIMATED=false
  _TFLAG=$(mktemp /tmp/watchdog-${SAFE_NAME}-timeout-XXXXXX); rm -f "$_TFLAG"
  _RFLAG="${_TFLAG%-timeout-*}-rotate-${_TFLAG##*-}"; rm -f "$_RFLAG"
  _DFLAG="${_TFLAG%-timeout-*}-done-${_TFLAG##*-}"; rm -f "$_DFLAG"
  CTX_SIZE=0; CTX_READ=0; CTX_CREATE=0; CTX_SID=""; RESULT_ERR=0; RATE_ERR=0; TRANSIENT_ERR=0; RL_RESET_AT=0
  rm -f "$ROTATE_FLAG" "$ROTATE_FLAG.count" "$ROTATE_FLAG.tmp"

  set +e
  if [[ "$LAUNCHER" == "sdk" ]]; then
  ( cd "$WORKER_DIR"; exec "$NODE_BIN" "$RUNNER" "$WORKER" --work-dir "$WORKER_DIR" --inbox-channel "$INBOX_CHANNEL" --model "$SESSION_MODEL" ${_MCP_CFG:+--mcp-config "$_MCP_CFG"} \
      ${_SDK_TOOL_ARGS[@]+"${_SDK_TOOL_ARGS[@]}"} ${_GUARD_CFG:+--guardrails "$_GUARD_CFG"} ${_ROT_SDK_ARGS[@]+"${_ROT_SDK_ARGS[@]}"} \
      ${_USAGE_DIR_ARGS[@]+"${_USAGE_DIR_ARGS[@]}"} ) > "$TMPOUT" 2>&1 &
  else
  ( cd "$WORKER_DIR"; exec "$CLAUDE" -p "go" --dangerously-skip-permissions --model "$SESSION_MODEL" ${_TOOL_ARGS[@]+"${_TOOL_ARGS[@]}"} ${_OUT_ARGS[@]+"${_OUT_ARGS[@]}"} \
      ${_MCP_ARGS[@]+"${_MCP_ARGS[@]}"} ${_GUARD_ARGS[@]+"${_GUARD_ARGS[@]}"} ) > "$TMPOUT" 2>&1 &
  fi
  _BGPID=$!

  # Heartbeats carry the live context size. Over ROTATE_AT_TOKENS they recommend rotation; a session
  # that is still over it ROTATE_KILL_AFTER_S later is terminated so the next launch starts fresh.
  # A session that is finished but lingers (session_done_idle) is ended DONE_GRACE_S after that was first
  # seen, if it still holds then: _DFLAG makes it a clean exit. Patrol sessions have no task to finish.
  _DONE_ON=0; [[ $DONE_GRACE_S -gt 0 && "$START_REASON" != "patrol" ]] && _DONE_ON=1
  # Orchestrator entries: an idle session (orch_session_activity) is ended when a new inbox message waits, or after
  # ORCH_IDLE_END_S idle without one. _DFLAG holds the trigger ("inbox" / "no-inbox") for the session-end heartbeat.
  # Off without a stream that grows while the model generates (_ORCH_STREAM: WATCHDOG_STREAM_JSON=0 or the sdk launcher).
  _ORCH_ON=0; [[ "$WORKER_ROLE" == "orchestrator" && $_ORCH_STREAM -eq 1 && ( $ORCH_IDLE_S -gt 0 || $ORCH_IDLE_END_S -gt 0 ) ]] && _ORCH_ON=1
  # Stall detection (WATCHDOG_STALL_S): needs a stream that grows with real progress — the sdk launcher writes one JSON
  # line per message, the cli launcher only with stream-json; plain text output arrives at the end, so it is off there.
  _STALL_ON=0; [[ $STALL_S -gt 0 && ( "$LAUNCHER" == "sdk" || "${WATCHDOG_STREAM_JSON:-1}" == "1" ) ]] && _STALL_ON=1
  _SFLAG="${_TFLAG%-timeout-*}-stall-${_TFLAG##*-}"; rm -f "$_SFLAG"
  ( _START=$(date +%s); _OVER_SINCE=0; _DONE_SINCE=0; _STALLED=0; HB_ACT_EXTRA=""
    while kill -0 "$_BGPID" 2>/dev/null; do
      _NOW=$(date +%s); _EL=$(( _NOW - _START ))
      if [[ $(( _EL % HEARTBEAT_INTERVAL )) -lt 1 ]]; then
        set_usage "$(session_scan "$TMPOUT")"
        _STALL_HB=""; _SKILL=0
        if [[ $_STALL_ON -eq 1 && $_EL -ge $STALL_S ]]; then
          read -r _SIDLE _ _SWAIT _STOOL _SSINCE <<<"$(orch_session_activity "$TMPOUT")"
          if [[ "$_SIDLE" =~ ^[0-9]+$ && $_SIDLE -ge $STALL_S && "$_SWAIT" == "0" && "$_SSINCE" != "-" ]]; then
            _STJ=null; [[ "$_STOOL" != "-" ]] && _STJ="\"$_STOOL\""
            HB_ACT_EXTRA=",\"last_tool_call_ts\":\"$_SSINCE\""
            _STALL_HB=",\"stall\":{\"idle_s\":$_SIDLE,\"since\":\"$_SSINCE\",\"open_tool\":$_STJ}"
            if [[ $_STALLED -eq 0 ]]; then
              _STALLED=1
              echo "[watchdog:$WORKER] session stalled — no output for ${_SIDLE}s (since $_SSINCE, open tool: ${_STOOL/#-/none})"
              post_stall_note "$_SIDLE" "$_SSINCE" "$_STOOL" "$_BGPID"
            fi
            [[ $STALL_KILL -eq 1 && $_SIDLE -ge $(( STALL_S + STALL_KILL_GRACE_S )) ]] && _SKILL=1
          else
            [[ $_STALLED -eq 1 ]] && echo "[watchdog:$WORKER] session output resumed — stall cleared"
            _STALLED=0; HB_ACT_EXTRA=""
          fi
        fi
        emit_heartbeat "working" "" "$_STALL_HB" >/dev/null 2>&1 || true
        if [[ $_SKILL -eq 1 ]]; then
          touch "$_TFLAG" "$_SFLAG"; echo "[watchdog:$WORKER] session stalled ${_SIDLE}s >= $(( STALL_S + STALL_KILL_GRACE_S ))s (WATCHDOG_STALL_KILL=1) — terminating"
          kill -TERM "$_BGPID" 2>/dev/null; sleep 5; kill -KILL "$_BGPID" 2>/dev/null; break
        fi
        if rotation_due; then
          [[ $_OVER_SINCE -eq 0 ]] && { _OVER_SINCE=$_NOW; write_rotate_flag; echo "[watchdog:$WORKER] context ${CTX_SIZE} >= ${ROTATE_AT_TOKENS} tokens — rotation recommended"; }
          if [[ $ROTATE_KILL_AFTER_S -gt 0 && $(( _NOW - _OVER_SINCE )) -ge $ROTATE_KILL_AFTER_S ]]; then
            touch "$_RFLAG"; echo "[watchdog:$WORKER] context still ${CTX_SIZE} tokens ${ROTATE_KILL_AFTER_S}s after crossing the threshold — terminating for rotation"
            kill -TERM "$_BGPID" 2>/dev/null; sleep 5; kill -KILL "$_BGPID" 2>/dev/null; break
          fi
        fi
        if [[ $_DONE_ON -eq 1 ]]; then
          if [[ "$(session_done_idle "$STATUS_BASE" "$MAX_ID")" == "done" ]]; then
            if [[ $_DONE_SINCE -eq 0 ]]; then
              _DONE_SINCE=$_NOW; echo "[watchdog:$WORKER] result/plan/question posted, no open task, inbox empty — ending the session in ${DONE_GRACE_S}s unless that changes"
            elif [[ $(( _NOW - _DONE_SINCE )) -ge $DONE_GRACE_S ]]; then
              touch "$_DFLAG"; echo "[watchdog:$WORKER] session done — result/plan/question posted, no open task, inbox empty — ended after ${DONE_GRACE_S}s grace"
              kill -TERM "$_BGPID" 2>/dev/null; sleep 5; kill -KILL "$_BGPID" 2>/dev/null; break
            fi
          elif [[ $_DONE_SINCE -ne 0 ]]; then
            _DONE_SINCE=0; echo "[watchdog:$WORKER] session picked up more work — done-idle grace cancelled"
          fi
        fi
        if [[ $_ORCH_ON -eq 1 ]]; then
          read -r _IDLE _OPEN _ <<<"$(orch_session_activity "$TMPOUT")"
          if [[ "$_OPEN" == "0" && "$_IDLE" =~ ^[0-9]+$ ]]; then
            _TRIG=""
            if [[ $ORCH_IDLE_S -gt 0 && $_IDLE -ge $ORCH_IDLE_S ]] && json_pending "$(check_inbox "$(orch_seen_inbox_id "$MAX_ID")")"; then _TRIG=inbox
            elif [[ $ORCH_IDLE_END_S -gt 0 && $_IDLE -ge $ORCH_IDLE_END_S ]]; then _TRIG=no-inbox; fi
            if [[ -n "$_TRIG" ]]; then
              echo "$_TRIG" > "$_DFLAG"
              if [[ "$_TRIG" == "inbox" ]]; then echo "[watchdog:$WORKER] orchestrator idle ${_IDLE}s with a new inbox message — ending the session to relaunch on it"
              else echo "[watchdog:$WORKER] orchestrator idle ${_IDLE}s, no new inbox message — ending the session (next inbox message relaunches)"; fi
              kill -TERM "$_BGPID" 2>/dev/null; sleep 5; kill -KILL "$_BGPID" 2>/dev/null; break
            fi
          fi
        fi
      fi
      if [[ $_EL -ge $MAX_SESSION_SECONDS ]]; then
        touch "$_TFLAG"; echo "[watchdog:$WORKER] max-session reached — terminating"
        kill -TERM "$_BGPID" 2>/dev/null; sleep 5; kill -KILL "$_BGPID" 2>/dev/null; break
      fi
      sleep 1
    done ) &
  _TPID=$!
  # The monitor is a bash fork of this watchdog (same argv in ps); this line tells them apart.
  echo "[watchdog:$WORKER] session pid $_BGPID, monitor pid $_TPID"

  wait "$_BGPID" 2>/dev/null; _WAIT_CODE=$?
  # A trapped SIGUSR1 (backoff wake) interrupts `wait` with >128 while the session still runs: wait again.
  while [[ $_WAIT_CODE -gt 128 ]] && kill -0 "$_BGPID" 2>/dev/null; do wait "$_BGPID" 2>/dev/null; _WAIT_CODE=$?; done
  kill "$_TPID" 2>/dev/null; wait "$_TPID" 2>/dev/null || true
  # A timeout or rotation kill already flagged wins over done-idle (the monitor breaks on the first kill).
  DONE_IDLE=false; IDLE_TRIGGER=""
  if [[ -f "$_TFLAG" ]]; then EXIT_CODE=124
  elif [[ -f "$_DFLAG" && ! -f "$_RFLAG" ]]; then EXIT_CODE=0; DONE_IDLE=true; IDLE_TRIGGER=$(head -c 16 "$_DFLAG" 2>/dev/null | tr -cd 'a-z-')
  else EXIT_CODE=$_WAIT_CODE; fi
  ROTATED=false; [[ -f "$_RFLAG" ]] && ROTATED=true
  STALLED_END=false; [[ -f "$_SFLAG" ]] && STALLED_END=true
  rm -f "$_TFLAG" "$_RFLAG" "$_DFLAG" "$_SFLAG"; _release_slot; set -e

  flush_guard_log
  _GUARD_HB=""; [[ "$GUARDRAILS" -eq 1 ]] && _GUARD_HB=",\"guardrail_denies\":$GUARD_DENIES"
  _SCAN=$(session_scan "$TMPOUT" diag)
  set_usage "$(head -n 1 <<<"$_SCAN")"
  _DIAG=$(tail -n +2 <<<"$_SCAN")
  RATE_LIMITED=false; NET_DOWN=false; TRANSIENT=false
  [[ "$RATE_ERR" == "1" && "$DONE_IDLE" == "false" ]] && RATE_LIMITED=true
  # Only a failed session counts as API-unreachable or transient: non-zero exit (not our own timeout/rotation
  # kill), or a clean exit whose result event is an error. Precedence: rate limit, API unreachable, transient.
  if [[ "$RATE_LIMITED" == "false" && "$ROTATED" == "false" && $EXIT_CODE -ne 124 ]] \
     && { [[ $EXIT_CODE -ne 0 ]] || [[ "$RESULT_ERR" == "1" ]]; }; then
    if grep -qE "$NET_DOWN_RE" <<<"$_DIAG"; then NET_DOWN=true
    elif [[ "$TRANSIENT_ERR" == "1" && "$DONE_IDLE" == "false" ]]; then TRANSIENT=true; fi
  fi
  record_session_cost
  rm -f "$TMPOUT"

  if [[ "$NET_DOWN" == "true" ]]; then
    NET_FAILS=$((NET_FAILS + 1))
    WAIT=$NET_BACKOFF_BASE
    for (( _i = 1; _i < NET_FAILS && WAIT < NET_BACKOFF_MAX; _i++ )); do WAIT=$(( WAIT * 2 )); done
    [[ $WAIT -gt $NET_BACKOFF_MAX ]] && WAIT=$NET_BACKOFF_MAX
    _RESUME=$(date -u -r $(( $(date +%s) + WAIT )) +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$(( $(date +%s) + WAIT ))" +%Y-%m-%dT%H:%M:%SZ)
    emit_heartbeat "session-end" "$EXIT_CODE" "$_GUARD_HB$(printf ',"backoff":{"reason":"api-unreachable","attempt":%s,"delay_s":%s,"resume_at":"%s"}' "$NET_FAILS" "$WAIT" "$_RESUME")"
    echo "[watchdog:$WORKER] API unreachable (exit $EXIT_CODE, failure #$NET_FAILS) — backing off ${WAIT}s (cursor unchanged)"
    rewind_broker_cursor "$CURSOR"
    _keep_forced_start
    _pause $WAIT
    continue
  fi
  # Transient model-API failure (WATCHDOG_TRANSIENT_CAP): the provider failed, not the task. No fallback
  # handoff, no FAIL_STREAK step (a session that posted a result or handoff still resets it), cursor rewound,
  # retried after a doubling backoff with jitter. At the cap: one provider-outage question, then capped.
  if [[ "$TRANSIENT" == "true" ]]; then
    TR_STREAK=$((TR_STREAK + 1)); RL_STREAK=0; RL_WAITS=""; RL_ESCALATED=0
    WAIT=$DELAY_TRANSIENT
    for (( _i = 1; _i < TR_STREAK && WAIT < TRANSIENT_MAX; _i++ )); do WAIT=$(( WAIT * 2 )); done
    [[ $WAIT -gt $TRANSIENT_MAX ]] && WAIT=$TRANSIENT_MAX
    WAIT=$(( WAIT + RANDOM % (WAIT / 4 + 1) ))
    TR_WAITS="${TR_WAITS:+$TR_WAITS,}$WAIT"; TR_CODES="${TR_CODES:+$TR_CODES,}$EXIT_CODE"
    # Every distinct pattern this session matched, comma-joined (no pattern contains a comma).
    _TR_M=$(grep -oiE "$TRANSIENT_RE" <<<"$_DIAG" 2>/dev/null | awk '!seen[$0]++' | head -n 5 | paste -sd, - || true)
    _TR_ITEMS=(); [[ -n "$_TR_M" ]] && IFS=',' read -r -a _TR_ITEMS <<<"$_TR_M"
    for _m in ${_TR_ITEMS[@]+"${_TR_ITEMS[@]}"}; do
      [[ ",$TR_MATCHED," == *",$_m,"* ]] || TR_MATCHED="${TR_MATCHED:+$TR_MATCHED,}$_m"
    done
    _RESUME=$(date -u -r $(( $(date +%s) + WAIT )) +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$(( $(date +%s) + WAIT ))" +%Y-%m-%dT%H:%M:%SZ)
    emit_heartbeat "session-end" "$EXIT_CODE" "$_GUARD_HB$(printf ',"end_reason":"transient","backoff":{"reason":"transient","attempt":%s,"delay_s":%s,"resume_at":"%s"}' "$TR_STREAK" "$WAIT" "$_RESUME")"
    read -r S_RESULT S_HANDOFF <<<"$(session_progress "$STATUS_BASE")"
    if [[ "${S_RESULT:-0}" == "1" || "${S_HANDOFF:-0}" == "1" ]]; then
      verify_results "$STATUS_BASE"
      [[ $FAIL_STREAK -gt 0 ]] && echo "[watchdog:$WORKER] session made progress — relaunch streak ($FAIL_STREAK) reset"
      FAIL_STREAK=0; FAIL_CODES=""; FAIL_REASONS=""
    fi
    rm -f "$ROTATE_FLAG" "$ROTATE_FLAG.count"
    rewind_broker_cursor "$CURSOR"
    if [[ $TRANSIENT_CAP -gt 0 && $TR_STREAK -ge $TRANSIENT_CAP ]]; then
      _X=$(printf '{"exit_codes":[%s],"backoff_s":[%s],"matched":%s,"cap":%s,"env":"WATCHDOG_TRANSIENT_CAP"}' \
        "$TR_CODES" "$TR_WAITS" "$(printf '%s' "$TR_MATCHED" | json_encode)" "$TRANSIENT_CAP")
      escalate provider-outage "$TR_STREAK" "$_X"
      CAPPED=1; CAPPED_AT=$(json_max_id "$(check_channel "$INBOX_CHANNEL" 0)"); CAPPED_HB=$(date +%s)
      [[ "$CAPPED_AT" -lt "${MAX_ID:-0}" ]] && CAPPED_AT=$MAX_ID
      CAPPED_INFO=$(printf ',"capped":{"reason":"provider-outage","count":%s,"exit_codes":[%s],"since_inbox_id":%s}' "$TR_STREAK" "$TR_CODES" "$CAPPED_AT")
      emit_heartbeat "blocked-on-question" "" "$CAPPED_INFO"
      echo "[watchdog:$WORKER] transient API error (exit $EXIT_CODE: ${_TR_M:-error text}) — transient cap reached ($TR_STREAK in a row) — provider outage, capped: no launches until inbox work above #$CAPPED_AT"
      FORCE_START=""
      _pause $DELAY_IDLE
      continue
    fi
    echo "[watchdog:$WORKER] transient API error (exit $EXIT_CODE: ${_TR_M:-error text}) — transient streak $TR_STREAK/$TRANSIENT_CAP, not a crash — backing off ${WAIT}s (cursor unchanged)"
    _keep_forced_start
    _pause $WAIT
    continue
  fi
  TR_STREAK=0; TR_WAITS=""; TR_CODES=""; TR_MATCHED=""
  _END_HB=""; [[ "$DONE_IDLE" == "true" ]] && _END_HB=',"end_reason":"done-idle"'
  [[ "$STALLED_END" == "true" ]] && _END_HB=',"end_reason":"stalled"'
  [[ -n "$IDLE_TRIGGER" ]] && _END_HB="$_END_HB"',"idle_end":"'"$IDLE_TRIGGER"'"'
  emit_heartbeat "session-end" "$EXIT_CODE" "$_GUARD_HB$_END_HB"
  verify_results "$STATUS_BASE"
  # A rate-limited session ended because of the API, not the task: the next attempt resumes the same task.
  # A rotation kill is ours, though: its fallback handoff fires whatever errors the session saw.
  if [[ "$ROTATED" == "true" ]]; then fallback_handoff kill-rotation
  elif [[ "$RATE_LIMITED" == "true" ]]; then
    [[ $EXIT_CODE -ne 0 ]] && echo "[watchdog:$WORKER] rate-limited exit — no fallback handoff"
  elif [[ $EXIT_CODE -eq 124 ]]; then fallback_handoff timeout
  elif [[ $EXIT_CODE -ne 0 ]]; then fallback_handoff crash; fi
  rm -f "$ROTATE_FLAG" "$ROTATE_FLAG.count"

  # Relaunch / rate-limit streaks (WATCHDOG_RELAUNCH_CAP, WATCHDOG_RATE_LIMIT_CAP).
  S_RESULT=0; S_HANDOFF=0; _END=""
  if [[ "$ROTATED" == "true" ]]; then _END=kill-rotation
  elif [[ "$RATE_LIMITED" == "false" && $EXIT_CODE -eq 124 ]]; then _END=timeout
  elif [[ "$RATE_LIMITED" == "false" && $EXIT_CODE -ne 0 ]]; then _END=crash; fi
  if [[ -n "$_END" || "$RATE_LIMITED" == "true" ]]; then read -r S_RESULT S_HANDOFF <<<"$(session_progress "$STATUS_BASE")"; fi
  if [[ "$RATE_LIMITED" == "true" ]]; then
    RL_STREAK=$((RL_STREAK + 1))
  else
    RL_STREAK=0; RL_WAITS=""; RL_ESCALATED=0
  fi
  if [[ "${S_RESULT:-0}" == "1" || "${S_HANDOFF:-0}" == "1" ]] || { [[ "$RATE_LIMITED" == "false" && -z "$_END" ]]; }; then
    [[ $FAIL_STREAK -gt 0 ]] && echo "[watchdog:$WORKER] session made progress — relaunch streak ($FAIL_STREAK) reset"
    FAIL_STREAK=0; FAIL_CODES=""; FAIL_REASONS=""
  elif [[ -n "$_END" ]]; then
    FAIL_STREAK=$((FAIL_STREAK + 1))
    FAIL_CODES="${FAIL_CODES:+$FAIL_CODES,}$EXIT_CODE"; FAIL_REASONS="${FAIL_REASONS:+$FAIL_REASONS,}$_END"
    echo "[watchdog:$WORKER] $_END with no result and no handoff_notes of its own — relaunch streak $FAIL_STREAK/$RELAUNCH_CAP"
    if [[ $RELAUNCH_CAP -gt 0 && $FAIL_STREAK -ge $RELAUNCH_CAP ]]; then
      _X=$(printf '{"exit_codes":[%s],"end_reasons":["%s"],"cap":%s,"env":"WATCHDOG_RELAUNCH_CAP"}' "$FAIL_CODES" "${FAIL_REASONS//,/\",\"}" "$RELAUNCH_CAP")
      escalate relaunch-cap "$FAIL_STREAK" "$_X"
      CAPPED=1; CAPPED_AT=$(json_max_id "$(check_channel "$INBOX_CHANNEL" 0)"); CAPPED_HB=$(date +%s)
      # An unreadable inbox reads as 0, which would lift the cap on the old batch: never below this session's max.
      [[ "$CAPPED_AT" -lt "${MAX_ID:-0}" ]] && CAPPED_AT=$MAX_ID
      CAPPED_INFO=$(printf ',"capped":{"reason":"relaunch-cap","count":%s,"exit_codes":[%s],"since_inbox_id":%s}' "$FAIL_STREAK" "$FAIL_CODES" "$CAPPED_AT")
      emit_heartbeat "blocked-on-question" "" "$CAPPED_INFO"
      case "$_END" in
        timeout) _L="session timeout" ;; kill-rotation) _L="rotated at ${CTX_SIZE} tokens" ;; *) _L="non-zero exit ($EXIT_CODE)" ;;
      esac
      echo "[watchdog:$WORKER] $_L — relaunch cap reached ($FAIL_STREAK in a row: $FAIL_REASONS) — capped: no launches until inbox work above #$CAPPED_AT"
      rewind_broker_cursor "$CURSOR"; FORCE_START=""
      _pause $DELAY_IDLE
      continue
    fi
  fi

  if [[ "$ROTATED" == "true" ]]; then
    # Killed for context size. The fresh session resumes from the handoff status if the old one got
    # to post it (the broker already rewound its cursor), else from the rewound inbox cursor.
    echo "[watchdog:$WORKER] rotated at ${CTX_SIZE} tokens — relaunching a fresh session in ${DELAY_NORMAL}s (cursor unchanged)"
    rewind_broker_cursor "$CURSOR"
    NET_FAILS=0; FORCE_START="rotate"; _pause $DELAY_NORMAL
  elif [[ $EXIT_CODE -eq 0 ]]; then
    NET_FAILS=0
    # A clean exit alone does not prove the session handled its inbox — a session that decides
    # "nothing to do" also exits 0. For inbox-triggered runs, advance the cursor only if the
    # session posted something to the status channel; otherwise keep it and retry, giving up
    # after NO_OUTPUT_MAX silent runs so one bad message cannot pin the worker in a loop.
    # An orchestrator ended idle took its batch (it went idle after it): no retry of the same batch.
    if [[ "$START_REASON" != "inbox" || -n "$IDLE_TRIGGER" ]] || json_pending "$(check_channel "$STATUS_CHANNEL" "$STATUS_BASE")"; then
      [[ "$MAX_ID" -gt "$CURSOR" ]] && write_cursor "$MAX_ID"
      NO_OUTPUT_RUNS=0; NO_OUTPUT_TASK=""; NO_OUTPUT_ROUNDS=0
      if [[ -n "$PATROL_INTERVAL" ]]; then
        PL=$(json_max_id "$PATROL_JSON"); [[ "$PL" -gt "0" ]] && write_patrol_cursor "$PL"
      fi
      read -r OPEN_N OPEN_MIN _ <<<"$(ledger_open)"
      [[ "$OPEN_N" -lt "$PREV_OPEN" ]] && FOLLOWUP_RUNS=0
      PREV_OPEN=$OPEN_N
      if [[ "$OPEN_N" -gt 0 && $FOLLOWUP_RUNS -lt $FOLLOWUP_MAX ]]; then
        FOLLOWUP_RUNS=$((FOLLOWUP_RUNS + 1))
        rewind_worker_cursor $(( OPEN_MIN - 1 ))
        FORCE_START="followup"
        echo "[watchdog:$WORKER] clean exit — cursor=$(read_cursor), $OPEN_N open task(s) in the ledger — follow-up launch $FOLLOWUP_RUNS/$FOLLOWUP_MAX in ${DELAY_NORMAL}s"
      elif [[ "$OPEN_N" -gt 0 ]]; then
        echo "[watchdog:$WORKER] clean exit — cursor=$(read_cursor); WARN: $OPEN_N open task(s) after $FOLLOWUP_MAX follow-up launches without progress — idling until new inbox work"
      else
        echo "[watchdog:$WORKER] clean exit$([[ "$DONE_IDLE" == "true" ]] && echo " (done-idle${IDLE_TRIGGER:+, orchestrator idle: $IDLE_TRIGGER})") — cursor=$(read_cursor), restarting in ${DELAY_NORMAL}s"
      fi
      RATE_LIMIT_BACKOFF=$DELAY_RATE_LIMIT; _pause $DELAY_NORMAL
    else
      NO_OUTPUT_RUNS=$((NO_OUTPUT_RUNS + 1))
      if [[ $NO_OUTPUT_RUNS -ge $NO_OUTPUT_MAX ]]; then
        # Never skip past a task the ledger still has in flight for this worker (a rate-limit streak used to
        # end here with the cursor past the task and the worker idle for hours): keep the cursor, post a
        # fallback handoff, and after WATCHDOG_RELAUNCH_CAP such rounds close it with a watchdog FAIL result.
        read -r _ _ _ NO_TASK _ <<<"$(ledger_open)"
        NO_OUTPUT_RUNS=0
        if [[ -n "$NO_TASK" && "$NO_TASK" != "-" ]]; then
          [[ "$NO_TASK" != "$NO_OUTPUT_TASK" ]] && { NO_OUTPUT_TASK=$NO_TASK; NO_OUTPUT_ROUNDS=0; }
          NO_OUTPUT_ROUNDS=$((NO_OUTPUT_ROUNDS + 1))
          _NO_CAP=$RELAUNCH_CAP; [[ $_NO_CAP -lt 1 ]] && _NO_CAP=1
          if [[ $NO_OUTPUT_ROUNDS -ge $_NO_CAP ]] && give_up_result "$NO_TASK" $((NO_OUTPUT_ROUNDS * NO_OUTPUT_MAX)); then
            echo "[watchdog:$WORKER] WARN: $NO_OUTPUT_ROUNDS rounds of $NO_OUTPUT_MAX clean exits with nothing posted on in-flight $NO_TASK — FAIL result posted, advancing cursor to $MAX_ID"
            [[ "$MAX_ID" -gt "$CURSOR" ]] && write_cursor "$MAX_ID"
            NO_OUTPUT_TASK=""; NO_OUTPUT_ROUNDS=0
          else
            echo "[watchdog:$WORKER] WARN: $NO_OUTPUT_MAX clean exits with nothing posted, but $NO_TASK is in flight — cursor kept (round $NO_OUTPUT_ROUNDS/$_NO_CAP), fallback handoff"
            fallback_handoff no-output
            rewind_broker_cursor "$CURSOR"
          fi
        else
          echo "[watchdog:$WORKER] WARN: $NO_OUTPUT_MAX clean exits with nothing posted to $STATUS_CHANNEL and no in-flight task in the ledger — advancing cursor to $MAX_ID anyway"
          [[ "$MAX_ID" -gt "$CURSOR" ]] && write_cursor "$MAX_ID"
        fi
      else
        echo "[watchdog:$WORKER] clean exit but nothing posted to $STATUS_CHANNEL — cursor unchanged (attempt $NO_OUTPUT_RUNS/$NO_OUTPUT_MAX), retrying in ${DELAY_CRASH}s"
        rewind_broker_cursor "$CURSOR"
      fi
      RATE_LIMIT_BACKOFF=$DELAY_RATE_LIMIT; _pause $DELAY_CRASH
    fi
  elif [[ "$RATE_LIMITED" == "true" ]]; then
    JIT=$(( RANDOM % 16 )); WAIT=$(( RATE_LIMIT_BACKOFF + JIT ))
    # A usage limit that names its reset (WATCHDOG_RATE_LIMIT_RESET): wait until then, not 5-minute probes all window long.
    _NOW_RL=$(date +%s); _UNTIL_RESET=0
    if [[ $RL_RESET_ON -eq 1 && ${RL_RESET_AT:-0} -gt $(( _NOW_RL + WAIT )) ]]; then
      _RJ=0; [[ $RL_RESET_JITTER -gt 0 ]] && _RJ=$(( RANDOM % RL_RESET_JITTER ))
      WAIT=$(( RL_RESET_AT - _NOW_RL + RL_RESET_PAD + _RJ )); _UNTIL_RESET=1
      echo "[watchdog:$WORKER] RATE LIMITED — usage limit resets at $(date -u -r "$RL_RESET_AT" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$RL_RESET_AT" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo "#$RL_RESET_AT") — waiting ${WAIT}s"
    fi
    echo "[watchdog:$WORKER] RATE LIMITED — backing off ${WAIT}s"
    echo "[watchdog:$WORKER] next retry at $(date -u -v+${WAIT}S +%H:%M:%SZ 2>/dev/null || date -u -d "+${WAIT} seconds" +%H:%M:%SZ 2>/dev/null || echo unknown)"
    emit_rate_limit "$WAIT"
    RL_WAITS="${RL_WAITS:+$RL_WAITS,}$WAIT"
    if [[ $RATE_LIMIT_CAP -gt 0 && $RL_STREAK -ge $RATE_LIMIT_CAP && $RL_ESCALATED -eq 0 ]]; then
      escalate rate-limit-cap "$RL_STREAK" "$(printf '{"backoff_s":[%s],"backoff_max_s":%s,"cap":%s,"env":"WATCHDOG_RATE_LIMIT_CAP"}' "$RL_WAITS" "$RATE_LIMIT_MAX" "$RATE_LIMIT_CAP")"
      RL_ESCALATED=1
    fi
    _keep_forced_start
    RL_RETRY_AT=$(( $(date +%s) + WAIT ))
    if [[ $_UNTIL_RESET -eq 1 && $ONCE -eq 0 ]]; then
      # Hours, not minutes: keep the watchdog visible (state idle-polling, context.backoff) every idle-heartbeat interval.
      _RESUME=$(date -u -r "$RL_RETRY_AT" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$RL_RETRY_AT" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo "")
      _rl_wait $(( RL_RETRY_AT - $(date +%s) )) 1 "$_RESUME" || RL_RETRY_AT=$(date +%s)
      IDLE_HB_AT=$(date +%s)
    elif [[ $ONCE -eq 0 ]]; then
      _rl_wait "$WAIT" 0 "" || RL_RETRY_AT=$(date +%s)
    else
      _pause $WAIT
    fi
    RATE_LIMIT_BACKOFF=$(( RATE_LIMIT_BACKOFF * 2 )); [[ $RATE_LIMIT_BACKOFF -gt $RATE_LIMIT_MAX ]] && RATE_LIMIT_BACKOFF=$RATE_LIMIT_MAX
  elif [[ $EXIT_CODE -eq 124 ]]; then
    echo "[watchdog:$WORKER] session timeout — restarting in ${DELAY_CRASH}s (cursor unchanged)"
    rewind_broker_cursor "$CURSOR"; _keep_forced_start
    RATE_LIMIT_BACKOFF=$DELAY_RATE_LIMIT; _pause $DELAY_CRASH
  else
    echo "[watchdog:$WORKER] non-zero exit ($EXIT_CODE) — restarting in ${DELAY_CRASH}s (cursor unchanged)"
    rewind_broker_cursor "$CURSOR"; _keep_forced_start
    RATE_LIMIT_BACKOFF=$DELAY_RATE_LIMIT; _pause $DELAY_CRASH
  fi
done
