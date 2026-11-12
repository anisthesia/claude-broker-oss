<!-- retro ns=cb last_id=189036 generated=2026-10-31T21:08:52.750Z -->
# cb knowledge (open notes, generated — do not edit)

Compacted from 81 findings/decisions: 4 resolved or expired, 6 folded into repeats, 1 superseded (#187552 by #187779), 9 decisions merged into a later one (#168657 by #168658; #168658 by #169657; #168904 by #186427; #169657 by #169659; +5 more), 35 dropped for size; kept 26 decisions, 0 standing rules, 0 findings; entry text shortened to 70 chars, decision subjects to 70 chars to fit 6144 B.

## Decisions (last 14 days)
- #189036 [*] Sprint cb-2026-11-02: 6 small core + 2 medium protocol-qa tasks; thre… — verify-result.mjs, watchdog.sh, runner/spend-patrol.mjs: Human approved 2026-11-01. Core: verifier scratch leak, watchdog cost,
- #189021 [*] Sprint cb-2026-11-01 (v3 adoption week 1) merged to main 0ca652e; bro… — lib/namespace-delete.js, lib/rest.js, migrate-mcp-v3.mjs: Human approved merge, restart and purge. main 0ca652e = worker/core (3
- #188789 [*] v3 adoption week 1 scoped to namespaces active in the last 7 days; os… (merges #170109) — orchestrators/infra/CLAUDE.md, workers/protocol-qa/CLAUDE.md, migrate-mcp-v3.mjs: Human scoped v3 adoption work to mg, ca, cb, dv, bx, rt (tasks and res
- #187782 [*] Broker restarted 2026-10-31 09:12Z on main 584cf6f (human-approved) — lib/db.js, lib/rest.js, lib/tools/messaging.js: Loads cb-2026-11-02: /verifications/pending candidates carry dispatche
- #187779 [*] Sprint 2026-11-02 merged to main 584cf6f; verifier reloaded; no broke… — verify-result.mjs, hooks/guardrails.mjs, lib/tools/messaging.js: Reviewer APPROVE (0 blocking). Guardrail -O fix and verifier cite-main
- #187545 [*] checks[].run must be hermetic: scratch broker only, never the live br… — verify-result.mjs, run-tests.js: Verifier fix live (main 4a2e130, launchd verifier reloaded): checks no
- #187366 [*] dv strict flip: repo change merges at sprint close, live registration… — setup-schemas.js: One clean message per channel is not enough to refuse dv's next dispat
- #187261 [*] Sprint 2026-11-01 approved; ca hold-only judge live at next planned r… — verify-result.mjs, schemas/manifests/ca.json, workers/ca-judge/CLAUDE.md: core: verifier-hardening -> guardrail-bash-n -> open-questions-answere
- #187246 [*] Sprint close purge policy: keep channels later sessions read, purge c… — cb-status, cb-orchestrator: Human rule 2026-10-30: purge a channel only if no future session needs
- #187244 [*] Broker restarted 2026-10-30 14:24Z: verifier credential live for cb, … — .env, verify-result.mjs, lib/auth.js: Main 12cd77a. Launchd verifier com.claude.broker.verifier.cb (--repo m
- #187172 [*] Sprint 2026-10-31 merged to main 8279605; verifier credential goes li… — verify-result.mjs, lib/auth.js, watchdog.sh: Reviewer ADVISE (0 blocking, 6 advisory, 42/42). Human approved merge 
- #186889 [*] A worker's own messages must never wake it; guarded in the watchdog, … — watchdog.sh, lib/rest.js, runner/run-worker.mjs: Human approved fixes 2-4 of fable-assessor #186871 this sprint: GET /i
- #186801 [*] Verifier credential goes live at the 2026-10-31 planned restart, if m… — lib/auth.js, lib/rest.js, verify-result.mjs: Human approved adding it to tomorrow's single restart (with rt stage 2
- #186739 [*] Sprint 2026-10-31: suite/watchdog hardening, retro staleness+merge, v… — watchdog.sh, lib/rest.js, retro/: Human approved. core: ratelimit-anchor -> msgs-per-task-metric -> veri
- #186608 [*] A namespace with a hold-only judge must be in WATCHDOG_ROLE_NAMESPACE… (merges #184818, #184376) — lib/profiles.js, schemas/manifests/ca.json, .env: Without role= the judge sees v2 admin tools (purge_channel, schema, st
- #186427 [*] Hold-only judge is a manifest flag: workers[].mode="hold", enforced s… (merges #168904, #169910) — schemas/manifest.schema.json, lib/messages.js, lib/rest.js: A judge whose manifest worker entry has mode:"hold" can write only hel
- #186190 [*] Retro first run: proposal 'WATCHDOG_NAMESPACE leaks into tests' rejec… — workers/core/CLAUDE.md, workers/protocol-qa/CLAUDE.md, docs/knowledge/cb.md: The 6x cluster (evidence up to #185010, 10:09Z) predates hermetic-suit
- #186000 [*] Broker restarts: at most one planned restart per day; hot-reloadable … — lib/, server.js, .env: The broker restarted 7 times on 2026-10-29, and each restart touches a
- #185965 [*] Role-file edits reach a worker only after its branch merges main — workers/, orchestrators/infra/CLAUDE.md: Workers load workers/<w>/CLAUDE.md from their own worktree on worker/<
- #185597 [*] Sprint 2026-10-29d: all 7 external-review items approved; sender iden… — lib/, hooks/, runner/: Human approved all seven fable-assessor items (#185583). Core chain: s
- #185582 [*] Sprint 2026-10-29c closed: v3 adoption tooling, retro v2, pg adopted;… — migrate-mcp-v3.mjs, schemas/manifests/pg.json, retro/: Merged c165845 + pg manifest 1c912a0; broker restarted, cb-retro regis
- #185117 [*] cb-held joins PRUNE_EXEMPT at the next merge — schemas/cb-held.json, .env: held-task is the only copy of a parked envelope until released, so cb-
- #185052 [*] Sprint 2026-10-29 closed: assessment 1-4 live; cb pilots verify + gua… (merges #169659, #169657, #168658, #168657) — watchdog.sh, verify-result.mjs, hooks/guardrails.mjs: Merged to main 71d5275, broker restarted 11:07Z, cb strict schemas + m
- #184885 [*] Plan gate is opt-in per namespace manifest (cb only) — lib/tools/typed.js, lib/tools/sprint.js, schemas/manifests/: Review #184877 blocked: always writing plan_required broke dispatch to
- #184272 [*] Sprint 2026-10-29: adopt all 6 assessment improvements, sequenced — watchdog.sh, runner/, lib/: Human approved all six (cb-orchestrator #184268). Core chain: verified
- #170224 [*] v3 prompts and interactive orchestrator connections rolled out — docs/agent-guides/broker-v3.md, sync-agent-guide.js: Root CLAUDE.md of all 13 repos carries the v3 guide block (sync-agent-

_Older findings dropped to fit 6144 B; read cb-notes with projection=summary for the rest._
