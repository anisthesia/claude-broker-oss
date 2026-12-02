#!/bin/bash
# backup-db.sh — online backup of the broker's SQLite DB (docs/DEPLOYMENT.md §6).
#
# Takes a consistent copy of the live, WAL-mode DB with sqlite3's online backup API (.backup — never a cp of the
# file, which can catch a half-checkpointed WAL), checks it with PRAGMA integrity_check, gzips it to
# backups/broker-YYYY-MM-DD.db.gz and keeps the newest BACKUP_KEEP (default 14) of those. Retention runs only after
# a new backup succeeded, so a failing night never deletes an older good copy. Exits non-zero on any failure.
# Safe while the broker runs: the backup connection is read-only and waits up to BACKUP_BUSY_MS for a lock.
#
# Config (env wins over .env):
#   DB_PATH          the DB to back up. Default: DB_PATH from <repo>/.env (only that line is read), else ./broker.db.
#                    A relative path is taken from the repo root (the broker's working directory).
#   BACKUP_DIR       where the dailies go. Default: <repo>/backups (git-ignored).
#   BACKUP_KEEP      dailies to keep. Default 14.
#   BACKUP_BUSY_MS   sqlite busy timeout. Default 10000.
#   SQLITE3          sqlite3 binary. Default: sqlite3 on PATH, else /usr/bin/sqlite3.
# Scheduled nightly by runner/com.claude.broker.backup.plist.example (installed by a human, not by this repo).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
log() { echo "[backup-db $(date -u +%FT%TZ)] $*"; }
die() { log "FAIL: $*" >&2; exit 1; }

if [[ -z "${DB_PATH:-}" && -f "$ROOT/.env" ]]; then
  DB_PATH=$(sed -n 's/^[[:space:]]*DB_PATH[[:space:]]*=[[:space:]]*//p' "$ROOT/.env" | tail -1 | sed -e 's/[[:space:]]*#.*$//' -e 's/^["'\'']//' -e 's/["'\'']$//')
fi
DB_PATH="${DB_PATH:-./broker.db}"
[[ "$DB_PATH" == /* ]] || DB_PATH="$ROOT/${DB_PATH#./}"
BACKUP_DIR="${BACKUP_DIR:-$ROOT/backups}"
KEEP="${BACKUP_KEEP:-14}"
BUSY_MS="${BACKUP_BUSY_MS:-10000}"
SQLITE3="${SQLITE3:-$(command -v sqlite3 || echo /usr/bin/sqlite3)}"
[[ "$KEEP" =~ ^[1-9][0-9]*$ ]] || die "BACKUP_KEEP must be a positive integer (got '$KEEP')"
[[ "$BUSY_MS" =~ ^[0-9]+$ ]] || die "BACKUP_BUSY_MS must be an integer (got '$BUSY_MS')"
[[ -x "$SQLITE3" ]] || die "sqlite3 not found ($SQLITE3)"
[[ -f "$DB_PATH" ]] || die "DB not found: $DB_PATH"

mkdir -p "$BACKUP_DIR"
LOCK="$BACKUP_DIR/.backup-db.lock"
mkdir "$LOCK" 2>/dev/null || die "another backup is running ($LOCK exists; remove it if no backup-db.sh is running)"
STAMP=$(date +%F)
FINAL="$BACKUP_DIR/broker-$STAMP.db.gz"
TMP="$BACKUP_DIR/.broker-$STAMP.$$.db"
trap 'rm -f "$TMP" "$TMP.gz" "$TMP-wal" "$TMP-shm" "$TMP-journal"; rmdir "$LOCK" 2>/dev/null || true' EXIT

log "backing up $DB_PATH -> $FINAL"
"$SQLITE3" -readonly "$DB_PATH" ".timeout $BUSY_MS" ".backup '$TMP'" || die "sqlite3 .backup failed"
[[ -s "$TMP" ]] || die "backup file is empty"
# The copy inherits the WAL flag; make it a self-contained rollback-journal file (the broker re-enables WAL on open).
MODE=$("$SQLITE3" "$TMP" "PRAGMA journal_mode=DELETE;" 2>&1) || die "could not set journal_mode on the copy: $MODE"
[[ "$MODE" == "delete" ]] || die "copy journal_mode is '$MODE', expected delete"
rm -f "$TMP-wal" "$TMP-shm"

CHECK=$("$SQLITE3" -readonly "$TMP" "PRAGMA integrity_check;" 2>&1) || die "integrity_check could not run: $CHECK"
[[ "$CHECK" == "ok" ]] || die "integrity_check: $(printf '%s' "$CHECK" | head -5 | tr '\n' ' ')"
ROWS=$("$SQLITE3" -readonly "$TMP" "SELECT count(*) FROM messages;" 2>/dev/null || echo "?")
RAW=$(wc -c < "$TMP" | tr -d ' ')

gzip -9 -c "$TMP" > "$TMP.gz" || die "gzip failed"
gzip -t "$TMP.gz" || die "gzip -t failed"
mv -f "$TMP.gz" "$FINAL" || die "could not move the backup into place"
log "ok: integrity_check=ok messages=$ROWS raw=${RAW}B gz=$(wc -c < "$FINAL" | tr -d ' ')B"

# Retention, only after a good backup: the newest $KEEP dailies by name (YYYY-MM-DD sorts by date).
OLD=$(ls -1 "$BACKUP_DIR" | grep -E '^broker-[0-9]{4}-[0-9]{2}-[0-9]{2}\.db\.gz$' | sort -r | tail -n +"$((KEEP + 1))" || true)
for f in $OLD; do rm -f "$BACKUP_DIR/$f" && log "retention: deleted $f"; done
log "kept $(ls -1 "$BACKUP_DIR" | grep -cE '^broker-[0-9]{4}-[0-9]{2}-[0-9]{2}\.db\.gz$') daily backup(s) (BACKUP_KEEP=$KEEP)"
