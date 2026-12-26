#!/bin/sh
set -e
umask 077

BACKUP_DIR="${BACKUP_DIR:-./backups}"
CONTAINER="${CONTAINER:-strait-postgres}"

mkdir -p "$BACKUP_DIR"
chmod 700 "$BACKUP_DIR"

TIMESTAMP=$(date +%Y%m%d_%H%M%S)
BACKUP_FILE="$BACKUP_DIR/strait_$TIMESTAMP.sql.gz"

# The dump is written here and gets its name once it is complete, so a file named
# strait_*.sql.gz is always a whole backup.
WORK=$(mktemp -d "$BACKUP_DIR/.partial.XXXXXX")
trap 'rm -rf "$WORK"' EXIT
trap 'exit 1' HUP INT TERM

echo "Backing up Strait database..."
# pg_dump leaves out the roles its grants name, so an empty server could not take
# the dump back without them. Passwords stay in .env.selfhost.
#
# The shell reports only the status of gzip, the last command of the pipe. The
# "complete" file says that both dumps ended well.
{
  docker exec "$CONTAINER" pg_dumpall -U strait --roles-only --no-role-passwords &&
    docker exec "$CONTAINER" pg_dump -U strait strait &&
    : > "$WORK/complete"
} | gzip > "$WORK/dump.sql.gz"

if [ ! -e "$WORK/complete" ]; then
  echo "Backup failed: PostgreSQL in container $CONTAINER was not dumped. No backup was written." >&2
  exit 1
fi
mv "$WORK/dump.sql.gz" "$BACKUP_FILE"

SIZE=$(du -h "$BACKUP_FILE" | cut -f1)
echo "Backup saved to $BACKUP_FILE ($SIZE)"

# Clean up backups older than 30 days. A failed backup never gets here, so the
# last good ones stay.
find "$BACKUP_DIR" -name "strait_*.sql.gz" -mtime +30 -delete 2>/dev/null || true
