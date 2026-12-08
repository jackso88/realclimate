#!/bin/sh
# Dump the PostgreSQL database into BACKUP_DIR and remove backups that are older
# than RETENTION_DAYS. The connection comes from the standard PG* variables.
set -eu

# Cron jobs do not inherit the container environment; the entrypoint saves it.
[ -f /etc/backup.env ] && . /etc/backup.env

BACKUP_DIR="${BACKUP_DIR:-/backups}"
RETENTION_DAYS="${RETENTION_DAYS:-31}"
mkdir -p "$BACKUP_DIR"

name="realclimate-$(date +%Y-%m-%d_%H%M).dump"
partial="$BACKUP_DIR/$name.tmp"
trap 'rm -f "$partial"' EXIT

echo "Dumping ${PGDATABASE:-} from ${PGHOST:-} into $BACKUP_DIR/$name"
pg_dump --format=custom --no-owner --file="$partial"

# A dump without tables means the schema has not been created yet. Keeping it
# would make an empty backup the newest one, and a restore would pick it first.
if ! pg_restore --list "$partial" | grep -q ' TABLE '; then
    echo "The database has no tables yet; nothing to back up"
    exit 0
fi

mv "$partial" "$BACKUP_DIR/$name"
echo "Backup written: $name"

# Rotation runs only after a successful dump, so a failing dump can never
# leave the folder without backups.
find "$BACKUP_DIR" -maxdepth 1 -name 'realclimate-*.dump' -mtime +"$RETENTION_DAYS" -delete
echo "Removed backups older than $RETENTION_DAYS days"
