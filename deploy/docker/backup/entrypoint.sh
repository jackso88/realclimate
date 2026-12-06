#!/bin/sh
# Schedule the weekly backup and keep the container running as cron.
set -eu

# Cron jobs do not inherit the container environment, so save what the backup
# script needs to a file that it reads.
: > /etc/backup.env
chmod 600 /etc/backup.env
for name in PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE BACKUP_DIR RETENTION_DAYS TZ; do
    eval "value=\${$name:-}"
    if [ -n "$value" ]; then
        printf "export %s='%s'\n" "$name" "$value" >> /etc/backup.env
    fi
done

BACKUP_DIR="${BACKUP_DIR:-/backups}"

# Do not leave the data unprotected until the first scheduled run: when there
# is no backup yet, take one a few minutes after the start, once the database
# service has created the schema.
(
    sleep "${INITIAL_BACKUP_DELAY:-300}"
    if ! ls "$BACKUP_DIR"/realclimate-*.dump > /dev/null 2>&1; then
        /usr/local/bin/backup.sh || echo "The initial backup failed"
    fi
) &

exec crond -f -l 8
