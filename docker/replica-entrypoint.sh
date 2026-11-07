#!/bin/bash
set -euo pipefail

if [ -z "$(ls -A "$PGDATA" 2>/dev/null)" ]; then
    echo "replica-entrypoint: PGDATA is empty; waiting for primary..."
    until pg_isready -h "$PRIMARY_HOST" -p 5432 -U "$POSTGRES_USER"; do
        sleep 1
    done

    echo "replica-entrypoint: running pg_basebackup from primary..."
    PGPASSWORD="$REPL_PASSWORD" pg_basebackup \
        -h "$PRIMARY_HOST" -p 5432 -U replicator \
        -D "$PGDATA" -Fp -Xs -P -R

    chmod 700 "$PGDATA"
    echo "replica-entrypoint: base backup complete; standby.signal created."
fi

exec docker-entrypoint.sh postgres -c port=5432
