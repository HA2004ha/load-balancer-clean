#!/bin/bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    --set=repl_password="$REPL_PASSWORD" <<-'EOSQL'
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD :'repl_password';
    CREATE TABLE IF NOT EXISTS users(id serial primary key, name text);
    INSERT INTO users(name) VALUES ('ali'), ('sara');
    CREATE TABLE IF NOT EXISTS orders(id serial primary key, user_id int, amount numeric);
    INSERT INTO orders(user_id, amount) SELECT (i % 2)+1, random()*1000 FROM generate_series(1,5000) i;
EOSQL

echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
echo "host all all all scram-sha-256" >> "$PGDATA/pg_hba.conf"

echo "primary-init.sh: replicator role + pg_hba.conf + users table created."
