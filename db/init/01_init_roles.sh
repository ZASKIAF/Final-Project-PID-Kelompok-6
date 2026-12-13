#!/bin/sh
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${DB_ETL_USER}') THEN
            CREATE ROLE ${DB_ETL_USER} LOGIN PASSWORD '${DB_ETL_PASSWORD}';
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${DB_API_USER}') THEN
            CREATE ROLE ${DB_API_USER} LOGIN PASSWORD '${DB_API_PASSWORD}';
        END IF;
    END
    \$\$;
EOSQL
