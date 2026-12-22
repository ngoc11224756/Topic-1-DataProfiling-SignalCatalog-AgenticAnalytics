-- Create `gold` and `dq` schemas + read-only `agent_reader` role in PostgreSQL.
-- Bronze and Silver live in MinIO (S3 Parquet); PostgreSQL serves Gold + DQ only.
-- Password for `agent_reader` is NEVER hardcoded in SQL; set it at runtime from `.env`.

CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS dq;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'agent_reader') THEN
        CREATE ROLE agent_reader WITH LOGIN;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA gold, dq TO agent_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold, dq
    GRANT SELECT ON TABLES TO agent_reader;
