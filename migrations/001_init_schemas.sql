-- Create `raw` schema and read-only role (`agent_reader`) for teammates' EDA.

CREATE SCHEMA IF NOT EXISTS raw;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'agent_reader') THEN
        CREATE ROLE agent_reader WITH LOGIN PASSWORD 'agent_readonly_pw';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA raw TO agent_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA raw
    GRANT SELECT ON TABLES TO agent_reader;
