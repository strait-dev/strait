-- Database bootstrap for the Compose stacks. Runs on first Postgres boot (via
-- docker-entrypoint-initdb.d).

-- Runtime role used by security probes and RLS/audit privilege hardening.
-- Migrations grant and revoke privileges for this role when it exists, so
-- create it before Strait applies migrations in local/perf/self-host stacks.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_app') THEN
        CREATE ROLE strait_app NOLOGIN NOBYPASSRLS;
    END IF;
END
$$;
