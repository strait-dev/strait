-- Gives the self-host stack's database roles their passwords and rights.
-- The strait-roles service runs it as the database owner after the migrations,
-- on every start, so it must stay safe to repeat.
\getenv app_password STRAIT_APP_DB_PASSWORD
\getenv purge_password STRAIT_PURGE_DB_PASSWORD
\getenv dashboard_password STRAIT_DASHBOARD_DB_PASSWORD

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_app') THEN
        CREATE ROLE strait_app NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_purge') THEN
        CREATE ROLE strait_purge NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_dashboard') THEN
        CREATE ROLE strait_dashboard NOLOGIN;
    END IF;
END
$$;

ALTER ROLE strait_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD :'app_password';
ALTER ROLE strait_purge LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD :'purge_password';
ALTER ROLE strait_dashboard LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD :'dashboard_password';

SELECT strait_grant_app_role('strait_app');
SELECT record_grant_purge_role('strait_purge');
SELECT strait_setup_dashboard_role('strait_dashboard');

-- The server's background work reads across projects without naming one, and a
-- session that never set a project sees no rows. A transaction that names a
-- project is still held to it by row level security.
ALTER ROLE strait_app SET app.current_project_id = '';
