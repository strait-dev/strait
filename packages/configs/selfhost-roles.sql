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

-- A session of the server reaches no tenant row until it names a project or asks
-- for the platform scope, so the role carries neither. Removes the default that
-- earlier versions of this script set.
ALTER ROLE strait_app RESET app.current_project_id;
