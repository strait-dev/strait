DROP FUNCTION IF EXISTS
    queue_grant_app_role(name),
    queue_maint_retry_events(),
    queue_maint_rotate_step1(text),
    queue_maint_rotate_step2();
DROP SCHEMA IF EXISTS pgque CASCADE;
DROP EXTENSION IF EXISTS pgcrypto;
