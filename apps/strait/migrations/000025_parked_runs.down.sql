DROP TRIGGER trg_jobs_release_parked ON jobs;
DROP FUNCTION release_parked_on_job_change();
DROP TRIGGER trg_run_slots_release_parked ON run_slots;
DROP FUNCTION release_parked_on_slot_free();
DROP FUNCTION queue_release_parked(uuid, text[], integer);
DROP FUNCTION queue_park_lock_key(uuid);
DROP TABLE run_parked;
