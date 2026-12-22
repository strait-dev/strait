-- The entries of a subject that is no run. The entries of a run have run_id, and are read by
-- record_entries_project_run_seq. Replaces record_entries_project_subject_created.
CREATE INDEX CONCURRENTLY IF NOT EXISTS record_entries_project_other_subject_created
    ON record_entries (project_id, subject_type, subject_id, created_at) WHERE run_id IS NULL;
