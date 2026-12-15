-- A job's environment and group must belong to the job's own project. The composite keys make
-- PostgreSQL enforce that for every writer, not only the HTTP handlers.
ALTER TABLE jobs DROP CONSTRAINT jobs_environment_id_fkey;
ALTER TABLE jobs DROP CONSTRAINT jobs_group_id_fkey;
ALTER TABLE jobs ADD CONSTRAINT jobs_environment_project_fkey FOREIGN KEY (project_id, environment_id)
    REFERENCES environments (project_id, id) NOT VALID;
ALTER TABLE jobs ADD CONSTRAINT jobs_group_project_fkey FOREIGN KEY (project_id, group_id)
    REFERENCES job_groups (project_id, id) NOT VALID;
ALTER TABLE jobs VALIDATE CONSTRAINT jobs_environment_project_fkey;
ALTER TABLE jobs VALIDATE CONSTRAINT jobs_group_project_fkey;
