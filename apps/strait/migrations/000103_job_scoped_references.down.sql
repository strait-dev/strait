ALTER TABLE jobs DROP CONSTRAINT jobs_environment_project_fkey;
ALTER TABLE jobs DROP CONSTRAINT jobs_group_project_fkey;
ALTER TABLE jobs ADD CONSTRAINT jobs_environment_id_fkey FOREIGN KEY (environment_id) REFERENCES environments (id);
ALTER TABLE jobs ADD CONSTRAINT jobs_group_id_fkey FOREIGN KEY (group_id) REFERENCES job_groups (id);
