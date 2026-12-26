CREATE INDEX CONCURRENTLY IF NOT EXISTS record_entries_project_kind_seq ON record_entries USING btree (project_id, kind, seq);
