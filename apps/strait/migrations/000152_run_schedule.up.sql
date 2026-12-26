-- The schedule that started a run. Both stay when the schedule is deleted, so an old run still names it; nothing
-- references the schedules table, which is why there is no foreign key.
ALTER TABLE runs
    ADD COLUMN schedule_id uuid,
    ADD COLUMN schedule_name text;
