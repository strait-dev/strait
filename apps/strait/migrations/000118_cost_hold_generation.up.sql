-- The claim generation a budget left the run at when it paused it. A hold is over once the run has another: a
-- person who resumes a held run and pauses it later made a pause of their own, which no budget ends.
-- Null for a hold that was opened before the column.
ALTER TABLE cost_holds ADD COLUMN run_generation bigint;
