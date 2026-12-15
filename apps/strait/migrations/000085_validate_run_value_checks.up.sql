-- 000082 added the two checks NOT VALID, so that it read no row while it held the lock that stops every
-- statement on runs. Validating takes SHARE UPDATE EXCLUSIVE, under which runs are read and written as
-- always, and both checks share one read of the table.
ALTER TABLE runs
    VALIDATE CONSTRAINT runs_one_payload_check,
    VALIDATE CONSTRAINT runs_one_result_check;
