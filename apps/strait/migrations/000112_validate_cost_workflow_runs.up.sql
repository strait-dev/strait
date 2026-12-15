-- 000111 added the checks and keys NOT VALID, so that it read no row while it held the lock that stops every
-- statement on the tables. Validating takes SHARE UPDATE EXCLUSIVE, under which the rows are read and written as
-- always.
ALTER TABLE cost_reservations
    VALIDATE CONSTRAINT cost_reservations_definition_check,
    VALIDATE CONSTRAINT cost_reservations_workflow_id_fkey;
ALTER TABLE cost_holds
    VALIDATE CONSTRAINT cost_holds_definition_check,
    VALIDATE CONSTRAINT cost_holds_workflow_id_fkey;
