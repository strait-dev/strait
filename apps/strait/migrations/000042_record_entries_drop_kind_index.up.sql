-- No query reads the Record's entries by kind: the list, the stream and the verifier filter by actor,
-- subject, time and seq, and the kind of a checkpoint is read from record_checkpoints. The index
-- cost an entry on every append.
DROP INDEX CONCURRENTLY IF EXISTS record_entries_project_kind_seq;
