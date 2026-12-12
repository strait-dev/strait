-- A take from a project bucket rewrites the row in place, once per trigger. Half of each page stays
-- free so the next version of a row has room beside it and the update can stay HOT, and autovacuum
-- looks at the table often enough to prune the dead versions that pile up between visits.
ALTER TABLE project_rate_limits SET (
    fillfactor = 50,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.02
);
