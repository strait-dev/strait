-- Every statement names runs, with the kind pipeline. No stored data goes with the view.
-- safety-ok: no statement of this release or the one before it, which is the same deploy of v2, reads the view
DROP VIEW pipeline_runs;
