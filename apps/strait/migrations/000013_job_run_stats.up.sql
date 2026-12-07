-- Finished runs of a job, rolled up for health scores, adaptive timeouts and SLOs, which
-- would otherwise aggregate the hot runs table. The outbox relay adds each finished run
-- in the transaction that marks its event published.
--
-- A run counts under the bucket it was created in, once per bucket width. latency_bin is
-- a log-spaced duration bin, or -1 for a run with no duration.
CREATE TABLE job_run_stats (
    project_id uuid NOT NULL,
    job_id uuid NOT NULL,
    span_secs integer NOT NULL,
    bucket timestamp with time zone NOT NULL,
    outcome text NOT NULL,
    latency_bin smallint NOT NULL,
    runs bigint NOT NULL,
    duration_secs_sum double precision NOT NULL,
    duration_secs_min double precision NOT NULL,
    duration_secs_max double precision NOT NULL,
    CONSTRAINT job_run_stats_pkey PRIMARY KEY (project_id, job_id, span_secs, bucket, outcome, latency_bin),
    CONSTRAINT job_run_stats_span_check CHECK ((span_secs = ANY (ARRAY[300, 3600]))),
    CONSTRAINT job_run_stats_outcome_check CHECK ((outcome = ANY (ARRAY['completed'::text, 'failed'::text, 'timed_out'::text, 'crashed'::text, 'canceled'::text, 'expired'::text])))
) WITH (fillfactor = 80);

ALTER TABLE job_run_stats ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_run_stats FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON job_run_stats
    USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));
