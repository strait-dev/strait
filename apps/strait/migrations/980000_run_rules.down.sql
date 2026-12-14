ALTER TABLE runs
    ALTER COLUMN index_state SET EXPRESSION AS (
        CASE
            WHEN kind = 'pipeline' THEN 'pipeline_' || state
            WHEN state IN ('queued', 'running') THEN 'active'
            ELSE state
        END),
    DROP CONSTRAINT runs_rules_check,
    ADD CONSTRAINT runs_state_check CHECK (state IN ('scheduled', 'queued', 'running', 'waiting', 'paused',
        'completed', 'failed', 'timed_out', 'expired', 'canceled', 'dead_letter')),
    ADD CONSTRAINT runs_failure_reason_check CHECK (failure_reason IN ('job_error', 'system_error', 'crash',
        'non_retryable', 'unreachable', 'code_changed')),
    ADD CONSTRAINT runs_failure_reason_state_check CHECK ((state IN ('failed', 'dead_letter')) = (failure_reason IS NOT NULL)),
    ADD CONSTRAINT runs_code_changed_check CHECK (failure_reason <> 'code_changed' OR state = 'dead_letter'),
    ADD CONSTRAINT runs_kind_check CHECK (kind IN ('job', 'workflow', 'pipeline', 'agent', 'external')),
    ADD CONSTRAINT runs_pipeline_check CHECK (
        CASE
            WHEN kind = 'pipeline' THEN state IN ('running', 'paused', 'completed', 'failed', 'timed_out', 'canceled')
                AND (undo_state IS NULL OR state IN ('failed', 'timed_out', 'canceled'))
            ELSE undo_state IS NULL
        END),
    ADD CONSTRAINT runs_undo_state_check CHECK (undo_state IN ('running', 'done', 'failed')),
    ADD CONSTRAINT runs_dispatch_mode_check CHECK (dispatch_mode IN ('http', 'worker')),
    ADD CONSTRAINT runs_definition_check CHECK (kind = 'external' OR definition_id IS NOT NULL),
    ADD CONSTRAINT runs_one_payload_check CHECK (payload IS NULL OR payload_ref IS NULL) NOT VALID,
    ADD CONSTRAINT runs_one_result_check CHECK (result IS NULL OR result_ref IS NULL) NOT VALID;

DROP FUNCTION run_index_state(text, text);
DROP FUNCTION run_rules_hold(text, text, text, text, text, uuid, jsonb, jsonb, jsonb, jsonb);

ANALYZE runs;
