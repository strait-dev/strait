-- error_rate is the smoothed share of dispatches that failed without timing out
-- (HTTP 5xx, connection refused). timeout_rate now counts timeouts only.
ALTER TABLE endpoint_health_scores
    ADD COLUMN error_rate DOUBLE PRECISION DEFAULT 0.0;
