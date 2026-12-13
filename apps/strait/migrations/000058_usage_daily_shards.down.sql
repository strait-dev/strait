-- The old key allows one row for a project, day and meter, so the shards of each fold into shard 0.
CREATE TEMPORARY TABLE usage_daily_folded ON COMMIT DROP AS
SELECT project_id, day, meter,
       LEAST(SUM(amount::numeric), 9223372036854775807)::bigint AS amount,
       MIN(created_at) AS created_at, MAX(updated_at) AS updated_at
FROM usage_daily
GROUP BY project_id, day, meter
HAVING COUNT(*) > 1;

DELETE FROM usage_daily d USING usage_daily_folded f
WHERE d.project_id = f.project_id AND d.day = f.day AND d.meter = f.meter;

INSERT INTO usage_daily (project_id, day, meter, shard, amount, created_at, updated_at)
SELECT project_id, day, meter, 0, amount, created_at, updated_at FROM usage_daily_folded;

ALTER TABLE usage_daily DROP CONSTRAINT usage_daily_pkey;
ALTER TABLE usage_daily DROP CONSTRAINT usage_daily_shard_check;
ALTER TABLE usage_daily DROP COLUMN shard;
ALTER TABLE usage_daily ADD CONSTRAINT usage_daily_pkey PRIMARY KEY (project_id, day, meter);
