-- The rows a lease counts into are called shards, not stripes: the old name belongs to a retired
-- feature and the final schema may not carry it. The table, its column and its constraints keep
-- their definitions; only the names change.
-- safety-ok: the table was added in 000024 of the unreleased v2 line, and the binary that ships this migration is the only reader of it
ALTER TABLE usage_lease_stripes RENAME TO usage_lease_shards;
-- safety-ok: same table, same reason: no released process reads the old column name
ALTER TABLE usage_lease_shards RENAME COLUMN stripe TO shard;
ALTER TABLE usage_lease_shards RENAME CONSTRAINT usage_lease_stripes_pkey TO usage_lease_shards_pkey;
ALTER TABLE usage_lease_shards RENAME CONSTRAINT usage_lease_stripes_consumed_check TO usage_lease_shards_consumed_check;
ALTER TABLE usage_lease_shards RENAME CONSTRAINT usage_lease_stripes_lease_id_fkey TO usage_lease_shards_lease_id_fkey;
ALTER TABLE usage_lease_shards RENAME CONSTRAINT usage_lease_stripes_lease_id_not_null TO usage_lease_shards_lease_id_not_null;
ALTER TABLE usage_lease_shards RENAME CONSTRAINT usage_lease_stripes_stripe_not_null TO usage_lease_shards_shard_not_null;
ALTER TABLE usage_lease_shards RENAME CONSTRAINT usage_lease_stripes_consumed_not_null TO usage_lease_shards_consumed_not_null;
