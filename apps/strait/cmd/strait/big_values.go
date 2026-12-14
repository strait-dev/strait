package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/bigvalue"
	"strait/internal/config"
	"strait/internal/scheduler"
)

// bigValues are the large payloads and results over each pool that uses them. The same bucket holds
// them all. Without a bucket each one refuses every value.
type bigValues struct {
	api, dispatch, timer, background *bigvalue.Values
}

// newBigValues builds the values from the BLOB_S3_ settings.
func newBigValues(ctx context.Context, cfg *config.Config, pools *databasePools) (bigValues, error) {
	objects, err := newObjectStorage(ctx, cfg)
	if err != nil {
		return bigValues{}, err
	}
	var values bigValues
	for _, v := range []struct {
		to **bigvalue.Values
		db bigvalue.DB
	}{
		{&values.api, pools.apiDB},
		{&values.dispatch, pools.dispatchDB},
		{&values.timer, pools.timerDB},
		{&values.background, pools.backgroundDB},
	} {
		if *v.to, err = bigvalue.New(v.db, objects, bigvalue.Options{}); err != nil {
			return bigValues{}, fmt.Errorf("big values: %w", err)
		}
	}
	return values, nil
}

// newObjectStorage returns nil when no bucket is set.
func newObjectStorage(ctx context.Context, cfg *config.Config) (bigvalue.Objects, error) {
	if cfg.BlobS3Bucket == "" {
		slog.Info("no object storage is configured: payloads and results by reference are refused, and large ones stay in the database")
		return nil, nil //nolint:nilnil // object storage is optional
	}
	opts := bigvalue.S3Options{
		Bucket: cfg.BlobS3Bucket, Endpoint: cfg.BlobS3Endpoint, Region: cfg.BlobS3Region, KMSKeyID: cfg.BlobS3KMSKeyID,
	}
	client, err := bigvalue.NewS3Client(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("object storage: %w", err)
	}
	objects, err := bigvalue.NewS3Objects(client, opts)
	if err != nil {
		return nil, fmt.Errorf("object storage: %w", err)
	}
	slog.Info("object storage enabled", "bucket", cfg.BlobS3Bucket)
	return objects, nil
}

// bigValueSweepJob deletes the values nothing refers to. Without object storage it has no pass, so the
// scheduler does not register it.
func bigValueSweepJob(values *bigvalue.Values, locker scheduler.AdvisoryLocker) scheduler.Job {
	if !values.Configured() {
		return scheduler.Job{}
	}
	return scheduler.NewBigValueSweep(scheduler.BigValueSweepConfig{
		Sweep: func(ctx context.Context, limit int) (scheduler.BigValueBatch, error) {
			result, err := values.Sweep(ctx, limit)
			return scheduler.BigValueBatch{Due: result.Due, Deleted: result.Deleted, Failed: result.Claimed - result.Deleted}, err
		},
		Backlog: func(ctx context.Context) (int64, time.Duration, error) {
			backlog, err := values.Backlog(ctx)
			return backlog.Due, backlog.OldestAge, err
		},
		Locker: locker,
		Logger: slog.Default(),
	}).Job()
}
