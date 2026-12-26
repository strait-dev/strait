//go:build integration

package store_test

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

// readDebugBundle reads the whole bundle of a run of the project into memory, with its secrets.
func readDebugBundle(ctx context.Context, q *store.Queries, scope store.TenantScope, runID string) (*domain.DebugBundle, error) {
	var bundle domain.DebugBundle
	err := q.ReadDebugBundle(ctx, scope, runID, func(parts *store.DebugBundleParts) error {
		bundle = parts.Head
		var errs [8]error
		bundle.Attempts, errs[0] = collectPart(parts.Attempts)
		bundle.Steps, errs[1] = collectPart(parts.Steps)
		bundle.StepRuns, errs[2] = collectPart(parts.StepRuns)
		bundle.StepDecisions, errs[3] = collectPart(parts.StepDecisions)
		bundle.Events, errs[4] = collectPart(parts.Events)
		bundle.Outputs, errs[5] = collectPart(parts.Outputs)
		bundle.Checkpoints, errs[6] = collectPart(parts.Checkpoints)
		bundle.ResourceSnapshots, errs[7] = collectPart(parts.ResourceSnapshots)
		for _, err := range errs {
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &bundle, nil
}

func collectPart[T any](part store.DebugPart[T]) ([]T, error) {
	rows := []T{}
	for row, err := range part.Rows {
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}
