package events

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"
)

const (
	exportTimeout = 30 * time.Second
	sinkAnalytics = "analytics"
	// exportRejected is what the dead table records. The driver's own error can
	// repeat the row.
	exportRejected = "analytics store refused the row"
)

// export copies published results to the analytics store while this node
// leads. It runs apart from publication, so a slow store delays nothing else.
func (r *Relay) export(ctx context.Context) {
	for sleep(ctx, r.cfg.ExportInterval) {
		for ctx.Err() == nil {
			fence := r.fence.Load()
			if fence == 0 {
				break
			}
			scanned, err := r.exportPass(ctx, fence)
			if err != nil {
				// A replaced relay is not a failing store.
				if ctx.Err() == nil && !errors.Is(err, errFenced) {
					recordSinkError(ctx, sinkAnalytics)
					r.cfg.Logger.Warn("export outbox events", "error", err)
				}
				break
			}
			if scanned < r.cfg.BatchSize {
				break
			}
		}
	}
}

// ExportPending takes over from any running relay and exports one batch of
// published events. With no analytics store it does nothing.
func (r *Relay) ExportPending(ctx context.Context) error {
	if r.cfg.Analytics == nil {
		return nil
	}
	fence, err := r.takeFence(ctx)
	if err != nil {
		return err
	}
	_, err = r.exportPass(ctx, fence)
	return err
}

type pendingExport struct {
	event  store.OutboxEvent
	record any
}

// exportPass reads a batch, inserts its rows, and marks it. The fence is held
// while reading, so a replaced relay inserts nothing, and again while marking, so
// one replaced during the insert marks nothing and its successor exports the
// batch.
func (r *Relay) exportPass(ctx context.Context, fence int64) (int, error) {
	var (
		ids     []string
		pending []pendingExport
	)
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.ClearProjectContext(ctx); err != nil {
			return err
		}
		if err := holdFence(ctx, tx, fence); err != nil {
			return err
		}
		batch, err := tx.ListUnexportedOutboxEvents(ctx, relayScope, r.cfg.BatchSize)
		if err != nil || len(batch) == 0 {
			return err
		}
		for _, event := range batch {
			ids = append(ids, event.ID)
		}
		pending, err = exportRows(ctx, tx, batch)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("read events to export: %w", err)
	}
	if len(ids) == 0 {
		return 0, nil
	}

	refused, err := r.insertAnalytics(ctx, pending)
	if err != nil {
		return 0, err
	}
	err = r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.ClearProjectContext(ctx); err != nil {
			return err
		}
		if err := holdFence(ctx, tx, fence); err != nil {
			return err
		}
		for _, event := range refused {
			scope, err := store.NewProjectScope(event.ProjectID)
			if err != nil {
				return fmt.Errorf("scope refused event: %w", err)
			}
			if err := tx.RecordDeadExport(ctx, scope, event, exportRejected); err != nil {
				return err
			}
		}
		return tx.MarkOutboxExported(ctx, relayScope, ids)
	})
	if err != nil {
		return 0, fmt.Errorf("mark events exported: %w", err)
	}
	return len(ids), nil
}

// exportRows builds the analytics row of every event that has one, with one read
// each of what the run, step and event wait events do not carry.
func exportRows(ctx context.Context, tx Store, batch []store.OutboxEvent) ([]pendingExport, error) {
	var (
		decoded           = make([]*batchEvent, len(batch))
		steps             = map[string]workflowStepPayload{}
		approvals         = map[string]approvalPayload{}
		closedWaits       = map[string]closedWaitPayload{}
		closedWaitIDs     []string
		runIDs, unsettled []string
	)
	for i, event := range batch {
		decoded[i] = decodeEvent(event)
		if decoded[i].finished() {
			runIDs = append(runIDs, decoded[i].run.RunID)
		}
		if approval, ok := decodeApproval(event); ok {
			approvals[event.ID] = approval
		}
		if closed, ok := decodeClosedWait(event); ok {
			closedWaits[event.ID] = closed
			closedWaitIDs = append(closedWaitIDs, closed.TriggerID)
		}
		if step, ok := decodeRanStep(event); ok {
			steps[event.ID] = step
			if step.State != domain.StepCompleted {
				unsettled = append(unsettled, step.StepRunID)
			}
		}
	}
	slices.Sort(runIDs)
	details, err := tx.ListOutboxRunDetails(ctx, relayScope, slices.Compact(runIDs), nil)
	if err != nil {
		return nil, err
	}
	waits, err := listWaits(ctx, tx, decoded, closedWaitIDs...)
	if err != nil {
		return nil, err
	}
	var stepErrors map[string]store.OutboxStepError
	if len(unsettled) > 0 {
		slices.Sort(unsettled)
		if stepErrors, err = tx.ListOutboxStepErrors(ctx, relayScope, slices.Compact(unsettled)); err != nil {
			return nil, err
		}
	}

	var pending []pendingExport
	for _, e := range decoded {
		var record any
		switch {
		case e.finished():
			record = analyticsRecord(e.event, *e.run, runDetail(details, e.event.ProjectID, e.run.RunID))
		case e.workflow != nil && e.workflow.firstOutcome():
			record = workflowRunRecord(e.event, *e.workflow)
		case e.waitID != "":
			wait, ok := waits[e.waitID]
			if !ok || wait.ProjectID != e.event.ProjectID {
				continue
			}
			record = waitRecord(e.waitID, wait)
		default:
			if approval, ok := approvals[e.event.ID]; ok {
				record = approvalRecord(e.event, approval)
			} else if closed, ok := closedWaits[e.event.ID]; ok {
				wait, found := waits[closed.TriggerID]
				if !found || wait.ProjectID != e.event.ProjectID {
					continue
				}
				row, wanted := closedWaitRecord(e.event, closed, wait)
				if !wanted {
					continue
				}
				record = row
			} else if step, ok := steps[e.event.ID]; ok {
				record = stepRecord(e.event, step, stepErrors[step.StepRunID])
			} else {
				continue
			}
		}
		pending = append(pending, pendingExport{event: e.event, record: record})
	}
	return pending, nil
}

// insertAnalytics writes the batch, and when the store is up but refuses it,
// writes row by row to find the rows it refuses. An error means nothing should be
// marked: the batch is tried again.
func (r *Relay) insertAnalytics(ctx context.Context, pending []pendingExport) ([]store.OutboxEvent, error) {
	if len(pending) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, exportTimeout)
	defer cancel()

	records := make([]any, len(pending))
	for i, p := range pending {
		records[i] = p.record
	}
	batchErr := r.cfg.Analytics.Insert(ctx, records)
	if batchErr == nil {
		return nil, nil
	}
	if !r.cfg.Analytics.Healthy(ctx) {
		return nil, fmt.Errorf("insert analytics rows: %w", batchErr)
	}

	var refused []store.OutboxEvent
	for i, p := range pending {
		if err := r.cfg.Analytics.Insert(ctx, records[i:i+1]); err != nil {
			if !r.cfg.Analytics.Healthy(ctx) {
				return nil, fmt.Errorf("insert analytics row: %w", err)
			}
			refused = append(refused, p.event)
		}
	}
	// A store that refuses every one of several rows is failing, not judging them.
	if len(refused) == len(pending) && len(pending) > 1 {
		return nil, fmt.Errorf("insert analytics rows: %w", batchErr)
	}
	return refused, nil
}

// analyticsRecord is the analytics row of a finished run, in the event's project.
func analyticsRecord(event store.OutboxEvent, run runPayload, detail store.OutboxRunDetail) clickhouse.RunAnalyticsRecord {
	record := clickhouse.RunAnalyticsRecord{
		RunID:         run.RunID,
		JobID:         run.JobID,
		ProjectID:     event.ProjectID,
		Status:        run.State,
		ExecutionMode: run.ExecutionMode,
		Attempt:       run.Attempt,
		TriggeredBy:   detail.TriggeredBy,
		Tags:          string(detail.Tags),
		JobVersionID:  detail.JobVersionID,
		CreatedAt:     detail.CreatedAt,
		StartedAt:     run.StartedAt,
		FinishedAt:    run.FinishedAt,
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = event.CreatedAt
	}
	if run.StartedAt != nil && run.FinishedAt != nil && run.FinishedAt.After(*run.StartedAt) {
		record.DurationMs = uint64(run.FinishedAt.Sub(*run.StartedAt).Milliseconds()) //nolint:gosec // positive by the After check.
	}
	return record
}
