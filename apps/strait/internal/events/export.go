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

// exportsNothing reports whether the export would write no analytics row for the
// event and only mark it. It is true only for an event that no row can come from:
// whether a wait or a run that has a row is still there is read at export time, so
// those events are left to the export. The cases mirror exportBatch.add, and
// TestRelayMarksRowlessEventsExportedWhenPublished holds the two together.
func (e *batchEvent) exportsNothing() bool {
	if e.finished() || e.waitID != "" {
		return false
	}
	if e.workflow != nil && e.workflow.firstOutcome() {
		return false
	}
	if _, ok := decodeApproval(e.event); ok {
		return false
	}
	if _, ok := decodeClosedWait(e.event); ok {
		return false
	}
	_, ranStep := decodeRanStep(e.event)
	return !ranStep
}

// pendingExport is the rows of one event that the store takes or refuses
// together.
type pendingExport struct {
	event store.OutboxEvent
	rows  []any
}

// exportBatch is what one pass read: the run rows to insert, the events with
// nothing more to wait for, and the finished runs whose timelines are still to
// be copied.
type exportBatch struct {
	scanned int
	rows    []pendingExport
	done    []string
	// runIDs are the runs of timelines, in the order their rows are read.
	runIDs    []string
	timelines map[string]*runTimeline
}

// runTimeline is a finished run whose timeline goes with its events.
type runTimeline struct {
	event    store.OutboxEvent
	jobID    string
	eventIDs []string
}

// exportPass reads a batch, inserts its run rows, copies the timelines of its
// finished runs, and marks it. The fence is held while reading, so a replaced
// relay inserts nothing, and again while marking, so one replaced during an
// insert marks nothing and its successor exports what was left.
func (r *Relay) exportPass(ctx context.Context, fence int64) (int, error) {
	batch, err := r.readExportBatch(ctx, fence)
	if err != nil {
		return 0, fmt.Errorf("read events to export: %w", err)
	}
	if batch.scanned == 0 {
		return 0, nil
	}
	refused, err := r.insertAnalytics(ctx, batch.rows)
	if err != nil {
		return 0, err
	}
	if err := r.exportTimelines(ctx, fence, batch, refused); err != nil {
		return 0, err
	}
	return batch.scanned, nil
}

func (r *Relay) readExportBatch(ctx context.Context, fence int64) (exportBatch, error) {
	var batch exportBatch
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		batch = exportBatch{timelines: make(map[string]*runTimeline)}
		if err := tx.ClearProjectContext(ctx); err != nil {
			return err
		}
		if err := holdFence(ctx, tx, fence); err != nil {
			return err
		}
		events, err := tx.ListUnexportedOutboxEvents(ctx, relayScope, r.cfg.BatchSize)
		if err != nil || len(events) == 0 {
			return err
		}
		return batch.add(ctx, tx, events)
	})
	return batch, err
}

// add builds the analytics row of every event that has one, with one read each of
// what the run, step and event wait events do not carry, and notes the timelines
// to copy.
func (batch *exportBatch) add(ctx context.Context, tx Store, events []store.OutboxEvent) error {
	var (
		decoded           = make([]*batchEvent, len(events))
		steps             = map[string]workflowStepPayload{}
		approvals         = map[string]approvalPayload{}
		closedWaits       = map[string]closedWaitPayload{}
		closedWaitIDs     []string
		runIDs, unsettled []string
	)
	batch.scanned = len(events)
	for i, event := range events {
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
	details, err := tx.ListOutboxRunDetails(ctx, relayScope, slices.Compact(runIDs), nil, true)
	if err != nil {
		return err
	}
	waits, err := listWaits(ctx, tx, decoded, closedWaitIDs...)
	if err != nil {
		return err
	}
	var stepErrors map[string]store.OutboxStepError
	if len(unsettled) > 0 {
		slices.Sort(unsettled)
		if stepErrors, err = tx.ListOutboxStepErrors(ctx, relayScope, slices.Compact(unsettled)); err != nil {
			return err
		}
	}

	for _, e := range decoded {
		switch {
		case e.finished():
			detail := runDetail(details, e.event.ProjectID, e.run.RunID)
			batch.insert(e.event, analyticsRecord(e.event, *e.run, detail))
			// Without a detail the run is gone, or is not this project's: its
			// timeline is not read. With one, the event is done once the
			// timeline is in.
			if detail.ProjectID != "" {
				batch.addTimeline(e)
				continue
			}
		case e.workflow != nil && e.workflow.firstOutcome():
			batch.insert(e.event, workflowRunRecord(e.event, *e.workflow))
		case e.waitID != "":
			if wait, ok := waits[e.waitID]; ok && wait.ProjectID == e.event.ProjectID {
				batch.insert(e.event, waitRecord(e.waitID, wait))
			}
		default:
			if approval, ok := approvals[e.event.ID]; ok {
				batch.insert(e.event, approvalRecord(e.event, approval))
			} else if closed, ok := closedWaits[e.event.ID]; ok {
				if wait, found := waits[closed.TriggerID]; found && wait.ProjectID == e.event.ProjectID {
					if row, wanted := closedWaitRecord(e.event, closed, wait); wanted {
						batch.insert(e.event, row)
					}
				}
			} else if step, ok := steps[e.event.ID]; ok {
				batch.insert(e.event, stepRecord(e.event, step, stepErrors[step.StepRunID]))
			}
		}
		batch.done = append(batch.done, e.event.ID)
	}
	// The order of the canonical text is the order of the uuid column.
	slices.Sort(batch.runIDs)
	return nil
}

func (batch *exportBatch) insert(event store.OutboxEvent, record any) {
	batch.rows = append(batch.rows, pendingExport{event: event, rows: []any{record}})
}

func (batch *exportBatch) addTimeline(e *batchEvent) {
	timeline := batch.timelines[e.run.RunID]
	if timeline == nil {
		timeline = &runTimeline{jobID: e.run.JobID}
		batch.timelines[e.run.RunID] = timeline
		batch.runIDs = append(batch.runIDs, e.run.RunID)
	}
	timeline.event = e.event
	timeline.eventIDs = append(timeline.eventIDs, e.event.ID)
}

// exportTimelines copies the timelines a page at a time and marks each run once
// its last row is in, so a pass that is given up keeps what it finished. The
// cursor lives only for this pass: the next one starts each unmarked run from its
// first row. specs/timeline-export models the order.
func (r *Relay) exportTimelines(ctx context.Context, fence int64, batch exportBatch, refused []store.OutboxEvent) error {
	var after store.OutboxRunEvent
	runIDs, done := batch.runIDs, batch.done
	for {
		var page []store.OutboxRunEvent
		if len(runIDs) > 0 {
			err := r.cfg.Store.InTx(ctx, func(tx Store) error {
				if err := tx.ClearProjectContext(ctx); err != nil {
					return err
				}
				if err := holdFence(ctx, tx, fence); err != nil {
					return err
				}
				var err error
				page, err = tx.ListOutboxRunEvents(ctx, relayScope, runIDs, after, r.cfg.TimelinePageSize)
				return err
			})
			if err != nil {
				return fmt.Errorf("read timelines to export: %w", err)
			}
			dead, err := r.insertAnalytics(ctx, timelineRows(batch.timelines, page))
			if err != nil {
				return err
			}
			refused = append(refused, dead...)
			recordTimelineRows(ctx, len(page))
		}

		// A short page ends every timeline. A full one ends those of the runs
		// ordered before its last row.
		last := len(page) < r.cfg.TimelinePageSize
		complete := len(runIDs)
		if !last {
			after = page[len(page)-1]
			complete, _ = slices.BinarySearch(runIDs, after.RunID)
		}
		for _, runID := range runIDs[:complete] {
			done = append(done, batch.timelines[runID].eventIDs...)
		}
		runIDs = runIDs[complete:]

		if err := r.markExported(ctx, fence, done, refused); err != nil {
			return fmt.Errorf("mark events exported: %w", err)
		}
		if last {
			return nil
		}
		done, refused = nil, nil
	}
}

// timelineRows turns a page into the rows of each run, in the run's project.
func timelineRows(timelines map[string]*runTimeline, page []store.OutboxRunEvent) []pendingExport {
	var pending []pendingExport
	for i, event := range page {
		timeline := timelines[event.RunID]
		if i == 0 || page[i-1].RunID != event.RunID {
			pending = append(pending, pendingExport{event: timeline.event})
		}
		current := &pending[len(pending)-1]
		current.rows = append(current.rows, clickhouse.RunEventRecord{
			EventID:   event.ID,
			RunID:     event.RunID,
			ProjectID: timeline.event.ProjectID,
			JobID:     timeline.jobID,
			EventType: event.Type,
			Level:     event.Level,
			Message:   event.Message,
			Metadata:  "{}",
			CreatedAt: event.CreatedAt,
		})
	}
	return pending
}

func (r *Relay) markExported(ctx context.Context, fence int64, ids []string, refused []store.OutboxEvent) error {
	if len(ids) == 0 && len(refused) == 0 {
		return nil
	}
	return r.cfg.Store.InTx(ctx, func(tx Store) error {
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
}

// insertAnalytics writes the rows together, and when the store is up but refuses
// them, event by event to find those it refuses. An error means nothing should be
// marked: they are tried again.
func (r *Relay) insertAnalytics(ctx context.Context, pending []pendingExport) ([]store.OutboxEvent, error) {
	if len(pending) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, exportTimeout)
	defer cancel()

	var records []any
	for _, p := range pending {
		records = append(records, p.rows...)
	}
	batchErr := r.cfg.Analytics.Insert(ctx, records)
	if batchErr == nil {
		return nil, nil
	}
	if !r.cfg.Analytics.Healthy(ctx) {
		return nil, fmt.Errorf("insert analytics rows: %w", batchErr)
	}

	var refused []store.OutboxEvent
	for _, p := range pending {
		if err := r.cfg.Analytics.Insert(ctx, p.rows); err != nil {
			if !r.cfg.Analytics.Healthy(ctx) {
				return nil, fmt.Errorf("insert analytics row: %w", err)
			}
			refused = append(refused, p.event)
		}
	}
	// A store that refuses every one of several events is failing, not judging them.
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
	if run.StartedAt != nil && !detail.CreatedAt.IsZero() && run.StartedAt.After(detail.CreatedAt) {
		record.QueueWaitMs = uint64(run.StartedAt.Sub(detail.CreatedAt).Milliseconds()) //nolint:gosec // positive by the After check.
	}
	record.ComputeCostMicrousd = detail.ComputeCostMicroUSD
	record.CostMicrousd = detail.ReportedCostMicroUSD
	return record
}
