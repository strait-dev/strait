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
	"strait/internal/telemetry"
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
		telemetry.RunRecovered("outbox export", func() { r.exportBacklog(ctx) })
	}
}

// exportBacklog exports batches until one comes up short, one fails or this node
// does not lead.
func (r *Relay) exportBacklog(ctx context.Context) {
	for ctx.Err() == nil {
		fence := r.fence.Load()
		if fence == 0 {
			return
		}
		scanned, err := r.exportPass(ctx, fence)
		if err != nil {
			// A replaced relay is not a failing store.
			if ctx.Err() == nil && !errors.Is(err, errFenced) {
				recordSinkError(ctx, sinkAnalytics)
				r.cfg.Logger.Warn("export outbox events", "error", err)
			}
			return
		}
		if scanned < r.cfg.BatchSize {
			return
		}
	}
}

// ExportPending takes over from any running relay and exports one batch of
// published events. With no analytics store it does nothing. The server exports
// from Run; tests use ExportPending to export at a known point.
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

// exportRowKind says which analytics record an event builds.
type exportRowKind uint8

const (
	exportRowNone exportRowKind = iota
	exportRowFinishedRun
	exportRowWorkflowRun
	exportRowWait
	exportRowApproval
	exportRowClosedWait
	exportRowStep
)

// exportRowExtra holds the decoded payload of the row kinds that need one. It
// is allocated only for those kinds, so a batch of run events carries none.
type exportRowExtra struct {
	approval approvalPayload
	closed   closedWaitPayload
	step     workflowStepPayload
}

// exportRow is the analytics row an event calls for: what has to be read before
// it can be built, and the values it builds from. It holds values instead of a
// closure so a batch allocates no closure per event.
type exportRow struct {
	kind  exportRowKind
	event *batchEvent
	// waitID is an event wait to read.
	waitID string
	// stepRunID is a step run whose error is read.
	stepRunID string
	// extra holds the decoded payload of an approval, closed wait or step row.
	extra *exportRowExtra
}

// record builds the row from what was read, and reports false when that leaves
// nothing to write.
func (r exportRow) record(read exportReads) (any, bool) {
	switch r.kind {
	case exportRowFinishedRun:
		return analyticsRecord(r.event.event, *r.event.run, runDetail(read.details, r.event.event.ProjectID, r.event.run.RunID)), true
	case exportRowWorkflowRun:
		return workflowRunRecord(r.event.event, *r.event.workflow), true
	case exportRowWait:
		wait, ok := read.wait(r.event.event.ProjectID, r.waitID)
		if !ok {
			return nil, false
		}
		return waitRecord(r.waitID, wait), true
	case exportRowApproval:
		return approvalRecord(r.event.event, r.extra.approval), true
	case exportRowClosedWait:
		wait, ok := read.wait(r.event.event.ProjectID, r.waitID)
		if !ok {
			return nil, false
		}
		return closedWaitRecord(r.event.event, r.extra.closed, wait)
	case exportRowStep:
		return stepRecord(r.event.event, r.extra.step, read.stepErrors[r.extra.step.StepRunID]), true
	default:
		return nil, false
	}
}

// exportReads is what a batch read for its rows.
type exportReads struct {
	details    map[string]store.OutboxRunDetail
	waits      map[string]store.OutboxEventWait
	stepErrors map[string]store.OutboxStepError
}

// wait returns the event wait that was read, when it is in the project. The id
// comes out of the event, so the wait is not trusted to be.
func (read exportReads) wait(projectID, id string) (store.OutboxEventWait, bool) {
	wait, ok := read.waits[id]
	return wait, ok && wait.ProjectID == projectID
}

// exportRow returns the row of the event, if it has one. It is the one definition
// of what is exported: the publishing pass marks an event without a row exported,
// and the export builds the row of every other. A row can still come to nothing
// once the export has read what it needs, so those events are left to it.
func (e *batchEvent) exportRow() (exportRow, bool) {
	switch {
	case e.finished():
		return exportRow{kind: exportRowFinishedRun, event: e}, true
	case e.workflow != nil && e.workflow.firstOutcome():
		return exportRow{kind: exportRowWorkflowRun, event: e}, true
	case e.waitID != "":
		return exportRow{kind: exportRowWait, event: e, waitID: e.waitID}, true
	}
	if approval, ok := decodeApproval(e.event); ok {
		return exportRow{kind: exportRowApproval, event: e, extra: &exportRowExtra{approval: approval}}, true
	}
	if closed, ok := decodeClosedWait(e.event); ok {
		return exportRow{kind: exportRowClosedWait, event: e, waitID: closed.TriggerID, extra: &exportRowExtra{closed: closed}}, true
	}
	if step, ok := decodeRanStep(e.event); ok {
		row := exportRow{kind: exportRowStep, event: e, extra: &exportRowExtra{step: step}}
		if step.State != domain.StepCompleted {
			row.stepRunID = step.StepRunID
		}
		return row, true
	}
	return exportRow{}, false
}

// exportsNothing reports whether the event has no analytics row.
func (e *batchEvent) exportsNothing() bool {
	_, ok := e.exportRow()
	return !ok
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
		if err := tx.EnterPlatformScope(ctx); err != nil {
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
	batch.scanned = len(events)
	rows, ids := decodeExportRows(events)
	read, err := readExportRows(ctx, tx, ids.runs, ids.waits, ids.stepRuns)
	if err != nil {
		return err
	}

	for i := range events {
		event, row := events[i], rows[i]
		if row.kind != exportRowNone {
			if record, ok := row.record(read); ok {
				batch.insert(event, record)
			}
		}
		// Without a detail the run is gone, or is not this project's: its
		// timeline is not read. With one, the event is done once the timeline
		// is in.
		if row.kind == exportRowFinishedRun && runDetail(read.details, event.ProjectID, row.event.run.RunID).ProjectID != "" {
			batch.addTimeline(event, row.event.run.RunID, row.event.run.JobID)
			continue
		}
		batch.done = append(batch.done, event.ID)
	}
	// The order of the canonical text is the order of the uuid column.
	slices.Sort(batch.runIDs)
	return nil
}

// exportIDs are what the rows of a batch still have to read.
type exportIDs struct {
	runs, waits, stepRuns []string
}

// decodeExportRows gives each event its row, at the event's index, and the ids
// those rows read. An event without a row keeps the zero one.
func decodeExportRows(events []store.OutboxEvent) ([]exportRow, exportIDs) {
	rows := make([]exportRow, len(events))
	var ids exportIDs
	for i := range events {
		row, ok := decodeEvent(events[i]).exportRow()
		if !ok {
			continue
		}
		rows[i] = row
		if row.kind == exportRowFinishedRun {
			ids.runs = append(ids.runs, row.event.run.RunID)
		} else if row.waitID != "" {
			ids.waits = append(ids.waits, row.waitID)
		}
		if row.stepRunID != "" {
			ids.stepRuns = append(ids.stepRuns, row.stepRunID)
		}
	}
	return rows, ids
}

func readExportRows(ctx context.Context, tx Store, runIDs, waitIDs, stepRunIDs []string) (exportReads, error) {
	var (
		read exportReads
		err  error
	)
	slices.Sort(runIDs)
	if read.details, err = tx.ListOutboxRunDetails(ctx, relayScope, slices.Compact(runIDs), nil, true); err != nil {
		return read, err
	}
	if read.waits, err = listWaits(ctx, tx, waitIDs); err != nil {
		return read, err
	}
	if len(stepRunIDs) > 0 {
		slices.Sort(stepRunIDs)
		if read.stepErrors, err = tx.ListOutboxStepErrors(ctx, relayScope, slices.Compact(stepRunIDs)); err != nil {
			return read, err
		}
	}
	return read, nil
}

func (batch *exportBatch) insert(event store.OutboxEvent, record any) {
	batch.rows = append(batch.rows, pendingExport{event: event, rows: []any{record}})
}

func (batch *exportBatch) addTimeline(event store.OutboxEvent, runID, jobID string) {
	timeline := batch.timelines[runID]
	if timeline == nil {
		timeline = &runTimeline{jobID: jobID}
		batch.timelines[runID] = timeline
		batch.runIDs = append(batch.runIDs, runID)
	}
	timeline.event = event
	timeline.eventIDs = append(timeline.eventIDs, event.ID)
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
			var (
				dead []store.OutboxEvent
				err  error
			)
			page, dead, err = r.copyTimelinePage(ctx, fence, batch.timelines, runIDs, after)
			if err != nil {
				return err
			}
			refused = append(refused, dead...)
		}

		// A short page ends every timeline. A full one ends those of the runs
		// ordered before its last row.
		last := len(page) < r.cfg.TimelinePageSize
		complete := len(runIDs)
		if !last {
			after = page[len(page)-1] //nolint:nilaway // a full page is never empty
			complete, _ = slices.BinarySearch(runIDs, after.RunID)
		}
		for _, runID := range runIDs[:complete] {
			done = append(done, batch.timelines[runID].eventIDs...) //nolint:nilaway // timelines holds every run id of the batch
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

// copyTimelinePage reads the page of the runs' timelines that follows after and
// inserts it. It returns the page and the events whose rows were refused.
func (r *Relay) copyTimelinePage(
	ctx context.Context, fence int64, timelines map[string]*runTimeline, runIDs []string, after store.OutboxRunEvent,
) ([]store.OutboxRunEvent, []store.OutboxEvent, error) {
	var page []store.OutboxRunEvent
	err := r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.EnterPlatformScope(ctx); err != nil {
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
		return nil, nil, fmt.Errorf("read timelines to export: %w", err)
	}
	dead, err := r.insertAnalytics(ctx, timelineRows(timelines, page))
	if err != nil {
		return nil, nil, err
	}
	recordTimelineRows(ctx, len(page))
	return page, dead, nil
}

// timelineRows turns a page into the rows of each run, in the run's project.
func timelineRows(timelines map[string]*runTimeline, page []store.OutboxRunEvent) []pendingExport {
	var pending []pendingExport
	for i, event := range page {
		timeline := timelines[event.RunID]
		if i == 0 || page[i-1].RunID != event.RunID {
			pending = append(pending, pendingExport{event: timeline.event}) //nolint:nilaway // page rows belong to batch runs, and pending is appended at i == 0
		}
		current := &pending[len(pending)-1] //nolint:nilaway // page rows belong to batch runs, and pending is appended at i == 0
		current.rows = append(current.rows, clickhouse.RunEventRecord{
			EventID:   event.ID,
			RunID:     event.RunID,
			ProjectID: timeline.event.ProjectID,
			JobID:     timeline.jobID, //nolint:nilaway // page rows belong to batch runs, and pending is appended at i == 0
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
		if err := tx.EnterPlatformScope(ctx); err != nil {
			return err
		}
		if err := holdFence(ctx, tx, fence); err != nil {
			return err
		}
		for i := range refused {
			scope, err := store.NewProjectScope(refused[i].ProjectID)
			if err != nil {
				return fmt.Errorf("scope refused event: %w", err)
			}
			if err := tx.RecordDeadExport(ctx, scope, refused[i], exportRejected); err != nil {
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
	for i := range pending {
		records = append(records, pending[i].rows...)
	}
	batchErr := r.cfg.Analytics.Insert(ctx, records)
	if batchErr == nil {
		return nil, nil
	}
	if !r.cfg.Analytics.Healthy(ctx) {
		return nil, fmt.Errorf("insert analytics rows: %w", batchErr)
	}

	var refused []store.OutboxEvent
	for i := range pending {
		if err := r.cfg.Analytics.Insert(ctx, pending[i].rows); err != nil {
			if !r.cfg.Analytics.Healthy(ctx) {
				return nil, fmt.Errorf("insert analytics row: %w", err)
			}
			refused = append(refused, pending[i].event)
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
