package events

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/crashpoint"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	// exportTimeout is how long after the fence was seen held an insert may still
	// run. The token windows of internal/clickhouse are sized for it.
	exportTimeout = 30 * time.Second
	// maxExportBackoff bounds the wait between passes while the store fails.
	maxExportBackoff = 60 * time.Second
	sinkAnalytics    = "analytics"
	// exportRejected is what the dead table records. The driver's own error can
	// repeat the row.
	exportRejected = "analytics store refused the row"
)

// export copies published results to the analytics store while this node
// leads. It runs apart from publication, so a slow store delays nothing else.
func (r *Relay) export(ctx context.Context) {
	failures := 0
	for sleep(ctx, exportDelay(r.cfg.ExportInterval, failures)) {
		// A pass that panics returns nothing, and counts as failed.
		next := failures + 1
		telemetry.RunRecovered("outbox export", func() { next = r.exportBacklog(ctx, failures) })
		failures = next
	}
}

// exportDelay is the wait before the next pass: the interval, doubled for every
// failure in a row after the first.
func exportDelay(interval time.Duration, failures int) time.Duration {
	delay := interval
	for i := 1; i < failures && delay < maxExportBackoff; i++ {
		delay *= 2
	}
	return min(delay, max(interval, maxExportBackoff))
}

// exportBacklog exports batches until one comes up short, one fails or this node
// does not lead. It takes and returns the number of passes that failed in a row.
func (r *Relay) exportBacklog(ctx context.Context, failures int) int {
	for ctx.Err() == nil {
		fence := r.fence.Load()
		if fence == 0 {
			return 0
		}
		scanned, err := r.exportPass(ctx, fence)
		if err != nil {
			// A replaced relay is not a failing store.
			if ctx.Err() != nil || errors.Is(err, errFenced) {
				return 0
			}
			recordSinkError(ctx, sinkAnalytics)
			r.cfg.Logger.Warn("export outbox events", "error", err, "failures", failures+1)
			return failures + 1
		}
		failures = 0
		if scanned < r.cfg.BatchSize {
			return 0
		}
	}
	return 0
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
	exportRowPipelineRun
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
	step     pipelineStepPayload
}

// exportRow is the analytics row an event calls for: what has to be read before
// it can be built, and the values it builds from. It holds values instead of a
// closure so a batch allocates no closure per event.
type exportRow struct {
	kind  exportRowKind
	event *batchEvent
	// waitID is an event wait to read.
	waitID string
	// stepRunID is a step run to read.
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
	case exportRowPipelineRun:
		return pipelineRunRecord(r.event.event, *r.event.pipeline), true
	case exportRowWait:
		wait, ok := read.wait(r.event.event.ProjectID, r.waitID)
		if !ok {
			return nil, false
		}
		return waitRecord(r.event.event.EnvironmentID, r.waitID, wait), true
	case exportRowApproval:
		return approvalRecord(r.event.event, r.extra.approval), true
	case exportRowClosedWait:
		wait, ok := read.wait(r.event.event.ProjectID, r.waitID)
		if !ok {
			return nil, false
		}
		return closedWaitRecord(r.event.event, r.extra.closed, wait)
	case exportRowStep:
		return stepRecord(r.event.event, r.extra.step, read.steps[r.extra.step.StepRunID]), true
	default:
		return nil, false
	}
}

// exportReads is what a batch read for its rows.
type exportReads struct {
	details map[string]store.OutboxRunDetail
	waits   map[string]store.OutboxEventWait
	steps   map[string]store.OutboxStepRun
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
	case e.pipeline != nil && e.pipeline.ended():
		return exportRow{kind: exportRowPipelineRun, event: e}, true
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
		return exportRow{kind: exportRowStep, event: e, stepRunID: step.StepRunID, extra: &exportRowExtra{step: step}}, true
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

// exportWork is an open batch and what a pass does with it.
type exportWork struct {
	batch store.ExportBatch
	// readAt is when the fence was last seen held, taken before the read. The rows
	// must be on their way within exportTimeout of it.
	readAt  time.Time
	scanned int
	rows    []pendingExport
	// done are the events with nothing more to wait for once the rows are in.
	done []string
	// left are the events whose timelines are still to be copied.
	left []string
}

// runTimeline is a finished run whose timeline goes with its events.
type runTimeline struct {
	event    store.OutboxEvent
	jobID    string
	eventIDs []string
}

// exportPass exports one set of events: their rows, then the timelines of their
// finished runs a page at a time. It returns how many events the set had.
func (r *Relay) exportPass(ctx context.Context, fence int64) (int, error) {
	scanned := 0
	for {
		work, err := r.writeDown(ctx, fence)
		if err != nil {
			return 0, fmt.Errorf("write down an export batch: %w", err)
		}
		if work.batch.ID == "" {
			return scanned, nil
		}
		crashpoint.Hit(crashpoint.ExportAfterWriteDown)
		scanned = max(scanned, work.scanned)

		refused, err := r.send(ctx, fence, work)
		if err != nil {
			return 0, err
		}
		if err := r.closeBatch(ctx, fence, work, refused); err != nil {
			return 0, fmt.Errorf("mark events exported: %w", err)
		}
		if work.batch.Kind == store.ExportBatchTimeline {
			recordTimelineRows(ctx, len(work.batch.RowIDs))
		}
		if len(work.left) == 0 {
			return scanned, nil
		}
	}
}

// fenced runs fn in a transaction that sees every project and holds the fence, so
// a replaced relay gets errFenced and does nothing.
func (r *Relay) fenced(ctx context.Context, fence int64, fn func(tx Store) error) error {
	return r.cfg.Store.InTx(ctx, func(tx Store) error {
		if err := tx.EnterPlatformScope(ctx); err != nil {
			return err
		}
		if err := holdFence(ctx, tx, fence); err != nil {
			return err
		}
		return fn(tx)
	})
}

// writeDown returns the open batch, or cuts the next one and stores it before
// anything of it is sent. Whoever finds a batch open sends the same rows under the
// same id, so the analytics store drops what it already has. The work has no batch
// when there is nothing to export. specs/timeline-export models the order.
func (r *Relay) writeDown(ctx context.Context, fence int64) (exportWork, error) {
	var work exportWork
	readAt := time.Now()
	err := r.fenced(ctx, fence, func(tx Store) error {
		work = exportWork{readAt: readAt}
		batch, err := tx.ReadExportBatch(ctx, relayScope)
		if err != nil {
			return err
		}
		work.batch = batch
		if batch.ID == "" && len(batch.EventIDs) == 0 {
			return work.cutEvents(ctx, tx, r.cfg.BatchSize)
		}
		events, err := tx.ListExportBatchEvents(ctx, relayScope, batch.EventIDs)
		if err != nil {
			return err
		}
		for i := range events {
			// An older binary would build no row for it and mark it. The batch
			// waits for a relay that can read it.
			if events[i].Version > maxEventVersion {
				return fmt.Errorf("event %s of the open batch has version %d, and this binary reads up to %d",
					events[i].ID, events[i].Version, maxEventVersion)
			}
		}
		if batch.Kind == store.ExportBatchEvents {
			return work.addEvents(ctx, tx, events)
		}
		return work.addTimelines(ctx, tx, events, r.cfg.TimelinePageSize)
	})
	return work, err
}

// cutEvents makes a batch of the oldest events that are not exported.
func (work *exportWork) cutEvents(ctx context.Context, tx Store, limit int) error {
	events, err := tx.ListUnexportedOutboxEvents(ctx, relayScope, maxEventVersion, limit)
	if err != nil || len(events) == 0 {
		return err
	}
	if err := work.addEvents(ctx, tx, events); err != nil {
		return err
	}
	ids := make([]string, len(events))
	for i := range events {
		ids[i] = events[i].ID
	}
	work.batch, err = tx.OpenExportBatch(ctx, relayScope, store.ExportBatch{Kind: store.ExportBatchEvents, EventIDs: ids})
	return err
}

// addEvents builds the analytics row of every event that has one, with one read
// each of what the run, step and event wait events do not carry, and notes the
// events whose timelines follow.
func (work *exportWork) addEvents(ctx context.Context, tx Store, events []store.OutboxEvent) error {
	work.scanned = len(events)
	rows, ids := decodeExportRows(events)
	read, err := readExportRows(ctx, tx, ids.runs, ids.waits, ids.stepRuns)
	if err != nil {
		return err
	}

	for i := range events {
		event, row := events[i], rows[i]
		if row.kind != exportRowNone {
			if record, ok := row.record(read); ok {
				work.rows = append(work.rows, pendingExport{event: event, rows: []any{record}})
			}
		}
		// Without a detail the run is gone, or is not this project's: its
		// timeline is not read. With one, the event is done once the timeline
		// is in.
		if row.kind == exportRowFinishedRun && runDetail(read.details, event.ProjectID, row.event.run.RunID).ProjectID != "" {
			work.left = append(work.left, event.ID)
			continue
		}
		work.done = append(work.done, event.ID)
	}
	return nil
}

// addTimelines adds the page of the open batch, or cuts the page that follows the
// last one. addEvents left only events whose run is in the event's project.
func (work *exportWork) addTimelines(ctx context.Context, tx Store, events []store.OutboxEvent, limit int) error {
	timelines, runIDs := timelinesOf(events)
	var (
		page []store.OutboxRunEvent
		err  error
	)
	if work.batch.ID != "" {
		page, err = tx.ListExportBatchRunEvents(ctx, relayScope, work.batch.RowIDs)
	} else {
		page, err = tx.ListOutboxRunEvents(ctx, relayScope, runIDs, work.batch.Cursor, limit)
	}
	if err != nil {
		return err
	}

	if work.batch.ID == "" {
		next := store.ExportBatch{
			Kind:     store.ExportBatchTimeline,
			EventIDs: work.batch.EventIDs,
			Last:     len(page) < limit,
		}
		for i := range page {
			next.RowIDs = append(next.RowIDs, page[i].ID)
		}
		if len(page) > 0 {
			next.Cursor = page[len(page)-1]
		}
		if work.batch, err = tx.OpenExportBatch(ctx, relayScope, next); err != nil {
			return err
		}
	}

	work.rows = timelineRows(timelines, page)
	// A short page ends every timeline. A full one ends those of the runs ordered
	// before its last row.
	for _, runID := range runIDs {
		ids := timelines[runID].eventIDs //nolint:nilaway // timelines holds every id in runIDs
		if work.batch.Last || runID < work.batch.Cursor.RunID {
			work.done = append(work.done, ids...)
		} else {
			work.left = append(work.left, ids...)
		}
	}
	return nil
}

// timelinesOf returns the finished runs of the events, and their ids in the order
// their timelines are read: the order of the canonical text is the order of the
// uuid column.
func timelinesOf(events []store.OutboxEvent) (timelines map[string]*runTimeline, runIDs []string) {
	timelines = make(map[string]*runTimeline, len(events))
	runIDs = make([]string, 0, len(events))
	for i := range events {
		run := decodeEvent(events[i]).run
		if run == nil {
			continue
		}
		timeline := timelines[run.RunID]
		if timeline == nil {
			timeline = &runTimeline{jobID: run.JobID}
			timelines[run.RunID] = timeline
			runIDs = append(runIDs, run.RunID)
		}
		timeline.event = events[i]
		timeline.eventIDs = append(timeline.eventIDs, events[i].ID)
	}
	slices.Sort(runIDs)
	return timelines, runIDs
}

// closeBatch marks the events that are done and ends the batch in one
// transaction, so the next one starts where this one ended or not at all.
func (r *Relay) closeBatch(ctx context.Context, fence int64, work exportWork, refused []store.OutboxEvent) error {
	return r.fenced(ctx, fence, func(tx Store) error {
		for i := range refused {
			scope, err := store.NewProjectScope(refused[i].ProjectID)
			if err != nil {
				return fmt.Errorf("scope refused event: %w", err)
			}
			if err := tx.RecordDeadExport(ctx, scope, refused[i], exportRejected); err != nil {
				return err
			}
		}
		if len(work.done) > 0 {
			if err := tx.MarkOutboxExported(ctx, relayScope, work.done); err != nil {
				return err
			}
		}
		return tx.CloseExportBatch(ctx, relayScope, work.batch.ID, work.left)
	})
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
		if read.steps, err = tx.ListOutboxStepRuns(ctx, relayScope, slices.Compact(stepRunIDs)); err != nil {
			return read, err
		}
	}
	return read, nil
}

// timelineRows turns a page into the rows of each run, in the run's project. A row
// is left out when its run's event is gone, which a deleted project leaves behind.
func timelineRows(timelines map[string]*runTimeline, page []store.OutboxRunEvent) []pendingExport {
	var (
		pending []pendingExport
		last    string
	)
	for i := range page {
		event := &page[i]
		timeline := timelines[event.RunID]
		if timeline == nil {
			continue
		}
		if len(pending) == 0 || last != event.RunID {
			pending = append(pending, pendingExport{event: timeline.event})
			last = event.RunID
		}
		current := &pending[len(pending)-1]
		current.rows = append(current.rows, clickhouse.RunEventRecord{
			EventID:       event.ID,
			RunID:         event.RunID,
			ProjectID:     timeline.event.ProjectID,
			EnvironmentID: timeline.event.EnvironmentID,
			JobID:         timeline.jobID,
			EventType:     event.Type,
			Level:         event.Level,
			Message:       event.Message,
			Metadata:      "{}",
			CreatedAt:     event.CreatedAt,
		})
	}
	return pending
}

// tableExport is the rows of a batch that go to one table.
type tableExport struct {
	table  string
	events []pendingExport
}

// byTable groups the rows, in the order the tables first come up.
func byTable(pending []pendingExport) []tableExport {
	groups := make([]tableExport, 0, 1)
	for i := range pending {
		table := clickhouse.TableOf(pending[i].rows[0])
		at := slices.IndexFunc(groups, func(g tableExport) bool { return g.table == table })
		if at < 0 {
			groups = append(groups, tableExport{table: table, events: []pendingExport{pending[i]}})
			continue
		}
		groups[at].events = append(groups[at].events, pending[i])
	}
	return groups
}

// send writes the rows of the batch, one insert for each table, and returns the
// events whose rows the store refuses. An error means nothing may be marked: the
// same batch is sent again.
func (r *Relay) send(ctx context.Context, fence int64, work exportWork) ([]store.OutboxEvent, error) {
	var refused []store.OutboxEvent
	for _, group := range byTable(work.rows) {
		dead, err := r.sendTable(ctx, fence, work, group)
		if err != nil {
			return nil, err
		}
		refused = append(refused, dead...)
	}
	// A store that refuses every one of several events is failing, not judging them.
	if len(refused) > 1 && len(refused) == len(work.rows) {
		return nil, fmt.Errorf("insert analytics rows: %w: all %d events", clickhouse.ErrRefused, len(refused))
	}
	return refused, nil
}

// sendTable writes one table's rows together. Only when the store refuses them
// does it write them apart: after any other error the rows can be in already, and
// apart they would land a second time.
func (r *Relay) sendTable(ctx context.Context, fence int64, work exportWork, group tableExport) ([]store.OutboxEvent, error) {
	if !slices.Contains(work.batch.SplitTables, group.table) {
		var rows []any
		for i := range group.events {
			rows = append(rows, group.events[i].rows...)
		}
		err := r.insert(ctx, work, work.batch.ID, rows)
		if err == nil {
			return nil, nil
		}
		if !errors.Is(err, clickhouse.ErrRefused) {
			return nil, fmt.Errorf("insert analytics rows: %w", err)
		}
		if len(group.events) == 1 {
			return []store.OutboxEvent{group.events[0].event}, nil
		}
		// Stored first: a retry must not send the rows whole once some are in apart,
		// even when the store would take them by then.
		if err := r.fenced(ctx, fence, func(tx Store) error {
			return tx.SplitExportBatch(ctx, relayScope, work.batch.ID, group.table)
		}); err != nil {
			return nil, fmt.Errorf("split export batch: %w", err)
		}
	}

	return r.sendApart(ctx, fence, work, group.events)
}

// sendApart writes the rows event by event and returns the events whose rows the
// store refuses.
func (r *Relay) sendApart(ctx context.Context, fence int64, work exportWork, pending []pendingExport) ([]store.OutboxEvent, error) {
	var refused []store.OutboxEvent
	for i := range pending {
		// Every insert gets the whole deadline, so a slow store gets through a large
		// batch, and the fence is seen held again for each.
		work.readAt = time.Now()
		if err := r.fenced(ctx, fence, func(Store) error { return nil }); err != nil {
			return nil, fmt.Errorf("insert analytics row: %w", err)
		}
		err := r.insert(ctx, work, work.batch.ID+":"+pending[i].event.ID, pending[i].rows)
		if errors.Is(err, clickhouse.ErrRefused) {
			refused = append(refused, pending[i].event)
		} else if err != nil {
			return nil, fmt.Errorf("insert analytics row: %w", err)
		}
	}
	return refused, nil
}

// insert writes rows under the token, unless too long has passed since the fence
// was seen held. A replaced relay can still be here with a batch its successor
// sent, and the store remembers a token for a bounded number of later inserts.
func (r *Relay) insert(ctx context.Context, work exportWork, token string, rows []any) error {
	if late := lateness(work.readAt, time.Now()); late >= exportTimeout {
		return fmt.Errorf("the batch was read %s ago", late)
	}
	ctx, cancel := context.WithDeadline(ctx, work.readAt.Add(exportTimeout))
	defer cancel()
	if err := r.cfg.Analytics.Insert(ctx, clickhouse.Batch{Token: token, InsertedAt: work.batch.OpenedAt}, rows); err != nil {
		return err
	}
	crashpoint.Hit(crashpoint.ExportAfterInsert)
	return nil
}

// lateness is the time from read to now by the clock that moved further: the
// monotonic one can stand still while the machine sleeps, and the other can be set
// back.
func lateness(read, now time.Time) time.Duration {
	return max(now.Sub(read), now.Round(0).Sub(read.Round(0)))
}

// analyticsRecord is the analytics row of a finished run, in the event's project.
func analyticsRecord(event store.OutboxEvent, run runPayload, detail store.OutboxRunDetail) clickhouse.RunAnalyticsRecord {
	record := clickhouse.RunAnalyticsRecord{
		RunID:         run.RunID,
		JobID:         run.JobID,
		ProjectID:     event.ProjectID,
		EnvironmentID: event.EnvironmentID,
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
