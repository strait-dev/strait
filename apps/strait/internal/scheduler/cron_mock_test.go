package scheduler

import (
	"context"
	"slices"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// mockSchedule is one row of the fake schedules table.
type mockSchedule struct {
	next     time.Time
	pending  *time.Time
	attempts int
	// definition is what the arm triggers watch: a change to it re-arms.
	definition string
}

// setClock sets the database clock of the fake.
func (m *mockCronStore) setClock(now func() time.Time) {
	m.scheduleMu.Lock()
	defer m.scheduleMu.Unlock()
	m.nowFn = now
}

func (m *mockCronStore) clockLocked() time.Time {
	if m.nowFn != nil {
		return m.nowFn()
	}
	return time.Now()
}

// TakeDueSchedules arms the rows from the listed definitions, as the migration
// backfill and the triggers do, and returns the due ones.
func (m *mockCronStore) TakeDueSchedules(ctx context.Context, _ store.SystemScope, limit int) (store.DueSchedules, error) {
	due, err := m.takeDue(ctx, nil)
	if len(due.Schedules) > limit {
		due.Schedules = due.Schedules[:limit]
	}
	return due, err
}

// TakeSchedules implements CronStore.
func (m *mockCronStore) TakeSchedules(ctx context.Context, _ store.SystemScope, keys []store.ScheduleKey) (store.DueSchedules, error) {
	return m.takeDue(ctx, keys)
}

func (m *mockCronStore) takeDue(ctx context.Context, keys []store.ScheduleKey) (store.DueSchedules, error) {
	jobs, err := m.ListCronJobs(ctx, cronLeaderScope)
	if err != nil {
		return store.DueSchedules{}, err
	}
	workflows, err := m.ListCronWorkflows(ctx)
	if err != nil {
		return store.DueSchedules{}, err
	}

	m.scheduleMu.Lock()
	defer m.scheduleMu.Unlock()
	now := m.clockLocked()
	if m.schedules == nil {
		m.schedules = make(map[store.ScheduleKey]*mockSchedule)
	}

	var listed []store.Schedule
	for i := range jobs {
		job := jobs[i]
		job.Enabled = true
		listed = append(listed, m.armLocked(
			store.ScheduleKey{Kind: store.ScheduleKindJob, TargetID: job.ID}, job.ProjectID,
			job.Cron+"|"+job.Timezone+"|"+job.UpdatedAt.String(), job.UpdatedAt, now, &job, nil))
	}
	for i := range workflows {
		workflow := workflows[i]
		workflow.Enabled = true
		listed = append(listed, m.armLocked(
			store.ScheduleKey{Kind: store.ScheduleKindWorkflow, TargetID: workflow.ID}, workflow.ProjectID,
			workflow.Cron+"|"+workflow.CronTimezone+"|"+workflow.UpdatedAt.String(), workflow.UpdatedAt, now, nil, &workflow))
	}
	for key := range m.schedules {
		if !slices.ContainsFunc(listed, func(s store.Schedule) bool { return s.Key == key }) {
			delete(m.schedules, key)
		}
	}

	due := store.DueSchedules{Now: now}
	for _, s := range listed {
		if s.NextFireAt.After(now) || (keys != nil && !slices.Contains(keys, s.Key)) {
			continue
		}
		due.Schedules = append(due.Schedules, s)
	}
	return due, nil
}

func (m *mockCronStore) armLocked(
	key store.ScheduleKey,
	projectID, definition string,
	updatedAt, now time.Time,
	job *domain.Job,
	workflow *domain.Workflow,
) store.Schedule {
	row, ok := m.schedules[key]
	switch {
	case !ok:
		next := updatedAt
		if next.IsZero() {
			next = now
		}
		row = &mockSchedule{next: next, definition: definition}
		m.schedules[key] = row
	case row.definition != definition:
		*row = mockSchedule{next: now, definition: definition}
	}
	return store.Schedule{
		Key: key, ProjectID: projectID, NextFireAt: row.next, PendingSince: row.pending,
		Attempts: row.attempts, Job: job, Workflow: workflow,
	}
}

// MoveSchedules implements CronStore.
func (m *mockCronStore) MoveSchedules(_ context.Context, moves []store.ScheduleMove) error {
	m.scheduleMu.Lock()
	defer m.scheduleMu.Unlock()
	for _, move := range moves {
		row, ok := m.schedules[move.Key]
		if !ok || !row.next.Equal(move.Seen) {
			continue
		}
		row.next, row.pending, row.attempts = move.Next, move.PendingSince, move.Attempts
	}
	return nil
}

// NextScheduleDelay implements CronStore.
func (m *mockCronStore) NextScheduleDelay(context.Context) (time.Duration, bool, error) {
	m.scheduleMu.Lock()
	defer m.scheduleMu.Unlock()
	var earliest time.Time
	for _, row := range m.schedules {
		if earliest.IsZero() || row.next.Before(earliest) {
			earliest = row.next
		}
	}
	if earliest.IsZero() {
		return 0, false, nil
	}
	return earliest.Sub(m.clockLocked()), true, nil
}

// schedule returns the row of a job schedule.
func (m *mockCronStore) schedule(jobID string) (mockSchedule, bool) {
	m.scheduleMu.Lock()
	defer m.scheduleMu.Unlock()
	row, ok := m.schedules[store.ScheduleKey{Kind: store.ScheduleKindJob, TargetID: jobID}]
	if !ok {
		return mockSchedule{}, false
	}
	return *row, true
}

func (m *mockCronStore) snapshotSchedules() map[store.ScheduleKey]mockSchedule {
	m.scheduleMu.Lock()
	defer m.scheduleMu.Unlock()
	rows := make(map[store.ScheduleKey]mockSchedule, len(m.schedules))
	for key, row := range m.schedules {
		rows[key] = *row
	}
	return rows
}

// restoreSchedules puts back the rows a rolled back transaction had changed.
func (m *mockCronStore) restoreSchedules(rows map[store.ScheduleKey]mockSchedule) {
	m.scheduleMu.Lock()
	defer m.scheduleMu.Unlock()
	for key, row := range rows {
		if current, ok := m.schedules[key]; ok {
			*current = row
		}
	}
}
