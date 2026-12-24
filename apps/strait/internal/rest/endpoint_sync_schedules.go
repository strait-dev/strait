package rest

import (
	"cmp"
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
	"strait/internal/workflows"
)

// The schedules that the code declares. The code owns such a schedule whole: a field that the code leaves out has its
// default, and a schedule that left the code is deleted. Only a schedule with the mark of the code
// (domain.CodeSchedulePrefix) is touched, and only one of a job or workflow that the endpoint answers with.

// syncTargetName is a job or workflow by its slug, which is its own only among its kind.
type syncTargetName struct {
	kind domain.ScheduleTargetKind
	slug string
}

// syncTargets holds the ids of the jobs and workflows of a description.
type syncTargets map[syncTargetName]string

func (t syncTargets) add(kind domain.ScheduleTargetKind, slug, id string) {
	t[syncTargetName{kind, slug}] = id
}

// syncedSchedule is one schedule that the sync changes: before is nil for a create, wanted is nil for a delete.
type syncedSchedule struct {
	target         syncTargetName
	before, wanted *domain.Schedule
	// field is where the description has it, and fields are the ones that an update changes.
	field  string
	fields []string
}

// syncSchedules brings the schedules made by code in step with the description and reports whether it changed one. A
// caller who may not make each change is refused, and with the refusal the whole sync is rolled back.
func (a endpointSyncAPI) syncSchedules(ctx context.Context, syncStore EndpointSyncStore, target *syncTarget, described []workflows.DescribedSchedule, out *syncOutcome) (bool, error) {
	existing, err := storedCodeSchedules(ctx, syncStore, target, out.targets)
	if err != nil {
		return false, err
	}
	changes := planSchedules(existing, described, out)
	if len(changes) == 0 {
		return false, nil
	}
	if err := a.requireScheduleChanges(ctx, changes, out.targets); err != nil {
		return false, err
	}
	schedules, err := areaStoreOf[scheduleStore](a.s.store)
	if err != nil {
		return false, err
	}
	// The entries go to the Record together at the end: its lock comes after those of the schedules.
	entries := make([]auditEntry, 0, len(changes))
	for i := range changes {
		entry, err := a.writeSchedule(ctx, schedules, target, &changes[i])
		if err != nil {
			return false, describedRefusal(cmp.Or(changes[i].field, "schedules"), err)
		}
		entries = append(entries, entry)
	}
	if err := appendEntries(ctx, a.s, a.s.store, entries...); err != nil {
		return false, internalError("failed to record the schedules", err)
	}
	return true, nil
}

func storedCodeSchedules(ctx context.Context, syncStore EndpointSyncStore, target *syncTarget, targets syncTargets) ([]domain.Schedule, error) {
	ids := make([]string, 0, len(targets))
	for _, id := range targets {
		ids = append(ids, id)
	}
	existing, err := syncStore.ListCodeSchedules(ctx, target.scope, ids)
	if err != nil {
		return nil, internalError("failed to list the schedules made by code", err)
	}
	return existing, nil
}

// planSchedules compares the stored schedules with those of the description, fills the answer of the sync and returns
// what to write: the stored ones in the order of their ids, which is the order of their locks, and then the new ones.
func planSchedules(existing []domain.Schedule, described []workflows.DescribedSchedule, out *syncOutcome) []syncedSchedule {
	type name struct{ targetID, name string }
	names := make(map[string]syncTargetName, len(out.targets))
	for target, id := range out.targets {
		names[id] = target
	}
	answer := func(target syncTargetName, name, status string, fields []string) {
		out.response.Schedules = append(out.response.Schedules, SyncedSchedule{
			Name: name, TargetKind: string(target.kind), TargetSlug: target.slug, Status: status, ChangedFields: fields,
		})
	}
	stored := make(map[name]int, len(existing))
	for i := range existing {
		stored[name{existing[i].TargetID, existing[i].Name}] = i
	}
	changed, kept := make([]*syncedSchedule, len(existing)), make([]bool, len(existing))
	var created []syncedSchedule
	for i := range described {
		d := &described[i]
		target := syncTargetName{d.Schedule.TargetKind, d.TargetSlug}
		wanted := d.Schedule
		wanted.TargetID = out.targets[target]
		change := syncedSchedule{target: target, wanted: &wanted, field: d.Field}
		at, known := stored[name{wanted.TargetID, wanted.Name}]
		if !known {
			answer(target, wanted.Name, syncCreated, nil)
			created = append(created, change)
			continue
		}
		kept[at] = true
		change.before = &existing[at]
		change.fields = changedScheduleFields(change.before, wholeSchedule(&wanted))
		status := syncUnchanged
		if len(change.fields) > 0 {
			status, changed[at] = syncUpdated, &change
		}
		answer(target, wanted.Name, status, change.fields)
	}
	var changes []syncedSchedule
	for i := range existing {
		if !kept[i] {
			target := names[existing[i].TargetID]
			answer(target, existing[i].Name, syncDeleted, nil)
			changes = append(changes, syncedSchedule{target: target, before: &existing[i]})
		} else if changed[i] != nil {
			changes = append(changes, *changed[i])
		}
	}
	return append(changes, created...)
}

// wholeSchedule is the change that sets every field the code owns.
func wholeSchedule(wanted *domain.Schedule) domain.ScheduleChange {
	return domain.ScheduleChange{
		Cron: &wanted.Cron, Timezone: &wanted.Timezone, OverlapPolicy: &wanted.OverlapPolicy, Payload: &wanted.Payload,
	}
}

// requireScheduleChanges asks for what the schedule routes ask for: schedules:write, and for each job or workflow the
// permission to start it, because its schedules start it with nobody asked. The refusal names the missing permission.
func (a endpointSyncAPI) requireScheduleChanges(ctx context.Context, changes []syncedSchedule, targets syncTargets) error {
	err := a.s.authorizeContext(ctx, requestPermissions{s: a.s, fresh: true}, domain.PermissionSchedulesWrite, access.Resource{})
	if err != nil {
		return accessError(err)
	}
	asked := make(map[syncTargetName]bool, len(targets))
	for i := range changes {
		target := changes[i].target
		if asked[target] {
			continue
		}
		asked[target] = true
		if err := a.s.requireTrigger(ctx, domain.RunKind(target.kind), targets[target]); err != nil {
			return err
		}
	}
	return nil
}

// writeSchedule writes one change and returns its entry for the Record.
func (a endpointSyncAPI) writeSchedule(ctx context.Context, schedules scheduleStore, target *syncTarget, change *syncedSchedule) (auditEntry, error) {
	entry := auditEntry{resource: resourceSchedule}
	var err error
	switch {
	case change.wanted == nil:
		entry.action, entry.id, entry.details = domain.AuditActionScheduleDeleted, &change.before.ID, scheduleDetails(change.before)
		err = schedules.DeleteSchedule(ctx, target.scope, change.before.ID)
	case change.before == nil:
		if err := a.s.admitCreate(ctx, target.projectID, usage.LimitCronSchedules); err != nil {
			return entry, err
		}
		schedule := *change.wanted
		schedule.CreatedBy = actorFromContext(ctx)
		entry.action, entry.id, entry.details = domain.AuditActionScheduleCreated, &schedule.ID, scheduleDetails(&schedule)
		entry.details[fieldCron] = schedule.Cron
		err = schedules.CreateSchedule(ctx, target.scope, &schedule)
	default:
		entry.action, entry.id, entry.details = domain.AuditActionScheduleUpdated, &change.before.ID, scheduleDetails(change.before)
		entry.details[fieldChangedFields] = change.fields
		_, err = schedules.UpdateSchedule(ctx, target.scope, change.before.ID, wholeSchedule(change.wanted))
	}
	if errors.Is(err, store.ErrScheduleNotFound) || errors.Is(err, store.ErrScheduleNameTaken) {
		return entry, huma.Error409Conflict("a schedule made by code changed during the sync: send the sync again")
	}
	if err != nil {
		return entry, scheduleError(err, "failed to write a schedule")
	}
	return entry, nil
}
