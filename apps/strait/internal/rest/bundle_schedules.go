package rest

import (
	"context"

	"strait/internal/access"
	"strait/internal/bundle"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// workflowName tells workflows of one slug in two environments apart.
func workflowName(environment, slug string) string { return environment + "/" + slug }

// requireSchedulePermissions refuses, before the first write, a bundle that changes a schedule whose target the caller
// may not start: the runs of the schedule start with nobody asked.
func (s *Server) requireSchedulePermissions(ctx context.Context, diff []bundle.DiffEntry) error {
	for _, permission := range bundle.SchedulePermissions(diff) {
		if err := s.authorizeContext(ctx, requestPermissions{s: s, fresh: true}, permission, access.Resource{}); err != nil {
			return accessError(err)
		}
	}
	return nil
}

func (a *bundleApply) applySchedule(ctx context.Context, entry *bundle.DiffEntry, spec *bundle.ScheduleSpec) error {
	kind, slug := bundle.KindJob, spec.TargetSlug
	switch domain.ScheduleTargetKind(spec.TargetKind) {
	case domain.ScheduleTargetJob:
	case domain.ScheduleTargetPipeline:
		kind = bundle.KindPipeline
	case domain.ScheduleTargetWorkflow:
		kind, slug = bundle.KindWorkflow, workflowName(spec.EnvironmentSlug, spec.TargetSlug)
	}
	target, err := a.idOf(kind, slug)
	if err != nil {
		return err
	}
	if entry.Action == bundle.DiffCreate {
		if err := a.s.admitCreate(ctx, a.scope.ProjectID(), usage.LimitCronSchedules); err != nil {
			return err
		}
	}
	schedule, err := bundle.ApplySchedule[store.TenantScope](ctx, a.s.projectConfigStore(), a.scope, entry, bundle.ScheduleInto{
		ProjectID: a.scope.ProjectID(), TargetID: target, Actor: actorFromContext(ctx), Current: a.current.Schedules,
	})
	if err != nil {
		return internalError("failed to write the schedule", err)
	}
	action := domain.AuditActionScheduleUpdated
	if entry.Action == bundle.DiffCreate {
		action = domain.AuditActionScheduleCreated
	}
	return a.wrote(ctx, entry, schedule.ID, action, map[string]any{
		fieldName: schedule.Name, "target_kind": string(schedule.TargetKind), fieldTargetID: schedule.TargetID, fieldCron: schedule.Cron,
	})
}
