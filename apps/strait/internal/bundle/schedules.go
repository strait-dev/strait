package bundle

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"strait/internal/domain"
)

// ScheduleSpec is a schedule in a bundle. Its target and its name say which one it is, so another name is another
// schedule. Whether a schedule is paused does not travel: an import neither pauses nor resumes.
type ScheduleSpec struct {
	// TargetKind is job, pipeline or workflow.
	TargetKind string `yaml:"target_kind" json:"target_kind"`
	TargetSlug string `yaml:"target_slug" json:"target_slug"`
	// EnvironmentSlug is the environment of a workflow, whose slug is its own only there. No other target has it.
	EnvironmentSlug string `yaml:"environment_slug,omitempty" json:"environment_slug,omitempty"`
	Name            string `yaml:"name" json:"name"`
	Cron            string `yaml:"cron" json:"cron"`
	// Timezone is empty for a schedule that follows the project's.
	Timezone      string    `yaml:"timezone,omitempty" json:"timezone,omitempty"`
	OverlapPolicy string    `yaml:"overlap_policy,omitempty" json:"overlap_policy,omitempty"`
	Payload       JSONValue `yaml:"payload,omitempty" json:"payload,omitempty"`
}

// scheduleName is what makes two schedules the same one.
type scheduleName struct{ kind, environment, target, name string }

func nameOfSchedule(s *ScheduleSpec) scheduleName {
	return scheduleName{s.TargetKind, s.EnvironmentSlug, s.TargetSlug, s.Name}
}

// String names the schedule for a person, such as job/report/nightly.
func (n scheduleName) String() string {
	if n.environment != "" {
		return strings.Join([]string{n.kind, n.environment, n.target, n.name}, "/")
	}
	return strings.Join([]string{n.kind, n.target, n.name}, "/")
}

const (
	fieldTargetSlug = "target_slug"
	fieldPayload    = "payload"
)

func fillSchedule(s *ScheduleSpec) {
	s.OverlapPolicy = cmp.Or(s.OverlapPolicy, string(domain.OverlapPolicyAllow))
}

func normalSchedule(s ScheduleSpec) ScheduleSpec {
	fillSchedule(&s)
	s.Payload = s.Payload.canonical()
	return s
}

// schedule returns the schedule that spec describes for a target, with the defaults of what spec leaves out.
func (s *ScheduleSpec) schedule() domain.Schedule {
	filled := *s
	fillSchedule(&filled)
	return domain.Schedule{
		TargetKind:    domain.ScheduleTargetKind(filled.TargetKind),
		Name:          filled.Name,
		Cron:          filled.Cron,
		Timezone:      filled.Timezone,
		OverlapPolicy: domain.CronOverlapPolicy(filled.OverlapPolicy),
		Payload:       json.RawMessage(bytes.Clone(filled.Payload)),
	}
}

func checkSchedules(problems *problemList, schedules []ScheduleSpec) {
	seen := make(map[scheduleName]string, len(schedules))
	for i := range schedules {
		spec, path := &schedules[i], indexPath(pathSchedules, i)
		described := spec.schedule()
		if err := domain.CheckSchedule(&described); err != nil {
			problems.add(path+"."+scheduleFieldOf(err), 0, err.Error())
		}
		longest := domain.MaxSlugLength
		if described.TargetKind == domain.ScheduleTargetJob {
			longest = domain.MaxJobSlugLength
		}
		if err := domain.CheckSlug(spec.TargetSlug, longest); err != nil {
			problems.add(path+"."+fieldTargetSlug, 0, err.Error())
		}
		if spec.EnvironmentSlug != "" && described.TargetKind != domain.ScheduleTargetWorkflow {
			problems.add(path+"."+fieldEnvironmentSlug, 0, "is only for a workflow: the slug of a job or pipeline is enough")
		}
		name := nameOfSchedule(spec)
		if first, ok := seen[name]; ok {
			problems.add(path+".name", 0, "is the same schedule as "+first)
			continue
		}
		seen[name] = path
	}
}

// scheduleFieldOf names the field that domain.CheckSchedule refused.
func scheduleFieldOf(err error) string {
	if _, ok := errors.AsType[*domain.PayloadTooLargeError](err); ok {
		return fieldPayload
	}
	for _, refused := range []struct {
		err   error
		field string
	}{
		{domain.ErrScheduleTargetKind, "target_kind"},
		{domain.ErrScheduleName, "name"},
		{domain.ErrCronTimezone, "timezone"},
		{domain.ErrScheduleOverlap, "overlap_policy"},
		{domain.ErrSchedulePayloadJSON, fieldPayload},
	} {
		if errors.Is(err, refused.err) {
			return refused.field
		}
	}
	return "cron"
}

// exportSchedules writes the schedules in the order of their ids. Diff keeps that order, and whatever locks several
// schedules has to lock them in it, as the schedule leader does.
func exportSchedules(schedules []domain.Schedule, in *ExportInput, slugs slugIndex) ([]ScheduleSpec, error) {
	workflows := make(map[string]*domain.Workflow, len(in.Workflows))
	for i := range in.Workflows {
		workflows[in.Workflows[i].ID] = &in.Workflows[i]
	}
	ordered := slices.SortedFunc(slices.Values(schedules), func(a, b domain.Schedule) int { return cmp.Compare(a.ID, b.ID) })
	var specs []ScheduleSpec
	for i := range ordered {
		s := &ordered[i]
		spec := ScheduleSpec{
			TargetKind: string(s.TargetKind), Name: s.Name, Cron: s.Cron, Timezone: s.Timezone,
			OverlapPolicy: string(s.OverlapPolicy), Payload: JSONValue(s.Payload),
		}
		switch s.TargetKind {
		case domain.ScheduleTargetJob:
			spec.TargetSlug = slugs.jobs[s.TargetID]
		case domain.ScheduleTargetPipeline:
			spec.TargetSlug = slugs.pipelines[s.TargetID]
		case domain.ScheduleTargetWorkflow:
			workflow := workflows[s.TargetID]
			if workflow == nil {
				break
			}
			if workflow.ArchivedAt != nil {
				// The bundle leaves an archived workflow out, so nothing in it could name the target.
				continue
			}
			spec.TargetSlug = workflow.Slug
			var err error
			if spec.EnvironmentSlug, err = resolve(slugs.environments, workflow.EnvironmentID, KindSchedule, s.Name, fieldEnvironmentSlug); err != nil {
				return nil, err
			}
		}
		if spec.TargetSlug == "" {
			return nil, &MissingReferenceError{Kind: KindSchedule, Slug: s.Name, Field: fieldTargetSlug, ID: s.TargetID}
		}
		specs = append(specs, spec)
	}
	return specs, nil
}

// schedules lists the schedules the project has first, in the order current has them, and then the new ones.
func (d *differ) schedules() {
	if len(d.desired.Schedules) == 0 {
		return
	}
	stored := make(map[scheduleName]int, len(d.current.Schedules))
	for i := range d.current.Schedules {
		stored[nameOfSchedule(&d.current.Schedules[i])] = i
	}
	place := func(i int) int {
		if at, ok := stored[nameOfSchedule(&d.desired.Schedules[i])]; ok {
			return at
		}
		return len(d.current.Schedules) + i
	}
	order := make([]int, len(d.desired.Schedules))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(place(a), place(b)) })

	targets := d.scheduleTargets()
	for _, i := range order {
		spec := normalSchedule(d.desired.Schedules[i])
		name := nameOfSchedule(&spec)
		entry := DiffEntry{ResourceType: KindSchedule, Path: indexPath(pathSchedules, i), Slug: name.String()}
		target := name
		target.name = ""
		if !targets[target] {
			d.problems.add(entry.Path+"."+fieldTargetSlug, 0, "names nothing in the bundle or the project")
		}
		var currentSpec *ScheduleSpec
		if at, ok := stored[name]; ok {
			currentSpec = new(normalSchedule(d.current.Schedules[at]))
		}
		compare(d, entry, &spec, currentSpec, func(s ScheduleSpec) ScheduleSpec { return s })
	}
}

// scheduleTargets holds what a schedule of the bundle can name: scheduleName without a name.
func (d *differ) scheduleTargets() map[scheduleName]bool {
	targets := make(map[scheduleName]bool)
	for _, resources := range []*Resources{d.desired, d.current} {
		for i := range resources.Jobs {
			targets[scheduleName{kind: string(domain.ScheduleTargetJob), target: resources.Jobs[i].Slug}] = true
		}
		for i := range resources.Pipelines {
			targets[scheduleName{kind: string(domain.ScheduleTargetPipeline), target: resources.Pipelines[i].Slug}] = true
		}
		for i := range resources.Workflows {
			w := &resources.Workflows[i]
			targets[scheduleName{kind: string(domain.ScheduleTargetWorkflow), environment: w.EnvironmentSlug, target: w.Slug}] = true
		}
	}
	return targets
}

const permissionSchedulesWrite = "schedules:write"

// SchedulePermissions returns, in alphabetical order and once each, the permissions that the schedule changes of a diff
// need: schedules:write, and the trigger permission of each kind of target, because a schedule starts runs of it. It is
// empty when the diff changes no schedule. The caller needs all of them before the first write.
func SchedulePermissions(entries []DiffEntry) []string {
	var needed []string
	for i := range entries {
		if entries[i].Action == DiffSkip {
			continue
		}
		spec, ok := Desired[ScheduleSpec](&entries[i])
		if !ok {
			continue
		}
		needed = append(needed, permissionSchedulesWrite)
		switch domain.ScheduleTargetKind(spec.TargetKind) {
		case domain.ScheduleTargetJob:
			needed = append(needed, domain.PermissionJobsTrigger)
		case domain.ScheduleTargetPipeline:
			needed = append(needed, domain.PermissionPipelinesTrigger)
		case domain.ScheduleTargetWorkflow:
			needed = append(needed, domain.PermissionWorkflowsTrigger)
		}
	}
	slices.Sort(needed)
	return slices.Compact(needed)
}

// ScheduleStore is the part of the store that writes schedules. S is the scope it takes.
type ScheduleStore[S any] interface {
	CreateSchedule(ctx context.Context, scope S, schedule *domain.Schedule) error
	UpdateSchedule(ctx context.Context, scope S, id string, change domain.ScheduleChange) (*domain.Schedule, error)
}

// ScheduleInto says where ApplySchedule writes.
type ScheduleInto struct {
	ProjectID string
	// TargetID is the id of the job, pipeline or workflow that the spec of the entry names.
	TargetID string
	// Actor is who a new schedule is created by.
	Actor string
	// Current are the schedules of the project, read under the configuration lock that the apply holds.
	Current []domain.Schedule
}

// ApplySchedule writes one schedule entry of a diff and returns the schedule as stored. The caller has checked
// SchedulePermissions, runs in the transaction of the apply and goes through the entries in the order of the diff.
// The errors are those of the store.
func ApplySchedule[S any](ctx context.Context, db ScheduleStore[S], scope S, entry *DiffEntry, into ScheduleInto) (*domain.Schedule, error) {
	spec, ok := Desired[ScheduleSpec](entry)
	if !ok {
		return nil, fmt.Errorf("apply schedule: the diff has no content for a %s", entry.ResourceType)
	}
	desired := spec.schedule()
	desired.ProjectID, desired.TargetID, desired.CreatedBy = into.ProjectID, into.TargetID, into.Actor
	switch entry.Action {
	case DiffCreate:
		if err := db.CreateSchedule(ctx, scope, &desired); err != nil {
			return nil, fmt.Errorf("apply schedule: %w", err)
		}
		return &desired, nil
	case DiffUpdate:
		at := slices.IndexFunc(into.Current, func(s domain.Schedule) bool {
			return s.TargetKind == desired.TargetKind && s.TargetID == desired.TargetID && s.Name == desired.Name
		})
		if at < 0 {
			return nil, errors.New("apply schedule: the diff updates a schedule the project does not have")
		}
		updated, err := db.UpdateSchedule(ctx, scope, into.Current[at].ID, scheduleChange(&desired, entry.Fields))
		if err != nil {
			return nil, fmt.Errorf("apply schedule: %w", err)
		}
		return updated, nil
	default:
		return nil, fmt.Errorf("apply schedule: the diff does not write a %s", entry.Action)
	}
}

// scheduleChange sets only what the diff shows: a schedule whose expression and time zone stay keeps its next time.
func scheduleChange(desired *domain.Schedule, fields []string) domain.ScheduleChange {
	var change domain.ScheduleChange
	for _, field := range fields {
		switch field {
		case "cron":
			change.Cron = &desired.Cron
		case "timezone":
			change.Timezone = &desired.Timezone
		case "overlap_policy":
			change.OverlapPolicy = &desired.OverlapPolicy
		case fieldPayload:
			change.Payload = &desired.Payload
		}
	}
	return change
}
