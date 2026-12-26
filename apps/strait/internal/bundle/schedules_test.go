package bundle

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestBUN026_Version1IsRefusedAndSaysWhatToWrite(t *testing.T) {
	t.Parallel()

	_, err := UnmarshalYAML([]byte("version: \"1\"\nresources:\n  jobs: [{slug: a, cron: '@daily'}]\n"))
	require.ErrorContains(t, err, `bundle version "1" is no longer read: write version "2"`)
	require.ErrorContains(t, err, "resources.schedules")
}

func TestBUN007_TheCronIsNoSettingOfItsTarget(t *testing.T) {
	t.Parallel()

	_, err := UnmarshalYAML([]byte("version: \"2\"\nresources:\n  jobs: [{slug: a, cron: '@daily', cron_overlap_policy: skip}]\n  pipelines: [{slug: p, cron: '@daily', cron_timezone: UTC, cron_overlap_policy: skip}]\n"))
	found := problemsOf(t, err)
	assert.Len(t, found, 5)
	for path := range found {
		assert.Contains(t, path, "cron")
	}
}

func TestBUN007_AScheduleOutsideTheExportFailsIt(t *testing.T) {
	t.Parallel()

	for _, kind := range []domain.ScheduleTargetKind{domain.ScheduleTargetJob, domain.ScheduleTargetPipeline, domain.ScheduleTargetWorkflow} {
		_, err := Export(ExportInput{Schedules: []domain.Schedule{{TargetKind: kind, TargetID: "gone", Name: "nightly"}}})
		var missing *MissingReferenceError
		require.ErrorAs(t, err, &missing, kind)
		assert.Equal(t, MissingReferenceError{Kind: KindSchedule, Slug: "nightly", Field: "target_slug", ID: "gone"}, *missing)
	}
}

func TestBUN035_CheckNamesTheFieldOfASchedule(t *testing.T) {
	t.Parallel()

	with := func(change func(s *ScheduleSpec)) ScheduleSpec {
		s := ScheduleSpec{TargetKind: "job", TargetSlug: "report", Name: "n", Cron: "@hourly"}
		change(&s)
		return s
	}
	for want, spec := range map[string]ScheduleSpec{
		"target_kind":      with(func(s *ScheduleSpec) { s.TargetKind = "run" }),
		"target_slug":      with(func(s *ScheduleSpec) { s.TargetSlug = "a/b" }),
		"environment_slug": with(func(s *ScheduleSpec) { s.EnvironmentSlug = "preview" }),
		"name":             with(func(s *ScheduleSpec) { s.Name = " n" }),
		"cron":             with(func(s *ScheduleSpec) { s.Cron = "@every 1s" }),
		"timezone":         with(func(s *ScheduleSpec) { s.Timezone = "Mars/Olympus" }),
		"overlap_policy":   with(func(s *ScheduleSpec) { s.OverlapPolicy = "sometimes" }),
		"payload":          with(func(s *ScheduleSpec) { s.Payload = JSONValue(`"` + strings.Repeat("x", domain.InlineValueLimit) + `"`) }),
	} {
		found := problemsOf(t, Check(&Bundle{Resources: Resources{Schedules: []ScheduleSpec{spec}}}))
		assert.Len(t, found, 1, want)
		assert.Contains(t, found, "resources.schedules[0]."+want)
	}
	require.NoError(t, Check(&Bundle{Resources: Resources{Schedules: []ScheduleSpec{with(func(*ScheduleSpec) {})}}}))
}

func TestBUN033_SchedulesAreTheSameByTargetAndName(t *testing.T) {
	t.Parallel()

	err := Check(&Bundle{Resources: Resources{Schedules: []ScheduleSpec{
		{TargetKind: "job", TargetSlug: "a", Name: "n", Cron: "@hourly"},
		{TargetKind: "pipeline", TargetSlug: "a", Name: "n", Cron: "@hourly"},
		{TargetKind: "workflow", TargetSlug: "a", Name: "n", Cron: "@hourly"},
		{TargetKind: "workflow", TargetSlug: "a", EnvironmentSlug: "e", Name: "n", Cron: "@hourly"},
		{TargetKind: "job", TargetSlug: "a", Name: "m", Cron: "@hourly"},
		{TargetKind: "job", TargetSlug: "a", Name: "n", Cron: "@daily"},
	}}})
	assert.Equal(t, map[string]string{"resources.schedules[5].name": "is the same schedule as resources.schedules[0]"}, problemsOf(t, err))
}

func TestBUN034_AScheduleNamesAKnownTarget(t *testing.T) {
	t.Parallel()

	current := &Resources{
		Jobs:      []JobSpec{{Slug: "stored"}},
		Workflows: []WorkflowSpec{{Slug: "w", EnvironmentSlug: "preview"}},
	}
	b := &Bundle{Resources: Resources{
		Pipelines: []PipelineSpec{{Slug: "added"}},
		Schedules: []ScheduleSpec{
			{TargetKind: "job", TargetSlug: "stored", Name: "n"},
			{TargetKind: "pipeline", TargetSlug: "added", Name: "n"},
			{TargetKind: "workflow", TargetSlug: "w", EnvironmentSlug: "preview", Name: "n"},
			{TargetKind: "pipeline", TargetSlug: "stored", Name: "n"},
			{TargetKind: "workflow", TargetSlug: "w", Name: "n"},
		},
	}}
	_, err := Diff(b, current)
	found := problemsOf(t, err)
	assert.Len(t, found, 2)
	assert.Contains(t, found, "resources.schedules[3].target_slug")
	assert.Contains(t, found, "resources.schedules[4].target_slug", "a workflow of another environment is another workflow")
}

// Whatever changes several schedules locks them in the order of their ids, or it and the schedule leader wait for each
// other.
func TestBUN043_StoredSchedulesComeInTheOrderOfTheirIDs(t *testing.T) {
	t.Parallel()

	in := fullExport()
	b := mustExport(t, in)
	stored := b.Resources.Schedules
	b.Resources.Schedules = []ScheduleSpec{
		{TargetKind: "job", TargetSlug: "train", Name: "new", Cron: "@daily"}, stored[2], stored[0], stored[1],
	}
	var got []string
	for _, entry := range mustDiff(t, b, mustSnapshot(t, in)) {
		if entry.ResourceType == KindSchedule {
			got = append(got, string(entry.Action)+" "+entry.Path+" "+entry.Slug)
		}
	}
	assert.Equal(t, []string{
		"SKIP resources.schedules[2] job/report/mornings",
		"SKIP resources.schedules[3] pipeline/nightly/default",
		"SKIP resources.schedules[1] workflow/preview/onboarding/weekly",
		"CREATE resources.schedules[0] job/train/new",
	}, got)
}

func TestBUN046_AScheduleOutsideTheBundleIsLeftAlone(t *testing.T) {
	t.Parallel()

	in := fullExport()
	b := mustExport(t, in)
	b.Resources.Schedules = b.Resources.Schedules[:1]
	b.Resources.Schedules[0].Name = "renamed"
	var got []string
	for _, entry := range mustDiff(t, b, mustSnapshot(t, in)) {
		if entry.ResourceType == KindSchedule {
			got = append(got, string(entry.Action)+" "+entry.Slug)
		}
	}
	assert.Equal(t, []string{"CREATE job/report/renamed"}, got, "another name is another schedule")
}

func TestBUN059_ScheduleChangesNeedTheTriggerOfTheirTarget(t *testing.T) {
	t.Parallel()

	in := fullExport()
	need := func(change func(schedules []ScheduleSpec)) []string {
		b := mustExport(t, in)
		change(b.Resources.Schedules)
		return SchedulePermissions(mustDiff(t, b, mustSnapshot(t, in)))
	}
	assert.Empty(t, need(func([]ScheduleSpec) {}), "what stays as it is needs nothing")
	assert.Equal(t, []string{"jobs:trigger", "schedules:write"}, need(func(s []ScheduleSpec) { s[0].Cron = "@daily" }))
	assert.Equal(t, []string{"pipelines:trigger", "schedules:write"}, need(func(s []ScheduleSpec) { s[1].Name = "new" }))
	assert.Equal(t, []string{"schedules:write", "workflows:trigger"}, need(func(s []ScheduleSpec) { s[2].Payload = nil }))
	assert.Equal(t, []string{"jobs:trigger", "pipelines:trigger", "schedules:write", "workflows:trigger"}, need(func(s []ScheduleSpec) {
		for i := range s {
			s[i].Timezone = "Asia/Tokyo"
		}
	}))
}

// scheduleCalls is a store that notes what an apply asks it to write.
type scheduleCalls struct {
	created []domain.Schedule
	updated map[string]domain.ScheduleChange
}

func (c *scheduleCalls) CreateSchedule(_ context.Context, _ string, schedule *domain.Schedule) error {
	c.created = append(c.created, *schedule)
	schedule.ID = "made"
	return nil
}

func (c *scheduleCalls) UpdateSchedule(_ context.Context, _, id string, change domain.ScheduleChange) (*domain.Schedule, error) {
	c.updated[id] = change
	return &domain.Schedule{ID: id}, nil
}

func TestBUN049_ApplyScheduleWritesWhatTheDiffShows(t *testing.T) {
	t.Parallel()

	in := fullExport()
	b := mustExport(t, in)
	b.Resources.Schedules[0].OverlapPolicy = ""
	b.Resources.Schedules[2].Payload = nil
	b.Resources.Schedules = append(b.Resources.Schedules, ScheduleSpec{TargetKind: "job", TargetSlug: "train", Name: "new", Cron: "@daily", Payload: JSONValue(`{}`)})
	targets := map[string]string{"report": "job-1", "train": "job-2", "nightly": "pipe-1", "onboarding": "w-1"}

	calls := &scheduleCalls{updated: map[string]domain.ScheduleChange{}}
	var ids []string
	for _, entry := range mustDiff(t, b, mustSnapshot(t, in)) {
		spec, ok := Desired[ScheduleSpec](&entry)
		if !ok {
			continue
		}
		into := ScheduleInto{ProjectID: "proj-a", TargetID: targets[spec.TargetSlug], Actor: "user-1", Current: in.Schedules}
		written, err := ApplySchedule(t.Context(), calls, "scope", &entry, into)
		if entry.Action == DiffSkip {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		ids = append(ids, written.ID)
	}
	assert.Equal(t, []string{"s-1", "s-3", "made"}, ids)
	assert.Equal(t, map[string]domain.ScheduleChange{
		"s-1": {OverlapPolicy: new(domain.OverlapPolicyAllow)},
		"s-3": {Payload: new(json.RawMessage(nil))},
	}, calls.updated, "a field the diff does not show is not written, so the next time of the schedule stays")
	assert.Equal(t, []domain.Schedule{{
		ProjectID: "proj-a", TargetKind: domain.ScheduleTargetJob, TargetID: "job-2", Name: "new", Cron: "@daily",
		OverlapPolicy: domain.OverlapPolicyAllow, Payload: json.RawMessage(`{}`), CreatedBy: "user-1",
	}}, calls.created)
}
