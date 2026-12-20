package bundle

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func requireInvalid(t *testing.T, err error) *InvalidError {
	t.Helper()
	var invalid *InvalidError
	require.ErrorAs(t, err, &invalid)
	return invalid
}

// problemsOf maps the path of each problem to its message.
func problemsOf(t *testing.T, err error) map[string]string {
	t.Helper()
	found := make(map[string]string)
	for _, p := range requireInvalid(t, err).Problems {
		found[p.Path] = p.Message
	}
	return found
}

// fullExport is a project with a resource of every kind.
func fullExport() ExportInput {
	return ExportInput{
		ProjectID: "proj-a",
		Environments: []domain.Environment{
			{ID: "env-child", Name: "Preview", Slug: "preview", ParentID: "env-root", VariableKeys: []string{"API_TOKEN"}},
			{ID: "env-root", Name: "Staging", Slug: "staging"},
			{ID: "env-std", Name: "Production", Slug: "production", IsStandard: true},
		},
		Jobs: []domain.Job{
			{
				ID: "job-1", Slug: "report", Name: "Report", EndpointURL: "https://example.com/report", MaxAttempts: 3, TimeoutSecs: 60,
				Timezone: "Europe/Paris", Enabled: true, EnvironmentID: "env-child", ExecutionMode: domain.ExecutionModeHTTP, Queue: "default",
				PayloadSchema: json.RawMessage(`{"type": "object", "required": ["id"], "properties": {"id": {"type": "integer", "maximum": 12345678901234567890, "multipleOf": 1e5}, "on": {"const": "1e5"}}}`),
				WebhookURL:    "https://hooks.example.com/job?token=job-secret",
			},
			{ID: "job-2", Slug: "train", Name: "Train", ExecutionMode: domain.ExecutionModeWorker, Queue: "gpu", MaxAttempts: 1, TimeoutSecs: 600},
		},
		Pipelines: []domain.Pipeline{{ID: "pipe-1", Slug: "nightly", Name: "Nightly", Enabled: true}},
		Steps: map[string][]domain.PipelineStep{"pipe-1": {
			{StepRef: "report", JobID: "job-1", OnFailure: domain.FailPipeline},
			{StepRef: "train", JobID: "job-2", DependsOn: []string{"report"}, Condition: json.RawMessage(`{"if": "ok"}`), OnFailure: domain.Continue},
		}},
		Subscriptions: []domain.WebhookSubscription{{WebhookURL: "https://hooks.example.com/a?token=sub-secret", EventTypes: []string{"run.failed"}, Active: true}},
		Workflows: []domain.Workflow{
			{ID: "w-1", Slug: "onboarding", EnvironmentID: "env-child", Current: domain.WorkflowVersion{CodeVersion: "2026.12.1"}},
			{ID: "w-2", Slug: "gone", ArchivedAt: new(time.Now())},
		},
		Schedules: []domain.Schedule{
			{ID: "s-3", TargetKind: domain.ScheduleTargetWorkflow, TargetID: "w-1", Name: "weekly", Cron: "@weekly", Payload: json.RawMessage(`{"n": 1}`)},
			{ID: "s-1", TargetKind: domain.ScheduleTargetJob, TargetID: "job-1", Name: "mornings", Cron: "0 9 * * 1-5", Timezone: "Europe/Paris", OverlapPolicy: domain.OverlapPolicySkip},
			{ID: "s-4", TargetKind: domain.ScheduleTargetWorkflow, TargetID: "w-2", Name: "of an archived one", Cron: "@daily"},
			{ID: "s-2", TargetKind: domain.ScheduleTargetPipeline, TargetID: "pipe-1", Name: "default", Cron: "@daily", Timezone: "UTC", PausedAt: new(time.Now())},
		},
		JobIDToSlug: map[string]string{"job-1": "report", "job-2": "train"},
		EnvIDToSlug: map[string]string{"env-child": "preview", "env-root": "staging", "env-std": "production"},
	}
}

func mustExport(t *testing.T, in ExportInput) *Bundle {
	t.Helper()
	b, err := Export(in)
	require.NoError(t, err)
	return b
}

func mustSnapshot(t *testing.T, in ExportInput) *Resources {
	t.Helper()
	current, err := Snapshot(in)
	require.NoError(t, err)
	return current
}

func mustReadBack(t *testing.T, b *Bundle) *Bundle {
	t.Helper()
	data, err := MarshalYAML(b)
	require.NoError(t, err)
	again, err := UnmarshalYAML(data)
	require.NoError(t, err, "document:\n%s", data)
	return again
}

func TestBUN007_SchedulesAreExported(t *testing.T) {
	t.Parallel()

	b := mustReadBack(t, mustExport(t, fullExport()))
	assert.Equal(t, []ScheduleSpec{
		{TargetKind: "job", TargetSlug: "report", Name: "mornings", Cron: "0 9 * * 1-5", Timezone: "Europe/Paris", OverlapPolicy: "skip"},
		{TargetKind: "pipeline", TargetSlug: "nightly", Name: "default", Cron: "@daily", Timezone: "UTC"},
		{TargetKind: "workflow", TargetSlug: "onboarding", EnvironmentSlug: "preview", Name: "weekly", Cron: "@weekly", Payload: JSONValue(`{"n":1}`)},
	}, b.Resources.Schedules, "in the order of their ids, without the schedule of an archived workflow")
}

func TestBUN010_WorkflowsAreRegistrationDataOnly(t *testing.T) {
	t.Parallel()

	in := fullExport()
	b := mustReadBack(t, mustExport(t, in))
	want := []WorkflowSpec{{Slug: "onboarding", EnvironmentSlug: "preview", CodeVersion: "2026.12.1"}}
	assert.Equal(t, want, b.Resources.Workflows, "an archived workflow is left out")

	t.Run("BUN-010 an import refuses to create a workflow", func(t *testing.T) {
		t.Parallel()
		_, err := Diff(b, &Resources{})
		assert.Contains(t, problemsOf(t, err)["resources.workflows[0].slug"], "register it from its code")
	})

	t.Run("BUN-010 another code version is named and not changed", func(t *testing.T) {
		t.Parallel()
		newer := fullExport()
		newer.Workflows[0].Current.CodeVersion = "2026.12.2"
		diff := mustDiff(t, b, mustSnapshot(t, newer))
		at := slices.IndexFunc(diff, func(e DiffEntry) bool { return e.ResourceType == KindWorkflow })
		require.GreaterOrEqual(t, at, 0)
		assert.Equal(t, DiffSkip, diff[at].Action)
		assert.Contains(t, diff[at].Details, "another code version")
	})
}

func TestBUN012_ParentEnvironmentIsTurnedIntoASlug(t *testing.T) {
	t.Parallel()

	b := mustExport(t, fullExport())
	assert.Equal(t, "staging", b.Resources.Environments[0].ParentSlug)
	assert.Empty(t, b.Resources.Environments[1].ParentSlug)

	_, err := Export(ExportInput{Environments: []domain.Environment{{Slug: "child", ParentID: "env-gone"}}})
	var missing *MissingEnvironmentSlugError
	require.ErrorAs(t, err, &missing)
	assert.Equal(t, "child", missing.EnvironmentSlug)

	t.Run("BUN-012 a diff lists a parent before its child", func(t *testing.T) {
		t.Parallel()
		diff := mustDiff(t, &Bundle{Resources: Resources{Environments: b.Resources.Environments}}, &Resources{})
		assert.Equal(t, []string{"staging", "preview", "production"}, []string{diff[0].Slug, diff[1].Slug, diff[2].Slug})
		assert.Equal(t, "resources.environments[1]", diff[0].Path)
	})
}

func TestBUN024_PayloadSchemaIsPlainYAML(t *testing.T) {
	t.Parallel()

	in := fullExport()
	data, err := MarshalYAML(mustExport(t, in))
	require.NoError(t, err)
	assert.Contains(t, string(data), "type: object")

	b, err := UnmarshalYAML(data)
	require.NoError(t, err)
	assert.JSONEq(t, string(in.Jobs[0].PayloadSchema), string(b.Resources.Jobs[0].PayloadSchema))
	assert.Contains(t, string(b.Resources.Jobs[0].PayloadSchema), "12345678901234567890", "a large number is not rounded")

	t.Run("BUN-024 a bundle written as JSON reads the same", func(t *testing.T) {
		t.Parallel()
		encoded, err := json.Marshal(b)
		require.NoError(t, err)
		again, err := UnmarshalYAML(encoded)
		require.NoError(t, err)
		assert.Equal(t, b, again)
	})
}

func TestBUN030_AliasBombIsRefused(t *testing.T) {
	t.Parallel()

	// Expanded, 30 levels of 50 aliases would be 50^30 values: the test ends only when they are not.
	var bomb strings.Builder
	bomb.WriteString("version: \"2\"\nresources:\n  jobs:\n    - slug: a\n      payload_schema:\n        k0: &a0 [x]\n")
	for level := 1; level <= 30; level++ {
		fmt.Fprintf(&bomb, "        k%d: &a%d [%s]\n", level, level, strings.TrimSuffix(strings.Repeat(fmt.Sprintf("*a%d, ", level-1), 50), ", "))
	}
	_, err := UnmarshalYAML([]byte(bomb.String()))
	assert.Contains(t, problemsOf(t, err), "resources.jobs[0].payload_schema")

	t.Run("BUN-030 one alias", func(t *testing.T) {
		t.Parallel()
		_, err := UnmarshalYAML([]byte("version: \"2\"\nresources:\n  jobs:\n    - &j {slug: a}\n    - *j\n"))
		assert.Contains(t, problemsOf(t, err)["resources.jobs[1]"], "aliases are not supported")
	})

	t.Run("BUN-030 deep nesting", func(t *testing.T) {
		t.Parallel()
		_, err := UnmarshalYAML([]byte("version: \"2\"\nresources: " + strings.Repeat("[", 500_000)))
		assert.ErrorContains(t, err, "max depth")
	})
}

func TestBUN032_ReadIsStrict(t *testing.T) {
	t.Parallel()

	_, err := UnmarshalYAML([]byte(`version: "2"
owner: me
resources:
  jobs:
    - slug: a
      crom: "* * * * *"
      max_attempts: three-secret
      enabled: [true]
      tags: {team: {name: x}}
      payload_schema: {limit: .inf}
    - b
  pipelines:
    - slug: p
      steps:
        - step_ref: s
          job: a
          step_ref: again
  workflow: []
exported_at: yesterday
`))
	found := problemsOf(t, err)
	for path, message := range map[string]string{
		"owner":                                    "unknown field",
		"resources.jobs[0].crom":                   "unknown field",
		"resources.jobs[0].max_attempts":           "whole number",
		"resources.jobs[0].enabled":                "true or false",
		"resources.jobs[0].tags.team":              "must be text",
		"resources.jobs[0].payload_schema":         "JSON cannot express",
		"resources.jobs[1]":                        "must be a mapping",
		"resources.pipelines[0].steps[0].job":      "unknown field",
		"resources.pipelines[0].steps[0].step_ref": "already set on line 15",
		"resources.workflow":                       "unknown field",
		"exported_at":                              "must be a time",
	} {
		assert.Contains(t, found[path], message, path)
	}
	assert.Len(t, found, 11)
	require.ErrorContains(t, err, "resources.jobs[0].crom (line 6): unknown field")
	assert.NotContains(t, err.Error(), "three-secret", "an error never repeats a value")

	t.Run("BUN-032 a second document", func(t *testing.T) {
		t.Parallel()
		_, err := UnmarshalYAML([]byte("version: \"2\"\n---\nversion: \"2\"\n"))
		require.Error(t, err)
	})

	t.Run("BUN-032 a hostile document gets a short answer", func(t *testing.T) {
		t.Parallel()
		_, err := UnmarshalYAML([]byte("version: \"2\"\n" + strings.Repeat("k", 5000) + ": 1\n"))
		assert.Less(t, len(err.Error()), 300)
		var many strings.Builder
		many.WriteString("version: \"2\"\n")
		for i := range 5000 {
			fmt.Fprintf(&many, "k%d: 1\n", i)
		}
		_, err = UnmarshalYAML([]byte(many.String()))
		assert.Len(t, requireInvalid(t, err).Problems, maxProblems)
		assert.Less(t, len(err.Error()), 1500)
	})

	t.Run("BUN-032 more than 1,000 resources", func(t *testing.T) {
		t.Parallel()
		items := strings.Repeat("{slug: a}, ", MaxResources)
		_, err := UnmarshalYAML([]byte("version: \"2\"\nresources: {jobs: [" + items + "]}"))
		require.NoError(t, err)
		_, err = UnmarshalYAML([]byte("version: \"2\"\nresources: {jobs: [" + items + "], environments: [{slug: e}]}"))
		assert.Contains(t, problemsOf(t, err)["resources"], "over the limit of 1000")
	})
}

func TestBUN037_FieldOfALaterVersionIsUnknown(t *testing.T) {
	t.Parallel()

	_, err := UnmarshalYAML([]byte("version: \"2\"\nresources:\n  agents: []\n"))
	assert.Contains(t, problemsOf(t, err)["resources.agents"], `unknown field in a bundle of version "2"`)

	_, err = UnmarshalYAML([]byte("version: \"3\"\nresources:\n  agents: []\n"))
	require.ErrorContains(t, err, `unsupported bundle version "3"`)
	var invalid *InvalidError
	assert.NotErrorAs(t, err, &invalid, "the version is checked before the fields")
}

func TestBUN033_DuplicatesNameBothPositions(t *testing.T) {
	t.Parallel()

	err := Check(&Bundle{Resources: Resources{
		Jobs:                 []JobSpec{{Slug: "a"}, {Slug: "b"}, {Slug: "a"}},
		Pipelines:            []PipelineSpec{{Slug: "a"}, {Slug: "a"}},
		Environments:         []EnvironmentSpec{{Slug: "e"}, {Slug: "e"}},
		WebhookSubscriptions: []WebhookSubscriptionSpec{{URL: "https://h/1"}, {URL: "https://h/1"}, {URL: "https://h/1?t=2"}},
		Workflows:            []WorkflowSpec{{Slug: "w"}, {Slug: "w", EnvironmentSlug: "e"}, {Slug: "w"}},
	}})
	assert.Equal(t, map[string]string{
		"resources.jobs[2].slug":                 "is the same as resources.jobs[0].slug",
		"resources.pipelines[1].slug":            "is the same as resources.pipelines[0].slug",
		"resources.environments[1].slug":         "is the same as resources.environments[0].slug",
		"resources.webhook_subscriptions[1].url": "is the same as resources.webhook_subscriptions[0].url",
		"resources.workflows[2].slug":            "is the same as resources.workflows[0].slug",
	}, problemsOf(t, err))
}

func TestBUN035_CheckNamesTheFieldPath(t *testing.T) {
	t.Parallel()

	err := Check(&Bundle{Resources: Resources{
		Jobs: []JobSpec{
			{Slug: "ok", Timezone: "Europe/Paris", PayloadSchema: JSONValue(`{"type":"object"}`)},
			{Slug: "zone", Timezone: "Mars/Olympus"},
			{Slug: "schema", PayloadSchema: JSONValue(`{"type":"strng"}`)},
		},
		Environments: []EnvironmentSpec{{Slug: "a", ParentSlug: "b"}, {Slug: "b", ParentSlug: "a"}, {Slug: "c", ParentSlug: "a"}},
	}})
	found := problemsOf(t, err)
	assert.Len(t, found, 3)
	for _, path := range []string{
		"resources.jobs[1].timezone", "resources.jobs[2].payload_schema", "resources.environments[0].parent_slug",
	} {
		assert.Contains(t, found, path)
	}
	require.NoError(t, Check(mustExport(t, fullExport())), "an export passes its own check")
}

func TestSEC074_BundleRefusesASlugWithAPath(t *testing.T) {
	t.Parallel()

	for _, slug := range []string{"../x", "a/b", "..", ""} {
		err := Check(&Bundle{Resources: Resources{
			Jobs: []JobSpec{{Slug: slug}}, Pipelines: []PipelineSpec{{Slug: slug}}, Environments: []EnvironmentSpec{{Slug: slug}},
		}})
		found := problemsOf(t, err)
		for _, path := range []string{"resources.jobs[0].slug", "resources.pipelines[0].slug", "resources.environments[0].slug"} {
			assert.Contains(t, found, path, "%q", slug)
		}
	}
}

func TestBUN041_IdenticalResourcesAreSkipped(t *testing.T) {
	t.Parallel()

	in := fullExport()
	b := mustReadBack(t, mustExport(t, in))
	diff := mustDiff(t, b, mustSnapshot(t, in))
	require.Len(t, diff, 11)
	for _, entry := range diff {
		assert.Equal(t, DiffSkip, entry.Action, "%s %s: %v", entry.ResourceType, entry.Slug, entry.Fields)
		assert.Empty(t, entry.NeedsValue, entry.Path)
	}

	t.Run("BUN-041 a change names its fields and nothing else", func(t *testing.T) {
		t.Parallel()
		changed := fullExport()
		changed.Jobs[0].TimeoutSecs = 90
		changed.Jobs[0].Enabled = false
		changed.Jobs[0].PayloadSchema = nil
		changed.Pipelines[0].TimeoutSecs = 5
		changed.Schedules[1].Timezone = ""
		changed.Environments[0].ParentID = ""
		updates := make(map[string][]string)
		for _, entry := range mustDiff(t, b, mustSnapshot(t, changed)) {
			if entry.Action == DiffUpdate {
				updates[entry.Path] = entry.Fields
			}
		}
		assert.Equal(t, map[string][]string{
			"resources.jobs[0]":         {"enabled", "payload_schema", "timeout_secs"},
			"resources.pipelines[0]":    {"timeout_secs"},
			"resources.schedules[0]":    {"timezone"},
			"resources.environments[0]": {"parent_slug"},
		}, updates)
	})

	t.Run("BUN-041 what a bundle leaves out means its default", func(t *testing.T) {
		t.Parallel()
		short, err := UnmarshalYAML([]byte(`version: "2"
resources:
  jobs: [{slug: a, name: A, endpoint_url: "https://example.com"}]
  pipelines: [{slug: p, name: P, steps: [{step_ref: two, job_slug: a, depends_on: [one]}, {step_ref: one, job_slug: a}]}]
`))
		require.NoError(t, err)
		short.FillDefaults(Defaults{JobMaxAttempts: 3, JobTimeoutSecs: 300})
		current := mustSnapshot(t, ExportInput{
			Jobs:      []domain.Job{{ID: "j", Slug: "a", Name: "A", EndpointURL: "https://example.com", MaxAttempts: 3, TimeoutSecs: 300, Enabled: true, ExecutionMode: domain.ExecutionModeHTTP, Queue: "default", RetryPriorityBoost: 1}},
			Pipelines: []domain.Pipeline{{ID: "p", Slug: "p", Name: "P", Enabled: true}},
			Steps: map[string][]domain.PipelineStep{"p": {
				{StepRef: "one", JobID: "j", DependsOn: []string{}, OnFailure: domain.FailPipeline},
				{StepRef: "two", JobID: "j", DependsOn: []string{"one"}, OnFailure: domain.FailPipeline},
			}},
			JobIDToSlug: map[string]string{"j": "a"},
		})
		for _, entry := range mustDiff(t, short, current) {
			assert.Equal(t, DiffSkip, entry.Action, "%s %v", entry.Path, entry.Fields)
		}
	})
}

// P6-D15: an omitted enabled used to turn the job off.
func TestBUN041_OmittedEnabledMeansEnabled(t *testing.T) {
	t.Parallel()

	b, err := UnmarshalYAML([]byte("version: \"2\"\nresources:\n  jobs: [{slug: a}, {slug: b, enabled: false}]\n  pipelines: [{slug: p}, {slug: q, enabled: false}]\n"))
	require.NoError(t, err)
	assert.True(t, b.Resources.Jobs[0].IsEnabled())
	assert.False(t, b.Resources.Jobs[1].IsEnabled())
	assert.True(t, b.Resources.Pipelines[0].IsEnabled())
	assert.False(t, b.Resources.Pipelines[1].IsEnabled())

	disabled := mustReadBack(t, mustExport(t, ExportInput{Jobs: []domain.Job{{Slug: "off"}}, Pipelines: []domain.Pipeline{{Slug: "off"}}}))
	assert.False(t, disabled.Resources.Jobs[0].IsEnabled(), "an export writes a disabled job as disabled")
	assert.False(t, disabled.Resources.Pipelines[0].IsEnabled())
}

func TestBUN046_ResourcesOutsideTheBundleAreLeftAlone(t *testing.T) {
	t.Parallel()

	in := fullExport()
	b := mustExport(t, in)
	before := mustDiff(t, b, mustSnapshot(t, in))

	in.Jobs = append(in.Jobs, domain.Job{ID: "job-9", Slug: "extra-job", Name: "Extra"})
	in.Pipelines = append(in.Pipelines, domain.Pipeline{ID: "pipe-9", Slug: "extra-pipeline"})
	in.Environments = append(in.Environments, domain.Environment{ID: "env-9", Slug: "extra-env"})
	in.Environments[0].VariableKeys = append(in.Environments[0].VariableKeys, "EXTRA")
	in.Subscriptions = append(in.Subscriptions, domain.WebhookSubscription{WebhookURL: "https://extra.example.com", Active: true})
	after := mustDiff(t, b, mustSnapshot(t, in))

	assert.Equal(t, before, after)
	first, err := Checksum(testKey, "project", before)
	require.NoError(t, err)
	second, err := Checksum(testKey, "project", after)
	require.NoError(t, err)
	assert.Equal(t, first, second, "a resource the bundle does not name does not make a diff stale")
}

func TestBUN053_ChecksumFollowsTheContent(t *testing.T) {
	t.Parallel()

	sum := func(t *testing.T, b *Bundle, in ExportInput) string {
		t.Helper()
		return mustChecksum(t, mustDiff(t, b, mustSnapshot(t, in)))
	}
	b := mustExport(t, fullExport())
	b.Resources.Jobs[0].TimeoutSecs = 120
	base := sum(t, b, fullExport())
	assert.Equal(t, base, sum(t, b, fullExport()))

	project := fullExport()
	project.Jobs[0].TimeoutSecs = 90
	assert.NotEqual(t, base, sum(t, b, project), "still an update of timeout_secs, but from another value")

	b.Resources.Jobs[0].TimeoutSecs = 121
	assert.NotEqual(t, base, sum(t, b, fullExport()))
}

func TestBUN057_PlaceholderIsNamedAsMissing(t *testing.T) {
	t.Parallel()

	b := mustExport(t, fullExport())
	b.Resources.WebhookSubscriptions, b.Resources.Workflows, b.Resources.Schedules = nil, nil, nil
	needs := make(map[string][]string)
	for _, entry := range mustDiff(t, b, &Resources{}) {
		if len(entry.NeedsValue) > 0 {
			needs[entry.Path] = entry.NeedsValue
		}
	}
	assert.Equal(t, map[string][]string{
		"resources.environments[0]": {"variables.API_TOKEN"},
		"resources.jobs[0]":         {"webhook_url"},
	}, needs)

	t.Run("BUN-057 a value written in the bundle is a change, and is not shown", func(t *testing.T) {
		t.Parallel()
		edited := mustExport(t, fullExport())
		edited.Resources.Environments[0].Variables = map[string]string{"API_TOKEN": "new-secret"}
		edited.Resources.Jobs[0].WebhookURL = "https://hooks.example.com/job?token=new-secret"
		diff := mustDiff(t, edited, mustSnapshot(t, fullExport()))
		assert.Equal(t, []string{"variables"}, diff[1].Fields)
		encoded, err := json.Marshal(diff)
		require.NoError(t, err)
		assert.NotContains(t, string(encoded), "-secret")
	})
}

func TestDiffRefusesAReferenceToNothing(t *testing.T) {
	t.Parallel()

	b := &Bundle{Resources: Resources{
		Environments: []EnvironmentSpec{{Slug: "e", ParentSlug: "gone"}, {Slug: "f", ParentSlug: "stored-env"}},
		Jobs:         []JobSpec{{Slug: "a", EnvironmentSlug: "gone"}, {Slug: "b", EnvironmentSlug: "e"}},
		Pipelines: []PipelineSpec{{Slug: "p", Steps: []PipelineStepSpec{
			{StepRef: "one", JobSlug: "a"}, {StepRef: "two", JobSlug: "stored-job"}, {StepRef: "three", JobSlug: "gone"},
		}}},
	}}
	_, err := Diff(b, &Resources{Jobs: []JobSpec{{Slug: "stored-job"}}, Environments: []EnvironmentSpec{{Slug: "stored-env"}}})
	found := problemsOf(t, err)
	assert.Len(t, found, 3)
	for _, path := range []string{
		"resources.environments[0].parent_slug", "resources.jobs[0].environment_slug", "resources.pipelines[0].steps[2].job_slug",
	} {
		assert.Contains(t, found, path)
	}
}
