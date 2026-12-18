package bundle

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestExportBundle_BasicRoundTrip_BUN001(t *testing.T) {
	t.Parallel()

	jobs := []domain.Job{
		{
			ID: "j1", Slug: "resize-image", Name: "Resize Image",
			EndpointURL: "https://api.example.com/resize",
			MaxAttempts: 3, TimeoutSecs: 300, Enabled: true,
			Tags: map[string]string{"team": "media"},
		},
	}
	pipelines := []domain.Pipeline{
		{
			ID: "wf1", Slug: "pipeline", Name: "Pipeline",
			MaxConcurrentRuns: 5,
		},
	}
	steps := map[string][]domain.PipelineStep{
		"wf1": {
			{StepRef: "validate", JobID: "j1", DependsOn: []string{}},
		},
	}
	envs := []domain.Environment{
		{Name: "Staging", Slug: "staging", VariableKeys: []string{"KEY"}},
	}
	jobIDToSlug := map[string]string{"j1": "resize-image"}
	envIDToSlug := map[string]string{}

	b := mustExportBundle(t, "proj-1", jobs, pipelines, steps, envs, jobIDToSlug, envIDToSlug)

	assert.Equal(t, Version, b.Version)
	assert.Equal(t, "proj-1", b.SourceProjectID)
	require.Len(t, b.Resources.Jobs, 1)
	assert.Equal(t, "resize-image", b.Resources.Jobs[0].Slug)
	require.Len(t, b.Resources.Pipelines, 1)
	require.Len(t, b.Resources.Pipelines[0].Steps, 1)
	assert.Equal(t, "resize-image", b.Resources.Pipelines[0].Steps[0].JobSlug)
}

func TestExportBundle_SecretsRedacted(t *testing.T) {
	t.Parallel()
	envs := []domain.Environment{
		{
			Name: "Production", Slug: "production",
			VariableKeys: []string{"DB_URL", "API_KEY"},
		},
	}

	b := mustExportBundle(t, "proj-1", nil, nil, nil, envs, nil, nil)

	require.Len(t, b.Resources.Environments, 1)
	env := b.Resources.Environments[0]
	for key, val := range env.Variables {
		assert.Equal(t, RedactedPlaceholder, val, "variable %q should be redacted", key)
	}
}

func TestExportBundle_EmptyProject_BUN003(t *testing.T) {
	t.Parallel()
	b := mustExportBundle(t, "proj-empty", nil, nil, nil, nil, nil, nil)

	assert.Equal(t, Version, b.Version)
	assert.Empty(t, b.Resources.Jobs)
	assert.Empty(t, b.Resources.Pipelines)
}

func TestExportBundle_EnvironmentSlugResolution(t *testing.T) {
	t.Parallel()
	jobs := []domain.Job{
		{Slug: "job-1", Name: "Job 1", EnvironmentID: "env-uuid-1", Enabled: true},
	}
	envIDToSlug := map[string]string{"env-uuid-1": "production"}

	b := mustExportBundle(t, "proj-1", jobs, nil, nil, nil, nil, envIDToSlug)

	require.Len(t, b.Resources.Jobs, 1)
	assert.Equal(t, "production", b.Resources.Jobs[0].EnvironmentSlug)
}

func TestMarshalUnmarshalYAML_RoundTrip_BUN024(t *testing.T) {
	t.Parallel()
	b := &Bundle{
		Version:         Version,
		ExportedAt:      time.Date(2026, 3, 18, 0, 0, 0, 0, time.UTC),
		SourceProjectID: "proj-1",
		Resources: Resources{
			Jobs: []JobSpec{
				{Slug: "job-1", Name: "Job One", EndpointURL: "https://example.com", MaxAttempts: 3, TimeoutSecs: 60, Enabled: new(true)},
			},
			Pipelines: []PipelineSpec{
				{Slug: "wf-1", Name: "Pipeline One", Steps: []PipelineStepSpec{
					{StepRef: "step-1", JobSlug: "job-1"},
				}},
			},
			Environments: []EnvironmentSpec{
				{Name: "Dev", Slug: "development", IsStandard: true},
			},
		},
	}

	data, err := MarshalYAML(b)
	require.NoError(t, err)
	require.NotEmpty(t, data)

	parsed, err := UnmarshalYAML(data)
	require.NoError(t, err)

	assert.Equal(t, b.Version, parsed.Version)
	assert.Equal(t, b.SourceProjectID, parsed.SourceProjectID)
	require.Len(t, parsed.Resources.Jobs, 1)
	assert.Equal(t, "job-1", parsed.Resources.Jobs[0].Slug)
	require.Len(t, parsed.Resources.Pipelines, 1)
	require.Len(t, parsed.Resources.Pipelines[0].Steps, 1)
}

func TestUnmarshalYAML_InvalidVersion_BUN026(t *testing.T) {
	t.Parallel()
	data := []byte(`version: "99"
source_project_id: proj-1
resources: {}
`)
	_, err := UnmarshalYAML(data)
	require.Error(t, err)
}

func TestUnmarshalYAML_MissingVersion_BUN025(t *testing.T) {
	t.Parallel()
	data := []byte(`source_project_id: proj-1
resources: {}
`)
	_, err := UnmarshalYAML(data)
	require.Error(t, err)
}

func TestUnmarshalYAML_InvalidYAML_BUN027(t *testing.T) {
	t.Parallel()
	_, err := UnmarshalYAML([]byte(`{not valid yaml`))
	require.Error(t, err)
}

func TestDiff_AllNew_BUN038(t *testing.T) {
	t.Parallel()
	b := &Bundle{
		Resources: Resources{
			Jobs:      []JobSpec{{Slug: "new-job"}},
			Pipelines: []PipelineSpec{{Slug: "new-wf"}},
			Environments: []EnvironmentSpec{
				{Slug: "custom-env"},
			},
		},
	}

	diff := mustDiff(t, b, &Resources{})

	creates := 0
	for _, d := range diff {
		if d.Action == DiffCreate {
			creates++
		}
	}
	assert.Equal(t, 3, creates)
}

func TestDiff_AllExisting_BUN039(t *testing.T) {
	t.Parallel()
	b := &Bundle{
		Resources: Resources{
			Jobs:         []JobSpec{{Slug: "existing-job"}},
			Pipelines:    []PipelineSpec{{Slug: "existing-wf"}},
			Environments: []EnvironmentSpec{{Slug: "existing-env"}},
		},
	}

	diff := mustDiff(t, b, &Resources{
		Jobs:         []JobSpec{{Slug: "existing-job", Name: "Old"}},
		Pipelines:    []PipelineSpec{{Slug: "existing-wf", Name: "Old"}},
		Environments: []EnvironmentSpec{{Slug: "existing-env", Name: "Old"}},
	})

	updates := 0
	for _, d := range diff {
		if d.Action == DiffUpdate {
			updates++
		}
	}
	assert.Equal(t, 3, updates)
}

func TestDiff_StandardEnvsSkipped_BUN042(t *testing.T) {
	t.Parallel()
	b := &Bundle{
		Resources: Resources{
			Environments: []EnvironmentSpec{
				{Slug: "development", IsStandard: true},
				{Slug: "custom-env"},
			},
		},
	}

	diff := mustDiff(t, b, &Resources{})

	var skips, creates int
	for _, d := range diff {
		switch d.Action {
		case DiffSkip:
			skips++
		case DiffCreate:
			creates++
		case DiffUpdate:
			// not expected in this test
		}
	}
	assert.Equal(t, 1, skips)
	assert.Equal(t, 1, creates)
}

func TestDiff_DependencyOrder_BUN043(t *testing.T) {
	t.Parallel()
	b := &Bundle{
		Resources: Resources{
			Environments: []EnvironmentSpec{{Slug: "dev"}},
			Jobs:         []JobSpec{{Slug: "job-1"}},
			Pipelines:    []PipelineSpec{{Slug: "wf-1"}},
			WebhookSubscriptions: []WebhookSubscriptionSpec{
				{URL: "https://hooks.example.com", Events: []string{"run.completed"}},
			},
		},
	}

	diff := mustDiff(t, b, &Resources{})

	// Verify order: environments, jobs, pipelines, webhooks.
	require.Len(t, diff, 4)
	assert.Equal(t, "environment", diff[0].ResourceType)
	assert.Equal(t, "job", diff[1].ResourceType)
	assert.Equal(t, "pipeline", diff[2].ResourceType)
	assert.Equal(t, "webhook_subscription", diff[3].ResourceType)
}

func BenchmarkDiffLargeBundle_BUN048(b *testing.B) {
	bundle := &Bundle{}
	bundle.Resources.Environments = make([]EnvironmentSpec, 100)
	for i := range bundle.Resources.Environments {
		bundle.Resources.Environments[i] = EnvironmentSpec{
			Slug:       fmt.Sprintf("env-%d", i),
			IsStandard: i%10 == 0,
		}
	}
	bundle.Resources.Jobs = make([]JobSpec, 1000)
	for i := range bundle.Resources.Jobs {
		bundle.Resources.Jobs[i] = JobSpec{Slug: fmt.Sprintf("job-%d", i)}
	}
	bundle.Resources.Pipelines = make([]PipelineSpec, 500)
	for i := range bundle.Resources.Pipelines {
		bundle.Resources.Pipelines[i] = PipelineSpec{Slug: fmt.Sprintf("pipeline-%d", i)}
	}
	bundle.Resources.WebhookSubscriptions = make([]WebhookSubscriptionSpec, 100)
	for i := range bundle.Resources.WebhookSubscriptions {
		bundle.Resources.WebhookSubscriptions[i] = WebhookSubscriptionSpec{
			URL:    fmt.Sprintf("https://example.com/%d", i),
			Events: []string{"run.completed"},
		}
	}

	current := &Resources{
		Jobs:         []JobSpec{{Slug: "job-1"}, {Slug: "job-900", Name: "Old"}},
		Pipelines:    []PipelineSpec{{Slug: "pipeline-2"}, {Slug: "pipeline-400", Name: "Old"}},
		Environments: []EnvironmentSpec{{Slug: "env-3"}, {Slug: "env-51", Name: "Old"}},
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		diff, err := Diff(bundle, current)
		if err != nil || len(diff) != 1700 {
			b.Fatalf("Diff() = %d entries, %v", len(diff), err)
		}
	}
}

func TestDependencyOrder(t *testing.T) {
	t.Parallel()
	order := DependencyOrder()
	require.Len(t, order, 5)
	assert.Equal(t, "environment", order[0])
	assert.Equal(t, "webhook_subscription", order[3])
	assert.Equal(t, "workflow", order[4])
}

func TestExportBundle_MultipleJobs_BUN002(t *testing.T) {
	t.Parallel()
	jobs := make([]domain.Job, 10)
	for i := range jobs {
		jobs[i] = domain.Job{
			Slug:    "job-" + json.Number(rune('0'+i)).String(),
			Name:    "Job",
			Enabled: true,
		}
	}

	b := mustExportBundle(t, "proj-1", jobs, nil, nil, nil, nil, nil)
	assert.Len(t, b.Resources.Jobs, 10)
}

func TestImportResult_Fields(t *testing.T) {
	t.Parallel()
	result := ImportResult{
		Created: 3,
		Updated: 2,
		Skipped: 1,
		Failed:  0,
	}
	assert.Equal(t, 6, result.Created+result.Updated+result.Skipped+result.Failed)
}

func TestDiffEntry_Actions(t *testing.T) {
	t.Parallel()
	assert.Equal(t, DiffCreate, DiffAction("CREATE"))
	assert.Equal(t, DiffUpdate, DiffAction("UPDATE"))
	assert.Equal(t, DiffSkip, DiffAction("SKIP"))
}

func TestRedactedPlaceholder(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "<REDACTED>", RedactedPlaceholder)
}

func TestExportBundle_WebhookURLPreserved(t *testing.T) {
	t.Parallel()
	jobs := []domain.Job{
		{Slug: "hook-job", Name: "Hook Job", WebhookURL: "https://hooks.example.com/notify"},
	}
	b := mustExportBundle(t, "proj-1", jobs, nil, nil, nil, nil, nil)
	require.Len(t, b.Resources.Jobs, 1)
	assert.Equal(t, "https://hooks.example.com/notify", b.Resources.Jobs[0].WebhookURL)
}

func TestExportBundle_EmptyWebhookURLStaysEmpty(t *testing.T) {
	t.Parallel()
	jobs := []domain.Job{
		{Slug: "no-hook", Name: "No Hook", WebhookURL: ""},
	}
	b := mustExportBundle(t, "proj-1", jobs, nil, nil, nil, nil, nil)
	require.Len(t, b.Resources.Jobs, 1)
	assert.Empty(t, b.Resources.Jobs[0].WebhookURL)
}

func TestExportBundle_NilVariablesStayNil(t *testing.T) {
	t.Parallel()
	envs := []domain.Environment{
		{Name: "Empty", Slug: "empty", VariableKeys: nil},
	}
	b := mustExportBundle(t, "proj-1", nil, nil, nil, envs, nil, nil)
	require.Len(t, b.Resources.Environments, 1)
	assert.Nil(t, b.Resources.Environments[0].Variables)
}

func TestExportBundle_VariablesRedactedNonNil(t *testing.T) {
	t.Parallel()
	envs := []domain.Environment{
		{Name: "Prod", Slug: "prod", VariableKeys: []string{"SECRET", "TOKEN"}},
	}
	b := mustExportBundle(t, "proj-1", nil, nil, nil, envs, nil, nil)
	require.Len(t, b.Resources.Environments, 1)
	vars := b.Resources.Environments[0].Variables
	require.NotNil(t, vars)
	require.Len(t, vars, 2)
	for k, v := range vars {
		assert.Equal(t, RedactedPlaceholder, v, "variable %q", k)
	}
}

func mustDiff(t *testing.T, b *Bundle, current *Resources) []DiffEntry {
	t.Helper()
	diff, err := Diff(b, current)
	require.NoError(t, err)
	return diff
}

// mustExportBundle exports with the positional arguments and fails the test on
// an export error.
func mustExportBundle(
	t *testing.T,
	projectID string,
	jobs []domain.Job,
	pipelines []domain.Pipeline,
	steps map[string][]domain.PipelineStep,
	environments []domain.Environment,
	jobIDToSlug map[string]string,
	envIDToSlug map[string]string,
) *Bundle {
	t.Helper()
	b, err := ExportBundle(projectID, jobs, pipelines, steps, environments, jobIDToSlug, envIDToSlug)
	require.NoError(t, err)
	return b
}
