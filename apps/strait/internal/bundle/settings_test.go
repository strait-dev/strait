package bundle

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// everySetting is a project in which every setting of every kind has another value than its default, and
// every field that can hold a secret holds one that ends in mark.
func everySetting(mark string) ExportInput {
	url := func(name string) string {
		return fmt.Sprintf("https://svc:pass-%s@hooks.example.com/%s?token=token-%s", mark, name, mark)
	}
	return ExportInput{
		ProjectID: "proj-a",
		Environments: []domain.Environment{
			{ID: "env-child", Name: "Preview", Slug: "preview", ParentID: "env-root", VariableKeys: []string{"API_TOKEN"}},
			{ID: "env-root", Name: "Staging", Slug: "staging"},
		},
		JobGroups: []domain.JobGroup{
			{ID: "group-1", Slug: "reports", Name: "Reports", Description: "What finance reads"},
			{ID: "group-2", Slug: "other", Name: "Other"},
		},
		Jobs: []domain.Job{
			{
				ID: "job-1", Slug: "report", Name: "Report", Description: "Writes a report", EnvironmentID: "env-child", GroupID: "group-1",
				Enabled: false, ExecutionMode: domain.ExecutionModeWorker, Queue: "slow",
				EndpointURL: url("run"), FallbackEndpointURL: url("fallback"), WebhookURL: url("done"),
				EndpointSigningSecret: "signing-" + mark, WebhookSecret: "webhook-" + mark,
				Timezone: "Europe/Paris", ExecutionWindowCron: "* 8-18 * * *",
				PayloadSchema: json.RawMessage(`{"type":"object"}`), ResultSchema: json.RawMessage(`{"type":"array"}`),
				Tags: map[string]string{"team": "finance"}, DefaultRunMetadata: map[string]string{"source": "cron"},
				MaxAttempts: 7, TimeoutSecs: 61, RunTimeoutSecs: 3600, RunTTLSecs: 600,
				RetryStrategy: "custom", RetryDelaysSecs: []int{5, 10},
				RetryPolicy: &domain.RetryPolicy{
					Backoff: domain.RetryBackoffCustom, InitialDelaySecs: 2, MaxDelaySecs: 90, DelaysSecs: []int{3, 1}, JitterPct: new(0),
					RetryOn: []domain.FailureReason{domain.FailureReasonCrash}, GiveUpAfterSecs: 900, WindowCron: "* 1-5 * * *", WindowTimezone: "UTC",
				},
				RetryPriorityBoost: 5, PoisonPillThreshold: new(4), MaxConcurrency: 8, MaxConcurrencyPerKey: 2,
				RateLimitMax: 100, RateLimitWindowSecs: 60, DedupWindowSecs: 30, DebounceWindowSecs: 12, BatchWindowSecs: 13, BatchMaxSize: 14,
				VersionPolicy: domain.VersionPolicyLatest,
			},
			{ID: "job-2", Slug: "train", Name: "Train", Enabled: true, EndpointURL: "https://example.com/train", MaxAttempts: 3, TimeoutSecs: 300, RetryPriorityBoost: 1},
		},
		Pipelines: []domain.Pipeline{
			{
				ID: "pipe-1", Slug: "nightly", Name: "Nightly", Description: "Runs at night", EnvironmentID: "env-child", Enabled: false,
				Tags:        map[string]string{"team": "ops"},
				TimeoutSecs: 7200, MaxConcurrentRuns: 2, MaxParallelSteps: 3, UndoOnFailure: true, VersionPolicy: domain.VersionPolicyMinor,
			},
			{ID: "pipe-2", Slug: "child", Name: "Child", Enabled: true},
		},
		Steps: map[string][]domain.PipelineStep{
			"pipe-1": {
				{
					StepRef: "report", StepType: domain.PipelineStepTypeJob, JobID: "job-1", OnFailure: domain.Continue,
					Payload: json.RawMessage(`{"day":"today"}`), OutputTransform: "$.total", EventEmitKey: "report.done",
					RetryMaxAttempts: 4, RetryBackoff: domain.RetryBackoffFixed, RetryInitialDelaySecs: 5, RetryMaxDelaySecs: 50,
					TimeoutSecsOverride: 45, ExpectedDurationSecs: 20, ConcurrencyKey: "reports", ResourceClass: "large",
					CostGateThresholdMicrousd: 5_000_000_000, CostGateTimeoutSecs: 60, CostGateDefaultAction: "approve",
					StageNotifications: json.RawMessage(`{"on_start":true,"channels":[{"hook":"notify-` + mark + `"}]}`),
					CompensationJobID:  "job-2", CompensationTimeoutSecs: 70,
				},
				{
					StepRef: "ask", StepType: domain.PipelineStepTypeApproval, DependsOn: []string{"report"}, Condition: json.RawMessage(`{"if":"ok"}`),
					ApprovalTimeoutSecs: 80, ApprovalApprovers: []string{"user-2", "user-1"},
				},
				{
					StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, DependsOn: []string{"ask"}, EventKey: "paid",
					EventTimeoutSecs: 90, EventNotifyURL: url("event"), EventFilterExpr: json.RawMessage(`{"field":"amount"}`),
				},
				{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, DependsOn: []string{"wait"}, SleepDurationSecs: 15},
				{StepRef: "nested", StepType: domain.PipelineStepTypeSubPipeline, DependsOn: []string{"nap"}, SubPipelineID: "pipe-2", MaxNestingDepth: 2},
			},
			"pipe-2": {{StepRef: "train", StepType: domain.PipelineStepTypeJob, JobID: "job-2"}},
		},
		Subscriptions: []domain.WebhookSubscription{{
			WebhookURL: url("sub"), EventTypes: []string{"run.failed"}, Secret: "sub-" + mark, PreviousSecret: "old-" + mark, Active: false,
			Kinds: []domain.RunKind{domain.RunKindWorkflow, domain.RunKindJob}, TopLevelOnly: true,
		}},
		Workflows: []domain.Workflow{{ID: "w-1", Slug: "onboarding", EnvironmentID: "env-child", Current: domain.WorkflowVersion{CodeVersion: "v1"}}},
		Schedules: []domain.Schedule{
			{
				ID: "s-1", TargetKind: domain.ScheduleTargetWorkflow, TargetID: "w-1", Name: "nightly", Cron: "@daily", Timezone: "Europe/Paris",
				OverlapPolicy: domain.OverlapPolicyCancelRunning, Payload: json.RawMessage(`{"day":"today"}`),
			},
			{ID: "s-2", TargetKind: domain.ScheduleTargetJob, TargetID: "job-2", Name: "nightly", Cron: "@daily", OverlapPolicy: domain.OverlapPolicyAllow},
		},
		JobIDToSlug: map[string]string{"job-1": "report", "job-2": "train"},
	}
}

// settingsOf lists one spec of each kind, with the path of its diff entry.
func settingsOf(b *Bundle) map[string][]any {
	r := &b.Resources
	settings := map[string][]any{
		"resources.environments[0]":          {&r.Environments[0]},
		"resources.job_groups[0]":            {&r.JobGroups[0]},
		"resources.jobs[0]":                  {&r.Jobs[0], r.Jobs[0].RetryPolicy},
		"resources.pipelines[0]":             {&r.Pipelines[0]},
		"resources.webhook_subscriptions[0]": {&r.WebhookSubscriptions[0]},
		"resources.schedules[0]":             {&r.Schedules[0]},
	}
	for i := range r.Pipelines[0].Steps {
		settings["resources.pipelines[0]"] = append(settings["resources.pipelines[0]"], &r.Pipelines[0].Steps[i])
	}
	return settings
}

func jsonName(field reflect.StructField) string {
	name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
	return name
}

func TestBUN001_TheFixtureSetsEverySetting(t *testing.T) {
	t.Parallel()

	job, pipeline, step, schedule := JobSpec{}, PipelineSpec{}, PipelineStepSpec{}, ScheduleSpec{}
	fillJob(&job)
	fillPipeline(&pipeline)
	fillStep(&step)
	fillSchedule(&schedule)
	defaults := map[reflect.Type]any{
		reflect.TypeFor[JobSpec](): job, reflect.TypeFor[PipelineSpec](): pipeline, reflect.TypeFor[PipelineStepSpec](): step,
		reflect.TypeFor[ScheduleSpec](): schedule,
	}

	set, all := map[string]bool{}, map[string]bool{}
	for _, specs := range settingsOf(mustExport(t, everySetting("secret"))) {
		for _, spec := range specs {
			value := reflect.ValueOf(spec).Elem()
			for i := range value.NumField() {
				name := value.Type().Name() + "." + value.Type().Field(i).Name
				all[name] = true
				usual := reflect.Zero(value.Field(i).Type()).Interface()
				if d, ok := defaults[value.Type()]; ok {
					usual = reflect.ValueOf(d).Field(i).Interface()
				}
				if !value.Field(i).IsZero() && !reflect.DeepEqual(value.Field(i).Interface(), usual) {
					set[name] = true
				}
			}
		}
	}
	// A standard environment is made by the server and never compared.
	delete(all, "EnvironmentSpec.IsStandard")
	assert.Equal(t, all, set, "a new setting needs a value in everySetting, or the round trip does not prove it")
}

func TestBUN001_EverySettingSurvivesTheRoundTrip(t *testing.T) {
	t.Parallel()

	in := everySetting("secret")
	b := mustReadBack(t, mustExport(t, in))
	b.FillDefaults(Defaults{JobMaxAttempts: 3, JobTimeoutSecs: 300})
	require.NoError(t, Check(b))
	diff := mustDiff(t, b, mustSnapshot(t, in))
	require.Len(t, diff, b.Resources.Count())
	for _, entry := range diff {
		assert.Equal(t, DiffSkip, entry.Action, "%s: %v", entry.Path, entry.Fields)
		assert.Empty(t, entry.NeedsValue, entry.Path)
		assert.Equal(t, entry.CurrentDigest, entry.DesiredDigest, entry.Path)
	}
}

// otherValue changes one field to another value the project accepts.
func otherValue(t *testing.T, name string, field reflect.Value) {
	t.Helper()
	switch name {
	case "parent_slug":
		field.SetString("")
		return
	case "environment_slug":
		field.SetString("staging")
		return
	case "group_slug":
		field.SetString("other")
		return
	case "job_slug":
		field.SetString("train")
		return
	case "undo_job_slug":
		field.SetString("report")
		return
	case "sub_pipeline_slug":
		field.SetString("")
		return
	}
	if strings.HasSuffix(name, "_url") {
		field.SetString("https://new.example.com/hook?token=new-secret")
		return
	}
	switch value := field.Addr().Interface().(type) {
	case *JSONValue:
		*value = JSONValue(`{"changed":true}`)
	case *map[string]string:
		*value = map[string]string{"API_TOKEN": "new-secret"}
	case *[]string:
		*value = append(*value, "zz-new")
	case *[]domain.RunKind:
		*value = (*value)[:1]
	case *[]int:
		*value = append(*value, 99)
	case *string:
		*value += "x"
	case *bool:
		*value = !*value
	case *int:
		*value++
	case *int64:
		*value++
	case **bool:
		*value = new(!**value)
	case **int:
		*value = new(**value + 1)
	default:
		require.Failf(t, "no other value", "%s has the type %s", name, field.Type())
	}
}

func TestBUN041_EachChangedSettingIsNamed(t *testing.T) {
	t.Parallel()

	// These name a resource, or are no content of it.
	skipped := map[string]string{
		"slug": "identity", "step_ref": "identity", "url": "identity",
		"has_endpoint_signing_secret": "says which secrets exist", "has_webhook_secret": "says which secrets exist",
		"is_standard":  "a standard environment is never changed",
		"retry_policy": "its own fields are changed one by one", "steps": "each step is changed field by field",
	}
	in := everySetting("secret")
	written, err := MarshalYAML(mustExport(t, in))
	require.NoError(t, err)
	current := mustSnapshot(t, in)
	original, err := UnmarshalYAML(written)
	require.NoError(t, err)

	tried := 0
	for path, specs := range settingsOf(original) {
		for at, spec := range specs {
			fields := reflect.TypeOf(spec).Elem()
			for i := range fields.NumField() {
				name := jsonName(fields.Field(i))
				if skipped[name] != "" {
					continue
				}
				if _, ok := spec.(*ScheduleSpec); ok && slices.Contains([]string{"target_kind", "target_slug", "environment_slug", "name"}, name) {
					continue // Together they are the identity of a schedule.
				}
				b, err := UnmarshalYAML(written)
				require.NoError(t, err)
				changed := settingsOf(b)[path][at]
				target := reflect.ValueOf(changed).Elem().Field(i)
				// A step leaves out what its type does not use. One step of the fixture has the field.
				if _, ok := changed.(*PipelineStepSpec); ok && target.IsZero() {
					continue
				}
				otherValue(t, name, target)
				want := name
				switch changed := changed.(type) {
				case *RetryPolicySpec:
					want = "retry_policy"
				case *PipelineStepSpec:
					want = "steps." + changed.StepRef + "." + name
				}
				updates := map[string][]string{}
				for _, entry := range mustDiff(t, b, current) {
					if entry.Action != DiffSkip {
						updates[entry.Path] = entry.Fields
					}
				}
				assert.Equal(t, map[string][]string{path: {want}}, updates)
				tried++
			}
		}
	}
	assert.Greater(t, tried, 90)
}

func TestBUN041_AddedAndRemovedStepsAreNamed(t *testing.T) {
	t.Parallel()

	in := everySetting("secret")
	b := mustExport(t, in)
	steps := b.Resources.Pipelines[0].Steps
	steps[4].StepRef = "renamed"
	for _, entry := range mustDiff(t, b, mustSnapshot(t, in)) {
		if entry.Slug == "nightly" {
			assert.Equal(t, []string{"steps.nested", "steps.renamed"}, entry.Fields)
		}
	}
}

func TestBUN014_NoSettingLeaksASecret(t *testing.T) {
	t.Parallel()

	const mark = "qz7secret"
	in := everySetting(mark)
	b := mustExport(t, in)
	var shown []string
	show := func(value any) {
		encoded, err := json.Marshal(value)
		require.NoError(t, err)
		shown = append(shown, string(encoded), fmt.Sprintf("%v %+v", value, value))
	}
	document, err := MarshalYAML(b)
	require.NoError(t, err)
	shown = append(shown, string(document))
	show(b)

	full := &Bundle{Resources: *mustSnapshot(t, in)}
	show(mustDiff(t, b, mustSnapshot(t, in)))
	show(mustDiff(t, full, mustSnapshot(t, everySetting("another"))))
	show(mustDiff(t, full, &Resources{Workflows: full.Resources.Workflows}))

	// The same bundle with references to nothing and circles, so that each field is next to a problem.
	broken := &Bundle{Resources: *mustSnapshot(t, in)}
	broken.Resources.JobGroups, broken.Resources.Environments = nil, nil
	broken.Resources.Jobs[0].RetryPolicy.Backoff = "never"
	broken.Resources.Pipelines[0].Steps[0].DependsOn = []string{"nested"}
	for _, err := range []error{Check(broken), func() error { _, err := Diff(broken, &Resources{}); return err }()} {
		shown = append(shown, requireInvalid(t, err).Error())
		show(requireInvalid(t, err).Problems)
	}
	for _, text := range shown {
		assert.NotContains(t, text, mark)
	}

	t.Run("BUN-053 a change that the diff hides changes the checksum", func(t *testing.T) {
		t.Parallel()
		first, second := mustDiff(t, b, mustSnapshot(t, in)), mustDiff(t, b, mustSnapshot(t, everySetting("another")))
		assert.Equal(t, first[0].CurrentDigest, second[0].CurrentDigest)
		assert.NotEqual(t, mustChecksum(t, first), mustChecksum(t, second))
		stale, err := Stale(testKey, "project", mustChecksum(t, first), second)
		require.NoError(t, err)
		for _, i := range stale {
			assert.Contains(t, []string{KindJob, KindPipeline, KindWebhookSubscription}, second[i].ResourceType)
		}
	})
}

func entryOf(t *testing.T, diff []DiffEntry, path string) DiffEntry {
	t.Helper()
	for i := range diff {
		if diff[i].Path == path {
			return diff[i]
		}
	}
	require.Failf(t, "no entry", "for %s", path)
	return DiffEntry{}
}

func TestBUN057_SecretsOfANewProjectNeedAValue(t *testing.T) {
	t.Parallel()

	b := mustExport(t, everySetting("secret"))
	b.Resources.WebhookSubscriptions = nil
	empty := &Resources{Workflows: b.Resources.Workflows}
	diff := mustDiff(t, b, empty)
	assert.Equal(t, []string{"endpoint_url", "fallback_endpoint_url", "webhook_url", "webhook_secret"},
		entryOf(t, diff, "resources.jobs[0]").NeedsValue, "the server makes the signing secret of a new job")
	assert.Equal(t, []string{"steps.report.stage_notifications", "steps.wait.event_notify_url"},
		entryOf(t, diff, "resources.pipelines[0]").NeedsValue)

	t.Run("BUN-057 a new job that calls a redacted endpoint_url is refused", func(t *testing.T) {
		t.Parallel()
		b := mustExport(t, everySetting("secret"))
		b.Resources.WebhookSubscriptions = nil
		for _, mode := range []string{"", "http"} {
			b.Resources.Jobs[0].ExecutionMode = mode
			_, err := Diff(b, empty)
			found := problemsOf(t, err)
			assert.Len(t, found, 1)
			assert.Contains(t, found["resources.jobs[0].endpoint_url"], "write the full URL")
		}
	})
}

func TestBUN057_SigningSecretIsAskedForOnlyWhenNeeded(t *testing.T) {
	t.Parallel()

	job := func(mode string, has bool) JobSpec {
		return JobSpec{Slug: "a", EndpointURL: "https://example.com", ExecutionMode: mode, HasEndpointSigningSecret: has}
	}
	for name, tc := range map[string]struct {
		desired JobSpec
		stored  []JobSpec
		want    []string
	}{
		"a new job gets one from the server":      {job("http", true), nil, nil},
		"a stored job without one":                {job("http", true), []JobSpec{job("http", false)}, []string{"endpoint_signing_secret"}},
		"a stored job with one":                   {job("", true), []JobSpec{job("http", true)}, nil},
		"a job of a worker is not signed":         {job("worker", true), []JobSpec{job("worker", false)}, nil},
		"a bundle that says nothing asks nothing": {job("http", false), []JobSpec{job("http", true)}, nil},
	} {
		t.Run("BUN-057 "+name, func(t *testing.T) {
			t.Parallel()
			diff := mustDiff(t, &Bundle{Resources: Resources{Jobs: []JobSpec{tc.desired}}}, &Resources{Jobs: tc.stored})
			assert.Equal(t, tc.want, diff[0].NeedsValue)
			if tc.stored != nil && tc.desired.ExecutionMode != "" {
				assert.Equal(t, DiffSkip, diff[0].Action)
			}
		})
	}
}

func TestBUN044_RedactedSettingsKeepTheStoredValue(t *testing.T) {
	t.Parallel()

	in := everySetting("secret")
	b := mustExport(t, in)
	b.Resources.Jobs[0].FallbackEndpointURL = "https://else.example.com/?token=" + RedactedPlaceholder
	step := &b.Resources.Pipelines[0].Steps[0]
	step.StageNotifications = JSONValue(`{"on_start":false,"channels":[{"hook":"` + RedactedPlaceholder + `"},{"hook":"` + RedactedPlaceholder + `"}]}`)
	diff := mustDiff(t, b, mustSnapshot(t, in))
	job, pipeline := entryOf(t, diff, "resources.jobs[0]"), entryOf(t, diff, "resources.pipelines[0]")
	assert.Equal(t, DiffSkip, job.Action, "a URL nobody can complete is never written")
	assert.Equal(t, []string{"fallback_endpoint_url"}, job.NeedsValue)
	assert.Equal(t, DiffSkip, pipeline.Action)
	assert.Equal(t, []string{"steps.report.stage_notifications"}, pipeline.NeedsValue)

	step.StageNotifications = JSONValue(`{"on_start":false,"channels":[{"hook":"` + RedactedPlaceholder + `"}]}`)
	pipeline = entryOf(t, mustDiff(t, b, mustSnapshot(t, in)), "resources.pipelines[0]")
	assert.Equal(t, []string{"steps.report.stage_notifications"}, pipeline.Fields, "the rest of the value still changes")
	assert.Empty(t, pipeline.NeedsValue)
}

func TestBUN041_OmittedSettingsMeanTheDefault(t *testing.T) {
	t.Parallel()

	job, pipeline, step := domain.NewJobDefaults(), domain.NewPipelineDefaults(), domain.NewPipelineStepDefaults()
	job.ID, job.Slug, job.Name, job.EndpointURL, job.MaxAttempts, job.TimeoutSecs = "j", "a", "A", "https://example.com", 3, 300
	job.RetryPolicy = &domain.RetryPolicy{}
	pipeline.ID, pipeline.Slug, pipeline.Name = "p", "p", "P"
	step.StepRef, step.JobID = "one", "j"
	current := mustSnapshot(t, ExportInput{
		Jobs: []domain.Job{job}, Pipelines: []domain.Pipeline{pipeline}, Steps: map[string][]domain.PipelineStep{"p": {step}},
		Subscriptions: []domain.WebhookSubscription{{WebhookURL: "https://h.example.com", EventTypes: []string{"run.failed"}, Active: true}},
		JobIDToSlug:   map[string]string{"j": "a"},
	})
	b, err := UnmarshalYAML([]byte(`version: "2"
resources:
  jobs: [{slug: a, name: A, endpoint_url: "https://example.com"}]
  pipelines: [{slug: p, name: P, steps: [{step_ref: one, job_slug: a}]}]
  webhook_subscriptions: [{url: "https://h.example.com", events: [run.failed]}]
`))
	require.NoError(t, err)
	b.FillDefaults(Defaults{JobMaxAttempts: 3, JobTimeoutSecs: 300})
	for _, entry := range mustDiff(t, b, current) {
		assert.Equal(t, DiffSkip, entry.Action, "%s %v", entry.Path, entry.Fields)
	}
	assert.Equal(t, new(1), b.Resources.Jobs[0].RetryPriorityBoost)

	b.Resources.Jobs[0].RetryPriorityBoost = new(0)
	assert.Equal(t, []string{"retry_priority_boost"}, mustDiff(t, b, current)[0].Fields, "0 is a setting and not the default")
}

func TestBUN034_CirclesNameTheirPath(t *testing.T) {
	t.Parallel()

	sub := func(slug string, starts ...string) PipelineSpec {
		p := PipelineSpec{Slug: slug, Steps: []PipelineStepSpec{{StepRef: "first"}}}
		for i, to := range starts {
			p.Steps = append(p.Steps, PipelineStepSpec{StepRef: fmt.Sprintf("sub-%d", i), StepType: "sub_pipeline", SubPipelineSlug: to})
		}
		return p
	}
	step := func(ref string, after ...string) PipelineStepSpec {
		return PipelineStepSpec{StepRef: ref, DependsOn: after}
	}
	steps := func(steps ...PipelineStepSpec) []PipelineSpec { return []PipelineSpec{{Slug: "p", Steps: steps}} }

	for name, tc := range map[string]struct {
		pipelines     []PipelineSpec
		path, message string
	}{
		"BUN-034 steps that wait for each other": {
			steps(step("a"), step("b", "a", "d"), step("c", "b"), step("d", "c")),
			"resources.pipelines[0].steps[1].depends_on",
			"makes a circle of steps: resources.pipelines[0].steps[1], resources.pipelines[0].steps[3], resources.pipelines[0].steps[2]",
		},
		"BUN-034 a step that waits for itself": {
			steps(step("a", "a")), "resources.pipelines[0].steps[0].depends_on", "names the step itself",
		},
		"BUN-034 a step that waits for nothing the pipeline has": {
			steps(step("a"), step("b", "gone")), "resources.pipelines[0].steps[1].depends_on", "names a step the pipeline does not have",
		},
		"BUN-034 two steps with one ref": {
			steps(step("a"), step("a")), "resources.pipelines[0].steps[1].step_ref", "is already used by another step",
		},
		"BUN-034 pipelines that start each other": {
			[]PipelineSpec{sub("x", "y"), sub("y", "z"), sub("z", "leaf", "y"), sub("leaf")},
			"resources.pipelines[1].steps[1].sub_pipeline_slug",
			"makes a circle of pipelines: resources.pipelines[1].steps[1], resources.pipelines[2].steps[2]",
		},
		"BUN-034 a pipeline that starts itself": {
			[]PipelineSpec{sub("x", "x")},
			"resources.pipelines[0].steps[1].sub_pipeline_slug",
			"makes a circle of pipelines: resources.pipelines[0].steps[1]",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := Check(&Bundle{Resources: Resources{Pipelines: tc.pipelines}})
			assert.Equal(t, map[string]string{tc.path: tc.message}, problemsOf(t, err))
		})
	}

	t.Run("BUN-034 a long circle is cut", func(t *testing.T) {
		t.Parallel()
		long := make([]PipelineStepSpec, 50)
		for i := range long {
			long[i] = step(strconv.Itoa(i), strconv.Itoa((i+1)%len(long)))
		}
		found := problemsOf(t, Check(&Bundle{Resources: Resources{Pipelines: steps(long...)}}))
		message := found["resources.pipelines[0].steps[0].depends_on"]
		assert.Equal(t, maxCirclePlaces, strings.Count(message, "steps["))
		assert.True(t, strings.HasSuffix(message, "..."), message)
	})
}

func TestBUN043_SubPipelinesAndGroupsComeFirst(t *testing.T) {
	t.Parallel()

	b := mustExport(t, everySetting("secret"))
	diff := mustDiff(t, b, mustSnapshot(t, everySetting("secret")))
	got := make([]string, len(diff))
	for i := range diff {
		got[i] = diff[i].ResourceType + " " + diff[i].Slug
	}
	assert.Equal(t, []string{
		"environment staging", "environment preview", "job_group reports", "job_group other", "job report", "job train",
		"pipeline child", "pipeline nightly", got[8], "workflow onboarding",
		"schedule workflow/preview/onboarding/nightly", "schedule job/train/nightly",
	}, got)

	circle := []PipelineSpec{{Slug: "free"}, {Slug: "x", Steps: []PipelineStepSpec{{SubPipelineSlug: "x"}}}}
	assert.Len(t, mustDiff(t, &Bundle{Resources: Resources{Pipelines: circle}}, &Resources{}), 2, "a circle loses no pipeline")
}

func TestBUN035_CheckReadsTheNewSettings(t *testing.T) {
	t.Parallel()

	err := Check(&Bundle{Resources: Resources{
		JobGroups: []JobGroupSpec{{Slug: "g"}, {Slug: "g"}, {Slug: "a/b"}},
		Jobs: []JobSpec{
			{Slug: "window", ExecutionWindowCron: "nope"},
			{Slug: "result", ResultSchema: JSONValue(`{"type":"strng"}`)},
			{Slug: "policy", RetryPolicy: &RetryPolicySpec{Backoff: "never"}},
			{Slug: "reason", RetryPolicy: &RetryPolicySpec{RetryOn: []string{"bad luck"}}},
		},
	}})
	found := problemsOf(t, err)
	assert.Len(t, found, 6)
	for _, path := range []string{
		"resources.job_groups[1].slug", "resources.job_groups[2].slug", "resources.jobs[0].run_window_cron",
		"resources.jobs[1].result_schema", "resources.jobs[2].retry_policy", "resources.jobs[3].retry_policy",
	} {
		assert.Contains(t, found, path)
	}
}

func TestBUN005_ReferenceOutsideTheExportFailsIt(t *testing.T) {
	t.Parallel()

	for field, in := range map[string]ExportInput{
		"group_slug":       {Jobs: []domain.Job{{Slug: "a", GroupID: "gone"}}},
		"environment_slug": {Pipelines: []domain.Pipeline{{Slug: "a", EnvironmentID: "gone"}}},
		"steps.s.sub_pipeline_slug": {
			Pipelines: []domain.Pipeline{{ID: "p", Slug: "a"}},
			Steps:     map[string][]domain.PipelineStep{"p": {{StepRef: "s", SubPipelineID: "gone"}}},
		},
	} {
		_, err := Export(in)
		var missing *MissingReferenceError
		require.ErrorAs(t, err, &missing, field)
		assert.Equal(t, field, missing.Field)
		assert.Equal(t, "a", missing.Slug)
		assert.Equal(t, "gone", missing.ID)
	}

	_, err := Export(ExportInput{
		Pipelines: []domain.Pipeline{{ID: "p", Slug: "a"}},
		Steps:     map[string][]domain.PipelineStep{"p": {{StepRef: "s", CompensationJobID: "gone"}}},
	})
	var missing *MissingJobSlugError
	require.ErrorAs(t, err, &missing)
	assert.Equal(t, "gone", missing.JobID)
}

func TestDiffRefusesANewReferenceToNothing(t *testing.T) {
	t.Parallel()

	_, err := Diff(&Bundle{Resources: Resources{
		Jobs: []JobSpec{{Slug: "a", GroupSlug: "gone"}, {Slug: "b", GroupSlug: "stored"}},
		Pipelines: []PipelineSpec{{Slug: "p", EnvironmentSlug: "gone", Steps: []PipelineStepSpec{
			{StepRef: "one", SubPipelineSlug: "gone", CompensationJobSlug: "gone"}, {StepRef: "two", SubPipelineSlug: "stored"},
		}}},
	}}, &Resources{JobGroups: []JobGroupSpec{{Slug: "stored"}}, Pipelines: []PipelineSpec{{Slug: "stored"}}})
	found := problemsOf(t, err)
	assert.Len(t, found, 4)
	for _, path := range []string{
		"resources.jobs[0].group_slug", "resources.pipelines[0].environment_slug",
		"resources.pipelines[0].steps[0].sub_pipeline_slug", "resources.pipelines[0].steps[0].undo_job_slug",
	} {
		assert.Contains(t, found, path)
	}
}

func TestBUN011_OneSubscriptionForEachURL(t *testing.T) {
	t.Parallel()

	b := mustExport(t, ExportInput{Subscriptions: []domain.WebhookSubscription{
		{WebhookURL: "https://h/1", EventTypes: []string{"old"}},
		{WebhookURL: "https://h/1", EventTypes: []string{"live"}, Active: true},
		{WebhookURL: "https://h/1", EventTypes: []string{"older"}},
		{WebhookURL: "https://h/2", EventTypes: []string{"newest"}},
		{WebhookURL: "https://h/2", EventTypes: []string{"oldest"}},
	}})
	assert.Equal(t, []WebhookSubscriptionSpec{
		{URL: "https://h/1", Events: []string{"live"}, Enabled: new(true)},
		{URL: "https://h/2", Events: []string{"newest"}, Enabled: new(false)},
	}, b.Resources.WebhookSubscriptions)
}

// Both formats are one format: a key means the same in YAML and in JSON.
func TestBUN024_YAMLAndJSONNamesAreTheSame(t *testing.T) {
	t.Parallel()

	for _, spec := range []reflect.Type{
		reflect.TypeFor[Bundle](), reflect.TypeFor[Resources](), reflect.TypeFor[JobSpec](), reflect.TypeFor[RetryPolicySpec](),
		reflect.TypeFor[JobGroupSpec](), reflect.TypeFor[PipelineSpec](), reflect.TypeFor[PipelineStepSpec](),
		reflect.TypeFor[EnvironmentSpec](), reflect.TypeFor[WebhookSubscriptionSpec](), reflect.TypeFor[WorkflowSpec](),
	} {
		for field := range spec.Fields() {
			assert.Equal(t, field.Tag.Get("json"), field.Tag.Get("yaml"), "%s.%s", spec.Name(), field.Name)
			assert.NotEmpty(t, jsonName(field), "%s.%s", spec.Name(), field.Name)
		}
	}
}

// BUN-011: the filter of a subscription says which runs it hears of, so a bundle compares it by what it means.
func TestBUN011_TheFilterOfASubscription(t *testing.T) {
	t.Parallel()
	stored := func(kinds ...domain.RunKind) ExportInput {
		return ExportInput{Subscriptions: []domain.WebhookSubscription{{
			WebhookURL: "https://h/1", EventTypes: []string{"run.failed"}, Kinds: kinds, Active: true,
		}}}
	}
	desired := func(top bool, kinds ...domain.RunKind) *Bundle {
		b := mustExport(t, stored(kinds...))
		b.Resources.WebhookSubscriptions[0].TopLevelOnly = top
		return b
	}
	for _, tc := range []struct {
		name   string
		bundle *Bundle
		stored ExportInput
		fields []string
	}{
		{"the order of kinds and a repeated kind are no change", desired(false, domain.RunKindWorkflow, domain.RunKindJob, domain.RunKindJob), stored(domain.RunKindJob, domain.RunKindWorkflow), nil},
		{"every kind named is the same as none named", desired(false, domain.RunKinds()...), stored(), nil},
		{"fewer kinds", desired(false, domain.RunKindJob), stored(), []string{"kinds"}},
		{"only runs that nothing started", desired(true), stored(), []string{"top_level_only"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, Check(tc.bundle))
			diff := mustDiff(t, tc.bundle, mustSnapshot(t, tc.stored))
			require.Len(t, diff, 1)
			assert.ElementsMatch(t, tc.fields, diff[0].Fields)
		})
	}

	t.Run("an unknown kind is refused at its place", func(t *testing.T) {
		t.Parallel()
		err := Check(desired(false, domain.RunKindJob, "batch"))
		var invalid *InvalidError
		require.ErrorAs(t, err, &invalid)
		assert.Contains(t, err.Error(), "resources.webhook_subscriptions[0].kinds[1]")
	})
}
