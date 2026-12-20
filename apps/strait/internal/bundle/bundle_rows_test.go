package bundle

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestBUN005_PipelineStepsKeepTheirFields(t *testing.T) {
	t.Parallel()

	pipelines := []domain.Pipeline{{ID: "wf-1", Slug: "release", Name: "Release", MaxConcurrentRuns: 2}}
	steps := map[string][]domain.PipelineStep{
		"wf-1": {
			{StepRef: "build", JobID: "j-build", DependsOn: []string{}, OnFailure: domain.FailurePolicy("fail")},
			{StepRef: "test", JobID: "j-test", DependsOn: []string{"build"}, Condition: json.RawMessage(`{"if":"ok"}`), OnFailure: domain.FailurePolicy("continue")},
			{StepRef: "ship", JobID: "j-ship", DependsOn: []string{"build", "test"}, OnFailure: domain.FailurePolicy("fail")},
		},
	}
	slugs := map[string]string{"j-build": "build-job", "j-test": "test-job", "j-ship": "ship-job"}

	b, err := ExportBundle("proj-1", nil, pipelines, steps, nil, slugs, nil)
	require.NoError(t, err)

	require.Len(t, b.Resources.Pipelines, 1)
	got := b.Resources.Pipelines[0].Steps
	require.Len(t, got, 3)

	assert.Equal(t, "build", got[0].StepRef)
	assert.Equal(t, "build-job", got[0].JobSlug)
	assert.Empty(t, got[0].DependsOn)
	assert.Equal(t, "fail", got[0].OnFailure)

	assert.Equal(t, "test-job", got[1].JobSlug)
	assert.Equal(t, []string{"build"}, got[1].DependsOn)
	assert.JSONEq(t, `{"if":"ok"}`, string(got[1].Condition))
	assert.Equal(t, "continue", got[1].OnFailure)

	assert.Equal(t, "ship-job", got[2].JobSlug)
	assert.Equal(t, []string{"build", "test"}, got[2].DependsOn)
}

func TestBUN006_StepWithoutJobSlugFailsTheExport(t *testing.T) {
	t.Parallel()

	pipelines := []domain.Pipeline{{ID: "wf-1", Slug: "release", Name: "Release"}}
	for name, slugs := range map[string]map[string]string{
		"BUN-006 job id absent from the slug map": {},
		"BUN-006 job id mapped to an empty slug":  {"j-gone": ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			steps := map[string][]domain.PipelineStep{
				"wf-1": {
					{StepRef: "ok", JobID: "j-ok"},
					{StepRef: "orphan", JobID: "j-gone"},
				},
			}
			slugs["j-ok"] = "ok-job"
			b, err := ExportBundle("proj-1", nil, pipelines, steps, nil, slugs, nil)
			require.Nil(t, b)

			var missing *MissingJobSlugError
			require.ErrorAs(t, err, &missing)
			assert.Equal(t, "release", missing.PipelineSlug)
			assert.Equal(t, "orphan", missing.StepRef, "the error names the step")
			assert.Equal(t, "j-gone", missing.JobID)
			assert.Contains(t, err.Error(), "orphan")
		})
	}

	t.Run("BUN-006 a nil slug map fails on the first step with a job", func(t *testing.T) {
		t.Parallel()
		steps := map[string][]domain.PipelineStep{"wf-1": {{StepRef: "first", JobID: "j-1"}}}
		_, err := ExportBundle("proj-1", nil, pipelines, steps, nil, nil, nil)
		var missing *MissingJobSlugError
		require.ErrorAs(t, err, &missing)
		assert.Equal(t, "first", missing.StepRef)
	})

	t.Run("BUN-006 a step with no job at all is not an error", func(t *testing.T) {
		t.Parallel()
		steps := map[string][]domain.PipelineStep{"wf-1": {{StepRef: "approve"}}}
		b, err := ExportBundle("proj-1", nil, pipelines, steps, nil, nil, nil)
		require.NoError(t, err)
		assert.Empty(t, b.Resources.Pipelines[0].Steps[0].JobSlug)
	})
}

func TestBUN011_BundleCarriesEnvironmentsAndSubscriptions(t *testing.T) {
	t.Parallel()

	b, err := Export(ExportInput{
		ProjectID: "proj-1",
		Environments: []domain.Environment{
			{Name: "Production", Slug: "production", VariableKeys: []string{"DB_URL"}},
		},
		Subscriptions: []domain.WebhookSubscription{
			{WebhookURL: "https://hooks.example.com/a", EventTypes: []string{"run.completed", "run.failed"}, Secret: "whsec_live", Active: true},
			{WebhookURL: "https://hooks.example.com/off", EventTypes: []string{"run.failed"}, Active: false},
		},
	})
	require.NoError(t, err)

	require.Len(t, b.Resources.Environments, 1)
	assert.Equal(t, "production", b.Resources.Environments[0].Slug)
	require.Len(t, b.Resources.WebhookSubscriptions, 2)
	assert.Equal(t, "https://hooks.example.com/a", b.Resources.WebhookSubscriptions[0].URL)
	assert.Equal(t, []string{"run.completed", "run.failed"}, b.Resources.WebhookSubscriptions[0].Events)
	assert.True(t, b.Resources.WebhookSubscriptions[0].IsEnabled())
	assert.False(t, b.Resources.WebhookSubscriptions[1].IsEnabled(), "an inactive subscription stays inactive")

	data, err := MarshalYAML(b)
	require.NoError(t, err)
	assert.NotContains(t, string(data), "whsec_live", "the signing secret is never exported")
}

func TestBUN013_VariableValuesNeverReachTheSerializedBundle(t *testing.T) {
	t.Parallel()

	b, err := Export(ExportInput{
		ProjectID: "proj-1",
		Jobs:      []domain.Job{{Slug: "j", Name: "J", WebhookSecret: "job-signing-secret"}},
		Environments: []domain.Environment{
			{Name: "Prod", Slug: "prod", VariableKeys: []string{"API_TOKEN", "EMPTY"}},
			{Name: "None", Slug: "none"},
		},
	})
	require.NoError(t, err)

	yamlData, err := MarshalYAML(b)
	require.NoError(t, err)
	jsonData, err := json.Marshal(b)
	require.NoError(t, err)
	for _, secret := range []string{"tok-9f8e7d", "job-signing-secret"} {
		assert.NotContains(t, string(yamlData), secret)
		assert.NotContains(t, string(jsonData), secret)
	}

	vars := b.Resources.Environments[0].Variables
	assert.Equal(t, RedactedPlaceholder, vars["API_TOKEN"])
	assert.Equal(t, RedactedPlaceholder, vars["EMPTY"], "an empty value is still replaced, so the bundle does not reveal which are set")
	assert.Nil(t, b.Resources.Environments[1].Variables, "no variables stays nil")
}

func TestBUN015_WebhookURLRedaction(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		in   string
		want string
	}{
		{"BUN-015 a plain URL is kept", "https://hooks.example.com/notify", "https://hooks.example.com/notify"},
		{"BUN-015 an empty URL stays empty", "", ""},
		{"BUN-015 query values are replaced and keys and order kept", "https://hooks.example.com/n?token=abc123&team=ops&flag", "https://hooks.example.com/n?token=%3CREDACTED%3E&team=%3CREDACTED%3E&%3CREDACTED%3E"},
		{"BUN-015 a user and a password in the URL are replaced", "https://abc123:hunter2@hooks.example.com/n", "https://%3CREDACTED%3E:%3CREDACTED%3E@hooks.example.com/n"},
		{"BUN-015 a user without a password is replaced", "https://abc123@hooks.example.com/n", "https://%3CREDACTED%3E@hooks.example.com/n"},
		{"BUN-015 a query part without a key is replaced", "https://hooks.example.com/n?abc123", "https://hooks.example.com/n?%3CREDACTED%3E"},
		{"BUN-015 the token of a Slack webhook is replaced", "https://hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/abc123XYZxyz", "https://hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/%3CREDACTED%3E"},
		{"BUN-015 a token in the path is replaced", "https://hooks.example.com/ghp_abc123abc123abc123abc123/run", "https://hooks.example.com/%3CREDACTED%3E/run"},
		{"BUN-015 an escaped token in the path is replaced", "https://hooks.example.com/ghp%5Fabc123abc123abc123abc123/a%2Fb", "https://hooks.example.com/%3CREDACTED%3E/a%2Fb"},
		{"BUN-015 a redacted URL stays as it is", "https://%3CREDACTED%3E@hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/%3CREDACTED%3E?%3CREDACTED%3E", "https://%3CREDACTED%3E@hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/%3CREDACTED%3E?%3CREDACTED%3E"},
		{"BUN-015 a fragment is dropped", "https://hooks.example.com/n#secret", "https://hooks.example.com/n"},
		{"BUN-015 a URL that does not parse is replaced whole", "://not a url?token=abc", RedactedPlaceholder},
		{"BUN-015 a relative reference is replaced whole", "/hook?token=abc", RedactedPlaceholder},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := RedactWebhookURL(tc.in)
			assert.Equal(t, tc.want, got)
			assert.NotContains(t, got, "abc123")
			assert.NotContains(t, got, "hunter2")
		})
	}

	t.Run("BUN-015 job and subscription URLs are redacted in the export", func(t *testing.T) {
		t.Parallel()
		b, err := Export(ExportInput{
			Jobs:          []domain.Job{{Slug: "j", WebhookURL: "https://h.example.com/x?key=s3cret"}},
			Subscriptions: []domain.WebhookSubscription{{WebhookURL: "https://h.example.com/y?sig=s3cret", EventTypes: []string{"run.failed"}, Active: true}},
		})
		require.NoError(t, err)
		data, err := MarshalYAML(b)
		require.NoError(t, err)
		assert.NotContains(t, string(data), "s3cret")
		assert.Contains(t, b.Resources.Jobs[0].WebhookURL, "key=")
	})
}

func TestBUN044_SubscriptionsMatchByURL(t *testing.T) {
	t.Parallel()

	bundleOf := func(specs ...WebhookSubscriptionSpec) *Bundle {
		return &Bundle{Resources: Resources{WebhookSubscriptions: specs}}
	}

	t.Run("BUN-044 the event types are content", func(t *testing.T) {
		t.Parallel()
		current := &Resources{WebhookSubscriptions: []WebhookSubscriptionSpec{
			{URL: "https://h.example.com/a", Events: []string{"run.completed", "run.failed"}},
			{URL: "https://h.example.com/b", Events: []string{"run.failed"}},
		}}
		diff := mustDiff(t, bundleOf(
			WebhookSubscriptionSpec{URL: "https://h.example.com/a", Events: []string{"run.failed", "run.completed"}},
			WebhookSubscriptionSpec{URL: "https://h.example.com/b", Events: []string{"run.completed"}},
			WebhookSubscriptionSpec{URL: "https://h.example.com/new", Events: []string{"run.failed"}},
		), current)
		require.Len(t, diff, 3)
		assert.Equal(t, DiffSkip, diff[0].Action, "the order of the event types has no meaning")
		assert.Equal(t, DiffUpdate, diff[1].Action)
		assert.Equal(t, []string{"events"}, diff[1].Fields)
		assert.Equal(t, DiffCreate, diff[2].Action)
	})

	t.Run("BUN-044 applying the same bundle twice does not create a duplicate", func(t *testing.T) {
		t.Parallel()
		spec := WebhookSubscriptionSpec{URL: "https://h.example.com/once", Events: []string{"run.failed"}}
		var stored Resources
		for range 2 {
			for _, d := range mustDiff(t, bundleOf(spec), &stored) {
				if d.Action == DiffCreate {
					stored.WebhookSubscriptions = append(stored.WebhookSubscriptions, spec)
				}
			}
		}
		assert.Len(t, stored.WebhookSubscriptions, 1)
	})

	twoTokens := &Resources{WebhookSubscriptions: []WebhookSubscriptionSpec{
		{URL: "https://h.example.com/a?token=first-secret", Events: []string{"run.completed"}},
		{URL: "https://h.example.com/a?token=second-secret", Events: []string{"run.failed"}},
	}}

	t.Run("BUN-044 URLs that differ only in a token are two subscriptions", func(t *testing.T) {
		t.Parallel()
		diff := mustDiff(t, bundleOf(
			WebhookSubscriptionSpec{URL: "https://h.example.com/a?token=second-secret", Events: []string{"run.failed"}},
			WebhookSubscriptionSpec{URL: "https://h.example.com/a?token=third-secret", Events: []string{"run.failed"}},
		), twoTokens)
		require.Len(t, diff, 2)
		assert.Equal(t, DiffSkip, diff[0].Action)
		assert.Equal(t, "https://h.example.com/a?token=second-secret", diff[0].CurrentURL.RevealString())
		assert.Equal(t, DiffCreate, diff[1].Action)
		encoded, err := json.Marshal(diff)
		require.NoError(t, err)
		for _, text := range []string{string(encoded), fmt.Sprintf("%v %+v %#v", diff, diff, diff)} {
			assert.NotContains(t, text, "-secret", "a diff never shows a token")
		}
	})

	for name, tc := range map[string]struct {
		urls    []string
		current *Resources
		message string
	}{
		"BUN-044 a redacted URL that fits two subscriptions": {
			[]string{"https://h.example.com/a?token=%3CREDACTED%3E"}, twoTokens, "fits more than one",
		},
		"BUN-044 a redacted URL that fits none": {
			[]string{"https://h.example.com/b?token=<REDACTED>"}, twoTokens, "fits no subscription",
		},
		"BUN-044 a URL redacted whole": {
			[]string{RedactedPlaceholder}, twoTokens, "fits no subscription",
		},
		"BUN-044 a full and a redacted URL for one subscription": {
			[]string{"https://h.example.com/a?token=x", "https://h.example.com/a?token=%3CREDACTED%3E"},
			&Resources{WebhookSubscriptions: []WebhookSubscriptionSpec{{URL: "https://h.example.com/a?token=x"}}},
			"fits the same subscription",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var b Bundle
			for _, url := range tc.urls {
				b.Resources.WebhookSubscriptions = append(b.Resources.WebhookSubscriptions, WebhookSubscriptionSpec{URL: url})
			}
			_, err := Diff(&b, tc.current)
			invalid := requireInvalid(t, err)
			require.Len(t, invalid.Problems, 1)
			assert.Equal(t, fmt.Sprintf("resources.webhook_subscriptions[%d].url", len(tc.urls)-1), invalid.Problems[0].Path)
			assert.Contains(t, invalid.Problems[0].Message, tc.message)
		})
	}

	t.Run("BUN-044 an exported URL finds the one it came from", func(t *testing.T) {
		t.Parallel()
		for _, stored := range []string{
			"https://h.example.com/a?token=live-secret&team=ops", "https://u:pass-secret@h.example.com/a", "https://h.example.com/a#frag",
		} {
			current := &Resources{WebhookSubscriptions: []WebhookSubscriptionSpec{{URL: stored}}}
			diff := mustDiff(t, bundleOf(WebhookSubscriptionSpec{URL: RedactWebhookURL(stored)}), current)
			assert.Equal(t, DiffSkip, diff[0].Action, stored)
		}
	})

	t.Run("BUN-044 only the redacted part of a URL matches anything", func(t *testing.T) {
		t.Parallel()
		assert.True(t, matchesURL("https://h/a?team=ops&token=%3CREDACTED%3E", "https://h/a?team=ops&token=x"))
		assert.False(t, matchesURL("https://h/a?team=ops&token=%3CREDACTED%3E", "https://h/a?team=dev&token=x"))
		assert.False(t, matchesURL("https://u:one@h/a?token=%3CREDACTED%3E", "https://u:two@h/a?token=x"))
	})
}

func TestBUN047_ResultCountsAddUp(t *testing.T) {
	t.Parallel()

	diff := []DiffEntry{
		{ResourceType: "environment", Slug: "std", Action: DiffSkip},
		{ResourceType: "environment", Slug: "staging", Action: DiffCreate},
		{ResourceType: "job", Slug: "a", Action: DiffCreate},
		{ResourceType: "job", Slug: "b", Action: DiffUpdate},
		{ResourceType: "job", Slug: "c", Action: DiffUpdate},
		{ResourceType: "pipeline", Slug: "w", Action: DiffCreate},
		{ResourceType: "webhook_subscription", Slug: "https://h", Action: DiffAction("MERGE")},
	}

	t.Run("BUN-047 created, updated, skipped and failed sum to the resource count", func(t *testing.T) {
		t.Parallel()
		res := NewImportResult(diff, []ImportFailure{
			{Index: 3, Err: errors.New("db down")},
			{Index: 3, Err: errors.New("counted once")},
			{Index: 99, Err: errors.New("outside the diff")},
			{Index: -1},
		})
		assert.Equal(t, 3, res.Created)
		assert.Equal(t, 1, res.Updated)
		assert.Equal(t, 1, res.Skipped)
		assert.Equal(t, 2, res.Failed, "one apply failure, and one entry with an unknown action")
		assert.Equal(t, len(diff), res.Total())
		require.Len(t, res.Errors, 2)
		assert.Contains(t, res.Errors[0], "job b: db down")
	})

	t.Run("BUN-047 no failures and an empty diff still add up", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, 0, NewImportResult(nil, nil).Total())
		res := NewImportResult(diff[:6], nil)
		assert.Equal(t, 6, res.Total())
		assert.Zero(t, res.Failed)
		assert.Empty(t, res.Errors)
	})

	t.Run("BUN-047 holds for every failure subset", func(t *testing.T) {
		t.Parallel()
		for mask := range 1 << len(diff) {
			var failures []ImportFailure
			for i := range diff {
				if mask&(1<<i) != 0 {
					failures = append(failures, ImportFailure{Index: i, Err: fmt.Errorf("e%d", i)})
				}
			}
			res := NewImportResult(diff, failures)
			require.Equal(t, len(diff), res.Total(), "mask %b", mask)
			require.Equal(t, len(res.Errors), res.Failed, "mask %b", mask)
		}
	})

	t.Run("BUN-047 the diff of a bundle counts every resource once", func(t *testing.T) {
		t.Parallel()
		b := &Bundle{Resources: Resources{
			Environments:         []EnvironmentSpec{{Slug: "e1"}, {Slug: "std", IsStandard: true}},
			Jobs:                 []JobSpec{{Slug: "j1"}, {Slug: "j2"}},
			Pipelines:            []PipelineSpec{{Slug: "w1"}},
			WebhookSubscriptions: []WebhookSubscriptionSpec{{URL: "https://h/1"}},
		}}
		res := NewImportResult(mustDiff(t, b, &Resources{Jobs: []JobSpec{{Slug: "j2"}}}), nil)
		assert.Equal(t, 6, res.Total())
		assert.Contains(t, fmt.Sprint(res.Diff), "j2")
	})
}

// A bundle is a repository file, so every string must come back byte for byte,
// including the multiline ones that start with a newline or a tab.
func TestBUN077_MultilineStringsSurviveTheYAMLRoundTrip(t *testing.T) {
	t.Parallel()

	values := map[string]string{
		"leading newline":       "\nDeploys the API",
		"leading tab":           "\tindented\nsecond line",
		"leading blank lines":   "\n\n",
		"trailing newline":      "ends with a newline\n",
		"windows line endings":  "first\r\nsecond",
		"tab after the newline": "first\n\tsecond",
	}
	for name, value := range values {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			data, err := MarshalYAML(&Bundle{
				Version: Version,
				Resources: Resources{Jobs: []JobSpec{{
					Slug:        "job-1",
					Name:        "Job One",
					Description: value,
					Tags:        map[string]string{"note": value},
				}}},
			})
			require.NoError(t, err)

			parsed, err := UnmarshalYAML(data)
			require.NoError(t, err, "document:\n%s", data)
			require.Len(t, parsed.Resources.Jobs, 1)
			assert.Equal(t, value, parsed.Resources.Jobs[0].Description, "document:\n%s", data)
			assert.Equal(t, value, parsed.Resources.Jobs[0].Tags["note"], "document:\n%s", data)
		})
	}
}
