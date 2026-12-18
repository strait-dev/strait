package bundle

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testKey = []byte("a key of the server")

func mustChecksum(t *testing.T, entries []DiffEntry) string {
	t.Helper()
	sum, err := Checksum(testKey, "project", entries)
	require.NoError(t, err)
	return sum
}

func TestBUN053_StaleNamesWhatChanged(t *testing.T) {
	t.Parallel()
	b := &Bundle{Resources: Resources{
		Jobs: []JobSpec{
			{Slug: "one", Name: "One", EndpointURL: "https://example.com/one"},
			{Slug: "two", Name: "Two", EndpointURL: "https://example.com/two?token=a"},
		},
	}}
	diff := func(change func(*Resources)) []DiffEntry {
		project := Resources{Jobs: []JobSpec{b.Resources.Jobs[0], b.Resources.Jobs[1]}}
		project.Jobs[1].Name = "Old"
		if change != nil {
			change(&project)
		}
		return mustDiff(t, b, &project)
	}
	seen := mustChecksum(t, diff(nil))
	stale := func(key []byte, project, checksum string, entries []DiffEntry) []int {
		changed, err := Stale(key, project, checksum, entries)
		require.NoError(t, err)
		return changed
	}

	assert.Empty(t, stale(testKey, "project", seen, diff(nil)))
	assert.Equal(t, []int{0}, stale(testKey, "project", seen, diff(func(r *Resources) { r.Jobs[0].TimeoutSecs = 9 })))
	assert.Equal(t, []int{1}, stale(testKey, "project", seen, diff(func(r *Resources) { r.Jobs[1].Name = "Older" })),
		"still an update of the name, but from another value")
	assert.Equal(t, []int{1}, stale(testKey, "project", seen, diff(func(r *Resources) { r.Jobs[1].EndpointURL = "https://example.com/two?token=b" })),
		"the diff hides the token")

	every := []int{0, 1}
	assert.Equal(t, every, stale(testKey, "other", seen, diff(nil)), "another project")
	assert.Equal(t, every, stale([]byte("another key"), "project", seen, diff(nil)))
	assert.Equal(t, every, stale(testKey, "project", "", diff(nil)))
	assert.Equal(t, every, stale(testKey, "project", "not a checksum!", diff(nil)))
	assert.Equal(t, every, stale(testKey, "project", mustChecksum(t, diff(nil)[:1]), diff(nil)), "another bundle")
}

// What an apply writes holds the stored secrets, and no print of the diff does.
func TestBUN057_DesiredKeepsStoredSecrets(t *testing.T) {
	t.Parallel()
	b := &Bundle{Resources: Resources{
		Jobs: []JobSpec{{Slug: "job", Name: "New", EndpointURL: "https://%3CREDACTED%3E@example.com/a?token=%3CREDACTED%3E"}},
		Environments: []EnvironmentSpec{
			{Slug: "eu", Name: "EU", Variables: map[string]string{"KEPT": RedactedPlaceholder, "SET": "value", "ASKED": RedactedPlaceholder}},
			{Slug: "production", Name: "Production", IsStandard: true},
		},
	}}
	entries := mustDiff(t, b, &Resources{
		Jobs:         []JobSpec{{Slug: "job", Name: "Old", EndpointURL: "https://me@example.com/a?token=s3cret"}},
		Environments: []EnvironmentSpec{{Slug: "eu", Name: "EU", Variables: map[string]string{"KEPT": RedactedPlaceholder}}},
	})

	job, ok := Desired[JobSpec](&entries[2])
	require.True(t, ok)
	assert.Equal(t, "https://me@example.com/a?token=s3cret", job.EndpointURL)
	environment, ok := Desired[EnvironmentSpec](&entries[0])
	require.True(t, ok)
	assert.Equal(t, map[string]string{"KEPT": RedactedPlaceholder, "SET": "value"}, environment.Variables)
	assert.Equal(t, []string{"variables.ASKED"}, entries[0].NeedsValue)

	_, ok = Desired[PipelineSpec](&entries[2])
	assert.False(t, ok, "another kind")
	_, ok = Desired[EnvironmentSpec](&entries[1])
	assert.False(t, ok, "a standard environment is never written")
}

func TestBUN044_RedactedUserAndPathMatchTheStoredURL(t *testing.T) {
	t.Parallel()
	const stored = "https://me@hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/abc123XYZxyz?s3cret"
	redacted := RedactWebhookURL(stored)
	assert.True(t, matchesURL(redacted, stored))
	assert.True(t, matchesURL(stored, stored))
	for _, other := range []string{
		"https://you@hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/abc123XYZxyz?s3cret",
		"https://me@hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/zzz123XYZxyz?s3cret",
		"https://me@hooks.slack.com/services/T0AAAAAAA/B0BBBBBBB/abc123XYZxyz?other",
	} {
		assert.Equal(t, redacted, RedactWebhookURL(other))
		assert.False(t, matchesURL(other, stored), other)
	}
}
