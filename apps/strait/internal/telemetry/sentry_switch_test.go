package telemetry

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// disableSentryForTest turns breadcrumbs off for one test or
// benchmark and returns the function that turns them back on. A test that
// uses it must not run in parallel with tests that add breadcrumbs.
func disableSentryForTest() func() {
	DisableSentry()
	return func() { sentryOff.Store(false) }
}

//nolint:paralleltest // turns Sentry off for the whole process, so it must not overlap the parallel breadcrumb tests
func TestSentryBreadcrumbsOffRecordsNothing(t *testing.T) {
	ctx, hub := contextWithSentryHub()
	restore := disableSentryForTest()
	t.Cleanup(restore)

	require.False(t, SentryEnabled())
	AddSentryBreadcrumb(ctx, "worker.dispatch", "run claimed", map[string]any{"run_id": "run-1"})
	require.Empty(t, sentryBreadcrumbsFromHub(t, hub))

	restore()
	require.True(t, SentryEnabled())
	AddSentryBreadcrumb(ctx, "worker.dispatch", "run claimed", map[string]any{"run_id": "run-1"})
	require.Len(t, sentryBreadcrumbsFromHub(t, hub), 1)
}

// scrubSecretsReference is ScrubSecrets without the guards: every pattern runs
// on every string.
func scrubSecretsReference(s string) string {
	for _, p := range secretPatterns {
		s = p.re.ReplaceAllString(s, "[REDACTED]")
	}
	return s
}

// The guards are an optimization only: for any input ScrubSecrets must return
// what running every pattern returns.
func TestScrubSecretsGuardsMatchEveryPattern(t *testing.T) {
	t.Parallel()

	inputs := []string{
		"", "plain text", "redis command", "x=1", "a = b", "id = $1",
		"postgres://u:p@h/db", "REDIS://not-lowercase", "redis://h:6379",
		"clickhouse://u:p@h:9000/db", "https://user:pw@example.com/path", "http://example.com",
		"Bearer abc", "bearer abc", "Bearer", "strait_" + strings.Repeat("a", 24), "strait_short",
		"see https://o1.ingest.SENTRY.io/123", "SENTRY.IO/x", "sentry.io", "sentry.io/", "x.Io/path", ".iO/",
		"token=abc", "TOKEN=abc", "access_token=abc&x=1", "refresh_token=abc", "api_key=abc", "apikey=abc", "API_KEY=abc",
		"password=hunter2", "secret=s", "client_secret=s", "signature=s", "Signature=s", "other=1&token=x",
		"xtoken=abc", "token =abc", "token==abc", "key=", "=", "==", "a=", "ends with e=",
		"connect postgres://a:b@c failed token=zzz Bearer yyy", "ſentry.io/abc", "Kéy=v", "KEY=1",
	}
	for _, in := range inputs {
		require.Equal(t, scrubSecretsReference(in), ScrubSecrets(in), "input %q", in)
	}
}

func FuzzScrubSecretsGuards(f *testing.F) {
	for _, seed := range []string{"token=abc", "Bearer x", "redis://h", "SENTRY.io/x", "a=b", "api_key=1", "https://u:p@h"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		if got, want := ScrubSecrets(in), scrubSecretsReference(in); got != want {
			t.Fatalf("ScrubSecrets(%q) = %q, reference %q", in, got, want)
		}
	})
}
