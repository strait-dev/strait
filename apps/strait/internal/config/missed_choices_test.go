package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A setting with a documented list of values refuses any other, or "warning"
// quietly logs at info and "fail" quietly resumes stalled pipelines.
func TestLoad_RefusesUnknownChoices_CFG016(t *testing.T) {
	for name, value := range map[string]string{
		"LOG_LEVEL":       "warning",
		"LOG_FORMAT":      "logfmt",
		"WF_STALL_ACTION": "fail",
	} {
		t.Run(name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(name, value)

			_, err := LoadForMode("")

			require.Error(t, err)
			assert.Contains(t, err.Error(), name)
		})
	}
}

// The values the docs list load, spelled as they are there. Any other spelling is refused.
func TestCFG122_ChoicesAreSpelledAsTheDocsSpellThem(t *testing.T) {
	for _, tc := range []struct {
		name             string
		accepted, others []string
	}{
		{name: "LOG_LEVEL", accepted: []string{"debug", "info", "warn", "error", ""}, others: []string{"DEBUG", "trace", " info"}},
		{name: "LOG_FORMAT", accepted: []string{"json", "text", ""}, others: []string{"JSON", "pretty"}},
		{name: "WF_STALL_ACTION", accepted: []string{"reconcile", "log_only", "fail_pipeline", ""}, others: []string{"RECONCILE", "log"}},
	} {
		for _, value := range tc.accepted {
			t.Run(tc.name+"="+value+" loads", func(t *testing.T) {
				setRequiredEnv(t)
				t.Setenv(tc.name, value)

				_, err := LoadForMode("")

				require.NoError(t, err)
			})
		}
		for _, value := range tc.others {
			t.Run(tc.name+"="+value+" is refused", func(t *testing.T) {
				setRequiredEnv(t)
				t.Setenv(tc.name, value)

				_, err := LoadForMode("")

				require.ErrorContains(t, err, tc.name+" must be one of "+tc.accepted[0])
			})
		}
	}
}
