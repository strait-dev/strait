package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestLoad_CFG034_EachSequinVariableWarnsOnce(t *testing.T) {
	sequin := []string{
		"SEQUIN_API_TOKEN",
		"SEQUIN_BASE_URL",
		"SEQUIN_BATCH_SIZE",
		"SEQUIN_CONSUMER_NAME",
		"SEQUIN_DATABASE_NAME",
		"SEQUIN_WAIT_TIME_MS",
		"SEQUIN_WEBHOOK_SECRET",
	}
	setRequiredEnv(t)
	for _, name := range sequin {
		// Not a number and not a URL: nothing may parse a removed variable.
		t.Setenv(name, "value-of-"+name)
	}

	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	_, err := LoadForMode("")
	require.NoError(t, err, "CFG-034 a removed variable never blocks startup")

	out := logs.String()
	for _, name := range sequin {
		assert.Equal(t, 1, strings.Count(out, "variable="+name), "CFG-034 one warning for %s", name)
	}
	assert.NotContains(t, out, "value-of-", "CFG-034 no value is logged")
}

// A lifetime of a cache that no longer exists does not stop the start, whatever it says.
//
//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestCFG125_RemovedCacheLifetimesWarnOnce(t *testing.T) {
	names := []string{"DEPENDENCY_STATUS_CACHE_TTL", "JOB_HEALTH_STATS_CACHE_TTL"}
	setRequiredEnv(t)
	for _, name := range names {
		t.Setenv(name, "-1s")
	}

	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	_, err := LoadForMode("")

	require.NoError(t, err)
	for _, name := range names {
		assert.Equal(t, 1, strings.Count(logs.String(), "variable="+name), name)
	}
}
