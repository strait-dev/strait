package pgtuning_test

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/pgtuning"
)

func settingNamed(t *testing.T, name string) pgtuning.Setting {
	t.Helper()
	for _, s := range pgtuning.Recommended() {
		if s.Name == name {
			return s
		}
	}
	require.Failf(t, "unknown setting", "%s is not recommended", name)
	return pgtuning.Setting{}
}

func TestSettingMatches(t *testing.T) {
	t.Parallel()
	cases := []struct {
		id      string
		name    string
		value   string
		unit    string
		matches bool
	}{
		{"PGTUNE-020 replica is the recommended wal_level", "wal_level", "replica", "", true},
		{"PGTUNE-021 logical differs", "wal_level", "logical", "", false},
		{"PGTUNE-022 lz4 is the recommended compression", "wal_compression", "lz4", "", true},
		{"PGTUNE-023 zstd is accepted too", "wal_compression", "zstd", "", true},
		{"PGTUNE-024 no compression differs", "wal_compression", "off", "", false},
		{"PGTUNE-025 a time is compared in one unit, seconds against minutes", "checkpoint_timeout", "900", "s", true},
		{"PGTUNE-026 a shorter checkpoint interval differs", "checkpoint_timeout", "300", "s", false},
		{"PGTUNE-027 a longer checkpoint interval matches", "checkpoint_timeout", "1800", "s", true},
		{"PGTUNE-028 a memory size is compared in bytes, 8kB blocks against GB", "max_wal_size", "4096", "MB", true},
		{"PGTUNE-029 a smaller WAL size differs", "max_wal_size", "1024", "MB", false},
		{"PGTUNE-030 shared_buffers counts blocks of 8kB", "shared_buffers", "32768", "8kB", true},
		{"PGTUNE-031 the default shared_buffers differs", "shared_buffers", "16384", "8kB", false},
		{"PGTUNE-032 random_page_cost at most the recommendation", "random_page_cost", "1.1", "", true},
		{"PGTUNE-033 the default random_page_cost differs", "random_page_cost", "4", "", false},
		{"PGTUNE-034 fsync off differs", "fsync", "off", "", false},
		{"PGTUNE-035 a value no rule can read differs", "effective_io_concurrency", "", "", false},
	}
	for _, c := range cases {
		t.Run(c.id, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, c.matches, settingNamed(t, c.name).Matches(c.value, c.unit))
		})
	}
}

func TestRecommendedIsComplete(t *testing.T) {
	t.Parallel()
	t.Run("PGTUNE-040 every setting is named once and carries the reason for its value", func(t *testing.T) {
		t.Parallel()
		seen := map[string]bool{}
		for _, s := range pgtuning.Recommended() {
			assert.False(t, seen[s.Name], "%s is listed twice", s.Name)
			seen[s.Name] = true
			assert.NotEmpty(t, s.Value, s.Name)
			assert.NotEmpty(t, s.Why, s.Name)
			assert.True(t, s.Matches(s.Value, ""), "%s does not match its own recommendation", s.Name)
		}
	})
	t.Run("PGTUNE-041 the caller owns the slice", func(t *testing.T) {
		t.Parallel()
		first := pgtuning.Recommended()
		first[0].Value = "changed"
		assert.NotEqual(t, "changed", pgtuning.Recommended()[0].Value)
	})
}

func TestLogReportsWithoutFailing(t *testing.T) {
	t.Parallel()
	t.Run("PGTUNE-042 a read that fails is logged and the caller is not told", func(t *testing.T) {
		t.Parallel()
		var out bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&out, nil))
		pgtuning.Log(context.Background(), failingReader, logger)
		assert.Contains(t, out.String(), "postgres settings check failed")
	})
}
