package projects_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
)

// writtenSettings records the patches that reach the store.
type writtenSettings struct {
	projects.Store

	patches []domain.ProjectSettingsPatch
}

func (w *writtenSettings) UpdateProjectSettings(_ context.Context, _ store.ProjectScope, patch domain.ProjectSettingsPatch) error {
	w.patches = append(w.patches, patch)
	return nil
}

func TestUpdateSettingsChecksValues(t *testing.T) {
	t.Parallel()
	scope, err := store.NewProjectScope("proj-1")
	require.NoError(t, err)
	apply := func(patch domain.ProjectSettingsPatch) (int, error) {
		written := &writtenSettings{}
		err := projects.NewService(written).UpdateSettings(context.Background(), scope, patch)
		return len(written.patches), err
	}

	t.Run("PROJ-021 a known timezone is stored, zones with daylight saving included", func(t *testing.T) {
		t.Parallel()
		for _, zone := range []string{"UTC", "America/New_York", "Europe/London", "Australia/Lord_Howe", "Asia/Kolkata"} {
			writes, err := apply(domain.ProjectSettingsPatch{Timezone: &zone})
			require.NoError(t, err, zone)
			assert.Equal(t, 1, writes, zone)
		}
	})

	t.Run("PROJ-021 an unknown timezone is refused before any write", func(t *testing.T) {
		t.Parallel()
		for _, zone := range []string{"", "Local", "Mars/Olympus", "+02:00", "../etc/passwd", "America/New York"} {
			writes, err := apply(domain.ProjectSettingsPatch{Timezone: &zone})
			require.ErrorIs(t, err, projects.ErrInvalidSettings, "%q", zone)
			assert.Zero(t, writes, "%q", zone)
		}
	})

	t.Run("DB-083 a value out of shape is a typed error before any write", func(t *testing.T) {
		t.Parallel()
		zero, short, tooLong, negative := 0, 364, 36501, -1
		sixDays, thirtyOneDays := 6, 31
		noCost, tooMuchCost := int64(0), int64(1_000_000_000_001)
		for name, patch := range map[string]domain.ProjectSettingsPatch{
			"run retention of zero days":        {RetentionRunsDays: &zero},
			"record retention under the floor":  {RetentionRecordDays: &short},
			"retention past the maximum":        {RetentionRunsDays: &tooLong},
			"dead-letter retention below zero":  {RetentionDeadLetterDays: &negative},
			"event retention under a week":      {RetentionEventsDays: &sixDays},
			"event retention past a month":      {RetentionEventsDays: &thirtyOneDays},
			"schedule interval under a minute":  {MinScheduleIntervalSecs: &zero},
			"reported cost cap of nothing":      {MaxReportedCostPerRunMicroUSD: &noCost},
			"reported cost cap past a million":  {MaxReportedCostPerRunMicroUSD: &tooMuchCost},
			"description past its length limit": {Preferences: &domain.ProjectPreferences{Description: strings.Repeat("x", 501)}},
		} {
			writes, err := apply(patch)
			require.ErrorIs(t, err, projects.ErrInvalidSettings, name)
			assert.Zero(t, writes, name)
		}
	})
}
