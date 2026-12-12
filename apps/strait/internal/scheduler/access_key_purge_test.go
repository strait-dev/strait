package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

type accessKeyPurgeFake struct {
	ReaperStore

	cutoffs []time.Time
}

// The database clock of this fake is far from the process's, as a skewed
// process sees it.
func (f *accessKeyPurgeFake) DatabaseTime(context.Context) (time.Time, error) {
	return time.Date(2020, 3, 1, 12, 0, 0, 0, time.UTC), nil
}

func (f *accessKeyPurgeFake) PurgeDeadAPIKeys(_ context.Context, cutoff time.Time, _ int) (int64, error) {
	f.cutoffs = append(f.cutoffs, cutoff)
	return 0, nil
}

// The reaper purges only what stopped working before the retention window.
func TestReaperPurgesDeadKeysAfterRetention(t *testing.T) {
	t.Parallel()
	fake := &accessKeyPurgeFake{}

	(&Reaper{store: fake}).purgeDeadAPIKeys(t.Context())

	dbNow := time.Date(2020, 3, 1, 12, 0, 0, 0, time.UTC)
	assert.Equal(t, []time.Time{dbNow.Add(-domain.APIKeyRetention)}, fake.cutoffs, "DUR-091 counted on the database clock")
	assert.Equal(t, 90*24*time.Hour, domain.APIKeyRetention)
}
