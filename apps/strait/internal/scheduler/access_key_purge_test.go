package scheduler

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
)

type accessKeyPurgeFake struct {
	ReaperStore
	cutoffs []time.Time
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

	assert.Len(t, fake.cutoffs, 1)
	assert.WithinDuration(t, time.Now().Add(-domain.APIKeyRetention), fake.cutoffs[0], time.Minute)
	assert.Equal(t, 90*24*time.Hour, domain.APIKeyRetention)
}
