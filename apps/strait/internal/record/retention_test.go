package record_test

import (
	"cmp"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
	"strait/internal/testutil"
)

type retentionFake struct {
	chains  []store.RecordChain
	own     map[string]domain.RecordRetention
	listErr error
	readErr map[string]error
	trimErr map[string]error
	cutoffs map[string]time.Time

	dbNow time.Time
	dbErr error
}

func (f *retentionFake) ListRecordChains(context.Context, store.SystemScope) ([]store.RecordChain, error) {
	return f.chains, f.listErr
}

func (f *retentionFake) TrimRecordChain(_ context.Context, chain store.RecordChain, cutoff time.Time) (store.RecordTrim, error) {
	if err := f.trimErr[chain.ProjectID()]; err != nil {
		return store.RecordTrim{}, err
	}
	f.cutoffs[chain.ProjectID()] = cutoff
	return store.RecordTrim{Deleted: 1}, nil
}

func (f *retentionFake) GetRecordRetention(_ context.Context, scope store.ProjectScope) (domain.RecordRetention, error) {
	if err := f.readErr[scope.ProjectID()]; err != nil {
		return domain.RecordRetention{}, err
	}
	if setting, ok := f.own[scope.ProjectID()]; ok {
		return setting, nil
	}
	return domain.RecordRetention{Days: domain.MinRecordRetentionDays}, nil
}

func newRetentionFake(t *testing.T, projects ...string) *retentionFake {
	t.Helper()
	f := &retentionFake{
		own: map[string]domain.RecordRetention{}, readErr: map[string]error{},
		trimErr: map[string]error{}, cutoffs: map[string]time.Time{},
	}
	for _, project := range projects {
		scope, err := store.NewProjectScope(project)
		require.NoError(t, err)
		chain, err := store.ProjectRecordChain(t.Context(), scope)
		require.NoError(t, err)
		f.chains = append(f.chains, chain)
	}
	return f
}

// assertKeptDays checks the cutoff that was passed for a retention of days.
func assertKeptDays(t *testing.T, f *retentionFake, project string, days int) {
	t.Helper()
	cutoff, trimmed := f.cutoffs[project]
	require.True(t, trimmed, "project %s was not trimmed", project)
	assert.WithinDuration(t, time.Now().UTC().AddDate(0, 0, -days), cutoff, time.Minute)
}

func TestValidateRetentionDays(t *testing.T) {
	t.Parallel()

	for _, days := range []int{0, 365, 366, domain.MaxAuditRetentionDays} {
		require.NoError(t, record.ValidateRetentionDays(days), "REC-085 %d days", days)
	}
	for _, days := range []int{-1, 1, 90, 364, domain.MaxAuditRetentionDays + 1} {
		require.ErrorIs(t, record.ValidateRetentionDays(days), record.ErrRetentionOutOfRange, "REC-085 %d days", days)
	}
}

func TestRetentionRun(t *testing.T) {
	t.Parallel()
	first := testutil.ID("retention-first")
	second := testutil.ID("retention-second")

	t.Run("REC-085 a stored setting under the floor is raised to it", func(t *testing.T) {
		t.Parallel()
		f := newRetentionFake(t, first)
		f.own[first] = domain.RecordRetention{Days: 30}

		_, err := record.NewRetention(f, f, 365).Run(t.Context())
		require.NoError(t, err)
		assertKeptDays(t, f, first, 365)
	})

	t.Run("REC-085 a project that keeps forever loses no entry", func(t *testing.T) {
		t.Parallel()
		f := newRetentionFake(t, first, second)
		f.own[first] = domain.RecordRetention{Days: 365, Forever: true}

		removed, err := record.NewRetention(f, f, 400).Run(t.Context())
		require.NoError(t, err)
		assert.EqualValues(t, 1, removed)
		assert.NotContains(t, f.cutoffs, first)
		assertKeptDays(t, f, second, 400)
	})

	t.Run("REC-085 a default of zero turns the job off", func(t *testing.T) {
		t.Parallel()
		f := newRetentionFake(t, first)
		f.own[first] = domain.RecordRetention{Days: 400}

		removed, err := record.NewRetention(f, f, 0).Run(t.Context())
		require.NoError(t, err)
		assert.Zero(t, removed)
		assert.Empty(t, f.cutoffs)
	})

	t.Run("REC-086 a longer setting applies to its project only", func(t *testing.T) {
		t.Parallel()
		f := newRetentionFake(t, first, second)
		f.own[first] = domain.RecordRetention{Days: 800}

		_, err := record.NewRetention(f, f, 400).Run(t.Context())
		require.NoError(t, err)
		assertKeptDays(t, f, first, 800)
		assertKeptDays(t, f, second, 400)
	})

	t.Run("REC-086 a setting shorter than the deployment default does not shorten it", func(t *testing.T) {
		t.Parallel()
		f := newRetentionFake(t, first)
		f.own[first] = domain.RecordRetention{Days: 365}

		_, err := record.NewRetention(f, f, 730).Run(t.Context())
		require.NoError(t, err)
		assertKeptDays(t, f, first, 730)
	})

	t.Run("a chain whose setting cannot be read is not trimmed", func(t *testing.T) {
		t.Parallel()
		failure := errors.New("read failed")
		f := newRetentionFake(t, first, second)
		f.readErr[first] = failure

		removed, err := record.NewRetention(f, f, 400).Run(t.Context())
		require.ErrorIs(t, err, failure)
		assert.EqualValues(t, 1, removed)
		assert.NotContains(t, f.cutoffs, first)
	})

	t.Run("REC-086 a stored value that would overflow is held at the maximum", func(t *testing.T) {
		t.Parallel()
		f := newRetentionFake(t, first)
		f.own[first] = domain.RecordRetention{Days: int(^uint(0) >> 1)}

		_, err := record.NewRetention(f, f, 400).Run(t.Context())
		require.NoError(t, err)
		assertKeptDays(t, f, first, domain.MaxAuditRetentionDays)
	})

	t.Run("a chain that fails does not stop the others", func(t *testing.T) {
		t.Parallel()
		failure := errors.New("trim failed")
		f := newRetentionFake(t, first, second)
		f.trimErr[first] = failure

		removed, err := record.NewRetention(f, f, 400).Run(t.Context())
		require.ErrorIs(t, err, failure)
		assert.EqualValues(t, 1, removed)
		assertKeptDays(t, f, second, 400)
	})
}

// DatabaseTime answers with dbNow, or with the test process's clock.
func (f *retentionFake) DatabaseTime(context.Context) (time.Time, error) {
	if f.dbErr != nil {
		return time.Time{}, f.dbErr
	}
	return cmp.Or(f.dbNow, time.Now()), nil
}

func TestRetentionRun_DatabaseClock(t *testing.T) {
	t.Parallel()
	project := testutil.ID("retention-clock")

	t.Run("DUR-091 the Record is trimmed by the database clock", func(t *testing.T) {
		t.Parallel()
		f := newRetentionFake(t, project)
		f.dbNow = time.Date(2020, 3, 1, 12, 0, 0, 0, time.UTC)

		_, err := record.NewRetention(f, f, 365).Run(t.Context())

		require.NoError(t, err)
		assert.Equal(t, f.dbNow.AddDate(0, 0, -365), f.cutoffs[project])
	})

	t.Run("DUR-091 nothing is trimmed when the database clock cannot be read", func(t *testing.T) {
		t.Parallel()
		f := newRetentionFake(t, project)
		f.dbErr = errors.New("connection refused")

		_, err := record.NewRetention(f, f, 365).Run(t.Context())

		require.ErrorIs(t, err, f.dbErr)
		assert.Empty(t, f.cutoffs)
	})
}
