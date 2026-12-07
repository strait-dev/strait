package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type retentionCutoffCall struct {
	cutoff    time.Time
	batchSize int
}

type consumedOutboxCall struct {
	olderThan time.Duration
	batchSize int
}

type recordingArchiveRetentionStore struct {
	*mockReaperStore

	archiveOutboxCalls []consumedOutboxCall
	outboxHistoryCalls []retentionCutoffCall
	quarantinedCalls   []retentionCutoffCall

	archiveOutboxRows int64
	outboxHistoryRows int64
	quarantinedRows   int64

	archiveOutboxErr error
	outboxHistoryErr error
	quarantinedErr   error
}

func (s *recordingArchiveRetentionStore) ArchiveConsumedOutboxBatch(_ context.Context, olderThan time.Duration, batchSize int) (int64, error) {
	s.archiveOutboxCalls = append(s.archiveOutboxCalls, consumedOutboxCall{olderThan: olderThan, batchSize: batchSize})
	return s.archiveOutboxRows, s.archiveOutboxErr
}

func (s *recordingArchiveRetentionStore) DeleteOutboxHistoryPastRetention(_ context.Context, cutoff time.Time, batchSize int) (int64, error) {
	s.outboxHistoryCalls = append(s.outboxHistoryCalls, retentionCutoffCall{cutoff: cutoff, batchSize: batchSize})
	return s.outboxHistoryRows, s.outboxHistoryErr
}

func (s *recordingArchiveRetentionStore) PurgeQuarantinedOutboxOlderThan(_ context.Context, cutoff time.Time, batchSize int) (int64, error) {
	s.quarantinedCalls = append(s.quarantinedCalls, retentionCutoffCall{cutoff: cutoff, batchSize: batchSize})
	return s.quarantinedRows, s.quarantinedErr
}

func TestReaper_ArchiveRetentionUsesDefaultBatchAndRetentionWindows(t *testing.T) {
	t.Parallel()

	shortRetention := 7 * 24 * time.Hour
	longRetention := 30 * 24 * time.Hour
	store := &recordingArchiveRetentionStore{
		mockReaperStore:   &mockReaperStore{},
		archiveOutboxRows: 3,
		outboxHistoryRows: 4,
		quarantinedRows:   5,
	}
	reaper := NewReaper(store, time.Second, 30*time.Second, shortRetention, longRetention, true, nil).
		WithArchiveEnabled(true)
	reaper.deleteBatchLimit = 0

	before := time.Now()
	reaper.reapOutboxRetention(context.Background())
	after := time.Now()

	require.Equal(t, []consumedOutboxCall{{
		olderThan: shortRetention,
		batchSize: 100,
	}}, store.archiveOutboxCalls)
	require.Len(t, store.outboxHistoryCalls, 1)
	require.Len(t, store.quarantinedCalls, 1)

	for _, call := range []retentionCutoffCall{
		store.outboxHistoryCalls[0],
		store.quarantinedCalls[0],
	} {
		require.Equal(t, 100, call.batchSize)
		require.False(t, call.cutoff.Before(before.Add(-longRetention)))
		require.False(t, call.cutoff.After(after.Add(-longRetention)))
	}
}

func TestReaper_ArchiveRetentionRunsEveryStepAfterAnError(t *testing.T) {
	t.Parallel()

	store := &recordingArchiveRetentionStore{
		mockReaperStore:  &mockReaperStore{},
		archiveOutboxErr: errors.New("archive outbox failed"),
		outboxHistoryErr: errors.New("outbox history failed"),
		quarantinedErr:   errors.New("quarantined failed"),
	}
	reaper := NewReaper(store, time.Second, 30*time.Second, time.Hour, 2*time.Hour, true, nil).
		WithArchiveEnabled(true).
		WithDeleteBatchSize(7)

	reaper.reapOutboxRetention(context.Background())

	require.Len(t, store.archiveOutboxCalls, 1)
	require.Equal(t, 7, store.archiveOutboxCalls[0].batchSize)
	require.Len(t, store.quarantinedCalls, 1)
	require.Equal(t, 7, store.quarantinedCalls[0].batchSize)
	require.Len(t, store.outboxHistoryCalls, 1)
	require.Equal(t, 7, store.outboxHistoryCalls[0].batchSize)
}

func TestReaper_OutboxRetentionNeedsArchiving(t *testing.T) {
	t.Parallel()

	store := &recordingArchiveRetentionStore{mockReaperStore: &mockReaperStore{}}
	reaper := NewReaper(store, time.Second, 30*time.Second, time.Hour, 2*time.Hour, true, nil)

	reaper.reapOutboxRetention(context.Background())

	require.Empty(t, store.archiveOutboxCalls)
	require.Empty(t, store.outboxHistoryCalls)
	require.Empty(t, store.quarantinedCalls)
}
