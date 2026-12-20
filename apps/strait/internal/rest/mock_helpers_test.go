//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// testJWTSigningKey is a cryptographically random 32-byte key generated once
// per test binary. Using a random key instead of a hardcoded string avoids
// gitleaks false positives and ensures tests don't depend on a specific key value.
var testJWTSigningKey = func() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic("failed to generate test JWT key: " + err.Error())
	}
	return hex.EncodeToString(b)
}()

type mockQueue struct {
	enqueueFn           func(ctx context.Context, run *domain.JobRun) error
	enqueueExistingFn   func(ctx context.Context, run *domain.JobRun) error
	enqueueBatchFn      func(ctx context.Context, runs []*domain.JobRun) (int64, error)
	createRunsFn        func(ctx context.Context, tx store.DBTX, runs []*domain.JobRun, throttled bool) ([]string, error)
	dequeueFn           func(ctx context.Context) (*domain.JobRun, error)
	dequeueNFn          func(ctx context.Context, n int) ([]domain.JobRun, error)
	dequeueNByProjectFn func(ctx context.Context, n int, projectID string) ([]domain.JobRun, error)
}

func (m *mockQueue) Enqueue(ctx context.Context, run *domain.JobRun) error {
	if m.enqueueFn != nil {
		return m.enqueueFn(ctx, run)
	}
	return nil
}

func (m *mockQueue) EnqueueExisting(ctx context.Context, run *domain.JobRun) error {
	if m.enqueueExistingFn != nil {
		return m.enqueueExistingFn(ctx, run)
	}
	return nil
}

func (m *mockQueue) EnqueueInTx(ctx context.Context, _ store.DBTX, run *domain.JobRun) error {
	return m.Enqueue(ctx, run)
}

func (m *mockQueue) Dequeue(ctx context.Context) (*domain.JobRun, error) {
	if m.dequeueFn != nil {
		return m.dequeueFn(ctx)
	}
	return nil, nil
}

func (m *mockQueue) DequeueN(ctx context.Context, n int) ([]domain.JobRun, error) {
	if m.dequeueNFn != nil {
		return m.dequeueNFn(ctx, n)
	}
	return nil, nil
}

func (m *mockQueue) EnqueueBatch(ctx context.Context, runs []*domain.JobRun) (int64, error) {
	if m.enqueueBatchFn != nil {
		return m.enqueueBatchFn(ctx, runs)
	}
	// Fall back to individual enqueue for backwards-compatible tests.
	for _, run := range runs {
		if m.enqueueFn != nil {
			if err := m.enqueueFn(ctx, run); err != nil {
				return 0, err
			}
		}
	}
	return int64(len(runs)), nil
}

// CreateRunsInTx hands the runs to createRunsFn, or to what stands in for the
// batch and the single enqueue. An enqueue that meets a held key holds its run.
func (m *mockQueue) CreateRunsInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun, throttled bool) ([]string, error) {
	if m.createRunsFn != nil {
		return m.createRunsFn(ctx, tx, runs, throttled)
	}
	heldBy := make([]string, len(runs))
	if m.enqueueBatchFn != nil {
		_, err := m.enqueueBatchFn(ctx, runs)
		return heldBy, err
	}
	for i, run := range runs {
		err := m.Enqueue(ctx, run)
		if errors.Is(err, domain.ErrIdempotencyConflict) {
			heldBy[i] = "run-holding-the-key"
			continue
		}
		if err != nil {
			return nil, err
		}
	}
	return heldBy, nil
}

func (m *mockQueue) DequeueNByProject(ctx context.Context, n int, projectID string) ([]domain.JobRun, error) {
	if m.dequeueNByProjectFn != nil {
		return m.dequeueNByProjectFn(ctx, n, projectID)
	}
	return nil, nil
}

// mockPublisher implements pubsub.Publisher for testing.
type mockPublisher struct {
	publishFn   func(ctx context.Context, channel string, data []byte) error
	subscribeFn func(ctx context.Context, channel string) (*pubsub.Subscription, error)
	closeFn     func() error
}

func (m *mockPublisher) Publish(ctx context.Context, channel string, data []byte) error {
	if m == nil {
		return nil
	}
	if m.publishFn != nil {
		return m.publishFn(ctx, channel, data)
	}
	return nil
}

func (m *mockPublisher) Subscribe(ctx context.Context, channel string) (*pubsub.Subscription, error) {
	if m == nil {
		return nil, nil
	}
	if m.subscribeFn != nil {
		return m.subscribeFn(ctx, channel)
	}
	return nil, nil
}

func (m *mockPublisher) PublishBatch(ctx context.Context, messages []pubsub.PubSubMessage) error {
	if m == nil {
		return nil
	}
	for _, msg := range messages {
		if err := m.Publish(ctx, msg.Channel, msg.Data); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockPublisher) Close() error {
	if m == nil {
		return nil
	}
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}
