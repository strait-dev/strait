package workers

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// Every stream of a node loses its control channels at once, so their reads
	// are spread out.
	apiKeyRecheckSpread   = time.Second
	apiKeyRecheckMinRetry = time.Second
	apiKeyRecheckMaxRetry = 30 * time.Second
	apiKeyRecheckTimeout  = 5 * time.Second
)

// apiKeyRecheck schedules the next re-read of a stream's API key. The zero value
// has nothing scheduled.
type apiKeyRecheck struct {
	timer   *time.Timer
	due     <-chan time.Time
	backoff time.Duration
}

func (r *apiKeyRecheck) schedule() {
	r.backoff = 0
	r.arm(rand.N(apiKeyRecheckSpread)) //nolint:gosec // jitter needs no cryptographic randomness
}

func (r *apiKeyRecheck) retry() {
	r.backoff = min(max(2*r.backoff, apiKeyRecheckMinRetry), apiKeyRecheckMaxRetry)
	r.arm(r.backoff + rand.N(apiKeyRecheckSpread)) //nolint:gosec // jitter needs no cryptographic randomness
}

func (r *apiKeyRecheck) arm(delay time.Duration) {
	if r.timer == nil {
		r.timer = time.NewTimer(delay)
	} else {
		if !r.timer.Stop() {
			select {
			case <-r.timer.C:
			default:
			}
		}
		r.timer.Reset(delay)
	}
	r.due = r.timer.C
}

func (r *apiKeyRecheck) stop() {
	if r.timer != nil {
		r.timer.Stop()
	}
}

// checkAPIKey reads the key a stream was opened with. errAPIKeyRevoked and
// errAPIKeyExpired are what the database says; any other error means it could
// not be asked, which never closes a stream.
func (s *workerService) checkAPIKey(ctx context.Context, projectID, apiKeyID string) (*domain.APIKey, error) {
	ctx, cancel := context.WithTimeout(ctx, apiKeyRecheckTimeout)
	defer cancel()

	key, err := s.readAPIKeyByID(ctx, projectID, apiKeyID)
	switch {
	case errors.Is(err, store.ErrAPIKeyNotFound):
		err = errAPIKeyRevoked
	case err != nil:
		err = fmt.Errorf("re-read api key: %w", err)
	case key == nil:
		err = errors.New("re-read api key: no key and no error")
	default:
		switch key.LifetimeAt(time.Now()) {
		case domain.KeyRevoked:
			err = errAPIKeyRevoked
		case domain.KeyExpired, domain.KeyGraceEnded:
			err = errAPIKeyExpired
		case domain.KeyLive:
		}
	}
	recordAPIKeyRecheck(ctx, err)
	if err != nil {
		return nil, err
	}
	return key, nil
}

func (s *workerService) readAPIKeyByID(ctx context.Context, projectID, apiKeyID string) (*domain.APIKey, error) {
	if s.apiKeyByID != nil {
		return s.apiKeyByID(ctx, projectID, apiKeyID)
	}
	if s.queries == nil {
		return nil, errors.New("no store")
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return s.queries.GetAPIKeyByID(ctx, scope, apiKeyID)
}

func recordAPIKeyRecheck(ctx context.Context, err error) {
	outcome := "valid"
	switch {
	case errors.Is(err, errAPIKeyRevoked):
		outcome = "revoked"
	case errors.Is(err, errAPIKeyExpired):
		outcome = "expired"
	case err != nil:
		outcome = "unreadable"
	}
	grpcMetrics.apiKeyRechecks.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}
