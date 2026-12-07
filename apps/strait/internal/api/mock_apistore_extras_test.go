package api

import (
	"context"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// runTokenStateOverrides is a per-mock map of overrides for the manually-added
// runTokenStateGetter shim. The map is keyed by the *APIStoreMock pointer so
// the override remains scoped to a single mock instance.
var (
	runTokenStateMu        sync.Mutex
	runTokenStateOverrides = make(map[*APIStoreMock]func(context.Context, string) (domain.RunStateName, int, string, error))
)

// SetRunTokenStateFunc lets tests opt in to the runTokenStateGetter contract
// on APIStoreMock without regenerating moq. Production stores implement this
// directly; runTokenAuth fails closed when neither path is available.
func (mock *APIStoreMock) SetRunTokenStateFunc(fn func(context.Context, string) (domain.RunStateName, int, string, error)) {
	runTokenStateMu.Lock()
	defer runTokenStateMu.Unlock()
	runTokenStateOverrides[mock] = fn
}

// GetRunTokenState is the manual implementation of the runTokenStateGetter
// interface on the moq-generated APIStoreMock. The default is a running run
// that still holds the claim the test tokens carry.
func (mock *APIStoreMock) GetRunTokenState(ctx context.Context, id string) (store.RunTokenState, error) {
	runTokenStateMu.Lock()
	fn := runTokenStateOverrides[mock]
	runTokenStateMu.Unlock()
	if fn == nil {
		return fakeRunTokenState(domain.RunStateRunning, 1, "", nil)
	}
	return fakeRunTokenState(fn(ctx, id))
}

// testTokenClaim is the claim generation the test run tokens carry.
const testTokenClaim = 1

// fakeRunTokenState is the row a fake store reports for a run still held under
// testTokenClaim. A run in waiting or paused carries the next generation.
func fakeRunTokenState(state domain.RunStateName, attempt int, projectID string, err error) (store.RunTokenState, error) {
	if err != nil {
		return store.RunTokenState{}, err
	}
	generation := int64(testTokenClaim)
	if state == domain.RunStateWaiting || state == domain.RunStatePaused {
		generation++
	}
	return store.RunTokenState{
		State: state, Attempt: max(attempt, 1), ClaimGeneration: generation, ProjectID: projectID,
	}, nil
}

// ReplayAuditEventDeadletter is the manual implementation of the atomic
// dead-letter replayer on the moq-generated APIStoreMock. The production store
// runs the steps in one transaction; the mock mirrors the sequence by delegating
// to the configured Get/Create/Mark/Delete funcs so existing tests keep working.
// Any step's error surfaces as the method's error (matching the all-or-nothing
// transactional contract).
func (mock *APIStoreMock) ReplayAuditEventDeadletter(ctx context.Context, id, projectID, newEventID string) (*domain.AuditEvent, bool, error) {
	ev, err := mock.GetAuditEventDeadletter(ctx, id, projectID)
	if err != nil {
		return nil, false, err
	}
	if ev == nil {
		return nil, false, nil
	}
	newEvent := *ev
	newEvent.ID = newEventID
	if err := mock.CreateAuditEvent(ctx, &newEvent); err != nil {
		return nil, false, err
	}
	if err := mock.MarkAuditDeadletterReclaimed(ctx, id, newEvent.ID); err != nil {
		return nil, false, err
	}
	if err := mock.DeleteAuditEventDeadletter(ctx, id, projectID); err != nil {
		return nil, false, err
	}
	return &newEvent, true, nil
}

// CreateRotatedAPIKey is the manual implementation of the atomic rotation method
// on the moq-generated APIStoreMock. The production store runs CreateAPIKey and
// MarkAPIKeyRotated in a single transaction; the mock mirrors that by delegating
// to the configured CreateAPIKeyFunc and MarkAPIKeyRotatedFunc so existing
// rotation tests keep working. A MarkAPIKeyRotated failure surfaces as this
// method's error with no compensating revoke, matching the transactional
// rollback (no orphaned active key).
func (mock *APIStoreMock) CreateRotatedAPIKey(ctx context.Context, oldKeyID string, newKey *domain.APIKey, graceExpiresAt time.Time) error {
	if err := mock.CreateAPIKey(ctx, newKey); err != nil {
		return err
	}
	return mock.MarkAPIKeyRotated(ctx, oldKeyID, newKey.ID, graceExpiresAt)
}
