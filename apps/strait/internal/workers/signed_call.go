package workers

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	straitcrypto "strait/internal/crypto"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// A workflow call is signed for a worker that said it reads signed calls, with the secret of the scope of its API
// key. The run may be of another environment than that scope: a worker whose key has no environment serves all of
// them and holds one secret. Whether a call without a signature is refused is up to the worker.

// errSecretsNotRead means that the database did not answer for the secrets of a worker. The call was not sent and may
// be tried again. It is never sent without a signature instead.
var errSecretsNotRead = errors.New("the signing secret of the worker could not be read")

// errOtherStream means that the worker connected again, with another key or another answer to whether it reads signed
// calls, after its call was built. The call goes back to its engine.
var errOtherStream = errors.New("the worker connected again after the call was built for it")

// callSecrets opens the secrets of the workers of a scope; store.Queries is the implementation.
type callSecrets interface {
	OpenWorkerSigningSecrets(ctx context.Context, scope store.TenantScope) (store.WorkerSigningSecrets, error)
}

var _ callSecrets = (*store.Queries)(nil)

// callSigning says whether the calls to a worker are signed, and the scope of its API key.
type callSigning struct {
	wanted                   bool
	projectID, environmentID string
}

func signingOf(w *ConnectedWorker) callSigning {
	return callSigning{wanted: w.ReadsSignedCalls, projectID: w.ProjectID, environmentID: w.EnvironmentID}
}

func (c callSigning) scope() (store.TenantScope, error) {
	if c.environmentID == "" {
		return store.NewProjectScope(c.projectID)
	}
	return store.NewScope(c.projectID, c.environmentID)
}

// signing is the callSigning of a connected worker. One that is gone gets no call.
func (r *ConnectionRegistry) signing(projectID, workerID string) callSigning {
	r.mu.RLock()
	defer r.mu.RUnlock()
	w, ok := r.workers[workerRegistryKey(projectID, workerID)]
	if !ok {
		return callSigning{}
	}
	return signingOf(w)
}

// signCall puts the workflow call a into the signed form, or returns it as it is for a worker that does not read that
// form or has no secret.
func signCall(ctx context.Context, from callSecrets, a *workerv1.TaskAssignment, signing callSigning, now time.Time) (*workerv1.TaskAssignment, error) {
	if !signing.wanted {
		return a, nil
	}
	scope, err := signing.scope()
	if err != nil {
		return nil, fmt.Errorf("sign workflow call: %w", err)
	}
	secrets, err := from.OpenWorkerSigningSecrets(ctx, scope)
	if errors.Is(err, store.ErrWorkerSigningSecretUnreadable) {
		return nil, fmt.Errorf("sign workflow call: %w", err)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errSecretsNotRead, err)
	}
	if secrets.Current.Len() == 0 {
		return a, nil
	}
	body, err := proto.Marshal(a)
	if err != nil {
		return nil, fmt.Errorf("encode workflow call: %w", err)
	}
	timestamp := strconv.FormatInt(now.UTC().Unix(), 10)
	call := &workerv1.SignedCall{
		Body: body, Timestamp: timestamp,
		Signature: straitcrypto.SignRequest(secrets.Current.Reveal(), timestamp, a.GetRunId(), body),
	}
	if secrets.Previous.Len() > 0 {
		call.PreviousSignature = straitcrypto.SignRequest(secrets.Previous.Reveal(), timestamp, a.GetRunId(), body)
	}
	return sendable(&workerv1.TaskAssignment{
		RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(),
		ClaimGeneration: a.GetClaimGeneration(), RunKind: a.GetRunKind(), SignedCall: call,
	})
}

// openedOnce keeps what it read, so that a batch of calls reads the secrets of a scope one time.
type openedOnce struct {
	from   callSecrets
	opened map[store.TenantScope]openedSecrets
}

type openedSecrets struct {
	secrets store.WorkerSigningSecrets
	err     error
}

func readOnce(from callSecrets) callSecrets {
	return openedOnce{from: from, opened: map[store.TenantScope]openedSecrets{}}
}

func (o openedOnce) OpenWorkerSigningSecrets(ctx context.Context, scope store.TenantScope) (store.WorkerSigningSecrets, error) {
	got, ok := o.opened[scope]
	if !ok {
		got.secrets, got.err = o.from.OpenWorkerSigningSecrets(ctx, scope)
		o.opened[scope] = got
	}
	return got.secrets, got.err
}
