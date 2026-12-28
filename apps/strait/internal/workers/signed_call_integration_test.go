//go:build integration

package workers

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

type workflowSender interface {
	WorkflowDispatch(ctx context.Context, call *workertask.WorkflowCall) (*workertask.Result, error)
}

// signedCallCase connects one worker, reached through sender, and answers each call it gets.
type signedCallCase struct {
	r      *routing
	sender workflowSender
	next   func() *workerv1.TaskAssignment
	answer func(*workerv1.TaskResult)
}

func (c signedCallCase) call(t *testing.T) *workerv1.TaskAssignment {
	t.Helper()
	run := c.r.workflowRun("checkout", "v2")
	encoded, err := proto.Marshal(&workerv1.WorkflowCall{Workflow: "checkout", CodeVersion: "v2", BudgetMs: 1000})
	require.NoError(t, err)
	var (
		got     *workertask.Result
		sendErr error
	)
	sends := tasks.New(t)
	ctx := within(t)
	sends.Go(func() {
		got, sendErr = c.sender.WorkflowDispatch(ctx, &workertask.WorkflowCall{
			Run: run, Workflow: "checkout", CodeVersion: "v2", IdempotencyKey: run.ID, Timeout: 10 * time.Second, MaxSteps: 100, Call: encoded,
		})
	})
	a := c.next()
	answer := result(a, []byte(`{}`))
	answer.WorkflowOutcome = &workerv1.WorkflowOutcome{Outcome: "completed"}
	c.answer(answer)
	sends.Wait()
	require.NoError(t, sendErr)
	assert.Equal(t, workertask.StatusSuccess, got.Status)
	return a
}

// A call is signed with the secret of the worker's key at the moment it is sent, on the stream of a gateway and on one
// of the process of the engine: a secret works at once, during a rotation both sign, and a deleted one signs no more.
func TestSignedCall_FollowsTheSecretOfTheWorker(t *testing.T) {
	workflows := []string{"checkout"}
	throughGateway := func(t *testing.T, r *routing, reads bool) signedCallCase {
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 2, work: neverAnswers, workflows: workflows, codeVersion: "v2", readsSignedCalls: reads})
		seen := 0
		return signedCallCase{r: r, sender: r.engine(r.q, r.q), answer: w.sendResult, next: func() *workerv1.TaskAssignment {
			seen++
			return w.waitFor(seen)[seen-1]
		}}
	}
	inProcess := func(t *testing.T, r *routing, reads bool) signedCallCase {
		server := r.newServer("")
		w := r.serveWorkers("", server).connect("w1", workerOptions{slots: 2, work: neverAnswers, workflows: workflows, codeVersion: "v2", readsSignedCalls: reads})
		seen := 0
		return signedCallCase{r: r, sender: server.WorkerDispatcher(testTokenSigningKey), answer: w.sendResult, next: func() *workerv1.TaskAssignment {
			seen++
			return w.waitFor(seen)[seen-1]
		}}
	}
	for name, connect := range map[string]func(*testing.T, *routing, bool) signedCallCase{"gateway": throughGateway, "in process": inProcess} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			r := newRouting(t)
			r.apiKey(domain.PermissionWorkflowsWrite)
			r.q.SetSecretEncryptionKey(strings.Repeat("k", 32))
			scope, err := store.NewProjectScope(r.projectID)
			require.NoError(t, err)
			c := connect(t, r, true)

			assert.Nil(t, c.call(t).GetSignedCall(), "there is no secret yet")

			// The secret of an environment is not that of a worker whose key has none.
			env := &domain.Environment{ProjectID: r.projectID, Name: "Other", Slug: "other-env"}
			require.NoError(t, r.q.CreateEnvironment(ctx, scope, env))
			other, err := store.NewScope(r.projectID, env.ID)
			require.NoError(t, err)
			_, _, err = r.q.RotateWorkerSigningSecret(ctx, other, 0)
			require.NoError(t, err)
			assert.Nil(t, c.call(t).GetSignedCall())

			first, _, err := r.q.RotateWorkerSigningSecret(ctx, scope, time.Hour)
			require.NoError(t, err)
			a := c.call(t)
			call, answer := readSignedCall(a, []string{string(first.Reveal())}, time.Now())
			require.Equal(t, "run", answer)
			assert.Equal(t, a.GetAssignmentId(), call.GetAssignmentId())
			assert.NotEmpty(t, call.GetRunTokenJwt())
			assert.Equal(t, "checkout", call.GetWorkflowCall().GetWorkflow())
			assert.Empty(t, a.GetRunTokenJwt(), "nothing of the call is beside its body")
			assert.Nil(t, a.GetWorkflowCall())

			second, _, err := r.q.RotateWorkerSigningSecret(ctx, scope, time.Hour)
			require.NoError(t, err)
			a = c.call(t)
			for _, secret := range []string{string(first.Reveal()), string(second.Reveal())} {
				_, answer = readSignedCall(a, []string{secret}, time.Now())
				assert.Equal(t, "run", answer)
			}

			require.NoError(t, r.q.DeleteWorkerSigningSecret(ctx, scope))
			assert.Nil(t, c.call(t).GetSignedCall())
		})
		t.Run(name+" with a worker of before", func(t *testing.T) {
			r := newRouting(t)
			r.apiKey(domain.PermissionWorkflowsWrite)
			r.q.SetSecretEncryptionKey(strings.Repeat("k", 32))
			scope, err := store.NewProjectScope(r.projectID)
			require.NoError(t, err)
			_, _, err = r.q.RotateWorkerSigningSecret(context.Background(), scope, 0)
			require.NoError(t, err)
			a := connect(t, r, false).call(t)
			assert.Nil(t, a.GetSignedCall())
			assert.Equal(t, "checkout", a.GetWorkflowCall().GetWorkflow())
		})
	}
}

// The read of the secret names its project itself. Row level security answers a statement without a scope with no row,
// which would read as "no secret" and send the call unsigned.
func TestSignedCall_TheSecretIsReadAsTheApplicationRole(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	owner := store.New(env.DB.Pool)
	projectID, _, _, _ := seedWorkerPlaneProject(t, ctx, owner, "a")
	other, _, _, _ := seedWorkerPlaneProject(t, ctx, owner, "b")
	owner.SetSecretEncryptionKey(strings.Repeat("k", 32))
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	secret, _, err := owner.RotateWorkerSigningSecret(ctx, scope, 0)
	require.NoError(t, err)

	app := workerPlaneAppRole(t, ctx, env)
	app.SetSecretEncryptionKey(strings.Repeat("k", 32))
	for name, from := range map[string]context.Context{"no scope": ctx, "the scope of another project": store.ProjectScopedContext(ctx, other)} {
		opened, err := app.OpenWorkerSigningSecrets(from, scope)
		require.NoError(t, err, name)
		assert.Equal(t, string(secret.Reveal()), string(opened.Current.Reveal()), name)
	}
}
