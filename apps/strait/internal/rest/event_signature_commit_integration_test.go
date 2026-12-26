//go:build integration

package rest

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

const signedEventPayload = `{"order":1}`

// signedEventAPI is the API with one signed event source that starts one job.
type signedEventAPI struct {
	appRoleAPI
	projectID, jobID, signature string
}

func newSignedEventAPI(t *testing.T) signedEventAPI {
	t.Helper()
	ctx := context.Background()
	api := newDispatchAPI(t)
	api.srv.encryptor = roundTripEncryptor{}
	projectID := testutil.ID("signed-commit")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-signed-commit", Name: "signed"}))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &projectID})

	const secret = "whsec-test"
	sealed, err := roundTripEncryptor{}.Encrypt([]byte(secret))
	require.NoError(t, err)
	source := &domain.EventSource{
		ProjectID: projectID, Name: "signed", Enabled: true,
		SignatureHeader: "X-Signature", SignatureAlgorithm: "hmac-sha256", SignatureSecretEnc: sealed,
	}
	require.NoError(t, api.admin.CreateEventSource(ctx, source))
	require.NoError(t, api.admin.CreateEventSubscription(ctx, &domain.EventSubscription{
		SourceID: source.ID, TargetType: "job", TargetID: job.ID, Enabled: true,
	}))
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(signedEventPayload))
	return signedEventAPI{
		appRoleAPI: api, projectID: projectID, jobID: job.ID,
		signature: "sha256=" + hex.EncodeToString(mac.Sum(nil)),
	}
}

func (a signedEventAPI) sendWith(ctx context.Context, signature string) *httptest.ResponseRecorder {
	body := `{"source":"signed","project_id":"` + a.projectID + `","payload":` + signedEventPayload + `}`
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/events", strings.NewReader(body))
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", a.projectID)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", signature)
	rec := httptest.NewRecorder()
	publicidtest.Customer(a.srv).ServeHTTP(rec, req)
	return rec
}

func (a signedEventAPI) send(ctx context.Context) *httptest.ResponseRecorder {
	return a.sendWith(ctx, a.signature)
}

func (a signedEventAPI) runs(t *testing.T) int {
	t.Helper()
	return a.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, a.jobID)
}

func (a signedEventAPI) claims(t *testing.T) int {
	t.Helper()
	return a.count(t, `SELECT count(*) FROM idempotency_keys WHERE project_id = $1 AND key LIKE 'event-source-signature:%'`, a.projectID)
}

// The replay claim of a signed event commits with the event. When the request transaction fails to
// commit, nothing of the event is stored, so the sender's retry must be taken.
func TestSignedEvent_FailedCommitLetsTheSenderRetry(t *testing.T) {
	ctx := context.Background()
	api := newSignedEventAPI(t)

	pool := api.srv.txPool
	api.srv.txPool = idemTxPool{TxBeginner: pool, failCommit: true}
	failed := api.send(ctx)
	require.GreaterOrEqual(t, failed.Code, http.StatusInternalServerError, failed.Body.String())
	require.Zero(t, api.count(t, `SELECT count(*) FROM events WHERE project_id = $1`, api.projectID))
	api.srv.txPool = pool

	retry := api.send(ctx)
	assert.Equal(t, http.StatusCreated, retry.Code, retry.Body.String())
	assert.Equal(t, 1, api.runs(t))
}

func TestSignedEvent_ClaimStandsWithTheEvent(t *testing.T) {
	ctx := context.Background()

	t.Run("TRIG-057 a valid signature is accepted and claimed, TRIG-060 and a replay stays refused", func(t *testing.T) {
		api := newSignedEventAPI(t)

		first := api.send(ctx)
		require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
		assert.Equal(t, 1, api.claims(t))
		for range 2 {
			replay := api.send(ctx)
			assert.Equal(t, http.StatusUnauthorized, replay.Code, replay.Body.String())
		}
		assert.Equal(t, 1, api.runs(t))
		assert.Equal(t, 1, api.claims(t))
	})

	t.Run("TRIG-058 a wrong signature is refused and claims nothing", func(t *testing.T) {
		api := newSignedEventAPI(t)

		refused := api.sendWith(ctx, "sha256="+strings.Repeat("0", 64))
		assert.Equal(t, http.StatusUnauthorized, refused.Code, refused.Body.String())
		assert.Zero(t, api.claims(t))
		assert.Zero(t, api.runs(t))

		accepted := api.send(ctx)
		assert.Equal(t, http.StatusCreated, accepted.Code, accepted.Body.String())
	})

	t.Run("TRIG-060 a target that failed releases the claim and the retry starts it", func(t *testing.T) {
		api := newSignedEventAPI(t)
		api.refuseRunsOf(t, api.jobID, "internal_error")

		failed := api.send(ctx)
		require.Equal(t, http.StatusServiceUnavailable, failed.Code, failed.Body.String())
		require.Equal(t, 1, api.count(t, `SELECT count(*) FROM events WHERE project_id = $1`, api.projectID))
		assert.Zero(t, api.claims(t))
		_, err := api.db.Pool.Exec(ctx, `DROP FUNCTION dispatch_refuse_run() CASCADE`)
		require.NoError(t, err)

		retry := api.send(ctx)
		assert.Equal(t, http.StatusCreated, retry.Code, retry.Body.String())
		assert.Equal(t, 1, api.runs(t))
		assert.Equal(t, http.StatusUnauthorized, api.send(ctx).Code)
	})

	t.Run("TRIG-060 a dispatch that cannot be stored leaves no claim", func(t *testing.T) {
		api := newSignedEventAPI(t)
		_, err := api.db.Pool.Exec(ctx, `ALTER TABLE event_subscriptions RENAME TO event_subscriptions_away`)
		require.NoError(t, err)
		failed := api.send(ctx)
		_, err = api.db.Pool.Exec(ctx, `ALTER TABLE event_subscriptions_away RENAME TO event_subscriptions`)
		require.NoError(t, err)
		require.Equal(t, http.StatusServiceUnavailable, failed.Code, failed.Body.String())

		retry := api.send(ctx)
		assert.Equal(t, http.StatusCreated, retry.Code, retry.Body.String())
		assert.Equal(t, 1, api.runs(t))
	})
}

// heldCommitPool stops each commit of a request until the test says how it ends.
type heldCommitPool struct {
	store.TxBeginner
	held chan chan error
}

func (p heldCommitPool) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := p.TxBeginner.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return heldCommit{Tx: tx, held: p.held}, nil
}

type heldCommit struct {
	pgx.Tx
	held chan chan error
}

func (c heldCommit) Commit(ctx context.Context) error {
	verdict := make(chan error)
	c.held <- verdict
	if err := <-verdict; err != nil {
		_ = c.Tx.Rollback(ctx)
		return err
	}
	return c.Tx.Commit(ctx)
}

// A delivery that overlaps another of the same signature is answered while the other is still open. It is
// told to send again and not refused for good, because the other may fail.
func TestSignedEvent_OverlappingDeliveries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		commit    error
		wantFirst int
		wantThird int
	}{
		{"TRIG-125 the first commits and the next delivery is a replay", nil, http.StatusCreated, http.StatusUnauthorized},
		{"TRIG-125 the first fails and the next delivery starts the run", errors.New("commit failed"), http.StatusInternalServerError, http.StatusCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			api := newSignedEventAPI(t)
			pool := api.srv.txPool
			held := heldCommitPool{TxBeginner: pool, held: make(chan chan error, 1)}
			api.srv.txPool = held

			var first *httptest.ResponseRecorder
			sending := tasks.New(t)
			sending.Go(func() { first = api.send(ctx) })
			verdict := <-held.held

			second := api.send(ctx)
			assert.Equal(t, http.StatusConflict, second.Code, second.Body.String())
			assert.Contains(t, second.Body.String(), "event_in_flight")

			verdict <- tc.commit
			sending.Wait()
			assert.Equal(t, tc.wantFirst, first.Code, first.Body.String())

			api.srv.txPool = pool
			third := api.send(ctx)
			assert.Equal(t, tc.wantThird, third.Code, third.Body.String())
			assert.Equal(t, 1, api.runs(t))
		})
	}

	t.Run("TRIG-125 deliveries at once start one run", func(t *testing.T) {
		ctx := context.Background()
		api := newSignedEventAPI(t)
		codes := make([]int, 8)
		sending := tasks.New(t)
		for i := range codes {
			sending.Go(func() { codes[i] = api.send(ctx).Code })
		}
		sending.Wait()

		accepted := 0
		for _, code := range codes {
			if code == http.StatusCreated {
				accepted++
				continue
			}
			assert.Contains(t, []int{http.StatusConflict, http.StatusUnauthorized}, code)
		}
		assert.Equal(t, 1, accepted)
		assert.Equal(t, 1, api.runs(t))
	})
}
