//go:build loadtest && integration

package loadtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

func TestWebhooks_ListDeliveries(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("GET", "/v2/webhook-deliveries/?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-webhook-deliveries", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-webhook-deliveries", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-webhook-deliveries", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestWebhooks_ListDeliveriesLegacyRoute(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("GET", "/v2/webhook-deliveries?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-webhook-deliveries-legacy", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-webhook-deliveries-legacy", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestWebhookSubscriptions_Create(t *testing.T) {
	projectID := newProject(t)

	// A project may have only so many active subscriptions, and any number that are off.
	tgt := newTargeter("POST", "/v2/webhook-subscriptions/", func() []byte {
		return fmt.Appendf(nil,
			`{"project_id":"%s","webhook_url":"https://example.com/wh-%s","event_types":["run.completed","run.failed"],"enabled":false}`,
			projectID, newID(),
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "create-webhook-sub", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "create-webhook-sub", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "create-webhook-sub", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestWebhookSubscriptions_List(t *testing.T) {
	projectID := newProject(t)
	for range 15 {
		seedWebhookSubscription(t, projectID)
	}

	tgt := newTargeter("GET", "/v2/webhook-subscriptions/?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-webhook-subs", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-webhook-subs", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-webhook-subs", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestWebhookSubscriptions_Delete(t *testing.T) {
	projectID := newProject(t)

	subIDs := make([]string, baselineRequests())
	for i := range subIDs {
		subIDs[i] = seedWebhookSubscription(t, projectID)
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(subIDs))
		tgt.Method = "DELETE"
		tgt.URL = baseURL + "/v2/webhook-subscriptions/" + subIDs[pos]
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "delete-webhook-sub", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
}

func TestWebhooks_GetDelivery(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	deliveryIDs := make([]string, 200)
	ctx := context.Background()
	for i := range 200 {
		delivery := &domain.WebhookDelivery{
			RunID:       runID,
			JobID:       jobID,
			WebhookURL:  "https://example.com/webhooks/get-" + newID(),
			RetryPolicy: domain.WebhookRetryPolicyExponential,
			Status:      domain.WebhookStatusFailed,
			Attempts:    1,
			MaxAttempts: 3,
			LastError:   "failed delivery",
		}
		require.NoError(t,

			testStore.
				CreateWebhookDelivery(ctx, delivery))

		deliveryIDs[i] = delivery.ID
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(deliveryIDs))
		tgt.Method = "GET"
		tgt.URL = baseURL + "/v2/webhook-deliveries/" + deliveryIDs[pos]
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-webhook-delivery", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-webhook-delivery", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "get-webhook-delivery", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestWebhooks_RetryDelivery(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	deliveryIDs := make([]string, baselineRequests())
	ctx := context.Background()
	now := time.Now().UTC()
	for i := range deliveryIDs {
		nextRetry := now.Add(time.Minute)
		delivery := &domain.WebhookDelivery{
			RunID:       runID,
			JobID:       jobID,
			WebhookURL:  "https://example.com/webhooks/retry-" + newID(),
			RetryPolicy: domain.WebhookRetryPolicyExponential,
			Status:      domain.WebhookStatusFailed,
			Attempts:    2,
			MaxAttempts: 5,
			LastError:   "retry candidate",
			NextRetryAt: &nextRetry,
		}
		require.NoError(t,

			testStore.
				CreateWebhookDelivery(ctx, delivery))

		deliveryIDs[i] = delivery.ID
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(deliveryIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/webhook-deliveries/" + deliveryIDs[pos] + "/replay"
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "retry-webhook-delivery", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "retry-webhook-delivery", tgt)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "retry-webhook-delivery", tgt)
		assertNoServerErrors(t, m)
	})
}

// churnCall is one request of the subscription churn: its operation, status and time.
type churnCall struct {
	Op     string
	Status int
	Took   time.Duration
}

// churnSend sends one management request and returns its status and decoded answer, for a goroutine where
// require must not be called.
func churnSend(ctx context.Context, method, path, body string) (status int, answer map[string]any, err error) {
	var reader io.Reader = http.NoBody
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, baseURL+path, reader)
	if err != nil {
		return 0, nil, fmt.Errorf("build %s %s: %w", method, path, err)
	}
	req.Header = internalHeader()
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read %s %s: %w", method, path, err)
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out, nil
}

// TestWebhookSubscriptions_Churn is LOAD-023: workers create, update (rotate the secret), list and delete
// subscriptions at once; every call succeeds, each operation's p99 stays under the bound, and no churned
// subscription is left behind.
func TestWebhookSubscriptions_Churn(t *testing.T) {
	workers := envInt("LOADTEST_WEBHOOK_CHURN_WORKERS", 8)
	cycles := envInt("LOADTEST_WEBHOOK_CHURN_CYCLES", 25) // full: 50 workers x 100 cycles
	bound := envDuration("LOADTEST_WEBHOOK_CHURN_P99", time.Second)
	projectID := newProject(t)

	calls := make([][]churnCall, workers)
	ids := make([][]string, workers)
	errs := make([]error, workers)
	group := tasks.New(t)
	for w := range workers {
		group.Go(func() {
			ctx := context.Background()
			call := func(op, method, path, body string) (map[string]any, bool) {
				start := time.Now()
				status, out, err := churnSend(ctx, method, path, body)
				calls[w] = append(calls[w], churnCall{Op: op, Status: status, Took: time.Since(start)})
				if err != nil {
					errs[w] = err
					return nil, false
				}
				return out, status < http.StatusMultipleChoices
			}
			for range cycles {
				out, ok := call("create", http.MethodPost, "/v2/webhook-subscriptions/", fmt.Sprintf(
					`{"project_id":%q,"webhook_url":"https://example.com/churn-%s","event_types":["run.completed"]}`, projectID, newID()))
				id, _ := out["id"].(string)
				if !ok || id == "" {
					continue
				}
				ids[w] = append(ids[w], id)
				call("update", http.MethodPost, "/v2/webhook-subscriptions/"+id+"/rotate-secret", "")
				call("list", http.MethodGet, "/v2/webhook-subscriptions/?project_id="+projectID, "")
				call("delete", http.MethodDelete, "/v2/webhook-subscriptions/"+id, "")
			}
		})
	}
	group.Wait()
	require.NoError(t, errors.Join(errs...))

	byOp := map[string][]time.Duration{}
	failed := map[string]int{}
	var churned []string
	for w := range workers {
		for _, c := range calls[w] {
			byOp[c.Op] = append(byOp[c.Op], c.Took)
			if c.Status >= http.StatusMultipleChoices {
				failed[fmt.Sprintf("%s %d", c.Op, c.Status)]++
			}
		}
		churned = append(churned, ids[w]...)
	}
	var left int
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM webhook_subscriptions WHERE id = ANY($1::uuid[])`, churned).Scan(&left))
	for _, op := range []string{"create", "update", "list", "delete"} {
		s := summarize(byOp[op])
		t.Logf("LOAD-023 %s: %s", op, s)
		assert.Lessf(t, s.P99, bound, "LOAD-023: %s p99 %s is over the bound %s", op, s.P99, bound)
	}
	t.Logf("LOAD-023 %d workers x %d cycles: created=%d failed calls=%v left behind=%d", workers, cycles, len(churned), failed, left)
	assert.Len(t, churned, workers*cycles, "LOAD-023: a create failed")
	assert.Empty(t, failed, "LOAD-023: a call of the churn failed")
	assert.Zero(t, left, "LOAD-023: a deleted subscription is still stored")
}
