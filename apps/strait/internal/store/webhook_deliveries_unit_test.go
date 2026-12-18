package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func webhookDeliveryScanFn(now time.Time, withOptionalFields bool) func(dest ...any) error {
	return func(dest ...any) error {
		*mustBe[*string](dest[0]) = "delivery-1"
		*mustBe[*string](dest[3]) = "https://example.com/webhook"
		*mustBe[*string](dest[5]) = domain.WebhookStatusPending
		*mustBe[*int](dest[6]) = 1
		*mustBe[*int](dest[7]) = 3
		*mustBe[*time.Time](dest[12]) = now
		*mustBe[*time.Time](dest[13]) = now.Add(time.Second)
		*mustBe[*string](dest[18]) = "project-1"
		if len(dest) == 20 {
			// A read for the API ends with what the delivery waits for.
			*mustBe[**string](dest[19]) = nil
		}
		if len(dest) > 20 {
			*mustBe[*string](dest[19]) = "project-1"
		}
		if len(dest) > 20 {
			*mustBe[*string](dest[20]) = "org-1"
		}

		if !withOptionalFields {
			return nil
		}

		runID := "run-1"
		jobID := "job-1"
		retryPolicy := domain.WebhookRetryPolicyExponential
		statusCode := 500
		lastError := "failed"
		nextRetry := now.Add(time.Minute)
		deliveredAt := now.Add(2 * time.Minute)
		eventTriggerID := "event-trigger-1"
		subscriptionID := "subscription-1"
		webhookSecret := "secret"
		claimToken := "claim-token"
		leaseExpiresAt := now.Add(3 * time.Minute)

		*mustBe[**string](dest[1]) = &runID
		*mustBe[**string](dest[2]) = &jobID
		*mustBe[**string](dest[4]) = &retryPolicy
		*mustBe[**int](dest[8]) = &statusCode
		*mustBe[**string](dest[9]) = &lastError
		*mustBe[**time.Time](dest[10]) = &nextRetry
		*mustBe[**time.Time](dest[11]) = &deliveredAt
		*mustBe[**string](dest[14]) = &eventTriggerID
		*mustBe[**string](dest[15]) = &subscriptionID
		*mustBe[*[]byte](dest[16]) = []byte(`{"payload":true}`)
		*mustBe[**string](dest[17]) = &webhookSecret
		if len(dest) > 21 {
			*mustBe[**string](dest[21]) = &claimToken
		}
		if len(dest) > 22 {
			*mustBe[**time.Time](dest[22]) = &leaseExpiresAt
		}
		return nil
	}
}

func TestWebhookDeliveryCreateAndPayloadUnit(t *testing.T) {
	t.Parallel()

	t.Run("creates delivery with generated id and explicit payload", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, gotArgs ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO webhook_deliveries")
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*time.Time](dest[0]) = now
					*mustBe[*time.Time](dest[1]) = now
					return nil
				}}
			},
		}
		d := &domain.WebhookDelivery{
			RunID:       "run-1",
			JobID:       "job-1",
			WebhookURL:  "https://example.com/webhook",
			Status:      domain.WebhookStatusPending,
			MaxAttempts: 3,
			Payload:     json.RawMessage(`{"payload":true}`),
			DedupeKey:   "dedupe-1",
		}

		require.NoError(t, New(db).CreateWebhookDelivery(context.Background(), d))
		require.NotEmpty(t, d.ID)
		require.Equal(t, "run-1", args[1])
		require.Equal(t, "job-1", args[2])
		payload, ok := args[15].(json.RawMessage)
		require.True(t, ok)
		require.JSONEq(t, `{"payload":true}`, string(payload))
		require.Equal(t, "dedupe-1", args[16])
	})

	t.Run("dedupe conflict is idempotent", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			},
		}
		err := New(db).CreateWebhookDelivery(context.Background(), &domain.WebhookDelivery{DedupeKey: "dedupe-1"})
		require.NoError(t, err)

		err = New(db).CreateWebhookDelivery(context.Background(), &domain.WebhookDelivery{})
		require.ErrorContains(t, err, "create webhook delivery")
	})

	t.Run("payload derives from JSON last error only", func(t *testing.T) {
		t.Parallel()

		require.Nil(t, webhookDeliveryPayload(nil))
		require.Nil(t, webhookDeliveryPayload(&domain.WebhookDelivery{}))
		require.Nil(t, webhookDeliveryPayload(&domain.WebhookDelivery{LastError: "plain text"}))
		require.JSONEq(t, `{"error":true}`, string(webhookDeliveryPayload(&domain.WebhookDelivery{LastError: `{"error":true}`})))
		require.JSONEq(t, `{"explicit":true}`, string(webhookDeliveryPayload(&domain.WebhookDelivery{
			Payload:   json.RawMessage(`{"explicit":true}`),
			LastError: `{"ignored":true}`,
		})))
	})
}

func TestWebhookDeliveryRunWebhookUnit(t *testing.T) {
	t.Parallel()

	t.Run("validates enqueue inputs", func(t *testing.T) {
		t.Parallel()

		q := New(&mockDBTX{})
		tests := []struct {
			name string
			job  *domain.Job
			run  *domain.JobRun
			want string
		}{
			{name: "nil job", run: &domain.JobRun{}, want: "nil job"},
			{name: "nil run", job: &domain.Job{}, want: "nil run"},
			{name: "missing run id", job: &domain.Job{WebhookURL: "https://example.com"}, run: &domain.JobRun{JobID: "job-1"}, want: "missing run id"},
			{name: "missing job id", job: &domain.Job{WebhookURL: "https://example.com"}, run: &domain.JobRun{ID: "run-1"}, want: "missing job id"},
			{name: "missing webhook", job: &domain.Job{}, run: &domain.JobRun{ID: "run-1", JobID: "job-1"}, want: "missing webhook url"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				_, err := q.EnqueueRunWebhook(context.Background(), tc.job, tc.run, 0)
				require.ErrorContains(t, err, tc.want)
			})
		}
	})

	t.Run("enqueues run webhook with default attempts and payload", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		var args []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, gotArgs ...any) pgx.Row {
				require.Contains(t, sql, "event_type")
				args = append([]any(nil), gotArgs...)
				return &mockRow{scanFn: func(dest ...any) error {
					nextRetry := now.Add(time.Minute)
					*mustBe[**time.Time](dest[0]) = &nextRetry
					*mustBe[*time.Time](dest[1]) = now
					*mustBe[*time.Time](dest[2]) = now
					return nil
				}}
			},
		}

		d, err := New(db).EnqueueRunWebhook(
			context.Background(),
			&domain.Job{WebhookURL: "https://example.com/webhook", WebhookSecret: "secret"},
			&domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "project-1", Status: domain.RunStateCompleted, Attempt: 2, Result: json.RawMessage(`{"ok":true}`)},
			0,
		)
		require.NoError(t, err)
		require.Equal(t, 3, d.MaxAttempts)
		require.Equal(t, domain.WebhookRetryPolicyExponential, d.RetryPolicy)
		require.Equal(t, "secret", args[8])
		require.Contains(t, string(mustBe[[]byte](args[9])), `"run_id":"run-1"`)
		require.Equal(t, "run.completed", args[10])
		require.Equal(t, "project-1", args[11])

		enqueueErr := errors.New("enqueue failed")
		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return enqueueErr }}
		}
		_, err = New(db).EnqueueRunWebhook(context.Background(), &domain.Job{WebhookURL: "https://example.com"}, &domain.JobRun{ID: "run-1", JobID: "job-1", Status: domain.RunStateFailed}, 1)
		require.ErrorContains(t, err, "enqueue run webhook")
		require.ErrorIs(t, err, enqueueErr)
	})
}

func TestWebhookDeliveryUpdateClaimAndRetryUnit(t *testing.T) {
	t.Parallel()

	t.Run("updates deliveries and claimed deliveries", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "UPDATE webhook_deliveries")
				require.NotEmpty(t, args)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*time.Time](dest[0]) = now
					return nil
				}}
			},
		}
		d := &domain.WebhookDelivery{ID: "delivery-1", ClaimToken: "claim-token", RetryPolicy: domain.WebhookRetryPolicyFixed, Status: domain.WebhookStatusDelivered}

		require.NoError(t, New(db).UpdateWebhookDelivery(context.Background(), d))

		updateErr := errors.New("update failed")
		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return updateErr }}
		}
		require.ErrorIs(t, New(db).UpdateWebhookDelivery(context.Background(), d), updateErr)
	})

	t.Run("EVT-131 writes claimed outcomes in one statement", func(t *testing.T) {
		t.Parallel()

		written, err := New(&mockDBTX{}).UpdateClaimedWebhookDeliveries(context.Background(), nil)
		require.NoError(t, err)
		require.Empty(t, written)

		queryErr := errors.New("update failed")
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "UPDATE webhook_deliveries")
				require.Contains(t, sql, "wd.claim_token = o.claim_token")
				require.Equal(t, []string{"delivery-1", "delivery-2"}, args[0])
				require.Equal(t, []string{"token-1", "token-2"}, args[1])
				return nil, queryErr
			},
		}
		_, err = New(db).UpdateClaimedWebhookDeliveries(context.Background(), []*domain.WebhookDelivery{
			{ID: "delivery-1", ClaimToken: "token-1", Status: domain.WebhookStatusDelivered},
			{ID: "delivery-2", ClaimToken: "token-2", Status: domain.WebhookStatusDead},
		})
		require.ErrorIs(t, err, queryErr)
		require.ErrorContains(t, err, "update claimed webhook deliveries")
	})

	t.Run("retries and replays scoped deliveries", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.True(t, strings.Contains(sql, "status IN ('failed', 'dead')") || strings.Contains(sql, "INSERT INTO webhook_deliveries"))
				require.NotEmpty(t, args)
				return &mockRow{scanFn: webhookDeliveryScanFn(now, true)}
			},
		}
		got, err := New(db).RetryWebhookDeliveryScoped(context.Background(), scopedProject(unitScopeProjectID), "delivery-1")
		require.NoError(t, err)
		require.Equal(t, "delivery-1", got.ID)

		got, err = New(db).ReplayWebhookDeliveryScoped(context.Background(), scopedProject(unitScopeProjectID), "delivery-1")
		require.NoError(t, err)
		require.Equal(t, "delivery-1", got.ID)

		subscribed := true
		db.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				if strings.Contains(sql, "UPDATE webhook_deliveries") {
					return pgx.ErrNoRows
				}
				*mustBe[*bool](dest[0]) = subscribed
				return nil
			}}
		}
		_, err = New(db).RetryWebhookDeliveryScoped(context.Background(), scopedProject(unitScopeProjectID), "delivery-1")
		require.ErrorIs(t, err, ErrWebhookDeliveryNotRetriable)
		subscribed = false
		_, err = New(db).RetryWebhookDeliveryScoped(context.Background(), scopedProject(unitScopeProjectID), "delivery-1")
		require.ErrorIs(t, err, ErrWebhookDeliveryUnsubscribed)

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}
		_, err = New(db).RetryWebhookDeliveryScoped(context.Background(), scopedProject(unitScopeProjectID), "missing")
		require.ErrorIs(t, err, ErrWebhookDeliveryNotFound)
		_, err = New(db).ReplayWebhookDeliveryScoped(context.Background(), scopedProject(unitScopeProjectID), "missing")
		require.ErrorContains(t, err, "webhook delivery not found")
	})
}

func TestWebhookDeliveryClaimAndListUnit(t *testing.T) {
	t.Parallel()

	t.Run("EVT-132 claims with defaults for an unset host limit and lease", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "FOR UPDATE OF wd")
				require.Equal(t, 7, args[0])
				require.Equal(t, 7, args[1], "no more can be reserved than the claim takes")
				require.Equal(t, 7, args[2], "no host limit means the claim limit")
				require.Equal(t, []string{"example.com"}, args[3])
				require.Equal(t, []int{2}, args[4])
				require.Equal(t, int64(-5), args[5])
				require.NotEmpty(t, args[6])
				require.InDelta(t, 120, args[7], 0.001)
				return &mockRows{scanFns: []func(dest ...any) error{webhookDeliveryScanFn(now, true)}}, nil
			},
		}

		got, err := New(db).ClaimDueWebhookDeliveries(context.Background(),
			domain.WebhookClaim{Limit: 7, Reserved: 9, InFlight: map[string]int{"example.com": 2}, Start: -5})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, "claim-token", got[0].ClaimToken)
	})

	t.Run("EVT-132 a claim with no free slot asks for nothing", func(t *testing.T) {
		t.Parallel()

		got, err := New(&mockDBTX{}).ClaimDueWebhookDeliveries(context.Background(), domain.WebhookClaim{})
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("EVT-132 a failed claim says where it failed", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			scanErr    error
			rowErr     error
			wantString string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantString: "claim due webhook deliveries"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "claim due webhook deliveries scan"},
			{name: "rows", rowErr: errors.New("rows failed"), wantString: "claim due webhook deliveries rows"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
						if tc.queryErr != nil {
							return nil, tc.queryErr
						}
						rows := &mockRows{err: tc.rowErr}
						if tc.scanErr != nil {
							rows.scanFns = []func(dest ...any) error{func(...any) error { return tc.scanErr }}
						}
						return rows, nil
					},
				}

				_, err := New(db).ClaimDueWebhookDeliveries(context.Background(), domain.WebhookClaim{Limit: 1})
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})

	t.Run("lists deliveries with filters and pending queues", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		cursor := now.Add(time.Minute)
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				switch {
				case strings.Contains(sql, "LEFT JOIN jobs"):
					require.Contains(t, sql, "wd.status = $2")
					require.Contains(t, sql, "wd.created_at < $3")
					require.Equal(t, []any{unitScopeProjectID, domain.WebhookStatusPending, cursor, 10}, args)
					return &mockRows{scanFns: []func(dest ...any) error{webhookDeliveryScanFn(now, true)}}, nil
				case strings.Contains(sql, "LEFT JOIN projects"):
					require.Empty(t, args)
					return &mockRows{scanFns: []func(dest ...any) error{webhookDeliveryScanFn(now, true)}}, nil
				default:
					require.Contains(t, sql, "run_id IS NOT NULL")
					require.Empty(t, args)
					return &mockRows{scanFns: []func(dest ...any) error{webhookDeliveryScanFn(now, false)}}, nil
				}
			},
		}

		list, err := New(db).ListWebhookDeliveriesScoped(context.Background(), scopedProject(unitScopeProjectID), domain.WebhookStatusPending, 10, &domain.PageCursor{CreatedAt: cursor})
		require.NoError(t, err)
		require.Len(t, list, 1)

		pending, err := New(db).ListPendingWebhookRetries(context.Background())
		require.NoError(t, err)
		require.Equal(t, "org-1", pending[0].OrgID)

		runPending, err := New(db).ListPendingRunWebhookDeliveries(context.Background())
		require.NoError(t, err)
		require.Len(t, runPending, 1)
	})
}

func TestWebhookDeliveryGetDeleteScanAndCountersUnit(t *testing.T) {
	t.Parallel()

	t.Run("gets delivery and scans optional fields", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "WHERE id = $1")
				require.Equal(t, []any{"delivery-1", unitScopeProjectID}, args)
				return &mockRow{scanFn: webhookDeliveryScanFn(now, true)}
			},
		}
		got, err := New(db).GetWebhookDeliveryScoped(context.Background(), scopedProject(unitScopeProjectID), "delivery-1")
		require.NoError(t, err)
		require.Equal(t, "run-1", got.RunID)
		require.Equal(t, "secret", got.WebhookSecret)
		require.JSONEq(t, `{"payload":true}`, string(got.Payload))

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}
		_, err = New(db).GetWebhookDeliveryScoped(context.Background(), scopedProject(unitScopeProjectID), "missing")
		require.ErrorContains(t, err, "webhook delivery not found")
	})

	t.Run("deletes old deliveries and resets stuck deliveries", func(t *testing.T) {
		t.Parallel()

		before := time.Now().UTC()
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				switch {
				case strings.Contains(sql, "DELETE FROM webhook_deliveries"):
					require.Equal(t, []any{before, 1000}, args)
					return pgconn.NewCommandTag("DELETE 4"), nil
				default:
					require.Contains(t, sql, "UPDATE webhook_deliveries SET next_retry_at")
					require.Empty(t, args)
					return pgconn.NewCommandTag("UPDATE 2"), nil
				}
			},
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*int64](dest[0]) = 6
					return nil
				}}
			},
		}
		deleted, err := New(db).DeleteOldWebhookDeliveries(context.Background(), before, 0)
		require.NoError(t, err)
		require.Equal(t, 4, deleted)

		reset, err := New(db).ResetStuckWebhookDeliveries(context.Background())
		require.NoError(t, err)
		require.EqualValues(t, 2, reset)

		count, err := New(db).CountPendingWebhookDeliveries(context.Background())
		require.NoError(t, err)
		require.EqualValues(t, 6, count)

		execErr := errors.New("exec failed")
		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, execErr
		}
		_, err = New(db).DeleteOldWebhookDeliveries(context.Background(), before, 10)
		require.ErrorContains(t, err, "delete old webhook deliveries")
		_, err = New(db).ResetStuckWebhookDeliveries(context.Background())
		require.ErrorContains(t, err, "reset stuck webhook deliveries")
	})

	t.Run("scanner handles nil optionals and scan errors", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		got, err := scanWebhookDelivery(&mockRow{scanFn: webhookDeliveryScanFn(now, false)})
		require.NoError(t, err)
		require.Empty(t, got.RunID)
		require.Empty(t, got.Payload)

		got, err = scanWebhookDeliveryWithOrg(&mockRow{scanFn: webhookDeliveryScanFn(now, true)})
		require.NoError(t, err)
		require.Equal(t, "org-1", got.OrgID)

		got, err = scanClaimedWebhookDelivery(&mockRow{scanFn: webhookDeliveryScanFn(now, true)})
		require.NoError(t, err)
		require.Equal(t, "claim-token", got.ClaimToken)
		require.NotNil(t, got.LeaseExpiresAt)

		scanErr := errors.New("scan failed")
		_, err = scanWebhookDelivery(&mockRow{scanFn: func(...any) error { return scanErr }})
		require.ErrorIs(t, err, scanErr)
		_, err = scanWebhookDeliveryWithOrg(&mockRow{scanFn: func(...any) error { return scanErr }})
		require.ErrorIs(t, err, scanErr)
		_, err = scanClaimedWebhookDelivery(&mockRow{scanFn: func(...any) error { return scanErr }})
		require.ErrorIs(t, err, scanErr)
	})
}

// EVT-137: a job webhook announces how a run ended. A run that can still move,
// a job with no URL, or a missing job or run writes nothing.
func TestRunWebhookNeedsAFinishedRunAndAURL(t *testing.T) {
	t.Parallel()

	job := &domain.Job{ID: "job-1", WebhookURL: "https://example.com/webhook"}
	run := func(state domain.RunStateName) *domain.JobRun {
		return &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "project-1", Status: state}
	}
	type refusal struct {
		name string
		job  *domain.Job
		run  *domain.JobRun
	}
	cases := []refusal{
		{"empty URL", &domain.Job{ID: "job-1"}, run(domain.RunStateCompleted)},
		{"nil job", nil, run(domain.RunStateCompleted)},
		{"nil run", job, nil},
		{"run with no state", job, run("")},
	}
	for _, state := range domain.RunStates() {
		if !state.IsFinal() {
			cases = append(cases, refusal{string(state) + " run", job, run(state)})
		}
	}
	for _, tc := range cases {
		t.Run("EVT-137 nothing is created for a "+tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := New(scopedRefusingDB{t}).EnqueueRunWebhook(context.Background(), tc.job, tc.run, 3)

			require.Error(t, err)
		})
	}

	for _, state := range domain.FinalRunStates() {
		t.Run("EVT-137 a "+string(state)+" run is announced", func(t *testing.T) {
			t.Parallel()

			built, err := NewRunWebhookDelivery(job, run(state), 3)

			require.NoError(t, err)
			require.Equal(t, "run."+string(state), built.EventType)
		})
	}
}
