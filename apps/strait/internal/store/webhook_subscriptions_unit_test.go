package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func webhookSubscriptionScanFn(now time.Time) func(dest ...any) error {
	return func(dest ...any) error {
		*mustBe[*string](dest[0]) = "sub-1"
		*mustBe[*string](dest[1]) = "project-1"
		*mustBe[*string](dest[2]) = "https://example.com/webhook"
		*mustBe[*[]string](dest[3]) = []string{domain.WebhookEventRunCompleted, domain.WebhookEventRunFailed}
		*mustBe[*string](dest[4]) = "secret-current"
		*mustBe[*bool](dest[5]) = true
		*mustBe[*time.Time](dest[6]) = now
		return nil
	}
}

func TestWebhookSubscriptionCreateAndLimitsUnit(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	var insertCalls int
	db := &mockDBTX{}
	db.queryRowFn = func(_ context.Context, sql string, args ...any) pgx.Row {
		switch {
		case strings.Contains(sql, "pg_try_advisory_xact_lock"):
			require.Contains(t, mustBe[string](args[0]), "webhook_")
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*bool](dest[0]) = true
				return nil
			}}
		case strings.Contains(sql, "current_setting"):
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*string](dest[0]), *mustBe[*string](dest[1]) = "project-ctx", ""
				return nil
			}}
		case strings.Contains(sql, "COUNT(*)") && strings.Contains(sql, "projects WHERE org_id"):
			require.Equal(t, "org-1", args[0])
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*int](dest[0]) = 1
				return nil
			}}
		case strings.Contains(sql, "COUNT(*)") && strings.Contains(sql, "WHERE project_id = $1 AND active = true"):
			require.Equal(t, "project-1", args[0])
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*int](dest[0]) = 1
				return nil
			}}
		case strings.Contains(sql, "INSERT INTO webhook_subscriptions"):
			insertCalls++
			require.NotEmpty(t, args[0])
			require.Equal(t, "project-1", args[1])
			require.Equal(t, "https://example.com/webhook", args[2])
			require.Equal(t, []string{domain.WebhookEventRunCompleted}, args[3])
			require.Equal(t, "secret-current", args[4])
			require.True(t, mustBe[bool](args[5]))
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*time.Time](dest[0]) = now
				return nil
			}}
		default:
			require.Failf(t, "unexpected query", "%s", sql)
			return &mockRow{}
		}
	}
	var execs []string
	db.execFn = func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
		execs = append(execs, sql)
		switch {
		case strings.Contains(sql, "set_config('app.platform_scope', 'on', true)"):
			require.Empty(t, args)
		case strings.Contains(sql, "set_config('app.platform_scope', $2, true)"):
			require.Equal(t, []any{"project-ctx", ""}, args)
		default:
			require.Failf(t, "unexpected exec", "%s", sql)
		}
		return pgconn.NewCommandTag("SELECT 1"), nil
	}

	q := New(db)
	sub := &domain.WebhookSubscription{
		ProjectID:  "project-1",
		WebhookURL: "https://example.com/webhook",
		EventTypes: []string{domain.WebhookEventRunCompleted},
		Secret:     "secret-current",
		Active:     true,
	}
	require.NoError(t, q.CreateWebhookSubscriptionWithLimits(context.Background(), sub, "org-1", 2, 2))
	require.NotEmpty(t, sub.ID)
	require.Equal(t, now, sub.CreatedAt)
	require.Equal(t, 1, insertCalls)
	// Outside a transaction the platform scope travels in the context, so no
	// statement of its own sets it.
	require.Empty(t, execs)

	limitDB := &mockDBTX{execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
		return pgconn.NewCommandTag("SELECT 1"), nil
	}, queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
		return &mockRow{scanFn: func(dest ...any) error {
			switch {
			case strings.Contains(sql, "pg_try_advisory_xact_lock"):
				*mustBe[*bool](dest[0]) = true
			case strings.Contains(sql, "current_setting"):
				*mustBe[*string](dest[0]), *mustBe[*string](dest[1]) = "", ""
			case strings.Contains(sql, "COUNT(*)") && strings.Contains(sql, "projects WHERE org_id"):
				*mustBe[*int](dest[0]) = 3
			default:
				require.Failf(t, "unexpected query", "%s", sql)
			}
			return nil
		}}
	}}
	err := New(limitDB).CreateWebhookSubscriptionWithLimits(
		context.Background(),
		&domain.WebhookSubscription{ProjectID: "project-1"},
		"org-1",
		3,
		-1,
	)
	require.ErrorIs(t, err, ErrWebhookEndpointLimitExceeded)

	err = New(limitDB).CreateWebhookSubscriptionWithOrgLimit(
		context.Background(),
		&domain.WebhookSubscription{ProjectID: "project-1"},
		"org-1",
		3,
	)
	require.ErrorIs(t, err, ErrWebhookEndpointLimitExceeded)

	projectLimitDB := &mockDBTX{queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
		return &mockRow{scanFn: func(dest ...any) error {
			switch {
			case strings.Contains(sql, "pg_try_advisory_xact_lock"):
				*mustBe[*bool](dest[0]) = true
			case strings.Contains(sql, "COUNT(*)") && strings.Contains(sql, "WHERE project_id = $1 AND active = true"):
				*mustBe[*int](dest[0]) = 2
			default:
				require.Failf(t, "unexpected query", "%s", sql)
			}
			return nil
		}}
	}}
	err = New(projectLimitDB).CreateWebhookSubscriptionWithLimits(
		context.Background(),
		&domain.WebhookSubscription{ProjectID: "project-1"},
		"",
		-1,
		2,
	)
	require.ErrorIs(t, err, ErrWebhookProjectLimitExceeded)
}

func TestWebhookSubscriptionDuplicateAndLockErrorsUnit(t *testing.T) {
	t.Parallel()

	duplicate := &pgconn.PgError{Code: "23505"}
	db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
		return &mockRow{scanFn: func(...any) error { return duplicate }}
	}}
	err := New(db).CreateWebhookSubscription(context.Background(), &domain.WebhookSubscription{})
	require.ErrorIs(t, err, ErrWebhookSubscriptionDuplicate)

	skipped := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
		return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
	}}
	err = New(skipped).CreateWebhookSubscription(context.Background(), &domain.WebhookSubscription{})
	require.ErrorIs(t, err, ErrWebhookSubscriptionDuplicate, "a skipped conflicting insert is a duplicate")

	lockErr := errors.New("lock failed")
	lockDB := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
		return &mockRow{scanFn: func(...any) error { return lockErr }}
	}}
	err = New(lockDB).CreateWebhookSubscriptionWithLimits(
		context.Background(),
		&domain.WebhookSubscription{ProjectID: "project-1"},
		"org-1",
		1,
		-1,
	)
	require.ErrorIs(t, err, lockErr)
	require.Contains(t, err.Error(), "lock webhook endpoint limit")
}

func TestWebhookSubscriptionOrgCountErrorUnit(t *testing.T) {
	t.Parallel()

	countErr := errors.New("count failed")
	db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
		return &mockRow{scanFn: func(...any) error { return countErr }}
	}}

	_, err := New(db).countWebhookSubscriptionsByOrgIgnoringProjectRLS(context.Background(), "org-1")
	require.ErrorIs(t, err, countErr)
	require.Contains(t, err.Error(), "count webhook subscriptions by org")
}

func TestWebhookSubscriptionListGetDeleteAndSecretsUnit(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	grace := now.Add(time.Hour)
	db := &mockDBTX{}
	db.queryFn = func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
		require.Contains(t, sql, "WHERE project_id = $1 AND active = TRUE")
		require.Equal(t, []any{"project-1"}, args)
		return &mockRows{scanFns: []func(dest ...any) error{
			webhookSubscriptionScanFn(now),
			webhookSubscriptionScanFn(now.Add(time.Minute)),
		}}, nil
	}
	db.queryRowFn = func(_ context.Context, sql string, args ...any) pgx.Row {
		switch {
		case strings.Contains(sql, "SELECT id, project_id"):
			require.Equal(t, []any{"sub-1"}, args)
			return &mockRow{scanFn: webhookSubscriptionScanFn(now)}
		case strings.Contains(sql, "SELECT secret, previous_secret"):
			require.Equal(t, []any{"sub-1"}, args)
			return &mockRow{scanFn: func(dest ...any) error {
				prev := "secret-previous"
				*mustBe[*string](dest[0]) = "secret-current"
				*mustBe[**string](dest[1]) = &prev
				*mustBe[**time.Time](dest[2]) = &grace
				return nil
			}}
		default:
			require.Failf(t, "unexpected query", "%s", sql)
			return &mockRow{}
		}
	}
	var deleteExecs []string
	db.execFn = func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
		deleteExecs = append(deleteExecs, sql)
		switch {
		case strings.Contains(sql, "FOR UPDATE") && !strings.Contains(sql, "SET status"):
			require.Equal(t, []any{"sub-1", unitScopeProjectID}, args)
			return pgconn.NewCommandTag("SELECT 1"), nil
		case strings.Contains(sql, "SET status = 'canceled'"):
			require.Equal(t, []any{"sub-1", unitScopeProjectID}, args)
			return pgconn.NewCommandTag("UPDATE 2"), nil
		case strings.Contains(sql, "DELETE FROM webhook_subscriptions"):
			require.Equal(t, []any{"sub-1", unitScopeProjectID}, args)
			return pgconn.NewCommandTag("DELETE 1"), nil
		case strings.Contains(sql, "UPDATE webhook_subscriptions") && strings.Contains(sql, "previous_secret = secret"):
			require.Equal(t, "sub-1", args[0])
			require.Equal(t, "secret-new", args[1])
			require.Equal(t, grace, args[2])
			return pgconn.NewCommandTag("UPDATE 1"), nil
		default:
			require.Failf(t, "unexpected exec", "%s", sql)
			return pgconn.CommandTag{}, nil
		}
	}

	q := New(db)
	subs, err := q.ListWebhookSubscriptions(context.Background(), "project-1")
	require.NoError(t, err)
	require.Len(t, subs, 2)
	require.Equal(t, []string{domain.WebhookEventRunCompleted, domain.WebhookEventRunFailed}, subs[0].EventTypes)

	got, err := q.GetWebhookSubscription(context.Background(), "sub-1")
	require.NoError(t, err)
	require.Equal(t, "https://example.com/webhook", got.WebhookURL)

	current, previous, gotGrace, err := q.GetWebhookSubscriptionSecrets(context.Background(), "sub-1")
	require.NoError(t, err)
	require.Equal(t, "secret-current", current)
	require.Equal(t, "secret-previous", previous)
	require.Equal(t, &grace, gotGrace)

	require.NoError(t, q.RotateWebhookSecret(context.Background(), scopedProject(unitScopeProjectID), "sub-1", "secret-new", grace))
	require.NoError(t, q.DeleteWebhookSubscription(context.Background(), scopedProject(unitScopeProjectID), "sub-1"))
	require.Len(t, deleteExecs, 4)
}

func TestWebhookSubscriptionErrorPathsUnit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "list query error wraps",
			run: func(t *testing.T) {
				t.Helper()
				queryErr := errors.New("query failed")
				db := &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
					return nil, queryErr
				}}
				_, err := New(db).ListWebhookSubscriptions(context.Background(), "project-1")
				require.ErrorIs(t, err, queryErr)
				require.Contains(t, err.Error(), "list webhook subscriptions")
			},
		},
		{
			name: "list scan error wraps",
			run: func(t *testing.T) {
				t.Helper()
				scanErr := errors.New("scan failed")
				db := &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
					return &mockRows{scanFns: []func(dest ...any) error{func(...any) error { return scanErr }}}, nil
				}}
				_, err := New(db).ListWebhookSubscriptions(context.Background(), "project-1")
				require.ErrorIs(t, err, scanErr)
				require.Contains(t, err.Error(), "list webhook subscriptions scan")
			},
		},
		{
			name: "list rows error wraps",
			run: func(t *testing.T) {
				t.Helper()
				rowsErr := errors.New("rows failed")
				db := &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
					return &mockRows{err: rowsErr}, nil
				}}
				_, err := New(db).ListWebhookSubscriptions(context.Background(), "project-1")
				require.ErrorIs(t, err, rowsErr)
				require.Contains(t, err.Error(), "list webhook subscriptions rows")
			},
		},
		{
			name: "get not found maps sentinel",
			run: func(t *testing.T) {
				t.Helper()
				db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
					return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
				}}
				_, err := New(db).GetWebhookSubscription(context.Background(), "missing")
				require.ErrorIs(t, err, ErrWebhookSubscriptionNotFound)
			},
		},
		{
			name: "delete cancel error wraps",
			run: func(t *testing.T) {
				t.Helper()
				execErr := errors.New("cancel failed")
				db := &mockDBTX{execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
					if strings.Contains(sql, "SET status = 'canceled'") {
						return pgconn.CommandTag{}, execErr
					}
					return pgconn.NewCommandTag("SELECT 1"), nil
				}}
				err := New(db).DeleteWebhookSubscription(context.Background(), scopedProject(unitScopeProjectID), "sub-1")
				require.ErrorIs(t, err, execErr)
				require.Contains(t, err.Error(), "cancel the deliveries")
			},
		},
		{
			name: "delete not found maps sentinel",
			run: func(t *testing.T) {
				t.Helper()
				var calls int
				db := &mockDBTX{execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
					calls++
					if calls == 1 {
						return pgconn.NewCommandTag("UPDATE 0"), nil
					}
					return pgconn.NewCommandTag("DELETE 0"), nil
				}}
				err := New(db).DeleteWebhookSubscription(context.Background(), scopedProject(unitScopeProjectID), "missing")
				require.ErrorIs(t, err, ErrWebhookSubscriptionNotFound)
			},
		},
		{
			name: "rotate not found maps sentinel",
			run: func(t *testing.T) {
				t.Helper()
				db := &mockDBTX{execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
					return pgconn.NewCommandTag("UPDATE 0"), nil
				}}
				err := New(db).RotateWebhookSecret(context.Background(), scopedProject(unitScopeProjectID), "missing", "new", time.Now())
				require.ErrorIs(t, err, ErrWebhookSubscriptionNotFound)
			},
		},
		{
			name: "secrets not found is a missing subscription",
			run: func(t *testing.T) {
				t.Helper()
				db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
					return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
				}}
				current, previous, grace, err := New(db).GetWebhookSubscriptionSecrets(context.Background(), "missing")
				require.ErrorIs(t, err, ErrWebhookSubscriptionNotFound)
				require.Empty(t, current)
				require.Empty(t, previous)
				require.Nil(t, grace)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}

// A transaction that could not be put back under its project must say so next
// to the error of the work it did in the platform scope.
func TestInPlatformScopeJoinsTheRestoreErrorUnit(t *testing.T) {
	t.Parallel()

	workErr := errors.New("work failed")
	restoreErr := errors.New("restore failed")
	db := &mockDBTX{}
	db.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
		require.Contains(t, sql, "current_setting")
		return &mockRow{scanFn: func(dest ...any) error {
			*mustBe[*string](dest[0]), *mustBe[*string](dest[1]) = "project-ctx", ""
			return nil
		}}
	}
	db.execFn = func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
		if strings.Contains(sql, "set_config('app.platform_scope', $2, true)") {
			require.Equal(t, []any{"project-ctx", ""}, args)
			return pgconn.CommandTag{}, restoreErr
		}
		return pgconn.NewCommandTag("SELECT 1"), nil
	}

	err := New(db).inPlatformScope(context.Background(), func() error { return workErr })
	require.ErrorIs(t, err, workErr)
	require.ErrorIs(t, err, restoreErr)
}
