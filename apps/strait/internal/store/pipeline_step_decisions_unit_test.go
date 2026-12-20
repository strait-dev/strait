package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestCreatePipelineStepDecision(t *testing.T) {
	t.Parallel()

	t.Run("sets default id and stores empty details as null", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		var insertArgs []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO pipeline_step_decisions")
				insertArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*time.Time](dest[0]) = createdAt
					return nil
				}}
			},
		}
		decision := &domain.PipelineStepDecision{
			PipelineRunID: "pipeline-run-1",
			StepRunID:     "step-run-1",
			StepRef:       "review",
			DecisionType:  "approval",
			Decision:      "approved",
			Explanation:   "manual approval",
			Details:       json.RawMessage{},
		}

		require.NoError(t, New(db).CreatePipelineStepDecision(context.Background(), decision))
		require.NotEmpty(t, decision.ID)
		require.Equal(t, createdAt, decision.CreatedAt)
		require.Len(t, insertArgs, 8)
		require.Equal(t, decision.ID, insertArgs[0])
		require.Equal(t, "pipeline-run-1", insertArgs[1])
		require.Equal(t, "step-run-1", insertArgs[2])
		require.Equal(t, "review", insertArgs[3])
		require.Equal(t, "approval", insertArgs[4])
		require.Equal(t, "approved", insertArgs[5])
		require.Equal(t, "manual approval", insertArgs[6])
		require.Nil(t, insertArgs[7])
	})

	t.Run("preserves explicit details", func(t *testing.T) {
		t.Parallel()

		var insertArgs []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, _ string, args ...any) pgx.Row {
				insertArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*time.Time](dest[0]) = time.Now().UTC()
					return nil
				}}
			},
		}
		decision := &domain.PipelineStepDecision{
			ID:            "decision-1",
			PipelineRunID: "pipeline-run-1",
			StepRunID:     "step-run-1",
			StepRef:       "review",
			DecisionType:  "approval",
			Decision:      "rejected",
			Explanation:   "manual rejection",
			Details:       json.RawMessage(`{"reason":"risk"}`),
		}

		require.NoError(t, New(db).CreatePipelineStepDecision(context.Background(), decision))
		require.JSONEq(t, `{"reason":"risk"}`, string(mustBe[json.RawMessage](insertArgs[7])))
	})

	t.Run("wraps insert errors", func(t *testing.T) {
		t.Parallel()

		insertErr := errors.New("insert failed")
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error {
					return insertErr
				}}
			},
		}

		err := New(db).CreatePipelineStepDecision(context.Background(), &domain.PipelineStepDecision{})
		require.ErrorContains(t, err, "create pipeline step decision")
		require.ErrorIs(t, err, insertErr)
	})
}

const decisionsProject = "0198a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b"

func TestListPipelineStepDecisions(t *testing.T) {
	t.Parallel()

	t.Run("defaults limit and scans empty details", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		var capturedSQL string
		var capturedArgs []any
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				capturedSQL = sql
				capturedArgs = append([]any(nil), args...)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						*mustBe[*string](dest[0]) = "decision-1"
						*mustBe[*string](dest[1]) = "pipeline-run-1"
						*mustBe[*string](dest[2]) = "step-run-1"
						*mustBe[*string](dest[3]) = "review"
						*mustBe[*string](dest[4]) = "approval"
						*mustBe[*string](dest[5]) = "approved"
						*mustBe[*string](dest[6]) = "ok"
						*mustBe[*time.Time](dest[8]) = createdAt
						return nil
					},
				}}, nil
			},
		}

		got, err := New(db).ListPipelineStepDecisions(context.Background(), ProjectScope{projectID: decisionsProject}, "pipeline-run-1", "", "", 0, nil)
		require.NoError(t, err)
		require.Contains(t, capturedSQL, "LIMIT $3")
		require.Equal(t, []any{"pipeline-run-1", decisionsProject, 100}, capturedArgs)
		require.Len(t, got, 1)
		require.Equal(t, "decision-1", got[0].ID)
		require.Equal(t, "pipeline-run-1", got[0].PipelineRunID)
		require.Equal(t, "step-run-1", got[0].StepRunID)
		require.Empty(t, got[0].Details)
		require.Equal(t, createdAt, got[0].CreatedAt)
	})

	t.Run("applies filters cursor and explicit limit", func(t *testing.T) {
		t.Parallel()

		cursor := time.Now().UTC()
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.True(t, strings.Contains(sql, "step_ref = $3") && strings.Contains(sql, "decision_type = $4"))
				require.Contains(t, sql, "created_at < $5")
				require.Contains(t, sql, "LIMIT $6")
				require.Equal(t, []any{"pipeline-run-1", decisionsProject, "review", "approval", cursor, 25}, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						*mustBe[*string](dest[0]) = "decision-1"
						*mustBe[*string](dest[1]) = "pipeline-run-1"
						*mustBe[*string](dest[2]) = "step-run-1"
						*mustBe[*string](dest[3]) = "review"
						*mustBe[*string](dest[4]) = "approval"
						*mustBe[*string](dest[5]) = "rejected"
						*mustBe[*string](dest[6]) = "risk"
						*mustBe[*[]byte](dest[7]) = []byte(`{"reason":"risk"}`)
						*mustBe[*time.Time](dest[8]) = cursor.Add(-time.Minute)
						return nil
					},
				}}, nil
			},
		}

		got, err := New(db).ListPipelineStepDecisions(context.Background(), ProjectScope{projectID: decisionsProject}, "pipeline-run-1", "review", "approval", 25, &domain.PageCursor{CreatedAt: cursor})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.JSONEq(t, `{"reason":"risk"}`, string(got[0].Details))
	})

	t.Run("wraps query scan and row errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			scanErr    error
			rowErr     error
			wantString string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantString: "list pipeline step decisions"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "list pipeline step decisions scan"},
			{name: "rows", rowErr: errors.New("rows failed"), wantString: "list pipeline step decisions rows"},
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
							rows.scanFns = []func(dest ...any) error{func(...any) error {
								return tc.scanErr
							}}
						}
						return rows, nil
					},
				}

				_, err := New(db).ListPipelineStepDecisions(context.Background(), ProjectScope{projectID: decisionsProject}, "pipeline-run-1", "", "", 10, nil)
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})
}
