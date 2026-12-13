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

type workflowStepScanFunc func(dest ...any) error

func (f workflowStepScanFunc) Scan(dest ...any) error {
	return f(dest...)
}

func fillWorkflowStepDest(dest []any, id string, createdAt time.Time) {
	jobID := "job-1"
	subWorkflowID := "sub-workflow-1"
	eventKey := "event-1"
	eventNotifyURL := "https://notify.example.test/hook"
	eventEmitKey := "emit-1"
	concurrencyKey := "tenant-1"
	resourceClass := "large"
	costGateThreshold := int64(12_000)
	costGateTimeout := 45
	costGateDefaultAction := "skip"
	compensationJobID := "compensate-job-1"

	*mustBe[*string](dest[0]) = id
	*mustBe[*string](dest[1]) = "workflow-1"
	*mustBe[**string](dest[2]) = &jobID
	*mustBe[*string](dest[3]) = "step-a"
	*mustBe[*[]string](dest[4]) = []string{"root"}
	*mustBe[*[]byte](dest[5]) = []byte(`{"if":true}`)
	*mustBe[*string](dest[6]) = string(domain.SkipDependents)
	*mustBe[*[]byte](dest[7]) = []byte(`{"payload":true}`)
	*mustBe[*string](dest[8]) = string(domain.WorkflowStepTypeWaitForEvent)
	*mustBe[*int](dest[9]) = 60
	*mustBe[*[]string](dest[10]) = []string{"user-1"}
	*mustBe[*int](dest[11]) = 3
	*mustBe[*string](dest[12]) = string(domain.RetryBackoffFixed)
	*mustBe[*int](dest[13]) = 5
	*mustBe[*int](dest[14]) = 120
	*mustBe[*int](dest[15]) = 300
	*mustBe[*string](dest[16]) = ".result"
	*mustBe[**string](dest[17]) = &subWorkflowID
	*mustBe[*int](dest[18]) = 2
	*mustBe[**string](dest[19]) = &eventKey
	*mustBe[*int](dest[20]) = 3600
	*mustBe[**string](dest[21]) = &eventNotifyURL
	*mustBe[*[]byte](dest[22]) = []byte(`{"has":["state"]}`)
	*mustBe[*int](dest[23]) = 90
	*mustBe[**string](dest[24]) = &eventEmitKey
	*mustBe[**string](dest[25]) = &concurrencyKey
	*mustBe[**string](dest[26]) = &resourceClass
	*mustBe[**int64](dest[27]) = &costGateThreshold
	*mustBe[**int](dest[28]) = &costGateTimeout
	*mustBe[**string](dest[29]) = &costGateDefaultAction
	*mustBe[*int](dest[30]) = 180
	*mustBe[*[]byte](dest[31]) = []byte(`{"on_complete":true}`)
	*mustBe[**string](dest[32]) = &compensationJobID
	*mustBe[*int](dest[33]) = 15
	*mustBe[*time.Time](dest[34]) = createdAt
}

func TestCreateWorkflowStep(t *testing.T) {
	t.Parallel()

	t.Run("sets defaults and stores empty optional fields as null", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		var insertArgs []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "INSERT INTO workflow_steps")
				insertArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*time.Time](dest[0]) = createdAt
					return nil
				}}
			},
		}

		step := &domain.WorkflowStep{
			WorkflowID:         "workflow-1",
			StepRef:            "step-a",
			Condition:          json.RawMessage{},
			Payload:            json.RawMessage{},
			StageNotifications: json.RawMessage{},
		}

		require.NoError(t, New(db).CreateWorkflowStep(context.Background(), step))
		require.NotEmpty(t, step.ID)
		require.Equal(t, domain.FailWorkflow, step.OnFailure)
		require.Equal(t, domain.WorkflowStepTypeJob, step.StepType)
		require.Equal(t, domain.RetryBackoffExponential, step.RetryBackoff)
		require.Empty(t, step.DependsOn)
		require.Empty(t, step.ApprovalApprovers)
		require.Equal(t, "small", step.ResourceClass)
		require.Equal(t, createdAt, step.CreatedAt)
		require.Len(t, insertArgs, 34)
		require.Equal(t, step.ID, insertArgs[0])
		require.Nil(t, insertArgs[2])
		require.Nil(t, insertArgs[5])
		require.Equal(t, string(domain.FailWorkflow), insertArgs[6])
		require.Nil(t, insertArgs[7])
		require.Equal(t, string(domain.WorkflowStepTypeJob), insertArgs[8])
		require.Equal(t, []string{}, insertArgs[10])
		require.Equal(t, string(domain.RetryBackoffExponential), insertArgs[12])
		require.Nil(t, insertArgs[17])
		require.Nil(t, insertArgs[19])
		require.Nil(t, insertArgs[21])
		require.Nil(t, insertArgs[23])
		require.Equal(t, "small", insertArgs[25])
		require.Nil(t, insertArgs[26])
		require.Nil(t, insertArgs[27])
		require.Nil(t, insertArgs[28])
		require.Nil(t, insertArgs[30])
		require.Nil(t, insertArgs[31])
	})

	t.Run("preserves explicit values", func(t *testing.T) {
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
		step := &domain.WorkflowStep{
			ID:                        "step-1",
			WorkflowID:                "workflow-1",
			JobID:                     "job-1",
			StepRef:                   "step-a",
			DependsOn:                 []string{"root"},
			Condition:                 json.RawMessage(`{"if":true}`),
			OnFailure:                 domain.Continue,
			Payload:                   json.RawMessage(`{"input":1}`),
			StepType:                  domain.WorkflowStepTypeSleep,
			ApprovalApprovers:         []string{"user-1"},
			RetryBackoff:              domain.RetryBackoffFixed,
			SubWorkflowID:             "sub-workflow-1",
			EventKey:                  "event-1",
			EventNotifyURL:            "https://notify.example.test/hook",
			EventEmitKey:              "emit-1",
			ResourceClass:             "large",
			CostGateThresholdMicrousd: 12_000,
			CostGateTimeoutSecs:       45,
			CostGateDefaultAction:     "skip",
			StageNotifications:        json.RawMessage(`{"on_complete":true}`),
			CompensationJobID:         "compensate-job-1",
		}

		require.NoError(t, New(db).CreateWorkflowStep(context.Background(), step))
		require.Equal(t, "job-1", insertArgs[2])
		require.JSONEq(t, `{"if":true}`, string(mustBe[json.RawMessage](insertArgs[5])))
		require.JSONEq(t, `{"input":1}`, string(mustBe[json.RawMessage](insertArgs[7])))
		require.Equal(t, string(domain.WorkflowStepTypeSleep), insertArgs[8])
		require.Equal(t, []string{"user-1"}, insertArgs[10])
		require.Equal(t, "sub-workflow-1", insertArgs[17])
		require.Equal(t, "event-1", insertArgs[19])
		require.Equal(t, "https://notify.example.test/hook", insertArgs[21])
		require.Equal(t, "emit-1", insertArgs[23])
		require.Equal(t, "large", insertArgs[25])
		require.Equal(t, int64(12_000), insertArgs[26])
		require.Equal(t, 45, insertArgs[27])
		require.Equal(t, "skip", insertArgs[28])
		require.JSONEq(t, `{"on_complete":true}`, string(mustBe[json.RawMessage](insertArgs[30])))
		require.Equal(t, "compensate-job-1", insertArgs[31])
	})

	t.Run("wraps insert error", func(t *testing.T) {
		t.Parallel()

		insertErr := errors.New("insert failed")
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error {
					return insertErr
				}}
			},
		}

		err := New(db).CreateWorkflowStep(context.Background(), &domain.WorkflowStep{})
		require.ErrorContains(t, err, "create workflow step")
		require.ErrorIs(t, err, insertErr)
	})
}

func TestWorkflowStepLookupsAndLists(t *testing.T) {
	t.Parallel()

	t.Run("get maps missing row", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error {
					return pgx.ErrNoRows
				}}
			},
		}

		_, err := New(db).GetWorkflowStep(context.Background(), "missing")
		require.ErrorIs(t, err, ErrWorkflowStepNotFound)
	})

	t.Run("get wraps scan errors", func(t *testing.T) {
		t.Parallel()

		scanErr := errors.New("scan failed")
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error {
					return scanErr
				}}
			},
		}

		_, err := New(db).GetWorkflowStep(context.Background(), "step-1")
		require.ErrorContains(t, err, "get workflow step")
		require.ErrorIs(t, err, scanErr)
	})

	t.Run("list scans steps and wraps row errors", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		rowErr := errors.New("rows failed")
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "ORDER BY ws.created_at ASC")
				require.Equal(t, []any{"workflow-1"}, args)
				return &mockRows{
					scanFns: []func(dest ...any) error{
						func(dest ...any) error {
							fillWorkflowStepDest(dest, "step-1", createdAt)
							return nil
						},
					},
					err: rowErr,
				}, nil
			},
		}

		_, err := New(db).ListStepsByWorkflow(context.Background(), "workflow-1")
		require.ErrorContains(t, err, "list workflow steps rows")
		require.ErrorIs(t, err, rowErr)
	})

	t.Run("list wraps query and scan errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			scanErr    error
			wantString string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantString: "list workflow steps"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "list workflow steps scan"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
						if tc.queryErr != nil {
							return nil, tc.queryErr
						}
						return &mockRows{scanFns: []func(dest ...any) error{
							func(...any) error {
								return tc.scanErr
							},
						}}, nil
					},
				}

				_, err := New(db).ListStepsByWorkflow(context.Background(), "workflow-1")
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})
}

func TestDeleteStepsByWorkflow(t *testing.T) {
	t.Parallel()

	t.Run("uses workflow scope", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				require.Contains(t, sql, "EXISTS (SELECT 1 FROM workflows")
				require.Equal(t, []any{"workflow-1"}, args)
				return pgconn.NewCommandTag("DELETE 2"), nil
			},
		}

		require.NoError(t, New(db).DeleteStepsByWorkflow(context.Background(), "workflow-1"))
	})

	t.Run("wraps delete errors", func(t *testing.T) {
		t.Parallel()

		deleteErr := errors.New("delete failed")
		db := &mockDBTX{
			execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
				return pgconn.CommandTag{}, deleteErr
			},
		}

		err := New(db).DeleteStepsByWorkflow(context.Background(), "workflow-1")
		require.ErrorContains(t, err, "delete workflow steps by workflow")
		require.ErrorIs(t, err, deleteErr)
	})
}

func TestScanWorkflowStep(t *testing.T) {
	t.Parallel()

	t.Run("populates optional fields", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		got, err := scanWorkflowStep(workflowStepScanFunc(func(dest ...any) error {
			fillWorkflowStepDest(dest, "step-1", createdAt)
			return nil
		}))
		require.NoError(t, err)
		require.Equal(t, "step-1", got.ID)
		require.Equal(t, "workflow-1", got.WorkflowID)
		require.Equal(t, "job-1", got.JobID)
		require.Equal(t, []string{"root"}, got.DependsOn)
		require.JSONEq(t, `{"if":true}`, string(got.Condition))
		require.Equal(t, domain.SkipDependents, got.OnFailure)
		require.JSONEq(t, `{"payload":true}`, string(got.Payload))
		require.Equal(t, domain.WorkflowStepTypeWaitForEvent, got.StepType)
		require.Equal(t, []string{"user-1"}, got.ApprovalApprovers)
		require.Equal(t, domain.RetryBackoffFixed, got.RetryBackoff)
		require.Equal(t, "sub-workflow-1", got.SubWorkflowID)
		require.Equal(t, "event-1", got.EventKey)
		require.Equal(t, "https://notify.example.test/hook", got.EventNotifyURL)
		require.JSONEq(t, `{"has":["state"]}`, string(got.EventFilterExpr))
		require.Equal(t, "emit-1", got.EventEmitKey)
		require.Equal(t, "tenant-1", got.ConcurrencyKey)
		require.Equal(t, "large", got.ResourceClass)
		require.Equal(t, int64(12_000), got.CostGateThresholdMicrousd)
		require.Equal(t, 45, got.CostGateTimeoutSecs)
		require.Equal(t, "skip", got.CostGateDefaultAction)
		require.JSONEq(t, `{"on_complete":true}`, string(got.StageNotifications))
		require.Equal(t, "compensate-job-1", got.CompensationJobID)
		require.Equal(t, createdAt, got.CreatedAt)
	})

	t.Run("defaults missing resource class and keeps empty optional fields", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		got, err := scanWorkflowStep(workflowStepScanFunc(func(dest ...any) error {
			*mustBe[*string](dest[0]) = "step-1"
			*mustBe[*string](dest[1]) = "workflow-1"
			*mustBe[*string](dest[3]) = "step-a"
			*mustBe[*[]string](dest[4]) = []string{}
			*mustBe[*string](dest[6]) = string(domain.FailWorkflow)
			*mustBe[*string](dest[8]) = string(domain.WorkflowStepTypeJob)
			*mustBe[*[]string](dest[10]) = []string{}
			*mustBe[*string](dest[12]) = string(domain.RetryBackoffExponential)
			*mustBe[*time.Time](dest[34]) = createdAt
			return nil
		}))
		require.NoError(t, err)
		require.Empty(t, got.JobID)
		require.Empty(t, got.Condition)
		require.Empty(t, got.Payload)
		require.Empty(t, got.SubWorkflowID)
		require.Empty(t, got.EventKey)
		require.Empty(t, got.EventNotifyURL)
		require.Empty(t, got.EventFilterExpr)
		require.Empty(t, got.EventEmitKey)
		require.Empty(t, got.ConcurrencyKey)
		require.Equal(t, "small", got.ResourceClass)
		require.Zero(t, got.CostGateThresholdMicrousd)
		require.Zero(t, got.CostGateTimeoutSecs)
		require.Empty(t, got.CostGateDefaultAction)
		require.Empty(t, got.StageNotifications)
		require.Empty(t, got.CompensationJobID)
	})

	t.Run("returns scan errors", func(t *testing.T) {
		t.Parallel()

		scanErr := errors.New("scan failed")
		_, err := scanWorkflowStep(workflowStepScanFunc(func(...any) error {
			return scanErr
		}))
		require.ErrorIs(t, err, scanErr)
	})

	t.Run("select lists remain aligned", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
				require.True(t, strings.Contains(sql, "cost_gate_default_action") && strings.Contains(sql, "compensation_timeout_secs"))
				return &mockRows{}, nil
			},
		}

		_, err := New(db).ListStepsByWorkflow(context.Background(), "workflow-1")
		require.NoError(t, err)
	})
}
