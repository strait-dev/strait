package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func fillPipelineVersionDest(dest []any, id string, createdAt time.Time) {
	*mustBe[*string](dest[0]) = id
	*mustBe[*string](dest[1]) = "pipeline-1"
	*mustBe[*int](dest[2]) = 2
	*mustBe[*string](dest[3]) = "project-1"
	*mustBe[*domain.PipelineDefinition](dest[4]) = domain.PipelineDefinition{
		Name: "Deploy", Slug: "deploy", Description: "deploy pipeline", Enabled: true,
		TimeoutSecs: 300, MaxConcurrentRuns: 4, MaxParallelSteps: 2,
		Cron: "*/5 * * * *", CronTimezone: "UTC", CronOverlapPolicy: domain.OverlapPolicySkip, UndoOnFailure: true,
	}
	*mustBe[*string](dest[5]) = "version-id-2"
	*mustBe[*string](dest[6]) = "user-a"
	*mustBe[*string](dest[7]) = "user-b"
	*mustBe[*time.Time](dest[8]) = createdAt
}

func requirePipelineVersion(t *testing.T, got *domain.PipelineVersion, id string, createdAt time.Time) {
	t.Helper()

	require.Equal(t, id, got.ID)
	require.Equal(t, "pipeline-1", got.PipelineID)
	require.Equal(t, 2, got.Version)
	require.Equal(t, "project-1", got.ProjectID)
	require.Equal(t, "Deploy", got.Name)
	require.Equal(t, "deploy", got.Slug)
	require.Equal(t, "deploy pipeline", got.Description)
	require.True(t, got.Enabled)
	require.Equal(t, 300, got.TimeoutSecs)
	require.Equal(t, 4, got.MaxConcurrentRuns)
	require.Equal(t, 2, got.MaxParallelSteps)
	require.Equal(t, "*/5 * * * *", got.Cron)
	require.Equal(t, "UTC", got.CronTimezone)
	require.Equal(t, domain.OverlapPolicySkip, got.CronOverlapPolicy)
	require.True(t, got.UndoOnFailure)
	require.Equal(t, "version-id-2", got.VersionID)
	require.Equal(t, "user-a", got.CreatedBy)
	require.Equal(t, "user-b", got.UpdatedBy)
	require.Equal(t, createdAt, got.CreatedAt)
}

func TestCountRunningPipelineRuns(t *testing.T) {
	t.Parallel()

	t.Run("scans count", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "index_state = 'pipeline_running'")
				require.Equal(t, []any{"pipeline-1"}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*int](dest[0]) = 3
					return nil
				}}
			},
		}

		got, err := New(db).CountRunningPipelineRuns(context.Background(), "pipeline-1")
		require.NoError(t, err)
		require.Equal(t, 3, got)
	})

	t.Run("wraps scan errors", func(t *testing.T) {
		t.Parallel()

		scanErr := errors.New("scan failed")
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error {
					return scanErr
				}}
			},
		}

		_, err := New(db).CountRunningPipelineRuns(context.Background(), "pipeline-1")
		require.ErrorContains(t, err, "count running pipeline runs")
		require.ErrorIs(t, err, scanErr)
	})
}

func TestPipelineVersionLookups(t *testing.T) {
	t.Parallel()

	t.Run("list scans versions and wraps row errors", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		rowErr := errors.New("rows failed")
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "ORDER BY version DESC")
				require.Equal(t, []any{"pipeline-1", 10}, args)
				return &mockRows{
					scanFns: []func(dest ...any) error{
						func(dest ...any) error {
							fillPipelineVersionDest(dest, "pipeline-1:v2", createdAt)
							return nil
						},
					},
					err: rowErr,
				}, nil
			},
		}

		_, err := New(db).ListPipelineVersions(context.Background(), "pipeline-1", 10)
		require.ErrorContains(t, err, "list pipeline versions rows")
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
			{name: "query", queryErr: errors.New("query failed"), wantString: "list pipeline versions"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "scan pipeline version"},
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

				_, err := New(db).ListPipelineVersions(context.Background(), "pipeline-1", 10)
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})

	t.Run("get by numeric version scans row", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "WHERE pipeline_id = $1 AND version = $2")
				require.Equal(t, []any{"pipeline-1", 2}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					fillPipelineVersionDest(dest, "pipeline-1:v2", createdAt)
					return nil
				}}
			},
		}

		got, err := New(db).GetPipelineVersion(context.Background(), "pipeline-1", 2)
		require.NoError(t, err)
		requirePipelineVersion(t, got, "pipeline-1:v2", createdAt)
	})

	t.Run("get by numeric version maps missing and wraps errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name    string
			scanErr error
			wantIs  error
		}{
			{name: "missing", scanErr: pgx.ErrNoRows, wantIs: ErrPipelineNotFound},
			{name: "scan error", scanErr: errors.New("scan failed")},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryRowFn: func(context.Context, string, ...any) pgx.Row {
						return &mockRow{scanFn: func(...any) error {
							return tc.scanErr
						}}
					},
				}

				_, err := New(db).GetPipelineVersion(context.Background(), "pipeline-1", 2)
				if tc.wantIs != nil {
					require.ErrorIs(t, err, tc.wantIs)
					return
				}
				require.ErrorContains(t, err, "get pipeline version")
				require.ErrorIs(t, err, tc.scanErr)
			})
		}
	})

	t.Run("get by version id scans row", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "WHERE pipeline_id = $1 AND version_id = $2")
				require.Equal(t, []any{"pipeline-1", "version-id-2"}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					fillPipelineVersionDest(dest, "pipeline-1:v2", createdAt)
					return nil
				}}
			},
		}

		got, err := New(db).GetPipelineVersionByVersionID(context.Background(), "pipeline-1", "version-id-2")
		require.NoError(t, err)
		requirePipelineVersion(t, got, "pipeline-1:v2", createdAt)
	})

	t.Run("get by version id maps missing and wraps errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name    string
			scanErr error
			wantIs  error
		}{
			{name: "missing", scanErr: pgx.ErrNoRows, wantIs: ErrPipelineVersionNotFound},
			{name: "scan error", scanErr: errors.New("scan failed")},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryRowFn: func(context.Context, string, ...any) pgx.Row {
						return &mockRow{scanFn: func(...any) error {
							return tc.scanErr
						}}
					},
				}

				_, err := New(db).GetPipelineVersionByVersionID(context.Background(), "pipeline-1", "version-id-2")
				if tc.wantIs != nil {
					require.ErrorIs(t, err, tc.wantIs)
					return
				}
				require.ErrorContains(t, err, "get pipeline version by version_id")
				require.ErrorIs(t, err, tc.scanErr)
			})
		}
	})
}
