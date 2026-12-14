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

func fillPipelineVersionDest(dest []any, id string, createdAt time.Time) {
	*mustBe[*string](dest[0]) = id
	*mustBe[*string](dest[1]) = "pipeline-1"
	*mustBe[*int](dest[2]) = 2
	*mustBe[*string](dest[3]) = "project-1"
	*mustBe[*string](dest[4]) = "Deploy"
	*mustBe[*string](dest[5]) = "deploy"
	*mustBe[*string](dest[6]) = "deploy pipeline"
	*mustBe[*bool](dest[7]) = true
	*mustBe[*int](dest[8]) = 300
	*mustBe[*int](dest[9]) = 4
	*mustBe[*int](dest[10]) = 2
	*mustBe[*string](dest[11]) = "*/5 * * * *"
	*mustBe[*string](dest[12]) = "UTC"
	*mustBe[*bool](dest[13]) = true
	*mustBe[*bool](dest[14]) = true
	*mustBe[*string](dest[15]) = "version-id-2"
	*mustBe[*string](dest[16]) = "user-a"
	*mustBe[*string](dest[17]) = "user-b"
	*mustBe[*time.Time](dest[18]) = createdAt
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
	require.True(t, got.SkipIfRunning)
	require.True(t, got.UndoOnFailure)
	require.Equal(t, "version-id-2", got.VersionID)
	require.Equal(t, "user-a", got.CreatedBy)
	require.Equal(t, "user-b", got.UpdatedBy)
	require.Equal(t, createdAt, got.CreatedAt)
}

func TestPipelineVersionSnapshotID(t *testing.T) {
	t.Parallel()

	require.Equal(t, "pipeline-1:v7", pipelineVersionSnapshotID("pipeline-1", 7))
}

func TestCreatePipelineVersionSnapshot(t *testing.T) {
	t.Parallel()

	t.Run("executes version and step snapshot sequence", func(t *testing.T) {
		t.Parallel()

		var seen []string
		db := &mockDBTX{
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				switch {
				case strings.Contains(sql, "INSERT INTO pipeline_versions"):
					seen = append(seen, "version")
					require.Equal(t, []any{"pipeline-1:v2", "pipeline-1", 2}, args)
					return pgconn.NewCommandTag("INSERT 0 1"), nil
				case strings.Contains(sql, "DELETE FROM pipeline_version_steps"):
					seen = append(seen, "clear")
					require.Equal(t, []any{"pipeline-1:v2"}, args)
					return pgconn.NewCommandTag("DELETE 3"), nil
				case strings.Contains(sql, "INSERT INTO pipeline_version_steps"):
					seen = append(seen, "steps")
					require.Equal(t, []any{"pipeline-1:v2", "pipeline-1"}, args)
					return pgconn.NewCommandTag("INSERT 0 3"), nil
				default:
					require.Failf(t, "unexpected SQL", "%s", sql)
					return pgconn.CommandTag{}, nil
				}
			},
		}

		require.NoError(t, New(db).CreatePipelineVersionSnapshot(context.Background(), "pipeline-1", 2))
		require.Equal(t, []string{"version", "clear", "steps"}, seen)
	})

	t.Run("maps empty version insert to pipeline not found", func(t *testing.T) {
		t.Parallel()

		var execs int
		db := &mockDBTX{
			execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
				execs++
				return pgconn.NewCommandTag("INSERT 0 0"), nil
			},
		}

		err := New(db).CreatePipelineVersionSnapshot(context.Background(), "missing", 1)
		require.ErrorIs(t, err, ErrPipelineNotFound)
		require.Equal(t, 1, execs)
	})

	t.Run("wraps each exec failure", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			failAt     int
			wantString string
		}{
			{name: "version", failAt: 1, wantString: "insert pipeline version snapshot"},
			{name: "clear", failAt: 2, wantString: "clear pipeline version steps"},
			{name: "steps", failAt: 3, wantString: "insert pipeline version steps snapshot"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				execErr := errors.New("exec failed")
				var execs int
				db := &mockDBTX{
					execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
						execs++
						if execs == tc.failAt {
							return pgconn.CommandTag{}, execErr
						}
						return pgconn.NewCommandTag("INSERT 0 1"), nil
					},
				}

				err := New(db).CreatePipelineVersionSnapshot(context.Background(), "pipeline-1", 1)
				require.ErrorContains(t, err, tc.wantString)
				require.ErrorIs(t, err, execErr)
			})
		}
	})
}

func TestListStepsByPipelineVersion(t *testing.T) {
	t.Parallel()

	t.Run("scans steps and wraps row errors", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		rowErr := errors.New("rows failed")
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "JOIN pipeline_versions")
				require.Equal(t, []any{"pipeline-1", 2}, args)
				return &mockRows{
					scanFns: []func(dest ...any) error{
						func(dest ...any) error {
							fillPipelineStepDest(dest, "step-1", createdAt)
							return nil
						},
					},
					err: rowErr,
				}, nil
			},
		}

		_, err := New(db).ListStepsByPipelineVersion(context.Background(), "pipeline-1", 2)
		require.ErrorContains(t, err, "list steps by pipeline version rows")
		require.ErrorIs(t, err, rowErr)
	})

	t.Run("wraps query and scan errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			queryErr   error
			scanErr    error
			wantString string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantString: "list steps by pipeline version"},
			{name: "scan", scanErr: errors.New("scan failed"), wantString: "list steps by pipeline version scan"},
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

				_, err := New(db).ListStepsByPipelineVersion(context.Background(), "pipeline-1", 2)
				require.ErrorContains(t, err, tc.wantString)
			})
		}
	})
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
