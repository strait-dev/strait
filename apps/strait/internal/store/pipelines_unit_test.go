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

type pipelineScanFunc func(dest ...any) error

func (f pipelineScanFunc) Scan(dest ...any) error {
	return f(dest...)
}

func fillPipelineDest(dest []any, id string, createdAt time.Time) {
	description := "ships jobs"
	cron := "*/5 * * * *"
	cronTimezone := "UTC"
	versionID := "version-1"
	versionPolicy := string(domain.VersionPolicyLatest)
	createdBy := "user-create"
	updatedBy := "user-update"

	*mustBe[*string](dest[0]) = id
	*mustBe[*string](dest[1]) = "project-1"
	*mustBe[*string](dest[2]) = "Deploy"
	*mustBe[*string](dest[3]) = "deploy"
	*mustBe[**string](dest[4]) = &description
	*mustBe[*bool](dest[5]) = true
	*mustBe[*int](dest[6]) = 3
	*mustBe[*int](dest[7]) = 300
	*mustBe[*int](dest[8]) = 4
	*mustBe[*int](dest[9]) = 2
	*mustBe[**string](dest[10]) = &cron
	*mustBe[**string](dest[11]) = &cronTimezone
	*mustBe[*domain.CronOverlapPolicy](dest[12]) = domain.OverlapPolicySkip
	*mustBe[*bool](dest[13]) = true
	*mustBe[*[]byte](dest[14]) = []byte(`{"team":"platform"}`)
	*mustBe[**string](dest[15]) = &versionID
	*mustBe[**string](dest[16]) = &versionPolicy
	*mustBe[*bool](dest[17]) = true
	*mustBe[**string](dest[18]) = &createdBy
	*mustBe[**string](dest[19]) = &updatedBy
	*mustBe[*time.Time](dest[20]) = createdAt
	*mustBe[*time.Time](dest[21]) = createdAt.Add(time.Minute)
}

func testPipeline() *domain.Pipeline {
	return &domain.Pipeline{
		ProjectID:           "project-1",
		Name:                "Deploy",
		Slug:                "deploy",
		Description:         "ships jobs",
		Tags:                map[string]string{"team": "platform"},
		Enabled:             true,
		TimeoutSecs:         300,
		MaxConcurrentRuns:   4,
		MaxParallelSteps:    2,
		Cron:                "*/5 * * * *",
		CronTimezone:        "UTC",
		CronOverlapPolicy:   domain.OverlapPolicySkip,
		UndoOnFailure:       true,
		BackwardsCompatible: true,
		CreatedBy:           "user-create",
		UpdatedBy:           "user-update",
	}
}

func TestCreatePipeline(t *testing.T) {
	t.Parallel()

	t.Run("sets defaults and inserts with current project context", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		queryRows := 0
		var insertArgs []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				queryRows++
				if strings.Contains(sql, "current_setting") {
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*string](dest[0]) = "project-1"
						return nil
					}}
				}
				require.Contains(t, sql, "INSERT INTO pipelines")
				insertArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*time.Time](dest[0]) = createdAt
					*mustBe[*time.Time](dest[1]) = createdAt.Add(time.Second)
					*mustBe[*int](dest[2]) = 1
					return nil
				}}
			},
		}
		wf := testPipeline()

		require.NoError(t, New(db).CreatePipeline(context.Background(), wf))
		require.NotEmpty(t, wf.ID)
		require.NotEmpty(t, wf.VersionID)
		require.Equal(t, domain.VersionPolicyPin, wf.VersionPolicy)
		require.Equal(t, 1, wf.Version)
		require.Equal(t, createdAt, wf.CreatedAt)
		require.Equal(t, 2, queryRows)
		require.Len(t, insertArgs, 22)
		require.Empty(t, insertArgs[18], "a caller bound to no environment makes a project-wide pipeline")
		require.Equal(t, "project-1", insertArgs[1])
		require.JSONEq(t, `{"team":"platform"}`, string(mustBe[[]byte](insertArgs[12])))
	})

	t.Run("preserves provided id version and policy inputs", func(t *testing.T) {
		t.Parallel()

		var insertArgs []any
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				if strings.Contains(sql, "current_setting") {
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*string](dest[0]) = ""
						return nil
					}}
				}
				insertArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*time.Time](dest[0]) = time.Now().UTC()
					*mustBe[*time.Time](dest[1]) = time.Now().UTC()
					*mustBe[*int](dest[2]) = 1
					return nil
				}}
			},
		}
		wf := testPipeline()
		wf.ID = "pipeline-1"
		wf.VersionID = "version-custom"
		wf.VersionPolicy = domain.VersionPolicyLatest

		require.NoError(t, New(db).CreatePipeline(context.Background(), wf))
		require.Equal(t, "pipeline-1", wf.ID)
		require.Equal(t, "version-custom", wf.VersionID)
		require.Equal(t, domain.VersionPolicyLatest, wf.VersionPolicy)
		require.Equal(t, "version-custom", insertArgs[13])
		require.Equal(t, string(domain.VersionPolicyLatest), insertArgs[14])
	})

	t.Run("rejects mismatched project context before insert", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
				require.Contains(t, sql, "current_setting")
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*string](dest[0]) = "different-project"
					return nil
				}}
			},
		}

		err := New(db).CreatePipeline(context.Background(), testPipeline())
		require.ErrorIs(t, err, ErrProjectContextMismatch)
		require.ErrorContains(t, err, "create pipeline")
	})
}

func TestPipelineLookups(t *testing.T) {
	t.Parallel()

	t.Run("get pipeline maps missing rows", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error {
					return pgx.ErrNoRows
				}}
			},
		}

		_, err := New(db).GetPipeline(context.Background(), "missing")
		require.ErrorIs(t, err, ErrPipelineNotFound)
	})

	t.Run("get pipeline by slug maps scan errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error {
					return errors.New("scan failed")
				}}
			},
		}

		_, err := New(db).GetPipelineBySlug(context.Background(), "project-1", "deploy")
		require.ErrorContains(t, err, "get pipeline by slug")
		require.ErrorContains(t, err, "scan failed")
	})

	t.Run("get pipeline scans optional fields", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "FROM pipelines")
				require.Equal(t, []any{"pipeline-1"}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					fillPipelineDest(dest, "pipeline-1", createdAt)
					return nil
				}}
			},
		}

		got, err := New(db).GetPipeline(context.Background(), "pipeline-1")
		require.NoError(t, err)
		require.Equal(t, "pipeline-1", got.ID)
		require.Equal(t, "ships jobs", got.Description)
		require.Equal(t, "*/5 * * * *", got.Cron)
		require.Equal(t, "UTC", got.CronTimezone)
		require.Equal(t, domain.VersionPolicyLatest, got.VersionPolicy)
		require.Equal(t, "platform", got.Tags["team"])
		require.Equal(t, "user-create", got.CreatedBy)
		require.Equal(t, "user-update", got.UpdatedBy)
	})
}

func TestPipelineListQueries(t *testing.T) {
	t.Parallel()

	t.Run("list pipelines applies cursor and limit", func(t *testing.T) {
		t.Parallel()

		cursor := time.Now().UTC()
		createdAt := cursor.Add(-time.Minute)
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "created_at < $2")
				require.Contains(t, sql, "LIMIT $3")
				require.Equal(t, []any{unitScopeProjectID, cursor, 2}, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						fillPipelineDest(dest, "pipeline-1", createdAt)
						return nil
					},
				}}, nil
			},
		}

		got, err := New(db).ListPipelinesScoped(context.Background(), scopedProject(unitScopeProjectID), 2, &domain.PageCursor{CreatedAt: cursor})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, "pipeline-1", got[0].ID)
	})

	t.Run("list pipelines wraps query scan and row errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name     string
			rows     pgx.Rows
			queryErr error
			want     string
		}{
			{name: "query", queryErr: errors.New("query failed"), want: "list pipelines"},
			{name: "scan", rows: &mockRows{scanFns: []func(dest ...any) error{func(...any) error { return errors.New("row failed") }}}, want: "list pipelines scan"},
			{name: "rows", rows: &mockRows{err: errors.New("rows failed")}, want: "list pipelines rows"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
						return tt.rows, tt.queryErr
					},
				}

				_, err := New(db).ListPipelinesScoped(context.Background(), scopedProject(unitScopeProjectID), 2, nil)
				require.ErrorContains(t, err, tt.want)
			})
		}
	})

	t.Run("list cron pipelines scans enabled cron rows", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "w.enabled = TRUE")
				require.Empty(t, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						fillPipelineDest(dest, "pipeline-cron", createdAt)
						return nil
					},
				}}, nil
			},
		}

		got, err := New(db).ListCronPipelines(context.Background())
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, "pipeline-cron", got[0].ID)
	})

	t.Run("list pipelines by tag builds key-only and key-value filters", func(t *testing.T) {
		t.Parallel()

		cursor := time.Now().UTC()
		calls := 0
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				calls++
				switch calls {
				case 1:
					require.Contains(t, sql, "tags ? $2")
					require.NotContains(t, sql, "tags ->> $2 = $3")
					require.Equal(t, []any{unitScopeProjectID, "team", 5}, args)
				case 2:
					require.Contains(t, sql, "tags ->> $2 = $3")
					require.Contains(t, sql, "created_at < $4")
					require.Contains(t, sql, "LIMIT $5")
					require.Equal(t, []any{unitScopeProjectID, "team", "platform", cursor, 5}, args)
				default:
					require.Fail(t, "unexpected query")
				}
				return &mockRows{}, nil
			},
		}
		q := New(db)

		_, err := q.ListPipelinesByTagScoped(context.Background(), scopedProject(unitScopeProjectID), "team", "", 5, nil)
		require.NoError(t, err)
		_, err = q.ListPipelinesByTagScoped(context.Background(), scopedProject(unitScopeProjectID), "team", "platform", 5, &domain.PageCursor{CreatedAt: cursor})
		require.NoError(t, err)
		require.Equal(t, 2, calls)
	})

	t.Run("list pipelines by tag wraps scan errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
				return &mockRows{scanFns: []func(dest ...any) error{
					func(...any) error {
						return errors.New("tag row failed")
					},
				}}, nil
			},
		}

		_, err := New(db).ListPipelinesByTagScoped(context.Background(), scopedProject(unitScopeProjectID), "team", "platform", 5, nil)
		require.ErrorContains(t, err, "list pipelines by tag scan")
		require.ErrorContains(t, err, "tag row failed")
	})
}

func TestUpdatePipeline(t *testing.T) {
	t.Parallel()

	t.Run("updates mutable fields and version identity", func(t *testing.T) {
		t.Parallel()

		updatedAt := time.Now().UTC()
		var capturedArgs []any
		wf := testPipeline()
		wf.ID = "pipeline-1"
		wf.Version = 7
		wf.VersionPolicy = domain.VersionPolicyMinor

		var statements []string
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				statements = append(statements, sql)
				if strings.Contains(sql, "FOR UPDATE") {
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*bool](dest[0]) = true
						return nil
					}}
				}
				require.Contains(t, sql, "pipeline_versions")
				require.Contains(t, sql, "version = version + 1")
				capturedArgs = append([]any(nil), args...)
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*time.Time](dest[0]) = updatedAt
					*mustBe[*int](dest[1]) = 8
					*mustBe[*string](dest[2]) = "version-new"
					return nil
				}}
			},
		}

		require.NoError(t, New(db).UpdatePipeline(context.Background(), wf))
		require.Equal(t, updatedAt, wf.UpdatedAt)
		require.Equal(t, 8, wf.Version)
		require.Equal(t, "version-new", wf.VersionID)
		require.Len(t, statements, 2, "the row is locked before the update statement")
		require.Contains(t, statements[0], "FOR UPDATE")
		require.Contains(t, statements[1], "w.id::text || ':v' || w.version", "the version is named from the locked row, not the caller copy")
		require.Len(t, capturedArgs, 20)
		require.Equal(t, true, capturedArgs[19], "an update keeps the steps")
		require.NotEmpty(t, capturedArgs[12])
		require.Equal(t, string(domain.VersionPolicyMinor), capturedArgs[14])
		require.Equal(t, true, capturedArgs[16], "undo_on_failure")
	})

	t.Run("maps missing pipeline and wraps scan errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name     string
			scanErr  error
			wantIs   error
			wantText string
		}{
			{name: "missing", scanErr: pgx.ErrNoRows, wantIs: ErrPipelineNotFound},
			{name: "failed", scanErr: errors.New("scan failed"), wantText: "update pipeline"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryRowFn: func(context.Context, string, ...any) pgx.Row {
						return &mockRow{scanFn: func(...any) error {
							return tt.scanErr
						}}
					},
				}
				err := New(db).UpdatePipeline(context.Background(), &domain.Pipeline{ID: "pipeline-1"})
				if tt.wantIs != nil {
					require.ErrorIs(t, err, tt.wantIs)
					return
				}
				require.ErrorContains(t, err, tt.wantText)
			})
		}
	})
}

func TestDeletePipelineTx(t *testing.T) {
	t.Parallel()

	t.Run("deletes pipeline after active-run guard", func(t *testing.T) {
		t.Parallel()

		queryRows := 0
		execs := 0
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				queryRows++
				return &mockRow{scanFn: func(dest ...any) error {
					switch queryRows {
					case 1:
						*mustBe[*bool](dest[0]) = true
					case 2:
						*mustBe[*int](dest[0]) = 0
					default:
						require.Fail(t, "unexpected query row")
					}
					return nil
				}}
			},
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				execs++
				require.Equal(t, []any{"pipeline-1"}, args)
				if strings.Contains(sql, "DELETE FROM pipelines") {
					return pgconn.NewCommandTag("DELETE 1"), nil
				}
				return pgconn.NewCommandTag("DELETE 3"), nil
			},
		}

		require.NoError(t, New(db).DeletePipeline(context.Background(), "pipeline-1"))
		require.Equal(t, 2, queryRows)
		require.Equal(t, 3, execs)
	})

	t.Run("rejects missing and active pipelines before deletes", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name        string
			exists      bool
			activeCount int
			want        error
		}{
			{name: "missing", exists: false, want: ErrPipelineNotFound},
			{name: "active", exists: true, activeCount: 2, want: ErrPipelineHasActiveRuns},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				queryRows := 0
				db := &mockDBTX{
					queryRowFn: func(context.Context, string, ...any) pgx.Row {
						queryRows++
						return &mockRow{scanFn: func(dest ...any) error {
							if queryRows == 1 {
								*mustBe[*bool](dest[0]) = tt.exists
								return nil
							}
							*mustBe[*int](dest[0]) = tt.activeCount
							return nil
						}}
					},
					execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
						require.Fail(t, "delete should not execute")
						return pgconn.CommandTag{}, nil
					},
				}

				require.ErrorIs(t, New(db).DeletePipeline(context.Background(), "pipeline-1"), tt.want)
			})
		}
	})

	t.Run("wraps final delete errors and zero rows", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name     string
			tag      pgconn.CommandTag
			execErr  error
			wantIs   error
			wantText string
		}{
			{name: "exec error", execErr: errors.New("delete failed"), wantText: "delete pipeline"},
			{name: "zero rows", tag: pgconn.NewCommandTag("DELETE 0"), wantIs: ErrPipelineNotFound},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				queryRows := 0
				db := &mockDBTX{
					queryRowFn: func(context.Context, string, ...any) pgx.Row {
						queryRows++
						return &mockRow{scanFn: func(dest ...any) error {
							if queryRows == 1 {
								*mustBe[*bool](dest[0]) = true
								return nil
							}
							*mustBe[*int](dest[0]) = 0
							return nil
						}}
					},
					execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
						if strings.Contains(sql, "DELETE FROM pipelines") {
							return tt.tag, tt.execErr
						}
						return pgconn.NewCommandTag("DELETE 1"), nil
					},
				}

				err := New(db).DeletePipeline(context.Background(), "pipeline-1")
				if tt.wantIs != nil {
					require.ErrorIs(t, err, tt.wantIs)
					return
				}
				require.ErrorContains(t, err, tt.wantText)
			})
		}
	})
}

func TestScanPipeline(t *testing.T) {
	t.Parallel()

	t.Run("leaves nil optional fields at zero values", func(t *testing.T) {
		t.Parallel()

		createdAt := time.Now().UTC()
		got, err := scanPipeline(pipelineScanFunc(func(dest ...any) error {
			*mustBe[*string](dest[0]) = "pipeline-1"
			*mustBe[*string](dest[1]) = "project-1"
			*mustBe[*string](dest[2]) = "Deploy"
			*mustBe[*string](dest[3]) = "deploy"
			*mustBe[*bool](dest[5]) = true
			*mustBe[*int](dest[6]) = 1
			*mustBe[*int](dest[7]) = 300
			*mustBe[*int](dest[8]) = 4
			*mustBe[*int](dest[9]) = 2
			*mustBe[*domain.CronOverlapPolicy](dest[12]) = domain.OverlapPolicyAllow
			*mustBe[*bool](dest[13]) = false
			*mustBe[*bool](dest[17]) = false
			*mustBe[*time.Time](dest[20]) = createdAt
			*mustBe[*time.Time](dest[21]) = createdAt
			return nil
		}))

		require.NoError(t, err)
		require.Equal(t, "pipeline-1", got.ID)
		require.Empty(t, got.Description)
		require.Empty(t, got.Cron)
		require.Empty(t, got.CronTimezone)
		require.Nil(t, got.Tags)
		require.Empty(t, got.VersionID)
		require.Empty(t, got.VersionPolicy)
		require.Empty(t, got.CreatedBy)
		require.Empty(t, got.UpdatedBy)
	})

	t.Run("returns tag decode errors", func(t *testing.T) {
		t.Parallel()

		_, err := scanPipeline(pipelineScanFunc(func(dest ...any) error {
			*mustBe[*[]byte](dest[14]) = []byte(`{"broken"`)
			return nil
		}))
		require.ErrorContains(t, err, "unmarshal job tags")
	})
}
