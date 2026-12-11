package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func fillJobVersionScanDest(dest []any, v domain.JobVersion) {
	*mustBe[*string](dest[0]) = v.ID
	*mustBe[*string](dest[1]) = v.JobID
	*mustBe[*int](dest[2]) = v.Version
	if v.VersionID != "" {
		*mustBe[**string](dest[3]) = &v.VersionID
	}
	*mustBe[*bool](dest[4]) = v.BackwardsCompatible
	*mustBe[*string](dest[5]) = v.Name
	*mustBe[*string](dest[6]) = v.Slug
	if v.Description != "" {
		*mustBe[**string](dest[7]) = &v.Description
	}
	if v.Cron != "" {
		*mustBe[**string](dest[8]) = &v.Cron
	}
	if v.PayloadSchema != nil {
		*mustBe[*[]byte](dest[9]) = []byte(v.PayloadSchema)
	}
	if v.Tags != nil {
		tagsJSON, err := json.Marshal(v.Tags)
		if err != nil {
			panic(err)
		}
		*mustBe[*[]byte](dest[10]) = tagsJSON
	}
	*mustBe[*string](dest[11]) = v.EndpointURL
	if v.FallbackEndpointURL != "" {
		*mustBe[**string](dest[12]) = &v.FallbackEndpointURL
	}
	*mustBe[*int](dest[13]) = v.MaxAttempts
	*mustBe[*int](dest[14]) = v.TimeoutSecs
	if v.WebhookURL != "" {
		*mustBe[**string](dest[15]) = &v.WebhookURL
	}
	if v.WebhookSecret != "" {
		*mustBe[**string](dest[16]) = &v.WebhookSecret
	}
	if v.RunTTLSecs > 0 {
		*mustBe[**int](dest[17]) = &v.RunTTLSecs
	}
	*mustBe[*time.Time](dest[18]) = v.CreatedAt
}

func jobVersionScanFn(v domain.JobVersion) func(dest ...any) error {
	return func(dest ...any) error {
		fillJobVersionScanDest(dest, v)
		return nil
	}
}

func TestJobVersionQueriesUnit(t *testing.T) {
	t.Parallel()

	t.Run("lists with cursor and scans optional fields", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		cursor := now.Add(time.Minute)
		want := domain.JobVersion{
			ID:                  "version-row-1",
			JobID:               "job-1",
			Version:             3,
			VersionID:           "version-id-1",
			BackwardsCompatible: true,
			Name:                "Job One",
			Slug:                "job-one",
			Description:         "description",
			Cron:                "* * * * *",
			PayloadSchema:       json.RawMessage(`{"type":"object"}`),
			Tags:                map[string]string{"team": "core"},
			EndpointURL:         "https://example.com/run",
			FallbackEndpointURL: "https://example.com/fallback",
			MaxAttempts:         3,
			TimeoutSecs:         30,
			WebhookURL:          "https://example.com/webhook",
			WebhookSecret:       "secret",
			RunTTLSecs:          3600,
			CreatedAt:           now,
		}
		var args []any
		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, gotArgs ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "created_at < $4")
				require.Contains(t, sql, "LIMIT $5")
				args = append([]any(nil), gotArgs...)
				return &mockRows{scanFns: []func(dest ...any) error{jobVersionScanFn(want)}}, nil
			},
		}

		got, err := New(db).ListJobVersionsByJob(context.Background(), scopedProject(unitScopeProjectID), "job-1", 10, &domain.PageCursor{CreatedAt: cursor})

		require.NoError(t, err)
		require.Equal(t, []domain.JobVersion{want}, got)
		require.Equal(t, []any{"job-1", unitScopeProjectID, "", cursor, 10}, args)
	})

	t.Run("list wraps query scan and row errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			rows       pgx.Rows
			queryErr   error
			wantSubstr string
		}{
			{name: "query", queryErr: errors.New("query failed"), wantSubstr: "list job versions"},
			{
				name: "scan",
				rows: &mockRows{scanFns: []func(dest ...any) error{
					func(...any) error { return errors.New("scan failed") },
				}},
				wantSubstr: "list job versions scan",
			},
			{name: "rows", rows: &mockRows{err: errors.New("rows failed")}, wantSubstr: "rows failed"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
						if tt.queryErr != nil {
							return nil, tt.queryErr
						}
						return tt.rows, nil
					},
				}

				versions, err := New(db).ListJobVersionsByJob(context.Background(), scopedProject(unitScopeProjectID), "job-1", 10, nil)

				if tt.queryErr != nil {
					require.Nil(t, versions)
				} else {
					require.Empty(t, versions)
				}
				require.ErrorContains(t, err, tt.wantSubstr)
			})
		}
	})
}

func TestScanJobVersionUnit(t *testing.T) {
	t.Parallel()

	t.Run("keeps zero values when optional scan fields are nil or empty", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		want := domain.JobVersion{
			ID:          "version-row-1",
			JobID:       "job-1",
			Version:     1,
			Name:        "Job One",
			Slug:        "job-one",
			EndpointURL: "https://example.com/run",
			MaxAttempts: 3,
			TimeoutSecs: 30,
			CreatedAt:   now,
		}

		got, err := scanJobVersion(&mockRow{scanFn: jobVersionScanFn(want)})

		require.NoError(t, err)
		require.Equal(t, &want, got)
	})

	t.Run("rejects invalid tags json", func(t *testing.T) {
		t.Parallel()

		_, err := scanJobVersion(&mockRow{scanFn: func(dest ...any) error {
			fillJobVersionScanDest(dest, domain.JobVersion{
				ID:          "version-row-1",
				JobID:       "job-1",
				Version:     1,
				Name:        "Job One",
				Slug:        "job-one",
				EndpointURL: "https://example.com/run",
				MaxAttempts: 3,
				TimeoutSecs: 30,
				CreatedAt:   time.Now().UTC(),
			})
			*mustBe[*[]byte](dest[10]) = []byte(`{`)
			return nil
		}})

		require.Error(t, err)
	})
}

func TestGetJobAtVersionUnit(t *testing.T) {
	t.Parallel()

	t.Run("scans snapshot row", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "FROM job_versions jv")
				require.Equal(t, []any{"job-1", 2}, args)
				return &mockRow{scanFn: jobScanFn(now, true)}
			},
		}

		job, err := New(db).GetJobAtVersion(context.Background(), "job-1", 2)

		require.NoError(t, err)
		require.NotNil(t, job)
		require.Equal(t, "job-1", job.ID)
	})

	// noSnapshot is a job at version 2 with no superseded row for the version asked.
	noSnapshot := func(t *testing.T, version int) *mockDBTX {
		t.Helper()
		calls := 0
		return &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				calls++
				if calls == 1 {
					require.Contains(t, sql, "FROM job_versions jv")
					require.Equal(t, []any{"job-1", version}, args)
					return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
				}
				require.Contains(t, sql, "FROM jobs")
				require.Equal(t, []any{"job-1"}, args)
				return &mockRow{scanFn: jobScanFn(time.Now().UTC(), false)}
			},
		}
	}

	t.Run("reads the current version from the job", func(t *testing.T) {
		t.Parallel()

		job, err := New(noSnapshot(t, 2)).GetJobAtVersion(context.Background(), "job-1", 2)

		require.NoError(t, err)
		require.NotNil(t, job)
		require.Equal(t, "job-1", job.ID)
	})

	t.Run("RUNS-013 a version the job never had is not found", func(t *testing.T) {
		t.Parallel()

		job, err := New(noSnapshot(t, 7)).GetJobAtVersion(context.Background(), "job-1", 7)

		require.Nil(t, job)
		require.ErrorIs(t, err, ErrJobVersionNotFound)
	})

	t.Run("wraps snapshot scan errors", func(t *testing.T) {
		t.Parallel()

		scanErr := errors.New("scan failed")
		db := &mockDBTX{
			queryRowFn: func(context.Context, string, ...any) pgx.Row {
				return &mockRow{scanFn: func(...any) error { return scanErr }}
			},
		}

		job, err := New(db).GetJobAtVersion(context.Background(), "job-1", 2)

		require.Nil(t, job)
		require.ErrorIs(t, err, scanErr)
		require.ErrorContains(t, err, "get job at version")
	})
}

func TestGetJobVersionByVersionIDUnit(t *testing.T) {
	t.Parallel()

	t.Run("scans version id lookup", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		want := domain.JobVersion{
			ID:          "version-row-1",
			JobID:       "job-1",
			Version:     2,
			VersionID:   "01920000-0000-7000-8000-000000000001",
			Name:        "Job One",
			Slug:        "job-one",
			EndpointURL: "https://example.com/run",
			MaxAttempts: 3,
			TimeoutSecs: 30,
			CreatedAt:   now,
		}
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				require.Contains(t, sql, "WHERE version_id = $1")
				require.Equal(t, []any{"01920000-0000-7000-8000-000000000001", "job-1", unitScopeProjectID, ""}, args)
				return &mockRow{scanFn: jobVersionScanFn(want)}
			},
		}

		got, err := New(db).GetJobVersionByVersionID(context.Background(), scopedProject(unitScopeProjectID), "job-1", "01920000-0000-7000-8000-000000000001")

		require.NoError(t, err)
		require.Equal(t, &want, got)
	})

	t.Run("maps no rows and wraps other errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name    string
			scanErr error
			wantErr error
		}{
			{name: "not found", scanErr: pgx.ErrNoRows, wantErr: ErrJobNotFound},
			{name: "other", scanErr: errors.New("scan failed")},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				db := &mockDBTX{
					queryRowFn: func(context.Context, string, ...any) pgx.Row {
						return &mockRow{scanFn: func(...any) error { return tt.scanErr }}
					},
				}

				got, err := New(db).GetJobVersionByVersionID(context.Background(), scopedProject(unitScopeProjectID), "job-1", "01920000-0000-7000-8000-000000000001")

				require.Nil(t, got)
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				} else {
					require.ErrorIs(t, err, tt.scanErr)
					require.ErrorContains(t, err, "get job version by version_id")
				}
			})
		}
	})
}
