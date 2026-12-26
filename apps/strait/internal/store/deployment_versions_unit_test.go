package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

func fillDeploymentVersionDest(dest []any, id string, status domain.DeploymentVersionStatus, now time.Time, includeOptional bool) {
	*mustBe[*string](dest[0]) = id
	*mustBe[*string](dest[1]) = "project-1"
	*mustBe[*string](dest[2]) = "production"
	*mustBe[*string](dest[3]) = "go"
	*mustBe[*string](dest[4]) = "oci://registry/app:v1"
	*mustBe[*[]byte](dest[5]) = []byte(`{"image":"app:v1"}`)
	*mustBe[*domain.DeploymentVersionStatus](dest[7]) = status
	*mustBe[*string](dest[8]) = string(domain.DeploymentStrategyCanary)
	*mustBe[*time.Time](dest[16]) = now
	*mustBe[*time.Time](dest[17]) = now.Add(time.Second)
	*mustBe[*domain.DeploymentManifestFormat](dest[18]) = domain.DeploymentManifestJSON

	percent := 25
	*mustBe[**int](dest[9]) = &percent

	if !includeOptional {
		return
	}

	checksum := "sha256:abc"
	durationUs := float64((2 * time.Minute).Microseconds())
	finalizedAt := now.Add(2 * time.Second)
	promotedAt := now.Add(3 * time.Second)
	rollbackFromID := "deployment-old"
	createdBy := "creator-1"
	updatedBy := "operator-1"
	replacedID := "deployment-replaced"

	*mustBe[**string](dest[6]) = &checksum
	*mustBe[**float64](dest[10]) = &durationUs
	*mustBe[**time.Time](dest[11]) = &finalizedAt
	*mustBe[**time.Time](dest[12]) = &promotedAt
	*mustBe[**string](dest[13]) = &rollbackFromID
	*mustBe[**string](dest[14]) = &createdBy
	*mustBe[**string](dest[15]) = &updatedBy
	*mustBe[*string](dest[19]) = "sha256:stored"
	*mustBe[**string](dest[20]) = &replacedID
}

func TestScanDeploymentVersionUnit(t *testing.T) {
	t.Parallel()

	t.Run("scans optional fields", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		got, err := scanDeploymentVersion(&mockRow{scanFn: func(dest ...any) error {
			fillDeploymentVersionDest(dest, "deployment-1", domain.DeploymentVersionStatusPromoted, now, true)
			return nil
		}})
		require.NoError(t, err)
		require.Equal(t, "deployment-1", got.ID)
		require.Equal(t, domain.DeploymentVersionStatusPromoted, got.Status)
		require.Equal(t, domain.DeploymentStrategyCanary, got.Strategy)
		require.JSONEq(t, `{"image":"app:v1"}`, string(got.Manifest))
		require.Equal(t, "sha256:abc", got.Checksum)
		require.NotNil(t, got.CanaryDuration)
		require.Equal(t, 2*time.Minute, *got.CanaryDuration)
		require.Equal(t, "deployment-old", got.RollbackFromDeployment)
		require.Equal(t, "creator-1", got.CreatedBy)
		require.Equal(t, "operator-1", got.UpdatedBy)
		require.Equal(t, domain.DeploymentManifestJSON, got.ManifestFormat)
		require.Equal(t, "sha256:stored", got.ManifestChecksum)
		require.Equal(t, "deployment-replaced", got.ReplacedDeployment)
	})

	t.Run("BUN-068 a row without a stored checksum gets one from its manifest", func(t *testing.T) {
		t.Parallel()

		got, err := scanDeploymentVersion(&mockRow{scanFn: func(dest ...any) error {
			fillDeploymentVersionDest(dest, "deployment-1", domain.DeploymentVersionStatusDraft, time.Now(), false)
			return nil
		}})
		require.NoError(t, err)
		want, err := checksumOfManifest(json.RawMessage(`{"image": "app:v1"}`))
		require.NoError(t, err)
		require.Equal(t, want, got.ManifestChecksum)
		require.Empty(t, got.Checksum)
	})

	t.Run("passes scan errors through", func(t *testing.T) {
		t.Parallel()

		scanErr := errors.New("scan failed")
		got, err := scanDeploymentVersion(&mockRow{scanFn: func(...any) error { return scanErr }})
		require.ErrorIs(t, err, scanErr)
		require.Nil(t, got)
	})
}

func TestChecksumOfManifest_BUN068(t *testing.T) {
	t.Parallel()

	checksum := func(manifest string) string {
		sum, err := checksumOfManifest(json.RawMessage(manifest))
		require.NoError(t, err)
		return sum
	}
	// The SHA-256 of {"a":1,"b":{"c":"<é>","d":[1,2]}}, so that a caller can make the same one.
	sum := sha256.Sum256([]byte(`{"a":1,"b":{"c":"<é>","d":[1,2]}}`))
	require.Equal(t, "sha256:"+hex.EncodeToString(sum[:]), checksum("{ \"b\": {\"d\": [1, 2],\n \"c\": \"<\\u00e9>\"}, \"a\": 1 }"))
	require.NotEqual(t, checksum(`{"a":[1,2]}`), checksum(`{"a":[2,1]}`))
	require.NotEqual(t, checksum(`{"a":9007199254740993}`), checksum(`{"a":9007199254740992}`), "a large number keeps every digit")

	_, err := checksumOfManifest(json.RawMessage(`{"a"`))
	require.Error(t, err)
}

func TestCreateDeploymentVersionUnit(t *testing.T) {
	t.Parallel()

	t.Run("applies defaults and insert arguments", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		duration := 90 * time.Second
		var args []any
		db := &mockDBTX{queryRowFn: func(_ context.Context, sql string, gotArgs ...any) pgx.Row {
			require.Contains(t, sql, "INSERT INTO deployment_versions")
			args = append([]any(nil), gotArgs...)
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*time.Time](dest[0]) = now
				*mustBe[*time.Time](dest[1]) = now.Add(time.Second)
				return nil
			}}
		}}
		deployment := &domain.DeploymentVersion{
			ProjectID:      "project-1",
			Environment:    "production",
			Runtime:        "go",
			ArtifactURI:    "oci://registry/app:v1",
			Checksum:       "sha256:abc",
			CanaryDuration: &duration,
			CreatedBy:      "creator-1",
		}

		ctx := ContextWithCallerEnvironment(context.Background(), "environment-1")
		require.NoError(t, New(db).CreateDeploymentVersion(ctx, deployment))
		require.NotEmpty(t, deployment.ID)
		require.Equal(t, domain.DeploymentVersionStatusDraft, deployment.Status)
		require.Equal(t, domain.DeploymentStrategyDirect, deployment.Strategy)
		require.Equal(t, now, deployment.CreatedAt)
		require.Equal(t, now.Add(time.Second), deployment.UpdatedAt)
		require.Len(t, args, 16)
		require.Equal(t, "environment-1", args[13])
		require.Equal(t, "json", args[14])
		require.Equal(t, deployment.ManifestChecksum, args[15])
		require.Equal(t, deployment.ID, args[0])
		require.Equal(t, "project-1", args[1])
		require.JSONEq(t, `{}`, string(mustBe[json.RawMessage](args[5])))
		require.Equal(t, "draft", args[7])
		require.Equal(t, "direct", args[8])
		require.NotNil(t, args[10])
		require.Equal(t, int(duration.Seconds()), int(*mustBe[*float64](args[10])))
	})

	t.Run("rejects invalid status before insert", func(t *testing.T) {
		t.Parallel()

		called := false
		db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			called = true
			return &mockRow{}
		}}
		err := New(db).CreateDeploymentVersion(context.Background(), &domain.DeploymentVersion{
			Status: domain.DeploymentVersionStatus("bad"),
		})
		require.ErrorContains(t, err, "invalid status")
		require.False(t, called)
	})

	t.Run("wraps insert error", func(t *testing.T) {
		t.Parallel()

		insertErr := errors.New("insert failed")
		db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return insertErr }}
		}}
		err := New(db).CreateDeploymentVersion(context.Background(), &domain.DeploymentVersion{
			ProjectID:   "project-1",
			Environment: "production",
			Status:      domain.DeploymentVersionStatusDraft,
		})
		require.ErrorIs(t, err, insertErr)
		require.ErrorContains(t, err, "create deployment version")
	})
}

func TestGetAndFinalizeDeploymentVersionUnit(t *testing.T) {
	t.Parallel()

	t.Run("get maps missing and wraps scan errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}}
		got, err := New(db).GetDeploymentVersionScoped(context.Background(), scopedProject(unitScopeProjectID), "missing")
		require.ErrorIs(t, err, ErrDeploymentVersionNotFound)
		require.Nil(t, got)

		readErr := errors.New("read failed")
		db = &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return readErr }}
		}}
		got, err = New(db).GetDeploymentVersionScoped(context.Background(), scopedProject(unitScopeProjectID), "deployment-1")
		require.ErrorIs(t, err, readErr)
		require.Nil(t, got)
	})

	t.Run("finalize returns updated deployment", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
			require.Contains(t, sql, "SET status = CASE WHEN status = 'promoted' THEN 'promoted' ELSE 'finalized' END")
			require.Equal(t, []any{"deployment-1", unitScopeProjectID, "operator-1"}, args)
			return &mockRow{scanFn: func(dest ...any) error {
				fillDeploymentVersionDest(dest, "deployment-1", domain.DeploymentVersionStatusFinalized, now, true)
				return nil
			}}
		}}

		got, err := New(db).FinalizeDeploymentVersionScoped(context.Background(), scopedProject(unitScopeProjectID), "deployment-1", "", "operator-1")
		require.NoError(t, err)
		require.Equal(t, domain.DeploymentVersionStatusFinalized, got.Status)
		require.NotNil(t, got.FinalizedAt)
	})

	t.Run("finalize maps missing and wraps scan errors", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}}
		got, err := New(db).FinalizeDeploymentVersionScoped(context.Background(), scopedProject(unitScopeProjectID), "missing", "", "")
		require.ErrorIs(t, err, ErrDeploymentVersionNotFound)
		require.Nil(t, got)

		updateErr := errors.New("update failed")
		db = &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return updateErr }}
		}}
		got, err = New(db).FinalizeDeploymentVersionScoped(context.Background(), scopedProject(unitScopeProjectID), "deployment-1", "", "")
		require.ErrorIs(t, err, updateErr)
		require.Nil(t, got)
	})
}

func TestListDeploymentVersionsUnit(t *testing.T) {
	t.Parallel()

	t.Run("defaults limit and scans rows", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		cursor := now.Add(time.Minute)
		db := &mockDBTX{queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
			require.Contains(t, sql, "ORDER BY created_at DESC, id DESC")
			require.Equal(t, []any{unitScopeProjectID, "production", cursor, 50}, args)
			return &mockRows{scanFns: []func(dest ...any) error{
				func(dest ...any) error {
					fillDeploymentVersionDest(dest, "deployment-1", domain.DeploymentVersionStatusDraft, now, false)
					return nil
				},
			}}, nil
		}}

		got, err := New(db).ListDeploymentVersionsScoped(context.Background(), scopedProject(unitScopeProjectID), "production", 0, &domain.PageCursor{CreatedAt: cursor})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, "deployment-1", got[0].ID)
	})

	t.Run("wraps query scan and rows errors", func(t *testing.T) {
		t.Parallel()

		queryErr := errors.New("query failed")
		db := &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return nil, queryErr
		}}
		got, err := New(db).ListDeploymentVersionsScoped(context.Background(), scopedProject(unitScopeProjectID), "", 10, nil)
		require.ErrorIs(t, err, queryErr)
		require.Nil(t, got)

		scanErr := errors.New("scan failed")
		db = &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return &mockRows{scanFns: []func(dest ...any) error{
				func(...any) error { return scanErr },
			}}, nil
		}}
		got, err = New(db).ListDeploymentVersionsScoped(context.Background(), scopedProject(unitScopeProjectID), "", 10, nil)
		require.ErrorIs(t, err, scanErr)
		require.Nil(t, got)

		rowsErr := errors.New("rows failed")
		db = &mockDBTX{queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return &mockRows{err: rowsErr}, nil
		}}
		got, err = New(db).ListDeploymentVersionsScoped(context.Background(), scopedProject(unitScopeProjectID), "", 10, nil)
		require.ErrorIs(t, err, rowsErr)
		require.Nil(t, got)
	})
}

func TestPromoteAndRollbackDeploymentVersionUnit(t *testing.T) {
	t.Parallel()

	t.Run("requires transactional database", func(t *testing.T) {
		t.Parallel()

		got, err := New(&mockDBTX{}).PromoteDeploymentVersionScoped(context.Background(), scopedProject(unitScopeProjectID), "deployment-1", "production", "")
		require.ErrorContains(t, err, "transactional database required")
		require.Nil(t, got)
	})

	t.Run("promotes and clears prior deployment", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		tx := &jobMemoryTx{}
		tx.queryRowFn = func(_ context.Context, sql string, args ...any) pgx.Row {
			switch {
			case strings.Contains(sql, "active.manifest_format = 'bundle'"):
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			case strings.Contains(sql, "SELECT id FROM deployment_versions"):
				require.Equal(t, []any{unitScopeProjectID, "production", "deployment-2"}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					previousID := "deployment-old"
					*mustBe[**string](dest[0]) = &previousID
					return nil
				}}
			case strings.Contains(sql, "UPDATE deployment_versions") && strings.Contains(sql, "rollback_from_deployment_id"):
				require.Equal(t, []any{"deployment-2", unitScopeProjectID, "production", "operator-1", false, "deployment-old"}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					fillDeploymentVersionDest(dest, "deployment-2", domain.DeploymentVersionStatusPromoted, now, true)
					return nil
				}}
			default:
				t.Fatalf("unexpected query: %s", sql)
				return &mockRow{}
			}
		}
		locked := false
		tx.execFn = func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			if sql == lockProjectConfigSQL {
				require.Equal(t, []any{unitScopeProjectID}, args)
				locked = true
				return pgconn.NewCommandTag("SELECT 1"), nil
			}
			require.True(t, locked, "the lock on the project configuration comes first")
			require.Contains(t, sql, "promoted_at = NULL")
			require.Equal(t, []any{unitScopeProjectID, "production", "operator-1"}, args)
			return pgconn.NewCommandTag("UPDATE 1"), nil
		}

		got, err := New(&jobMemoryTxBeginner{tx: tx}).PromoteDeploymentVersionScoped(
			context.Background(), scopedProject(unitScopeProjectID), "deployment-2", "production", "operator-1",
		)
		require.NoError(t, err)
		require.True(t, tx.committed)
		require.Equal(t, domain.DeploymentVersionStatusPromoted, got.Status)
	})

	t.Run("rollback records previous promoted deployment", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		tx := &jobMemoryTx{execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 1"), nil
		}}
		tx.queryRowFn = func(_ context.Context, sql string, args ...any) pgx.Row {
			switch {
			case strings.Contains(sql, "active.manifest_format = 'bundle'"):
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			case strings.Contains(sql, "SELECT id FROM deployment_versions"):
				return &mockRow{scanFn: func(dest ...any) error {
					previousID := "deployment-current"
					*mustBe[**string](dest[0]) = &previousID
					return nil
				}}
			case strings.Contains(sql, "UPDATE deployment_versions") && strings.Contains(sql, "rollback_from_deployment_id"):
				require.Equal(t, []any{"deployment-target", unitScopeProjectID, "production", "operator-1", true, "deployment-current"}, args)
				return &mockRow{scanFn: func(dest ...any) error {
					fillDeploymentVersionDest(dest, "deployment-target", domain.DeploymentVersionStatusPromoted, now, true)
					return nil
				}}
			default:
				t.Fatalf("unexpected query: %s", sql)
				return &mockRow{}
			}
		}

		got, err := New(&jobMemoryTxBeginner{tx: tx}).RollbackDeploymentVersionScoped(
			context.Background(), scopedProject(unitScopeProjectID), "deployment-target", "production", "operator-1",
		)
		require.NoError(t, err)
		require.True(t, tx.committed)
		require.Equal(t, domain.DeploymentVersionStatusPromoted, got.Status)
	})

	t.Run("handles no previous promoted deployment", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		tx := &jobMemoryTx{execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}}
		tx.queryRowFn = func(_ context.Context, sql string, args ...any) pgx.Row {
			if strings.Contains(sql, "SELECT id FROM deployment_versions") || strings.Contains(sql, "active.manifest_format") {
				return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
			}
			require.Equal(t, []any{"deployment-1", unitScopeProjectID, "production", "", false, ""}, args)
			return &mockRow{scanFn: func(dest ...any) error {
				fillDeploymentVersionDest(dest, "deployment-1", domain.DeploymentVersionStatusPromoted, now, false)
				return nil
			}}
		}

		got, err := New(&jobMemoryTxBeginner{tx: tx}).PromoteDeploymentVersionScoped(
			context.Background(), scopedProject(unitScopeProjectID), "deployment-1", "production", "",
		)
		require.NoError(t, err)
		require.True(t, tx.committed)
		require.Equal(t, "deployment-1", got.ID)
	})

	t.Run("rolls back on transaction step errors", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name       string
			configure  func(*jobMemoryTx)
			wantErr    error
			wantString string
		}{
			{
				name: "another label",
				configure: func(tx *jobMemoryTx) {
					tx.queryRowFn = func(context.Context, string, ...any) pgx.Row {
						return &mockRow{scanFn: func(...any) error { return errors.New("label failed") }}
					}
				},
				wantString: "find the active bundle of another environment",
			},
			{
				name: "load current",
				configure: func(tx *jobMemoryTx) {
					tx.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
						if strings.Contains(sql, "active.manifest_format") {
							return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
						}
						return &mockRow{scanFn: func(...any) error { return errors.New("select failed") }}
					}
				},
				wantString: "load currently promoted",
			},
			{
				name: "clear current",
				configure: func(tx *jobMemoryTx) {
					tx.queryRowFn = func(context.Context, string, ...any) pgx.Row {
						return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
					}
					tx.execFn = func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
						if sql == lockProjectConfigSQL {
							return pgconn.NewCommandTag("SELECT 1"), nil
						}
						return pgconn.CommandTag{}, errors.New("clear failed")
					}
				},
				wantString: "clear promoted",
			},
			{
				name: "missing target",
				configure: func(tx *jobMemoryTx) {
					tx.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
						if strings.Contains(sql, "SELECT id FROM deployment_versions") {
							return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
						}
						return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
					}
					tx.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
						return pgconn.NewCommandTag("UPDATE 0"), nil
					}
				},
				wantErr: ErrDeploymentVersionNotFound,
			},
			{
				name: "promote scan",
				configure: func(tx *jobMemoryTx) {
					tx.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
						if strings.Contains(sql, "SELECT id FROM deployment_versions") || strings.Contains(sql, "active.manifest_format") {
							return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
						}
						return &mockRow{scanFn: func(...any) error { return errors.New("promote failed") }}
					}
					tx.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
						return pgconn.NewCommandTag("UPDATE 0"), nil
					}
				},
				wantString: "promote deployment version",
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				tx := &jobMemoryTx{}
				tt.configure(tx)
				got, err := New(&jobMemoryTxBeginner{tx: tx}).PromoteDeploymentVersionScoped(
					context.Background(), scopedProject(unitScopeProjectID), "deployment-1", "production", "",
				)
				require.Nil(t, got)
				require.True(t, tx.rolledBack)
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
					return
				}
				require.ErrorContains(t, err, tt.wantString)
			})
		}
	})
}
