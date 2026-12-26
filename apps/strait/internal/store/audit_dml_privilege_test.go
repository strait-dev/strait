package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestAuditEventsDMLRestricted_ChecksTableAndColumnPrivileges(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name            string
		hasUpdate       bool
		hasDelete       bool
		hasTruncate     bool
		hasColumnUpdate bool
		want            bool
	}{
		{name: "restricted", want: true},
		{name: "update allowed", hasUpdate: true},
		{name: "delete allowed", hasDelete: true},
		{name: "truncate allowed", hasTruncate: true},
		{name: "column update allowed", hasColumnUpdate: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			q := New(&mockDBTX{
				queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
					for _, privilege := range []string{"UPDATE", "DELETE", "TRUNCATE"} {
						require.Contains(t,
							sql, privilege,
						)
					}
					for _, required := range []string{"record_entries", "has_any_column_privilege"} {
						require.Contains(t,
							sql, required,
						)
					}
					return &mockRow{
						scanFn: func(dest ...any) error {
							*mustBe[*bool](dest[0]) = tc.hasUpdate
							*mustBe[*bool](dest[1]) = tc.hasDelete
							*mustBe[*bool](dest[2]) = tc.hasTruncate
							*mustBe[*bool](dest[3]) = tc.hasColumnUpdate
							return nil
						},
					}
				},
			})

			got, err := q.AuditEventsDMLRestricted(context.Background())
			require.NoError(t, err)
			require.Equal(t,
				tc.want,
				got)
		})
	}
}

func TestAuditEventsDMLRestricted_PropagatesProbeErrors(t *testing.T) {
	t.Parallel()

	q := New(&mockDBTX{
		queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return errors.New("catalog unavailable") }}
		},
	})

	_, err := q.AuditEventsDMLRestricted(context.Background())
	require.Error(t,
		err)
	require.Contains(t,
		err.
			Error(), "audit dml privilege check")
}
