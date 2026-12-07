//go:build integration

package store_test

import (
	"context"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nonMoneyColumns are columns whose names look like money but hold something
// else, with the reason each is not a micro-dollar integer.
var nonMoneyColumns = map[string]string{
	"job_slo_evaluations.budget_remaining": "the remaining share of an SLO error budget, a ratio",
	"query_plan_baselines.est_total_cost":  "the Postgres planner's cost estimate for a query plan",
}

// moneyColumnName matches the names money columns carry in this schema.
const moneyColumnName = `(cost|price|amount|spend|budget|cents|usd|micro|dollar|fee|charge|balance)`

func TestDB054TimesAndMoneyTypes(t *testing.T) {
	ctx := context.Background()

	columns := func(t *testing.T, query string) []string {
		t.Helper()
		rows, err := testDB.Pool.Query(ctx, query)
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			require.NoError(t, rows.Scan(&s))
			out = append(out, s)
		}
		require.NoError(t, rows.Err())
		sort.Strings(out)
		return out
	}

	t.Run("DB-054 no column is timestamp without time zone", func(t *testing.T) {
		bad := columns(t, `
			SELECT table_name || '.' || column_name FROM information_schema.columns
			WHERE table_schema = 'public' AND data_type = 'timestamp without time zone'`)
		assert.Empty(t, bad, "every time column is timestamptz")
	})

	t.Run("DB-054 money columns are integers and no column uses the money type", func(t *testing.T) {
		withMoneyType := columns(t, `
			SELECT table_name || '.' || column_name FROM information_schema.columns
			WHERE table_schema = 'public' AND data_type = 'money'`)
		assert.Empty(t, withMoneyType)

		rows, err := testDB.Pool.Query(ctx, `
			SELECT table_name || '.' || column_name, data_type FROM information_schema.columns
			WHERE table_schema = 'public' AND column_name ~* '`+moneyColumnName+`'
			  AND data_type IN ('numeric', 'real', 'double precision')`)
		require.NoError(t, err)
		defer rows.Close()
		var unexplained []string
		for rows.Next() {
			var key, dataType string
			require.NoError(t, rows.Scan(&key, &dataType))
			if _, listed := nonMoneyColumns[key]; !listed {
				unexplained = append(unexplained, key+" "+dataType)
			}
		}
		require.NoError(t, rows.Err())
		assert.Empty(t, unexplained, "a money-looking column stored as a fraction must be an integer or be listed with a reason")

		for key := range nonMoneyColumns {
			var count int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT count(*) FROM information_schema.columns
				WHERE table_schema = 'public' AND table_name || '.' || column_name = $1`, key).Scan(&count))
			assert.Equal(t, 1, count, "%s is listed as not money but no longer exists", key)
		}
	})

	t.Run("DB-054 micro-dollar columns are bigint so large totals cannot overflow", func(t *testing.T) {
		notBigint := columns(t, `
			SELECT table_name || '.' || column_name || ' ' || data_type FROM information_schema.columns
			WHERE table_schema = 'public' AND column_name ~* 'microusd$' AND data_type <> 'bigint'`)
		assert.Empty(t, notBigint)

		var microusdColumns int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(*) FROM information_schema.columns
			WHERE table_schema = 'public' AND column_name ~* 'microusd$'`).Scan(&microusdColumns))
		assert.Positive(t, microusdColumns, "the rule must actually match columns")
	})
}
