//go:build integration

package store_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The check is a copy of rules that PostgreSQL owns, so it is held against the server: what it lets pass the
// server takes, and what it refuses the server refuses as a bad value.
func TestCheckStorableJSONAgreesWithPostgres_DISP187(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t, ctx)
	digits := strings.Repeat("9", 131072)
	for _, value := range []string{
		`{"a":[1,-2.5,"x",true,null]}`, `"a\\u0000"`, `"\ud83d\ude00"`, `"a\u0000b"`, `{"\u0000":1}`, `"\\\u0000"`,
		`"\ud800"`, `"\ud800\u0041"`, `"\ud800x"`, `"\udc00"`, `"\udc00\ud800"`, `"\uD83D\uDE00"`,
		`1e400`, `1e131071`, `1e131072`, `9.99e131071`, `12e131070`, `12e131071`, `0.01e131073`, `0.01e131074`, `-1e131072`,
		digits, digits + "9", digits + "." + strings.Repeat("1", 16383), `1e-16383`, `1e-16384`, `1.5e-16383`, `15e-16384`,
		`0e131072`, `0e-16383`, `0e-16384`, `0e1073741823`, `0e2000000000`, `1e2000000000`, `1e99999999999999999999`, `1E+5`,
		"\"\xff\"", `{"a":`, strings.Repeat("[", 9900) + strings.Repeat("]", 9900),
	} {
		name := value
		if len(name) > 40 {
			name = name[:40]
		}
		t.Run(name, func(t *testing.T) {
			var stored int
			err := env.DB.Pool.QueryRow(ctx, `SELECT length($1::text::jsonb::text)`, value).Scan(&stored)
			if domain.CheckStorableJSON([]byte(value)) == nil {
				require.NoError(t, err)
				return
			}
			assert.True(t, store.RefusedValue(err), "the server says %v", err)
		})
	}
}
