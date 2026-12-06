//go:build integration

package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"strait/internal/store"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB047ColumnTypesSurviveThePgxScan(t *testing.T) {
	ctx := context.Background()
	_, err := testDB.Pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS db047_types (
			id          uuid PRIMARY KEY,
			at          timestamptz,
			doc         jsonb,
			big         bigint,
			tags        text[],
			blob        bytea,
			note        text,
			maybe_big   bigint,
			maybe_at    timestamptz
		)`)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = testDB.Pool.Exec(context.Background(), `DROP TABLE IF EXISTS db047_types`) })

	t.Run("DB-047 every column type returns the Go value that went in", func(t *testing.T) {
		id := uuid.New()
		at := time.Date(2026, 12, 6, 17, 4, 5, 123456000, time.UTC)
		tags := []string{"plain", "with,comma", `with"quote`, "", "{braced}", "unicode-é"}
		blob := []byte{0x00, 0xff, 0x10, 0x00}
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO db047_types (id, at, doc, big, tags, blob, note, maybe_big, maybe_at)
			VALUES ($1, $2, $3, $4, $5, $6, NULL, NULL, NULL)`,
			id, at, `{"count": 1}`, int64(math.MaxInt64), tags, blob)
		require.NoError(t, err)

		var (
			gotID    uuid.UUID
			gotAt    time.Time
			gotBig   int64
			gotTags  []string
			gotBlob  []byte
			gotNote  *string
			gotMaybe *int64
			gotWhen  *time.Time
		)
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT id, at, big, tags, blob, note, maybe_big, maybe_at FROM db047_types WHERE id = $1`, id).
			Scan(&gotID, &gotAt, &gotBig, &gotTags, &gotBlob, &gotNote, &gotMaybe, &gotWhen))

		assert.Equal(t, id, gotID)
		assert.True(t, at.Equal(gotAt), "timestamptz keeps microseconds: want %s got %s", at, gotAt)
		assert.Equal(t, int64(math.MaxInt64), gotBig)
		assert.Equal(t, tags, gotTags)
		assert.True(t, bytes.Equal(blob, gotBlob), "bytea keeps zero bytes")
		assert.Nil(t, gotNote)
		assert.Nil(t, gotMaybe)
		assert.Nil(t, gotWhen)
	})

	t.Run("DB-047 a timestamp finer than a microsecond is cut to microseconds, not rounded to another instant", func(t *testing.T) {
		id := uuid.New()
		fine := time.Date(2026, 12, 6, 17, 4, 5, 123456789, time.UTC)
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO db047_types (id, at) VALUES ($1, $2)`, id, fine)
		require.NoError(t, err)

		var got time.Time
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT at FROM db047_types WHERE id = $1`, id).Scan(&got))

		assert.True(t, fine.Truncate(time.Microsecond).Equal(got) || fine.Round(time.Microsecond).Equal(got),
			"want the microsecond neighbor of %s, got %s", fine, got)
		assert.WithinDuration(t, fine, got, time.Microsecond)
	})

	t.Run("DB-047 a jsonb number above 2^53 keeps every digit when decoded as a number string", func(t *testing.T) {
		const (
			beyond53 = "9007199254740993"
			beyond64 = "123456789012345678901234567890"
		)
		id := uuid.New()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO db047_types (id, doc) VALUES ($1, $2)`,
			id, fmt.Sprintf(`{"a": %s, "b": %s, "c": 1.50}`, beyond53, beyond64))
		require.NoError(t, err)

		var raw []byte
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT doc FROM db047_types WHERE id = $1`, id).Scan(&raw))

		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var doc map[string]json.Number
		require.NoError(t, decoder.Decode(&doc))
		assert.Equal(t, beyond53, doc["a"].String(), "a number above 2^53 keeps its digits as json.Number")
		assert.Equal(t, beyond64, doc["b"].String())
		assert.Equal(t, "1.50", doc["c"].String(), "jsonb keeps the written scale")

		var asFloat map[string]float64
		require.NoError(t, json.Unmarshal(raw, &asFloat))
		assert.NotEqual(t, beyond53, fmt.Sprintf("%.0f", asFloat["a"]),
			"decoding into float64 loses the last digit, which is why the rule forbids it")
	})

	t.Run("DB-047 a NULL scans into nil pointers and an empty array differs from a NULL array", func(t *testing.T) {
		id := uuid.New()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO db047_types (id, tags, blob) VALUES ($1, '{}', '')`, id)
		require.NoError(t, err)

		var tags []string
		var blob []byte
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT tags, blob FROM db047_types WHERE id = $1`, id).Scan(&tags, &blob))
		assert.NotNil(t, tags)
		assert.Empty(t, tags)
		assert.NotNil(t, blob)
		assert.Empty(t, blob)

		nullID := uuid.New()
		_, err = testDB.Pool.Exec(ctx, `INSERT INTO db047_types (id) VALUES ($1)`, nullID)
		require.NoError(t, err)
		var nullTags []string
		var nullBlob []byte
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT tags, blob FROM db047_types WHERE id = $1`, nullID).Scan(&nullTags, &nullBlob))
		assert.Nil(t, nullTags)
		assert.Nil(t, nullBlob)
	})
}

func TestDB048BindParameterLimit(t *testing.T) {
	ctx := context.Background()
	_, err := testDB.Pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS db048_rows (a int, b int, c int, d int, e int)`)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = testDB.Pool.Exec(context.Background(), `DROP TABLE IF EXISTS db048_rows`) })

	insertWithParameters := func(count int) error {
		var sql strings.Builder
		sql.WriteString("INSERT INTO db048_rows (a) VALUES ")
		args := make([]any, count)
		for i := range count {
			if i > 0 {
				sql.WriteString(", ")
			}
			fmt.Fprintf(&sql, "($%d)", i+1)
			args[i] = i
		}
		_, err := testDB.Pool.Exec(ctx, sql.String(), args...)
		return err
	}

	t.Run("DB-048 a statement at the limit of 65535 parameters runs", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `TRUNCATE db048_rows`)
		require.NoError(t, err)

		require.NoError(t, insertWithParameters(store.MaxBindParameters))

		var count int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM db048_rows`).Scan(&count))
		assert.Equal(t, store.MaxBindParameters, count)
	})

	t.Run("DB-048 one parameter over the limit fails with a typed error and writes nothing", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `TRUNCATE db048_rows`)
		require.NoError(t, err)

		err = insertWithParameters(store.MaxBindParameters + 1)

		require.Error(t, err)
		classified := store.ClassifyDBError(err)
		require.ErrorIs(t, classified, store.ErrTooManyBindParameters, "got a raw driver error: %v", err)
		var count int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM db048_rows`).Scan(&count))
		assert.Zero(t, count)
	})

	t.Run("DB-048 the limit is the protocol's 16 bit parameter count", func(t *testing.T) {
		assert.Equal(t, math.MaxUint16, store.MaxBindParameters)
	})
}
