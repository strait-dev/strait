//go:build integration

package bigvalue_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/leakcheck"
	"strait/internal/testutil/tasks"
)

var testDB *testutil.TestDB

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	testDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "bigvalue")
	if err != nil {
		log.Fatalf("setup test db: %v", err)
	}
	code := m.Run()
	testDB.Cleanup(ctx)
	os.Exit(leakcheck.Verify(code))
}

// fixture runs the module as the binary does: as the application role, under row
// level security, with the scope each statement names.
type fixture struct {
	*testing.T

	ctx     context.Context
	db      *store.ScopedPool
	s3      *fakeS3
	objects *bigvalue.S3Objects
	values  *bigvalue.Values
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	_, err := testDB.Pool.Exec(ctx, `TRUNCATE big_values`)
	require.NoError(t, err)

	cfg := testDB.Pool.Config()
	cfg.MaxConns = 16
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	f := &fixture{T: t, ctx: ctx, db: store.NewScopedPool(pool, pool, false), s3: newFakeS3()}
	f.objects, err = bigvalue.NewS3Objects(f.s3, store.BlobS3Options{Bucket: testBucket, KMSKeyID: "alias/values"})
	require.NoError(t, err)
	f.values, err = bigvalue.New(f.db, f.objects, bigvalue.Options{})
	require.NoError(t, err)
	return f
}

func newOwner() bigvalue.Owner {
	return bigvalue.Owner{ProjectID: uuid.NewString(), RunID: uuid.NewString()}
}

// jsonOf returns a valid JSON string of exactly size bytes.
func jsonOf(size int) []byte {
	return []byte(`"` + strings.Repeat("a", size-2) + `"`)
}

func (f *fixture) put(owner bigvalue.Owner, value []byte) domain.ValueRef {
	f.Helper()
	ref, err := f.values.Put(f.ctx, owner, declare(value), bytes.NewReader(value))
	require.NoError(f, err)
	return ref
}

func (f *fixture) begin(owner bigvalue.Owner) pgx.Tx {
	f.Helper()
	tx, err := f.db.Begin(store.ProjectScopedContext(f.ctx, owner.ProjectID))
	require.NoError(f, err)
	return tx
}

func (f *fixture) use(owner bigvalue.Owner, refs ...domain.ValueRef) {
	f.Helper()
	tx := f.begin(owner)
	require.NoError(f, f.values.Use(f.ctx, tx, owner, refs...))
	require.NoError(f, tx.Commit(f.ctx))
}

func (f *fixture) read(owner bigvalue.Owner, ref domain.ValueRef) ([]byte, error) {
	f.Helper()
	body, err := f.values.Open(f.ctx, owner, ref)
	if err != nil {
		return nil, err
	}
	got, err := io.ReadAll(body)
	require.NoError(f, body.Close())
	return got, err
}

func (f *fixture) sweep() bigvalue.SweepResult {
	f.Helper()
	result, err := f.values.Sweep(f.ctx, 100)
	require.NoError(f, err)
	return result
}

// lapse lets the grace period, or the lease of a sweep, of every row pass.
func (f *fixture) lapse() {
	f.Helper()
	_, err := testDB.Pool.Exec(f.ctx, `UPDATE big_values SET sweep_after = now() - interval '1 second' WHERE sweep_after IS NOT NULL`)
	require.NoError(f, err)
}

func (f *fixture) states() map[string]int {
	f.Helper()
	rows, err := testDB.Pool.Query(f.ctx, `SELECT state, count(*)::int FROM big_values GROUP BY state`)
	require.NoError(f, err)
	states := map[string]int{}
	var state string
	var count int
	_, err = pgx.ForEachRow(rows, []any{&state, &count}, func() error {
		states[state] = count
		return nil
	})
	require.NoError(f, err)
	return states
}

func requireNotFound(tb testing.TB, err error) {
	tb.Helper()
	var unavailable *store.BigValueUnavailableError
	require.ErrorAs(tb, err, &unavailable)
	require.ErrorIs(tb, err, store.ErrBlobNotFound)
}

func requireIntegrity(tb testing.TB, err error, problem store.BigValueProblem) {
	tb.Helper()
	var integrity *store.BigValueIntegrityError
	require.ErrorAs(tb, err, &integrity)
	require.Equal(tb, problem, integrity.Problem)
}

// PROTO-020, WFL-048, WFL-049: a value above the inline limit and up to the cap
// is stored sealed with the bucket's KMS key, under a reference with its size and
// hash.
func TestWFL049_ValueUpToTheCapIsStored(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	for _, size := range []int{domain.InlineValueLimit + 1, 257 * 1024, domain.MaxValueSize} {
		value := jsonOf(size)
		upload := declare(value)
		upload.RetentionDays = 30

		ref, err := f.values.Put(f.ctx, owner, upload, bytes.NewReader(value))
		require.NoError(t, err)
		assert.Equal(t, int64(size), ref.Size)
		assert.Equal(t, sha(value), ref.SHA256)
		assert.True(t, strings.HasPrefix(ref.Key, "values/"+owner.ProjectID+"/"))

		object, ok := f.s3.Object(testBucket, ref.Key)
		require.True(t, ok)
		assert.EqualValues(t, "aws:kms", object.SSE)
		assert.Equal(t, "alias/values", object.KMSKeyID)
		assert.Equal(t, "retention=30", object.Tagging)

		resolved, err := f.values.Resolve(f.ctx, owner, ref.Key)
		require.NoError(t, err)
		assert.Equal(t, ref, resolved)
		got, err := f.read(owner, ref)
		require.NoError(t, err)
		assert.True(t, bytes.Equal(value, got), size)
	}
}

// WFL-050: one byte over the cap is refused before anything is written.
func TestWFL050_ValueOverTheCapLeavesNothing(t *testing.T) {
	f := newFixture(t)
	value := jsonOf(domain.MaxValueSize + 1)

	_, err := f.values.Put(f.ctx, newOwner(), declare(value), bytes.NewReader(value))

	var tooLarge *domain.PayloadTooLargeError
	require.ErrorAs(t, err, &tooLarge)
	assert.Empty(t, f.s3.Names())
	assert.Empty(t, f.states())

	for name, upload := range map[string]bigvalue.Upload{
		"no size":    {SHA256: sha(nil)},
		"no hash":    {Size: 1},
		"short hash": {Size: 1, SHA256: "abcd"},
		"upper case": {Size: 1, SHA256: strings.ToUpper(sha([]byte("x")))},
	} {
		_, err := f.values.Put(f.ctx, newOwner(), upload, strings.NewReader("x"))
		require.ErrorIs(t, err, bigvalue.ErrInvalidUpload, name)
	}
	_, err = f.values.Put(f.ctx, bigvalue.Owner{ProjectID: "../" + uuid.NewString(), RunID: uuid.NewString()}, declare([]byte("x")), strings.NewReader("x"))
	require.ErrorIs(t, err, bigvalue.ErrInvalidOwner)
	assert.Empty(t, f.states())
}

// WFL-052: bytes that are not the declared or the stored value are refused, on
// the way in and on the way out.
func TestWFL052_WrongBytesAreRefused(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	value := jsonOf(300 * 1024)
	same := bytes.Clone(value)
	same[9] = 'b'

	for problem, sent := range map[store.BigValueProblem][]byte{
		store.BigValueHashMismatch: same,
		store.BigValueSizeMismatch: value[:len(value)-1],
	} {
		_, err := f.values.Put(f.ctx, owner, declare(value), bytes.NewReader(sent))
		requireIntegrity(t, err, problem)
	}
	_, err := f.values.Put(f.ctx, owner, declare(value), io.MultiReader(bytes.NewReader(value), strings.NewReader("x")))
	requireIntegrity(t, err, store.BigValueSizeMismatch)
	assert.Empty(t, f.s3.Names())

	ref := f.put(owner, value)
	f.s3.Replace(testBucket, ref.Key, same)
	got, err := f.read(owner, ref)
	requireIntegrity(t, err, store.BigValueHashMismatch)
	assert.Less(t, len(got), len(value))

	changed := ref
	changed.SHA256 = sha(same)
	_, err = f.values.Open(f.ctx, owner, changed)
	requireIntegrity(t, err, store.BigValueBadReference)
	tx := f.begin(owner)
	requireIntegrity(t, f.values.Use(f.ctx, tx, owner, changed), store.BigValueBadReference)
	require.NoError(t, f.values.Use(f.ctx, tx, owner, ref), "the transaction is still usable")
	require.NoError(t, tx.Rollback(f.ctx))
}

// WFL-053, WFL-054: while object storage or its KMS key is down there is no
// reference, the failure says it may be retried, and the retry works.
func TestWFL053_FailedUploadLeavesNoReference(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	value := jsonOf(1 << 20)
	for _, cause := range []error{errors.New("connection refused"), errors.New("KMS.DisabledException")} {
		f.s3.Fail(cause)
		ref, err := f.values.Put(f.ctx, owner, declare(value), bytes.NewReader(value))
		var unavailable *store.BigValueUnavailableError
		require.ErrorAs(t, err, &unavailable)
		require.ErrorIs(t, err, cause)
		require.NotErrorIs(t, err, store.ErrBlobNotFound)
		assert.Zero(t, ref)
	}
	f.s3.Fail(nil)
	assert.Empty(t, f.s3.Names())

	ref := f.put(owner, value)
	f.use(owner, ref)
	assert.Equal(t, map[string]int{"uploading": 2, "used": 1}, f.states())
	assert.Zero(t, f.sweep(), "a reservation is kept for its grace period")

	f.lapse()
	assert.Equal(t, bigvalue.SweepResult{Claimed: 2, Deleted: 2}, f.sweep())
	assert.Equal(t, map[string]int{"used": 1}, f.states())
}

// WFL-053: a crash after the object, or after the row, leaves something the
// sweep finds.
func TestWFL053_CrashBetweenTheWritesIsSwept(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	for name, crash := range map[string]string{
		"object stored, row not updated": `UPDATE big_values SET state = 'uploading'`,
		"row updated, reference unused":  `UPDATE big_values SET state = 'stored'`,
		"sweep died after its claim":     `UPDATE big_values SET state = 'deleting'`,
	} {
		ref := f.put(owner, jsonOf(1024))
		_, err := testDB.Pool.Exec(f.ctx, crash)
		require.NoError(t, err)
		assert.Zero(t, f.sweep(), name)

		f.lapse()
		assert.Equal(t, bigvalue.SweepResult{Claimed: 1, Deleted: 1}, f.sweep(), name)
		assert.Empty(t, f.s3.Names(), name)
		assert.Empty(t, f.states(), name)
		_, err = f.read(owner, ref)
		requireNotFound(t, err)
	}

	// The sweep died after it deleted the object.
	ref := f.put(owner, jsonOf(1024))
	f.s3.Remove(testBucket, ref.Key)
	f.lapse()
	assert.Equal(t, bigvalue.SweepResult{Claimed: 1, Deleted: 1}, f.sweep())
	assert.Empty(t, f.states())
}

// A sweep that meets an upload leaves it alone, and one that meets the
// reservation of a process that stood still past the grace period ends the upload.
func TestWFL053_SweepDuringAnUpload(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%v", late), func(t *testing.T) {
			f := newFixture(t)
			owner := newOwner()
			value := jsonOf(1 << 20)
			swept := false
			body := io.MultiReader(bytes.NewReader(value[:1000]), readerFunc(func([]byte) (int, error) {
				if !swept {
					swept = true
					if late {
						f.lapse()
					}
					f.sweep()
				}
				return 0, io.EOF
			}), bytes.NewReader(value[1000:]))

			ref, err := f.values.Put(f.ctx, owner, declare(value), body)

			require.True(t, swept)
			if late {
				require.ErrorIs(t, err, bigvalue.ErrUploadExpired)
				assert.Zero(t, ref)
				return
			}
			require.NoError(t, err)
			got, err := f.read(owner, ref)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(value, got))
		})
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// WFL-055: a reference that is in use still works after any number of sweeps.
func TestWFL055_ValueInUseOutlivesItsGrace(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	value := jsonOf(300 * 1024)
	ref := f.put(owner, value)
	f.use(owner, ref)
	f.use(owner, ref, ref)

	f.lapse()
	assert.Zero(t, f.sweep())
	got, err := f.read(owner, ref)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(value, got))
}

// WFL-053: the transaction that stores a reference and a sweep that has already
// picked the value meet on its row. Whichever is first wins, whole.
func TestWFL053_UseAgainstSweep(t *testing.T) {
	t.Run("the use commits first", func(t *testing.T) {
		f := newFixture(t)
		owner := newOwner()
		ref := f.put(owner, jsonOf(1024))
		f.lapse()
		tx := f.begin(owner)
		require.NoError(t, f.values.Use(f.ctx, tx, owner, ref))

		group := tasks.New(t)
		var result bigvalue.SweepResult
		var err error
		group.Go(func() { result, err = f.values.Sweep(f.ctx, 10) })
		f.waitForLock()
		require.NoError(t, tx.Commit(f.ctx))
		group.Wait()

		require.NoError(t, err)
		assert.Zero(t, result)
		_, err = f.read(owner, ref)
		require.NoError(t, err)
	})

	t.Run("the use rolls back", func(t *testing.T) {
		f := newFixture(t)
		owner := newOwner()
		ref := f.put(owner, jsonOf(1024))
		f.lapse()
		tx := f.begin(owner)
		require.NoError(t, f.values.Use(f.ctx, tx, owner, ref))
		require.NoError(t, tx.Rollback(f.ctx))
		assert.Equal(t, bigvalue.SweepResult{Claimed: 1, Deleted: 1}, f.sweep())
	})

	t.Run("the sweep claims first", func(t *testing.T) {
		f := newFixture(t)
		owner := newOwner()
		ref := f.put(owner, jsonOf(1024))
		f.s3.refuseDelete(ref.Key, errors.New("slow down"))
		f.lapse()
		result, err := f.values.Sweep(f.ctx, 10)
		require.ErrorContains(t, err, "slow down")
		assert.Equal(t, bigvalue.SweepResult{Claimed: 1}, result)

		tx := f.begin(owner)
		requireNotFound(t, f.values.Use(f.ctx, tx, owner, ref))
		require.NoError(t, tx.Rollback(f.ctx))
	})
}

// waitForLock returns once a statement on big_values waits for another session.
func (f *fixture) waitForLock() {
	f.Helper()
	require.Eventually(f, func() bool {
		var waits bool
		err := testDB.Pool.QueryRow(f.ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '%big_values%' AND datname = current_database())`).Scan(&waits)
		return err == nil && waits
	}, 10*time.Second, 5*time.Millisecond)
}

// Uploads, uses, releases and three sweeps run at the same time, with every grace
// period already over, which is the worst case. A use that committed always has
// its value, and everything else is gone in the end.
func TestWFL053_SweepNeverTakesAValueInUse(t *testing.T) {
	f := newFixture(t)
	const writers, rounds = 8, 25
	stop := make(chan struct{})
	sweepers := tasks.New(t)
	for range 3 {
		sweepers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, err := testDB.Pool.Exec(f.ctx, `
					UPDATE big_values SET sweep_after = now() - interval '1 second'
					WHERE id IN (SELECT id FROM big_values WHERE state = 'stored' ORDER BY id FOR UPDATE) AND state = 'stored'`)
				assert.NoError(t, err)
				_, err = f.values.Sweep(f.ctx, 5)
				assert.NoError(t, err)
			}
		})
	}

	type kept struct {
		owner bigvalue.Owner
		ref   domain.ValueRef
	}
	used := make([][]kept, writers)
	refused := make([]int, writers)
	group := tasks.New(t)
	for w := range writers {
		group.Go(func() {
			for round := range rounds {
				owner := newOwner()
				value := fmt.Appendf(nil, `"writer %d round %d"`, w, round)
				ref, err := f.values.Put(f.ctx, owner, declare(value), bytes.NewReader(value))
				if !assert.NoError(t, err) {
					return
				}
				err = pgx.BeginFunc(store.ProjectScopedContext(f.ctx, owner.ProjectID), f.db, func(tx pgx.Tx) error {
					return f.values.Use(f.ctx, tx, owner, ref)
				})
				if err != nil {
					assert.ErrorIs(t, err, store.ErrBlobNotFound)
					refused[w]++
					continue
				}
				if round%5 == 0 {
					_, err := f.values.Release(store.ProjectScopedContext(f.ctx, owner.ProjectID), f.db, owner.ProjectID, owner.RunID)
					assert.NoError(t, err)
					continue
				}
				used[w] = append(used[w], kept{owner: owner, ref: ref})
			}
		})
	}
	group.Wait()
	close(stop)
	sweepers.Wait()

	total, lost := 0, 0
	for w := range writers {
		lost += refused[w]
		for _, k := range used[w] {
			total++
			_, err := f.read(k.owner, k.ref)
			require.NoError(t, err, "a value in use is gone")
		}
	}
	t.Logf("%d values in use, %d swept before their use", total, lost)
	require.Positive(t, total)

	f.lapse()
	_, err := f.values.Sweep(f.ctx, bigvalue.MaxSweepBatch)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"used": total}, f.states())
	assert.Len(t, f.s3.Names(), total)
}

// WFL-056, PROTO-020: a reference works for its own project and run only, and the
// refusal does not say that the value exists.
func TestWFL056_ReferenceOfAnotherProject(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	ref := f.put(owner, jsonOf(1024))
	other := newOwner()
	otherRef := f.put(other, jsonOf(1024))
	id := ref.Key[strings.LastIndex(ref.Key, "/")+1:]

	sameKey := ref
	rewritten := ref
	rewritten.Key = "values/" + other.ProjectID + "/" + id
	climbing := ref
	climbing.Key = "values/" + other.ProjectID + "/../" + owner.ProjectID + "/" + id
	for name, try := range map[string]struct {
		owner bigvalue.Owner
		ref   domain.ValueRef
	}{
		"another project":                  {owner: other, ref: sameKey},
		"another project, key rewritten":   {owner: other, ref: rewritten},
		"another project, key climbs out":  {owner: other, ref: climbing},
		"another run of the project":       {owner: bigvalue.Owner{ProjectID: owner.ProjectID, RunID: other.RunID}, ref: ref},
		"another project, run of the ref":  {owner: bigvalue.Owner{ProjectID: other.ProjectID, RunID: owner.RunID}, ref: rewritten},
		"own project, value of the other":  {owner: owner, ref: domain.ValueRef{Key: strings.Replace(otherRef.Key, other.ProjectID, owner.ProjectID, 1), Size: otherRef.Size, SHA256: otherRef.SHA256}},
		"own project, value never written": {owner: owner, ref: domain.ValueRef{Key: "values/" + owner.ProjectID + "/" + uuid.NewString(), Size: 1, SHA256: ref.SHA256}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := f.values.Resolve(f.ctx, try.owner, try.ref.Key)
			requireNotFound(t, err)
			_, err = f.values.Open(f.ctx, try.owner, try.ref)
			requireNotFound(t, err)
			tx := f.begin(try.owner)
			requireNotFound(t, f.values.Use(f.ctx, tx, try.owner, try.ref))
			require.NoError(t, tx.Rollback(f.ctx))
		})
	}

	deleted, err := f.values.DeleteRun(f.ctx, bigvalue.Owner{ProjectID: other.ProjectID, RunID: owner.RunID})
	require.NoError(t, err)
	assert.Zero(t, deleted)
	assert.Equal(t, map[string]int{"stored": 2}, f.states())
	_, err = f.read(owner, ref)
	require.NoError(t, err)
}

// Row level security is the second fence: a transaction that names another
// project cannot use, release or see the rows, whatever owner it passes.
func TestWFL056_RowLevelSecurityHoldsTheValues(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	ref := f.put(owner, jsonOf(1024))

	tx := f.begin(newOwner())
	requireNotFound(t, f.values.Use(f.ctx, tx, owner, ref))
	released, err := f.values.Release(f.ctx, tx, owner.ProjectID, owner.RunID)
	require.NoError(t, err)
	assert.Zero(t, released)
	require.NoError(t, tx.Rollback(f.ctx))
}

// WFL-057: the values of a run go with it, and other runs keep theirs.
func TestWFL057_DeletedRunTakesItsValues(t *testing.T) {
	t.Run("released in the transaction that deletes the run", func(t *testing.T) {
		f := newFixture(t)
		owner := newOwner()
		sibling := bigvalue.Owner{ProjectID: owner.ProjectID, RunID: uuid.NewString()}
		used, unused, kept := f.put(owner, jsonOf(1024)), f.put(owner, jsonOf(2048)), f.put(sibling, jsonOf(1024))
		f.use(owner, used)
		f.use(sibling, kept)

		tx := f.begin(owner)
		released, err := f.values.Release(f.ctx, tx, owner.ProjectID, owner.RunID)
		require.NoError(t, err)
		assert.EqualValues(t, 2, released)
		require.NoError(t, tx.Rollback(f.ctx))
		_, err = f.read(owner, used)
		require.NoError(t, err, "a run that was not deleted keeps its values")

		tx = f.begin(owner)
		_, err = f.values.Release(f.ctx, tx, owner.ProjectID, owner.RunID)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(f.ctx))
		_, err = f.values.Open(f.ctx, owner, used)
		requireNotFound(t, err)

		assert.Equal(t, bigvalue.SweepResult{Claimed: 2, Deleted: 2}, f.sweep())
		assert.Equal(t, []string{testBucket + "/" + kept.Key}, f.s3.Names())
		assert.Equal(t, map[string]int{"used": 1}, f.states())
		_, err = f.read(owner, unused)
		requireNotFound(t, err)
	})

	t.Run("deleted at once", func(t *testing.T) {
		f := newFixture(t)
		owner, other := newOwner(), newOwner()
		for range 3 {
			f.use(owner, f.put(owner, jsonOf(1024)))
		}
		stuck := f.put(owner, jsonOf(1024))
		f.s3.refuseDelete(stuck.Key, errors.New("slow down"))
		f.put(other, jsonOf(1024))

		deleted, err := f.values.DeleteRun(f.ctx, owner)
		require.ErrorContains(t, err, "slow down")
		assert.Equal(t, 3, deleted)
		assert.Equal(t, map[string]int{"deleting": 1, "stored": 1}, f.states())

		f.s3.refuseDelete(stuck.Key, nil)
		f.lapse()
		_, err = f.read(owner, stuck)
		requireNotFound(t, err)
		f.sweep()
		assert.Empty(t, f.s3.Names(), "the grace of the other value was over too")
	})

	t.Run("an upload in flight is left to its grace period", func(t *testing.T) {
		f := newFixture(t)
		owner := newOwner()
		value := jsonOf(1 << 20)
		body := io.MultiReader(bytes.NewReader(value[:10]), readerFunc(func([]byte) (int, error) {
			deleted, err := f.values.DeleteRun(f.ctx, owner)
			assert.NoError(t, err)
			assert.Zero(t, deleted)
			return 0, io.EOF
		}), bytes.NewReader(value[10:]))

		_, err := f.values.Put(f.ctx, owner, declare(value), body)

		require.NoError(t, err)
		f.lapse()
		assert.Equal(t, bigvalue.SweepResult{Claimed: 1, Deleted: 1}, f.sweep())
		assert.Empty(t, f.s3.Names())
	})
}

// A purged project leaves no object behind, though its purge does not know the
// keys.
func TestWFL057_ReleaseProject(t *testing.T) {
	f := newFixture(t)
	owner, other := newOwner(), newOwner()
	for range 5 {
		run := bigvalue.Owner{ProjectID: owner.ProjectID, RunID: uuid.NewString()}
		f.use(run, f.put(run, jsonOf(1024)))
	}
	f.use(other, f.put(other, jsonOf(1024)))

	ctx := store.ProjectScopedContext(f.ctx, owner.ProjectID)
	for _, want := range []int64{2, 2, 1, 0} {
		got, err := f.values.ReleaseProject(ctx, f.db, owner.ProjectID, 2)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	assert.Equal(t, bigvalue.SweepResult{Claimed: 5, Deleted: 5}, f.sweep())
	assert.Len(t, f.s3.Names(), 1)
}

// WFL-058: size is the number of stored bytes, not of characters.
func TestWFL058_SizeIsMeasuredInBytes(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	value := []byte(`"` + strings.Repeat("日", 100*1024) + `"`)
	ref := f.put(owner, value)
	assert.EqualValues(t, 3*100*1024+2, ref.Size)
	got, err := f.read(owner, ref)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(value, got))
}

// One object that storage refuses to delete does not hold up the rest, and a
// batch never takes more than its limit.
func TestSweepIsBoundedAndIsolatesFailures(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	for range 4 {
		f.put(owner, jsonOf(1024))
	}
	stuck := f.put(owner, jsonOf(1024))
	f.s3.refuseDelete(stuck.Key, errors.New("slow down"))
	f.lapse()

	deleted := 0
	for range 3 {
		result, err := f.values.Sweep(f.ctx, 2)
		assert.LessOrEqual(t, result.Claimed, 2)
		deleted += result.Deleted
		if err != nil {
			require.ErrorContains(t, err, "slow down")
		}
	}
	assert.Equal(t, 4, deleted)
	assert.Equal(t, []string{testBucket + "/" + stuck.Key}, f.s3.Names())
	assert.Zero(t, f.sweep(), "the refused delete waits for its lease")

	f.s3.refuseDelete(stuck.Key, nil)
	f.lapse()
	assert.Equal(t, bigvalue.SweepResult{Claimed: 1, Deleted: 1}, f.sweep())

	for _, limit := range []int{0, -1, bigvalue.MaxSweepBatch + 1} {
		_, err := f.values.Sweep(f.ctx, limit)
		require.Error(t, err, limit)
	}
}

func TestNoObjectStorage(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	ref := f.put(owner, jsonOf(1024))
	values, err := bigvalue.New(f.db, nil, bigvalue.Options{})
	require.NoError(t, err)

	_, err = values.Put(f.ctx, owner, declare([]byte("x")), strings.NewReader("x"))
	require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
	_, err = values.Open(f.ctx, owner, ref)
	require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
	f.lapse()
	_, err = values.Sweep(f.ctx, 1)
	require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
	_, err = values.DeleteRun(f.ctx, owner)
	require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
	assert.Equal(t, map[string]int{"stored": 1}, f.states())
}

// BenchmarkBigValue measures one value of 1 MB through the real S3 client over
// loopback HTTP and a real database. Memory is what the client side takes: the
// server drops what it gets and serves the same bytes to everybody.
func BenchmarkBigValue(b *testing.B) {
	ctx := context.Background()
	value := jsonOf(1 << 20)
	upload := declare(value)
	values, err := bigvalue.New(store.NewScopedPool(testDB.Pool, testDB.Pool, false),
		overHTTP(b, &s3Server{discard: true, canned: value}), bigvalue.Options{})
	require.NoError(b, err)
	owner := newOwner()
	ref, err := values.Put(ctx, owner, upload, bytes.NewReader(value))
	require.NoError(b, err)

	b.Run("put/1MB", func(b *testing.B) {
		b.SetBytes(upload.Size)
		b.ReportAllocs()
		for b.Loop() {
			// A struct around the reader hides its length, as the body of a request does.
			if _, err := values.Put(ctx, owner, upload, struct{ io.Reader }{bytes.NewReader(value)}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("get/1MB", func(b *testing.B) {
		b.SetBytes(upload.Size)
		b.ReportAllocs()
		for b.Loop() {
			body, err := values.Open(ctx, owner, ref)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := io.Copy(io.Discard, body); err != nil {
				b.Fatal(err)
			}
			if err := body.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
