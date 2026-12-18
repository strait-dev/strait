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
	"strait/internal/bigvalue/blobfake"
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
	s3      *blobfake.S3
	objects *bigvalue.S3Objects
	values  *bigvalue.Values
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	_, err := testDB.Pool.Exec(ctx, `TRUNCATE big_value_refs, big_values`)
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

	f := &fixture{T: t, ctx: ctx, db: store.NewScopedPool(pool, pool, false), s3: blobfake.New()}
	f.objects, err = bigvalue.NewS3Objects(f.s3, bigvalue.S3Options{Bucket: testBucket, KMSKeyID: "alias/values"})
	require.NoError(t, err)
	f.values, err = bigvalue.New(f.db, f.objects, bigvalue.Options{})
	require.NoError(t, err)
	return f
}

func newOwner() bigvalue.Owner {
	return bigvalue.Run(uuid.NewString(), uuid.NewString())
}

// jsonOf returns a valid JSON string of exactly size bytes.
func jsonOf(size int) []byte {
	return []byte(`"` + strings.Repeat("a", size-2) + `"`)
}

func (f *fixture) put(owner bigvalue.Owner, value []byte) domain.ValueRef {
	f.Helper()
	ref, err := f.values.Put(f.ctx, owner, size(value), sha(value), bytes.NewReader(value))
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
	require.NoError(f, f.values.Use(f.ctx, tx, owner, owner, refs...))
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
	_, err := testDB.Pool.Exec(f.ctx, `
		UPDATE big_values SET upload_ends_at = now() - interval '1 second',
		       sweep_after = CASE WHEN sweep_after IS NOT NULL THEN now() - interval '1 second' END`)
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
	for _, length := range []int{domain.InlineValueLimit + 1, 257 * 1024, domain.MaxValueSize} {
		value := jsonOf(length)
		ref, err := f.values.Put(f.ctx, owner, size(value), sha(value), bytes.NewReader(value))
		require.NoError(t, err)
		assert.Equal(t, int64(length), ref.Size)
		assert.Equal(t, sha(value), ref.SHA256)
		assert.True(t, strings.HasPrefix(ref.Key, "values/"+owner.ProjectID+"/"))

		object, ok := f.s3.Object(testBucket, ref.Key)
		require.True(t, ok)
		assert.EqualValues(t, "aws:kms", object.SSE)
		assert.Equal(t, "alias/values", object.KMSKeyID)
		assert.Empty(t, object.Tagging, "only the sweep deletes a value")

		resolved, err := f.values.Resolve(f.ctx, owner, ref.Key)
		require.NoError(t, err)
		assert.Equal(t, ref, resolved)
		got, err := f.read(owner, ref)
		require.NoError(t, err)
		assert.True(t, bytes.Equal(value, got), length)
	}
}

// WFL-050: one byte over the cap is refused before anything is written.
func TestWFL050_ValueOverTheCapLeavesNothing(t *testing.T) {
	f := newFixture(t)
	value := jsonOf(domain.MaxValueSize + 1)

	_, err := f.values.Put(f.ctx, newOwner(), size(value), sha(value), bytes.NewReader(value))

	var tooLarge *domain.PayloadTooLargeError
	require.ErrorAs(t, err, &tooLarge)
	assert.Empty(t, f.s3.Names())
	assert.Empty(t, f.states())

	for name, declared := range map[string]domain.ValueRef{
		"no size":    {SHA256: sha(nil)},
		"no hash":    {Size: 1},
		"short hash": {Size: 1, SHA256: "abcd"},
		"upper case": {Size: 1, SHA256: strings.ToUpper(sha([]byte("x")))},
	} {
		_, err := f.values.Put(f.ctx, newOwner(), declared.Size, declared.SHA256, strings.NewReader("x"))
		require.ErrorIs(t, err, store.ErrInvalidBigValue, name)
	}
	_, err = f.values.Put(f.ctx, bigvalue.Run("../"+uuid.NewString(), uuid.NewString()), size([]byte("x")), sha([]byte("x")), strings.NewReader("x"))
	require.ErrorIs(t, err, store.ErrInvalidValueOwner)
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
		_, err := f.values.Put(f.ctx, owner, size(value), sha(value), bytes.NewReader(sent))
		requireIntegrity(t, err, problem)
	}
	_, err := f.values.Put(f.ctx, owner, size(value), sha(value), io.MultiReader(bytes.NewReader(value), strings.NewReader("x")))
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
	requireIntegrity(t, f.values.Use(f.ctx, tx, owner, owner, changed), store.BigValueBadReference)
	require.NoError(t, f.values.Use(f.ctx, tx, owner, owner, ref), "the transaction is still usable")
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
		ref, err := f.values.Put(f.ctx, owner, size(value), sha(value), bytes.NewReader(value))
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
	assert.Equal(t, bigvalue.SweepResult{Due: 2, Claimed: 2, Deleted: 2}, f.sweep())
	assert.Equal(t, map[string]int{"used": 1}, f.states())
}

// WFL-053: a crash after the object, or after the row, leaves something the
// sweep finds.
func TestWFL053_CrashBetweenTheWritesIsSwept_DB081(t *testing.T) {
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
		assert.Equal(t, bigvalue.SweepResult{Due: 1, Claimed: 1, Deleted: 1}, f.sweep(), name)
		assert.Empty(t, f.s3.Names(), name)
		assert.Empty(t, f.states(), name)
		_, err = f.read(owner, ref)
		requireNotFound(t, err)
	}

	// The sweep died after it deleted the object.
	ref := f.put(owner, jsonOf(1024))
	f.s3.Remove(testBucket, ref.Key)
	f.lapse()
	assert.Equal(t, bigvalue.SweepResult{Due: 1, Claimed: 1, Deleted: 1}, f.sweep())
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

			ref, err := f.values.Put(f.ctx, owner, size(value), sha(value), body)

			require.True(t, swept)
			if late {
				require.ErrorIs(t, err, store.ErrBigValueExpired)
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
		require.NoError(t, f.values.Use(f.ctx, tx, owner, owner, ref))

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
		require.NoError(t, f.values.Use(f.ctx, tx, owner, owner, ref))
		require.NoError(t, tx.Rollback(f.ctx))
		assert.Equal(t, bigvalue.SweepResult{Due: 1, Claimed: 1, Deleted: 1}, f.sweep())
	})

	t.Run("the sweep claims first", func(t *testing.T) {
		f := newFixture(t)
		owner := newOwner()
		ref := f.put(owner, jsonOf(1024))
		f.s3.RefuseDelete(ref.Key, errors.New("slow down"))
		f.lapse()
		result, err := f.values.Sweep(f.ctx, 10)
		require.ErrorContains(t, err, "slow down")
		assert.Equal(t, bigvalue.SweepResult{Due: 1, Claimed: 1}, result)

		tx := f.begin(owner)
		requireNotFound(t, f.values.Use(f.ctx, tx, owner, owner, ref))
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
					UPDATE big_values SET sweep_after = now() - interval '1 second', upload_ends_at = now() - interval '1 second'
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
				ref, err := f.values.Put(f.ctx, owner, size(value), sha(value), bytes.NewReader(value))
				if !assert.NoError(t, err) {
					return
				}
				err = pgx.BeginFunc(store.ProjectScopedContext(f.ctx, owner.ProjectID), f.db, func(tx pgx.Tx) error {
					return f.values.Use(f.ctx, tx, owner, owner, ref)
				})
				if err != nil {
					assert.ErrorIs(t, err, store.ErrBlobNotFound)
					refused[w]++
					continue
				}
				if round%5 == 0 {
					assert.NoError(t, f.values.Release(store.ProjectScopedContext(f.ctx, owner.ProjectID), f.db, owner))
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
		"another run of the project":       {owner: bigvalue.Run(owner.ProjectID, other.ID), ref: ref},
		"another project, run of the ref":  {owner: bigvalue.Run(other.ProjectID, owner.ID), ref: rewritten},
		"own project, value of the other":  {owner: owner, ref: domain.ValueRef{Key: strings.Replace(otherRef.Key, other.ProjectID, owner.ProjectID, 1), Size: otherRef.Size, SHA256: otherRef.SHA256}},
		"own project, value never written": {owner: owner, ref: domain.ValueRef{Key: "values/" + owner.ProjectID + "/" + uuid.NewString(), Size: 1, SHA256: ref.SHA256}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := f.values.Resolve(f.ctx, try.owner, try.ref.Key)
			requireNotFound(t, err)
			_, err = f.values.Open(f.ctx, try.owner, try.ref)
			requireNotFound(t, err)
			tx := f.begin(try.owner)
			requireNotFound(t, f.values.Use(f.ctx, tx, try.owner, try.owner, try.ref))
			require.NoError(t, tx.Rollback(f.ctx))
		})
	}

	require.NoError(t, f.values.Release(store.ProjectScopedContext(f.ctx, other.ProjectID), f.db, bigvalue.Run(other.ProjectID, owner.ID)))
	assert.Equal(t, map[string]int{"stored": 2}, f.states())
	_, err := f.read(owner, ref)
	require.NoError(t, err)
}

// PIPE-051: the steps of one statement each take their own value, from the owner named for it and no other.
func TestPIPE051_StepsTakeTheirOutputs(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	project := owner.ProjectID
	sibling := bigvalue.Run(project, uuid.NewString())
	stranger := newOwner()
	first, second, foreign := f.put(owner, jsonOf(1024)), f.put(sibling, jsonOf(2048)), f.put(stranger, jsonOf(1024))
	step := func() bigvalue.Owner { return bigvalue.Step(project, uuid.NewString()) }
	altered := first
	altered.Size++

	take := func(takes ...store.ValueTake) error {
		tx := f.begin(owner)
		if err := store.TakeEachBigValue(f.ctx, tx, takes); err != nil {
			require.NoError(t, tx.Rollback(f.ctx))
			return err
		}
		return tx.Commit(f.ctx)
	}
	good := store.ValueTake{Owner: step(), From: owner, Ref: first}
	for name, bad := range map[string]store.ValueTake{
		"a value of another run":     {Owner: step(), From: owner, Ref: second},
		"a value of another project": {Owner: step(), From: owner, Ref: foreign},
	} {
		requireNotFound(t, take(good, bad))
		_, err := f.read(good.Owner, first)
		requireNotFound(t, err)
		assert.Equal(t, map[string]int{"stored": 3}, f.states(), "%s: no take of the batch stays", name)
	}
	require.ErrorIs(t, take(good, store.ValueTake{Owner: step(), From: stranger, Ref: foreign}), store.ErrInvalidValueOwner)
	requireIntegrity(t, take(store.ValueTake{Owner: step(), From: owner, Ref: altered}), store.BigValueBadReference)

	twin, other := step(), step()
	require.NoError(t, take(good, store.ValueTake{Owner: twin, From: owner, Ref: first}, store.ValueTake{Owner: other, From: sibling, Ref: second}))
	assert.Equal(t, map[string]int{"used": 2, "stored": 1}, f.states())
	copied := step()
	require.NoError(t, take(store.ValueTake{Owner: copied, From: good.Owner, Ref: first}), "a step takes from a step")

	ctx := store.ProjectScopedContext(f.ctx, project)
	for _, gone := range []bigvalue.Owner{good.Owner, twin} {
		require.NoError(t, f.values.Release(ctx, f.db, gone))
	}
	f.lapse()
	f.sweep()
	for reader, ref := range map[bigvalue.Owner]domain.ValueRef{copied: first, other: second} {
		got, err := f.read(reader, ref)
		require.NoError(t, err)
		assert.EqualValues(t, ref.Size, len(got))
	}
}

// Row level security is the second fence: a transaction that names another
// project cannot use, release or see the rows, whatever owner it passes.
func TestWFL056_RowLevelSecurityHoldsTheValues(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	ref := f.put(owner, jsonOf(1024))

	tx := f.begin(newOwner())
	requireNotFound(t, f.values.Use(f.ctx, tx, owner, owner, ref))
	require.NoError(t, tx.Rollback(f.ctx))

	f.use(owner, ref)
	tx = f.begin(newOwner())
	require.NoError(t, f.values.Release(f.ctx, tx, owner))
	require.NoError(t, tx.Commit(f.ctx))
	assert.Equal(t, map[string]int{"used": 1}, f.states())
	assert.Equal(t, 1, f.refs())
}

// refs counts the references of all owners.
func (f *fixture) refs() int {
	f.Helper()
	var n int
	require.NoError(f, testDB.Pool.QueryRow(f.ctx, `SELECT count(*)::int FROM big_value_refs`).Scan(&n))
	return n
}

func (f *fixture) release(owners ...bigvalue.Owner) {
	f.Helper()
	tx := f.begin(owners[0])
	require.NoError(f, f.values.Release(f.ctx, tx, owners...))
	require.NoError(f, tx.Commit(f.ctx))
}

// endUploads lets the time pass after which storage takes no upload any more.
func (f *fixture) endUploads() {
	f.Helper()
	_, err := testDB.Pool.Exec(f.ctx, `
		UPDATE big_values SET upload_ends_at = now() - interval '1 second', sweep_after = LEAST(sweep_after, now())
		WHERE state = 'stored'`)
	require.NoError(f, err)
}

// WFL-057, WFL-086: the object goes with the last of the owners, whichever it is,
// and not before.
func TestWFL057_LastOwnerDeletesTheValue(t *testing.T) {
	f := newFixture(t)
	run := newOwner()
	event, step := bigvalue.Event(run.ProjectID, uuid.NewString()), bigvalue.Step(run.ProjectID, uuid.NewString())
	value := jsonOf(1024)
	ref := f.put(run, value)
	f.take(event, run, ref)
	f.take(step, event, ref)

	tx := f.begin(event)
	require.NoError(t, f.values.Release(f.ctx, tx, event))
	require.NoError(t, tx.Rollback(f.ctx))
	assert.Equal(t, 2, f.refs(), "an owner that was not deleted keeps its reference")

	f.release(event)
	f.endUploads()
	assert.Equal(t, bigvalue.SweepResult{Due: 1}, f.sweep(), "the step still refers to it")
	assert.Equal(t, map[string]int{"used": 1}, f.states())
	assert.Zero(t, f.sweep(), "a value that is kept is not looked at again")
	got, err := f.read(step, ref)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(value, got))
	_, err = f.read(event, ref)
	requireNotFound(t, err)

	f.release(step)
	f.endUploads()
	assert.Equal(t, bigvalue.SweepResult{Due: 1, Claimed: 1, Deleted: 1}, f.sweep())
	assert.Empty(t, f.s3.Names())
	assert.Empty(t, f.states())
}

func (f *fixture) take(owner, from bigvalue.Owner, refs ...domain.ValueRef) {
	f.Helper()
	tx := f.begin(owner)
	require.NoError(f, f.values.Use(f.ctx, tx, owner, from, refs...))
	require.NoError(f, tx.Commit(f.ctx))
}

// WFL-057: the two last owners are deleted at the same time, and neither sees the
// delete of the other. The sweep that comes after both still finds the value free.
func TestWFL057_OwnersDeletedAtTheSameTime(t *testing.T) {
	f := newFixture(t)
	run := newOwner()
	step := bigvalue.Step(run.ProjectID, uuid.NewString())
	ref := f.put(run, jsonOf(1024))
	f.take(run, run, ref)
	f.take(step, run, ref)
	f.lapse()

	first := f.begin(run)
	require.NoError(t, f.values.Release(f.ctx, first, run))
	group := tasks.New(t)
	group.Go(func() {
		assert.NoError(t, f.values.Release(store.ProjectScopedContext(f.ctx, run.ProjectID), f.db, step))
	})
	f.waitForLock()
	require.NoError(t, first.Commit(f.ctx))
	group.Wait()

	assert.Equal(t, bigvalue.SweepResult{Due: 1, Claimed: 1, Deleted: 1}, f.sweep())
	assert.Empty(t, f.s3.Names())
}

// WFL-057: an owner takes the value while a sweep waits to look at it. The sweep
// read the value as due, and has to see the new owner.
func TestWFL057_OwnerTakesAReleasedValue(t *testing.T) {
	f := newFixture(t)
	run := newOwner()
	step := bigvalue.Step(run.ProjectID, uuid.NewString())
	ref := f.put(run, jsonOf(1024))
	f.take(run, run, ref)
	f.lapse()
	f.release(run)

	tx := f.begin(run)
	require.NoError(t, f.values.Use(f.ctx, tx, step, run, ref))
	group := tasks.New(t)
	var result bigvalue.SweepResult
	var err error
	group.Go(func() { result, err = f.values.Sweep(f.ctx, 10) })
	f.waitForLock()
	require.NoError(t, tx.Commit(f.ctx))
	group.Wait()

	require.NoError(t, err)
	assert.Zero(t, result.Claimed)
	_, err = f.read(step, ref)
	require.NoError(t, err)
}

// WFL-053: while storage can still take the upload of a value, the delete of its
// last owner does not delete the object, so bytes that arrive late are deleted
// with the rest and never come back.
func TestWFL053_LateUploadIsDeletedToo(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	value := jsonOf(1024)
	ref := f.put(owner, value)
	f.use(owner, ref)
	f.release(owner)

	assert.Zero(t, f.sweep(), "the same bytes can still arrive")
	f.s3.Replace(testBucket, ref.Key, value)
	f.endUploads()
	assert.Equal(t, bigvalue.SweepResult{Due: 1, Claimed: 1, Deleted: 1}, f.sweep())
	assert.Empty(t, f.s3.Names())
}

// A copy belongs to the run it was made for, in another project too, and outlives
// the value it was made from.
func TestWFL057_CopyOutlivesItsSource(t *testing.T) {
	f := newFixture(t)
	parent, child := newOwner(), newOwner()
	value := jsonOf(300 * 1024)
	ref := f.put(parent, value)
	f.use(parent, ref)

	_, err := f.values.Copy(f.ctx, child, child, ref)
	requireNotFound(t, err)
	copied, err := f.values.Copy(f.ctx, parent, child, ref)
	require.NoError(t, err)
	assert.NotEqual(t, ref.Key, copied.Key)
	f.use(child, copied)

	f.release(parent)
	f.endUploads()
	f.sweep()
	assert.Len(t, f.s3.Names(), 1)
	got, err := f.values.Load(f.ctx, child, copied)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(value, got))
}

// SEC-040: one run cannot fill the bucket, also not with uploads that start at the
// same time. Another run has limits of its own.
func TestRunUploadLimits(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	limited := func(opts bigvalue.Options) *bigvalue.Values {
		values, err := bigvalue.New(f.db, f.objects, opts)
		require.NoError(t, err)
		return values
	}

	values := limited(bigvalue.Options{RunUploads: 3})
	refused := make([]error, 10)
	group := tasks.New(t)
	for i := range refused {
		group.Go(func() {
			_, refused[i] = values.Put(f.ctx, owner, size([]byte("1234")), sha([]byte("1234")), strings.NewReader("1234"))
		})
	}
	group.Wait()
	stored := 0
	for _, err := range refused {
		if err == nil {
			stored++
			continue
		}
		var limit *store.BigValueLimitError
		require.ErrorAs(t, err, &limit)
	}
	assert.Equal(t, 3, stored)

	values = limited(bigvalue.Options{RunUploadBytes: 16})
	_, err := values.Put(f.ctx, owner, size([]byte("12345")), sha([]byte("12345")), strings.NewReader("12345"))
	var limit *store.BigValueLimitError
	require.ErrorAs(t, err, &limit)
	_, err = values.Put(f.ctx, owner, size([]byte("1234")), sha([]byte("1234")), strings.NewReader("1234"))
	require.NoError(t, err)
	_, err = values.Put(f.ctx, bigvalue.Run(owner.ProjectID, uuid.NewString()), size([]byte("12345")), sha([]byte("12345")), strings.NewReader("12345"))
	require.NoError(t, err)
}

func TestBacklog(t *testing.T) {
	f := newFixture(t)
	owner := newOwner()
	f.put(owner, jsonOf(1024))
	backlog, err := f.values.Backlog(f.ctx)
	require.NoError(t, err)
	assert.Zero(t, backlog)

	_, err = testDB.Pool.Exec(f.ctx, `UPDATE big_values SET sweep_after = now() - interval '1 hour'`)
	require.NoError(t, err)
	backlog, err = f.values.Backlog(f.ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, backlog.Due)
	assert.InDelta(t, time.Hour, backlog.OldestAge, float64(time.Minute))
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
	f.s3.RefuseDelete(stuck.Key, errors.New("slow down"))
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

	f.s3.RefuseDelete(stuck.Key, nil)
	f.lapse()
	assert.Equal(t, bigvalue.SweepResult{Due: 1, Claimed: 1, Deleted: 1}, f.sweep())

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

	_, err = values.Put(f.ctx, owner, size([]byte("x")), sha([]byte("x")), strings.NewReader("x"))
	require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
	_, err = values.Open(f.ctx, owner, ref)
	require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
	f.lapse()
	_, err = values.Sweep(f.ctx, 1)
	require.ErrorIs(t, err, store.ErrBlobStoreNotConfigured)
	assert.Equal(t, map[string]int{"stored": 1}, f.states())
}

// BenchmarkBigValue measures one value of 1 MB through the real S3 client over
// loopback HTTP and a real database. Memory is what the client side takes: the
// server drops what it gets and serves the same bytes to everybody.
func BenchmarkBigValue(b *testing.B) {
	ctx := context.Background()
	value := jsonOf(1 << 20)
	hash := sha(value)
	values, err := bigvalue.New(store.NewScopedPool(testDB.Pool, testDB.Pool, false),
		overHTTP(b, &s3Server{discard: true, canned: value}), bigvalue.Options{})
	require.NoError(b, err)
	owner := newOwner()
	ref, err := values.Put(ctx, owner, size(value), hash, bytes.NewReader(value))
	require.NoError(b, err)

	b.Run("put/1MB", func(b *testing.B) {
		b.SetBytes(size(value))
		b.ReportAllocs()
		for b.Loop() {
			// A struct around the reader hides its length, as the body of a request does.
			if _, err := values.Put(ctx, owner, size(value), hash, struct{ io.Reader }{bytes.NewReader(value)}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("get/1MB", func(b *testing.B) {
		b.SetBytes(size(value))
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
