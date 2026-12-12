package cache

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/singleflight"

	"strait/internal/store"
)

// openTx stands for the open transaction of a caller. The cache only asks whether there
// is one.
type openTx struct{ pgx.Tx }

type tierRead func(tier *Tier[string, string], ctx context.Context, load func(context.Context) (string, error)) (string, error)

var tierReads = map[string]tierRead{
	"Get": func(tier *Tier[string, string], ctx context.Context, load func(context.Context) (string, error)) (string, error) {
		return tier.Get(ctx, "k", func(ctx context.Context, _ string) (string, error) { return load(ctx) })
	},
	"GetConsistent": func(tier *Tier[string, string], ctx context.Context, load func(context.Context) (string, error)) (string, error) {
		return tier.GetConsistent(ctx, "k", 0, func(ctx context.Context, _ string) (string, error) { return load(ctx) })
	},
	"GetConsistentVersioned": func(tier *Tier[string, string], ctx context.Context, load func(context.Context) (string, error)) (string, error) {
		got, err := tier.GetConsistentVersioned(ctx, "k", 0, func(ctx context.Context, _ string) (Versioned[string], error) {
			value, err := load(ctx)
			return Versioned[string]{Value: value, Version: 1}, err
		})
		return got.Value, err
	},
}

// tiersUnderTest are the levels a deployment runs: no Redis, both, and Redis alone.
var tiersUnderTest = map[string]func() TierConfig[string, string]{
	"local": func() TierConfig[string, string] {
		return TierConfig[string, string]{Name: "held", TTL: time.Minute, DisableL2: true}
	},
	"local, refreshed": func() TierConfig[string, string] {
		return TierConfig[string, string]{Name: "held", TTL: time.Minute, RefreshAfter: 30 * time.Second, DisableL2: true}
	},
	"local and shared": func() TierConfig[string, string] {
		return TierConfig[string, string]{Name: "held", TTL: time.Minute, L2: newFakeL2[string, string]()}
	},
	"shared": func() TierConfig[string, string] {
		return TierConfig[string, string]{Name: "held", TTL: time.Minute, L2: newFakeL2[string, string](), DisableL1: true}
	},
}

// A caller with an open transaction holds a connection, so it must not wait for a load
// that may be waiting for one.
func TestCallerWithATransactionNeverWaitsForAnothersLoad(t *testing.T) {
	t.Parallel()
	for method, read := range tierReads {
		for levels, cfg := range tiersUnderTest {
			t.Run("DUR-433 "+method+", "+levels, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					tier := NewTier[string, string](cfg())
					defer tier.Stop()
					connection := make(chan struct{})
					var waiting conc.WaitGroup
					waiting.Go(func() {
						_, err := read(tier, t.Context(), func(context.Context) (string, error) {
							<-connection
							return "for the others", nil
						})
						assert.NoError(t, err)
					})
					synctest.Wait()

					held := store.ContextWithTx(t.Context(), openTx{})
					began := time.Now()
					value, err := read(tier, held, func(ctx context.Context) (string, error) {
						assert.True(t, store.HoldsConnection(ctx), "the load runs on the transaction of its caller")
						return "its own", nil
					})

					require.NoError(t, err)
					assert.Equal(t, "its own", value)
					assert.Zero(t, time.Since(began))
					close(connection)
					waiting.Wait()
				})
			})
		}
	}

	t.Run("DUR-433 callers without a transaction still share one load", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			for method, read := range tierReads {
				tier := NewTier[string, string](TierConfig[string, string]{Name: "held", TTL: time.Minute, DisableL2: true})
				loads := 0
				var callers conc.WaitGroup
				for range 8 {
					callers.Go(func() {
						_, err := read(tier, t.Context(), func(context.Context) (string, error) {
							loads++
							time.Sleep(time.Second)
							return "shared", nil
						})
						assert.NoError(t, err)
					})
				}
				callers.Wait()
				assert.Equal(t, 1, loads, method)
				tier.Stop()
			}
		})
	})
}

// What a load on an open transaction read may be a write of that transaction, so no other
// caller sees it before the commit, and none ever sees it after a rollback.
func TestLoadOnATransactionIsCachedByItsCommit(t *testing.T) {
	t.Parallel()
	unused := func(context.Context) (string, error) { return "", assert.AnError }
	for method, read := range tierReads {
		for levels, cfg := range tiersUnderTest {
			begin := func(t *testing.T) (tier *Tier[string, string], end *store.TxEnd) {
				t.Helper()
				tier = NewTier[string, string](cfg())
				t.Cleanup(tier.Stop)
				held, end := store.ContextWithTxEnd(t.Context(), openTx{})
				value, err := read(tier, held, func(context.Context) (string, error) { return "written", nil })
				require.NoError(t, err)
				require.Equal(t, "written", value)
				_, err = read(tier, t.Context(), unused)
				require.ErrorIs(t, err, assert.AnError, "nobody else may see it yet")
				return tier, end
			}

			t.Run("DUR-434 "+method+", "+levels+", asked for again in the transaction", func(t *testing.T) {
				t.Parallel()
				tier := NewTier[string, string](cfg())
				t.Cleanup(tier.Stop)
				held, _ := store.ContextWithTxEnd(t.Context(), openTx{})
				loads := 0
				load := func(context.Context) (string, error) { loads++; return "written", nil }
				for range 100 {
					value, err := read(tier, held, load)
					require.NoError(t, err)
					require.Equal(t, "written", value)
				}
				assert.Equal(t, 1, loads, "one transaction asks the source once")

				tier.Invalidate(t.Context(), "k")
				_, err := read(tier, held, load)
				require.NoError(t, err)
				assert.Equal(t, 2, loads, "and once more after a change")
			})

			t.Run("DUR-434 "+method+", "+levels, func(t *testing.T) {
				t.Parallel()
				tier, end := begin(t)

				end.Committed(t.Context())

				value, err := read(tier, t.Context(), unused)
				require.NoError(t, err)
				assert.Equal(t, "written", value)
			})

			t.Run("DUR-434 "+method+", "+levels+", changed before the commit", func(t *testing.T) {
				t.Parallel()
				tier, end := begin(t)
				require.NoError(t, tier.InvalidateThrough(t.Context(), "k", nil, "", "", 2))

				end.Committed(t.Context())

				_, err := read(tier, t.Context(), unused)
				require.ErrorIs(t, err, assert.AnError, "the value is older than the change")
			})
		}
	}
}

// KeepLoaded and LoadOnce serve the caches outside a Tier by the same rules.
func TestKeepLoadedWaitsForTheCommit(t *testing.T) {
	t.Parallel()
	load := func(ctx context.Context, kept *string) error {
		var group singleflight.Group
		_, err := LoadOnce(ctx, &group, "k", func(ctx context.Context) (string, error) {
			KeepLoaded(ctx, func(context.Context) { *kept = "loaded" })
			return "loaded", nil
		})
		return err
	}

	t.Run("DUR-434 a load without a transaction is kept at once", func(t *testing.T) {
		t.Parallel()
		var kept string
		require.NoError(t, load(t.Context(), &kept))
		assert.Equal(t, "loaded", kept)
	})
	t.Run("DUR-434 a load on a transaction is kept by its commit", func(t *testing.T) {
		t.Parallel()
		var kept string
		ctx, end := store.ContextWithTxEnd(t.Context(), openTx{})
		require.NoError(t, load(ctx, &kept))
		assert.Empty(t, kept)
		end.Committed(t.Context())
		assert.Equal(t, "loaded", kept)
	})
	t.Run("DUR-434 a load on a transaction nobody reports on is not kept", func(t *testing.T) {
		t.Parallel()
		var kept string
		require.NoError(t, load(store.ContextWithTx(t.Context(), openTx{}), &kept))
		assert.Empty(t, kept)
	})
}

func BenchmarkTierHit(b *testing.B) {
	for method, read := range tierReads {
		b.Run(method, func(b *testing.B) {
			tier := NewTier[string, string](TierConfig[string, string]{Name: "held", TTL: time.Minute, DisableL2: true})
			defer tier.Stop()
			ctx := store.ContextWithTx(b.Context(), openTx{})
			require.NoError(b, tier.Set(ctx, "k", "v", 1))
			load := func(context.Context) (string, error) { return "", assert.AnError }
			b.ReportAllocs()
			for b.Loop() {
				if _, err := read(tier, ctx, load); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
