package cache

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"sync/atomic"
	"time"

	otter "github.com/maypok86/otter/v2"
	"github.com/maypok86/otter/v2/stats"
	"golang.org/x/sync/singleflight"

	"strait/internal/store"
)

type ConsistencyLevel int

const (
	BoundedStaleness ConsistencyLevel = iota
	Strong
	Immutable
)

type LoadFunc[K comparable, V any] func(context.Context, K) (V, error)

type TierConfig[K comparable, V any] struct {
	Name          string
	L2            L2[K, V]
	Consistency   ConsistencyLevel
	MaximumSize   int
	MaximumWeight uint64
	Weigher       func(K, V) uint32
	TTL           time.Duration
	// L1TTL, when set, is how long this process keeps an entry that L2 has for TTL. It bounds how old a value can be
	// after an invalidation that did not reach this process.
	L1TTL            time.Duration
	RefreshAfter     time.Duration
	TTLJitter        float64
	DisableL1        bool
	DisableL2        bool
	EnableNegative   bool
	IsNegative       func(V) bool
	Clone            func(V) V
	Sanitize         func(V) V
	OnDelete         func(key K)
	OnFailOpen       func(operation string, err error)
	OnCASRejected    func()
	OnL2Hit          func()
	OnL2Miss         func()
	OnL2Set          func()
	OtterExecutor    func(func())
	OtterStats       *stats.Counter
	ForceSynchronous bool
}

type Tier[K comparable, V any] struct {
	name       string
	l1         *otter.Cache[K, cacheEntry[V]]
	l2         L2[K, V]
	cfg        TierConfig[K, V]
	stats      *stats.Counter
	loadGroup  singleflight.Group
	ttl        time.Duration
	disableL1  bool
	disableL2  bool
	negEnabled bool
	// flushes counts FlushLocal calls. A load reads it before its source and
	// drops what it stored if it moved: that value may predate a change the
	// process never heard of.
	flushes atomic.Uint64
	// writes counts the writes and invalidations of any key. A value kept only after
	// the commit of the transaction that read it is dropped if it moved since: the
	// commit can come long after the read. See keepAfterCommit.
	writes atomic.Uint64
	// floors holds the barrier versions this process failed to write to L2, so
	// it does not serve an older L2 entry for them. See raiseFloor.
	floors floorSet[K]
}

//nolint:gocognit,nestif // option wiring, one condition per option
func NewTier[K comparable, V any](cfg TierConfig[K, V]) *Tier[K, V] {
	counter := cfg.OtterStats
	if counter == nil {
		counter = stats.NewCounter()
	}
	t := &Tier[K, V]{
		name:       cfg.Name,
		l2:         cfg.L2,
		cfg:        cfg,
		stats:      counter,
		ttl:        JitterTTL(cfg.TTL, cfg.TTLJitter),
		disableL1:  cfg.DisableL1,
		disableL2:  cfg.DisableL2,
		negEnabled: cfg.EnableNegative,
	}
	if !cfg.DisableL1 {
		opts := &otter.Options[K, cacheEntry[V]]{
			StatsRecorder: counter,
			OnDeletion: func(e otter.DeletionEvent[K, cacheEntry[V]]) {
				if cfg.OnDelete != nil {
					cfg.OnDelete(e.Key)
				}
			},
		}
		if cfg.OtterExecutor != nil {
			opts.Executor = cfg.OtterExecutor
		}
		if cfg.MaximumWeight > 0 && cfg.Weigher != nil {
			opts.MaximumWeight = cfg.MaximumWeight
			opts.Weigher = func(k K, e cacheEntry[V]) uint32 {
				return cfg.Weigher(k, e.Value)
			}
		} else {
			opts.MaximumSize = cfg.MaximumSize
			if opts.MaximumSize <= 0 {
				opts.MaximumSize = 10_000
			}
		}
		if ttl := cmp.Or(cfg.L1TTL, cfg.TTL); ttl > 0 {
			opts.ExpiryCalculator = otter.ExpiryWritingFunc(func(otter.Entry[K, cacheEntry[V]]) time.Duration {
				return jitterDown(ttl, cfg.TTLJitter)
			})
		}
		if cfg.RefreshAfter > 0 {
			opts.RefreshCalculator = otter.RefreshWritingFunc(func(otter.Entry[K, cacheEntry[V]]) time.Duration {
				return jitterDown(cfg.RefreshAfter, cfg.TTLJitter)
			})
		}
		t.l1 = otter.Must(opts)
	}
	return t
}

func (t *Tier[K, V]) Stop() {
	if t == nil || t.l1 == nil {
		return
	}
	t.l1.StopAllGoroutines()
}

func (t *Tier[K, V]) Close() {
	t.Stop()
}

func (t *Tier[K, V]) l1Available() bool {
	if t == nil {
		return false
	}
	if t.disableL1 {
		return false
	}
	return t.l1 != nil
}

// FlushLocal drops everything this process holds for the tier. The shared L2 is
// left alone: invalidations write to it directly.
func (t *Tier[K, V]) FlushLocal() {
	if !t.l1Available() {
		return
	}
	t.flushes.Add(1)
	t.l1.InvalidateAll()
}

// storeLoaded caches a value read from L2 or the source since the flush count
// was since.
func (t *Tier[K, V]) storeLoaded(key K, entry cacheEntry[V], since uint64) {
	if !t.l1Available() {
		return
	}
	t.l1.Set(key, entry)
	t.dropIfFlushed(key, since)
}

// keepAfterCommit caches what a load read on the open transaction of ctx, once that
// transaction has committed: until then the value may be a write of its own. writes is the
// write count from before the load.
func (t *Tier[K, V]) keepAfterCommit(ctx context.Context, key K, entry cacheEntry[V], since, writes uint64) {
	KeepLoaded(ctx, func(ctx context.Context) {
		if t.writes.Load() != writes {
			return
		}
		if !t.disableL2 && t.l2 != nil {
			ok, err := t.l2.CompareAndSet(ctx, key, entry, t.ttl)
			if err != nil {
				t.failOpen(ctx, "cas_fill", err)
			} else if !ok {
				t.rejectedCAS(ctx)
				return
			}
		}
		t.storeLoaded(key, entry, since)
		if t.l1Available() && t.writes.Load() != writes {
			t.l1.Invalidate(key)
		}
	})
}

func (t *Tier[K, V]) dropIfFlushed(key K, since uint64) {
	if t.flushes.Load() != since {
		t.l1.Invalidate(key)
	}
}

func (t *Tier[K, V]) Get(ctx context.Context, key K, loader LoadFunc[K, V]) (V, error) {
	if t == nil {
		var zero V
		return zero, errors.New("cache tier is nil")
	}
	if !t.l1Available() {
		if store.HoldsConnection(ctx) {
			return t.getInTx(ctx, key, loader)
		}
		entry, err := t.loadThroughL2(ctx, key, 0, loader)
		return t.valueFromEntry(entry, err)
	}
	// A refresh loads on another goroutine, so a caller with a transaction, which serves
	// one goroutine, must not start one either.
	if t.cfg.RefreshAfter <= 0 || store.HoldsConnection(ctx) {
		if entry, ok := t.l1.GetIfPresent(key); ok {
			return t.valueFromEntry(entry, nil)
		}
		// otter shares the load of a key, so this caller may not use it.
		if store.HoldsConnection(ctx) {
			return t.getInTx(ctx, key, loader)
		}
	}
	l1Loader := otter.LoaderFunc[K, cacheEntry[V]](func(
		loadCtx context.Context,
		loadKey K,
	) (cacheEntry[V], error) {
		return t.loadThroughL2(loadCtx, loadKey, 0, loader)
	})
	since := t.flushes.Load()
	entry, err := t.l1.Get(ctx, key, l1Loader)
	// The loader's result is stored by otter, after the loader has returned.
	t.dropIfFlushed(key, since)
	return t.valueFromEntry(entry, err)
}

// getInTx loads key for a caller with an open transaction, by the rules of LoadOnce.
func (t *Tier[K, V]) getInTx(ctx context.Context, key K, loader LoadFunc[K, V]) (V, error) {
	entry, err := LoadOnce(ctx, &t.loadGroup, t.flight(ctx, key, 0, false), func(ctx context.Context) (cacheEntry[V], error) {
		return t.loadThroughL2(ctx, key, 0, loader)
	})
	return t.valueFromEntry(entry, err)
}

// flight names a load of key that callers may share: none joins one from before a flush.
// A transaction does not use what it loaded itself either once the tier was written, since
// the write may be its own.
func (t *Tier[K, V]) flight(ctx context.Context, key K, minVersion int64, versioned bool) string {
	flight := tierSingleflightKey(t.name, key, minVersion, versioned) + "\x00" + strconv.FormatUint(t.flushes.Load(), 10)
	if store.HoldsConnection(ctx) {
		flight += "\x00" + strconv.FormatUint(t.writes.Load(), 10)
	}
	return flight
}

func (t *Tier[K, V]) GetConsistent(
	ctx context.Context,
	key K,
	minVersion int64,
	loader LoadFunc[K, V],
) (V, error) {
	if t == nil {
		var zero V
		return zero, errors.New("cache tier is nil")
	}
	if t.l1Available() {
		if entry, ok := t.l1.GetIfPresent(key); ok && entry.Version >= minVersion {
			return t.valueFromEntry(entry, nil)
		}
	}
	flight := t.flight(ctx, key, minVersion, false)
	entry, err := LoadOnce(ctx, &t.loadGroup, flight, func(ctx context.Context) (cacheEntry[V], error) {
		return t.loadThroughL2(ctx, key, minVersion, loader)
	})
	return t.valueFromEntry(entry, err)
}

func (t *Tier[K, V]) Set(ctx context.Context, key K, value V, version int64) error {
	t.writes.Add(1)
	entry := cacheEntry[V]{Version: version, Value: t.sanitize(value)}
	if t.negEnabled && t.isNegative(value) {
		entry.Negative = true
	}
	if t.l1Available() {
		t.l1.Set(key, entry)
	}
	if t.disableL2 || t.l2 == nil {
		return nil
	}
	if err := t.l2.Set(ctx, key, entry, t.ttl); err != nil {
		t.failOpen(ctx, "set", err)
		return nil
	}
	if t.cfg.OnL2Set != nil {
		t.cfg.OnL2Set()
	}
	return nil
}

func (t *Tier[K, V]) CompareAndSet(ctx context.Context, key K, value V, version int64) (bool, error) {
	t.writes.Add(1)
	entry := cacheEntry[V]{Version: version, Value: t.sanitize(value)}
	if t.negEnabled && t.isNegative(value) {
		entry.Negative = true
	}
	if t.disableL2 || t.l2 == nil {
		if t.l1Available() {
			t.l1.Set(key, entry)
		}
		return true, nil
	}
	ok, err := t.l2.CompareAndSet(ctx, key, entry, t.ttl)
	if err != nil {
		t.failOpen(ctx, "cas", err)
		return false, nil
	}
	if !ok {
		t.rejectedCAS(ctx)
		return false, nil
	}
	if t.l1Available() {
		t.l1.Set(key, entry)
	}
	if t.cfg.OnL2Set != nil {
		t.cfg.OnL2Set()
	}
	return true, nil
}

func (t *Tier[K, V]) Invalidate(ctx context.Context, key K) {
	if t == nil {
		return
	}
	t.writes.Add(1)
	if t.l1Available() {
		t.l1.Invalidate(key)
	}
	if !t.disableL2 && t.l2 != nil {
		if err := t.l2.Delete(ctx, key); err != nil {
			t.failOpen(ctx, "delete", err)
		}
	}
}

//nolint:cyclop,gocognit,gocyclo,nestif // the consistency decisions stay in one ordered path
func (t *Tier[K, V]) applyUpdate(ctx context.Context, key K, entry cacheEntry[V]) {
	if t == nil {
		return
	}
	if entry.Barrier {
		// A bus message cannot be refused: the tier keeps its floor and counts the failure.
		_ = t.applyBarrier(ctx, key, entry.Version)
		return
	}
	t.writes.Add(1)
	if t.l1Available() {
		if current, ok := t.l1.GetIfPresent(key); ok && current.Version > entry.Version {
			t.rejectedCAS(ctx)
			return
		}
	}
	if !t.disableL2 && t.l2 != nil {
		ok, err := t.l2.CompareAndSet(ctx, key, entry, t.ttl)
		if err != nil {
			t.failOpen(ctx, "bus_update_cas", err)
			return
		}
		if !ok {
			t.rejectedCAS(ctx)
			newer, getErr := t.l2.Get(ctx, key)
			if getErr != nil {
				t.failOpen(ctx, "bus_update_get", getErr)
				return
			}
			if newer.Version > entry.Version {
				entry = newer
			}
		}
	}
	if t.l1Available() {
		t.l1.Set(key, entry)
	}
}

func (t *Tier[K, V]) GetIfPresent(key K) (V, bool) {
	if !t.l1Available() {
		var zero V
		return zero, false
	}
	entry, ok := t.l1.GetIfPresent(key)
	if !ok || entry.Negative || entry.Barrier {
		var zero V
		return zero, ok
	}
	return t.clone(entry.Value), true
}

func (t *Tier[K, V]) Stats() stats.Stats {
	if t == nil || t.stats == nil {
		return stats.Stats{}
	}
	return t.stats.Snapshot()
}

//nolint:cyclop,gocognit,gocyclo,nestif // the consistency decisions stay in one ordered path
func (t *Tier[K, V]) loadThroughL2(
	ctx context.Context,
	key K,
	minVersion int64,
	loader LoadFunc[K, V],
) (cacheEntry[V], error) {
	since, writes := t.flushes.Load(), t.writes.Load()
	minVersion = max(minVersion, t.floors.get(key))
	cached, minVersion, hit := t.readL2(ctx, key, minVersion, since)
	if hit {
		return cached, nil
	}
	if loader == nil {
		return cacheEntry[V]{}, ErrCacheMiss
	}
	value, err := loader(ctx, key)
	if err != nil {
		return cacheEntry[V]{}, err
	}
	entry := cacheEntry[V]{Value: t.sanitize(value)}
	if t.negEnabled && t.isNegative(value) {
		entry.Negative = true
	}
	if store.HoldsConnection(ctx) {
		entry.Version = minVersion
		t.keepAfterCommit(ctx, key, entry, since, writes)
		return entry, nil
	}
	if !t.disableL2 && t.l2 != nil {
		entry.Version = minVersion
		if ok, err := t.l2.CompareAndSet(ctx, key, entry, t.ttl); err != nil {
			t.failOpen(ctx, "cas_fill", err)
		} else if !ok {
			t.rejectedCAS(ctx)
			newer, getErr := t.l2.Get(ctx, key)
			if getErr == nil {
				if newer.Barrier {
					return cacheEntry[V]{}, fmt.Errorf("%w: blocked by version barrier %d", ErrStaleVersion, newer.Version)
				}
				return newer, nil
			}
		}
	}
	return entry, nil
}

func (t *Tier[K, V]) valueFromEntry(entry cacheEntry[V], err error) (V, error) {
	if err != nil {
		var zero V
		return zero, err
	}
	if entry.Negative || entry.Barrier {
		var zero V
		return zero, nil
	}
	return t.clone(entry.Value), nil
}

// applyBarrier writes the barrier for key to L2 and reports whether L2 can
// still hold an entry older than it. A barrier that cannot be written is
// retried once, then replaced by deleting the entry; if that fails too the
// version is kept as a floor in this process and the error is returned so the
// caller does not report the change as complete.
func (t *Tier[K, V]) applyBarrier(ctx context.Context, key K, version int64) error {
	if t == nil {
		return nil
	}
	t.writes.Add(1)
	if version <= 0 {
		version = time.Now().UnixNano()
	}
	entry := cacheEntry[V]{Version: version, Barrier: true}
	if t.l1Available() {
		t.l1.Invalidate(key)
	}
	if t.disableL2 || t.l2 == nil {
		return nil
	}
	ok, err := t.l2.CompareAndSet(ctx, key, entry, t.ttl)
	if err != nil {
		t.failOpen(ctx, "barrier", err)
		ok, err = t.l2.CompareAndSet(ctx, key, entry, t.ttl)
	}
	if err != nil {
		if delErr := t.l2.Delete(ctx, key); delErr != nil {
			t.failOpen(ctx, "barrier_delete", delErr)
			t.floors.raise(key, version, t.ttl)
			return fmt.Errorf("cache %s: barrier for the key could not be written: %w", t.name, errors.Join(err, delErr))
		}
		// The entry is gone, but an older value could be put back by a slow
		// fill, so keep the floor for this process as well.
		t.floors.raise(key, version, t.ttl)
		return nil
	}
	if !ok {
		t.rejectedCAS(ctx)
	}
	return nil
}

func (t *Tier[K, V]) clone(v V) V {
	if t != nil && t.cfg.Clone != nil {
		return t.cfg.Clone(v)
	}
	return v
}

func (t *Tier[K, V]) sanitize(v V) V {
	if t != nil && t.cfg.Sanitize != nil {
		return t.cfg.Sanitize(v)
	}
	return v
}

func (t *Tier[K, V]) isNegative(v V) bool {
	if t != nil && t.cfg.IsNegative != nil {
		return t.cfg.IsNegative(v)
	}
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return true
	}
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return rv.IsZero()
	}
}

func (t *Tier[K, V]) failOpen(ctx context.Context, operation string, err error) {
	if err != nil {
		recordCacheFailOpen(ctx, t.name, operation)
	}
	if t != nil && t.cfg.OnFailOpen != nil && err != nil {
		t.cfg.OnFailOpen(operation, err)
	}
}

// readL2 looks key up in L2. A usable entry is kept locally and reported as a
// hit. Otherwise the returned version is the least a loaded value may carry,
// which a barrier raises.
func (t *Tier[K, V]) readL2(ctx context.Context, key K, minVersion int64, since uint64) (cacheEntry[V], int64, bool) {
	if t.disableL2 || t.l2 == nil {
		return cacheEntry[V]{}, minVersion, false
	}
	entry, err := t.l2.Get(ctx, key)
	switch {
	case err == nil && entry.Barrier:
		recordCacheOperation(ctx, t.name, "barrier")
		minVersion = max(minVersion, entry.Version)
	case err == nil && entry.Version >= minVersion:
		recordCacheOperation(ctx, t.name, "hit")
		t.storeLoaded(key, entry, since)
		if t.cfg.OnL2Hit != nil {
			t.cfg.OnL2Hit()
		}
		return entry, minVersion, true
	case err == nil:
		recordCacheOperation(ctx, t.name, "stale")
	case errors.Is(err, ErrCacheMiss):
		recordCacheOperation(ctx, t.name, "miss")
	default:
		t.failOpen(ctx, "get", err)
		return cacheEntry[V]{}, minVersion, false
	}
	if t.cfg.OnL2Miss != nil {
		t.cfg.OnL2Miss()
	}
	return cacheEntry[V]{}, minVersion, false
}

// rejectedCAS counts a write that lost to a newer entry.
func (t *Tier[K, V]) rejectedCAS(ctx context.Context) {
	recordCacheCASReject(ctx, t.name)
	if t.cfg.OnCASRejected != nil {
		t.cfg.OnCASRejected()
	}
}
