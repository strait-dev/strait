package usage

import (
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// streamOf names a stream of the project's only API key.
func streamOf(projectID, reservationID string) domain.WorkerConnectionRef {
	return domain.WorkerConnectionRef{ProjectID: projectID, APIKeyID: "key-" + projectID, ReservationID: reservationID}
}

func streamUnder(projectID, apiKeyID, reservationID string) domain.WorkerConnectionRef {
	return domain.WorkerConnectionRef{ProjectID: projectID, APIKeyID: apiKeyID, ReservationID: reservationID}
}

func requireOver(t *testing.T, err error, kind LimitKey, limit int64) {
	t.Helper()
	var over *OverLimitError
	require.ErrorAs(t, err, &over)
	gotKind, gotLimit := over.OverLimit()
	assert.Equal(t, string(kind), gotKind)
	assert.Equal(t, limit, gotLimit)
}

func TestConnectionLimiter(t *testing.T) {
	t.Parallel()
	const cfg = `{"projects":{"p1":{"workers":2},"unlimited":{"workers":"unlimited","workers_per_key":"unlimited"}}}`
	const lease = time.Minute

	backends := map[string]func(t *testing.T) redis.Cmdable{
		"memory": func(*testing.T) redis.Cmdable { return nil },
		"redis": func(t *testing.T) redis.Cmdable {
			t.Helper()
			mr := miniredis.RunT(t)
			// The limiter sets key expiry from the test clock, so Redis must
			// read the same clock or the keys expire once real time passes it.
			mr.SetTime(fixedNow)
			client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			return client
		},
	}

	for name, backend := range backends {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			newLimiter := func(t *testing.T, limits string, mode Mode) (*ConnectionLimiter, *clock) {
				t.Helper()
				h := newHarness(t, limits, mode)
				return NewConnectionLimiter(NewGatewayLimits(h.svc, &settingsStore{}), backend(t)), h.clock
			}

			t.Run("WRK-041 below the limit connects, at it is refused, and an unlimited project is never blocked", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, cfg, ModeEnforce)
				_, err := l.ReserveConnection(ctx, streamOf("p1", "a"), lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, streamOf("p1", "b"), lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, streamOf("p1", "c"), lease)
				var over *OverLimitError
				require.ErrorAs(t, err, &over)
				assert.Equal(t, "workers", over.Kind)
				assert.EqualValues(t, 2, over.Limit)

				for i := range 1500 {
					_, err := l.ReserveConnection(ctx, streamOf("unlimited", strconv.Itoa(i)), lease)
					require.NoError(t, err)
				}
			})

			t.Run("WRK-042 two workers racing for the last slot let exactly one in", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, cfg, ModeEnforce)
				_, err := l.ReserveConnection(ctx, streamOf("p1", "first"), lease)
				require.NoError(t, err)
				results := make(chan error, 8)
				for i := range 8 {
					go func() {
						_, err := l.ReserveConnection(ctx, streamOf("p1", "racer-"+string(rune('a'+i))), lease)
						results <- err
					}()
				}
				granted := 0
				for range 8 {
					if <-results == nil {
						granted++
					}
				}
				assert.Equal(t, 1, granted)
			})

			t.Run("WRK-043 releasing frees the slot and a reconnect storm leaks nothing", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, cfg, ModeEnforce)
				for round := range 20 {
					id := "conn-" + string(rune('a'+round%2))
					connection, err := l.ReserveConnection(ctx, streamOf("p1", id), lease)
					require.NoError(t, err, "round %d", round)
					connection.Release()
				}
				_, err := l.ReserveConnection(ctx, streamOf("p1", "x"), lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, streamOf("p1", "y"), lease)
				require.NoError(t, err, "no reservation leaked")
			})

			t.Run("WRK-044 each project counts only its own connections", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, `{"default":{"workers":1}}`, ModeEnforce)
				_, err := l.ReserveConnection(ctx, streamOf("p1", "a"), lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, streamOf("p2", "a"), lease)
				require.NoError(t, err, "the same reservation id in another project is its own slot")
				_, err = l.ReserveConnection(ctx, streamOf("p1", "b"), lease)
				require.Error(t, err)
			})

			t.Run("WRK-041 a lease that runs out frees its slot and renewing keeps it", func(t *testing.T) {
				t.Parallel()
				l, clk := newLimiter(t, `{"default":{"workers":1}}`, ModeEnforce)
				_, err := l.ReserveConnection(ctx, streamOf("p1", "a"), lease)
				require.NoError(t, err)
				clk.t = clk.t.Add(30 * time.Second)
				require.Equal(t, []error{nil}, l.RenewConnections(ctx, []domain.WorkerConnectionRef{streamOf("p1", "a")}, lease))
				clk.t = clk.t.Add(45 * time.Second) // past the first lease, inside the renewed one
				_, err = l.ReserveConnection(ctx, streamOf("p1", "b"), lease)
				require.Error(t, err)
				clk.t = clk.t.Add(2 * lease)
				_, err = l.ReserveConnection(ctx, streamOf("p1", "b"), lease)
				require.NoError(t, err)
			})

			t.Run("WRK-047 a batch renewal answers for each reservation on its own", func(t *testing.T) {
				t.Parallel()
				l, clk := newLimiter(t, `{"default":{"workers":1}}`, ModeEnforce)
				_, err := l.ReserveConnection(ctx, streamOf("p1", "a"), lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, streamOf("p2", "b"), lease)
				require.NoError(t, err)
				clk.t = clk.t.Add(2 * lease) // both ran out
				_, err = l.ReserveConnection(ctx, streamOf("p1", "newcomer"), lease)
				require.NoError(t, err)

				errs := l.RenewConnections(ctx, []domain.WorkerConnectionRef{
					streamOf("p1", "a"),
					streamOf("p2", "b"),
				}, lease)

				require.Len(t, errs, 2)
				var over *OverLimitError
				require.ErrorAs(t, errs[0], &over, "the slot of p1 was taken by another connection")
				require.NoError(t, errs[1])
			})

			t.Run("WRK-037 SEC-077 the built-in limits are 1000 streams for a project and 100 for a key, in every mode", func(t *testing.T) {
				t.Parallel()
				for _, mode := range []Mode{ModeEnforce, ModeWarn, ModeDisabled} {
					l, _ := newLimiter(t, "", mode)
					for i := range 1000 {
						_, err := l.ReserveConnection(ctx, streamUnder("p1", strconv.Itoa(i/100), strconv.Itoa(i)), lease)
						require.NoError(t, err, "%s stream %d", mode, i)
						if i == 99 {
							_, err = l.ReserveConnection(ctx, streamUnder("p1", "0", "one over"), lease)
							requireOver(t, err, LimitWorkersPerKey, 100)
						}
					}
					_, err := l.ReserveConnection(ctx, streamUnder("p1", "new key", "one over"), lease)
					requireOver(t, err, LimitWorkers, 1000)
					_, err = l.ReserveConnection(ctx, streamUnder("p2", "0", "other"), lease)
					require.NoError(t, err, "another project has its own count")
				}
			})

			t.Run("WRK-038 SEC-077 a full API key is refused alone and takes no place of the project", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, `{"default":{"workers":2,"workers_per_key":1}}`, ModeEnforce)
				_, err := l.ReserveConnection(ctx, streamUnder("p1", "noisy", "a"), lease)
				require.NoError(t, err)
				for i := range 5 {
					_, err = l.ReserveConnection(ctx, streamUnder("p1", "noisy", strconv.Itoa(i)), lease)
					requireOver(t, err, LimitWorkersPerKey, 1)
				}
				_, err = l.ReserveConnection(ctx, streamUnder("p1", "quiet", "b"), lease)
				require.NoError(t, err, "the refused streams left nothing behind")
				_, err = l.ReserveConnection(ctx, streamUnder("p1", "third", "c"), lease)
				requireOver(t, err, LimitWorkers, 2)
			})

			t.Run("WRK-039 a full project leaves nothing behind for the key and a stream without a key counts for the project", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, `{"default":{"workers":1,"workers_per_key":1}}`, ModeEnforce)
				first, err := l.ReserveConnection(ctx, streamUnder("p1", "", "a"), lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, streamUnder("p1", "key", "b"), lease)
				requireOver(t, err, LimitWorkers, 1)
				first.Release()
				first.Release()
				_, err = l.ReserveConnection(ctx, streamUnder("p1", "key", "c"), lease)
				require.NoError(t, err)
			})

			t.Run("WRK-047 a renewal of more streams than one script takes renews every one", func(t *testing.T) {
				t.Parallel()
				const streams = 2*slotsPerScript + 1
				l, clk := newLimiter(t, `{"default":{"workers":1001,"workers_per_key":1001}}`, ModeEnforce)
				refs := make([]domain.WorkerConnectionRef, streams)
				for i := range refs {
					refs[i] = streamOf("p1", strconv.Itoa(i))
					_, err := l.ReserveConnection(ctx, refs[i], lease)
					require.NoError(t, err)
				}
				clk.t = clk.t.Add(lease / 2)
				require.Equal(t, make([]error, streams), l.RenewConnections(ctx, refs, lease))
				clk.t = clk.t.Add(lease / 2)
				_, err := l.ReserveConnection(ctx, streamOf("p1", "one over"), lease)
				requireOver(t, err, LimitWorkers, streams)
			})

			t.Run("WRK-041 warn mode lets an over-limit worker in and disabled mode skips the limit", func(t *testing.T) {
				t.Parallel()
				warn, _ := newLimiter(t, `{"default":{"workers":1}}`, ModeWarn)
				_, err := warn.ReserveConnection(ctx, streamOf("p1", "a"), lease)
				require.NoError(t, err)
				_, err = warn.ReserveConnection(ctx, streamOf("p1", "b"), lease)
				require.NoError(t, err)
				off, _ := newLimiter(t, `{"default":{"workers":1}}`, ModeDisabled)
				for _, id := range []string{"a", "b", "c"} {
					_, err = off.ReserveConnection(ctx, streamOf("p1", id), lease)
					require.NoError(t, err)
				}
			})
		})
	}

	t.Run("USE-035 a Redis outage fails the connection closed in enforce mode", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		h := newHarness(t, cfg, ModeEnforce)
		l := NewConnectionLimiter(NewGatewayLimits(h.svc, &settingsStore{}), client)
		mr.Close()
		_, err := l.ReserveConnection(t.Context(), streamOf("p1", "a"), lease)
		require.ErrorIs(t, err, ErrServiceDegraded)

		warn := newHarness(t, cfg, ModeWarn)
		_, err = NewConnectionLimiter(NewGatewayLimits(warn.svc, &settingsStore{}), client).ReserveConnection(t.Context(), streamOf("p1", "a"), lease)
		require.NoError(t, err, "a warn-only limit fails open")
	})

	t.Run("WRK-165 a Redis outage closes no stream, with or without a limit of the project", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		mr.SetTime(fixedNow)
		client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		h := newHarness(t, `{"projects":{"limited":{"workers":5}}}`, ModeEnforce)
		l := NewConnectionLimiter(NewGatewayLimits(h.svc, &settingsStore{}), client)
		refs := []domain.WorkerConnectionRef{streamOf("p1", "a"), streamOf("limited", "a")}
		for _, ref := range refs {
			_, err := l.ReserveConnection(t.Context(), ref, lease)
			require.NoError(t, err)
		}
		mr.SetError("LOADING")

		assert.Equal(t, []error{nil, nil}, l.RenewConnections(t.Context(), refs, lease))
		_, err := l.ReserveConnection(t.Context(), streamOf("p1", "b"), lease)
		require.ErrorIs(t, err, ErrServiceDegraded, "a new stream that cannot be counted is not admitted")
	})

	t.Run("WRK-041 warn mode reports both limits a stream went past", func(t *testing.T) {
		t.Parallel()
		var breaches []string
		h := newHarness(t, `{"default":{"workers":1,"workers_per_key":1}}`, ModeWarn, func(o *Options) {
			o.OnBreach = func(e *OverLimitError) { breaches = append(breaches, e.Kind) }
		})
		l := NewConnectionLimiter(NewGatewayLimits(h.svc, &settingsStore{}), nil)
		for _, id := range []string{"a", "b"} {
			_, err := l.ReserveConnection(t.Context(), streamOf("p1", id), lease)
			require.NoError(t, err)
		}
		l.RenewConnections(t.Context(), []domain.WorkerConnectionRef{streamOf("p1", "a"), streamOf("p1", "b")}, lease)
		assert.Equal(t, []string{"workers", "workers_per_key"}, breaches, "a renewal does not repeat them")
	})
}
