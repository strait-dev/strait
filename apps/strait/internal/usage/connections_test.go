package usage

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestConnectionLimiter(t *testing.T) {
	t.Parallel()
	const cfg = `{"projects":{"p1":{"workers":2}}}`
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
				return NewConnectionLimiter(h.svc, backend(t)), h.clock
			}

			t.Run("WRK-041 below the limit connects, at it is refused, and no limit never blocks", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, cfg, ModeEnforce)
				_, err := l.ReserveConnection(ctx, "p1", "a", lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, "p1", "b", lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, "p1", "c", lease)
				var over *OverLimitError
				require.ErrorAs(t, err, &over)
				assert.Equal(t, "workers", over.Kind)
				assert.EqualValues(t, 2, over.Limit)

				for i := range 50 {
					_, err := l.ReserveConnection(ctx, "unlimited", string(rune('a'+i%26))+string(rune('0'+i/26)), lease)
					require.NoError(t, err)
				}
			})

			t.Run("WRK-042 two workers racing for the last slot let exactly one in", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, cfg, ModeEnforce)
				_, err := l.ReserveConnection(ctx, "p1", "first", lease)
				require.NoError(t, err)
				results := make(chan error, 8)
				for i := range 8 {
					go func() {
						_, err := l.ReserveConnection(ctx, "p1", "racer-"+string(rune('a'+i)), lease)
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
					release, err := l.ReserveConnection(ctx, "p1", id, lease)
					require.NoError(t, err, "round %d", round)
					release()
				}
				_, err := l.ReserveConnection(ctx, "p1", "x", lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, "p1", "y", lease)
				require.NoError(t, err, "no reservation leaked")
			})

			t.Run("WRK-044 each project counts only its own connections", func(t *testing.T) {
				t.Parallel()
				l, _ := newLimiter(t, `{"default":{"workers":1}}`, ModeEnforce)
				_, err := l.ReserveConnection(ctx, "p1", "a", lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, "p2", "a", lease)
				require.NoError(t, err, "the same reservation id in another project is its own slot")
				_, err = l.ReserveConnection(ctx, "p1", "b", lease)
				require.Error(t, err)
			})

			t.Run("WRK-041 a lease that runs out frees its slot and renewing keeps it", func(t *testing.T) {
				t.Parallel()
				l, clk := newLimiter(t, `{"default":{"workers":1}}`, ModeEnforce)
				_, err := l.ReserveConnection(ctx, "p1", "a", lease)
				require.NoError(t, err)
				clk.t = clk.t.Add(30 * time.Second)
				require.Equal(t, []error{nil}, l.RenewConnections(ctx, []domain.WorkerConnectionRef{{ProjectID: "p1", ReservationID: "a"}}, lease))
				clk.t = clk.t.Add(45 * time.Second) // past the first lease, inside the renewed one
				_, err = l.ReserveConnection(ctx, "p1", "b", lease)
				require.Error(t, err)
				clk.t = clk.t.Add(2 * lease)
				_, err = l.ReserveConnection(ctx, "p1", "b", lease)
				require.NoError(t, err)
			})

			t.Run("WRK-047 a batch renewal answers for each reservation on its own", func(t *testing.T) {
				t.Parallel()
				l, clk := newLimiter(t, `{"default":{"workers":1}}`, ModeEnforce)
				_, err := l.ReserveConnection(ctx, "p1", "a", lease)
				require.NoError(t, err)
				_, err = l.ReserveConnection(ctx, "p2", "b", lease)
				require.NoError(t, err)
				clk.t = clk.t.Add(2 * lease) // both ran out
				_, err = l.ReserveConnection(ctx, "p1", "newcomer", lease)
				require.NoError(t, err)

				errs := l.RenewConnections(ctx, []domain.WorkerConnectionRef{
					{ProjectID: "p1", ReservationID: "a"},
					{ProjectID: "p2", ReservationID: "b"},
				}, lease)

				require.Len(t, errs, 2)
				var over *OverLimitError
				require.ErrorAs(t, errs[0], &over, "the slot of p1 was taken by another connection")
				require.NoError(t, errs[1])
			})

			t.Run("WRK-041 warn mode lets an over-limit worker in and disabled mode skips the limit", func(t *testing.T) {
				t.Parallel()
				warn, _ := newLimiter(t, `{"default":{"workers":1}}`, ModeWarn)
				_, err := warn.ReserveConnection(ctx, "p1", "a", lease)
				require.NoError(t, err)
				_, err = warn.ReserveConnection(ctx, "p1", "b", lease)
				require.NoError(t, err)
				off, _ := newLimiter(t, `{"default":{"workers":1}}`, ModeDisabled)
				for _, id := range []string{"a", "b", "c"} {
					_, err = off.ReserveConnection(ctx, "p1", id, lease)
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
		l := NewConnectionLimiter(h.svc, client)
		mr.Close()
		_, err := l.ReserveConnection(t.Context(), "p1", "a", lease)
		require.ErrorIs(t, err, ErrServiceDegraded)
		errs := l.RenewConnections(t.Context(), []domain.WorkerConnectionRef{{ProjectID: "p1", ReservationID: "a"}}, lease)
		require.ErrorIs(t, errs[0], ErrServiceDegraded)

		warn := newHarness(t, cfg, ModeWarn)
		_, err = NewConnectionLimiter(warn.svc, client).ReserveConnection(t.Context(), "p1", "a", lease)
		require.NoError(t, err, "a warn-only limit fails open")
	})
}
