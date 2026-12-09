//go:build integration

package store_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/samber/lo"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// claimFixture writes due deliveries for one project, each a second newer than
// the one before.
type claimFixture struct {
	t    *testing.T
	q    *store.Queries
	jobs *domain.Job
	run  *domain.JobRun
	age  time.Duration
}

func newClaimFixture(t *testing.T) *claimFixture {
	t.Helper()
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	projectID := testutil.ID("project-claim-" + newID())
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{
		ProjectID:  new(projectID),
		WebhookURL: new("https://example.com/hook"),
	})
	return &claimFixture{t: t, q: q, jobs: job, run: testutil.MustCreateRun(t, ctx, q, job, nil), age: time.Hour}
}

func (f *claimFixture) due(url string, n int) []string {
	f.t.Helper()
	ids := make([]string, n)
	for i := range n {
		f.age -= time.Second
		at := time.Now().UTC().Add(-f.age)
		d := &domain.WebhookDelivery{
			RunID: f.run.ID, JobID: f.jobs.ID, WebhookURL: url,
			Status: domain.WebhookStatusPending, MaxAttempts: 5, NextRetryAt: &at,
		}
		require.NoError(f.t, f.q.CreateWebhookDelivery(context.Background(), d))
		ids[i] = d.ID
	}
	return ids
}

func (f *claimFixture) claim(claim domain.WebhookClaim) []domain.WebhookDelivery {
	f.t.Helper()
	got, err := f.q.ClaimDueWebhookDeliveries(context.Background(), claim)
	require.NoError(f.t, err)
	return got
}

func fromWalk(deliveries []domain.WebhookDelivery) []bool {
	return lo.Map(deliveries, func(d domain.WebhookDelivery, _ int) bool { return d.FromHostWalk })
}

// anyStart spreads a draw over the whole range of a host's hash, negative half
// included.
func anyStart(draw uint64) int64 { return int64(draw) }

func claimedIDs(deliveries []domain.WebhookDelivery) []string {
	return lo.Map(deliveries, func(d domain.WebhookDelivery, _ int) string { return d.ID })
}

func TestClaimDueWebhookDeliveries_HostBulkhead(t *testing.T) {
	t.Run("EVT-131 the oldest backlog takes only its host's share", func(t *testing.T) {
		f := newClaimFixture(t)
		slow := f.due("https://slow.example.com/hook", 20)
		fastA := f.due("https://a.example.com/hook", 2)
		fastB := f.due("https://b.example.com/hook", 2)

		got := f.claim(domain.WebhookClaim{Limit: 10, PerHost: 3})

		assert.Equal(t, slices.Concat(slow[:3], fastA, fastB), claimedIDs(got), "oldest first within each share")
		hosts := lo.CountValuesBy(got, func(d domain.WebhookDelivery) string { return d.EndpointHost })
		assert.Equal(t, map[string]int{"slow.example.com": 3, "a.example.com": 2, "b.example.com": 2}, hosts)
	})

	t.Run("EVT-131 what the node already holds counts against the host", func(t *testing.T) {
		f := newClaimFixture(t)
		f.due("https://slow.example.com/hook", 5)
		fast := f.due("https://a.example.com/hook", 1)

		got := f.claim(domain.WebhookClaim{Limit: 10, PerHost: 3, InFlight: map[string]int{"slow.example.com": 3}})

		assert.Equal(t, fast, claimedIDs(got))
	})

	t.Run("EVT-131 the claim stops at its limit with the oldest rows", func(t *testing.T) {
		f := newClaimFixture(t)
		first := f.due("https://a.example.com/hook", 2)
		second := f.due("https://b.example.com/hook", 2)
		f.due("https://c.example.com/hook", 2)

		got := f.claim(domain.WebhookClaim{Limit: 3, PerHost: 5})

		assert.Equal(t, slices.Concat(first, second[:1]), claimedIDs(got))
	})

	t.Run("EVT-127 one host is one share whatever the URL spells", func(t *testing.T) {
		f := newClaimFixture(t)
		f.due("https://Example.com/a", 1)
		f.due("https://user:pw@example.com/b?x=1", 1)
		f.due("http://example.com#c", 1)
		other := f.due("https://example.com:8443/d", 1)
		broken := f.due("not a url", 1)

		got := f.claim(domain.WebhookClaim{Limit: 10, PerHost: 1})

		require.Len(t, got, 3)
		hosts := lo.Map(got, func(d domain.WebhookDelivery, _ int) string { return d.EndpointHost })
		assert.ElementsMatch(t, []string{"example.com", "example.com:8443", ""}, hosts)
		assert.Contains(t, claimedIDs(got), other[0])
		assert.Contains(t, claimedIDs(got), broken[0], "an unparsable URL is still claimed, to fail and die")
	})

	t.Run("EVT-131 reserved slots go one each to hosts that hold nothing", func(t *testing.T) {
		f := newClaimFixture(t)
		slow := f.due("https://slow.example.com/hook", 20)
		fastA := f.due("https://a.example.com/hook", 2)
		fastB := f.due("https://b.example.com/hook", 2)

		got := f.claim(domain.WebhookClaim{Limit: 10, Reserved: 4, PerHost: 8})

		assert.Equal(t, slices.Concat(slow[:6], fastA[:1], fastB[:1]), claimedIDs(got))
		assert.NotContains(t, fromWalk(got), true, "the oldest rows filled it")
	})

	t.Run("EVT-131 a host that already holds one gets none of the reserve", func(t *testing.T) {
		f := newClaimFixture(t)
		f.due("https://slow.example.com/hook", 5)
		fast := f.due("https://a.example.com/hook", 3)

		got := f.claim(domain.WebhookClaim{
			Limit: 3, Reserved: 3, PerHost: 5, InFlight: map[string]int{"slow.example.com": 1},
		})

		assert.Equal(t, fast[:1], claimedIDs(got))
	})

	t.Run("EVT-135 a backlog longer than the window does not hide another host", func(t *testing.T) {
		f := newClaimFixture(t)
		f.due("https://slow.example.com/hook", 300)
		fast := f.due("https://a.example.com/hook", 2)

		got := f.claim(domain.WebhookClaim{
			Limit: 10, PerHost: 3, InFlight: map[string]int{"slow.example.com": 3}, Start: anyStart(rand.Uint64()),
		})

		assert.Equal(t, fast, claimedIDs(got))
		assert.Equal(t, []bool{true, true}, fromWalk(got), "only the walk reaches past the window")
	})

	t.Run("EVT-135 walks from changing starts reach every host", func(t *testing.T) {
		// More hosts than one walk visits, behind a backlog that fills the window.
		const hosts = 300
		f := newClaimFixture(t)
		f.due("https://slow.example.com/hook", 300)
		_, err := testDB.Pool.Exec(context.Background(), `
			INSERT INTO webhook_deliveries (project_id, webhook_url, status, next_retry_at)
			SELECT $1, 'https://h' || g || '.example.com/hook', 'pending', NOW() - interval '1 second'
			FROM generate_series(1, $2::int) g`, f.jobs.ProjectID, hosts)
		require.NoError(t, err)

		reached := map[string]bool{}
		// A fixed sequence of starts, spread over the whole range.
		draw := rand.New(rand.NewPCG(1, 2))
		for range 100 {
			for _, d := range f.claim(domain.WebhookClaim{
				Limit: 50, PerHost: 1, InFlight: map[string]int{"slow.example.com": 1}, Start: anyStart(draw.Uint64()),
			}) {
				reached[d.EndpointHost] = true
			}
			if len(reached) == hosts {
				break
			}
		}

		assert.Len(t, reached, hosts)
	})

	t.Run("EVT-132 a retry not yet due is left alone", func(t *testing.T) {
		f := newClaimFixture(t)
		later := f.due("https://a.example.com/hook", 1)
		_, err := testDB.Pool.Exec(context.Background(),
			`UPDATE webhook_deliveries SET next_retry_at = NOW() + INTERVAL '1 hour' WHERE id = $1`, later[0])
		require.NoError(t, err)

		assert.Empty(t, f.claim(domain.WebhookClaim{Limit: 10, PerHost: 5}))
	})

	t.Run("EVT-132 two nodes claiming at once never share a delivery", func(t *testing.T) {
		f := newClaimFixture(t)
		all := make([]string, 0, 5*20)
		for i := range 5 {
			all = append(all, f.due(fmt.Sprintf("https://h%d.example.com/hook", i), 20)...)
		}

		var wg conc.WaitGroup
		results := make([][]string, 4)
		for node := range results {
			wg.Go(func() {
				for {
					got, err := f.q.ClaimDueWebhookDeliveries(context.Background(), domain.WebhookClaim{Limit: 7, PerHost: 3})
					if err != nil {
						t.Errorf("claim failed: %v", err)
						return
					}
					if len(got) == 0 {
						return
					}
					results[node] = append(results[node], claimedIDs(got)...)
				}
			})
		}
		wg.Wait()

		taken := slices.Concat(results...)
		assert.Len(t, lo.Uniq(taken), len(taken), "a delivery was claimed twice")
		// A claim that met only locked rows may come back empty early; the
		// worker's next poll takes the rest.
		for {
			got := f.claim(domain.WebhookClaim{Limit: 50, PerHost: 50})
			if len(got) == 0 {
				break
			}
			taken = append(taken, claimedIDs(got)...)
		}
		assert.ElementsMatch(t, all, taken)
	})
}

func TestUpdateClaimedWebhookDeliveries_Batch(t *testing.T) {
	t.Run("EVT-131 one statement writes each outcome and skips a lost claim", func(t *testing.T) {
		f := newClaimFixture(t)
		ids := f.due("https://a.example.com/hook", 3)
		claimed := f.claim(domain.WebhookClaim{Limit: 3, PerHost: 3})
		require.Len(t, claimed, 3)

		now := time.Now().UTC().Truncate(time.Microsecond)
		ok, retry := 200, 503
		claimed[0].Status, claimed[0].Attempts, claimed[0].LastStatusCode, claimed[0].DeliveredAt = domain.WebhookStatusDelivered, 1, &ok, &now
		next := now.Add(time.Minute)
		claimed[1].Attempts, claimed[1].LastStatusCode, claimed[1].LastError, claimed[1].NextRetryAt = 1, &retry, "server error: status 503", &next
		claimed[2].Status, claimed[2].ClaimToken = domain.WebhookStatusDead, "stale"

		written, err := f.q.UpdateClaimedWebhookDeliveries(context.Background(),
			[]*domain.WebhookDelivery{&claimed[0], &claimed[1], &claimed[2]})
		require.NoError(t, err)
		assert.ElementsMatch(t, ids[:2], written)

		read := func(id string) *domain.WebhookDelivery {
			d, err := f.q.GetWebhookDeliveryScoped(context.Background(), scopedProject(f.jobs.ProjectID), id)
			require.NoError(t, err)
			return d
		}
		delivered := read(ids[0])
		assert.Equal(t, domain.WebhookStatusDelivered, delivered.Status)
		assert.Equal(t, 1, delivered.Attempts)
		assert.Equal(t, &ok, delivered.LastStatusCode)
		require.NotNil(t, delivered.DeliveredAt)
		assert.True(t, now.Equal(*delivered.DeliveredAt))
		assert.Empty(t, delivered.LastError)

		retried := read(ids[1])
		assert.Equal(t, domain.WebhookStatusPending, retried.Status)
		assert.Equal(t, "server error: status 503", retried.LastError)
		require.NotNil(t, retried.NextRetryAt)
		assert.True(t, next.Equal(*retried.NextRetryAt))

		assert.Equal(t, domain.WebhookStatusPending, read(ids[2]).Status, "a stale claim writes nothing")
	})
}

// The claim reads the head of each host, not the whole backlog once per host,
// while the statistics still say that nothing is pending.
func TestClaimDueWebhookDeliveries_ReadsHeadsWithStaleStatistics(t *testing.T) {
	const hosts, pending = 100, 2000
	ctx := context.Background()
	f := newClaimFixture(t)
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	insert := func(status string, n int) {
		t.Helper()
		exec(`INSERT INTO webhook_deliveries (project_id, webhook_url, status, next_retry_at)
			SELECT $1, 'https://h' || (g % $2::int) || '.example.com/hook', $3::text,
			       CASE WHEN $3::text = 'pending' THEN NOW() - interval '1 second' END
			FROM generate_series(1, $4::int) g`, f.jobs.ProjectID, hosts, status, n)
	}
	exec(`ALTER TABLE webhook_deliveries SET (autovacuum_enabled = false)`)
	t.Cleanup(func() { exec(`ALTER TABLE webhook_deliveries RESET (autovacuum_enabled)`) })
	insert(domain.WebhookStatusDelivered, 5000)
	exec(`ANALYZE webhook_deliveries`)
	insert(domain.WebhookStatusPending, pending)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	rowsRead := func() (n int) {
		t.Helper()
		require.NoError(t, tx.QueryRow(ctx, `SELECT seq_tup_read + COALESCE(idx_tup_fetch, 0)
			FROM pg_stat_xact_user_tables WHERE relname = 'webhook_deliveries'`).Scan(&n))
		return n
	}

	before := rowsRead()
	got, err := store.New(tx).ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 50, PerHost: 10})
	require.NoError(t, err)

	assert.Len(t, got, 50, "EVT-135")
	assert.Less(t, rowsRead()-before, 10*pending, "EVT-135 rows read by one claim")
}

// What one claim reads does not grow with the number of hosts that have pending
// rows, whether they are due or wait for a retry.
func TestClaimDueWebhookDeliveries_ReadsABoundedNumberOfHosts(t *testing.T) {
	const hosts = 2000
	ctx := context.Background()
	// 4 * 50 rows of the window, and a walk of 100 hosts with up to 10 rows each.
	const bound = 1500

	for name, seed := range map[string]struct {
		delay   string
		claimed int
	}{
		"EVT-135 every host has a due row":           {delay: "-1 second", claimed: 50},
		"EVT-135 every host waits for a later retry": {delay: "1 hour", claimed: 0},
	} {
		t.Run(name, func(t *testing.T) {
			f := newClaimFixture(t)
			_, err := testDB.Pool.Exec(ctx, `
				INSERT INTO webhook_deliveries (project_id, webhook_url, status, next_retry_at)
				SELECT $1, 'https://h' || (g % $2::int) || '.example.com/hook', 'pending', NOW() + $3::interval
				FROM generate_series(1, $2::int * 5) g`, f.jobs.ProjectID, hosts, seed.delay)
			require.NoError(t, err)

			tx, err := testDB.Pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			read := func() (n int) {
				t.Helper()
				// Rows from the heap and entries from the indexes: a walk over the
				// hosts reads the indexes even when it fetches nothing.
				require.NoError(t, tx.QueryRow(ctx, `
					SELECT sum(pg_stat_get_xact_tuples_returned(rel))
					FROM (
						SELECT 'webhook_deliveries'::regclass::oid AS rel
						UNION ALL
						SELECT indexrelid FROM pg_index WHERE indrelid = 'webhook_deliveries'::regclass
					) relations`).Scan(&n))
				return n
			}

			before := read()
			got, err := store.New(tx).ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 50, PerHost: 10})
			require.NoError(t, err)

			assert.Len(t, got, seed.claimed)
			assert.Less(t, read()-before, bound, "rows and index entries read by one claim")
		})
	}
}
