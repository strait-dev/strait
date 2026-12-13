//go:build integration

package workers

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/netfault"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// behindFault moves the server side of the routing behind a proxy that can cut the database off. The
// returned queries still reach it.
func (r *routing) behindFault() (proxy *netfault.Proxy, direct *store.Queries) {
	r.t.Helper()
	cfg := r.env.DB.Pool.Config()
	proxy, err := netfault.New(net.JoinHostPort(cfg.ConnConfig.Host, strconv.Itoa(int(cfg.ConnConfig.Port))))
	require.NoError(r.t, err)
	r.t.Cleanup(proxy.Close)
	host, port, err := net.SplitHostPort(proxy.Addr())
	require.NoError(r.t, err)
	proxyPort, err := strconv.ParseUint(port, 10, 16)
	require.NoError(r.t, err)
	cfg.ConnConfig.Host, cfg.ConnConfig.Port, cfg.ConnConfig.Fallbacks = host, uint16(proxyPort), nil
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(r.t, err)
	r.t.Cleanup(pool.Close)
	direct, r.q = r.q, store.New(pool)
	key, err := store.DeriveAuditSigningKey("worker-audit-outage")
	require.NoError(r.t, err)
	direct.SetAuditSigningKey(key)
	r.q.SetAuditSigningKey(key)
	return proxy, direct
}

func (r *routing) auditTrail() []string {
	r.t.Helper()
	rows, err := r.env.DB.Pool.Query(context.Background(),
		`SELECT action || ' ' || subject_id FROM record_entries WHERE project_id = $1 ORDER BY seq`, r.projectID)
	require.NoError(r.t, err)
	defer rows.Close()
	trail := []string{}
	for rows.Next() {
		var entry string
		require.NoError(r.t, rows.Scan(&entry))
		trail = append(trail, entry)
	}
	require.NoError(r.t, rows.Err())
	return trail
}

// Streams end and begin while PostgreSQL does not take connections. No entry of theirs is lost, and a
// stream that was refused leaves none.
//
//nolint:paralleltest // shares the package's test database.
func TestWorkerAuditOutlivesADatabaseOutage_WRK256(t *testing.T) {
	const connected, disconnected = domain.AuditActionWorkerConnected + " ", domain.AuditActionWorkerDisconnected + " "
	for _, tt := range []struct {
		name, gateway string
	}{
		{name: "in a gateway", gateway: "gw-audit"},
		{name: "in a process that dispatches itself"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reader := setupWorkerPlaneMetricsReader(t)
			r := newDeliveryRouting(t)
			proxy, direct := r.behindFault()
			key, err := direct.GetAPIKeyByHash(context.Background(), hashGRPCAPIKey(deliveryRawKey))
			require.NoError(t, err)
			server := r.newServer(tt.gateway, func(s *Server) {
				s.apiKeyResolver = apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) { return key, nil })
			})
			g := r.serveWorkers(tt.gateway, server)
			leaver, stayer := g.connect("leaver", workerOptions{slots: 1}), g.connect("stayer", workerOptions{slots: 1})
			_ = stayer
			require.Equal(t, []string{connected + "leaver", connected + "stayer"}, r.auditTrail())

			proxy.Refuse()
			leaver.leave()
			require.Eventually(t, func() bool { return openStreams(server) == 1 }, 10*time.Second, 5*time.Millisecond,
				"the cleanup of a stream waits for the database")
			want := []string{connected + "leaver", connected + "stayer", disconnected + "leaver"}
			if tt.gateway == "" {
				// This process goes on without the row of its worker, so the stream is connected.
				g.connect("newcomer", workerOptions{slots: 1})
				want = append(want, connected+"newcomer")
			} else {
				stream, err := g.client.StreamTasks(g.authenticated(t))
				require.NoError(t, err)
				require.NoError(t, stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
					Registration: &workerv1.WorkerRegistration{
						ProtocolVersion: testProtocolVersion, WorkerId: "refused", SlotsTotal: 1, SlotsAvailable: 1,
					},
				}}))
				_, err = stream.Recv()
				require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
				// It leaves no entry: the worker was never connected.
			}
			time.Sleep(2 * time.Second)
			require.Len(t, r.auditTrail(), 2, "the database was not away")
			proxy.Heal()

			require.Eventually(t, func() bool { return len(r.auditTrail()) >= len(want) }, 20*time.Second, 20*time.Millisecond,
				"the events of the outage never reached the Record")
			assert.Equal(t, want, r.auditTrail())
			assert.Zero(t, lostWorkerAuditEvents(t, reader))
			verified, err := direct.VerifyAuditChain(context.Background(), r.projectID)
			require.NoError(t, err)
			assert.True(t, verified.Valid)
		})
	}
}
