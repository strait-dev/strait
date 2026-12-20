package workers

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"strait/internal/config"
	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

const (
	transportRawKey = "strait_transportTestKey0123456789"

	http2ClientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	http2FrameGoAway   = 0x7
	http2FramePing     = 0x6
	http2FrameSettings = 0x4

	http2ErrEnhanceYourCalm = 0xb
)

// startTransportServer serves the real worker service on a loopback port with
// the production server options. The API key lookup is a fake, so no database is
// needed for the transport rules.
func startTransportServer(t *testing.T, cfg *config.Config) (addr string, registry *ConnectionRegistry) {
	t.Helper()
	return startTransportServerWithLimit(t, cfg, nil)
}

func startTransportServerWithLimit(t *testing.T, cfg *config.Config, limit ConnectionLimit) (addr string, registry *ConnectionRegistry) {
	t.Helper()

	if cfg.JWTSigningKey == "" {
		cfg.JWTSigningKey = testTokenSigningKey
	}
	srv := &Server{
		cfg:             cfg,
		pub:             noopPub{},
		registry:        NewConnectionRegistry(),
		resultChannels:  NewResultChannelRegistry(),
		connectionLimit: limit,
		apiKeyResolver: apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID: "key-transport", ProjectID: "proj-transport",
				Scopes: []string{domain.PermissionWorkersConnect},
			}, nil
		}),
	}
	gs, err := srv.buildServer(srv.newWorkerService())
	require.NoError(t, err)
	srv.gs = gs

	lc := net.ListenConfig{}
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = gs.Serve(ln)
	}()
	t.Cleanup(func() {
		gs.Stop()
		<-done
	})
	return ln.Addr().String(), srv.registry
}

func dialTransport(t *testing.T, addr string) workerv1.WorkerServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxWorkerSendMsgBytes)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return workerv1.NewWorkerServiceClient(conn)
}

// registrationOfSize returns a registration whose encoded size is exactly size
// bytes, padded through the hostname field.
func registrationOfSize(t *testing.T, size int) *workerv1.WorkerMessage {
	t.Helper()
	build := func(padding int) *workerv1.WorkerMessage {
		return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
			Registration: &workerv1.WorkerRegistration{ProtocolVersion: testProtocolVersion, WorkerId: "w1", Hostname: strings.Repeat("h", padding)},
		}}
	}
	padding := size
	for range 8 {
		got := proto.Size(build(padding))
		if got == size {
			return build(padding)
		}
		padding -= got - size
	}
	require.FailNow(t, "could not size the message", "wanted %d bytes", size)
	return nil
}

func TestWorkerTransport(t *testing.T) {
	t.Parallel()

	t.Run("WRK-034 a message at the limit is received and one byte over closes the stream with a typed reason", func(t *testing.T) {
		t.Parallel()

		require.Equal(t, 2<<20, maxWorkerRecvMsgBytes, "a result over the output limit has to arrive to be refused")
		require.Equal(t, 8<<20, maxWorkerSendMsgBytes)

		addr, _ := startTransportServer(t, &config.Config{})
		client := dialTransport(t, addr)
		ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+transportRawKey)

		// At the limit: the transport accepts it and the handler's own field
		// check refuses the oversize hostname, which proves the message arrived.
		atLimit := registrationOfSize(t, maxWorkerRecvMsgBytes)
		require.Equal(t, maxWorkerRecvMsgBytes, proto.Size(atLimit))
		stream, err := client.StreamTasks(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(atLimit))
		_, err = stream.Recv()
		require.Error(t, err)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "received in full, then refused by field validation: %v", err)

		// One byte over: the transport closes the stream with ResourceExhausted
		// before any handler sees the message.
		over := registrationOfSize(t, maxWorkerRecvMsgBytes+1)
		stream, err = client.StreamTasks(ctx)
		require.NoError(t, err)
		_ = stream.Send(over) // the send may succeed or report the close
		_, err = stream.Recv()
		require.Error(t, err)
		assert.Equal(t, codes.ResourceExhausted, status.Code(err), "an oversize message is a typed refusal: %v", err)
	})

	t.Run("WRK-036 a keepalive ping flood is refused by the enforcement policy", func(t *testing.T) {
		t.Parallel()

		addr, _ := startTransportServer(t, &config.Config{})
		conn := dialRawHTTP2(t, addr)

		// The enforcement policy allows one ping per MinTime. Six pings in a row
		// is a flood: the server answers with GOAWAY and closes.
		for range 6 {
			writeHTTP2Frame(t, conn, http2FramePing, 0, 0, make([]byte, 8))
		}
		conn.SetReadDeadline(time.Now().Add(5 * time.Second)) //nolint:errcheck // deadline on a loopback test connection
		var goAway []byte
		for goAway == nil {
			frameType, payload, err := readHTTP2Frame(conn)
			require.NoError(t, err, "the server must answer the flood with GOAWAY before closing")
			if frameType == http2FrameGoAway {
				goAway = payload
			}
		}
		require.GreaterOrEqual(t, len(goAway), 8)
		assert.EqualValues(t, http2ErrEnhanceYourCalm, binary.BigEndian.Uint32(goAway[4:8]))
		assert.Contains(t, string(goAway[8:]), "too_many_pings")
	})

	t.Run("WRK-121 a peer that never answers keepalive pings is disconnected", func(t *testing.T) {
		t.Parallel()

		addr, _ := startTransportServer(t, &config.Config{
			GRPCKeepaliveTime:    time.Second,
			GRPCKeepaliveTimeout: time.Second,
		})
		conn := dialRawHTTP2(t, addr)

		start := time.Now()
		conn.SetReadDeadline(time.Now().Add(10 * time.Second)) //nolint:errcheck // deadline on a loopback test connection
		sawPing := false
		for {
			frameType, _, err := readHTTP2Frame(conn)
			if err != nil {
				require.ErrorIs(t, err, io.EOF, "the server closes the dead connection")
				break
			}
			if frameType == http2FramePing {
				sawPing = true // never acknowledged
			}
		}
		assert.True(t, sawPing, "the server probes an idle peer with a ping")
		assert.Less(t, time.Since(start), 8*time.Second, "the dead peer is dropped within the ping window")
	})
}

// dialRawHTTP2 opens a connection and completes the client side of the HTTP/2
// handshake by hand, so a test can send frames a real client never would.
func dialRawHTTP2(t *testing.T, addr string) net.Conn {
	t.Helper()
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.Write([]byte(http2ClientPreface))
	require.NoError(t, err)
	writeHTTP2Frame(t, conn, http2FrameSettings, 0, 0, nil)
	return conn
}

func writeHTTP2Frame(t *testing.T, conn net.Conn, frameType, flags byte, streamID uint32, payload []byte) {
	t.Helper()
	header := make([]byte, 9, 9+len(payload))
	header[0] = byte(len(payload) >> 16)
	header[1] = byte(len(payload) >> 8)
	header[2] = byte(len(payload))
	header[3] = frameType
	header[4] = flags
	binary.BigEndian.PutUint32(header[5:], streamID)
	_, err := conn.Write(append(header, payload...))
	require.NoError(t, err)
}

func readHTTP2Frame(conn net.Conn) (frameType byte, payload []byte, err error) {
	header := make([]byte, 9)
	if _, err := io.ReadFull(conn, header); err != nil {
		return 0, nil, err
	}
	length := int(header[0])<<16 | int(header[1])<<8 | int(header[2])
	payload = make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return 0, nil, err
	}
	return header[3], payload, nil
}
