package workers

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

const (
	testProtocolVersion = "1.0"
	testTokenSigningKey = "worker-test-signing-key-of-32-bytes!"
	testRawKey          = "strait_abcdef0123456789"
)

// mustReleases is a release list, oldest first. 1.0 is the only release there is,
// so the tests of older and newer versions bring their own.
func mustReleases(t *testing.T, versions ...string) *protocol.Releases {
	t.Helper()
	parsed := make([]protocol.Version, 0, len(versions))
	for _, v := range versions {
		version, err := protocol.ParseVersion(v)
		require.NoError(t, err)
		parsed = append(parsed, version)
	}
	releases, err := protocol.NewReleases(parsed...)
	require.NoError(t, err)
	return &releases
}

// connectService serves streams with no database: key is the API key of every
// worker, and it takes every connection.
func connectService(key *domain.APIKey) *workerService {
	return &workerService{
		pub:             noopPub{},
		registry:        NewConnectionRegistry(),
		resultChannels:  NewResultChannelRegistry(),
		tokenSigningKey: testTokenSigningKey,
		apiKeyResolver: apiKeyResolverFunc(func(context.Context, string) (*domain.APIKey, error) {
			copied := *key
			return &copied, nil
		}),
	}
}

func liveWorkerKey() *domain.APIKey {
	return &domain.APIKey{
		ID: "key-1", ProjectID: "proj-1", EnvironmentID: "env-1", Scopes: []string{domain.PermissionWorkersConnect},
	}
}

func bearerContext(ctx context.Context, rawKey string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer "+rawKey))
}

func registrationWithVersion(version string) *workerv1.WorkerMessage {
	msg := registrationMessage("worker-1", "default")
	msg.GetRegistration().ProtocolVersion = version
	return msg
}

// refusalOf is the error detail of a refused stream.
func refusalOf(t *testing.T, err error) *workerv1.ErrorDetail {
	t.Helper()
	require.Error(t, err)
	detail := errorDetail(err)
	require.NotNil(t, detail, "the refusal carries no error detail: %v", err)
	return detail
}

func errorDetail(err error) *workerv1.ErrorDetail {
	for _, detail := range status.Convert(err).Details() {
		if found, ok := detail.(*workerv1.ErrorDetail); ok {
			return found
		}
	}
	return nil
}

// A worker whose version the gateway does not take is refused before anything is
// registered, sent, or even checked in the rest of its registration.
func TestProtocolVersionGate(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		releases []string
		stated   string
		code     workerv1.ErrorCode
		status   codes.Code
		minimum  string
		maximum  string
	}{
		"WRK-021 SDK-074 older than previous": {
			[]string{"1.0", "1.1", "1.2"}, "1.0", workerv1.ErrorCode_ERROR_CODE_UPGRADE_REQUIRED, codes.FailedPrecondition, "1.1", "1.2",
		},
		"WRK-147 older major": {
			[]string{"1.0", "1.1"}, "0.9", workerv1.ErrorCode_ERROR_CODE_UPGRADE_REQUIRED, codes.FailedPrecondition, "1.0", "1.1",
		},
		"WRK-022 newer minor": {
			[]string{"1.0", "1.1"}, "1.2", workerv1.ErrorCode_ERROR_CODE_SERVER_OLDER, codes.FailedPrecondition, "1.0", "1.1",
		},
		"WRK-022 newer major": {
			[]string{"1.0", "1.1"}, "2.0", workerv1.ErrorCode_ERROR_CODE_SERVER_OLDER, codes.FailedPrecondition, "1.0", "1.1",
		},
		"WRK-023 missing":           {[]string{"1.0"}, "", workerv1.ErrorCode_ERROR_CODE_VERSION_INVALID, codes.InvalidArgument, "", ""},
		"WRK-023 blank":             {[]string{"1.0"}, " ", workerv1.ErrorCode_ERROR_CODE_VERSION_INVALID, codes.InvalidArgument, "", ""},
		"WRK-023 SDK-074 garbage":   {[]string{"1.0"}, "latest", workerv1.ErrorCode_ERROR_CODE_VERSION_INVALID, codes.InvalidArgument, "", ""},
		"WRK-023 with a patch part": {[]string{"1.0"}, "1.0.0", workerv1.ErrorCode_ERROR_CODE_VERSION_INVALID, codes.InvalidArgument, "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			svc := connectService(liveWorkerKey())
			svc.releases = mustReleases(t, tc.releases...)
			stream := newUnitWorkerStream(bearerContext(t.Context(), testRawKey))
			registration := registrationWithVersion(tc.stated)
			// Invalid in this version of the protocol; the version answer still wins.
			registration.GetRegistration().SlotsTotal = -1
			stream.recvCh <- registration

			err := svc.StreamTasks(stream)

			detail := refusalOf(t, err)
			assert.Equal(t, tc.status, status.Code(err))
			assert.Equal(t, tc.code, detail.GetCode())
			assert.Equal(t, "registration.protocol_version", detail.GetField())
			assert.Equal(t, tc.minimum, detail.GetMinimumVersion())
			assert.Equal(t, tc.maximum, detail.GetMaximumVersion())
			assert.Contains(t, detail.GetMessage(), "SDK", "the message says what to change")
			assert.Empty(t, svc.registry.Snapshot(), "nothing is registered")
			assert.Empty(t, stream.sentCh, "nothing is sent before the refusal")
		})
	}
}

func TestCheckProtocolVersion_Supported(t *testing.T) {
	t.Parallel()
	releases := *mustReleases(t, "1.0", "1.1")

	notice, err := checkProtocolVersion(releases, "1.1")
	require.NoError(t, err, "WRK-019 the current version")
	assert.Empty(t, notice)

	notice, err = checkProtocolVersion(releases, "1.0")
	require.NoError(t, err, "WRK-020 the previous version")
	assert.Contains(t, notice, "1.1", "the notice names the version to upgrade to")
}

// The built-in list takes what the clients in this repository send.
func TestWRK019_TheServerTakesItsOwnNewestVersion(t *testing.T) {
	t.Parallel()

	releases := (&workerService{}).protocolReleases()
	notice, err := checkProtocolVersion(releases, releases.Newest().String())

	require.NoError(t, err)
	assert.Empty(t, notice)
	assert.Equal(t, testProtocolVersion, releases.Newest().String())
}

func TestWRK016_FirstMessage(t *testing.T) {
	t.Parallel()

	for name, first := range map[string]*workerv1.WorkerMessage{
		"WRK-016 a heartbeat":      heartbeatMessage(),
		"WRK-016 an empty message": {},
		"WRK-016 a token refresh":  {Payload: &workerv1.WorkerMessage_TokenRefresh{TokenRefresh: &workerv1.TokenRefresh{Token: "x"}}},
	} {
		t.Run(name+" is refused", func(t *testing.T) {
			t.Parallel()
			svc := connectService(liveWorkerKey())
			stream := newUnitWorkerStream(bearerContext(t.Context(), testRawKey))
			stream.recvCh <- first

			err := svc.StreamTasks(stream)

			assert.Equal(t, codes.InvalidArgument, status.Code(err))
			assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, refusalOf(t, err).GetCode())
			assert.Empty(t, svc.registry.Snapshot())
		})
	}

	t.Run("WRK-016 a stream that sends nothing is closed and gives its place back", func(t *testing.T) {
		t.Parallel()
		svc := connectService(liveWorkerKey())
		svc.registrationTimeout = 50 * time.Millisecond
		limit := newCappedConnectionLimit(map[string]int{"proj-1": 1})
		svc.connectionLimit = limit
		stream := newUnitWorkerStream(bearerContext(t.Context(), testRawKey))

		err := svc.StreamTasks(stream)

		require.ErrorIs(t, err, errRegistrationTimeout)
		assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_STREAM_STALLED, refusalOf(t, err).GetCode())
		assert.Equal(t, "registration_timeout", streamDisconnectReason(err))
		assert.EqualValues(t, 1, limit.granted.Load(), "a stream holds its place before it registers")
		assert.Zero(t, limit.liveCount("proj-1"))
	})

	t.Run("WRK-016 the default wait is ten seconds", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, 10*time.Second, (&workerService{}).firstMessageTimeout())
	})
}

// FuzzRegistration covers what a stranger with a key can put in the first message:
// the version and the registration are refused with a typed error or taken, and the
// error never repeats what the worker sent.
func FuzzRegistration(f *testing.F) {
	f.Add("1.0", "worker-1", "host", "default", "run-1", "a", int32(4), int32(2))
	f.Add("", "", "", "", "", "", int32(-1), int32(1))
	f.Add("99999999999999999999.1", "w\x00", "h", "q\n", "r", "status", int32(1), int32(2))
	f.Add("1.00", "w", "h", "q", "r", "completed", int32(0), int32(0))
	releases := protocol.Current().Protocol
	f.Fuzz(func(t *testing.T, version, workerID, hostname, queue, runID, taskStatus string, total, available int32) {
		const canary = "CANARYVALUE"
		notice, versionErr := checkProtocolVersion(releases, version+canary)
		if versionErr == nil || notice != "" {
			t.Fatal("a version with trailing text was taken")
		}
		if detail := errorDetail(versionErr); detail.GetCode() != workerv1.ErrorCode_ERROR_CODE_VERSION_INVALID {
			t.Fatalf("version refused with %v", detail)
		}
		if _, err := checkProtocolVersion(releases, version); err == nil && !slices.Contains(releases.Supported(), mustVersion(t, version)) {
			t.Fatalf("version %q was taken and is not supported", version)
		}
		err := validateRegistration(&workerv1.WorkerRegistration{
			WorkerId: workerID, Hostname: hostname, Queues: []string{queue}, SlotsTotal: total, SlotsAvailable: available,
			InFlightTasks: []*workerv1.InFlightTask{{RunId: runID, Status: taskStatus}},
		})
		if err == nil {
			if total < 0 || available < 0 || available > total || workerID == "" || queue == "" {
				t.Fatalf("accepted worker %q queue %q slots %d of %d", workerID, queue, available, total)
			}
			return
		}
		detail := errorDetail(err)
		if status.Code(err) != codes.InvalidArgument || detail.GetCode() != workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE || detail.GetField() == "" {
			t.Fatalf("refused with %v, detail %v", err, detail)
		}
	})
}

func mustVersion(t *testing.T, version string) protocol.Version {
	t.Helper()
	parsed, err := protocol.ParseVersion(version)
	require.NoError(t, err)
	return parsed
}
