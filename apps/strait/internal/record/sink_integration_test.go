//go:build integration

package record_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/logdrain"
	"strait/internal/testutil"
)

// recordingDrain keeps the entries the relay handed over.
type recordingDrain struct {
	mu  sync.Mutex
	ids []string
}

func (d *recordingDrain) Enqueue(_ context.Context, entries ...domain.AuditEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for i := range entries {
		d.ids = append(d.ids, entries[i].ID)
	}
}

type refusingTransport struct{}

func (refusingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusBadRequest,
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}, nil
}

func (f recordFixture) relay(t *testing.T, drain events.LogDrain) *events.Relay {
	t.Helper()
	relay, err := events.NewRelay(events.Config{
		Store: events.NewStore(f.queries),
		Dial: func(context.Context) (events.Listener, error) {
			return nil, errors.New("this relay is driven by Drain")
		},
		Drain:  drain,
		Logger: slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	return relay
}

func TestEntriesReachTheLogDrain(t *testing.T) {
	projectA := testutil.ID("record-sink-a")
	projectB := testutil.ID("record-sink-b")

	t.Run("REC-106 every new entry is forwarded once", func(t *testing.T) {
		f := newRecordFixture(t)
		appended := f.append(t, projectA, 3)
		appended = append(appended, f.append(t, projectB, 1)...)
		drain := &recordingDrain{}
		relay := f.relay(t, drain)

		require.NoError(t, relay.Drain(f.ctx))
		require.NoError(t, relay.Drain(f.ctx))

		want := make([]string, len(appended))
		for i := range appended {
			want[i] = appended[i].ID
		}
		assert.ElementsMatch(t, want, drain.ids)
	})

	t.Run("REC-106 a drain that cannot deliver does not fail the append", func(t *testing.T) {
		f := newRecordFixture(t)
		siem := logdrain.NewAuditSIEMDrain("https://siem.invalid/ingest", "", 1, time.Hour)
		siem.SetHTTPClientForTest(&http.Client{Transport: refusingTransport{}})
		siem.Start(context.WithoutCancel(f.ctx))
		t.Cleanup(func() { siem.Stop(context.Background()) })
		relay := f.relay(t, siem)

		f.append(t, projectA, 1)
		require.NoError(t, relay.Drain(f.ctx))
		require.Eventually(t, func() bool { return siem.DrainedFailureCount() == 1 }, 10*time.Second, 20*time.Millisecond)

		f.append(t, projectA, 1)
		require.NoError(t, relay.Drain(f.ctx))
		f.requireValid(t, projectA, 2)
	})
}
