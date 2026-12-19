package api

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
	"strait/internal/pubsub"
)

var (
	activityStreamEventPrefix    = []byte("event: activity\ndata: ")
	activityStreamFrameSuffix    = []byte("\n\n")
	activityStreamKeepaliveFrame = []byte(": keepalive\n\n")
)

// activityStreamRememberedAggregates bounds what one connection keeps to order
// its updates.
const activityStreamRememberedAggregates = 4096

type activityStreamAggregate struct{ table, id string }

// activityStreamOrder holds back a live update that is older than one already
// sent for the same aggregate. The outbox relay sends at least once and best
// effort, so a replaced relay can send an old batch after its successor moved on.
// Aggregates not updated for a long time are forgotten.
type activityStreamOrder struct {
	recent, older map[activityStreamAggregate]int64
}

// admitFrame reports whether a message should reach the client. One that names no
// aggregate and sequence passes, and so does a repeat, which the client drops by
// event id.
func (o *activityStreamOrder) admitFrame(f *activityFrame) bool {
	if f.seq <= 0 {
		return true
	}
	key := f.aggregate
	last, isRecent := o.recent[key]
	if !isRecent {
		last = o.older[key]
	}
	if f.seq < last {
		return false
	}
	if !isRecent && len(o.recent) >= activityStreamRememberedAggregates {
		o.older, o.recent = o.recent, nil
	}
	if o.recent == nil {
		o.recent = make(map[activityStreamAggregate]int64)
	}
	o.recent[key] = f.seq
	return true
}

// stripSSENewlines removes CR and LF bytes from an SSE data payload so a crafted
// message cannot break event framing and inject additional data:/event: lines.
func stripSSENewlines(msg []byte) []byte {
	if !bytes.ContainsAny(msg, "\r\n") {
		return msg
	}
	out := make([]byte, 0, len(msg))
	for _, b := range msg {
		if b == '\r' || b == '\n' {
			continue
		}
		out = append(out, b)
	}
	return out
}

func (s *Server) requireActivityStreamPermissions(next http.Handler) http.Handler {
	return s.requirePermission(domain.ScopeRunsRead)(
		s.requirePermission(domain.ScopePipelinesRead)(
			s.requirePermission(domain.ScopeJobsRead)(next),
		),
	)
}

func activityStreamJobRunsChannel(projectID string) string {
	return domain.RealtimeChannel(projectID, domain.RealtimeRuns)
}

func activityStreamPipelineRunsChannel(projectID string) string {
	return domain.RealtimeChannel(projectID, domain.RealtimePipelineRuns)
}

func activityStreamEventTriggersChannel(projectID string) string {
	return domain.RealtimeChannel(projectID, domain.RealtimeEventTriggers)
}

func activityStreamChannels(projectID string) [3]string {
	return [3]string{
		activityStreamJobRunsChannel(projectID),
		activityStreamPipelineRunsChannel(projectID),
		activityStreamEventTriggersChannel(projectID),
	}
}

func writeActivityStreamEvent(w io.Writer, msg []byte) error {
	if _, err := w.Write(activityStreamEventPrefix); err != nil {
		return err
	}
	if _, err := w.Write(msg); err != nil {
		return err
	}
	_, err := w.Write(activityStreamFrameSuffix)
	return err
}

func writeActivityStreamKeepalive(w io.Writer) error {
	_, err := w.Write(activityStreamKeepaliveFrame)
	return err
}

// A server-sent event stream's lifetime and keepalive interval when the
// configuration sets neither.
const (
	defaultStreamMaxDuration = 30 * time.Minute
	defaultStreamKeepalive   = 15 * time.Second
)

// handleProjectActivityStream serves a real-time SSE stream of a project's
// events. Subscribes to the run, pipeline run, and event trigger
// channels and merges them into a single stream.
func (s *Server) handleProjectActivityStream(w http.ResponseWriter, r *http.Request) {
	projectID, ok := s.admitActivityStream(w, r)
	if !ok {
		return
	}

	if !s.acquireSSEConn(projectID) {
		respondError(w, r, http.StatusServiceUnavailable, "too many SSE connections")
		return
	}
	defer s.releaseSSEConn(projectID)

	if _, ok := w.(http.Flusher); !ok {
		respondError(w, r, http.StatusInternalServerError, "streaming not supported")
		return
	}

	// SSE headers.
	response := s.startSSE(w)
	defer response.finish()
	if err := response.send(nil); err != nil {
		return
	}

	// Apply max connection duration timeout.
	ctx, cancel := context.WithTimeout(r.Context(), s.sseMaxDuration())
	defer cancel()

	feeds, ok := s.subscribeActivityFeeds(ctx, projectID)
	defer closeActivityFeeds(feeds)
	if !ok {
		return
	}

	// SSE event loop with keepalive.
	ticker := time.NewTicker(s.sseKeepalive())
	defer ticker.Stop()

	key := s.streamKeyOf(ctx)
	defer key.stop()
	stream := &activityStream{
		projectID: projectID,
		key:       key,
		feeds:     feeds,
		response:  response,
		batch:     make([]*activityFrame, 0, activityStreamFlushFrames),
	}
	stream.run(ctx, s.streamsDone, ticker.C)
}

// admitActivityStream checks that the caller may follow the project in the
// path. It answers the request itself when not.
func (s *Server) admitActivityStream(w http.ResponseWriter, r *http.Request) (string, bool) {
	projectID := chi.URLParam(r, "projectID")
	if projectID == "" {
		respondError(w, r, http.StatusBadRequest, "project_id is required")
		return "", false
	}

	// Tenant isolation: SSE long-lived handlers cannot rely on RLS, so we
	// must verify the URL projectID matches the caller's authenticated project.
	// 404 on mismatch to avoid cross-tenant existence disclosure.
	if callerProjectID := projectIDFromContext(r.Context()); callerProjectID == "" || projectID != callerProjectID {
		respondError(w, r, http.StatusNotFound, "project not found")
		return "", false
	}
	if environmentIDFromContext(r.Context()) != "" {
		respondError(w, r, http.StatusForbidden, "activity stream requires a project-wide key")
		return "", false
	}

	if s.pubsub == nil {
		respondError(w, r, http.StatusServiceUnavailable, "real-time streaming not available")
		return "", false
	}
	return projectID, true
}

// subscribeActivityFeeds subscribes the project's three feeds. The caller closes
// what it returns, also on failure.
//
// A stream missing a feed would stay silently incomplete after Redis is back, so
// a failure ends the stream and the client tries again.
func (s *Server) subscribeActivityFeeds(ctx context.Context, projectID string) (feeds [3]*pubsub.Subscription, ok bool) {
	for i, ch := range activityStreamChannels(projectID) {
		sub, err := s.pubsub.Subscribe(ctx, ch)
		if err != nil {
			slog.Warn("activity stream: subscribe failed", "channel", ch, fieldProjectID, projectID, fieldError, err)
			return feeds, false
		}
		feeds[i] = sub
	}
	return feeds, true
}

func closeActivityFeeds(feeds [3]*pubsub.Subscription) {
	for _, sub := range slices.Backward(feeds[:]) {
		if sub != nil {
			sub.Close()
		}
	}
}

// activityStream is one client's view of the three feeds. One select reads them:
// a goroutine and a queue for each feed of each stream cost two wakeups a message
// and tens of thousands of goroutines on a node that holds that many streams. The
// batch is reused from one wakeup to the next.
type activityStream struct {
	projectID string
	key       *streamKey
	feeds     [3]*pubsub.Subscription
	response  sseResponse
	order     activityStreamOrder
	gapEnd    <-chan time.Time
	batch     []*activityFrame
	size      int
}

func (a *activityStream) run(ctx context.Context, done <-chan struct{}, keepalive <-chan time.Time) {
	for {
		a.batch, a.size = a.batch[:0], 0
		if !a.wait(ctx, done, keepalive) {
			return
		}
		// What queued up while this stream was busy goes out with it: a
		// flush is a system call, and a relay batch lands on a stream at once.
		feedClosed := a.drain()
		if !a.flush(ctx) || feedClosed {
			return
		}
	}
}

// wait blocks for the next event and reports whether the stream goes on.
//
//nolint:cyclop,gocyclo // a flat select: each of the three feeds has its own cases
func (a *activityStream) wait(ctx context.Context, done <-chan struct{}, keepalive <-chan time.Time) bool {
	select {
	case <-ctx.Done():
		return false
	case <-done:
		return false
	case <-a.key.due():
		return a.key.works(ctx)
	case <-a.feeds[0].Reconnected():
		a.gap(ctx, resyncReconnect)
	case <-a.feeds[1].Reconnected():
		a.gap(ctx, resyncReconnect)
	case <-a.feeds[2].Reconnected():
		a.gap(ctx, resyncReconnect)
	case <-a.feeds[0].Overflowed():
		a.gap(ctx, resyncOverflow)
	case <-a.feeds[1].Overflowed():
		a.gap(ctx, resyncOverflow)
	case <-a.feeds[2].Overflowed():
		a.gap(ctx, resyncOverflow)
	case <-a.gapEnd:
		return false
	case msg, ok := <-a.feeds[0].Ch:
		return a.take(msg, ok)
	case msg, ok := <-a.feeds[1].Ch:
		return a.take(msg, ok)
	case msg, ok := <-a.feeds[2].Ch:
		return a.take(msg, ok)
	case <-keepalive:
		if err := a.response.send(writeActivityStreamKeepalive); err != nil {
			slog.Debug("activity stream: keepalive write failed", fieldProjectID, a.projectID, fieldError, err)
			return false
		}
	}
	return true
}

// gap marks a reconnect to Redis or messages this stream did not read in time.
// Nothing replays what was lost, so the stream ends and the client reads the
// state again.
func (a *activityStream) gap(ctx context.Context, reason string) {
	recordActivityStreamResync(ctx, reason)
	if a.gapEnd == nil {
		a.gapEnd = sseGapDelay()
	}
}

// take batches one message of a feed; false means the feed is closed.
func (a *activityStream) take(msg []byte, open bool) bool {
	if !open {
		return false
	}
	if f := activityFrames.frameFor(msg); a.order.admitFrame(f) {
		a.batch = append(a.batch, f)
		a.size += len(f.bytes)
	}
	return true
}

// drain adds the messages already waiting to a batch that has room.
func (a *activityStream) drain() (feedClosed bool) {
	for len(a.batch) > 0 && len(a.batch) < activityStreamFlushFrames && a.size < activityStreamFlushBytes {
		var msg []byte
		var open bool
		select {
		case msg, open = <-a.feeds[0].Ch:
		case msg, open = <-a.feeds[1].Ch:
		case msg, open = <-a.feeds[2].Ch:
		default:
			return false
		}
		if !a.take(msg, open) {
			return true
		}
	}
	return false
}

// flush writes the batch and reports whether the stream goes on.
func (a *activityStream) flush(ctx context.Context) bool {
	if len(a.batch) == 0 {
		return true
	}
	recordActivityStreamFlush(ctx, len(a.batch))
	err := a.response.send(func(w io.Writer) error {
		for _, f := range a.batch {
			if _, err := w.Write(f.bytes); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		slog.Debug("activity stream: write failed", fieldProjectID, a.projectID, fieldError, err)
		return false
	}
	return true
}
