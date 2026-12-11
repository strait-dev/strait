package api

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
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
		s.requirePermission(domain.ScopeWorkflowsRead)(
			s.requirePermission(domain.ScopeJobsRead)(next),
		),
	)
}

func activityStreamJobRunsChannel(projectID string) string {
	return domain.RealtimeChannel(projectID, domain.RealtimeRuns)
}

func activityStreamWorkflowRunsChannel(projectID string) string {
	return domain.RealtimeChannel(projectID, domain.RealtimeWorkflowRuns)
}

func activityStreamEventTriggersChannel(projectID string) string {
	return domain.RealtimeChannel(projectID, domain.RealtimeEventTriggers)
}

func activityStreamChannels(projectID string) [3]string {
	return [3]string{
		activityStreamJobRunsChannel(projectID),
		activityStreamWorkflowRunsChannel(projectID),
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
// events. Subscribes to the run, workflow run, and event trigger
// channels and merges them into a single stream.
func (s *Server) handleProjectActivityStream(w http.ResponseWriter, r *http.Request) {
	projectID := chi.URLParam(r, "projectID")
	if projectID == "" {
		respondError(w, r, http.StatusBadRequest, "project_id is required")
		return
	}

	// Tenant isolation: SSE long-lived handlers cannot rely on RLS, so we
	// must verify the URL projectID matches the caller's authenticated project.
	// 404 on mismatch to avoid cross-tenant existence disclosure.
	if callerProjectID := projectIDFromContext(r.Context()); callerProjectID == "" || projectID != callerProjectID {
		respondError(w, r, http.StatusNotFound, "project not found")
		return
	}
	if environmentIDFromContext(r.Context()) != "" {
		respondError(w, r, http.StatusForbidden, "activity stream requires a project-wide key")
		return
	}

	if s.pubsub == nil {
		respondError(w, r, http.StatusServiceUnavailable, "real-time streaming not available")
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
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	response := s.newSSEResponse(w)
	defer response.finish()
	if err := response.send(nil); err != nil {
		return
	}

	// Apply max connection duration timeout.
	maxDuration := s.config.SSEMaxConnDuration
	if maxDuration <= 0 {
		maxDuration = defaultStreamMaxDuration
	}
	ctx, cancel := context.WithTimeout(r.Context(), maxDuration)
	defer cancel()

	// One select reads the three feeds. A goroutine and a queue for each feed
	// of each stream cost two wakeups a message and tens of thousands of
	// goroutines on a node that holds that many streams.
	var feeds [3]*pubsub.Subscription
	for i, ch := range activityStreamChannels(projectID) {
		sub, err := s.pubsub.Subscribe(ctx, ch)
		if err != nil {
			// A stream missing a feed would stay silently incomplete after
			// Redis is back. Ending it makes the client try again.
			slog.Warn("activity stream: subscribe failed", "channel", ch, "project_id", projectID, "error", err)
			return
		}
		defer sub.Close()
		feeds[i] = sub
	}

	// SSE event loop with keepalive.
	keepalive := s.config.SSEKeepaliveInterval
	if keepalive <= 0 {
		keepalive = defaultStreamKeepalive
	}
	ticker := time.NewTicker(keepalive)
	defer ticker.Stop()

	var (
		order  activityStreamOrder
		gapEnd <-chan time.Time
		batch  = make([]*activityFrame, 0, activityStreamFlushFrames)
		size   int
	)
	// A gap is a reconnect to Redis or messages this stream did not read in
	// time. Nothing replays what was lost, so the stream ends and the client
	// reads the state again.
	gap := func(reason string) {
		recordActivityStreamResync(ctx, reason)
		if gapEnd == nil {
			gapEnd = sseGapDelay()
		}
	}
	take := func(msg []byte) {
		if f := activityFrameFor(msg); order.admitFrame(f) {
			batch = append(batch, f)
			size += len(f.bytes)
		}
	}
loop:
	for {
		batch, size = batch[:0], 0
		feedClosed := false
		select {
		case <-ctx.Done():
			break loop
		case <-s.streamsDone:
			break loop
		case <-feeds[0].Reconnected():
			gap(resyncReconnect)
		case <-feeds[1].Reconnected():
			gap(resyncReconnect)
		case <-feeds[2].Reconnected():
			gap(resyncReconnect)
		case <-feeds[0].Overflowed():
			gap(resyncOverflow)
		case <-feeds[1].Overflowed():
			gap(resyncOverflow)
		case <-feeds[2].Overflowed():
			gap(resyncOverflow)
		case <-gapEnd:
			break loop
		case msg, ok := <-feeds[0].Ch:
			if !ok {
				break loop
			}
			take(msg)
		case msg, ok := <-feeds[1].Ch:
			if !ok {
				break loop
			}
			take(msg)
		case msg, ok := <-feeds[2].Ch:
			if !ok {
				break loop
			}
			take(msg)
		case <-ticker.C:
			if err := response.send(writeActivityStreamKeepalive); err != nil {
				slog.Debug("activity stream: keepalive write failed", "project_id", projectID, "error", err)
				break loop
			}
			continue
		}
		// What queued up while this stream was busy goes out with it: a
		// flush is a system call, and a relay batch lands on a stream at once.
	drain:
		for len(batch) > 0 && len(batch) < activityStreamFlushFrames && size < activityStreamFlushBytes {
			select {
			case msg, ok := <-feeds[0].Ch:
				if !ok {
					feedClosed = true
					break drain
				}
				take(msg)
			case msg, ok := <-feeds[1].Ch:
				if !ok {
					feedClosed = true
					break drain
				}
				take(msg)
			case msg, ok := <-feeds[2].Ch:
				if !ok {
					feedClosed = true
					break drain
				}
				take(msg)
			default:
				break drain
			}
		}
		if len(batch) > 0 {
			recordActivityStreamFlush(ctx, len(batch))
			err := response.send(func(w io.Writer) error {
				for _, f := range batch {
					if _, err := w.Write(f.bytes); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				slog.Debug("activity stream: write failed", "project_id", projectID, "error", err)
				break loop
			}
		}
		if feedClosed {
			break loop
		}
	}
}
