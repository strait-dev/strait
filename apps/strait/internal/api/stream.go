package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// sseStreamOptions configures the shared SSE pump used by every
// run-scoped streaming handler. Only the per-route knobs (channel,
// event name, terminal-state guard) belong here; flusher / keepalive /
// max-duration / connection-cap behavior is identical for every SSE
// endpoint and stays in streamSSE.
type sseStreamOptions struct {
	// channel is the pubsub channel name to subscribe to, formatted
	// using the resolved run ID.
	channel string
	// eventName, when non-empty, is emitted as "event: <eventName>"
	// before each "data:" line. Used by the log stream so clients can
	// disambiguate from the default unnamed events.
	eventName string
	// rejectIfTerminal, when true, returns 410 Gone if the run is
	// already in a terminal state when the stream opens. Log streams skip
	// this so historical runs can replay buffered logs.
	rejectIfTerminal bool
	// runProjectOnly drops a message that names a project other than the run's.
	// The run's channel is named by the run alone.
	runProjectOnly bool
}

// namesAnotherProject reports whether msg names a project other than projectID.
func namesAnotherProject(msg []byte, projectID string) bool {
	if !bytes.Contains(msg, []byte(`"project_id"`)) {
		return false
	}
	var named struct {
		ProjectID string `json:"project_id"`
	}
	return json.Unmarshal(msg, &named) == nil && named.ProjectID != "" && named.ProjectID != projectID
}

var (
	sseDefaultDataPrefix = []byte("data: ")
	sseDataLineBreak     = []byte("\ndata: ")
	sseFrameSuffix       = []byte("\n\n")
	sseKeepaliveFrame    = []byte(": keepalive\n\n")
)

func sseDataFramePrefix(eventName string) []byte {
	if eventName == "" {
		return sseDefaultDataPrefix
	}
	return []byte("event: " + eventName + "\ndata: ")
}

// writeSSEDataFrame writes msg as one SSE event. CR and LF end a field in SSE,
// so each line of msg gets its own data field and none of them can start another
// field or event; the client joins them with LF.
func writeSSEDataFrame(w io.Writer, framePrefix, msg []byte) error {
	if _, err := w.Write(framePrefix); err != nil {
		return err
	}
	for {
		end := bytes.IndexAny(msg, "\r\n")
		if end < 0 {
			break
		}
		if _, err := w.Write(msg[:end]); err != nil {
			return err
		}
		if _, err := w.Write(sseDataLineBreak); err != nil {
			return err
		}
		if msg[end] == '\r' && end+1 < len(msg) && msg[end+1] == '\n' {
			end++
		}
		msg = msg[end+1:]
	}
	if _, err := w.Write(msg); err != nil {
		return err
	}
	_, err := w.Write(sseFrameSuffix)
	return err
}

func writeSSEKeepaliveFrame(w io.Writer) error {
	_, err := w.Write(sseKeepaliveFrame)
	return err
}

const (
	defaultSSEWriteTimeout = 10 * time.Second
	// Every stream of a node learns of a gap at once, so their ends, and with
	// them the reconnects, are spread out.
	sseGapSpread = time.Second
)

// sseResponse writes one SSE response. Each write has its own deadline, which
// replaces the server's write timeout for the response: a stream lives as long
// as its client keeps reading.
type sseResponse struct {
	w       http.ResponseWriter
	control *http.ResponseController
	timeout time.Duration
}

func (s *Server) newSSEResponse(w http.ResponseWriter) sseResponse {
	timeout := s.config.SSEWriteTimeout
	if timeout <= 0 {
		timeout = defaultSSEWriteTimeout
	}
	return sseResponse{w: w, control: http.NewResponseController(w), timeout: timeout}
}

// send writes one frame with write and flushes it.
func (r sseResponse) send(write func(io.Writer) error) error {
	if err := r.setDeadline(time.Now().Add(r.timeout)); err != nil {
		return err
	}
	if write != nil {
		if err := write(r.w); err != nil {
			return fmt.Errorf("write sse frame: %w", err)
		}
	}
	if err := r.control.Flush(); err != nil {
		return fmt.Errorf("flush sse frame: %w", err)
	}
	// An idle stream has no deadline: over HTTP/2 an expired one resets it.
	return r.setDeadline(time.Time{})
}

// finish bounds what the server still writes after the handler returns.
func (r sseResponse) finish() {
	_ = r.setDeadline(time.Now().Add(r.timeout))
}

func (r sseResponse) setDeadline(deadline time.Time) error {
	if err := r.control.SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return fmt.Errorf("set sse write deadline: %w", err)
	}
	return nil
}

// sseGapDelay is how long a stream that lost messages waits before it ends.
func sseGapDelay() <-chan time.Time {
	return time.After(rand.N(sseGapSpread)) //nolint:gosec // jitter needs no cryptographic randomness
}

// endStreams tells every open SSE handler to return, so that shutting down the
// HTTP server does not wait for them.
func (s *Server) endStreams() {
	if s.streamsDone != nil {
		s.endStreamsOnce.Do(func() { close(s.streamsDone) })
	}
}

// streamSSE is the single SSE pump every handler routes through. It
// owns the connection-cap acquire/release, the Flusher type assertion,
// the SSE response headers, the pubsub Subscribe + cleanup, the
// SSEMaxConnDuration timeout, and the keepalive ticker. Callers supply
// only the channel name, the event tag, and whether terminal runs
// should be rejected up front.
func (s *Server) streamSSE(w http.ResponseWriter, r *http.Request, opts sseStreamOptions) {
	runID := chi.URLParam(r, "runID")

	run, ok := s.admitRunStream(w, r, runID, opts)
	if !ok {
		return
	}

	if !s.acquireSSEConn(run.ProjectID) {
		respondError(w, r, http.StatusServiceUnavailable, "too many SSE connections")
		return
	}
	defer s.releaseSSEConn(run.ProjectID)

	if _, ok := w.(http.Flusher); !ok {
		respondError(w, r, http.StatusInternalServerError, "streaming not supported")
		return
	}

	if s.pubsub == nil {
		slog.Error("pubsub not configured", fieldRunID, runID, "channel", opts.channel)
		s.endUnopenedSSE(w, runID, "streaming not available")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.sseMaxDuration())
	defer cancel()

	channel := fmt.Sprintf(opts.channel, runID)
	sub, err := s.pubsub.Subscribe(ctx, channel)
	if err != nil {
		slog.Error("failed to subscribe", fieldRunID, runID, "channel", channel, fieldError, err)
		s.endUnopenedSSE(w, runID, "failed to subscribe")
		return
	}
	defer sub.Close()

	if opts.rejectIfTerminal && !s.runGoesOn(w, r, runID) {
		return
	}

	response := s.startSSE(w)
	defer response.finish()
	if err := response.send(nil); err != nil {
		return
	}

	ticker := time.NewTicker(s.sseKeepalive())
	defer ticker.Stop()

	s.forwardRunStream(ctx, sub, ticker.C, runStreamFeed{
		runID: runID, channel: channel, projectID: run.ProjectID, runProjectOnly: opts.runProjectOnly,
		prefix: sseDataFramePrefix(opts.eventName), response: response,
	})
}

// admitRunStream loads the run the caller may follow. It answers the request
// itself when there is none to stream.
func (s *Server) admitRunStream(w http.ResponseWriter, r *http.Request, runID string, opts sseStreamOptions) (*domain.JobRun, bool) {
	run, err := s.ownedRun(r.Context(), runID)
	if err != nil {
		writeTypedError(w, r, err)
		return nil, false
	}
	s.emitInternalSecretBypassAuditIfProjectless(r.Context(), run.ProjectID, "stream_sse.project_match", "streamSSE", "run", run.ID)
	if opts.rejectIfTerminal && run.Status.IsFinal() {
		respondRunEnded(w, r)
		return nil, false
	}
	return run, true
}

// endUnopenedSSE answers a stream that cannot subscribe: an event stream that says why and ends. It is not an
// error status, after which a browser's EventSource would not connect again when the server has recovered.
func (s *Server) endUnopenedSSE(w http.ResponseWriter, runID, message string) {
	response := s.startSSE(w)
	defer response.finish()
	if err := response.send(func(w io.Writer) error {
		_, err := fmt.Fprintf(w, "event: error\ndata: {\"error\":\"%s\"}\n\n", message)
		return err
	}); err != nil {
		slog.Warn("failed to write SSE error", fieldRunID, runID, fieldError, err)
	}
}

// runGoesOn reads the run again after the subscription: an end before it was sent to nobody and is not sent
// again. It answers the request itself when the run has ended. It does not use the status read model, which
// answers from its copy when the database cannot.
func (s *Server) runGoesOn(w http.ResponseWriter, r *http.Request, runID string) bool {
	run, err := s.tenantRun(r.Context(), runID)
	if err != nil {
		writeTypedError(w, r, lookupError(err, store.ErrRunNotFound, "run not found", "failed to get run"))
		return false
	}
	if run.Status.IsFinal() {
		respondRunEnded(w, r)
		return false
	}
	return true
}

func respondRunEnded(w http.ResponseWriter, r *http.Request) {
	respondError(w, r, http.StatusGone, "run already in terminal state")
}

// runStreamFeed is what one client of a run's stream is sent.
type runStreamFeed struct {
	runID          string
	channel        string
	projectID      string
	runProjectOnly bool
	prefix         []byte
	response       sseResponse
}

// forwardRunStream sends the channel's messages until the client, the server or
// the subscription ends the stream.
func (s *Server) forwardRunStream(ctx context.Context, sub *pubsub.Subscription, keepalive <-chan time.Time, feed runStreamFeed) {
	var gapEnd <-chan time.Time
	key := s.streamKeyOf(ctx)
	defer key.stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.streamsDone:
			return
		case <-key.due():
			if !key.works(ctx) {
				return
			}
		case <-sub.Reconnected():
			gapEnd = armSSEGap(gapEnd)
		case <-sub.Overflowed():
			gapEnd = armSSEGap(gapEnd)
		case <-gapEnd:
			// Nothing replays what was lost; a reconnecting client reads the
			// state again.
			return
		case msg, ok := <-sub.Ch:
			if !ok || !feed.forward(msg) {
				return
			}
		case <-keepalive:
			if !feed.keepAlive() {
				return
			}
		}
	}
}

// armSSEGap starts the end of a stream with a gap: a reconnect to Redis, or
// messages it did not read in time. A later gap does not push the end back.
func armSSEGap(gapEnd <-chan time.Time) <-chan time.Time {
	if gapEnd != nil {
		return gapEnd
	}
	return sseGapDelay()
}

func (f runStreamFeed) forward(msg []byte) bool {
	if f.runProjectOnly && namesAnotherProject(msg, f.projectID) {
		return true
	}
	if err := f.response.send(func(w io.Writer) error { return writeSSEDataFrame(w, f.prefix, msg) }); err != nil {
		slog.Debug("failed to write SSE data", fieldRunID, f.runID, "channel", f.channel, fieldError, err)
		return false
	}
	return true
}

func (f runStreamFeed) keepAlive() bool {
	if err := f.response.send(writeSSEKeepaliveFrame); err != nil {
		slog.Debug("failed to write SSE keepalive", fieldRunID, f.runID, "channel", f.channel, fieldError, err)
		return false
	}
	return true
}

// startSSE opens an event stream response.
func (s *Server) startSSE(w http.ResponseWriter) sseResponse {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	return s.newSSEResponse(w)
}

func (s *Server) sseMaxDuration() time.Duration {
	if s.config.SSEMaxConnDuration <= 0 {
		return defaultStreamMaxDuration
	}
	return s.config.SSEMaxConnDuration
}

func (s *Server) sseKeepalive() time.Duration {
	if s.config.SSEKeepaliveInterval <= 0 {
		return defaultStreamKeepalive
	}
	return s.config.SSEKeepaliveInterval
}

func (s *Server) handleRunStream(w http.ResponseWriter, r *http.Request) {
	s.streamSSE(w, r, sseStreamOptions{
		channel:          domain.RunStreamChannel("%s"),
		rejectIfTerminal: true,
		runProjectOnly:   true,
	})
}

// handleRunLogStream subscribes to the worker:log:<runID> pub/sub channel and
// forwards structured log lines from a worker-mode run to the HTTP client via
// SSE (text/event-stream). For HTTP-mode runs the channel will simply have no
// messages and the SSE connection will idle until the run completes.
func (s *Server) handleRunLogStream(w http.ResponseWriter, r *http.Request) {
	s.streamSSE(w, r, sseStreamOptions{
		channel:   "worker:log:%s",
		eventName: "log",
	})
}

// handleRunChunkStream forwards run stream chunks to frontend consumers via SSE.
func (s *Server) handleRunChunkStream(w http.ResponseWriter, r *http.Request) {
	s.streamSSE(w, r, sseStreamOptions{
		channel:          "run_stream:%s",
		rejectIfTerminal: true,
	})
}
