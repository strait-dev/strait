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
	// already in a terminal state at handler entry. Log streams skip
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
func writeSSEDataFrame(w io.Writer, framePrefix []byte, msg []byte) error {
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

	run, err := s.getRunForAccess(r.Context(), runID)
	if err != nil {
		writeTypedError(w, r, err)
		return
	}
	s.emitInternalSecretBypassAuditIfProjectless(r.Context(), run.ProjectID, "stream_sse.project_match", "streamSSE", "run", run.ID)
	if opts.rejectIfTerminal && run.Status.IsFinal() {
		respondError(w, r, http.StatusGone, "run already in terminal state")
		return
	}

	if !s.acquireSSEConn(run.ProjectID) {
		respondError(w, r, http.StatusServiceUnavailable, "too many SSE connections")
		return
	}
	defer s.releaseSSEConn(run.ProjectID)

	flusher, ok := w.(http.Flusher)
	if !ok {
		respondError(w, r, http.StatusInternalServerError, "streaming not supported")
		return
	}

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

	if s.pubsub == nil {
		slog.Error("pubsub not configured", "run_id", runID, "channel", opts.channel)
		if _, err := fmt.Fprintf(w, "event: error\ndata: {\"error\":\"streaming not available\"}\n\n"); err != nil {
			slog.Warn("failed to write SSE error", "run_id", runID, "error", err)
		}
		flusher.Flush()
		return
	}

	maxDuration := s.config.SSEMaxConnDuration
	if maxDuration <= 0 {
		maxDuration = defaultStreamMaxDuration
	}
	ctx, cancel := context.WithTimeout(r.Context(), maxDuration)
	defer cancel()

	channel := fmt.Sprintf(opts.channel, runID)
	sub, err := s.pubsub.Subscribe(ctx, channel)
	if err != nil {
		slog.Error("failed to subscribe", "run_id", runID, "channel", channel, "error", err)
		if _, err := fmt.Fprintf(w, "event: error\ndata: {\"error\":\"failed to subscribe\"}\n\n"); err != nil {
			slog.Warn("failed to write SSE subscribe error", "run_id", runID, "error", err)
		}
		flusher.Flush()
		return
	}
	defer sub.Close()

	keepalive := s.config.SSEKeepaliveInterval
	if keepalive <= 0 {
		keepalive = defaultStreamKeepalive
	}
	ticker := time.NewTicker(keepalive)
	defer ticker.Stop()

	dataPrefix := sseDataFramePrefix(opts.eventName)

	var gapEnd <-chan time.Time
	// A gap is a reconnect to Redis or messages this stream did not read in
	// time. A later one does not push back the end.
	gap := func() {
		if gapEnd == nil {
			gapEnd = sseGapDelay()
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.streamsDone:
			return
		case <-sub.Reconnected():
			gap()
		case <-sub.Overflowed():
			gap()
		case <-gapEnd:
			// Nothing replays what was lost; a reconnecting client reads the
			// state again.
			return
		case msg, ok := <-sub.Ch:
			if !ok {
				return
			}
			if opts.runProjectOnly && namesAnotherProject(msg, run.ProjectID) {
				continue
			}
			if err := response.send(func(w io.Writer) error { return writeSSEDataFrame(w, dataPrefix, msg) }); err != nil {
				slog.Debug("failed to write SSE data", "run_id", runID, "channel", channel, "error", err)
				return
			}
		case <-ticker.C:
			if err := response.send(writeSSEKeepaliveFrame); err != nil {
				slog.Debug("failed to write SSE keepalive", "run_id", runID, "channel", channel, "error", err)
				return
			}
		}
	}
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
