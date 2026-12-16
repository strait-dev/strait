package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
)

// HeaderProtocol names the protocol version of a request and of its answer.
const HeaderProtocol = "Strait-Protocol"

// StepStore saves and reads the steps of a call. *Saver is one.
type StepStore interface {
	Save(ctx context.Context, caller Caller, req *SaveRequest) (*SaveReply, error)
	ReadSteps(ctx context.Context, caller Caller, after string, seen *int) (*StepsPage, error)
}

var _ StepStore = (*Saver)(nil)

// StepRoutes answers POST and GET /sdk/v1/runs/{runID}/steps. They need no read of the run before the save: the
// token of a call names the project, the environment and the claim, and the save statement checks all three
// against the attempt row it locks.
type StepRoutes struct {
	steps    StepStore
	tokenKey string
	now      func() time.Time
	limit    ProjectLimit
}

// ProjectLimit counts a request of the step routes in the rate limit of the run's project, once the call token has
// named that project. It returns how long the caller waits when the request is refused, and an error when the
// limit cannot be read, which refuses the request too.
type ProjectLimit func(ctx context.Context, r *http.Request, projectID string) (time.Duration, error)

// NewStepRoutes returns the step routes over steps, checking call tokens signed with tokenKey.
func NewStepRoutes(steps StepStore, tokenKey string) *StepRoutes {
	return &StepRoutes{steps: steps, tokenKey: tokenKey, now: time.Now}
}

// SetProjectLimit counts every request with a valid call token in limit before it reaches the store. The server
// sets it when it mounts the routes; without it no request is counted.
func (h *StepRoutes) SetProjectLimit(limit ProjectLimit) { h.limit = limit }

// Save answers a save.
func (h *StepRoutes) Save(w http.ResponseWriter, r *http.Request) {
	caller, ok := h.caller(w, r)
	if !ok {
		return
	}
	body, err := readSaveBody(w, r)
	if err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			writeProtocolError(w, r, refuse(CodeTooLarge, "", "a save has at most 1 MiB"))
			return
		}
		writeProtocolError(w, r, refuse(CodeBadRequest, "", "the body could not be read"))
		return
	}
	var req SaveRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeProtocolError(w, r, refuse(CodeBadRequest, "", "the body is not a save"))
		return
	}
	// Unmarshal checked the whole body, the raw values in it included.
	req.validJSON = true
	reply, err := h.steps.Save(r.Context(), caller, &req)
	if err != nil {
		writeProtocolError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, reply)
}

// readSaveBody reads a body of at most MaxSaveBytes. A body that says its length is read into a buffer of that
// size, once: io.ReadAll grows its buffer by doubling and copied a save of 800 KB about three times.
func readSaveBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	body := http.MaxBytesReader(w, r.Body, MaxSaveBytes)
	if r.ContentLength < 0 {
		return io.ReadAll(body)
	}
	if r.ContentLength > MaxSaveBytes {
		return nil, &http.MaxBytesError{Limit: MaxSaveBytes}
	}
	buf := make([]byte, r.ContentLength)
	if _, err := io.ReadFull(body, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// Read answers a read of the journal, or of the waits that resolved after seen.
func (h *StepRoutes) Read(w http.ResponseWriter, r *http.Request) {
	caller, ok := h.caller(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	if query.Has("of") {
		h.readParent(w, r, caller, query)
		return
	}
	var seen *int
	if text := query.Get("seen"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil {
			writeProtocolError(w, r, refuse(CodeBadRequest, "seen", "seen is not a number"))
			return
		}
		seen = &n
	}
	page, err := h.steps.ReadSteps(r.Context(), caller, query.Get("after"), seen)
	if err != nil {
		writeProtocolError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

// caller checks the protocol version and the token of a call, and answers the request when either is refused.
// The run in the path must be the run of the token; the router has turned a public run id into its UUID.
func (h *StepRoutes) caller(w http.ResponseWriter, r *http.Request) (Caller, bool) {
	w.Header().Set(HeaderProtocol, ProtocolVersion)
	if perr := CheckProtocolHeader(r.Header.Get(HeaderProtocol)); perr != nil {
		writeProtocolError(w, r, perr)
		return Caller{}, false
	}
	raw, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !found || raw == "" {
		writeProtocolError(w, r, refuse(CodeAuthentication, "", "missing or invalid authorization header"))
		return Caller{}, false
	}
	token, err := ParseCallToken(h.tokenKey, raw, h.now)
	if err != nil {
		writeProtocolError(w, r, refuse(CodeAuthentication, "", "invalid run token"))
		return Caller{}, false
	}
	if chi.URLParam(r, "runID") != token.Subject {
		writeProtocolError(w, r, refuse(CodeForbidden, "", "token does not match run ID"))
		return Caller{}, false
	}
	caller := token.Caller()
	if h.limit != nil {
		wait, err := h.limit(r.Context(), r, caller.ProjectID)
		if err != nil {
			slog.ErrorContext(r.Context(), "workflow step rate limit", "error", err)
			writeProtocolError(w, r, refuse(CodeUnavailable, "", "rate limit plan unavailable"))
			return Caller{}, false
		}
		if wait > 0 {
			refusal := refuse(CodeRateLimited, "", "the project is over its rate limit")
			refusal.RetryAfterMs = wait.Milliseconds()
			writeProtocolError(w, r, refusal)
			return Caller{}, false
		}
	}
	return caller, true
}

// CheckProtocolHeader admits a request of protocol 1.0 or one that names none. An older version is told to
// upgrade, and a newer one that this server is older.
func CheckProtocolHeader(version string) *ProtocolError {
	if version == "" || version == ProtocolVersion {
		return nil
	}
	major, minor, ok := strings.Cut(version, ".")
	majorN, errMajor := strconv.Atoi(major)
	minorN, errMinor := strconv.Atoi(minor)
	if !ok || errMajor != nil || errMinor != nil {
		return refuse(CodeBadRequest, HeaderProtocol, "the protocol version is not major.minor")
	}
	if majorN > 1 || (majorN == 1 && minorN > 0) {
		return refuse(CodeServerOlder, "", "this server speaks protocol "+ProtocolVersion)
	}
	return refuse(CodeUpgradeRequired, "", "this server speaks protocol "+ProtocolVersion)
}

// writeProtocolError answers with the error document of the protocol. An error that is no refusal is logged and
// answered as a server error, which the client retries with the same save.
func writeProtocolError(w http.ResponseWriter, r *http.Request, err error) {
	perr, ok := errors.AsType[*ProtocolError](err)
	if !ok {
		slog.ErrorContext(r.Context(), "workflow step route failed", "error", err)
		perr = refuse(CodeInternal, "", "internal error")
	}
	if perr.RetryAfterMs > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt((perr.RetryAfterMs+999)/1000, 10)) //nolint:mnd // Round up to whole seconds.
	}
	writeJSON(w, perr.Status(), perr.Body(chimw.GetReqID(r.Context())))
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Warn("write workflow step answer", "error", err)
	}
}
