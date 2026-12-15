package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/workflows"
)

// WorkflowStepSaver saves and reads the steps of a call of a workflow run.
type WorkflowStepSaver interface {
	Save(ctx context.Context, caller workflows.Caller, req *workflows.SaveRequest) (*workflows.SaveReply, error)
	ReadSteps(ctx context.Context, caller workflows.Caller, after string, seen *int) (*workflows.StepsPage, error)
}

var _ WorkflowStepSaver = (*workflows.Saver)(nil)

const (
	headerStraitProtocol = "Strait-Protocol"
	workflowStepsPath    = "/runs/{runID}/steps"
)

// mountWorkflowStepRoutes adds the step routes of workflow runs under /sdk/v1. They do not use runTokenAuth: the
// token of a call names the project, the environment and the claim, and the save statement checks all three
// against the attempt row it locks, so a save costs no read of the run before it.
func (s *Server) mountWorkflowStepRoutes(r chi.Router) {
	r.With(s.sdkResponseHeaders).Post(workflowStepsPath, s.handleWorkflowSaveSteps)
	r.With(s.sdkResponseHeaders).Get(workflowStepsPath, s.handleWorkflowReadSteps)
}

func (s *Server) handleWorkflowSaveSteps(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.workflowCaller(w, r)
	if !ok {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, workflows.MaxSaveBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeWorkflowError(w, r, &workflows.ProtocolError{Code: workflows.CodeTooLarge, Message: "a save has at most 1 MiB"})
			return
		}
		writeWorkflowError(w, r, &workflows.ProtocolError{Code: workflows.CodeBadRequest, Message: "the body could not be read"})
		return
	}
	var req workflows.SaveRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeWorkflowError(w, r, &workflows.ProtocolError{Code: workflows.CodeBadRequest, Message: "the body is not a save"})
		return
	}
	reply, err := s.workflowSteps.Save(r.Context(), caller, &req)
	if err != nil {
		writeWorkflowError(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, reply)
}

func (s *Server) handleWorkflowReadSteps(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.workflowCaller(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	var seen *int
	if text := query.Get("seen"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil {
			writeWorkflowError(w, r, &workflows.ProtocolError{Code: workflows.CodeBadRequest, Field: "seen", Message: "seen is not a number"})
			return
		}
		seen = &n
	}
	page, err := s.workflowSteps.ReadSteps(r.Context(), caller, query.Get("after"), seen)
	if err != nil {
		writeWorkflowError(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, page)
}

// workflowCaller checks the run token of a call and the protocol version, and answers the request when either is
// refused. The run in the path must be the run of the token.
func (s *Server) workflowCaller(w http.ResponseWriter, r *http.Request) (workflows.Caller, bool) {
	w.Header().Set(headerStraitProtocol, workflows.ProtocolVersion)
	if s.workflowSteps == nil {
		writeWorkflowError(w, r, &workflows.ProtocolError{Code: workflows.CodeUnavailable, Message: "workflows are not served here"})
		return workflows.Caller{}, false
	}
	if perr := checkProtocolHeader(r.Header.Get(headerStraitProtocol)); perr != nil {
		writeWorkflowError(w, r, perr)
		return workflows.Caller{}, false
	}
	auth := r.Header.Get("Authorization")
	raw, found := strings.CutPrefix(auth, "Bearer ")
	if !found || raw == "" {
		recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
		writeWorkflowError(w, r, &workflows.ProtocolError{Code: workflows.CodeAuthentication, Message: "missing or invalid authorization header"})
		return workflows.Caller{}, false
	}
	token, err := workflows.ParseCallToken(s.config.JWTSigningKey, raw, s.authNow)
	if err != nil {
		recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
		writeWorkflowError(w, r, &workflows.ProtocolError{Code: workflows.CodeAuthentication, Message: "invalid run token"})
		return workflows.Caller{}, false
	}
	// requireUUIDPath has turned a public run id into the UUID the token names.
	if chi.URLParam(r, pathParamRunID) != token.Subject {
		recordAuthDecision(r.Context(), fieldJWT, fieldFailure)
		writeWorkflowError(w, r, &workflows.ProtocolError{Code: workflows.CodeForbidden, Message: "token does not match run ID"})
		return workflows.Caller{}, false
	}
	recordAuthDecision(r.Context(), fieldJWT, fieldSuccess)
	if token.IssuedAt != nil {
		recordAuthTokenAge(r.Context(), fieldJWT, token.IssuedAt.Time)
	}
	return token.Caller(), true
}

// checkProtocolHeader admits a request of protocol 1.x or one that names none.
func checkProtocolHeader(version string) *workflows.ProtocolError {
	if version == "" || version == workflows.ProtocolVersion {
		return nil
	}
	major, minor, ok := strings.Cut(version, ".")
	majorN, errMajor := strconv.Atoi(major)
	minorN, errMinor := strconv.Atoi(minor)
	if !ok || errMajor != nil || errMinor != nil {
		return &workflows.ProtocolError{Code: workflows.CodeBadRequest, Field: headerStraitProtocol, Message: "the protocol version is not major.minor"}
	}
	if majorN > 1 || (majorN == 1 && minorN > 0) {
		return &workflows.ProtocolError{Code: workflows.CodeServerOlder, Message: "this server speaks protocol " + workflows.ProtocolVersion}
	}
	return &workflows.ProtocolError{Code: workflows.CodeUpgradeRequired, Message: "this server speaks protocol " + workflows.ProtocolVersion}
}

// writeWorkflowError answers with the error document of the protocol. An error that is no refusal is logged and
// answered as a server error, which the client retries with the same save.
func writeWorkflowError(w http.ResponseWriter, r *http.Request, err error) {
	var perr *workflows.ProtocolError
	if !errors.As(err, &perr) {
		slog.ErrorContext(r.Context(), "workflow step route failed", "error", err)
		perr = &workflows.ProtocolError{Code: workflows.CodeInternal, Message: "internal error"}
	}
	if perr.RetryAfterMs > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt((perr.RetryAfterMs+999)/1000, 10))
	}
	respondJSON(w, perr.Status(), perr.Body(requestIDOf(r)))
}

type workflowSaveStepsInput struct {
	RunID string `path:"runID" doc:"Run ID"`
	Body  workflows.SaveRequest
}

type workflowSaveStepsOutput struct{ Body workflows.SaveReply }

type workflowReadStepsInput struct {
	RunID string `path:"runID" doc:"Run ID"`
	After string `query:"after" doc:"The next key of the page before"`
	Seen  int    `query:"seen" doc:"Read the waits that resolved after this number instead of a page"`
}

type workflowReadStepsOutput struct{ Body workflows.StepsPage }

// registerWorkflowStepOps documents the step routes of workflow runs.
func registerWorkflowStepOps(api huma.API) {
	const path = "/sdk/v1" + workflowStepsPath
	huma.Register(api, huma.Operation{
		OperationID: "sdk-save-workflow-steps", Method: http.MethodPost, Path: path,
		Summary:     "Save steps of a workflow run",
		Description: "Saves 1 to 100 steps of the call that holds the run, at most 1 MiB, all or none, and answers with each row as it is now. The client goes on with the saved row, not with what it sent. Only the claim of the token may save, inside its project and environment.",
		Tags:        []string{tagSDK},
		Security:    []map[string][]string{{securitySchemeBearer: {}}},
		Errors:      []int{400, 401, 403, 404, 409, 410, 413, 422, 429, 500, 503},
	}, func(_ context.Context, _ *workflowSaveStepsInput) (*workflowSaveStepsOutput, error) {
		return nil, nil //nolint:nilnil // doc-only stub
	})
	huma.Register(api, huma.Operation{
		OperationID: "sdk-read-workflow-steps", Method: http.MethodGet, Path: path,
		Summary:     "Read the journal of a workflow run",
		Description: "Returns a page of the journal of the run, at most 1 MiB, after the key in after. With seen, returns the waits that resolved after that number instead.",
		Tags:        []string{tagSDK},
		Security:    []map[string][]string{{securitySchemeBearer: {}}},
		Errors:      []int{400, 401, 403, 404, 500, 503},
	}, func(_ context.Context, _ *workflowReadStepsInput) (*workflowReadStepsOutput, error) {
		return nil, nil //nolint:nilnil // doc-only stub
	})
}
