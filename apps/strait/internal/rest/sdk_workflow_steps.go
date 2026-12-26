package rest

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	straitcrypto "strait/internal/crypto"
	"strait/internal/workflows"
)

// WorkflowStepRoutes answers the step routes of workflow runs. The workflows module implements them, with the
// check of the call token and of the protocol version.
type WorkflowStepRoutes interface {
	Save(w http.ResponseWriter, r *http.Request)
	Read(w http.ResponseWriter, r *http.Request)
}

// projectLimitedRoutes is step routes that count each request in the rate limit of the run's project once they
// have read the call token. *workflows.StepRoutes is one.
type projectLimitedRoutes interface {
	SetProjectLimit(limit workflows.ProjectLimit)
}

var _ projectLimitedRoutes = (*workflows.StepRoutes)(nil)

// SetWorkflowStepRoutes serves the step routes of workflow runs. It is called before the server serves; without
// it those routes answer 503. Routes that read the project from their token are given the project's rate limit,
// which the other SDK routes take from projectRateLimit after runTokenAuth.
func (s *Server) SetWorkflowStepRoutes(routes WorkflowStepRoutes) {
	if limited, ok := routes.(projectLimitedRoutes); ok {
		limited.SetProjectLimit(s.limitWorkflowStep)
	}
	s.workflowSteps = routes
}

// The step routes do not use runTokenAuth: the token of a call names the project, the environment and the claim,
// and the save statement checks all three against the attempt row it locks, so a save costs no read of the run
// before it.

// stepRunParam is the path parameter in which the workflows module looks for the run that the token has to name.
const stepRunParam = "runID"

// nameStepRun gives the run of the path the name that the workflows module reads. Without it that module finds no
// run in the path and refuses every token.
func nameStepRun(r *http.Request) *http.Request {
	if rctx := chi.RouteContext(r.Context()); rctx != nil {
		rctx.URLParams.Add(stepRunParam, rctx.URLParam(pathParamRunID))
	}
	return r
}

func (s *Server) handleSaveWorkflowSteps(w http.ResponseWriter, r *http.Request) {
	if s.workflowSteps == nil {
		respondError(w, r, http.StatusServiceUnavailable, "workflows are not served here")
		return
	}
	s.workflowSteps.Save(w, nameStepRun(r))
}

func (s *Server) handleReadWorkflowSteps(w http.ResponseWriter, r *http.Request) {
	if s.workflowSteps == nil {
		respondError(w, r, http.StatusServiceUnavailable, "workflows are not served here")
		return
	}
	s.workflowSteps.Read(w, nameStepRun(r))
}

// workflowStepTokenBeforePath keeps the order of the SDK plane on the step routes: a valid token that names
// another run is refused with 403 before a malformed run id in the path is refused with 400, so the answer does
// not tell a caller without the run's token how the path was read. Only a path id that is no UUID is looked at
// here, so a well-formed save parses its token once, in the handler. A missing or invalid token is left to the
// path check and then to the handler.
func (s *Server) workflowStepTokenBeforePath(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.txPool == nil {
			next.ServeHTTP(w, r)
			return
		}
		if _, ok := canonicalPathID(r, pathParamRunID, chi.URLParam(r, pathParamRunID)); ok {
			next.ServeHTTP(w, r)
			return
		}
		raw, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if found && raw != "" {
			if claims, err := straitcrypto.ParseRunToken(s.config.JWTSigningKey, raw, s.authNow); err == nil && claims.Subject != "" {
				refuseRunToken(w, r, http.StatusForbidden, "token does not match run ID")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// workflowSaveDoc and the types below describe the step routes in the OpenAPI document. The schemas of the
// protocol, in protocol/workflow/v1/schemas, are the full definition.
type workflowSaveDoc struct {
	Met   *int              `json:"met,omitempty" doc:"The rows of the journal the code met, in the first save of a call only"`
	Seen  int               `json:"seen,omitempty" doc:"The number of the last resolved wait the client heard of"`
	Steps []json.RawMessage `json:"steps" doc:"1 to 100 steps, see save-request.json"`
}

type workflowSaveReplyDoc struct {
	Saved    []json.RawMessage `json:"saved" doc:"Each step as it is in the journal now, in order"`
	Resolved []json.RawMessage `json:"resolved,omitempty" doc:"Waits that resolved since seen"`
	Seen     int               `json:"seen,omitempty"`
	More     bool              `json:"more,omitempty" doc:"More waits resolved than fit; read them with GET ?seen="`
	Pause    bool              `json:"pause,omitempty" doc:"A person paused the run: end the call"`
}

type workflowStepsPageDoc struct {
	Steps []json.RawMessage `json:"steps"`
	Next  string            `json:"next,omitempty" doc:"The key after which the next page starts"`
	Seen  int               `json:"seen,omitempty"`
	More  bool              `json:"more,omitempty"`
}

type workflowSaveStepsInput struct {
	RunID string `path:"run_id" doc:"Run ID"`
	Body  workflowSaveDoc
}

type workflowSaveStepsOutput struct{ Body workflowSaveReplyDoc }

type workflowReadStepsInput struct {
	RunID string `path:"run_id" doc:"Run ID"`
	After string `query:"after" doc:"The next key of the page before"`
	Of    string `query:"of" enum:"parent" doc:"Read the journal of the run whose cleanups this run carries out. Only for the token of a cleanup call"`
	Seen  int    `query:"seen" doc:"Read the waits that resolved after this number instead of a page"`
}

type workflowReadStepsOutput struct{ Body workflowStepsPageDoc }
