package rest

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// runJournalAPI is the journal of a workflow run for a caller that replays the run on other code, as a check before a
// deploy does. A call of the run reads the same journal with its call token.
type runJournalAPI struct{ s *Server }

func (a runJournalAPI) register(t *Table) {
	Add(t, Op[GetRunJournalInput, GetRunJournalOutput]{
		ID: "get-run-journal", Method: http.MethodGet, Path: "/v2/runs/{run_id}/journal",
		Summary: "Read the journal of a workflow run", Tag: tagRuns,
		Description: "Returns a page of the steps that the code of a workflow run saved, in the form a call of the run carries them, so that a tool can replay the run on other code. A page ends at about 1 MiB of results; read the next one with after. A run of another kind gets 422. To show steps to a person, list the steps of the run.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: a.read,
	})

	Add(t, Op[readRunValueInput, downloadRunValueOutput]{
		ID: "download-run-value", Method: http.MethodGet, Path: "/v2/runs/{run_id}/values/{value_id}",
		Summary: "Download a large value of a workflow run", Tag: tagRuns,
		Description: "Streams a value that the journal of a workflow run names in result_ref. The id is the last part of the key of the reference. It needs runs:read, as the run does. A response shorter than its Content-Length failed the check of its hash.",
		Plane:       PlaneDownload, Permission: Needs(domain.PermissionRunsRead),
		Status:  http.StatusOK,
		Answers: []string{mediaTypeBytes},
		Errors:  []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeRateLimited, CodeInternalError, CodeNotImplemented, CodeServiceUnavailable},
		Serve:   a.value,
	})
}

// RunJournal is one page of the journal of a workflow run, in the form a call carries it.
type RunJournal struct {
	Steps []workflows.JournalStep `json:"steps" doc:"The saved steps, in the order of their keys, which is not the order they ran in"`
	Next  string                  `json:"next,omitempty" doc:"The key after which the next page starts. Absent on the last page"`
}

type GetRunJournalInput struct {
	RunID string `path:"run_id"`
	After string `query:"after" doc:"The next key of the page before"`
}

type GetRunJournalOutput struct{ Body RunJournal }

func (a runJournalAPI) read(ctx context.Context, input *GetRunJournalInput) (*GetRunJournalOutput, error) {
	run, err := a.s.ownedRunOfKind(ctx, input.RunID, domain.RunKindWorkflow)
	if err != nil {
		return nil, err
	}
	journal, err := areaStoreOf[workflows.JournalReader](a.s.store)
	if err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(run.ProjectID)
	if err != nil {
		return nil, err
	}
	page, err := workflows.ReadJournalPage(ctx, journal, scope, run.ID, input.After)
	if refusal, ok := errors.AsType[*workflows.ProtocolError](err); ok {
		return nil, huma.Error400BadRequest(refusal.Message)
	}
	if err != nil {
		return nil, internalError("failed to read the journal of the run", err)
	}
	return &GetRunJournalOutput{Body: RunJournal{Steps: page.Steps, Next: page.Next}}, nil
}

type readRunValueInput struct {
	RunID   string `path:"run_id" doc:"Run ID"`
	ValueID string `path:"value_id" doc:"The last part of the key of the reference"`
}

// value streams a value of a run to a caller that may read the run. The run is the reader of the value,
// so a value of another run is not found, the same as one that does not exist.
func (a runJournalAPI) value(w http.ResponseWriter, r *http.Request) {
	run, err := a.s.ownedRunOfKind(r.Context(), chi.URLParam(r, pathParamRunID), domain.RunKindWorkflow)
	if err != nil {
		writeTypedError(w, r, err)
		return
	}
	releaseDBAdmission(w)
	ctx, cancel := context.WithDeadline(r.Context(), valueDeadline(w))
	defer cancel()
	owner := store.RunValueOwner(run.ProjectID, run.ID)
	ref, err := a.s.values.Resolve(ctx, owner, store.BigValueKey(owner.ProjectID, chi.URLParam(r, "value_id")))
	if err != nil {
		writeTypedError(w, r, valueAPIError(err, "failed to read value"))
		return
	}
	w.Header().Set("Content-Disposition", `attachment; filename="run-`+run.ID+`-value.json"`)
	a.s.sendValue(ctx, w, r, owner, ref)
}
