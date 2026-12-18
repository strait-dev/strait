package api

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/debug"
	"strait/internal/domain"
	"strait/internal/store"
)

// debugBundleReadTimeout bounds how long the snapshot of one bundle stays open.
const debugBundleReadTimeout = time.Minute

// GetDebugBundleInput is the typed input for getting a debug bundle.
type GetDebugBundleInput struct {
	RunID string `path:"runID"`
}

// GetDebugBundleOutput is the typed output for getting a debug bundle.
type GetDebugBundleOutput struct {
	Body *domain.DebugBundle
}

// debugBundleRead is one read of a debug bundle that the caller may make.
type debugBundleRead struct {
	scope store.TenantScope
	runID string
	// policy names the reader. What the project hides is added when the bundle is read.
	policy debug.Policy
	// beforeSend runs when the bundle is read and nothing of it is sent. Its error is the answer.
	beforeSend func(ctx context.Context) error
}

// handleReadDebugBundle sends the debug bundle of a run to the project. Staff of the operator read it with a
// support grant, so the management secret they hold opens none.
func (s *Server) handleReadDebugBundle(w http.ResponseWriter, r *http.Request) {
	ctx, runID := r.Context(), chi.URLParam(r, "runID")
	if isInternalCaller(ctx) {
		writeTypedError(w, r, huma.Error404NotFound("run not found"))
		return
	}
	scope, err := s.debugBundleScope(ctx, runID)
	if err != nil {
		writeTypedError(w, r, err)
		return
	}
	s.sendDebugBundle(w, r, debugBundleRead{scope: scope, runID: runID, policy: debug.Policy{Reader: debug.ReaderProject}})
}

// sendDebugBundle sends the debug bundle of a job, workflow or pipeline run.
//
// The bundle is written to a temporary file first. So a part that fails to load is an error answer and
// never half a bundle, a slow client holds no snapshot open, and the length of the answer tells a client
// whether all of it arrived. The file holds only what the reader may see.
func (s *Server) sendDebugBundle(w http.ResponseWriter, r *http.Request, read debugBundleRead) {
	ctx := r.Context()
	file, err := os.CreateTemp("", "strait-debug-bundle-*")
	if err != nil {
		writeTypedError(w, r, internalError("failed to prepare debug bundle", err))
		return
	}
	defer func() { _ = file.Close() }()
	// The file has no name from here on, so a process that dies leaves nothing of it behind.
	if err := os.Remove(file.Name()); err != nil {
		writeTypedError(w, r, internalError("failed to prepare debug bundle", err))
		return
	}
	if err := s.writeDebugBundle(ctx, file, read); err != nil {
		writeTypedError(w, r, lookupError(err, store.ErrRunNotFound, "run not found", "failed to get debug bundle"))
		return
	}
	size, err := file.Seek(0, io.SeekCurrent)
	if err == nil {
		_, err = file.Seek(0, io.SeekStart)
	}
	if err != nil {
		writeTypedError(w, r, internalError("failed to read debug bundle", err))
		return
	}
	if read.beforeSend != nil {
		if err := read.beforeSend(ctx); err != nil {
			writeTypedError(w, r, err)
			return
		}
	}

	// What is left needs no database.
	releaseDBAdmission(w)
	valueDeadline(w)
	header := w.Header()
	header.Set("Content-Type", mediaTypeJSON)
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Cache-Control", "private, no-store")
	header.Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
	// The server closes a connection whose answer stops short of its length.
	if _, err := io.Copy(w, file); err != nil {
		slog.WarnContext(ctx, "debug bundle not sent whole", fieldRunID, read.runID, fieldError, err)
	}
}

func (s *Server) writeDebugBundle(ctx context.Context, file io.Writer, read debugBundleRead) error {
	ctx, cancel := context.WithTimeout(ctx, debugBundleReadTimeout)
	defer cancel()
	out := bufio.NewWriterSize(file, 64<<10)
	err := s.runStore().ReadDebugBundle(ctx, read.scope, read.runID, func(parts *store.DebugBundleParts) error {
		// A bundle that cannot be redacted, as when the key store does not open the secrets of the
		// project, never gets here.
		policy := read.policy
		policy.Key, policy.HiddenFields, policy.Sealed = parts.Redaction.Key, parts.Redaction.HiddenFields, parts.Redaction.Sealed
		redactor, err := debug.NewRedactor(policy)
		if err != nil {
			return err
		}
		return debug.WriteBundle(out, parts, redactor)
	})
	if err != nil {
		return err
	}
	if err := out.Flush(); err != nil {
		return fmt.Errorf("write debug bundle: %w", err)
	}
	return nil
}

// debugBundleScope is the scope to read the bundle of a run in, or the refusal of a caller that may not.
//
// The id can be that of a pipeline run, which the routes of pipeline runs give only to a caller with
// pipelines:read. The same holds here, on top of runs:read.
func (s *Server) debugBundleScope(ctx context.Context, runID string) (store.TenantScope, error) {
	run, err := s.findBundleRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	if run.pipeline != nil && !s.hasProjectPermission(ctx, domain.ScopePipelinesRead) {
		return nil, huma.Error403Forbidden("insufficient permissions: requires " + domain.ScopePipelinesRead)
	}
	return requestScopeIn(ctx, run.projectID)
}

// bundleRun is what is known of a run before its bundle is read.
type bundleRun struct {
	projectID string
	// pipeline is the run of a pipeline, nil for every other kind.
	pipeline *domain.PipelineRun
}

// findBundleRun finds the run of a bundle in the project and the environment of the caller. A run of
// another one costs the same reads and gets the same answer as none at all.
func (s *Server) findBundleRun(ctx context.Context, runID string) (bundleRun, error) {
	run, err := s.tenantRun(ctx, runID)
	if err == nil && run != nil {
		if requireProjectMatch(ctx, run.ProjectID) != nil {
			return bundleRun{}, huma.Error404NotFound("run not found")
		}
		return bundleRun{projectID: run.ProjectID}, nil
	}
	if err != nil && !errors.Is(err, store.ErrRunNotFound) {
		return bundleRun{}, internalError("failed to get run", err)
	}
	pipelineRun, err := s.findPipelineRun(ctx, runID)
	if err != nil {
		return bundleRun{}, lookupError(err, store.ErrPipelineRunNotFound, "run not found", "failed to get run")
	}
	if err := s.startTargets().CheckPipelineRunRead(ctx, accessActor(ctx), pipelineRun); err != nil {
		return bundleRun{}, startEnvironmentError(err, "run not found")
	}
	return bundleRun{projectID: pipelineRun.ProjectID, pipeline: pipelineRun}, nil
}
