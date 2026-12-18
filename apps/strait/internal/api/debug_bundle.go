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

// handleReadDebugBundle sends the debug bundle of a job, workflow or pipeline run.
//
// The bundle is written to a temporary file first. So a part that fails to load is an error answer and
// never half a bundle, a slow client holds no snapshot open, and the length of the answer tells a client
// whether all of it arrived. The file holds only what the reader may see.
func (s *Server) handleReadDebugBundle(w http.ResponseWriter, r *http.Request) {
	ctx, runID := r.Context(), chi.URLParam(r, "runID")
	scope, err := s.debugBundleScope(ctx, runID)
	if err != nil {
		writeTypedError(w, r, err)
		return
	}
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
	if err := s.writeDebugBundle(ctx, file, scope, runID); err != nil {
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
		slog.WarnContext(ctx, "debug bundle not sent whole", fieldRunID, runID, fieldError, err)
	}
}

func (s *Server) writeDebugBundle(ctx context.Context, file io.Writer, scope store.TenantScope, runID string) error {
	ctx, cancel := context.WithTimeout(ctx, debugBundleReadTimeout)
	defer cancel()
	out := bufio.NewWriterSize(file, 64<<10)
	err := s.runStore().ReadDebugBundle(ctx, scope, runID, func(parts *store.DebugBundleParts) error {
		// A bundle that cannot be redacted, as when the key store does not open the secrets of the
		// project, never gets here.
		redactor, err := debug.NewRedactor(debug.Policy{
			Reader:       debug.ReaderProject,
			Key:          parts.Redaction.Key,
			HiddenFields: parts.Redaction.HiddenFields,
			Sealed:       parts.Redaction.Sealed,
		})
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
// A run of another project or environment costs the same reads and gets the same answer as none at all.
//
// The id can be that of a pipeline run, which the routes of pipeline runs give only to a caller with
// pipelines:read whose environment covers the run. The same holds here, on top of runs:read.
func (s *Server) debugBundleScope(ctx context.Context, runID string) (store.TenantScope, error) {
	run, err := s.tenantRun(ctx, runID)
	if err == nil && run != nil {
		if projectIDFromContext(ctx) != "" && requireProjectMatch(ctx, run.ProjectID) != nil {
			return nil, huma.Error404NotFound("run not found")
		}
		return requestScopeIn(ctx, run.ProjectID)
	}
	if err != nil && !errors.Is(err, store.ErrRunNotFound) {
		return nil, internalError("failed to get run", err)
	}
	pipelineRun, err := s.findPipelineRun(ctx, runID)
	if err != nil {
		return nil, lookupError(err, store.ErrPipelineRunNotFound, "run not found", "failed to get run")
	}
	if err := s.startTargets().CheckPipelineRunRead(ctx, accessActor(ctx), pipelineRun); err != nil {
		return nil, startEnvironmentError(err, "run not found")
	}
	if !s.hasProjectPermission(ctx, domain.ScopePipelinesRead) {
		return nil, huma.Error403Forbidden("insufficient permissions: requires " + domain.ScopePipelinesRead)
	}
	return requestScopeIn(ctx, pipelineRun.ProjectID)
}
