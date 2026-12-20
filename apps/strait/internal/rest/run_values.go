package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"

	"strait/internal/domain"
	"strait/internal/store"
)

// RunValues keeps the payloads and results that are too large for the row of a run.
type RunValues interface {
	// Configured reports whether there is object storage. Without it every other method returns
	// store.ErrBlobStoreNotConfigured.
	Configured() bool
	// Put stores body as a value that run uploads.
	Put(ctx context.Context, run store.ValueOwner, size int64, sha256 string, body io.Reader) (domain.ValueRef, error)
	// Save is Put of bytes this server holds.
	Save(ctx context.Context, run store.ValueOwner, data []byte) (domain.ValueRef, error)
	// Resolve returns the reference of the value under key when reader uploaded it or refers to it.
	Resolve(ctx context.Context, reader store.ValueOwner, key string) (domain.ValueRef, error)
	// Open streams a value of reader and never gives all bytes of a wrong one.
	Open(ctx context.Context, reader store.ValueOwner, ref domain.ValueRef) (io.ReadCloser, error)
	Load(ctx context.Context, reader store.ValueOwner, ref domain.ValueRef) ([]byte, error)
	// Copy gives run a value of its own with the bytes of a value of from.
	Copy(ctx context.Context, from, run store.ValueOwner, ref domain.ValueRef) (domain.ValueRef, error)
	// TakeResult makes run keep a value it uploaded, before the run ends with it.
	TakeResult(ctx context.Context, run store.ValueOwner, ref domain.ValueRef) error
}

// noValues stands for the values of a server without object storage.
type noValues struct{}

var _ RunValues = noValues{}

func (noValues) Configured() bool { return false }

func (noValues) Save(context.Context, store.ValueOwner, []byte) (domain.ValueRef, error) {
	return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
}

func (noValues) Put(context.Context, store.ValueOwner, int64, string, io.Reader) (domain.ValueRef, error) {
	return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
}

func (noValues) Resolve(context.Context, store.ValueOwner, string) (domain.ValueRef, error) {
	return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
}

func (noValues) Open(context.Context, store.ValueOwner, domain.ValueRef) (io.ReadCloser, error) {
	return nil, store.ErrBlobStoreNotConfigured
}

func (noValues) Load(context.Context, store.ValueOwner, domain.ValueRef) ([]byte, error) {
	return nil, store.ErrBlobStoreNotConfigured
}

func (noValues) Copy(context.Context, store.ValueOwner, store.ValueOwner, domain.ValueRef) (domain.ValueRef, error) {
	return domain.ValueRef{}, store.ErrBlobStoreNotConfigured
}

func (noValues) TakeResult(context.Context, store.ValueOwner, domain.ValueRef) error {
	return store.ErrBlobStoreNotConfigured
}

func valuesOr(values RunValues) RunValues {
	if values == nil {
		return noValues{}
	}
	return values
}

const (
	// headerValueSHA256 is the lowercase hex SHA-256 of the value in the body.
	headerValueSHA256 = "Strait-Value-Sha256"
	// storeResultTimeout bounds how long the end of a run waits for object storage to take its result.
	storeResultTimeout = 10 * time.Second
	// valueTransferTimeout bounds one upload or read, in place of the timeouts of the server, which
	// are too short for the largest value on a slow line.
	valueTransferTimeout = 5 * time.Minute
)

// runTokenOwner is the run of the request's token. Both ids come from the token and the run's row, so a
// request can name no other.
func runTokenOwner(ctx context.Context) store.ValueOwner {
	runID, _ := ctx.Value(ctxRunIDKey).(string)
	return store.RunValueOwner(projectIDFromContext(ctx), runID)
}

// handleSDKUploadValue stores the body as a value of the run. The bytes pass through this server, which
// hands out no address of the object storage: the token is checked on each request, and no link stays
// good after the run ended. It holds no database connection while the bytes move.
func (s *Server) handleSDKUploadValue(w http.ResponseWriter, r *http.Request) {
	// A chunked body has no size to hold to the limits before the first byte is stored.
	if r.ContentLength < 0 {
		respondError(w, r, http.StatusLengthRequired, "Content-Length is required")
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), valueDeadline(w))
	defer cancel()
	ref, err := s.values.Put(ctx, runTokenOwner(ctx), r.ContentLength, r.Header.Get(headerValueSHA256), r.Body)
	if err != nil {
		writeTypedError(w, r, valueAPIError(err, "failed to store value"))
		return
	}
	respondJSON(w, http.StatusCreated, ref)
}

// handleSDKReadValue streams a value the run uploaded or refers to. A value of another run or project is
// not found, the same as one that does not exist.
func (s *Server) handleSDKReadValue(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithDeadline(r.Context(), valueDeadline(w))
	defer cancel()
	owner := runTokenOwner(ctx)
	ref, err := s.values.Resolve(ctx, owner, store.BigValueKey(owner.ProjectID, chi.URLParam(r, "value_id")))
	if errors.Is(err, store.ErrBlobNotFound) {
		if parent, ok := s.cleanupValueReader(ctx, owner); ok {
			owner = parent
			ref, err = s.values.Resolve(ctx, owner, store.BigValueKey(owner.ProjectID, chi.URLParam(r, "value_id")))
		}
	}
	if err != nil {
		writeTypedError(w, r, valueAPIError(err, "failed to read value"))
		return
	}
	s.sendValue(ctx, w, r, owner, ref)
}

// sendValue streams a value of reader. ctx ends at the deadline of the connection.
func (s *Server) sendValue(ctx context.Context, w http.ResponseWriter, r *http.Request, reader store.ValueOwner, ref domain.ValueRef) {
	body, err := s.values.Open(ctx, reader, ref)
	if err != nil {
		w.Header().Del("Content-Disposition")
		writeTypedError(w, r, valueAPIError(err, "failed to read value"))
		return
	}
	defer body.Close()

	setValueHeaders(w.Header(), ref.Size)
	w.Header().Set(headerValueSHA256, ref.SHA256)
	w.WriteHeader(http.StatusOK)
	// The reader holds the last bytes back until size and hash match. A response that stops short of its
	// length makes the server close the connection, so the client sees that the value is not whole.
	if _, err := io.Copy(w, body); err != nil {
		slog.WarnContext(ctx, "value not sent whole", fieldRunID, reader.ID, fieldError, err)
	}
}

// setValueHeaders describes bytes a customer chose: no browser may guess a type for them and render
// them, and no cache may keep them.
func setValueHeaders(header http.Header, size int64) {
	header.Set("Content-Type", "application/octet-stream")
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Content-Length", strconv.FormatInt(size, 10))
	header.Set("Cache-Control", "private, no-store")
}

func (s *Server) handleReadRunPayload(w http.ResponseWriter, r *http.Request) {
	s.downloadRunValue(w, r, "payload", func(run *domain.Run) (json.RawMessage, *domain.ValueRef) {
		return run.Payload, run.PayloadRef
	})
}

func (s *Server) handleReadRunResult(w http.ResponseWriter, r *http.Request) {
	s.downloadRunValue(w, r, "result", func(run *domain.Run) (json.RawMessage, *domain.ValueRef) {
		if run.Call == nil {
			return nil, nil
		}
		return run.Call.Result, run.Call.ResultRef
	})
}

// downloadRunValue sends the payload or the result of a run to a caller that may read the run, as a file
// that a browser saves and never renders. name says which of the two it is. A value in object storage
// passes through this server: no address of the storage leaves it.
func (s *Server) downloadRunValue(w http.ResponseWriter, r *http.Request, name string, valueOf func(*domain.Run) (json.RawMessage, *domain.ValueRef)) {
	run, err := s.ownedRun(r.Context(), chi.URLParam(r, pathParamRunID))
	if err != nil {
		writeTypedError(w, r, err)
		return
	}
	inline, ref := valueOf(run)
	if ref == nil && len(inline) == 0 {
		respondError(w, r, http.StatusNotFound, "run has no "+name)
		return
	}
	// Object storage may take long to answer, and what is left for the database is one read.
	releaseDBAdmission(w)
	ctx, cancel := context.WithDeadline(r.Context(), valueDeadline(w))
	defer cancel()
	// The id comes from the row, so it holds nothing that could end the quoted name.
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="run-%s-%s.json"`, run.ID, name))
	if ref != nil {
		s.sendValue(ctx, w, r, store.RunValueOwner(run.ProjectID, run.ID), *ref)
		return
	}
	setValueHeaders(w.Header(), int64(len(inline)))
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(inline); err != nil {
		slog.WarnContext(ctx, "value not sent whole", fieldRunID, run.ID, fieldError, err)
	}
}

// valueDeadline gives the connection the time a value may take, and returns when it is over.
func valueDeadline(w http.ResponseWriter) time.Time {
	control := http.NewResponseController(w)
	deadline := time.Now().Add(valueTransferTimeout)
	// A writer without deadlines keeps those of the server.
	_ = control.SetReadDeadline(deadline)
	_ = control.SetWriteDeadline(deadline)
	return deadline
}

// valueAPIError answers for a failed call on a value.
func valueAPIError(err error, failure string) error {
	var tooLarge *domain.PayloadTooLargeError
	var limit *store.BigValueLimitError
	var wrong *store.BigValueIntegrityError
	var unavailable *store.BigValueUnavailableError
	switch {
	case errors.Is(err, store.ErrBlobStoreNotConfigured):
		return &typedAPIError{status: http.StatusNotImplemented, apiError: APIError{
			Code: ErrorCodeNotImplemented, Message: "this server has no object storage, so it takes no large values",
		}}
	case errors.Is(err, store.ErrInvalidBigValue):
		return huma.Error400BadRequest("a value needs a Content-Length of at least 1 and its lowercase hex SHA-256 in " + headerValueSHA256)
	case errors.As(err, &tooLarge):
		return huma.Error413RequestEntityTooLarge(tooLarge.Error())
	case errors.As(err, &limit):
		return triggerRefusal(http.StatusConflict, ErrorCodeLimitExceeded, limit.Error(), "value_limit")
	case errors.As(err, &wrong):
		return huma.Error422UnprocessableEntity("the value does not have the size or the SHA-256 that was given")
	case errors.Is(err, store.ErrBlobNotFound), errors.Is(err, store.ErrInvalidValueOwner):
		return huma.Error404NotFound("value not found")
	case errors.Is(err, store.ErrBigValueExpired):
		return huma.Error409Conflict("the upload took too long and was dropped, upload the value again")
	case errors.Is(err, store.ErrRunNotFound):
		return huma.Error404NotFound("run not found")
	case errors.As(err, &unavailable):
		return &typedAPIError{status: http.StatusServiceUnavailable, cause: err, headers: map[string]string{headerRetryAfter: "5"}, apiError: APIError{
			Code: ErrorCodeServiceUnavailable, Message: "object storage did not answer, try again",
		}}
	default:
		return internalError(failure, err)
	}
}

// valueDocument is a value as a JSON document. Bytes that are none become a JSON string, as the answer
// of an endpoint does.
func valueDocument(data []byte) (json.RawMessage, error) {
	if utf8.Valid(data) && json.Valid(data) {
		return data, nil
	}
	encoded, err := json.Marshal(string(data))
	if err != nil {
		return nil, internalError("failed to encode value", err)
	}
	return encoded, nil
}

// checkValueRef refuses a reference in a request that is malformed, or that stands next to the value
// itself. field names it.
func checkValueRef(field string, ref *domain.ValueRef, inline json.RawMessage) error {
	if ref == nil {
		return nil
	}
	if len(inline) > 0 {
		return huma.Error400BadRequest("a request gives a value or a reference to it in " + field + ", not both")
	}
	if err := ref.Check(); err != nil {
		return huma.Error400BadRequest(field + ": " + err.Error())
	}
	return nil
}

// takeRunResult makes the run keep the value it ends with.
func (s *Server) takeRunResult(ctx context.Context, run *domain.JobRun, ref *domain.ValueRef) error {
	if ref == nil {
		return nil
	}
	owner := store.RunValueOwner(run.ProjectID, run.ID)
	job, err := s.tenantJob(ctx, run.JobID)
	if err == nil && job != nil && len(job.ResultSchema) > 0 {
		data, err := s.values.Load(ctx, owner, *ref)
		if err != nil {
			return valueAPIError(err, "failed to read result")
		}
		document, err := valueDocument(data)
		if err != nil {
			return err
		}
		if err := s.checkRunResultSchema(ctx, run.JobID, document); err != nil {
			return err
		}
	}
	if err := s.values.TakeResult(ctx, owner, *ref); err != nil {
		return valueAPIError(err, "failed to keep result")
	}
	return nil
}

// storeRunResult moves a result that is too large for the row of its run to object storage and returns
// the reference that takes its place, or nil while the row has to hold it, because it is small or cannot
// be stored: a run never fails because of where its result is kept.
func (s *Server) storeRunResult(ctx context.Context, run *domain.JobRun, result json.RawMessage) *domain.ValueRef {
	if len(result) <= domain.InlineValueLimit || !s.values.Configured() || run.Status.IsTerminal() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, storeResultTimeout)
	defer cancel()
	owner := store.RunValueOwner(run.ProjectID, run.ID)
	ref, err := s.values.Save(ctx, owner, result)
	if err == nil {
		err = s.values.TakeResult(ctx, owner, ref)
	}
	if err != nil {
		slog.WarnContext(ctx, "large result kept in the run's row: object storage did not take it",
			fieldRunID, run.ID, "size", len(result), fieldError, err)
		return nil
	}
	return &ref
}

// copyPayload gives the child a value of its own with the bytes of a value of its parent, so nothing
// that happens to the parent later takes the payload away. A payload sent inline that is too large for
// the row of a run becomes a value of the child too. It runs before the transaction that creates
// the child. When the child is not created the copy has no owner, and the sweep deletes it.
func (s *Server) copyPayload(ctx context.Context, child childRun) error {
	if child.payloadRef == nil {
		return s.storeChildPayload(ctx, child.run)
	}
	copied, err := s.values.Copy(ctx, store.RunValueOwner(child.parent.ProjectID, child.parent.ID), store.RunValueOwner(child.run.ProjectID, child.run.ID), *child.payloadRef)
	if err != nil {
		return valueAPIError(err, "failed to copy payload")
	}
	child.run.PayloadRef = &copied
	return nil
}

func (s *Server) storeChildPayload(ctx context.Context, run *domain.JobRun) error {
	if len(run.Payload) <= domain.InlineValueLimit || !s.values.Configured() {
		return nil
	}
	ref, err := s.values.Save(ctx, store.RunValueOwner(run.ProjectID, run.ID), run.Payload)
	if err != nil {
		return valueAPIError(err, "failed to store payload")
	}
	run.Payload, run.PayloadRef = nil, &ref
	return nil
}

// The types below describe the routes of this file in the OpenAPI document. Their handlers read and write the
// bytes themselves.

type uploadValueInput struct {
	RunID  string `path:"run_id" doc:"Run ID"`
	SHA256 string `header:"Strait-Value-Sha256" required:"true" doc:"Lowercase hex SHA-256 of the body"`
	Body   []byte `contentType:"application/octet-stream"`
}

type uploadValueOutput struct{ Body domain.ValueRef }

type readValueInput struct {
	RunID   string `path:"run_id" doc:"Run ID"`
	ValueID string `path:"value_id" doc:"Value ID"`
}

type readValueOutput struct {
	SHA256 string `header:"Strait-Value-Sha256" doc:"Lowercase hex SHA-256 of the value"`
	Body   []byte `contentType:"application/octet-stream"`
}

type downloadRunValueInput struct {
	RunID string `path:"run_id" doc:"Run ID" example:"run_01HX8BQNP4"`
}

type downloadRunValueOutput struct {
	Disposition string `header:"Content-Disposition" doc:"attachment, with a file name"`
	SHA256      string `header:"Strait-Value-Sha256" doc:"Lowercase hex SHA-256 of a value kept in object storage"`
	Body        []byte `contentType:"application/octet-stream"`
}
