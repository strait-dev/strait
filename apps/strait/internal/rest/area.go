package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/record"
	"strait/internal/store"
)

// What the areas that are a type of their own share.

const (
	fieldTarget          = "target"
	fieldGracePeriodSecs = "grace_period_secs"
	valueTrue            = "true"
)

// The paths that more than one operation of an area has.
const (
	pathEvents              = "/v2/events"
	pathEventTriggers       = "/v2/event-triggers"
	pathEventTrigger        = "/v2/event-triggers/{event_trigger_id}"
	pathMember              = "/v2/members/{user_id}"
	pathProject             = "/v2/projects/{project_id}"
	pathSchedule            = "/v2/schedules/{schedule_id}"
	pathWebhookSubscription = "/v2/webhook-subscriptions/{webhook_subscription_id}"
)

// areaStoreOf returns from, the store of the server or of a transaction, as the interface of one area.
func areaStoreOf[T any](from APIStore) (T, error) {
	area, ok := from.(T)
	if !ok {
		return area, internalError("the store is not available", fmt.Errorf("%T has no %s", from, reflect.TypeFor[T]()))
	}
	return area, nil
}

// areaRead is the store of an area with the scope of the caller, for a handler that reads.
func areaRead[T any](ctx context.Context, s *Server) (area T, scope store.TenantScope, err error) {
	if scope, err = requestTenantScope(ctx); err != nil {
		return area, nil, err
	}
	area, err = areaStoreOf[T](s.store)
	return area, scope, err
}

// Target is what a schedule or an event trigger starts.
type Target struct {
	Kind domain.RunKind `json:"kind" enum:"job,pipeline,workflow"`
	ID   string         `json:"id" doc:"The id of the job, the pipeline or the workflow."`
}

func targetOf(kind, id string) Target { return Target{Kind: domain.RunKind(kind), ID: id} }

// targetPrefixes is the prefix of the ids of each kind of target.
var targetPrefixes = map[domain.RunKind]domain.IDPrefix{
	domain.RunKindJob:      domain.IDPrefixJob,
	domain.RunKindPipeline: domain.IDPrefixPipeline,
	domain.RunKindWorkflow: domain.IDPrefixWorkflow,
}

// check refuses a target of no known kind, and one without an id. The id itself was read with the body.
func (t Target) check() error {
	if _, ok := targetPrefixes[t.Kind]; !ok {
		return huma.Error400BadRequest("target.kind must be job, pipeline or workflow")
	}
	if t.ID == "" {
		return huma.Error400BadRequest("target.id is required")
	}
	return nil
}

// namedID reads the id in one field of a body or a query. Text that is no id is a 400 that names the field, and the id
// of another kind is a 404 as in a path.
func namedID(prefix domain.IDPrefix, field, text, missing string) (string, error) {
	id, err := uuidOf(prefix, text)
	switch {
	case errors.Is(err, errOtherKind):
		return "", huma.Error404NotFound(missing)
	case err != nil:
		return "", huma.Error400BadRequest(field + " is invalid")
	}
	return id, nil
}

// targetFilter reads the filters kind and target_id of a list. The prefix of the id says its kind when kind does not.
func targetFilter(kind, id string) (domain.RunKind, string, error) {
	if kind != "" {
		prefix, ok := targetPrefixes[domain.RunKind(kind)]
		if !ok {
			return "", "", huma.Error400BadRequest("kind must be job, pipeline or workflow")
		}
		if id == "" {
			return domain.RunKind(kind), "", nil
		}
		target, err := namedID(prefix, fieldTargetID, id, "target not found")
		return domain.RunKind(kind), target, err
	}
	if id == "" {
		return "", "", nil
	}
	for named, prefix := range targetPrefixes {
		if target, err := uuidOf(prefix, id); err == nil {
			return named, target, nil
		}
	}
	_, err := namedID(domain.IDPrefixJob, fieldTargetID, id, "target not found")
	return "", "", err
}

// boolFilter reads a filter that is true, false, or left out.
func boolFilter(name, value string) (*bool, error) {
	switch value {
	case "":
		return nil, nil //nolint:nilnil // no filter is an answer
	case valueTrue, "false":
		return new(value == valueTrue), nil
	default:
		return nil, huma.Error400BadRequest(name + " must be true or false")
	}
}

// timeFilter reads a time filter. The zero time is no filter.
func timeFilter(name, value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, huma.Error400BadRequest(name + " must be an RFC 3339 time")
	}
	return at, nil
}

// pageOf is paginatedResult with each item in the form that the API shows.
func pageOf[T, R any](items []T, limit int, show func(*T) R, cursorFn func(*T) string) Page[R] {
	page := paginatedResult(items, limit, func(item T) string { return cursorFn(&item) })
	shown := make([]R, len(page.Data))
	for i := range page.Data {
		shown[i] = show(&page.Data[i])
	}
	return Page[R]{Data: shown, NextCursor: page.NextCursor, HasMore: page.HasMore}
}

// withoutOperation drops the name of the store operation from an error whose whole text the caller reads.
func withoutOperation(err error) error {
	if cause := errors.Unwrap(err); cause != nil {
		if _, told := kindAnswer(cause); told {
			return cause
		}
	}
	return err
}

// noJSONNull reads the null of a field that holds any JSON as a field that was left out.
func noJSONNull(value json.RawMessage) json.RawMessage {
	if string(value) == jsonNull {
		return nil
	}
	return value
}

// sameJSON reports whether two documents say the same, however they are written. Nothing equals nothing only.
func sameJSON(a, b json.RawMessage) bool {
	if len(a) == 0 || len(b) == 0 {
		return len(a) == len(b)
	}
	read := func(document json.RawMessage) (value any, err error) {
		// A number keeps its digits: as a float, two large ones could look the same.
		decoder := json.NewDecoder(bytes.NewReader(document))
		decoder.UseNumber()
		err = decoder.Decode(&value)
		return value, err
	}
	left, leftErr := read(a)
	right, rightErr := read(b)
	return leftErr == nil && rightErr == nil && reflect.DeepEqual(left, right)
}

// auditEntry is the Record entry of a write. id and details are read after the write, because a create fills them in.
type auditEntry struct {
	action, resource string

	id      *string
	details map[string]any
	// project has the chain that the entry goes to. Empty is the project of the context.
	project string
}

// writeRecorded runs a write of an area and its Record entry in one transaction (P7-D10). A write that reports false
// changed nothing: it is rolled back and leaves no entry.
func writeRecorded[T any](ctx context.Context, s *Server, entry auditEntry, write func(T) (bool, error)) error {
	err := s.runInTx(ctx, func(tx APIStore) error {
		area, err := areaStoreOf[T](tx)
		if err != nil {
			return err
		}
		changed, err := write(area)
		if err != nil {
			return err
		}
		if !changed {
			return errUnchanged
		}
		return appendEntries(ctx, s, tx, entry)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// changeRecorded is writeRecorded for a write that a module does with the transaction of its context: the one of the
// request, or one of its own. The write returns its entries. They may go to other projects than the caller's, as those
// of a change to an organization do.
func changeRecorded(ctx context.Context, s *Server, write func(context.Context) ([]auditEntry, error)) error {
	return s.inSavepoint(ctx, nil, func(ctx context.Context, _ store.DBTX) error {
		entries, err := write(ctx)
		if err != nil {
			return err
		}
		return appendEntries(ctx, s, s.store, entries...)
	})
}

// appendEntries appends the entries of one change in the transaction that tx runs on. An entry that cannot be made is an
// error, so the change is rolled back with it.
func appendEntries(ctx context.Context, s *Server, tx APIStore, entries ...auditEntry) error {
	chains := map[string][]*domain.AuditEvent{}
	for _, entry := range entries {
		event, err := s.buildAuditEventForProject(ctx, entry.project, entry.action, entry.resource, *entry.id, entry.details)
		if err != nil {
			return err
		}
		if event == nil {
			return errors.New("the change has no record entry")
		}
		chains[event.ProjectID] = append(chains[event.ProjectID], event)
	}
	// The chains are locked in one order, so two changes of one organization never wait for each other.
	projects := slices.Sorted(maps.Keys(chains))
	caller, held := store.ScopedProject(ctx)
	if !held {
		return record.Append(ctx, tx, slices.Concat(lo.Map(projects, func(id string, _ int) []*domain.AuditEvent { return chains[id] })...)...)
	}
	for _, id := range projects {
		if err := appendInProject(ctx, tx, caller, id, chains[id]); err != nil {
			return err
		}
	}
	return nil
}

// appendInProject appends to the chain of one project. Row level security lets the transaction of a request write to
// the chain of the caller's project only, so it names another project for that one write.
func appendInProject(ctx context.Context, tx APIStore, caller, projectID string, events []*domain.AuditEvent) error {
	setter, scoped := tx.(ProjectContextSetter)
	if !scoped || projectID == caller {
		return record.Append(ctx, tx, events...)
	}
	if err := setter.SetProjectContext(ctx, projectID); err != nil {
		return err
	}
	if err := record.Append(ctx, tx, events...); err != nil {
		return err
	}
	return setter.SetProjectContext(ctx, caller)
}
