package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
)

// Op is one operation of the API. The router, the permission check and the OpenAPI file are made from it, so a
// route is written once.
type Op[I, O any] struct {
	ID          string
	Method      string
	Path        string
	Summary     string
	Description string
	Tag         string

	// Plane is the door the request comes through. It picks the middleware that runs first.
	Plane Plane
	// NeedsProject refuses a caller that acts in no project, before the permission is checked. A section can ask
	// the same of every route under it.
	NeedsProject bool
	Permission   Permission
	// Idempotent replays the first answer to a request with the same idempotency key.
	Idempotent bool
	// KeepsOwnKey reports a body whose handler reads the idempotency key itself, so no answer is replayed for it.
	KeepsOwnKey func(body []byte) bool
	Limit       RateLimit

	// Status is the answer of a request that worked. The encoder writes it and the OpenAPI file names it.
	Status int
	// Answers are the content types that the answer of Status can have. None means JSON alone, with the schema of O.
	Answers []string
	Errors  []ErrorCode
	// Deprecated is set on a route that another one replaced.
	Deprecated *Deprecation
	// Security is how the OpenAPI file says the caller signs in. Nil is what the plane takes.
	Security []map[string][]string

	// Handle answers the operation. Serve stands in its place on a route that reads or writes the bytes itself;
	// I and O then only describe it.
	Handle func(context.Context, *I) (*O, error)
	Serve  http.HandlerFunc
}

// operation is an Op without its types, as the table keeps it.
type operation struct {
	id, method, path, summary, description, tag string

	plane        Plane
	needsProject bool
	permission   Permission
	idempotent   bool
	keepsOwnKey  func(body []byte) bool
	limit        RateLimit
	status       int
	answers      []string
	errors       []ErrorCode
	deprecated   *Deprecation
	security     []map[string][]string

	handlers int
	handler  http.HandlerFunc
	document func(huma.API, huma.Operation)

	// chain names what a request passes on its way to the handler, in order. The table fills it as it mounts.
	chain []string
	// in and out are the types of the request and the answer.
	in, out reflect.Type
}

func (o *operation) name() string { return o.method + " " + o.path }

// Section is a group of paths of one plane. Its guards run as soon as a request is under the prefix: before the
// rest of the path is matched, and before the ids in it are checked. The path that is the prefix itself also
// answers with a slash at its end. A route is in the section with the longest prefix its path has.
type Section struct {
	Plane  Plane
	Prefix string
	// NeedsProject refuses a caller that acts in no project, before the guards.
	NeedsProject bool
	Guards       []Guard
	// Permission is checked for the whole section after its guards. Every entry in the section has to name it.
	Permission Permission
}

// Table holds the operations of one server.
type Table struct {
	server   *Server
	limits   *routeLimits
	ops      []*operation
	sections []*Section
}

func newTable(s *Server) *Table { return &Table{server: s, limits: newRouteLimits(s)} }

// Section adds a section.
func (t *Table) Section(section Section) { t.sections = append(t.sections, &section) }

// Add adds an operation to the table.
func Add[I, O any](t *Table, op Op[I, O]) {
	entry := &operation{
		id: op.ID, method: op.Method, path: op.Path, summary: op.Summary, description: op.Description, tag: op.Tag,
		plane: op.Plane, needsProject: op.NeedsProject, permission: op.Permission, idempotent: op.Idempotent, keepsOwnKey: op.KeepsOwnKey,
		limit: op.Limit, status: op.Status, answers: slices.Clone(op.Answers), errors: slices.Clone(op.Errors), deprecated: op.Deprecated, security: op.Security,
		handler: op.Serve, in: reflect.TypeFor[I](), out: reflect.TypeFor[O](),
		document: func(api huma.API, doc huma.Operation) {
			huma.Register(api, doc, func(context.Context, *I) (*O, error) { return noBody[O]() })
		},
	}
	if op.Serve != nil {
		entry.handlers++
	}
	if op.Handle != nil {
		entry.handlers++
		entry.handler = typedHandler(t.server, op.Status, unknownFieldsOf(op.Plane), op.Handle)
	}
	t.ops = append(t.ops, entry)
}

// check finds every entry that does not say what it has to.
func (t *Table) check() error {
	var errs []error
	ids, names := map[string]bool{}, map[string]bool{}
	for _, op := range t.ops {
		for _, problem := range slices.Concat(op.problems(), t.misplaced(op)) {
			errs = append(errs, fmt.Errorf("operation %q (%s): %s", op.id, op.name(), problem))
		}
		if ids[op.id] {
			errs = append(errs, fmt.Errorf("operation %q: the id has two entries", op.id))
		}
		if names[op.name()] {
			errs = append(errs, fmt.Errorf("operation %q: %s has two entries", op.id, op.name()))
		}
		ids[op.id], names[op.name()] = true, true
	}
	prefixes := map[string]bool{}
	for _, section := range t.sections {
		if !section.Plane.valid() {
			errs = append(errs, fmt.Errorf("section %s: no plane", section.Prefix))
		}
		if prefixes[section.Prefix] {
			errs = append(errs, fmt.Errorf("section %s: added twice", section.Prefix))
		}
		prefixes[section.Prefix] = true
	}
	return errors.Join(errs...)
}

// misplaced lists where the path of an entry does not fit its plane or the sections around it.
func (t *Table) misplaced(op *operation) []string {
	var problems []string
	home := t.home(op.plane, op.path, false)
	if !strings.HasPrefix(op.path, home) || op.plane == PlaneStream && home == "" || !op.plane.owns(op.path) {
		problems = append(problems, fmt.Sprintf("the path is not under the plane %s or a section of it", op.plane))
	}
	for _, section := range t.sections {
		around := section.Plane == op.plane && strings.HasPrefix(op.path+"/", section.Prefix+"/")
		if around && section.Permission.set() && section.Permission.String() != op.permission.String() {
			problems = append(problems, fmt.Sprintf("the section %s checks %q, the entry says %q", section.Prefix, section.Permission, op.permission))
		}
	}
	return problems
}

// problems lists what an entry leaves out.
func (o *operation) problems() []string {
	permission := o.permission
	if door := doorPermission(o.plane); door.set() && door.String() != permission.String() {
		permission = Permission{}
	}
	checks := []struct {
		ok   bool
		text string
	}{
		{o.id != "" && o.summary != "" && o.tag != "", "no id, summary or tag"},
		{o.method != "" && strings.HasPrefix(o.path, "/"), "no method or path"},
		{o.plane.valid(), "no plane"},
		{o.deprecated == nil || o.deprecated.keepsWindow(), "deprecated for less than 12 months"},
		{permission.set(), "no permission, and no reason for none, or not the one its plane checks"},
		{o.status >= http.StatusOK && o.status < http.StatusMultipleChoices, "no status of a request that worked"},
		{len(o.errors) > 0, "no errors"},
		{!slices.Contains(o.errors, 0), "an unknown error code"},
		{!o.refusesPathIDs() || slices.Contains(o.errors, CodeBadRequest), "an id in the path, and no CodeBadRequest"},
		{o.handlers == 1, "it needs one of Handle and Serve"},
	}
	var problems []string
	for _, c := range checks {
		if !c.ok {
			problems = append(problems, c.text)
		}
	}
	return problems
}

var pathParam = regexp.MustCompile(`\{(\w+)\}`)

// refusesPathIDs reports whether requireUUIDPath can answer 400 on the route. The run plane compares the run of a
// token with the path first and answers 403.
func (o *operation) refusesPathIDs() bool {
	if o.plane == PlaneRun || o.plane == PlaneWorkflowCall {
		return false
	}
	return slices.ContainsFunc(pathParam.FindAllStringSubmatch(o.path, -1), func(param []string) bool {
		return !isTextPathParam(param[1])
	})
}

func (o *operation) openAPI() huma.Operation {
	security := o.security
	if security == nil {
		security = o.plane.security()
	}
	return huma.Operation{
		OperationID:   o.id,
		Method:        o.method,
		Path:          o.path,
		Summary:       o.summary,
		Description:   o.description + "\n\n" + o.permission.sentence(),
		Tags:          []string{o.tag},
		Security:      security,
		Deprecated:    o.deprecated != nil,
		DefaultStatus: o.status,
		Responses:     o.contents(),
		Errors:        statusesOf(o.errors),
		Extensions:    map[string]any{"x-strait-permission": o.permission.document()},
	}
}

// contents describes the content types of the answer, or is nil for JSON alone. The schema of JSON is left for huma to
// fill in from the type of the answer.
func (o *operation) contents() map[string]*huma.Response {
	if len(o.answers) == 0 {
		return nil
	}
	content := make(map[string]*huma.MediaType, len(o.answers))
	for _, mediaType := range o.answers {
		content[mediaType] = &huma.MediaType{}
		switch mediaType {
		case mediaTypeJSON:
		case mediaTypeBytes:
			content[mediaType].Schema = &huma.Schema{Type: huma.TypeString, Format: "binary"}
		default:
			content[mediaType].Schema = &huma.Schema{Type: huma.TypeString}
		}
	}
	return map[string]*huma.Response{strconv.Itoa(o.status): {Content: content}}
}

// RateLimit is the limit of one route for each client address, beside the limit of the project. The zero value
// is none.
type RateLimit struct {
	kind     limitKind
	requests int
}

type limitKind int

const (
	limitNone limitKind = iota
	limitPerMinute
	limitTrigger
	limitBulkTrigger
	limitEventSend
	limitAuditVerify
)

var (
	// LimitTrigger is the trigger limit of the config. Every route that has it, and the intake of large
	// payloads, count in one bucket.
	LimitTrigger = RateLimit{kind: limitTrigger}
	// LimitBulkTrigger is LimitTrigger for bulk triggers.
	LimitBulkTrigger = RateLimit{kind: limitBulkTrigger}
	// LimitEventSend is the trigger limit of the config, counted for the one route.
	LimitEventSend = RateLimit{kind: limitEventSend}
	// LimitAuditVerify counts the checks of a project's audit chain in Redis.
	LimitAuditVerify = RateLimit{kind: limitAuditVerify}
)

// PerMinute admits a number of requests in a minute, counted for the one route.
func PerMinute(requests int) RateLimit { return RateLimit{kind: limitPerMinute, requests: requests} }

func (l RateLimit) step(s *Server, limits *routeLimits) (Guard, bool) {
	switch l.kind {
	case limitPerMinute:
		return Guard{fmt.Sprintf("limit %d a minute", l.requests), limits.perAddress(l.requests, time.Minute)}, true
	case limitTrigger:
		return Guard{"limit of triggers, shared", unlessCounted(limits.trigger)}, true
	case limitBulkTrigger:
		return Guard{"limit of bulk triggers, shared", unlessCounted(limits.bulkTrigger)}, true
	case limitEventSend:
		return Guard{"limit of triggers, own", limits.perAddress(limits.triggerRequests, limits.triggerWindow)}, true
	case limitAuditVerify:
		return Guard{"limit of audit checks", s.auditVerifyRateLimit}, true
	case limitNone:
		return Guard{}, false
	}
	return Guard{}, false
}
