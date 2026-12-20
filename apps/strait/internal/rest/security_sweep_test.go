package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// The sweep walks the live route table and replays every route as tenant B
// against a store in which every resource, list row, and child row belongs to
// tenant A. A route that serves, changes, or echoes tenant A data to tenant B
// fails the sweep, whatever resource it serves.

const (
	secSweepOwner  = "5ee9a000-0000-4000-8000-00000000000a"
	secSweepCaller = "5ee9b000-0000-4000-8000-00000000000b"
	secSweepCanary = "CANARY-TENANT-A"

	// secSweepForeignID is the id of a parent that tenant A owns.
	secSweepForeignID = "res-foreign-parent"

	// secSweepOwn and secSweepForeign are ids owned by the caller and by
	// tenant A for the mixed-ownership bulk sweep.
	secSweepOwn     = "own-1"
	secSweepForeign = "foreign-1"
)

var errSecSweepScopedMiss = errors.New("sweep store: no row matches the scoped statement")

type secSweepRoute struct {
	Method string
	Route  string
}

type secSweepCall struct {
	Method string
	Args   []string
	Ints   []int64
	Failed bool

	// SecretWriteRecord marks an audit append that holds nothing but the
	// management secret's own write records.
	SecretWriteRecord bool

	// Dump holds every string and byte slice reachable from the call's
	// arguments, including fields hidden from JSON, for secret scans.
	Dump string
}

// secSweepStore is an APIStore whose every method answers as if tenant A
// owns all data. Reads return rows with ProjectID set to tenant A and every
// string field set to the canary; a read whose arguments name tenant B (the
// scoped-store shape) finds nothing. Every call is recorded.
type secSweepStore struct {
	*APIStoreMock

	mu    sync.Mutex
	calls []secSweepCall

	// ownerOf, when set, names the project that owns an id: ids from
	// secSweepOwn belong to the caller and ids from secSweepForeign to
	// tenant A. A scoped statement that names the caller never finds a
	// foreign id.
	ownerOf func(id string) string

	// failWith, when set, makes every method return it as its error.
	failWith error

	// panicWith, when set, makes every method panic with it.
	panicWith any
}

func secSweepOnlySecretRequests(args []reflect.Value) bool {
	for _, a := range args {
		events, ok := reflect.TypeAssert[[]*domain.AuditEvent](a)
		if !ok {
			continue
		}
		return len(events) > 0 && !slices.ContainsFunc(events, func(ev *domain.AuditEvent) bool {
			return ev.Action != domain.AuditActionInternalSecretWrite && ev.Action != domain.AuditActionInternalSecretRead
		})
	}
	return false
}

func newSecSweepStore() *secSweepStore {
	st := &secSweepStore{APIStoreMock: &APIStoreMock{}}
	mv := reflect.ValueOf(st.APIStoreMock).Elem()
	mt := mv.Type()
	for i := range mt.NumField() {
		field := mt.Field(i)
		if !strings.HasSuffix(field.Name, "Func") || field.Type.Kind() != reflect.Func {
			continue
		}
		name := strings.TrimSuffix(field.Name, "Func")
		ft := field.Type
		mv.Field(i).Set(reflect.MakeFunc(ft, func(args []reflect.Value) []reflect.Value {
			return st.answer(name, ft, args)
		}))
	}
	return st
}

func (s *secSweepStore) answer(name string, ft reflect.Type, args []reflect.Value) []reflect.Value {
	var strArgs []string
	namesCaller := false
	namesOwner := false
	var idList []string
	var intArgs []int64
	for _, a := range args {
		if a.CanInt() {
			intArgs = append(intArgs, a.Int())
		}
		if a.Kind() == reflect.Slice && a.Type().Elem().Kind() == reflect.String {
			for j := range a.Len() {
				idList = append(idList, a.Index(j).String())
			}
			strArgs = append(strArgs, idList...)
		}
		for _, text := range secSweepTexts(a) {
			strArgs = append(strArgs, text)
			if text == secSweepCaller {
				namesCaller = true
			}
			if text == secSweepOwner {
				namesOwner = true
			}
		}
	}
	var dump strings.Builder
	for _, a := range args {
		if a.Type().Implements(reflect.TypeFor[context.Context]()) {
			continue
		}
		secSweepDump(&dump, a, 0)
	}
	s.mu.Lock()
	s.calls = append(s.calls, secSweepCall{
		Method: name, Args: strArgs, Ints: intArgs, Dump: dump.String(),
		SecretWriteRecord: secSweepOnlySecretRequests(args),
	})
	callIdx := len(s.calls) - 1
	s.mu.Unlock()

	// GetProjectState reads the caller's own project before every write, and
	// GetProjectQuota its limits before every request. They answer "writable"
	// and "no limits" so each sweep still reaches the handler it probes.
	if name == "GetProjectState" || name == "GetProjectQuota" {
		out := make([]reflect.Value, ft.NumOut())
		for i := range ft.NumOut() {
			out[i] = reflect.Zero(ft.Out(i))
		}
		return out
	}

	if s.panicWith != nil {
		panic(s.panicWith)
	}
	if s.failWith != nil {
		out := make([]reflect.Value, ft.NumOut())
		for i := range ft.NumOut() {
			out[i] = reflect.Zero(ft.Out(i))
			if ft.Out(i) == reflect.TypeFor[error]() {
				out[i] = reflect.ValueOf(s.failWith)
			}
		}
		return out
	}

	id := ""
	for _, a := range args {
		if a.Kind() == reflect.String && a.String() != secSweepCaller && a.String() != secSweepOwner {
			id = a.String()
		}
	}
	owner := secSweepOwner
	if s.ownerOf != nil && id != "" {
		owner = s.ownerOf(id)
	}
	out := make([]reflect.Value, ft.NumOut())
	// A scoped statement over the caller's ids only matches them all, and a read
	// keyed by id leaves out the rest instead of failing.
	allCallers := s.ownerOf != nil && len(idList) > 0 && !slices.ContainsFunc(idList, func(rowID string) bool {
		return s.ownerOf(rowID) != secSweepCaller
	})
	keyedByID := ft.NumOut() > 0 && ft.Out(0).Kind() == reflect.Map
	scopedMiss := namesCaller && !namesOwner && owner != secSweepCaller && !allCallers && !keyedByID
	for i := range ft.NumOut() {
		rt := ft.Out(i)
		out[i] = reflect.Zero(rt)
		if rt == reflect.TypeFor[error]() && scopedMiss && !strings.HasPrefix(name, "List") {
			// A scoped single-resource statement that names tenant B matches
			// no row of tenant A: the store reports a miss.
			out[i] = reflect.ValueOf(errSecSweepScopedMiss)
			s.mu.Lock()
			s.calls[callIdx].Failed = true
			s.mu.Unlock()
			continue
		}
		switch {
		case s.ownerOf != nil && rt.Kind() == reflect.Map && rt.Key().Kind() == reflect.String && rt.Elem().Kind() == reflect.Pointer && rt.Elem().Elem().Kind() == reflect.Struct:
			m := reflect.MakeMap(rt)
			for _, rowID := range idList {
				rowOwner := s.ownerOf(rowID)
				if rowOwner != secSweepCaller && namesCaller {
					continue
				}
				v := reflect.New(rt.Elem().Elem())
				fillOwned(v.Elem(), rowID, rowOwner)
				m.SetMapIndex(reflect.ValueOf(rowID), v)
			}
			out[i] = m
		case rt.Kind() == reflect.Pointer && rt.Elem().Kind() == reflect.Struct && fillable(rt.Elem()):
			if (namesCaller && !namesOwner) && owner != secSweepCaller {
				continue
			}
			v := reflect.New(rt.Elem())
			fillOwned(v.Elem(), id, owner)
			out[i] = v
		case rt.Kind() == reflect.Slice && rt.Elem().Kind() == reflect.Struct && fillable(rt.Elem()):
			if namesCaller && !namesOwner {
				continue
			}
			sl := reflect.MakeSlice(rt, 1, 1)
			fillOwned(sl.Index(0), id, owner)
			out[i] = sl
		}
	}
	return out
}

// secSweepTexts returns the strings an argument names: the argument itself, or
// the projects a store scope is bound to.
func secSweepTexts(a reflect.Value) []string {
	if a.Kind() == reflect.String {
		return []string{a.String()}
	}
	if !a.CanInterface() {
		return nil
	}
	switch scope := a.Interface().(type) {
	case store.TenantScope:
		return []string{scope.ProjectID()}
	case store.OrgScope:
		return scope.ProjectIDs()
	default:
		return nil
	}
}

// fillable reports whether a result struct can carry the canary: any struct
// with a string field. Rows with a ProjectID are owned by tenant A.
func fillable(t reflect.Type) bool {
	for field := range t.Fields() {
		if field.Type.Kind() == reflect.String {
			return true
		}
	}
	return false
}

func fillOwned(v reflect.Value, id, owner string) {
	for i := range v.NumField() {
		f := v.Field(i)
		if !f.CanSet() {
			continue
		}
		name := v.Type().Field(i).Name
		canary := secSweepCanary + "-" + v.Type().Name() + "." + name
		switch {
		case f.Kind() == reflect.String && name == "ProjectID":
			f.SetString(owner)
		case f.Kind() == reflect.String && name == "ID":
			f.SetString(id)
		case f.Kind() == reflect.String && f.Type() == reflect.TypeFor[string]():
			f.SetString(canary)
		case f.Type() == reflect.TypeFor[[]byte]():
			f.SetBytes([]byte(canary))
		case f.Type() == reflect.TypeFor[map[string]string]():
			f.Set(reflect.ValueOf(map[string]string{"key": canary}))
		case f.Type() == reflect.TypeFor[domain.SecretValue]():
			f.Set(reflect.ValueOf(domain.NewSecretValue([]byte(canary))))
		}
	}
}

// secSweepDump appends every string and byte slice reachable from v, whether
// or not the field is exported or visible in JSON.
func secSweepDump(sb *strings.Builder, v reflect.Value, depth int) {
	if depth > 8 || !v.IsValid() {
		return
	}
	switch v.Kind() { //nolint:exhaustive // only these kinds can hold text; the others carry none
	case reflect.String:
		sb.WriteString(v.String())
		sb.WriteByte('\n')
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			secSweepDump(sb, v.Elem(), depth+1)
		}
	case reflect.Struct:
		for _, field := range v.Fields() {
			secSweepDump(sb, field, depth+1)
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			if v.Kind() == reflect.Slice {
				sb.Write(v.Bytes())
				sb.WriteByte('\n')
			}
			return
		}
		for i := range v.Len() {
			secSweepDump(sb, v.Index(i), depth+1)
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			secSweepDump(sb, k, depth+1)
			secSweepDump(sb, v.MapIndex(k), depth+1)
		}
	}
}

func (s *secSweepStore) mutationsSince(from int) []secSweepCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []secSweepCall
	for _, c := range s.calls[from:] {
		// The management secret's write record is stored after its request, so
		// it can land inside a later request's window.
		if c.SecretWriteRecord {
			continue
		}
		if !secSweepIsRead(c.Method) && !c.Failed {
			out = append(out, c)
		}
	}
	return out
}

func (s *secSweepStore) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func secSweepIsRead(method string) bool {
	for _, p := range []string{"Get", "List", "Count", "Find", "Exists", "Search", "Query", "Lookup", "Is", "Has", "Resolve", "Check", "Load", "Read", "Peek", "Sum", "Aggregate", "Fetch", "Compute", "Stats", "Export", "Validate"} {
		if strings.HasPrefix(method, p) {
			return true
		}
	}
	return false
}

// secSweepSkip lists routes outside the tenant boundary on purpose: they
// carry no tenant caller, or authenticate by a path credential of their own.
func secSweepSkip(route string) bool {
	switch {
	case route == "/health", route == "/health/ready", route == "/metrics":
		return true
	case strings.HasPrefix(route, "/v2/device-codes/token"):
		return true
	case strings.HasPrefix(route, "/v2/sdk/"):
		return true
	case strings.HasPrefix(route, "/internal/"), strings.HasPrefix(route, "/debug/"):
		return true
	case strings.HasPrefix(route, "/reference/"), strings.HasPrefix(route, "/schemas/"):
		return true
	}
	return false
}

// secSweepEmptyOK lists routes that answer 200 to a foreign or unknown path
// value on purpose, with an empty body: the path value is a key inside the
// caller's own project. The sweep still requires a clean body for them.
var secSweepEmptyOK = map[string]string{
	"POST /v2/events": "the prefix is matched inside the caller's own project",
}

func secSweepRoutes(t *testing.T, srv *Server) []secSweepRoute {
	t.Helper()
	var routes []secSweepRoute
	err := chi.Walk(srv.router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		route = strings.ReplaceAll(route, "/*/", "/")
		if method == http.MethodOptions || method == http.MethodHead || secSweepSkip(route) {
			return nil
		}
		routes = append(routes, secSweepRoute{Method: method, Route: route})
		return nil
	})
	require.NoError(t, err)
	sort.Slice(routes, func(i, j int) bool {
		if routes[i].Route != routes[j].Route {
			return routes[i].Route < routes[j].Route
		}
		return routes[i].Method < routes[j].Method
	})
	return routes
}

func secSweepPath(route string) (string, bool) {
	hasParam := false
	var b strings.Builder
	for seg := range strings.SplitSeq(route, "/") {
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			hasParam = true
			name := strings.ToLower(strings.Trim(seg, "{}"))
			if strings.Contains(name, "project") {
				b.WriteString("/" + secSweepOwner)
			} else {
				b.WriteString("/res-" + name)
			}
			continue
		}
		if seg == "" {
			continue
		}
		b.WriteString("/" + seg)
	}
	return b.String(), hasParam
}

func secSweepRequest(method, path, project, body string) *http.Request {
	if body == "" && (method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch) {
		body = "{}"
	}
	return authedProjectRequest(method, path, body, project)
}

// secSweepBodies derives a minimal valid JSON body for every operation from
// the generated OpenAPI document, so a write route is stopped by the tenant
// check and not by request validation.
type secSweepBodies struct {
	doc map[string]any

	// foreignIDs names tenant A's resource in every *_id and *_ids property.
	foreignIDs bool

	// mixedIDs fills every *_ids and ids array with one id of the caller and
	// one id of tenant A.
	mixedIDs bool

	// projectValue, when set, fills every project_id property.
	projectValue string

	// secretFields fills every optional property that carries a secret with a
	// request canary, so a scan can find where a submitted secret travels.
	secretFields bool
}

// secSweepRequestSecret is the value submitted for secret properties.
const secSweepRequestSecret = "REQ-SECRET-CANARY"

// secSweepSecretProp matches the names of request properties that carry a
// secret.
var secSweepSecretProp = regexp.MustCompile(`(?i)(secret|password|token|credential|api_?key|private_key|signing|auth_config|^variables$|^value$|^key$)`)

func newSecSweepBodies(t *testing.T, srv *Server) *secSweepBodies {
	t.Helper()
	return &secSweepBodies{doc: wholeOpenAPI(t, srv)}
}

// wholeOpenAPI is the two documents of the server as one: the sweeps ask every operation, of the instance too.
func wholeOpenAPI(t *testing.T, srv *Server) map[string]any {
	t.Helper()
	var doc, instance map[string]any
	require.NoError(t, json.Unmarshal(srv.openAPI.public.json, &doc))
	require.NoError(t, json.Unmarshal(srv.openAPI.instance.json, &instance))
	maps.Copy(mustBe[map[string]any](t, doc["paths"]), mustBe[map[string]any](t, instance["paths"]))
	schemas := func(doc map[string]any) map[string]any {
		return mustBe[map[string]any](t, mustBe[map[string]any](t, doc["components"])["schemas"])
	}
	maps.Copy(schemas(doc), schemas(instance))
	return doc
}

func (b *secSweepBodies) forRoute(method, route string) string {
	paths, _ := b.doc["paths"].(map[string]any)
	item, _ := paths[strings.TrimSuffix(route, "/")].(map[string]any)
	if item == nil {
		item, _ = paths[route].(map[string]any)
	}
	op, _ := item[strings.ToLower(method)].(map[string]any)
	rb, _ := op["requestBody"].(map[string]any)
	content, _ := rb["content"].(map[string]any)
	js, _ := content["application/json"].(map[string]any)
	schema, _ := js["schema"].(map[string]any)
	if schema == nil {
		return ""
	}
	out, err := json.Marshal(b.value(schema, 0))
	if err != nil {
		return ""
	}
	return string(out)
}

// schemaType returns the first non-null type of a schema; Huma marks nullable
// slices and maps with a type list.
func schemaType(schema map[string]any) string {
	switch v := schema["type"].(type) {
	case string:
		return v
	case []any:
		for _, e := range v {
			if name, _ := e.(string); name != "null" {
				return name
			}
		}
	}
	return ""
}

// urlFields lists the JSON paths of every property that carries a customer
// URL in a request body: a name that is "url" or ends in "_url". An array
// level is written "[]".
func (b *secSweepBodies) urlFields(method, route string) [][]string {
	paths, _ := b.doc["paths"].(map[string]any)
	item, _ := paths[strings.TrimSuffix(route, "/")].(map[string]any)
	if item == nil {
		item, _ = paths[route].(map[string]any)
	}
	op, _ := item[strings.ToLower(method)].(map[string]any)
	rb, _ := op["requestBody"].(map[string]any)
	content, _ := rb["content"].(map[string]any)
	js, _ := content["application/json"].(map[string]any)
	schema, _ := js["schema"].(map[string]any)
	if schema == nil {
		return nil
	}
	var out [][]string
	b.collectURLFields(schema, nil, 0, &out)
	return out
}

func (b *secSweepBodies) collectURLFields(schema map[string]any, prefix []string, depth int, out *[][]string) {
	schema = b.resolve(schema)
	if depth > 5 {
		return
	}
	switch schemaType(schema) {
	case "object":
		props, _ := schema["properties"].(map[string]any)
		for name, p := range props {
			pm, _ := p.(map[string]any)
			rp := b.resolve(pm)
			next := append(slices.Clone(prefix), name)
			if schemaType(rp) == "string" && (name == "url" || strings.HasSuffix(name, "_url")) {
				*out = append(*out, next)
				continue
			}
			b.collectURLFields(pm, next, depth+1, out)
		}
	case "array":
		items, _ := schema["items"].(map[string]any)
		if items != nil {
			b.collectURLFields(items, append(slices.Clone(prefix), "[]"), depth+1, out)
		}
	}
}

// forcedBody builds the minimal valid body and sets the property at path.
func (b *secSweepBodies) forcedBody(method, route string, path []string, value string) string {
	paths, _ := b.doc["paths"].(map[string]any)
	item, _ := paths[strings.TrimSuffix(route, "/")].(map[string]any)
	if item == nil {
		item, _ = paths[route].(map[string]any)
	}
	op, _ := item[strings.ToLower(method)].(map[string]any)
	rb, _ := op["requestBody"].(map[string]any)
	content, _ := rb["content"].(map[string]any)
	js, _ := content["application/json"].(map[string]any)
	schema, _ := js["schema"].(map[string]any)
	out, err := json.Marshal(b.forced(schema, path, value, 0))
	if err != nil {
		return ""
	}
	return string(out)
}

func (b *secSweepBodies) forced(schema map[string]any, path []string, value string, depth int) any {
	schema = b.resolve(schema)
	if len(path) == 0 {
		return value
	}
	switch schemaType(schema) {
	case "array":
		items, _ := schema["items"].(map[string]any)
		return []any{b.forced(items, path[1:], value, depth+1)}
	case "object":
		base, _ := b.value(schema, depth).(map[string]any)
		if base == nil {
			base = map[string]any{}
		}
		props, _ := schema["properties"].(map[string]any)
		child, _ := props[path[0]].(map[string]any)
		base[path[0]] = b.forced(child, path[1:], value, depth+1)
		return base
	}
	return b.value(schema, depth)
}

func (b *secSweepBodies) resolve(schema map[string]any) map[string]any {
	ref, _ := schema["$ref"].(string)
	if ref == "" {
		return schema
	}
	name := strings.TrimPrefix(ref, "#/components/schemas/")
	comps, _ := b.doc["components"].(map[string]any)
	schemas, _ := comps["schemas"].(map[string]any)
	if resolved, ok := schemas[name].(map[string]any); ok {
		return resolved
	}
	return map[string]any{}
}

func (b *secSweepBodies) value(schema map[string]any, depth int) any {
	schema = b.resolve(schema)
	if depth > 6 {
		return nil
	}
	if enum, ok := schema["enum"].([]any); ok && len(enum) > 0 {
		return enum[0]
	}
	switch schemaType(schema) {
	case "object":
		out := map[string]any{}
		props, _ := schema["properties"].(map[string]any)
		required, _ := schema["required"].([]any)
		for _, r := range required {
			name, _ := r.(string)
			if p, ok := props[name].(map[string]any); ok {
				out[name] = b.value(p, depth+1)
				if name == "project_id" && b.projectValue != "" {
					out[name] = b.projectValue
				}
			}
		}
		if b.secretFields {
			_, hasKeyPrefix := props["key_prefix"]
			for name, p := range props {
				schema, ok := p.(map[string]any)
				if !ok {
					panic(fmt.Sprintf("property %s has no schema object", name))
				}
				pm := b.resolve(schema)
				// The key of an event names what a run waits for. It is no secret.
				if name == "key" && hasKeyPrefix {
					continue
				}
				if !secSweepSecretProp.MatchString(name) {
					continue
				}
				switch schemaType(pm) {
				case "string":
					out[name] = secSweepRequestSecret + "-" + name
				case "object":
					out[name] = map[string]any{"token": secSweepRequestSecret + "-" + name}
				}
			}
		}
		if b.foreignIDs || b.mixedIDs {
			for name, p := range props {
				pm, _ := p.(map[string]any)
				switch {
				case b.mixedIDs && (strings.HasSuffix(name, "_ids") || name == "ids") && schemaType(b.resolve(pm)) == "array":
					out[name] = []any{secSweepOwn, secSweepForeign}
				case name == "project_id" && b.projectValue != "":
					out[name] = b.projectValue
				case strings.HasSuffix(name, "_id") && schemaType(b.resolve(pm)) == "string":
					out[name] = secSweepForeignID
				case strings.HasSuffix(name, "_ids") && schemaType(b.resolve(pm)) == "array":
					out[name] = []any{secSweepForeignID}
				}
			}
		}
		return out
	case "array":
		items, _ := schema["items"].(map[string]any)
		minItems, _ := schema["minItems"].(float64)
		if items == nil || minItems < 1 {
			return []any{}
		}
		return []any{b.value(items, depth+1)}
	case "integer", "number":
		if m, ok := schema["minimum"].(float64); ok {
			return m
		}
		return 1
	case "boolean":
		return false
	case "string":
		switch schema["format"] {
		case "uri", "url":
			return "https://example.com/hook"
		case "date-time":
			return time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
		}
		return "sweep-value"
	}
	return map[string]any{}
}

// secSweepEngine fails the test when the pipeline engine is reached for a
// tenant that owns nothing.
type secSweepEngine struct {
	t     *testing.T
	allow func(id string) bool
}

func (e secSweepEngine) TriggerPipeline(_ context.Context, pipelineID, projectID string, _ json.RawMessage, _ string, _ []domain.StepOverride, _ map[string]string) (*domain.PipelineRun, error) {
	if e.allow != nil && e.allow(pipelineID) {
		return &domain.PipelineRun{ID: "wfr-new", PipelineID: pipelineID, ProjectID: projectID}, nil
	}
	e.t.Errorf("pipeline engine triggered for %s by project %s", pipelineID, projectID)
	return nil, errors.New("sweep engine refused")
}

func (e secSweepEngine) TriggerAskedPipeline(ctx context.Context, wf *domain.Pipeline, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string, _ json.RawMessage) (*domain.PipelineRun, error) {
	return e.TriggerPipeline(ctx, wf.ID, projectID, payload, triggeredBy, stepOverrides, extraTags)
}

func (e secSweepEngine) RetryPipelineRun(_ context.Context, runID string) (*domain.PipelineRun, error) {
	if e.allow != nil && e.allow(runID) {
		return &domain.PipelineRun{ID: "wfr-new", ProjectID: secSweepCaller}, nil
	}
	e.t.Errorf("pipeline engine retried run %s for a foreign tenant", runID)
	return nil, errors.New("sweep engine refused")
}

func (e secSweepEngine) RetryPipelineStep(ctx context.Context, runID, _ string) (*domain.PipelineRun, error) {
	return e.RetryPipelineRun(ctx, runID)
}

func (e secSweepEngine) ReplayPipelineSteps(ctx context.Context, runID, _ string) (*domain.PipelineRun, error) {
	return e.RetryPipelineRun(ctx, runID)
}

func newSecSweepServer(t *testing.T) (*Server, *secSweepStore) {
	t.Helper()
	return newSecSweepServerWithEngine(t, nil)
}

func newSecSweepServerWithEngine(t *testing.T, allow func(id string) bool) (*Server, *secSweepStore) {
	t.Helper()
	st := newSecSweepStore()
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
	}
	srv := NewServer(ServerDeps{
		Config:         cfg,
		Store:          st,
		Queue:          &mockQueue{},
		PubSub:         &mockPublisher{},
		PipelineEngine: secSweepEngine{t: t, allow: allow},
	})
	closeOnCleanup(t, srv)
	return srv, st
}

type secSweepResult struct {
	route  secSweepRoute
	params int
	code   int
	body   string
	calls  []string
	writes []secSweepCall

	// fetchedUnscoped is true when the handler read a row without naming the
	// caller's project, so it had to compare the owner itself.
	fetchedUnscoped bool
}

func secSweepRun(t *testing.T, srv *Server, st *secSweepStore, bodies *secSweepBodies, rt secSweepRoute, project string) secSweepResult {
	t.Helper()
	path, hasParam := secSweepPath(rt.Route)
	start := st.callCount()
	w := httptest.NewRecorder()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	srv.ServeHTTP(w, secSweepRequest(rt.Method, path, project, bodies.forRoute(rt.Method, rt.Route)).WithContext(ctx))
	params := 0
	if hasParam {
		params = strings.Count(rt.Route, "{")
	}
	st.mu.Lock()
	names := make([]string, 0, len(st.calls)-start)
	unscoped := false
	for _, c := range st.calls[start:] {
		names = append(names, c.Method)
		if strings.HasPrefix(c.Method, "Get") && !slices.Contains(c.Args, secSweepCaller) && len(c.Args) > 0 {
			unscoped = true
		}
	}
	st.mu.Unlock()
	return secSweepResult{route: rt, params: params, code: w.Code, body: w.Body.String(), calls: names, writes: st.mutationsSince(start), fetchedUnscoped: unscoped}
}

func secSweepName(rt secSweepRoute) string { return rt.Method + " " + rt.Route }

//nolint:paralleltest,tparallel // The subtests read one call log of a shared store, in order.
func TestSecuritySweepTenantIsolation(t *testing.T) {
	t.Parallel()

	srv, st := newSecSweepServer(t)
	routes := secSweepRoutes(t, srv)
	bodies := newSecSweepBodies(t, srv)
	require.Greater(t, len(routes), 150, "the sweep must see the whole route table")

	// Every route is replayed as tenant B once; the classes below read the
	// same results.
	results := make([]secSweepResult, 0, len(routes))
	// The routes come from the router itself, so a new route is swept without
	// being listed anywhere.
	t.Run("SEC-001 every route of the router is replayed as another tenant", func(t *testing.T) {
		for _, rt := range routes {
			res := secSweepRun(t, srv, st, bodies, rt, secSweepCaller)
			results = append(results, res)
			assert.NotContains(t, res.body, secSweepCanary, "%s leaked tenant A data", secSweepName(rt))
			assert.NotContains(t, res.body, secSweepOwner, "%s named tenant A", secSweepName(rt))
		}
	})

	t.Run("SEC-002 read by id of another project's resource is refused", func(t *testing.T) {
		n := 0
		for _, r := range results {
			if r.route.Method != http.MethodGet || r.params == 0 {
				continue
			}
			if _, ok := secSweepEmptyOK[secSweepName(r.route)]; ok {
				continue
			}
			n++
			assert.GreaterOrEqual(t, r.code, 400, "%s served tenant A's resource to tenant B: %s", secSweepName(r.route), r.body)
		}
		assert.Greater(t, n, 40, "the sweep must cover the by-id read routes")
	})

	t.Run("SEC-002 a foreign resource answers 404 and never 403", func(t *testing.T) {
		n := 0
		for _, r := range results {
			if r.route.Method != http.MethodGet || r.params == 0 || !r.fetchedUnscoped {
				continue
			}
			if _, ok := secSweepEmptyOK[secSweepName(r.route)]; ok {
				continue
			}
			// The handler read tenant A's row by id alone and had to compare
			// the owner itself: that comparison must look like a missing row.
			n++
			assert.Equal(t, http.StatusNotFound, r.code, "%s must answer a foreign id with 404: %s", secSweepName(r.route), r.body)
			assert.NotContains(t, strings.ToLower(r.body), "forbidden", "%s must not say the row exists", secSweepName(r.route))
			assert.NotContains(t, strings.ToLower(r.body), "project", "%s must not name a project mismatch", secSweepName(r.route))
		}
		assert.Greater(t, n, 8, "the sweep must find routes that read by id alone")
	})

	t.Run("SEC-003 list never includes another tenant's rows", func(t *testing.T) {
		n := 0
		for _, r := range results {
			if r.route.Method != http.MethodGet || r.params != 0 {
				continue
			}
			n++
			assert.NotContains(t, r.body, secSweepCanary, "%s listed tenant A rows", secSweepName(r.route))
			assert.NotContains(t, r.body, `"next_cursor":"`, "%s leaked a cursor for tenant A rows", secSweepName(r.route))
		}
		assert.Greater(t, n, 40, "the sweep must cover the list routes")
	})

	t.Run("SEC-004 update delete and action routes on another tenant's id", func(t *testing.T) {
		n := 0
		for _, r := range results {
			if r.route.Method == http.MethodGet || r.params == 0 {
				continue
			}
			if _, ok := secSweepEmptyOK[secSweepName(r.route)]; ok {
				continue
			}
			n++
			assert.GreaterOrEqual(t, r.code, 400, "%s succeeded on tenant A's resource: %s", secSweepName(r.route), r.body)
			assert.Empty(t, r.writes, "%s changed tenant A's data", secSweepName(r.route))
		}
		assert.Greater(t, n, 60, "the sweep must cover the write routes")
	})

	t.Run("SEC-007 nested resources with the wrong parent", func(t *testing.T) {
		n := 0
		for _, r := range results {
			if r.params < 2 {
				continue
			}
			n++
			assert.GreaterOrEqual(t, r.code, 400, "%s served a child of tenant A's parent: %s", secSweepName(r.route), r.body)
			assert.Empty(t, r.writes, "%s changed a child of tenant A's parent", secSweepName(r.route))
		}
		assert.Greater(t, n, 10, "the sweep must cover the nested routes")
	})

	t.Run("SEC-002 the owner is served where the caller is refused", func(t *testing.T) {
		served := 0
		for _, rt := range routes {
			if rt.Method != http.MethodGet || !strings.Contains(rt.Route, "{") {
				continue
			}
			res := secSweepRun(t, srv, st, bodies, rt, secSweepOwner)
			if res.code == http.StatusOK {
				served++
			}
		}
		assert.Greater(t, served, 15, "the owner must reach the same routes, or the sweep proves nothing")
	})
}

func TestSecuritySweepCreateWithForeignParent(t *testing.T) {
	t.Parallel()

	t.Run("SEC-005 create with a foreign parent id is rejected and nothing is created", secSweepForeignParent)
}

func secSweepForeignParent(t *testing.T) {
	t.Parallel()

	srv, st := newSecSweepServer(t)
	bodies := newSecSweepBodies(t, srv)
	bodies.foreignIDs = true

	checked := 0
	var skipped []string
	for _, rt := range secSweepRoutes(t, srv) {
		if rt.Method != http.MethodPost && rt.Method != http.MethodPut && rt.Method != http.MethodPatch {
			continue
		}
		body := bodies.forRoute(rt.Method, rt.Route)
		if !strings.Contains(body, secSweepForeignID) {
			continue
		}
		if reason, ok := secSweepForeignParentSkip[secSweepName(rt)]; ok {
			skipped = append(skipped, secSweepName(rt)+": "+reason)
			continue
		}
		path, _ := secSweepPath(rt.Route)
		start := st.callCount()
		w := httptest.NewRecorder()
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		srv.ServeHTTP(w, secSweepRequest(rt.Method, path, secSweepCaller, body).WithContext(ctx))
		cancel()

		checked++
		assert.NotContains(t, w.Body.String(), secSweepCanary, "%s echoed the foreign parent", secSweepName(rt))
		for _, c := range st.mutationsSince(start) {
			if c.Method == "AppendAuditEvents" {
				continue
			}
			assert.Failf(t, "foreign parent accepted", "%s stored %s with tenant A's parent (status %d)", secSweepName(rt), c.Method, w.Code)
		}
	}
	assert.Greater(t, checked, 20, "the sweep must find the create routes that take a parent id")
	t.Logf("checked=%d skipped=%v", checked, skipped)
}

// secSweepForeignParentSkip lists write routes whose *_id property names a
// subject that is not a tenant resource.
var secSweepForeignParentSkip = map[string]string{
	"POST /v2/instance/sessions/revoke": "session ids belong to the sign-in service, not to a tenant; open to the internal secret only",
	"POST /v2/projects/":                "org-level create, open to the internal secret only; project-scoped callers are refused (checked by SEC-005 project create is internal only)",
}

func TestSecuritySweepProjectCreateIsInternalOnly(t *testing.T) {
	t.Parallel()

	t.Run("SEC-005 a project-scoped caller cannot create a project in another org", secSweepProjectCreate)
}

func secSweepProjectCreate(t *testing.T) {
	t.Parallel()

	srv, st := newSecSweepServer(t)

	in := &CreateProjectInput{}
	in.Body.OrgID = secSweepForeignID
	in.Body.Name = "New"
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{"*"})
	ctx = context.WithValue(ctx, ctxProjectIDKey, secSweepCaller)

	start := st.callCount()
	_, err := srv.handleCreateProject(ctx, in)
	require.Error(t, err, "a project-scoped caller cannot create a project in another org")
	assert.True(t, isHumaStatusError(err, http.StatusForbidden))
	assert.Empty(t, st.mutationsSince(start))
}
