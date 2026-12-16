package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	validator "github.com/go-playground/validator/v10"
)

type ctxKey int

const (
	ctxKeyResponseWriter ctxKey = iota
	ctxKeyRequest
)

// responseWriterFromContext retrieves the http.ResponseWriter stored by TypedHandler.
func responseWriterFromContext(ctx context.Context) http.ResponseWriter {
	if w, ok := ctx.Value(ctxKeyResponseWriter).(http.ResponseWriter); ok {
		return w
	}
	return nil
}

// requestFromContext retrieves the *http.Request stored by TypedHandler.
func requestFromContext(ctx context.Context) *http.Request {
	if r, ok := ctx.Value(ctxKeyRequest).(*http.Request); ok {
		return r
	}
	return nil
}

// noBody is the answer of a handler that returns no output: the route writes its
// status alone, or the handler has already written the response.
func noBody[O any]() (*O, error) {
	var none *O
	return none, nil
}

// TypedHandler creates a chi-compatible http.HandlerFunc from a typed handler function.
// It extracts path/query params into the input struct, decodes JSON body if present,
// validates using the server's validator, and returns the output as JSON.
//
// Input struct field tags:
//   - `path:"name"` for chi URL params
//   - `query:"name"` for query string params
//   - A `Body` field (struct) for JSON request body
//
// Output struct should have a `Body` field containing the response data.
// If handler returns a huma.StatusError, it is mapped to the appropriate HTTP status.
//
//nolint:gocognit // Validation and run token revalidation run in this order before every handler.
func TypedHandler[I any, O any](s *Server, status int, handler func(ctx context.Context, input *I) (*O, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var input I
		if err := extractParams(r, &input); err != nil {
			respondError(w, r, http.StatusBadRequest, err.Error())
			return
		}
		if hasBodyField(&input) {
			if err := decodeBody(s, r, &input); err != nil {
				if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
					respondError(w, r, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body exceeds %d bytes", tooLarge.Limit))
					return
				}
				respondError(w, r, http.StatusBadRequest, "invalid request body: "+err.Error())
				return
			}
		}

		// The input struct's validate tags are enforced here, once, before any
		// handler runs. A handler validates again only what these tags do not
		// reach: the items of a slice with no dive tag. nil validator (test
		// servers) skips this.
		if s.validate != nil {
			if err := s.validate.Struct(&input); err != nil {
				writeTypedError(w, r, newValidationError(err))
				return
			}
		}

		// Store w and r in context for streaming/export handlers that need raw access.
		ctx := context.WithValue(r.Context(), ctxKeyResponseWriter, w)
		ctx = context.WithValue(ctx, ctxKeyRequest, r)
		// Revalidate live run-token state whenever the request was authenticated
		// with a run token (ctxRunIDKey is set by runTokenAuth), rather than
		// gating on the URL path prefix: a path-topology check silently skips
		// revalidation if an SDK route is ever mounted under a different prefix.
		if runID, ok := ctx.Value(ctxRunIDKey).(string); ok && runID != "" {
			if err := s.revalidateRunTokenState(ctx); err != nil {
				writeTypedError(w, r, err)
				return
			}
		}

		output, err := handler(ctx, &input)
		if err != nil {
			writeTypedError(w, r, err)
			return
		}
		if output == nil {
			w.WriteHeader(status)
			return
		}
		respondJSON(w, status, extractBodyField(output))
	}
}

// extractParams fills struct fields tagged with `path` or `query` from the request.
func extractParams(r *http.Request, input any) error {
	v := reflect.ValueOf(input)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return nil
	}
	t := v.Type()
	// URL.Query parses the whole query string on each call, so it is read once.
	var query url.Values
	for i := range t.NumField() {
		fv := v.Field(i)
		if !fv.CanSet() {
			continue
		}
		if err := bindFieldParams(r, t.Field(i).Tag, fv, &query); err != nil {
			return err
		}
	}
	return nil
}

// bindFieldParams sets one input field from the parameters its tags name. query
// is filled the first time a field asks for it.
func bindFieldParams(r *http.Request, tags reflect.StructTag, fv reflect.Value, query *url.Values) error {
	if tag := tags.Get(fieldPath); tag != "" {
		if err := setParamField(fv, chi.URLParam(r, tag)); err != nil {
			return fmt.Errorf("path param %q: %w", tag, err)
		}
	}
	if tag := tags.Get("query"); tag != "" {
		if *query == nil {
			*query = r.URL.Query()
		}
		if err := setQueryField(fv, *query, tag); err != nil {
			return fmt.Errorf("query param %q: %w", tag, err)
		}
	}
	if tag := tags.Get("header"); tag != "" {
		if err := setParamField(fv, r.Header.Get(tag)); err != nil {
			return fmt.Errorf("header %q: %w", tag, err)
		}
	}
	return nil
}

// setParamField sets a field to a parameter the request carries. An absent one
// leaves the field alone.
func setParamField(fv reflect.Value, val string) error {
	if val == "" {
		return nil
	}
	return setStringField(fv, val)
}

// setQueryField sets a field from one query parameter. A []string field takes
// every value, also under the name with brackets (statuses[]=a&statuses[]=b).
func setQueryField(fv reflect.Value, query url.Values, tag string) error {
	if fv.Kind() == reflect.Slice && fv.Type().Elem().Kind() == reflect.String {
		vals := query[tag]
		if len(vals) == 0 {
			vals = query[tag+"[]"]
		}
		if len(vals) > 0 {
			fv.Set(reflect.ValueOf(vals))
		}
		return nil
	}
	val := query.Get(tag)
	if val != "" && isIDField(tag) {
		val = canonicalIDList(val)
	}
	return setParamField(fv, val)
}

func setStringField(fv reflect.Value, val string) error {
	switch fv.Kind() {
	case reflect.String:
		fv.SetString(val)
	case reflect.Int, reflect.Int64:
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			return err
		}
		fv.SetInt(n)
	case reflect.Float64:
		f, err := strconv.ParseFloat(val, 64)
		if err != nil {
			return err
		}
		fv.SetFloat(f)
	case reflect.Bool:
		b, err := strconv.ParseBool(val)
		if err != nil {
			return err
		}
		fv.SetBool(b)
	default:
		return fmt.Errorf("unsupported param type %s", fv.Kind())
	}
	return nil
}

func hasBodyField(input any) bool {
	v := reflect.ValueOf(input)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	return v.Kind() == reflect.Struct && v.FieldByName("Body").IsValid()
}

// nullByteStrippingReader wraps an io.Reader and replaces null bytes (\x00)
// with spaces to prevent Postgres "invalid byte sequence" errors.
type nullByteStrippingReader struct {
	r io.Reader
}

func (n *nullByteStrippingReader) Read(p []byte) (int, error) {
	nr, err := n.r.Read(p)
	for i := range nr {
		if p[i] == 0 {
			p[i] = ' '
		}
	}
	return nr, err
}

func decodeBody(s *Server, r *http.Request, input any) error {
	v := reflect.ValueOf(input)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	bodyField := v.FieldByName("Body")
	if !bodyField.IsValid() || !bodyField.CanAddr() {
		return nil
	}
	defer r.Body.Close()
	return decodeJSONBody(http.MaxBytesReader(nil, r.Body, s.maxRequestBodySize), bodyField)
}

// decodeJSONBody reads a JSON document into v, which is addressable, the way every request body is read.
func decodeJSONBody(body io.Reader, v reflect.Value) error {
	// MaxBytesReader reports an over-limit body as an error, so it is refused
	// with 413 and not read as a truncated, malformed document.
	dec := json.NewDecoder(&nullByteStrippingReader{r: body})
	err := dec.Decode(v.Addr().Interface())
	if errors.Is(err, io.EOF) {
		return nil // empty body is OK -- fields stay at zero values
	}
	if err == nil {
		// Strip null bytes from decoded string fields. JSON \u0000 escapes
		// are decoded by encoding/json into real \x00 bytes which Postgres
		// rejects with "invalid byte sequence".
		stripNullBytesFromStruct(v)
		canonicalizeIDs(v)
	}
	return err
}

// canonicalizeIDs spells every id of a decoded body as ids of a path and the
// request's own project are spelled, so what compares ids as text (a self
// reference, a stored policy, a row looked up by the caller's spelling) sees one
// spelling of each.
func canonicalizeIDs(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			canonicalizeIDs(v.Elem())
		}
	case reflect.Struct:
		for i := range v.NumField() {
			field := v.Field(i)
			name, _, _ := strings.Cut(v.Type().Field(i).Tag.Get("json"), ",")
			if isIDField(name) {
				canonicalizeIDValue(field)
				continue
			}
			canonicalizeIDs(field)
		}
	case reflect.Slice, reflect.Array:
		if elem := v.Type().Elem().Kind(); elem != reflect.Struct && elem != reflect.Pointer {
			return
		}
		for i := range v.Len() {
			canonicalizeIDs(v.Index(i))
		}
	default:
		return
	}
}

// canonicalizeIDValue rewrites the value of an id field: a string, a pointer to
// one or a list of them.
func canonicalizeIDValue(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			canonicalizeIDValue(v.Elem())
		}
	case reflect.String:
		if v.CanSet() {
			v.SetString(canonicalID(v.String()))
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			canonicalizeIDValue(v.Index(i))
		}
	default:
		return
	}
}

// stripNullBytesFromStruct recursively removes \x00 bytes from all string values
// reachable from v, preventing Postgres "invalid byte sequence for encoding UTF8:
// 0x00" errors. It traverses structs, pointers, slices, arrays, maps, and
// interfaces so that NUL bytes decoded from JSON \x00 escapes inside collection
// fields (tags, labels, metadata, nested step structs) are stripped, not just
// those in top-level string fields. Map values and interface contents are not
// addressable, so those are rebuilt through addressable copies.
func stripNullBytesFromStruct(v reflect.Value) {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Struct:
		//nolint:modernize // NumField keeps a settable reflect.Value rather than the descriptor
		for i := range v.NumField() {
			stripNullBytesFromStruct(v.Field(i))
		}
	case reflect.Slice, reflect.Array:
		// A raw JSON payload is a byte slice of up to a megabyte, so a list that
		// cannot hold a string is not walked.
		if !canHoldStrings(v.Type().Elem().Kind()) {
			return
		}
		for i := range v.Len() {
			stripNullBytesFromStruct(v.Index(i))
		}
	case reflect.Map:
		stripNullBytesFromMap(v)
	case reflect.Interface:
		stripNullBytesFromInterface(v)
	case reflect.String:
		stripNullBytesFromString(v)
	default:
		return
	}
}

// stripNullBytesFromInterface replaces the value an interface holds with a
// stripped copy, because the held value itself cannot be set.
func stripNullBytesFromInterface(v reflect.Value) {
	if v.IsNil() || !v.CanSet() {
		return
	}
	inner := v.Elem()
	sanitized := reflect.New(inner.Type()).Elem()
	sanitized.Set(inner)
	stripNullBytesFromStruct(sanitized)
	v.Set(sanitized)
}

func stripNullBytesFromString(v reflect.Value) {
	if !v.CanSet() {
		return
	}
	if s := v.String(); strings.ContainsRune(s, 0) {
		v.SetString(strings.ReplaceAll(s, "\x00", ""))
	}
}

// canHoldStrings reports whether a value of the kind can be or contain a string.
func canHoldStrings(kind reflect.Kind) bool {
	switch kind {
	case reflect.String, reflect.Struct, reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map, reflect.Interface:
		return true
	default:
		return false
	}
}

// stripNullBytesFromMap rebuilds a map's string-bearing keys and values with NUL
// bytes removed. Map entries are not addressable, so each key and value is copied
// into an addressable temporary, sanitized recursively, and written back.
func stripNullBytesFromMap(v reflect.Value) {
	// CanInterface is false for values reached through unexported fields; their
	// keys/values cannot be read or written via reflection, so skip them rather
	// than panic. Request input structs expose their collection fields, so this
	// only guards against incidental unexported maps in nested types.
	if v.IsNil() || !v.CanInterface() {
		return
	}
	for _, k := range v.MapKeys() {
		val := v.MapIndex(k)
		sanitizedVal := reflect.New(val.Type()).Elem()
		sanitizedVal.Set(val)
		stripNullBytesFromStruct(sanitizedVal)

		sanitizedKey := reflect.New(k.Type()).Elem()
		sanitizedKey.Set(k)
		stripNullBytesFromStruct(sanitizedKey)

		if sanitizedKey.Interface() != k.Interface() {
			v.SetMapIndex(k, reflect.Value{})
		}
		v.SetMapIndex(sanitizedKey, sanitizedVal)
	}
}

func extractBodyField(output any) any {
	v := reflect.ValueOf(output)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() == reflect.Struct {
		if bodyField := v.FieldByName("Body"); bodyField.IsValid() {
			return bodyField.Interface()
		}
	}
	return output
}

func writeTypedError(w http.ResponseWriter, r *http.Request, err error) {
	if internal, ok := errors.AsType[*internalServerError](err); ok {
		writeAnswer(w, r, answerOf(err), internal.Error())
		return
	}
	// Raw JSON status errors carry the whole body (SDK handlers).
	if rse, ok := errors.AsType[*rawStatusError](err); ok {
		respondJSON(w, rse.status, rse.body)
		return
	}
	writeAnswer(w, r, answerOf(err), "typed handler")
}

// typedAPIError wraps an APIError with an HTTP status code for use in typed handlers.
// answerOf passes the full APIError (with Code, Message, Details) to the client.
type typedAPIError struct {
	status   int
	apiError APIError
	headers  map[string]string
	// cause is what the log records of an answer the API chose over a failure.
	cause error
}

func (e *typedAPIError) Error() string {
	return e.apiError.Message
}

func (e *typedAPIError) GetStatus() int {
	return e.status
}

// rawStatusError writes a raw JSON body with a specific HTTP status code.
// It is used by SDK handlers that return structured error bodies (e.g.,
// {"error": "token_budget_exceeded", "current": 100, "limit": 50}) that
// must not be wrapped in the standard ErrorResponse envelope.
type rawStatusError struct {
	status int
	body   any
}

func (e *rawStatusError) Error() string {
	return fmt.Sprintf("raw status error %d", e.status)
}

func (e *rawStatusError) GetStatus() int {
	return e.status
}

// newRequestValidator builds the request validator and registers a tag-name
// function so validation error messages reference the public JSON field name
// (e.g. "project_id") rather than the internal Go struct field name
// (e.g. "ProjectID"), avoiding disclosure of internal type details in 422s.
func newRequestValidator() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(fld reflect.StructField) string {
		name, _, _ := strings.Cut(fld.Tag.Get("json"), ",")
		if name == "" || name == "-" {
			return fld.Name
		}
		return name
	})
	return v
}

// validationFailedMessage is the message of every validation_failed response.
const validationFailedMessage = "validation failed"

// newValidationError creates a typedAPIError for struct validation failures.
// Field-level validation failures are surfaced as 422 Unprocessable Entity
// with the canonical validation_failed code; non-validation errors fall back
// to 400 bad_request.
func newValidationError(err error) error {
	if ve, ok := errors.AsType[validator.ValidationErrors](err); ok {
		messages := make([]string, 0, len(ve))
		for _, fe := range ve {
			messages = append(messages, fmt.Sprintf("%s: failed on '%s'", fe.Field(), fe.Tag()))
		}
		return &typedAPIError{
			status: http.StatusUnprocessableEntity,
			apiError: APIError{
				Code:    ErrorCodeValidationFailed,
				Message: validationFailedMessage,
				Details: messages,
			},
		}
	}
	return &typedAPIError{
		status: http.StatusBadRequest,
		apiError: APIError{
			Code:    ErrorCodeBadRequest,
			Message: "invalid request",
		},
	}
}

// OpMeta holds OpenAPI operation metadata used by RegisterTypedOp.
type OpMeta struct {
	ID          string
	Method      string
	Path        string
	Summary     string
	Description string
	Tags        []string
	Security    []map[string][]string
	Errors      []int
}

const (
	// securitySchemeBearer is the name of the API's one OpenAPI security scheme.
	securitySchemeBearer = "bearerAuth"
	headerRetryAfter     = "Retry-After"
)

var bearerSecurity = []map[string][]string{{securitySchemeBearer: {}}}

var pathParam = regexp.MustCompile(`\{(\w+)\}`)

// errorsOfPath is the statuses an operation declares, with the 400 that
// requireUUIDPath answers on every path that takes a UUID. The SDK plane compares
// the run of a token first and answers 403.
func errorsOfPath(path string, declared []int) []int {
	if strings.HasPrefix(path, "/sdk/") || slices.Contains(declared, http.StatusBadRequest) {
		return declared
	}
	for _, param := range pathParam.FindAllStringSubmatch(path, -1) {
		if !isTextPathParam(path, param[1]) {
			return append([]int{http.StatusBadRequest}, declared...)
		}
	}
	return declared
}

// RegisterTypedOp registers a Huma doc-only operation using the real handler's
// Input/Output types. This eliminates the need for separate stub types in
// huma_operations.go -- the OpenAPI spec is generated directly from the types
// the actual handler uses.
func RegisterTypedOp[I any, O any](api huma.API, meta OpMeta, _ func(context.Context, *I) (*O, error)) {
	huma.Register(api, huma.Operation{
		OperationID: meta.ID,
		Method:      meta.Method,
		Path:        meta.Path,
		Summary:     meta.Summary,
		Description: meta.Description,
		Tags:        meta.Tags,
		Security:    meta.Security,
		Errors:      errorsOfPath(meta.Path, meta.Errors),
	}, func(_ context.Context, _ *I) (*O, error) {
		return nil, nil //nolint:nilnil // doc-only stub for OpenAPI generation
	})
}
