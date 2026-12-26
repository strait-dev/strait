package rest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"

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
func TypedHandler[I any, O any](s *Server, status int, handler func(ctx context.Context, input *I) (*O, error)) http.HandlerFunc {
	return typedHandler(s, status, unknownRefused, handler)
}

// typedHandler is TypedHandler with what it does with a field that the body does not have.
//
//nolint:gocognit // Validation and run token revalidation run in this order before every handler.
func typedHandler[I any, O any](
	s *Server, status int, unknown unknownFields, handler func(ctx context.Context, input *I) (*O, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var input I
		if err := extractParams(r, &input, s.txPool != nil); err != nil {
			writeTypedError(w, r, paramError(err))
			return
		}
		if hasBodyField(&input) {
			if err := decodeBody(s, r, &input, unknown); err != nil {
				writeTypedError(w, r, bodyError(err))
				return
			}
			takeProjectOfCaller(r.Context(), reflect.ValueOf(&input).Elem().FieldByName("Body"))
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

// paramError is the answer to a parameter that could not be read.
func paramError(err error) error {
	if answered, ok := errors.AsType[*typedAPIError](err); ok {
		return answered
	}
	return &typedAPIError{status: http.StatusBadRequest, apiError: APIError{Message: err.Error()}}
}

// extractParams fills struct fields tagged with `path` or `query` from the request. strictIDs is the one of readIDs.
func extractParams(r *http.Request, input any, strictIDs bool) error {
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
		if err := bindFieldParams(r, t.Field(i).Tag, fv, &query, strictIDs); err != nil {
			return err
		}
	}
	return nil
}

// bindFieldParams sets one input field from the parameters its tags name. query
// is filled the first time a field asks for it.
func bindFieldParams(r *http.Request, tags reflect.StructTag, fv reflect.Value, query *url.Values, strictIDs bool) error {
	if tag := tags.Get(fieldPath); tag != "" {
		if err := setParamField(fv, chi.URLParam(r, tag)); err != nil {
			return fmt.Errorf("path param %q: %w", tag, err)
		}
	}
	if tag := tags.Get("query"); tag != "" {
		if *query == nil {
			*query = r.URL.Query()
		}
		if err := setQueryField(fv, *query, tag, strictIDs); err != nil {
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
// every value: a list with commas, as the document says (statuses=a,b), the name repeated (statuses=a&statuses=b), and
// the name with brackets (statuses[]=a&statuses[]=b).
func setQueryField(fv reflect.Value, query url.Values, tag string, strictIDs bool) error {
	if fv.Kind() == reflect.Slice && fv.Type().Elem().Kind() == reflect.String {
		vals := query[tag]
		if len(vals) == 0 {
			vals = query[tag+"[]"]
		}
		if len(vals) > 0 {
			fv.Set(reflect.ValueOf(strings.Split(strings.Join(vals, ","), ",")))
		}
		return nil
	}
	val, err := readQueryIDs(tag, query.Get(tag), strictIDs)
	if err != nil {
		return err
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
		name, _, _ := strings.Cut(cmp.Or(fld.Tag.Get("json"), fld.Tag.Get("query"), fld.Tag.Get("path")), ",")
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

const (
	// The names of the API's OpenAPI security schemes.
	securitySchemeBearer         = "bearerAuth"
	securitySchemeInternalSecret = "internalSecret"
	headerRetryAfter             = "Retry-After"
)

var bearerSecurity = []map[string][]string{{securitySchemeBearer: {}}}
