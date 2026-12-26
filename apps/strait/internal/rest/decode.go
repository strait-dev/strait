package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
)

// unknownFields is what a decoder does with a field that the body of the route does not have.
type unknownFields int

const (
	// unknownRefused is for the calls of a customer: a field that is misspelled, or of another version, is told to
	// them and not dropped.
	unknownRefused unknownFields = iota
	// unknownIgnored is for the calls of a run, so an SDK that is newer than the server works with it.
	unknownIgnored
)

// unknownFieldsOf is the rule of the routes of a plane.
func unknownFieldsOf(plane Plane) unknownFields {
	if plane == PlaneRun || plane == PlaneWorkflowCall {
		return unknownIgnored
	}
	return unknownRefused
}

// unknownFieldError is a field that the body of a route does not have.
type unknownFieldError struct{ field string }

func (e *unknownFieldError) Error() string { return "unknown field " + e.field }

// errHoldsNUL refuses a NUL character. No text column holds one, and to drop it would make two values that the caller
// tells apart, such as two idempotency keys, the same.
var errHoldsNUL = errors.New(`it holds a NUL character (\u0000)`)

// bodyError is the answer to a request body that could not be read.
func bodyError(err error) error {
	if answered, ok := errors.AsType[*typedAPIError](err); ok {
		return answered
	}
	if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return &typedAPIError{status: http.StatusRequestEntityTooLarge, apiError: APIError{
			Message: fmt.Sprintf("request body exceeds %d bytes", tooLarge.Limit),
		}}
	}
	if unknown, ok := errors.AsType[*unknownFieldError](err); ok {
		return &typedAPIError{status: http.StatusUnprocessableEntity, apiError: APIError{
			Message: fmt.Sprintf("the request body has no field %q", unknown.field),
			Details: []string{unknown.field + ": unknown field"},
		}}
	}
	return &typedAPIError{status: http.StatusBadRequest, apiError: APIError{Message: "invalid request body: " + err.Error()}}
}

func decodeBody(s *Server, r *http.Request, input any, unknown unknownFields) error {
	v := reflect.ValueOf(input)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	bodyField := v.FieldByName("Body")
	if !bodyField.IsValid() || !bodyField.CanAddr() {
		return nil
	}
	defer r.Body.Close()
	// MaxBytesReader reports an over-limit body as an error, so it is refused with 413 and not read as a truncated,
	// malformed document.
	raw, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, s.maxRequestBodySize))
	if err != nil {
		return err
	}
	if err := decodeJSONBody(raw, bodyField, unknown, s.txPool != nil); err != nil {
		return err
	}
	if r.Method != http.MethodPatch {
		return nil
	}
	return clearNullFields(raw, bodyField)
}

// decodeJSONBody reads a JSON document into v, which is addressable, the way every request body is read. An empty
// body leaves the fields at their zero values. strictIDs is the one of readIDs.
func decodeJSONBody(raw []byte, v reflect.Value, unknown unknownFields, strictIDs bool) error {
	if holdsNUL(raw) {
		return errHoldsNUL
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if unknown == unknownRefused {
		dec.DisallowUnknownFields()
	}
	err := dec.Decode(v.Addr().Interface())
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		if quoted, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
			return &unknownFieldError{field: strings.Trim(quoted, `"`)}
		}
		return err
	}
	return readIDs(v, strictIDs)
}

// holdsNUL reports a NUL in a JSON document, as a byte or as its escape.
func holdsNUL(raw []byte) bool {
	if bytes.IndexByte(raw, 0) >= 0 {
		return true
	}
	escape := []byte(`\u0000`)
	for at := 0; ; {
		next := bytes.Index(raw[at:], escape)
		if next < 0 {
			return false
		}
		at += next
		// A backslash that is escaped itself starts no escape: \\u0000 is a backslash and the text u0000.
		before := at - len(bytes.TrimRight(raw[:at], `\`)) //nolint:nilaway // An empty body has no escape.
		if before%2 == 0 {
			return true
		}
		at += len(escape)
	}
}

// refuseNULInURL refuses a request whose path or query holds a NUL, before a handler reads either.
func refuseNULInURL(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.RawQuery, "%00") || strings.ContainsRune(r.URL.Path, 0) {
			respondError(w, r, http.StatusBadRequest, "invalid request: "+errHoldsNUL.Error())
			return
		}
		next.ServeHTTP(w, r)
	})
}

// takeProjectOfCaller fills the project of a body that names none with the one the request acts in. A handler still
// checks a project that the body names against the caller, and one whose caller has no project finds the field empty.
func takeProjectOfCaller(ctx context.Context, body reflect.Value) {
	if body.Kind() != reflect.Struct {
		return
	}
	if project := body.FieldByName("ProjectID"); project.Kind() == reflect.String && project.String() == "" {
		project.SetString(projectIDFromContext(ctx))
	}
}

// clearNullFields makes the null of a change clear its field. encoding/json reads a null and an absent field as the
// same nil, which a change takes as "leave it": a null is made the zero value here, so the checks of the field decide
// whether it may be empty. A field that has no empty value, a switch or one tagged patch:"set", refuses it.
func clearNullFields(raw []byte, body reflect.Value) error {
	if body.Kind() == reflect.Pointer {
		body = body.Elem()
	}
	if len(bytes.TrimSpace(raw)) == 0 || body.Kind() != reflect.Struct {
		return nil
	}
	var named map[string]json.RawMessage
	if err := json.Unmarshal(raw, &named); err != nil {
		return err
	}
	for i := range body.NumField() {
		tags := body.Type().Field(i).Tag
		name, _, _ := strings.Cut(tags.Get("json"), ",")
		if value, ok := named[name]; !ok || string(value) != jsonNull {
			continue
		}
		if !clearField(body.Field(i), tags.Get("patch") == "set") {
			return fmt.Errorf("%s cannot be null", name)
		}
	}
	return nil
}

// clearField gives a field its empty value, and reports false when it has none. mustBeSet marks one that a rule of
// its own keeps from being empty.
func clearField(field reflect.Value, mustBeSet bool) bool {
	if field.Kind() == reflect.Slice || field.Kind() == reflect.Map {
		field.Set(emptyOf(field.Type()))
		return true
	}
	if mustBeSet || field.Kind() != reflect.Pointer || field.Type().Elem().Kind() == reflect.Bool {
		return false
	}
	field.Set(reflect.New(field.Type().Elem()))
	if kind := field.Elem().Kind(); kind == reflect.Slice || kind == reflect.Map {
		field.Elem().Set(emptyOf(field.Type().Elem()))
	}
	return true
}

// emptyOf is an empty map or slice of a type. Raw JSON is bytes that have to be a document, so its empty value is nil.
func emptyOf(t reflect.Type) reflect.Value {
	switch {
	case t == reflect.TypeFor[json.RawMessage]():
		return reflect.Zero(t)
	case t.Kind() == reflect.Map:
		return reflect.MakeMap(t)
	default:
		return reflect.MakeSlice(t, 0, 0)
	}
}
