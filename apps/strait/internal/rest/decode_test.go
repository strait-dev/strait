package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type decodeProbe struct {
	Name   string          `json:"name"`
	Raw    json.RawMessage `json:"raw"`
	Nested []struct {
		Label string `json:"label"`
	} `json:"nested"`
}

func decodeProbeHandler(t *testing.T, unknown unknownFields, got *decodeProbe) http.HandlerFunc {
	t.Helper()
	srv := &Server{maxRequestBodySize: 1 << 10}
	type in struct{ Body decodeProbe }
	return typedHandler(srv, http.StatusNoContent, unknown, func(_ context.Context, input *in) (*struct{}, error) {
		*got = input.Body
		return nil, nil
	})
}

func sendProbe(t *testing.T, h http.Handler, method, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, "/", strings.NewReader(body)))
	return w
}

func TestREST018_AnUnknownFieldIsRefusedWithItsName(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct{ body, field string }{
		"at the top":       {`{"name":"a","nmea":"b"}`, "nmea"},
		"in a list":        {`{"nested":[{"label":"a","lable":"b"}]}`, "lable"},
		"with its own dot": {`{"a.b":1}`, "a.b"},
	} {
		for _, method := range []string{http.MethodPost, http.MethodPatch} {
			t.Run(name+" "+method, func(t *testing.T) {
				t.Parallel()
				var got decodeProbe
				w := sendProbe(t, decodeProbeHandler(t, unknownRefused, &got), method, tt.body)

				require.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
				answer := decodeAPIError(t, w)
				assert.Equal(t, ErrorCodeValidationFailed, answer.Code)
				assert.Contains(t, answer.Message, tt.field)
				assert.Equal(t, []string{tt.field + ": unknown field"}, answer.Details)
				assert.Zero(t, got, "the handler does not run")
			})
		}
	}
}

func TestREST018_FieldsInsideAFreeDocumentAreNotUnknown(t *testing.T) {
	t.Parallel()
	var got decodeProbe
	w := sendProbe(t, decodeProbeHandler(t, unknownRefused, &got), http.MethodPost, `{"raw":{"anything":1}}`)

	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	assert.JSONEq(t, `{"anything":1}`, string(got.Raw))
}

func TestREST018_TheCallsOfARunIgnoreAnUnknownField(t *testing.T) {
	t.Parallel()
	var got decodeProbe
	w := sendProbe(t, decodeProbeHandler(t, unknownFieldsOf(PlaneRun), &got), http.MethodPost, `{"name":"a","newer":true}`)

	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	assert.Equal(t, "a", got.Name)
	for plane := PlanePublic; plane <= PlaneWorkflowCall; plane++ {
		want := unknownRefused
		if plane == PlaneRun || plane == PlaneWorkflowCall {
			want = unknownIgnored
		}
		assert.Equal(t, want, unknownFieldsOf(plane), "plane %d", plane)
	}
}

func TestSDK091_ANULIsRefusedInEveryBodyAndNotRemoved(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"an escape in a string":       `{"name":"a\u0000b"}`,
		"an escape in a key":          `{"raw":{"a\u0000":1}}`,
		"an escape in a free value":   `{"raw":["x",{"y":"a\u0000b"}]}`,
		"an escape after a backslash": `{"name":"a\\\u0000b"}`,
		"a byte in a string":          "{\"name\":\"a\x00b\"}",
		"a byte after the document":   "{\"name\":\"a\"}\x00",
	} {
		for _, unknown := range []unknownFields{unknownRefused, unknownIgnored} {
			var got decodeProbe
			w := sendProbe(t, decodeProbeHandler(t, unknown, &got), http.MethodPost, body)

			assert.Equal(t, http.StatusBadRequest, w.Code, name)
			answer := decodeAPIError(t, w)
			assert.Equal(t, ErrorCodeBadRequest, answer.Code, name)
			assert.Contains(t, answer.Message, "NUL", name)
			assert.Zero(t, got, name)
		}
	}

	var got decodeProbe
	w := sendProbe(t, decodeProbeHandler(t, unknownRefused, &got), http.MethodPost, `{"name":"the text \\u0000"}`)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	assert.Equal(t, `the text \u0000`, got.Name, "an escaped backslash starts no escape")
}

func TestREST014_ANULInAURLIsRefusedOnEveryOperation(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	for _, path := range []string{"/v2/jobs?cursor=a%00b", "/v2/jobs/a%00b", "/v2/runs?tag_key=%00&tag_value=x"} {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, path, ""))

		assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", path, w.Body.String())
		assert.Contains(t, decodeAPIError(t, w).Message, "NUL", path)
	}
}

// FuzzHoldsNUL checks the search of the raw document against what a decoder reads from it.
func FuzzHoldsNUL(f *testing.F) {
	f.Add("hello\x00world")
	f.Add(`a \u0000 text`)
	f.Add(`\` + "\x00")
	f.Add("")
	f.Fuzz(func(t *testing.T, text string) {
		raw := mustJSONBytes(t, map[string]string{"v": text})

		assert.Equal(t, strings.ContainsRune(text, 0), holdsNUL(raw), "%s", raw)
		var v map[string]string
		err := decodeJSONBody(raw, reflect.ValueOf(&v).Elem(), unknownRefused, false)
		assert.Equal(t, strings.ContainsRune(text, 0), err != nil)
	})
}
