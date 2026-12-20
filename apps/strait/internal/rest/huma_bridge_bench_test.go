package rest

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func BenchmarkExtractParamsListRuns(b *testing.B) {
	r := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/v2/runs?status=completed&tag_key=team&tag_value=platform&triggered_by=manual&limit=50&cursor=2026-06-03T12:00:00Z", http.NoBody)

	b.ReportAllocs()
	for b.Loop() {
		var input ListRunsInput
		if err := extractParams(r, &input, false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeLargePayload(b *testing.B) {
	raw := []byte(`{"payload":{"blob":"` + strings.Repeat("x", 900<<10) + `"}}`)

	b.ReportAllocs()
	for b.Loop() {
		var body TriggerRequest
		if err := decodeJSONBody(raw, reflect.ValueOf(&body).Elem(), unknownRefused, false); err != nil {
			b.Fatal(err)
		}
	}
}
