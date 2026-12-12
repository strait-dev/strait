package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func BenchmarkExtractParamsListRuns(b *testing.B) {
	r := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/v1/runs?status=completed&tag_key=team&tag_value=platform&triggered_by=manual&limit=50&cursor=2026-06-03T12:00:00Z", http.NoBody)

	b.ReportAllocs()
	for b.Loop() {
		var input ListRunsInput
		if err := extractParams(r, &input); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStripNullBytesLargePayload(b *testing.B) {
	body := TriggerRequest{Payload: json.RawMessage(`{"blob":"` + strings.Repeat("x", 900<<10) + `"}`)}

	b.ReportAllocs()
	for b.Loop() {
		stripNullBytesFromStruct(reflect.ValueOf(&body).Elem())
	}
}
