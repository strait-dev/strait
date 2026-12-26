package workflows

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// saveBody is a save of steps steps, each with a result of about size bytes.
func saveBody(steps, size int) []byte {
	var b strings.Builder
	b.WriteString(`{"met":0,"steps":[`)
	value := strings.Repeat("x", size)
	for i := range steps {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"name":"step-%d","type":"run","state":"completed","result":{"v":%q}}`, i, value)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

// BenchmarkStepRoutesSave is the server side of one save over HTTP, from the body to the answer, with a statement
// that answers at once: reading and checking the body is what it measures.
func BenchmarkStepRoutesSave(b *testing.B) {
	now := time.Now()
	token, err := SignCallToken(httpKey, CallToken{Subject: httpRun, Attempt: 1, Claim: 3, ProjectID: httpProject}, now, now.Add(time.Hour))
	if err != nil {
		b.Fatal(err)
	}
	h := stepRouter(NewSaver(answeringSaveStore{}))
	for _, size := range []struct {
		name        string
		steps, each int
	}{{"1x100B", 1, 100}, {"10x2KB", 10, 2 << 10}, {"4x200KB", 4, 200 << 10}} {
		body := saveBody(size.steps, size.each)
		b.Run(size.name, func(b *testing.B) {
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for b.Loop() {
				req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/sdk/v1/runs/"+httpRun+"/steps", bytes.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+token)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatal(rec.Code, rec.Body.String())
				}
			}
		})
	}
}
