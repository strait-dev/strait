//go:build crash

package crash

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"
)

// newFakeSequin serves the few Sequin API calls the binary makes at startup
// and in its CDC pull loop. It never has messages: run state lives in
// Postgres, so the crash suite does not need change data capture.
func newFakeSequin() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /api/sinks/{name}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{
			"name":   r.PathValue("name"),
			"status": "active",
			"health": map[string]any{"status": "healthy"},
		})
	})
	mux.HandleFunc("POST /api/sinks", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"status": "active"})
	})
	mux.HandleFunc("POST /api/http_pull_consumers/{name}/{op}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("op") == "receive" {
			// Hold the long poll briefly so the consumer loop does not spin.
			wait := 500 * time.Millisecond
			select {
			case <-r.Context().Done():
				return
			case <-time.After(wait):
			}
			writeJSON(w, map[string]any{"data": []any{}})
			return
		}
		if !strings.EqualFold(r.PathValue("op"), "ack") && !strings.EqualFold(r.PathValue("op"), "nack") {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, map[string]any{"success": true})
	})
	return httptest.NewServer(mux)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
