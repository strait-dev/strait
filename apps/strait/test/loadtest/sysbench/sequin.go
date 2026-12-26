package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"
)

const (
	sequinConsumer = "sysbench-consumer"
	sequinToken    = "sysbench-sequin-token"
	// sequinPollHold is how long an empty receive blocks, so the pull loop of
	// the baseline binary does not spin against a server that never has data.
	sequinPollHold = 200 * time.Millisecond
)

// fakeSequin stands in for the change-data-capture service the pre-v2 binary
// requires at startup. It reports one healthy consumer and never returns a
// message, so the run path is measured without the CDC consumer's own work.
// The v2 binary has no such dependency and ignores the settings.
type fakeSequin struct {
	URL      string
	listener net.Listener
	server   *http.Server
}

func startFakeSequin() (*fakeSequin, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", net.JoinHostPort(serverMachine.Self, "0"))
	if err != nil {
		return nil, fmt.Errorf("listen for the fake sequin: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/health":
			_, _ = w.Write([]byte(`{"ok":true}`))
		case strings.HasPrefix(r.URL.Path, "/api/sinks/"):
			_, _ = fmt.Fprintf(w, `{"name":%q,"status":"active","health":{"status":"healthy"}}`, sequinConsumer)
		case strings.HasSuffix(r.URL.Path, "/receive"):
			time.Sleep(sequinPollHold)
			_, _ = w.Write([]byte(`{"data":[]}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})
	s := &fakeSequin{
		URL:      "http://" + listener.Addr().String(),
		listener: listener,
		server:   &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second},
	}
	serve("the fake sequin", s.server, listener)
	return s, nil
}

func (s *fakeSequin) close() {
	_ = s.server.Close()
}

// settings returns the environment the baseline binary needs to find the fake.
func (s *fakeSequin) settings() map[string]string {
	return map[string]string{
		"SEQUIN_BASE_URL":      s.URL,
		"SEQUIN_CONSUMER_NAME": sequinConsumer,
		"SEQUIN_API_TOKEN":     sequinToken,
	}
}
