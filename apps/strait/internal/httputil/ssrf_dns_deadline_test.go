package httputil

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// TestDUR330_TheGuardedDialDoesNotOutliveItsContextInADNSLookup pins that the lookup the SSRF
// guard makes before it dials ends with the context of the dial. net.LookupHost takes no context,
// so a name server that never answers held the calling goroutine, and the request slot behind
// it, for the resolver's own timeouts after the request was canceled.
//
//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestDUR330_TheGuardedDialDoesNotOutliveItsContextInADNSLookup(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	orig := lookupHost
	t.Cleanup(func() { lookupHost = orig })
	lookupHost = func(string) ([]string, error) {
		<-release
		return []string{"93.184.216.34"}, nil
	}
	dial := safeDialContext(nil, func(context.Context, string, string) (net.Conn, error) {
		t.Error("the dial ran although the lookup never answered")
		return nil, errors.New("unreachable")
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := dial(ctx, "tcp", "slow-dns.example:443")
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("DUR-330 the dial succeeded without an answer from DNS")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("DUR-330 the dial waited on DNS after its context ended")
	}
}

// TestDUR330_ALookupThatAnswersInTimeStillDials keeps the answer path as it was.
//
//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestDUR330_ALookupThatAnswersInTimeStillDials(t *testing.T) {
	orig := lookupHost
	t.Cleanup(func() { lookupHost = orig })
	lookupHost = func(string) ([]string, error) { return []string{"93.184.216.34"}, nil }
	var dialed string
	dial := safeDialContext(nil, func(_ context.Context, _, address string) (net.Conn, error) {
		dialed = address
		return nil, errors.New("stop")
	})
	_, _ = dial(context.Background(), "tcp", "fast-dns.example:443")
	if dialed != "93.184.216.34:443" {
		t.Fatalf("DUR-330 dialed %q, want the vetted address", dialed)
	}
}
