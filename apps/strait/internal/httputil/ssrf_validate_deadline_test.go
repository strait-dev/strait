package httputil

import (
	"context"
	"errors"
	"testing"
	"time"
)

func blockedLookup(t *testing.T) {
	t.Helper()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	orig := lookupHost
	t.Cleanup(func() { lookupHost = orig })
	lookupHost = func(string) ([]string, error) {
		<-release
		return []string{"93.184.216.34"}, nil
	}
}

func returnsWithin(t *testing.T, limit time.Duration, fn func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		return err
	case <-time.After(limit):
		t.Fatalf("the validation was still waiting for DNS after %v", limit)
		return nil
	}
}

// TestDUR334_ValidatingAURLDoesNotWaitForDNSWithoutABound pins that the registration-time check
// resolves the host with a context and a deadline. It called net.LookupHost, which has neither,
// so a name server that never answered held the API request that registered the URL for the
// resolver's own timeouts.
//
//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestDUR334_ValidatingAURLDoesNotWaitForDNSWithoutABound(t *testing.T) {
	t.Run("DUR-334 the context of the caller ends the lookup", func(t *testing.T) {
		blockedLookup(t)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		err := returnsWithin(t, 2*time.Second, func() error {
			return Strict().Validate(ctx, "https://slow-dns.example/hook")
		})
		if err == nil {
			t.Fatal("DUR-334 a URL whose host never resolved was accepted")
		}
		if !errors.Is(err, context.DeadlineExceeded) && err.Error() != "ssrf: DNS lookup failed" {
			t.Fatalf("DUR-334 unexpected error %v", err)
		}
	})

	t.Run("DUR-334 a caller with no context still gets a deadline", func(t *testing.T) {
		blockedLookup(t)
		orig := dnsLookupTimeout
		dnsLookupTimeout = 50 * time.Millisecond
		t.Cleanup(func() { dnsLookupTimeout = orig })
		err := returnsWithin(t, 2*time.Second, func() error {
			return Strict().Validate(context.Background(), "https://slow-dns.example/hook")
		})
		if err == nil {
			t.Fatal("DUR-334 a URL whose host never resolved was accepted")
		}
	})

	t.Run("DUR-334 an answer in time still validates", func(t *testing.T) {
		orig := lookupHost
		t.Cleanup(func() { lookupHost = orig })
		lookupHost = func(string) ([]string, error) { return []string{"93.184.216.34"}, nil }
		if err := Strict().Validate(context.Background(), "https://fast-dns.example/hook"); err != nil {
			t.Fatalf("DUR-334 %v", err)
		}
	})
}
