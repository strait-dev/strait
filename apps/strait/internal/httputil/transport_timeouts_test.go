package httputil

import (
	"testing"
	"time"
)

// TestDUR331_TheExternalTransportBoundsATLSHandshake pins that a peer which accepts the TCP
// connection and never answers the ClientHello does not hold a connection slot until the caller's
// own timeout, which is minutes for a customer call and absent for a caller that relies on its
// context. A zero TLSHandshakeTimeout means no limit.
func TestDUR331_TheExternalTransportBoundsATLSHandshake(t *testing.T) {
	t.Parallel()

	for _, allowPrivate := range []bool{false, true} {
		tr := NewExternalTransport(AllowPrivate(allowPrivate))
		if tr.TLSHandshakeTimeout <= 0 || tr.TLSHandshakeTimeout > time.Minute {
			t.Fatalf("DUR-331 allowPrivate=%v: TLS handshake timeout is %v, want a bound of at most a minute",
				allowPrivate, tr.TLSHandshakeTimeout)
		}
	}
}
