package dispatch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPTargetRefusesAnUnprovableCall(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		strip func(*HTTPTarget)
		want  error
	}{
		"DISP-066 a target with no signing secret is refused before send": {
			strip: func(target *HTTPTarget) { target.SigningSecret = "" },
			want:  ErrNoSigningSecret,
		},
		"DISP-072 a target with no run token key is refused before send": {
			strip: func(target *HTTPTarget) { target.RunTokenKey = "" },
			want:  ErrNoRunTokenKey,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(srv.Close)
			target := testHTTPTarget(srv.Client(), srv.URL)
			tc.strip(target)

			_, err := Call(context.Background(), target, []byte(`{}`), testOptions())

			require.ErrorIs(t, err, tc.want)
			var setupErr *SetupError
			require.ErrorAs(t, err, &setupErr)
			assert.True(t, setupErr.Permanent)
			assert.Zero(t, hits.Load(), "nothing may leave")
			assert.NotContains(t, err.Error(), testSecret)
			assert.NotContains(t, err.Error(), testRunTokenKey)
		})
	}
}
