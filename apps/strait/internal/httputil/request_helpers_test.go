package httputil

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// getResponse sends a GET bound to the test's context.
func getResponse(t *testing.T, client *http.Client, url string) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	require.NoError(t, err)
	return client.Do(req)
}

// getError sends a GET that is expected to be refused and returns why.
func getError(t *testing.T, client *http.Client, url string) error {
	t.Helper()
	resp, err := getResponse(t, client, url)
	if err == nil {
		_ = resp.Body.Close()
	}
	return err
}
