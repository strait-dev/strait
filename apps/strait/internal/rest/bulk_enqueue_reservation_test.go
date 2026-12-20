package rest

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The count of a bulk trigger is read before the handler reads the request, which has to find the
// body as the caller sent it.
func TestPeekRequestBody_LeavesTheBody(t *testing.T) {
	t.Parallel()
	const limit = 16
	broken := errors.New("connection reset")
	for _, c := range []struct {
		name  string
		sent  io.Reader
		whole bool
		body  string
		err   error
	}{
		{name: "a body within the limit", sent: strings.NewReader("0123456789"), whole: true, body: "0123456789"},
		{name: "a body at the limit", sent: strings.NewReader(strings.Repeat("a", limit)), whole: true, body: strings.Repeat("a", limit)},
		{name: "a body over the limit", sent: strings.NewReader(strings.Repeat("a", 3*limit)), body: strings.Repeat("a", 3*limit)},
		{name: "a body that breaks off", sent: io.MultiReader(strings.NewReader("01234"), iotest.ErrReader(broken)), body: "01234", err: broken},
	} {
		t.Run("RUNS-447 "+c.name, func(t *testing.T) {
			t.Parallel()
			srv := &Server{maxRequestBodySize: limit}
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", c.sent)

			peeked, whole := srv.peekRequestBody(r)

			assert.Equal(t, c.whole, whole)
			if whole {
				assert.Equal(t, c.body, string(peeked))
			}
			read, err := io.ReadAll(r.Body)
			assert.Equal(t, c.body, string(read))
			require.ErrorIs(t, err, c.err)
		})
	}
}
