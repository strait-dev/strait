package workflows

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The body of a save is read into a buffer of its Content-Length; a body that says it is over 1 MiB is refused
// too_large without being read, and a body of unknown length is still read up to 1 MiB.
func TestStepRoutesSave_BodyFromContentLength(t *testing.T) {
	t.Parallel()
	h := stepRouter(NewSaver(answeringSaveStore{}))
	body := `{"steps":[{"name":"a","type":"run","state":"completed","result":{"n":1}}]}`

	rec := postBody(t, h, strings.NewReader(body), int64(len(body)))
	assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	rec = postBody(t, h, strings.NewReader(body), -1)
	assert.Equal(t, http.StatusOK, rec.Code, "a chunked body is read as before: %s", rec.Body.String())

	unread := &countingReader{r: strings.NewReader(body)}
	rec = postBody(t, h, unread, MaxSaveBytes+1)
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), CodeTooLarge)
	assert.Zero(t, unread.n, "a body that says it is too large is not read")

	rec = postBody(t, h, strings.NewReader(strings.Repeat(" ", MaxSaveBytes+1)), -1)
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, "a chunked body over 1 MiB is still refused")
}

type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

// Over HTTP a result is checked as JSON once, by the decode of the body; what that decode lets through (bytes that
// are not UTF-8 inside a string, a result nested too deep) is still refused.
func TestStepRoutesSave_ResultCheckedOnce(t *testing.T) {
	t.Parallel()
	h := stepRouter(NewSaver(answeringSaveStore{}))
	for name, result := range map[string]string{
		"not UTF-8": "\"\xff\"",
		"too deep":  strings.Repeat("[", MaxJSONDepth+1) + strings.Repeat("]", MaxJSONDepth+1),
	} {
		body := `{"steps":[{"name":"a","type":"run","state":"completed","result":` + result + `}]}`
		rec := postBody(t, h, strings.NewReader(body), int64(len(body)))
		assert.Equal(t, http.StatusBadRequest, rec.Code, "%s: %s", name, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "steps[0].result", name)
	}
	body := `{"steps":[{"name":"a","type":"run","state":"completed","result":{"n":1}]}`
	rec := postBody(t, h, strings.NewReader(body), int64(len(body)))
	assert.Equal(t, http.StatusBadRequest, rec.Code, "a body that is not JSON is refused by its decode")
}
