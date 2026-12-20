package publicidtest_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
)

// The check the channel tests rely on sees an id at any depth, inside a text and as a key.
func TestBare_FindsAnIDWhereverItIs(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString()
	message := `{"a":"` + id + `","b":[{"c":"see ` + id + `"},1],"d":{"` + id + `":true},"e":"run_01ma47ahe7fhfrztc0j3r8me8g"}`
	assert.Equal(t, []string{"a", "b[0].c", "d." + id}, publicidtest.Bare([]byte(message)))
	assert.Equal(t, []string{""}, publicidtest.Bare([]byte("run "+id)))
	assert.Empty(t, publicidtest.Bare([]byte(`{"a":null}`)))

	headers := http.Header{}
	headers.Set("X-Run-Id", id)
	headers.Set("X-Job-Id", "job_01ma47ahe7fhfrztc0j3r8me8g")
	assert.Equal(t, []string{"X-Run-Id"}, publicidtest.BareHeaders(headers))
}
