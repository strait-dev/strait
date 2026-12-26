package dispatch

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/publicid/publicidtest"
)

// REST-029: a call of a customer's endpoint names the run and the job by their public ids, and its signature covers
// the run id the endpoint reads in the header.
func TestHTTPTarget_REST029_NoHeaderCarriesABareUUID(t *testing.T) {
	t.Parallel()
	recorder, target := newHeaderRecorder(t)
	run, job := domain.NewIDString(), domain.NewIDString()
	payload := []byte(`{"order":7}`)
	_, err := Call(t.Context(), target, payload, Options{RunID: run, JobID: job, Key: runKey(t, run), Attempt: 1, Claim: 1})
	require.NoError(t, err)

	require.Len(t, recorder.all(), 1)
	header := recorder.all()[0]
	assert.Empty(t, publicidtest.BareHeaders(header), "headers %v", header)
	assert.Equal(t, publicid.Encode(domain.IDPrefixRun, run), header.Get("X-Run-Id"))
	assert.Equal(t, publicid.Encode(domain.IDPrefixJob, job), header.Get("X-Job-Id"))
	assert.Equal(t, straitcrypto.SignRequest([]byte(testSecret), header.Get(HeaderTimestamp), header.Get("X-Run-Id"), payload), header.Get(HeaderSignature))

	claims, err := straitcrypto.ParseRunToken(testRunTokenKey, header.Get(HeaderRunToken), time.Now)
	require.NoError(t, err)
	assert.Equal(t, run, claims.Subject, "the server compares the token with the id it keeps")
}
