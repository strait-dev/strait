package workers

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
)

// REST-029: a worker gets public ids. The assignment id has no public form and protocol/worker/v1 shows it as a UUID.
func TestAssignment_REST029_CarriesOneBareUUID(t *testing.T) {
	t.Parallel()
	assignment, err := assignmentSigner{jwtSigningKey: testTokenSigningKey}.assignment(store.GatewayTask{
		ID: domain.NewIDString(), RunID: domain.NewIDString(), WorkerID: "w1", ProjectID: domain.NewIDString(), Attempt: 1,
		Payload: []byte(`{}`), Call: domain.WorkerCall{JobSlug: "pay", Queue: "q", Claim: 1, Deadline: time.Now().Add(time.Minute), TokenExpiresAt: time.Now().Add(time.Minute)},
	}, time.Now())
	require.NoError(t, err)
	message, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(assignment)
	require.NoError(t, err)
	assert.Equal(t, []string{"assignment_id"}, publicidtest.Bare(message), "assignment %s", message)
}

// REST-029: a log line of a worker reaches the stream of its run with the public run id.
func TestLogLine_REST029_CarriesNoBareUUID(t *testing.T) {
	t.Parallel()
	f := newLogLineFixture(t)
	run := domain.NewIDString()
	f.dispatch(t, run)
	f.log(t, "w1", "proj-a", run, "working")

	batches := f.pub.batches
	require.Len(t, batches, 1)
	require.Len(t, batches[0], 1)
	assert.Empty(t, publicidtest.Bare(batches[0][0].Data), "line %s", batches[0][0].Data)
	assert.Contains(t, string(batches[0][0].Data), publicRunID(run))
}
