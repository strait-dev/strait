package workers

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/workers/proto/workerv1"
)

type recordedStepSave struct {
	workerID, projectID, environmentID, runID string
}

type fakeStreamStepSaver struct {
	got []recordedStepSave
}

func (f *fakeStreamStepSaver) SaveStreamSteps(_ context.Context, workerID, projectID, environmentID, runID string, msg *workerv1.StepSave) *workerv1.StepSaveReply {
	f.got = append(f.got, recordedStepSave{workerID: workerID, projectID: projectID, environmentID: environmentID, runID: runID})
	return &workerv1.StepSaveReply{RunId: msg.GetRunId(), AssignmentId: msg.GetAssignmentId(), SaveId: msg.GetSaveId(), Saved: []*workerv1.SavedStep{{Fresh: true, State: "completed"}}}
}

// A save on the stream goes to the saver with the tenant and worker of the stream's registration and the internal
// id of the run, and its reply is queued on the same stream with the save id it answers.
func TestStepSave_TenantFromStream_WRK144(t *testing.T) {
	t.Parallel()
	registry := NewConnectionRegistry()
	sendCh := make(chan *workerv1.ServerMessage, 4)
	registerDispatchTestWorker(t, registry, sendCh)
	saver := &fakeStreamStepSaver{}
	svc := &workerService{registry: registry, stepSaver: saver}

	const public = "run_01h455vb4pex5vsknk084sn02q"
	svc.handleStepSave(t.Context(), "w1", "proj-a", &workerv1.StepSave{RunId: public, AssignmentId: "a1", ClaimGeneration: 2, SaveId: 7})

	require.Len(t, saver.got, 1)
	assert.Equal(t, recordedStepSave{workerID: "w1", projectID: "proj-a", runID: internalRunID(public)}, saver.got[0])
	require.Len(t, sendCh, 1)
	reply := (<-sendCh).GetStepSaveReply()
	require.NotNil(t, reply)
	assert.Equal(t, int64(7), reply.GetSaveId())
	assert.Len(t, reply.GetSaved(), 1)
}

// A worker that is not connected to this gateway gets no save done for it, and a gateway without a saver says so
// instead of dropping the save.
func TestStepSave_NoSaverOrNoStream(t *testing.T) {
	t.Parallel()
	registry := NewConnectionRegistry()
	sendCh := make(chan *workerv1.ServerMessage, 4)
	registerDispatchTestWorker(t, registry, sendCh)
	saver := &fakeStreamStepSaver{}

	(&workerService{registry: registry, stepSaver: saver}).handleStepSave(t.Context(), "w2", "proj-a", &workerv1.StepSave{RunId: "r", SaveId: 1})
	assert.Empty(t, saver.got)
	assert.Empty(t, sendCh)

	(&workerService{registry: registry}).handleStepSave(t.Context(), "w1", "proj-a", &workerv1.StepSave{RunId: "r", SaveId: 2})
	require.Len(t, sendCh, 1)
	assert.Equal(t, "service_unavailable", (<-sendCh).GetStepSaveReply().GetError().GetCode())
}
