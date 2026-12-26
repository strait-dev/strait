package workflows

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// Regression WRK-144: a worker's save of a wait reaches the same checks as one over HTTP. The stream used to write
// every wait as {}, so a workflow on a worker failed at its first sleep, event or invoke.
func TestSaveRequestOf_WRK144_StreamWaitsKeepWhatTheyWaitFor(t *testing.T) {
	t.Parallel()
	ms := int64(1500)
	until := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name string
		kind domain.StepType
		wait *workerv1.StepWait
		want store.WorkflowWaitSpec
	}{
		{"sleep", domain.StepTypeSleep, &workerv1.StepWait{Ms: &ms}, store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep}},
		{"sleep until", domain.StepTypeSleepUntil, &workerv1.StepWait{Until: timestamppb.New(until)}, store.WorkflowWaitSpec{Kind: store.WorkflowWaitSleep}},
		{"event", domain.StepTypeWaitForEvent, &workerv1.StepWait{Event: "conformance.shipped:o1", FilterJson: []byte(`{"data.ok":true}`), TimeoutMs: 60000}, store.WorkflowWaitSpec{Kind: store.WorkflowWaitEvent}},
		{"invoke", domain.StepTypeInvoke, &workerv1.StepWait{Invoke: &workerv1.InvokeTarget{Kind: "workflow", Slug: "conformance-child"}, InputJson: []byte(`{"n":1}`)}, store.WorkflowWaitSpec{Kind: store.WorkflowWaitInvoke}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req, refusal := saveRequestOf(&workerv1.StepSave{Steps: []*workerv1.StepWrite{{
				Name: "cool-off", Type: string(tc.kind), State: StepWaiting, Wait: tc.wait,
			}}})
			require.Nil(t, refusal)
			require.Nil(t, checkWaitSave(req), "the save the stream builds passes the checks of the route")
			waits, err := waitsOf(&req.Steps[0])
			require.Nil(t, err)
			require.Len(t, waits, 1)
			assert.Equal(t, tc.want.Kind, waits[0].Kind)
		})
	}
}

func TestSaveRequestOf_WRK144_StreamWaitFields(t *testing.T) {
	t.Parallel()
	until := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	req, refusal := saveRequestOf(&workerv1.StepSave{Steps: []*workerv1.StepWrite{
		{Name: "a", Type: string(domain.StepTypeSleepUntil), State: StepWaiting, Wait: &workerv1.StepWait{Until: timestamppb.New(until)}},
		{Name: "b", Type: string(domain.StepTypeWaitForEvent), State: StepWaiting, Wait: &workerv1.StepWait{Event: "k", TimeoutMs: 5}},
		{Name: "c", Type: string(domain.StepTypeInvoke), State: StepWaiting, Wait: &workerv1.StepWait{
			Invoke: &workerv1.InvokeTarget{Kind: "job", Slug: "j", Version: "3"}, InputJson: []byte(`[1]`),
		}},
	}})
	require.Nil(t, refusal)
	assert.JSONEq(t, `{"until":"2027-01-02T03:04:05Z"}`, string(req.Steps[0].Wait))
	assert.JSONEq(t, `{"event":"k","timeout_ms":5}`, string(req.Steps[1].Wait))
	assert.JSONEq(t, `{"invoke":{"kind":"job","slug":"j","version":"3"},"input":[1]}`, string(req.Steps[2].Wait))
}

// A protobuf map keeps no order, so the branches of a select saved on a stream are ordered by label.
func TestSaveRequestOf_WRK144_StreamSelectOrdersBranchesByLabel(t *testing.T) {
	t.Parallel()
	ms := int64(1000)
	req, refusal := saveRequestOf(&workerv1.StepSave{Steps: []*workerv1.StepWrite{{
		Name: "first", Type: string(domain.StepTypeSelect), State: StepWaiting,
		Branches: map[string]*workerv1.StepWait{
			"timer": {Ms: &ms},
			"paid":  {Event: "order.paid"},
			"child": {Invoke: &workerv1.InvokeTarget{Kind: "job", Slug: "j"}},
		},
	}}})
	require.Nil(t, refusal)
	require.Nil(t, checkWaitSave(req))
	waits, err := waitsOf(&req.Steps[0])
	require.Nil(t, err)
	require.Len(t, waits, 3)
	assert.Equal(t, []string{"child", "paid", "timer"}, []string{waits[0].Label, waits[1].Label, waits[2].Label})
}

func TestSaveRequestOf_WRK144_StreamWaitThatIsNotJSONIsRefused(t *testing.T) {
	t.Parallel()
	_, refusal := saveRequestOf(&workerv1.StepSave{Steps: []*workerv1.StepWrite{{
		Name: "w", Type: string(domain.StepTypeWaitForEvent), State: StepWaiting,
		Wait: &workerv1.StepWait{Event: "k", FilterJson: []byte(`{not json`)},
	}}})
	require.NotNil(t, refusal)
	assert.Equal(t, CodeBadRequest, refusal.Code)
	assert.Equal(t, "steps[0].wait", refusal.Field)

	_, refusal = saveRequestOf(&workerv1.StepSave{Steps: []*workerv1.StepWrite{{
		Name: "s", Type: string(domain.StepTypeSelect), State: StepWaiting,
		Branches: map[string]*workerv1.StepWait{"x": {Event: "k", InputJson: []byte(`nope`)}},
	}}})
	require.NotNil(t, refusal)
	assert.Equal(t, "steps[0].branches.x", refusal.Field)
}

// Regression WRK-144: a select branch a worker sends as nil reads as an empty wait, as {} does over HTTP, so the save
// judges it and the stream never panics on it.
func TestSaveRequestOf_WRK144_StreamSelectBranchLeftNilReadsAsAnEmptyWait(t *testing.T) {
	t.Parallel()
	_, refusal := saveRequestOf(&workerv1.StepSave{Steps: []*workerv1.StepWrite{{
		Name: "first", Type: string(domain.StepTypeSelect), State: StepWaiting,
		Branches: map[string]*workerv1.StepWait{"empty": nil, "paid": {Event: "order.paid"}},
	}}})
	require.Nil(t, refusal)
	assert.Equal(t, WaitWire{}, waitWireOf(nil))
}
