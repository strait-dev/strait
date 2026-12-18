package workflows_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/workflowclient"
)

// valueTransport is Strait for one call whose first uploaded value is gone when the save that names it arrives.
type valueTransport struct {
	mu      sync.Mutex
	uploads int
	saves   []workflowclient.SaveRequest
}

func (v *valueTransport) Save(_ context.Context, body []byte) (status int, answer []byte, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var save workflowclient.SaveRequest
	if err := json.Unmarshal(body, &save); err != nil {
		return 0, nil, err
	}
	v.saves = append(v.saves, save)
	if strings.Contains(string(body), `"values/1"`) {
		return http.StatusUnprocessableEntity, []byte(`{"error":{"code":"value_missing","message":"a value is missing"}}`), nil
	}
	reply := workflowclient.SaveReply{}
	for i := range save.Steps {
		reply.Saved = append(reply.Saved, workflowclient.SavedStep{Fresh: true, State: save.Steps[i].State})
	}
	answer, err = json.Marshal(reply)
	return http.StatusOK, answer, err
}

func (v *valueTransport) Upload(_ context.Context, value []byte) (*workflowclient.ValueRef, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.uploads++
	return &workflowclient.ValueRef{Key: "values/" + strconv.Itoa(v.uploads), Size: int64(len(value))}, nil
}

func (*valueTransport) Steps(context.Context, url.Values) (*workflowclient.Page, error) {
	return &workflowclient.Page{}, nil
}

func (*valueTransport) Download(context.Context, *workflowclient.ValueRef) ([]byte, error) {
	return nil, context.Canceled
}

// WFL-280: errors.json says that a client answers value_missing with one more upload and the same save. It holds for
// each place where a save can name a large value: the result of a step, the input of an invoke, and the input of an
// invoke in a branch of a select.
func TestClientUploadsAMissingValueAgain_WFL280(t *testing.T) {
	t.Parallel()
	large := strings.Repeat("x", 64<<10)
	child := workflowclient.ForChild(workflowclient.Target{Kind: "job", Slug: "child"}, large, 0)
	for name, test := range map[string]struct {
		code workflowclient.Workflow
		want string
	}{
		"WFL-280 result of a step": {func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			_, err := c.Run("big", func(context.Context, workflowclient.StepInfo) (any, error) { return large, nil })
			return "done", err
		}, workflowclient.OutcomeCompleted},
		"WFL-280 input of an invoke": {func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			_, err := c.Invoke("child", workflowclient.Target{Kind: "job", Slug: "child"}, large, 0)
			return "done", err
		}, workflowclient.OutcomeWaiting},
		"WFL-280 input in a branch of a select": {func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
			_, _, err := c.Select("either", map[string]workflowclient.Wait{"child": child, "late": workflowclient.ForSleep(time.Hour)})
			return "done", err
		}, workflowclient.OutcomeWaiting},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			strait := &valueTransport{}
			out := workflowclient.Execute(t.Context(), &workflowclient.Call{
				Protocol: workflowclient.Version, RunID: "run_1", Workflow: "flow", CodeVersion: "v1", Claim: 1, Attempt: 1,
				BudgetMS: 20_000, TimeoutMS: 60_000, Journal: []workflowclient.Row{},
				Limits: workflowclient.CallLimits{InlineBytes: 32 << 10, Steps: 1000, Branches: 200},
			}, test.code, workflowclient.Env{Transport: strait}, time.Now())

			require.Equal(t, test.want, out.Outcome, "%+v", out.Error)
			assert.Equal(t, 2, strait.uploads)
			require.Len(t, strait.saves, 2, "the save is sent again once")
		})
	}
}
