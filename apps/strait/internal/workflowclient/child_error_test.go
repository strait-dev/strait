package workflowclient

import (
	"encoding/json/jsontext"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// childFailure is the error Strait saves on an invoke whose child ended dead_letter without a typed error.
func childFailure() *ErrorBody {
	return &ErrorBody{Type: TypeChildFailed, Message: "the child run failed", Retry: new(false), Reason: "dead_letter"}
}

// invokeOnce calls one invoke and returns the error the code got.
func invokeOnce(t *testing.T, call *Call, transport Transport) error {
	t.Helper()
	var got error
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		_, got = c.Invoke("child", Target{Kind: "job", Slug: "send-email"}, map[string]int{"n": 1}, 0)
		return nil, got
	}
	out := Execute(t.Context(), call, workflow, Env{Transport: transport}, time.Now())
	assert.Equal(t, OutcomeFailed, out.Outcome)
	return got
}

// The parent step of a failed child gets a typed error that carries the child's run id and how the child ended,
// both when the failure is in the journal of a later call and when it is the answer to the save that opens the wait.
func TestInvoke_WFL091_TheChildErrorCarriesTheChildRunID(t *testing.T) {
	t.Parallel()
	t.Run("WFL-091 a replay of a failed invoke", func(t *testing.T) {
		t.Parallel()
		call := testCall(Row{
			Name: "child", Type: "invoke", State: stateFailed, Error: childFailure(),
			Child: &ChildRun{RunID: "run_child", State: "dead_letter"},
		})
		err := invokeOnce(t, call, &memTransport{answer: savedAll})
		typed, ok := errors.AsType[*Error](err)
		require.True(t, ok, "%v", err)
		assert.Equal(t, TypeChildFailed, typed.Type)
		assert.Equal(t, "run_child", typed.ChildRunID())
		assert.Equal(t, "dead_letter", typed.Reason)
		assert.Equal(t, Key("", "child", 0), typed.Step())
	})
	t.Run("WFL-091 a failed answer to the save that opens the invoke", func(t *testing.T) {
		t.Parallel()
		transport := &memTransport{answer: func(int, []byte) (int, []byte) {
			out, _ := encode(&SaveReply{Saved: []SavedStep{{
				Fresh: true, State: stateFailed, Error: childFailure(), Child: &ChildRun{RunID: "run_child"},
			}}})
			return http.StatusOK, out
		}}
		err := invokeOnce(t, testCall(), transport)
		typed, ok := errors.AsType[*Error](err)
		require.True(t, ok, "%v", err)
		assert.Equal(t, "run_child", typed.ChildRunID())
		assert.Equal(t, "dead_letter", typed.Reason)
	})
	t.Run("WFL-091 the error of any other step names no child", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, errorFromBody(childFailure(), "k").ChildRunID())
	})
}
