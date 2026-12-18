package workflowclient

import (
	"encoding/json/jsontext"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// WFL-281: a wait that is open ends the branch with an error. Code that ignores the error and returns a value ends
// the run as completed: the client does not guess that the wait still matters.
func TestWFL281_CodeThatIgnoresTheErrorOfAWaitCompletes(t *testing.T) {
	t.Parallel()
	waits := map[string]func(c *Context) error{
		"sleep": func(c *Context) error { return c.Sleep("nap", time.Hour) },
		"event": func(c *Context) error {
			_, _, err := c.WaitForEvent("paid", "order-1", nil, time.Hour)
			return err
		},
		"invoke": func(c *Context) error {
			_, err := c.Invoke("child", Target{Kind: "job", Slug: "report"}, nil, time.Hour)
			return err
		},
	}
	for name, wait := range waits {
		t.Run("WFL-281 "+name, func(t *testing.T) {
			t.Parallel()
			d := newP530Drive(t, straitScript{})
			var ignored error
			out := d.call(func(c *Context, _ jsontext.Value) (any, error) {
				ignored = wait(c)
				return "done", nil
			})
			require.Error(t, ignored, "the wait is open")
			require.Equal(t, OutcomeCompleted, out.Outcome)
			assert.JSONEq(t, `"done"`, string(out.Output))
		})
	}
}
