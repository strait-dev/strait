package errors

import (
	stderrors "errors"
	"fmt"
	"sync"
	"testing"

	"github.com/samber/oops"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type layerErr struct{ depth int }

func (e *layerErr) Error() string { return fmt.Sprintf("layer %d", e.depth) }

func TestDOM089_CauseChainSurvivesDeepWrapping(t *testing.T) {
	t.Parallel()

	const depth = 1000
	root := &layerErr{depth: 0}
	err := error(root)
	for range depth {
		err = Wrap(err, "wrapped")
	}

	var found *layerErr
	require.True(t, stderrors.As(err, &found), "errors.As reaches the root through %d layers", depth)
	assert.Same(t, root, found)
	assert.ErrorIs(t, err, root)

	oopsErr, ok := oops.AsOops(err)
	require.True(t, ok)
	assert.GreaterOrEqual(t, len(oopsErr.Layers()), 1, "the layers stay readable for logs and Sentry")
}

func TestDOM093_ContextKeepsComponentAndAttributes(t *testing.T) {
	t.Parallel()

	inner := In("scheduler").With("job_id", "job-1").Wrap(errSentinel)
	outer := In("worker").With("run_id", "run-1", "attempt", 3).Wrap(inner)

	oopsErr, ok := oops.AsOops(outer)
	require.True(t, ok)
	assert.Equal(t, "scheduler", oopsErr.Domain(), "the component closest to the failure names the error")
	context := oopsErr.Context()
	assert.Equal(t, "run-1", context["run_id"])
	assert.Equal(t, 3, context["attempt"])
	assert.Equal(t, "job-1", context["job_id"], "the inner layer's attributes are kept")

	layers := oopsErr.Layers()
	require.GreaterOrEqual(t, len(layers), 2)
	assert.ErrorIs(t, outer, errSentinel)
}

func TestDOM093_ContextIsSafeUnderConcurrentUse(t *testing.T) {
	t.Parallel()

	shared := In("worker").With("run_id", "run-1")
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := shared.With("n", i).Wrap(errSentinel)
			oopsErr, ok := oops.AsOops(err)
			if !assert.True(t, ok) {
				return
			}
			assert.Equal(t, i, oopsErr.Context()["n"], "a sibling's attribute never leaks into this error")
			assert.Equal(t, "run-1", oopsErr.Context()["run_id"])
		}()
	}
	wg.Wait()

	_, leaked := oops.AsOops(shared.Wrap(errSentinel))
	require.True(t, leaked)
	again, _ := oops.AsOops(shared.Wrap(errSentinel))
	assert.NotContains(t, again.Context(), "n", "the shared builder was not changed by the siblings")
}

func TestDOM094_NilStaysNil(t *testing.T) {
	t.Parallel()

	assert.True(t, Wrap(nil, "msg") == nil, "Wrap(nil) is the nil interface")
	assert.True(t, Wrapf(nil, "msg %d", 1) == nil, "Wrapf(nil) is the nil interface")
	assert.True(t, In("worker").Wrap(nil) == nil, "a builder wrap of nil is the nil interface")
	assert.True(t, In("worker").With("run_id", "r").Wrapf(nil, "msg") == nil)
}
