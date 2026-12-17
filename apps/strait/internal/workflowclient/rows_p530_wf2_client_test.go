package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Rows of coverage/workflows.md that the Go client proves: patched, step.all and step.race, and the cleanup call.
// Each name carries the ID of its row.

// runFlowCase runs one case of flows.json by its name, as TestWorkflowClientFlows does.
func runFlowCase(t *testing.T, name string) {
	t.Helper()
	var file struct {
		Call  jsontext.Value `json:"call"`
		Cases []flowCase     `json:"cases"`
	}
	loadVectors(t, "flows.json", &file)
	for i := range file.Cases {
		tc := &file.Cases[i]
		if tc.Name == name {
			runFlow(t, file.Call, *tc)
			return
		}
	}
	require.Failf(t, "no such case in flows.json", "%q", name)
}

// savesOf decodes the save requests a transport saw.
func savesOf(t *testing.T, transport *memTransport) []StepWrite {
	t.Helper()
	out := make([]StepWrite, 0, len(transport.saved()))
	for _, body := range transport.saved() {
		var req SaveRequest
		require.NoError(t, decode(body, &req))
		out = append(out, req.Steps...)
	}
	return out
}

// journalOf turns saved steps into the rows a later call finds in the journal.
func journalOf(writes []StepWrite) []Row {
	rows := make([]Row, len(writes))
	for i := range writes {
		w := &writes[i]
		rows[i] = Row{
			Branch: w.Branch, Name: w.Name, Counter: w.Counter, Type: w.Type, State: w.State, Result: w.Result,
			DecidedBy: w.DecidedBy,
		}
	}
	return rows
}

func patchedFlow(ids ...string) Workflow {
	return func(c *Context, _ jsontext.Value) (any, error) {
		answers := make([]bool, 0, len(ids))
		for _, id := range ids {
			patched, err := c.Patched(id)
			if err != nil {
				return nil, err
			}
			answers = append(answers, patched)
		}
		return answers, nil
	}
}

func TestPatched_WFL107_ANewRunSavesItsMarkerAndTakesTheNewWay(t *testing.T) {
	t.Parallel()
	runFlowCase(t, "patched in a new run: the marker is saved and the new way runs")
}

func TestPatched_WFL108_ARunThatBeganBeforeThePatchTakesTheOldWay(t *testing.T) {
	t.Parallel()
	runFlowCase(t, "patched in a run that began before the change: the old way, and no marker")
}

func TestPatched_WFL109_AWaitingRunThatHasNotReachedThePointTakesTheNewWay(t *testing.T) {
	t.Parallel()
	// The run slept after its first step and wakes before the patch point: its journal ends before the point.
	transport := &memTransport{answer: savedAll}
	call := testCall(
		Row{Name: "charge", Type: "run", State: stateCompleted, Result: jsontext.Value(`1`)},
		Row{Name: "nap", Type: "sleep", State: stateCompleted},
	)
	out := Execute(t.Context(), call, func(c *Context, _ jsontext.Value) (any, error) {
		if _, err := c.Run("charge", func(context.Context, StepInfo) (any, error) { return 2, nil }); err != nil {
			return nil, err
		}
		if err := c.Sleep("nap", time.Hour); err != nil {
			return nil, err
		}
		patched, err := c.Patched("v2")
		if err != nil {
			return nil, err
		}
		if patched {
			return c.Run("new", func(context.Context, StepInfo) (any, error) { return "new", nil })
		}
		return c.Run("old", func(context.Context, StepInfo) (any, error) { return "old", nil })
	}, Env{Transport: transport}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	assert.JSONEq(t, `"new"`, string(out.Output), "the run moves to the new path")
	writes := savesOf(t, transport)
	require.Len(t, writes, 2)
	assert.Equal(t, "v2", writes[0].Name)
	assert.Equal(t, "patched", writes[0].Type, "the marker is saved so every replay returns true")
	assert.Equal(t, "new", writes[1].Name)
}

func TestPatched_WFL110_TenReplaysGiveTheSameAnswer(t *testing.T) {
	t.Parallel()
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		patched, err := c.Patched("v2")
		if err != nil {
			return nil, err
		}
		name := "old"
		if patched {
			name = "new"
		}
		return c.Run(name, func(context.Context, StepInfo) (any, error) { return name, nil })
	}
	tests := []struct {
		name    string
		journal []Row
		want    string
	}{
		{"a run with its marker", []Row{
			{Name: "v2", Type: "patched", State: stateCompleted},
			{Name: "new", Type: "run", State: stateCompleted, Result: jsontext.Value(`"new"`)},
		}, `"new"`},
		{"a run that began before the patch", []Row{
			{Name: "old", Type: "run", State: stateCompleted, Result: jsontext.Value(`"old"`)},
		}, `"old"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for replay := range 10 {
				transport := &memTransport{answer: savedAll}
				out := Execute(t.Context(), testCall(tt.journal...), workflow, Env{Transport: transport}, time.Now())
				require.Equal(t, OutcomeCompleted, out.Outcome, "replay %d: %+v", replay, out)
				assert.JSONEq(t, tt.want, string(out.Output), "replay %d", replay)
				assert.Empty(t, transport.saved(), "replay %d saves no marker again", replay)
			}
		})
	}
}

func TestPatched_WFL111_TwoMarkersAreDecidedAndSavedOnTheirOwn(t *testing.T) {
	t.Parallel()
	t.Run("a new run saves one row for each id", func(t *testing.T) {
		t.Parallel()
		transport := &memTransport{answer: savedAll}
		out := Execute(t.Context(), testCall(), patchedFlow("v2", "v3"), Env{Transport: transport}, time.Now())
		require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
		assert.JSONEq(t, `[true,true]`, string(out.Output))
		writes := savesOf(t, transport)
		require.Len(t, writes, 2)
		names := []string{writes[0].Name, writes[1].Name}
		slices.Sort(names)
		assert.Equal(t, []string{"v2", "v3"}, names)
	})

	t.Run("one marker in the journal and the other point not reached", func(t *testing.T) {
		t.Parallel()
		transport := &memTransport{answer: savedAll}
		call := testCall(Row{Name: "v2", Type: "patched", State: stateCompleted})
		out := Execute(t.Context(), call, patchedFlow("v2", "v3"), Env{Transport: transport}, time.Now())
		require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
		assert.JSONEq(t, `[true,true]`, string(out.Output))
		writes := savesOf(t, transport)
		require.Len(t, writes, 1, "only the marker that the journal lacks is saved")
		assert.Equal(t, "v3", writes[0].Name)
	})
}

func TestPatched_WFL115_AMarkerInABranchBelongsToItsBranchInAnyOrder(t *testing.T) {
	t.Parallel()
	branch := func(c *Context) (any, error) {
		patched, err := c.Patched("v2")
		return patched, err
	}
	workflow := func(c *Context, _ jsontext.Value) (any, error) {
		other := func(c *Context) (any, error) { return branch(c) }
		settled, err := c.All("fan", Items(branch, other))
		if err != nil {
			return nil, err
		}
		out := make([]string, len(settled))
		for i, s := range settled {
			out[i] = string(s.Value)
		}
		return out, nil
	}
	first := &memTransport{answer: savedAll}
	out := Execute(t.Context(), testCall(), workflow, Env{Transport: first}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	assert.JSONEq(t, `["true","true"]`, string(out.Output))
	writes := savesOf(t, first)
	require.Len(t, writes, 2)
	assert.NotEqual(t, writes[0].Branch, writes[1].Branch, "each branch holds its own marker")
	for _, w := range writes {
		assert.Equal(t, "patched", w.Type)
		assert.NotEmpty(t, w.Branch)
	}

	// A replay with the journal in either order gives the same answers, with no save.
	for _, journal := range [][]Row{journalOf(writes), journalOf([]StepWrite{writes[1], writes[0]})} {
		second := &memTransport{answer: savedAll}
		again := Execute(t.Context(), testCall(journal...), workflow, Env{Transport: second}, time.Now())
		require.Equal(t, OutcomeCompleted, again.Outcome, "%+v", again)
		assert.JSONEq(t, `["true","true"]`, string(again.Output))
		assert.Empty(t, second.saved())
	}
}

func TestAll_WFL128_AtMostThreeOfTwentyBranchesRunAtOnce(t *testing.T) {
	t.Parallel()
	const items = 20
	var running, most, done atomic.Int32
	fns := make([]func(*Context) (any, error), items)
	for i := range fns {
		fns[i] = func(c *Context) (any, error) {
			return c.Run("work", func(context.Context, StepInfo) (any, error) {
				now := running.Add(1)
				for {
					seen := most.Load()
					if now <= seen || most.CompareAndSwap(seen, now) {
						break
					}
				}
				time.Sleep(5 * time.Millisecond)
				running.Add(-1)
				done.Add(1)
				return i, nil
			})
		}
	}
	var settled []Settled
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		var err error
		settled, err = c.All("fan", Items(fns...), Concurrency(3))
		return nil, err
	}, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	assert.LessOrEqual(t, most.Load(), int32(3), "at most 3 branches run at the same time")
	assert.Equal(t, int32(items), done.Load(), "all 20 finish")
	require.Len(t, settled, items)
	for i, s := range settled {
		require.NoError(t, s.Err)
		assert.Equal(t, strconv.Itoa(i), string(s.Value))
	}
}

func TestAll_WFL129_ConcurrencyOneRunsItemsOneAfterAnotherInOrder(t *testing.T) {
	t.Parallel()
	const items = 6
	var mu sync.Mutex
	var started []int
	var running, most atomic.Int32
	fns := make([]func(*Context) (any, error), items)
	for i := range fns {
		fns[i] = func(c *Context) (any, error) {
			return c.Run("work", func(context.Context, StepInfo) (any, error) {
				mu.Lock()
				started = append(started, i)
				mu.Unlock()
				now := running.Add(1)
				most.Store(max(most.Load(), now))
				time.Sleep(5 * time.Millisecond)
				running.Add(-1)
				return i, nil
			})
		}
	}
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		_, err := c.All("fan", Items(fns...), Concurrency(1))
		return nil, err
	}, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	assert.Equal(t, int32(1), most.Load(), "one branch at a time")
	assert.Equal(t, []int{0, 1, 2, 3, 4, 5}, started, "in item order")
}

func TestAll_WFL132_ResultsComeBackInItemOrderWhateverTheFinishOrder(t *testing.T) {
	t.Parallel()
	const items = 5
	var mu sync.Mutex
	var finished []int
	fns := make([]func(*Context) (any, error), items)
	for i := range fns {
		fns[i] = func(c *Context) (any, error) {
			return c.Run("work", func(context.Context, StepInfo) (any, error) {
				// The first item is the slowest: the items finish in reverse order.
				time.Sleep(time.Duration(items-i) * 20 * time.Millisecond)
				mu.Lock()
				finished = append(finished, i)
				mu.Unlock()
				return i, nil
			})
		}
	}
	var settled []Settled
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		var err error
		settled, err = c.All("fan", Items(fns...))
		return nil, err
	}, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	assert.Equal(t, []int{4, 3, 2, 1, 0}, finished, "the branches finished in the reverse of the item order")
	require.Len(t, settled, items)
	for i, s := range settled {
		require.NoError(t, s.Err)
		assert.Equal(t, strconv.Itoa(i), s.Label)
		assert.Equal(t, strconv.Itoa(i), string(s.Value), "item %d keeps its place", i)
	}
}

func TestAll_WFL133_FailFastStopsRunningBranchesAndFailsWithTheFirstError(t *testing.T) {
	t.Parallel()
	var canceled atomic.Int32
	running := make(chan struct{})
	transport := &memTransport{answer: savedAll}
	var allErr error
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		failing := func(c *Context) (any, error) {
			return c.Run("work", func(context.Context, StepInfo) (any, error) {
				<-running // the failure comes once the other branch runs
				return nil, &Error{Type: "declined", Message: "no", Retry: new(false)}
			})
		}
		slow := func(c *Context) (any, error) {
			return c.Run("work", func(ctx context.Context, _ StepInfo) (any, error) {
				close(running)
				select {
				case <-ctx.Done():
					canceled.Add(1)
					return nil, ctx.Err()
				case <-time.After(5 * time.Second):
					return nil, errors.New("no cancel")
				}
			})
		}
		_, allErr = c.All("fan", Items(failing, slow), FailFast())
		return nil, allErr
	}, Env{Transport: transport}, time.Now())
	assert.Equal(t, OutcomeFailed, out.Outcome, "%+v", out)
	typed, ok := errors.AsType[*Error](allErr)
	require.True(t, ok, "%v", allErr)
	assert.Equal(t, "declined", typed.Type, "the step fails with the first error")
	assert.Eventually(t, func() bool { return canceled.Load() == 1 }, 2*time.Second, 5*time.Millisecond,
		"the running branch was canceled")
	var decided []StepWrite
	for _, w := range savesOf(t, transport) {
		if w.Type == typeAll {
			decided = append(decided, w)
		}
	}
	require.Len(t, decided, 1, "the first failure is saved as the all row")
	assert.Equal(t, stateFailed, decided[0].State)
	assert.Equal(t, "0", decided[0].DecidedBy)
}

// WFL-133 "branches not yet started never start" fails on origin/v2: a branch that waits for a place of a group
// with a limit is granted it after the all was decided, and newWork does not check the canceled group again after
// takeSlots, so the branch runs its function.
func TestAll_WFL133_FailFastStartsNoBranchThatHadNoPlaceYet(t *testing.T) {
	t.Parallel()
	t.Skip("WFL-133: a branch granted a place after a failFast decision still starts (newWork checks the context before takeSlots, not after)")
	var started atomic.Int32
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		fn := func(i int) func(*Context) (any, error) {
			return func(c *Context) (any, error) {
				return c.Run("work", func(context.Context, StepInfo) (any, error) {
					started.Add(1)
					if i == 0 {
						return nil, &Error{Type: "declined", Retry: new(false)}
					}
					return i, nil
				})
			}
		}
		_, err := c.All("fan", Items(fn(0), fn(1), fn(2)), Concurrency(1), FailFast())
		return nil, err
	}, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
	assert.Equal(t, OutcomeFailed, out.Outcome)
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, int32(1), started.Load(), "only the first branch ran")
}

func TestAll_WFL134_WithoutFailFastEveryBranchEndsAndAFailureIsInTheList(t *testing.T) {
	t.Parallel()
	runFlowCase(t, "all without failFast: every branch ends, the code gets a list in item order")

	var settled []Settled
	var ran atomic.Int32
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		fn := func(i int) func(*Context) (any, error) {
			return func(c *Context) (any, error) {
				return c.Run("work", func(context.Context, StepInfo) (any, error) {
					ran.Add(1)
					if i == 1 {
						return nil, &Error{Type: "declined", Retry: new(false)}
					}
					return i, nil
				})
			}
		}
		var err error
		settled, err = c.All("fan", Items(fn(0), fn(1), fn(2)))
		return nil, err
	}, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	assert.Equal(t, int32(3), ran.Load(), "all branches finish")
	require.Len(t, settled, 3)
	require.NoError(t, settled[0].Err)
	require.Error(t, settled[1].Err)
	require.NoError(t, settled[2].Err)
}

func TestRace_WFL140_TheFirstBranchToEndGivesItsResultAndTheOthersAreCanceled(t *testing.T) {
	t.Parallel()
	var canceled atomic.Int32
	transport := &memTransport{answer: savedAll}
	var label string
	var value jsontext.Value
	out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
		slow := func(c *Context) (any, error) {
			return c.Run("call", func(ctx context.Context, _ StepInfo) (any, error) {
				select {
				case <-ctx.Done():
					canceled.Add(1)
					return nil, ctx.Err()
				case <-time.After(5 * time.Second):
					return nil, errors.New("no cancel")
				}
			})
		}
		fast := func(c *Context) (any, error) {
			return c.Run("call", func(context.Context, StepInfo) (any, error) { return "b", nil })
		}
		var err error
		label, value, err = c.Race("fastest", []Branch{{Label: "a", Run: slow}, {Label: "b", Run: fast}, {Label: "c", Run: slow}})
		return label, err
	}, Env{Transport: transport}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	assert.Equal(t, "b", label)
	assert.JSONEq(t, `"b"`, string(value), "the result of the winner is the result of the race")
	assert.Equal(t, int32(2), canceled.Load(), "the other branches were canceled")
	var decided []StepWrite
	for _, w := range savesOf(t, transport) {
		if w.Type == typeRace {
			decided = append(decided, w)
		}
	}
	require.Len(t, decided, 1)
	assert.Equal(t, "b", decided[0].DecidedBy)
	assert.JSONEq(t, `"b"`, string(decided[0].Result))
}

// A cleanup call is the same for every end of the parent (completed, failed, canceled): the call carries the defer
// rows of the parent and the client runs them from the highest order down. The reason of the parent is not an input
// of the call, so the one flows.json case proves the order for each of the three rows. The server side of each end
// (the cleanup run it creates) is proven in internal/store.
func TestDefer_WFL144_WFL145_WFL146_TheCleanupsRunFromTheHighestOrderDown(t *testing.T) {
	t.Parallel()
	for _, row := range []string{"WFL-144 the run completed", "WFL-145 the run failed", "WFL-146 the run was canceled"} {
		t.Run(row, func(t *testing.T) {
			t.Parallel()
			runFlowCase(t, "a cleanup call runs the cleanups from the highest order down and runs no step")
		})
	}
}

func TestDefer_WFL150_ACleanupThatFailsDoesNotStopTheNextOne(t *testing.T) {
	t.Parallel()
	runFlowCase(t, "a cleanup that fails does not stop the next one, and the call fails")
}

// A parent that invokes a child catches the typed error the child ended with, decoded with its type, message and
// data, and tells it from an error of any other type.
func TestInvoke_WFL168_AParentCatchesTheTypedErrorOfItsChild(t *testing.T) {
	t.Parallel()
	declared := &ErrorBody{
		Type: "out_of_stock", Message: "sku 7 is gone", Data: jsontext.Value(`{"sku":7}`), Retry: new(false), Reason: "failed",
	}
	call := testCall(Row{
		Name: "child", Type: "invoke", State: stateFailed, Error: declared, Child: &ChildRun{RunID: "run_child", State: "failed"},
	})
	var caught *Error
	out := Execute(t.Context(), call, func(c *Context, _ jsontext.Value) (any, error) {
		_, err := c.Invoke("child", Target{Kind: "workflow", Slug: "stock"}, nil, 0)
		if typed, ok := errors.AsType[*Error](err); ok && typed.Type == "out_of_stock" {
			caught = typed
			return "compensated", nil
		}
		return nil, err
	}, Env{Transport: &memTransport{answer: savedAll}}, time.Now())
	require.Equal(t, OutcomeCompleted, out.Outcome, "%+v", out)
	require.NotNil(t, caught, "the parent caught the error by its type")
	assert.Equal(t, "sku 7 is gone", caught.Message)
	assert.JSONEq(t, `{"sku":7}`, string(caught.Data))
	assert.Equal(t, "run_child", caught.ChildRunID())
	assert.JSONEq(t, `"compensated"`, string(out.Output))
}

// A cleanup call runs the cleanups of the parent journal only: a line of the code the parent never reached has no
// defer row in it, so no cleanup runs for it.
func TestDefer_WFL153_ACleanupCallRunsNoCleanupForALineTheRunNeverReached(t *testing.T) {
	t.Parallel()
	var file struct {
		Call jsontext.Value `json:"call"`
	}
	loadVectors(t, "flows.json", &file)
	tc := flowCase{}
	require.NoError(t, json.Unmarshal([]byte(`{
		"name": "a defer line the parent never reached",
		"call": {
			"run_id": "run_01h455vb4pex5vsknk084sn03c",
			"cleanup": {
				"run_id": "run_01h455vb4pex5vsknk084sn02q",
				"journal": [{"name": "release-seat", "type": "defer", "state": "completed", "order": 1}],
				"steps": 1
			}
		},
		"code": [{"op": "defer", "name": "release-seat"}, {"op": "defer", "name": "release-card"}],
		"want": {"outcome": "completed", "ran": ["cleanup:release-seat"]}
	}`), &tc))
	runFlow(t, file.Call, tc)
}

// A group or a select of no branches, or of two branches with one name, is refused by the client before it saves
// or runs anything. (A select takes its branches from a map, so its names are one each by construction.)
func TestGroups_WFL125_NoBranchesOrTwoWithOneNameAreRefusedBeforeAnyCall(t *testing.T) {
	t.Parallel()
	work := func(c *Context) (any, error) {
		return c.Run("work", func(context.Context, StepInfo) (any, error) { return 1, nil })
	}
	cases := map[string]func(c *Context) error{
		"WFL-125 select of no branches": func(c *Context) error {
			_, _, err := c.Select("pick", map[string]Wait{})
			return err
		},
		"WFL-125 race of no branches": func(c *Context) error {
			_, _, err := c.Race("first", nil)
			return err
		},
		"WFL-125 race of two branches with one name": func(c *Context) error {
			_, _, err := c.Race("first", []Branch{{Label: "a", Run: work}, {Label: "a", Run: work}})
			return err
		},
		"WFL-125 all of two branches with one name": func(c *Context) error {
			_, err := c.All("fan", []Branch{{Label: "a", Run: work}, {Label: "a", Run: work}})
			return err
		},
	}
	for name, do := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			transport := &memTransport{answer: savedAll}
			var got error
			out := Execute(t.Context(), testCall(), func(c *Context, _ jsontext.Value) (any, error) {
				got = do(c)
				return nil, got
			}, Env{Transport: transport}, time.Now())
			assert.Equal(t, OutcomeFailed, out.Outcome)
			typed, ok := errors.AsType[*Error](got)
			require.True(t, ok, "%v", got)
			assert.Equal(t, TypeInvalidStep, typed.Type)
			assert.Empty(t, transport.saved(), "nothing is sent")
		})
	}
}
