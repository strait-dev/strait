package pipelines

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// parseSuite reads a suite the way the route does: JSON, then Validate.
func parseSuite(data string) (*TestSuite, error) {
	var suite TestSuite
	if err := json.Unmarshal([]byte(data), &suite); err != nil {
		return nil, err
	}
	return &suite, suite.Validate()
}

func TestParseTestSuite_PIPE177_PIPE178(t *testing.T) {
	t.Parallel()
	large := `{"tests":[{"name":"t","pipeline":"w","mocks":{"a":{"response":"` + strings.Repeat("x", 1<<20) + `"}},"assertions":[{"step":"a","status":"completed"}]}]}`
	one := `{"name":"t","pipeline":"w","assertions":[{"step":"a","status":"completed"}]}`
	many := func(n int) string { return `{"tests":[` + strings.Repeat(one+",", n-1) + one + `]}` }
	for name, tc := range map[string]struct{ data, want string }{
		"valid":            {data: many(1)},
		"many tests":       {data: many(MaxSuiteTests)},
		"large mock":       {data: large},
		"too many tests":   {data: many(MaxSuiteTests + 1), want: "more than 100"},
		"no name":          {data: `{"tests":[{"pipeline":"w","assertions":[{"pipeline_status":"completed"}]}]}`, want: "test 0 has no name"},
		"no pipeline":      {data: `{"tests":[{"name":"t","assertions":[{"pipeline_status":"completed"}]}]}`, want: `test "t" has no pipeline`},
		"no assertions":    {data: `{"tests":[{"name":"t","pipeline":"w"}]}`, want: `test "t" has no assertions`},
		"no subject":       {data: `{"tests":[{"name":"t","pipeline":"w","assertions":[{"status":"completed"}]}]}`, want: `test "t" assertion 0 must specify step or pipeline_status`},
		"nothing expected": {data: `{"tests":[{"name":"t","pipeline":"w","assertions":[{"step":"a"}]}]}`, want: `test "t" assertion 0 expects nothing`},
		"bad mock":         {data: `{"tests":[{"name":"t","pipeline":"w","mocks":{"a":{"status_code":99}},"assertions":[{"step":"a","status":"completed"}]}]}`, want: `bad mock for step "a"`},
		"empty":            {data: `{}`, want: "test suite has no tests"},
		"no data":          {data: ``, want: "unexpected end of JSON"},
		"invalid JSON":     {data: `{"tests":`, want: "unexpected end of JSON"},
		"YAML":             {data: "tests:\n  - name: t\n", want: "invalid character"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := parseSuite(tc.data)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// suiteLoader serves one pipeline: validate, then charge, then receipt.
func suiteLoader(loads *int) func(context.Context, string) (SuitePipeline, error) {
	return func(_ context.Context, slug string) (SuitePipeline, error) {
		*loads++
		if slug != "orders" {
			return SuitePipeline{}, storepkg.ErrPipelineNotFound
		}
		return SuitePipeline{Pipeline: &domain.Pipeline{Slug: slug}, Steps: []domain.PipelineStep{
			{StepRef: "validate"},
			{StepRef: "charge", DependsOn: []string{"validate"}, TimeoutSecsOverride: 5},
			{StepRef: "receipt", DependsOn: []string{"charge"}},
		}}, nil
	}
}

func runSuite(t *testing.T, tests ...TestCase) *SuiteResult {
	t.Helper()
	loads := 0
	result, err := RunTestSuite(t.Context(), &TestSuite{Name: "orders", Tests: tests}, suiteLoader(&loads))
	require.NoError(t, err)
	return result
}

func TestRunTestSuite_Assertions_PIPE179(t *testing.T) {
	t.Parallel()
	mocks := map[string]MockEndpoint{"charge": {Response: json.RawMessage(`{"id":"txn-456"}`), LatencyMS: 1500}}
	for name, tc := range map[string]struct {
		assert           Assertion
		passed           bool
		expected, actual string
	}{
		"step status":           {assert: Assertion{Step: "charge", Status: "completed"}, passed: true, expected: "completed", actual: "completed"},
		"wrong step status":     {assert: Assertion{Step: "charge", Status: "failed"}, expected: "failed", actual: "completed"},
		"output contains":       {assert: Assertion{Step: "charge", OutputContains: "txn-456"}, passed: true, expected: "txn-456", actual: `{"id":"txn-456"}`},
		"output lacks":          {assert: Assertion{Step: "charge", OutputContains: "txn-9"}, expected: "txn-9", actual: `{"id":"txn-456"}`},
		"duration under":        {assert: Assertion{Step: "charge", DurationUnder: "2s"}, passed: true, expected: "2s", actual: "1.5s"},
		"duration over":         {assert: Assertion{Step: "charge", DurationUnder: "1s"}, expected: "1s", actual: "1.5s"},
		"total duration":        {assert: Assertion{Step: "total", DurationUnder: "1s"}, expected: "1s", actual: "1.5s"},
		"bad duration":          {assert: Assertion{Step: "charge", DurationUnder: "soon"}, expected: "soon", actual: `time: invalid duration "soon"`},
		"pipeline status":       {assert: Assertion{PipelineStatus: "completed"}, passed: true, expected: "completed", actual: "completed"},
		"wrong pipeline status": {assert: Assertion{PipelineStatus: "failed"}, expected: "failed", actual: "completed"},
		"unknown step":          {assert: Assertion{Step: "nope", Status: "completed"}, expected: "a step of the pipeline"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result := runSuite(t, TestCase{Name: "one", Pipeline: "orders", Mocks: mocks, Assertions: []Assertion{tc.assert}})
			assert.Equal(t, tc.passed, result.Passed)
			require.Len(t, result.Results[0].Assertions, 1)
			got := result.Results[0].Assertions[0]
			assert.Equal(t, tc.passed, got.Passed)
			assert.Equal(t, tc.expected, got.Expected)
			assert.Equal(t, tc.actual, got.Actual)
		})
	}
}

// TestRunTestSuite_Mocks_PIPE182: a mock answers through the HTTP dispatch target, so
// its status, headers and latency mean what they mean for a real endpoint. The address
// of the target has no host that resolves, so a call that left the process would fail.
func TestRunTestSuite_Mocks_PIPE182(t *testing.T) {
	t.Parallel()
	ends := func(status string) []Assertion {
		return []Assertion{{Step: "charge", Status: status}, {PipelineStatus: status}}
	}
	result := runSuite(t,
		TestCase{Name: "ok", Pipeline: "orders", Assertions: ends("completed"), Mocks: map[string]MockEndpoint{
			"charge": {StatusCode: 201, Headers: map[string]string{"X-Any": "1"}, Response: json.RawMessage(`{}`)},
		}},
		TestCase{Name: "status", Pipeline: "orders", Assertions: ends("failed"), Mocks: map[string]MockEndpoint{"charge": {StatusCode: 503}}},
		TestCase{Name: "redirect", Pipeline: "orders", Assertions: ends("failed"), Mocks: map[string]MockEndpoint{
			"charge": {StatusCode: 302, Headers: map[string]string{"Location": "http://127.0.0.1:1"}},
		}},
		TestCase{
			Name: "timeout", Pipeline: "orders", Mocks: map[string]MockEndpoint{"charge": {LatencyMS: 60_000}},
			Assertions: append(ends("failed"), Assertion{Step: "charge", DurationUnder: "6s"}),
		},
	)
	assert.True(t, result.Passed, "%+v", result.Results)

	unknown := runSuite(t, TestCase{Name: "unknown", Pipeline: "orders", Assertions: ends("completed"), Mocks: map[string]MockEndpoint{"nope": {}}})
	assert.False(t, unknown.Passed)
	assert.Contains(t, unknown.Results[0].Error, `unknown step "nope"`)
}

func TestRunTestSuite_Load(t *testing.T) {
	t.Parallel()
	tests := []TestCase{
		{Name: "a", Pipeline: "orders", Assertions: []Assertion{{PipelineStatus: "completed"}}},
		{Name: "b", Pipeline: "orders", Assertions: []Assertion{{PipelineStatus: "completed"}}},
		{Name: "c", Pipeline: "gone", Assertions: []Assertion{{PipelineStatus: "completed"}}},
	}
	loads := 0
	result, err := RunTestSuite(t.Context(), &TestSuite{Tests: tests}, suiteLoader(&loads))
	require.NoError(t, err)
	assert.Equal(t, 2, loads, "each pipeline is read once")
	assert.Equal(t, 1, result.Failures)
	assert.Equal(t, `pipeline "gone" not found`, result.Results[2].Error)

	broken := errors.New("database is down")
	_, err = RunTestSuite(t.Context(), &TestSuite{Tests: tests}, func(context.Context, string) (SuitePipeline, error) {
		return SuitePipeline{}, broken
	})
	require.ErrorIs(t, err, broken)

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = RunTestSuite(ended, &TestSuite{Tests: tests}, suiteLoader(&loads))
	require.ErrorIs(t, err, context.Canceled)
}

func TestFilterTests_PIPE180(t *testing.T) {
	t.Parallel()
	tests := []TestCase{{Name: "payment success"}, {Name: "payment failure"}, {Name: "order"}}
	assert.Equal(t, tests, FilterTests(tests, ""))
	assert.Equal(t, tests[:2], FilterTests(tests, "payment"))
	assert.Empty(t, FilterTests(tests, "refund"))
}

func TestSuiteResult_JUnit_PIPE181(t *testing.T) {
	t.Parallel()
	result := &SuiteResult{Name: "<suite> & co", Tests: 3, Failures: 2, Results: []TestResult{
		{Name: "pass", Passed: true, DurationMS: 150},
		{Name: `"quotes" & <tags>`, Assertions: []AssertionResult{
			{Description: "fine", Passed: true}, {Description: "step <a>", Expected: "&x", Actual: "]]>\x00"},
		}},
		{Name: "error", Error: "pipeline not found"},
	}}
	output, err := result.JUnit()
	require.NoError(t, err)
	var suite junitTestSuite
	require.NoError(t, xml.Unmarshal(output, &suite))
	assert.Equal(t, "<suite> & co", suite.Name)
	assert.Equal(t, 3, suite.Tests)
	assert.Equal(t, 2, suite.Failures)
	assert.Nil(t, suite.TestCases[0].Failure)
	assert.Equal(t, "0.150", suite.TestCases[0].Time)
	assert.Equal(t, `"quotes" & <tags>`, suite.TestCases[1].Name)
	assert.Equal(t, "step <a>: expected=&x actual=]]>�", suite.TestCases[1].Failure.Message)
	assert.Equal(t, "pipeline not found", suite.TestCases[2].Failure.Message)
}

func FuzzParseTestSuite_PIPE177(f *testing.F) {
	f.Add(`{"tests":[{"name":"t","pipeline":"w","assertions":[{"step":"a","status":"completed"}]}]}`)
	f.Add(`null`)
	f.Fuzz(func(_ *testing.T, data string) {
		_, _ = parseSuite(data)
	})
}
