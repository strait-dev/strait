package pipelines

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/samber/lo"

	"strait/internal/dispatch"
	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// The limits of one suite. Its time is wall time: the latency of a mock is added to
// the clock of the simulation and nobody waits for it.
const (
	MaxSuiteTests      = 100
	MaxSuiteAssertions = 100
	MaxSuiteTime       = 10 * time.Second
	// maxSuiteActual is the most bytes of an output a failed assertion shows.
	maxSuiteActual = 1024
	// suiteTotal is the step name of an assertion about the time of the whole run.
	suiteTotal       = "total"
	defaultSuiteName = "pipeline tests"
)

// TestSuite is a list of pipeline tests.
type TestSuite struct {
	Name  string     `json:"name,omitempty"`
	Tests []TestCase `json:"tests"`
}

// TestCase plays one pipeline and checks how it ends.
type TestCase struct {
	Name string `json:"name"`
	// Pipeline is the slug of the pipeline.
	Pipeline string          `json:"pipeline"`
	Payload  json.RawMessage `json:"payload,omitempty"`
	// Mocks are the answers of steps, by step ref. A step with no mock completes with
	// no output.
	Mocks      map[string]MockEndpoint `json:"mocks,omitempty"`
	Assertions []Assertion             `json:"assertions"`
}

// MockEndpoint is the answer a step gets in place of a call to customer code.
type MockEndpoint struct {
	Response   json.RawMessage   `json:"response,omitempty"`
	StatusCode int               `json:"status_code,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	LatencyMS  int               `json:"latency_ms,omitempty"`
}

// Assertion is what must hold once the run ended. Every field that is set is checked.
type Assertion struct {
	Step           string `json:"step,omitempty"`
	Status         string `json:"status,omitempty"`
	OutputContains string `json:"output_contains,omitempty"`
	PipelineStatus string `json:"pipeline_status,omitempty"`
	DurationUnder  string `json:"duration_under,omitempty"`
}

// SuiteResult is the outcome of a suite.
type SuiteResult struct {
	Name     string       `json:"name"`
	Passed   bool         `json:"passed"`
	Tests    int          `json:"tests"`
	Failures int          `json:"failures"`
	Results  []TestResult `json:"results"`
}

// TestResult is the outcome of one test.
type TestResult struct {
	Name       string            `json:"name"`
	Passed     bool              `json:"passed"`
	Assertions []AssertionResult `json:"assertions"`
	// Error is why the test could not run.
	Error string `json:"error,omitempty"`
	// DurationMS is the time the simulated run took on its own clock.
	DurationMS int64 `json:"duration_ms"`
}

// AssertionResult is the outcome of one check.
type AssertionResult struct {
	Description string `json:"description"`
	Passed      bool   `json:"passed"`
	Expected    string `json:"expected,omitempty"`
	Actual      string `json:"actual,omitempty"`
}

// Validate checks that the suite is well formed and within its limits.
func (s *TestSuite) Validate() error {
	if len(s.Tests) == 0 {
		return errors.New("test suite has no tests")
	}
	if len(s.Tests) > MaxSuiteTests {
		return fmt.Errorf("test suite has %d tests, more than %d", len(s.Tests), MaxSuiteTests)
	}
	for i := range s.Tests {
		if err := s.Tests[i].validate(i); err != nil {
			return err
		}
	}
	return nil
}

func (tc *TestCase) validate(at int) error {
	switch {
	case tc.Name == "":
		return fmt.Errorf("test %d has no name", at)
	case tc.Pipeline == "":
		return fmt.Errorf("test %q has no pipeline", tc.Name)
	case len(tc.Assertions) == 0:
		return fmt.Errorf("test %q has no assertions", tc.Name)
	case len(tc.Assertions) > MaxSuiteAssertions:
		return fmt.Errorf("test %q has %d assertions, more than %d", tc.Name, len(tc.Assertions), MaxSuiteAssertions)
	}
	for j := range tc.Assertions {
		if err := tc.Assertions[j].validate(); err != nil {
			return fmt.Errorf("test %q assertion %d %w", tc.Name, j, err)
		}
	}
	for ref, mock := range tc.Mocks {
		if mock.LatencyMS < 0 || mock.StatusCode != 0 && (mock.StatusCode < 200 || mock.StatusCode > 599) {
			return fmt.Errorf("test %q has a bad mock for step %q: status_code is 200 to 599 and latency_ms is not negative", tc.Name, ref)
		}
	}
	return nil
}

// validate reports what is missing, in words that follow the place of the assertion.
func (a Assertion) validate() error {
	ofStep := a.Status != "" || a.OutputContains != "" || a.DurationUnder != ""
	switch {
	case a.Step == "" && a.PipelineStatus == "":
		return errors.New("must specify step or pipeline_status")
	case a.Step == "" && ofStep:
		return errors.New("must specify step")
	case a.Step != "" && !ofStep:
		return fmt.Errorf("expects nothing of step %q", a.Step)
	}
	return nil
}

// FilterTests returns the tests whose name contains pattern. An empty pattern
// returns all of them.
func FilterTests(tests []TestCase, pattern string) []TestCase {
	return lo.Filter(tests, func(tc TestCase, _ int) bool { return strings.Contains(tc.Name, pattern) })
}

// SuitePipeline is a pipeline a test plays.
type SuitePipeline struct {
	Pipeline *domain.Pipeline
	Steps    []domain.PipelineStep
}

// RunTestSuite plays each test as a simulation with the mocks as the answers of its
// steps. No run is stored and nothing is called. load reads a pipeline by slug, once
// for each slug; store.ErrPipelineNotFound fails the tests of that pipeline and any
// other error ends the suite. Tests that MaxSuiteTime leaves no time for fail.
func RunTestSuite(
	ctx context.Context,
	suite *TestSuite,
	load func(ctx context.Context, slug string) (SuitePipeline, error),
) (*SuiteResult, error) {
	if err := suite.Validate(); err != nil {
		return nil, err
	}
	outcome := &SuiteResult{
		Name: lo.CoalesceOrEmpty(suite.Name, defaultSuiteName), Tests: len(suite.Tests), Results: make([]TestResult, 0, len(suite.Tests)),
	}
	limited, cancel := context.WithTimeout(ctx, MaxSuiteTime)
	defer cancel()
	loaded := make(map[string]SuitePipeline)
	for i := range suite.Tests {
		tc := &suite.Tests[i]
		wf, ok := loaded[tc.Pipeline]
		if !ok && limited.Err() == nil {
			var err error
			wf, err = load(limited, tc.Pipeline)
			if err != nil && !errors.Is(err, storepkg.ErrPipelineNotFound) && limited.Err() == nil {
				return nil, fmt.Errorf("load pipeline %q: %w", tc.Pipeline, err)
			}
			if limited.Err() == nil {
				loaded[tc.Pipeline] = wf
			}
		}
		result := runTestCase(limited, tc, wf)
		if !result.Passed {
			outcome.Failures++
		}
		outcome.Results = append(outcome.Results, result)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("test suite stopped: %w", err)
	}
	outcome.Passed = outcome.Failures == 0
	return outcome, nil
}

func runTestCase(ctx context.Context, tc *TestCase, wf SuitePipeline) TestResult {
	result := TestResult{Name: tc.Name, Assertions: []AssertionResult{}}
	if ctx.Err() != nil {
		result.Error = fmt.Sprintf("the suite ran out of its %s", MaxSuiteTime)
		return result
	}
	if wf.Pipeline == nil {
		result.Error = fmt.Sprintf("pipeline %q not found", tc.Pipeline)
		return result
	}
	for _, ref := range slices.Sorted(maps.Keys(tc.Mocks)) {
		if !stepRefExists(wf.Steps, ref) {
			result.Error = fmt.Sprintf("mock names unknown step %q", ref)
			return result
		}
	}
	played, err := SimulatePipeline(ctx, wf.Steps, &SimulateRequest{
		Mode: SimModeSandbox, Payload: tc.Payload,
		MaxParallelSteps: wf.Pipeline.MaxParallelSteps, UndoOnFailure: wf.Pipeline.UndoOnFailure,
		Outcome: tc.answer,
	}, nil)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	result.DurationMS = played.took.Milliseconds()
	for _, a := range tc.Assertions {
		result.Assertions = append(result.Assertions, a.check(played)...)
	}
	result.Passed = lo.EveryBy(result.Assertions, func(a AssertionResult) bool { return a.Passed })
	return result
}

// answer ends a step the way its mock says. The answer goes through a dispatch
// target, so a status, a header and an output mean what they mean for a real call.
func (tc *TestCase) answer(ctx context.Context, step *domain.PipelineStep) StepOutcome {
	mock, ok := tc.Mocks[step.StepRef]
	if !ok {
		return StepOutcome{Took: simulatedDuration(step, nil)}
	}
	latency := min(time.Duration(min(mock.LatencyMS, int(maxSimulatedStep/time.Millisecond)))*time.Millisecond, maxSimulatedStep)
	outcome := StepOutcome{Took: latency}
	target := mockTarget{mock: mock}
	if limit := clampedSeconds(step.TimeoutSecsOverride); limit > 0 && latency >= limit {
		outcome.Took, target.timedOut = limit, true
	}
	result, err := dispatch.Call(ctx, target, tc.Payload, dispatch.Options{
		Key: step.StepRef, RunID: step.StepRef, JobID: step.JobID, Attempt: 1,
	})
	if err != nil {
		outcome.Error = err.Error()
		return outcome
	}
	outcome.Output, err = ApplyOutputTransform(result.Output, step.OutputTransform)
	if err != nil {
		outcome.Output, outcome.Error = nil, err.Error()
	}
	return outcome
}

// mockTarget is a dispatch target that answers from memory.
type mockTarget struct {
	mock     MockEndpoint
	timedOut bool
}

var _ dispatch.Target = mockTarget{}

// Send reads the mock as the HTTP target reads an endpoint's answer. Its transport
// opens no connection.
func (t mockTarget) Send(ctx context.Context, payload []byte, opts dispatch.Options) (dispatch.Result, error) {
	if t.timedOut {
		return dispatch.Result{AttemptExpired: true}, dispatch.ErrCallTimedOut
	}
	target := dispatch.HTTPTarget{
		Client: &http.Client{
			Transport:     t,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		URL:           "http://mock.invalid",
		SigningSecret: rand.Text(), RunTokenKey: rand.Text() + rand.Text(), RunTokenExpiresAt: time.Now().Add(time.Hour),
	}
	return target.Send(ctx, payload, opts)
}

// RoundTrip implements http.RoundTripper.
func (t mockTarget) RoundTrip(req *http.Request) (*http.Response, error) {
	header := make(http.Header, len(t.mock.Headers))
	for name, value := range t.mock.Headers {
		header.Set(name, value)
	}
	status := lo.CoalesceOrEmpty(t.mock.StatusCode, http.StatusOK)
	return &http.Response{
		StatusCode: status, Status: http.StatusText(status), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: header, Body: io.NopCloser(bytes.NewReader(t.mock.Response)), ContentLength: int64(len(t.mock.Response)), Request: req,
	}, nil
}

// check compares each thing the assertion expects with how the run ended.
func (a Assertion) check(played *SimulationResult) []AssertionResult {
	var results []AssertionResult
	add := func(passed bool, expected, actual, format string, args ...any) {
		results = append(results, AssertionResult{
			Description: fmt.Sprintf(format, args...), Passed: passed, Expected: expected, Actual: actual,
		})
	}
	if a.PipelineStatus != "" {
		actual := string(played.Status)
		add(actual == a.PipelineStatus, a.PipelineStatus, actual, "pipeline_status == %s", a.PipelineStatus)
	}
	step, known := lo.Find(played.ExecutionPlan, func(one SimulatedStep) bool { return one.StepRef == a.Step })
	if a.Step != "" && !known && (a.Step != suiteTotal || a.Status != "" || a.OutputContains != "") {
		add(false, "a step of the pipeline", "", "step %q exists", a.Step)
		return results
	}
	if a.Status != "" {
		add(string(step.Status) == a.Status, a.Status, string(step.Status), "step %q status == %s", a.Step, a.Status)
	}
	if a.OutputContains != "" {
		output := string(played.outputs[a.Step])
		add(strings.Contains(output, a.OutputContains), a.OutputContains, strings.ToValidUTF8(output[:min(len(output), maxSuiteActual)], ""),
			"step %q output contains %q", a.Step, a.OutputContains)
	}
	if a.DurationUnder != "" {
		took := played.took
		if known {
			took = time.Duration(step.EndsAtMs-step.StartsAtMs) * time.Millisecond
		}
		if limit, err := time.ParseDuration(a.DurationUnder); err != nil {
			add(false, a.DurationUnder, err.Error(), "duration_under %s (invalid duration)", a.DurationUnder)
		} else {
			add(took < limit, a.DurationUnder, took.String(), "%q duration < %s", a.Step, a.DurationUnder)
		}
	}
	return results
}

// JUnit returns the result as JUnit XML.
func (r *SuiteResult) JUnit() ([]byte, error) {
	suite := junitTestSuite{Name: r.Name, Tests: r.Tests, Failures: r.Failures}
	for i := range r.Results {
		one := &r.Results[i]
		tc := junitTestCase{Name: one.Name, ClassName: r.Name, Time: fmt.Sprintf("%.3f", float64(one.DurationMS)/1000)}
		if !one.Passed {
			messages := lo.FilterMap(one.Assertions, func(a AssertionResult, _ int) (string, bool) {
				return fmt.Sprintf("%s: expected=%s actual=%s", a.Description, a.Expected, a.Actual), !a.Passed
			})
			if one.Error != "" {
				messages = append(messages, one.Error)
			}
			tc.Failure = &junitFailure{Message: strings.Join(messages, "; "), Type: "AssertionFailure"}
		}
		suite.TestCases = append(suite.TestCases, tc)
	}
	output, err := xml.MarshalIndent(suite, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal JUnit XML: %w", err)
	}
	return append([]byte(xml.Header), output...), nil
}

type junitTestSuite struct {
	XMLName   xml.Name        `xml:"testsuite"`
	Name      string          `xml:"name,attr"`
	Tests     int             `xml:"tests,attr"`
	Failures  int             `xml:"failures,attr"`
	TestCases []junitTestCase `xml:"testcase"`
}

type junitTestCase struct {
	Name      string        `xml:"name,attr"`
	ClassName string        `xml:"classname,attr"`
	Time      string        `xml:"time,attr"`
	Failure   *junitFailure `xml:"failure,omitempty"`
}

type junitFailure struct {
	Message string `xml:"message,attr"`
	Type    string `xml:"type,attr"`
}
