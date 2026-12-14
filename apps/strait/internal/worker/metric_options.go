package worker

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// metricOptPair holds the prebuilt Add and Record options for one label set.
// The measurement APIs take variadic options, and building the attribute set
// plus the variadic slice on every recording allocated on every dispatch and
// poll. The labeled values are bounded enumerations, so each combination is
// built once.
type metricOptPair struct {
	add    []metric.AddOption
	record []metric.RecordOption
}

func newMetricOptPair(attrs ...attribute.KeyValue) metricOptPair {
	option := metric.WithAttributeSet(attribute.NewSet(attrs...))
	return metricOptPair{
		add:    []metric.AddOption{option},
		record: []metric.RecordOption{option},
	}
}

type workerMetricOptions struct {
	pool     map[string]metricOptPair
	dispatch map[[2]string]metricOptPair
	retry    map[string]metricOptPair
	late     map[string]metricOptPair
	canceled map[[2]string]metricOptPair
	attempt  map[[3]string]metricOptPair
	payload  map[string]metricOptPair
	response map[[2]string]metricOptPair
	snooze   map[[2]string]metricOptPair
}

var workerOptions = newWorkerMetricOptions()

//nolint:maintidx // one prebuilt map per metric label set
func newWorkerMetricOptions() workerMetricOptions {
	modes := []string{string(dispatchModeHTTP), string(workerDispatchModeGRPC)}
	outcomes := []string{
		string(dispatchOutcomeSuccess), string(dispatchOutcomeError),
		string(workerDispatchOutcomeSuccess), string(workerDispatchOutcomeError),
		string(workerDispatchOutcomeTimeout),
	}
	failureReasons := []string{"none"}
	for _, reason := range []string{"job_error", "system_error", "crash", "non_retryable", "unreachable", "code_changed"} {
		failureReasons = append(failureReasons, reason)
	}
	retryReasons := []string{
		string(workerRetryReasonDispatcherUnconfigured), string(workerRetryReasonTimeout),
		string(workerRetryReasonCancelled), string(workerRetryReasonNoWorker),
		string(workerRetryReasonDispatchError), string(workerRetryReasonWorkerFailure),
	}
	runStates := []string{
		"scheduled", "queued", "running", "waiting", "paused",
		"completed", "failed", "timed_out", "expired", "canceled", "dead_letter",
	}
	calls := []string{string(sendCallPrimary), string(sendCallFallback)}
	statusClasses := []string{
		string(responseStatusClassUnknown), "1xx", "2xx", "3xx", "4xx", "5xx",
	}
	snoozeReasons := []string{string(snoozeSkippedReasonLocked), string(snoozeSkippedReasonConflict)}

	options := workerMetricOptions{
		pool:     make(map[string]metricOptPair, len(modes)),
		dispatch: make(map[[2]string]metricOptPair, len(modes)*len(outcomes)),
		retry:    make(map[string]metricOptPair, len(retryReasons)),
		late:     make(map[string]metricOptPair, len(runStates)),
		canceled: make(map[[2]string]metricOptPair, len(modes)*len(calls)),
		attempt:  make(map[[3]string]metricOptPair, len(modes)*len(outcomes)*len(failureReasons)),
		payload:  make(map[string]metricOptPair, len(modes)),
		response: make(map[[2]string]metricOptPair, len(modes)*len(statusClasses)),
		snooze:   make(map[[2]string]metricOptPair, len(runStates)*len(snoozeReasons)),
	}
	for _, mode := range modes {
		options.pool[mode] = newMetricOptPair(attribute.String("mode", mode))
		options.payload[mode] = newMetricOptPair(attribute.String("mode", mode))
		for _, outcome := range outcomes {
			options.dispatch[[2]string{mode, outcome}] = newMetricOptPair(
				attribute.String("mode", mode), attribute.String("outcome", outcome))
			for _, reason := range failureReasons {
				options.attempt[[3]string{mode, outcome, reason}] = newMetricOptPair(
					attribute.String("mode", mode), attribute.String("outcome", outcome),
					attribute.String("failure_reason", reason))
			}
		}
		for _, call := range calls {
			options.canceled[[2]string{mode, call}] = newMetricOptPair(
				attribute.String("mode", mode), attribute.String("call", call))
		}
		for _, class := range statusClasses {
			options.response[[2]string{mode, class}] = newMetricOptPair(
				attribute.String("mode", mode), attribute.String("status_class", class))
		}
	}
	for _, reason := range retryReasons {
		options.retry[reason] = newMetricOptPair(
			attribute.String("mode", string(workerDispatchModeGRPC)), attribute.String("reason", reason))
	}
	for _, state := range runStates {
		options.late[state] = newMetricOptPair(attribute.String("run_state", state))
		for _, reason := range snoozeReasons {
			options.snooze[[2]string{state, reason}] = newMetricOptPair(
				attribute.String("from", state), attribute.String("reason", reason))
		}
	}
	return options
}

func (o workerMetricOptions) poolFor(mode string) metricOptPair {
	if pair, ok := o.pool[mode]; ok {
		return pair
	}
	return newMetricOptPair(attribute.String("mode", mode))
}

func (o workerMetricOptions) dispatchFor(mode, outcome string) metricOptPair {
	if pair, ok := o.dispatch[[2]string{mode, outcome}]; ok {
		return pair
	}
	return newMetricOptPair(attribute.String("mode", mode), attribute.String("outcome", outcome))
}

func (o workerMetricOptions) retryFor(reason string) metricOptPair {
	if pair, ok := o.retry[reason]; ok {
		return pair
	}
	return newMetricOptPair(
		attribute.String("mode", string(workerDispatchModeGRPC)), attribute.String("reason", reason))
}

func (o workerMetricOptions) lateFor(state string) metricOptPair {
	if pair, ok := o.late[state]; ok {
		return pair
	}
	return newMetricOptPair(attribute.String("run_state", state))
}

func (o workerMetricOptions) canceledFor(mode, call string) metricOptPair {
	if pair, ok := o.canceled[[2]string{mode, call}]; ok {
		return pair
	}
	return newMetricOptPair(attribute.String("mode", mode), attribute.String("call", call))
}

func (o workerMetricOptions) attemptFor(mode, outcome, reason string) metricOptPair {
	if pair, ok := o.attempt[[3]string{mode, outcome, reason}]; ok {
		return pair
	}
	return newMetricOptPair(
		attribute.String("mode", mode), attribute.String("outcome", outcome),
		attribute.String("failure_reason", reason))
}

func (o workerMetricOptions) payloadFor(mode string) metricOptPair {
	if pair, ok := o.payload[mode]; ok {
		return pair
	}
	return newMetricOptPair(attribute.String("mode", mode))
}

func (o workerMetricOptions) responseFor(mode, class string) metricOptPair {
	if pair, ok := o.response[[2]string{mode, class}]; ok {
		return pair
	}
	return newMetricOptPair(attribute.String("mode", mode), attribute.String("status_class", class))
}

func (o workerMetricOptions) snoozeFor(from, reason string) metricOptPair {
	if pair, ok := o.snooze[[2]string{from, reason}]; ok {
		return pair
	}
	return newMetricOptPair(attribute.String("from", from), attribute.String("reason", reason))
}
