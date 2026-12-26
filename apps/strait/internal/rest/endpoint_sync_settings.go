package rest

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/workflows"
)

// The settings of a job that its code sets. Those the code leaves out stay as the project has them.

func describedJobField(i int) string { return "jobs[" + strconv.Itoa(i) + "]" }

// describedRefusal makes the refusal of a value that the description holds a refusal of the description, with the
// field that held it. Any other error stays as it is.
func describedRefusal(field string, err error) error {
	answer := answerOf(err)
	if answer.status != http.StatusBadRequest && answer.status != http.StatusUnprocessableEntity {
		return err
	}
	message := answer.body.Message
	if len(answer.body.Details) > 0 {
		message += ": " + strings.Join(answer.body.Details, "; ")
	}
	return syncRefusal(http.StatusUnprocessableEntity, workflows.CodeDescribeInvalid, field, message)
}

// checkDescribedJobs checks the schemas and settings of the jobs before the sync opens its transaction.
func checkDescribedJobs(jobs []workflows.DescribedJob) error {
	for i := range jobs {
		job := &jobs[i]
		if err := checkJobSchemas(job.InputSchema, job.ResultSchema); err != nil {
			return syncRefusal(http.StatusUnprocessableEntity, workflows.CodeDescribeInvalid, describedJobField(i), err.Error())
		}
		if err := validateUpdateJobRequestFields(settingsUpdate(&job.Settings)); err != nil {
			return describedRefusal(describedJobField(i), err)
		}
	}
	return nil
}

// settingsUpdate is the change that sets each setting of the code but the retry policy, which is merged.
func settingsUpdate(set *workflows.JobSettings) UpdateJobRequest {
	return UpdateJobRequest{
		MaxAttempts: set.MaxAttempts, TimeoutSecs: set.TimeoutSecs, RunTimeoutSecs: set.RunTimeoutSecs, RunTTLSecs: set.RunTTLSecs,
		QueueName: set.QueueName, MaxConcurrency: set.MaxConcurrency, MaxConcurrencyPerKey: set.MaxConcurrencyPerKey,
		RateLimitMax: set.RateLimitMax, RateLimitWindowSecs: set.RateLimitWindowSecs,
		DebounceWindowSecs: set.DebounceWindowSecs, BatchWindowSecs: set.BatchWindowSecs, BatchMaxSize: set.BatchMaxSize,
	}
}

// createWithSettings puts the settings of the code into the request that creates its job.
func createWithSettings(req *CreateJobRequest, set *workflows.JobSettings) error {
	policy, says, err := mergeRetryPolicy(nil, set.RetryPolicy)
	if err != nil {
		return err
	}
	if says {
		req.RetryPolicy = &policy
	}
	req.MaxAttempts, req.TimeoutSecs = lo.FromPtr(set.MaxAttempts), lo.FromPtr(set.TimeoutSecs)
	req.RunTimeoutSecs, req.RunTTLSecs = lo.FromPtr(set.RunTimeoutSecs), lo.FromPtr(set.RunTTLSecs)
	req.QueueName = lo.FromPtr(set.QueueName)
	req.MaxConcurrency, req.MaxConcurrencyPerKey = lo.FromPtr(set.MaxConcurrency), lo.FromPtr(set.MaxConcurrencyPerKey)
	req.RateLimitMax, req.RateLimitWindowSecs = lo.FromPtr(set.RateLimitMax), lo.FromPtr(set.RateLimitWindowSecs)
	req.DebounceWindowSecs = lo.FromPtr(set.DebounceWindowSecs)
	req.BatchWindowSecs, req.BatchMaxSize = lo.FromPtr(set.BatchWindowSecs), lo.FromPtr(set.BatchMaxSize)
	return nil
}

// changeSettings puts into req each setting of the code that job has in another way, and returns their names.
func changeSettings(req *UpdateJobRequest, job *domain.Job, set *workflows.JobSettings) ([]string, error) {
	debounce, batch := codeWindows(job, set)
	var fields []string
	for _, setting := range []struct {
		name   string
		wanted *int
		stored int
		into   **int
	}{
		{fieldMaxAttempts, set.MaxAttempts, job.MaxAttempts, &req.MaxAttempts},
		{fieldTimeoutSecs, set.TimeoutSecs, job.TimeoutSecs, &req.TimeoutSecs},
		{fieldRunTimeoutSecs, set.RunTimeoutSecs, job.RunTimeoutSecs, &req.RunTimeoutSecs},
		{fieldRunTTLSecs, set.RunTTLSecs, job.RunTTLSecs, &req.RunTTLSecs},
		{fieldMaxConcurrency, set.MaxConcurrency, job.MaxConcurrency, &req.MaxConcurrency},
		{fieldMaxConcurrencyPerKey, set.MaxConcurrencyPerKey, job.MaxConcurrencyPerKey, &req.MaxConcurrencyPerKey},
		{fieldRateLimitMax, set.RateLimitMax, job.RateLimitMax, &req.RateLimitMax},
		{fieldRateLimitWindowSecs, set.RateLimitWindowSecs, job.RateLimitWindowSecs, &req.RateLimitWindowSecs},
		{fieldDebounceWindowSecs, debounce, job.DebounceWindowSecs, &req.DebounceWindowSecs},
		{fieldBatchWindowSecs, batch, job.BatchWindowSecs, &req.BatchWindowSecs},
		{fieldBatchMaxSize, set.BatchMaxSize, job.BatchMaxSize, &req.BatchMaxSize},
	} {
		if setting.wanted != nil && *setting.wanted != setting.stored {
			*setting.into = setting.wanted
			fields = append(fields, setting.name)
		}
	}
	if set.QueueName != nil && normalizeJobQueueName(*set.QueueName) != normalizeJobQueueName(job.Queue) {
		req.QueueName = set.QueueName
		fields = append(fields, fieldQueueName)
	}
	merged, changed, err := mergeRetryPolicy(job.RetryPolicy, set.RetryPolicy)
	if err != nil {
		return nil, err
	}
	if changed {
		req.RetryPolicy = &merged
		fields = append(fields, fieldRetryPolicy)
	}
	return fields, nil
}

// codeWindows are the windows that job gets. It debounces its triggers or collects them, so the one that the code sets
// ends the other.
func codeWindows(job *domain.Job, set *workflows.JobSettings) (debounce, batch *int) {
	debounce, batch = set.DebounceWindowSecs, set.BatchWindowSecs
	switch {
	case debounce != nil && batch == nil && job.BatchWindowSecs > 0:
		batch = new(0)
	case batch != nil && debounce == nil && job.DebounceWindowSecs > 0:
		debounce = new(0)
	}
	return debounce, batch
}

// mergeRetryPolicy lays the fields of the code over the stored policy, which Strait otherwise replaces whole: the
// window of retries, for one, is no setting of the code. It reports whether that differs from the stored policy.
func mergeRetryPolicy(stored *domain.RetryPolicy, code json.RawMessage) (merged domain.RetryPolicy, changed bool, err error) {
	before, err := json.Marshal(lo.FromPtr(stored))
	if err != nil {
		return merged, false, internalError("failed to read the retry policy", err)
	}
	// A copy of the stored policy, because decoding over it would write into its lists.
	if err := json.Unmarshal(before, &merged); err != nil {
		return merged, false, internalError("failed to read the retry policy", err)
	}
	if code == nil {
		return merged, false, nil
	}
	if err := json.Unmarshal(code, &merged); err != nil {
		return merged, false, fieldRefused(fieldRetryPolicy, errors.New("is not a retry policy"))
	}
	after, err := json.Marshal(merged)
	if err != nil {
		return merged, false, internalError("failed to read the retry policy", err)
	}
	return merged, !bytes.Equal(before, after), nil
}
