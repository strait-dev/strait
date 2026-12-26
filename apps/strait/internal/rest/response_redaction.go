package rest

import (
	"strait/internal/domain"
	"strait/internal/httputil"
)

func redactedJob(job *domain.Job) *Job {
	out := newJob(job)
	if out != nil {
		out.EndpointURL = httputil.RedactURLForLog(out.EndpointURL)
		out.FallbackEndpointURL = httputil.RedactURLForLog(out.FallbackEndpointURL)
		out.WebhookURL = httputil.RedactURLForLog(out.WebhookURL)
	}
	return out
}

func redactedJobs(jobs []domain.Job) []Job {
	return answersOf(jobs, redactedJob)
}

func redactedJobVersion(version *domain.JobVersion) *JobVersion {
	out := newJobVersion(version)
	if out != nil {
		out.EndpointURL = httputil.RedactURLForLog(out.EndpointURL)
		out.FallbackEndpointURL = httputil.RedactURLForLog(out.FallbackEndpointURL)
		out.WebhookURL = httputil.RedactURLForLog(out.WebhookURL)
	}
	return out
}

func redactedJobVersions(versions []domain.JobVersion) []JobVersion {
	return answersOf(versions, redactedJobVersion)
}

func redactedAPIKey(key *domain.APIKey) *APIKey {
	out := newAPIKey(key)
	if out != nil {
		out.RotationWebhookURL = httputil.RedactURLForLog(out.RotationWebhookURL)
	}
	return out
}

func redactedAPIKeys(keys []domain.APIKey) []APIKey {
	return answersOf(keys, redactedAPIKey)
}

func redactedEventTrigger(trigger *domain.EventTrigger) *domain.EventTrigger {
	if trigger == nil {
		return nil
	}
	out := *trigger
	out.NotifyURL = httputil.RedactURLForLog(out.NotifyURL)
	return &out
}

func redactedEventTriggers(triggers []domain.EventTrigger) []domain.EventTrigger {
	if triggers == nil {
		return nil
	}
	out := make([]domain.EventTrigger, len(triggers))
	for i := range triggers {
		out[i] = *redactedEventTrigger(&triggers[i])
	}
	return out
}
