package api

import (
	"strait/internal/domain"
	"strait/internal/httputil"
)

// redactedPipelineSteps returns a shallow copy with outbound callback URLs
// reduced to scheme and host, matching webhook delivery responses.
func redactedPipelineSteps(steps []domain.PipelineStep) []domain.PipelineStep {
	if len(steps) == 0 {
		return steps
	}
	out := make([]domain.PipelineStep, len(steps))
	copy(out, steps)
	for i := range out {
		out[i].EventNotifyURL = httputil.RedactURLForLog(out[i].EventNotifyURL)
	}
	return out
}

func redactedJob(job *domain.Job) *domain.Job {
	if job == nil {
		return nil
	}
	out := *job
	out.EndpointURL = httputil.RedactURLForLog(out.EndpointURL)
	out.FallbackEndpointURL = httputil.RedactURLForLog(out.FallbackEndpointURL)
	out.WebhookURL = httputil.RedactURLForLog(out.WebhookURL)
	return &out
}

func redactedJobs(jobs []domain.Job) []domain.Job {
	if jobs == nil {
		return nil
	}
	out := make([]domain.Job, len(jobs))
	for i := range jobs {
		out[i] = *redactedJob(&jobs[i])
	}
	return out
}

func redactedJobVersion(version *domain.JobVersion) *domain.JobVersion {
	if version == nil {
		return nil
	}
	out := *version
	out.EndpointURL = httputil.RedactURLForLog(out.EndpointURL)
	out.FallbackEndpointURL = httputil.RedactURLForLog(out.FallbackEndpointURL)
	out.WebhookURL = httputil.RedactURLForLog(out.WebhookURL)
	return &out
}

func redactedJobVersions(versions []domain.JobVersion) []domain.JobVersion {
	if versions == nil {
		return nil
	}
	out := make([]domain.JobVersion, len(versions))
	for i := range versions {
		out[i] = *redactedJobVersion(&versions[i])
	}
	return out
}

func redactedAPIKey(key *domain.APIKey) *domain.APIKey {
	if key == nil {
		return nil
	}
	out := *key
	out.RotationWebhookURL = httputil.RedactURLForLog(out.RotationWebhookURL)
	return &out
}

func redactedAPIKeys(keys []domain.APIKey) []domain.APIKey {
	if keys == nil {
		return nil
	}
	out := make([]domain.APIKey, len(keys))
	for i := range keys {
		out[i] = *redactedAPIKey(&keys[i])
	}
	return out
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

func redactedWebhookSubscription(sub *domain.WebhookSubscription) *domain.WebhookSubscription {
	if sub == nil {
		return nil
	}
	out := *sub
	out.WebhookURL = httputil.RedactURLForLog(out.WebhookURL)
	return &out
}

func redactedWebhookSubscriptions(subs []domain.WebhookSubscription) []domain.WebhookSubscription {
	if subs == nil {
		return nil
	}
	out := make([]domain.WebhookSubscription, len(subs))
	for i := range subs {
		out[i] = *redactedWebhookSubscription(&subs[i])
	}
	return out
}
