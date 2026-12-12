package bundle

import (
	"slices"
	"strings"
)

// The kinds of entry a diff reports.
const (
	kindEnvironment = "environment"
	kindJob         = "job"
	kindWorkflow    = "workflow"
)

// ExistingSubscription is a webhook subscription already in the target
// project, as the diff needs it to decide between CREATE and UPDATE.
type ExistingSubscription struct {
	URL    string
	Events []string
}

// ComputeDiff compares a bundle against existing resources and produces
// a list of actions to take during import. It knows no existing webhook
// subscription, so each subscription in the bundle is a CREATE; use
// ComputeDiffWithSubscriptions to match them.
func ComputeDiff(bundle *Bundle, existingJobSlugs, existingWorkflowSlugs, existingEnvSlugs map[string]bool) []DiffEntry {
	return ComputeDiffWithSubscriptions(bundle, existingJobSlugs, existingWorkflowSlugs, existingEnvSlugs, nil)
}

// ComputeDiffWithSubscriptions is ComputeDiff with webhook subscription
// matching: a subscription in the bundle that has the same URL and the same
// set of event types as an existing one is an UPDATE of it, never a second
// subscription. URLs are compared after redaction, so an exported URL with
// redacted query values matches the stored URL it came from. The diff entry
// names the redacted URL.
//
//nolint:gocognit,maintidx // one block per resource kind, in dependency order
func ComputeDiffWithSubscriptions(bundle *Bundle, existingJobSlugs, existingWorkflowSlugs, existingEnvSlugs map[string]bool, existingSubs []ExistingSubscription) []DiffEntry {
	resourceCount := len(bundle.Resources.Environments) +
		len(bundle.Resources.Jobs) +
		len(bundle.Resources.Workflows) +
		len(bundle.Resources.WebhookSubscriptions)
	entries := make([]DiffEntry, 0, resourceCount)

	// Environments first (dependencies for jobs).
	for _, env := range bundle.Resources.Environments {
		if env.IsStandard {
			entries = append(entries, DiffEntry{
				ResourceType: kindEnvironment,
				Slug:         env.Slug,
				Action:       DiffSkip,
				Details:      "standard environment (auto-created)",
			})
			continue
		}
		if existingEnvSlugs[env.Slug] {
			entries = append(entries, DiffEntry{
				ResourceType: kindEnvironment,
				Slug:         env.Slug,
				Action:       DiffUpdate,
			})
		} else {
			entries = append(entries, DiffEntry{
				ResourceType: kindEnvironment,
				Slug:         env.Slug,
				Action:       DiffCreate,
			})
		}
	}

	// Jobs next (workflows depend on them).
	for i := range bundle.Resources.Jobs {
		job := &bundle.Resources.Jobs[i]
		if existingJobSlugs[job.Slug] {
			entries = append(entries, DiffEntry{
				ResourceType: kindJob,
				Slug:         job.Slug,
				Action:       DiffUpdate,
			})
		} else {
			entries = append(entries, DiffEntry{
				ResourceType: kindJob,
				Slug:         job.Slug,
				Action:       DiffCreate,
			})
		}
	}

	// Workflows last (depend on jobs).
	for _, wf := range bundle.Resources.Workflows {
		if existingWorkflowSlugs[wf.Slug] {
			entries = append(entries, DiffEntry{
				ResourceType: kindWorkflow,
				Slug:         wf.Slug,
				Action:       DiffUpdate,
			})
		} else {
			entries = append(entries, DiffEntry{
				ResourceType: kindWorkflow,
				Slug:         wf.Slug,
				Action:       DiffCreate,
			})
		}
	}

	// Webhook subscriptions match on URL and event types.
	known := make(map[string]bool, len(existingSubs))
	for _, sub := range existingSubs {
		known[subscriptionKey(sub.URL, sub.Events)] = true
	}
	for _, sub := range bundle.Resources.WebhookSubscriptions {
		entry := DiffEntry{
			ResourceType: "webhook_subscription",
			Slug:         RedactWebhookURL(sub.URL),
			Action:       DiffCreate,
		}
		if known[subscriptionKey(sub.URL, sub.Events)] {
			entry.Action = DiffUpdate
			entry.Details = "matches an existing subscription by url and event types"
		}
		entries = append(entries, entry)
	}

	return entries
}

// DependencyOrder returns the import order: environments, jobs, workflows, webhooks.
func DependencyOrder() []string {
	return []string{kindEnvironment, kindJob, kindWorkflow, "webhook_subscription"}
}

// subscriptionKey is the identity of a webhook subscription: its redacted URL
// and its event types as a sorted set.
func subscriptionKey(rawURL string, events []string) string {
	set := make(map[string]struct{}, len(events))
	for _, e := range events {
		set[e] = struct{}{}
	}
	sorted := make([]string, 0, len(set))
	for e := range set {
		sorted = append(sorted, e)
	}
	slices.Sort(sorted)
	return RedactWebhookURL(rawURL) + "\x00" + strings.Join(sorted, "\x00")
}
