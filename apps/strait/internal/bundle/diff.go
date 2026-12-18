package bundle

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"strait/internal/domain"
)

// The kinds of entry a diff reports.
const (
	KindEnvironment         = "environment"
	KindJob                 = "job"
	KindPipeline            = "pipeline"
	KindWebhookSubscription = "webhook_subscription"
	KindWorkflow            = "workflow"
)

// DependencyOrder returns the order a diff lists the kinds in, which is the order to apply them.
func DependencyOrder() []string {
	return []string{KindEnvironment, KindJob, KindPipeline, KindWebhookSubscription, KindWorkflow}
}

// defaultQueueName is the queue of a job that names none.
const defaultQueueName = "default"

// Defaults are the settings of the server that a bundle may leave out.
type Defaults struct {
	JobMaxAttempts int
	JobTimeoutSecs int
}

// FillDefaults writes the defaults of the server where a job names no max_attempts or timeout_secs.
// Without it, Diff would see a change on each import of such a job.
func (b *Bundle) FillDefaults(d Defaults) {
	for i := range b.Resources.Jobs {
		job := &b.Resources.Jobs[i]
		job.MaxAttempts = cmp.Or(job.MaxAttempts, d.JobMaxAttempts)
		job.TimeoutSecs = cmp.Or(job.TimeoutSecs, d.JobTimeoutSecs)
	}
}

// Diff compares a bundle that passed Check with current, a Snapshot of every resource of the
// project, and returns one entry for each resource of the bundle, in the order to apply them.
//
// A resource with the same content is a SKIP. A resource of the project that the bundle does not
// name has no entry and is left alone, and so is a variable the bundle does not name. A field the
// bundle leaves out means its default.
//
// The error is an *InvalidError when the bundle cannot be applied to this project: a reference to
// nothing, a workflow the project does not have, or a redacted subscription URL that names no
// subscription or more than one.
func Diff(b *Bundle, current *Resources) ([]DiffEntry, error) {
	d := differ{
		desired: &b.Resources,
		current: current,
		entries: make([]DiffEntry, 0, b.Resources.Count()),
	}
	d.environments()
	d.jobs()
	d.pipelines()
	d.subscriptions()
	d.workflows()
	if err := d.problems.err(); err != nil {
		return nil, err
	}
	if d.err != nil {
		return nil, d.err
	}
	return d.entries, nil
}

const checksumDomain = "strait.bundle.diff.v1\n"

// Checksum names what a diff would do and the content it was computed from. It changes when the
// bundle or one of the resources it names changes, and not when another resource of the project
// does. Secrets do not take part, because the checksum is shown to the caller.
func Checksum(entries []DiffEntry) (string, error) {
	type part struct {
		Type       string     `json:"type"`
		Slug       string     `json:"slug"`
		Action     DiffAction `json:"action"`
		Current    string     `json:"current"`
		Desired    string     `json:"desired"`
		Fields     []string   `json:"fields"`
		NeedsValue []string   `json:"needs_value"`
	}
	parts := make([]part, len(entries))
	for i := range entries {
		e := &entries[i]
		parts[i] = part{
			Type: e.ResourceType, Slug: e.Slug, Current: e.CurrentDigest, Desired: e.DesiredDigest,
			Action: e.Action, Fields: e.Fields, NeedsValue: e.NeedsValue,
		}
	}
	encoded, err := json.Marshal(parts)
	if err != nil {
		return "", fmt.Errorf("checksum of bundle diff: %w", err)
	}
	sum := sha256.Sum256(append([]byte(checksumDomain), encoded...))
	return hex.EncodeToString(sum[:]), nil
}

type differ struct {
	desired, current *Resources

	entries  []DiffEntry
	problems problemList
	err      error
}

// compare adds an entry for a resource in its normal form. shown returns that form without secrets,
// for the digests. A nil current is a CREATE.
func compare[T any](d *differ, entry DiffEntry, desired, current *T, shown func(T) T) {
	var err error
	if entry.DesiredDigest, err = digest(shown(*desired)); err != nil {
		d.fail(err)
		return
	}
	if current == nil {
		entry.Action = DiffCreate
		d.entries = append(d.entries, entry)
		return
	}
	if entry.CurrentDigest, err = digest(shown(*current)); err != nil {
		d.fail(err)
		return
	}
	if entry.Fields, err = changedFields(desired, current); err != nil {
		d.fail(err)
		return
	}
	entry.Action = DiffSkip
	if len(entry.Fields) > 0 {
		entry.Action = DiffUpdate
	}
	d.entries = append(d.entries, entry)
}

func (d *differ) fail(err error) {
	if d.err == nil {
		d.err = fmt.Errorf("compare bundle: %w", err)
	}
}

func digest(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// changedFields returns the names of the fields that differ, in alphabetical order. It reads the
// fields from the JSON form, so a field added to a spec is compared without a change here.
func changedFields(desired, current any) ([]string, error) {
	want, err := fieldsOf(desired)
	if err != nil {
		return nil, err
	}
	have, err := fieldsOf(current)
	if err != nil {
		return nil, err
	}
	var changed []string
	for name, value := range want {
		if string(value) != string(have[name]) {
			changed = append(changed, name)
		}
	}
	for name := range have {
		if _, ok := want[name]; !ok {
			changed = append(changed, name)
		}
	}
	slices.Sort(changed)
	return changed, nil
}

func fieldsOf(value any) (map[string]json.RawMessage, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return nil, err
	}
	return fields, nil
}

func indexBySlug[T any](items []T, slug func(*T) string) map[string]*T {
	index := make(map[string]*T, len(items))
	for i := range items {
		index[slug(&items[i])] = &items[i]
	}
	return index
}

func environmentSlug(e *EnvironmentSpec) string { return e.Slug }
func jobSlug(j *JobSpec) string                 { return j.Slug }
func pipelineSlug(p *PipelineSpec) string       { return p.Slug }

// reference reports a slug that neither the bundle nor the project has.
func reference[T any](d *differ, path, slug string, desired, current map[string]*T) {
	if slug == "" || desired[slug] != nil || current[slug] != nil {
		return
	}
	d.problems.add(path, 0, "names nothing in the bundle or the project")
}

func (d *differ) environments() {
	desired := indexBySlug(d.desired.Environments, environmentSlug)
	current := indexBySlug(d.current.Environments, environmentSlug)
	for _, i := range parentsFirst(d.desired.Environments) {
		spec := d.desired.Environments[i]
		entry := DiffEntry{ResourceType: KindEnvironment, Path: indexPath(pathEnvironments, i), Slug: spec.Slug}
		reference(d, entry.Path+".parent_slug", spec.ParentSlug, desired, current)
		if spec.IsStandard {
			var err error
			if entry.DesiredDigest, err = digest(redactVariables(spec)); err != nil {
				d.fail(err)
			}
			entry.Action, entry.Details = DiffSkip, "standard environment (auto-created)"
			d.entries = append(d.entries, entry)
			continue
		}

		var currentSpec *EnvironmentSpec
		var have map[string]string
		if stored := current[spec.Slug]; stored != nil {
			currentSpec = new(*stored)
			currentSpec.IsStandard = false
			have = stored.Variables
		}
		variables := alignVariables(spec.Variables, have)
		spec.Variables, entry.NeedsValue = variables.desired, variables.missing
		if currentSpec != nil {
			currentSpec.Variables = variables.current
		}
		compare(d, entry, &spec, currentSpec, redactVariables)
	}
}

type alignedVariables struct {
	desired, current map[string]string
	missing          []string
}

// alignVariables prepares the variables of an environment for a comparison. A placeholder says that
// a variable exists, not what it holds: it matches any stored value, and one the project does not
// have is missing. Stored variables the bundle does not name are left out of both sides.
func alignVariables(desired, stored map[string]string) alignedVariables {
	aligned := alignedVariables{
		desired: make(map[string]string, len(desired)),
		current: make(map[string]string, len(desired)),
	}
	for _, name := range slices.Sorted(maps.Keys(desired)) {
		value := desired[name]
		storedValue, exists := stored[name]
		if value == RedactedPlaceholder {
			if !exists {
				aligned.missing = append(aligned.missing, joinPath("variables", name))
				continue
			}
			storedValue = RedactedPlaceholder
		}
		aligned.desired[name] = value
		if exists {
			aligned.current[name] = storedValue
		}
	}
	return aligned
}

func redactVariables(e EnvironmentSpec) EnvironmentSpec {
	names := make(map[string]string, len(e.Variables))
	for name := range e.Variables {
		names[name] = RedactedPlaceholder
	}
	e.Variables = names
	return e
}

// parentsFirst returns the indexes of the environments with each parent before its children, and
// otherwise in the order of the bundle.
func parentsFirst(environments []EnvironmentSpec) []int {
	index := make(map[string]int, len(environments))
	for i := range environments {
		index[environments[i].Slug] = i
	}
	order := make([]int, 0, len(environments))
	placed := make([]bool, len(environments))
	for i := range environments {
		var chain []int
		for at := i; !placed[at]; {
			placed[at] = true
			chain = append(chain, at)
			parent, ok := index[environments[at].ParentSlug]
			if !ok {
				break
			}
			at = parent
		}
		slices.Reverse(chain)
		order = append(order, chain...)
	}
	return order
}

func (d *differ) jobs() {
	current := indexBySlug(d.current.Jobs, jobSlug)
	environments := indexBySlug(d.desired.Environments, environmentSlug)
	stored := indexBySlug(d.current.Environments, environmentSlug)
	for i := range d.desired.Jobs {
		spec := normalJob(d.desired.Jobs[i])
		entry := DiffEntry{ResourceType: KindJob, Path: indexPath(pathJobs, i), Slug: spec.Slug}
		reference(d, entry.Path+".environment_slug", spec.EnvironmentSlug, environments, stored)

		var currentSpec *JobSpec
		if job := current[spec.Slug]; job != nil {
			currentSpec = new(normalJob(*job))
		}
		if holdsRedacted(spec.WebhookURL) {
			// The stored URL stays as it is, whether the redacted one came from it or not.
			storedURL := ""
			if currentSpec != nil {
				storedURL = currentSpec.WebhookURL
			}
			if !matchesURL(spec.WebhookURL, storedURL) {
				entry.NeedsValue = []string{"webhook_url"}
			}
			spec.WebhookURL = storedURL
		}
		compare(d, entry, &spec, currentSpec, func(j JobSpec) JobSpec {
			j.WebhookURL = RedactWebhookURL(j.WebhookURL)
			return j
		})
	}
}

func normalJob(j JobSpec) JobSpec {
	j.Enabled = new(j.IsEnabled())
	j.ExecutionMode = cmp.Or(j.ExecutionMode, string(domain.ExecutionModeHTTP))
	j.QueueName = cmp.Or(j.QueueName, defaultQueueName)
	j.PayloadSchema = j.PayloadSchema.canonical()
	return j
}

func (d *differ) pipelines() {
	current := indexBySlug(d.current.Pipelines, pipelineSlug)
	jobs := indexBySlug(d.desired.Jobs, jobSlug)
	stored := indexBySlug(d.current.Jobs, jobSlug)
	for i := range d.desired.Pipelines {
		path := indexPath(pathPipelines, i)
		for at := range d.desired.Pipelines[i].Steps {
			reference(d, indexPath(path+".steps", at)+".job_slug", d.desired.Pipelines[i].Steps[at].JobSlug, jobs, stored)
		}
		spec := normalPipeline(d.desired.Pipelines[i])
		var currentSpec *PipelineSpec
		if pipeline := current[spec.Slug]; pipeline != nil {
			currentSpec = new(normalPipeline(*pipeline))
		}
		entry := DiffEntry{ResourceType: KindPipeline, Path: path, Slug: spec.Slug}
		compare(d, entry, &spec, currentSpec, func(p PipelineSpec) PipelineSpec { return p })
	}
}

// normalPipeline sorts the steps and what each waits for: the dependencies order the steps, not
// their place in the file.
func normalPipeline(p PipelineSpec) PipelineSpec {
	p.Enabled = new(p.IsEnabled())
	p.Steps = slices.Clone(p.Steps)
	for i := range p.Steps {
		step := &p.Steps[i]
		step.DependsOn = sortedSet(step.DependsOn)
		step.OnFailure = cmp.Or(step.OnFailure, string(domain.FailPipeline))
		step.Condition = string(JSONValue(step.Condition).canonical())
	}
	slices.SortStableFunc(p.Steps, func(a, b PipelineStepSpec) int { return cmp.Compare(a.StepRef, b.StepRef) })
	return p
}

// sortedSet returns an empty list for a missing one: both have the same digest.
func sortedSet(values []string) []string {
	sorted := append([]string{}, values...)
	slices.Sort(sorted)
	return slices.Compact(sorted)
}

// subscriptions matches by URL. The event types are content, because a project has at most one
// active subscription for each URL.
func (d *differ) subscriptions() {
	taken := make(map[int]string, len(d.current.WebhookSubscriptions))
	for i := range d.desired.WebhookSubscriptions {
		spec := normalSubscription(d.desired.WebhookSubscriptions[i])
		entry := DiffEntry{
			ResourceType: KindWebhookSubscription,
			Path:         indexPath(pathSubscriptions, i),
			Slug:         RedactWebhookURL(spec.URL),
		}
		matches := matchSubscriptions(spec.URL, d.current.WebhookSubscriptions)
		switch {
		case len(matches) > 1:
			d.problems.add(entry.Path+".url", 0, "fits more than one subscription of the project: write the full URL")
			continue
		case len(matches) == 0 && holdsRedacted(spec.URL):
			d.problems.add(entry.Path+".url", 0, "is redacted and fits no subscription of the project: write the full URL")
			continue
		}
		var currentSpec *WebhookSubscriptionSpec
		if len(matches) == 1 {
			if first, ok := taken[matches[0]]; ok {
				d.problems.add(entry.Path+".url", 0, "fits the same subscription of the project as "+first)
				continue
			}
			taken[matches[0]] = entry.Path + ".url"
			currentSpec = new(normalSubscription(d.current.WebhookSubscriptions[matches[0]]))
			entry.CurrentURL = domain.NewSecretValue([]byte(currentSpec.URL))
			spec.URL = currentSpec.URL
		}
		compare(d, entry, &spec, currentSpec, func(s WebhookSubscriptionSpec) WebhookSubscriptionSpec {
			s.URL = RedactWebhookURL(s.URL)
			return s
		})
	}
}

func normalSubscription(s WebhookSubscriptionSpec) WebhookSubscriptionSpec {
	s.Events = sortedSet(s.Events)
	return s
}

// matchSubscriptions returns the indexes of the subscriptions that raw can mean: the one with
// exactly this URL, or else each one whose URL exports to it.
func matchSubscriptions(raw string, current []WebhookSubscriptionSpec) []int {
	var matches []int
	for i := range current {
		if current[i].URL == raw {
			return []int{i}
		}
		if matchesURL(raw, current[i].URL) {
			matches = append(matches, i)
		}
	}
	return matches
}

// workflows never creates or changes anything: only the code of a customer registers a workflow.
func (d *differ) workflows() {
	key := func(w *WorkflowSpec) string { return w.EnvironmentSlug + "/" + w.Slug }
	current := indexBySlug(d.current.Workflows, key)
	for i := range d.desired.Workflows {
		spec := &d.desired.Workflows[i]
		entry := DiffEntry{ResourceType: KindWorkflow, Path: indexPath(pathWorkflows, i), Slug: spec.Slug}
		stored := current[key(spec)]
		if stored == nil {
			d.problems.add(entry.Path+".slug", 0, "names a workflow the project does not have: an import cannot create it, so register it from its code first")
			continue
		}
		var errDesired, errCurrent error
		entry.DesiredDigest, errDesired = digest(spec)
		entry.CurrentDigest, errCurrent = digest(stored)
		if err := cmp.Or(errDesired, errCurrent); err != nil {
			d.fail(err)
			return
		}
		entry.Action, entry.Details = DiffSkip, "registered by its code"
		if stored.CodeVersion != spec.CodeVersion {
			entry.Details = "the project runs another code version, which an import does not change"
		}
		d.entries = append(d.entries, entry)
	}
}
