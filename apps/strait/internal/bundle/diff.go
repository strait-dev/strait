package bundle

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"strait/internal/domain"
)

// The kinds of entry a diff reports.
const (
	KindEnvironment         = "environment"
	KindJobGroup            = "job_group"
	KindJob                 = "job"
	KindPipeline            = "pipeline"
	KindWebhookSubscription = "webhook_subscription"
	KindWorkflow            = "workflow"
)

// DependencyOrder returns the order a diff lists the kinds in, which is the order to apply them.
func DependencyOrder() []string {
	return []string{KindEnvironment, KindJobGroup, KindJob, KindPipeline, KindWebhookSubscription, KindWorkflow}
}

// Defaults are the defaults that the configuration of the server sets.
type Defaults struct {
	JobMaxAttempts int
	JobTimeoutSecs int
}

// FillDefaults writes what the API would give each setting that the bundle leaves out. Without it, Diff would see
// a change on each import of a job that names no max_attempts or timeout_secs.
func (b *Bundle) FillDefaults(d Defaults) {
	for i := range b.Resources.Jobs {
		job := &b.Resources.Jobs[i]
		job.MaxAttempts = cmp.Or(job.MaxAttempts, d.JobMaxAttempts)
		job.TimeoutSecs = cmp.Or(job.TimeoutSecs, d.JobTimeoutSecs)
		fillJob(job)
	}
	for i := range b.Resources.Pipelines {
		fillPipeline(&b.Resources.Pipelines[i])
		for at := range b.Resources.Pipelines[i].Steps {
			fillStep(&b.Resources.Pipelines[i].Steps[at])
		}
	}
	for i := range b.Resources.WebhookSubscriptions {
		subscription := &b.Resources.WebhookSubscriptions[i]
		subscription.Active = new(subscription.IsActive())
	}
}

func fillJob(j *JobSpec) {
	defaults := domain.NewJobDefaults()
	j.Enabled = cmp.Or(j.Enabled, &defaults.Enabled)
	j.ExecutionMode = cmp.Or(j.ExecutionMode, string(defaults.ExecutionMode))
	j.QueueName = cmp.Or(j.QueueName, defaults.Queue)
	j.CronOverlapPolicy = cmp.Or(j.CronOverlapPolicy, string(defaults.CronOverlapPolicy))
	j.VersionPolicy = cmp.Or(j.VersionPolicy, string(defaults.VersionPolicy))
	j.RetryPriorityBoost = cmp.Or(j.RetryPriorityBoost, &defaults.RetryPriorityBoost)
}

func (j *JobSpec) callsEndpoint() bool {
	return cmp.Or(j.ExecutionMode, string(domain.NewJobDefaults().ExecutionMode)) == string(domain.ExecutionModeHTTP)
}

func fillPipeline(p *PipelineSpec) {
	defaults := domain.NewPipelineDefaults()
	p.Enabled = cmp.Or(p.Enabled, &defaults.Enabled)
	p.CronOverlapPolicy = cmp.Or(p.CronOverlapPolicy, string(defaults.CronOverlapPolicy))
	p.VersionPolicy = cmp.Or(p.VersionPolicy, string(defaults.VersionPolicy))
}

func fillStep(s *PipelineStepSpec) {
	defaults := domain.NewPipelineStepDefaults()
	s.StepType = cmp.Or(s.StepType, string(defaults.StepType))
	s.OnFailure = cmp.Or(s.OnFailure, string(defaults.OnFailure))
	s.RetryBackoff = cmp.Or(s.RetryBackoff, string(defaults.RetryBackoff))
	s.ResourceClass = cmp.Or(s.ResourceClass, defaults.ResourceClass)
}

// Diff compares a bundle that passed Check with current, a Snapshot of every resource of the
// project, and returns one entry for each resource of the bundle, in the order to apply them.
//
// A resource with the same content is a SKIP. A resource of the project that the bundle does not
// name has no entry and is left alone, and so is a variable the bundle does not name. A field the
// bundle leaves out means its default.
//
// The error is an *InvalidError when the bundle cannot be applied to this project: a reference to
// nothing, a workflow the project does not have, a redacted endpoint_url of a job that has to have one and
// has none in the project, or a redacted subscription URL that names no subscription or more than one.
func Diff(b *Bundle, current *Resources) ([]DiffEntry, error) {
	d := differ{
		desired: &b.Resources,
		current: current,
		entries: make([]DiffEntry, 0, b.Resources.Count()),
	}
	d.environments()
	d.jobGroups()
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

	jobsBySlug, storedJobsBySlug map[string]*JobSpec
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
func groupSlug(g *JobGroupSpec) string          { return g.Slug }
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

func (d *differ) jobGroups() {
	current := indexBySlug(d.current.JobGroups, groupSlug)
	for i := range d.desired.JobGroups {
		spec := &d.desired.JobGroups[i]
		entry := DiffEntry{ResourceType: KindJobGroup, Path: indexPath(pathJobGroups, i), Slug: spec.Slug}
		compare(d, entry, spec, current[spec.Slug], func(g JobGroupSpec) JobGroupSpec { return g })
	}
}

func (d *differ) jobs() {
	current := indexBySlug(d.current.Jobs, jobSlug)
	environments := indexBySlug(d.desired.Environments, environmentSlug)
	storedEnvironments := indexBySlug(d.current.Environments, environmentSlug)
	groups := indexBySlug(d.desired.JobGroups, groupSlug)
	storedGroups := indexBySlug(d.current.JobGroups, groupSlug)
	for i := range d.desired.Jobs {
		spec := normalJob(d.desired.Jobs[i])
		entry := DiffEntry{ResourceType: KindJob, Path: indexPath(pathJobs, i), Slug: spec.Slug}
		reference(d, entry.Path+"."+fieldEnvironmentSlug, spec.EnvironmentSlug, environments, storedEnvironments)
		reference(d, entry.Path+"."+fieldGroupSlug, spec.GroupSlug, groups, storedGroups)

		var stored JobSpec
		var currentSpec *JobSpec
		if job := current[spec.Slug]; job != nil {
			stored = normalJob(*job)
			currentSpec = &stored
		}
		hadEndpoint := spec.EndpointURL != ""
		entry.NeedsValue = append(keepJobSecrets(&spec, &stored), missingJobSecrets(&spec, currentSpec)...)
		if hadEndpoint && spec.EndpointURL == "" && spec.callsEndpoint() {
			d.problems.add(entry.Path+".endpoint_url", 0, "is redacted and the project has no URL to keep: write the full URL")
			continue
		}
		// What secrets a job has is not content: an import neither sets nor removes one.
		spec.HasEndpointSigningSecret, spec.HasWebhookSecret = false, false
		stored.HasEndpointSigningSecret, stored.HasWebhookSecret = false, false
		compare(d, entry, &spec, currentSpec, redactJob)
	}
}

func normalJob(j JobSpec) JobSpec {
	fillJob(&j)
	j.PayloadSchema = j.PayloadSchema.canonical()
	j.ResultSchema = j.ResultSchema.canonical()
	if j.RetryPolicy != nil {
		policy := *j.RetryPolicy
		policy.RetryOn = sortedSet(policy.RetryOn)
		j.RetryPolicy = &policy
		// A policy that sets nothing retries as no policy does.
		if reflect.DeepEqual(policy, RetryPolicySpec{RetryOn: []string{}}) {
			j.RetryPolicy = nil
		}
	}
	return j
}

func (d *differ) pipelines() {
	current := indexBySlug(d.current.Pipelines, pipelineSlug)
	desired := indexBySlug(d.desired.Pipelines, pipelineSlug)
	for _, i := range subPipelinesFirst(d.desired.Pipelines) {
		spec := normalPipeline(d.desired.Pipelines[i])
		entry := DiffEntry{ResourceType: KindPipeline, Path: indexPath(pathPipelines, i), Slug: spec.Slug}
		d.pipelineReferences(entry.Path, &d.desired.Pipelines[i], desired, current)

		var currentSpec *PipelineSpec
		var stored map[string]*PipelineStepSpec
		if pipeline := current[spec.Slug]; pipeline != nil {
			currentSpec = new(normalPipeline(*pipeline))
			stored = indexBySlug(currentSpec.Steps, stepRef)
		}
		for at := range spec.Steps {
			step := &spec.Steps[at]
			storedStep := cmp.Or(stored[step.StepRef], &PipelineStepSpec{})
			for _, field := range keepStepSecrets(step, storedStep) {
				entry.NeedsValue = append(entry.NeedsValue, stepPath(step.StepRef, field))
			}
		}
		compare(d, entry, &spec, currentSpec, redactPipeline)
		d.nameStepFields(&spec, stored)
	}
}

func (d *differ) pipelineReferences(path string, p *PipelineSpec, desired, current map[string]*PipelineSpec) {
	environments := indexBySlug(d.desired.Environments, environmentSlug)
	storedEnvironments := indexBySlug(d.current.Environments, environmentSlug)
	reference(d, path+"."+fieldEnvironmentSlug, p.EnvironmentSlug, environments, storedEnvironments)
	if d.jobsBySlug == nil {
		d.jobsBySlug = indexBySlug(d.desired.Jobs, jobSlug)
		d.storedJobsBySlug = indexBySlug(d.current.Jobs, jobSlug)
	}
	for at := range p.Steps {
		step, stepAt := &p.Steps[at], indexPath(path+".steps", at)
		reference(d, stepAt+".job_slug", step.JobSlug, d.jobsBySlug, d.storedJobsBySlug)
		reference(d, stepAt+".compensation_job_slug", step.CompensationJobSlug, d.jobsBySlug, d.storedJobsBySlug)
		reference(d, stepAt+"."+fieldSubPipelineSlug, step.SubPipelineSlug, desired, current)
	}
}

func stepRef(s *PipelineStepSpec) string { return s.StepRef }

func stepPath(ref, field string) string { return joinPath(joinPath("steps", ref), field) }

// nameStepFields replaces steps in the fields of the last entry with the steps and the fields of them that
// differ.
func (d *differ) nameStepFields(desired *PipelineSpec, stored map[string]*PipelineStepSpec) {
	if d.err != nil || len(d.entries) == 0 {
		return
	}
	entry := &d.entries[len(d.entries)-1]
	at := slices.Index(entry.Fields, "steps")
	if at < 0 {
		return
	}
	fields := slices.Delete(entry.Fields, at, at+1)
	wanted := make(map[string]bool, len(desired.Steps))
	for i := range desired.Steps {
		step := &desired.Steps[i]
		wanted[step.StepRef] = true
		have := stored[step.StepRef]
		if have == nil {
			fields = append(fields, joinPath("steps", step.StepRef))
			continue
		}
		changed, err := changedFields(step, have)
		if err != nil {
			d.fail(err)
			return
		}
		for _, field := range changed {
			fields = append(fields, stepPath(step.StepRef, field))
		}
	}
	for ref := range stored {
		if !wanted[ref] {
			fields = append(fields, joinPath("steps", ref))
		}
	}
	slices.Sort(fields)
	entry.Fields = slices.Compact(fields)
}

// subPipelinesFirst returns the indexes of the pipelines with each sub-pipeline before the pipelines that
// start it, and otherwise in the order of the bundle.
func subPipelinesFirst(pipelines []PipelineSpec) []int {
	order, _ := orderPipelines(pipelines)
	if len(order) == len(pipelines) {
		return order
	}
	// Check refuses a circle. A bundle nobody checked still gets each pipeline once.
	placed := make([]bool, len(pipelines))
	for _, i := range order {
		placed[i] = true
	}
	for i := range pipelines {
		if !placed[i] {
			order = append(order, i)
		}
	}
	return order
}

func orderPipelines(pipelines []PipelineSpec) (order, circle []int) {
	index := make(map[string]int, len(pipelines))
	for i := range pipelines {
		index[pipelines[i].Slug] = i
	}
	return domain.OrderByDependency(len(pipelines), func(i int) []int {
		var subs []int
		for at := range pipelines[i].Steps {
			if sub, ok := index[pipelines[i].Steps[at].SubPipelineSlug]; ok {
				subs = append(subs, sub)
			}
		}
		return subs
	})
}

// normalPipeline sorts the steps and what each waits for: the dependencies order the steps, not
// their place in the file.
func normalPipeline(p PipelineSpec) PipelineSpec {
	fillPipeline(&p)
	p.Steps = slices.Clone(p.Steps)
	for i := range p.Steps {
		step := &p.Steps[i]
		fillStep(step)
		step.DependsOn = sortedSet(step.DependsOn)
		step.ApprovalApprovers = sortedSet(step.ApprovalApprovers)
		for _, value := range []*JSONValue{&step.Condition, &step.Payload, &step.EventFilterExpr, &step.StageNotifications} {
			*value = value.canonical()
		}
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

// subscriptions matches by URL. The rest is content, because a project has at most one active
// subscription for each URL, and Snapshot keeps one.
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
	s.Active = new(s.IsActive())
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
