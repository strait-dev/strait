package bundle

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/samber/lo"

	"strait/internal/domain"
)

// Check returns what is wrong with a bundle that can be seen without the project it goes to, or nil.
// The error is an *InvalidError. It covers slugs, schedules, schemas, retry policies, two resources with one
// name, the graph of the steps of a pipeline, and circles of parent environments and of sub-pipelines. Limits,
// permissions, the addresses of endpoints and the other fields of a step are checked by the API, as for a
// single resource; references to the project are checked by Diff.
func Check(b *Bundle) error {
	var problems problemList
	checkEnvironments(&problems, b.Resources.Environments)
	checkJobGroups(&problems, b.Resources.JobGroups)
	checkJobs(&problems, b.Resources.Jobs)
	checkPipelines(&problems, b.Resources.Pipelines)

	checkSubscriptions(&problems, b.Resources.WebhookSubscriptions)

	workflows := make(seenNames)
	for i := range b.Resources.Workflows {
		w := &b.Resources.Workflows[i]
		path := indexPath(pathWorkflows, i) + ".slug"
		if w.Slug == "" {
			problems.add(path, 0, "is required")
			continue
		}
		workflows.add(&problems, path, w.EnvironmentSlug+"/"+w.Slug)
	}
	checkSchedules(&problems, b.Resources.Schedules)
	return problems.err()
}

func checkSubscriptions(problems *problemList, subscriptions []WebhookSubscriptionSpec) {
	urls := make(seenNames)
	for i := range subscriptions {
		path := indexPath(pathSubscriptions, i)
		for j, kind := range subscriptions[i].Kinds {
			if !kind.Valid() {
				problems.add(indexPath(path+".kinds", j), 0, "is not a kind of run: use "+runKindNames)
			}
		}
		if subscriptions[i].URL == "" {
			problems.add(path+".url", 0, "is required")
			continue
		}
		urls.add(problems, path+".url", subscriptions[i].URL)
	}
}

// runKindNames lists the kinds of run in an answer.
var runKindNames = strings.Join(lo.Map(domain.RunKinds(), func(kind domain.RunKind, _ int) string { return string(kind) }), ", ")

// seenNames maps each name of one kind to the path that used it first.
type seenNames map[string]string

func (s seenNames) add(problems *problemList, path, name string) {
	if first, seen := s[name]; seen {
		problems.add(path, 0, "is the same as "+first)
		return
	}
	s[name] = path
}

func (s seenNames) addSlug(problems *problemList, path, slug string, maxLength int) {
	if err := domain.CheckSlug(slug, maxLength); err != nil {
		problems.add(path, 0, err.Error())
		return
	}
	s.add(problems, path, slug)
}

func checkEnvironments(problems *problemList, environments []EnvironmentSpec) {
	slugs := make(seenNames, len(environments))
	parents := make(map[string]string, len(environments))
	for i := range environments {
		slugs.addSlug(problems, indexPath(pathEnvironments, i)+".slug", environments[i].Slug, domain.MaxSlugLength)
		parents[environments[i].Slug] = environments[i].ParentSlug
	}
	// Each environment is walked up to a root once; a walk that meets itself is a circle.
	const walking, rooted = 1, 2
	state := make(map[string]int, len(environments))
	for i := range environments {
		var walked []string
		slug := environments[i].Slug
		for slug != "" && state[slug] == 0 {
			state[slug] = walking
			walked = append(walked, slug)
			slug = parents[slug]
		}
		if slug != "" && state[slug] == walking {
			problems.add(indexPath(pathEnvironments, i)+".parent_slug", 0, "makes the environment its own ancestor")
		}
		for _, done := range walked {
			state[done] = rooted
		}
	}
}

func checkJobGroups(problems *problemList, groups []JobGroupSpec) {
	slugs := make(seenNames, len(groups))
	for i := range groups {
		slugs.addSlug(problems, indexPath(pathJobGroups, i)+".slug", groups[i].Slug, domain.MaxSlugLength)
	}
}

func checkJobs(problems *problemList, jobs []JobSpec) {
	slugs := make(seenNames, len(jobs))
	for i := range jobs {
		job, path := &jobs[i], indexPath(pathJobs, i)
		slugs.addSlug(problems, path+".slug", job.Slug, domain.MaxJobSlugLength)
		checkJobFields(problems, path, job)
	}
}

func checkJobFields(problems *problemList, path string, job *JobSpec) {
	refuse := func(field string, err error) {
		if err != nil {
			problems.add(path+"."+field, 0, err.Error())
		}
	}
	if job.ExecutionWindowCron != "" {
		refuse("run_window_cron", domain.CheckJobCron(job.ExecutionWindowCron))
	}
	refuse("timezone", domain.CheckTimezone(job.Timezone))
	refuse("payload_schema", domain.CheckPayloadSchema(json.RawMessage(job.PayloadSchema)))
	refuse("result_schema", domain.CheckPayloadSchema(json.RawMessage(job.ResultSchema)))
	if job.RetryPolicy != nil {
		refuse("retry_policy", job.RetryPolicy.Policy().Validate())
	}
}

func checkPipelines(problems *problemList, pipelines []PipelineSpec) {
	slugs := make(seenNames, len(pipelines))
	for i := range pipelines {
		pipeline, path := &pipelines[i], indexPath(pathPipelines, i)
		slugs.addSlug(problems, path+".slug", pipeline.Slug, domain.MaxSlugLength)
		checkSteps(problems, path+".steps", pipeline.Steps)
	}
	checkSubPipelines(problems, pipelines)
}

func checkSteps(problems *problemList, path string, steps []PipelineStepSpec) {
	graph := make([]domain.PipelineStep, len(steps))
	for i := range steps {
		graph[i] = domain.PipelineStep{StepRef: steps[i].StepRef, DependsOn: steps[i].DependsOn}
	}
	refused, ok := errors.AsType[*domain.StepGraphError](domain.CheckStepGraph(graph))
	if !ok {
		return
	}
	message := refused.Reason
	if refused.Circle != nil {
		message = circleMessage(message, len(refused.Circle), func(at int) string { return indexPath(path, refused.Circle[at]) })
	}
	problems.add(indexPath(path, refused.Step)+"."+refused.Field, 0, message)
}

// checkSubPipelines refuses pipelines that start each other, and one that starts itself.
func checkSubPipelines(problems *problemList, pipelines []PipelineSpec) {
	_, circle := orderPipelines(pipelines)
	if circle == nil {
		return
	}
	// edge is the step through which a pipeline of the circle starts the next one.
	edge := func(at int) string {
		next := pipelines[circle[(at+1)%len(circle)]].Slug
		steps := pipelines[circle[at]].Steps
		step := slices.IndexFunc(steps, func(s PipelineStepSpec) bool { return s.SubPipelineSlug == next })
		return indexPath(indexPath(pathPipelines, circle[at])+".steps", step)
	}
	problems.add(edge(0)+"."+fieldSubPipelineSlug, 0, circleMessage("makes a circle of pipelines", len(circle), edge))
}

// maxCirclePlaces keeps the problem of a long circle short.
const maxCirclePlaces = 10

// circleMessage names the places of a circle, and never a value of the bundle.
func circleMessage(reason string, size int, place func(at int) string) string {
	places := make([]string, 0, maxCirclePlaces+1)
	for at := range min(size, maxCirclePlaces) {
		places = append(places, place(at))
	}
	if size > maxCirclePlaces {
		places = append(places, "...")
	}
	return reason + ": " + strings.Join(places, ", ")
}
