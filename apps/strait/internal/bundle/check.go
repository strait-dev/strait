package bundle

import (
	"encoding/json"
	"errors"
	"time"

	"strait/internal/domain"
)

// Check returns what is wrong with a bundle that can be seen without the project it goes to, or nil.
// The error is an *InvalidError. It covers slugs, schedules, payload schemas, two resources with one
// name and a circle of parent environments. Limits, permissions and the addresses of endpoints are
// checked by the API, as for a single resource; references to the project are checked by Diff.
func Check(b *Bundle) error {
	var problems problemList
	checkEnvironments(&problems, b.Resources.Environments)
	checkJobs(&problems, b.Resources.Jobs)
	checkPipelines(&problems, b.Resources.Pipelines)

	urls := make(seenNames)
	for i := range b.Resources.WebhookSubscriptions {
		path := indexPath(pathSubscriptions, i)
		if b.Resources.WebhookSubscriptions[i].URL == "" {
			problems.add(path+".url", 0, "is required")
			continue
		}
		urls.add(&problems, path+".url", b.Resources.WebhookSubscriptions[i].URL)
	}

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
	return problems.err()
}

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

func checkJobs(problems *problemList, jobs []JobSpec) {
	slugs := make(seenNames, len(jobs))
	for i := range jobs {
		job, path := &jobs[i], indexPath(pathJobs, i)
		slugs.addSlug(problems, path+".slug", job.Slug, domain.MaxJobSlugLength)
		if job.Cron != "" {
			if err := domain.CheckJobCron(job.Cron); err != nil {
				problems.add(path+".cron", 0, err.Error())
			}
		}
		if err := domain.CheckTimezone(job.Timezone); err != nil {
			problems.add(path+".timezone", 0, err.Error())
		}
		if err := domain.CheckPayloadSchema(json.RawMessage(job.PayloadSchema)); err != nil {
			problems.add(path+".payload_schema", 0, err.Error())
		}
	}
}

func checkPipelines(problems *problemList, pipelines []PipelineSpec) {
	slugs := make(seenNames, len(pipelines))
	for i := range pipelines {
		pipeline, path := &pipelines[i], indexPath(pathPipelines, i)
		slugs.addSlug(problems, path+".slug", pipeline.Slug, domain.MaxSlugLength)
		if pipeline.Cron == "" {
			continue
		}
		err := domain.CheckCron(pipeline.Cron, pipeline.CronTimezone)
		if err == nil {
			err = domain.CheckScheduleInterval(pipeline.Cron, domain.DefaultMinScheduleIntervalSecs*time.Second)
		}
		switch {
		case errors.Is(err, domain.ErrCronTimezone):
			problems.add(path+".cron_timezone", 0, err.Error())
		case err != nil:
			problems.add(path+".cron", 0, err.Error())
		}
	}
}
