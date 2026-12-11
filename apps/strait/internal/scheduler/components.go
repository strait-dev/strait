package scheduler

import (
	"context"
	"time"
)

type schedulerComponent struct {
	name string
	run  func(context.Context)
}

func component(name string, run func(context.Context)) schedulerComponent {
	return schedulerComponent{name: name, run: run}
}

func (c schedulerComponent) valid() bool {
	return c.name != "" && c.run != nil
}

func (s *Scheduler) trackComponents(ctx context.Context, components []schedulerComponent) {
	for _, component := range components {
		if !component.valid() {
			continue
		}
		s.tracker.track(ctx, &s.wg, component.name, component.run)
	}
}

//nolint:cyclop,gocognit,gocyclo,maintidx // one entry per optional component in a flat list
func (s *Scheduler) components() []schedulerComponent {
	reaper := s.reaper.Jobs()
	components := []schedulerComponent{
		component("cron_leader", s.cron.Run),
		jobComponent(s.poller.Job()),
		jobComponent(reaper[0]),
		jobComponent(s.indexMaintainer.Job()),
		jobComponent(s.debouncePoller.Job()),
		jobComponent(s.batchFlusher.Job()),
		jobComponent(s.statsAggregator.Job()),
	}
	if s.timers != nil {
		components = append(components, component("timers", s.timers.Run))
	}
	if s.sloEvaluator != nil {
		components = append(components, component("slo_evaluator", s.runSLOEvaluator))
	}
	for _, job := range append(reaper[1:], s.jobs...) {
		if job.Pass != nil {
			components = append(components, jobComponent(job))
		}
	}
	return components
}

func jobComponent(job Job) schedulerComponent {
	return component(job.Name, job.Run)
}

func (s *Scheduler) runSLOEvaluator(ctx context.Context) {
	s.sloEvaluator.Run(ctx, defaultSLOEvaluatorInterval())
}

func defaultSLOEvaluatorInterval() time.Duration {
	return 5 * time.Minute
}
