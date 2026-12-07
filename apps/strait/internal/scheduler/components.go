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

func (s *Scheduler) components() []schedulerComponent {
	var components []schedulerComponent
	components = append(components,
		component("cron_leader", s.cron.Run),
		component("poller", s.poller.Run),
		component("reaper", s.reaper.Run),
		component("index_maintainer", s.indexMaintainer.Run),
		component("debounce_poller", s.debouncePoller.Run),
		component("batch_flusher", s.batchFlusher.Run),
		component("stats_aggregator", s.statsAggregator.Run),
	)

	if s.timers != nil {
		components = append(components, component("timers", s.timers.Run))
	}
	if s.sloEvaluator != nil {
		components = append(components, schedulerComponent{
			name: "slo_evaluator",
			run:  s.runSLOEvaluator,
		})
	}
	if s.canaryEvaluator != nil {
		components = append(components, schedulerComponent{
			name: "canary_evaluator",
			run:  s.runCanaryEvaluator,
		})
	}
	if s.anomalyMonitor != nil {
		components = append(components, schedulerComponent{
			name: "anomaly_monitor",
			run:  s.anomalyMonitor.Run,
		})
	}
	if s.priorityPromoter != nil {
		components = append(components, schedulerComponent{
			name: "priority_promoter",
			run:  s.priorityPromoter.Run,
		})
	}
	if s.readyRunReconciler != nil {
		components = append(components, schedulerComponent{
			name: "ready_run_reconciler",
			run:  s.readyRunReconciler.Run,
		})
	}
	if s.chainRelay != nil {
		components = append(components, schedulerComponent{
			name: "chain_relay",
			run:  s.chainRelay.Run,
		})
	}
	if s.partitionEnsurer != nil {
		components = append(components, schedulerComponent{
			name: "partition_ensurer",
			run:  s.partitionEnsurer.Run,
		})
	}
	if s.partitionReclaimer != nil {
		components = append(components, schedulerComponent{
			name: "partition_reclaimer",
			run:  s.partitionReclaimer.Run,
		})
	}
	if s.dlqAgeOut != nil {
		components = append(components, schedulerComponent{
			name: "dlq_age_out",
			run:  s.dlqAgeOut.Run,
		})
	}
	if s.dependencyRelease != nil {
		components = append(components, schedulerComponent{
			name: "dependency_release",
			run:  s.dependencyRelease.Run,
		})
	}
	if s.outboxFlusher != nil {
		components = append(components, schedulerComponent{
			name: "outbox_flusher",
			run:  s.outboxFlusher.Run,
		})
	}
	if s.outboxArchiver != nil {
		components = append(components, schedulerComponent{
			name: "outbox_archiver",
			run:  s.outboxArchiver.Run,
		})
	}
	if s.planDriftMonitor != nil {
		components = append(components, schedulerComponent{
			name: "plan_drift_monitor",
			run:  s.planDriftMonitor.Run,
		})
	}
	if s.backpressureSampler != nil {
		components = append(components, schedulerComponent{
			name: "backpressure_sampler",
			run:  s.backpressureSampler.Run,
		})
	}
	if s.retention != nil {
		components = append(components, s.retention.components()...)
	}
	return components
}

func (s *Scheduler) runSLOEvaluator(ctx context.Context) {
	s.sloEvaluator.Run(ctx, defaultSLOEvaluatorInterval())
}

func defaultSLOEvaluatorInterval() time.Duration {
	return 5 * time.Minute
}
