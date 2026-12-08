package main

import (
	"context"
	"fmt"
	"time"
)

// allAreas is the rows of the capacity report, in report order.
func allAreas() []area {
	areas := []area{
		httpRunsArea(),
		tenantsArea(),
		workflowArea("03-chain-50", "Workflow chain of 50 steps", "chains/s", kindRate,
			[]float64{1, 2, 4, 8}, chainShape(50), 0),
		workflowArea("04-fanout-1000", "Workflow fan-out 1,000 wide", "fan-outs started together", kindBurst,
			[]float64{1, 2, 3, 4}, fanShape(998), 1002),
		workflowArea("05-dag-diamond", "Workflow DAG: a diamond", "runs/s", kindRate,
			[]float64{25, 50, 100, 200}, diamondShape, 0),
		workflowArea("05-dag-5level", "Workflow DAG: 5 levels with fan-in", "runs/s", kindRate,
			[]float64{10, 20, 40, 80}, fiveLevelShape, 0),
		schedulesArea(),
	}
	areas = append(areas, moreAreas()...)
	return areas
}

// httpRunsArea is area 1: plain HTTP jobs triggered at a rising rate.
func httpRunsArea() area {
	return area{
		Name: "01-http-runs", Title: "HTTP job runs, trigger to start to complete", Unit: "triggers/s", Kind: kindRate,
		Steps: []float64{100, 200, 300, 500, 800, 1200}, Tuned: true, Warmup: true,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			project, err := c.e.newProject(ctx)
			if err != nil {
				return nil, err
			}
			jobID, err := c.e.client.createJob(ctx, jobSpec{Project: project, Name: "cap-http", EndpointURL: c.e.endpoint.url(0, "fast")})
			if err != nil {
				return nil, err
			}
			c.e.client.spreadAddresses(false)
			return c.jobLoad([]target{{Project: project, JobID: jobID}}), nil
		},
	}
}

// tenantsArea is area 12: ten projects, each with one job limited to five runs
// at once and an endpoint that answers after 20 ms.
func tenantsArea() area {
	return area{
		Name: "12-tenants", Title: "Multi-tenant: 10 projects with run limits", Unit: "triggers/s", Kind: kindRate,
		Steps: []float64{100, 200, 300, 500, 800}, Tuned: true, Warmup: true,
		Setup: func(ctx context.Context, c *cell) (stepFunc, error) {
			targets := make([]target, 0, 10)
			for i := range 10 {
				project, err := c.e.newProject(ctx)
				if err != nil {
					return nil, err
				}
				jobID, err := c.e.client.createJob(ctx, jobSpec{
					Project: project, Name: fmt.Sprintf("cap-tenant-%02d", i),
					EndpointURL: c.e.endpoint.url(20*time.Millisecond, "tenant"), MaxConcurrency: 5,
				})
				if err != nil {
					return nil, err
				}
				targets = append(targets, target{Project: project, JobID: jobID})
			}
			c.e.client.spreadAddresses(false)
			return c.jobLoad(targets), nil
		},
	}
}
