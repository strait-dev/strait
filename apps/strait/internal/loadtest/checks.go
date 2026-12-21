//go:build loadtest

package loadtest

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"strait/internal/publicid"
)

// TenantProject is the project of one simulated tenant and the job its load triggers.
type TenantProject struct {
	ProjectID string
	JobID     string
}

// CreateTenantProjects creates a project and a fast echo job for every tenant, and returns the
// tenants with their ID set to the project's public id. A tenant is a project: the API refuses
// work in a project it does not know.
func (h *Harness) CreateTenantProjects(ctx context.Context, tenants []TenantProfile) ([]TenantProfile, map[string]TenantProject, error) {
	out := make([]TenantProfile, len(tenants))
	projects := make(map[string]TenantProject, len(tenants))
	signingSecret := h.Config.EndpointSigningSecret
	if h.Config.UnsignedDispatch {
		signingSecret = ""
	}
	for i, tenant := range tenants {
		projectID, err := h.CreateProject(ctx, "tenant")
		if err != nil {
			return nil, nil, err
		}
		jobID, err := h.CreateJob(ctx, projectID, JobConfig{
			ProjectID: projectID, Name: "Tenant Fast Echo", Slug: "loadtest-fast-echo",
			EndpointURL: "http://" + h.TestServer.Addr() + "/fast-echo", EndpointSigningSecret: signingSecret,
			ExecutionMode: "http", MaxAttempts: 1, TimeoutSecs: 30,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("creating the job of tenant %d: %w", i, err)
		}
		tenant.ID = projectID
		out[i] = tenant
		projects[projectID] = TenantProject{ProjectID: projectID, JobID: jobID}
	}
	return out, projects, nil
}

// TenantStarts is what the database says of the runs of one tenant created since a time.
type TenantStarts struct {
	// Created counts the runs, and NotStarted the ones that have no start yet.
	Created, NotStarted int
	// Latencies is the trigger to start of each started run: its start minus its creation, on
	// the clock of the database.
	Latencies []time.Duration
}

// StartLatencies reads the runs each project created since since, keyed by the id the caller
// gave for the project.
func (h *Harness) StartLatencies(ctx context.Context, projectIDs []string, since time.Time) (map[string]*TenantStarts, error) {
	if h.Pool == nil {
		return nil, errors.New("start latencies need a database pool")
	}
	asGiven := make(map[string]string, len(projectIDs))
	ids := make([]string, len(projectIDs))
	out := make(map[string]*TenantStarts, len(projectIDs))
	for i, id := range projectIDs {
		ids[i] = publicid.UUID(id)
		asGiven[ids[i]] = id
		out[id] = &TenantStarts{}
	}
	rows, err := h.Pool.Query(ctx, `
		SELECT project_id::text, EXTRACT(EPOCH FROM (started_at - created_at)) * 1000
		FROM runs WHERE project_id = ANY($1::uuid[]) AND created_at >= $2`, ids, since)
	if err != nil {
		return nil, fmt.Errorf("query start latencies: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			project string
			startMs *float64
		)
		if err := rows.Scan(&project, &startMs); err != nil {
			return nil, fmt.Errorf("scan start latency: %w", err)
		}
		t := out[asGiven[project]]
		if t == nil {
			continue
		}
		t.Created++
		if startMs == nil {
			t.NotStarted++
			continue
		}
		t.Latencies = append(t.Latencies, time.Duration(*startMs*float64(time.Millisecond)))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read start latencies: %w", err)
	}
	return out, nil
}

// FairnessReport is the LOAD-004 verdict over the tenants of one simulation.
type FairnessReport struct {
	Tenants int `json:"tenants"`
	// Starved names the tenants that had no run started: none accepted, or none of the accepted ones started.
	Starved []string `json:"starved,omitempty"`
	// NotStarted counts the accepted runs that never started, over every tenant.
	NotStarted int `json:"not_started"`
	// MedianP99 is the median of the tenants' trigger to start p99, SlowestP99 the largest, and
	// Slowest the tenant that had it.
	MedianP99  time.Duration `json:"median_p99_ns"`
	SlowestP99 time.Duration `json:"slowest_p99_ns"`
	Slowest    string        `json:"slowest"`
	// Bound is what SlowestP99 may be: Ratio times the larger of MedianP99 and Floor.
	Bound time.Duration `json:"bound_ns"`
	Ratio float64       `json:"ratio"`
	Floor time.Duration `json:"floor_ns"`
}

// Fair reports whether no tenant starved and the slowest tenant stayed within the bound.
func (r FairnessReport) Fair() bool {
	return len(r.Starved) == 0 && r.NotStarted == 0 && r.SlowestP99 <= r.Bound
}

// EvaluateFairness judges per-tenant fairness: every tenant gets its runs started, and the
// trigger to start p99 of the slowest tenant is at most ratio times the median tenant's. floor is
// the least median the ratio is taken of, because on a quiet system a few milliseconds of noise
// would otherwise decide.
func EvaluateFairness(starts map[string]*TenantStarts, ratio float64, floor time.Duration) FairnessReport {
	report := FairnessReport{Tenants: len(starts), Ratio: ratio, Floor: floor}
	p99s := make([]time.Duration, 0, len(starts))
	for _, tenant := range slices.Sorted(maps.Keys(starts)) {
		s := starts[tenant]
		report.NotStarted += s.NotStarted
		if len(s.Latencies) == 0 {
			report.Starved = append(report.Starved, tenant)
			continue
		}
		p99 := percentileDuration(s.Latencies, 99)
		p99s = append(p99s, p99)
		if p99 > report.SlowestP99 {
			report.SlowestP99, report.Slowest = p99, tenant
		}
	}
	if len(p99s) > 0 {
		report.MedianP99 = percentileDuration(p99s, 50)
	}
	report.Bound = time.Duration(ratio * float64(max(report.MedianP99, floor)))
	return report
}

// ServerMetric reads one value of a gauge or counter from the Strait metrics endpoint, summed
// over its labels. ok is false when the server does not export it.
func (h *Harness) ServerMetric(ctx context.Context, name string) (value float64, ok bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.Config.StraitURL+"/metrics", http.NoBody)
	if err != nil {
		return 0, false, fmt.Errorf("creating metrics request: %w", err)
	}
	req.Header.Set("X-Internal-Secret", h.Config.InternalSecret)
	resp, err := h.httpClient.Do(req)
	if err != nil {
		return 0, false, fmt.Errorf("fetching metrics: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return 0, false, fmt.Errorf("metrics returned status %d", resp.StatusCode)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, name+" ") && !strings.HasPrefix(line, name+"{") {
			continue
		}
		fields := strings.Fields(line[max(strings.LastIndex(line, "}"), len(name)):])
		if len(fields) == 0 {
			continue
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return 0, false, fmt.Errorf("parse metric value %q: %w", fields[0], err)
		}
		value += v
		ok = true
	}
	if err := scanner.Err(); err != nil {
		return 0, false, fmt.Errorf("read metrics: %w", err)
	}
	return value, ok, nil
}

// IsFinalRunStatus reports whether a run in status has ended.
func IsFinalRunStatus(status string) bool { return chaosRunStatuses[status] }
