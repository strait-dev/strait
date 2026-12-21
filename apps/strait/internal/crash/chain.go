//go:build crash

package crash

import (
	"context"
	"fmt"
	"net/http"
)

// ChainStepRef is the ref of step i of a chain.
func ChainStepRef(i int) string { return fmt.Sprintf("s%03d", i) }

// CreateChain creates one job and a pipeline of steps job steps, each depending on the one before
// it, and returns the pipeline id. Run alone, its calls reach the endpoint in step order.
func (s *Stack) CreateChain(ctx context.Context, name string, steps int) (string, error) {
	if err := s.ensureProject(ctx); err != nil {
		return "", err
	}
	jobID, err := s.CreateJob(ctx, JobSpec{Name: name + "-step"})
	if err != nil {
		return "", err
	}
	definition := make([]map[string]any, steps)
	for i := range steps {
		step := map[string]any{bodyStepRef: ChainStepRef(i), bodyJobID: jobID}
		if i > 0 {
			step[bodyDependsOn] = []string{ChainStepRef(i - 1)}
		}
		definition[i] = step
	}
	body := map[string]any{bodyProjectID: s.ProjectID(), bodyName: name, bodySlug: name, bodySteps: definition}
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v2/pipelines/", "", body, &out)
	if err != nil {
		return "", fmt.Errorf("create chain %s: %w", name, err)
	}
	if status != http.StatusCreated || out.ID == "" {
		return "", fmt.Errorf("create chain %s: status %d", name, status)
	}
	return out.ID, nil
}
