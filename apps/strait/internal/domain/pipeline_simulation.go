package domain

import (
	"encoding/json"
	"time"
)

// PipelineSimulationRetention is how long a saved simulation is kept.
const PipelineSimulationRetention = 30 * 24 * time.Hour

// PipelineSimulation is a saved simulation of a pipeline. The payload it was given is
// not part of it.
type PipelineSimulation struct {
	ID               string            `json:"id"`
	PipelineID       string            `json:"pipeline_id"`
	PipelineVersion  int               `json:"pipeline_version"`
	ProjectID        string            `json:"project_id"`
	CreatedBy        string            `json:"created_by"`
	Mode             string            `json:"mode"`
	FailureInjection map[string]string `json:"failure_injection,omitempty"`
	Result           json.RawMessage   `json:"result"`
	CreatedAt        time.Time         `json:"created_at"`
	ExpiresAt        time.Time         `json:"expires_at"`
	// ShareExpiresAt is when its share stops working, and nil when it is not shared.
	ShareExpiresAt *time.Time `json:"share_expires_at,omitempty"`
}
