package domain

// BundleAppliedTopic is the outbox topic of a bundle that changed a project. The Record has an entry for each
// resource it changed.
const BundleAppliedTopic = "bundle.applied"

// AggregateProjectConfig is the configuration of one project. A producer of its events holds the project's
// configuration lock to the end of its transaction.
const AggregateProjectConfig = "project_config"

// BundleApplied is the payload of a bundle.applied event. The aggregate id is the project id.
type BundleApplied struct {
	Created   int    `json:"created"`
	Updated   int    `json:"updated"`
	Skipped   int    `json:"skipped"`
	ActorType string `json:"actor_type,omitempty"`
	ActorID   string `json:"actor_id,omitempty"`
}
