package rest

import (
	"errors"

	"strait/internal/domain"
)

var (
	// errNotAnID is text that names nothing of any kind.
	errNotAnID = errors.New("not an id")
	// errOtherKind is the id of another kind of thing. It is answered as an id that names nothing, so a caller learns
	// no more from it.
	errOtherKind = errors.New("the id of another kind of thing")
)

// uuidOf reads an id that a caller wrote for a thing of one kind, and returns the UUID the database holds. A bare UUID is
// not an id: it does not say what it names.
func uuidOf(prefix domain.IDPrefix, text string) (string, error) {
	kind, id, err := domain.DecodeID(text)
	switch {
	case err == nil && kind == prefix:
		return id.String(), nil
	case err == nil:
		return "", errOtherKind
	}
	return "", errNotAnID
}

// textOrNil is an id that may be absent, for a field that says null then.
func textOrNil(id string) *string {
	if id == "" {
		return nil
	}
	return &id
}

// pathID is what the id in a path parameter names.
type pathID struct {
	prefix domain.IDPrefix
	// also is a second kind that the parameter takes, or empty.
	also domain.IDPrefix
	// bare also takes the UUID alone.
	bare bool
	// missing is the message of the 404 that the routes of the parameter give for an id that names nothing.
	missing string
}

// pathIDs has every path parameter that holds an id of Strait. The ones that hold text are in textPathParams.
var pathIDs = map[string]pathID{
	fieldAPIKeyID:             {prefix: domain.IDPrefixAPIKey, missing: "api key not found"},
	"approval_id":             {prefix: domain.IDPrefixApproval, missing: "approval not found"},
	"approval_route_id":       {prefix: domain.IDPrefixApprovalRoute, missing: "approval route not found"},
	"audit_dead_letter_id":    {prefix: domain.IDPrefixAuditDeadLetter, missing: "deadletter entry not found"},
	"audit_event_id":          {prefix: domain.IDPrefixRecordEntry, missing: "audit event not found"},
	"bulk_trigger_id":         {prefix: domain.IDPrefixBatchOperation, missing: "batch operation not found"},
	"cost_budget_id":          {prefix: domain.IDPrefixCostBudget, missing: "cost budget not found"},
	"deployment_id":           {prefix: domain.IDPrefixDeployment, missing: "deployment version not found"},
	"environment_id":          {prefix: domain.IDPrefixEnvironment, missing: messageEnvironmentNotFound},
	"event_id":                {prefix: domain.IDPrefixInboundEvent, missing: "event not found"},
	"event_source_id":         {prefix: domain.IDPrefixEventSource, missing: "event source not found"},
	fieldEventTriggerID:       {prefix: domain.IDPrefixEventTrigger, missing: "event trigger not found"},
	"job_dependency_id":       {prefix: domain.IDPrefixJobDependency, missing: "job dependency not found"},
	"job_group_id":            {prefix: domain.IDPrefixJobGroup, missing: "job group not found"},
	pathParamJobID:            {prefix: domain.IDPrefixJob, missing: messageJobNotFound},
	"job_version_id":          {prefix: domain.IDPrefixJobVersion, missing: "job version not found"},
	"log_drain_id":            {prefix: domain.IDPrefixLogDrain, missing: "log drain not found"},
	"notification_channel_id": {prefix: domain.IDPrefixNotificationChannel, missing: "notification channel not found"},
	"oidc_mapping_id":         {prefix: domain.IDPrefixOIDCClaimMapping, missing: "claim mapping not found"},
	"pipeline_dead_letter_id": {prefix: domain.IDPrefixPipelineDeadLetter, missing: "pipeline dead letter not found"},
	pathParamPipelineID:       {prefix: domain.IDPrefixPipeline, missing: "pipeline not found"},
	"pipeline_version_id":     {prefix: domain.IDPrefixPipelineVersion, missing: "pipeline version not found"},
	"pipeline_simulation_id":  {prefix: domain.IDPrefixPipelineSimulation, missing: "simulation not found"},
	pathParamProjectID:        {prefix: domain.IDPrefixProject, missing: messageProjectNotFound},
	"resource_policy_id":      {prefix: domain.IDPrefixResourceGrant, missing: "resource policy not found"},
	fieldRoleID:               {prefix: domain.IDPrefixRole, missing: messageRoleNotFound},
	pathParamRunID:            {prefix: domain.IDPrefixRun, missing: messageRunNotFound},
	"schedule_id":             {prefix: domain.IDPrefixSchedule, missing: "schedule not found"},
	"secret_id":               {prefix: domain.IDPrefixSecret, missing: "secret not found"},
	"support_grant_id":        {prefix: domain.IDPrefixSupportGrant, missing: "support grant not found"},
	"tag_policy_id":           {prefix: domain.IDPrefixTagPolicy, missing: "tag policy not found"},
	"url_review_id":           {prefix: domain.IDPrefixWebhookURLReview, missing: "no delivery waits for this URL"},
	// A run knows a value by its key, which ends in the UUID.
	"value_id":                {prefix: domain.IDPrefixRunValue, bare: true, missing: "value not found"},
	"wait_id":                 {prefix: domain.IDPrefixRunWait, also: domain.IDPrefixWorkflowWait, missing: "wait not found"},
	"webhook_delivery_id":     {prefix: domain.IDPrefixWebhookDelivery, missing: "delivery not found"},
	"webhook_subscription_id": {prefix: domain.IDPrefixWebhookSubscription, missing: "webhook subscription not found"},
	"workflow_id":             {prefix: domain.IDPrefixWorkflow, missing: "workflow not found"},
	"workflow_version_id":     {prefix: domain.IDPrefixWorkflowVersion, missing: "workflow version not found"},
}

// uuidOfPathID is uuidOf for the value of a path parameter. A parameter that is not in pathIDs takes no id.
func uuidOfPathID(name, value string) (string, error) {
	id, ok := pathIDs[name]
	if !ok {
		return "", errNotAnID
	}
	found, err := uuidOf(id.prefix, value)
	if errors.Is(err, errNotAnID) && id.bare {
		if bare, ok := canonicalUUID(value); ok {
			return bare, nil
		}
	}
	if errors.Is(err, errOtherKind) && id.also != "" {
		return uuidOf(id.also, value)
	}
	return found, err
}
