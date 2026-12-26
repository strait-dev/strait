package rest

import (
	"encoding/json"
	"errors"
	"iter"
	"net/http"
	"reflect"
	"strings"
	"sync"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid"
	"strait/internal/store"
)

// Inside the server an id is a UUID, and outside it has the prefix of its kind. publicAnswer and readIDs are where the
// two meet: one for what is sent, one for a body that was read. Both go by the name of the JSON field and the type
// around it, so a value that is the customer's own JSON is never changed.

// idRule is how the text of one field is written for the customer and read from them. owner is the struct around the
// field.
type idRule struct {
	write func(owner reflect.Value, text string) string
	read  func(owner reflect.Value, text string) (string, error)
}

// idOf is the rule of a field that always names one kind of thing.
func idOf(prefix domain.IDPrefix) *idRule {
	return idBy(func(reflect.Value) domain.IDPrefix { return prefix })
}

// idBy is the rule of a field whose kind of thing another field says. No prefix is a text that is left as it is.
func idBy(kind func(owner reflect.Value) domain.IDPrefix) *idRule {
	return &idRule{
		write: func(owner reflect.Value, text string) string {
			if prefix := kind(owner); prefix != "" {
				return publicid.Encode(prefix, text)
			}
			return text
		},
		read: func(owner reflect.Value, text string) (string, error) {
			prefix := kind(owner)
			if prefix == "" || text == "" {
				return text, nil
			}
			id, err := uuidOf(prefix, text)
			if errors.Is(err, errOtherKind) {
				return "", &typedAPIError{status: http.StatusNotFound, apiError: APIError{Message: missingMessage(prefix)}}
			}
			return id, err
		},
	}
}

// idByField is idBy for a field beside it whose text picks the kind.
func idByField(field string, kinds map[string]domain.IDPrefix) *idRule {
	return idBy(func(owner reflect.Value) domain.IDPrefix { return kinds[owner.FieldByName(field).String()] })
}

// anyID reads an id of every kind, for a filter that does not say which kind it is about. Other text is left.
var anyID = &idRule{
	write: func(_ reflect.Value, text string) string { return text },
	read: func(_ reflect.Value, text string) (string, error) {
		return canonicalID(publicid.UUID(text)), nil
	},
}

// actorIDs is the rule of who did something: "apikey:" and "run:" are followed by an id of Strait, and a person or the
// subject of a token is named by the text of the sign-in service.
var actorIDs = &idRule{
	write: func(_ reflect.Value, text string) string { return publicActor(text) },
	read: func(_ reflect.Value, text string) (string, error) {
		for start := range actorPrefixes {
			if id, ok := strings.CutPrefix(text, start); ok {
				return start + publicid.UUID(id), nil
			}
		}
		return text, nil
	},
}

// approverIDs is the rule of who may answer an approval: a person by the text of the sign-in service, "role:" with the id
// of a role, or "apikey:" with the id of a key.
var approverIDs = &idRule{
	write: func(_ reflect.Value, text string) string { return publicid.Approver(text) },
	read:  func(_ reflect.Value, text string) (string, error) { return publicid.StoredApprover(text), nil },
}

var actorPrefixes = map[string]domain.IDPrefix{"apikey:": domain.IDPrefixAPIKey, "run:": domain.IDPrefixRun}

// publicActor is who did something as the customer is told.
func publicActor(text string) string {
	for start, prefix := range actorPrefixes {
		if id, ok := strings.CutPrefix(text, start); ok {
			return start + publicid.Encode(prefix, id)
		}
	}
	return text
}

// organizationIDs is the rule of an organization. Its id is the one of the sign-in service, so it is text both ways.
var organizationIDs = idBy(func(reflect.Value) domain.IDPrefix { return "" })

// projectIDOf reads the project that a header or the query of a trusted caller names. Other text is left, and names none.
func projectIDOf(text string) string {
	text = strings.TrimSpace(text)
	if id, err := domain.ParseID(domain.IDPrefixProject, text); err == nil {
		return id.String()
	}
	return canonicalID(text)
}

// pageCursors is the rule of next_cursor and cursor, which hold the id of a row of the list.
var pageCursors = &idRule{
	write: func(page reflect.Value, text string) string {
		rows := page.FieldByName("Data")
		if !rows.IsValid() {
			return text
		}
		row := rowOf(rows.Type())
		rule, ok := typeIDs[row][jsonID]
		if !ok {
			return text
		}
		return publicCursor(text, func(id string) string { return rule.write(reflect.Zero(row), id) })
	},
	read: func(_ reflect.Value, text string) (string, error) {
		cursor, err := domain.ParsePageCursor(text)
		if err != nil || cursor.ID == "" {
			return text, nil
		}
		return domain.NewPageCursor(cursor.CreatedAt, publicid.UUID(cursor.ID)).String(), nil
	},
}

// publicCursor is a cursor with the id of its row written by write. Text that is no cursor is left as it is.
func publicCursor(text string, write func(id string) string) string {
	cursor, err := domain.ParsePageCursor(text)
	if err != nil || cursor.ID == "" {
		return text
	}
	return domain.NewPageCursor(cursor.CreatedAt, write(cursor.ID)).String()
}

// rowOf is the struct that a list of t holds.
func rowOf(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Slice || t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

// pipelineVersionRows is the rule of the id of a stored pipeline version, which is the one of its pipeline and a number.
var pipelineVersionRows = &idRule{
	write: func(_ reflect.Value, text string) string {
		pipeline, number, ok := strings.Cut(text, ":")
		if !ok {
			return text
		}
		return publicid.Encode(domain.IDPrefixPipeline, pipeline) + ":" + number
	},
	read: func(_ reflect.Value, text string) (string, error) { return text, nil },
}

// stepKeys is the rule of the key of a step of a workflow run, 32 hex digits as a customer's code sends it.
var stepKeys = &idRule{
	write: func(_ reflect.Value, text string) string { return strings.ReplaceAll(text, "-", "") },
	read:  func(_ reflect.Value, text string) (string, error) { return text, nil },
}

const jsonID = "id"

// runTargetPrefixes is what a run is a run of.
var runTargetPrefixes = map[string]domain.IDPrefix{
	fieldJob: domain.IDPrefixJob, fieldPipeline: domain.IDPrefixPipeline, fieldWorkflow: domain.IDPrefixWorkflow,
}

// resourcePrefixes is the resource types of the Record, the policies and the bundles.
var resourcePrefixes = map[string]domain.IDPrefix{
	fieldAPIKey:            domain.IDPrefixAPIKey,
	resourceApproval:       domain.IDPrefixApproval,
	resourceApprovalRoute:  domain.IDPrefixApprovalRoute,
	"audit_deadletter":     domain.IDPrefixAuditDeadLetter,
	"canary_deployment":    domain.IDPrefixCanary,
	"cost_budget":          domain.IDPrefixCostBudget,
	"deployment_version":   domain.IDPrefixDeployment,
	fieldEnvironment:       domain.IDPrefixEnvironment,
	fieldEvent:             domain.IDPrefixInboundEvent,
	"event_source":         domain.IDPrefixEventSource,
	"event_subscription":   domain.IDPrefixEventTrigger,
	resourceWait:           domain.IDPrefixRunWait,
	fieldJob:               domain.IDPrefixJob,
	"job_dependency":       domain.IDPrefixJobDependency,
	"job_group":            domain.IDPrefixJobGroup,
	"log_drain":            domain.IDPrefixLogDrain,
	"notification_channel": domain.IDPrefixNotificationChannel,
	"oidc_mapping":         domain.IDPrefixOIDCClaimMapping,
	fieldPipeline:          domain.IDPrefixPipeline,
	"pipeline_dead_letter": domain.IDPrefixPipelineDeadLetter,
	resourcePipelineRun:    domain.IDPrefixRun,
	"pipeline_step":        domain.IDPrefixPipelineStepRun,
	simulationResource:     domain.IDPrefixPipelineSimulation,
	resourceProject:        domain.IDPrefixProject,
	"resource_policy":      domain.IDPrefixResourceGrant,
	"role":                 domain.IDPrefixRole,
	resourceRun:            domain.IDPrefixRun,
	"schedule":             domain.IDPrefixSchedule,
	"secret":               domain.IDPrefixSecret,
	"support_grant":        domain.IDPrefixSupportGrant,
	"tag_policy":           domain.IDPrefixTagPolicy,
	"webhook_url":          domain.IDPrefixWebhookURLReview,
	"webhook":              domain.IDPrefixWebhookDelivery,
	"webhook_subscription": domain.IDPrefixWebhookSubscription,
	fieldWorkflow:          domain.IDPrefixWorkflow,
	"workflow_run":         domain.IDPrefixRun,
}

// recordResource is the resource of an entry of the Record. One about a setting of the project names the project.
var recordResource = idBy(func(entry reflect.Value) domain.IDPrefix {
	if resource := entry.FieldByName("ResourceID").String(); resource == entry.FieldByName("ProjectID").String() {
		return domain.IDPrefixProject
	}
	resource := entry.FieldByName("ResourceType").String()
	if resource == resourceWait {
		var wait struct {
			SourceType string `json:"source_type"`
		}
		if json.Unmarshal(entry.FieldByName("Details").Bytes(), &wait) == nil {
			return waitPrefix(wait.SourceType)
		}
	}
	return resourcePrefixes[resource]
})

// waitPrefix is the prefix of the waits of one kind of run: workflow runs keep theirs apart.
func waitPrefix(sourceType string) domain.IDPrefix {
	if sourceType == domain.EventSourceWorkflowRun {
		return domain.IDPrefixWorkflowWait
	}
	return domain.IDPrefixRunWait
}

// deadLetterSubjects is what the timer of a pipeline dead letter was about.
var deadLetterSubjects = map[string]domain.IDPrefix{
	string(store.TimerApprovalExpiry):     domain.IDPrefixApproval,
	string(store.TimerApprovalEscalation): domain.IDPrefixApproval,
	string(store.TimerSleep):              domain.IDPrefixPipelineStepRun,
	string(store.TimerStepAdvance):        domain.IDPrefixPipelineStepRun,
	string(store.TimerEventTimeout):       domain.IDPrefixRunWait,
	string(store.TimerEventDelivery):      domain.IDPrefixRunWait,
	string(store.TimerEventMatch):         domain.IDPrefixRunWait,
	string(store.TimerRunDeadline):        domain.IDPrefixRun,
	string(store.TimerPipelineTimeout):    domain.IDPrefixRun,
	string(store.TimerUndo):               domain.IDPrefixRun,
}

// Fields with ids that go by one name everywhere. A type that means something else by the name has its own line in
// typeIDs.
var fieldIDs = fieldRules(map[domain.IDPrefix][]string{
	domain.IDPrefixAction:              {"action_id"},
	domain.IDPrefixAPIKey:              {fieldAPIKeyID, "new_key_id", "old_key_id", "replaced_by_key_id"},
	domain.IDPrefixApproval:            {"approval_id"},
	domain.IDPrefixApprovalRoute:       {"route_id"},
	domain.IDPrefixAuditDeadLetter:     {"audit_dead_letter_id"},
	domain.IDPrefixBatchOperation:      {fieldBatchID, "bulk_operation_id", "bulk_trigger_id"},
	domain.IDPrefixCostBudget:          {"approved_budget_ids", "budget_ids"},
	domain.IDPrefixDeployment:          {"replaced_deployment_id", "rollback_from_deployment_id"},
	domain.IDPrefixEnvironment:         {"environment_id", "parent_id"},
	domain.IDPrefixEventSource:         {"event_source_id", fieldSourceID},
	domain.IDPrefixEventTrigger:        {fieldEventTriggerID},
	domain.IDPrefixInboundEvent:        {"event_id"},
	domain.IDPrefixJob:                 {"undo_job_id", fieldDependsOnJobID, "job_id", fieldJobIDs},
	domain.IDPrefixJobGroup:            {"job_group_id"},
	domain.IDPrefixJobVersion:          {"job_version_id"},
	domain.IDPrefixNotificationChannel: {"channel_id", "channel_ids"},
	domain.IDPrefixPipeline:            {"pipeline_id", "sub_pipeline_id"},
	domain.IDPrefixPipelineStep:        {"pipeline_step_id"},
	domain.IDPrefixPipelineStepRun:     {"parent_step_run_id", "pipeline_step_run_id", "step_run_id"},
	domain.IDPrefixPipelineVersion:     {"from_version_id", "pipeline_version_id", "previous_version_id", "to_version_id"},
	domain.IDPrefixProject:             {"project_id"},
	domain.IDPrefixRecordEntry:         {"audit_event_id", "broken_at_id", "first_event_id", "last_event_id"},
	domain.IDPrefixRole:                {"parent_role_id", "role_id"},
	domain.IDPrefixRun: {
		"child_run_id", "continued_from_run_id", "example_run_id", "job_run_id", "last_run_id", "parent_pipeline_run_id", "parent_run_id",
		"pipeline_run_id", "replay_of_run_id", "replay_run_id", "retry_of_run_id", "run_id", "run_ids", "with_run_id",
		"workflow_run_id", "run_a", "run_b",
	},
	domain.IDPrefixRunWait:             {"trigger_id", "wait_id"},
	domain.IDPrefixSchedule:            {"schedule_id"},
	domain.IDPrefixTool:                {"tool_id"},
	domain.IDPrefixWebhookDelivery:     {"oldest_delivery_id"},
	domain.IDPrefixWebhookSubscription: {"subscription_id"},
	domain.IDPrefixWorkflow:            {"workflow_id"},
}, map[*idRule][]string{
	actorIDs:        {"actor_id", "created_by", "enabled_by", "granted_by", "paused_by", "requested_by", "sent_by", "updated_by"},
	approverIDs:     {"approval_approvers", "approvers", "escalate_to"},
	organizationIDs: {"org_id", fieldOrgID},
	pageCursors:     {"cursor", "next_cursor"},
	anyID:           {fieldResourceID},
})

func fieldRules(ofOneKind map[domain.IDPrefix][]string, others map[*idRule][]string) map[string]*idRule {
	rules := map[string]*idRule{}
	for prefix, names := range ofOneKind {
		rule := idOf(prefix)
		for _, name := range names {
			rules[name] = rule
		}
	}
	for rule, names := range others {
		for _, name := range names {
			rules[name] = rule
		}
	}
	return rules
}

// typeIDs is the fields of one type: its own id, and the names that fieldIDs does not say or says otherwise.
var typeIDs = map[reflect.Type]map[string]*idRule{
	reflect.TypeFor[AppliedResource]():             own(idByField("ResourceType", resourcePrefixes)),
	reflect.TypeFor[APIKey]():                      own(idOf(domain.IDPrefixAPIKey)),
	reflect.TypeFor[ApprovalResponse]():            own(idOf(domain.IDPrefixApproval)),
	reflect.TypeFor[ApprovalRouteResponse]():       own(idOf(domain.IDPrefixApprovalRoute)),
	reflect.TypeFor[ApproveWebhookURLResponse]():   own(idOf(domain.IDPrefixWebhookURLReview)),
	reflect.TypeFor[BulkIDResult]():                own(idOf(domain.IDPrefixJob)),
	reflect.TypeFor[BulkTriggerResult]():           own(idOf(domain.IDPrefixRun)),
	reflect.TypeFor[CreateAPIKeyResponse]():        own(idOf(domain.IDPrefixAPIKey)),
	reflect.TypeFor[createCostBudgetRequest]():     {"scope_id": budgetScopes},
	reflect.TypeFor[createResourcePolicyRequest](): {fieldResourceID: idByField("ResourceType", resourcePrefixes)},
	reflect.TypeFor[DeadletterEntry]():             {jsonID: idOf(domain.IDPrefixAuditDeadLetter), fieldResourceID: recordResource},
	reflect.TypeFor[DeploymentResponse]():          own(idOf(domain.IDPrefixDeployment)),
	reflect.TypeFor[EventResponse]():               own(idOf(domain.IDPrefixInboundEvent)),
	reflect.TypeFor[EventTriggerResponse]():        own(idOf(domain.IDPrefixEventTrigger)),
	reflect.TypeFor[EnvironmentResponse]():         own(idOf(domain.IDPrefixEnvironment)),
	reflect.TypeFor[Job]():                         {jsonID: idOf(domain.IDPrefixJob), fieldVersionID: idOf(domain.IDPrefixJobVersion)},
	reflect.TypeFor[JobVersion]():                  {jsonID: idOf(domain.IDPrefixJobVersion), fieldVersionID: idOf(domain.IDPrefixJobVersion)},
	reflect.TypeFor[LogDrain]():                    own(idOf(domain.IDPrefixLogDrain)),
	reflect.TypeFor[Me]():                          own(idByField("Kind", map[string]domain.IDPrefix{"api_key": domain.IDPrefixAPIKey})),
	reflect.TypeFor[MeRole]():                      own(idOf(domain.IDPrefixRole)),
	reflect.TypeFor[MemberResponse]():              own(idOf(domain.IDPrefixRoleAssignment)),
	reflect.TypeFor[Project]():                     own(idOf(domain.IDPrefixProject)),
	reflect.TypeFor[roleAnswer]():                  own(idOf(domain.IDPrefixRole)),
	reflect.TypeFor[Run]():                         own(idOf(domain.IDPrefixRun)),
	reflect.TypeFor[RunSummary]():                  own(idOf(domain.IDPrefixRun)),
	reflect.TypeFor[RunStep]():                     own(idOf(domain.IDPrefixPipelineStepRun)),
	reflect.TypeFor[RunTarget]():                   {jsonID: idByField("Kind", runTargetPrefixes), fieldVersionID: idByField("Kind", versionPrefixes)},
	reflect.TypeFor[ScheduleResponse]():            own(idOf(domain.IDPrefixSchedule)),
	reflect.TypeFor[Target]():                      own(idByField("Kind", runTargetPrefixes)),
	reflect.TypeFor[WebhookSubscriptionResponse](): own(idOf(domain.IDPrefixWebhookSubscription)),
	reflect.TypeFor[SDKResourceSnapshotResponse](): own(idOf(domain.IDPrefixRunResourceSnapshot)),
	reflect.TypeFor[spawnedRun]():                  own(idOf(domain.IDPrefixRun)),
	reflect.TypeFor[triggeredJob]():                own(idOf(domain.IDPrefixRun)),
	reflect.TypeFor[WaitingWebhookURLResponse]():   own(idOf(domain.IDPrefixWebhookURLReview)),
	reflect.TypeFor[WebhookDelivery]():             {jsonID: idOf(domain.IDPrefixWebhookDelivery), fieldEventTriggerID: idOf(domain.IDPrefixRunWait)},
	reflect.TypeFor[WorkflowResponse]():            own(idOf(domain.IDPrefixWorkflow)),
	reflect.TypeFor[WorkflowRunResponse]():         {jsonID: idOf(domain.IDPrefixRun), fieldVersionID: idOf(domain.IDPrefixWorkflowVersion)},
	reflect.TypeFor[WorkflowVersionResponse]():     own(idOf(domain.IDPrefixWorkflowVersion)),

	reflect.TypeFor[domain.AuditEvent]():       {jsonID: idOf(domain.IDPrefixRecordEntry), fieldResourceID: recordResource},
	reflect.TypeFor[domain.BatchOperation]():   own(idOf(domain.IDPrefixBatchOperation)),
	reflect.TypeFor[domain.CanaryDeployment](): own(idOf(domain.IDPrefixCanary)),
	reflect.TypeFor[domain.CostBudget]():       {jsonID: idOf(domain.IDPrefixCostBudget), "scope_id": budgetScopes},
	reflect.TypeFor[domain.EventSource]():      own(idOf(domain.IDPrefixEventSource)),
	reflect.TypeFor[domain.EventTrigger](): own(idBy(func(wait reflect.Value) domain.IDPrefix {
		return waitPrefix(wait.FieldByName("SourceType").String())
	})),
	reflect.TypeFor[domain.InboundEventOutcome]():  {"subscription_id": idOf(domain.IDPrefixEventTrigger), fieldTargetID: idByField("TargetType", runTargetPrefixes)},
	reflect.TypeFor[domain.Job]():                  {jsonID: idOf(domain.IDPrefixJob), fieldVersionID: idOf(domain.IDPrefixJobVersion)},
	reflect.TypeFor[domain.JobDependency]():        own(idOf(domain.IDPrefixJobDependency)),
	reflect.TypeFor[domain.JobGroup]():             own(idOf(domain.IDPrefixJobGroup)),
	reflect.TypeFor[domain.JobMemory]():            own(idOf(domain.IDPrefixJobMemory)),
	reflect.TypeFor[domain.JobRun]():               own(idOf(domain.IDPrefixRun)),
	reflect.TypeFor[domain.JobSecret]():            {jsonID: idOf(domain.IDPrefixSecret), fieldEnvironment: idOf(domain.IDPrefixEnvironment)},
	reflect.TypeFor[domain.NotificationChannel]():  own(idOf(domain.IDPrefixNotificationChannel)),
	reflect.TypeFor[domain.NotificationDelivery](): own(idOf(domain.IDPrefixNotificationDelivery)),
	reflect.TypeFor[domain.OIDCClaimMapping]():     own(idOf(domain.IDPrefixOIDCClaimMapping)),
	reflect.TypeFor[Pipeline]():                    {jsonID: idOf(domain.IDPrefixPipeline), fieldVersionID: idOf(domain.IDPrefixPipelineVersion)},
	reflect.TypeFor[domain.PipelineDeadLetter]():   {jsonID: idOf(domain.IDPrefixPipelineDeadLetter), "subject_id": idByField("Kind", deadLetterSubjects)},
	reflect.TypeFor[domain.PipelinePolicy]():       own(idOf(domain.IDPrefixPipelinePolicy)),
	reflect.TypeFor[domain.PipelineRun]():          own(idOf(domain.IDPrefixRun)),
	reflect.TypeFor[domain.PipelineSimulation]():   own(idOf(domain.IDPrefixPipelineSimulation)),
	reflect.TypeFor[PipelineStep]():                own(idOf(domain.IDPrefixPipelineStep)),
	reflect.TypeFor[domain.PipelineStepDecision](): own(idOf(domain.IDPrefixPipelineStepDecision)),
	reflect.TypeFor[domain.PipelineStepRun]():      own(idOf(domain.IDPrefixPipelineStepRun)),
	reflect.TypeFor[PipelineVersion]():             {jsonID: pipelineVersionRows, fieldVersionID: idOf(domain.IDPrefixPipelineVersion)},
	reflect.TypeFor[domain.ProjectRole]():          own(idOf(domain.IDPrefixRole)),
	reflect.TypeFor[domain.ResourcePolicy]():       {jsonID: idOf(domain.IDPrefixResourceGrant), fieldResourceID: idByField("ResourceType", resourcePrefixes)},
	reflect.TypeFor[domain.RunCheckpoint]():        own(idOf(domain.IDPrefixRunCheckpoint)),
	reflect.TypeFor[domain.RunEvent]():             own(idOf(domain.IDPrefixRunEvent)),
	reflect.TypeFor[domain.RunOutput]():            own(idOf(domain.IDPrefixRunOutput)),
	reflect.TypeFor[domain.RunResourceSnapshot]():  own(idOf(domain.IDPrefixRunResourceSnapshot)),
	reflect.TypeFor[domain.SupportGrant]():         own(idOf(domain.IDPrefixSupportGrant)),
	reflect.TypeFor[domain.TagPolicy]():            own(idOf(domain.IDPrefixTagPolicy)),
	reflect.TypeFor[domain.WorkflowJournalStep]():  {"step_key": stepKeys},
	reflect.TypeFor[domain.WorkerTask]():           own(idOf(domain.IDPrefixWorkerTask)),

	// The step of a graph goes by its name.
	reflect.TypeFor[pipelines.DAGNode](): {},

	reflect.TypeFor[store.ActiveVersion](): {fieldVersionID: idOf(domain.IDPrefixPipelineVersion)},
	reflect.TypeFor[store.RunsByVersion](): {fieldVersionID: idOf(domain.IDPrefixJobVersion)},
	reflect.TypeFor[store.TopCostItem]():   own(idByField("ItemType", runTargetPrefixes)),
}

func own(rule *idRule) map[string]*idRule { return map[string]*idRule{jsonID: rule} }

var (
	budgetScopes    = idByField("Scope", map[string]domain.IDPrefix{fieldJob: domain.IDPrefixJob, resourceProject: domain.IDPrefixProject})
	versionPrefixes = map[string]domain.IDPrefix{
		fieldJob: domain.IDPrefixJobVersion, fieldPipeline: domain.IDPrefixPipelineVersion, fieldWorkflow: domain.IDPrefixWorkflowVersion,
	}
)

// ruleOf is the rule of a field of t, or nil when it holds no id.
func ruleOf(t reflect.Type, name string) *idRule {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if rule, ok := typeIDs[t][name]; ok {
		return rule
	}
	return fieldIDs[name]
}

// missingMessage is the message of the 404 for an id that names nothing of a kind.
func missingMessage(prefix domain.IDPrefix) string {
	for _, id := range pathIDs {
		if id.prefix == prefix {
			return id.missing
		}
	}
	return "not found"
}

// publicAnswer returns what the customer is sent in place of answer. It copies what it changes: the answer may hold a
// row that a cache keeps.
func publicAnswer(answer any) any {
	if runs, ok := publicRuns(answer); ok {
		return runs
	}
	return walkedAnswer(answer)
}

// walkedAnswer is publicAnswer by a walk of the answer with reflection, which knows every type.
func walkedAnswer(answer any) any {
	if answer == nil {
		return nil
	}
	v := reflect.ValueOf(answer)
	if !holdsIDs(v.Type()) {
		return answer
	}
	written, _ := rewriteIDs(v, func(rule *idRule, owner reflect.Value, text string, _ bool) (string, error) {
		return rule.write(owner, text), nil
	})
	return written.Interface()
}

// readIDs puts the UUID in place of every id in a decoded body. strict refuses text that is no id; a server without a
// database, as in a test, takes the ids its store takes.
func readIDs(body reflect.Value, strict bool) error {
	if !holdsIDs(body.Type()) {
		return nil
	}
	byItem := body.Type() == reflect.TypeFor[BatchCreateJobsRequest]()
	read, err := rewriteIDs(body, func(rule *idRule, owner reflect.Value, text string, listed bool) (string, error) {
		if text == "" && listed && strict {
			return "", errNotAnID
		}
		id, err := rule.read(owner, text)
		if byItem && err != nil || errors.Is(err, errNotAnID) && !strict {
			// A bad id in a batch is the error of the job that has it, which the database refuses.
			id, err = text, nil
		}
		return id, err
	})
	if err != nil {
		return err
	}
	body.Set(read)
	return nil
}

// readQueryIDs is readIDs for a query parameter, whose text may name several things with a comma between them.
// The handler reads target_id itself: the prefix of that id also says which kind is meant.
func readQueryIDs(name, value string, strict bool) (string, error) {
	rule := fieldIDs[name]
	if rule == nil || value == "" {
		return value, nil
	}
	parts := strings.Split(value, ",")
	for i, part := range parts {
		part = strings.TrimSpace(part)
		id, err := rule.read(reflect.Value{}, part)
		if errors.Is(err, errNotAnID) && !strict {
			id, err = part, nil
		}
		if err != nil {
			return "", unreadID(name, err)
		}
		parts[i] = id
	}
	return strings.Join(parts, ","), nil
}

// rewriteID replaces one text. listed is true for a text of a list.
type rewriteID func(rule *idRule, owner reflect.Value, text string, listed bool) (string, error)

// rewriteIDs returns v with the text of each id field replaced. Values that hold no such field are shared with v.
func rewriteIDs(v reflect.Value, rewrite rewriteID) (reflect.Value, error) {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() || !holdsIDs(v.Elem().Type()) {
			return v, nil
		}
		return rewriteIDs(v.Elem(), rewrite)
	case reflect.Struct:
		return rewriteStruct(v, rewrite)
	default:
		return rebuilt(v, func(item reflect.Value) (reflect.Value, error) { return rewriteIDs(item, rewrite) })
	}
}

func rewriteStruct(v reflect.Value, rewrite rewriteID) (reflect.Value, error) {
	out := reflect.New(v.Type()).Elem()
	out.Set(v)
	for _, field := range idFieldsOf(v.Type()) {
		var next reflect.Value
		var err error
		if field.rule == nil {
			next, err = rewriteIDs(v.Field(field.index), rewrite)
		} else {
			next, err = rewriteText(v.Field(field.index), false, func(text string, listed bool) (string, error) {
				return rewrite(field.rule, v, text, listed)
			})
			err = unreadID(field.name, err)
		}
		if err != nil {
			return v, err
		}
		out.Field(field.index).Set(next)
	}
	return out, nil
}

// rewriteText replaces a text, the text behind a pointer, or each text of a list.
func rewriteText(v reflect.Value, listed bool, rewrite func(text string, listed bool) (string, error)) (reflect.Value, error) {
	if v.Kind() != reflect.String {
		listed = listed || v.Kind() == reflect.Slice
		return rebuilt(v, func(item reflect.Value) (reflect.Value, error) { return rewriteText(item, listed, rewrite) })
	}
	text, err := rewrite(v.String(), listed)
	if err != nil || text == v.String() {
		return v, err
	}
	out := reflect.New(v.Type()).Elem()
	out.SetString(text)
	return out, nil
}

// rebuilt returns a pointer, a list or a map whose items went through change. v itself is not written, and a value of
// another kind is returned as it is.
func rebuilt(v reflect.Value, change func(item reflect.Value) (reflect.Value, error)) (reflect.Value, error) {
	switch kind := v.Kind(); {
	case kind == reflect.Pointer && !v.IsNil():
		item, err := change(v.Elem())
		if err != nil {
			return v, err
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(item)
		return out, nil
	case kind == reflect.Slice && !v.IsNil():
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			item, err := change(v.Index(i))
			if err != nil {
				return v, err
			}
			out.Index(i).Set(item)
		}
		return out, nil
	case kind == reflect.Map && !v.IsNil():
		return rebuiltMap(v, change)
	default:
		return v, nil
	}
}

func rebuiltMap(v reflect.Value, change func(item reflect.Value) (reflect.Value, error)) (reflect.Value, error) {
	out := reflect.MakeMapWithSize(v.Type(), v.Len())
	for entries := v.MapRange(); entries.Next(); {
		item, err := change(entries.Value())
		if err != nil {
			return v, err
		}
		out.SetMapIndex(entries.Key(), item)
	}
	return out, nil
}

// unreadID is what the caller is told about a field whose id could not be read. An id of another kind has its answer
// already.
func unreadID(field string, err error) error {
	if !errors.Is(err, errNotAnID) {
		return err
	}
	return &typedAPIError{status: http.StatusBadRequest, apiError: APIError{
		Message: store.MalformedIDMessage, Details: []string{field + ": not an id"},
	}}
}

// idField is a field of a struct that holds an id, or with no rule, one that holds a struct that does.
type idField struct {
	index int
	name  string
	rule  *idRule
}

var (
	idFields  sync.Map // reflect.Type to []idField
	idHolders sync.Map // reflect.Type to bool
)

func idFieldsOf(t reflect.Type) []idField {
	if known, ok := idFields.Load(t); ok {
		fields, _ := known.([]idField)
		return fields
	}
	var fields []idField
	for field, name := range sentFields(t) {
		rule := ruleOf(t, name)
		if rule != nil && !holdsText(field.Type) {
			rule = nil
		}
		if rule != nil || holdsIDs(field.Type) {
			fields = append(fields, idField{index: field.Index[0], name: name, rule: rule})
		}
	}
	idFields.Store(t, fields)
	return fields
}

// sentFields is the fields of a struct that JSON has, with their names there.
func sentFields(t reflect.Type) iter.Seq2[reflect.StructField, string] {
	return func(yield func(reflect.StructField, string) bool) {
		for field := range t.Fields() {
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if field.IsExported() && name != "-" && !yield(field, name) {
				return
			}
		}
	}
}

func holdsText(t reflect.Type) bool {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice {
		t = t.Elem()
	}
	return t.Kind() == reflect.String
}

// holdsIDs reports whether a value of t can hold an id of Strait. A map or a list of any JSON is the customer's.
func holdsIDs(t reflect.Type) bool {
	if known, ok := idHolders.Load(t); ok {
		holds, _ := known.(bool)
		return holds
	}
	holds := reachesID(t, map[reflect.Type]bool{})
	idHolders.Store(t, holds)
	return holds
}

func reachesID(t reflect.Type, seen map[reflect.Type]bool) bool {
	switch t.Kind() {
	case reflect.Pointer:
		return reachesID(t.Elem(), seen)
	case reflect.Slice, reflect.Map:
		return t.Elem().Kind() != reflect.Interface && reachesID(t.Elem(), seen)
	case reflect.Interface:
		return true
	case reflect.Struct:
	default:
		return false
	}
	if seen[t] {
		return false
	}
	seen[t] = true
	for field, name := range sentFields(t) {
		if ruleOf(t, name) != nil && holdsText(field.Type) || reachesID(field.Type, seen) {
			return true
		}
	}
	return false
}
