package clickhouse

import "time"

const (
	// recordOverheadBytes covers what a queued record costs beyond its fields.
	recordOverheadBytes = 64
	// unknownRecordBytes is charged to a value no table takes; the flush logs
	// and skips it.
	unknownRecordBytes = 256

	numberBytes = 8
	timeBytes   = 24
)

// sizedRecord is a record that states its own approximate size, so admitting it
// to the buffer reads string lengths and nothing else. A field added to a
// record type must be added to its sizeBytes.
type sizedRecord interface {
	sizeBytes() int
}

var (
	_ sizedRecord = RunEventRecord{}
	_ sizedRecord = RunAnalyticsRecord{}
	_ sizedRecord = PipelineApprovalEventRecord{}
	_ sizedRecord = JobMetadataRecord{}
	_ sizedRecord = EventTriggerEventRecord{}
	_ sizedRecord = PipelineRunAnalyticsRecord{}
	_ sizedRecord = PipelineStepAnalyticsRecord{}
	_ sizedRecord = WebhookDeliveryEventRecord{}
	_ sizedRecord = BillingEventRecord{}
)

func estimateRecordBytes(record any) int {
	if sized, ok := record.(sizedRecord); ok {
		return sized.sizeBytes() + recordOverheadBytes
	}
	return unknownRecordBytes
}

func optionalTimeBytes(t *time.Time) int {
	if t == nil {
		return numberBytes
	}
	return numberBytes + timeBytes
}

func (r RunEventRecord) sizeBytes() int {
	return len(r.EventID) + len(r.RunID) + len(r.ProjectID) + len(r.EnvironmentID) + len(r.JobID) + len(r.EventType) +
		len(r.Level) + len(r.Message) + len(r.Metadata) + timeBytes
}

func (r RunAnalyticsRecord) sizeBytes() int {
	return len(r.RunID) + len(r.JobID) + len(r.ProjectID) + len(r.EnvironmentID) + len(r.Status) + len(r.ExecutionMode) +
		len(r.TriggeredBy) + len(r.Tags) + len(r.JobVersionID) + 5*numberBytes +
		timeBytes + optionalTimeBytes(r.StartedAt) + optionalTimeBytes(r.FinishedAt)
}

func (r PipelineApprovalEventRecord) sizeBytes() int {
	return len(r.ApprovalID) + len(r.PipelineRunID) + len(r.StepRunID) + len(r.ProjectID) + len(r.EnvironmentID) + len(r.Status) +
		timeBytes + optionalTimeBytes(r.ApprovedAt)
}

func (r JobMetadataRecord) sizeBytes() int {
	return len(r.JobID) + len(r.ProjectID) + len(r.Slug)
}

func (r EventTriggerEventRecord) sizeBytes() int {
	return len(r.TriggerID) + len(r.EventKey) + len(r.ProjectID) + len(r.EnvironmentID) + len(r.SourceType) + len(r.Status) +
		2*numberBytes + timeBytes + optionalTimeBytes(r.ReceivedAt)
}

func (r PipelineRunAnalyticsRecord) sizeBytes() int {
	return len(r.PipelineRunID) + len(r.PipelineID) + len(r.ProjectID) + len(r.EnvironmentID) + len(r.Status) + len(r.TriggeredBy) +
		2*numberBytes + timeBytes + optionalTimeBytes(r.StartedAt) + optionalTimeBytes(r.FinishedAt)
}

func (r PipelineStepAnalyticsRecord) sizeBytes() int {
	return len(r.StepRunID) + len(r.PipelineRunID) + len(r.PipelineID) + len(r.ProjectID) + len(r.EnvironmentID) + len(r.StepRef) +
		len(r.Status) + len(r.Error) + 2*numberBytes +
		timeBytes + optionalTimeBytes(r.StartedAt) + optionalTimeBytes(r.FinishedAt)
}

func (r WebhookDeliveryEventRecord) sizeBytes() int {
	return len(r.DeliveryID) + len(r.RunID) + len(r.JobID) + len(r.ProjectID) + len(r.WebhookURL) +
		len(r.Status) + len(r.EventType) + 3*numberBytes + timeBytes + optionalTimeBytes(r.DeliveredAt)
}

func (r BillingEventRecord) sizeBytes() int {
	return len(r.OrgID) + len(r.ProjectID) + len(r.EventType) + len(r.Feature) + len(r.PlanTier) +
		len(r.Details) + timeBytes
}
