package telemetry

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/getsentry/sentry-go"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
)

// unknownTagValue stands for a required tag whose value nobody knows.
const unknownTagValue = "unknown"

// SentryTag is a documented, low-cardinality Sentry tag key.
type SentryTag string

const (
	TagSubsystem      SentryTag = "subsystem"
	TagMode           SentryTag = "mode"
	TagRegion         SentryTag = "region"
	TagVersion        SentryTag = "version"
	TagProjectID      SentryTag = "project_id"
	TagOrgID          SentryTag = "org_id"
	TagEnvironmentID  SentryTag = "environment_id"
	TagAPIKeyID       SentryTag = "api_key_id"
	TagActorID        SentryTag = "actor_id"
	TagActorType      SentryTag = "actor_type"
	TagRequestID      SentryTag = "request_id"
	TagTraceID        SentryTag = "trace_id"
	TagSpanID         SentryTag = "span_id"
	TagRoute          SentryTag = "route"
	TagMethod         SentryTag = "method"
	TagStatusClass    SentryTag = "status_class"
	TagService        SentryTag = "service"
	TagRPC            SentryTag = "rpc"
	TagGRPCCode       SentryTag = "grpc_code"
	TagWorkerID       SentryTag = "worker_id"
	TagWorkerName     SentryTag = "worker_name"
	TagWorkerHost     SentryTag = "worker_host"
	TagSDKLanguage    SentryTag = "sdk_language"
	TagSDKVersion     SentryTag = "sdk_version"
	TagJobID          SentryTag = "job_id"
	TagRunID          SentryTag = "run_id"
	TagPipelineID     SentryTag = "pipeline_id"
	TagStepID         SentryTag = "step_id"
	TagDeliveryID     SentryTag = "delivery_id"
	TagTriggerID      SentryTag = "trigger_id"
	TagTable          SentryTag = "table"
	TagBatchKey       SentryTag = "batch_key"
	TagStatusCode     SentryTag = "status_code"
	TagOperation      SentryTag = "operation"
	TagConsumer       SentryTag = "consumer"
	TagApprovalID     SentryTag = "approval_id"
	TagKeyID          SentryTag = "key_id"
	TagSubscriptionID SentryTag = "subscription_id"
	TagSourceID       SentryTag = "source_id"
	TagDrainID        SentryTag = "drain_id"
	TagBatchID        SentryTag = "batch_id"
	TagAttempt        SentryTag = "attempt"
	TagFailureReason  SentryTag = "failure_reason"
)

const (
	SubsystemAPI       = "api"
	SubsystemGRPC      = "grpc"
	SubsystemWorker    = "worker"
	SubsystemQueue     = "queue"
	SubsystemPipeline  = "pipeline"
	SubsystemScheduler = "scheduler"
	SubsystemWebhook   = "webhook"
	SubsystemEvents    = "events"
	SubsystemLogDrain  = "logdrain"
	SubsystemUnknown   = "unknown"
)

const (
	ModeAPI     = "api"
	ModeEngine  = "engine"
	ModeGateway = "gateway"
	ModeAll     = "all"
	ModeUnknown = "unknown"
)

// SentryRuntime is the low-cardinality process metadata common to every
// capture path.
type SentryRuntime struct {
	Subsystem string
	Mode      string
	Region    string
	Version   string
}

var knownSentryTags = map[string]SentryTag{
	string(TagSubsystem):      TagSubsystem,
	string(TagMode):           TagMode,
	string(TagRegion):         TagRegion,
	string(TagVersion):        TagVersion,
	string(TagProjectID):      TagProjectID,
	string(TagOrgID):          TagOrgID,
	string(TagEnvironmentID):  TagEnvironmentID,
	string(TagAPIKeyID):       TagAPIKeyID,
	string(TagActorID):        TagActorID,
	string(TagActorType):      TagActorType,
	string(TagRequestID):      TagRequestID,
	string(TagTraceID):        TagTraceID,
	string(TagSpanID):         TagSpanID,
	string(TagRoute):          TagRoute,
	string(TagMethod):         TagMethod,
	string(TagStatusClass):    TagStatusClass,
	string(TagService):        TagService,
	string(TagRPC):            TagRPC,
	string(TagGRPCCode):       TagGRPCCode,
	string(TagWorkerID):       TagWorkerID,
	string(TagWorkerName):     TagWorkerName,
	string(TagWorkerHost):     TagWorkerHost,
	string(TagSDKLanguage):    TagSDKLanguage,
	string(TagSDKVersion):     TagSDKVersion,
	string(TagJobID):          TagJobID,
	string(TagRunID):          TagRunID,
	string(TagPipelineID):     TagPipelineID,
	string(TagStepID):         TagStepID,
	string(TagDeliveryID):     TagDeliveryID,
	string(TagTriggerID):      TagTriggerID,
	string(TagTable):          TagTable,
	string(TagBatchKey):       TagBatchKey,
	string(TagStatusCode):     TagStatusCode,
	string(TagOperation):      TagOperation,
	string(TagConsumer):       TagConsumer,
	string(TagApprovalID):     TagApprovalID,
	string(TagKeyID):          TagKeyID,
	string(TagSubscriptionID): TagSubscriptionID,
	string(TagSourceID):       TagSourceID,
	string(TagDrainID):        TagDrainID,
	string(TagBatchID):        TagBatchID,
	string(TagAttempt):        TagAttempt,
	string(TagFailureReason):  TagFailureReason,

	// Backward-compatible aliases already emitted by older capture paths.
	"pipeline_run_id": TagPipelineID,
	"step_run_id":     TagStepID,
}

// SentryTagFromString returns the typed tag key for a documented Sentry tag.
func SentryTagFromString(key string) (SentryTag, bool) {
	tag, ok := knownSentryTags[key]
	return tag, ok
}

// SetSentryTag sets a normalized tag value on scope.
func SetSentryTag(scope *sentry.Scope, tag SentryTag, value string) {
	if scope == nil || tag == "" {
		return
	}
	if value = normalizeSentryTagValueForKey(tag, value); value == "" {
		return
	}
	scope.SetTag(string(tag), value)
}

// ApplySentryRuntimeScope applies the required runtime tags to a scope.
func ApplySentryRuntimeScope(scope *sentry.Scope, runtime SentryRuntime) {
	if scope == nil {
		return
	}
	SetSentryTag(scope, TagSubsystem, NormalizeSubsystem(runtime.Subsystem))
	SetSentryTag(scope, TagMode, NormalizeMode(runtime.Mode))
	SetSentryTag(scope, TagRegion, strings.ToLower(defaultTag(runtime.Region, unknownTagValue)))
	SetSentryTag(scope, TagVersion, defaultTag(runtime.Version, unknownTagValue))
}

// fillEventTags gives an event the required tags its capture site did not set: the
// subsystem and the process, and the status class when the event has a status.
func fillEventTags(event *sentry.Event, hint *sentry.EventHint, runtime SentryRuntime) {
	if event.Tags == nil {
		event.Tags = make(map[string]string, 4)
	}
	tags := event.Tags
	tags[string(TagSubsystem)] = NormalizeSubsystem(firstNonEmpty(tags[string(TagSubsystem)], runtime.Subsystem))
	tags[string(TagMode)] = NormalizeMode(knownTag(tags[string(TagMode)], runtime.Mode))
	tags[string(TagRegion)] = strings.ToLower(knownTag(tags[string(TagRegion)], runtime.Region))
	tags[string(TagVersion)] = knownTag(tags[string(TagVersion)], runtime.Version)
	if tags[string(TagStatusClass)] == "" {
		if class := eventStatusClass(event, hint); class != "" {
			tags[string(TagStatusClass)] = class
		}
	}
}

// knownTag returns value, or fallback when a capture site did not know the value.
func knownTag(value, fallback string) string {
	if value = NormalizeSentryTagValue(value); value != "" && value != unknownTagValue {
		return value
	}
	return defaultTag(fallback, unknownTagValue)
}

// eventStatusClass returns the status family of the error, or of the status_code tag.
func eventStatusClass(event *sentry.Event, hint *sentry.EventHint) string {
	if err := eventError(event, hint); err != nil {
		var se statusError
		if errors.As(err, &se) {
			return NormalizeHTTPStatusClass(se.GetStatus())
		}
		if endpointErr, ok := errors.AsType[*domain.EndpointError](err); ok {
			return NormalizeHTTPStatusClass(endpointErr.StatusCode)
		}
	}
	code, err := strconv.Atoi(tagValue(event, string(TagStatusCode)))
	if err != nil {
		return ""
	}
	return NormalizeHTTPStatusClass(code)
}

// setSentrySpanTags tags a scope with the project and environment that SetSpanTenant put
// on the span of ctx, for an error log whose call site names neither.
func setSentrySpanTags(ctx context.Context, scope *sentry.Scope) {
	span, ok := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
	if !ok {
		return
	}
	for _, attr := range span.Attributes() {
		switch attr.Key {
		case TenantAttrProjectID:
			SetSentryTag(scope, TagProjectID, attr.Value.AsString())
		case TenantAttrEnvironmentID:
			SetSentryTag(scope, TagEnvironmentID, attr.Value.AsString())
		}
	}
}

// ApplySentryTags applies documented Sentry tags to a scope.
func ApplySentryTags(scope *sentry.Scope, tags map[SentryTag]string) {
	for k, v := range tags {
		SetSentryTag(scope, k, v)
	}
}

// SentryTagStrings converts typed tags to the string map expected by Sentry.
func SentryTagStrings(tags map[SentryTag]string) map[string]string {
	out := make(map[string]string, len(tags))
	for tag, value := range tags {
		if tag == "" {
			continue
		}
		if value = normalizeSentryTagValueForKey(tag, value); value != "" {
			out[string(tag)] = value
		}
	}
	return out
}

// FillRequiredSentryTags writes the baseline tags every Sentry event should
// carry into tags, which must be non-nil and sized for its other entries too.
func FillRequiredSentryTags(tags map[SentryTag]string, subsystem, mode, region, version string) {
	tags[TagSubsystem] = NormalizeSubsystem(subsystem)
	tags[TagMode] = NormalizeMode(mode)
	tags[TagRegion] = strings.ToLower(defaultTag(region, unknownTagValue))
	tags[TagVersion] = defaultTag(version, unknownTagValue)
}

// RequiredSentryTags returns the baseline tags every Sentry event should carry.
func RequiredSentryTags(subsystem, mode, region, version string) map[SentryTag]string {
	tags := make(map[SentryTag]string, 4)
	FillRequiredSentryTags(tags, subsystem, mode, region, version)
	return tags
}

func NormalizeSentryTagValue(value string) string {
	return strings.TrimSpace(value)
}

func NormalizeMode(mode string) string {
	switch strings.ToLower(NormalizeSentryTagValue(mode)) {
	case ModeAPI:
		return ModeAPI
	case ModeEngine:
		return ModeEngine
	case ModeGateway:
		return ModeGateway
	case ModeAll:
		return ModeAll
	default:
		return ModeUnknown
	}
}

func NormalizeSubsystem(subsystem string) string {
	switch strings.ToLower(NormalizeSentryTagValue(subsystem)) {
	case SubsystemAPI:
		return SubsystemAPI
	case SubsystemGRPC:
		return SubsystemGRPC
	case SubsystemWorker:
		return SubsystemWorker
	case SubsystemQueue:
		return SubsystemQueue
	case SubsystemPipeline:
		return SubsystemPipeline
	case SubsystemScheduler:
		return SubsystemScheduler
	case SubsystemWebhook:
		return SubsystemWebhook
	case SubsystemEvents:
		return SubsystemEvents
	case SubsystemLogDrain:
		return SubsystemLogDrain
	default:
		return SubsystemUnknown
	}
}

func NormalizeHTTPStatusClass(status int) string {
	if status < 100 || status > 599 {
		return ""
	}
	return strconv.Itoa(status/100) + "xx"
}

//nolint:unparam // the fallback stays a parameter for callers that add a tag family
func defaultTag(value, fallback string) string {
	if value = NormalizeSentryTagValue(value); value != "" {
		return value
	}
	return fallback
}

func normalizeSentryTagValueForKey(tag SentryTag, value string) string {
	value = NormalizeSentryTagValue(value)
	switch tag {
	case TagMode:
		return NormalizeMode(value)
	case TagSubsystem:
		return NormalizeSubsystem(value)
	default:
		return value
	}
}
