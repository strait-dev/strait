package rest

import (
	"cmp"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bundle"
	"strait/internal/domain"
)

// bundleKind says how the settings of one kind of resource travel in a bundle.
type bundleKind struct {
	spec reflect.Type
	// sources are the requests that set the kind, and the type it is stored as.
	sources []reflect.Type
	// renamed maps a field of a source to the field of the spec that carries it under another name.
	renamed map[string]string
	// leftOut says why a field does not travel.
	leftOut map[string]string
}

const (
	reasonProject  = "a bundle names no project: the import does"
	reasonIdentity = "identity or history of the stored row"
	reasonNoSetter = "no request sets it"
	reasonOneEdit  = "says something about one edit, or one version against the one before it"
	reasonPaused   = "state of the job: an import neither pauses nor resumes"
	reasonSecret   = "a secret never travels"
	reasonSchedule = "a schedule of the bundle carries it"
)

func bundleKinds() map[string]bundleKind {
	return map[string]bundleKind{
		"job": {
			spec:    reflect.TypeFor[bundle.JobSpec](),
			sources: []reflect.Type{reflect.TypeFor[CreateJobRequest](), reflect.TypeFor[UpdateJobRequest](), reflect.TypeFor[domain.Job]()},
			renamed: map[string]string{
				"GroupID": "GroupSlug", "EnvironmentID": "EnvironmentSlug", "Queue": "QueueName",
				"EndpointSigningSecret": "HasEndpointSigningSecret", "WebhookSecret": "HasWebhookSecret",
			},
			leftOut: map[string]string{
				"ProjectID": reasonProject, "ID": reasonIdentity, "Version": reasonIdentity, "VersionID": reasonIdentity, "CacheVersion": reasonIdentity,
				"CreatedBy": reasonIdentity, "UpdatedBy": reasonIdentity, "CreatedAt": reasonIdentity, "UpdatedAt": reasonIdentity,
				"Paused": reasonPaused, "PausedAt": reasonPaused, "PauseReason": reasonPaused,
				"DLQAlertThreshold": reasonNoSetter, "QueueDepthAlertThreshold": reasonNoSetter, "PreferredRegions": reasonNoSetter,
				"BackwardsCompatible": reasonOneEdit,
				"Cron":                reasonSchedule, "CronOverlapPolicy": reasonSchedule,
			},
		},
		"retry policy": {
			spec:    reflect.TypeFor[bundle.RetryPolicySpec](),
			sources: []reflect.Type{reflect.TypeFor[domain.RetryPolicy]()},
		},
		"job group": {
			spec:    reflect.TypeFor[bundle.JobGroupSpec](),
			sources: []reflect.Type{reflect.TypeFor[CreateJobGroupRequest](), reflect.TypeFor[UpdateJobGroupRequest](), reflect.TypeFor[domain.JobGroup]()},
			leftOut: map[string]string{"ProjectID": reasonProject, "ID": reasonIdentity, "CreatedAt": reasonIdentity, "UpdatedAt": reasonIdentity},
		},
		"pipeline": {
			spec:    reflect.TypeFor[bundle.PipelineSpec](),
			sources: []reflect.Type{reflect.TypeFor[createPipelineRequest](), reflect.TypeFor[updatePipelineRequest](), reflect.TypeFor[domain.Pipeline]()},
			renamed: map[string]string{"EnvironmentID": "EnvironmentSlug"},
			leftOut: map[string]string{
				"ProjectID": reasonProject, "ID": reasonIdentity, "Version": reasonIdentity, "VersionID": reasonIdentity,
				"CreatedBy": reasonIdentity, "UpdatedBy": reasonIdentity, "CreatedAt": reasonIdentity, "UpdatedAt": reasonIdentity,
				"BackwardsCompatible": reasonOneEdit, "BreakingChange": reasonOneEdit,
				"NoCanary": "a hint of one read",
				"Cron":     reasonSchedule, "CronTimezone": reasonSchedule, "CronOverlapPolicy": reasonSchedule,
			},
		},
		"schedule": {
			spec:    reflect.TypeFor[bundle.ScheduleSpec](),
			sources: []reflect.Type{reflect.TypeFor[domain.Schedule]()},
			renamed: map[string]string{"TargetID": "TargetSlug", "EnvironmentID": "EnvironmentSlug"},
			leftOut: map[string]string{
				"ProjectID": reasonProject, "ID": reasonIdentity, "CreatedBy": reasonIdentity, "CreatedAt": reasonIdentity, "UpdatedAt": reasonIdentity,
				"NextFireAt": reasonIdentity, "LastFiredAt": reasonIdentity, "LastRunID": reasonIdentity,
				"LastRefusedAt": reasonIdentity, "LastRefusedReason": reasonIdentity,
				"PausedAt": reasonPaused, "PauseReason": reasonPaused,
			},
		},
		"step": {
			spec:    reflect.TypeFor[bundle.PipelineStepSpec](),
			sources: []reflect.Type{reflect.TypeFor[pipelineStepRequest](), reflect.TypeFor[domain.PipelineStep]()},
			renamed: map[string]string{"JobID": "JobSlug", "SubPipelineID": "SubPipelineSlug", "CompensationJobID": "CompensationJobSlug"},
			leftOut: map[string]string{"ID": reasonIdentity, "PipelineID": reasonIdentity, "CreatedAt": reasonIdentity},
		},
		"environment": {
			spec:    reflect.TypeFor[bundle.EnvironmentSpec](),
			sources: []reflect.Type{reflect.TypeFor[CreateEnvironmentRequest](), reflect.TypeFor[UpdateEnvironmentRequest](), reflect.TypeFor[domain.Environment]()},
			renamed: map[string]string{"ParentID": "ParentSlug", "VariableKeys": "Variables"},
			leftOut: map[string]string{
				"ProjectID": reasonProject, "ID": reasonIdentity, "CreatedAt": reasonIdentity, "UpdatedAt": reasonIdentity,
				"ArchivedAt": "state of the environment: an import neither archives nor restores",
				"KMSKeyARN":  "names a key of one deployment, and only the internal secret sets it",
			},
		},
		"webhook subscription": {
			spec:    reflect.TypeFor[bundle.WebhookSubscriptionSpec](),
			sources: []reflect.Type{reflect.TypeFor[CreateWebhookSubscriptionRequest](), reflect.TypeFor[domain.WebhookSubscription]()},
			renamed: map[string]string{"WebhookURL": "URL", "EventTypes": "Events", "Active": "Enabled"},
			leftOut: map[string]string{
				"ProjectID": reasonProject, "ID": reasonIdentity, "CreatedAt": reasonIdentity,
				"Secret": reasonSecret, "PreviousSecret": reasonSecret, "SecretGraceExpiresAt": reasonSecret,
			},
		},
	}
}

// storedStepNames are the names of a step in the versions of a pipeline that are stored, with what the API calls them.
var storedStepNames = map[string]string{"compensation_timeout_secs": "undo_timeout_secs"}

func jsonNameOf(field reflect.StructField) string {
	name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
	return name
}

// A setting that the bundle drops is lost on the way to another project without a word. A new field of a
// request or a stored type has to be carried, or be left out here with its reason.
func TestBUN001_EverySettingTravelsInABundle(t *testing.T) {
	t.Parallel()

	for name, kind := range bundleKinds() {
		t.Run("BUN-001 "+name, func(t *testing.T) {
			t.Parallel()
			carried := map[string]bool{}
			listed := map[string]bool{}
			for _, source := range kind.sources {
				for field := range source.Fields() {
					if reason, ok := kind.leftOut[field.Name]; ok {
						assert.NotEmpty(t, reason, field.Name)
						listed[field.Name] = true
						continue
					}
					to, renamed := kind.renamed[field.Name]
					if renamed {
						listed[field.Name] = true
					} else {
						to = field.Name
					}
					spec, ok := kind.spec.FieldByName(to)
					if !assert.True(t, ok, "%s.%s is neither in %s nor left out with a reason", source.Name(), field.Name, kind.spec.Name()) {
						continue
					}
					carried[to] = true
					// A field that the API never shows, or a type that is no answer of it, has no name there.
					if name := jsonNameOf(field); !renamed && name != "-" && name != "" {
						assert.Equal(t, jsonNameOf(spec), cmp.Or(storedStepNames[name], name), "%s.%s has another name in a bundle", source.Name(), field.Name)
					}
				}
			}
			for specField := range kind.spec.Fields() {
				field := specField.Name
				assert.True(t, carried[field], "%s.%s is a setting of nothing", kind.spec.Name(), field)
				assert.NotContains(t, kind.leftOut, field, "%s is carried and left out", field)
			}
			for field := range kind.leftOut {
				assert.True(t, listed[field], "%s is left out and no longer exists", field)
			}
			for field := range kind.renamed {
				assert.True(t, listed[field], "%s is renamed and no longer exists", field)
			}
		})
	}
}

// The bundle and the API read one set of defaults, so a job made from the shortest request is the job the
// shortest bundle asks for.
func TestBUN041_ShortestRequestIsTheShortestBundle(t *testing.T) {
	t.Parallel()

	defaults := domain.NewJobDefaults()
	defaults.Slug, defaults.Name, defaults.MaxAttempts, defaults.TimeoutSecs = "a", "A", 3, 300
	current, err := bundle.Snapshot(bundle.ExportInput{Jobs: []domain.Job{defaults}})
	require.NoError(t, err)
	b := &bundle.Bundle{Resources: bundle.Resources{Jobs: []bundle.JobSpec{{Slug: "a", Name: "A"}}}}
	b.FillDefaults(bundle.Defaults{JobMaxAttempts: 3, JobTimeoutSecs: 300})
	diff, err := bundle.Diff(b, current)
	require.NoError(t, err)
	assert.False(t, slices.ContainsFunc(diff, func(e bundle.DiffEntry) bool { return e.Action != bundle.DiffSkip }), "%+v", diff)
}
