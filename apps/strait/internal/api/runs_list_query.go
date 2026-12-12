package api

import (
	"encoding/json"
	"slices"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type listRunsQuery struct {
	statuses        map[domain.RunStateName]struct{}
	statusQuery     *domain.RunStateName
	tagKey          string
	tagValue        string
	metadataKey     *string
	metadataValue   *string
	triggeredBy     *string
	batchID         *string
	jobID           *string
	payloadContains json.RawMessage
	executionMode   *domain.ExecutionMode
	failureReason   *domain.FailureReason
	limit           int
	cursor          *domain.PageCursor
}

func newListRunsQuery(input *ListRunsInput) (listRunsQuery, error) {
	statuses, statusQuery, err := buildRunStatusFilter(input.Status, input.Statuses)
	if err != nil {
		return listRunsQuery{}, err
	}

	if err := checkRunAnnotationFilters(input); err != nil {
		return listRunsQuery{}, err
	}

	jobID, err := parseRunJobIDFilter(input.JobID)
	if err != nil {
		return listRunsQuery{}, err
	}

	payloadContains, err := parsePayloadContains(input.PayloadContains)
	if err != nil {
		return listRunsQuery{}, err
	}
	executionMode, err := parseExecutionModeFilter(input.ExecutionMode)
	if err != nil {
		return listRunsQuery{}, err
	}
	failureReason, err := parseFailureReasonFilter(input.FailureReason)
	if err != nil {
		return listRunsQuery{}, err
	}
	limit, cursor, err := parsePaginationParamsTyped(input.Limit, input.Cursor)
	if err != nil {
		return listRunsQuery{}, huma.Error400BadRequest(err.Error())
	}

	return listRunsQuery{
		statuses:        statuses,
		statusQuery:     statusQuery,
		tagKey:          input.TagKey,
		tagValue:        input.TagValue,
		metadataKey:     optionalString(input.MetadataKey),
		metadataValue:   optionalString(input.MetadataValue),
		triggeredBy:     optionalString(input.TriggeredBy),
		batchID:         optionalString(input.BatchID),
		jobID:           jobID,
		payloadContains: payloadContains,
		executionMode:   executionMode,
		failureReason:   failureReason,
		limit:           limit,
		cursor:          cursor,
	}, nil
}

// checkRunAnnotationFilters allows a tag filter or a metadata filter, each
// with its key.
func checkRunAnnotationFilters(input *ListRunsInput) error {
	if input.TagValue != "" && input.TagKey == "" {
		return huma.Error400BadRequest("tag_key is required when tag_value is provided")
	}
	if input.TagKey != "" {
		if err := validateTags(map[string]string{input.TagKey: input.TagValue}); err != nil {
			return huma.Error400BadRequest(err.Error())
		}
	}

	if input.MetadataValue != "" && input.MetadataKey == "" {
		return huma.Error400BadRequest("metadata_key is required when metadata_value is provided")
	}
	if input.TagKey != "" && input.MetadataKey != "" {
		return huma.Error400BadRequest("tag_key and metadata_key filters are mutually exclusive")
	}
	return nil
}

// storeFilter is the query as the store takes it. The statuses are sorted so the
// statement the store builds does not depend on map order.
func (q listRunsQuery) storeFilter() store.RunListFilter {
	statuses := make([]domain.RunStateName, 0, len(q.statuses))
	for status := range q.statuses {
		statuses = append(statuses, status)
	}
	slices.Sort(statuses)
	return store.RunListFilter{
		Status:          q.statusQuery,
		Statuses:        statuses,
		TagKey:          q.tagKey,
		TagValue:        q.tagValue,
		MetadataKey:     q.metadataKey,
		MetadataValue:   q.metadataValue,
		TriggeredBy:     q.triggeredBy,
		BatchID:         q.batchID,
		JobID:           q.jobID,
		PayloadContains: q.payloadContains,
		ExecutionMode:   q.executionMode,
		FailureReason:   q.failureReason,
		Limit:           q.limit + 1,
		Cursor:          q.cursor,
	}
}

// parseRunJobIDFilter reads the job_id filter. The column holds UUIDs, so any other
// text is the caller's mistake and is answered here, not by the database.
func parseRunJobIDFilter(raw string) (*string, error) {
	if raw == "" {
		return nil, nil //nolint:nilnil // A nil filter filters nothing.
	}
	canonical, ok := canonicalUUID(raw)
	if !ok {
		return nil, huma.Error400BadRequest("job_id is invalid")
	}
	return &canonical, nil
}

func parsePayloadContains(raw string) (json.RawMessage, error) {
	if raw == "" {
		return nil, nil
	}
	if !json.Valid([]byte(raw)) {
		return nil, huma.Error400BadRequest("payload_contains must be valid JSON")
	}
	return json.RawMessage(raw), nil
}

func parseExecutionModeFilter(raw string) (*domain.ExecutionMode, error) {
	if raw == "" {
		return nil, nil //nolint:nilnil // A nil filter filters nothing.
	}
	parsed := domain.ExecutionMode(raw)
	if !parsed.IsValid() {
		return nil, huma.Error400BadRequest("execution_mode is invalid")
	}
	return &parsed, nil
}

func parseFailureReasonFilter(raw string) (*domain.FailureReason, error) {
	if raw == "" {
		return nil, nil //nolint:nilnil // A nil filter filters nothing.
	}
	parsed, err := domain.ParseFailureReason(raw)
	if err != nil {
		return nil, huma.Error400BadRequest("failure_reason is invalid")
	}
	return &parsed, nil
}

func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
