package rest

import (
	"encoding/json"
	"slices"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// runFilter is the query as the store takes it, with one run more than a page holds, which tells that there is a next
// one. The statuses are sorted so the statement the store builds does not depend on map order.
func (s *Server) runFilter(input *ListRunsInput) (store.RunFilter, error) {
	filter := store.RunFilter{
		TopLevel: input.TopLevel, TagKey: input.TagKey, TagValue: optionalString(input.TagValue),
		MetadataKey: input.MetadataKey, MetadataValue: optionalString(input.MetadataValue),
		TriggeredBy: input.TriggeredBy, BatchID: input.BatchID,
	}
	var err error
	if filter.Kinds, err = runKindFilter(input.Kind); err != nil {
		return store.RunFilter{}, err
	}
	if filter.Statuses, err = runStatusFilter(input.Status, input.Statuses); err != nil {
		return store.RunFilter{}, err
	}
	if err := checkRunAnnotationFilters(input); err != nil {
		return store.RunFilter{}, err
	}
	if filter.TargetID, err = idFilter(fieldTargetID, input.TargetID, domain.IDPrefixJob, domain.IDPrefixPipeline, domain.IDPrefixWorkflow); err != nil {
		return store.RunFilter{}, err
	}
	filter.ParentRunID, filter.ScheduleID = input.ParentRunID, input.ScheduleID
	if filter.PayloadContains, err = parsePayloadContains(input.PayloadContains); err != nil {
		return store.RunFilter{}, err
	}
	if filter.DispatchMode, err = parseDispatchModeFilter(input.DispatchMode); err != nil {
		return store.RunFilter{}, err
	}
	if filter.FailureReason, err = parseFailureReasonFilter(input.FailureReason); err != nil {
		return store.RunFilter{}, err
	}
	limit, cursor, err := parsePaginationParamsTyped(input.Limit, input.Cursor)
	if err != nil {
		return store.RunFilter{}, huma.Error400BadRequest(err.Error())
	}
	filter.Limit, filter.Cursor = limit+1, cursor
	return filter, nil
}

func runKindFilter(raw string) ([]domain.RunKind, error) {
	if raw == "" {
		return nil, nil
	}
	kind := domain.RunKind(raw)
	if !slices.Contains([]domain.RunKind{domain.RunKindJob, domain.RunKindPipeline, domain.RunKindWorkflow}, kind) {
		return nil, huma.Error400BadRequest("kind is invalid")
	}
	return []domain.RunKind{kind}, nil
}

func runStatusFilter(status string, statuses []string) ([]domain.RunStateName, error) {
	var filter []domain.RunStateName
	if status != "" {
		statuses = append([]string{status}, statuses...)
	}
	for _, raw := range statuses {
		parsed, err := domain.ParseRunState(raw)
		if err != nil {
			return nil, huma.Error400BadRequest("status is invalid")
		}
		filter = append(filter, parsed)
	}
	slices.Sort(filter)
	return slices.Compact(filter), nil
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

// idFilter reads a filter that names a thing of one of the kinds. Any other text is the caller's mistake: a filter that
// was dropped would list everything.
func idFilter(name, raw string, kinds ...domain.IDPrefix) (string, error) {
	if raw == "" {
		return "", nil
	}
	for _, kind := range kinds {
		if id, err := uuidOf(kind, raw); err == nil {
			return id, nil
		}
	}
	return "", huma.Error400BadRequest(name + " is invalid")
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

func parseDispatchModeFilter(raw string) (domain.ExecutionMode, error) {
	mode := domain.ExecutionMode(raw)
	if raw != "" && !mode.IsValid() {
		return "", huma.Error400BadRequest("dispatch_mode is invalid")
	}
	return mode, nil
}

func parseFailureReasonFilter(raw string) (domain.FailureReason, error) {
	if raw == "" {
		return "", nil
	}
	reason, err := domain.ParseFailureReason(raw)
	if err != nil {
		return "", huma.Error400BadRequest("failure_reason is invalid")
	}
	return reason, nil
}

func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
