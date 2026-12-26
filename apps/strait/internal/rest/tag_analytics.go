package rest

import (
	"context"

	"strait/internal/store"
)

// The rows a tag ranking answers by default and at most.
const (
	defaultTagRows = 50
	maxTagRows     = 500
)

type TagSummaryInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type TagSummaryOutput struct{ Body Page[store.TagSummary] }

func (s *Server) handleTagSummary(ctx context.Context, input *TagSummaryInput) (*TagSummaryOutput, error) {
	result, err := rangeAnalytics(ctx, s, "TagSummary", "tag summary", input.From, input.To,
		topN(zeroIsRefused(input.Limit, defaultTagRows, maxTagRows), AnalyticsStore.GetTagSummary))
	if err != nil {
		return nil, err
	}
	return &TagSummaryOutput{Body: wholeList(result)}, nil
}

type TopFailingTagsInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type TopFailingTagsOutput struct{ Body Page[store.TopFailingTag] }

func (s *Server) handleTopFailingTags(ctx context.Context, input *TopFailingTagsInput) (*TopFailingTagsOutput, error) {
	result, err := rangeAnalytics(ctx, s, "TopFailingTags", "top failing tags", input.From, input.To,
		topN(zeroIsRefused(input.Limit, 10, 100), AnalyticsStore.GetTopFailingTags))
	if err != nil {
		return nil, err
	}
	return &TopFailingTagsOutput{Body: wholeList(result)}, nil
}

type TagCostInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type TagCostOutput struct{ Body Page[store.TagCost] }

func (s *Server) handleTagCost(ctx context.Context, input *TagCostInput) (*TagCostOutput, error) {
	result, err := rangeAnalytics(ctx, s, "TagCost", "tag cost", input.From, input.To,
		topN(zeroIsRefused(input.Limit, defaultTagRows, maxTagRows), AnalyticsStore.GetTagCost))
	if err != nil {
		return nil, err
	}
	return &TagCostOutput{Body: wholeList(result)}, nil
}
