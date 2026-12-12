package api

import (
	"context"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/store"
)

type JobHistoryInput struct {
	JobID  string `path:"jobID"`
	From   string `query:"from"`
	To     string `query:"to"`
	Bucket string `query:"bucket"`
}
type JobHistoryOutput struct{ Body any }

func (s *Server) handleJobHistory(ctx context.Context, input *JobHistoryInput) (*JobHistoryOutput, error) {
	if err := requireProjectWideScope(ctx, "job analytics"); err != nil {
		return nil, err
	}
	result, err := rangeAnalytics(ctx, s, "JobHistory", "job history", input.From, input.To,
		s.historyOfJob(input.JobID, input.Bucket))
	if err != nil {
		return nil, err
	}
	return &JobHistoryOutput{Body: result}, nil
}

type JobComparisonInput struct {
	From   string `query:"from"`
	To     string `query:"to"`
	JobIDs string `query:"job_ids"`
}
type JobComparisonOutput struct{ Body any }

func (s *Server) handleJobComparison(ctx context.Context, input *JobComparisonInput) (*JobComparisonOutput, error) {
	if err := requireProjectWideScope(ctx, "job analytics"); err != nil {
		return nil, err
	}
	result, err := rangeAnalytics(ctx, s, "JobComparison", "job comparison", input.From, input.To,
		comparedJobs(input.JobIDs))
	if err != nil {
		return nil, err
	}
	return &JobComparisonOutput{Body: result}, nil
}

type JobReliabilityInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type JobReliabilityOutput struct{ Body any }

func (s *Server) handleJobReliability(ctx context.Context, input *JobReliabilityInput) (*JobReliabilityOutput, error) {
	if err := requireProjectWideScope(ctx, "job analytics"); err != nil {
		return nil, err
	}
	result, err := rangeAnalytics(ctx, s, "JobReliability", "job reliability", input.From, input.To,
		topN(zeroIsDefault(input.Limit, 10, 100), AnalyticsStore.GetJobReliability))
	if err != nil {
		return nil, err
	}
	return &JobReliabilityOutput{Body: result}, nil
}

type RunsByVersionInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	JobID string `query:"job_id"`
}
type RunsByVersionOutput struct{ Body any }

func (s *Server) handleRunsByVersion(ctx context.Context, input *RunsByVersionInput) (*RunsByVersionOutput, error) {
	if err := requireProjectWideScope(ctx, "job analytics"); err != nil {
		return nil, err
	}
	result, err := rangeAnalytics(ctx, s, "RunsByVersion", "runs by version", input.From, input.To,
		versionsOfJob(input.JobID))
	if err != nil {
		return nil, err
	}
	return &RunsByVersionOutput{Body: result}, nil
}

type JobCostRankingInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type JobCostRankingOutput struct{ Body any }

func (s *Server) handleJobCostRanking(ctx context.Context, input *JobCostRankingInput) (*JobCostRankingOutput, error) {
	if err := requireProjectWideScope(ctx, "job analytics"); err != nil {
		return nil, err
	}
	result, err := rangeAnalytics(ctx, s, "JobCostRanking", "job cost ranking", input.From, input.To,
		topN(zeroIsDefault(input.Limit, 10, 100), AnalyticsStore.GetJobCostRanking))
	if err != nil {
		return nil, err
	}
	return &JobCostRankingOutput{Body: result}, nil
}

type TopFailingJobsInput struct {
	From  string `query:"from"`
	To    string `query:"to"`
	Limit int    `query:"limit"`
}
type TopFailingJobsOutput struct{ Body any }

func (s *Server) handleTopFailingJobs(ctx context.Context, input *TopFailingJobsInput) (*TopFailingJobsOutput, error) {
	if err := requireProjectWideScope(ctx, "job analytics"); err != nil {
		return nil, err
	}
	result, err := rangeAnalytics(ctx, s, "TopFailingJobs", "top failing jobs", input.From, input.To,
		topN(zeroIsDefault(input.Limit, 10, 100), AnalyticsStore.GetTopFailingJobs))
	if err != nil {
		return nil, err
	}
	return &TopFailingJobsOutput{Body: result}, nil
}

// historyOfJob answers 404 for a job that is not one of the project, as every
// route that names one does.
func (s *Server) historyOfJob(jobID, bucketParam string) rangeQuery[[]store.JobHistoryBucket] {
	ofJob := func(a AnalyticsStore, ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.JobHistoryBucket, error) {
		return a.GetJobHistory(ctx, projectID, jobID, from, to, bucket)
	}
	return func(ctx context.Context) (rangeRead[[]store.JobHistoryBucket], []attribute.KeyValue, error) {
		read, attrs, err := byBucket(bucketParam, ofJob)(ctx)
		if err != nil {
			return nil, nil, err
		}
		if _, err := s.ownedJob(ctx, jobID); err != nil {
			return nil, nil, err
		}
		return read, append(attrs, attribute.String(fieldJobID, jobID)), nil
	}
}

const maxComparedJobs = 50

func comparedJobs(jobIDsParam string) rangeQuery[[]store.JobComparison] {
	return func(context.Context) (rangeRead[[]store.JobComparison], []attribute.KeyValue, error) {
		if jobIDsParam == "" {
			return nil, nil, huma.Error400BadRequest("job_ids query parameter is required (comma-separated)")
		}
		jobIDs := strings.Split(jobIDsParam, ",")
		if len(jobIDs) > maxComparedJobs {
			return nil, nil, huma.Error400BadRequest("job_ids must not exceed 50 entries")
		}
		read := func(a AnalyticsStore, ctx context.Context, projectID string, from, to time.Time) ([]store.JobComparison, error) {
			return a.GetJobComparison(ctx, projectID, jobIDs, from, to)
		}
		return read, []attribute.KeyValue{attribute.Int("job_count", len(jobIDs))}, nil
	}
}

func versionsOfJob(jobID string) rangeQuery[[]store.RunsByVersion] {
	return func(context.Context) (rangeRead[[]store.RunsByVersion], []attribute.KeyValue, error) {
		if jobID == "" {
			return nil, nil, huma.Error400BadRequest("job_id query parameter is required")
		}
		read := func(a AnalyticsStore, ctx context.Context, projectID string, from, to time.Time) ([]store.RunsByVersion, error) {
			return a.GetRunsByVersion(ctx, projectID, jobID, from, to)
		}
		return read, []attribute.KeyValue{attribute.String(fieldJobID, jobID)}, nil
	}
}
