package rest

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type CreateJobGroupRequest struct {
	ProjectID   string `json:"project_id" required:"false" validate:"required" doc:"The project of the caller when it is left out"`
	Name        string `json:"name" validate:"required,max=255"`
	Slug        string `json:"slug" validate:"required,max=255" doc:"Starts with a letter or a digit and holds only letters, digits, dots, underscores and hyphens. At most 255 characters."`
	Description string `json:"description,omitempty" validate:"max=2000"`
}
type UpdateJobGroupRequest struct {
	Name        *string `json:"name,omitempty" patch:"set"`
	Slug        *string `json:"slug,omitempty" patch:"set"`
	Description *string `json:"description,omitempty"`
}

type (
	CreateJobGroupInput  struct{ Body CreateJobGroupRequest }
	CreateJobGroupOutput struct{ Body *domain.JobGroup }
)

func (s *Server) handleCreateJobGroup(ctx context.Context, input *CreateJobGroupInput) (*CreateJobGroupOutput, error) {
	if err := requireProjectWideScope(ctx, "job groups"); err != nil {
		return nil, err
	}
	group, err := s.createJobGroup(ctx, input.Body)
	if err != nil {
		return nil, err
	}
	s.emitAuditEvent(ctx, domain.AuditActionJobGroupCreated, "job_group", group.ID, map[string]any{
		fieldName: group.Name,
		fieldSlug: group.Slug,
	})
	return &CreateJobGroupOutput{Body: group}, nil
}

// createJobGroup validates and stores one job group.
func (s *Server) createJobGroup(ctx context.Context, req CreateJobGroupRequest) (*domain.JobGroup, error) {
	if err := requireProjectMatch(ctx, req.ProjectID); err != nil {
		return nil, huma.Error404NotFound("job group not found")
	}
	if err := requireSlug(req.Slug); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(req.ProjectID)
	if err != nil {
		return nil, err
	}
	group := &domain.JobGroup{ProjectID: req.ProjectID, Name: req.Name, Slug: req.Slug, Description: req.Description}
	if err := s.jobGroupStore().CreateJobGroup(ctx, scope, group); err != nil {
		return nil, internalError("failed to create job group", err)
	}
	return group, nil
}

type GetJobGroupInput struct {
	GroupID string `path:"job_group_id"`
}
type GetJobGroupOutput struct{ Body *domain.JobGroup }

func (s *Server) handleGetJobGroup(ctx context.Context, input *GetJobGroupInput) (*GetJobGroupOutput, error) {
	if err := requireProjectWideScope(ctx, "job groups"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	group, err := ownedJobGroup(ctx, s.jobGroupStore(), scope, input.GroupID)
	if err != nil {
		return nil, err
	}
	return &GetJobGroupOutput{Body: group}, nil
}

type ListJobGroupsInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListJobGroupsOutput struct{ Body Page[domain.JobGroup] }

func (s *Server) handleListJobGroups(ctx context.Context, input *ListJobGroupsInput) (*ListJobGroupsOutput, error) {
	if err := requireProjectWideScope(ctx, "job groups"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	groups, err := s.jobGroupStore().ListJobGroups(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list job groups", err)
	}
	return &ListJobGroupsOutput{Body: paginatedResult(groups, limit, func(g domain.JobGroup) string { return rowCursor(g.CreatedAt, g.ID) })}, nil
}

type UpdateJobGroupInput struct {
	GroupID string `path:"job_group_id"`
	Body    UpdateJobGroupRequest
}
type UpdateJobGroupOutput struct{ Body *domain.JobGroup }

func (s *Server) handleUpdateJobGroup(ctx context.Context, input *UpdateJobGroupInput) (*UpdateJobGroupOutput, error) {
	if err := requireProjectWideScope(ctx, "job groups"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	req := input.Body
	group, err := editRow(ctx, s, store.EditedJobGroup, input.GroupID, func(ctx context.Context) (*domain.JobGroup, string, error) {
		group, err := ownedJobGroup(ctx, s.jobGroupStore(), scope, input.GroupID)
		if err != nil {
			return nil, "", err
		}
		return group, scope.ProjectID(), s.editJobGroup(ctx, scope, group, req)
	})
	if err != nil {
		return nil, err
	}
	s.emitAuditEvent(ctx, domain.AuditActionJobGroupUpdated, "job_group", group.ID, map[string]any{
		fieldChanges: req,
		fieldName:    group.Name,
	})
	return &UpdateJobGroupOutput{Body: group}, nil
}

// editJobGroup applies the request to group and writes the group. A group that changed since it was read is
// store.ErrRowChanged, which editRow answers.
func (s *Server) editJobGroup(ctx context.Context, scope store.ProjectScope, group *domain.JobGroup, req UpdateJobGroupRequest) error {
	setIfGiven(&group.Name, req.Name)
	if req.Slug != nil && *req.Slug != group.Slug {
		if err := requireSlug(*req.Slug); err != nil {
			return err
		}
		group.Slug = *req.Slug
	}
	setIfGiven(&group.Description, req.Description)
	err := s.jobGroupStore().UpdateJobGroup(ctx, scope, group)
	switch {
	case err == nil, errors.Is(err, store.ErrRowChanged):
		return err
	case errors.Is(err, store.ErrJobGroupNotFound):
		return huma.Error404NotFound("job group not found")
	}
	return internalError("failed to update job group", err)
}

type DeleteJobGroupInput struct {
	GroupID string `path:"job_group_id"`
}

func (s *Server) handleDeleteJobGroup(ctx context.Context, input *DeleteJobGroupInput) (*struct{}, error) {
	if err := requireProjectWideScope(ctx, "job groups"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	group, err := ownedJobGroup(ctx, s.jobGroupStore(), scope, input.GroupID)
	if err != nil {
		return nil, err
	}
	if err := s.jobGroupStore().DeleteJobGroup(ctx, scope, input.GroupID); err != nil {
		if errors.Is(err, store.ErrJobGroupNotFound) {
			return nil, huma.Error404NotFound("job group not found")
		}
		return nil, internalError("failed to delete job group", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionJobGroupDeleted, "job_group", input.GroupID, map[string]any{
		fieldName: group.Name,
		fieldSlug: group.Slug,
	})
	return noBody[struct{}]()
}

// listJobsByGroup answers ?job_group_id=. A group belongs to the project, so a key of one environment does not read it.
func (s *Server) listJobsByGroup(ctx context.Context, groupID string, limit int, cursor *domain.PageCursor) (*ListJobsOutput, error) {
	if err := requireProjectWideScope(ctx, "job groups"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	if _, err := ownedJobGroup(ctx, s.jobGroupStore(), scope, groupID); err != nil {
		return nil, err
	}
	jobs, err := s.jobGroupStore().ListJobsByGroup(ctx, scope, groupID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list jobs by group", err)
	}
	return &ListJobsOutput{Body: paginatedResult(redactedJobs(jobs), limit, func(j Job) string { return rowCursor(j.CreatedAt, j.ID) })}, nil
}

type PauseAllJobsByGroupInput struct {
	GroupID string `path:"job_group_id"`
}
type PauseAllJobsByGroupOutput struct{ Body statusAnswer }

func (s *Server) handlePauseAllJobsByGroup(ctx context.Context, input *PauseAllJobsByGroupInput) (*PauseAllJobsByGroupOutput, error) {
	if err := s.switchJobGroup(ctx, input.GroupID, jobGroupSwitch{
		apply: s.jobGroupStore().PauseJobsByGroup, action: domain.AuditActionJobGroupPausedAll, failure: "failed to pause jobs in group",
	}); err != nil {
		return nil, err
	}
	return &PauseAllJobsByGroupOutput{Body: statusAnswer{Status: "paused"}}, nil
}

type ResumeAllJobsByGroupInput struct {
	GroupID string `path:"job_group_id"`
}
type ResumeAllJobsByGroupOutput struct{ Body statusAnswer }

func (s *Server) handleResumeAllJobsByGroup(ctx context.Context, input *ResumeAllJobsByGroupInput) (*ResumeAllJobsByGroupOutput, error) {
	if err := s.switchJobGroup(ctx, input.GroupID, jobGroupSwitch{
		apply: s.jobGroupStore().ResumeJobsByGroup, action: domain.AuditActionJobGroupResumedAll, failure: "failed to resume jobs in group",
	}); err != nil {
		return nil, err
	}
	return &ResumeAllJobsByGroupOutput{Body: statusAnswer{Status: "resumed"}}, nil
}

// jobGroupSwitch is a pause or a resume of every job in a group: the store
// write, what it records and what a failed write is called.
type jobGroupSwitch struct {
	apply   func(context.Context, store.ProjectScope, string) error
	action  string
	failure string
}

func (s *Server) switchJobGroup(ctx context.Context, groupID string, to jobGroupSwitch) error {
	if err := requireProjectWideScope(ctx, "job groups"); err != nil {
		return err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return err
	}
	group, err := ownedJobGroup(ctx, s.jobGroupStore(), scope, groupID)
	if err != nil {
		return err
	}
	if err := to.apply(ctx, scope, groupID); err != nil {
		if errors.Is(err, store.ErrJobGroupNotFound) {
			return huma.Error404NotFound("job group not found")
		}
		return internalError(to.failure, err)
	}
	s.emitAuditEvent(ctx, to.action, "job_group", groupID, map[string]any{
		fieldName: group.Name,
	})
	return nil
}

type GetJobGroupStatsInput struct {
	GroupID string `path:"job_group_id"`
}

// jobGroupStats counts the runs of the jobs in a group by their status.
type jobGroupStats struct {
	JobGroupID string         `json:"job_group_id"`
	RunCounts  map[string]int `json:"run_counts"`
}

type GetJobGroupStatsOutput struct{ Body jobGroupStats }

func (s *Server) handleGetJobGroupStats(ctx context.Context, input *GetJobGroupStatsInput) (*GetJobGroupStatsOutput, error) {
	if err := requireProjectWideScope(ctx, "job groups"); err != nil {
		return nil, err
	}
	scope, err := requestProjectScope(projectIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	if _, err := ownedJobGroup(ctx, s.jobGroupStore(), scope, input.GroupID); err != nil {
		return nil, err
	}
	stats, err := s.jobGroupStore().GetJobGroupStats(ctx, scope, input.GroupID)
	if err != nil {
		if errors.Is(err, store.ErrJobGroupNotFound) {
			return nil, huma.Error404NotFound("job group not found")
		}
		return nil, internalError("failed to get job group stats", err)
	}
	return &GetJobGroupStatsOutput{Body: jobGroupStats{JobGroupID: stats.GroupID, RunCounts: stats.RunCounts}}, nil
}
