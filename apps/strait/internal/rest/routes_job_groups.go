package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerJobGroups(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/job-groups"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/job-groups/{job_group_id}"})

	Add(t, Op[CreateJobGroupInput, CreateJobGroupOutput]{
		ID: "create-job-group", Method: http.MethodPost, Path: "/v2/job-groups",
		Summary: "Create a job group", Tag: tagJobGroups,
		Description: "Creates a new group for organizing related jobs.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateJobGroup,
	})

	Add(t, Op[ListJobGroupsInput, ListJobGroupsOutput]{
		ID: "list-job-groups", Method: http.MethodGet, Path: "/v2/job-groups",
		Summary: "List job groups", Tag: tagJobGroups,
		Description: "Returns all job groups in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListJobGroups,
	})

	Add(t, Op[GetJobGroupInput, GetJobGroupOutput]{
		ID: "get-job-group", Method: http.MethodGet, Path: "/v2/job-groups/{job_group_id}",
		Summary: "Get a job group", Tag: tagJobGroups,
		Description: "Returns details of a specific job group.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetJobGroup,
	})

	Add(t, Op[UpdateJobGroupInput, UpdateJobGroupOutput]{
		ID: "update-job-group", Method: http.MethodPatch, Path: "/v2/job-groups/{job_group_id}",
		Summary: "Update a job group", Tag: tagJobGroups,
		Description: "Updates an existing job group's name or configuration.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdateJobGroup,
	})

	Add(t, Op[DeleteJobGroupInput, struct{}]{
		ID: "delete-job-group", Method: http.MethodDelete, Path: "/v2/job-groups/{job_group_id}",
		Summary: "Delete a job group", Tag: tagJobGroups,
		Description: "Permanently deletes a job group. Jobs in the group are not deleted.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteJobGroup,
	})

	Add(t, Op[PauseAllJobsByGroupInput, PauseAllJobsByGroupOutput]{
		ID: "pause-job-group", Method: http.MethodPost, Path: "/v2/job-groups/{job_group_id}/pause",
		Summary: "Pause all jobs in a group", Tag: tagJobGroups,
		Description: "Pauses all jobs belonging to a specific job group.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handlePauseAllJobsByGroup,
	})

	Add(t, Op[ResumeAllJobsByGroupInput, ResumeAllJobsByGroupOutput]{
		ID: "resume-job-group", Method: http.MethodPost, Path: "/v2/job-groups/{job_group_id}/resume",
		Summary: "Resume all jobs in a group", Tag: tagJobGroups,
		Description: "Resumes the jobs that a pause of the group stopped. A job that was paused on its own stays paused.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleResumeAllJobsByGroup,
	})

	Add(t, Op[GetJobGroupStatsInput, GetJobGroupStatsOutput]{
		ID: "get-job-group-stats", Method: http.MethodGet, Path: "/v2/job-groups/{job_group_id}/stats",
		Summary: "Get job group statistics", Tag: tagJobGroups,
		Description: "Returns aggregate statistics for all jobs in a group.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetJobGroupStats,
	})
}
