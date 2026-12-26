package rest

import (
	"slices"

	"strait/internal/domain"
	"strait/internal/publicid"
)

// The answers about runs are the most read, so publicAnswer writes their ids here, field by field, and not with the
// walk by reflection. Each line follows a rule of fieldIDs or typeIDs. TestREST029_TheFastPathWritesWhatTheWalkWrites
// holds the two to the same bytes on drawn values, so a field added to Run with an id that is missed here fails it.

// publicRuns returns the answer with public ids when it is an answer about runs, and false for any other answer.
func publicRuns(answer any) (any, bool) {
	switch typed := answer.(type) {
	case *Run:
		if typed == nil {
			return answer, true
		}
		run := *typed
		run.writePublicIDs()
		return &run, true
	case Run:
		typed.writePublicIDs()
		return typed, true
	case RunSummary:
		(*Run)(&typed).writePublicIDs()
		return typed, true
	case Page[RunSummary]:
		return publicRunPage(typed), true
	case *Page[RunSummary]:
		if typed == nil {
			return answer, true
		}
		page := publicRunPage(*typed)
		return &page, true
	default:
		return nil, false
	}
}

// publicRunPage is a page of runs with public ids. Its rows are copies: the page may hold rows that a cache keeps.
func publicRunPage(page Page[RunSummary]) Page[RunSummary] {
	page.Data = slices.Clone(page.Data)
	for i := range page.Data {
		(*Run)(&page.Data[i]).writePublicIDs()
	}
	if page.NextCursor != nil {
		page.NextCursor = new(publicCursor(*page.NextCursor, publicRunID))
	}
	return page
}

// writePublicIDs puts the public ids in r, which is a copy the caller owns. What r points to is shared with the
// value it was copied from, so a pointer that holds an id is replaced, never written through.
func (r *Run) writePublicIDs() {
	r.ID = publicRunID(r.ID)
	r.Target.writePublicIDs()
	r.ProjectID = publicid.Encode(domain.IDPrefixProject, r.ProjectID)
	r.EnvironmentID = publicid.Encode(domain.IDPrefixEnvironment, r.EnvironmentID)
	r.ParentRunID = publicIDAt(domain.IDPrefixRun, r.ParentRunID)
	r.ReplayOfRunID = publicIDAt(domain.IDPrefixRun, r.ReplayOfRunID)
	r.ScheduleID = publicIDAt(domain.IDPrefixSchedule, r.ScheduleID)
	r.CreatedBy = publicActor(r.CreatedBy)
	r.BatchID = publicid.Encode(domain.IDPrefixBatchOperation, r.BatchID)
	if r.Job != nil {
		job := *r.Job
		job.PipelineStepRunID = publicIDAt(domain.IDPrefixPipelineStepRun, job.PipelineStepRunID)
		job.ContinuedFromRunID = publicIDAt(domain.IDPrefixRun, job.ContinuedFromRunID)
		r.Job = &job
	}
	if r.Pipeline != nil {
		pipeline := *r.Pipeline
		pipeline.ParentStepRunID = publicIDAt(domain.IDPrefixPipelineStepRun, pipeline.ParentStepRunID)
		r.Pipeline = &pipeline
	}
}

// writePublicIDs puts the public ids in t. The kind of the target says the kind of both ids; a kind Strait does not
// know leaves them as they are.
func (t *RunTarget) writePublicIDs() {
	if prefix := runTargetPrefixes[string(t.Kind)]; prefix != "" {
		t.ID = publicid.Encode(prefix, t.ID)
	}
	if prefix := versionPrefixes[string(t.Kind)]; prefix != "" {
		t.VersionID = publicid.Encode(prefix, t.VersionID)
	}
}

func publicRunID(id string) string { return publicid.Encode(domain.IDPrefixRun, id) }

// publicIDAt is the public id behind a pointer. An id it does not change keeps its pointer.
func publicIDAt(prefix domain.IDPrefix, id *string) *string {
	if id == nil {
		return nil
	}
	if public := publicid.Encode(prefix, *id); public != *id {
		return &public
	}
	return id
}
