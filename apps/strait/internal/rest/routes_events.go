package rest

import (
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

func (s *Server) registerEvents(t *Table) {
	t.Section(Section{Plane: PlaneStream, Prefix: "/v2/waits/{wait_id}/stream"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/waits"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/waits/{wait_id}"})

	Add(t, Op[streamEventTriggerInput, struct{}]{
		ID: "stream-wait", Method: http.MethodGet, Path: "/v2/waits/{wait_id}/stream",
		Summary: "Stream the updates of a wait", Tag: tagEvents,
		Description: "Opens an SSE stream with the updates of one wait, until it ends.",
		Plane:       PlaneStream, Permission: Needs(streamPermission),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Serve:  s.handleEventTriggerStream,
	})

	Add(t, Op[SendEventsInput, SendEventsOutput]{
		ID: "send-event", Method: http.MethodPost, Path: "/v2/events",
		Summary: "Send an event", Tag: tagEvents,
		Description: "Stores an event. With source it is handed to every matching event trigger of that source; with key it is sent to the waits on the key; with key_prefix, in place of key, to every open wait whose key starts with it, at most 1,000 keys a call. Only the first page of a key_prefix may have a source. A key that starts with spawn-await: belongs to the server and is refused with 400. results says what each target did; for the waits it says sent, because they are woken after the answer. A 503 means the event could not be stored, or a target failed on an event of a source that has a dedupe_key, an Idempotency-Key header or a signature: send the same event again, and only the targets that failed are retried. A failed target of an event with none of them answers 201, because sending it again would start the other targets twice. An API key scoped to one environment starts only the jobs, pipelines and workflows of that environment; the others are not started, are left out of results, and are recorded on the dispatch audit event. A project at its stored_events limit gets 429 with code limit_exceeded and kind stored_events, and nothing is stored or started.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEventsSend), Limit: LimitEventSend, Idempotent: true, KeepsOwnKey: isEventOfSource,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError, CodeServiceUnavailable},
		Handle: s.handleSendEvents,
	})

	Add(t, Op[ListEventTriggersInput, ListEventTriggersOutput]{
		ID: "list-waits", Method: http.MethodGet, Path: "/v2/waits",
		Summary: "List waits", Tag: tagEvents,
		Description: "Returns the runs that wait for an event, and the waits that ended.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: waitsAPI{s}.list,
	})

	Add(t, Op[GetEventTriggerStatsInput, GetEventTriggerStatsOutput]{
		ID: "get-wait-stats", Method: http.MethodGet, Path: "/v2/waits/stats",
		Summary: "Get wait statistics", Tag: tagEvents,
		Description: "Returns counts of the waits of the project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetEventTriggerStats,
	})

	Add(t, Op[GetEventStorageInput, GetEventStorageOutput]{
		ID: "get-event-storage", Method: http.MethodGet, Path: "/v2/events/storage",
		Summary: "Get event storage", Tag: tagEvents,
		Description: "Returns how many events the project keeps stored and its stored_events limit. At the limit, every route that stores an event answers 429 with code limit_exceeded and kind stored_events until older events are deleted: an event is deleted once it is past the event retention and no open run may still take it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEventsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError, CodeNotImplemented, CodeServiceUnavailable},
		Handle: s.handleGetEventStorage,
	})

	Add(t, Op[PurgeEventTriggersInput, PurgeEventTriggersOutput]{
		ID: "purge-waits", Method: http.MethodPost, Path: "/v2/waits/purge",
		Summary: "Purge waits", Tag: tagEvents,
		Description: "Deletes waits that ended, at most 10,000. has_more is true when the call stopped at that limit: send it again until it is false.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handlePurgeEventTriggers,
	})

	Add(t, Op[GetEventTriggerInput, GetEventTriggerOutput]{
		ID: "get-wait", Method: http.MethodGet, Path: "/v2/waits/{wait_id}",
		Summary: "Get a wait", Tag: tagEvents,
		Description: "Returns one wait. To find the waits on an event key, list them with the filter key.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: waitsAPI{s}.get,
	})

	Add(t, Op[CancelEventTriggerInput, CancelEventTriggerOutput]{
		ID: "cancel-wait", Method: http.MethodPost, Path: "/v2/waits/{wait_id}/cancel",
		Summary: "Cancel a wait", Tag: tagEvents,
		Description: "Cancels an open wait and ends the run that holds it. A wait that ended already is a 409.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRunsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: waitsAPI{s}.cancel,
	})
}

// streamEventTriggerInput names the wait of a stream in the OpenAPI document.
type streamEventTriggerInput struct {
	WaitID string `path:"wait_id" doc:"Wait ID"`
}

// describeDispatchFailure says in the OpenAPI document that a dispatch whose target failed answers 503 with the
// body of a 201, not of an error.
//
//nolint:nilaway // The route and its answers are in the document already: describeOps added them.
func describeDispatchFailure(api huma.API) {
	path, described := api.OpenAPI().Paths["/v2/events"]
	if !described {
		return
	}
	responses := path.Post.Responses
	responses["503"].Description = "A target failed on an event that has a dedupe key or a signature: the body says what each target did, and the targets that succeeded stay done. When the event could not be stored the body is an error and nothing was started. Send the same event again in both cases."
	for _, media := range responses["503"].Content {
		media.Schema = &huma.Schema{OneOf: []*huma.Schema{responses["201"].Content[mediaTypeJSON].Schema, media.Schema}}
	}
}
