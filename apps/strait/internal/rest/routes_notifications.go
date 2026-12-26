package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerNotifications(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/notification-channels"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/notification-channels/{notification_channel_id}"})

	Add(t, Op[CreateNotificationChannelInput, CreateNotificationChannelOutput]{
		ID: "create-notification-channel", Method: http.MethodPost, Path: "/v2/notification-channels",
		Summary: "Create a notification channel", Tag: tagNotifications,
		Description: "Creates a new notification channel for receiving alerts about job events.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionNotificationsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateNotificationChannel,
	})

	Add(t, Op[ListNotificationChannelsInput, ListNotificationChannelsOutput]{
		ID: "list-notification-channels", Method: http.MethodGet, Path: "/v2/notification-channels",
		Summary: "List notification channels", Tag: tagNotifications,
		Description: "Returns all notification channels in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionNotificationsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListNotificationChannels,
	})

	Add(t, Op[GetNotificationChannelInput, GetNotificationChannelOutput]{
		ID: "get-notification-channel", Method: http.MethodGet, Path: "/v2/notification-channels/{notification_channel_id}",
		Summary: "Get a notification channel", Tag: tagNotifications,
		Description: "Returns details of a specific notification channel.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionNotificationsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetNotificationChannel,
	})

	Add(t, Op[UpdateNotificationChannelInput, UpdateNotificationChannelOutput]{
		ID: "update-notification-channel", Method: http.MethodPatch, Path: "/v2/notification-channels/{notification_channel_id}",
		Summary: "Update a notification channel", Tag: tagNotifications,
		Description: "Updates an existing notification channel's configuration.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionNotificationsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdateNotificationChannel,
	})

	Add(t, Op[DeleteNotificationChannelInput, struct{}]{
		ID: "delete-notification-channel", Method: http.MethodDelete, Path: "/v2/notification-channels/{notification_channel_id}",
		Summary: "Delete a notification channel", Tag: tagNotifications,
		Description: "Permanently deletes a notification channel.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionNotificationsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteNotificationChannel,
	})

	Add(t, Op[ListNotificationDeliveriesInput, ListNotificationDeliveriesOutput]{
		ID: "list-notification-deliveries", Method: http.MethodGet, Path: "/v2/notification-deliveries",
		Summary: "List notification deliveries", Tag: tagNotifications,
		Description: "Returns a paginated list of notification delivery attempts.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionNotificationsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListNotificationDeliveries,
	})
}
