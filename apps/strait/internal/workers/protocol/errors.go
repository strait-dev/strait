package protocol

import (
	"fmt"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// ErrorCategory groups the error codes by what went wrong.
type ErrorCategory string

// The categories.
const (
	ErrorAuth        ErrorCategory = "auth"
	ErrorVersion     ErrorCategory = "version"
	ErrorQuota       ErrorCategory = "quota"
	ErrorProtocol    ErrorCategory = "protocol"
	ErrorUnavailable ErrorCategory = "unavailable"
)

// ErrorInfo is what a worker can rely on for one error code.
type ErrorInfo struct {
	Code     workerv1.ErrorCode
	Category ErrorCategory
	// GRPC is the status code of a stream that ends with this error.
	GRPC codes.Code
	// Reconnect reports whether connecting again without a change can help.
	Reconnect bool
	// Action tells the worker, or the person who runs it, what to do.
	Action string
}

// errorTable is the one list of error codes. The worker protocol reference is generated from it.
var errorTable = []ErrorInfo{
	{
		Code: workerv1.ErrorCode_ERROR_CODE_AUTH_FAILED, Category: ErrorAuth, GRPC: codes.Unauthenticated,
		Action: "Stop. Check that the API key is active and has the `workers:connect` scope.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_CREDENTIAL_ENDED, Category: ErrorAuth, GRPC: codes.Unauthenticated,
		Action: "Stop. Start the worker again with a new API key.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_VERSION_INVALID, Category: ErrorVersion, GRPC: codes.InvalidArgument,
		Action: "Stop. Send `protocol_version` as `major.minor`.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_UPGRADE_REQUIRED, Category: ErrorVersion, GRPC: codes.FailedPrecondition,
		Action: "Stop. Upgrade the SDK to one that speaks `minimum_version` or later.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_SERVER_OLDER, Category: ErrorVersion, GRPC: codes.FailedPrecondition,
		Action: "Stop. Upgrade the server, or use an SDK that speaks `maximum_version`.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, Category: ErrorQuota, GRPC: codes.ResourceExhausted,
		Action: "Stop, unless `retry_after_ms` is set: then wait that long and connect again.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, Category: ErrorProtocol, GRPC: codes.InvalidArgument,
		Action: "Do not send the message again. `field` names what broke the rule.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_OUTPUT_TOO_LARGE, Category: ErrorProtocol, GRPC: codes.InvalidArgument,
		Action: "Do not send the output again. It is over the largest size a result carries, and the run failed.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_STALE_ASSIGNMENT, Category: ErrorProtocol, GRPC: codes.FailedPrecondition,
		Action: "Drop the call. Strait already gave it to another attempt or ended it.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_WORKER_ID_IN_USE, Category: ErrorProtocol, GRPC: codes.AlreadyExists,
		Action: "Stop. Give this worker its own `worker_id`.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_STREAM_STALLED, Category: ErrorProtocol, GRPC: codes.DeadlineExceeded, Reconnect: true,
		Action: "Connect again with backoff. Read the stream and send heartbeats while calls run.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_UNAVAILABLE, Category: ErrorUnavailable, GRPC: codes.Unavailable, Reconnect: true,
		Action: "Connect again with backoff, and report unfinished calls in `in_flight_tasks`.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_DRAINING, Category: ErrorUnavailable, GRPC: codes.Unavailable, Reconnect: true,
		Action: "Connect again. Another gateway takes the stream.",
	},
	{
		Code: workerv1.ErrorCode_ERROR_CODE_DISCONNECTED, Category: ErrorUnavailable, GRPC: codes.Unavailable, Reconnect: true,
		Action: "Connect again with backoff.",
	},
}

// Errors returns every error code, in the order of the .proto file.
func Errors() []ErrorInfo { return slices.Clone(errorTable) }

// Status returns the gRPC status that ends a stream for the reason in detail, with detail attached.
// The status code comes from the error list, so a code always travels with the same one.
func Status(detail *workerv1.ErrorDetail) (*status.Status, error) {
	i := slices.IndexFunc(errorTable, func(info ErrorInfo) bool { return info.Code == detail.GetCode() })
	if i < 0 {
		return nil, &FieldError{Field: "error.code", Reason: "is not in the error list"}
	}
	st, err := status.New(errorTable[i].GRPC, detail.GetMessage()).WithDetails(detail)
	if err != nil {
		return nil, fmt.Errorf("attach error detail: %w", err)
	}
	return st, nil
}
