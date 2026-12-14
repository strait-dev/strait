package workers

import (
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// refuse returns the status that ends a stream for the reason in detail. The
// detail is what a worker acts on; the status code follows from it.
func refuse(detail *workerv1.ErrorDetail) error {
	st, err := protocol.Status(detail)
	if err != nil {
		// Only a code that is missing from the error list gets here.
		return status.Error(codes.Internal, detail.GetMessage())
	}
	return st.Err()
}

func refusef(code workerv1.ErrorCode, format string, args ...any) error {
	return refuse(&workerv1.ErrorDetail{Code: code, Message: fmt.Sprintf(format, args...)})
}

// refuseRegistration refuses a registration whose field breaks a rule. The message
// names the rule, never the value.
func refuseRegistration(field, format string, args ...any) error {
	return refuse(&workerv1.ErrorDetail{
		Code: workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, Field: "registration." + field, Message: fmt.Sprintf(format, args...),
	})
}

func refuseFor(retryAfter time.Duration, code workerv1.ErrorCode, format string, args ...any) error {
	return refuse(&workerv1.ErrorDetail{
		Code: code, Message: fmt.Sprintf(format, args...), RetryAfterMs: retryAfter.Milliseconds(),
	})
}
