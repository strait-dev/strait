package workers

import (
	"time"

	"strait/internal/dispatch/workertask"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// SignAssignmentForTest builds the assignment a gateway sends for task, signed with key.
func SignAssignmentForTest(key string, task store.GatewayTask, now time.Time) (*workerv1.TaskAssignment, error) {
	return assignmentSigner{jwtSigningKey: key}.assignment(task, now)
}

// JudgeResultForTest checks a result as the receive loop does and returns what is stored.
func JudgeResultForTest(tr *workerv1.TaskResult) (workertask.Result, *workerv1.ErrorDetail) {
	answer, refusal := judgeReport("w1", reportOfResult(tr))
	return answer.result(), refusal
}
