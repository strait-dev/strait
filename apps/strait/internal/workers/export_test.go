package workers

import (
	"time"

	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// SignAssignmentForTest builds the assignment a gateway sends for task, signed with key.
func SignAssignmentForTest(key string, task store.GatewayTask, now time.Time) (*workerv1.TaskAssignment, error) {
	return assignmentSigner{jwtSigningKey: key}.assignment(task, now)
}

// JudgeResultForTest checks a result as the receive loop does and rewrites it to what is stored.
func JudgeResultForTest(tr *workerv1.TaskResult) *workerv1.ErrorDetail {
	return judgeResult("w1", "task_result", tr)
}
