//go:build integration && !crash

package approvals_test

const crashChildEnv = "STRAIT_APPROVALS_CRASH_CHILD"

func runCrashChild(string) {}
