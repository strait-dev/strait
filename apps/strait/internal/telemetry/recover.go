package telemetry

import (
	"log/slog"
	"runtime/debug"
)

// RunRecovered runs one pass of a background task and survives its panic, which
// it logs with the stack. It reports whether fn panicked, so the caller can
// account for the work that pass held.
//
// A panic no goroutine recovers ends the process. A conc.WaitGroup holds it until
// Wait, and a pond pool puts it in the returned Task: a loop would be dead and a
// pool's task lost, and nothing would say so until the shutdown, if ever. Call
// this inside the loop, around one pass, so the next pass still runs.
func RunRecovered(task string, fn func()) (panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			slog.Error("background task panicked",
				"task", task,
				"panic", r,
				"stack", string(debug.Stack()))
		}
	}()
	fn()
	return false
}
