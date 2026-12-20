//go:build integration

package rest

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
)

// withRunControls serves the controls of runs on srv as cmd/strait does, with the store, the queue, the pipeline
// engine and the step callback the server was built with. A server that has no engine or no callback gets its own.
func withRunControls(tb testing.TB, srv *Server) *Server {
	tb.Helper()
	queries, ok := srv.store.(*store.Queries)
	require.True(tb, ok, "the server is on the real store")
	runQueue, ok := srv.queue.(*queue.PgQueQueue)
	require.True(tb, ok, "the server is on the real queue")
	engine, _ := srv.pipelineEngine.(*pipelines.PipelineEngine)
	if engine == nil {
		engine = pipelines.NewPipelineEngine(queries, runQueue, slog.New(slog.DiscardHandler))
		srv.pipelineEngine = engine
	}
	callback, _ := srv.pipelineCallback.(*pipelines.StepCallback)
	if callback == nil {
		callback = pipelines.NewStepCallback(queries, engine, slog.New(slog.DiscardHandler))
		srv.pipelineCallback = callback
	}
	require.NoError(tb, srv.SetRunControls(RunControlsDeps{Store: queries, Queue: runQueue, Engine: engine, Callback: callback}))
	return srv
}
