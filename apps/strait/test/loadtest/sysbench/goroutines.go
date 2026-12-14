package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"

	"github.com/leonardomso/tick"
)

// each calls f for every index below n, at most limit calls at once, and waits for them. Every
// call starts, also after the end of ctx, so f counts each one. An error means that a call
// panicked: the step has lost load and its figures say nothing.
func each(ctx context.Context, limit tick.Limit, name string, n int, f func(i int)) error {
	return tick.ForEachIndex(context.WithoutCancel(ctx), limit, name, n, func(_ context.Context, i int) error {
		f(i)
		return nil
	})
}

// together runs the parts of one load side by side and waits for them.
func together(ctx context.Context, name string, parts ...func()) error {
	return each(ctx, tick.NoLimit, name, len(parts), func(i int) { parts[i]() })
}

// serve answers on listener until srv is closed. A server that stops before that is named in
// the log, because the runs it no longer answers look like a fault of the server under test.
func serve(name string, srv *http.Server, listener net.Listener) {
	go func() {
		if err := srv.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Printf("%s stopped: %v", name, err)
		}
	}()
}
