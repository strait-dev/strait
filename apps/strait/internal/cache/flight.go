package cache

import (
	"context"
	"fmt"

	"golang.org/x/sync/singleflight"
)

// abandonedLoadError is the failure of a load whose own caller gave up.
type abandonedLoadError struct{ error }

func (e abandonedLoadError) Unwrap() error { return e.error }

// LoadOnce runs load once for the callers that ask for key while it runs. The load
// runs on the context of the caller that started it. When that caller gives up, the
// others do not fail with it: one of them starts the load again on its own context.
func LoadOnce[T any](
	ctx context.Context, group *singleflight.Group, key string, load func(context.Context) (T, error),
) (T, error) {
	var zero T
	for {
		loaded, err, _ := group.Do(key, func() (any, error) {
			value, err := load(ctx)
			if err != nil && ctx.Err() != nil {
				return nil, abandonedLoadError{err}
			}
			return value, err
		})
		if err == nil {
			value, ok := loaded.(T)
			if !ok {
				return zero, fmt.Errorf("shared load of %s returned a %T", key, loaded)
			}
			return value, nil
		}
		abandoned, ok := err.(abandonedLoadError) //nolint:errorlint // Only this function makes one, and it wraps nothing around it.
		if !ok {
			return zero, err
		}
		if ctx.Err() != nil {
			return zero, abandoned.error
		}
	}
}
