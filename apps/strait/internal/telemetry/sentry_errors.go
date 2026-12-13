package telemetry

import (
	"reflect"

	"github.com/getsentry/sentry-go"
)

const (
	// SentryTagErrorType is the Go type name of the first typed error in the
	// chain, found past any fmt.Errorf wrappers. It groups and filters events
	// by what failed, not by message text.
	SentryTagErrorType = "error_type"
	// SentryContextError is the event context holding the unwrap chain.
	SentryContextError = "error"
	// SentryContextErrorChain lists the type of every error in the unwrap
	// chain, outermost first, so errors.Is and errors.As targets can be read
	// from the event.
	SentryContextErrorChain = "chain"

	maxErrorChainDepth = 16
)

// ApplySentryErrorTags records the typed error and the unwrap chain of the
// event's error. Tags already set by the capture site win.
func ApplySentryErrorTags(event *sentry.Event, hint *sentry.EventHint) {
	if event == nil {
		return
	}
	err := eventError(event, hint)
	if err == nil {
		return
	}
	chain := errorTypeChain(err)
	if len(chain) == 0 {
		return
	}
	if event.Tags == nil {
		event.Tags = map[string]string{}
	}
	if _, ok := event.Tags[SentryTagErrorType]; !ok {
		event.Tags[SentryTagErrorType] = firstTypedError(chain)
	}
	if event.Contexts == nil {
		event.Contexts = map[string]sentry.Context{}
	}
	if _, ok := event.Contexts[SentryContextError]; !ok {
		event.Contexts[SentryContextError] = sentry.Context{SentryContextErrorChain: chain}
	}
}

// errorTypeChain returns the Go type of each error reachable by Unwrap, taking
// the first branch of a joined error, up to maxErrorChainDepth.
func errorTypeChain(err error) []string {
	var chain []string
	for err != nil && len(chain) < maxErrorChainDepth {
		chain = append(chain, errorTypeName(err))
		switch u := err.(type) { //nolint:errorlint // walking the chain by hand is the point
		case interface{ Unwrap() error }:
			err = u.Unwrap()
		case interface{ Unwrap() []error }:
			errs := u.Unwrap()
			if len(errs) == 0 {
				return chain
			}
			err = errs[0]
		default:
			return chain
		}
	}
	return chain
}

func errorTypeName(err error) string {
	return reflect.TypeOf(err).String()
}

// firstTypedError returns the first chain entry that is not a standard-library
// wrapper or a plain errors.New value.
func firstTypedError(chain []string) string {
	for _, name := range chain {
		switch name {
		case "*fmt.wrapError", "*fmt.wrapErrors", "*errors.joinError", "*errors.errorString":
			continue
		}
		return name
	}
	return chain[len(chain)-1]
}
