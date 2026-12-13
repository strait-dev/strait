package domain

import "errors"

// ErrRunCanceled is the cause of a call context that was ended because its run
// was canceled.
var ErrRunCanceled = errors.New("run canceled")
