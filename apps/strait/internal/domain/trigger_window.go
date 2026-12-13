package domain

import "fmt"

// MaxTriggerWindowSecs is the longest a debounce or batch window may be, so a
// buffered trigger is due within a day of arriving.
const MaxTriggerWindowSecs = 24 * 60 * 60

// TriggerWindowError means a job asks for a debounce or batch window longer than
// MaxTriggerWindowSecs.
type TriggerWindowError struct {
	// Field is the job setting at fault.
	Field string `json:"field"`
	Secs  int    `json:"secs"`
}

// Error implements error.
func (e *TriggerWindowError) Error() string {
	return fmt.Sprintf("%s must not exceed %d (24 hours), got %d", e.Field, MaxTriggerWindowSecs, e.Secs)
}

// ErrorTag implements TaggedError.
func (e *TriggerWindowError) ErrorTag() string { return "TriggerWindowTooLong" }

// ErrorKind implements TaggedError.
func (e *TriggerWindowError) ErrorKind() ErrorKind { return ErrorKindInvalid }

// MarshalJSON implements json.Marshaler.
func (e *TriggerWindowError) MarshalJSON() ([]byte, error) {
	type fields TriggerWindowError
	return marshalTaggedError(e.ErrorTag(), (*fields)(e))
}

// UnmarshalJSON implements json.Unmarshaler.
func (e *TriggerWindowError) UnmarshalJSON(data []byte) error {
	type fields TriggerWindowError
	return unmarshalTaggedError(data, e.ErrorTag(), (*fields)(e), "field", "secs")
}

// ValidateTriggerWindows checks a job's debounce and batch windows.
func ValidateTriggerWindows(debounceSecs, batchSecs int) error {
	if debounceSecs > MaxTriggerWindowSecs {
		return &TriggerWindowError{Field: "debounce_window_secs", Secs: debounceSecs}
	}
	if batchSecs > MaxTriggerWindowSecs {
		return &TriggerWindowError{Field: "batch_window_secs", Secs: batchSecs}
	}
	return nil
}
