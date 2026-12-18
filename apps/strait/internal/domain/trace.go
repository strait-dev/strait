package domain

// traceparentLen is the length of a W3C traceparent of version 00: the version, 16 bytes of trace id,
// 8 bytes of span id and the flags, in hex with dashes between.
const traceparentLen = 55

// TraceID returns the trace id in a W3C traceparent of version 00, or "" when the text is not one. It
// is strict: upper case, an id of zeros, a flag the version does not define and any extra byte are refused, as
// the OpenTelemetry propagator does.
func TraceID(traceparent string) string {
	if len(traceparent) != traceparentLen || traceparent[:3] != "00-" || traceparent[35] != '-' || traceparent[52] != '-' {
		return ""
	}
	trace, span, flags := traceparent[3:35], traceparent[36:52], traceparent[53:]
	if !lowerHexID(trace) || !lowerHexID(span) || flags[0] != '0' || flags[1] < '0' || flags[1] > '3' {
		return ""
	}
	return trace
}

// RunTraceID returns the trace id a run was stored with, or "" when it has none.
func RunTraceID(metadata map[string]string) string {
	return TraceID(metadata[RunMetadataTraceParent])
}

// lowerHexID reports whether id is lower case hex and not all zeros.
func lowerHexID(id string) bool {
	zero := true
	for i := range len(id) {
		if !isLowerHex(id[i]) {
			return false
		}
		zero = zero && id[i] == '0'
	}
	return !zero
}

func isLowerHex(c byte) bool { return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' }
