// Package conformance drives one scripted worker session against a running Strait
// and reports the first message that differs from the script. The worker under test
// connects to a listener of the runner, which passes every message on to the real
// gateway and compares it on the way, so the same scripts judge the reference client
// of this package and an SDK in any language.
package conformance
