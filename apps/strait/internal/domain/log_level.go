package domain

import (
	"slices"
	"strings"
)

// logLevelAliases are other spellings of a level, which SDK callers write and
// older drain filters hold.
var logLevelAliases = map[string][]string{
	"info":  {"information", "informational"},
	"warn":  {"warning"},
	"error": {"err"},
}

// LogLevels returns the levels a log drain filter may name.
func LogLevels() []string { return []string{"debug", "info", "warn", "error"} }

// ParseLogLevel returns the level a name stands for, accepting any case. An
// alias is not a name.
func ParseLogLevel(name string) (string, bool) {
	level := strings.ToLower(name)
	if !slices.Contains(LogLevels(), level) {
		return "", false
	}
	return level, true
}

// LogLevelSpellings returns the lowercase spellings of a timeline entry's level
// that a filter name matches.
func LogLevelSpellings(name string) []string {
	level := strings.ToLower(name)
	return append([]string{level}, logLevelAliases[level]...)
}
