package pgtuning

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
)

// Observed is a setting as the server holds it: the columns of pg_settings, and the value
// current_setting prints.
type Observed struct {
	Name string
	// Setting and Unit are the pg_settings columns; Unit is empty for a setting that has none.
	Setting string
	Unit    string
	// Shown is current_setting's text, such as "15min".
	Shown string
}

// Reader reads the named settings from a server. A server that lacks a setting leaves it out.
type Reader func(ctx context.Context, names []string) ([]Observed, error)

// Deviation is a setting whose value on the server differs from the recommendation.
type Deviation struct {
	Setting Setting
	// Got is the server's value as current_setting prints it.
	Got string
}

// Names returns the name of every recommended setting.
func Names() []string {
	recommended := Recommended()
	names := make([]string, len(recommended))
	for i, s := range recommended {
		names[i] = s.Name
	}
	return names
}

// Check returns the settings among observed that differ from the recommendation, in the order
// Recommended lists them. A setting that was not observed, such as one an older release does not
// have, cannot differ.
func Check(observed []Observed) []Deviation {
	byName := make(map[string]Observed, len(observed))
	for _, o := range observed {
		byName[o.Name] = o
	}
	var deviations []Deviation
	for _, s := range Recommended() {
		o, ok := byName[s.Name]
		if ok && !s.Matches(o.Setting, o.Unit) {
			deviations = append(deviations, Deviation{Setting: s, Got: o.Shown})
		}
	}
	return deviations
}

// Matches reports whether a server's value satisfies the setting. value and unit are as
// pg_settings holds them: setting and unit, with unit empty for a setting that has none.
func (s Setting) Matches(value, unit string) bool {
	got, ok := normalize(value, unit)
	if !ok {
		return false
	}
	want, ok := normalize(s.Value, "")
	if !ok {
		return false
	}
	switch s.Rule {
	case AtLeast:
		return got.number >= want.number
	case AtMost:
		return got.number <= want.number
	default:
		if got.equals(want) {
			return true
		}
		for _, also := range s.Also {
			if alt, ok := normalize(also, ""); ok && got.equals(alt) {
				return true
			}
		}
		return false
	}
}

// amount is a setting's value reduced to one unit: bytes for memory, milliseconds for time, the
// number itself for a count or a ratio, and the lower-cased text for a word.
type amount struct {
	number float64
	text   string
}

func (a amount) equals(b amount) bool {
	if a.text != "" || b.text != "" {
		return a.text == b.text
	}
	return a.number == b.number
}

var multipliers = map[string]float64{
	"B": 1, "kB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30, "TB": 1 << 40,
	"us": 0.001, "ms": 1, "s": 1000, "min": 60_000, "h": 3_600_000, "d": 86_400_000,
}

// normalize reduces value, written either as a bare number with the unit pg_settings reports for
// it (such as "32768" with "8kB") or with its own suffix (such as "15min"), to an amount.
func normalize(value, unit string) (amount, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return amount{}, false
	}
	split := strings.IndexFunc(value, func(r rune) bool { return (r < '0' || r > '9') && r != '.' })
	if split < 0 {
		n, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return amount{}, false
		}
		return amount{number: n * unitMultiplier(unit)}, true
	}
	n, err := strconv.ParseFloat(value[:split], 64)
	if err != nil || split == 0 {
		return amount{text: strings.ToLower(value)}, true
	}
	multiplier, known := multipliers[strings.TrimSpace(value[split:])]
	if !known {
		return amount{text: strings.ToLower(value)}, true
	}
	return amount{number: n * multiplier}, true
}

// unitMultiplier converts the unit pg_settings reports, which can carry a count such as "8kB",
// to the base unit of normalize.
func unitMultiplier(unit string) float64 {
	if unit == "" {
		return 1
	}
	split := strings.IndexFunc(unit, func(r rune) bool { return r < '0' || r > '9' })
	count := 1.0
	suffix := unit
	if split > 0 {
		count, _ = strconv.ParseFloat(unit[:split], 64)
		suffix = unit[split:]
	}
	if m, ok := multipliers[suffix]; ok {
		return count * m
	}
	return count
}

// Log reads the settings and logs what differs: one line per differing setting and one summary
// line. A failed read is logged and ignored, because the check never decides whether the server
// starts.
func Log(ctx context.Context, read Reader, logger *slog.Logger) {
	observed, err := read(ctx, Names())
	if err != nil {
		logger.WarnContext(ctx, "postgres settings check failed", "error", fmt.Errorf("read settings: %w", err))
		return
	}
	deviations := Check(observed)
	for _, d := range deviations {
		level := slog.LevelWarn
		if d.Setting.Level == Info {
			level = slog.LevelInfo
		}
		logger.Log(ctx, level, "postgres setting differs from the recommendation",
			"setting", d.Setting.Name,
			"value", d.Got,
			"recommended", d.Setting.Value,
			"rule", d.Setting.Rule.String(),
			"why", d.Setting.Why,
		)
	}
	logger.InfoContext(ctx, "postgres settings checked",
		"settings", len(observed),
		"differing", len(deviations),
	)
}

// String names the rule the way the guide words it.
func (r Rule) String() string {
	switch r {
	case AtLeast:
		return "at least"
	case AtMost:
		return "at most"
	default:
		return "equal"
	}
}
