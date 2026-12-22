package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A setting that only means something above zero is refused at the start, naming
// the variable. The alternative is a process that runs on another value than the
// one its operator wrote.
func TestLoad_RefusesValuesThatCannotMeanAnything_CFG013(t *testing.T) {
	for name, value := range map[string]string{
		"RUN_RETENTION_SHORT":             "-24h",
		"EVENT_TRIGGER_RETENTION":         "-24h",
		"PIPELINE_RETENTION":              "-24h",
		"RATE_LIMIT_WINDOW":               "-1m",
		"TRIGGER_RATE_LIMIT_WINDOW":       "-1m",
		"MAX_REQUEST_BODY_SIZE":           "-1",
		"DB_TRANSACTION_TIMEOUT":          "-1s",
		"DEBOUNCE_POLLER_INTERVAL":        "-1s",
		"BATCH_FLUSH_INTERVAL":            "-1s",
		"PARTITION_RECLAIM_SAFETY_MONTHS": "-1",
	} {
		t.Run(name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(name, value)

			_, err := LoadForMode("")

			require.Error(t, err)
			assert.Contains(t, err.Error(), name)
		})
	}
}

// checkedElsewhere lists the numbers tagged min:"none", each with the check it has instead.
var checkedElsewhere = map[string]string{
	"PORT":                                     "a port from 1 to 65535, for every mode",
	"OPS_PORT":                                 "a port, in the modes that open the listener",
	"GRPC_PORT":                                "a port, while GRPC_ENABLED is true",
	"STRAIT_PROFILING_MANAGEMENT_PORT":         "a port, while the listener is on",
	"SENTRY_MAX_BREADCRUMBS":                   "the docs say a negative value turns breadcrumbs off",
	"WORKER_COMPLETION_WINDOW":                 "a range",
	"DB_BACKPRESSURE_OCCUPANCY_THRESHOLD":      "a range",
	"DB_BACKPRESSURE_READ_OCCUPANCY_THRESHOLD": "a range",
	"DB_BACKPRESSURE_MAX_WAIT":                 "a range",
	"CRON_FIRE_WORKERS":                        "a range",
	"OUTBOX_RELAY_BATCH_SIZE":                  "a range",
}

// numberSettings lists the settings that are a number or a duration.
func numberSettings() []reflect.StructField {
	var fields []reflect.StructField
	for _, field := range configFields() {
		if _, ok := numberOf(reflect.Zero(field.Type)); ok {
			fields = append(fields, field)
		}
	}
	return fields
}

// settingText writes number as an operator would.
func settingText(field reflect.StructField, number int64) string {
	if field.Type == reflect.TypeFor[time.Duration]() {
		return time.Duration(number * int64(time.Second)).String()
	}
	return strconv.FormatInt(number, 10)
}

// Every number and duration is refused below its least value, zero included when zero has no
// meaning, and the error names the variable and what it takes.
func TestCFG120_EveryNumberIsRefusedBelowItsLeastValue(t *testing.T) {
	for _, field := range numberSettings() {
		name, least := field.Tag.Get("env"), field.Tag.Get("min")
		if least == minElsewhere {
			continue
		}
		refused := []int64{-1}
		if least != "0" {
			refused = append(refused, 0)
		}
		for _, number := range refused {
			t.Run(fmt.Sprintf("%s=%d", name, number), func(t *testing.T) {
				setRequiredEnv(t)
				t.Setenv(name, settingText(field, number))

				_, err := LoadForMode("")

				require.Error(t, err)
				assert.Regexp(t, regexp.QuoteMeta(name)+`:? must be (> 0|>= \d+|between \d+ and \d+)`, err.Error())
			})
		}
	}
}

// Zero loads where it has a meaning, and the docs say which. The pool of tokens is the one zero
// that needs another setting next to it.
func TestCFG121_ZeroLoadsWhereTheDocsGiveItAMeaning(t *testing.T) {
	docs, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "configuration", "environment-variables.mdx"))
	require.NoError(t, err)

	for _, field := range numberSettings() {
		if field.Tag.Get("min") != "0" {
			continue
		}
		name := field.Tag.Get("env")
		t.Run(name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(name, "0")
			if name == "BACKPRESSURE_DEFAULT_MAX_TOKENS" {
				t.Setenv("BACKPRESSURE_ENABLED", "false")
			}

			_, err := LoadForMode("")

			require.NoError(t, err)
			row := regexp.MustCompile("(?m)^\\| `" + name + "` \\|[^|]*\\|(.*)$").FindSubmatch(docs)
			require.NotNil(t, row, "%s has no row in the docs", name)
			assert.Regexp(t, "`0`|`0\\.0`|above zero", string(row[1]), "the row of %s does not say what 0 does", name)
		})
	}
}

// A number with no check here has one somewhere else, with a reason.
func TestCFG121_NumbersCheckedElsewhere(t *testing.T) {
	t.Parallel()

	found := map[string]bool{}
	for _, field := range numberSettings() {
		name, least := field.Tag.Get("env"), field.Tag.Get("min")
		switch least {
		case minElsewhere:
			found[name] = true
			assert.Contains(t, checkedElsewhere, name, "min:%q needs a reason", minElsewhere)
		case "":
		default:
			_, err := strconv.ParseFloat(least, 64)
			require.NoError(t, err, "the min tag of %s", name)
		}
	}
	for name := range checkedElsewhere {
		assert.True(t, found[name], "%s is listed and is not tagged min:%q", name, minElsewhere)
	}
}
