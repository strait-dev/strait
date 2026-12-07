package domain

import (
	"encoding/json"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/require"
)

// TestProperty_FSM_NoTerminalToTerminal verifies that no final state can move
// to another final state across random pairs.
func TestProperty_FSM_NoTerminalToTerminal(t *testing.T) {
	t.Parallel()

	finals := FinalRunStates()
	for range 2000 {
		from := finals[rand.IntN(len(finals))]
		to := finals[rand.IntN(len(finals))]

		require.Error(t, CheckRunMove(from, to))
	}
}

// TestProperty_HealthScore_AlwaysInRange verifies that HealthLevel returns a
// valid classification string for any HealthScore value in the float64 range.
func TestProperty_HealthScore_AlwaysInRange(t *testing.T) {
	t.Parallel()

	validLevels := map[string]bool{
		"unhealthy": true,
		"degraded":  true,
		"healthy":   true,
	}

	for range 2000 {
		// Generate scores across a wide range including negatives and values > 100.
		score := rand.Float64()*300 - 100
		h := &EndpointHealthScore{HealthScore: score}
		level := h.HealthLevel()
		require.True(t, validLevels[level])
	}
}

// TestProperty_Scope_WildcardAlwaysTrue verifies that a scopes list containing
// the wildcard "*" always grants access regardless of the required scope.
func TestProperty_Scope_WildcardAlwaysTrue(t *testing.T) {
	t.Parallel()

	// Generate random scope strings to ask for.
	charset := "abcdefghijklmnopqrstuvwxyz:_-."
	for range 2000 {
		length := rand.IntN(30) + 1
		buf := make([]byte, length)
		for j := range buf {
			buf[j] = charset[rand.IntN(len(charset))]
		}
		required := string(buf)
		require.True(t, HasScope([]string{ScopeAll}, required))
	}
}

// TestProperty_CronNextFireFuture verifies that parsing a valid cron expression
// always produces a next fire time strictly in the future.
func TestProperty_CronNextFireFuture(t *testing.T) {
	t.Parallel()

	// Build random but syntactically valid cron expressions.
	for range 1000 {
		minute := rand.IntN(60)
		hour := rand.IntN(24)
		dom := rand.IntN(28) + 1
		month := rand.IntN(12) + 1
		dow := rand.IntN(7)

		expr := ""
		switch rand.IntN(3) {
		case 0:
			expr = "* * * * *"
		case 1:
			expr = intToStr(minute) + " " + intToStr(hour) + " * * *"
		case 2:
			expr = intToStr(minute) + " " + intToStr(hour) + " " +
				intToStr(dom) + " " + intToStr(month) + " " + intToStr(dow)
		}

		parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
		schedule, err := parser.Parse(expr)
		if err != nil {
			// Skip invalid expressions (e.g., dom=31 + month=2).
			continue
		}

		now := time.Now()
		next := schedule.Next(now)
		require.True(t, next.After(now))
	}
}

// TestProperty_FSM_ValidTransitionsAreReflected verifies that CheckRunMove
// accepts every move NextRunStates declares.
func TestProperty_FSM_ValidTransitionsAreReflected(t *testing.T) {
	t.Parallel()

	for _, from := range RunStates() {
		for _, to := range NextRunStates(from) {
			require.NoError(t, CheckRunMove(from, to))
		}
	}
}

// TestProperty_HealthScore_BoundaryConsistency verifies that HealthLevel
// classifications are consistent with their documented thresholds across random
// scores: < 30 = unhealthy, 30-60 = degraded, > 60 = healthy.
func TestProperty_HealthScore_BoundaryConsistency(t *testing.T) {
	t.Parallel()

	for range 2000 {
		score := rand.Float64()*200 - 50
		h := &EndpointHealthScore{HealthScore: score}
		level := h.HealthLevel()

		switch {
		case score < 30:
			require.Equal(t, "unhealthy", level)
		case score <= 60:
			require.Equal(t, "degraded", level)
		default:
			require.Equal(t, "healthy", level)
		}
	}
}

// TestProperty_Scope_EmptyScopesGrantAll verifies that an empty scopes slice
// always returns true for backwards compatibility.
func TestProperty_Scope_EmptyScopesGrantAll(t *testing.T) {
	t.Parallel()

	charset := "abcdefghijklmnopqrstuvwxyz:_-."
	for range 1000 {
		length := rand.IntN(30) + 1
		buf := make([]byte, length)
		for j := range buf {
			buf[j] = charset[rand.IntN(len(charset))]
		}
		required := string(buf)
		require.True(t, HasScope([]string{}, required))
	}
}

// intToStr formats an int as a string without importing strconv in the test.
func intToStr(n int) string {
	return json.Number(intToJSON(n)).String()
}

func intToJSON(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
