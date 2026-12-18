package debug_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/debug"
	"strait/internal/domain"
	"strait/internal/store"
)

// generator builds runs whose every customer-set string can hold a secret, and remembers the
// secrets it planted.
type generator struct {
	rng     *rand.Rand
	sealed  []crypto.Secret
	planted []string
}

func newGenerator(seed uint64) *generator {
	g := &generator{rng: rand.New(rand.NewPCG(seed, 0))}
	for range 3 {
		g.sealed = append(g.sealed, crypto.NewSecretString(g.chars("abcdefghijkmnpqrstuvwxyz%+/ \"<é", 10+g.rng.IntN(20))))
	}
	return g
}

func (g *generator) chars(alphabet string, n int) string {
	runes := []rune(alphabet)
	var b strings.Builder
	for range n {
		b.WriteRune(runes[g.rng.IntN(len(runes))])
	}
	return b.String()
}

func (g *generator) plant(secret string) string {
	g.planted = append(g.planted, secret)
	return secret
}

const (
	alnum = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	hexa  = "0123456789abcdef"
)

// secret is a text that holds one planted secret in one of the ways a run can hold it.
func (g *generator) secret() string {
	switch g.rng.IntN(14) {
	case 0:
		return g.plant("sk_live_" + g.chars(alnum, 24))
	case 1:
		return g.plant("whsec_" + g.chars(alnum, 32))
	case 2:
		return g.plant("esec_" + g.chars(hexa, 64))
	case 3:
		return g.plant("ghp_" + g.chars(alnum, 36))
	case 4:
		return g.plant("xoxb-" + g.chars(alnum, 30))
	case 5:
		return g.plant("ey" + g.chars(alnum, 30) + "." + g.chars(alnum, 20) + "." + g.chars(alnum, 20))
	case 6:
		return g.plant("AKIA" + g.chars("ABCDEFGHIJKLMNOP0123456789", 16))
	case 7:
		return g.plant("AIza" + g.chars(alnum, 35))
	case 8:
		return g.plant([]string{"strait_", "strait_support_"}[g.rng.IntN(2)] + g.chars(hexa, 64))
	case 9:
		return "-----BEGIN RSA PRIVATE KEY-----\n" + g.plant(g.chars(alnum, 64)) + "\n-----END RSA PRIVATE KEY-----"
	case 10:
		return "https://user:" + g.plant(g.chars(alnum, 12)) + "@api.example.com/v1?page=" +
			g.plant(g.chars(alnum, 12)) + "#" + g.plant(g.chars(alnum, 12))
	case 11:
		return "/callback?code=" + g.plant(g.chars(alnum, 16)) + "&state=" + g.plant(g.chars(alnum, 16))
	case 12:
		return "Authorization: Basic " + g.plant(base64.StdEncoding.EncodeToString([]byte(g.chars(alnum, 18))))
	default:
		return g.plant(string(g.sealed[g.rng.IntN(len(g.sealed))].Reveal()))
	}
}

func (g *generator) text() string {
	if g.rng.IntN(4) == 0 {
		return "plain " + g.chars(alnum, 5)
	}
	return "before " + g.secret() + "\nafter"
}

func (g *generator) value(depth int) any {
	switch n := g.rng.IntN(9); {
	case n < 2 && depth < 4:
		object := map[string]any{g.text(): g.value(depth + 1)}
		for i := range g.rng.IntN(4) {
			object[fmt.Sprintf("field%d", i)] = g.value(depth + 1)
		}
		return object
	case n < 4 && depth < 4:
		list := make([]any, g.rng.IntN(4))
		for i := range list {
			list[i] = g.value(depth + 1)
		}
		return list
	case n == 4:
		return map[string]any{
			"headers": map[string]any{"X-Custom": []any{g.plant(g.chars(alnum, 14))}},
			"Cookie":  g.plant(g.chars(alnum, 14)),
		}
	case n == 5 && depth < 4:
		nested, _ := json.Marshal(g.value(depth + 1))
		return string(nested)
	case n == 6:
		return g.rng.IntN(1000)
	case n == 7:
		return nil
	default:
		return g.text()
	}
}

func (g *generator) raw() json.RawMessage {
	raw, _ := json.Marshal(g.value(0))
	return raw
}

func (g *generator) bundle() *domain.DebugBundle {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := &domain.DebugBundle{
		Run: &domain.JobRun{
			ID: domain.NewIDString(), JobID: domain.NewIDString(), ProjectID: domain.NewIDString(),
			Status: domain.RunStateFailed, FailureReason: domain.FailureReasonJobError, Attempt: 2,
			Tags:     map[string]string{"team": g.text(), g.text(): "x"},
			Metadata: map[string]string{"note": g.text(), g.text(): "x"},
			Payload:  g.raw(), Result: g.raw(), Error: g.text(),
			DeclaredError:  &domain.DeclaredError{Type: g.text(), Message: g.text(), Data: g.raw()},
			TriggeredBy:    g.text(),
			IdempotencyKey: g.text(), ConcurrencyKey: g.text(), CreatedBy: g.text(), QueueName: g.text(),
			CreatedAt: at,
		},
		Events: make([]domain.RunEvent, g.rng.IntN(20)), Checkpoints: make([]domain.RunCheckpoint, g.rng.IntN(5)),
		Outputs: make([]domain.RunOutput, g.rng.IntN(5)), ResourceSnapshots: make([]domain.RunResourceSnapshot, g.rng.IntN(5)),
	}
	for i := range b.Events {
		b.Events[i] = domain.RunEvent{
			ID: domain.NewIDString(), RunID: b.Run.ID, Type: domain.EventType(g.text()), Level: g.text(),
			Message: g.text(), Data: g.raw(), CreatedAt: at.Add(time.Duration(i) * time.Second),
		}
	}
	for i := range b.Checkpoints {
		b.Checkpoints[i] = domain.RunCheckpoint{ID: domain.NewIDString(), RunID: b.Run.ID, Sequence: i, Source: g.text(), State: g.raw(), CreatedAt: at}
	}
	for i := range b.Outputs {
		b.Outputs[i] = domain.RunOutput{ID: domain.NewIDString(), RunID: b.Run.ID, OutputKey: g.text(), Schema: g.raw(), Value: g.raw(), CreatedAt: at}
	}
	g.addSteps(b, at)
	for i := range b.ResourceSnapshots {
		b.ResourceSnapshots[i] = domain.RunResourceSnapshot{ID: domain.NewIDString(), RunID: b.Run.ID, MemoryMB: float64(i), CreatedAt: at}
	}
	return b
}

// addSteps fills the parts that only some kinds of run have.
func (g *generator) addSteps(b *domain.DebugBundle, at time.Time) {
	b.PipelineRun = &domain.PipelineRun{
		ID: domain.NewIDString(), PipelineID: domain.NewIDString(), ProjectID: b.Run.ProjectID, Status: domain.WfStatusFailed,
		TriggeredBy: g.text(), Payload: g.raw(), Error: g.text(), Tags: map[string]string{g.text(): g.text()}, CreatedAt: at,
	}
	for i := range g.rng.IntN(5) {
		b.Attempts = append(b.Attempts, domain.RunAttempt{
			Attempt: i + 1, Outcome: "failed", WorkerID: g.text(), Error: g.text(), LateResult: g.raw(), StartedAt: at,
		})
		b.Steps = append(b.Steps, domain.WorkflowJournalStep{
			StepKey: domain.NewIDString(), Name: g.text(), Counter: i, Branch: g.text(), Kind: "run", State: "failed", DecidedBy: g.text(),
			Result: g.raw(), ResultRef: &domain.ValueRef{Key: g.text(), Size: 1, SHA256: g.chars(hexa, 64)},
			Error: &domain.DeclaredError{Type: g.text(), Message: g.text(), Data: g.raw()}, SavedAt: at,
		})
		b.StepRuns = append(b.StepRuns, domain.PipelineStepRun{
			ID: domain.NewIDString(), PipelineRunID: b.Run.ID, StepRef: g.text(), Status: domain.StepFailed,
			Output: g.raw(), Error: g.text(), CreatedAt: at,
		})
		b.StepDecisions = append(b.StepDecisions, domain.PipelineStepDecision{
			ID: domain.NewIDString(), PipelineRunID: b.Run.ID, StepRef: g.text(), DecisionType: g.text(), Decision: g.text(),
			Explanation: g.text(), Details: g.raw(), CreatedAt: at,
		})
	}
}

func (g *generator) policies() map[string]debug.Policy {
	return map[string]debug.Policy{
		"project":                 {Reader: debug.ReaderProject, Sealed: g.sealed, HiddenFields: []string{"field0", "field1.field2"}},
		"support":                 {Reader: debug.ReaderSupport, Sealed: g.sealed},
		"support, values allowed": {Reader: debug.ReaderSupport, ValuesAllowed: true, Sealed: g.sealed},
	}
}

// outputStrings lists every string of a JSON text, keys included, and the strings of JSON held in
// a string.
func outputStrings(t *testing.T, raw []byte) []string {
	t.Helper()
	var root any
	require.NoError(t, json.Unmarshal(raw, &root))
	var found []string
	var walk func(value any)
	walk = func(value any) {
		switch v := value.(type) {
		case string:
			found = append(found, v)
			var nested any
			if json.Unmarshal([]byte(v), &nested) == nil {
				walk(nested)
			}
		case []any:
			for _, item := range v {
				walk(item)
			}
		case map[string]any:
			for key, item := range v {
				found = append(found, key)
				walk(item)
			}
		}
	}
	walk(root)
	return found
}

func addSeeds(f *testing.F) {
	f.Helper()
	for seed := range uint64(60) {
		f.Add(seed)
	}
}

func FuzzRedactLetsNoSecretOut_DBG027(f *testing.F) {
	addSeeds(f)
	f.Fuzz(func(t *testing.T, seed uint64) {
		g := newGenerator(seed)
		bundle := g.bundle()
		for name, policy := range g.policies() {
			redactor, err := debug.NewRedactor(policy)
			require.NoError(t, err)
			redacted, err := debug.Redact(redactor, bundle)
			require.NoError(t, err)
			raw, err := json.Marshal(redacted)
			require.NoError(t, err)

			for _, out := range outputStrings(t, raw) {
				for _, secret := range g.planted {
					if strings.Contains(out, secret) {
						t.Fatalf("DBG-027 %s reader: %q holds the secret %q", name, out, secret)
					}
				}
				for _, shape := range crypto.SecretShapes() {
					if shape.Pattern.MatchString(out) {
						t.Fatalf("DBG-027 %s reader: %q has the shape %s", name, out, shape.Name)
					}
				}
			}
		}
	})
}

func FuzzRedactKeepsCountsAndOrder_DBG028(f *testing.F) {
	addSeeds(f)
	f.Fuzz(func(t *testing.T, seed uint64) {
		g := newGenerator(seed)
		bundle := g.bundle()
		before, err := json.Marshal(bundle)
		require.NoError(t, err)

		for name, policy := range g.policies() {
			redactor, err := debug.NewRedactor(policy)
			require.NoError(t, err)
			redacted, err := debug.Redact(redactor, bundle)
			require.NoError(t, err)

			assert.Equal(t, bundle.Run.ID, redacted.Run.ID, name)
			assert.Equal(t, bundle.Run.Status, redacted.Run.Status, name)
			assert.Equal(t, bundle.Run.FailureReason, redacted.Run.FailureReason, name)
			assert.Len(t, redacted.Run.Tags, len(bundle.Run.Tags), name)
			assert.Len(t, redacted.Run.Metadata, len(bundle.Run.Metadata), name)
			require.Len(t, redacted.Events, len(bundle.Events), name)
			for i := range bundle.Events {
				assert.Equal(t, bundle.Events[i].ID, redacted.Events[i].ID, name)
				assert.Equal(t, bundle.Events[i].CreatedAt, redacted.Events[i].CreatedAt, name)
			}
			require.Len(t, redacted.Checkpoints, len(bundle.Checkpoints), name)
			for i, checkpoint := range bundle.Checkpoints {
				assert.Equal(t, checkpoint.ID, redacted.Checkpoints[i].ID, name)
				assert.Equal(t, checkpoint.Sequence, redacted.Checkpoints[i].Sequence, name)
			}
			require.Len(t, redacted.Outputs, len(bundle.Outputs), name)
			for i, output := range bundle.Outputs {
				assert.Equal(t, output.ID, redacted.Outputs[i].ID, name)
			}
			require.Len(t, redacted.Attempts, len(bundle.Attempts), name)
			require.Len(t, redacted.Steps, len(bundle.Steps), name)
			require.Len(t, redacted.StepRuns, len(bundle.StepRuns), name)
			require.Len(t, redacted.StepDecisions, len(bundle.StepDecisions), name)
			for i := range bundle.Steps {
				assert.Equal(t, bundle.Attempts[i].Attempt, redacted.Attempts[i].Attempt, name)
				assert.Equal(t, bundle.Attempts[i].Outcome, redacted.Attempts[i].Outcome, name)
				assert.Equal(t, bundle.Steps[i].Counter, redacted.Steps[i].Counter, name)
				assert.Equal(t, bundle.Steps[i].State, redacted.Steps[i].State, name)
				assert.Equal(t, bundle.StepRuns[i].ID, redacted.StepRuns[i].ID, name)
				assert.Equal(t, bundle.StepRuns[i].Status, redacted.StepRuns[i].Status, name)
				assert.Equal(t, bundle.StepDecisions[i].ID, redacted.StepDecisions[i].ID, name)
			}
			assert.Equal(t, bundle.ResourceSnapshots, redacted.ResourceSnapshots, name)
		}

		after, err := json.Marshal(bundle)
		require.NoError(t, err)
		assert.Equal(t, string(before), string(after), "the bundle passed in is not changed")
	})
}
