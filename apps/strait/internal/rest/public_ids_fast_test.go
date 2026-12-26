package rest

import (
	"encoding/json"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
)

// fastAnswers is one value of each answer that publicAnswer writes without the walk, made by draw.
var fastAnswers = map[string]func(draw *answerDraw) any{
	"run":           func(draw *answerDraw) any { return draw.value(reflect.TypeFor[*Run]()) },
	"run value":     func(draw *answerDraw) any { return draw.value(reflect.TypeFor[Run]()) },
	"run summary":   func(draw *answerDraw) any { return draw.value(reflect.TypeFor[RunSummary]()) },
	"run list":      func(draw *answerDraw) any { return draw.runPage() },
	"run list page": func(draw *answerDraw) any { page := draw.runPage(); return &page },
}

// TestREST029_TheFastPathWritesWhatTheWalkWrites keeps the answers about runs byte for byte what the walk by
// reflection sends, and keeps the value that was answered unchanged: it may be a row that a cache keeps.
func TestREST029_TheFastPathWritesWhatTheWalkWrites(t *testing.T) {
	t.Parallel()
	for name, answer := range fastAnswers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for seed := range uint64(3000) {
				assertSameAnswer(t, answer(newAnswerDraw(seed)), seed)
			}
		})
	}
}

// TestREST029_TheFastPathKeepsANilRun keeps a nil run and a page with no rows as the walk sends them.
func TestREST029_TheFastPathKeepsANilRun(t *testing.T) {
	t.Parallel()
	const queued = domain.RunStateName("queued")
	for _, answer := range []any{
		(*Run)(nil),
		Run{Status: queued},
		RunSummary{Status: queued},
		Page[RunSummary]{},
		Page[RunSummary]{Data: []RunSummary{}},
		(*Page[RunSummary])(nil), &Page[RunSummary]{NextCursor: new("")},
		&Run{Status: queued, Job: &RunJobBlock{}, Pipeline: &RunPipelineBlock{}},
	} {
		assertSameAnswer(t, answer, 0)
	}
}

func FuzzREST029_TheFastPathWritesWhatTheWalkWrites(f *testing.F) {
	for seed := range uint64(16) {
		f.Add(seed, uint8(seed))
	}
	names := []string{"run", "run value", "run summary", "run list", "run list page"}
	f.Fuzz(func(t *testing.T, seed uint64, kind uint8) {
		answer := fastAnswers[names[int(kind)%len(names)]]
		assertSameAnswer(t, answer(newAnswerDraw(seed)), seed)
	})
}

func assertSameAnswer(t *testing.T, answer any, seed uint64) {
	t.Helper()
	before, err := json.Marshal(answer)
	require.NoError(t, err)
	walked, err := json.Marshal(walkedAnswer(answer))
	require.NoError(t, err)
	fast, err := json.Marshal(publicAnswer(answer))
	require.NoError(t, err)
	after, err := json.Marshal(answer)
	require.NoError(t, err)

	if !assert.Equal(t, string(walked), string(fast), "seed %d, %T", seed, answer) {
		t.FailNow()
	}
	assert.Equal(t, string(before), string(after), "seed %d: the answered value was written", seed)
}

// answerDraw fills a value of any type from a seed, with the texts an id field can hold.
type answerDraw struct {
	rand *rand.Rand
}

func newAnswerDraw(seed uint64) *answerDraw {
	return &answerDraw{rand: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

var drawnKinds = []domain.RunKind{
	domain.RunKindJob, domain.RunKindPipeline, domain.RunKindWorkflow, "", "schedule", "JOB",
}

// text is a text an id field may hold: a UUID of each version Strait mints or refuses, a public id, an actor, a
// cursor, or text that is none of these.
func (d *answerDraw) text() string {
	switch d.rand.IntN(14) {
	case 0:
		return ""
	case 1, 2, 3:
		return d.uuidV7().String()
	case 4:
		return uuid.New().String()
	case 5:
		return uuid.Nil.String()
	case 6:
		return publicid.Encode(domain.IDPrefixRun, d.uuidV7().String())
	case 7:
		return "apikey:" + d.uuidV7().String()
	case 8:
		return "run:" + d.uuidV7().String()
	case 9:
		return "user_2abc" + string(rune('a'+d.rand.IntN(26)))
	case 10:
		return d.cursor()
	case 11:
		return d.uuidV7().String() + ":" + string(rune('0'+d.rand.IntN(10)))
	case 12:
		return "not-an-id-" + d.uuidV7().String()[:35]
	default:
		return string(drawnKinds[d.rand.IntN(len(drawnKinds))])
	}
}

func (d *answerDraw) uuidV7() uuid.UUID {
	var id uuid.UUID
	for i := range id {
		id[i] = byte(d.rand.Uint32())
	}
	id[6] = id[6]&0x0f | 0x70
	id[8] = id[8]&0x3f | 0x80
	return id
}

func (d *answerDraw) cursor() string {
	at := time.Unix(d.rand.Int64N(4e9), d.rand.Int64N(1e9)).UTC()
	switch d.rand.IntN(4) {
	case 0:
		return domain.NewPageCursor(at, "").String()
	case 1:
		return "garbage"
	default:
		return domain.NewPageCursor(at, d.uuidV7().String()).String()
	}
}

func (d *answerDraw) runPage() Page[RunSummary] {
	var page Page[RunSummary]
	switch d.rand.IntN(5) {
	case 0:
	case 1:
		page.Data = []RunSummary{}
	default:
		for range 1 + d.rand.IntN(6) {
			page.Data = append(page.Data, reflect.ValueOf(d.value(reflect.TypeFor[RunSummary]())).Interface().(RunSummary))
		}
	}
	if d.rand.IntN(3) > 0 {
		cursor := d.text()
		if d.rand.IntN(2) == 0 {
			cursor = d.cursor()
		}
		page.NextCursor = &cursor
	}
	page.HasMore = d.rand.IntN(2) == 0
	return page
}

var (
	runKindType = reflect.TypeFor[domain.RunKind]()
	stateType   = reflect.TypeFor[domain.RunStateName]()
	rawJSONType = reflect.TypeFor[json.RawMessage]()
	timeType    = reflect.TypeFor[time.Time]()
)

// value is a value of t with every field drawn: nil and empty and full lists, maps and pointers.
func (d *answerDraw) value(t reflect.Type) any {
	v := reflect.New(t).Elem()
	d.fill(v, 0)
	return v.Interface()
}

func (d *answerDraw) fill(v reflect.Value, depth int) {
	t := v.Type()
	switch t {
	case runKindType:
		v.SetString(string(drawnKinds[d.rand.IntN(len(drawnKinds))]))
		return
	case stateType:
		states := domain.RunStatesOf(domain.RunKindJob)
		v.SetString(string(states[d.rand.IntN(len(states))]))
		return
	case rawJSONType:
		if d.rand.IntN(2) == 0 {
			v.SetBytes([]byte(`{"run_id":"` + d.uuidV7().String() + `"}`))
		}
		return
	case timeType:
		v.Set(reflect.ValueOf(time.Unix(d.rand.Int64N(4e9), d.rand.Int64N(1e9)).UTC()))
		return
	}
	switch t.Kind() {
	case reflect.String:
		v.SetString(d.text())
	case reflect.Bool:
		v.SetBool(d.rand.IntN(2) == 0)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(d.rand.Int64N(100) - 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(d.rand.Uint64N(100))
	case reflect.Float32, reflect.Float64:
		v.SetFloat(d.rand.Float64())
	case reflect.Pointer:
		if depth < 4 && d.rand.IntN(3) > 0 {
			item := reflect.New(t.Elem())
			d.fill(item.Elem(), depth+1)
			v.Set(item)
		}
	case reflect.Slice:
		switch d.rand.IntN(3) {
		case 0:
		case 1:
			v.Set(reflect.MakeSlice(t, 0, 0))
		default:
			items := reflect.MakeSlice(t, 1+d.rand.IntN(3), 3)
			for i := range items.Len() {
				d.fill(items.Index(i), depth+1)
			}
			v.Set(items)
		}
	case reflect.Map:
		if d.rand.IntN(3) > 0 {
			items := reflect.MakeMap(t)
			for range d.rand.IntN(3) {
				key, item := reflect.New(t.Key()).Elem(), reflect.New(t.Elem()).Elem()
				d.fill(key, depth+1)
				d.fill(item, depth+1)
				items.SetMapIndex(key, item)
			}
			v.Set(items)
		}
	case reflect.Struct:
		for i := range t.NumField() {
			if t.Field(i).IsExported() {
				d.fill(v.Field(i), depth+1)
			}
		}
	default:
	}
}

// benchRuns is a page of 50 runs as GET /v2/runs answers it, and one run as GET /v2/runs/{run_id} does.
func benchRuns() (Page[RunSummary], *Run) {
	draw := newAnswerDraw(7)
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	run := func(kind domain.RunKind) Run {
		started := at.Add(time.Second)
		return Run{
			ID: draw.uuidV7().String(), Kind: kind, ProjectID: draw.uuidV7().String(),
			EnvironmentID: draw.uuidV7().String(),
			Target:        RunTarget{Kind: kind, ID: draw.uuidV7().String(), Version: 3, VersionID: draw.uuidV7().String()},
			Status:        domain.RunStateName("completed"), ParentRunID: new(draw.uuidV7().String()),
			TriggeredBy: "api", CreatedBy: "apikey:" + draw.uuidV7().String(),
			Tags: map[string]string{"team": "billing"}, CreatedAt: at, StartedAt: &started, FinishedAt: &started,
			Attempt: 1, MaxAttempts: 3, DispatchMode: domain.ExecutionMode("http"), QueueName: "default",
			Job: &RunJobBlock{PipelineStepRunID: new(draw.uuidV7().String())},
		}
	}
	page := Page[RunSummary]{HasMore: true}
	for range 50 {
		page.Data = append(page.Data, RunSummary(run(domain.RunKindJob)))
	}
	last := page.Data[len(page.Data)-1]
	page.NextCursor = new(rowCursor(last.CreatedAt, last.ID))
	one := run(domain.RunKindJob)
	one.Payload = json.RawMessage(`{"order":42}`)
	return page, &one
}

func BenchmarkPublicAnswerRunList(b *testing.B) {
	page, _ := benchRuns()
	benchmarkPublicAnswer(b, page)
}

func BenchmarkPublicAnswerRun(b *testing.B) {
	_, run := benchRuns()
	benchmarkPublicAnswer(b, run)
}

// benchmarkPublicAnswer measures publicAnswer beside the walk by reflection, alone and with the encoding to JSON that
// follows it in respondJSON.
func benchmarkPublicAnswer(b *testing.B, answer any) {
	b.Helper()
	for name, write := range map[string]func(any) any{"fast": publicAnswer, "walk": walkedAnswer} {
		b.Run(name+"/rewrite", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = write(answer)
			}
		})
		b.Run(name+"/rewrite and encode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := json.Marshal(write(answer)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
