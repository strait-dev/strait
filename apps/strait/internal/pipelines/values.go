package pipelines

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/leonardomso/tick"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	storepkg "strait/internal/store"
)

// A step output over domain.InlineValueLimit is kept in object storage, and its row holds a reference.
//
// A transition never talks to object storage: it holds the locks of its pipeline runs. One that needs
// the bytes of a value, or has to store some, notes what it wants and gives up with errValuesWanted.
// The transaction rolls back, the values are loaded and uploaded with nothing held, and the transition
// runs again with them in hand. The references are written and taken by the transaction that commits. An
// upload that no transition takes has no owner, and the sweep of big values deletes it.

const (
	// valueTimeout bounds the loads and uploads between two tries of a transition.
	valueTimeout = 10 * time.Second
	// valuePause is how long nothing is asked of object storage after it did not answer in time, so that
	// the timers, which one process fires one batch at a time, do not all wait for it.
	valuePause = 30 * time.Second
	// valueRounds bounds how often one transition asks for more values.
	valueRounds = 64
	// valueParallel bounds the values moved at a time for one transition. Each may be domain.MaxValueSize.
	valueParallel = 4
)

var (
	// errValuesWanted ends a try of a transition that noted the values it needs.
	errValuesWanted = errors.New("pipeline transition: values have to be moved first")
	// errValuesAlone ends a transition of many step ends that needs values. Each end is recorded alone then.
	errValuesAlone = errors.New("pipeline transition: an end in the group needs a large value")
	errValueRounds = errors.New("pipeline transition: it keeps asking for more values")
	errValuePause  = errors.New("object storage did not answer in time a moment ago")
)

// Values keeps the step outputs and payloads that are too large for a row.
type Values interface {
	// Load returns a value that reader uploaded or refers to.
	Load(ctx context.Context, reader storepkg.ValueOwner, ref domain.ValueRef) ([]byte, error)
	// Save stores data as a value of run, which may not exist yet.
	Save(ctx context.Context, run storepkg.ValueOwner, data []byte) (domain.ValueRef, error)
}

// valueKeeper is the object storage of an engine. A nil one stands for a server without it.
type valueKeeper struct {
	values Values
	logger *slog.Logger
	// pausedUntil is the Unix time in nanoseconds before which object storage is left alone.
	pausedUntil atomic.Int64
}

// WithValues makes the engine keep large step outputs and payloads in values. Without it they stay in
// the database, and a step whose output is a reference cannot be read.
func (e *PipelineEngine) WithValues(values Values) *PipelineEngine {
	e.keeper = &valueKeeper{values: values, logger: e.logger}
	return e
}

func (k *valueKeeper) paused() bool { return time.Now().UnixNano() < k.pausedUntil.Load() }

// noteTimeout pauses object storage when the deadline of ctx, which is of the values alone, has passed.
func (k *valueKeeper) noteTimeout(ctx, caller context.Context) {
	if ctx.Err() != nil && caller.Err() == nil {
		k.pausedUntil.Store(time.Now().Add(valuePause).UnixNano())
	}
}

// savedValue is an upload of this transition, or the note that the data stays in the row.
type savedValue struct {
	runID string
	ref   *domain.ValueRef
}

// valueSlot names data to store by its content, because a transition that runs again makes new ids. run is empty
// for the payload of a job run the transition creates.
type valueSlot struct {
	run string
	sum [sha256.Size]byte
}

type wantedLoad struct {
	reader storepkg.ValueOwner
	ref    domain.ValueRef
}

type wantedSave struct {
	slot  valueSlot
	owner storepkg.ValueOwner
	data  json.RawMessage
}

// valueSession holds the values of one transition over its tries. A nil one, and one without a keeper,
// keeps everything in the rows. It is used by one goroutine at a time.
type valueSession struct {
	keeper *valueKeeper
	// together marks a transition of several step ends, which never waits for object storage.
	together bool
	rounds   int

	loaded map[string]json.RawMessage
	saved  map[valueSlot][]savedValue

	// What follows belongs to one try.
	readers map[string]storepkg.ValueOwner
	used    map[valueSlot]int
	loads   map[string]wantedLoad
	saves   []wantedSave
}

func newValueSession(keeper *valueKeeper, together bool) *valueSession {
	return &valueSession{keeper: keeper, together: together}
}

// begin starts a try of the transition.
func (v *valueSession) begin() {
	v.readers, v.used, v.loads, v.saves = nil, nil, nil, nil
}

// wanted returns errValuesWanted when this try asked for a value that is not in hand.
func (v *valueSession) wanted() error {
	if v == nil || len(v.loads) == 0 && len(v.saves) == 0 {
		return nil
	}
	return errValuesWanted
}

// readThrough says that the value the step stepRunID takes in this try is read as from: its own
// reference is not committed yet.
func (v *valueSession) readThrough(stepRunID string, from storepkg.ValueOwner) {
	if v == nil {
		return
	}
	if v.readers == nil {
		v.readers = make(map[string]storepkg.ValueOwner)
	}
	v.readers[stepRunID] = from
}

// output is the output of a step run or an undo step: inline, or the value of ref. It returns false
// when the value has to be loaded first.
func (v *valueSession) output(projectID, stepRunID string, inline json.RawMessage, ref *domain.ValueRef) (data json.RawMessage, ok bool, err error) {
	if ref == nil {
		return inline, true, nil
	}
	reader := storepkg.StepValueOwner(projectID, stepRunID)
	if v != nil {
		if from, ok := v.readers[stepRunID]; ok {
			reader = from
		}
	}
	return v.load(reader, *ref)
}

// load is the JSON document of a value that reader may read, or false when it has to be loaded first.
func (v *valueSession) load(reader storepkg.ValueOwner, ref domain.ValueRef) (data json.RawMessage, ok bool, err error) {
	if v == nil || v.keeper == nil {
		return nil, false, fmt.Errorf("read value %s: %w", ref.Key, storepkg.ErrBlobStoreNotConfigured)
	}
	if data, ok := v.loaded[ref.Key]; ok {
		return data, true, nil
	}
	if v.loads == nil {
		v.loads = make(map[string]wantedLoad)
	}
	v.loads[ref.Key] = wantedLoad{reader: reader, ref: ref}
	return nil, false, nil
}

// large reports whether data goes to object storage: it is over the limit of a row, or it came from
// object storage in part and jsonb cannot hold it.
func (v *valueSession) large(data json.RawMessage) bool {
	if v == nil || v.keeper == nil || len(data) > domain.MaxValueSize {
		return false
	}
	return len(data) > domain.InlineValueLimit ||
		len(v.loaded) > 0 && len(data) > 0 && domain.CheckStorableJSON(data) != nil
}

// saveFor stores data as a value of run when it is large. It returns the reference, nil for data that stays
// in the row, or false when the upload has to be made first.
func (v *valueSession) saveFor(run storepkg.ValueOwner, data json.RawMessage) (*domain.ValueRef, bool) {
	if !v.large(data) {
		return nil, true
	}
	slot := valueSlot{run: run.ID, sum: sha256.Sum256(data)}
	if saved := v.saved[slot]; len(saved) > 0 {
		return saved[0].ref, true
	}
	v.saves = append(v.saves, wantedSave{slot: slot, owner: run, data: data})
	return nil, false
}

// savePayload moves the payload of a job run that the transition is about to create to object storage when
// it is large, and gives the run the id the value was uploaded for. It returns false when the upload has
// to be made first. Two runs with the same payload have a value each.
func (v *valueSession) savePayload(run *domain.JobRun) bool {
	if !v.large(run.Payload) {
		return true
	}
	slot := valueSlot{sum: sha256.Sum256(run.Payload)}
	at := v.used[slot]
	if v.used == nil {
		v.used = make(map[valueSlot]int)
	}
	v.used[slot]++
	if saved := v.saved[slot]; at < len(saved) {
		if saved[at].ref != nil {
			run.ID, run.Payload, run.PayloadRef = saved[at].runID, nil, saved[at].ref
		}
		return true
	}
	owner := storepkg.RunValueOwner(run.ProjectID, uuid.Must(uuid.NewV7()).String())
	v.saves = append(v.saves, wantedSave{slot: slot, owner: owner, data: run.Payload})
	return false
}

// prepare loads and uploads what the last try asked for. No transaction is held.
func (v *valueSession) prepare(ctx context.Context) error {
	if v.together {
		return errValuesAlone
	}
	v.rounds++
	if v.rounds > valueRounds {
		return errValueRounds
	}
	moveCtx, cancel := context.WithTimeout(ctx, valueTimeout)
	defer cancel()
	defer v.keeper.noteTimeout(moveCtx, ctx)

	loads := make([]wantedLoad, 0, len(v.loads))
	for _, load := range v.loads {
		loads = append(loads, load)
	}
	loaded, err := tick.Map(moveCtx, valueParallel, "load-step-values", loads, v.keeper.load)
	if err != nil {
		return fmt.Errorf("load step outputs: %w", err)
	}
	saved, err := tick.Map(moveCtx, valueParallel, "store-step-values", v.saves, func(moveCtx context.Context, save wantedSave) (savedValue, error) {
		return v.keeper.save(moveCtx, ctx, save)
	})
	if err != nil {
		return fmt.Errorf("store step values: %w", err)
	}
	if v.loaded == nil {
		v.loaded = make(map[string]json.RawMessage, len(loads)+len(saved))
	}
	if v.saved == nil {
		v.saved = make(map[valueSlot][]savedValue, len(saved))
	}
	for i := range loads {
		v.loaded[loads[i].ref.Key] = loaded[i]
	}
	for i := range saved {
		slot := v.saves[i].slot
		v.saved[slot] = append(v.saved[slot], saved[i])
		if ref := saved[i].ref; ref != nil {
			v.loaded[ref.Key] = v.saves[i].data
		}
	}
	crashpoint.Hit(crashpoint.PipelineAfterValuesMoved)
	return nil
}

func (k *valueKeeper) load(ctx context.Context, load wantedLoad) (json.RawMessage, error) {
	if k.paused() {
		return nil, &storepkg.BigValueUnavailableError{Key: load.ref.Key, Err: errValuePause}
	}
	data, err := k.values.Load(ctx, load.reader, load.ref)
	if err != nil {
		return nil, err
	}
	return asDocument(data)
}

// save uploads data. Data that object storage does not take stays in the row, as on a server without
// it, unless the row cannot hold it or the caller gave up.
func (k *valueKeeper) save(ctx, caller context.Context, save wantedSave) (savedValue, error) {
	var ref domain.ValueRef
	var err error
	if k.paused() {
		err = &storepkg.BigValueUnavailableError{Err: errValuePause}
	} else {
		ref, err = k.values.Save(ctx, save.owner, save.data)
	}
	if err == nil {
		return savedValue{runID: save.owner.ID, ref: &ref}, nil
	}
	if caller.Err() != nil || domain.CheckStorableJSON(save.data) != nil {
		return savedValue{}, err
	}
	k.logger.WarnContext(ctx, "large pipeline value kept in the database: object storage did not take it",
		"size", len(save.data), "error", err)
	return savedValue{}, nil
}

// asDocument is a value as a JSON document. Bytes that are none become a JSON string, as the answer of an
// endpoint does.
func asDocument(data []byte) (json.RawMessage, error) {
	if utf8.Valid(data) && json.Valid(data) {
		return data, nil
	}
	encoded, err := json.Marshal(string(data))
	if err != nil {
		return nil, fmt.Errorf("encode value: %w", err)
	}
	return encoded, nil
}

// storageDown reports an error of object storage that may pass.
func storageDown(err error) bool {
	_, unavailable := errors.AsType[*storepkg.BigValueUnavailableError](err)
	return unavailable && !errors.Is(err, storepkg.ErrBlobNotFound)
}
