package workflowclient

import (
	"context"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// saveItem is one step that waits to be saved. A save request takes several of them.
type saveItem struct {
	step *StepWrite
	// raw is the step as encode wrote it. The request is built from it, so a step is encoded once.
	raw   []byte
	size  int
	wait  bool // the step opens a wait
	taken bool
	done  chan saveDone
}

type saveDone struct {
	row *Row
	err error
}

// The overhead of a save request around its steps, with room for met and seen.
const saveEnvelopeBytes = 64

// saveBody writes a SaveRequest of met, seen and steps already written, with the bytes encode writes for it: the
// fields in their order, met and seen left out when zero as omitzero leaves them. Each step was encoded when it was
// saved, to know its size, and is not encoded again.
func saveBody(met *int, seen int, steps [][]byte) []byte {
	size := saveEnvelopeBytes
	for _, step := range steps {
		size += len(step) + 1
	}
	body := make([]byte, 0, size)
	body = append(body, '{')
	if met != nil {
		body = strconv.AppendInt(append(body, `"met":`...), int64(*met), 10)
		body = append(body, ',')
	}
	if seen != 0 {
		body = strconv.AppendInt(append(body, `"seen":`...), int64(seen), 10)
		body = append(body, ',')
	}
	body = append(body, `"steps":[`...)
	for i, step := range steps {
		if i > 0 {
			body = append(body, ',')
		}
		body = append(body, step...)
	}
	return append(body, "]}"...)
}

// save saves one step and returns the row as it is in the journal now. The branch goes on with
// that row, not with what it sent. Saves of branches that end together go in one request; the first
// save of a call goes alone, and at most maxSavesInFlight are without an answer.
func (cs *callState) save(step *StepWrite) (*Row, error) {
	raw, err := encode(step)
	if err != nil {
		return nil, notJSON(err)
	}
	item := &saveItem{step: step, raw: raw, size: len(raw) + 1, wait: step.State == stateWaiting, done: make(chan saveDone, 1)}
	cs.mu.Lock()
	cs.pending = append(cs.pending, item)
	for !item.taken {
		if cs.end != nil {
			cs.dropPendingLocked(item)
			cs.mu.Unlock()
			return nil, errEnded
		}
		if cs.canSendLocked() {
			batch, first := cs.takeBatchLocked()
			cs.mu.Unlock()
			cs.send(batch, first)
			cs.mu.Lock()
			cs.inFlight--
			if first {
				cs.firstDone = true
			}
			cs.signalSavesLocked()
			continue
		}
		signal := cs.saveSignal
		cs.mu.Unlock()
		<-signal
		cs.mu.Lock()
	}
	cs.mu.Unlock()
	result := <-item.done
	return result.row, result.err
}

func (cs *callState) canSendLocked() bool {
	if len(cs.pending) == 0 {
		return false
	}
	if !cs.firstDone {
		return !cs.firstSent
	}
	return cs.inFlight < maxSavesInFlight
}

// takeBatchLocked takes the steps of the next request, in the order they came: either waits that
// open or steps that ended, never both, at most maxSaveSteps and maxSaveBytes.
func (cs *callState) takeBatchLocked() ([]*saveItem, bool) {
	kind := cs.pending[0].wait
	var batch []*saveItem
	size := saveEnvelopeBytes
	rest := cs.pending[:0:0]
	for _, item := range cs.pending {
		if item.wait == kind && len(batch) < maxSaveSteps && (len(batch) == 0 || size+item.size <= maxSaveBytes) {
			item.taken = true
			batch = append(batch, item)
			size += item.size
			continue
		}
		rest = append(rest, item)
	}
	cs.pending = rest
	cs.inFlight++
	first := !cs.firstSent
	cs.firstSent = true
	return batch, first
}

func (cs *callState) dropPendingLocked(item *saveItem) {
	for i, other := range cs.pending {
		if other == item {
			cs.pending = append(cs.pending[:i:i], cs.pending[i+1:]...)
			return
		}
	}
}

// signalSavesLocked wakes every save that waits for its turn.
func (cs *callState) signalSavesLocked() {
	close(cs.saveSignal)
	cs.saveSignal = make(chan struct{})
}

// send sends one request until it has an answer, and gives each step of it its row.
func (cs *callState) send(batch []*saveItem, first bool) {
	request := SaveRequest{Steps: make([]StepWrite, len(batch))}
	raws := make([][]byte, len(batch))
	for i, item := range batch {
		request.Steps[i] = *item.step
		raws[i] = item.raw
	}
	cs.mu.Lock()
	request.Seen = cs.seen
	if first {
		met := len(cs.met)
		request.Met = &met
	}
	cs.mu.Unlock()

	reply, err := cs.sendRequest(&request, saveBody(request.Met, request.Seen, raws))
	if err == nil {
		err = cs.applyReply(reply, batch)
	}
	if err != nil {
		for _, item := range batch {
			item.done <- saveDone{err: err}
		}
	}
}

// sendRequest sends the same bytes again after a failure, after 100 ms and doubling up to 5 s, with
// jitter, never before retry_after_ms, until the timeout of the call. body is request as encode writes it.
func (cs *callState) sendRequest(request *SaveRequest, body []byte) (*SaveReply, error) {
	delay, uploadedAgain := saveRetryFirst, false
	for {
		answerCtx, cancel := context.WithTimeout(cs.ctx, saveAnswerTimeout)
		status, answer, err := cs.transport.Save(answerCtx, body)
		cancel()
		var retryAfter time.Duration
		if err == nil {
			action := saveActionOf(status, answer)
			switch action.kind {
			case actionDone:
				return cs.readReply(request, answer)
			case actionEnd:
				cs.endWith(action.outcome)
				return nil, errEnded
			case actionUploadAgain:
				if body, err = cs.reupload(request, uploadedAgain); err != nil {
					return nil, err
				}
				uploadedAgain = true
				continue
			case actionSendAgain:
				retryAfter = action.retryAfter
			}
		}
		if err := cs.waitToSendAgain(delay, retryAfter); err != nil {
			return nil, err
		}
		delay = min(delay*2, saveRetryMost)
	}
}

// readReply reads the answer to a save that Strait took. An answer the client cannot read ends the
// call: going on would break the rule that the client goes on with the saved row.
func (cs *callState) readReply(request *SaveRequest, answer []byte) (*SaveReply, error) {
	var reply SaveReply
	if err := decode(answer, &reply); err != nil || len(reply.Saved) != len(request.Steps) {
		cs.endWith(failedWith(TypeProtocolError, "Strait answered a save with a message the client cannot read"))
		return nil, errEnded
	}
	return &reply, nil
}

// reupload uploads the values of a request again and returns its new bytes. It happens once per
// save: a value that is gone a second time ends the call.
func (cs *callState) reupload(request *SaveRequest, already bool) ([]byte, error) {
	if already || !cs.uploadAgain(request) {
		cs.endWith(failedWith(TypeValueUnavailable, "a value of the save is gone and could not be uploaded again"))
		return nil, errEnded
	}
	body, err := encode(request)
	if err != nil {
		cs.endWith(failedWith(TypeNotJSON, "a step could not be written as JSON"))
		return nil, errEnded
	}
	return body, nil
}

// waitToSendAgain sleeps before the same save goes again. The call stops when the wait would pass
// its timeout or the call ends first.
func (cs *callState) waitToSendAgain(delay, retryAfter time.Duration) error {
	// Jitter: between half of the delay and all of it, and never before retry_after_ms.
	wait := max(delay/2+rand.N(delay/2+1), retryAfter) //nolint:gosec // jitter of a retry delay, not a secret
	if cs.now().Add(wait).After(cs.timeoutEnd()) {
		cs.endWith(&Outcome{Outcome: OutcomeStopped, Message: "the saves failed until the timeout of the call"})
		return errEnded
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-cs.ctx.Done():
		cs.endWith(&Outcome{Outcome: OutcomeStopped, Message: "the call ended while a save was sent again"})
		return errEnded
	}
}

func (cs *callState) timeoutEnd() time.Time {
	return cs.received.Add(time.Duration(cs.call.TimeoutMS) * time.Millisecond)
}

// uploadAgain uploads once more the values that the steps of a request refer to, after Strait said
// that one is missing: the result of a step, the input of an invoke, and the inputs of the branches of
// a select. It reports whether every one could be uploaded.
func (cs *callState) uploadAgain(request *SaveRequest) bool {
	for i := range request.Steps {
		step := &request.Steps[i]
		var ok bool
		if step.ResultRef, ok = cs.uploadRefAgain(step.ResultRef); !ok {
			return false
		}
		if step.Wait, ok = cs.uploadInputAgain(step.Wait); !ok {
			return false
		}
		step.Branches = maps.Clone(step.Branches)
		for name, wait := range step.Branches {
			if step.Branches[name], ok = cs.uploadInputAgain(wait); !ok {
				return false
			}
		}
	}
	return true
}

// uploadInputAgain returns a copy of wait whose input is uploaded again, or wait itself when it names
// none. The branch of the code that waits still holds the first one.
func (cs *callState) uploadInputAgain(wait *WaitBody) (*WaitBody, bool) {
	if wait == nil || wait.InputRef == nil {
		return wait, true
	}
	ref, ok := cs.uploadRefAgain(wait.InputRef)
	if !ok {
		return nil, false
	}
	copied := *wait
	copied.InputRef = ref
	return &copied, true
}

// uploadRefAgain uploads the value under ref again and returns its new reference. No reference is no work.
func (cs *callState) uploadRefAgain(ref *ValueRef) (*ValueRef, bool) {
	if ref == nil {
		return nil, true
	}
	cs.mu.Lock()
	value, ok := cs.values[ref.Key]
	cs.mu.Unlock()
	if !ok {
		return nil, false
	}
	again, err := cs.transport.Upload(cs.ctx, value)
	if err != nil {
		return nil, false
	}
	cs.mu.Lock()
	cs.values[again.Key] = value
	cs.mu.Unlock()
	return again, true
}

// applyReply takes the rows of an answer: the saved steps, the waits that resolved meanwhile, and
// a pause. If the answer has more resolved rows than fit, it reads them before the branches go on.
func (cs *callState) applyReply(reply *SaveReply, batch []*saveItem) error {
	at := cs.now()
	cs.mu.Lock()
	for i := range reply.Resolved {
		cs.resolveLocked(&reply.Resolved[i], at)
	}
	cs.seen = max(cs.seen, reply.Seen)
	if reply.Pause {
		cs.pause = true
	}
	rows := make([]*Row, len(batch))
	for i, item := range batch {
		row := rowOfSave(item.step, &reply.Saved[i])
		rows[i] = cs.mergeRow(row, at)
		cs.met[row.id()] = struct{}{}
	}
	more, seen := reply.More, cs.seen
	cs.mu.Unlock()

	for more {
		page, err := cs.transport.Steps(cs.ctx, url.Values{"seen": {strconv.Itoa(seen)}})
		if err != nil {
			cs.endWith(&Outcome{Outcome: OutcomeStopped, Message: "the resolved waits could not be read"})
			return errEnded
		}
		at = cs.now()
		cs.mu.Lock()
		for i := range page.Steps {
			cs.resolveLocked(&page.Steps[i], at)
		}
		if page.Seen <= seen && page.More {
			cs.mu.Unlock()
			cs.endWith(failedWith(TypeProtocolError, "the page of resolved waits did not move on"))
			return errEnded
		}
		cs.seen = max(cs.seen, page.Seen)
		more, seen = page.More, cs.seen
		cs.mu.Unlock()
	}
	for i, item := range batch {
		copied := *rows[i]
		item.done <- saveDone{row: &copied}
	}
	return nil
}

// rowOfSave is the row after a save: the state and the rest as Strait answered. A fresh row has
// what the client sent where the answer leaves a field out.
func rowOfSave(step *StepWrite, saved *SavedStep) *Row {
	row := &Row{
		Branch: step.Branch, Name: step.Name, Counter: step.Counter, Type: step.Type, State: saved.State,
		Attempt: saved.Attempt, RetryInMS: saved.RetryInMS, DecidedBy: saved.DecidedBy, TimedOut: saved.TimedOut,
		Child: saved.Child,
	}
	if !saved.Fresh || saved.Result != nil || saved.ResultRef != nil || saved.Error != nil {
		row.Result, row.ResultRef, row.Error = saved.Result, saved.ResultRef, saved.Error
	} else {
		row.Result, row.ResultRef, row.Error = step.Result, step.ResultRef, step.Error
	}
	if saved.Fresh {
		if row.DecidedBy == "" {
			row.DecidedBy = step.DecidedBy
		}
		if row.Attempt == 0 {
			row.Attempt = step.Attempt
		}
	}
	return row
}

type actionKind int

const (
	actionDone actionKind = iota
	actionSendAgain
	actionEnd
	actionUploadAgain
)

type saveAction struct {
	kind       actionKind
	outcome    *Outcome
	retryAfter time.Duration
}

// saveActionOf says what the client does with an answer to a save, as section 12 of the protocol
// and errors.json say.
func saveActionOf(status int, body []byte) saveAction {
	if status == http.StatusOK {
		return saveAction{kind: actionDone}
	}
	var answer errorAnswer
	_ = decode(body, &answer)
	code := answer.Error.Code
	stopped := saveAction{kind: actionEnd, outcome: &Outcome{Outcome: OutcomeStopped, Message: "Strait refused the save: " + code}}
	switch code {
	case "bad_request", "upgrade_required", "server_older", "too_large":
		return saveAction{kind: actionEnd, outcome: failedWith(TypeProtocolError, "Strait refused the save: "+code)}
	case "authentication_required", "forbidden", "not_found", "claim_lost", "run_ended":
		return stopped
	case "code_changed":
		return saveAction{kind: actionEnd, outcome: codeChanged("Strait found that the code changed")}
	case "too_many_steps":
		return saveAction{kind: actionEnd, outcome: failedWith(TypeTooManySteps, "the journal of the run is full")}
	case "unsupported_step_type":
		message := "Strait does not know this type of step"
		if answer.Error.MaximumVersion != "" {
			message += "; the server speaks protocol " + answer.Error.MinimumVersion + " to " + answer.Error.MaximumVersion
		}
		return saveAction{kind: actionEnd, outcome: failedWith(TypeUnsupportedStepType, message)}
	case "value_missing":
		return saveAction{kind: actionUploadAgain}
	case "rate_limited", "internal_error", "service_unavailable":
		return saveAction{kind: actionSendAgain, retryAfter: time.Duration(answer.Error.RetryAfterMS) * time.Millisecond}
	}
	switch {
	case status == http.StatusUnauthorized, status == http.StatusForbidden, status == http.StatusNotFound,
		status == http.StatusConflict, status == http.StatusGone:
		return stopped
	case status == http.StatusRequestTimeout, status == http.StatusTooEarly, status == http.StatusTooManyRequests,
		status >= http.StatusInternalServerError:
		return saveAction{kind: actionSendAgain, retryAfter: time.Duration(answer.Error.RetryAfterMS) * time.Millisecond}
	}
	return saveAction{kind: actionEnd, outcome: failedWith(TypeProtocolError, "Strait refused the save with status "+strconv.Itoa(status))}
}
