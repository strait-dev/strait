package triggers

import (
	"cmp"
	"slices"

	"strait/internal/domain"
)

// A dedupe key names one event for every sender of the project, and a sender bound to one environment reaches only part
// of what the event is for. The first sender that reaches a target or a wait decides for it, with its own payload. What
// nobody reached stays due, and domain.EventSenders keeps the difference.

func waitSenderOf(waits []domain.EventWaitSender, environmentID string) *domain.EventWaitSender {
	if i := slices.IndexFunc(waits, func(w domain.EventWaitSender) bool { return w.EnvironmentID == environmentID }); i >= 0 {
		return &waits[i]
	}
	return nil
}

// waitSenders are the senders that had a say about the waits. An event without Senders had one, which reached them all:
// its outcome says what it did.
func (d *delivery) waitSenders() []domain.EventWaitSender {
	if d.event.Senders != nil || (!d.duplicate && d.req.Sender.EnvironmentID != "") {
		return d.senders().Waits
	}
	var whole domain.EventWaitSender
	for _, o := range d.outcomes {
		if o.TargetType == TargetWait {
			whole.Result = o.Result
			if o.Reason == reasonMoreKeys {
				whole.Next = o.TargetID
			}
		}
	}
	return []domain.EventWaitSender{whole}
}

func (d *delivery) senders() domain.EventSenders {
	if d.event.Senders == nil {
		return domain.EventSenders{}
	}
	return *d.event.Senders
}

// waitsDue reports whether the waits this sender reaches have yet to see the event, and which environments it leaves
// out because an earlier sender decided their waits. A sender of one environment also goes on with a send by prefix of
// the whole project that left keys: the store leaves out the waits that send reached.
func (d *delivery) waitsDue() (due bool, except []string) {
	if !d.duplicate {
		return true, nil
	}
	waits, environmentID := d.waitSenders(), d.req.Sender.EnvironmentID
	decided := func(w *domain.EventWaitSender) bool { return w != nil && w.Result != domain.InboundEventFailed }
	if own := waitSenderOf(waits, environmentID); decided(own) {
		return false, nil
	}
	if environmentID != "" {
		whole := waitSenderOf(waits, "")
		return !decided(whole) || (d.req.KeyPrefix != "" && whole.Next != ""), nil //nolint:nilaway // decided is false for nil.
	}
	for i := range waits {
		if waits[i].EnvironmentID != "" && decided(&waits[i]) {
			except = append(except, waits[i].EnvironmentID)
		}
	}
	return true, except
}

// decideWaits records what this sender did for the waits it reaches. Result is empty when it had no key for them.
func (d *delivery) decideWaits(result domain.InboundEventResult) {
	entry := domain.EventWaitSender{EnvironmentID: d.req.Sender.EnvironmentID, Result: result}
	outcome := domain.InboundEventOutcome{TargetType: TargetWait, Result: result}
	switch {
	case result == domain.InboundEventFailed:
		outcome.Reason = "send_failed"
	case d.wakes.More:
		entry.Next = d.wakes.Next
		outcome.TargetID, outcome.Reason = d.wakes.Next, reasonMoreKeys
	}
	waits := slices.Clone(d.waitSenders())
	// The outcomes of an event are read with its payload, so they say what its first sender did, or a sender of the
	// whole project.
	if result != "" && (entry.EnvironmentID == "" || !d.duplicate || (len(waits) > 0 && waits[0].EnvironmentID == entry.EnvironmentID)) {
		d.record(outcome)
	}
	if entry.EnvironmentID == "" && d.event.Senders == nil {
		return
	}
	if own := waitSenderOf(waits, entry.EnvironmentID); own != nil {
		*own = entry
	} else {
		waits = append(waits, entry)
	}
	d.keep(func(s *domain.EventSenders) { s.Waits = waits })
}

// keep changes what is stored about the senders.
func (d *delivery) keep(change func(*domain.EventSenders)) {
	senders := d.senders()
	change(&senders)
	d.event.Senders, d.sendersChanged = &senders, true
}

// waitAnswer is what this sender is told about the waits, and the page it sent. The cursor of a send that reached
// other environments is not for a sender bound to one, because it is the name of a key.
func (d *delivery) waitAnswer() (outcome *domain.InboundEventOutcome, page Wakes) {
	waits := d.waitSenders()
	sender := waitSenderOf(waits, d.req.Sender.EnvironmentID)
	if sender == nil {
		if sender = waitSenderOf(waits, ""); sender == nil {
			return nil, Wakes{}
		}
		sender = &domain.EventWaitSender{Result: sender.Result}
	}
	if sender.Result == "" {
		return nil, Wakes{}
	}
	outcome = &domain.InboundEventOutcome{TargetType: TargetWait, Result: sender.Result}
	switch {
	case sender.Result == domain.InboundEventFailed:
		outcome.Reason = "send_failed"
	case sender.Next != "":
		outcome.TargetID, outcome.Reason = sender.Next, reasonMoreKeys
		page = Wakes{More: true, Next: sender.Next}
	}
	return outcome, page
}

// waitOutcome is the outcome of the waits for the answer to this sender, nil when it did nothing for them.
func (d *delivery) waitOutcome() *domain.InboundEventOutcome {
	if d.duplicate {
		outcome, _ := d.waitAnswer()
		return outcome
	}
	if i := slices.IndexFunc(d.outcomes, func(o domain.InboundEventOutcome) bool { return o.TargetType == TargetWait }); i >= 0 {
		return &d.outcomes[i]
	}
	return nil
}

// targetDue reports whether an event trigger has yet to see the event.
func (d *delivery) targetDue(eventTriggerID string) bool {
	return !d.duplicate || slices.Contains(d.senders().Due, eventTriggerID) || d.targetFailed(eventTriggerID)
}

func (d *delivery) targetFailed(eventTriggerID string) bool {
	return slices.ContainsFunc(d.event.Outcomes, func(o domain.InboundEventOutcome) bool {
		return o.SubscriptionID == eventTriggerID && o.Result == domain.InboundEventFailed
	})
}

// leaveDue keeps an event trigger that this sender does not reach for one that does.
func (d *delivery) leaveDue(trigger *domain.EventSubscription) {
	d.unreached++
	if d.duplicate {
		// It is due already, or it failed, which stays.
		return
	}
	d.keep(func(s *domain.EventSenders) { s.Due = append(s.Due, trigger.ID) })
}

// decideTarget takes an event trigger that this sender reaches from what is due, and the failure of an earlier try.
func (d *delivery) decideTarget(eventTriggerID string) {
	if slices.Contains(d.senders().Due, eventTriggerID) {
		d.keep(func(s *domain.EventSenders) {
			s.Due = slices.DeleteFunc(slices.Clone(s.Due), func(id string) bool { return id == eventTriggerID })
		})
	}
	d.outcomes = slices.DeleteFunc(d.outcomes, func(o domain.InboundEventOutcome) bool {
		return o.SubscriptionID == eventTriggerID && o.Result == domain.InboundEventFailed
	})
}

// sendKey is what the sends of one event have in common, the pages of a send by prefix among them.
func (d *delivery) sendKey() string { return cmp.Or(d.req.DedupeKey, d.event.DedupeKey) }
