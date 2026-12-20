package protocol

import "slices"

// StreamState is where one stream of a worker is in its life.
type StreamState string

// The states, in their order. A stream never goes back to an earlier one.
const (
	// StateConnecting is the time from the start of the stream until `connected` is sent.
	StateConnecting StreamState = "connecting"
	// StateRegistered is a stream that may get calls.
	StateRegistered StreamState = "registered"
	// StateDraining is a stream that gets no new call. Those it has go on.
	StateDraining StreamState = "draining"
	// StateClosed is a stream that has ended.
	StateClosed StreamState = "closed"
)

// StreamStates returns every state in order.
func StreamStates() []StreamState {
	return []StreamState{StateConnecting, StateRegistered, StateDraining, StateClosed}
}

// Action is what the gateway does with a message of a worker.
type Action string

// The actions.
const (
	// ActionHandle processes the message.
	ActionHandle Action = "handle"
	// ActionIgnore drops the message and changes nothing. The worker is not at fault.
	ActionIgnore Action = "ignore"
	// ActionRefuse drops the message and answers with an error, which counts toward the limit of
	// malformed messages of a stream.
	ActionRefuse Action = "refuse"
	// ActionClose ends the stream with ERROR_CODE_INVALID_MESSAGE.
	ActionClose Action = "close"
	// ActionUnread means that nobody reads the message.
	ActionUnread Action = "unread"
)

// MessageUnknown stands for a worker message of a kind this server does not know.
const MessageUnknown = "unknown"

// messageTaskAssignment is the one message of the server whose rule the gateway asks for by name.
const messageTaskAssignment = "task_assignment"

// WorkerMessageRule is one row of the table of what a worker may send.
type WorkerMessageRule struct {
	// Message is the name of the case in the WorkerMessage oneof, or MessageUnknown.
	Message string
	// Connecting, Registered and Draining are the actions in these states.
	Connecting, Registered, Draining Action
}

// ServerMessageRule is one row of the table of what the server may send.
type ServerMessageRule struct {
	// Message is the name of the case in the ServerMessage oneof.
	Message string
	// In holds the states in which the server may send it.
	In []StreamState
	// Enters is the state the stream is in from this message on, or empty when it stays where it is.
	Enters StreamState
}

// workerMessageRules is the one table of which messages a worker may send in which state. The gateway
// reads it, and protocol/worker/v1/README.md shows it.
var workerMessageRules = []WorkerMessageRule{
	// A second registration changes nothing: the one that opened the stream stays.
	{Message: "registration", Connecting: ActionHandle, Registered: ActionIgnore, Draining: ActionIgnore},
	{Message: "heartbeat", Connecting: ActionClose, Registered: ActionHandle, Draining: ActionHandle},
	{Message: "task_result", Connecting: ActionClose, Registered: ActionHandle, Draining: ActionHandle},
	{Message: "log_line", Connecting: ActionClose, Registered: ActionHandle, Draining: ActionHandle},
	{Message: "ack", Connecting: ActionClose, Registered: ActionHandle, Draining: ActionHandle},
	// Part of version 1.0, which the gateway does not act on yet.
	{Message: "credits", Connecting: ActionClose, Registered: ActionIgnore, Draining: ActionIgnore},
	{Message: "token_refresh", Connecting: ActionClose, Registered: ActionHandle, Draining: ActionHandle},
	// A second drain is answered like the first.
	{Message: "drain", Connecting: ActionClose, Registered: ActionHandle, Draining: ActionHandle},
	// Part of version 1.0, which the gateway does not act on yet.
	{Message: "tool_catalog", Connecting: ActionClose, Registered: ActionIgnore, Draining: ActionIgnore},
	{Message: "step_save", Connecting: ActionClose, Registered: ActionHandle, Draining: ActionHandle},
	{Message: MessageUnknown, Connecting: ActionClose, Registered: ActionRefuse, Draining: ActionRefuse},
}

// serverMessageRules is the one table of which messages the server may send in which state.
var serverMessageRules = []ServerMessageRule{
	{Message: messageTaskAssignment, In: []StreamState{StateRegistered}},
	{Message: "cancel_task", In: []StreamState{StateRegistered, StateDraining}},
	{Message: "ack", In: []StreamState{StateConnecting}},
	{Message: "connected", In: []StreamState{StateConnecting}, Enters: StateRegistered},
	{Message: "connection_token", In: []StreamState{StateRegistered, StateDraining}},
	{Message: "drain", In: []StreamState{StateRegistered, StateDraining}, Enters: StateDraining},
	{Message: "error", In: []StreamState{StateRegistered, StateDraining}},
	{Message: "drain_confirmed", In: []StreamState{StateRegistered, StateDraining}, Enters: StateDraining},
	{Message: "step_save_reply", In: []StreamState{StateRegistered, StateDraining}},
}

// WorkerMessageRules returns the rule of every message of a worker, in the order of the .proto file.
func WorkerMessageRules() []WorkerMessageRule { return slices.Clone(workerMessageRules) }

// ServerMessageRules returns the rule of every message of the server, in the order of the .proto file.
func ServerMessageRules() []ServerMessageRule {
	rules := slices.Clone(serverMessageRules)
	for i := range rules {
		rules[i].In = slices.Clone(rules[i].In)
	}
	return rules
}

// In returns what the gateway does with the message in the state.
func (r WorkerMessageRule) In(state StreamState) Action {
	switch state {
	case StateConnecting:
		return r.Connecting
	case StateRegistered:
		return r.Registered
	case StateDraining:
		return r.Draining
	case StateClosed:
	}
	return ActionUnread
}

// OnWorkerMessage returns what the gateway does with a message of a worker, by its name in the
// WorkerMessage oneof. A name that is not in the table is an unknown message.
func OnWorkerMessage(state StreamState, message string) Action {
	var unknown WorkerMessageRule
	for _, rule := range workerMessageRules {
		if rule.Message == message {
			return rule.In(state)
		}
		if rule.Message == MessageUnknown {
			unknown = rule
		}
	}
	return unknown.In(state)
}

// OnServerMessage returns the state of the stream from this message of the server on, and whether the
// server may send it. A name that is not in the table is never allowed.
func OnServerMessage(state StreamState, message string) (next StreamState, allowed bool) {
	for _, rule := range serverMessageRules {
		if rule.Message != message {
			continue
		}
		if !slices.Contains(rule.In, state) {
			return state, false
		}
		if rule.Enters != "" {
			return rule.Enters, true
		}
		return state, true
	}
	return state, false
}

// MayAssign reports whether a stream in this state gets new calls.
func MayAssign(state StreamState) bool {
	_, allowed := OnServerMessage(state, messageTaskAssignment)
	return allowed
}
