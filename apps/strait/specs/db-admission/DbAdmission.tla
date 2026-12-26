---------------------------- MODULE DbAdmission ----------------------------
(* The API holds each class of request to a number of slots. A request that
   finds none free joins a line and waits for at most a bounded time. A slot
   moves from the line to a request on a release, and a request whose wait ends
   leaves the line. This model asks whether a slot can be lost or counted twice
   when the grant of a slot and the end of a wait meet. *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  Requests,    \* the requests of one class
  Limit,       \* the slots of the class
  KeepGranted  \* TRUE: a wait that ends after the slot was granted keeps the slot

VARIABLES
  state,     \* new, queued, admitted, released or shed, for each request
  queue,     \* the line, front first
  inflight   \* the lane's count of slots in use

vars == <<state, queue, inflight>>

Admitted == {r \in Requests : state[r] = "admitted"}
InLine == {queue[i] : i \in 1..Len(queue)}

TypeOK ==
  /\ state \in [Requests -> {"new", "queued", "admitted", "released", "shed"}]
  /\ queue \in Seq(Requests)
  /\ inflight \in 0..Cardinality(Requests)

\* Every slot counted is held by a request that is still running, and the other way round.
SlotsConserved == inflight = Cardinality(Admitted)

NeverOverLimit == inflight <= Limit

\* The line is exactly the requests that wait, each once.
LineIsTheWaiting ==
  /\ Len(queue) = Cardinality(InLine)
  /\ InLine = {r \in Requests : state[r] = "queued"}

Init ==
  /\ state = [r \in Requests |-> "new"]
  /\ queue = <<>>
  /\ inflight = 0

\* acquire: nobody ahead and a free slot
Arrive(r) ==
  /\ state[r] = "new"
  /\ queue = <<>>
  /\ inflight < Limit
  /\ state' = [state EXCEPT ![r] = "admitted"]
  /\ inflight' = inflight + 1
  /\ UNCHANGED queue

\* acquire: the class is full, so the request joins the line
Enqueue(r) ==
  /\ state[r] = "new"
  /\ (queue # <<>> \/ inflight >= Limit)
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ queue' = Append(queue, r)
  /\ UNCHANGED inflight

\* acquire: the line is too long to drain within the wait, or the wait is zero
ShedEarly(r) ==
  /\ state[r] = "new"
  /\ (queue # <<>> \/ inflight >= Limit)
  /\ state' = [state EXCEPT ![r] = "shed"]
  /\ UNCHANGED <<queue, inflight>>

\* pump: the front of the line takes a free slot
Pump ==
  /\ queue # <<>>
  /\ inflight < Limit
  /\ state' = [state EXCEPT ![Head(queue)] = "admitted"]
  /\ queue' = Tail(queue)
  /\ inflight' = inflight + 1

\* The wait of a request ends, by its timer or by its context.
EndWait(r) ==
  \/ /\ state[r] = "queued"
     /\ LET k == CHOOSE i \in 1..Len(queue) : queue[i] = r
        IN queue' = [i \in 1..(Len(queue) - 1) |-> IF i < k THEN queue[i] ELSE queue[i + 1]]
     /\ state' = [state EXCEPT ![r] = "shed"]
     /\ UNCHANGED inflight
  \/ /\ ~KeepGranted
     /\ state[r] = "admitted"
     /\ state' = [state EXCEPT ![r] = "shed"]
     /\ UNCHANGED <<queue, inflight>>

\* The ticket is released once, after the response starts.
Release(r) ==
  /\ state[r] = "admitted"
  /\ state' = [state EXCEPT ![r] = "released"]
  /\ inflight' = inflight - 1
  /\ UNCHANGED queue

Done ==
  /\ \A r \in Requests : state[r] \in {"released", "shed"}
  /\ UNCHANGED vars

Next ==
  \/ \E r \in Requests : Arrive(r) \/ Enqueue(r) \/ ShedEarly(r) \/ EndWait(r) \/ Release(r)
  \/ Pump
  \/ Done

Spec == Init /\ [][Next]_vars
=============================================================================
