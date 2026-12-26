------------------------------ MODULE Activation ------------------------------
\* One scheduled run from its due time to its start. A leader sleeps until the next due time it
\* knows and queues the run; a reschedule moves the due time and wakes the leader with a
\* notification that may be lost. A leader whose session died can act beside the new one. A cancel,
\* a claim and the reaper that ends runs past their start window run at any time.
EXTENDS RunFSM, Naturals

CONSTANTS
  Leaders,
  MaxTime,       \* the last tick of the database clock
  FirstDue,      \* when the run is due at first
  NextDue,       \* when it is due after the reschedule, sooner or later
  Window,        \* ticks a queued run may wait for its start
  Fenced,        \* TRUE: the activation checks the state on the row it locked
  FromQueued,    \* TRUE: the start window counts from the activation, FALSE: from the due time
  Polls          \* TRUE: a sleeping leader looks again after an interval

VARIABLES
  now,
  run,           \* the state of the run
  due,
  expires,       \* the end of the start window, as the row holds it
  queuedAt,      \* the tick of the activation, or MaxTime + 1
  activations,   \* ready events sent
  rescheduled,
  pc,            \* per leader: "look", "sleep" or "release"
  until,         \* per leader: the tick a sleep ends at by itself
  notified,      \* a notification waits in the leaders' sessions
  early,         \* the run was activated before it was due
  revived,       \* a run that had ended or started was activated
  unfair         \* the run expired within its window, or before it was queued

vars == <<now, run, due, expires, queuedAt, activations, rescheduled, pc, until, notified,
          early, revived, unfair>>

Never == MaxTime + 1

Init ==
  /\ now = 0
  /\ run = "scheduled"
  /\ due = FirstDue
  /\ expires = FirstDue + Window
  /\ queuedAt = Never
  /\ activations = 0
  /\ rescheduled = FALSE
  /\ pc = [l \in Leaders |-> "look"]
  /\ until = [l \in Leaders |-> 0]
  /\ notified = FALSE
  /\ early = FALSE
  /\ revived = FALSE
  /\ unfair = FALSE

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ UNCHANGED <<run, due, expires, queuedAt, activations, rescheduled, pc, until, notified,
                 early, revived, unfair>>

\* store.Queries.RescheduleRun: the window moves with the due time. The trigger tells the leader
\* when the run is due before its next look. Lost says the notification never arrives.
Reschedule(lost) ==
  /\ ~rescheduled
  /\ run = "scheduled"
  /\ rescheduled' = TRUE
  /\ due' = NextDue
  /\ expires' = NextDue + Window
  /\ notified' = ~lost
  /\ UNCHANGED <<now, run, queuedAt, activations, pc, until, early, revived, unfair>>

\* store.Queries.NextRunDelay: release what is due, or sleep until it is.
Look(l) ==
  /\ pc[l] = "look"
  /\ IF run = "scheduled" /\ due <= now
       THEN /\ pc' = [pc EXCEPT ![l] = "release"]
            /\ UNCHANGED until
       ELSE /\ pc' = [pc EXCEPT ![l] = "sleep"]
            /\ until' = [until EXCEPT ![l] =
                 IF Polls THEN now + 1 ELSE IF run = "scheduled" THEN due ELSE Never]
  /\ UNCHANGED <<now, run, due, expires, queuedAt, activations, rescheduled, notified,
                 early, revived, unfair>>

\* The sleep ends by itself. The clock goes on past MaxTime, so a sleep of one interval ends there too.
Due(l) ==
  /\ pc[l] = "sleep"
  /\ until[l] <= now \/ (Polls /\ now = MaxTime)
  /\ pc' = [pc EXCEPT ![l] = "look"]
  /\ UNCHANGED <<now, run, due, expires, queuedAt, activations, rescheduled, until, notified,
                 early, revived, unfair>>

\* A notification ends the sleep early.
Wake(l) ==
  /\ pc[l] = "sleep"
  /\ notified
  /\ notified' = FALSE
  /\ pc' = [pc EXCEPT ![l] = "look"]
  /\ UNCHANGED <<now, run, due, expires, queuedAt, activations, rescheduled, until,
                 early, revived, unfair>>

\* queue.PgQueQueue.ActivateDueRuns: the state, the window and the ready event commit together.
Release(l) ==
  /\ pc[l] = "release"
  /\ pc' = [pc EXCEPT ![l] = "look"]
  /\ IF ~Fenced \/ (run = "scheduled" /\ due <= now)
       THEN /\ early' = (early \/ now < due)
            /\ revived' = (revived \/ run # "scheduled")
            /\ run' = "queued"
            /\ queuedAt' = now
            /\ activations' = activations + 1
            /\ expires' = IF FromQueued THEN now + (expires - due) ELSE expires
       ELSE UNCHANGED <<early, revived, run, queuedAt, activations, expires>>
  /\ UNCHANGED <<now, due, rescheduled, until, notified, unfair>>

Cancel ==
  /\ run \in {"scheduled", "queued"}
  /\ run' = "canceled"
  /\ UNCHANGED <<now, due, expires, queuedAt, activations, rescheduled, pc, until, notified,
                 early, revived, unfair>>

\* A claim takes only a run inside its window.
Start ==
  /\ run = "queued"
  /\ now < expires
  /\ run' = "running"
  /\ UNCHANGED <<now, due, expires, queuedAt, activations, rescheduled, pc, until, notified,
                 early, revived, unfair>>

\* scheduler.Reaper.reapExpired: a run that was not queued has no window to miss.
Expire ==
  /\ run \in (IF FromQueued THEN {"queued"} ELSE {"scheduled", "queued"})
  /\ expires <= now
  /\ run' = "expired"
  /\ unfair' = (unfair \/ queuedAt = Never \/ now < queuedAt + Window)
  /\ UNCHANGED <<now, due, expires, queuedAt, activations, rescheduled, pc, until, notified,
                 early, revived>>

Leader(l) == Look(l) \/ Due(l) \/ Release(l)

Next ==
  \/ Tick
  \/ \E lost \in BOOLEAN : Reschedule(lost)
  \/ \E l \in Leaders : Leader(l) \/ Wake(l)
  \/ Cancel
  \/ Start
  \/ Expire

\* The clock moves and one leader keeps working. Nothing else has to happen, and a wake may be lost.
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ \A l \in Leaders : WF_vars(Leader(l))

TypeOK ==
  /\ now \in 0..MaxTime
  /\ IsRunState(run)
  /\ due \in {FirstDue, NextDue}
  /\ expires \in 0..(2 * MaxTime + Window)
  /\ queuedAt \in 0..Never
  /\ activations \in Nat
  /\ rescheduled \in BOOLEAN
  /\ pc \in [Leaders -> {"look", "sleep", "release"}]
  /\ until \in [Leaders -> 0..Never]
  /\ notified \in BOOLEAN
  /\ early \in BOOLEAN
  /\ revived \in BOOLEAN
  /\ unfair \in BOOLEAN

ActivatesOnce == activations <= 1
NeverEarly == ~early
CanceledStaysCanceled == ~revived
WholeWindow == ~unfair

\* Every step of the run is an edge of the run state machine.
RunMovesLegal == [][RunStep(run, run')]_vars

\* A run that is due leaves scheduled, also when the notification was lost.
DueRunsWake == (run = "scheduled" /\ due <= now) ~> (run # "scheduled")
=============================================================================
