---- MODULE ConnLease ----
(***************************************************************************)
(* One worker stream and the connection slot it holds in Redis. The slot   *)
(* is a lease the stream renews on a timer. Redis can stop answering, and  *)
(* a renewal Redis ran can lose its reply.                                 *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
  Lease,     \* ticks a renewal lasts
  Interval,  \* ticks between renewals
  MaxTime,
  CloseOn    \* "lapse", "failure" (any failed renewal) or "never"

ASSUME CloseOn \in {"lapse", "failure", "never"}

VARIABLES
  now,
  up,      \* Redis answers
  held,    \* when the slot Redis holds runs out
  known,   \* when the last renewal the node saw succeed runs out
  due,     \* when the next timer renewal is due
  open,
  early    \* the stream was closed while its lease still ran

vars == <<now, up, held, known, due, open, early>>

Init ==
  /\ now = 0
  /\ up = TRUE
  /\ held = Lease
  /\ known = Lease
  /\ due = Interval
  /\ open = TRUE
  /\ early = FALSE

Outage ==
  /\ up' = ~up
  /\ UNCHANGED <<now, held, known, due, open, early>>

Close ==
  /\ open' = FALSE
  /\ early' = (now < known)

Renewed ==
  /\ held' = now + Lease
  /\ known' = now + Lease
  /\ UNCHANGED <<open, early>>

Failed(ran) ==
  /\ held' = IF ran THEN now + Lease ELSE held
  /\ UNCHANGED known
  /\ IF CloseOn = "failure" THEN Close ELSE UNCHANGED <<open, early>>

\* The timer renewal.
Renew ==
  /\ open
  /\ now = due
  /\ due' = now + Interval
  /\ \/ up /\ Renewed
     \/ up /\ Failed(TRUE)   \* the reply is lost
     \/ ~up /\ Failed(FALSE)
  /\ UNCHANGED <<now, up>>

Lapsed == open /\ now >= known

\* The lease the node knows of ran out: one last renewal, or the stream ends.
Lapse ==
  /\ CloseOn = "lapse"
  /\ Lapsed
  /\ \/ up /\ Renewed
     \/ /\ held' = IF up THEN now + Lease ELSE held
        /\ UNCHANGED known
        /\ Close
  /\ UNCHANGED <<now, up, due>>

\* Time passes only once what is due now has run.
Tick ==
  /\ now < MaxTime
  /\ ~(open /\ now = due)
  /\ ~(CloseOn = "lapse" /\ Lapsed)
  /\ now' = now + 1
  /\ UNCHANGED <<up, held, known, due, open, early>>

Next == Outage \/ Renew \/ Lapse \/ Tick

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ now \in 0..MaxTime
  /\ up \in BOOLEAN
  /\ open \in BOOLEAN
  /\ early \in BOOLEAN
  /\ held \in 0..(MaxTime + Lease)
  /\ known \in 0..(MaxTime + Lease)

\* A blip shorter than the lease never ends a stream.
NeverClosedWhileTheLeaseRuns == ~early

\* A stream does not outlive the lease it last knew of, so it cannot go on
\* holding no slot.
NeverOpenPastItsLease == open => now <= known

\* The node never believes in a slot longer than Redis holds it.
KnownNeverOutlivesHeld == known <= held
====
