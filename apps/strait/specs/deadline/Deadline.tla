------------------------------- MODULE Deadline -------------------------------
\* The ends of a workflow run that are not its own outcome: a cancel, the deadline of the run and the
\* end of its start window, against the call that completes it and the saves of that call. A child
\* run started by step.invoke gets a deadline too. Design model of P5, written before the code.
EXTENDS Integers, FiniteSets, RunFSM

CONSTANTS
  Deadline,      \* when the run ends with timed_out
  Window,        \* when a run that never started ends with expired
  ChildTimeout,  \* the timeout of the invoke
  MaxTime, MaxFaults, MaxSaves,
  \* The rules. Each Broken configuration turns one off.
  StateGuard,    \* an end moves the run WHERE its state is open, in the statement that writes it
  EndClosesClaim, \* every end closes the open attempt of the run in its transaction
  NoStartExpiry, \* the end of the start window moves only a run that never started
  ChildMin,      \* the deadline of a child is the earlier of its timeout and the deadline of its parent
  DbClock        \* due is compared with the clock of the database

EndKinds == {"cancel", "deadline", "expire"}
Final == {"completed", "canceled", "timed_out", "expired"}
ChildFinal == {"completed", "canceled", "timed_out"}
Never == 99
Min(a, b) == IF a < b THEN a ELSE b

VARIABLES
  now, run,
  started,  \* the run was ever claimed
  live,     \* the process of a call runs
  open,     \* the open attempt of the run: its lease, and the right to save
  saves,
  asked,    \* ends whose process read the run as due and has not written yet
  done,     \* ends that were asked for once already
  ends,     \* moves that ended the run
  child, childDue,
  faults, bad

vars == <<now, run, started, live, open, saves, asked, done, ends, child, childDue, faults, bad>>

Init ==
  /\ now = 0 /\ run = "queued" /\ started = FALSE /\ live = FALSE /\ open = FALSE /\ saves = 0
  /\ asked = {} /\ done = {} /\ ends = 0 /\ child = "none" /\ childDue = Never /\ faults = 0 /\ bad = {}

Clock == IF DbClock THEN now ELSE now + 1

\* ---------------------------------------------------------------- the call

Claim ==
  /\ run = "queued" /\ ~live /\ ~open
  /\ run' = "running" /\ live' = TRUE /\ open' = TRUE /\ started' = TRUE
  /\ UNCHANGED <<now, saves, asked, done, ends, child, childDue, faults, bad>>

\* A save locks the open attempt and checks the claim, as in workflowcall. It does not read the run.
Save ==
  /\ live /\ open /\ saves < MaxSaves /\ saves' = saves + 1
  /\ bad' = IF run \in Final THEN bad \cup {"SavedAfterEnd"} ELSE bad
  /\ UNCHANGED <<now, run, started, live, open, asked, done, ends, child, childDue, faults>>

\* The save that opens step.invoke creates the child in its transaction, with its deadline.
Invoke ==
  /\ live /\ open /\ child = "none"
  /\ child' = "running"
  /\ childDue' = IF ChildMin THEN Min(Deadline, now + ChildTimeout) ELSE now + ChildTimeout
  /\ bad' = IF run \in Final THEN bad \cup {"SavedAfterEnd"} ELSE bad
  /\ UNCHANGED <<now, run, started, live, open, saves, asked, done, ends, faults>>

\* The call ends blocked on the child, under the lock of the run.
Suspend ==
  /\ live /\ open /\ child = "running" /\ run = "running"
  /\ run' = "waiting" /\ live' = FALSE /\ open' = FALSE
  /\ UNCHANGED <<now, started, saves, asked, done, ends, child, childDue, faults, bad>>

\* The outcome completed. Its move is an end like the others.
Complete ==
  /\ live /\ open /\ saves > 0 /\ child \in {"none"} \cup ChildFinal
  /\ live' = FALSE /\ open' = FALSE
  /\ IF ~StateGuard \/ run = "running"
       THEN run' = "completed" /\ ends' = ends + 1
       ELSE UNCHANGED <<run, ends>>
  /\ UNCHANGED <<now, started, saves, asked, done, child, childDue, faults, bad>>

\* The call is refused or told the run ended, and stops.
Stop ==
  /\ live /\ ~open /\ live' = FALSE
  /\ UNCHANGED <<now, run, started, open, saves, asked, done, ends, child, childDue, faults, bad>>

Crash ==
  /\ live /\ faults < MaxFaults /\ faults' = faults + 1 /\ live' = FALSE
  /\ UNCHANGED <<now, run, started, open, saves, asked, done, ends, child, childDue, bad>>

\* The lease of a dead call runs out, and the run goes back to the queue.
LeaseOut ==
  /\ open /\ ~live /\ open' = FALSE
  /\ run' = IF run = "running" THEN "queued" ELSE run
  /\ UNCHANGED <<now, started, live, saves, asked, done, ends, child, childDue, faults, bad>>

\* ---------------------------------------------------------------- the child

ChildEnds ==
  /\ child = "running" /\ child' = "completed"
  /\ UNCHANGED <<now, run, started, live, open, saves, asked, done, ends, childDue, faults, bad>>

ChildTimesOut ==
  /\ child = "running" /\ Clock >= childDue /\ child' = "timed_out"
  /\ UNCHANGED <<now, run, started, live, open, saves, asked, done, ends, childDue, faults, bad>>

\* After the parent ended, in a transaction of its own; workflowwait shows the sweep behind it.
CancelChild ==
  /\ run \in Final /\ child = "running" /\ child' = "canceled"
  /\ UNCHANGED <<now, run, started, live, open, saves, asked, done, ends, childDue, faults, bad>>

Tell ==
  /\ run = "waiting" /\ child \in ChildFinal /\ run' = "queued"
  /\ UNCHANGED <<now, started, live, open, saves, asked, done, ends, child, childDue, faults, bad>>

\* ---------------------------------------------------------------- the ends

Due(e) ==
  CASE e = "cancel" -> run \notin Final
    [] e = "deadline" -> run \notin Final /\ Clock >= Deadline
    [] e = "expire" -> run = "queued" /\ Clock >= Window /\ (NoStartExpiry => ~started)

Target(e) == CASE e = "cancel" -> "canceled" [] e = "deadline" -> "timed_out" [] e = "expire" -> "expired"

\* A person, the deadline sweep or the sweep of start windows reads the run as due.
Ask(e) ==
  /\ e \notin done /\ Due(e)
  /\ asked' = asked \cup {e} /\ done' = done \cup {e}
  /\ UNCHANGED <<now, run, started, live, open, saves, ends, child, childDue, faults, bad>>

\* Its move, later. With the guard the statement asks the question again.
Write(e) ==
  /\ e \in asked /\ asked' = asked \ {e}
  /\ IF ~StateGuard \/ Due(e)
       THEN /\ run' = Target(e) /\ ends' = ends + 1
            /\ open' = IF EndClosesClaim THEN FALSE ELSE open
            /\ bad' = IF (e = "deadline" /\ now < Deadline) \/ (e = "expire" /\ now < Window)
                        THEN bad \cup {"Early"} ELSE bad
       ELSE UNCHANGED <<run, ends, open, bad>>
  /\ UNCHANGED <<now, started, live, saves, done, child, childDue, faults>>

Tick ==
  /\ now < MaxTime /\ (run \notin Final \/ child = "running") /\ now' = now + 1
  /\ UNCHANGED <<run, started, live, open, saves, asked, done, ends, child, childDue, faults, bad>>

Next ==
  \/ Claim \/ Save \/ Invoke \/ Suspend \/ Complete \/ Stop \/ Crash \/ LeaseOut
  \/ ChildEnds \/ ChildTimesOut \/ CancelChild \/ Tell \/ Tick
  \/ \E e \in EndKinds : Ask(e) \/ Write(e)

\* Nothing makes a person cancel, and customer code may hang: the sweeps and the clock end the run.
Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Claim) /\ WF_vars(Stop) /\ WF_vars(LeaseOut) /\ WF_vars(Tell) /\ WF_vars(Tick)
  /\ WF_vars(ChildTimesOut) /\ WF_vars(CancelChild)
  /\ WF_vars(Ask("deadline")) /\ WF_vars(Ask("expire")) /\ \A e \in EndKinds : WF_vars(Write(e))

-----------------------------------------------------------------------------
TypeOK ==
  /\ run \in RunStates /\ live \in BOOLEAN /\ open \in BOOLEAN /\ asked \subseteq EndKinds
  /\ child \in {"none", "running"} \cup ChildFinal
\* One end wins: the run ends once.
OneEnd == ends <= 1
\* Nothing is saved after the end, and no child is created.
NothingAfterEnd == "SavedAfterEnd" \notin bad
\* A child never outlives the deadline of its parent.
ChildInsideDeadline == child # "none" => childDue <= Deadline
\* No deadline and no start window ends a run early by the clock of the database.
NeverEarly == "Early" \notin bad
\* Only a run that never started expires.
ExpiredNeverStarted == run = "expired" => ~started
FinalStays == [][(run \in Final) => (run' = run)]_vars
RunMovesLegal == [][CodeFirstStep(run, run')]_vars
Ends == <>(run \in Final)
\* A child ends with its parent, or by its own deadline.
ChildStops == <>(run \in Final /\ child # "running")
=============================================================================
