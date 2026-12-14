-------------------------- MODULE WorkflowCleanup --------------------------
\* step.defer: cleanups that a run registers, and the cleanup run that carries them out after the run has
\* ended and its last call is over. Design model of P5, written before the code.
EXTENDS Integers, Sequences, FiniteSets, RunFSM

CONSTANTS
  Cleanups,      \* the cleanups the code can register, from branches in any order
  Lease, MaxTime, MaxFaults,
  \* The rules. Each Broken configuration turns one off.
  OneCommit,     \* the cleanup run is created in the transaction that ends the run
  DueAtLease,    \* with a call still open, it is due when the lease of that call ends
  FencedBeat,    \* a heartbeat is refused once the run has ended
  BySequence,    \* the order is a number given under the lock of the run, not a time
  SaveEach,      \* each finished cleanup is saved before the next one starts
  GoOn,          \* a cleanup that used up its tries does not stop the others
  OldJournalOnly \* a cleanup call replays the run only as far as its journal goes

VARIABLES
  now, run,
  live, open, leaseEnd,    \* the last call of the run: alive, its claim, the end of its lease
  reg,                     \* the registered cleanups in the order they were saved
  clean, due,              \* state of the cleanup run ("none" before it exists), and its due time
  todo,                    \* TRUE: the run ended and a later transaction has to create the cleanup run
  cur,                     \* the cleanup under way, or 0
  over, done,              \* the finished cleanups that are saved, and all that finished in fact
  faults, bad

vars == <<now, run, live, open, leaseEnd, reg, clean, due, todo, cur, over, done, faults, bad>>
Final == {"completed", "canceled", "dead_letter"}
Listed == {reg[i] : i \in 1..Len(reg)}

Init ==
  /\ now = 0 /\ run = "running" /\ live = TRUE /\ open = TRUE /\ leaseEnd = Lease /\ reg = <<>>
  /\ clean = "none" /\ due = 0 /\ todo = FALSE /\ cur = 0 /\ over = {} /\ done = {} /\ faults = 0 /\ bad = {}

\* step.defer returns after its row is saved, under the claim check of every save.
Register(k) ==
  /\ live /\ open /\ run = "running" /\ k \notin Listed /\ reg' = Append(reg, k)
  /\ UNCHANGED <<now, run, live, open, leaseEnd, clean, due, todo, cur, over, done, faults, bad>>

\* A save or a heartbeat renews the lease.
Beat ==
  /\ live /\ open /\ leaseEnd < now + Lease
  /\ FencedBeat => run = "running"
  /\ leaseEnd' = now + Lease
  /\ UNCHANGED <<now, run, live, open, reg, clean, due, todo, cur, over, done, faults, bad>>

Create(at) == IF reg = <<>> THEN UNCHANGED <<clean, due>> ELSE clean' = "scheduled" /\ due' = at

\* The last call ends the run.
Complete ==
  /\ live /\ open /\ run = "running" /\ run' = "completed" /\ live' = FALSE /\ open' = FALSE
  /\ IF OneCommit THEN Create(now) /\ UNCHANGED todo ELSE todo' = TRUE /\ UNCHANGED <<clean, due>>
  /\ UNCHANGED <<now, leaseEnd, reg, cur, over, done, faults, bad>>

\* A cancel, the deadline or the sweep ends it from outside. The call may still run.
Cancel ==
  /\ run = "running" /\ run' = "canceled"
  /\ IF OneCommit THEN Create(IF open /\ DueAtLease THEN leaseEnd ELSE now) /\ UNCHANGED todo
                  ELSE todo' = TRUE /\ UNCHANGED <<clean, due>>
  /\ UNCHANGED <<now, live, open, leaseEnd, reg, cur, over, done, faults, bad>>

CreateLater == todo /\ todo' = FALSE /\ Create(IF open THEN leaseEnd ELSE now)
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, cur, over, done, faults, bad>>
CreateLost == todo /\ faults < MaxFaults /\ faults' = faults + 1 /\ todo' = FALSE
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, clean, due, cur, over, done, bad>>

\* The code no longer fits the journal: nothing can rebuild the cleanups, so none run.
CodeChanged ==
  /\ live /\ open /\ run = "running" /\ run' = "dead_letter" /\ live' = FALSE /\ open' = FALSE
  /\ UNCHANGED <<now, leaseEnd, reg, clean, due, todo, cur, over, done, faults, bad>>

\* The last call hears of the end and reports that it is over: the cleanup run is due at once.
Report ==
  /\ live /\ open /\ run = "canceled" /\ live' = FALSE /\ open' = FALSE
  /\ due' = IF clean = "scheduled" THEN now ELSE due
  /\ UNCHANGED <<now, run, leaseEnd, reg, clean, todo, cur, over, done, faults, bad>>

\* The call dies without a word, or its lease ends. A process that lives on is cut off.
Dies == live /\ faults < MaxFaults /\ faults' = faults + 1 /\ live' = FALSE
  /\ UNCHANGED <<now, run, open, leaseEnd, reg, clean, due, todo, cur, over, done, bad>>
LeaseOut == open /\ now >= leaseEnd /\ run # "running" /\ open' = FALSE
  /\ UNCHANGED <<now, run, live, leaseEnd, reg, clean, due, todo, cur, over, done, faults, bad>>

Tick == now < MaxTime /\ now' = now + 1 /\ run \in Final /\ clean = "scheduled" /\ now < due
  /\ UNCHANGED <<run, live, open, leaseEnd, reg, clean, due, todo, cur, over, done, faults, bad>>

\* ------------------------------------------------------- the cleanup run
Release == clean = "scheduled" /\ now >= due /\ clean' = "queued"
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, cur, over, done, faults, bad>>
Claim == clean = "queued" /\ clean' = "running"
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, cur, over, done, faults, bad>>

Left == {i \in 1..Len(reg) : reg[i] \notin over}
Last == CHOOSE i \in Left : \A j \in Left : j <= i
\* The client replays the function to build the cleanups again, then runs the last one that is left.
Begin(i) ==
  /\ clean = "running" /\ cur = 0 /\ i \in Left /\ (BySequence => i = Last)
  /\ cur' = reg[i]
  /\ bad' = bad \cup (IF i # Last THEN {"Order"} ELSE {}) \cup (IF reg[i] \in done /\ ~(reg[i] \in over) /\ ~SaveEach THEN {"Repeat"} ELSE {})
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, clean, due, todo, over, done, faults>>
\* Its result is saved. ok: FALSE means that its tries are used up.
EndOne(ok) ==
  /\ clean = "running" /\ cur # 0 /\ cur' = 0
  /\ done' = done \cup {cur}
  /\ over' = IF SaveEach THEN over \cup {cur} ELSE IF done' = Listed THEN Listed ELSE over
  /\ clean' = IF ok \/ GoOn THEN clean ELSE "failed"
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, faults, bad>>
\* The replay meets the end of the journal and would start the next step of the run.
NewStep ==
  /\ clean = "running" /\ ~OldJournalOnly /\ bad' = bad \cup {"NewStep"}
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, clean, due, todo, cur, over, done, faults>>
CrashClean == clean = "running" /\ faults < MaxFaults /\ faults' = faults + 1 /\ clean' = "queued" /\ cur' = 0
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, over, done, bad>>
Finish == clean = "running" /\ cur = 0 /\ Left = {} /\ clean' = "completed"
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, cur, over, done, faults, bad>>

CleanStep == Release \/ Claim \/ Finish \/ (\E i \in 1..Len(reg) : Begin(i)) \/ EndOne(TRUE)
Next == (\E k \in Cleanups : Register(k)) \/ Beat \/ Complete \/ Cancel \/ CreateLater \/ CreateLost \/ CodeChanged
        \/ Report \/ Dies \/ LeaseOut \/ Tick \/ CleanStep \/ EndOne(FALSE) \/ NewStep \/ CrashClean
Spec == Init /\ [][Next]_vars /\ WF_vars(Cancel) /\ WF_vars(CreateLater) /\ WF_vars(LeaseOut) /\ WF_vars(Tick) /\ WF_vars(CleanStep)

-----------------------------------------------------------------------------
CleanFinal == {"completed", "failed"}
TypeOK ==
  /\ run \in {"running"} \cup Final /\ clean \in {"none", "scheduled", "queued", "running"} \cup CleanFinal
  /\ live \in BOOLEAN /\ open \in BOOLEAN /\ cur \in Cleanups \cup {0}
\* Every end but code_changed leaves a cleanup run for what was registered.
EndHasCleanup == (run \in {"completed", "canceled"} /\ reg # <<>>) => clean # "none"
\* No cleanup starts beside a call that still has its lease.
CleanupAlone == ~(clean = "running" /\ live /\ open /\ now < leaseEnd)
\* Cleanups run in the reverse of the order they were registered in.
ReverseOrder == "Order" \notin bad
\* A cleanup that finished is never run again.
NoRepeat == "Repeat" \notin bad
\* The cleanup run ends only after every cleanup had its turn.
EachHasItsTurn == clean \in CleanFinal => Listed \subseteq done
\* A cleanup call starts no step of the run that ended.
NoNewStep == "NewStep" \notin bad
\* Code that changed runs no cleanup.
NoneAfterChange == run = "dead_letter" => clean = "none"
RunMovesLegal == [][RunStep(run, run') /\ (clean = "none" \/ RunStep(clean, clean'))]_vars
\* Every cleanup that was registered gets its turn.
CleanupEnds == (run \in {"completed", "canceled"} /\ reg # <<>>) ~> clean \in CleanFinal
=============================================================================
