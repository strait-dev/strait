-------------------------- MODULE WorkflowCleanup --------------------------
\* step.defer: cleanups that a run registers, and the cleanup run that carries them out after the run has
\* ended and its last call is over. The code is the trigger workflow_run_cleanup, workflows.cleanupFailed,
\* store.Queries.EndWorkflowCall and the deadline timer of pipelines.TimerDriver.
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
  ReportFailure, \* the cleanup run ends failed when one of its cleanups failed (WFL-Q21)
  EventWith,     \* when the event cleanup.failed is written: "end" in the move that ends the cleanup run badly,
                 \* "after" in a later transaction, "before" in one of its own, as soon as a cleanup has failed
  RecordWith,    \* when the Record entry is written: "end" or "after"
  DeadlineTells,   \* the deadline of the cleanup run tells as the end of its call does
  OnlyCleanupRuns, \* only a cleanup run tells; FALSE: any run that throws strait.cleanup_failed does (WFL-149)
  OldJournalOnly \* a cleanup call replays the run only as far as its journal goes

VARIABLES
  now, run,
  live, open, leaseEnd,    \* the last call of the run: alive, its claim, the end of its lease
  reg,                     \* the registered cleanups in the order they were saved
  clean, due,              \* state of the cleanup run ("none" before it exists), and its due time
  todo,                    \* TRUE: the run ended and a later transaction has to create the cleanup run
  cur,                     \* the cleanup under way, or 0
  over, done,              \* the finished cleanups that are saved, and all that finished in fact
  failedOne,               \* TRUE: a cleanup used up its tries
  faults, bad,
  events, records          \* how often cleanup.failed was written as an event, and in the Record

work == <<now, run, live, open, leaseEnd, reg, clean, due, todo, cur, over, done, failedOne, faults, bad>>
told == <<events, records>>
vars == <<work, told>>
Final == {"completed", "failed", "canceled", "timed_out", "dead_letter"}
\* The ends that leave a cleanup run: all but code_changed, which is the only dead_letter here.
CleanedEnds == Final \ {"dead_letter"}
Listed == {reg[i] : i \in 1..Len(reg)}

Init ==
  /\ now = 0 /\ run = "running" /\ live = TRUE /\ open = TRUE /\ leaseEnd = Lease /\ reg = <<>>
  /\ clean = "none" /\ due = 0 /\ todo = FALSE /\ cur = 0 /\ over = {} /\ done = {} /\ failedOne = FALSE
  /\ faults = 0 /\ bad = {} /\ events = 0 /\ records = 0

\* step.defer returns after its row is saved, under the claim check of every save.
Register(k) ==
  /\ live /\ open /\ run = "running" /\ k \notin Listed /\ reg' = Append(reg, k)
  /\ UNCHANGED <<now, run, live, open, leaseEnd, clean, due, todo, cur, over, done, failedOne, faults, bad, told>>

\* A save or a heartbeat renews the lease.
Beat ==
  /\ live /\ open /\ leaseEnd < now + Lease
  /\ FencedBeat => run = "running"
  /\ leaseEnd' = now + Lease
  /\ UNCHANGED <<now, run, live, open, reg, clean, due, todo, cur, over, done, failedOne, faults, bad, told>>

Create(at) == IF reg = <<>> THEN UNCHANGED <<clean, due>> ELSE clean' = "scheduled" /\ due' = at

\* The last call ends the run: its function returned, or threw. The function of a customer may throw the error type
\* strait.cleanup_failed in a run that is no cleanup run.
Complete(to) ==
  /\ live /\ open /\ run = "running" /\ run' = to /\ live' = FALSE /\ open' = FALSE
  /\ IF OneCommit THEN Create(now) /\ UNCHANGED todo ELSE todo' = TRUE /\ UNCHANGED <<clean, due>>
  /\ \/ UNCHANGED told
     \/ to = "failed" /\ ~OnlyCleanupRuns /\ events' = events + 1 /\ records' = records + 1
  /\ UNCHANGED <<now, leaseEnd, reg, cur, over, done, failedOne, faults, bad>>

\* A cancel, the deadline or the sweep ends it from outside, also while it waits between calls. The
\* call may still run. Its attempt is closed by the move; the trigger reads the lease of that attempt.
Cancel(to) ==
  /\ run \in {"running", "waiting"} /\ run' = to
  /\ IF OneCommit THEN Create(IF open /\ DueAtLease THEN leaseEnd ELSE now) /\ UNCHANGED todo
                  ELSE todo' = TRUE /\ UNCHANGED <<clean, due>>
  /\ UNCHANGED <<now, live, open, leaseEnd, reg, cur, over, done, failedOne, faults, bad, told>>

CreateLater == todo /\ todo' = FALSE /\ Create(IF open THEN leaseEnd ELSE now)
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, cur, over, done, failedOne, faults, bad, told>>
CreateLost == todo /\ faults < MaxFaults /\ faults' = faults + 1 /\ todo' = FALSE
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, clean, due, cur, over, done, failedOne, bad, told>>

\* The call ends with every branch blocked: the run waits between calls, with no call and no lease.
Suspend ==
  /\ live /\ open /\ run = "running" /\ run' = "waiting" /\ live' = FALSE /\ open' = FALSE
  /\ UNCHANGED <<now, leaseEnd, reg, clean, due, todo, cur, over, done, failedOne, faults, bad, told>>
\* A wait resolves and a new call claims the run, with a lease of its own.
Wake ==
  /\ run = "waiting" /\ run' = "running" /\ live' = TRUE /\ open' = TRUE /\ leaseEnd' = now + Lease
  /\ UNCHANGED <<now, reg, clean, due, todo, cur, over, done, failedOne, faults, bad, told>>

\* The code no longer fits the journal: nothing can rebuild the cleanups, so none run.
CodeChanged ==
  /\ live /\ open /\ run = "running" /\ run' = "dead_letter" /\ live' = FALSE /\ open' = FALSE
  /\ UNCHANGED <<now, leaseEnd, reg, clean, due, todo, cur, over, done, failedOne, faults, bad, told>>

\* The last call hears of the end and reports that it is over: the cleanup run is due at once.
Report ==
  /\ live /\ open /\ run \in {"canceled", "timed_out"} /\ live' = FALSE /\ open' = FALSE
  /\ due' = IF clean = "scheduled" THEN now ELSE due
  /\ UNCHANGED <<now, run, leaseEnd, reg, clean, todo, cur, over, done, failedOne, faults, bad, told>>

\* The call dies without a word, or its lease ends. A process that lives on is cut off.
Dies == live /\ faults < MaxFaults /\ faults' = faults + 1 /\ live' = FALSE
  /\ UNCHANGED <<now, run, open, leaseEnd, reg, clean, due, todo, cur, over, done, failedOne, bad, told>>
LeaseOut == open /\ now >= leaseEnd /\ run # "running" /\ open' = FALSE
  /\ UNCHANGED <<now, run, live, leaseEnd, reg, clean, due, todo, cur, over, done, failedOne, faults, bad, told>>

Tick == now < MaxTime /\ now' = now + 1 /\ run \in Final /\ clean = "scheduled" /\ now < due
  /\ UNCHANGED <<run, live, open, leaseEnd, reg, clean, due, todo, cur, over, done, failedOne, faults, bad, told>>

\* ------------------------------------------------------- the cleanup run
Release == clean = "scheduled" /\ now >= due /\ clean' = "queued"
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, cur, over, done, failedOne, faults, bad, told>>
Claim == clean = "queued" /\ clean' = "running"
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, cur, over, done, failedOne, faults, bad, told>>

Left == {i \in 1..Len(reg) : reg[i] \notin over}
Last == CHOOSE i \in Left : \A j \in Left : j <= i
\* The client replays the function to build the cleanups again, then runs the last one that is left.
Begin(i) ==
  /\ clean = "running" /\ cur = 0 /\ i \in Left /\ (BySequence => i = Last)
  /\ cur' = reg[i]
  /\ bad' = bad \cup (IF i # Last THEN {"Order"} ELSE {}) \cup (IF reg[i] \in done /\ ~(reg[i] \in over) /\ ~SaveEach THEN {"Repeat"} ELSE {})
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, clean, due, todo, over, done, failedOne, faults, told>>
\* The ends of a cleanup run that leave a cleanup undone. A cancel is the choice of a person and tells nobody.
ToldEnds == {"failed", "dead_letter", "timed_out"}
\* The move that ends the cleanup run badly. With "end" it writes the event and the Record entry itself.
TellAtEnd ==
  /\ (EventWith = "before" /\ clean = "running" /\ cur = 0 /\ failedOne) => events > 0
  /\ events' = events + (IF EventWith = "end" /\ clean' \in ToldEnds THEN 1 ELSE 0)
  /\ records' = records + (IF RecordWith = "end" /\ clean' \in ToldEnds THEN 1 ELSE 0)
\* Its result is saved. ok: FALSE means that its tries are used up.
EndOne(ok) ==
  /\ clean = "running" /\ cur # 0 /\ cur' = 0
  /\ done' = done \cup {cur}
  /\ over' = IF SaveEach THEN over \cup {cur} ELSE IF done' = Listed THEN Listed ELSE over
  /\ clean' = IF ok \/ GoOn THEN clean ELSE "failed"
  /\ failedOne' = (failedOne \/ ~ok)
  /\ TellAtEnd
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, faults, bad>>
\* The replay meets the end of the journal and would start the next step of the run.
NewStep ==
  /\ clean = "running" /\ ~OldJournalOnly /\ bad' = bad \cup {"NewStep"}
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, clean, due, todo, cur, over, done, failedOne, faults, told>>
CrashClean == clean = "running" /\ faults < MaxFaults /\ faults' = faults + 1 /\ clean' = "queued" /\ cur' = 0
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, over, done, failedOne, bad, told>>
\* The call ends failed, strait.cleanup_failed, when a cleanup used up its tries (cleanupFailed).
Finish == clean = "running" /\ cur = 0 /\ Left = {}
  /\ clean' = (IF failedOne /\ ReportFailure THEN "failed" ELSE "completed")
  /\ TellAtEnd
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, cur, over, done, failedOne, faults, bad>>
\* The cleanup run ends with cleanups left, and keeps the one under way unsaved.
CutShort(to) == clean' = to /\ cur' = 0
  /\ UNCHANGED <<now, run, live, open, leaseEnd, reg, due, todo, over, done, failedOne, faults, bad>>
\* Its last empty call is over: the endpoint is away, or the code no longer fits the journal of the parent.
GiveUp == clean = "running" /\ CutShort("dead_letter") /\ TellAtEnd
\* Its deadline of 5 minutes. The timer moves it from the queue or from under its call.
Deadline == clean \in {"queued", "running"} /\ CutShort("timed_out")
  /\ IF DeadlineTells THEN TellAtEnd ELSE UNCHANGED told
\* A person cancels the cleanup run.
CancelClean == clean \in {"scheduled", "queued", "running"} /\ CutShort("canceled") /\ UNCHANGED told

\* ------------------------------------------------------- who hears of a cleanup that failed (WFL-149)
\* The transaction after the end. A kill between the two leaves nothing that would do it later.
TellLater ==
  /\ clean \in ToldEnds
  /\ \/ EventWith = "after" /\ events = 0 /\ events' = 1 /\ UNCHANGED records
     \/ RecordWith = "after" /\ records = 0 /\ records' = 1 /\ UNCHANGED events
  /\ UNCHANGED work
\* The event goes out on its own when the last cleanup had its turn. A call that dies before it reports its end is
\* followed by one that does the same again.
TellFirst ==
  /\ EventWith = "before" /\ clean = "running" /\ cur = 0 /\ Left = {} /\ failedOne /\ events < 2
  /\ events' = events + 1 /\ UNCHANGED <<work, records>>
CleanStep == Release \/ Claim \/ Finish \/ (\E i \in 1..Len(reg) : Begin(i)) \/ EndOne(TRUE)
Next == (\E k \in Cleanups : Register(k)) \/ Beat \/ Complete("completed") \/ Complete("failed")
        \/ Cancel("canceled") \/ Cancel("timed_out") \/ Suspend \/ Wake \/ CreateLater \/ CreateLost \/ CodeChanged
        \/ Report \/ Dies \/ LeaseOut \/ Tick \/ CleanStep \/ EndOne(FALSE) \/ NewStep \/ CrashClean
        \/ GiveUp \/ Deadline \/ CancelClean \/ TellLater \/ TellFirst
Spec == Init /\ [][Next]_vars /\ WF_vars(Cancel("canceled")) /\ WF_vars(CreateLater) /\ WF_vars(LeaseOut) /\ WF_vars(Tick) /\ WF_vars(CleanStep)

-----------------------------------------------------------------------------
\* The ends of a cleanup run that its own call reported after the last cleanup.
CleanDone == {"completed", "failed"}
CleanFinal == CleanDone \cup ToldEnds \cup {"canceled"}
TypeOK ==
  /\ run \in {"running", "waiting"} \cup Final /\ clean \in {"none", "scheduled", "queued", "running"} \cup CleanFinal
  /\ events \in 0..2 /\ records \in 0..2
  /\ live \in BOOLEAN /\ open \in BOOLEAN /\ cur \in Cleanups \cup {0}
\* Every end but code_changed leaves a cleanup run for what was registered.
EndHasCleanup == (run \in CleanedEnds /\ reg # <<>>) => clean # "none"
\* No cleanup starts beside a call that still has its lease.
CleanupAlone == ~(clean = "running" /\ live /\ open /\ now < leaseEnd)
\* Cleanups run in the reverse of the order they were registered in.
ReverseOrder == "Order" \notin bad
\* A cleanup that finished is never run again.
NoRepeat == "Repeat" \notin bad
\* The call of the cleanup run ends it only after every cleanup had its turn.
EachHasItsTurn == clean \in CleanDone => Listed \subseteq done
\* A cleanup call starts no step of the run that ended.
NoNewStep == "NewStep" \notin bad
\* Code that changed runs no cleanup.
NoneAfterChange == run = "dead_letter" => clean = "none"
RunMovesLegal == [][RunStep(run, run') /\ (clean = "none" \/ RunStep(clean, clean'))]_vars
\* Every cleanup run comes to an end, with EachHasItsTurn after every cleanup had its turn unless it was cut short.
CleanupEnds == (run \in CleanedEnds /\ reg # <<>>) ~> clean \in CleanFinal
\* The cleanup run says so when one of its cleanups failed.
FailureShows == clean = "completed" => ~failedOne
\* The bad end of a cleanup run, the event cleanup.failed and its Record entry are one step: whoever sees the end
\* finds both, whatever is killed (WFL-149).
FailureIsTold == clean \in ToldEnds => events = 1 /\ records = 1
\* Nobody hears of a failed cleanup that did not fail, or that a person canceled, or of one twice.
OnlyFailuresAreTold == (events > 0 \/ records > 0) => clean \in ToldEnds
=============================================================================
