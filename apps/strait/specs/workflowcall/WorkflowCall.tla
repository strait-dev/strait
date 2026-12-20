---------------------------- MODULE WorkflowCall ----------------------------
\* One code-first workflow run: the calls that run it, the steps they save, one wait, pause, cancel,
\* lost leases and the cleanup run. Design model of P5, checked against the code of P5-20 (v2-p5-p3-engine)
\* and P5-25 (v2-p5-wf-lifecycle, 4cc4c4f37): a cancel closes the attempt, and the lease sweep does not pause.
\*
\* The workflow is: step 1, wait for an event (2), step 3.
EXTENDS Integers, FiniteSets, RunFSM

CONSTANTS
  MaxClaims,    \* bound: how many calls the run may get
  MaxFaults,    \* bound: crashes, lost leases, lost replies, lost connections and early ends
  MaxEmpty,     \* calls in a row that save nothing before the run is a dead letter
  Pauses,       \* bound: how often a person pauses the run
  Cancels,      \* TRUE: a person may cancel the run
  BadOutput,    \* TRUE: the workflow gives an output that the database refuses, each time
  \* The rules of the design. Each Broken configuration turns one off.
  Fence,        \* a save is refused unless its claim still holds the run
  LockedCheck,  \* the check of the claim and the write of the step are one locked step
  UseWinner,    \* a call goes on with the saved row, not with its own result
  CheckWait,    \* the end of a call looks at the wait again before the run sleeps
  PauseSaves,   \* a pause leaves the claim alone, so the step in flight can still be saved
  CountEmpty,   \* only a call that saved nothing counts against the run
  HoldCleanup,  \* the cleanup run starts only after the last call is over
  SweepPauses,  \* the lease sweep pauses a running run that has a pause request
  RetryEnd,     \* the end of a call is written again when its connection broke
  FailRefused,  \* an output that the database refuses ends the run failed
  ScopedToken   \* the job routes of the SDK plane refuse a workflow run and the token of its call

Steps == 1..3
WaitPos == 2
None == 0
Calls == 1..MaxClaims      \* a call is named by its claim number

VARIABLES
  run,        \* run state
  claim,      \* the newest claim number
  open,       \* TRUE: the claim's attempt is open (its lease runs)
  lease,      \* TRUE: an end closed the attempt while its call may still run, and its lease has not ended
  journal,    \* step -> None, or the call whose result is saved
  wait,       \* "none", "open", "resolved"
  call,       \* call -> "none", "live", "checked", "over", or "told": the engine had its outcome and gave it up
  pos,        \* call -> the step it is at
  snap,       \* call -> the journal it was sent
  res,        \* call -> TRUE: it ran the step at pos and has not saved it
  used,       \* call -> step -> the result it went on with
  saved,      \* TRUE: the open claim saved something new
  empty,      \* calls in a row that saved nothing
  cleanup,    \* "none", "held", "started"
  faults, pauses,
  bad         \* names of promises broken by a step

vars == <<run, claim, open, lease, journal, wait, call, pos, snap, res, used, saved, empty, cleanup, faults, pauses, bad>>

Final == {"completed", "failed", "canceled", "dead_letter"}

Init ==
  /\ run = "queued" /\ claim = 0 /\ open = FALSE /\ lease = FALSE
  /\ journal = [s \in Steps |-> None] /\ wait = "none"
  /\ call = [c \in Calls |-> "none"] /\ pos = [c \in Calls |-> 1]
  /\ snap = [c \in Calls |-> [s \in Steps |-> None]]
  /\ res = [c \in Calls |-> FALSE]
  /\ used = [c \in Calls |-> [s \in Steps |-> None]]
  /\ saved = FALSE /\ empty = 0 /\ cleanup = "none"
  /\ faults = 0 /\ pauses = 0 /\ bad = {}

Returned(c) == pos[c] > 3  \* the function returned: no step is left
Running(c) == call[c] \in {"live", "checked"}
Holds(c) == open /\ claim = c /\ run \in {"running", "paused"}

\* The engine claims the queued run and sends a call with the journal.
\* Code: queue.pgQueClaimSQL (claimBatch), which takes a workflow run by workflowClaimable and opens
\* its attempt (store.RunClaimEffects); then workflows.Engine.RunCall reads the run, endpoint and journal in one batch (store.OpenWorkflowCall) and sends the call.
Claim ==
  /\ run = "queued" /\ claim < MaxClaims /\ ~open
  /\ LET c == claim + 1 IN
       /\ claim' = c
       /\ call' = [call EXCEPT ![c] = "live"]
       /\ snap' = [snap EXCEPT ![c] = journal]
  /\ run' = "running" /\ open' = TRUE /\ saved' = FALSE
  /\ UNCHANGED <<lease, journal, wait, pos, res, used, empty, cleanup, faults, pauses, bad>>

\* The client meets a saved step and takes its result.
Retrace(c) ==
  /\ call[c] = "live" /\ ~res[c] /\ pos[c] \in Steps
  /\ snap[c][pos[c]] # None
  /\ used' = [used EXCEPT ![c][pos[c]] = snap[c][pos[c]]]
  /\ pos' = [pos EXCEPT ![c] = @ + 1]
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, call, snap, res, saved, empty, cleanup, faults, pauses, bad>>

\* Customer code runs a new step.
Work(c) ==
  /\ call[c] = "live" /\ ~res[c] /\ pos[c] \in Steps \ {WaitPos}
  /\ snap[c][pos[c]] = None
  /\ res' = [res EXCEPT ![c] = TRUE]
  /\ bad' = IF cleanup = "started" /\ open /\ claim = c THEN bad \cup {"StepDuringCleanup"} ELSE bad
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, call, pos, snap, used, saved, empty, cleanup, faults, pauses>>

Write(c) ==
  LET s == pos[c]
      winner == IF journal[s] = None THEN c ELSE journal[s]
      mine == IF UseWinner THEN winner ELSE c
  IN /\ journal' = [journal EXCEPT ![s] = winner]
     /\ used' = [used EXCEPT ![c][s] = mine]
     /\ snap' = [snap EXCEPT ![c][s] = mine]
     /\ res' = [res EXCEPT ![c] = FALSE]
     /\ pos' = [pos EXCEPT ![c] = @ + 1]
     /\ call' = [call EXCEPT ![c] = "live"]
     /\ saved' = IF claim = c /\ journal[s] = None THEN TRUE ELSE saved
     /\ bad' = IF journal[s] = None /\ ~Holds(c) THEN bad \cup {"StaleSave"} ELSE bad
     /\ UNCHANGED <<lease, run, claim, open, wait, empty, cleanup, faults, pauses>>

\* The save: the claim check and the insert in one transaction that locks the attempt row. Every move
\* that takes the right to save away writes that row too, so the two cannot pass each other.
\* Code: store.SaveWorkflowSteps, workflowSaveSQL: held locks the attempt and checks the claim, judged
\* and written insert the rows; reached by workflows.Saver.Save (HTTP) and Saver.SaveStreamSteps.
Save(c) ==
  /\ LockedCheck /\ call[c] = "live" /\ res[c]
  /\ Fence => Holds(c)
  /\ Write(c)

\* The same without the lock: the check reads, and the insert commits later.
Check(c) ==
  /\ ~LockedCheck /\ call[c] = "live" /\ res[c] /\ Holds(c)
  /\ call' = [call EXCEPT ![c] = "checked"]
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, pos, snap, res, used, saved, empty, cleanup, faults, pauses, bad>>
LateWrite(c) == call[c] = "checked" /\ Write(c)

\* The save commits and its reply is lost: the client sends it again.
\* Code: the same workflowSaveSQL; the reply is lost on the way back to the client.
SaveReplyLost(c) ==
  /\ LockedCheck /\ call[c] = "live" /\ res[c] /\ faults < MaxFaults
  /\ Fence => Holds(c)
  /\ journal[pos[c]] = None
  /\ journal' = [journal EXCEPT ![pos[c]] = c]
  /\ saved' = IF claim = c THEN TRUE ELSE saved
  /\ faults' = faults + 1
  /\ bad' = IF ~Holds(c) THEN bad \cup {"StaleSave"} ELSE bad
  /\ UNCHANGED <<lease, run, claim, open, wait, call, pos, snap, res, used, empty, cleanup, pauses>>

\* A refused save ends the call.
\* Code: workflowSaveSQL answers claim_lost or run_ended (WorkflowClaimLost, WorkflowRunEnded), and
\* workflows.Saver.reply turns it into the refusal the call ends on.
Refused(c) ==
  /\ Fence /\ call[c] = "live" /\ res[c] /\ ~Holds(c)
  /\ call' = [call EXCEPT ![c] = "over"]
  /\ res' = [res EXCEPT ![c] = FALSE]
  /\ bad' = IF run = "paused" /\ claim = c /\ faults = 0 THEN bad \cup {"PauseLostStep"} ELSE bad
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, pos, snap, used, saved, empty, cleanup, faults, pauses>>

\* The client opens the wait. Other branches of the function may still run, so the call goes on.
\* Code: workflowSaveSQL writing a row in state waiting.
OpenWait(c) ==
  /\ call[c] = "live" /\ pos[c] = WaitPos /\ snap[c][WaitPos] = None
  /\ wait = "none" /\ Holds(c)
  /\ wait' = "open" /\ saved' = TRUE
  /\ UNCHANGED <<lease, run, claim, open, journal, call, pos, snap, res, used, empty, cleanup, faults, pauses, bad>>

\* The call ends because nothing can go on before the wait resolves.
\* Code: workflows.Engine.End and decider.decideWaiting; store.EndWorkflowCall locks the run and the
\* attempt (workflowCallLockSQL) and moveWorkflowCall moves it to waiting and raises the claim
\* (run_attempt_close in store/run_sql.go), or to queued when a wait already resolved.
SuspendMove(c) ==
  /\ call[c] = "live" /\ pos[c] = WaitPos /\ snap[c][WaitPos] = None /\ wait # "none" /\ Holds(c)
  /\ open' = FALSE /\ empty' = 0
  /\ run' = IF run = "paused" THEN "paused"
            ELSE IF CheckWait /\ wait = "resolved" THEN "queued" ELSE "waiting"
  /\ UNCHANGED <<lease, claim, journal, wait, pos, snap, res, used, saved, cleanup, pauses, bad>>
Suspend(c) == SuspendMove(c) /\ call' = [call EXCEPT ![c] = "over"] /\ UNCHANGED faults

\* The event: its wait, the journal and the wake of the run are one transaction.
\* Code: store.ResolveWorkflowSteps, workflowResolveSQL, in the transaction that wakes the run.
Event ==
  /\ wait = "open" /\ run \notin Final
  /\ wait' = "resolved"
  /\ journal' = [journal EXCEPT ![WaitPos] = MaxClaims + 1]
  /\ run' = IF run = "waiting" THEN "queued" ELSE run
  /\ UNCHANGED <<lease, claim, open, call, pos, snap, res, used, saved, empty, cleanup, faults, pauses, bad>>

\* A live call hears about the resolved wait with the reply to a save or a heartbeat.
Hear(c) ==
  /\ call[c] = "live" /\ wait = "resolved" /\ Holds(c) /\ snap[c][WaitPos] = None
  /\ snap' = [snap EXCEPT ![c][WaitPos] = journal[WaitPos]]
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, call, pos, res, used, saved, empty, cleanup, faults, pauses, bad>>

\* Code: workflows.decider.decideOutcome; store.EndWorkflowCall moves the run to completed and closes the
\* attempt in the same statement.
CompleteMove(c) ==
  /\ call[c] = "live" /\ Returned(c) /\ Holds(c) /\ run = "running"
  /\ BadOutput => FailRefused
  /\ run' = (IF BadOutput THEN "failed" ELSE "completed") /\ open' = FALSE /\ cleanup' = "started"
  /\ UNCHANGED <<lease, claim, journal, wait, pos, snap, res, used, saved, empty, pauses, bad>>
Complete(c) == CompleteMove(c) /\ call' = [call EXCEPT ![c] = "over"] /\ UNCHANGED faults

\* The end committed, and the connection broke before the engine had the answer. The call is still live to the
\* engine: it ends it again, finds the claim gone and changes nothing (Dropped).
\* Code: workflows.Engine.writeEnd; store.EndWorkflowCall reads that the claim no longer holds the run.
AnswerLost == faults < MaxFaults /\ faults' = faults + 1 /\ UNCHANGED call
SuspendAnswerLost(c) == SuspendMove(c) /\ AnswerLost
CompleteAnswerLost(c) == CompleteMove(c) /\ AnswerLost

\* The engine has an outcome to write for the call that holds the run.
EndDue(c) ==
  /\ call[c] = "live" /\ ~res[c] /\ Holds(c)
  /\ Returned(c) \/ (pos[c] = WaitPos /\ snap[c][WaitPos] = None /\ wait # "none")

\* The connection broke before the end committed. The engine writes it again: only the fault is spent.
\* Code: workflows.Engine.writeEnd with store.RetryableWriteError.
EndLost(c) ==
  /\ EndDue(c) /\ faults < MaxFaults /\ faults' = faults + 1
  /\ call' = IF RetryEnd THEN call ELSE [call EXCEPT ![c] = "told"]
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, pos, snap, res, used, saved, empty, cleanup, pauses, bad>>

\* The statement of the end fails for the output, as it would each time. Only in a Broken configuration: the
\* code ends the run failed, from the check of decider.decideOutcome or when the database refuses the value.
EndRefused(c) ==
  /\ BadOutput /\ ~FailRefused
  /\ call[c] = "live" /\ Returned(c) /\ Holds(c) /\ run = "running"
  /\ call' = [call EXCEPT ![c] = "told"]
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, pos, snap, res, used, saved, empty, cleanup, faults, pauses, bad>>

\* The token of a call, or of a job, on a job route of the SDK plane (/complete, /fail, /continue,
\* /heartbeat and the rest): it ends the run as a job, past the engine, which ends the call, saves the
\* journal and charges the compute. Only in a Broken configuration.
\* Code: api.Server.admitRunToken refuses it with workflowRunTokenScope; without that, the handlers of
\* internal/rest/sdk.go and store.UpdateRunStatusForActiveRunScoped.
SDKEnd(c) ==
  /\ ~ScopedToken
  /\ call[c] = "live" /\ Holds(c) /\ run = "running"
  /\ run' = "completed" /\ open' = FALSE
  /\ UNCHANGED <<lease, claim, journal, wait, call, pos, snap, res, used, saved, empty, cleanup, faults, pauses, bad>>

\* A call that meets a pause, or has nothing left to do while the run is paused, ends.
YieldPaused(c) ==
  /\ call[c] = "live" /\ ~res[c] /\ Holds(c) /\ run = "paused"
  /\ call' = [call EXCEPT ![c] = "over"] /\ open' = FALSE
  /\ UNCHANGED <<lease, run, claim, journal, wait, pos, snap, res, used, saved, empty, cleanup, faults, pauses, bad>>

\* A call ends early after its time budget is used up, or when it heard of a pause that is over by now.
\* It saved at least one step, or the pause is why it saved none.
\* Code: workflows.decider.decide on a progress outcome; store.EndWorkflowCall moves the run to queued.
Continue(c) ==
  /\ call[c] = "live" /\ ~res[c] /\ Holds(c) /\ run = "running" /\ pos[c] \in Steps
  /\ saved \/ pauses > 0
  /\ faults < MaxFaults /\ faults' = faults + 1
  /\ call' = [call EXCEPT ![c] = "over"] /\ open' = FALSE /\ run' = "queued" /\ empty' = 0
  /\ UNCHANGED <<lease, claim, journal, wait, pos, snap, res, used, saved, cleanup, pauses, bad>>

\* A call whose claim is gone hears it and stops.
Dropped(c) ==
  /\ call[c] = "live" /\ ~res[c] /\ ~Holds(c)
  /\ call' = [call EXCEPT ![c] = "over"]
  /\ open' = IF claim = c THEN FALSE ELSE open
  /\ UNCHANGED <<lease, run, claim, journal, wait, pos, snap, res, used, saved, empty, cleanup, faults, pauses, bad>>

\* The customer's process or the engine that holds the call dies.
Crash(c) ==
  /\ Running(c) /\ faults < MaxFaults
  /\ faults' = faults + 1
  /\ call' = [call EXCEPT ![c] = "over"] /\ res' = [res EXCEPT ![c] = FALSE]
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, pos, snap, used, saved, empty, cleanup, pauses, bad>>

\* The lease of the open attempt runs out: its call is dead, or it is alive and silent (a fault).
LeaseOut ==
  /\ open
  /\ \/ call[claim] \in {"over", "told"} /\ UNCHANGED faults
     \/ Running(claim) /\ faults < MaxFaults /\ faults' = faults + 1
  /\ open' = FALSE
  /\ LET n == IF CountEmpty /\ saved THEN 0 ELSE empty + 1 IN
       /\ empty' = n
       \* A run paused with its claim open is "running, pause asked for". Without SweepPauses the sweep
       \* treats it as running, and the next claim starts with a fresh attempt: the request is lost.
       /\ LET asRunning == run = "running" \/ (run = "paused" /\ ~SweepPauses) IN
          /\ run' = IF ~asRunning THEN run ELSE IF n >= MaxEmpty THEN "dead_letter" ELSE "queued"
          /\ bad' = (IF run = "running" /\ n >= MaxEmpty /\ saved THEN bad \cup {"ProgressKilled"} ELSE bad)
                    \cup (IF run = "paused" /\ ~SweepPauses THEN {"PauseLost"} ELSE {})
                    \cup (IF call[claim] = "told" THEN {"OutcomeDropped"} ELSE {})
          /\ cleanup' = IF asRunning /\ n >= MaxEmpty THEN "started" ELSE cleanup
  /\ UNCHANGED <<lease, claim, journal, wait, call, pos, snap, res, used, saved, pauses>>

\* Code: store.RequestWorkflowPause, workflowPauseRequestSQL, sets pause_requested on the open attempt and
\* leaves the claim, so the step in flight is still saved; the save reply carries the pause.
Pause ==
  /\ pauses < Pauses /\ run \in {"queued", "running", "waiting"}
  /\ pauses' = pauses + 1 /\ run' = "paused"
  /\ open' = IF PauseSaves THEN open ELSE FALSE
  /\ UNCHANGED <<lease, claim, journal, wait, call, pos, snap, res, used, saved, empty, cleanup, faults, bad>>

\* With a call still in flight the run goes back to running, else to its wait or to the queue.
Resume ==
  /\ run = "paused"
  /\ run' = IF open THEN "running" ELSE IF wait = "open" THEN "waiting" ELSE "queued"
  /\ UNCHANGED <<lease, claim, open, journal, wait, call, pos, snap, res, used, saved, empty, cleanup, faults, pauses, bad>>

\* The cancel closes the open attempt in its transaction (store.CancelWorkflowRun), so every later save is
\* refused. The call may still run until it hears of it: the cleanup run is due when its lease ends.
Cancel ==
  /\ Cancels /\ run \notin Final
  /\ run' = "canceled" /\ open' = FALSE /\ lease' = open
  /\ cleanup' = IF HoldCleanup /\ open THEN "held" ELSE "started"
  /\ UNCHANGED <<claim, journal, wait, call, pos, snap, res, used, saved, empty, faults, pauses, bad>>

\* The lease of the closed attempt ends: the last call reported its end, or time passed (a call that lives on
\* is cut off, a fault).
LeaseEnds ==
  /\ lease
  /\ \/ ~Running(claim) /\ UNCHANGED faults
     \/ Running(claim) /\ faults < MaxFaults /\ faults' = faults + 1
  /\ lease' = FALSE
  /\ UNCHANGED <<run, claim, open, journal, wait, call, pos, snap, res, used, saved, empty, cleanup, pauses, bad>>

StartCleanup ==
  /\ cleanup = "held" /\ ~open /\ ~lease /\ cleanup' = "started"
  /\ UNCHANGED <<lease, run, claim, open, journal, wait, call, pos, snap, res, used, saved, empty, faults, pauses, bad>>

CallStep(c) ==
  \/ Retrace(c) \/ Work(c) \/ Save(c) \/ Check(c) \/ LateWrite(c) \/ Refused(c) \/ OpenWait(c)
  \/ Suspend(c) \/ Hear(c) \/ Complete(c) \/ EndRefused(c) \/ YieldPaused(c) \/ Dropped(c) \/ SDKEnd(c)
Fault == \E c \in Calls : Crash(c) \/ Continue(c) \/ SaveReplyLost(c) \/ EndLost(c) \/ SuspendAnswerLost(c) \/ CompleteAnswerLost(c)

Next == Claim \/ (\E c \in Calls : CallStep(c)) \/ Fault \/ Event \/ LeaseOut \/ Pause \/ Resume \/ Cancel \/ LeaseEnds
        \/ StartCleanup

Fairness ==
  /\ WF_vars(Claim) /\ WF_vars(Event) /\ WF_vars(Resume) /\ WF_vars(StartCleanup)
  /\ WF_vars(lease /\ ~Running(claim) /\ LeaseEnds)
  /\ WF_vars(open /\ call[claim] \in {"over", "told"} /\ LeaseOut)
  /\ \A c \in Calls : WF_vars(CallStep(c))
Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
  /\ run \in {"queued", "running", "waiting", "paused"} \cup Final
  /\ claim \in 0..MaxClaims /\ open \in BOOLEAN /\ wait \in {"none", "open", "resolved"}
  /\ journal \in [Steps -> 0..(MaxClaims + 1)]
  /\ cleanup \in {"none", "held", "started"}

\* Only the claim that holds the run saves a step.
NoStaleSave == "StaleSave" \notin bad
\* A pause alone never throws away a step that customer code finished.
PauseKeepsStep == "PauseLostStep" \notin bad
\* A run that makes progress is never ended by crashes.
ProgressSurvives == "ProgressKilled" \notin bad
\* Cleanup never runs beside a call that still holds the run's last claim.
CleanupAlone == cleanup = "started" => ~open /\ ~lease
\* A pause request is never lost: the sweep of a lease pauses the run it was asked for.
PauseNotLost == "PauseLost" \notin bad
\* The lease sweep never ends a call whose outcome the engine had: that runs the customer's code again.
OutcomeKept == "OutcomeDropped" \notin bad
\* No step of the call that holds the run starts beside its cleanup.
NoStepInCleanup == "StepDuringCleanup" \notin bad
\* A call that moved past a step went on with the saved result, so every later call sees the same past.
SamePast == \A c \in Calls, s \in Steps : used[c][s] # None => used[c][s] = journal[s]
\* A sleeping run always has an open wait that will wake it.
NoLostWake == run = "waiting" => wait = "open"
\* A completed run has every step saved.
CompleteIsWhole == run = "completed" => \A s \in Steps : journal[s] # None
\* Cleanup follows every end that calls for it, and only an end.
CleanupOnlyAtEnd == cleanup # "none" => run \in Final

SavedStays == [][\A s \in Steps : (journal[s] # None => journal'[s] = journal[s])]_vars
FinalStays == [][(run \in Final) => (run' = run)]_vars
\* Nothing is written to the journal of a finished run.
JournalEndsWithRun == [][(run \in Final) => (journal' = journal)]_vars

\* A pause of a run whose claim is open is a request: runs.state stays running until the call ends.
Row(s, o) == IF s = "paused" /\ o THEN "running" ELSE s
RunMovesLegal == [][CodeFirstStep(Row(run, open), Row(run', open'))]_vars

Ends == <>(run \in Final)
CleanupRuns == (run = "canceled") ~> (cleanup = "started")
=============================================================================
