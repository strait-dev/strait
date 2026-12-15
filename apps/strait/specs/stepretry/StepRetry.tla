----------------------------- MODULE StepRetry -----------------------------
\* The retries of one step of a workflow run: tries that fail, a delay that calls and engines must keep,
\* lost replies, calls that die, and another branch that wakes the run during the delay. Design model of
\* P5, written before the code.
EXTENDS Integers, FiniteSets, RunFSM, StepFSM

CONSTANTS
  Max, Delay, Window,  \* the policy: tries, the delay before the next one, no try after this time
  MaxFaults, MaxEmpty, \* bound on crashes and lost replies; calls in a row that save nothing
  MaxWakes, MaxTime,
  \* The rules. Each Broken configuration turns one off.
  NumberedTry,   \* the save of a failure names its try, so a repeat does not count twice
  SavedDelay,    \* the time of the next try is saved with the failure and sent with the journal
  ServerStops,   \* the server ends the step at the last try, or at an error that must not be retried
  WakeSaved,     \* the timer of the next try is a row of the transaction that saves the failure
  LookAtEnd,     \* the end of a call sees that the time of the next try has come
  FatalFinal,    \* the server fails the step at an error that must not be retried
  WindowCheck,   \* the server fails the step when the next try would start after the window
  FixedDelay     \* the time of the next try is fixed by the save; FALSE: each call counts it from its start

VARIABLES
  now, run, live, step, tries, nextAt,
  timer,    \* the row that wakes the run at nextAt
  knows,    \* what the live call knows: the number of saved tries and the time of the next one
  res,      \* the try at hand: "none", "ok", "error" or "fatal"; "sleep": it asks to end the call
  real,     \* tries whose error a client saw
  fatal,    \* an error that must not be retried happened
  lost,     \* tries that died with their call
  empty, saved, faults, wakes, bad

vars == <<now, run, live, step, tries, nextAt, timer, knows, res, real, fatal, lost, empty, saved, faults, wakes, bad>>
Never == 99
Final == {"completed", "failed", "dead_letter"}

Init ==
  /\ now = 0 /\ run = "queued" /\ live = FALSE /\ step = "none" /\ tries = 0 /\ nextAt = 0 /\ timer = FALSE
  /\ knows = [tries |-> 0, at |-> 0] /\ res = "none" /\ real = 0 /\ fatal = FALSE /\ lost = 0
  /\ empty = 0 /\ saved = FALSE /\ faults = 0 /\ wakes = 0 /\ bad = {}

Journal == [tries |-> tries, at |-> IF SavedDelay THEN nextAt ELSE 0]

\* A client that keeps the delay in memory counts it again from the start of each call.
Claim ==
  /\ run = "queued" /\ ~live
  /\ run' = "running" /\ live' = TRUE /\ res' = "none" /\ saved' = FALSE
  /\ nextAt' = IF ~FixedDelay /\ step = "running" THEN now + Delay ELSE nextAt
  /\ knows' = [tries |-> tries, at |-> IF SavedDelay THEN nextAt' ELSE 0]
  /\ UNCHANGED <<now, step, tries, timer, real, fatal, lost, empty, faults, wakes, bad>>

StepOver == step \in {"completed", "failed"}

\* Customer code runs the step once. A step in its delay is blocked, whatever woke the run.
Try ==
  /\ live /\ res = "none" /\ ~StepOver /\ now >= knows.at
  /\ \E r \in {"ok", "error", "fatal"} :
       /\ res' = r /\ fatal' = (fatal \/ r = "fatal")
       /\ real' = IF r = "ok" THEN real ELSE real + 1
  /\ bad' = bad \cup (IF now < nextAt THEN {"Early"} ELSE {})
                \cup (IF now > Window THEN {"AfterWindow"} ELSE {})
                \cup (IF fatal THEN {"AfterFatal"} ELSE {})
  /\ UNCHANGED <<now, run, live, step, tries, nextAt, timer, knows, lost, empty, saved, faults, wakes>>

\* The save of a try. The server computes the next state and the next time from the policy.
Saved(reply) ==
  LET again == NumberedTry /\ res # "ok" /\ knows.tries # tries   \* the row has this try already
      n == tries + 1
      over == IF ServerStops
                THEN n >= Max \/ (FatalFinal /\ res = "fatal") \/ (WindowCheck /\ now + Delay > Window)
                ELSE FALSE
  IN /\ live /\ res \notin {"none", "sleep"}
     /\ IF StepOver \/ again THEN UNCHANGED <<step, tries, nextAt, timer, saved>>
        ELSE /\ tries' = n /\ saved' = TRUE
             /\ step' = IF res = "ok" THEN "completed" ELSE IF over THEN "failed" ELSE "running"
             /\ nextAt' = IF step' = "running" THEN now + Delay ELSE nextAt
             /\ timer' = (step' = "running" /\ WakeSaved)
     /\ IF reply THEN res' = "none" /\ knows' = [tries |-> tries', at |-> IF SavedDelay THEN nextAt' ELSE 0]
                 ELSE UNCHANGED <<res, knows>>
     /\ UNCHANGED <<now, run, live, real, fatal, lost, empty, wakes, bad>>
Save == Saved(TRUE) /\ UNCHANGED faults
\* The save commits and its reply is lost: the client sends it again.
ReplyLost == Saved(FALSE) /\ faults < MaxFaults /\ faults' = faults + 1

\* The client has nothing to do before the next try and asks to end the call.
AskSleep ==
  /\ live /\ res = "none" /\ step = "running" /\ now < knows.at /\ res' = "sleep"
  /\ UNCHANGED <<now, run, live, step, tries, nextAt, timer, knows, real, fatal, lost, empty, saved, faults, wakes, bad>>
\* The server ends it under the lock of the run. The time of the next try may have come by then.
Suspend ==
  /\ live /\ res = "sleep"
  /\ live' = FALSE /\ res' = "none" /\ empty' = 0
  /\ run' = IF LookAtEnd /\ now >= nextAt THEN "queued" ELSE "waiting"
  /\ UNCHANGED <<now, step, tries, nextAt, timer, knows, real, fatal, lost, saved, faults, wakes, bad>>

End ==
  /\ live /\ res = "none" /\ StepOver
  /\ live' = FALSE
  /\ run' = IF step = "completed" THEN "completed" ELSE IF fatal THEN "failed" ELSE "dead_letter"
  /\ UNCHANGED <<now, step, tries, nextAt, timer, knows, res, real, fatal, lost, empty, saved, faults, wakes, bad>>

\* The call dies, perhaps inside the step, and its lease runs out.
Crash ==
  /\ live /\ faults < MaxFaults /\ faults' = faults + 1
  /\ live' = FALSE /\ res' = "none" /\ lost' = lost + 1
  /\ empty' = IF saved THEN 0 ELSE empty + 1
  /\ run' = IF empty' >= MaxEmpty THEN "dead_letter" ELSE "queued"
  /\ UNCHANGED <<now, step, tries, nextAt, timer, knows, real, fatal, saved, wakes, bad>>

\* The timer of the next try, on whichever engine leads. A run that is not waiting needs no wake.
Fire ==
  /\ timer /\ now >= nextAt /\ timer' = FALSE
  /\ run' = IF run = "waiting" THEN "queued" ELSE run
  /\ UNCHANGED <<now, live, step, tries, nextAt, knows, res, real, fatal, lost, empty, saved, faults, wakes, bad>>

\* Another branch of the run gets its event during the delay.
Wake ==
  /\ run = "waiting" /\ wakes < MaxWakes /\ wakes' = wakes + 1 /\ run' = "queued"
  /\ UNCHANGED <<now, live, step, tries, nextAt, timer, knows, res, real, fatal, lost, empty, saved, faults, bad>>

Tick == now < MaxTime /\ step = "running" /\ now < nextAt /\ now' = now + 1
  /\ UNCHANGED <<run, live, step, tries, nextAt, timer, knows, res, real, fatal, lost, empty, saved, faults, wakes, bad>>

Next == Claim \/ Try \/ Save \/ ReplyLost \/ AskSleep \/ Suspend \/ End \/ Crash \/ Fire \/ Wake \/ Tick
Spec == Init /\ [][Next]_vars /\ WF_vars(Claim) /\ WF_vars(Try) /\ WF_vars(Save) /\ WF_vars(AskSleep \/ Suspend)
        /\ WF_vars(End) /\ WF_vars(Fire) /\ WF_vars(Tick)

-----------------------------------------------------------------------------
TypeOK ==
  /\ run \in {"queued", "running", "waiting"} \cup Final /\ step \in {"none"} \cup StepStates
  /\ res \in {"none", "ok", "error", "fatal", "sleep"} /\ live \in BOOLEAN
\* The saved tries never go above the policy, and no more errors were seen than the policy plus lost calls.
NeverAbovePolicy == tries <= Max /\ real <= Max + lost
\* A step fails only after the tries of its policy, an error that must not be retried, or its window.
EveryTryGiven == (step = "failed" /\ ~fatal) => real >= Max \/ now + Delay > Window
\* A try never starts before the delay is over, also after a kill or a wake for another branch.
DelayKept == "Early" \notin bad
\* No try starts after the window of the policy.
WindowKept == "AfterWindow" \notin bad
\* An error that must not be retried stops the step at once, unless its call died before it was saved.
FatalStops == ("AfterFatal" \notin bad) \/ lost > 0
\* A run that sleeps during a delay has a timer that wakes it.
DelayEnds == run = "waiting" => timer
\* The time of the next try moves only with a new try.
DelayStays == [][nextAt' # nextAt => tries' = tries + 1]_vars
RunMovesLegal == [][RunStep(run, run')]_vars
JournalMovesLegal == [][step = "none" \/ JournalStep(step, step')]_vars
Ends == <>(run \in Final)
=============================================================================
