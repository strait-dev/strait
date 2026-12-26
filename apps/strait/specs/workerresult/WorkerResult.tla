----------------------------- MODULE WorkerResult -----------------------------
(***************************************************************************)
(* The answer of a customer worker, from the worker to the run. The run    *)
(* may be taken from the worker while the answer is on its way: the reaper *)
(* gives up the attempt, a pipeline pauses and resumes it, an engine that  *)
(* shuts down puts it back, or it ends. Each claim of the run makes one    *)
(* worker task, so a claim and its task have one number here.              *)
(*                                                                         *)
(* The worker keeps an answer and reports it again on every new stream, to *)
(* either gateway, so one answer may arrive many times. Three parties      *)
(* apply a recorded answer: the engine that waits for it, the gateway when *)
(* no engine does, and the sweep when the first two are gone. Only a       *)
(* gateway that is an engine too can apply one. Any other leaves it to the *)
(* sweep.                                                                  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, RunFSM

CONSTANTS
    Gateways,
    MaxClaims,
    MaxAttempts,
    MaxConnects,    \* connects of the worker after its first
    MaxKills,       \* kills of the engine or a gateway
    Fence,          \* what the move of the run is checked against
    SweepsEveryTask,  \* the sweep also closes the answers of claims the run has left
    LateByTask,     \* a late answer is kept beside the attempt of its task
    RecordsLate     \* an answer to a task that was given up is recorded when its run has ended

\* "claim":   the claim of the task, in the statement that moves the run.
\* "early":   the claim of the task, when the run is read before the move.
\* "attempt": the attempt of the task, in the statement that moves the run.
\* "none":    the run is running.
ASSUME Fence \in {"claim", "early", "attempt", "none"}
ASSUME SweepsEveryTask \in BOOLEAN /\ LateByTask \in BOOLEAN /\ RecordsLate \in BOOLEAN

Claims == 1..MaxClaims
NoGateway == "none"
Engine == "engine"
Sweep == "sweep"

VARIABLES
    run,        \* runs.state
    attempt,    \* runs.attempt
    claim,      \* runs.ready_generation: the claim that holds or will take the run
    task,       \* worker_tasks.status, by claim
    taskAttempt,\* worker_tasks.attempt, by claim
    waits,      \* claims whose engine waits for the answer
    stream,     \* the gateway the worker is connected to
    answers,    \* answers the worker holds and reports again after a connect
    wire,       \* <<gateway, claim>>: an answer a gateway has read and not recorded
    movers,     \* parties about to apply a recorded answer
    applied,    \* history: how often the answer of a claim moved the run
    appliedTo,  \* history: the claim the run was on when that happened
    late,       \* history: <<claim, attempt>>: an answer kept beside an attempt
    connects, kills

vars == <<run, attempt, claim, task, taskAttempt, waits, stream, answers, wire,
          movers, applied, appliedTo, late, connects, kills>>

runVars == <<run, attempt, claim>>
taskVars == <<task, taskAttempt>>
workerVars == <<stream, answers, connects>>
history == <<applied, appliedTo, late>>

\* "open" is assigned or accepted, "recorded" is result_received or finalizing.
\* "given_up" closed the task without an answer, "closed" with one.
TaskStates == {"none", "open", "recorded", "given_up", "closed"}

\* A mover first reads the run and then writes. read is what it saw.
Movers == [by : Gateways \cup {Engine, Sweep}, claim : Claims,
           read : {"nothing", "current", "left"}]

\* A run that was canceled or timed out keeps a late answer. Any other drops it.
KeepsLate == {"canceled", "timed_out"}

Init ==
    /\ run = "queued" /\ attempt = 1 /\ claim = 1
    /\ task = [c \in Claims |-> "none"]
    /\ taskAttempt = [c \in Claims |-> 0]
    /\ waits = {} /\ stream \in Gateways /\ answers = {} /\ wire = {} /\ movers = {}
    /\ applied = [c \in Claims |-> 0]
    /\ appliedTo = [c \in Claims |-> 0]
    /\ late = {}
    /\ connects = 0 /\ kills = 0

-------------------------------------------------------------------------------
(* The run *)

\* An engine claims the run and sends the task. What can go wrong before the
\* worker has the task is specs/gatewayroute.
ClaimRun ==
    /\ run = "queued" /\ stream # NoGateway
    /\ run' = "running"
    /\ task' = [task EXCEPT ![claim] = "open"]
    /\ taskAttempt' = [taskAttempt EXCEPT ![claim] = attempt]
    /\ waits' = waits \cup {claim}
    /\ UNCHANGED <<attempt, claim, workerVars, wire, movers, history, kills>>

\* The task of a claim the run leaves: closed in the same statement, or left for
\* later. One with a recorded answer is never given up.
Leave(c) ==
    \/ task' = task
    \/ task[c] = "open" /\ task' = [task EXCEPT ![c] = "given_up"]

\* The reaper, the cleanup of a lost stream and the sweep of stale tasks spend
\* the attempt. A pause and resume, and an engine that shuts down, do not: the
\* next claim is then on the same attempt.
Requeue ==
    /\ run = "running" /\ claim < MaxClaims
    /\ run' = "queued" /\ claim' = claim + 1
    /\ \/ attempt' = attempt
       \/ attempt < MaxAttempts /\ attempt' = attempt + 1
    /\ Leave(claim)
    /\ UNCHANGED <<taskAttempt, waits, workerVars, wire, movers, history, kills>>

\* A cancel, a time limit, or the reaper on the last attempt.
EndRun ==
    /\ run = "running"
    /\ run' \in {"canceled", "timed_out", "dead_letter"}
    /\ Leave(claim)
    /\ UNCHANGED <<attempt, claim, taskAttempt, waits, workerVars, wire, movers, history, kills>>

\* The disconnect sweep of a lost worker, on the last attempt, after a call that
\* saved nothing: it fails the task and leaves the run running, as it leaves a
\* job run on its last attempt. The reaper ends the run later (EndRun). An answer
\* that comes in between finds its task given up under a running run and is
\* not recorded; the worker reports it again once the run has ended.
GiveUpLast ==
    /\ run = "running" /\ attempt = MaxAttempts /\ task[claim] = "open"
    /\ task' = [task EXCEPT ![claim] = "given_up"]
    /\ UNCHANGED <<runVars, taskAttempt, waits, workerVars, wire, movers, history, kills>>

\* The cancel of an open task that the end of its run left behind.
CloseTask(c) ==
    /\ task[c] = "open" /\ (run # "running" \/ claim # c)
    /\ task' = [task EXCEPT ![c] = "given_up"]
    /\ UNCHANGED <<runVars, taskAttempt, waits, workerVars, wire, movers, history, kills>>

\* The engine stops waiting: it saw that the task was given up.
StopWaiting(c) ==
    /\ c \in waits /\ (run # "running" \/ claim # c)
    /\ waits' = waits \ {c}
    /\ UNCHANGED <<runVars, taskVars, workerVars, wire, movers, history, kills>>

-------------------------------------------------------------------------------
(* The worker and its gateways *)

Finish(c) ==
    /\ task[c] # "none" /\ c \notin answers
    /\ answers' = answers \cup {c}
    /\ wire' = IF stream = NoGateway THEN wire ELSE wire \cup {<<stream, c>>}
    /\ UNCHANGED <<runVars, taskVars, waits, stream, connects, movers, history, kills>>

Break ==
    /\ stream # NoGateway /\ connects < MaxConnects
    /\ stream' = NoGateway
    /\ UNCHANGED <<runVars, taskVars, waits, answers, connects, wire, movers, history, kills>>

\* The registration reports every answer the worker holds. The old gateway may
\* still be working on what it read before the stream broke.
Connect(g) ==
    /\ stream # g /\ connects < MaxConnects
    /\ stream' = g /\ connects' = connects + 1
    /\ wire' = wire \cup {<<g, c>> : c \in answers}
    /\ UNCHANGED <<runVars, taskVars, waits, answers, movers, history, kills>>

KeepLate(c) ==
    late' = IF run \in KeepsLate
            THEN late \cup {<<c, IF LateByTask THEN taskAttempt[c] ELSE attempt>>}
            ELSE late

\* One statement records an answer with its task, at most once: while the task is
\* open, or after it was given up and its run ended. The engine that waits takes
\* the first kind from there, or this gateway does when it is an engine too. An
\* answer to a task that was given up cannot move the run any more. Nobody waits
\* for it, so this gateway applies it or leaves it to the sweep.
Record(g, c) ==
    /\ <<g, c>> \in wire
    /\ wire' = wire \ {<<g, c>>}
    /\ LET mover == [by |-> IF c \in waits THEN Engine ELSE g, claim |-> c, read |-> "nothing"]
       IN \/ /\ task[c] = "open"
             /\ task' = [task EXCEPT ![c] = "recorded"]
             /\ movers' \in IF c \in waits THEN {movers \cup {mover}} ELSE {movers, movers \cup {mover}}
          \/ /\ task[c] = "given_up" /\ run \notin {"queued", "running"} /\ RecordsLate
             /\ task' = [task EXCEPT ![c] = "recorded"]
             /\ movers' \in {movers, movers \cup {[mover EXCEPT !.by = g]}}
          \/ /\ task[c] # "open"
             /\ ~(task[c] = "given_up" /\ run \notin {"queued", "running"} /\ RecordsLate)
             /\ UNCHANGED <<task, movers>>
    /\ UNCHANGED <<runVars, taskAttempt, waits, workerVars, history, kills>>

-------------------------------------------------------------------------------
(* Applying a recorded answer *)

\* The sweep takes a recorded answer nobody has applied. Its patience is a
\* guess, so the first mover may still be at work.
SweepTask(c) ==
    /\ task[c] = "recorded"
    /\ SweepsEveryTask \/ (run = "running" /\ attempt = taskAttempt[c])
    /\ ~\E m \in movers : m.by = Sweep /\ m.claim = c
    /\ movers' = movers \cup {[by |-> Sweep, claim |-> c, read |-> "nothing"]}
    /\ UNCHANGED <<runVars, taskVars, waits, workerVars, wire, history, kills>>

Read(m) ==
    /\ m.read = "nothing"
    /\ movers' = (movers \ {m}) \cup
        {[m EXCEPT !.read = IF run = "running" /\ claim = m.claim THEN "current" ELSE "left"]}
    /\ UNCHANGED <<runVars, taskVars, waits, workerVars, wire, history, kills>>

Admits(m) ==
    /\ run = "running"
    /\ CASE Fence = "claim"   -> claim = m.claim
         [] Fence = "early"   -> m.read = "current"
         [] Fence = "attempt" -> attempt = taskAttempt[m.claim]
         [] Fence = "none"    -> TRUE

\* The move of the run, one transaction. A failure with attempts left makes the
\* next claim. The bound on claims stands in for the last attempt.
Move(m) ==
    /\ m.read # "nothing" /\ Admits(m)
    /\ \/ run' = "completed" /\ UNCHANGED <<attempt, claim>>
       \/ /\ attempt < MaxAttempts /\ claim < MaxClaims
          /\ run' = "queued" /\ attempt' = attempt + 1 /\ claim' = claim + 1
       \/ /\ attempt = MaxAttempts \/ claim = MaxClaims
          /\ run' = "dead_letter" /\ UNCHANGED <<attempt, claim>>
    /\ applied' = [applied EXCEPT ![m.claim] = @ + 1]
    /\ appliedTo' = [appliedTo EXCEPT ![m.claim] = claim]
    /\ task' = [task EXCEPT ![m.claim] = "closed"]
    /\ movers' = movers \ {m}
    /\ waits' = waits \ {m.claim}
    /\ UNCHANGED <<taskAttempt, workerVars, wire, late, kills>>

\* The move was refused: the run has left the claim. The task is closed, and an
\* ended run may keep the answer. A task another mover closed is left alone.
Refused(m) ==
    /\ m.read # "nothing" /\ ~Admits(m)
    /\ movers' = movers \ {m}
    /\ waits' = waits \ {m.claim}
    /\ IF task[m.claim] = "recorded"
       THEN task' = [task EXCEPT ![m.claim] = "closed"] /\ KeepLate(m.claim)
       ELSE UNCHANGED <<task, late>>
    /\ UNCHANGED <<runVars, taskAttempt, workerVars, wire, applied, appliedTo, kills>>

KillEngine ==
    /\ kills < MaxKills
    /\ waits' = {} /\ movers' = {m \in movers : m.by \in Gateways}
    /\ kills' = kills + 1
    /\ UNCHANGED <<runVars, taskVars, workerVars, wire, history>>

\* Another gateway of the same name may start, so the name stays usable.
KillGateway(g) ==
    /\ kills < MaxKills
    /\ stream' = IF stream = g THEN NoGateway ELSE stream
    /\ wire' = {w \in wire : w[1] # g}
    /\ movers' = {m \in movers : m.by # g}
    /\ kills' = kills + 1
    /\ UNCHANGED <<runVars, taskVars, waits, answers, connects, history>>

-------------------------------------------------------------------------------
Next ==
    \/ ClaimRun \/ Requeue \/ EndRun \/ GiveUpLast \/ Break \/ KillEngine
    \/ \E c \in Claims : CloseTask(c) \/ StopWaiting(c) \/ Finish(c) \/ SweepTask(c)
    \/ \E g \in Gateways : Connect(g) \/ KillGateway(g) \/ \E c \in Claims : Record(g, c)
    \/ \E m \in movers : Read(m) \/ Move(m) \/ Refused(m)

\* The sweep runs again and again, a mover that lives goes on, and so does a
\* gateway with an answer in hand.
Fairness ==
    /\ \A c \in Claims : WF_vars(SweepTask(c))
    /\ WF_vars(\E m \in movers : Read(m) \/ Move(m) \/ Refused(m))
    /\ \A g \in Gateways, c \in Claims : WF_vars(Record(g, c))

Spec == Init /\ [][Next]_vars /\ Fairness

-------------------------------------------------------------------------------
TypeOK ==
    /\ IsRunState(run) /\ attempt \in 1..MaxAttempts /\ claim \in Claims
    /\ task \in [Claims -> TaskStates] /\ taskAttempt \in [Claims -> 0..MaxAttempts]
    /\ waits \subseteq Claims /\ answers \subseteq Claims
    /\ stream \in Gateways \cup {NoGateway}
    /\ wire \subseteq Gateways \X Claims /\ movers \subseteq Movers

\* The answer of an old claim never moves the run.
OldAnswerNeverApplied == \A c \in Claims : appliedTo[c] \in {0, c}

AnswerAppliedOnce == \A c \in Claims : applied[c] <= 1

\* A late answer is kept beside the attempt it answers.
LateBesideItsAttempt == \A l \in late : l[2] = taskAttempt[l[1]]

\* An answer is applied or kept late, never both.
LateIsNotApplied == \A l \in late : applied[l[1]] = 0

\* No recorded answer is left lying.
EveryAnswerSettles == \A c \in Claims : task[c] = "recorded" ~> task[c] # "recorded"

KeptLate(c) == \E l \in late : l[1] = c

\* An answer that reached a gateway after the run was canceled or timed out is
\* kept, unless the gateway was killed before it recorded the answer.
LateAnswerIsKept ==
    \A c \in Claims :
        (task[c] = "given_up" /\ run \in KeepsLate /\ \E g \in Gateways : <<g, c>> \in wire)
            ~> (KeptLate(c) \/ kills > 0)

\* Once recorded it is kept whoever is killed.
RecordedLateIsKept == \A c \in Claims : (task[c] = "recorded" /\ run \in KeepsLate) ~> KeptLate(c)

RunMovesLegal == [][RunStep(run, run')]_run

===============================================================================
