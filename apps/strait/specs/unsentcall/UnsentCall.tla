------------------------------- MODULE UnsentCall -------------------------------
\* A run whose call reached no worker, while the database comes and goes. The
\* executor that claimed the run tries to move it to "waiting" for a bounded time,
\* and its heartbeat goes on meanwhile. The reaper takes a run that is silent for
\* too long, and another executor may claim it. The call may have left an open task
\* row: its commit took, the answer was lost, and the close that followed failed.
\* A tick is one heartbeat interval.
EXTENDS Naturals, RunFSM

CONSTANTS
  Window,       \* ticks the executor retries for
  Stale,        \* ticks of silence after which the reaper takes the run
  MaxOutages, MaxLostAnswers,
  Retries,      \* the move is tried again while the database does not answer
  Fenced,       \* the move applies only under the claim it was made with
  LetsGo,       \* the heartbeat ends when the executor gives up
  AsksTheClaim  \* giving a task up moves the run only under the claim of the task

VARIABLES
  run,          \* the run's state
  claim,        \* its claim generation; the first executor holds 1, and 3 stands for every later one
  spent,        \* the attempt of the unsent call was spent
  task,         \* the task row of the unsent call is open, and the run is on the same attempt
  givenUp,      \* that row was given up while its own claim had the run
  phase,        \* the first executor: "sending", "retrying", "gone"
  beats,        \* the first executor still sends heartbeats
  age,          \* ticks since the last heartbeat that was stored
  tried,        \* the move was tried in this tick
  window,       \* ticks since the first try
  bad,          \* ticks of the window with the database away
  badNow,       \* this tick is one of them
  up, outages, lost,
  stopped,      \* the first process was killed, or its drain budget ended
  silenced,     \* an outage alone kept the heartbeats away for Stale ticks
  stolen        \* the unsent call moved a run that a later claim holds

vars == <<run, claim, spent, phase, beats, age, tried, window, bad, badNow, up, outages, lost,
          stopped, silenced, stolen, task, givenUp>>

Min(a, b) == IF a < b THEN a ELSE b

TypeOK ==
  /\ IsRunState(run)
  /\ claim \in 1..3
  /\ phase \in {"sending", "retrying", "gone"}
  /\ age \in 0..Stale /\ window \in 0..Window /\ bad \in 0..Window
  /\ outages \in 0..MaxOutages /\ lost \in 0..MaxLostAnswers
  /\ {spent, beats, tried, badNow, up, stopped, silenced, stolen, task, givenUp} \subseteq BOOLEAN

Init ==
  /\ run = "running" /\ claim = 1 /\ spent = FALSE
  /\ phase = "sending" /\ beats = TRUE /\ age = 0
  /\ tried = FALSE /\ window = 0 /\ bad = 0 /\ badNow = FALSE
  /\ up = TRUE /\ outages = 0 /\ lost = 0
  /\ stopped = FALSE /\ silenced = FALSE /\ stolen = FALSE
  /\ task = FALSE /\ givenUp = FALSE

\* Who sends heartbeats for the claim the run has now. The second executor lives on.
Beating == run = "running" /\ IF claim = 1 THEN beats ELSE TRUE

\* ---- time and the database ----

CountBad == bad' = IF phase = "retrying" THEN Min(bad + 1, Window) ELSE bad

Down ==
  /\ up /\ outages < MaxOutages
  /\ up' = FALSE /\ outages' = outages + 1
  /\ IF badNow THEN UNCHANGED bad ELSE CountBad
  /\ badNow' = TRUE
  /\ UNCHANGED <<run, claim, spent, phase, beats, age, tried, window, lost, stopped, silenced, stolen,
                 task, givenUp>>

Recover ==
  /\ ~up /\ up' = TRUE
  /\ UNCHANGED <<run, claim, spent, phase, beats, age, tried, window, bad, badNow, outages, lost,
                 stopped, silenced, stolen, task, givenUp>>

\* A tick passes once everyone did what it does in each tick, if the database let it.
Tick ==
  /\ (up /\ Beating) => age = 0
  /\ phase = "retrying" => tried
  /\ age' = Min(age + 1, Stale)
  /\ silenced' = (silenced \/ (age + 1 >= Stale /\ claim = 1 /\ Beating))
  /\ tried' = FALSE
  /\ window' = IF phase = "retrying" THEN Min(window + 1, Window) ELSE window
  /\ IF up THEN UNCHANGED bad ELSE CountBad
  /\ badNow' = ~up
  /\ UNCHANGED <<run, claim, spent, phase, beats, up, outages, lost, stopped, stolen, task, givenUp>>

Beat ==
  /\ up /\ Beating /\ age > 0
  /\ age' = 0
  /\ UNCHANGED <<run, claim, spent, phase, beats, tried, window, bad, badNow, up, outages, lost,
                 stopped, silenced, stolen, task, givenUp>>

\* ---- the executor that holds claim 1 ----

\* The call reached no worker. The first try follows at once.
Unsent ==
  /\ phase = "sending"
  /\ phase' = "retrying"
  /\ task' \in BOOLEAN
  /\ bad' = IF badNow THEN 1 ELSE 0
  /\ UNCHANGED <<run, claim, spent, beats, age, tried, window, badNow, up, outages, lost,
                 stopped, silenced, stolen, givenUp>>

Leave == phase' = "gone" /\ beats' = ~LetsGo

Applies == run = "running" /\ (Fenced => claim = 1)

TryMoves ==
  /\ phase = "retrying" /\ up /\ Applies
  /\ run' = "waiting"
  /\ stolen' = (stolen \/ claim # 1)
  /\ phase' = "gone" /\ beats' = FALSE
  /\ UNCHANGED <<claim, spent, age, tried, window, bad, badNow, up, outages, lost, stopped, silenced,
                 task, givenUp>>

\* The move committed and its answer was lost, so the executor tries again.
TryMovesAnswerLost ==
  /\ phase = "retrying" /\ up /\ Applies /\ lost < MaxLostAnswers
  /\ run' = "waiting" /\ lost' = lost + 1
  /\ stolen' = (stolen \/ claim # 1)
  /\ tried' = TRUE
  /\ IF Retries THEN UNCHANGED <<phase, beats>> ELSE Leave
  /\ UNCHANGED <<claim, spent, age, window, bad, badNow, up, outages, stopped, silenced, task, givenUp>>

\* The run moved on: it waits, another claim holds it, or it ended.
TryRefused ==
  /\ phase = "retrying" /\ up /\ ~Applies
  /\ phase' = "gone" /\ beats' = FALSE
  /\ UNCHANGED <<run, claim, spent, age, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen, task, givenUp>>

TryUnanswered ==
  /\ phase = "retrying" /\ ~up /\ ~tried
  /\ tried' = TRUE
  /\ IF Retries THEN UNCHANGED <<phase, beats>> ELSE Leave
  /\ UNCHANGED <<run, claim, spent, age, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen, task, givenUp>>

\* The window ends after a try that nobody answered.
GiveUp ==
  /\ phase = "retrying" /\ window = Window /\ tried
  /\ Leave
  /\ UNCHANGED <<run, claim, spent, age, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen, task, givenUp>>

\* A kill, or a shutdown whose drain budget ends before the window does.
Stopped ==
  /\ phase # "gone" /\ ~stopped
  /\ stopped' = TRUE /\ phase' = "gone" /\ beats' = FALSE
  /\ UNCHANGED <<run, claim, spent, age, tried, window, bad, badNow, up, outages, lost, silenced,
                 stolen, task, givenUp>>

\* ---- everyone else ----

Reap ==
  /\ up /\ run = "running" /\ age = Stale
  /\ run' = "queued" /\ spent' = (spent \/ claim = 1) /\ task' = FALSE
  /\ UNCHANGED <<claim, phase, beats, age, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen, givenUp>>

\* The worker of the open row disconnects, or the sweep finds it. The run is on the attempt of the row, and
\* maybe on a later claim of it.
GiveTaskUp ==
  /\ up /\ task /\ task' = FALSE
  /\ IF run = "running" /\ (AsksTheClaim => claim = 1)
     THEN /\ run' = "queued" /\ spent' = (spent \/ claim = 1)
          /\ givenUp' = (claim = 1) /\ stolen' = (stolen \/ claim # 1)
     ELSE UNCHANGED <<run, spent, givenUp, stolen>>
  /\ UNCHANGED <<claim, phase, beats, age, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced>>

Wake ==
  /\ up /\ run = "waiting"
  /\ run' = "queued"
  /\ UNCHANGED <<claim, spent, phase, beats, age, tried, window, bad, badNow, up, outages, lost,
                 stopped, silenced, stolen, task, givenUp>>

Claim ==
  /\ up /\ run = "queued"
  /\ run' = "running" /\ claim' = Min(claim + 1, 3) /\ age' = 0
  /\ UNCHANGED <<spent, phase, beats, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen, task, givenUp>>

Finish ==
  /\ up /\ run = "running" /\ claim > 1
  /\ run' = "completed"
  /\ UNCHANGED <<claim, spent, phase, beats, age, tried, window, bad, badNow, up, outages, lost,
                 stopped, silenced, stolen, task, givenUp>>

Cancel ==
  /\ up /\ run \in {"running", "waiting", "queued"}
  /\ run' = "canceled"
  /\ UNCHANGED <<claim, spent, phase, beats, age, tried, window, bad, badNow, up, outages, lost,
                 stopped, silenced, stolen, task, givenUp>>

Next ==
  \/ Down \/ Recover \/ Tick \/ Beat
  \/ Unsent \/ TryMoves \/ TryMovesAnswerLost \/ TryRefused \/ TryUnanswered \/ GiveUp \/ Stopped
  \/ Reap \/ GiveTaskUp \/ Wake \/ Claim \/ Finish \/ Cancel

Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Recover) /\ WF_vars(Tick) /\ WF_vars(Beat)
  /\ WF_vars(Unsent) /\ WF_vars(TryMoves) /\ WF_vars(TryRefused) /\ WF_vars(TryUnanswered)
  /\ WF_vars(GiveUp) /\ WF_vars(Reap) /\ WF_vars(Wake) /\ WF_vars(Claim) /\ WF_vars(Finish)

\* An unsent call costs no attempt, unless the database was away for the whole
\* window or for as long as the reaper waits, the process was stopped, or the row
\* the call left behind was given up before the executor moved the run.
UnsentIsFree == spent => bad = Window \/ silenced \/ stopped \/ givenUp

\* A claim that is over moves nothing: not by its executor, and not by its task.
NeverMovesAnothersRun == ~stolen

EveryRunEnds == <>(run \in FinalRunStates)

RunMovesLegal == [][RunStep(run, run')]_run

=================================================================================
