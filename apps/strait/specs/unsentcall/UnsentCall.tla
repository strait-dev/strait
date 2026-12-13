------------------------------- MODULE UnsentCall -------------------------------
\* A run whose call reached no worker, while the database comes and goes. The
\* executor that claimed the run tries to move it to "waiting" for a bounded time,
\* and its heartbeat goes on meanwhile. The reaper takes a run that is silent for
\* too long, and another executor may claim it. A tick is one heartbeat interval.
EXTENDS Naturals, RunFSM

CONSTANTS
  Window,       \* ticks the executor retries for
  Stale,        \* ticks of silence after which the reaper takes the run
  MaxOutages, MaxLostAnswers,
  Retries,      \* the move is tried again while the database does not answer
  Fenced,       \* the move applies only under the claim it was made with
  LetsGo        \* the heartbeat ends when the executor gives up

VARIABLES
  run,          \* the run's state
  claim,        \* its claim generation; the first executor holds 1, and 3 stands for every later one
  spent,        \* the reaper spent the attempt of the unsent call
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
  stolen        \* the first executor moved a run that another one holds

vars == <<run, claim, spent, phase, beats, age, tried, window, bad, badNow, up, outages, lost,
          stopped, silenced, stolen>>

Min(a, b) == IF a < b THEN a ELSE b

TypeOK ==
  /\ IsRunState(run)
  /\ claim \in 1..3
  /\ phase \in {"sending", "retrying", "gone"}
  /\ age \in 0..Stale /\ window \in 0..Window /\ bad \in 0..Window
  /\ outages \in 0..MaxOutages /\ lost \in 0..MaxLostAnswers
  /\ {spent, beats, tried, badNow, up, stopped, silenced, stolen} \subseteq BOOLEAN

Init ==
  /\ run = "running" /\ claim = 1 /\ spent = FALSE
  /\ phase = "sending" /\ beats = TRUE /\ age = 0
  /\ tried = FALSE /\ window = 0 /\ bad = 0 /\ badNow = FALSE
  /\ up = TRUE /\ outages = 0 /\ lost = 0
  /\ stopped = FALSE /\ silenced = FALSE /\ stolen = FALSE

\* Who sends heartbeats for the claim the run has now. The second executor lives on.
Beating == run = "running" /\ IF claim = 1 THEN beats ELSE TRUE

\* ---- time and the database ----

CountBad == bad' = IF phase = "retrying" THEN Min(bad + 1, Window) ELSE bad

Down ==
  /\ up /\ outages < MaxOutages
  /\ up' = FALSE /\ outages' = outages + 1
  /\ IF badNow THEN UNCHANGED bad ELSE CountBad
  /\ badNow' = TRUE
  /\ UNCHANGED <<run, claim, spent, phase, beats, age, tried, window, lost, stopped, silenced, stolen>>

Recover ==
  /\ ~up /\ up' = TRUE
  /\ UNCHANGED <<run, claim, spent, phase, beats, age, tried, window, bad, badNow, outages, lost,
                 stopped, silenced, stolen>>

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
  /\ UNCHANGED <<run, claim, spent, phase, beats, up, outages, lost, stopped, stolen>>

Beat ==
  /\ up /\ Beating /\ age > 0
  /\ age' = 0
  /\ UNCHANGED <<run, claim, spent, phase, beats, tried, window, bad, badNow, up, outages, lost,
                 stopped, silenced, stolen>>

\* ---- the executor that holds claim 1 ----

\* The call reached no worker. The first try follows at once.
Unsent ==
  /\ phase = "sending"
  /\ phase' = "retrying"
  /\ bad' = IF badNow THEN 1 ELSE 0
  /\ UNCHANGED <<run, claim, spent, beats, age, tried, window, badNow, up, outages, lost,
                 stopped, silenced, stolen>>

Leave == phase' = "gone" /\ beats' = ~LetsGo

Applies == run = "running" /\ (Fenced => claim = 1)

TryMoves ==
  /\ phase = "retrying" /\ up /\ Applies
  /\ run' = "waiting"
  /\ stolen' = (stolen \/ claim # 1)
  /\ phase' = "gone" /\ beats' = FALSE
  /\ UNCHANGED <<claim, spent, age, tried, window, bad, badNow, up, outages, lost, stopped, silenced>>

\* The move committed and its answer was lost, so the executor tries again.
TryMovesAnswerLost ==
  /\ phase = "retrying" /\ up /\ Applies /\ lost < MaxLostAnswers
  /\ run' = "waiting" /\ lost' = lost + 1
  /\ stolen' = (stolen \/ claim # 1)
  /\ tried' = TRUE
  /\ IF Retries THEN UNCHANGED <<phase, beats>> ELSE Leave
  /\ UNCHANGED <<claim, spent, age, window, bad, badNow, up, outages, stopped, silenced>>

\* The run moved on: it waits, another claim holds it, or it ended.
TryRefused ==
  /\ phase = "retrying" /\ up /\ ~Applies
  /\ phase' = "gone" /\ beats' = FALSE
  /\ UNCHANGED <<run, claim, spent, age, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen>>

TryUnanswered ==
  /\ phase = "retrying" /\ ~up /\ ~tried
  /\ tried' = TRUE
  /\ IF Retries THEN UNCHANGED <<phase, beats>> ELSE Leave
  /\ UNCHANGED <<run, claim, spent, age, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen>>

\* The window ends after a try that nobody answered.
GiveUp ==
  /\ phase = "retrying" /\ window = Window /\ tried
  /\ Leave
  /\ UNCHANGED <<run, claim, spent, age, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen>>

\* A kill, or a shutdown whose drain budget ends before the window does.
Stopped ==
  /\ phase # "gone" /\ ~stopped
  /\ stopped' = TRUE /\ phase' = "gone" /\ beats' = FALSE
  /\ UNCHANGED <<run, claim, spent, age, tried, window, bad, badNow, up, outages, lost, silenced,
                 stolen>>

\* ---- everyone else ----

Reap ==
  /\ up /\ run = "running" /\ age = Stale
  /\ run' = "queued" /\ spent' = (spent \/ claim = 1)
  /\ UNCHANGED <<claim, phase, beats, age, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen>>

Wake ==
  /\ up /\ run = "waiting"
  /\ run' = "queued"
  /\ UNCHANGED <<claim, spent, phase, beats, age, tried, window, bad, badNow, up, outages, lost,
                 stopped, silenced, stolen>>

Claim ==
  /\ up /\ run = "queued"
  /\ run' = "running" /\ claim' = Min(claim + 1, 3) /\ age' = 0
  /\ UNCHANGED <<spent, phase, beats, tried, window, bad, badNow, up, outages, lost, stopped,
                 silenced, stolen>>

Finish ==
  /\ up /\ run = "running" /\ claim > 1
  /\ run' = "completed"
  /\ UNCHANGED <<claim, spent, phase, beats, age, tried, window, bad, badNow, up, outages, lost,
                 stopped, silenced, stolen>>

Cancel ==
  /\ up /\ run \in {"running", "waiting", "queued"}
  /\ run' = "canceled"
  /\ UNCHANGED <<claim, spent, phase, beats, age, tried, window, bad, badNow, up, outages, lost,
                 stopped, silenced, stolen>>

Next ==
  \/ Down \/ Recover \/ Tick \/ Beat
  \/ Unsent \/ TryMoves \/ TryMovesAnswerLost \/ TryRefused \/ TryUnanswered \/ GiveUp \/ Stopped
  \/ Reap \/ Wake \/ Claim \/ Finish \/ Cancel

Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Recover) /\ WF_vars(Tick) /\ WF_vars(Beat)
  /\ WF_vars(Unsent) /\ WF_vars(TryMoves) /\ WF_vars(TryRefused) /\ WF_vars(TryUnanswered)
  /\ WF_vars(GiveUp) /\ WF_vars(Reap) /\ WF_vars(Wake) /\ WF_vars(Claim) /\ WF_vars(Finish)

\* An unsent call costs no attempt, unless the database was away for the whole
\* window or for as long as the reaper waits, or the process was stopped.
UnsentIsFree == spent => bad = Window \/ silenced \/ stopped

\* An executor that lost its claim moves nothing.
NeverMovesAnothersRun == ~stolen

EveryRunEnds == <>(run \in FinalRunStates)

RunMovesLegal == [][RunStep(run, run')]_run

=================================================================================
