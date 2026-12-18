--------------------------- MODULE ReplayRetention --------------------------
\* A dead letter, its replay, and retention with two ages. The dead letter queue
\* is the dead letters no run names in replay_of_run_id (store.DeadLetterQueuedSQL),
\* and the original is never written, so the replay is the only record that the
\* original was replayed. Run "o" is the original, "r1" its first replay and "r2"
\* a replay made of "o" a second time. A replay may end as a dead letter itself
\* and then be replayed, which makes "s".

EXTENDS Naturals, RunFSM

CONSTANTS
  RunDays,         \* ticks a finished run is kept
  DeadLetterDays,  \* ticks a dead letter is kept
  MaxTime,
  KeepReplay       \* TRUE: a run is kept while the run it replays exists

VARIABLES now, st, at, made

vars == <<now, st, at, made>>

Runs == {"o", "r1", "r2", "s"}
ReplayOf == [r \in Runs |-> CASE r = "r1" -> "o" [] r = "r2" -> "o" [] r = "s" -> "r1" [] OTHER -> "none"]

Exists(r) == st[r] \notin {"none", "gone"}
Final == {"completed", "dead_letter"}

Init ==
  /\ now = 0
  /\ st = [r \in Runs |-> IF r = "o" THEN "dead_letter" ELSE "none"]
  /\ at = [r \in Runs |-> 0]
  /\ made = [r \in Runs |-> 0]

Tick == now < MaxTime /\ now' = now + 1 /\ UNCHANGED <<st, at, made>>

\* store.ReplayDeadLetter: under the lock of the original, refused when a run names it.
Replay(r) ==
  LET original == ReplayOf[r] IN
  /\ original # "none"
  /\ st[r] = "none"
  /\ st[original] = "dead_letter"
  /\ \A other \in Runs : Exists(other) => ReplayOf[other] # original
  /\ st' = [st EXCEPT ![r] = "running"]
  /\ made' = [made EXCEPT ![original] = @ + 1]
  /\ UNCHANGED <<now, at>>

Finish(r) ==
  /\ st[r] = "running"
  /\ \E f \in Final : st' = [st EXCEPT ![r] = f]
  /\ at' = [at EXCEPT ![r] = now]
  /\ UNCHANGED <<now, made>>

\* store.DeleteRetainedRuns.
Delete(r) ==
  /\ st[r] \in Final
  /\ now >= at[r] + (IF st[r] = "dead_letter" THEN DeadLetterDays ELSE RunDays)
  /\ IF KeepReplay /\ ReplayOf[r] # "none" THEN ~Exists(ReplayOf[r]) ELSE TRUE
  /\ st' = [st EXCEPT ![r] = "gone"]
  /\ UNCHANGED <<now, at, made>>

Next == Tick \/ \E r \in Runs : Replay(r) \/ Finish(r) \/ Delete(r)

Spec == Init /\ [][Next]_vars /\ \A r \in Runs : WF_vars(Delete(r)) /\ WF_vars(Finish(r)) /\ WF_vars(Tick)

TypeOK ==
  /\ now \in 0..MaxTime
  /\ st \in [Runs -> {"none", "running", "gone"} \cup Final]
  /\ at \in [Runs -> 0..MaxTime]
  /\ made \in [Runs -> 0..2]

\* A dead letter is replayed from the queue at most once, whatever retention deleted since.
ReplayedOnce == \A r \in Runs : made[r] <= 1

\* A run starts once, moves along the run move table and is deleted only once final.
RunMovesLegal ==
  [][\A r \in Runs :
       \/ st[r] = "none" /\ st'[r] \in {"none", "running"}
       \/ st[r] \in Final /\ st'[r] = "gone"
       \/ st[r] = "gone" /\ st'[r] = "gone"
       \/ st[r] \notin {"none", "gone"} /\ RunStep(st[r], st'[r])]_vars

\* A run that finished early enough is deleted in the end: a replay waits only for its original.
OldRunsGo == \A r \in Runs : (st[r] \in Final /\ at[r] + RunDays + DeadLetterDays <= MaxTime) ~> st[r] = "gone"
=============================================================================
