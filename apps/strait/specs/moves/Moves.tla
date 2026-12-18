------------------------------- MODULE Moves -------------------------------
(***************************************************************************)
(* Batched run moves: the completion coalescer of one engine process, the  *)
(* batch move statement it flushes through, and the reaper's batch.        *)
(*                                                                         *)
(* Every action below is one step the code cannot split: a statement (its  *)
(* own transaction), or a change to the coalescer under its mutex.         *)
(* README.md names the code behind each one.                               *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, RunFSM

CONSTANTS
  Runs,              \* the job runs
  MaxGen,            \* claims of one run (ready_generation 1..MaxGen)
  Poison,            \* completions whose value makes a statement fail, a subset of Runs \X 1..MaxGen
  MaxRequeues,       \* reaper requeues of running runs
  MaxSdkWrites,      \* SDK complete calls that race the executor's completion
  MaxCrashes,        \* hard kills of the engine process
  MaxLostAcks,       \* connections that break around a statement, before it was read or after its commit
  FencePerRow,       \* TRUE: each row of a batch checks its own state and claim generation
  PerRowResult,      \* TRUE: a refused row fails alone
  AckAfterCommit,    \* TRUE: a waiter is answered only after the statement committed
  IsolateErrors,     \* TRUE: a batch that fails on one row is applied again one row at a time
  RepeatWritesOnce,  \* TRUE: a repeated move writes its delivery only when it is missing
  FlushOnShutdown,   \* TRUE: the process exits only after the coalescer is empty
  RetryLost,         \* TRUE: a holder whose connection broke reports again
  EndWithoutValue    \* TRUE: a holder whose value was refused ends its attempt without the value

ASSUME Poison \subseteq (Runs \X (1..MaxGen))

\* Values for Poison, which a .cfg cannot write as a set of tuples.
NoPoison == {}
OnePoison == {<<CHOOSE r \in Runs : TRUE, 1>>}

\* A completion is the executor that holds claim g of run r reporting its result.
Completions == Runs \X (1..MaxGen)
Run(c) == c[1]
Gen(c) == c[2]
Nobody == 0
Sdk == MaxGen + 1

VARIABLES
  st,        \* st[r]: runs.state, "running", "queued" or "done"
  gen,       \* gen[r]: runs.ready_generation
  doneBy,    \* doneBy[r]: Nobody, Sdk, or the generation of the completion that ended the run
  dlv,       \* dlv[r]: webhook delivery rows of the run's job webhook
  c_,        \* c_[c]: where completion c is
  batches,   \* batches a leader took from the coalescer and has not flushed
  seen,      \* the reaper's last scan: <<run, generation>> pairs
  up,        \* the engine process is alive
  draining,  \* shutdown began: no window, flush at once
  exited,    \* the process returned from its drain
  bare,      \* completions that are reported without the value that was refused
  requeues, sdkWrites, crashes, lostAcks,
  applied,   \* ghost: applied[c] times c's move changed its run
  staleMove, \* ghost: a write under an old generation changed a run
  collateral \* ghost: a healthy completion was failed by another row

vars == <<st, gen, doneBy, dlv, c_, batches, seen, up, draining, exited, bare,
          requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

\* "idle": the holder has not reported yet. "again": it got an error and has to report again.
\* "pending": in the coalescer. "batched": a leader took it. "moved": its row committed,
\* the waiter not yet answered. "refused": the batch committed without it, not yet
\* explained. "ok" and "failed": the waiter's answer. "lost": the process died first.
Places == {"idle", "again", "pending", "batched", "moved", "refused", "ok", "failed", "lost"}
Open == {"again", "pending", "batched", "moved", "refused"}

Init ==
  /\ st = [r \in Runs |-> "running"]
  /\ gen = [r \in Runs |-> 1]
  /\ doneBy = [r \in Runs |-> Nobody]
  /\ dlv = [r \in Runs |-> 0]
  /\ c_ = [c \in Completions |-> "idle"]
  /\ batches = {}
  /\ seen = {}
  /\ bare = {}
  /\ up = TRUE /\ draining = FALSE /\ exited = FALSE
  /\ requeues = 0 /\ sdkWrites = 0 /\ crashes = 0 /\ lostAcks = 0
  /\ applied = [c \in Completions |-> 0]
  /\ staleMove = FALSE /\ collateral = FALSE

Held(c) == Gen(c) <= gen[Run(c)]  \* the claim of c was made

\* The executor hands its completion to the coalescer.
Submit(c) ==
  /\ up /\ ~exited
  /\ c_[c] \in {"idle", "again"} /\ Held(c)
  /\ c_' = [c_ EXCEPT ![c] = "pending"]
  /\ UNCHANGED <<bare, st, gen, doneBy, dlv, batches, seen, up, draining, exited,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

\* The window of a leader ends, or its batch is full, or shutdown cut the window: the leader
\* takes what is pending. Any non-empty subset stands for any arrival timing.
Take ==
  /\ up /\ ~exited
  /\ \E b \in SUBSET {c \in Completions : c_[c] = "pending"} :
       /\ b # {}
       /\ draining => b = {c \in Completions : c_[c] = "pending"}
       /\ batches' = batches \cup {b}
       /\ c_' = [c \in Completions |->
                   IF c \notin b THEN c_[c]
                   ELSE IF AckAfterCommit THEN "batched" ELSE "ok"]
  /\ UNCHANGED <<bare, st, gen, doneBy, dlv, seen, up, draining, exited,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

\* The row predicate of the batch statement.
Matches(c) ==
  /\ st[Run(c)] = "running"
  /\ FencePerRow => gen[Run(c)] = Gen(c)

\* At most one row of a statement updates a run.
Winners(rows) == {w \in rows : \A o \in rows : Run(o) = Run(w) => Gen(w) >= Gen(o)}

Effects(w) ==
  /\ st' = [r \in Runs |-> IF \E c \in w : Run(c) = r THEN "done" ELSE st[r]]
  /\ doneBy' = [r \in Runs |->
                  IF \E c \in w : Run(c) = r THEN Gen(CHOOSE c \in w : Run(c) = r) ELSE doneBy[r]]
  /\ dlv' = [r \in Runs |-> dlv[r] + Cardinality({c \in w : Run(c) = r})]
  /\ applied' = [c \in Completions |-> applied[c] + (IF c \in w THEN 1 ELSE 0)]
  /\ staleMove' = (staleMove \/ \E c \in w : gen[Run(c)] # Gen(c))

Answer(f) == IF AckAfterCommit THEN f ELSE c_

\* The completions of a batch whose value the database refuses.
Refused(b) == (b \cap Poison) \ bare

\* The batch statement: moves, delivery rows and nothing else, in one transaction.
Flush(b) ==
  /\ up /\ b \in batches
  /\ Refused(b) = {}
  /\ LET matched == Winners({c \in b : Matches(c)})
         won == IF PerRowResult \/ matched = b THEN matched ELSE {}
     IN /\ Effects(won)
        /\ c_' = Answer([c \in Completions |->
                   IF c \notin b THEN c_[c]
                   ELSE IF c \in won THEN "moved" ELSE "refused"])
        /\ collateral' = (collateral \/ \E c \in matched \ won : TRUE)
  /\ batches' = batches \ {b}
  /\ UNCHANGED <<bare, gen, seen, up, draining, exited, requeues, sdkWrites, crashes, lostAcks>>

\* The statement fails on a poisoned row and writes nothing. With isolation the leader
\* applies each row of the batch alone; without it every waiter is told it failed. The holder of
\* the value then fails its attempt, which is a move with an error text in place of the value.
FlushPoisoned(b) ==
  /\ up /\ b \in batches
  /\ Refused(b) # {}
  /\ IF IsolateErrors /\ Cardinality(b) > 1
       THEN /\ batches' = (batches \ {b}) \cup {{c} : c \in b}
            /\ UNCHANGED <<c_, bare, collateral>>
       ELSE /\ batches' = batches \ {b}
            /\ c_' = Answer([c \in Completions |->
                       IF c \notin b THEN c_[c]
                       ELSE IF EndWithoutValue /\ c \in Refused(b) THEN "again" ELSE "failed"])
            /\ bare' = IF EndWithoutValue THEN bare \cup Refused(b) ELSE bare
            /\ collateral' = (collateral \/ \E c \in b \ Refused(b) : Matches(c))
  /\ UNCHANGED <<st, gen, doneBy, dlv, seen, up, draining, exited,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove>>

\* What a waiter does about a broken connection.
AfterLost == IF RetryLost THEN "again" ELSE "failed"

\* The connection broke before the server read the statement: nothing is written.
LoseStatement(b) ==
  /\ up /\ b \in batches
  /\ lostAcks < MaxLostAcks /\ AckAfterCommit
  /\ c_' = [c \in Completions |-> IF c \in b THEN AfterLost ELSE c_[c]]
  /\ batches' = batches \ {b}
  /\ lostAcks' = lostAcks + 1
  /\ UNCHANGED <<st, gen, doneBy, dlv, seen, up, draining, exited, bare,
                 requeues, sdkWrites, crashes, applied, staleMove, collateral>>

\* The statement committed, but the connection broke before the answer arrived. Every
\* waiter gets the same error as above and reports again.
LoseAck(b) ==
  /\ up /\ b \in batches
  /\ Refused(b) = {}
  /\ lostAcks < MaxLostAcks /\ AckAfterCommit
  /\ LET won == Winners({c \in b : Matches(c)})
     IN Effects(won)
  /\ c_' = [c \in Completions |-> IF c \in b THEN AfterLost ELSE c_[c]]
  /\ batches' = batches \ {b}
  /\ lostAcks' = lostAcks + 1
  /\ UNCHANGED <<bare, gen, seen, up, draining, exited, requeues, sdkWrites, crashes, collateral>>

\* A moved row's waiter is answered.
AnswerMoved(c) ==
  /\ up /\ c_[c] = "moved"
  /\ c_' = [c_ EXCEPT ![c] = "ok"]
  /\ UNCHANGED <<bare, st, gen, doneBy, dlv, batches, seen, up, draining, exited,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

\* The read of a refused row and, for a repeat of a move that already happened under this
\* claim, the write of the rows that move should have left, in one more statement.
Explain(c) ==
  /\ up /\ c_[c] = "refused"
  /\ LET r == Run(c)
         repeat == st[r] = "done" /\ gen[r] = Gen(c)
     IN /\ c_' = [c_ EXCEPT ![c] = IF repeat THEN "ok" ELSE "failed"]
        /\ dlv' = [dlv EXCEPT ![r] =
                     IF repeat /\ (RepeatWritesOnce => dlv[r] = 0) THEN dlv[r] + 1 ELSE dlv[r]]
  /\ UNCHANGED <<bare, st, gen, doneBy, batches, seen, up, draining, exited,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

\* The customer's code calls SDK complete under the claim before the executor reports. That
\* path writes no job webhook delivery; the executor's repeat does.
SdkComplete(r) ==
  /\ sdkWrites < MaxSdkWrites /\ st[r] = "running"
  /\ <<r, gen[r]>> \notin Poison
  /\ sdkWrites' = sdkWrites + 1
  /\ st' = [st EXCEPT ![r] = "done"]
  /\ doneBy' = [doneBy EXCEPT ![r] = Sdk]
  /\ UNCHANGED <<bare, gen, dlv, c_, batches, seen, up, draining, exited,
                 requeues, crashes, lostAcks, applied, staleMove, collateral>>

\* The reaper's scan for lapsed leases, any subset of the running runs.
ReapScan ==
  /\ seen = {}
  /\ requeues < MaxRequeues
  /\ \E s \in SUBSET {r \in Runs : st[r] = "running" /\ gen[r] < MaxGen} :
       /\ s # {}
       /\ seen' = {<<r, gen[r]>> : r \in s}
  /\ UNCHANGED <<bare, st, gen, doneBy, dlv, c_, batches, up, draining, exited,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

\* The reaper's batch: one statement that requeues every scanned run whose row still matches.
\* The reaper may be another process, so it does not depend on up.
ReapBatch ==
  /\ seen # {}
  /\ LET won == {s \in seen : st[Run(s)] = "running" /\ (FencePerRow => gen[Run(s)] = Gen(s))}
         hit == {Run(s) : s \in won}
     IN /\ st' = [r \in Runs |-> IF r \in hit THEN "queued" ELSE st[r]]
        /\ gen' = [r \in Runs |-> IF r \in hit /\ gen[r] < MaxGen THEN gen[r] + 1 ELSE gen[r]]
        /\ staleMove' = (staleMove \/ \E s \in won : gen[Run(s)] # Gen(s))
  /\ seen' = {}
  /\ requeues' = requeues + 1
  /\ UNCHANGED <<bare, doneBy, dlv, c_, batches, up, draining, exited,
                 sdkWrites, crashes, lostAcks, applied, collateral>>

\* A queued run is claimed again, under the generation the requeue gave it.
Claim(r) ==
  /\ st[r] = "queued"
  /\ st' = [st EXCEPT ![r] = "running"]
  /\ UNCHANGED <<bare, gen, doneBy, dlv, c_, batches, seen, up, draining, exited,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

\* SIGKILL. The coalescer is memory; committed statements stay.
Crash ==
  /\ up /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ up' = FALSE
  /\ c_' = [c \in Completions |-> IF c_[c] \in Open \cup {"idle"} THEN "lost" ELSE c_[c]]
  /\ batches' = {}
  /\ UNCHANGED <<bare, st, gen, doneBy, dlv, seen, draining, exited,
                 requeues, sdkWrites, lostAcks, applied, staleMove, collateral>>

BeginShutdown ==
  /\ up /\ ~draining
  /\ draining' = TRUE
  /\ UNCHANGED <<bare, st, gen, doneBy, dlv, c_, batches, seen, up, exited,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

\* The drain returns and the process exits: whatever is still open dies with it. Completions
\* not yet reported belong to runs the drain gave up on, which the reaper recovers.
Exit ==
  /\ up /\ draining /\ ~exited
  /\ FlushOnShutdown => \A c \in Completions : c_[c] \notin Open
  /\ exited' = TRUE
  /\ c_' = [c \in Completions |-> IF c_[c] \in Open THEN "lost" ELSE c_[c]]
  /\ batches' = {}
  /\ UNCHANGED <<bare, st, gen, doneBy, dlv, seen, up, draining,
                 requeues, sdkWrites, crashes, lostAcks, applied, staleMove, collateral>>

Next ==
  \/ \E c \in Completions : Submit(c) \/ AnswerMoved(c) \/ Explain(c)
  \/ Take
  \/ \E b \in batches : Flush(b) \/ FlushPoisoned(b) \/ LoseStatement(b) \/ LoseAck(b)
  \/ \E r \in Runs : SdkComplete(r) \/ Claim(r)
  \/ ReapScan \/ ReapBatch
  \/ Crash \/ BeginShutdown \/ Exit

Fairness ==
  /\ WF_vars(Take)
  /\ WF_vars(\E b \in batches : Flush(b) \/ FlushPoisoned(b))
  /\ \A c \in Completions : WF_vars(AnswerMoved(c)) /\ WF_vars(Explain(c))
  /\ \A c \in Completions : WF_vars(c_[c] = "again" /\ Submit(c))

Spec == Init /\ [][Next]_vars /\ Fairness

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
Real(s) == CASE s = "done" -> {"completed", "failed", "dead_letter"} [] OTHER -> {s}
RunMovesLegal == [][\A r \in Runs : LiftedStep(Real(st[r]), Real(st'[r]))]_vars

TypeOK ==
  /\ st \in [Runs -> {"running", "queued", "done"}]
  /\ gen \in [Runs -> 1..MaxGen]
  /\ dlv \in [Runs -> 0..3]
  /\ c_ \in [Completions -> Places]
  /\ batches \subseteq SUBSET Completions
  /\ bare \subseteq Completions

\* No completion moves its run twice, however often it is reported again.
AppliedAtMostOnce == \A c \in Completions : applied[c] <= 1

\* A write under an old claim generation never changes a run.
StaleNeverMoves == ~staleMove

\* A waiter told "ok" has its move in the database under its own claim, crash or not.
AckedIsApplied ==
  \A c \in Completions :
    c_[c] = "ok" =>
      /\ st[Run(c)] = "done"
      /\ gen[Run(c)] = Gen(c)
      /\ doneBy[Run(c)] \in {Gen(c), Sdk}

\* The delivery row commits with the move, exactly once.
OneDelivery == \A r \in Runs : dlv[r] <= 1
AckedHasDelivery == \A c \in Completions : c_[c] = "ok" => dlv[Run(c)] = 1

\* A refused or poisoned row fails alone.
NoCollateral == ~collateral

\* A graceful exit loses nothing the coalescer held.
ExitLosesNothing == exited => \A c \in Completions : c_[c] # "lost" \/ crashes > 0

\* Every completion the coalescer holds is answered, unless the process is killed.
EveryWaiterAnswered ==
  \A c \in Completions : (c_[c] = "pending") ~> (c_[c] \in {"ok", "failed", "idle", "lost"})

\* A reported completion ends its run while its claim holds it, whatever broke on the way and whatever
\* its value is, unless the process is gone. Else the run waits for the reaper, which repeats the work.
HoldsRun(c) == st[Run(c)] = "running" /\ gen[Run(c)] = Gen(c)
ReportedIsWritten ==
  \A c \in Completions : (c_[c] = "pending") ~> (~HoldsRun(c) \/ ~up \/ exited)
=============================================================================
