------------------------------- MODULE Claim -------------------------------
(***************************************************************************)
(* The runs of one job with a concurrency limit, their ready events, the   *)
(* engine processes that claim them, their heartbeats, the lost-worker     *)
(* reapers, and the retry release.                                         *)
(*                                                                         *)
(* A lease is not stored. It is the age of the open attempt's heartbeat    *)
(* measured against the length the claim gave it, and a slot row carries   *)
(* no lease of its own.                                                    *)
(*                                                                         *)
(* Every action below is one database statement (or one transaction) in    *)
(* the code. README.md names the statement behind each one.                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, RunFSM

CONSTANTS
  Runs,               \* runs of one job
  Limit,              \* jobs.max_concurrency
  Workers,            \* engine processes that claim and run
  Reapers,            \* engine processes running the lost-worker reaper
  Lease,              \* run_attempts.lease_duration, in ticks
  MaxAttempts,        \* runs.max_attempts
  MaxPauses,          \* operator pause and resume, a requeue that spends nothing
  MaxCrashes,         \* hard kills of a worker
  MaxStalls,          \* leases that lapse while the worker is still alive
  ClaimChecksState,   \* TRUE: the claim updates only a queued run of that generation
  FenceByGeneration,  \* TRUE: holder writes match the claim generation, not the attempt
  AckAfterClaim,      \* TRUE: the PgQue batch is finished only after the claim committed
  ReaperRechecks,     \* TRUE: the reaper's write checks generation and heartbeat again
  LeaseFromHeartbeat, \* TRUE: the lease is derived from heartbeat_at, not from the claim time
  CountEverySlot,     \* TRUE: the limit counts every slot row, whatever its holder's lease
  MaxCancels,         \* moves that name no claim, such as a cancel
  LateReleaseBySeen,  \* FALSE: such a move frees every slot its run has once it holds the run
  MaxLostAcks         \* acks that a crash of the database takes back

VARIABLES
  state,        \* runs.state
  attempt,      \* runs.attempt
  gen,          \* runs.ready_generation
  retryPending, \* runs.next_retry_at is set: queued, ready event not yet sent
  slot,         \* the claim generation whose run_slots row exists, or 0
  age,          \* ticks since run_attempts.heartbeat_at, up to Lease
  claimAge,     \* ticks since the claim, up to Lease; kept only to model the wrong derivation
  log,          \* ready events not yet finished in PgQue
  inbox,        \* inbox[w]: the event worker w read and has not claimed
  toAck,        \* toAck[w]: a handled event the worker still has to finish
  tok,          \* tok[w]: run and generation of the claim w believes it holds
  held,         \* held[w]: attempt number of that claim, or 0
  seen,         \* seen[r]: run and generation the reaper's scan found stale
  beaten,       \* beaten[r]: heartbeat_at changed since that scan read it
  pauses, crashes, stalls, cancels,
  canceling,    \* the cancel waiting for a run's row lock: the run, and the slot its snapshot shows
  acked,        \* the finished events, kept only while an ack can be lost
  lostAcks,
  spends,       \* ghost: how many times an attempt of each run was spent
  spentGens,    \* ghost: the claims that spent one
  spentLive,    \* ghost: an attempt was taken from a claim whose lease was live
  staleWrite    \* ghost: a superseded claim's write was accepted

vars == <<state, attempt, gen, retryPending, slot, age, claimAge, log, inbox, toAck, tok,
          held, seen, beaten, pauses, crashes, stalls, cancels, canceling, acked, lostAcks,
          spends, spentGens, spentLive, staleWrite>>

\* What only a cancel writes.
cancelVars == <<cancels, canceling>>

\* What only an ack and its loss write.
lostVars == <<acked, lostAcks>>

Final == {"completed", "dead_letter", "canceled"}

MaxGen == MaxAttempts + 2 * MaxPauses + 2

None == <<"none", 0>>

Event(x, g) == <<x, g>>

Init ==
  /\ state = [x \in Runs |-> "queued"] /\ attempt = [x \in Runs |-> 1]
  /\ gen = [x \in Runs |-> 1] /\ retryPending = [x \in Runs |-> FALSE]
  /\ slot = [x \in Runs |-> 0]
  /\ age = [x \in Runs |-> 0] /\ claimAge = [x \in Runs |-> 0]
  /\ log = {Event(x, 1) : x \in Runs}
  /\ inbox = [w \in Workers |-> None] /\ toAck = [w \in Workers |-> None]
  /\ tok = [w \in Workers |-> None] /\ held = [w \in Workers |-> 0]
  /\ seen = [r \in Reapers |-> None] /\ beaten = [r \in Reapers |-> FALSE]
  /\ pauses = 0 /\ crashes = 0 /\ stalls = 0 /\ cancels = 0 /\ canceling = None
  /\ acked = {} /\ lostAcks = 0
  /\ spends = [x \in Runs |-> 0] /\ spentGens = {} /\ spentLive = FALSE /\ staleWrite = FALSE

\* The predicate every holder write carries.
Accepts(w) ==
  /\ tok[w] # None
  /\ LET x == tok[w][1] IN
       /\ state[x] = "running"
       /\ IF FenceByGeneration THEN tok[w][2] = gen[x] ELSE held[w] = attempt[x]

Healthy(x) == \E w \in Workers : tok[w][1] = x /\ Accepts(w)

\* What the reaper's scan reads. It is derived from the row, not stored in it.
Lapsed(x) == IF LeaseFromHeartbeat THEN age[x] = Lease ELSE claimAge[x] = Lease

\* The slot rows the claim counts under the job's advisory lock.
Counted == {y \in Runs : slot[y] # 0 /\ (CountEverySlot \/ age[y] < Lease)}

Room == Cardinality(Counted) < Limit

Claimable(e) ==
  LET x == e[1] IN
    IF ClaimChecksState
      THEN state[x] = "queued" /\ gen[x] = e[2] /\ ~retryPending[x]
      ELSE state[x] \notin Final /\ gen[x] = e[2]

\* heartbeat_at is written, so a scan that read the old value no longer matches.
Touch(x) == beaten' = [r \in Reapers |-> beaten[r] \/ seen[r][1] = x]

Forget(w) ==
  /\ tok' = [tok EXCEPT ![w] = None]
  /\ held' = [held EXCEPT ![w] = 0]

\* pgque receive. A batch is redelivered until it is finished. The event of a run over the limit is
\* parked with its run and sent again when there is room (specs/returnbatch). Here it stays in log,
\* and a consumer is only shown to read an event it can act on; the limit can still be taken before
\* its claim.
Receive(w, x) ==
  /\ inbox[w] = None /\ toAck[w] = None /\ tok[w] = None
  /\ \E e \in log :
       /\ e[1] = x
       /\ Claimable(e) => Room
       /\ inbox' = [inbox EXCEPT ![w] = e]
       /\ log' = IF AckAfterClaim THEN log ELSE log \ {e}
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, age, claimAge, toAck, tok, held,
                 seen, beaten, pauses, crashes, stalls, spends, spentGens, spentLive,
                 staleWrite>>

\* The claim: the job's advisory lock, then one UPDATE ... RETURNING that also writes the
\* attempt and the slot.
ClaimRun(w) ==
  /\ inbox[w] # None
  /\ LET e == inbox[w]
         x == e[1]
     IN /\ IF Claimable(e) /\ Room
             THEN /\ state' = [state EXCEPT ![x] = "running"]
                  /\ slot' = [slot EXCEPT ![x] = gen[x]]
                  /\ age' = [age EXCEPT ![x] = 0]
                  /\ claimAge' = [claimAge EXCEPT ![x] = 0]
                  /\ tok' = [tok EXCEPT ![w] = <<x, gen[x]>>]
                  /\ held' = [held EXCEPT ![w] = attempt[x]]
                  /\ toAck' = [toAck EXCEPT ![w] = e]
                  /\ Touch(x)
                  /\ UNCHANGED log
             ELSE IF Claimable(e)
               \* Over the limit: parked, so the event comes again.
               THEN /\ log' = log \cup {e}
                    /\ UNCHANGED <<state, slot, age, claimAge, tok, held, toAck, beaten>>
               ELSE /\ toAck' = [toAck EXCEPT ![w] = e]
                    /\ UNCHANGED <<state, slot, age, claimAge, tok, held, beaten, log>>
        /\ inbox' = [inbox EXCEPT ![w] = None]
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<attempt, gen, retryPending, seen, pauses, crashes, stalls, spends,
                 spentGens, spentLive, staleWrite>>

\* pgque finish_batch, in its own transaction after the claim.
Ack(w) ==
  /\ toAck[w] # None
  /\ log' = log \ {toAck[w]}
  /\ toAck' = [toAck EXCEPT ![w] = None]
  /\ acked' = IF lostAcks < MaxLostAcks THEN acked \cup {toAck[w]} ELSE acked
  /\ UNCHANGED <<cancelVars, lostAcks>>
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, age, claimAge, inbox, tok, held,
                 seen, beaten, pauses, crashes, stalls, spends, spentGens, spentLive,
                 staleWrite>>

\* The ack commits without waiting for the disk, and a crash of the database takes it back: the batch is
\* active again. In the database only an ack that no durable commit followed can be lost, together with those
\* after it. Here any ack can, at any time, which allows more.
LoseAck(e) ==
  /\ lostAcks < MaxLostAcks
  /\ lostAcks' = lostAcks + 1
  /\ log' = log \cup {e}
  /\ acked' = IF lostAcks' < MaxLostAcks THEN acked \ {e} ELSE {}
  /\ UNCHANGED cancelVars
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, age, claimAge, inbox, toAck, tok, held,
                 seen, beaten, pauses, crashes, stalls, spends, spentGens, spentLive,
                 staleWrite>>

\* The executor's heartbeat writes heartbeat_at of its own open attempt and nothing else.
Heartbeat(w) ==
  /\ Accepts(w)
  /\ LET x == tok[w][1] IN
       /\ age[x] > 0
       /\ age' = [age EXCEPT ![x] = 0]
       /\ Touch(x)
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, claimAge, log, inbox, toAck, tok,
                 held, seen, pauses, crashes, stalls, spends, spentGens, spentLive,
                 staleWrite>>

\* The completion write. A rejected write changes nothing.
Complete(w) ==
  /\ tok[w] # None
  /\ LET x == tok[w][1] IN
       IF Accepts(w)
         THEN /\ state' = [state EXCEPT ![x] = "completed"]
              /\ slot' = [slot EXCEPT ![x] = 0]
              /\ staleWrite' = (staleWrite \/ tok[w][2] # gen[x])
         ELSE UNCHANGED <<state, slot, staleWrite>>
  /\ Forget(w)
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<attempt, gen, retryPending, age, claimAge, log, inbox, toAck, seen, beaten,
                 pauses, crashes, stalls, spends, spentGens, spentLive>>

\* Spend the current attempt: requeue with the next number, or dead-letter.
Spend(x) ==
  /\ spends' = [spends EXCEPT ![x] = @ + 1]
  /\ spentGens' = spentGens \cup {<<x, gen[x]>>}
  /\ slot' = [slot EXCEPT ![x] = 0]
  /\ IF attempt[x] < MaxAttempts
       THEN /\ state' = [state EXCEPT ![x] = "queued"]
            /\ attempt' = [attempt EXCEPT ![x] = @ + 1]
            /\ gen' = [gen EXCEPT ![x] = @ + 1]
            /\ retryPending' = [retryPending EXCEPT ![x] = TRUE]
       ELSE /\ state' = [state EXCEPT ![x] = "dead_letter"]
            /\ UNCHANGED <<attempt, gen, retryPending>>

\* The completion write of a failed call.
Fail(w) ==
  /\ tok[w] # None
  /\ LET x == tok[w][1] IN
       IF Accepts(w)
         THEN /\ Spend(x)
              /\ staleWrite' = (staleWrite \/ tok[w][2] # gen[x])
         ELSE UNCHANGED <<state, attempt, gen, retryPending, slot, spends, spentGens,
                          staleWrite>>
  /\ Forget(w)
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<age, claimAge, log, inbox, toAck, seen, beaten, pauses, crashes, stalls,
                 spentLive>>

\* Operator pause and resume: running to paused to queued, without telling the holder. Each of the
\* two moves ends the claim the run had, so the generation goes up by two.
PauseResume(x) ==
  /\ state[x] = "running" /\ pauses < MaxPauses
  /\ pauses' = pauses + 1
  /\ state' = [state EXCEPT ![x] = "queued"]
  /\ gen' = [gen EXCEPT ![x] = @ + 2]
  /\ slot' = [slot EXCEPT ![x] = 0]
  /\ log' = log \cup {Event(x, gen[x] + 2)}
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<attempt, retryPending, age, claimAge, inbox, toAck, tok, held, seen, beaten,
                 crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* SIGKILL. Memory is lost; the database and the unfinished batch stay.
Crash(w) ==
  /\ crashes < MaxCrashes
  /\ inbox[w] # None \/ toAck[w] # None \/ tok[w] # None
  /\ crashes' = crashes + 1
  /\ inbox' = [inbox EXCEPT ![w] = None]
  /\ toAck' = [toAck EXCEPT ![w] = None]
  /\ Forget(w)
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, age, claimAge, log, seen, beaten,
                 pauses, stalls, spends, spentGens, spentLive, staleWrite>>

\* Time passes. A healthy holder beats more often than the lease, so time alone never takes
\* its heartbeat past the lease; the claim keeps getting older.
Tick(x) ==
  /\ state[x] = "running"
  /\ LET beatMoves == age[x] < Lease /\ (age[x] + 1 < Lease \/ ~Healthy(x))
         claimMoves == ~LeaseFromHeartbeat /\ claimAge[x] < Lease
     IN /\ beatMoves \/ claimMoves
        /\ age' = IF beatMoves THEN [age EXCEPT ![x] = @ + 1] ELSE age
        /\ claimAge' = IF claimMoves THEN [claimAge EXCEPT ![x] = @ + 1] ELSE claimAge
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, log, inbox, toAck, tok, held, seen,
                 beaten, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* The lease lapses although the holder lives: a long pause or a partition.
Stall(x) ==
  /\ state[x] = "running" /\ Healthy(x) /\ age[x] < Lease /\ stalls < MaxStalls
  /\ stalls' = stalls + 1
  /\ age' = [age EXCEPT ![x] = Lease]
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, claimAge, log, inbox, toAck, tok,
                 held, seen, beaten, pauses, crashes, spends, spentGens, spentLive, staleWrite>>

\* The reaper's scan for running runs whose open attempt is past its lease.
ReapScan(r, x) ==
  /\ state[x] = "running" /\ Lapsed(x)
  /\ seen[r] # <<x, gen[x]>> \/ beaten[r]
  /\ seen' = [seen EXCEPT ![r] = <<x, gen[x]>>]
  /\ beaten' = [beaten EXCEPT ![r] = FALSE]
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, age, claimAge, log, inbox, toAck,
                 tok, held, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* The reaper's write for one run its scan returned. It does not look at the clock again: a
\* heartbeat_at that did not change is still past the lease.
ReapWrite(r) ==
  /\ seen[r] # None
  /\ seen' = [seen EXCEPT ![r] = None]
  /\ beaten' = [beaten EXCEPT ![r] = FALSE]
  /\ LET x == seen[r][1] IN
       IF state[x] = "running" /\ (ReaperRechecks => (gen[x] = seen[r][2] /\ ~beaten[r]))
         THEN /\ Spend(x)
              /\ spentLive' = (spentLive \/ age[x] < Lease)
         ELSE UNCHANGED <<state, attempt, gen, retryPending, slot, spends, spentGens,
                          spentLive>>
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<age, claimAge, log, inbox, toAck, tok, held, pauses, crashes, stalls,
                 staleWrite>>

\* The due-retry loop: clear next_retry_at and send the ready event in one transaction.
ReleaseRetry(x) ==
  /\ state[x] = "queued" /\ retryPending[x]
  /\ retryPending' = [retryPending EXCEPT ![x] = FALSE]
  /\ log' = log \cup {Event(x, gen[x])}
  /\ UNCHANGED <<cancelVars, lostVars>>
  /\ UNCHANGED <<state, attempt, gen, slot, age, claimAge, inbox, toAck, tok, held, seen,
                 beaten, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* A cancel names no claim. Its statement reads its snapshot and then waits for the run's row lock,
\* and the run can go around in between.
CancelBegin(x) ==
  /\ canceling = None /\ cancels < MaxCancels /\ state[x] \notin Final
  /\ cancels' = cancels + 1
  /\ canceling' = <<x, slot[x]>>
  /\ UNCHANGED lostVars
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, age, claimAge, log, inbox, toAck, tok,
                 held, seen, beaten, pauses, crashes, stalls, spends, spentGens, spentLive,
                 staleWrite>>

\* The lock is free and the statement goes on with the run as it is now. Its own delete finds only
\* the slot its snapshot shows. release_late_claims then reads run_slots afresh and frees what is
\* left, unless it skips a run because the snapshot showed a slot of it.
CancelMove ==
  /\ canceling # None
  /\ canceling' = None
  /\ LET x == canceling[1]
         shown == canceling[2]
         left == IF slot[x] = shown THEN 0 ELSE slot[x]
     IN IF state[x] \notin Final
          THEN /\ state' = [state EXCEPT ![x] = "canceled"]
               /\ slot' = [slot EXCEPT ![x] = IF LateReleaseBySeen /\ shown # 0 THEN left ELSE 0]
               /\ retryPending' = [retryPending EXCEPT ![x] = FALSE]
          ELSE UNCHANGED <<state, slot, retryPending>>
  /\ UNCHANGED lostVars
  /\ UNCHANGED <<attempt, gen, age, claimAge, log, inbox, toAck, tok, held, seen, beaten, pauses,
                 crashes, stalls, cancels, spends, spentGens, spentLive, staleWrite>>

Next ==
  \/ \E w \in Workers :
       \/ \E x \in Runs : Receive(w, x)
       \/ ClaimRun(w) \/ Ack(w) \/ Heartbeat(w) \/ Complete(w) \/ Fail(w) \/ Crash(w)
  \/ \E r \in Reapers : ReapWrite(r) \/ \E x \in Runs : ReapScan(r, x)
  \/ \E x \in Runs : PauseResume(x) \/ Tick(x) \/ Stall(x) \/ ReleaseRetry(x)
                      \/ CancelBegin(x)
  \/ CancelMove
  \/ \E e \in acked : LoseAck(e)

Fairness ==
  /\ \A w \in Workers :
       /\ \A x \in Runs : SF_vars(Receive(w, x))
       /\ WF_vars(ClaimRun(w))
       /\ WF_vars(Ack(w))
       /\ WF_vars(Complete(w) \/ Fail(w))
  /\ \A r \in Reapers :
       /\ WF_vars(ReapWrite(r))
       /\ \A x \in Runs : SF_vars(ReapScan(r, x))
  /\ \A x \in Runs : WF_vars(Tick(x)) /\ WF_vars(ReleaseRetry(x))
  /\ WF_vars(CancelMove)

Spec == Init /\ [][Next]_vars /\ Fairness

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
RunMovesLegal == [][\A x \in Runs : RunStep(state[x], state'[x])]_vars

TypeOK ==
  /\ state \in [Runs -> {"queued", "running"} \cup Final]
  /\ attempt \in [Runs -> 1..MaxAttempts]
  /\ gen \in [Runs -> 1..MaxGen]
  /\ slot \in [Runs -> 0..MaxGen]
  /\ age \in [Runs -> 0..Lease]
  /\ log \subseteq (Runs \X (1..MaxGen))
  /\ \A w \in Workers : tok[w] = None \/ tok[w] \in Runs \X (1..MaxGen)

\* A run is held by at most one worker at a time: only one claim's writes are accepted.
OneHolder ==
  \A x \in Runs : Cardinality({w \in Workers : tok[w][1] = x /\ Accepts(w)}) <= 1

\* A superseded claim never writes.
NoStaleWrite == ~staleWrite

\* A slot exists exactly while the run runs, so a count of slots cannot drift.
SlotMatchesState == \A x \in Runs : slot[x] = (IF state[x] = "running" THEN gen[x] ELSE 0)

\* The job's concurrency limit holds, a stalled holder included.
LimitHeld == Cardinality({x \in Runs : state[x] = "running"}) <= Limit

\* An attempt is spent once, only by the claim that lost it.
AttemptCountedOnce ==
  /\ ~spentLive
  /\ \A x \in Runs :
       /\ spends[x] = Cardinality({s \in spentGens : s[1] = x})
       /\ attempt[x] = IF state[x] = "dead_letter" THEN spends[x] ELSE spends[x] + 1

\* A claimed run never stays claimed forever.
NeverStuckRunning ==
  \A x \in Runs : (state[x] = "running") ~> (state[x] # "running")

\* Every run ends, completed or dead-lettered.
EventuallyFinal == <>(\A x \in Runs : state[x] \in Final)
=============================================================================
