------------------------------- MODULE Claim -------------------------------
(***************************************************************************)
(* One run, its ready events, the engine processes that claim it, their    *)
(* heartbeats, the lost-worker reapers, and the retry release.             *)
(*                                                                         *)
(* Every action below is one database statement (or one transaction) in    *)
(* the code. README.md names the statement behind each one.                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Workers,            \* engine processes that claim and run
  Reapers,            \* engine processes running the lost-worker reaper
  MaxAttempts,        \* runs.max_attempts
  MaxPauses,          \* operator pause and resume, a requeue that spends nothing
  MaxCrashes,         \* hard kills of a worker
  MaxStalls,          \* leases that lapse while the worker is still alive
  ClaimChecksState,   \* TRUE: the claim updates only a queued run of that generation
  FenceByGeneration,  \* TRUE: holder writes match the claim generation, not the attempt
  AckAfterClaim,      \* TRUE: the PgQue batch is finished only after the claim committed
  ReaperRechecks      \* TRUE: the reaper's write checks generation and lease again

VARIABLES
  state,        \* runs.state
  attempt,      \* runs.attempt
  gen,          \* runs.ready_generation
  retryPending, \* runs.next_retry_at is set: queued, ready event not yet sent
  slot,         \* a run_slots row exists
  lease,        \* "live" or "lapsed": run_attempts.lease_expires_at against now()
  log,          \* generations of the ready events not yet finished in PgQue
  inbox,        \* inbox[w]: the generation worker w read and has not claimed, or 0
  toAck,        \* toAck[w]: a handled event the worker still has to finish, or 0
  tok,          \* tok[w]: generation of the claim w believes it holds, or 0
  held,         \* held[w]: attempt number of that claim, or 0
  seen,         \* seen[r]: generation the reaper's scan found lapsed, or 0
  pauses, crashes, stalls,
  spends,       \* ghost: how many times an attempt was spent
  spentGens,    \* ghost: the claims that spent one
  spentLive,    \* ghost: an attempt was taken from a claim whose lease was live
  staleWrite    \* ghost: a superseded claim's write was accepted

vars == <<state, attempt, gen, retryPending, slot, lease, log, inbox, toAck, tok,
          held, seen, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

Final == {"completed", "dead_letter"}

MaxGen == MaxAttempts + MaxPauses + 2

Init ==
  /\ state = "queued" /\ attempt = 1 /\ gen = 1 /\ retryPending = FALSE
  /\ slot = FALSE /\ lease = "lapsed" /\ log = {1}
  /\ inbox = [w \in Workers |-> 0] /\ toAck = [w \in Workers |-> 0]
  /\ tok = [w \in Workers |-> 0] /\ held = [w \in Workers |-> 0]
  /\ seen = [r \in Reapers |-> 0]
  /\ pauses = 0 /\ crashes = 0 /\ stalls = 0
  /\ spends = 0 /\ spentGens = {} /\ spentLive = FALSE /\ staleWrite = FALSE

\* The predicate every holder write carries.
Accepts(w) ==
  /\ state = "running"
  /\ tok[w] # 0
  /\ IF FenceByGeneration THEN tok[w] = gen ELSE held[w] = attempt

Forget(w) ==
  /\ tok' = [tok EXCEPT ![w] = 0]
  /\ held' = [held EXCEPT ![w] = 0]

\* pgque receive. A batch is redelivered until it is finished.
Receive(w) ==
  /\ inbox[w] = 0 /\ toAck[w] = 0 /\ tok[w] = 0
  /\ \E g \in log :
       /\ inbox' = [inbox EXCEPT ![w] = g]
       /\ log' = IF AckAfterClaim THEN log ELSE log \ {g}
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, lease, toAck, tok, held,
                 seen, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* The claim: one UPDATE ... RETURNING that also writes the attempt and the slot.
ClaimRun(w) ==
  /\ inbox[w] # 0
  /\ LET g == inbox[w]
         ok == IF ClaimChecksState
                 THEN state = "queued" /\ gen = g /\ ~retryPending
                 ELSE state \notin Final /\ gen = g
     IN /\ IF ok
             THEN /\ state' = "running" /\ slot' = TRUE /\ lease' = "live"
                  /\ tok' = [tok EXCEPT ![w] = gen]
                  /\ held' = [held EXCEPT ![w] = attempt]
             ELSE UNCHANGED <<state, slot, lease, tok, held>>
        /\ toAck' = [toAck EXCEPT ![w] = g]
        /\ inbox' = [inbox EXCEPT ![w] = 0]
  /\ UNCHANGED <<attempt, gen, retryPending, log, seen, pauses, crashes, stalls,
                 spends, spentGens, spentLive, staleWrite>>

\* pgque finish_batch, in its own transaction after the claim.
Ack(w) ==
  /\ toAck[w] # 0
  /\ log' = log \ {toAck[w]}
  /\ toAck' = [toAck EXCEPT ![w] = 0]
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, lease, inbox, tok, held,
                 seen, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* The executor's heartbeat extends the lease of its own open attempt.
Heartbeat(w) ==
  /\ Accepts(w) /\ lease = "lapsed"
  /\ lease' = "live"
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, log, inbox, toAck, tok, held,
                 seen, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* The completion write. A rejected write changes nothing.
Complete(w) ==
  /\ tok[w] # 0
  /\ IF Accepts(w)
       THEN /\ state' = "completed" /\ slot' = FALSE
            /\ staleWrite' = (staleWrite \/ tok[w] # gen)
       ELSE UNCHANGED <<state, slot, staleWrite>>
  /\ Forget(w)
  /\ UNCHANGED <<attempt, gen, retryPending, lease, log, inbox, toAck, seen,
                 pauses, crashes, stalls, spends, spentGens, spentLive>>

\* Spend the current attempt: requeue with the next number, or dead-letter.
Spend(claimGen) ==
  /\ spends' = spends + 1
  /\ spentGens' = spentGens \cup {claimGen}
  /\ slot' = FALSE
  /\ IF attempt < MaxAttempts
       THEN /\ state' = "queued" /\ attempt' = attempt + 1 /\ gen' = gen + 1
            /\ retryPending' = TRUE
       ELSE /\ state' = "dead_letter" /\ UNCHANGED <<attempt, gen, retryPending>>

\* The completion write of a failed call.
Fail(w) ==
  /\ tok[w] # 0
  /\ IF Accepts(w)
       THEN /\ Spend(gen)
            /\ staleWrite' = (staleWrite \/ tok[w] # gen)
       ELSE UNCHANGED <<state, attempt, gen, retryPending, slot, spends, spentGens, staleWrite>>
  /\ Forget(w)
  /\ UNCHANGED <<lease, log, inbox, toAck, seen, pauses, crashes, stalls, spentLive>>

\* Operator pause and resume: running to paused to queued, without telling the holder.
PauseResume ==
  /\ state = "running" /\ pauses < MaxPauses
  /\ pauses' = pauses + 1
  /\ state' = "queued" /\ gen' = gen + 1 /\ slot' = FALSE
  /\ log' = log \cup {gen + 1}
  /\ UNCHANGED <<attempt, retryPending, lease, inbox, toAck, tok, held, seen,
                 crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* SIGKILL. Memory is lost; the database and the unfinished batch stay.
Crash(w) ==
  /\ crashes < MaxCrashes
  /\ inbox[w] # 0 \/ toAck[w] # 0 \/ tok[w] # 0
  /\ crashes' = crashes + 1
  /\ inbox' = [inbox EXCEPT ![w] = 0]
  /\ toAck' = [toAck EXCEPT ![w] = 0]
  /\ Forget(w)
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, lease, log, seen, pauses,
                 stalls, spends, spentGens, spentLive, staleWrite>>

NobodyBeats == \A w \in Workers : ~Accepts(w)

\* The lease lapses because the holder is gone.
LapseDead ==
  /\ state = "running" /\ lease = "live" /\ NobodyBeats
  /\ lease' = "lapsed"
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, log, inbox, toAck, tok, held,
                 seen, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* The lease lapses although the holder lives: a long pause or a partition.
Stall ==
  /\ state = "running" /\ lease = "live" /\ ~NobodyBeats /\ stalls < MaxStalls
  /\ stalls' = stalls + 1
  /\ lease' = "lapsed"
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, log, inbox, toAck, tok, held,
                 seen, pauses, crashes, spends, spentGens, spentLive, staleWrite>>

\* The reaper's scan for lapsed leases.
ReapScan(r) ==
  /\ state = "running" /\ lease = "lapsed" /\ seen[r] # gen
  /\ seen' = [seen EXCEPT ![r] = gen]
  /\ UNCHANGED <<state, attempt, gen, retryPending, slot, lease, log, inbox, toAck, tok,
                 held, pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

\* The reaper's write for one run its scan returned.
ReapWrite(r) ==
  /\ seen[r] # 0
  /\ seen' = [seen EXCEPT ![r] = 0]
  /\ IF state = "running" /\ (ReaperRechecks => (gen = seen[r] /\ lease = "lapsed"))
       THEN /\ Spend(gen)
            /\ spentLive' = (spentLive \/ lease = "live")
       ELSE UNCHANGED <<state, attempt, gen, retryPending, slot, spends, spentGens, spentLive>>
  /\ UNCHANGED <<lease, log, inbox, toAck, tok, held, pauses, crashes, stalls, staleWrite>>

\* The due-retry loop: clear next_retry_at and send the ready event in one transaction.
ReleaseRetry ==
  /\ state = "queued" /\ retryPending
  /\ retryPending' = FALSE
  /\ log' = log \cup {gen}
  /\ UNCHANGED <<state, attempt, gen, slot, lease, inbox, toAck, tok, held, seen,
                 pauses, crashes, stalls, spends, spentGens, spentLive, staleWrite>>

Next ==
  \/ \E w \in Workers :
       Receive(w) \/ ClaimRun(w) \/ Ack(w) \/ Heartbeat(w)
         \/ Complete(w) \/ Fail(w) \/ Crash(w)
  \/ \E r \in Reapers : ReapScan(r) \/ ReapWrite(r)
  \/ PauseResume \/ LapseDead \/ Stall \/ ReleaseRetry

Fairness ==
  /\ \A w \in Workers :
       /\ SF_vars(Receive(w))
       /\ WF_vars(ClaimRun(w))
       /\ WF_vars(Ack(w))
       /\ WF_vars(Complete(w) \/ Fail(w))
  /\ \A r \in Reapers : WF_vars(ReapScan(r)) /\ WF_vars(ReapWrite(r))
  /\ WF_vars(LapseDead)
  /\ WF_vars(ReleaseRetry)

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
  /\ state \in {"queued", "running"} \cup Final
  /\ attempt \in 1..MaxAttempts
  /\ gen \in 1..MaxGen
  /\ log \subseteq 1..MaxGen
  /\ \A w \in Workers : tok[w] \in 0..MaxGen

\* A run is held by at most one worker at a time: only one claim's writes are accepted.
OneHolder == Cardinality({w \in Workers : Accepts(w)}) <= 1

\* A superseded claim never writes.
NoStaleWrite == ~staleWrite

\* A slot exists exactly while the run runs, so a count of slots cannot drift.
SlotMatchesState == slot <=> (state = "running")

\* An attempt is spent once, only by the claim that lost it.
AttemptCountedOnce ==
  /\ ~spentLive
  /\ spends = Cardinality(spentGens)
  /\ attempt = IF state = "dead_letter" THEN spends ELSE spends + 1

\* A claimed run never stays claimed forever.
NeverStuckRunning == (state = "running") ~> (state # "running")

\* Every run ends, completed or dead-lettered.
EventuallyFinal == <>(state \in Final)
=============================================================================
