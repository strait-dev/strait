---------------------------- MODULE ProjectTurns ----------------------------
(***************************************************************************)
(* Claims of one ready-event route that several projects share. PgQue hands *)
(* out one batch at a time, so a project with a backlog holds up every      *)
(* event that comes after its batch. A claim of a batch that lasts looks    *)
(* ahead: it takes queued runs of the projects the batch has nothing of,    *)
(* straight from the runs, and gives the projects turns. The events of      *)
(* those runs stay in the log and are read later.                           *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC, RunFSM

CONSTANTS
  Procs,          \* engine processes that share the consumer
  Noisy,          \* runs of the project with the backlog
  Quiet,          \* runs of the other project
  MaxGen,         \* how often a run is queued
  MaxCrash,
  LookEvery,      \* claims a process makes between two looks
  Bound,          \* most noisy claims while a quiet run waits
  LookAhead,      \* FALSE: only the batch is claimed from
  ClaimChecks,    \* FALSE: a claim trusts its event and does not check the run
  KeepsEvent      \* FALSE: a look takes the run's event out of the log

VARIABLES
  state,    \* the run
  gen,      \* its ready generation
  holders,  \* the claims that execute it
  unread,   \* events after the consumer's batch
  batch,    \* events of the consumer's batch, none when every batch is acked
  batchId,
  mem,      \* what each process holds in memory: its batch, its events, the runs it looked up
  since,    \* claims since the process last looked
  passed,   \* noisy claims while a quiet run waits
  crashes

vars == <<state, gen, holders, unread, batch, batchId, mem, since, passed, crashes>>

Runs == Noisy \cup Quiet
Project(r) == IF r \in Quiet THEN "quiet" ELSE "noisy"
Event(r) == [run |-> r, gen |-> gen[r]]
NoBatch == [id |-> 0, ready |-> {}, early |-> {}, turn |-> FALSE]
QuietWaits == \E r \in Quiet : state[r] = "queued"

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
Real(s) == CASE s = "new" -> {"scheduled"} [] s = "done" -> {"completed", "failed"} [] OTHER -> {s}
RunMovesLegal == [][\A r \in Runs : LiftedStep(Real(state[r]), Real(state'[r]))]_vars

TypeOK ==
  /\ state \in [Runs -> {"new", "queued", "running", "done"}]
  /\ gen \in [Runs -> 0..MaxGen]
  /\ holders \in [Runs -> SUBSET (Procs \X (1..MaxGen))]
  /\ since \in [Procs -> 0..LookEvery]
  /\ crashes \in 0..MaxCrash

Init ==
  /\ state = [r \in Runs |-> "new"]
  /\ gen = [r \in Runs |-> 0]
  /\ holders = [r \in Runs |-> {}]
  /\ unread = {}
  /\ batch = {}
  /\ batchId = 0
  /\ mem = [p \in Procs |-> NoBatch]
  /\ since = [p \in Procs |-> 0]
  /\ passed = 0
  /\ crashes = 0

(* The run and its ready event commit together. *)
Queue(r) ==
  /\ state[r] = "new"
  /\ state' = [state EXCEPT ![r] = "queued"]
  /\ gen' = [gen EXCEPT ![r] = 1]
  /\ unread' = unread \cup {[run |-> r, gen |-> 1]}
  /\ passed' = IF r \in Quiet /\ ~QuietWaits THEN 0 ELSE passed
  /\ UNCHANGED <<holders, batch, batchId, mem, since, crashes>>

(* A process reads the consumer's batch, which is the next one when the last was acked. *)
Receive(p) ==
  /\ mem[p].id = 0
  /\ \/ /\ batch # {}
        /\ mem' = [mem EXCEPT ![p] = [NoBatch EXCEPT !.id = batchId, !.ready = batch]]
        /\ UNCHANGED <<unread, batch, batchId>>
     \/ /\ batch = {}
        /\ unread # {}
        /\ batch' = unread
        /\ unread' = {}
        /\ batchId' = batchId + 1
        /\ mem' = [mem EXCEPT ![p] = [NoBatch EXCEPT !.id = batchId + 1, !.ready = unread]]
  /\ UNCHANGED <<state, gen, holders, since, passed, crashes>>

(* The projects the process has no event of get their queued runs looked up. *)
Look(p) ==
  /\ LookAhead
  /\ mem[p].ready # {}
  /\ since[p] > 0
  /\ LET held == {Project(e.run) : e \in mem[p].ready}
         found == {Event(r) : r \in {q \in Runs : state[q] = "queued" /\ Project(q) \notin held}}
     IN /\ mem' = [mem EXCEPT ![p].early = found]
        /\ unread' = IF KeepsEvent THEN unread ELSE unread \ found
  /\ since' = [since EXCEPT ![p] = 0]
  /\ UNCHANGED <<state, gen, holders, batch, batchId, passed, crashes>>

(* A noisy run may go only when the process has no quiet one, or had the turn before. *)
MayTake(p, e) ==
  \/ e.run \in Quiet
  \/ /\ LookAhead => since[p] < LookEvery
     /\ \/ \A o \in mem[p].ready \cup mem[p].early : o.run \in Noisy
        \/ ~mem[p].turn

(* One claim: a compare-and-set on the run. An event whose run left the generation is done with. *)
Claim(p, e) ==
  /\ mem[p].ready # {}
  /\ e \in mem[p].ready \cup mem[p].early
  /\ MayTake(p, e)
  /\ LET r == e.run
         wins == ~ClaimChecks \/ (state[r] = "queued" /\ gen[r] = e.gen)
     IN /\ state' = IF wins THEN [state EXCEPT ![r] = "running"] ELSE state
        /\ holders' = IF wins THEN [holders EXCEPT ![r] = @ \cup {<<p, e.gen>>}] ELSE holders
        /\ passed' = IF wins /\ r \in Noisy /\ QuietWaits THEN passed + 1
                     ELSE IF wins /\ r \in Quiet THEN 0 ELSE passed
        /\ since' = IF LookAhead /\ wins /\ r \in Noisy THEN [since EXCEPT ![p] = @ + 1] ELSE since
        /\ mem' = [mem EXCEPT ![p].ready = @ \ {e}, ![p].early = @ \ {e},
                              ![p].turn = IF wins THEN r \in Noisy ELSE @]
  /\ UNCHANGED <<gen, unread, batch, batchId, crashes>>

(* The batch is acked when no event of it is left. What was looked up is dropped. *)
Ack(p) ==
  /\ mem[p].id # 0
  /\ mem[p].ready = {}
  /\ batch' = IF mem[p].id = batchId THEN {} ELSE batch
  /\ mem' = [mem EXCEPT ![p] = NoBatch]
  /\ UNCHANGED <<state, gen, holders, unread, batchId, since, passed, crashes>>

(* The run ends, or is queued again with a new generation and event: a retry, or the reaper's
   move of a run whose process died. *)
End(r) ==
  /\ state[r] = "running"
  /\ holders' = [holders EXCEPT ![r] = {}]
  /\ \/ /\ state' = [state EXCEPT ![r] = "done"]
        /\ UNCHANGED <<gen, unread, passed>>
     \/ /\ gen[r] < MaxGen
        /\ state' = [state EXCEPT ![r] = "queued"]
        /\ gen' = [gen EXCEPT ![r] = @ + 1]
        /\ unread' = unread \cup {[run |-> r, gen |-> gen[r] + 1]}
        /\ passed' = IF r \in Quiet /\ ~QuietWaits THEN 0 ELSE passed
  /\ UNCHANGED <<batch, batchId, mem, since, crashes>>

(* A killed process loses its memory. *)
Crash(p) ==
  /\ crashes < MaxCrash
  /\ mem[p].id # 0
  /\ crashes' = crashes + 1
  /\ mem' = [mem EXCEPT ![p] = NoBatch]
  /\ since' = [since EXCEPT ![p] = 0]
  /\ UNCHANGED <<state, gen, holders, unread, batch, batchId, passed>>

Next ==
  \/ \E r \in Runs : Queue(r) \/ End(r)
  \/ \E p \in Procs :
       \/ Receive(p) \/ Look(p) \/ Ack(p) \/ Crash(p)
       \/ \E e \in mem[p].ready \cup mem[p].early : Claim(p, e)

Spec == Init /\ [][Next]_vars

(* A run is executed by one claim at a time. *)
OneHolder == \A r \in Runs : Cardinality(holders[r]) <= 1

(* A queued run always has an event that is still to be read, so a crash loses no run. *)
EventKept == \A r \in Runs : state[r] = "queued" => Event(r) \in unread \cup batch

(* A waiting quiet run is passed by a bounded number of noisy ones, however long their backlog. *)
PassedBounded == passed <= Bound
=============================================================================
