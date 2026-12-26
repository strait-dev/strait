--------------------------- MODULE LeaderFailover ---------------------------
(***************************************************************************)
(* A singleton loop leads while its session holds an advisory lock, on one *)
(* of several engine processes. Three things end a leader: its process     *)
(* stops (a kill, or a deploy that replaces the processes one by one), or  *)
(* the network to its session dies silently. Then the leader notices when  *)
(* its ping times out (DetectAfter minutes of silence) and stops, and the  *)
(* server frees the lock when the session has been idle for its lease      *)
(* (ReleaseAfter). A standby takes the lock once it is free.               *)
(*                                                                         *)
(* The work of the loop is the schedule leader's: it reads the next time   *)
(* that is due, and commits its run in a transaction on another session.   *)
(* That session does not know whether the lock is still held, so a leader  *)
(* that is replaced without knowing it can still commit. The fence is the  *)
(* fire key, which is unique: a second run for one time is refused.        *)
(*                                                                         *)
(* Another loop, the reaper, looks for lost runs under the same kind of    *)
(* lock. How soon it finds one depends on what else its pass waits for.    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Processes,    \* the engine processes
    DetectAfter,  \* silence after which a leader drops its session and stops
    ReleaseAfter, \* silence after which the server ends the session
    MaxSilence,
    Cuts,         \* how many lock sessions lose their network
    Stops,        \* how often each process is stopped and started again
    Rolling,      \* a process is stopped only while every other one is up
    Times,        \* the schedule's fire times are 1..Times
    FireKey,      \* a fire claims its unique key in the transaction of its run
    Losses,       \* how many runs lose their engine or worker
    ScanEvery,    \* ticks between two looks for lost runs of one leader
    CallTicks,    \* how long the endpoints of customers can keep a caller waiting
    CallsInPass   \* the pass that looks for lost runs also calls those endpoints

VARIABLES
    holder,       \* process whose session holds the lock on the server
    working,      \* processes whose loop is running as leader
    cut,          \* the process whose lock session lost its network, or none
    silence,      \* ticks since the network was lost
    cutsLeft,
    pc,
    stopsLeft,
    due,          \* the next fire time no run was committed for
    firing,       \* the fire time a process read and has not committed, or 0
    runs,         \* committed runs of each fire time
    lossesLeft,
    lost,         \* a run is lost and was not found yet
    waited,       \* ticks it has waited for a leader that works
    calling       \* ticks the pass of a leader still waits for an endpoint

vars == <<holder, working, cut, silence, cutsLeft, pc, stopsLeft, due, firing, runs,
          lossesLeft, lost, waited, calling>>

scan == <<lossesLeft, lost, waited, calling>>
loop == <<holder, working, cut, silence, cutsLeft, pc, stopsLeft, due, firing, runs>>

None == "none"
Fires == 1..Times

Init ==
    /\ holder = None /\ working = {} /\ cut = None /\ silence = 0 /\ cutsLeft = Cuts
    /\ pc = [p \in Processes |-> "standby"]
    /\ stopsLeft = [p \in Processes |-> Stops]
    /\ due = 1 /\ firing = [p \in Processes |-> 0] /\ runs = [t \in Fires |-> 0]
    /\ lossesLeft = Losses /\ lost = FALSE /\ waited = 0 /\ calling = 0

\* RunWithAdvisoryLock: pg_try_advisory_lock succeeds, fn starts.
Acquire(p) ==
    /\ pc[p] = "standby" /\ holder = None
    /\ holder' = p /\ working' = working \cup {p}
    /\ pc' = [pc EXCEPT ![p] = "leading"]
    /\ UNCHANGED <<cut, silence, cutsLeft, stopsLeft, due, firing, runs>>

\* The network to the leader's session goes silent. Its other sessions still work.
Cut ==
    /\ cutsLeft > 0 /\ cut = None /\ holder # None /\ pc[holder] = "leading"
    /\ cut' = holder /\ silence' = 0 /\ cutsLeft' = cutsLeft - 1
    /\ UNCHANGED <<holder, working, pc, stopsLeft, due, firing, runs>>

\* Time passes only while the cut leader is not overdue in noticing: DetectAfter is the
\* latest a ping can time out, ReleaseAfter the earliest the server can give up.
Tick ==
    /\ cut # None /\ silence < MaxSilence
    /\ pc[cut] = "leading" => silence < DetectAfter
    /\ silence' = silence + 1
    /\ UNCHANGED <<holder, working, cut, cutsLeft, pc, stopsLeft, due, firing, runs>>

\* The watcher's ping times out: the leader cancels fn and closes the session. A commit
\* that is already on its way can still land (Commit).
Detect(p) ==
    /\ cut = p /\ pc[p] = "leading" /\ silence >= DetectAfter
    /\ working' = working \ {p}
    /\ pc' = [pc EXCEPT ![p] = "lost"]
    /\ cut' = IF holder = p THEN cut ELSE None
    /\ UNCHANGED <<holder, silence, cutsLeft, stopsLeft, due, firing, runs>>

\* idle_session_timeout ends the session, and with it the lock.
ServerReleases ==
    /\ cut # None /\ holder = cut /\ silence >= ReleaseAfter
    /\ holder' = None
    /\ cut' = IF pc[cut] = "leading" THEN cut ELSE None
    /\ UNCHANGED <<working, silence, cutsLeft, pc, stopsLeft, due, firing, runs>>

\* A process that stopped leading asks for the lock again on a new session.
Rejoin(p) ==
    /\ pc[p] = "lost" /\ firing[p] = 0
    /\ pc' = [pc EXCEPT ![p] = "standby"]
    /\ UNCHANGED <<holder, working, cut, silence, cutsLeft, stopsLeft, due, firing, runs>>

\* A kill or a deploy ends the process. Its sockets close, so the server frees its lock at
\* once, unless the session's network is gone; its open transaction rolls back.
Stop(p) ==
    /\ pc[p] # "down" /\ stopsLeft[p] > 0
    /\ Rolling => \A q \in Processes \ {p} : pc[q] # "down"
    /\ pc' = [pc EXCEPT ![p] = "down"]
    /\ stopsLeft' = [stopsLeft EXCEPT ![p] = @ - 1]
    /\ working' = working \ {p}
    /\ firing' = [firing EXCEPT ![p] = 0]
    /\ holder' = IF holder = p /\ cut # p THEN None ELSE holder
    /\ cut' = IF cut = p /\ holder # p THEN None ELSE cut
    /\ UNCHANGED <<silence, cutsLeft, due, runs>>

Start(p) ==
    /\ pc[p] = "down"
    /\ pc' = [pc EXCEPT ![p] = "standby"]
    /\ UNCHANGED <<holder, working, cut, silence, cutsLeft, stopsLeft, due, firing, runs>>

\* FireDue reads the schedule row: the next time no run was committed for.
Read(p) ==
    /\ p \in working /\ firing[p] = 0 /\ due <= Times
    /\ firing' = [firing EXCEPT ![p] = due]
    /\ UNCHANGED <<holder, working, cut, silence, cutsLeft, pc, stopsLeft, due, runs>>

\* One transaction claims the fire key, writes the run and moves the row on. With the
\* key taken it writes no run.
Commit(p) ==
    /\ firing[p] # 0
    /\ LET t == firing[p] IN
        /\ runs' = [runs EXCEPT ![t] = IF FireKey /\ @ > 0 THEN @ ELSE @ + 1]
        /\ due' = IF due > t THEN due ELSE t + 1
    /\ firing' = [firing EXCEPT ![p] = 0]
    /\ UNCHANGED <<holder, working, cut, silence, cutsLeft, pc, stopsLeft>>

\* The canceled context of a leader that lost its session rolls the transaction back.
RollBack(p) ==
    /\ firing[p] # 0 /\ pc[p] = "lost"
    /\ firing' = [firing EXCEPT ![p] = 0]
    /\ UNCHANGED <<holder, working, cut, silence, cutsLeft, pc, stopsLeft, due, runs>>

---------------------------------------------------------------------------
(* The loop that looks for lost runs.                                        *)

\* A worker or an engine dies, and the lease of its run ends.
LoseRun ==
    /\ lossesLeft > 0 /\ ~lost
    /\ lossesLeft' = lossesLeft - 1 /\ lost' = TRUE /\ waited' = 0
    /\ UNCHANGED <<loop, calling>>

\* A pass calls the endpoints of customers, one after the other, before it ends.
Call ==
    /\ CallsInPass /\ working # {} /\ calling = 0
    /\ calling' = CallTicks
    /\ UNCHANGED <<loop, lossesLeft, lost, waited>>

\* A tick of a leader that works. It looks for lost runs at least every ScanEvery ticks,
\* unless its pass waits for an endpoint.
Wait ==
    /\ lost /\ working # {} /\ cut = None
    /\ calling > 0 \/ waited < ScanEvery
    /\ waited' = waited + 1
    /\ calling' = IF calling > 0 THEN calling - 1 ELSE 0
    /\ UNCHANGED <<loop, lossesLeft, lost>>

\* reapStale finds the run.
Look ==
    /\ lost /\ working # {} /\ calling = 0
    /\ lost' = FALSE /\ waited' = 0
    /\ UNCHANGED <<loop, lossesLeft, calling>>

\* A leader that ends takes its pass with it.
PassEnds == /\ calling' = IF working' = {} THEN 0 ELSE calling
            /\ UNCHANGED <<lossesLeft, lost, waited>>

Next ==
    \/ /\ \/ \E p \in Processes :
                Acquire(p) \/ Detect(p) \/ Rejoin(p) \/ Stop(p) \/ Start(p) \/ Read(p) \/ Commit(p) \/ RollBack(p)
          \/ Cut \/ Tick \/ ServerReleases
       /\ PassEnds
    \/ LoseRun \/ Call \/ Wait \/ Look

Fairness ==
    /\ WF_vars(Tick /\ PassEnds) /\ WF_vars(ServerReleases /\ PassEnds)
    /\ \A p \in Processes :
        /\ WF_vars(Acquire(p) /\ PassEnds) /\ WF_vars(Detect(p) /\ PassEnds) /\ WF_vars(Rejoin(p) /\ PassEnds) /\ WF_vars(Start(p) /\ PassEnds)
        /\ WF_vars(Read(p) /\ PassEnds) /\ WF_vars(Commit(p) /\ PassEnds)
    /\ WF_vars(Look) /\ WF_vars(Wait)

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
    /\ holder \in Processes \cup {None}
    /\ working = {p \in Processes : pc[p] = "leading"}
    /\ cut \in Processes \cup {None} /\ silence \in 0..MaxSilence
    /\ cutsLeft \in 0..Cuts /\ stopsLeft \in [Processes -> 0..Stops]
    /\ pc \in [Processes -> {"standby", "leading", "lost", "down"}]
    /\ due \in 1..(Times + 1) /\ firing \in [Processes -> 0..Times]
    /\ runs \in [Fires -> Nat]
    /\ lossesLeft \in 0..Losses /\ lost \in BOOLEAN
    /\ waited \in 0..(ScanEvery + CallTicks) /\ calling \in 0..CallTicks

\* The loop of a leader runs only while no other loop can run.
AtMostOneLeader == Cardinality(working) <= 1

\* A fire time has at most one run, whoever thinks it leads.
AtMostOneRunPerTime == \A t \in Fires : runs[t] <= 1

\* Some process can take the lock or has it, through a deploy that meets a lost session.
SomeProcessCanLead == \E p \in Processes : pc[p] \in {"standby", "leading"}

\* Whenever the lock has no holder that works, some loop leads again.
FailsOver == (holder = None \/ cut # None) ~> (holder # None /\ cut = None /\ holder \in working)

\* A leader that works finds a lost run within one scan interval.
LostRunFoundInTime == waited <= ScanEvery

\* A lost run is found, whichever leader ends meanwhile.
LostRunFound == lost ~> ~lost

\* No fire time is lost.
EveryTimeRuns == <>(\A t \in Fires : runs[t] >= 1)
===============================================================================
