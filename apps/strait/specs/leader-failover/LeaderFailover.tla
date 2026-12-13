--------------------------- MODULE LeaderFailover ---------------------------
(***************************************************************************)
(* A singleton loop leads while its session holds an advisory lock. The   *)
(* network to the session dies silently. The leader notices when its ping *)
(* times out (DetectAfter minutes of silence) and stops; the server frees *)
(* the lock when its TCP keepalive gives up (ReleaseAfter). A standby     *)
(* takes the lock once it is free.                                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Processes,    \* the loops that may lead
    DetectAfter,  \* silence after which a leader drops its session and stops
    ReleaseAfter, \* silence after which the server ends the session
    MaxSilence

VARIABLES
    holder,       \* session holding the lock on the server
    working,      \* processes whose loop is running as leader
    cut,          \* the process whose lock session lost its network, or none
    silence,      \* ticks since the network was lost
    pc

vars == <<holder, working, cut, silence, pc>>

None == "none"

Init ==
    /\ holder = None /\ working = {} /\ cut = None /\ silence = 0
    /\ pc = [p \in Processes |-> "standby"]

\* RunWithAdvisoryLock: pg_try_advisory_lock succeeds, fn starts.
Acquire(p) ==
    /\ pc[p] = "standby" /\ holder = None
    /\ holder' = p /\ working' = working \cup {p}
    /\ pc' = [pc EXCEPT ![p] = "leading"]
    /\ UNCHANGED <<cut, silence>>

\* The network to the leader's session goes silent.
Cut ==
    /\ cut = None /\ holder # None
    /\ cut' = holder
    /\ UNCHANGED <<holder, working, silence, pc>>

\* Time passes only while no leader is overdue in noticing: DetectAfter is the
\* latest a ping can time out, ReleaseAfter the earliest the server can give up.
Tick ==
    /\ cut # None /\ silence < MaxSilence
    /\ \A p \in Processes : pc[p] = "leading" => silence < DetectAfter
    /\ silence' = silence + 1
    /\ UNCHANGED <<holder, working, cut, pc>>

\* The watcher's ping times out: the leader cancels fn and closes the session.
Detect(p) ==
    /\ cut = p /\ pc[p] = "leading" /\ silence >= DetectAfter
    /\ working' = working \ {p}
    /\ pc' = [pc EXCEPT ![p] = "lost"]
    /\ UNCHANGED <<holder, cut, silence>>

\* idle_session_timeout ends the session, and with it the lock.
ServerReleases ==
    /\ cut # None /\ holder = cut /\ silence >= ReleaseAfter
    /\ holder' = None
    /\ UNCHANGED <<working, cut, silence, pc>>

Next ==
    \/ \E p \in Processes : Acquire(p) \/ Detect(p)
    \/ Cut \/ Tick \/ ServerReleases

Fairness == WF_vars(Tick) /\ WF_vars(ServerReleases)
            /\ \A p \in Processes : WF_vars(Detect(p)) /\ WF_vars(Acquire(p))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeOK ==
    /\ holder \in Processes \cup {None}
    /\ working \subseteq Processes
    /\ cut \in Processes \cup {None} /\ silence \in 0..MaxSilence

\* The loop of a leader runs only while no other loop can run.
AtMostOneLeader == Cardinality(working) <= 1

\* After the network is lost, some loop leads again.
FailsOver == (cut # None) ~> (\E p \in Processes : p # cut /\ holder = p /\ p \in working)
===============================================================================
