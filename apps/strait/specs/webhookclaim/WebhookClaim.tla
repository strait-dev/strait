---------------------------- MODULE WebhookClaim ----------------------------
\* One node's delivery claim when some endpoints never answer. The claim reads a
\* window of the oldest due rows, walks a bounded number of hosts when the window
\* cannot fill it, and keeps slots back for hosts that hold none.
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
  Slots,      \* requests in flight on the node
  PerHost,    \* requests in flight to one host
  Reserved,   \* slots only a host holding none may take
  Walked,     \* hosts one walk visits
  Walk,       \* FALSE: the claim reads the window only
  Rotate,     \* FALSE: every walk starts at the first host
  Unapproved, \* hosts whose URL waits for an approval that does not come
  Pauses,     \* TRUE: every delivery is paused once
  Looks       \* what the claim looks at: "pause", "approval"

\* Two hosts hang and always have older rows due than the healthy one. The
\* oldest rows, which are the window, all belong to the first of them.
Hosts == <<"slow1", "slow2", "fast">>
N == Len(Hosts)
Slow == {"slow1", "slow2"}
Names == Slow \cup {"fast"}
\* The rows that wait for an approval are left out before the window is cut, so they do
\* not take its place.
HeldBack(h) == h \in Unapproved /\ "approval" \in Looks
WindowHosts == IF ~HeldBack("slow1") THEN {"slow1"} ELSE {"slow2"} \ Unapproved

VARIABLES
  held,     \* requests in flight per host
  due,      \* the healthy host has a row due
  served,   \* the healthy host's row was claimed
  pause,    \* "off", "on", or "lifted" after its one use
  wrong     \* a row was claimed that was paused or not approved

vars == <<held, due, served, pause, wrong>>

Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
Total == held["slow1"] + held["slow2"] + held["fast"]

\* Rows a host could give this claim.
Offer(h) == IF HeldBack(h) THEN 0 ELSE IF h = "fast"
              THEN IF due THEN Min(1, PerHost - held[h]) ELSE 0
              ELSE PerHost - held[h]

\* The hosts a walk starting at position s visits.
WalkedFrom(s) == {Hosts[((s - 1 + i) % N) + 1] : i \in 0..(Walked - 1)}

\* The window alone fills the claim: nothing else is read.
WindowFills == \A h \in WindowHosts : Offer(h) >= Slots - Total

Read(s) == IF Walk /\ ~WindowFills THEN WindowHosts \cup WalkedFrom(s) ELSE WindowHosts

\* Shared slots go to the oldest rows read, in the order of Hosts.
RECURSIVE Shared(_, _, _)
Shared(i, left, read) ==
  IF i > N THEN [h \in Names |-> 0]
  ELSE LET h == Hosts[i]
           take == IF h \in read THEN Min(Offer(h), left) ELSE 0
       IN [Shared(i + 1, left - take, read) EXCEPT ![h] = take]

\* What is left goes one each to hosts that hold nothing and took nothing.
RECURSIVE Kept(_, _, _, _)
Kept(i, left, read, shared) ==
  IF i > N THEN [h \in Names |-> 0]
  ELSE LET h == Hosts[i]
           take == IF h \in read /\ left > 0 /\ held[h] = 0 /\ shared[h] = 0
                      /\ Offer(h) > 0 THEN 1 ELSE 0
       IN [Kept(i + 1, left - take, read, shared) EXCEPT ![h] = take]

Claim(s) ==
  /\ Total < Slots
  /\ ~(pause = "on" /\ "pause" \in Looks)
  /\ LET read   == Read(s)
         shared == Shared(1, Max(0, Slots - Reserved - Total), read)
         used   == shared["slow1"] + shared["slow2"] + shared["fast"]
         kept   == Kept(1, Slots - Total - used, read, shared)
     IN /\ held' = [h \in Names |-> held[h] + shared[h] + kept[h]]
        /\ served' = (served \/ shared["fast"] + kept["fast"] > 0)
        /\ due' = (due /\ shared["fast"] + kept["fast"] = 0)
        /\ wrong' = (wrong \/ \E h \in Names : shared[h] + kept[h] > 0
                                             /\ (pause = "on" \/ h \in Unapproved))
  /\ UNCHANGED pause

\* A hung request ends by its timeout at some point, or not within this run.
Finish(h) ==
  /\ held[h] > 0
  /\ held' = [held EXCEPT ![h] = @ - 1]
  /\ UNCHANGED <<due, served, pause, wrong>>

Pause == Pauses /\ pause = "off" /\ pause' = "on" /\ UNCHANGED <<held, due, served, wrong>>
Lift == pause = "on" /\ pause' = "lifted" /\ UNCHANGED <<held, due, served, wrong>>

Init ==
  /\ held = [h \in Names |-> 0]
  /\ due = TRUE
  /\ served = FALSE
  /\ pause = "off"
  /\ wrong = FALSE

Starts == IF Rotate THEN 1..N ELSE {1}

Next ==
  \/ \E s \in Starts : Claim(s)
  \/ \E h \in Names : Finish(h)
  \/ Pause \/ Lift

\* Claims keep happening and each start keeps being drawn. No request ever has to
\* finish, so a slow host may hold its slots for good.
Spec == Init /\ [][Next]_vars /\ \A s \in Starts : SF_vars(Claim(s)) /\ WF_vars(Lift)

TypeOK ==
  /\ held \in [Names -> 0..PerHost]
  /\ due \in BOOLEAN
  /\ served \in BOOLEAN

NeverOverTheSlots == Total <= Slots
NeverOverTheBulkhead == \A h \in Names : held[h] <= PerHost
SlowHostsCannotFill == held["slow1"] + held["slow2"] < Slots

\* A claim takes nothing while deliveries are paused, and no row whose URL waits.
WaitingRowsAreNotClaimed == ~wrong

HealthyHostIsServed == <>served
=============================================================================
