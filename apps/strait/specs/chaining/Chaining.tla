---- MODULE Chaining ----
\* One run that chains, the intent its final state change writes, and the consumers that start
\* what it chains to. The chain is a workflow, whose start takes the chain's trigger key.
EXTENDS Naturals, FiniteSets

CONSTANTS
  Consumers,      \* chain consumers, one per worker replica
  MaxEnds,        \* how often the run can end: once, then once more per dead-letter replay
  MaxCrashes,     \* crashes and transient errors
  AtomicIntent,   \* the intent is written by the statement that ends the run
  AtomicStart,    \* the key is claimed by the transaction that creates the workflow run
  FencedDone      \* a consumer deletes only the generation of the intent it claimed

VARIABLES
  ended,          \* the run is in a final state
  ends,           \* how often it has ended
  intent,         \* the intent row: generation (0 for no row) and whether it is due
  owed,           \* a process holds in memory an intent it has not written
  key,            \* the chain's trigger key is claimed
  child,          \* workflow runs the chain has started
  pc,             \* what each consumer is doing
  held,           \* the intent generation each consumer claimed
  crashes

vars == <<ended, ends, intent, owed, key, child, pc, held, crashes>>

NoIntent == [gen |-> 0, due |-> FALSE]

TypeOK ==
  /\ ended \in BOOLEAN
  /\ ends \in 0..MaxEnds
  /\ intent \in [gen : 0..MaxEnds, due : BOOLEAN]
  /\ owed \in BOOLEAN
  /\ key \in BOOLEAN
  /\ child \in 0..Cardinality(Consumers)
  /\ pc \in [Consumers -> {"idle", "claimed", "loaded", "keyed", "done"}]
  /\ held \in [Consumers -> 0..MaxEnds]
  /\ crashes \in 0..MaxCrashes

Init ==
  /\ ended = FALSE
  /\ ends = 0
  /\ intent = NoIntent
  /\ owed = FALSE
  /\ key = FALSE
  /\ child = 0
  /\ pc = [c \in Consumers |-> "idle"]
  /\ held = [c \in Consumers |-> 0]
  /\ crashes = 0

\* The row written for the run's n-th end replaces the one for an earlier end.
Written(n) == [gen |-> n, due |-> TRUE]

End ==
  /\ ~ended
  /\ ends < MaxEnds
  /\ ended' = TRUE
  /\ ends' = ends + 1
  /\ IF AtomicIntent
     THEN intent' = Written(ends + 1) /\ UNCHANGED owed
     ELSE owed' = TRUE /\ UNCHANGED intent
  /\ UNCHANGED <<key, child, pc, held, crashes>>

WriteIntentLater ==
  /\ owed
  /\ intent' = Written(ends)
  /\ owed' = FALSE
  /\ UNCHANGED <<ended, ends, key, child, pc, held, crashes>>

Replay ==
  /\ ended
  /\ ends < MaxEnds
  /\ ended' = FALSE
  /\ UNCHANGED <<ends, intent, owed, key, child, pc, held, crashes>>

Claim(c) ==
  /\ pc[c] = "idle"
  /\ intent.gen > 0
  /\ intent.due
  /\ intent' = [intent EXCEPT !.due = FALSE]
  /\ pc' = [pc EXCEPT ![c] = "claimed"]
  /\ held' = [held EXCEPT ![c] = intent.gen]
  /\ UNCHANGED <<ended, ends, owed, key, child, crashes>>

\* The claim's lease, or a retry's backoff, passes.
Expire ==
  /\ intent.gen > 0
  /\ ~intent.due
  /\ intent' = [intent EXCEPT !.due = TRUE]
  /\ UNCHANGED <<ended, ends, owed, key, child, pc, held, crashes>>

\* A run that is no longer in a final state chains nothing.
Load(c) ==
  /\ pc[c] = "claimed"
  /\ pc' = [pc EXCEPT ![c] = IF ended THEN "loaded" ELSE "done"]
  /\ UNCHANGED <<ended, ends, intent, owed, key, child, held, crashes>>

Start(c) ==
  /\ AtomicStart
  /\ pc[c] = "loaded"
  /\ IF key
     THEN UNCHANGED <<key, child>>
     ELSE key' = TRUE /\ child' = child + 1
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<ended, ends, intent, owed, held, crashes>>

ClaimKey(c) ==
  /\ ~AtomicStart
  /\ pc[c] = "loaded"
  /\ pc' = [pc EXCEPT ![c] = IF key THEN "done" ELSE "keyed"]
  /\ key' = TRUE
  /\ UNCHANGED <<ended, ends, intent, owed, child, held, crashes>>

StartAfterKey(c) ==
  /\ pc[c] = "keyed"
  /\ child' = child + 1
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<ended, ends, intent, owed, key, held, crashes>>

Done(c) ==
  /\ pc[c] = "done"
  /\ intent' = IF ~FencedDone \/ intent.gen = held[c] THEN NoIntent ELSE intent
  /\ pc' = [pc EXCEPT ![c] = "idle"]
  /\ held' = [held EXCEPT ![c] = 0]
  /\ UNCHANGED <<ended, ends, owed, key, child, crashes>>

\* A consumer dies or fails: what it had not committed is gone.
CrashConsumer(c) ==
  /\ crashes < MaxCrashes
  /\ pc[c] # "idle"
  /\ pc' = [pc EXCEPT ![c] = "idle"]
  /\ held' = [held EXCEPT ![c] = 0]
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<ended, ends, intent, owed, key, child>>

\* The process that ended the run dies before it writes the intent.
CrashEnder ==
  /\ crashes < MaxCrashes
  /\ owed
  /\ owed' = FALSE
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<ended, ends, intent, key, child, pc, held>>

Next ==
  \/ End \/ WriteIntentLater \/ Replay \/ Expire \/ CrashEnder
  \/ \E c \in Consumers :
       Claim(c) \/ Load(c) \/ Start(c) \/ ClaimKey(c) \/ StartAfterKey(c) \/ Done(c) \/ CrashConsumer(c)

Fairness ==
  /\ WF_vars(WriteIntentLater)
  /\ WF_vars(Expire)
  /\ \A c \in Consumers :
       /\ SF_vars(Claim(c))
       /\ WF_vars(Load(c))
       /\ WF_vars(Start(c))
       /\ WF_vars(ClaimKey(c))
       /\ WF_vars(StartAfterKey(c))
       /\ WF_vars(Done(c))

Spec == Init /\ [][Next]_vars /\ Fairness

AtMostOneChild == child <= 1

\* A run that stays ended gets what it chains to.
EventuallyStarted == <>[]ended => <>(child >= 1)
====
