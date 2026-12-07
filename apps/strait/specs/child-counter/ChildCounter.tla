---------------------------- MODULE ChildCounter ----------------------------
\* One parent run, its children, the waits it opens for the ones it awaits, and
\* the counter of those waits that queues it when the last one closes. See
\* README.md for what each action stands for.
EXTENDS Naturals, Integers, FiniteSets, RunFSM

CONSTANTS
  Children,         \* the children the parent may spawn
  MaxGen,           \* bound on how often the parent changes claim
  CounterFirst,     \* a spawn locks the counter before the parent row
  LockedDecrement,  \* the end of a child holds the counter while it subtracts
  AtomicResume,     \* the parent moves in the statement that ends the child
  KeepExternal,     \* an open event wait holds the parent back
  ResetStale,       \* a new wait starts its count again
  ParentBeforeWait, \* the end of a child locks the parent before its event wait
  Nobody,
  Mover             \* another statement that moves the parent

VARIABLES
  parent,       \* "running", "waiting" or "queued"
  gen,          \* runs.ready_generation of the parent
  external,     \* the parent holds a wait for an event
  wait,         \* the spawn-await event of each child: "none", "open" or "closed"
  child,        \* "none", "running" or "done"
  remaining,    \* run_child_waits.remaining_children
  mark,         \* run_child_waits.awaiting_generation, 0 when not set
  pc,           \* the transaction in flight for each child
  awaits,       \* the spawn in flight is awaited
  seen,         \* the counter an unlocked decrement read
  snapExternal, \* the parent held an event wait when the child's statement started
  counterLock,
  parentLock,
  wrongResume   \* a child queued a parent that still waited for something

vars == <<parent, gen, external, wait, child, remaining, mark, pc, awaits, seen,
          snapExternal, counterLock, parentLock, wrongResume>>

Phases == {"idle", "spawnFirst", "spawnBoth", "started", "ending", "holdsWait", "resumeLater",
           "done"}

OpenWaits == {c \in Children : wait[c] = "open"}

TypeOK ==
  /\ parent \in {"running", "waiting", "queued"}
  /\ gen \in 1..MaxGen
  /\ external \in BOOLEAN
  /\ wait \in [Children -> {"none", "open", "closed"}]
  /\ child \in [Children -> {"none", "running", "done"}]
  /\ remaining \in -(2 * Cardinality(Children))..(2 * Cardinality(Children))
  /\ mark \in 0..MaxGen
  /\ pc \in [Children -> Phases]
  /\ awaits \in [Children -> BOOLEAN]
  /\ snapExternal \in [Children -> BOOLEAN]
  /\ counterLock \in Children \cup {Nobody}
  /\ parentLock \in Children \cup {Nobody, Mover}
  /\ wrongResume \in BOOLEAN

Init ==
  /\ parent = "running"
  /\ gen = 1
  /\ external = FALSE
  /\ wait = [c \in Children |-> "none"]
  /\ child = [c \in Children |-> "none"]
  /\ remaining = 0
  /\ mark = 0
  /\ pc = [c \in Children |-> "idle"]
  /\ awaits = [c \in Children |-> FALSE]
  /\ seen = [c \in Children |-> 0]
  /\ snapExternal = [c \in Children |-> FALSE]
  /\ counterLock = Nobody
  /\ parentLock = Nobody
  /\ wrongResume = FALSE

Held == parent \in {"running", "waiting"}

\* createChildRun: the first of the two locks. With CounterFirst this is the
\* counter upsert in CountChildRunsForUpdate, otherwise HoldRunClaim.
SpawnFirst(c, await) ==
  /\ child[c] = "none" /\ pc[c] = "idle"
  /\ IF CounterFirst
     THEN counterLock = Nobody /\ counterLock' = c /\ UNCHANGED parentLock
     ELSE parentLock = Nobody /\ Held /\ parentLock' = c /\ UNCHANGED counterLock
  /\ pc' = [pc EXCEPT ![c] = "spawnFirst"]
  /\ awaits' = [awaits EXCEPT ![c] = await]
  /\ UNCHANGED <<parent, gen, external, wait, child, remaining, mark, seen, snapExternal, wrongResume>>

SpawnSecond(c) ==
  /\ pc[c] = "spawnFirst"
  /\ IF CounterFirst
     THEN parentLock = Nobody /\ Held /\ parentLock' = c /\ UNCHANGED counterLock
     ELSE counterLock = Nobody /\ counterLock' = c /\ UNCHANGED parentLock
  /\ pc' = [pc EXCEPT ![c] = "spawnBoth"]
  /\ UNCHANGED <<parent, gen, external, wait, child, remaining, mark, awaits, seen,
                 snapExternal, wrongResume>>

\* HoldRunClaim refuses a run that moved on, and the transaction rolls back.
SpawnRefused(c) ==
  /\ pc[c] = "spawnFirst" /\ CounterFirst /\ ~Held
  /\ counterLock' = Nobody
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<parent, gen, external, wait, child, remaining, mark, awaits, seen,
                 snapExternal, parentLock, wrongResume>>

\* The commit of createChildRun: the child, and when it is awaited the parent's
\* move to waiting, the child's event wait and the count of AwaitRunChild.
SpawnCommit(c) ==
  /\ pc[c] = "spawnBoth"
  /\ LET moves == awaits[c] /\ parent = "running"
         g == IF moves THEN gen + 1 ELSE gen
     IN /\ g <= MaxGen
        /\ gen' = g
        /\ parent' = IF moves THEN "waiting" ELSE parent
        /\ IF awaits[c]
           THEN /\ wait' = [wait EXCEPT ![c] = "open"]
                /\ remaining' = IF ResetStale /\ mark # g THEN 1 ELSE remaining + 1
                /\ mark' = g
           ELSE UNCHANGED <<wait, remaining, mark>>
  /\ child' = [child EXCEPT ![c] = "running"]
  /\ pc' = [pc EXCEPT ![c] = "idle"]
  /\ counterLock' = Nobody /\ parentLock' = Nobody
  /\ UNCHANGED <<external, awaits, seen, snapExternal, wrongResume>>

\* The statement that ends a child starts. Its snapshot is of this moment, even
\* if it then waits for the counter. A child whose event wait is not open ends
\* without touching its parent.
EndStart(c) ==
  /\ child[c] = "running" /\ pc[c] = "idle"
  /\ IF wait[c] = "open"
     THEN /\ snapExternal' = [snapExternal EXCEPT ![c] = external]
          /\ pc' = [pc EXCEPT ![c] = "started"]
          /\ UNCHANGED child
     ELSE /\ child' = [child EXCEPT ![c] = "done"]
          /\ pc' = [pc EXCEPT ![c] = "done"]
          /\ UNCHANGED snapExternal
  /\ UNCHANGED <<parent, gen, external, wait, remaining, mark, awaits, seen,
                 counterLock, parentLock, wrongResume>>

\* It reaches the counter, in end_awaited_child.
EndBegin(c) ==
  /\ pc[c] = "started"
  /\ IF LockedDecrement
     THEN counterLock = Nobody /\ counterLock' = c
     ELSE UNCHANGED counterLock
  /\ seen' = [seen EXCEPT ![c] = remaining]
  /\ pc' = [pc EXCEPT ![c] = "ending"]
  /\ UNCHANGED <<parent, gen, external, wait, child, remaining, mark, awaits, snapExternal, parentLock, wrongResume>>

\* Closing the event wait reads its row again: another move of the parent may
\* have closed it.
Closes(c) == wait[c] = "open"

Left(c) == (IF LockedDecrement THEN remaining ELSE seen[c]) - 1

Resumes(c) ==
  /\ Closes(c)
  /\ Left(c) <= 0
  /\ parent = "waiting"
  /\ KeepExternal => ~snapExternal[c]

Wrong(c) == external \/ OpenWaits \ {c} # {}

\* The event wait locked before the parent row, which the code does not do.
EndHoldWait(c) ==
  /\ ~ParentBeforeWait /\ pc[c] = "ending" /\ Closes(c)
  /\ pc' = [pc EXCEPT ![c] = "holdsWait"]
  /\ UNCHANGED <<parent, gen, external, wait, child, remaining, mark, awaits, seen,
                 snapExternal, counterLock, parentLock, wrongResume>>

\* The commit of the move statement: the parent lock, the wait, the count and
\* the resume of end_awaited_child.
EndCommit(c) ==
  /\ \/ pc[c] = "holdsWait"
     \/ pc[c] = "ending" /\ (ParentBeforeWait \/ ~Closes(c))
  /\ parentLock = Nobody
  /\ child' = [child EXCEPT ![c] = "done"]
  /\ remaining' = IF Closes(c) THEN Left(c) ELSE remaining
  /\ IF AtomicResume /\ Resumes(c)
     THEN /\ gen < MaxGen
          /\ parent' = "queued" /\ gen' = gen + 1 /\ external' = FALSE
          /\ wait' = [d \in Children |-> IF wait[d] = "open" THEN "closed" ELSE wait[d]]
          /\ wrongResume' = (wrongResume \/ Wrong(c))
          /\ pc' = [pc EXCEPT ![c] = "done"]
     ELSE /\ UNCHANGED <<parent, gen, external, wrongResume>>
          /\ wait' = IF Closes(c) THEN [wait EXCEPT ![c] = "closed"] ELSE wait
          /\ pc' = [pc EXCEPT ![c] = IF Resumes(c) THEN "resumeLater" ELSE "done"]
  /\ counterLock' = IF counterLock = c THEN Nobody ELSE counterLock
  /\ UNCHANGED <<mark, awaits, seen, snapExternal, parentLock>>

\* A resume written after the child's end committed, which the code does not do.
ResumeLater(c) ==
  /\ pc[c] = "resumeLater" /\ parentLock = Nobody
  /\ IF parent = "waiting" /\ gen < MaxGen
     THEN parent' = "queued" /\ gen' = gen + 1
     ELSE UNCHANGED <<parent, gen>>
  /\ pc' = [pc EXCEPT ![c] = "done"]
  /\ UNCHANGED <<external, wait, child, remaining, mark, awaits, seen, snapExternal, counterLock, parentLock, wrongResume>>

\* The process dies. What has not committed is rolled back.
Crash(c) ==
  /\ pc[c] \in {"spawnFirst", "spawnBoth", "started", "ending", "holdsWait", "resumeLater"}
  /\ pc' = [pc EXCEPT ![c] =
              IF pc[c] \in {"started", "ending", "holdsWait"} THEN "idle" ELSE "done"]
  /\ counterLock' = IF counterLock = c THEN Nobody ELSE counterLock
  /\ parentLock' = IF parentLock = c THEN Nobody ELSE parentLock
  /\ UNCHANGED <<parent, gen, external, wait, child, remaining, mark, awaits, seen,
                 snapExternal, wrongResume>>

\* An event arrives, or a wait is canceled or expires. Whatever closes a wait
\* other than its child moves the parent, which locks the parent row first and
\* then closes the waits left (runWaitCloseEffect).
OtherLock ==
  /\ parent = "waiting" /\ parentLock = Nobody /\ gen < MaxGen
  /\ parentLock' = Mover
  /\ UNCHANGED <<parent, gen, external, wait, child, remaining, mark, pc, awaits, seen,
                 snapExternal, counterLock, wrongResume>>

OtherResume ==
  /\ parentLock = Mover
  /\ \A c \in Children : pc[c] # "holdsWait"
  /\ parentLock' = Nobody
  /\ parent' = "queued" /\ gen' = gen + 1 /\ external' = FALSE
  /\ wait' = [d \in Children |-> IF wait[d] = "open" THEN "closed" ELSE wait[d]]
  /\ UNCHANGED <<child, remaining, mark, pc, awaits, seen, snapExternal,
                 counterLock, wrongResume>>

Claim ==
  /\ parent = "queued"
  /\ parent' = "running"
  /\ UNCHANGED <<gen, external, wait, child, remaining, mark, pc, awaits, seen, snapExternal, counterLock, parentLock, wrongResume>>

\* wait-for-event, which only a running run may call.
WaitForEvent ==
  /\ parent = "running" /\ parentLock = Nobody /\ gen < MaxGen
  /\ parent' = "waiting" /\ gen' = gen + 1 /\ external' = TRUE
  /\ UNCHANGED <<wait, child, remaining, mark, pc, awaits, seen, snapExternal,
                 counterLock, parentLock, wrongResume>>

Next ==
  \/ \E c \in Children :
       \/ \E await \in BOOLEAN : SpawnFirst(c, await)
       \/ SpawnSecond(c) \/ SpawnRefused(c) \/ SpawnCommit(c)
       \/ EndStart(c) \/ EndBegin(c) \/ EndHoldWait(c) \/ EndCommit(c)
       \/ ResumeLater(c) \/ Crash(c)
  \/ OtherLock \/ OtherResume \/ Claim \/ WaitForEvent

Spec == Init /\ [][Next]_vars

\* While the parent waits for children, the counter is the number of event waits
\* open for them, and only a waiting parent has one open.
CounterExact ==
  /\ OpenWaits # {} => parent = "waiting" /\ mark = gen
  /\ (parent = "waiting" /\ mark = gen) => remaining = Cardinality(OpenWaits)

\* A parent that waited for children is never left waiting for nothing.
NoLostResume ==
  (parent = "waiting" /\ mark = gen /\ OpenWaits = {} /\ ~external)
    => \E c \in Children : pc[c] = "resumeLater"

\* A child queues its parent only when nothing else is awaited.
OnlyWhenNothingElse == ~wrongResume

\* Every step of the run state is an edge of internal/domain runMoves, taken from RunFSM.
RunMovesLegal == [][RunStep(parent, parent')]_vars

\* A spawn holding the parent never waits for a counter held by the statement
\* that is about to lock that parent, and a move holding the parent never waits
\* for an event wait held by such a statement.
NoDeadlock ==
  /\ ~ \E s, e \in Children :
          /\ s # e
          /\ pc[s] = "spawnFirst" /\ parentLock = s
          /\ pc[e] = "ending" /\ counterLock = e
  /\ ~ (parentLock = Mover /\ \E c \in Children : pc[c] = "holdsWait")
=============================================================================
