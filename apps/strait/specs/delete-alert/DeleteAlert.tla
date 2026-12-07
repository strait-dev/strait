---------------------------- MODULE DeleteAlert ----------------------------
\* The sweep that tells the operator a project delete was requested, against
\* deletes, revives, another scheduler, and a crash. One project is enough: the
\* sweep takes one delete at a time.
EXTENDS Naturals

CONSTANTS
  Schedulers,   \* schedulers that may run the sweep at once
  MaxDeletes,   \* how many times the project is deleted
  MaxCrashes,
  Recheck,      \* TRUE: look again under the platform head lock before appending
  PerDelete     \* TRUE: an entry marks one delete, not the project

VARIABLES
  tomb,         \* the delete project_tombstones holds: 0 while the project is live
  deletes,      \* deletes so far, which is the next one's identity
  entries,      \* platform chain entries per delete
  notified,     \* webhook calls per delete
  pc, got,      \* each scheduler's step and the delete it listed
  crashes

vars == <<tomb, deletes, entries, notified, pc, got, crashes>>

Deletes == 1..MaxDeletes

Init ==
  /\ tomb = 0
  /\ deletes = 0
  /\ entries = [d \in Deletes |-> 0]
  /\ notified = [d \in Deletes |-> 0]
  /\ pc = [s \in Schedulers |-> "idle"]
  /\ got = [s \in Schedulers |-> 0]
  /\ crashes = 0

\* store.DeleteProject or any other UPDATE of projects.deleted_at: the trigger
\* writes the tombstone.
Delete ==
  /\ tomb = 0
  /\ deletes < MaxDeletes
  /\ deletes' = deletes + 1
  /\ tomb' = deletes + 1
  /\ UNCHANGED <<entries, notified, pc, got, crashes>>

\* A revive: the trigger removes the tombstone.
Revive ==
  /\ tomb # 0
  /\ tomb' = 0
  /\ UNCHANGED <<deletes, entries, notified, pc, got, crashes>>

\* What counts as announced: an entry for this delete, or, in the mutation, any
\* entry for the project.
Announced(d) ==
  IF PerDelete THEN entries[d] > 0 ELSE \E other \in Deletes : entries[other] > 0

\* store.ListUnannouncedProjectDeletes, outside the appending transaction.
List(s) ==
  /\ pc[s] = "idle"
  /\ tomb # 0
  /\ ~Announced(tomb)
  /\ pc' = [pc EXCEPT ![s] = "listed"]
  /\ got' = [got EXCEPT ![s] = tomb]
  /\ UNCHANGED <<tomb, deletes, entries, notified, crashes>>

\* store.AnnounceProjectDelete: one transaction under the platform head lock.
Append(s) ==
  /\ pc[s] = "listed"
  /\ IF Recheck /\ (tomb # got[s] \/ Announced(got[s]))
       THEN /\ pc' = [pc EXCEPT ![s] = "idle"]
            /\ UNCHANGED entries
       ELSE /\ pc' = [pc EXCEPT ![s] = "committed"]
            /\ entries' = [entries EXCEPT ![got[s]] = @ + 1]
  /\ UNCHANGED <<tomb, deletes, notified, got, crashes>>

\* The warning log and the webhook, after the commit.
Notify(s) ==
  /\ pc[s] = "committed"
  /\ notified' = [notified EXCEPT ![got[s]] = @ + 1]
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ UNCHANGED <<tomb, deletes, entries, got, crashes>>

Crash(s) ==
  /\ pc[s] # "idle"
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ pc' = [pc EXCEPT ![s] = "idle"]
  /\ UNCHANGED <<tomb, deletes, entries, notified, got>>

Next ==
  \/ Delete \/ Revive
  \/ \E s \in Schedulers : List(s) \/ Append(s) \/ Notify(s) \/ Crash(s)

Spec ==
  /\ Init /\ [][Next]_vars
  /\ \A s \in Schedulers : WF_vars(List(s)) /\ WF_vars(Append(s)) /\ WF_vars(Notify(s))

TypeOK ==
  /\ tomb \in 0..MaxDeletes
  /\ deletes \in 0..MaxDeletes
  /\ pc \in [Schedulers -> {"idle", "listed", "committed"}]

\* The platform chain names each delete once.
AtMostOneEntry == \A d \in Deletes : entries[d] <= 1

\* A webhook call is never repeated and never made for a delete with no entry. A
\* crash after the commit loses it.
NotifiedOnceAfterTheEntry == \A d \in Deletes : notified[d] <= entries[d]

\* A delete that is not revived reaches the platform chain.
EveryStandingDeleteIsAnnounced ==
  \A d \in Deletes : (tomb = d) ~> (entries[d] > 0 \/ tomb # d)
=============================================================================
