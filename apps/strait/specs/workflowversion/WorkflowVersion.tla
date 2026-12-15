-------------------------- MODULE WorkflowVersion --------------------------
\* Code that changes under a run: replay against the journal, step.patched, a version that is gone, the
\* hold policy, and the replay of a dead letter. Design model of P5, written before the code.
\* A code version is a list of items: a step, a race of two branches, or a patch with two paths.
EXTENDS Integers, Sequences, FiniteSets, RunFSM

CONSTANTS
  Codes,         \* the versions in the order they are deployed
  Hold,          \* the project keeps a run whose version is gone; FALSE: it goes on with the new code
  MaxFaults, MaxEmpty,
  Requests,      \* requests to replay the dead letter, each may be sent twice
  \* The rules. Each Broken configuration turns one off.
  CheckFirst,    \* a mismatch is looked for before a new step runs, not only at the end of the call
  CheckEnd,      \* the end of the function is checked too
  SkipLosers,    \* a saved winner stands for every row of its race
  SaveMarker,    \* step.patched saves its "yes" before the code goes on
  GoneIsNoTry,   \* a version that is gone does not count as a call that saved nothing
  KeyedReplay,   \* a replay is unique for its request
  ChangedIsFinal, \* code_changed ends the run at once; FALSE: it counts as a failed call and is tried again
  ReplayIsNew    \* a replay makes a new run; FALSE: it queues the old one again

VARIABLES
  deployed, up,  \* the newest version, and the versions that still answer
  run, pin,      \* the version of the run
  live, journal, \* the keys of the saved steps
  answers,       \* what step.patched ever told the code
  empty, faults,
  copies,        \* request -> runs made for it
  changed,       \* a call ended with code_changed
  bad

vars == <<deployed, up, run, pin, live, journal, answers, empty, faults, copies, changed, bad>>
Final == {"completed", "dead_letter"}

Step(n) == [k |-> "step", n |-> n, subs |-> {}, yes |-> <<>>, no |-> <<>>]
Race(n, subs) == [k |-> "race", n |-> n, subs |-> subs, yes |-> <<>>, no |-> <<>>]
Patch(n, yes, no) == [k |-> "patch", n |-> n, subs |-> {}, yes |-> yes, no |-> no]

\* The function runs against the journal J up to the first new work. vis: the saved rows it met.
\* next: the keys it wants to save now; {} at the end of the function. said: the answers of patches.
RECURSIVE Walk(_, _, _, _, _)
Walk(code, J, vis, said, skip) ==
  IF code = <<>> THEN [vis |-> vis, next |-> {}, said |-> said]
  ELSE LET it == Head(code)
           rest == Tail(code)
       IN CASE it.k = "step" ->
                 IF it.n \in J THEN Walk(rest, J, vis \cup {it.n}, said, skip)
                 ELSE [vis |-> vis, next |-> {it.n}, said |-> said]
            [] it.k = "race" ->
                 IF it.n \in J
                 THEN Walk(rest, J, vis \cup {it.n} \cup (IF skip THEN it.subs \cap J ELSE {}), said, skip)
                 ELSE [vis |-> vis \cup (it.subs \cap J), said |-> said,
                       next |-> (it.subs \ J) \cup (IF it.subs \cap J = {} THEN {} ELSE {it.n})]
            [] OTHER ->
                 IF it.n \in J THEN Walk(it.yes \o rest, J, vis \cup {it.n}, said \cup {"yes"}, skip)
                 \* Rows after this point and no marker: the run passed here on the old path.
                 ELSE IF J \ vis # {} THEN Walk(it.no \o rest, J, vis, said \cup {"no"}, skip)
                 ELSE IF SaveMarker THEN [vis |-> vis, next |-> {it.n}, said |-> said]
                 ELSE Walk(it.yes \o rest, J, vis, said \cup {"yes"}, skip)

Here == Walk(Codes[pin], journal, {}, {}, SkipLosers)
Mismatch == journal \ Here.vis # {}
\* The same question with every rule on, to judge the result.
Fits == journal \ Walk(Codes[pin], journal, {}, {}, TRUE).vis = {}

Init ==
  /\ deployed = 1 /\ up = {1} /\ run = "queued" /\ pin = 1 /\ live = FALSE /\ journal = {}
  /\ answers = {} /\ empty = 0 /\ faults = 0 /\ copies = [r \in Requests |-> 0] /\ changed = FALSE /\ bad = {}

\* A deploy. A serverless host has only the newest version; workers may keep old ones.
Deploy ==
  /\ deployed < Len(Codes) /\ deployed' = deployed + 1
  /\ up' \in {{deployed + 1}, up \cup {deployed + 1}}
  /\ UNCHANGED <<run, pin, live, journal, answers, empty, faults, copies, changed, bad>>

Claim ==
  /\ run = "queued" /\ run' = "running" /\ live' = TRUE
  /\ UNCHANGED <<deployed, up, pin, journal, answers, empty, faults, copies, changed, bad>>

\* The endpoint says that it does not have the version of the run.
Gone ==
  /\ live /\ pin \notin up /\ live' = FALSE
  /\ IF ~GoneIsNoTry /\ empty + 1 >= MaxEmpty
       THEN run' = "dead_letter" /\ bad' = bad \cup {"LostByGone"} /\ UNCHANGED <<pin, empty>>
       ELSE /\ empty' = IF GoneIsNoTry THEN empty ELSE empty + 1
            /\ IF Hold THEN run' = (IF GoneIsNoTry THEN "paused" ELSE "queued") /\ UNCHANGED pin
                       ELSE run' = "queued" /\ pin' = deployed
            /\ UNCHANGED bad
  /\ UNCHANGED <<deployed, up, journal, answers, faults, copies, changed>>

\* A person lets a held run go on: with its old version, which is back, or with the new one.
Release ==
  /\ run = "paused" /\ run' = "queued"
  /\ \/ pin' = deployed /\ UNCHANGED up
     \/ up' = up \cup {pin} /\ UNCHANGED pin
  /\ UNCHANGED <<deployed, live, journal, answers, empty, faults, copies, changed, bad>>

Answering == live /\ pin \in up
\* A new step runs and is saved.
Save(n) ==
  /\ Answering /\ n \in Here.next /\ ~(CheckFirst /\ Mismatch)
  /\ journal' = journal \cup {n} /\ empty' = 0
  /\ answers' = answers \cup Here.said
  /\ bad' = IF ~Fits THEN bad \cup {"SavedOnMismatch"} ELSE bad
  /\ UNCHANGED <<deployed, up, run, pin, live, faults, copies, changed>>

CodeChanged ==
  /\ Answering /\ Mismatch /\ (CheckFirst \/ Here.next = {}) /\ (CheckEnd \/ Here.next # {})
  /\ live' = FALSE /\ answers' = answers \cup Here.said /\ changed' = TRUE
  /\ IF ChangedIsFinal \/ empty + 1 >= MaxEmpty
       THEN run' = "dead_letter" /\ UNCHANGED empty
       ELSE run' = "queued" /\ empty' = empty + 1
  /\ UNCHANGED <<deployed, up, pin, journal, faults, copies, bad>>

Complete ==
  /\ Answering /\ Here.next = {} /\ ~(CheckEnd /\ Mismatch)
  /\ live' = FALSE /\ run' = "completed" /\ answers' = answers \cup Here.said
  /\ UNCHANGED <<deployed, up, pin, journal, empty, faults, copies, changed, bad>>

Crash ==
  /\ live /\ faults < MaxFaults /\ faults' = faults + 1 /\ live' = FALSE /\ run' = "queued"
  /\ UNCHANGED <<deployed, up, pin, journal, answers, empty, copies, changed, bad>>

\* A person asks for a replay. The reply can be lost, and the request is sent again.
Replay(r) ==
  /\ run = "dead_letter" /\ copies[r] < 2
  /\ copies' = [copies EXCEPT ![r] = IF KeyedReplay THEN 1 ELSE @ + 1]
  /\ run' = IF ReplayIsNew THEN run ELSE "queued"
  /\ UNCHANGED <<deployed, up, pin, live, journal, answers, empty, faults, changed, bad>>

Next == Deploy \/ Claim \/ Gone \/ Release \/ CodeChanged \/ Complete \/ Crash
        \/ (\E n \in Here.next : Save(n)) \/ \E r \in Requests : Replay(r)
Spec == Init /\ [][Next]_vars /\ WF_vars(Claim) /\ WF_vars(Gone) /\ WF_vars(Release)
        /\ WF_vars(CodeChanged) /\ WF_vars(Complete) /\ WF_vars(\E n \in Here.next : Save(n))

-----------------------------------------------------------------------------
TypeOK ==
  /\ run \in {"queued", "running", "paused"} \cup Final /\ pin \in 1..Len(Codes)
  /\ live \in BOOLEAN /\ answers \subseteq {"yes", "no"} /\ live => run = "running"
\* A change of the code is found before any new step runs.
FoundBeforeSave == "SavedOnMismatch" \notin bad
\* A run completes only when the code met every saved step.
CompleteFits == run = "completed" => Fits
\* Code that fits is never called changed.
NoFalseAlarm == (run = "dead_letter" /\ "LostByGone" \notin bad) => ~Fits
\* step.patched gives one answer in the life of a run.
PatchStays == Cardinality(answers) <= 1
\* A version that is gone ends no run.
GoneLosesNoRun == "LostByGone" \notin bad
\* A code change is not tried again: the run is in the dead letter queue at once.
ChangeNotRetried == changed => run = "dead_letter"
\* One new run for each request to replay.
OneReplay == \A r \in Requests : copies[r] <= 1
\* A finished run stays as it is, also when it is replayed.
OldRunStays == [][(run \in Final) => (run' = run /\ journal' = journal /\ pin' = pin)]_vars
RunMovesLegal == [][RunStep(run, run')]_vars
Ends == <>(run \in Final)

R == Race("r", {"r/x", "r/y"})
Old == <<Step("a"), R, Step("b"), Step("c")>>
Same == <<Old, Old>>
Patched == <<Old, <<Step("a"), R, Patch("p", <<Step("n")>>, <<Step("b")>>), Step("c")>>>>
Renamed == <<Old, <<Step("a"), R, Step("n"), Step("c")>>>>
Shorter == <<Old, <<Step("a"), R>>>>
=============================================================================
