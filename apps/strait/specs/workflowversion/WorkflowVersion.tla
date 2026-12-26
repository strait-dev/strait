-------------------------- MODULE WorkflowVersion --------------------------
\* Code that changes under a run: replay against the journal, step.patched, a version that is gone, the
\* hold policy, and the replay of a dead letter. Checked against the code of P5-24 (branch v2-p5-wf-versions,
\* 3c70daab2): the end of a call, applyWorkflowVersionGone and ReleaseHeldWorkflowRuns.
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
  ReplayIsNew,   \* a replay makes a new run; FALSE: it queues the old one again
  PinRegistered, \* version_gone pins the run only to a version registered for its workflow
  ClearHeld      \* a resume by a person clears version_held; FALSE in the code today

VARIABLES
  deployed, up,  \* the newest version, and the versions that still answer
  run, pin,      \* the version of the run
  live, journal, \* the keys of the saved steps
  answers,       \* what step.patched ever told the code
  empty, faults,
  copies,        \* request -> runs made for it
  changed,       \* a call ended with code_changed
  reg,           \* the versions registered for the workflow; a deploy may answer before it registers
  held,          \* run_attempts.version_held of the run's attempt
  pausedBy,      \* who paused the run: "none", "hold" or "person"
  bad

vars == <<deployed, up, run, pin, live, journal, answers, empty, faults, copies, changed, reg, held, pausedBy, bad>>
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
  /\ answers = {} /\ empty = 0 /\ faults = 0 /\ copies = [r \in Requests |-> 0] /\ changed = FALSE
  /\ reg = {1} /\ held = FALSE /\ pausedBy = "none" /\ bad = {}

\* A deploy. A serverless host has only the newest version; workers may keep old ones.
Deploy ==
  /\ deployed < Len(Codes) /\ deployed' = deployed + 1
  /\ up' \in {{deployed + 1}, up \cup {deployed + 1}}
  /\ UNCHANGED <<run, pin, live, journal, answers, empty, faults, copies, changed, reg, held, pausedBy, bad>>

Claim ==
  /\ run = "queued" /\ run' = "running" /\ live' = TRUE
  /\ UNCHANGED <<deployed, up, pin, journal, answers, empty, faults, copies, changed, reg, held, pausedBy, bad>>

\* The endpoint says that it does not have the version of the run, and names the one it runs: one that
\* answers, the version of the run itself, or 0, a version no deploy of this workflow made.
\* applyWorkflowVersionGone, one statement with the end of the call: with hold the run is paused and
\* version_held is set. Otherwise the run is pinned to the named version when that version is registered for
\* its workflow; when it is not, or it is the version of the run, the pin stays and the run is called again
\* after 1 s, doubling to 60 s (protocol rule 19), until a registration brings it.
Unknown == 0
Gone == \E named \in up \cup {pin, Unknown} :
  /\ live /\ pin \notin up /\ live' = FALSE
  /\ IF ~GoneIsNoTry /\ empty + 1 >= MaxEmpty
       THEN /\ run' = "dead_letter" /\ bad' = bad \cup {"LostByGone"}
            /\ UNCHANGED <<pin, empty, held, pausedBy>>
       ELSE /\ empty' = IF GoneIsNoTry THEN empty ELSE empty + 1
            /\ held' = Hold
            /\ (IF Hold THEN /\ run' = (IF GoneIsNoTry THEN "paused" ELSE "queued") /\ UNCHANGED pin
                             /\ pausedBy' = (IF GoneIsNoTry THEN "hold" ELSE pausedBy)
                        ELSE /\ run' = "queued" /\ UNCHANGED pausedBy
                             /\ pin' = (IF named # Unknown /\ (named \in reg \/ ~PinRegistered)
                                       THEN named ELSE pin))
            /\ UNCHANGED bad
  /\ UNCHANGED <<deployed, up, journal, answers, faults, copies, changed, reg>>

\* A person resumes a paused run, as it is or pinned to the newest registered version. The resume does not
\* touch the attempt, so version_held stays unless ClearHeld.
Release ==
  /\ run = "paused" /\ run' = "queued" /\ pausedBy' = "none"
  /\ held' = (held /\ ~ClearHeld)
  /\ \/ pin' = deployed /\ deployed \in reg
     \/ UNCHANGED pin
  /\ UNCHANGED <<deployed, up, live, journal, answers, empty, faults, copies, changed, reg, bad>>

\* A person pauses a queued run.
PersonPause ==
  /\ run = "queued" /\ faults < MaxFaults /\ faults' = faults + 1
  /\ run' = "paused" /\ pausedBy' = "person"
  /\ UNCHANGED <<deployed, up, pin, live, journal, answers, empty, copies, changed, reg, held, bad>>

\* An endpoint registers version v, which then answers. ReleaseHeldWorkflowRuns queues the paused runs pinned
\* to v whose attempt has version_held, and clears the flag.
Register(v) ==
  /\ v <= deployed /\ (v \notin reg \/ v \notin up)
  /\ reg' = reg \cup {v} /\ up' = up \cup {v}
  /\ IF run = "paused" /\ held /\ pin = v
     THEN /\ run' = "queued" /\ held' = FALSE /\ pausedBy' = "none"
          /\ bad' = IF pausedBy = "person" THEN bad \cup {"PersonPauseReleased"} ELSE bad
     ELSE UNCHANGED <<run, held, pausedBy, bad>>
  /\ UNCHANGED <<deployed, pin, live, journal, answers, empty, faults, copies, changed>>

Answering == live /\ pin \in up
\* A new step runs and is saved.
Save(n) ==
  /\ Answering /\ n \in Here.next /\ ~(CheckFirst /\ Mismatch)
  /\ journal' = journal \cup {n} /\ empty' = 0
  /\ answers' = answers \cup Here.said
  /\ bad' = IF ~Fits THEN bad \cup {"SavedOnMismatch"} ELSE bad
  /\ UNCHANGED <<deployed, up, run, pin, live, faults, copies, changed, reg, held, pausedBy>>

CodeChanged ==
  /\ Answering /\ Mismatch /\ (CheckFirst \/ Here.next = {}) /\ (CheckEnd \/ Here.next # {})
  /\ live' = FALSE /\ answers' = answers \cup Here.said /\ changed' = TRUE
  /\ IF ChangedIsFinal \/ empty + 1 >= MaxEmpty
       THEN run' = "dead_letter" /\ UNCHANGED empty
       ELSE run' = "queued" /\ empty' = empty + 1
  /\ UNCHANGED <<deployed, up, pin, journal, faults, copies, reg, held, pausedBy, bad>>

Complete ==
  /\ Answering /\ Here.next = {} /\ ~(CheckEnd /\ Mismatch)
  /\ live' = FALSE /\ run' = "completed" /\ answers' = answers \cup Here.said
  /\ UNCHANGED <<deployed, up, pin, journal, empty, faults, copies, changed, reg, held, pausedBy, bad>>

Crash ==
  /\ live /\ faults < MaxFaults /\ faults' = faults + 1 /\ live' = FALSE /\ run' = "queued"
  /\ UNCHANGED <<deployed, up, pin, journal, answers, empty, copies, changed, reg, held, pausedBy, bad>>

\* A person asks for a replay. The reply can be lost, and the request is sent again.
Replay(r) ==
  /\ run = "dead_letter" /\ copies[r] < 2
  /\ copies' = [copies EXCEPT ![r] = IF KeyedReplay THEN 1 ELSE @ + 1]
  /\ run' = IF ReplayIsNew THEN run ELSE "queued"
  /\ UNCHANGED <<deployed, up, pin, live, journal, answers, empty, faults, changed, reg, held, pausedBy, bad>>

\* A new step runs and is saved, as one named action for conform.
SaveStep == \E n \in Here.next : Save(n)

Next == Deploy \/ Claim \/ Gone \/ Release \/ CodeChanged \/ Complete \/ Crash \/ SaveStep \/ PersonPause
        \/ (\E v \in 1..Len(Codes) : Register(v)) \/ \E r \in Requests : Replay(r)
Spec == Init /\ [][Next]_vars /\ WF_vars(Claim) /\ WF_vars(Gone) /\ WF_vars(Release)
        /\ WF_vars(CodeChanged) /\ WF_vars(Complete) /\ WF_vars(SaveStep)
        /\ \A v \in 1..Len(Codes) : WF_vars(Register(v))

-----------------------------------------------------------------------------
TypeOK ==
  /\ run \in {"queued", "running", "paused"} \cup Final /\ pin \in 1..Len(Codes)
  /\ live \in BOOLEAN /\ answers \subseteq {"yes", "no"} /\ live => run = "running"
  /\ reg \subseteq 1..Len(Codes) /\ held \in BOOLEAN /\ pausedBy \in {"none", "hold", "person"}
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
\* A workflow run is code first: a person may pause it while it is queued.
RunMovesLegal == [][CodeFirstStep(run, run')]_vars
Ends == <>(run \in Final)
\* A run is pinned only to a version registered for its workflow: a version nobody registered leaves the pin.
PinIsRegistered == pin \in reg
\* A pause by a person ends only by a person, not by a registration.
PersonPauseStays == "PersonPauseReleased" \notin bad

R == Race("r", {"r/x", "r/y"})
Old == <<Step("a"), R, Step("b"), Step("c")>>
Same == <<Old, Old>>
Patched == <<Old, <<Step("a"), R, Patch("p", <<Step("n")>>, <<Step("b")>>), Step("c")>>>>
Renamed == <<Old, <<Step("a"), R, Step("n"), Step("c")>>>>
Shorter == <<Old, <<Step("a"), R>>>>
=============================================================================
