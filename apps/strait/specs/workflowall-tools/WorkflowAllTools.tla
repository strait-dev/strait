-------------------------- MODULE WorkflowAllTools --------------------------
\* All step tools of a code-first workflow run together, in one run, with kills, lost replies, late
\* saves, lost leases and repeated saves between any two steps (row 28 of v2/p5/specs.md).
\*
\* The function of the run is, in its code's words:
\*
\*   step.defer("d", undo)                              -- a cleanup, saved as a defer row
\*   const w = step.race({                              -- two branches, each saved once (all)
\*     A: () => step.run("r", work, { retries: 1 }),    -- a run step with one retry
\*     B: () => step.waitForEvent("e", { timeoutMs }),  -- an event, or the timeout (a sleep)
\*   })                                                 -- the winner is the row "w"
\*   return step.invoke("i", child)                     -- a child run, after the race
\*
\* Around it: pause and resume, cancel, the deadline, a deploy that changes the code, and the
\* cleanup run. The save, the end of a call, the pause request and the claim are the code of the
\* engine branch (store.SaveWorkflowSteps, store.EndWorkflowCall, store.RequestWorkflowPause,
\* workflows.Saver.Save); the waits, the race, the invoke and the cleanup run follow design.md and
\* protocol.md, since their code is not written yet. The README maps each action to its code.
EXTENDS Integers, FiniteSets, RunFSM

CONSTANTS
  MaxClaims,       \* bound: calls of the run
  MaxFaults,       \* bound: kills, lost replies, repeated saves, lost leases, engine timeouts
  MaxAttempts,     \* runs.max_attempts: empty calls in a row before the dead letter queue
  Pauses,          \* bound: pause requests
  Ends,            \* TRUE: a cancel and the deadline may end the run
  Deploys,         \* TRUE: a deploy may change the code between two calls
  \* The rules. The code as it is has every one TRUE but the two fixes; a Broken
  \* configuration turns one off, a Fixed one turns a fix on.
  ClaimCheck,      \* a save is written only under the open attempt of its claim
  UseSavedRow,     \* the client goes on with the row the save answers, not with what it sent
  WinnerSaved,     \* the winner of the race is a row, saved before the code sees it
  OpenLooksBack,   \* opening the event wait takes an event stored since the run was created
  ResolveGuarded,  \* a wait resolves only WHERE it is still waiting
  PauseIsRequest,  \* a pause of a running run is a flag; the run moves when the call ends
  CheckWaits,      \* the end of a call looks at its blocked waits again under the run's lock
  HoldCleanup,     \* the cleanup run starts only once the last call is over
  OneChildPerKey,  \* the child has the id the opening fixed: a second start finds it and starts nothing
  CancelChild,     \* a cancel or the deadline cancels the child in its own transaction
  StartChecksParent, \* the start of the child locks the parent and starts nothing for one that ended
  LostOpensClosed, \* a wait opened under a branch that lost is closed as it opens
  SweepKeeps,      \* the event sweep keeps an event that an unfinished run created before it may take
  MetFix,          \* fix: a retry keeps the claim that first saved the row, so met counts it alike
  EndLocksAttempt, \* fix: the end of a call locks the attempt before it reads what the call saved
  SweepPauses,     \* fix: the lease sweep pauses a running run that has a pause request
  EndClosesWaits   \* fix: the cancel timer of a run that ended closes its open waits and cancels their children

K == {"d", "r", "e", "w", "i"}
Waits == {"e", "i"}
Claims == 1..MaxClaims
\* Values a row holds: the claim that ran a step, or one of these.
EV == 101   \* e received the event
TO == 102   \* e timed out (the sleep)
CL == 103   \* e closed: it lost the race (strait.branch_canceled)
WA == 201   \* w: branch A (r) won
WB == 202   \* w: branch B (e) won
CH == 301   \* i: the output of the child
Values == {0} \cup Claims \cup {EV, TO, CL, WA, WB, CH}
RowStates == {"none", "running", "waiting", "completed", "failed"}
Row(st, t, by, v) == [st |-> st, t |-> t, by |-> by, first |-> by, v |-> v]
NoRow == Row("none", 0, 0, 0)
Open == {"queued", "running", "waiting", "paused"}
Final == {"completed", "canceled", "timed_out", "dead_letter"}
Outcomes == {"completed", "waiting", "continue", "stopped", "code_changed", "timeout"}

VARIABLES
  rs,          \* runs.state
  gen,         \* runs.ready_generation: the claim of the newest call
  att,         \* runs.attempt
  attOpen,     \* the attempt row of gen has no outcome yet (its lease runs)
  pauseReq,    \* run_attempts.pause_requested of the open attempt
  lastSaved,   \* the highest attempt whose row has saved_steps
  J,           \* workflow_run_steps: key -> row
  ev,          \* the one event: "none", "stored" (in events, not used), "used"
  eResolves,   \* how often a statement resolved e
  child,       \* the child run: "none", "running", "done", "canceled"
  children,    \* child runs created
  iResolves,   \* how often the parent heard of its child
  codeChanged, \* a deploy changed the code under the journal
  reason,      \* why the run ended: "none", "code", "empty", "other"
  cleanup,     \* the cleanup run: "none", "held" (scheduled, not due), "started"
  cleanups,    \* cleanup runs created
  cs,          \* claim -> the customer's process of that call: "none", "live", "gone"
  vw,          \* claim -> key -> what the call went on with: 0 nothing, -1 an open wait, else a value
  vt,          \* claim -> the tries of r the call saw
  pend,        \* claim -> keys whose save has no answer yet
  sent,        \* claim -> key -> the save it sent for that key, to send again
  first,       \* claim -> TRUE until the first save of the call is answered
  met,         \* claim -> the rows its code met before the first save
  seenPause,   \* claim -> a save answered pause
  stop,        \* claim -> "no", or the refusal the call heard: "claim_lost", "code_changed"
  msgs,        \* saves in flight to Strait, also those of calls that ended
  ending,      \* the end of the call of gen that read its state and has not moved the run: [c, to, reason, next]
  winners,     \* every winner of the race a call went on with
  iOpen,       \* the workflow_run_waits row of i is open
  iStart,      \* the workflow_invoke timer of i is due: the child is started in a later transaction
  cancelTimer, \* a workflow_cancel_children timer of the run is due
  pnote,       \* workflow_run_pauses: "none", "clean" (paused while waiting, no wait resolved since), "dirty"
  faults, pauses, bad

vars == <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, child, children, iResolves,
          codeChanged, reason, cleanup, cleanups, cs, vw, vt, pend, sent, first, met, seenPause, stop,
          msgs, ending, winners, faults, pauses, bad, iOpen, iStart, cancelTimer, pnote>>
waitVars == <<iOpen, iStart, cancelTimer, pnote>>
callVars == <<cs, vw, vt, pend, sent, first, met, seenPause, stop>>

NoEnd == [c |-> 0, to |-> "none", why |-> "none", next |-> FALSE]
NoSave == [c |-> 0, k |-> "d", st |-> "none", t |-> 0, v |-> 0, met |-> -1]

Init ==
  /\ rs = "queued" /\ gen = 0 /\ att = 1 /\ attOpen = FALSE /\ pauseReq = FALSE /\ lastSaved = 0
  /\ J = [k \in K |-> NoRow]
  /\ ev = "none" /\ eResolves = 0 /\ child = "none" /\ children = 0 /\ iResolves = 0
  /\ codeChanged = FALSE /\ reason = "none" /\ cleanup = "none" /\ cleanups = 0
  /\ cs = [c \in Claims |-> "none"]
  /\ vw = [c \in Claims |-> [k \in K |-> 0]]
  /\ vt = [c \in Claims |-> 0]
  /\ pend = [c \in Claims |-> {}]
  /\ sent = [c \in Claims |-> [k \in K |-> NoSave]]
  /\ first = [c \in Claims |-> TRUE]
  /\ met = [c \in Claims |-> 0]
  /\ seenPause = [c \in Claims |-> FALSE]
  /\ stop = [c \in Claims |-> "no"]
  /\ msgs = {} /\ ending = NoEnd /\ winners = {}
  /\ faults = 0 /\ pauses = 0 /\ bad = {}
  /\ iOpen = FALSE /\ iStart = FALSE /\ cancelTimer = FALSE /\ pnote = "none"

Rows == {k \in K : J[k].st # "none"}
Done(k) == J[k].st \in {"completed", "failed"}
\* What a call learns of a row: its value once ended, -1 while its wait is open.
Seen(row) == IF row.st \in {"completed", "failed"} THEN row.v ELSE IF row.st = "waiting" THEN -1 ELSE 0
Fault == faults < MaxFaults /\ faults' = faults + 1
\* The run's open waits, which a wake resolves.
OpenWaits == {k \in Waits : J[k].st = "waiting"}
Wake(r) == IF r = "waiting" THEN "queued" ELSE r

\* The cleanup run of a run that ends now, created in the transaction of the end
\* (design rule 5). None after code_changed, and none without a defer row.
CleanupAt(why) ==
  IF Done("d") /\ why # "code" /\ cleanup = "none"
  THEN cleanup' = "held" /\ cleanups' = cleanups + 1
  ELSE UNCHANGED <<cleanup, cleanups>>
\* A cancel (CancelWorkflowRun) or the deadline (TimerDriver.timeOutRuns) cancels the runs below the run in its
\* own transaction: cancelDescendantsOf.
ChildAtCancel == IF CancelChild /\ child = "running" THEN child' = "canceled" ELSE UNCHANGED child
\* Every end of a run with an open wait writes a workflow_cancel_children timer in the statement of the move
\* (runWorkflowWaitEffect). The waits themselves stay open.
TimerAtEnd == cancelTimer' = (cancelTimer \/ iOpen)

\* No transaction holds the run's lock. The end of a call holds it from its read to its move, so
\* only a save, which locks the attempt alone, can come between them.
RunFree == ending = NoEnd

-----------------------------------------------------------------------------
\* The engine claims the queued run: a new call with the journal (store claim and GetWorkflowCallRun).
\* The code of the call walks the journal and counts met; changed code meets one row less.
Claim ==
  /\ rs = "queued" /\ gen < MaxClaims /\ ending = NoEnd
  /\ LET c == gen + 1 IN
       /\ gen' = c /\ cs' = [cs EXCEPT ![c] = "live"]
       /\ vw' = [vw EXCEPT ![c] = [k \in K |-> Seen(J[k])]]
       /\ vt' = [vt EXCEPT ![c] = J["r"].t]
       /\ met' = [met EXCEPT ![c] = IF codeChanged /\ Rows # {} THEN Cardinality(Rows) - 1 ELSE Cardinality(Rows)]
  /\ rs' = "running" /\ attOpen' = TRUE /\ pauseReq' = FALSE
  /\ UNCHANGED <<att, lastSaved, J, ev, eResolves, child, children, iResolves, codeChanged, reason, cleanup,
                 cleanups, pend, sent, first, seenPause, stop, msgs, ending, winners, faults, pauses, bad, waitVars>>

\* The client sends a save (workflows.Saver.Save, over HTTP or the stream). The first save of a call
\* carries met and goes alone (protocol 6); the client starts nothing after a refusal or a pause.
Send(c, k, st, t, v) ==
  /\ cs[c] = "live" /\ stop[c] = "no" /\ ~seenPause[c] /\ k \notin pend[c]
  /\ first[c] => pend[c] = {}
  /\ LET m == [c |-> c, k |-> k, st |-> st, t |-> t, v |-> v, met |-> IF first[c] THEN met[c] ELSE -1] IN
       /\ msgs' = msgs \cup {m}
       /\ sent' = [sent EXCEPT ![c][k] = m]
  /\ pend' = [pend EXCEPT ![c] = @ \cup {k}]
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, child, children, iResolves,
                 codeChanged, reason, cleanup, cleanups, cs, vw, vt, first, met, seenPause, stop, ending,
                 winners, faults, pauses, bad, waitVars>>

SendDefer(c) == vw[c]["d"] = 0 /\ Send(c, "d", "completed", 1, c)
\* Branch A runs r. A first try may fail with its retry left: saved running.
SendRun(c) ==
  /\ vw[c]["r"] = 0 /\ vt[c] < 2 /\ vw[c]["w"] = 0
  /\ \/ Send(c, "r", "completed", vt[c] + 1, c)
     \/ vt[c] = 0 /\ Send(c, "r", "running", 1, 0)
\* Branch B opens its wait.
SendWait(c) == vw[c]["e"] = 0 /\ vw[c]["w"] = 0 /\ Send(c, "e", "waiting", 1, 0)
\* The race: the client saves the winner from the branches that ended. Without WinnerSaved it
\* takes the winner from the results at hand and goes on, which a replay may decide otherwise.
PickWinner(c) ==
  /\ vw[c]["w"] = 0
  /\ \E win \in {WA, WB} :
       /\ (win = WA => vw[c]["r"] > 0) /\ (win = WB => vw[c]["e"] > 0)
       /\ IF WinnerSaved THEN Send(c, "w", "completed", 1, win)
          ELSE /\ cs[c] = "live" /\ stop[c] = "no"
               /\ vw' = [vw EXCEPT ![c]["w"] = win] /\ winners' = winners \cup {win}
               /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, child, children,
                              iResolves, codeChanged, reason, cleanup, cleanups, cs, vt, pend, sent, first, met,
                              seenPause, stop, msgs, ending, faults, pauses, bad, waitVars>>
SendInvoke(c) == vw[c]["w"] > 0 /\ vw[c]["i"] = 0 /\ Send(c, "i", "waiting", 1, 0)

\* An answer was lost, the save timed out after 10 s, or the stream reconnected: the client sends the
\* same save again, met and all (protocol 6, "the same bytes").
Resend(c, k) ==
  /\ cs[c] = "live" /\ k \in pend[c] /\ sent[c][k] \notin msgs
  /\ msgs' = msgs \cup {sent[c][k]}
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, child, children, iResolves,
                 codeChanged, reason, cleanup, cleanups, callVars, ending, winners, faults, pauses, bad, waitVars>>

-----------------------------------------------------------------------------
\* workflowSaveSQL for one save: lock the open attempt of the claim, check met against the rows other
\* claims saved, insert the row or keep the one there, and answer. A retry of a running row with a
\* higher attempt replaces it and, in the code, takes saved_claim from the save.
Other(c) == Cardinality({k \in K : J[k].st # "none" /\ (IF MetFix THEN J[k].first ELSE J[k].by) # c})

Write(m) ==
  LET old == J[m.k]
      insert == old.st = "none"
      retry == old.st = "running" /\ m.t > old.t
      row == IF insert THEN Row(m.st, m.t, m.c, m.v)
             ELSE IF retry THEN [old EXCEPT !.st = m.st, !.t = m.t, !.by = m.c, !.v = m.v]
             ELSE old
      \* Branch B lost the race already: workflow_branch_lost in the opening closes its wait as it opens.
      lost == insert /\ m.k = "e" /\ J["w"].st = "completed" /\ J["w"].v = WA
      \* Opening e looks for the event first, in the same transaction (protocol 7).
      takesEvent == insert /\ m.k = "e" /\ ev = "stored" /\ OpenLooksBack /\ ~(lost /\ LostOpensClosed)
      eRow == IF lost /\ LostOpensClosed THEN [row EXCEPT !.st = "failed", !.v = CL]
              ELSE IF takesEvent THEN [row EXCEPT !.st = "completed", !.v = EV] ELSE row
      \* The race row closes the wait of the losing branch in the same transaction.
      closes == insert /\ m.k = "w" /\ m.v = WA /\ J["e"].st = "waiting"
      new == [J EXCEPT ![m.k] = eRow,
                       !["e"] = IF closes THEN [J["e"] EXCEPT !.st = "failed", !.v = CL] ELSE @]
  IN /\ J' = new
     /\ ev' = IF takesEvent THEN "used" ELSE ev
     /\ eResolves' = IF takesEvent THEN eResolves + 1 ELSE eResolves
     \* The opening of i fixes the id of the child and writes its workflow_invoke timer; it starts no child.
     /\ IF m.k = "i" /\ insert
        THEN iOpen' = TRUE /\ iStart' = TRUE
        ELSE UNCHANGED <<iOpen, iStart>>
     \* The beat of the statement marks saved_steps only for a fresh row, not for a retry.
     /\ lastSaved' = IF insert THEN att ELSE lastSaved
     /\ winners' = IF m.k = "w" THEN winners \cup {new["w"].v} ELSE winners
     /\ bad' = (IF (insert \/ retry) /\ ~(rs = "running" /\ m.c = gen /\ attOpen)
                THEN bad \cup {"StaleSave"} ELSE bad)
               \cup (IF takesEvent /\ lost THEN {"LostTook"} ELSE {})

\* The client hears the answer: the rows of its save as they are now, the waits that resolved, the pause.
Hear(m, new) ==
  /\ vw' = [vw EXCEPT ![m.c] = [k \in K |->
             IF k = m.k THEN (IF UseSavedRow THEN Seen(new[k]) ELSE
                                (IF m.st = "waiting" THEN -1 ELSE IF m.st = "running" THEN 0 ELSE m.v))
             ELSE IF k \in Waits /\ new[k].st \in {"completed", "failed"} THEN new[k].v
             ELSE @[k]]]
  /\ vt' = [vt EXCEPT ![m.c] = IF m.k = "r" THEN (IF UseSavedRow THEN new["r"].t ELSE m.t) ELSE @]
  /\ pend' = [pend EXCEPT ![m.c] = @ \ {m.k}]
  /\ first' = [first EXCEPT ![m.c] = FALSE]
  /\ seenPause' = [seenPause EXCEPT ![m.c] = pauseReq]

Deliver(m) ==
  /\ m \in msgs
  /\ LET held == attOpen /\ m.c = gen
         changed == m.met >= 0 /\ m.met # Other(m.c)
         refuse(why) ==
           /\ UNCHANGED <<J, ev, eResolves, lastSaved, winners, vw, vt, first, seenPause, iOpen, iStart>>
           /\ IF cs[m.c] = "live" /\ m.k \in pend[m.c]
              THEN stop' = [stop EXCEPT ![m.c] = why] /\ pend' = [pend EXCEPT ![m.c] = @ \ {m.k}]
              ELSE UNCHANGED <<stop, pend>>
           /\ bad' = IF why = "claim_lost" /\ rs = "paused" /\ m.c = gen /\ cs[m.c] = "live" /\ faults = 0
                     THEN bad \cup {"PauseLostStep"} ELSE bad
     IN \/ /\ ClaimCheck => held
           /\ ~(held /\ changed)
           /\ Write(m)
           /\ \/ /\ cs[m.c] = "live" /\ m.k \in pend[m.c] /\ m = sent[m.c][m.k]
                 /\ Hear(m, J')
                 /\ UNCHANGED <<faults, stop>>
              \/ \* the answer is lost, or the call is gone
                 /\ (cs[m.c] = "live" /\ m.k \in pend[m.c]) => Fault
                 /\ (cs[m.c] # "live" \/ m.k \notin pend[m.c]) => UNCHANGED faults
                 /\ UNCHANGED <<vw, vt, pend, first, seenPause, stop>>
        \/ ClaimCheck /\ ~held /\ refuse("claim_lost") /\ UNCHANGED faults
        \/ held /\ changed /\ refuse("code_changed") /\ UNCHANGED faults
  /\ msgs' = msgs \ {m}
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, codeChanged, reason, cleanup, cleanups, cs, sent, met, ending, iResolves,
                 pauses, child, children, cancelTimer, pnote>>

-----------------------------------------------------------------------------
\* The end of a call: store.EndWorkflowCall. lockWorkflowCall locks the run and reads what the call
\* saved (saved_claim = claim) and its blocked rows; decide picks the move; moveWorkflowCall then
\* writes the run and its attempt. A save locks only the attempt, so in the code it can commit
\* between the read and the move. With EndLocksAttempt the read locks the attempt too.
CallSaved(c) == \E k \in K : J[k].by = c
\* The keys of the outcome waiting: open waits, and r while its next try is not due.
Blocked(c) == {k \in Waits : vw[c][k] = -1} \cup (IF vw[c]["r"] = 0 /\ vt[c] = 1 /\ vw[c]["w"] = 0 THEN {"r"} ELSE {})

\* decider.failedCall: a call that saved goes on with its attempt; an empty one counts.
FailedCall(saved) ==
  IF saved THEN [to |-> "queued", why |-> "none", next |-> FALSE]
  ELSE IF att - (IF lastSaved > 1 THEN lastSaved ELSE 1) + 1 >= MaxAttempts
       THEN [to |-> "dead_letter", why |-> "empty", next |-> FALSE]
       ELSE [to |-> "queued", why |-> "none", next |-> TRUE]

Decide(c, out) ==
  LET d == CASE out = "completed" -> [to |-> "completed", why |-> "other", next |-> FALSE]
             [] out = "waiting" ->
                  IF CheckWaits /\ \E k \in Blocked(c) : Done(k) \/ k = "r"
                  THEN [to |-> "queued", why |-> "none", next |-> FALSE]
                  ELSE [to |-> "waiting", why |-> "none", next |-> FALSE]
             [] out = "continue" ->
                  IF CallSaved(c) \/ pauseReq THEN [to |-> "queued", why |-> "none", next |-> FALSE]
                  ELSE FailedCall(FALSE)
             [] out = "code_changed" -> [to |-> "dead_letter", why |-> "code", next |-> FALSE]
             [] OTHER -> FailedCall(CallSaved(c))
  IN \* decider.pausable
     IF pauseReq /\ d.to \in {"queued", "waiting"} THEN [d EXCEPT !.to = "paused"] ELSE d

MoveAlso(c, d, more) ==
  /\ rs' = d.to /\ attOpen' = FALSE /\ att' = IF d.next THEN att + 1 ELSE att
  /\ reason' = d.why
  \* The end of a call and the lease sweep cancel no child: moveWorkflowCall and the sweep move the run alone.
  /\ IF d.to \in Final THEN CleanupAt(d.why) /\ TimerAtEnd ELSE UNCHANGED <<cleanup, cleanups, cancelTimer>>
  /\ UNCHANGED <<child, iOpen, iStart, pnote>>
  /\ bad' = (IF d.why = "empty" /\ CallSaved(c) THEN bad \cup {"ProgressKilled"} ELSE bad) \cup more
Move(c, d) == MoveAlso(c, d, {})

\* What the client ends its call with, when it may: no save in flight (protocol 6).
MayEnd(c, out) ==
  /\ cs[c] = "live" /\ pend[c] = {}
  /\ CASE out = "completed" -> stop[c] = "no" /\ ~seenPause[c] /\ \A k \in {"d", "w", "i"} : vw[c][k] > 0
       \* Every branch is blocked: after the race on the child, before it on e and on the retry of r.
       [] out = "waiting" -> stop[c] = "no" /\ ~seenPause[c] /\ vw[c]["d"] > 0
                                /\ IF vw[c]["w"] > 0 THEN vw[c]["i"] = -1
                                   ELSE vw[c]["e"] = -1 /\ vw[c]["r"] = 0 /\ vt[c] = 1
       [] out = "continue" -> stop[c] = "no"
       [] out = "code_changed" -> stop[c] = "code_changed"
       [] out = "stopped" -> stop[c] = "claim_lost"
       [] OTHER -> FALSE

\* The engine has the outcome of the call (the answer of serve() or TaskResult), or gives up at the
\* call's timeout while the customer's code still runs and may still save (a fault).
EndRead(c, out) ==
  /\ c = gen /\ ending = NoEnd /\ rs = "running" /\ attOpen
  /\ \/ out # "timeout" /\ MayEnd(c, out) /\ cs' = [cs EXCEPT ![c] = "gone"] /\ UNCHANGED faults
     \/ out = "timeout" /\ cs[c] = "live" /\ Fault /\ UNCHANGED cs
  /\ LET d == Decide(c, out) IN
       IF EndLocksAttempt
       THEN Move(c, d) /\ UNCHANGED ending
       ELSE ending' = [c |-> c, to |-> d.to, why |-> d.why, next |-> d.next]
            /\ UNCHANGED <<rs, att, attOpen, reason, cleanup, cleanups, child, bad, waitVars>>
  /\ UNCHANGED <<gen, pauseReq, lastSaved, J, ev, eResolves, children, iResolves, codeChanged, vw, vt, pend,
                 sent, first, met, seenPause, stop, msgs, winners, pauses>>

\* moveWorkflowCall: the move of the decision, if the call still holds the run.
EndMove ==
  /\ ending # NoEnd /\ ending' = NoEnd
  /\ IF rs = "running" /\ attOpen /\ gen = ending.c
     THEN Move(ending.c, [to |-> ending.to, why |-> ending.why, next |-> ending.next])
     ELSE UNCHANGED <<rs, att, attOpen, reason, cleanup, cleanups, child, bad, waitVars>>
  /\ UNCHANGED <<gen, pauseReq, lastSaved, J, ev, eResolves, children, iResolves, codeChanged, callVars, msgs,
                 winners, faults, pauses>>

\* A call whose claim is gone, or whose process the engine no longer waits for, ends by itself.
Quit(c) ==
  /\ cs[c] = "live" /\ (c # gen \/ ~attOpen \/ rs # "running") /\ pend[c] = {}
  /\ cs' = [cs EXCEPT ![c] = "gone"]
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, child, children, iResolves,
                 codeChanged, reason, cleanup, cleanups, vw, vt, pend, sent, first, met, seenPause, stop,
                 msgs, ending, winners, faults, pauses, bad, waitVars>>

\* The customer's process dies, between any two of its steps. Its saves in flight may still land.
Kill(c) ==
  /\ cs[c] = "live" /\ Fault /\ cs' = [cs EXCEPT ![c] = "gone"]
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, child, children, iResolves,
                 codeChanged, reason, cleanup, cleanups, vw, vt, pend, sent, first, met, seenPause, stop,
                 msgs, ending, winners, pauses, bad, waitVars>>

\* The lease of the open attempt runs out: its process is dead, or alive and cut off (a fault). The
\* sweep ends the call as failed, in one transaction that locks the run and the attempt. The sweep of the
\* code today does not look at pause_requested, and the next Claim resets it: the pause is lost.
LeaseOut ==
  /\ attOpen /\ rs = "running" /\ ending = NoEnd
  /\ \/ cs[gen] # "live" /\ UNCHANGED faults
     \/ cs[gen] = "live" /\ Fault
  /\ IF pauseReq /\ SweepPauses
     THEN Move(gen, [to |-> "paused", why |-> "none", next |-> FALSE])
     ELSE MoveAlso(gen, FailedCall(CallSaved(gen)), IF pauseReq THEN {"PauseLost"} ELSE {})
  /\ UNCHANGED <<gen, pauseReq, lastSaved, J, ev, eResolves, children, iResolves, codeChanged, callVars, msgs,
                 ending, winners, pauses>>

-----------------------------------------------------------------------------
\* An event resolves its wait only where the journal row still waits, so a resolve marks the note of a pause.
Dirty == IF pnote = "clean" THEN "dirty" ELSE pnote

\* The event is sent once, while the run is open. It resolves the open wait of e and wakes the run, or is stored
\* for the open of e. In the code the insert of the event writes its workflow_event timer and the match comes in a
\* later transaction (fireWaitTimers: PassWorkflowEventKeys, LockWorkflowRuns, CloseLostWorkflowWaits, then the
\* pairing). Between the two only the timeout of e can act, and it takes a stored event first (dueResult), so the
\* outcome is the one of this single step.
Event ==
  /\ ev = "none" /\ rs \in Open /\ RunFree
  /\ IF J["e"].st = "waiting"
     THEN /\ J' = [J EXCEPT !["e"] = [@ EXCEPT !.st = "completed", !.v = EV]]
          /\ ev' = "used" /\ eResolves' = eResolves + 1 /\ rs' = Wake(rs) /\ pnote' = Dirty
     ELSE ev' = "stored" /\ UNCHANGED <<J, eResolves, rs, pnote>>
  /\ UNCHANGED <<gen, att, attOpen, pauseReq, lastSaved, child, children, iResolves, codeChanged, reason, cleanup,
                 cleanups, callVars, msgs, ending, winners, faults, pauses, bad, iOpen, iStart, cancelTimer>>

\* The timer of e (the sleep of its timeout), on any leader, any number of times: dueResults.
Timer ==
  /\ rs \in Open /\ RunFree /\ (ResolveGuarded => J["e"].st = "waiting") /\ J["e"].st # "none"
  /\ eResolves < 2
  /\ J' = [J EXCEPT !["e"] = [@ EXCEPT !.st = "completed", !.v = TO]]
  /\ eResolves' = eResolves + 1 /\ rs' = Wake(rs) /\ pnote' = Dirty
  /\ UNCHANGED <<gen, att, attOpen, pauseReq, lastSaved, ev, child, children, iResolves, codeChanged, reason,
                 cleanup, cleanups, callVars, msgs, ending, winners, faults, pauses, bad, iOpen, iStart, cancelTimer>>

\* The workflow_invoke timer: StartWorkflowChild locks the parent, and starts the child with the id the opening
\* fixed when the wait is open, the parent has not ended and no child was started (child_started_at). Without
\* OneChildPerKey a batch whose commit answer is lost runs again (a fault); with it a second run finds the child
\* and starts nothing, so the model leaves that step out.
StartChild ==
  /\ iStart /\ RunFree
  /\ \/ iStart' = FALSE /\ UNCHANGED faults
     \/ ~OneChildPerKey /\ Fault /\ UNCHANGED iStart
  /\ IF iOpen /\ (StartChecksParent => rs \notin Final) /\ (OneChildPerKey => child = "none") /\ children < 2
     THEN child' = "running" /\ children' = children + 1
     ELSE UNCHANGED <<child, children>>
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, iResolves, codeChanged, reason,
                 cleanup, cleanups, callVars, msgs, ending, winners, pauses, bad, iOpen, cancelTimer, pnote>>

\* The child ends; the statement that ends it writes a workflow_child timer, which tells the parent once under the
\* parent's lock (ReadWorkflowChildEnds, ResolveWorkflowWaits). For a parent that ended, the batch closes its open
\* waits instead (closeWorkflowWaitsOfEndedRun).
ChildDone ==
  /\ child = "running" /\ child' = "done" /\ RunFree
  /\ IF iOpen /\ J["i"].st = "waiting" /\ rs \in Open
     THEN /\ J' = [J EXCEPT !["i"] = [@ EXCEPT !.st = "completed", !.v = CH]]
          /\ iResolves' = iResolves + 1 /\ rs' = Wake(rs) /\ pnote' = Dirty /\ iOpen' = FALSE
     ELSE /\ iOpen' = (iOpen /\ rs \notin Final)
          /\ UNCHANGED <<J, iResolves, rs, pnote>>
  /\ UNCHANGED <<gen, att, attOpen, pauseReq, lastSaved, ev, eResolves, children, codeChanged, reason, cleanup,
                 cleanups, callVars, msgs, ending, winners, faults, pauses, bad, iStart, cancelTimer>>

\* The workflow_cancel_children timer (ChildCancels.FireTaken): it cancels the children of the invoke waits of the
\* run that are closed (ListWorkflowChildrenToCancel reads waits canceled or expired), each in a move of its own.
\* The code leaves the open waits of a run that ended open. EndClosesWaits closes them first.
CancelFire ==
  /\ cancelTimer /\ cancelTimer' = FALSE
  /\ LET closes == EndClosesWaits /\ rs \in Final
     IN /\ iOpen' = (iOpen /\ ~closes)
        /\ IF (~iOpen \/ closes) /\ child = "running" THEN child' = "canceled" ELSE UNCHANGED child
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, children, iResolves, codeChanged,
                 reason, cleanup, cleanups, callVars, msgs, ending, winners, faults, pauses, bad, iStart, pnote>>

\* SweepRetainedEvents deletes an event past its retention. It keeps one with a key while a run of the project
\* that was created before it has not ended, since that run may still open a wait for it.
SweepEvent ==
  /\ ev = "stored" /\ (SweepKeeps => rs \in Final) /\ ev' = "swept"
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, eResolves, child, children, iResolves, codeChanged,
                 reason, cleanup, cleanups, callVars, msgs, ending, winners, faults, pauses, bad, waitVars>>

\* PauseWorkflowRun: a running run gets a request; a queued or waiting run is paused at once, and a waiting one
\* gets the note a resume reads (workflowPauseNoteSQL).
Pause ==
  /\ pauses < Pauses /\ pauses' = pauses + 1 /\ RunFree
  /\ \/ rs = "running" /\ PauseIsRequest /\ pauseReq' = TRUE /\ UNCHANGED <<rs, attOpen, pnote>>
     \/ rs = "running" /\ ~PauseIsRequest /\ rs' = "paused" /\ attOpen' = FALSE /\ UNCHANGED <<pauseReq, pnote>>
     \/ rs = "queued" /\ rs' = "paused" /\ UNCHANGED <<pauseReq, attOpen, pnote>>
     \/ rs = "waiting" /\ rs' = "paused" /\ pnote' = "clean" /\ UNCHANGED <<pauseReq, attOpen>>
  /\ UNCHANGED <<gen, att, lastSaved, J, ev, eResolves, child, children, iResolves, codeChanged, reason, cleanup,
                 cleanups, callVars, msgs, ending, winners, faults, bad, iOpen, iStart, cancelTimer>>

\* ResumeWorkflowRun: back to waiting when the run was paused while it waited and no wait resolved since
\* (ResumesToWaiting), else to the queue. A request not yet seen is dropped.
Resume ==
  /\ RunFree
  /\ \/ rs = "paused" /\ rs' = (IF pnote = "clean" THEN "waiting" ELSE "queued") /\ pnote' = "none"
        /\ UNCHANGED pauseReq
     \/ rs = "running" /\ pauseReq /\ pauseReq' = FALSE /\ UNCHANGED <<rs, pnote>>
  /\ UNCHANGED <<gen, att, attOpen, lastSaved, J, ev, eResolves, child, children, iResolves, codeChanged, reason,
                 cleanup, cleanups, callVars, msgs, ending, winners, faults, pauses, bad, iOpen, iStart, cancelTimer>>

\* A cancel (CancelWorkflowRun) or the deadline (timeOutRuns): the first end wins, closes the attempt, cancels the
\* runs below in the same transaction, and creates the cleanup run.
EndRun(to) ==
  /\ Ends /\ rs \in Open /\ RunFree /\ rs' = to /\ attOpen' = FALSE /\ reason' = "other"
  /\ CleanupAt("other") /\ ChildAtCancel /\ TimerAtEnd
  /\ UNCHANGED <<gen, att, pauseReq, lastSaved, J, ev, eResolves, children, iResolves, codeChanged, callVars,
                 msgs, ending, winners, faults, pauses, bad, iOpen, iStart, pnote>>

\* A deploy changes the code between two calls.
Deploy ==
  /\ Deploys /\ RunFree /\ ~codeChanged /\ rs # "running" /\ rs \in Open /\ codeChanged' = TRUE
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, child, children, iResolves, reason,
                 cleanup, cleanups, callVars, msgs, ending, winners, faults, pauses, bad, waitVars>>

\* The cleanup run becomes due once the last call is over: it reported its end, or its process is gone.
StartCleanup ==
  /\ cleanup = "held" /\ (HoldCleanup => cs[gen] # "live" /\ ending = NoEnd) /\ cleanup' = "started"
  /\ UNCHANGED <<rs, gen, att, attOpen, pauseReq, lastSaved, J, ev, eResolves, child, children, iResolves,
                 codeChanged, reason, cleanups, callVars, msgs, ending, winners, faults, pauses, bad, waitVars>>

CallStep(c) ==
  \/ SendDefer(c) \/ SendRun(c) \/ SendWait(c) \/ PickWinner(c) \/ SendInvoke(c)
  \/ \E k \in K : Resend(c, k)
  \/ \E out \in Outcomes : EndRead(c, out)
  \/ Quit(c) \/ Kill(c)

Next ==
  \/ Claim \/ (\E c \in Claims : CallStep(c)) \/ (\E m \in msgs : Deliver(m)) \/ EndMove \/ LeaseOut
  \/ Event \/ Timer \/ StartChild \/ ChildDone \/ CancelFire \/ SweepEvent \/ Pause \/ Resume
  \/ EndRun("canceled") \/ EndRun("timed_out") \/ Deploy \/ StartCleanup

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
  /\ rs \in Open \cup Final /\ gen \in 0..MaxClaims /\ attOpen \in BOOLEAN /\ pauseReq \in BOOLEAN
  /\ \A k \in K : J[k].st \in RowStates /\ J[k].v \in Values /\ J[k].by \in 0..MaxClaims
  /\ ev \in {"none", "stored", "used", "swept"} /\ child \in {"none", "running", "done", "canceled"}
  /\ cleanup \in {"none", "held", "started"} /\ reason \in {"none", "code", "empty", "other"}
  /\ iOpen \in BOOLEAN /\ iStart \in BOOLEAN /\ cancelTimer \in BOOLEAN /\ pnote \in {"none", "clean", "dirty"}

\* Row 2. Only the claim that holds the run saves a step.
NoStaleSave == "StaleSave" \notin bad
\* Row 2. A saved step is never lost or replaced: a row that ended never changes.
SavedStays == [][\A k \in K : Done(k) => J'[k].st = J[k].st /\ J'[k].v = J[k].v]_vars
\* Row 2. Every call went on with the saved past.
SamePast == \A c \in Claims, k \in K : vw[c][k] > 0 => vw[c][k] = J[k].v
\* Row 7. One event is used once; e ends once, by the event or by the timeout, never both.
EventOnce == eResolves <= 1
\* Row 7. An open wait never misses an event that came after the run was created, also when the sweep of events
\* runs while the run sleeps before it opens the wait.
EventNotLost == ~(J["e"].st = "waiting" /\ ev \in {"stored", "swept"})
\* Row 10. A branch that lost the race takes no event: it would be gone for a later wait of the run.
LostTakesNothing == "LostTook" \notin bad
\* Row 10. One winner, for ever: every call went on with the same one.
OneWinner == Cardinality(winners) <= 1
\* Row 16. No save while paused, and the step in flight of a pause request is saved.
PauseKeepsStep == "PauseLostStep" \notin bad
\* Row 16. A pause request is kept until the run is paused or a person takes it back, also when the lease
\* of the call runs out.
PauseNotLost == "PauseLost" \notin bad
\* Row 16. A run sleeps only on a wait that will wake it.
NoLostWake == rs = "waiting" => (J["e"].st = "waiting" \/ (J["i"].st = "waiting" /\ (child = "running" \/ iStart)))
\* Row 8. One child for the invoke, the parent hears once, an end of the parent reaches the child.
OneChild == children <= 1 /\ iResolves <= 1
\* A cancel and the deadline stop the child at once, in their transaction, also when the child starts later.
CancelStopsChild == rs \in {"canceled", "timed_out"} => child # "running"
\* Once the transaction of the end and the cancel timer it wrote are done, no child of the run still runs.
CancelReachesChild == (rs \in Final \ {"completed"} /\ ~cancelTimer) => child # "running"
\* Row 18. One cleanup run, only after an end other than code_changed, never beside the last call.
OneCleanup == cleanups <= 1 /\ (cleanup # "none" => rs \in Final /\ reason # "code")
CleanupAlone == cleanup = "started" => cs[gen] # "live"
\* Rows 5 and 14, found here: a call that saved a step never counts as empty, and a code that did not
\* change is never refused as changed.
ProgressSurvives == "ProgressKilled" \notin bad
NoFalseCodeChange == reason = "code" => codeChanged
FinalStays == [][(rs \in Final) => (rs' = rs)]_vars
\* A pause request keeps runs.state running until the call ends (design rule 4).
RunMovesLegal == [][CodeFirstStep(rs, rs')]_vars
=============================================================================
