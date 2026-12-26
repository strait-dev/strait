----------------------------- MODULE WorkerSlots -----------------------------
(***************************************************************************)
(* The slots of one worker in a process that dispatches to its workers     *)
(* itself (the all mode), over reconnects. The registry holds the only     *)
(* count. A call that came over an earlier stream can be ended by its      *)
(* dispatch, by the settlement of the registration and by its answer, and  *)
(* only one of them may give its slot back.                                *)
(*                                                                         *)
(* A connect replaces the entry of the stream before it. What was queued   *)
(* on that stream and not sent is lost with it. [gatewayslots] is the same *)
(* for a worker whose calls come from engines in other processes.          *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Calls,
    Slots,
    MaxConnects,    \* connects of the worker after its first
    ByStream,       \* a dispatch gives its slot back to the stream it took it from,
                    \* and to a newer one only for a call that is counted there
    LateAnswers,    \* an answer no dispatch waits for gives a carried slot back
    AsksIfSent,     \* a call that was never sent holds no slot of a newer stream
    SlowStop,       \* a call runs on for a while after the worker was told to stop it
    NamesStopped,   \* a registration names such a call. If not, it only counts its slot
    SettleFails,    \* the settlement of a registration may fail, and the stream goes on
    Surplus,        \* a worker that names more calls than it has slots taken gets no slot
                    \* back for the first of them to end
    Totals,         \* the totals a credits message may state, none for a worker that sends none
    MaxCredits,     \* credits messages of the worker
    KeepsTaken      \* a new total leaves the slots of the calls taken. If not, it frees them all

ASSUME {ByStream, LateAnswers, AsksIfSent, SlowStop, NamesStopped, SettleFails, Surplus, KeepsTaken} \subseteq BOOLEAN
ASSUME Totals \subseteq Nat

VARIABLES
    disp,       \* per call, where WorkerDispatch is, see DispStates
    row,        \* worker_tasks.status: "none", "open" or "closed", with an answer or without
    sent,       \* calls the send loop of some stream claimed (streamHandoff.claimed)
    on,         \* calls that hold a slot of the stream that is registered now
    entry,      \* the registered stream: total, avail, carried, reported, canceled
    live,       \* "none", or how far the registration of the stream is
    settling,   \* calls the worker named as running, until they are settled
    queue,      \* the stream's send channel
    up,         \* the worker still reads and writes the registered stream
    work,       \* per call, what the worker does with it, see WorkStates
    counted,    \* calls the worker counted at its last registration and was not told to stop since
    answers,    \* answers a receive loop has read and not stored
    late,       \* answers stored or dropped, whose slot is not given back yet
    connects,
    credited    \* credits messages so far

vars == <<disp, row, sent, on, entry, live, settling, queue, up, work,
          counted, answers, late, connects, credited>>

\* "closing": no answer is handed over any more. "closed": its row is closed too.
\* "told": the cancel is queued. "got": an answer lies in the result channel.
DispStates == {"none", "reserved", "waiting", "got", "closing", "closed", "told", "done"}
WorkStates == {"none", "running", "stopping", "finished", "gone"}

NoEntry == [total |-> 0, avail |-> 0, carried |-> 0, reported |-> {}, canceled |-> {}]

Init ==
    /\ disp = [c \in Calls |-> "none"] /\ row = [c \in Calls |-> "none"]
    /\ sent = {} /\ on = {}
    /\ entry = [NoEntry EXCEPT !.total = Slots, !.avail = Slots] /\ live = "live" /\ settling = {}
    /\ queue = <<>> /\ up = TRUE
    /\ work = [c \in Calls |-> "none"] /\ counted = {}
    /\ answers = {} /\ late = {} /\ connects = 0 /\ credited = 0

-------------------------------------------------------------------------------
(* The registry, one critical section each *)

Credit(e) == [e EXCEPT !.avail = IF @ < e.total THEN @ + 1 ELSE @]
Unnamed(e) == e.carried - Cardinality(e.reported)

\* endCarriedLocked
EndCarried(e, c) ==
    IF e.carried = 0 \/ (c \notin e.reported /\ Unnamed(e) <= 0) THEN e
    ELSE IF Surplus /\ c \in e.reported /\ Unnamed(e) < 0 THEN [e EXCEPT !.reported = @ \ {c}]
    ELSE Credit([e EXCEPT !.carried = @ - 1, !.reported = @ \ {c}])

\* answeredLocked. No call of another process is open here, so tasks is empty.
Answered(e, c) ==
    IF e.carried = 0 THEN e
    ELSE IF c \in e.canceled THEN [e EXCEPT !.canceled = @ \ {c}]
    ELSE EndCarried(e, c)

\* dropCarried, as it is now and as it was
DropCarried(e, c) ==
    LET n == IF ByStream THEN EndCarried(e, c)
             ELSE IF e.carried = 0 THEN e ELSE Credit([e EXCEPT !.carried = @ - 1])
    IN IF n.carried < e.carried /\ n.carried > 0 THEN [n EXCEPT !.canceled = @ \cup {c}] ELSE n

\* giveBack, and IncrementProjectSlots before it
GiveBack(c, answered) ==
    /\ on' = on \ {c} /\ sent' = sent \ {c}
    /\ entry' =
        IF live = "none" THEN entry
        ELSE IF ~ByStream THEN Credit(entry)
        ELSE IF c \notin on /\ c \notin sent /\ AsksIfSent THEN entry
        ELSE LET n == IF c \in on THEN Credit(entry)
                      ELSE IF c \in sent THEN Answered(entry, c) ELSE Credit(entry)
             IN IF c \in sent /\ ~answered /\ Unnamed(n) > 0
                THEN [n EXCEPT !.canceled = @ \cup {c}] ELSE n

-------------------------------------------------------------------------------
(* The dispatch of a call *)

\* reserveStream
Reserve(c) ==
    /\ disp[c] = "none" /\ live # "none" /\ entry.avail > 0
    /\ disp' = [disp EXCEPT ![c] = "reserved"]
    /\ entry' = [entry EXCEPT !.avail = @ - 1] /\ on' = on \cup {c}
    /\ UNCHANGED <<row, sent, live, settling, queue, up, work, counted, answers, late, connects>>

\* The row, then the send channel of the stream the slot was taken from.
Queue(c) ==
    /\ disp[c] = "reserved"
    /\ disp' = [disp EXCEPT ![c] = "waiting"] /\ row' = [row EXCEPT ![c] = "open"]
    /\ queue' = IF c \in on THEN Append(queue, <<"call", c>>) ELSE queue
    /\ UNCHANGED <<sent, on, entry, live, settling, up, work, counted, answers, late, connects>>

\* The row was not written, the assignment could not be built, or the stream drains.
NotSent(c) ==
    /\ disp[c] = "reserved"
    /\ disp' = [disp EXCEPT ![c] = "done"]
    /\ GiveBack(c, FALSE)
    /\ UNCHANGED <<row, live, settling, queue, up, work, counted, answers, late, connects>>

\* The stream is over and has not sent the call: requeueSupersededTask.
Superseded(c) ==
    /\ disp[c] = "waiting" /\ c \notin on /\ c \notin sent
    /\ disp' = [disp EXCEPT ![c] = "done"] /\ row' = [row EXCEPT ![c] = "closed"]
    /\ sent' = sent \ {c}
    /\ UNCHANGED <<on, entry, live, settling, queue, up, work, counted, answers, late, connects>>

\* No answer within the grace after the stream was replaced or lost, and the worker is not back with the
\* call: runsCall.
GraceEnds(c) ==
    /\ disp[c] = "waiting" /\ c \notin on /\ c \in sent
    /\ ~(live # "none" /\ c \in entry.reported)
    /\ disp' = [disp EXCEPT ![c] = "done"] /\ row' = [row EXCEPT ![c] = "closed"]
    /\ sent' = sent \ {c}
    /\ UNCHANGED <<on, entry, live, settling, queue, up, work, counted, answers, late, connects>>

TakeAnswer(c) ==
    /\ disp[c] = "got"
    /\ disp' = [disp EXCEPT ![c] = "done"]
    /\ GiveBack(c, TRUE)
    /\ UNCHANGED <<row, live, settling, queue, up, work, counted, answers, late, connects>>

\* The context of the dispatch ends: a cancel, a time limit, a shutdown. Four steps.
StopWaiting(c) ==
    /\ disp[c] = "waiting"
    /\ disp' = [disp EXCEPT ![c] = "closing"]
    /\ UNCHANGED <<row, sent, on, entry, live, settling, queue, up, work, counted, answers, late, connects>>

CloseTask(c) ==
    /\ disp[c] = "closing"
    /\ disp' = [disp EXCEPT ![c] = "closed"]
    /\ row' = [row EXCEPT ![c] = IF @ = "open" THEN "closed" ELSE @]
    /\ UNCHANGED <<sent, on, entry, live, settling, queue, up, work, counted, answers, late, connects>>

SendCancel(c) ==
    /\ disp[c] = "closed"
    /\ disp' = [disp EXCEPT ![c] = "told"]
    /\ queue' = IF live = "none" THEN queue ELSE Append(queue, <<"cancel", c>>)
    /\ UNCHANGED <<row, sent, on, entry, live, settling, up, work, counted, answers, late, connects>>

EndDispatch(c) ==
    /\ disp[c] = "told"
    /\ disp' = [disp EXCEPT ![c] = "done"]
    /\ GiveBack(c, FALSE)
    /\ UNCHANGED <<row, live, settling, queue, up, work, counted, answers, late, connects>>

-------------------------------------------------------------------------------
(* The stream and the worker *)

\* What the worker does when it is told to stop a call it runs.
ToldToStop(c) ==
    IF work[c] # "running" THEN {work[c]}
    ELSE IF SlowStop THEN {"stopping"} ELSE {"finished", "gone"}

\* The send loop. A message the worker does not read any more is lost, and the
\* server cannot tell.
Deliver ==
    /\ live = "live" /\ queue # <<>>
    /\ queue' = Tail(queue)
    /\ LET c == Head(queue)[2]
       IN IF Head(queue)[1] = "call"
          THEN /\ sent' = sent \cup {c}
               /\ work' = [work EXCEPT ![c] = IF up THEN "running" ELSE @]
               /\ UNCHANGED counted
          ELSE /\ UNCHANGED sent
               /\ IF up THEN /\ \E s \in ToldToStop(c) : work' = [work EXCEPT ![c] = s]
                             /\ counted' = counted \ {c}
                  ELSE UNCHANGED <<work, counted>>
    /\ UNCHANGED <<disp, row, on, entry, live, settling, up, answers, late, connects>>

\* A call ends with an answer. One that was stopped may end without.
Finish(c) ==
    /\ work[c] \in {"running", "stopping"}
    /\ \/ /\ work' = [work EXCEPT ![c] = "finished"]
          /\ answers' = IF up THEN answers \cup {c} ELSE answers
       \/ /\ work[c] = "stopping" /\ c \notin counted
          /\ work' = [work EXCEPT ![c] = "gone"] /\ UNCHANGED answers
    /\ UNCHANGED <<disp, row, sent, on, entry, live, settling, queue, up, counted, late, connects>>

\* SendAfterHandoff gives the answer to the dispatch that waits. Any other is
\* stored or dropped by settleUnawaitedResult.
StoreAnswer(c) ==
    /\ c \in answers /\ answers' = answers \ {c}
    /\ row' = [row EXCEPT ![c] = IF @ = "open" THEN "closed" ELSE @]
    /\ IF disp[c] = "waiting" /\ row[c] = "open"
       THEN disp' = [disp EXCEPT ![c] = "got"] /\ UNCHANGED late
       ELSE late' = late \cup {c} /\ UNCHANGED disp
    /\ UNCHANGED <<sent, on, entry, live, settling, queue, up, work, counted, connects>>

\* answered: by the name of the worker, so on the stream it has by now.
CreditLate(c) ==
    /\ c \in late /\ late' = late \ {c}
    /\ entry' = IF live = "none" \/ ~LateAnswers THEN entry ELSE Answered(entry, c)
    /\ UNCHANGED <<disp, row, sent, on, live, settling, queue, up, work, counted, answers, connects>>

\* The worker loses the stream and the server has not seen it yet.
Break ==
    /\ up /\ connects < MaxConnects
    /\ up' = FALSE
    /\ UNCHANGED <<disp, row, sent, on, entry, live, settling, queue, work, counted, answers, late, connects>>

\* cleanupRegistration: the open calls go back to the queue and their dispatches return.
StreamEnds ==
    /\ live = "live" /\ ~up
    /\ live' = "none" /\ entry' = NoEntry /\ on' = {} /\ queue' = <<>>
    /\ row' = [c \in Calls |-> IF row[c] = "open" THEN "closed" ELSE row[c]]
    /\ disp' = [c \in Calls |-> IF disp[c] = "waiting" THEN "done" ELSE disp[c]]
    /\ sent' = {c \in sent : disp[c] # "waiting"}
    /\ UNCHANGED <<settling, up, work, counted, answers, late, connects>>

\* releaseLostStream: an answer could not be stored, so the calls stay open.
StreamLost ==
    /\ live # "none"
    /\ live' = "none" /\ entry' = NoEntry /\ queue' = <<>> /\ up' = FALSE /\ settling' = {}
    /\ on' = {}
    /\ connects < MaxConnects
    /\ UNCHANGED <<disp, row, sent, work, counted, answers, late, connects>>

\* registerWorkerStream: the worker counts the calls it still has as taken, and
\* names them. Register replaces the entry of the stream before.
Connect ==
    /\ ~up /\ connects < MaxConnects
    /\ connects' = connects + 1 /\ up' = TRUE
    /\ LET has == {c \in Calls : work[c] \in {"running", "stopping"}}
           named == IF NamesStopped THEN has ELSE {c \in has : work[c] = "running"}
           taken == IF Cardinality(has) < Slots THEN Cardinality(has) ELSE Slots
       IN /\ counted' = has /\ settling' = named
          /\ entry' = [total |-> Slots, avail |-> Slots - taken, carried |-> taken, reported |-> named, canceled |-> {}]
    /\ live' = "registered" /\ on' = {} /\ queue' = <<>>
    /\ UNCHANGED <<disp, row, sent, work, answers, late>>

\* reconcileInFlightTasks: the answers the registration reports. They hold no slot.
Reconcile ==
    /\ live = "registered" /\ live' = "reconciled"
    /\ LET reports == {c \in Calls : work[c] = "finished" /\ row[c] = "open"}
       IN /\ row' = [c \in Calls |-> IF c \in reports THEN "closed" ELSE row[c]]
          /\ disp' = [c \in Calls |-> IF c \in reports /\ disp[c] = "waiting" THEN "got" ELSE disp[c]]
    /\ UNCHANGED <<sent, on, entry, settling, queue, up, work, counted, answers, late, connects>>

\* settleEarlierTasks: the named calls that are not open any more. When it fails the stream goes on, and
\* nobody stops them.
Settle ==
    /\ live = "reconciled" /\ live' = "settled"
    /\ settling' \in {{c \in settling : row[c] # "open"}} \cup (IF SettleFails THEN {{}} ELSE {})
    /\ UNCHANGED <<disp, row, sent, on, entry, queue, up, work, counted, answers, late, connects>>

\* stopClosedCalls: each slot comes back and the worker is told, before the send loop starts.
Drop(c) ==
    /\ live = "settled" /\ c \in settling
    /\ settling' = settling \ {c}
    /\ entry' = DropCarried(entry, c)
    /\ IF up THEN /\ \E s \in ToldToStop(c) : work' = [work EXCEPT ![c] = s]
                  /\ counted' = counted \ {c}
       ELSE UNCHANGED <<work, counted>>
    /\ UNCHANGED <<disp, row, sent, on, live, queue, up, answers, late, connects>>

StartLoops ==
    /\ live = "settled" /\ settling = {} /\ live' = "live"
    /\ UNCHANGED <<disp, row, sent, on, entry, settling, queue, up, work, counted, answers, late, connects>>

\* setCredits: the gateway reads how many calls the worker holds at once from now on.
SetCredits(total) ==
    /\ live = "live" /\ up /\ credited < MaxCredits /\ total # entry.total
    /\ credited' = credited + 1
    /\ entry' = [entry EXCEPT !.total = total, !.avail = IF KeepsTaken THEN @ + total - entry.total ELSE total]
    /\ UNCHANGED <<disp, row, sent, on, live, settling, queue, up, work, counted, answers, late, connects>>

-------------------------------------------------------------------------------
Others ==
    \/ \E c \in Calls :
        \/ Reserve(c) \/ Queue(c) \/ NotSent(c) \/ Superseded(c) \/ GraceEnds(c) \/ TakeAnswer(c)
        \/ StopWaiting(c) \/ CloseTask(c) \/ SendCancel(c) \/ EndDispatch(c)
        \/ Finish(c) \/ StoreAnswer(c) \/ CreditLate(c) \/ Drop(c)
    \/ Deliver \/ Break \/ StreamEnds \/ StreamLost \/ Connect \/ Reconcile \/ Settle \/ StartLoops

Next == (Others /\ UNCHANGED credited) \/ \E total \in Totals : SetCredits(total)

Spec == Init /\ [][Next]_vars

-------------------------------------------------------------------------------
TypeOK ==
    /\ disp \in [Calls -> DispStates] /\ work \in [Calls -> WorkStates]
    /\ row \in [Calls -> {"none", "open", "closed"}]
    /\ {sent, on, settling, counted, answers, late} \subseteq SUBSET Calls
    /\ entry.reported \subseteq Calls /\ entry.canceled \subseteq Calls
    /\ live \in {"none", "registered", "reconciled", "settled", "live"}

\* A worker that lowered its total below the calls it runs has less than no slot free.
SlotsInRange ==
    /\ entry.avail <= entry.total /\ entry.carried \in 0..Slots
    /\ Totals = {} => entry.avail >= 0

\* Each call takes one slot and gives it back once.
SlotsConserved == live # "none" => entry.avail + entry.carried + Cardinality(on) = entry.total

\* The calls that take a slot of the worker: those it runs, and those it counted
\* at its registration and still winds down. A call it was told to stop on this
\* stream takes none, as far as the server is concerned.
Load == {c \in Calls : work[c] = "running" \/ (work[c] = "stopping" /\ c \in counted)}

\* A worker gets no call while its slots are taken.
NoCallWhileFull ==
    [][(\E c \in Calls : work[c] = "none" /\ work'[c] = "running") => Cardinality(Load) < Slots]_vars

\* A worker that runs as many calls as its total, or more, and one that is paused, is given no other.
NoCallOverTotal ==
    [][\A c \in Calls : (disp[c] = "none" /\ disp'[c] = "reserved") =>
        Cardinality(on) + entry.carried < entry.total]_vars

\* Once every call has ended, every slot is free again.
Quiet ==
    /\ live = "live" /\ up /\ queue = <<>> /\ answers = {} /\ late = {}
    /\ \A c \in Calls : disp[c] \in {"none", "done"} /\ work[c] \notin {"running", "stopping"}

AllSlotsComeBack == Quiet => entry.avail = entry.total /\ entry.carried = 0

Symmetric == Permutations(Calls)
===============================================================================
