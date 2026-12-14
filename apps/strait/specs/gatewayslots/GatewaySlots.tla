---------------------------- MODULE GatewaySlots ----------------------------
(***************************************************************************)
(* The slots of one worker whose calls come from engines in other          *)
(* processes, over reconnects to the same gateway or to another one. The   *)
(* registry of the gateway decides what the worker gets. Engines choose by *)
(* the worker's row: its slots, less the open tasks and less               *)
(* slots_carried, the slots of calls that came over an earlier stream and  *)
(* that no open task accounts for.                                         *)
(*                                                                         *)
(* Who claims a task, and what becomes of its run, is gatewayroute. The    *)
(* same for a process that dispatches to its workers itself is             *)
(* workerslots.                                                            *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Calls,
    Gateways,
    Slots,
    MaxConnects,    \* connects of the worker after its first
    SlowStop,       \* a call runs on for a while after the worker was told to stop it
    HoldsClaiming,  \* no cancel is passed on between the take-over statement and its record in memory
    NamesCalls,     \* the gateway knows which calls hold the carried slots
    FlushesCarried  \* the liveness flush writes slots_carried

VARIABLES
    row,        \* worker_tasks, per call: "none", "open", "claimed" or "closed"
    to,         \* the gateway the row is addressed to
    asked,      \* calls with cancel_requested_at
    claiming,   \* per gateway, the call it has claimed and not handed over yet
    entry,      \* per gateway, the registered stream of the worker, see NoEntry
    stage,      \* per gateway, how far the registration of that stream is
    settling,   \* per gateway, the named calls that are not settled
    found,      \* per gateway, the open calls the take-over statement returned
    queue,      \* per gateway, the stream's send channel
    link,       \* the gateway of the worker's newest stream
    up,         \* the worker still reads and writes that stream
    work,       \* per call, what the worker does with it
    counted,    \* calls the worker counted at its last registration and was not told to stop since
    answers,    \* <<gateway, call>>: answers read and not stored
    late,       \* <<gateway, call>>: answers stored or dropped, whose slot is not given back yet
    worker,     \* the workers row: gateway, registration, carried
    flush,      \* per gateway, what a liveness flush under way has read
    connects

mem == <<entry, stage, settling, found, queue>>
tasks == <<row, to, asked>>
client == <<link, up, work, counted, connects>>
vars == <<tasks, claiming, mem, client, answers, late, worker, flush>>

None == "none"
NoEntry == [n |-> 0, avail |-> 0, carried |-> 0, tasks |-> {}, reported |-> {}, canceled |-> {}]
NoFlush == [n |-> 0, carried |-> 0]
First == CHOOSE g \in Gateways : TRUE

Init ==
    /\ row = [c \in Calls |-> "none"] /\ to = [c \in Calls |-> None] /\ asked = {}
    /\ claiming = [g \in Gateways |-> None]
    /\ link = First /\ up = TRUE /\ connects = 0
    /\ entry = [g \in Gateways |-> IF g = First THEN [NoEntry EXCEPT !.n = 1, !.avail = Slots] ELSE NoEntry]
    /\ stage = [g \in Gateways |-> IF g = First THEN "live" ELSE "none"]
    /\ settling = [g \in Gateways |-> {}] /\ found = [g \in Gateways |-> {}]
    /\ queue = [g \in Gateways |-> <<>>]
    /\ work = [c \in Calls |-> "none"] /\ counted = {}
    /\ answers = {} /\ late = {}
    /\ worker = [gateway |-> First, n |-> 1, carried |-> 0]
    /\ flush = [g \in Gateways |-> NoFlush]

-------------------------------------------------------------------------------
(* The registry, one critical section each *)

Here(g) == stage[g] # "none"
Credit(e) == [e EXCEPT !.avail = IF @ < Slots THEN @ + 1 ELSE @]
Unnamed(e) == e.carried - Cardinality(e.reported)

\* endCarriedLocked. Without NamesCalls reported is always empty.
EndCarried(e, c) ==
    IF e.carried = 0 \/ (c \notin e.reported /\ Unnamed(e) <= 0) THEN e
    ELSE IF c \in e.reported /\ Unnamed(e) < 0 THEN [e EXCEPT !.reported = @ \ {c}]
    ELSE Credit([e EXCEPT !.carried = @ - 1, !.reported = @ \ {c}])

\* answeredLocked
Answered(e, c) ==
    IF c \in e.tasks THEN Credit([e EXCEPT !.tasks = @ \ {c}])
    ELSE IF e.carried = 0 THEN e
    ELSE IF c \in e.canceled THEN [e EXCEPT !.canceled = @ \ {c}]
    ELSE EndCarried(e, c)

\* cancel, after the message is queued
Canceled(e, c) ==
    IF c \notin e.tasks THEN e
    ELSE LET n == Credit([e EXCEPT !.tasks = @ \ {c}])
         IN IF n.carried > 0 THEN [n EXCEPT !.canceled = @ \cup {c}] ELSE n

\* dropCarried
DropCarried(e, c) ==
    LET n == EndCarried(e, c)
    IN IF n.carried < e.carried /\ n.carried > 0 THEN [n EXCEPT !.canceled = @ \cup {c}] ELSE n

\* tookOver
TookOver(e, open) ==
    LET new == open \ e.tasks
        left == e.carried - Cardinality(new)
    IN [e EXCEPT !.tasks = @ \cup new, !.reported = @ \ new, !.carried = IF left > 0 THEN left ELSE 0]

-------------------------------------------------------------------------------
(* Engines *)

\* An engine may choose the worker by an old reading of its row, so a full
\* worker is offered calls too. FreeAsRead is what a fresh reading says.
Offer(c) ==
    /\ row[c] = "none" /\ worker.gateway # None
    /\ row' = [row EXCEPT ![c] = "open"] /\ to' = [to EXCEPT ![c] = worker.gateway]
    /\ UNCHANGED <<asked, claiming, mem, client, answers, late, worker, flush>>

\* WithdrawWorkerTask, and CloseLostWorkerTask for a worker without a stream.
TakeBack(c) ==
    /\ \/ row[c] = "open" /\ worker.gateway # to[c]
       \/ row[c] = "claimed" /\ worker.gateway = None
    /\ row' = [row EXCEPT ![c] = "closed"]
    /\ UNCHANGED <<to, asked, claiming, mem, client, answers, late, worker, flush>>

\* CancelWorkerTask
Cancel(c) ==
    /\ row[c] \in {"open", "claimed"}
    /\ row' = [row EXCEPT ![c] = "closed"]
    /\ asked' = IF row[c] = "claimed" THEN asked \cup {c} ELSE asked
    /\ to' = [to EXCEPT ![c] = IF worker.gateway # None THEN worker.gateway ELSE @]
    /\ UNCHANGED <<claiming, mem, client, answers, late, worker, flush>>

-------------------------------------------------------------------------------
(* The delivery loop of a gateway *)

\* claiming is locked from the claim to the hand-over. A take-over and the end of
\* a stream hold it too.
Claim(g, c) ==
    /\ claiming[g] = None /\ stage[g] # "taken"
    /\ row[c] = "open" /\ to[c] = g /\ worker.gateway = g
    /\ row' = [row EXCEPT ![c] = "claimed"] /\ claiming' = [claiming EXCEPT ![g] = c]
    /\ UNCHANGED <<to, asked, mem, client, answers, late, worker, flush>>

\* deliver of the registry, or DeclineGatewayTasks
HandOver(g) ==
    /\ claiming[g] # None /\ claiming' = [claiming EXCEPT ![g] = None]
    /\ LET c == claiming[g]
       IN IF Here(g) /\ entry[g].avail > 0
          THEN /\ entry' = [entry EXCEPT ![g].avail = @ - 1, ![g].tasks = @ \cup {c}]
               /\ queue' = [queue EXCEPT ![g] = Append(@, <<"call", c>>)]
               /\ UNCHANGED row
          ELSE row' = [row EXCEPT ![c] = "closed"] /\ UNCHANGED <<entry, queue>>
    /\ UNCHANGED <<to, asked, stage, settling, found, client, answers, late, worker, flush>>

\* passOnCancelPage. The same loop claims, so nothing is claimed and not handed over. It holds claiming
\* too, and so does a take-over until it is recorded.
PassCancel(g, c) ==
    /\ c \in asked /\ to[c] = g /\ claiming[g] = None
    /\ HoldsClaiming => stage[g] # "taken"
    /\ asked' = asked \ {c}
    /\ IF Here(g)
       THEN /\ entry' = [entry EXCEPT ![g] = Canceled(@, c)]
            /\ queue' = [queue EXCEPT ![g] = Append(@, <<"cancel", c>>)]
       ELSE UNCHANGED <<entry, queue>>
    /\ UNCHANGED <<row, to, claiming, stage, settling, found, client, answers, late, worker, flush>>

-------------------------------------------------------------------------------
(* The stream and the worker *)

Reads(g) == up /\ link = g

ToldToStop(c) ==
    IF work[c] # "running" THEN {work[c]}
    ELSE IF SlowStop THEN {"stopping"} ELSE {"finished", "gone"}

\* The send loop. What the worker does not read any more is lost.
Send(g) ==
    /\ stage[g] = "live" /\ queue[g] # <<>>
    /\ queue' = [queue EXCEPT ![g] = Tail(@)]
    /\ LET c == Head(queue[g])[2]
       IN IF ~Reads(g) THEN UNCHANGED <<work, counted>>
          ELSE IF Head(queue[g])[1] = "call"
          THEN work' = [work EXCEPT ![c] = "running"] /\ UNCHANGED counted
          ELSE /\ \E s \in ToldToStop(c) : work' = [work EXCEPT ![c] = s]
               /\ counted' = counted \ {c}
    /\ UNCHANGED <<tasks, claiming, entry, stage, settling, found, link, up, connects, answers, late, worker, flush>>

\* The gateway reads a new stream only once its registration is settled.
Finish(c) ==
    /\ work[c] \in {"running", "stopping"} /\ (up => stage[link] = "live")
    /\ \/ /\ work' = [work EXCEPT ![c] = "finished"]
          /\ answers' = IF up THEN answers \cup {<<link, c>>} ELSE answers
       \/ /\ work[c] = "stopping" /\ c \notin counted
          /\ work' = [work EXCEPT ![c] = "gone"] /\ UNCHANGED answers
    /\ UNCHANGED <<tasks, claiming, mem, link, up, counted, connects, late, worker, flush>>

\* storeGatewayResult: RecordWorkerAnswer
StoreAnswer(g, c) ==
    /\ <<g, c>> \in answers /\ answers' = answers \ {<<g, c>>}
    /\ late' = late \cup {<<g, c>>}
    /\ row' = [row EXCEPT ![c] = IF @ = "claimed" THEN "closed" ELSE @]
    /\ UNCHANGED <<to, asked, claiming, mem, client, worker, flush>>

\* answered: by the name of the worker, so on the stream it has here by now.
CreditAnswer(g, c) ==
    /\ <<g, c>> \in late /\ late' = late \ {<<g, c>>}
    /\ entry' = IF Here(g) THEN [entry EXCEPT ![g] = Answered(@, c)] ELSE entry
    /\ UNCHANGED <<tasks, claiming, stage, settling, found, queue, client, answers, worker, flush>>

Break ==
    /\ up /\ connects < MaxConnects /\ up' = FALSE
    /\ UNCHANGED <<tasks, claiming, mem, link, work, counted, connects, answers, late, worker, flush>>

Unsent(g) == {c \in Calls : \E i \in 1..Len(queue[g]) : queue[g][i] = <<"call", c>>} \cap entry[g].tasks
Decline(cs) == [c \in Calls |-> IF c \in cs THEN "closed" ELSE row[c]]

\* The gateway sees the end of the stream. What was not sent is declined, and
\* EndWorkerStream closes the rest, or keeps it for a worker that still has an
\* answer to report (releaseLostStream).
Ends(g, keeps) ==
    /\ stage[g] = "live" /\ ~Reads(g) /\ claiming[g] = None
    /\ ~\E c \in Calls : <<g, c>> \in answers \cup late
    /\ LET mine == worker.gateway = g /\ worker.n = entry[g].n
       IN /\ worker' = IF mine THEN [worker EXCEPT !.gateway = None, !.n = 0] ELSE worker
          /\ row' = [c \in Calls |-> IF mine /\ ~keeps /\ row[c] = "claimed" THEN "closed" ELSE Decline(Unsent(g))[c]]
    /\ entry' = [entry EXCEPT ![g] = NoEntry] /\ stage' = [stage EXCEPT ![g] = "none"]
    /\ queue' = [queue EXCEPT ![g] = <<>>] /\ flush' = [flush EXCEPT ![g] = NoFlush]
    /\ UNCHANGED <<to, asked, claiming, settling, found, client, answers, late>>

\* Register: the new entry replaces the one the worker had here.
Connect(g) ==
    /\ ~up /\ connects < MaxConnects
    /\ connects' = connects + 1 /\ up' = TRUE /\ link' = g
    /\ row' = Decline(Unsent(g))
    /\ LET has == {c \in Calls : work[c] \in {"running", "stopping"}}
           taken == IF Cardinality(has) < Slots THEN Cardinality(has) ELSE Slots
       IN /\ counted' = has /\ settling' = [settling EXCEPT ![g] = has]
          /\ entry' = [entry EXCEPT ![g] =
                [NoEntry EXCEPT !.n = connects + 2, !.avail = Slots - taken, !.carried = taken,
                                !.reported = IF NamesCalls THEN has ELSE {}]]
    /\ stage' = [stage EXCEPT ![g] = "registered"] /\ queue' = [queue EXCEPT ![g] = <<>>]
    /\ UNCHANGED <<to, asked, claiming, found, work, answers, late, worker, flush>>

\* RegisterWorker
WriteRow(g) ==
    /\ stage[g] = "registered" /\ stage' = [stage EXCEPT ![g] = "written"]
    /\ worker' = [gateway |-> g, n |-> entry[g].n, carried |-> entry[g].carried]
    /\ UNCHANGED <<tasks, claiming, entry, settling, found, queue, client, answers, late, flush>>

\* reconcileInFlightTasks, then the statement of TakeOverWorkerTasks. The answers
\* a registration reports hold no slot.
TakeOver(g) ==
    /\ stage[g] = "written" /\ stage' = [stage EXCEPT ![g] = "taken"] /\ claiming[g] = None
    /\ LET finished == {c \in Calls : work[c] = "finished" /\ row[c] = "claimed"}
           keep == settling[g] \cup entry[g].tasks
           lost == {c \in Calls \ keep : row[c] = "claimed" \/ (row[c] = "open" /\ to[c] # g)}
           open == {c \in keep \ finished : row[c] = "claimed"}
           known == Cardinality(open \ entry[g].tasks)
       IN /\ row' = Decline(finished \cup lost)
          /\ found' = [found EXCEPT ![g] = open]
          /\ settling' = [settling EXCEPT ![g] = @ \ open]
          /\ worker' = IF worker.gateway = g
                       THEN [worker EXCEPT !.carried = IF @ > known THEN @ - known ELSE 0] ELSE worker
    /\ UNCHANGED <<to, asked, claiming, entry, queue, client, answers, late, flush>>

Record(g) ==
    /\ stage[g] = "taken" /\ stage' = [stage EXCEPT ![g] = "settled"]
    /\ entry' = [entry EXCEPT ![g] = TookOver(@, found[g])] /\ found' = [found EXCEPT ![g] = {}]
    /\ UNCHANGED <<tasks, claiming, settling, queue, client, answers, late, worker, flush>>

\* stopClosedCalls
Drop(g, c) ==
    /\ stage[g] = "settled" /\ c \in settling[g]
    /\ settling' = [settling EXCEPT ![g] = @ \ {c}]
    /\ entry' = [entry EXCEPT ![g] = DropCarried(@, c)]
    /\ IF Reads(g) THEN /\ \E s \in ToldToStop(c) : work' = [work EXCEPT ![c] = s]
                        /\ counted' = counted \ {c}
       ELSE UNCHANGED <<work, counted>>
    /\ UNCHANGED <<tasks, claiming, stage, found, queue, link, up, connects, answers, late, worker, flush>>

StartLoops(g) ==
    /\ stage[g] = "settled" /\ settling[g] = {} /\ stage' = [stage EXCEPT ![g] = "live"]
    /\ UNCHANGED <<tasks, claiming, entry, settling, found, queue, client, answers, late, worker, flush>>

-------------------------------------------------------------------------------
(* The liveness flush reads the registry and writes the rows later. A worker *)
(* that has registered again meanwhile is left alone.                        *)

FlushRead(g) ==
    /\ Here(g) /\ flush[g] = NoFlush /\ stage[g] # "registered"
    /\ flush' = [flush EXCEPT ![g] = [n |-> entry[g].n, carried |-> entry[g].carried]]
    /\ UNCHANGED <<tasks, claiming, mem, client, answers, late, worker>>

FlushWrite(g) ==
    /\ flush[g] # NoFlush /\ flush' = [flush EXCEPT ![g] = NoFlush]
    /\ worker' = IF worker.gateway = g /\ worker.n = flush[g].n /\ FlushesCarried
                 THEN [worker EXCEPT !.carried = flush[g].carried] ELSE worker
    /\ UNCHANGED <<tasks, claiming, mem, client, answers, late>>

-------------------------------------------------------------------------------
Next ==
    \/ \E c \in Calls : Offer(c) \/ TakeBack(c) \/ Cancel(c) \/ Finish(c)
    \/ \E g \in Gateways :
        \/ HandOver(g) \/ Send(g) \/ \E keeps \in BOOLEAN : Ends(g, keeps)
        \/ Connect(g) \/ WriteRow(g) \/ TakeOver(g) \/ Record(g) \/ StartLoops(g)
        \/ FlushRead(g) \/ FlushWrite(g)
        \/ \E c \in Calls : Claim(g, c) \/ PassCancel(g, c) \/ StoreAnswer(g, c) \/ CreditAnswer(g, c) \/ Drop(g, c)
    \/ Break

Spec == Init /\ [][Next]_vars

\* The flush runs again and again.
LiveSpec == Spec /\ \A g \in Gateways : WF_vars(FlushRead(g)) /\ WF_vars(FlushWrite(g))

-------------------------------------------------------------------------------
TypeOK ==
    /\ row \in [Calls -> {"none", "open", "claimed", "closed"}]
    /\ to \in [Calls -> Gateways \cup {None}] /\ claiming \in [Gateways -> Calls \cup {None}]
    /\ stage \in [Gateways -> {"none", "registered", "written", "taken", "settled", "live"}]
    /\ link \in Gateways /\ up \in BOOLEAN /\ worker.gateway \in Gateways \cup {None}
    /\ asked \subseteq Calls /\ counted \subseteq Calls
    /\ work \in [Calls -> {"none", "running", "stopping", "finished", "gone"}]
    /\ answers \subseteq Gateways \X Calls /\ late \subseteq Gateways \X Calls

SlotsInRange ==
    /\ worker.carried \in 0..Slots
    /\ \A g \in Gateways : entry[g].avail \in 0..Slots /\ entry[g].carried \in 0..Slots

\* Each call takes one slot and gives it back once.
SlotsConserved ==
    \A g \in Gateways : Here(g) =>
        entry[g].avail + entry[g].carried + Cardinality(entry[g].tasks) = Slots

\* The calls that take a slot of the worker: those it runs, and those it counted
\* at its registration and was not told to stop on this stream.
Load == {c \in Calls : work[c] = "running" \/ (work[c] = "stopping" /\ c \in counted)}

\* A worker gets no call while its slots are taken.
NoCallWhileFull ==
    [][(\E c \in Calls : work[c] = "none" /\ work'[c] = "running") => Cardinality(Load) < Slots]_vars

Quiet ==
    /\ up /\ stage[link] = "live" /\ queue[link] = <<>> /\ claiming[link] = None
    /\ asked = {} /\ answers = {} /\ late = {}
    /\ \A c \in Calls : row[c] \in {"none", "closed"} /\ work[c] \notin {"running", "stopping"}

\* Once every call has ended, every slot is free again.
AllSlotsComeBack ==
    Quiet => entry[link].avail = Slots /\ entry[link].carried = 0 /\ entry[link].tasks = {}

\* What an engine reads of the free slots, and what the gateway would give.
FreeAsRead == Slots - Cardinality({c \in Calls : row[c] \in {"open", "claimed"}}) - worker.carried

\* Engines learn it too, whatever a flush that crossed a take-over had written.
EnginesSeeThemAll == Quiet ~> (FreeAsRead = Slots \/ ~Quiet)

Symmetric == Permutations(Calls)
===============================================================================
