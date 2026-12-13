---------------------------- MODULE StoppedCalls ----------------------------
(***************************************************************************)
(* The end of a wait for a worker's answer, and what the worker is told.   *)
(* Whoever waits for a call stops when its run is canceled, when its time  *)
(* is up or when the process shuts down, and the answer may come at the    *)
(* same moment. The worker may lose its stream meanwhile and come back     *)
(* with calls that are closed and calls that are open.                     *)
(*                                                                         *)
(* InProcess: the process of the stream waits itself (WorkerDispatch).     *)
(* Otherwise an engine waits and a gateway has the stream (Sender.Send).   *)
(* What an answer does to the run is workerresult, and which gateway has   *)
(* the worker is gatewayroute.                                             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Calls,
    Breaks,         \* how often the worker loses its stream
    InProcess,
    LooksAgain,     \* whoever stops waiting takes an answer that is stored
    WaitsForStore,  \* the end of the wait in the process waits for an answer that is being stored
    NewestStream,   \* the cancel goes to the stream the worker has now, not to the one of the call
    StopsOnReconnect, \* a registration has the closed calls it names stopped
    KnowsItsOwn,    \* and counts the calls that this process waits for as open
    TellsStale,     \* the worker is told that an answer was dropped
    FinalizerFails, \* the finalizer of the process may fail or die with it
    ClosesOpenOnly  \* the end of the wait closes a row only while it is open

VARIABLES
    wait,       \* per call: "waits", "left" (takes no answer any more), "rowClosed", and then
                \* "answer" or "stopped"
    had,        \* calls whose answer was stored, or was being stored, when their wait ended
    row,        \* worker_tasks.status: "open", "received" or "closed"
    result,     \* calls whose row has an answer
    storing,    \* calls whose answer is being stored for the dispatch that waits (the lock of the run)
    channel,    \* calls whose answer lies in the result channel of the dispatch
    mine,       \* calls whose answer the finalizer of this process has to apply
    settled,    \* calls whose answer was applied or kept for good
    ended,      \* calls whose run has ended
    work,       \* per call, what the worker does: "runs", "answered" or "stops"
    told,       \* per call, the last message about it: "nothing", "cancel" or "stale"
    read,       \* answers the server has read and not handled
    up,         \* the worker reads and writes its newest stream
    stage,      \* of that stream at the server: "none", "registered" or "live"
    named,      \* the calls its registration names as running
    out,        \* cancels queued on it
    breaks

waiter == <<wait, had, storing, channel, mine, settled, ended>>
rows == <<row, result>>
client == <<work, told, read, up, stage, named, out, breaks>>
vars == <<waiter, rows, client>>

Init ==
    /\ wait = [c \in Calls |-> "waits"] /\ had = {} /\ storing = {} /\ channel = {}
    /\ mine = {} /\ settled = {} /\ ended = {}
    /\ row = [c \in Calls |-> "open"] /\ result = {}
    /\ work = [c \in Calls |-> "runs"] /\ told = [c \in Calls |-> "nothing"]
    /\ read = {} /\ up = TRUE /\ stage = "live" /\ named = {} /\ out = {} /\ breaks = 0

-------------------------------------------------------------------------------
(* The end of the wait *)

\* In the process: no answer is handed over from here on, and one that was is taken.
Leave(c) ==
    /\ InProcess /\ wait[c] = "waits" /\ (WaitsForStore => c \notin storing)
    /\ had' = IF c \in result \cup storing THEN had \cup {c} ELSE had
    /\ wait' = [wait EXCEPT ![c] = IF LooksAgain /\ c \in channel THEN "answer" ELSE "left"]
    /\ UNCHANGED <<storing, channel, mine, settled, ended, rows, client>>

CloseRow(c) ==
    /\ wait[c] = "left" /\ wait' = [wait EXCEPT ![c] = "rowClosed"]
    /\ row' = [row EXCEPT ![c] = IF ClosesOpenOnly /\ @ # "open" THEN @ ELSE "closed"]
    /\ UNCHANGED <<had, storing, channel, mine, settled, ended, result, client>>

\* A cancel for a stream that is gone is not queued.
QueueCancel(c) == out' = IF stage # "none" /\ (NewestStream \/ breaks = 0) THEN out \cup {c} ELSE out

SendCancel(c) ==
    /\ wait[c] = "rowClosed" /\ wait' = [wait EXCEPT ![c] = "stopped"]
    /\ QueueCancel(c)
    /\ UNCHANGED <<had, storing, channel, mine, settled, ended, rows, work, told, read, up, stage, named, breaks>>

\* An engine: one statement closes the row or finds its answer. The gateway passes the cancel on later.
Stop(c) ==
    /\ ~InProcess /\ wait[c] = "waits"
    /\ had' = IF c \in result THEN had \cup {c} ELSE had
    /\ wait' = [wait EXCEPT ![c] = IF c \in result /\ LooksAgain THEN "answer"
                                   ELSE IF row[c] = "open" THEN "rowClosed" ELSE "stopped"]
    /\ row' = [row EXCEPT ![c] = IF @ = "open" THEN "closed" ELSE @]
    /\ UNCHANGED <<storing, channel, mine, settled, ended, result, client>>

\* The answer is there while somebody waits for it.
See(c) ==
    /\ wait[c] = "waits" /\ (IF InProcess THEN c \in channel ELSE c \in result)
    /\ wait' = [wait EXCEPT ![c] = "answer"]
    /\ UNCHANGED <<had, storing, channel, mine, settled, ended, rows, client>>

\* The executor moves the run by the outcome of the call.
EndRun(c) ==
    /\ wait[c] \in {"answer", "stopped"} /\ c \notin ended
    /\ ended' = ended \cup {c}
    /\ settled' = IF wait[c] = "answer" THEN settled \cup {c} ELSE settled
    /\ UNCHANGED <<wait, had, storing, channel, mine, rows, client>>

-------------------------------------------------------------------------------
(* An answer *)

\* SendAfterHandoff takes the lock of the run while a dispatch waits for this call.
BeginStore(c) ==
    /\ InProcess /\ c \in read /\ wait[c] = "waits" /\ c \notin channel \cup storing /\ row[c] = "open"
    /\ storing' = storing \cup {c} /\ read' = read \ {c}
    /\ UNCHANGED <<wait, had, channel, mine, settled, ended, rows, work, told, up, stage, named, out, breaks>>

EndStore(c) ==
    /\ c \in storing /\ storing' = storing \ {c}
    /\ IF row[c] = "open"
       THEN /\ row' = [row EXCEPT ![c] = "received"] /\ result' = result \cup {c}
            /\ channel' = channel \cup {c} /\ UNCHANGED read
       ELSE read' = read \cup {c} /\ UNCHANGED <<rows, channel>>
    /\ UNCHANGED <<wait, had, mine, settled, ended, work, told, up, stage, named, out, breaks>>

\* Nobody waits in this process. The row takes the answer while it is open. After that the answer of a run
\* that has ended is kept, once, and any other is dropped.
Store(c) ==
    /\ c \in read /\ read' = read \ {c}
    /\ ~(InProcess /\ wait[c] = "waits" /\ c \notin channel /\ row[c] = "open")
    /\ IF row[c] = "open" \/ (row[c] = "closed" /\ c \notin result /\ c \in ended)
       THEN /\ row' = [row EXCEPT ![c] = "received"] /\ result' = result \cup {c}
            /\ mine' = IF InProcess THEN mine \cup {c} ELSE mine
            /\ UNCHANGED told
       ELSE /\ told' = [told EXCEPT ![c] = IF TellsStale /\ up THEN "stale" ELSE @]
            /\ UNCHANGED <<rows, mine>>
    /\ UNCHANGED <<wait, had, storing, channel, settled, ended, work, up, stage, named, out, breaks>>

Finalize(c) ==
    /\ c \in mine /\ mine' = mine \ {c}
    /\ settled' \in {settled \cup {c}} \cup (IF FinalizerFails THEN {settled} ELSE {})
    /\ UNCHANGED <<wait, had, storing, channel, ended, rows, client>>

\* The sweep takes what nobody applied. It finds an answer by the status of its row.
Sweep(c) ==
    /\ row[c] = "received" /\ c \notin settled \cup mine /\ wait[c] \in {"rowClosed", "stopped"}
    /\ settled' = settled \cup {c}
    /\ UNCHANGED <<wait, had, storing, channel, mine, ended, rows, client>>

-------------------------------------------------------------------------------
(* The worker and its stream *)

Finish(c) ==
    /\ work[c] = "runs" /\ (up => stage = "live")
    /\ work' = [work EXCEPT ![c] = "answered"]
    /\ read' = IF up THEN read \cup {c} ELSE read
    /\ UNCHANGED <<waiter, rows, told, up, stage, named, out, breaks>>

\* The send loop
Deliver(c) ==
    /\ c \in out /\ stage = "live" /\ out' = out \ {c}
    /\ IF up /\ work[c] = "runs"
       THEN told' = [told EXCEPT ![c] = "cancel"] /\ work' = [work EXCEPT ![c] = "stops"]
       ELSE UNCHANGED <<told, work>>
    /\ UNCHANGED <<waiter, rows, read, up, stage, named, breaks>>

Break ==
    /\ up /\ breaks < Breaks /\ up' = FALSE /\ breaks' = breaks + 1
    /\ UNCHANGED <<waiter, rows, work, told, read, stage, named, out>>

\* The server sees the end first: the calls are closed and go back to the queue. With an answer that
\* could not be stored they stay open.
StreamEnds(keeps) ==
    /\ ~up /\ stage = "live" /\ stage' = "none" /\ out' = {}
    /\ LET closes == {c \in Calls : row[c] = "open" /\ c \notin storing /\ ~keeps}
       IN /\ row' = [c \in Calls |-> IF c \in closes THEN "closed" ELSE row[c]]
          /\ wait' = [c \in Calls |-> IF c \in closes /\ wait[c] = "waits" THEN "stopped" ELSE wait[c]]
    /\ UNCHANGED <<had, storing, channel, mine, settled, ended, result, work, told, read, up, named, breaks>>

\* The registration names the calls that run, and reports the answers the worker has.
Connect ==
    /\ ~up /\ up' = TRUE /\ stage' = "registered" /\ out' = {}
    /\ named' = {c \in Calls : work[c] = "runs"}
    /\ read' = read \cup {c \in Calls : work[c] = "answered" /\ told[c] = "nothing"}
    /\ UNCHANGED <<waiter, rows, work, told, breaks>>

\* settleEarlierTasks and stopClosedCalls
Settle ==
    /\ up /\ stage = "registered" /\ stage' = "live" /\ named' = {}
    /\ LET open(c) == row[c] = "open" /\ (KnowsItsOwn \/ ~InProcess)
           stop == IF StopsOnReconnect THEN {c \in named : ~open(c)} ELSE {}
       IN /\ told' = [c \in Calls |-> IF c \in stop THEN "cancel" ELSE told[c]]
          /\ work' = [c \in Calls |-> IF c \in stop THEN "stops" ELSE work[c]]
    /\ UNCHANGED <<waiter, rows, read, up, out, breaks>>

-------------------------------------------------------------------------------
Steps(c) ==
    \/ CloseRow(c) \/ SendCancel(c) \/ See(c) \/ EndRun(c) \/ BeginStore(c) \/ EndStore(c)
    \/ Store(c) \/ Finalize(c) \/ Sweep(c) \/ Deliver(c)

Next ==
    \/ \E c \in Calls : Leave(c) \/ Stop(c) \/ Finish(c)
    \/ \E c \in Calls :
        \/ CloseRow(c) \/ SendCancel(c) \/ See(c) \/ EndRun(c) \/ BeginStore(c) \/ EndStore(c)
        \/ Store(c) \/ Finalize(c) \/ Sweep(c) \/ Deliver(c)
    \/ Break \/ Connect \/ Settle \/ \E keeps \in BOOLEAN : StreamEnds(keeps)

\* A call may run for ever, and its wait need not end. The worker comes back.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A c \in Calls : WF_vars(Steps(c))
    /\ WF_vars(Connect) /\ WF_vars(Settle)

-------------------------------------------------------------------------------
TypeOK ==
    /\ wait \in [Calls -> {"waits", "left", "rowClosed", "answer", "stopped"}]
    /\ row \in [Calls -> {"open", "received", "closed"}]
    /\ work \in [Calls -> {"runs", "answered", "stops"}]
    /\ told \in [Calls -> {"nothing", "cancel", "stale"}]
    /\ had \cup result \cup storing \cup channel \cup mine \cup settled \cup ended \cup read \cup named \cup out
        \subseteq Calls
    /\ stage \in {"none", "registered", "live"} /\ up \in BOOLEAN /\ breaks \in 0..Breaks

\* An answer that is stored when the wait ends is the outcome of the call.
StoredAnswerWins == \A c \in had : wait[c] = "answer"

\* The outcome is an answer only when there is one.
AnswerIsStored == \A c \in Calls : wait[c] = "answer" => c \in result

\* No message is about a call that is open, so an open call goes on.
OpenCallGoesOn == \A c \in Calls : told[c] # "nothing" => row[c] # "open"

\* A message changes nothing but the worker.
MessagesEndNothing == [][told' # told => row' = row /\ wait' = wait]_vars

\* A worker does not run a closed call for ever.
ClosedCallIsStopped == \A c \in Calls : (row[c] = "closed" /\ work[c] = "runs") ~> work[c] # "runs"

\* An answer is kept, or the worker hears that it was dropped.
EveryAnswerIsHeard == \A c \in Calls : work[c] = "answered" ~> (c \in result \/ told[c] = "stale")

\* A stored answer is applied, or kept beside its attempt.
StoredAnswerSettles == \A c \in Calls : c \in result ~> c \in settled
===============================================================================
