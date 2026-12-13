----------------------------- MODULE GatewayDrain -----------------------------
(***************************************************************************)
(* A gateway that is told to stop while an engine sends runs to its worker *)
(* and the worker answers. The gateway stops sending, gives back what it   *)
(* has not sent, lets the running tasks finish for a while, closes the     *)
(* stream and exits. The worker connects to another gateway.               *)
(*                                                                         *)
(* A worker that shuts down asks for the same on its own stream. The       *)
(* gateway confirms that no new task follows, and the worker leaves once   *)
(* it has the confirmation and has answered what it got.                   *)
(*                                                                         *)
(* gatewayroute is the model of the delivery itself: lost notifications,   *)
(* the two steps of a claim, a worker that loses its stream, and an engine *)
(* that dies. The names here mean what they mean there.                    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, RunFSM

CONSTANTS
    Gateways,
    MaxDrains,
    MaxKills,       \* gateways killed, such as one whose stop took too long
    MaxAttempts,
    MaxRoutes,      \* tasks one attempt may write: the first and the re-routes
    MayCancel,
    MayLeave,       \* the worker may shut down, once
    Guards          \* the protections of the drain that are switched on

ASSUME Guards \subseteq {"gate", "decline", "markFirst", "settle", "refuse", "atOnce",
                    "storeFirst", "cancel", "leaveGate", "confirmLast", "claimFirst"}
ASSUME MayLeave \in BOOLEAN
\* One gateway is always left, or a run could wait for a worker for ever.
ASSUME MaxDrains + MaxKills < Cardinality(Gateways)

NoGateway == "none"
Unread == "unread"

VARIABLES
    run,        \* runs.state
    attempt,    \* runs.attempt
    cur,        \* the task the engine waits for, 0 for none
    routes,     \* tasks written in this attempt
    seen,       \* the gateway the engine thinks it can send to, as of its last read
    tasks,      \* the worker_tasks rows of the run, in the order written
    up,         \* the gateway process runs
    drain,      \* how far the drain of each gateway is, see Phases
    held,       \* tasks a gateway claimed and has neither sent nor declined
    inbox,      \* answers a gateway has read from the stream and not stored
    believes,   \* the gateway has the worker's stream in its registry
    writing,    \* a write of the worker's row is under way that says "active"
    stream,     \* the gateway that holds the worker's stream
    noticed,    \* the worker was told on this stream that its gateway stops
    leave,      \* how far the worker's own shutdown is, see LeavePhases
    row,        \* workers.gateway_id
    status,     \* workers.status
    lease,      \* workers.stream_lease_expires_at: TRUE while it lasts
    sends,      \* history: how often the worker got each task
    working,    \* tasks the worker has and has not answered
    wasted,     \* history: an attempt ended and its task was never sent
    dropped,    \* history: a draining gateway had an answer that its row refused
    kills

vars == <<run, attempt, cur, routes, seen, tasks, up, drain, held, inbox, believes, writing,
          stream, noticed, leave, row, status, lease, sends, working, wasted, dropped, kills>>

runVars == <<run, attempt, cur, routes, seen>>
gatewayVars == <<up, drain, held, inbox, believes, writing>>
rowVars == <<row, status, lease>>
workerVars == <<stream, noticed, leave, sends, working>>
history == <<wasted, dropped>>

\* "flag": the process takes no new task. "marked": the rows of its workers say
\* so. "told": the workers know. The process then ends, which is up = FALSE.
Phases == {"no", "flag", "marked", "told"}

\* "asked": the worker sent its request. "stopped": the gateway hands this stream
\* no new task. "confirmed": the worker knows. "early" is a confirmation that came
\* before the stop. "over": the stream that was asked about has ended.
LeavePhases == {"no", "asked", "stopped", "early", "confirmed", "over"}

\* As in gatewayroute: "open" is assigned or accepted, the rest is how the row
\* was closed.
TaskStates == {"open", "result", "applied", "declined", "withdrawn", "lost", "stopped"}

Ids == 1..Len(tasks)
Open(t) == tasks[t].st = "open"
Draining(g) == drain[g] # "no"
Drains == Cardinality({g \in Gateways : Draining(g)})
Leaving == leave \in {"stopped", "confirmed"}
Confirmed == leave \in {"early", "confirmed"}
LeaveEnds == leave' = IF leave = "no" THEN "no" ELSE "over"
Close(t, how) == [tasks EXCEPT ![t].st = how]

Init ==
    /\ run = "queued" /\ attempt = 1 /\ cur = 0 /\ routes = 0 /\ seen = Unread
    /\ tasks = <<>>
    \* The gateways are alike, so one of them stands for all at the start.
    /\ LET g == CHOOSE h \in Gateways : TRUE IN
        /\ stream = g /\ row = g
        /\ believes = [h \in Gateways |-> h = g]
    /\ up = [g \in Gateways |-> TRUE]
    /\ drain = [g \in Gateways |-> "no"]
    /\ held = [g \in Gateways |-> {}]
    /\ inbox = [g \in Gateways |-> {}]
    /\ writing = [g \in Gateways |-> FALSE]
    /\ noticed = FALSE /\ leave = "no"
    /\ status = "active" /\ lease = TRUE
    /\ sends = [t \in 1..(MaxAttempts * MaxRoutes) |-> 0]
    /\ working = {}
    /\ wasted = FALSE /\ dropped = FALSE /\ kills = 0

-------------------------------------------------------------------------------
(* The engine *)

\* What a read of the live workers finds.
Routable == lease /\ status = "active"

ClaimRun ==
    /\ run = "queued" /\ Routable
    /\ run' = "running" /\ cur' = 0
    /\ UNCHANGED <<attempt, routes, seen, tasks, gatewayVars, rowVars, workerVars, history, kills>>

ReadWorkers ==
    /\ run = "running" /\ cur = 0 /\ seen = Unread
    /\ seen' = IF Routable THEN row ELSE NoGateway
    /\ UNCHANGED <<run, attempt, cur, routes, tasks, gatewayVars, rowVars, workerVars, history, kills>>

\* The engine routes many runs by one read, so the read may be older than the
\* drain. How old is left open here. A choice is made right after its read.
ReadExpires ==
    /\ seen # Unread /\ ~(run = "running" /\ cur = 0)
    /\ seen' = Unread
    /\ UNCHANGED <<run, attempt, cur, routes, tasks, gatewayVars, rowVars, workerVars, history, kills>>

Route ==
    /\ run = "running" /\ cur = 0 /\ seen \in Gateways /\ routes < MaxRoutes
    /\ tasks' = Append(tasks, [attempt |-> attempt, gw |-> seen, st |-> "open",
                               delivered |-> FALSE, cancel |-> FALSE])
    /\ cur' = Len(tasks) + 1
    /\ routes' = routes + 1
    /\ UNCHANGED <<run, attempt, seen, gatewayVars, rowVars, workerVars, history, kills>>

\* No worker takes the call: the run goes back to the queue and no attempt is
\* spent. The count of routes stays, which bounds the model.
NoWorker ==
    /\ run = "running" /\ cur = 0 /\ seen = NoGateway
    /\ run' = "queued" /\ seen' = Unread
    /\ UNCHANGED <<attempt, cur, routes, tasks, gatewayVars, rowVars, workerVars, history, kills>>

EndAttempt ==
    /\ cur' = 0 /\ routes' = 0
    /\ IF attempt < MaxAttempts
       THEN run' = "queued" /\ attempt' = attempt + 1
       ELSE run' = "failed" /\ attempt' = attempt

\* Nobody took the task from any route of the attempt. The code gives the run back
\* to the queue and keeps the attempt. The model counts it as wasted, so that a
\* drain which uses up the offers of a run is still found.
Unreachable ==
    /\ run = "running" /\ cur = 0 /\ seen \in Gateways /\ routes = MaxRoutes
    /\ EndAttempt
    /\ wasted' = TRUE
    /\ UNCHANGED <<seen, tasks, gatewayVars, rowVars, workerVars, dropped, kills>>

Waiting == run = "running" /\ cur # 0

Apply ==
    /\ Waiting /\ tasks[cur].st = "result"
    /\ run' = "completed" /\ cur' = 0
    /\ tasks' = Close(cur, "applied")
    /\ UNCHANGED <<attempt, routes, seen, gatewayVars, rowVars, workerVars, history, kills>>

\* Nothing was sent, so the attempt goes on with another route, and the engine
\* reads the live workers again first.
Reroute ==
    /\ Waiting /\ tasks[cur].st = "declined"
    /\ cur' = 0 /\ seen' = Unread
    /\ UNCHANGED <<run, attempt, routes, tasks, gatewayVars, rowVars, workerVars, history, kills>>

\* The worker may have run the task, so the attempt is spent. The retry carries
\* the idempotency key of the run.
EndLost ==
    /\ Waiting /\ tasks[cur].st = "lost"
    /\ EndAttempt
    /\ wasted' = (wasted \/ sends[cur] = 0)
    /\ UNCHANGED <<seen, tasks, gatewayVars, rowVars, workerVars, dropped, kills>>

\* Take back a task no gateway claimed, of a worker that left.
Withdraw ==
    /\ Waiting /\ Open(cur) /\ ~tasks[cur].delivered
    /\ ~lease \/ row # tasks[cur].gw
    /\ tasks' = Close(cur, "withdrawn")
    /\ cur' = 0 /\ seen' = Unread
    /\ UNCHANGED <<run, attempt, routes, gatewayVars, rowVars, workerVars, history, kills>>

\* A claimed task whose worker's lease ended will not be answered.
GiveUp ==
    /\ Waiting /\ Open(cur) /\ tasks[cur].delivered /\ ~lease
    /\ tasks' = Close(cur, "lost")
    /\ UNCHANGED <<runVars, gatewayVars, rowVars, workerVars, history, kills>>

\* A claimed task needs the gateway to tell the worker.
Cancel ==
    /\ MayCancel /\ Waiting
    /\ run' = "canceled" /\ cur' = 0
    /\ tasks' = IF ~Open(cur) THEN tasks
                ELSE [tasks EXCEPT ![cur].st = "stopped",
                                   ![cur].cancel = tasks[cur].delivered,
                                   ![cur].gw = row]
    /\ UNCHANGED <<attempt, routes, seen, gatewayVars, rowVars, workerVars, history, kills>>

-------------------------------------------------------------------------------
(* The delivery loop of a gateway *)

\* Claims the rows addressed to this gateway whose worker's row still names it. A
\* claim that began before the drain may commit after the flag is set, and no
\* later than that with "atOnce".
Claim(g) ==
    \* The end of a stream takes the gateway out of the worker's row, which is
    \* lease = FALSE here.
    /\ up[g] /\ row = g /\ lease
    /\ "atOnce" \in Guards => drain[g] \in {"no", "flag"}
    /\ LET mine == {t \in Ids : tasks[t].gw = g /\ Open(t) /\ ~tasks[t].delivered} IN
        /\ mine # {}
        /\ held' = [held EXCEPT ![g] = @ \cup mine]
        /\ tasks' = [t \in Ids |-> IF t \in mine THEN [tasks[t] EXCEPT !.delivered = TRUE] ELSE tasks[t]]
    /\ UNCHANGED <<runVars, up, drain, inbox, believes, writing, rowVars, workerVars, history, kills>>

\* Writes a claimed task to the worker's stream. The flag and this step exclude
\* each other.
Send(g, t) ==
    /\ up[g] /\ t \in held[g] /\ believes[g] /\ stream = g
    /\ "gate" \in Guards => ~Draining(g)
    /\ "leaveGate" \in Guards => ~Leaving
    /\ held' = [held EXCEPT ![g] = @ \ {t}]
    /\ sends' = [sends EXCEPT ![t] = @ + 1]
    /\ working' = working \cup {t}
    /\ UNCHANGED <<runVars, tasks, up, drain, inbox, believes, writing, rowVars, stream, noticed, leave, history, kills>>

MayDecline(g) ==
    /\ up[g] /\ Draining(g) /\ "decline" \in Guards
    /\ "markFirst" \in Guards => drain[g] # "flag"

\* Gives back a task that was claimed and is still queued for the stream, or that
\* was claimed for a worker that shuts down or has left.
DeclineHeld(g, t) ==
    /\ MayDecline(g) \/ (up[g] /\ ~Draining(g) /\ (stream # g \/ Leaving))
    /\ t \in held[g]
    /\ held' = [held EXCEPT ![g] = @ \ {t}]
    /\ tasks' = IF Open(t) THEN Close(t, "declined") ELSE tasks
    /\ UNCHANGED <<runVars, up, drain, inbox, believes, writing, rowVars, workerVars, history, kills>>

\* Gives back the rows addressed to this gateway that nobody claimed, in one
\* statement, for as long as the process lives.
DeclineRows(g) ==
    /\ MayDecline(g) /\ "atOnce" \in Guards
    /\ \E t \in Ids : tasks[t].gw = g /\ Open(t) /\ ~tasks[t].delivered
    /\ tasks' = [t \in Ids |->
         IF tasks[t].gw = g /\ Open(t) /\ ~tasks[t].delivered
         THEN [tasks[t] EXCEPT !.st = "declined"] ELSE tasks[t]]
    /\ UNCHANGED <<runVars, gatewayVars, rowVars, workerVars, history, kills>>

\* The loop goes on telling workers what to stop while the gateway drains.
TellCancel(g, t) ==
    /\ up[g] /\ tasks[t].cancel /\ tasks[t].gw = g
    /\ tasks' = [tasks EXCEPT ![t].cancel = FALSE]
    /\ held' = [held EXCEPT ![g] = @ \ {t}]
    /\ working' = IF stream = g /\ ("cancel" \in Guards \/ ~Draining(g)) THEN working \ {t} ELSE working
    /\ UNCHANGED <<runVars, up, drain, inbox, believes, writing, rowVars, stream, noticed, leave, sends, history, kills>>

\* Stores an answer the gateway has read from the stream.
Store(g, t) ==
    /\ up[g] /\ t \in inbox[g]
    /\ inbox' = [inbox EXCEPT ![g] = @ \ {t}]
    /\ tasks' = IF Open(t) THEN Close(t, "result") ELSE tasks
    /\ dropped' = (dropped \/ (Draining(g) /\ tasks[t].st \notin {"open", "stopped"}))
    /\ UNCHANGED <<runVars, up, drain, held, believes, writing, rowVars, workerVars, wasted, kills>>

-------------------------------------------------------------------------------
(* The rows of connected workers *)

\* A liveness flush or a registration took the worker's status from the registry
\* and has not written it yet.
StartWrite(g) ==
    /\ up[g] /\ believes[g] /\ row = g /\ ~writing[g] /\ ~Draining(g) /\ Drains < MaxDrains
    /\ writing' = [writing EXCEPT ![g] = TRUE]
    /\ UNCHANGED <<runVars, tasks, up, drain, held, inbox, believes, rowVars, workerVars, history, kills>>

\* The registry says "draining" of the stream of a worker that shuts down, for as
\* long as it has that stream.
EndWrite(g) ==
    /\ up[g] /\ writing[g]
    /\ writing' = [writing EXCEPT ![g] = FALSE]
    /\ status' = IF row = g /\ believes[g] /\ ~Leaving /\ (leave = "over" => stream = g) THEN "active" ELSE status
    /\ UNCHANGED <<runVars, tasks, up, drain, held, inbox, believes, row, lease, workerVars, history, kills>>

LeaseEnds ==
    /\ lease /\ ~up[row]
    /\ lease' = FALSE
    /\ UNCHANGED <<runVars, tasks, gatewayVars, row, status, workerVars, history, kills>>

-------------------------------------------------------------------------------
(* The drain, in order *)

StartDrain(g) ==
    /\ up[g] /\ ~Draining(g) /\ Drains < MaxDrains
    /\ drain' = [drain EXCEPT ![g] = "flag"]
    /\ UNCHANGED <<runVars, tasks, up, held, inbox, believes, writing, rowVars, workerVars, history, kills>>

\* One statement over the rows that name this gateway, after every write that
\* began before the flag.
Mark(g) ==
    /\ up[g] /\ drain[g] = "flag"
    /\ "settle" \in Guards => ~writing[g]
    /\ drain' = [drain EXCEPT ![g] = "marked"]
    /\ status' = IF row = g THEN "draining" ELSE status
    /\ UNCHANGED <<runVars, tasks, up, held, inbox, believes, writing, row, lease, workerVars, history, kills>>

Tell(g) ==
    /\ up[g] /\ drain[g] = "marked"
    /\ drain' = [drain EXCEPT ![g] = "told"]
    /\ noticed' = (noticed \/ stream = g)
    /\ UNCHANGED <<runVars, tasks, up, held, inbox, believes, writing, rowVars, stream, leave, sends, working, history, kills>>

\* A stream ends only with nothing queued for it and no answer half stored.
MayEnd(g) ==
    /\ up[g] /\ drain[g] = "told" /\ stream = g
    /\ "decline" \in Guards => held[g] = {}
    /\ "storeFirst" \in Guards => inbox[g] = {}

EndStream ==
    /\ stream' = NoGateway /\ noticed' = FALSE /\ LeaveEnds
    /\ UNCHANGED <<runVars, tasks, gatewayVars, rowVars, sends, working, history, kills>>

\* The worker has finished its tasks, so it need not wait for the end of the grace.
EndIdle(g) == MayEnd(g) /\ noticed /\ working = {} /\ EndStream

\* The grace is over. The worker may still run tasks. A database that does not
\* answer for as long as the grace is a kill here.
GraceEnds(g) == MayEnd(g) /\ EndStream

\* The handler of a stream that ended. It still owns the worker unless the
\* worker's row names another gateway, and then it closes what it sent. A claim
\* that is under way has queued or declined what it took before that.
Notice(g) ==
    /\ up[g] /\ believes[g] /\ stream # g
    /\ "claimFirst" \in Guards => held[g] = {}
    /\ believes' = [believes EXCEPT ![g] = FALSE]
    /\ IF row = g
       THEN /\ lease' = FALSE
            /\ tasks' = [t \in Ids |->
                 IF Open(t) /\ tasks[t].delivered THEN [tasks[t] EXCEPT !.st = "lost"] ELSE tasks[t]]
       ELSE UNCHANGED <<lease, tasks>>
    /\ UNCHANGED <<runVars, up, drain, held, inbox, writing, row, status, workerVars, history, kills>>

\* The process ends once every handler has returned.
Exit(g) ==
    /\ up[g] /\ drain[g] = "told" /\ ~believes[g] /\ stream # g /\ inbox[g] = {} /\ ~writing[g]
    /\ up' = [up EXCEPT ![g] = FALSE]
    /\ UNCHANGED <<runVars, tasks, drain, held, inbox, believes, writing, rowVars, workerVars, history, kills>>

Kill(g) ==
    /\ up[g] /\ kills < MaxKills
    /\ kills' = kills + 1
    /\ up' = [up EXCEPT ![g] = FALSE]
    /\ believes' = [believes EXCEPT ![g] = FALSE]
    /\ held' = [held EXCEPT ![g] = {}]
    /\ inbox' = [inbox EXCEPT ![g] = {}]
    /\ writing' = [writing EXCEPT ![g] = FALSE]
    /\ stream' = IF stream = g THEN NoGateway ELSE stream
    /\ noticed' = IF stream = g THEN FALSE ELSE noticed
    /\ IF stream = g THEN LeaveEnds ELSE leave' = leave
    /\ UNCHANGED <<runVars, tasks, drain, rowVars, sends, working, history>>

-------------------------------------------------------------------------------
(* The worker *)

\* A new stream, and what its gateway does before it answers: the worker's row
\* names the gateway, and the tasks of earlier streams are settled as in
\* gatewayroute. Tasks the worker still runs stay open. A worker that shut down
\* is a new process when it comes back, which takes longer than the claim that was
\* under way when it left. One that only lost its stream is in gatewayroute.
Connect(g) ==
    /\ stream = NoGateway /\ up[g] /\ ~believes[g]
    /\ leave = "over" => \A h \in Gateways : held[h] = {}
    /\ "refuse" \in Guards => ~Draining(g)
    /\ stream' = g /\ noticed' = FALSE
    /\ row' = g /\ status' = "active" /\ lease' = TRUE
    /\ believes' = [believes EXCEPT ![g] = TRUE]
    /\ tasks' = [t \in Ids |->
         IF ~Open(t) THEN tasks[t]
         ELSE IF ~tasks[t].delivered
              THEN IF tasks[t].gw # g THEN [tasks[t] EXCEPT !.st = "declined"] ELSE tasks[t]
         ELSE IF t \notin working THEN [tasks[t] EXCEPT !.st = "lost"]
              ELSE tasks[t]]
    /\ UNCHANGED <<runVars, up, drain, held, inbox, writing, leave, sends, working, history, kills>>

\* The worker sends its answer on the stream it has. A row that was closed by then
\* refuses it, whatever the gateway does.
Answer(t) ==
    /\ t \in working /\ stream # NoGateway
    /\ working' = working \ {t}
    /\ inbox' = IF Open(t) THEN [inbox EXCEPT ![stream] = @ \cup {t}] ELSE inbox
    /\ UNCHANGED <<runVars, tasks, up, drain, held, believes, writing, rowVars, stream, noticed, leave, sends, history, kills>>

-------------------------------------------------------------------------------
(* A worker that shuts down *)

AskToLeave ==
    /\ MayLeave /\ stream # NoGateway /\ leave = "no"
    /\ leave' = "asked"
    /\ UNCHANGED <<runVars, tasks, gatewayVars, rowVars, stream, noticed, sends, working, history, kills>>

\* The flag of one stream, under the lock the hand-over of a task takes, and the
\* worker's row, so that engines choose others.
StopFor(g) ==
    /\ up[g] /\ stream = g /\ leave \in {"asked", "early"}
    /\ leave' = IF leave = "early" THEN "confirmed" ELSE "stopped"
    /\ status' = IF row = g THEN "draining" ELSE status
    /\ UNCHANGED <<runVars, tasks, gatewayVars, row, lease, stream, noticed, sends, working, history, kills>>

\* The stream is in order, so what was sent before the confirmation arrives before
\* it.
Confirm(g) ==
    /\ up[g] /\ stream = g
    /\ \/ leave = "stopped" /\ leave' = "confirmed"
       \/ leave = "asked" /\ "confirmLast" \notin Guards /\ leave' = "early"
    /\ UNCHANGED <<runVars, tasks, gatewayVars, rowVars, stream, noticed, sends, working, history, kills>>

\* The worker ends its side of the stream, and the gateway ends the other one when
\* it has stored what it read and has nothing queued.
Leave ==
    /\ Confirmed /\ working = {}
    /\ stream # NoGateway /\ inbox[stream] = {} /\ held[stream] = {}
    /\ EndStream

-------------------------------------------------------------------------------
Next ==
    \/ ClaimRun \/ ReadWorkers \/ ReadExpires \/ Route \/ NoWorker \/ Unreachable
    \/ Apply \/ Reroute \/ EndLost \/ Withdraw \/ GiveUp \/ Cancel \/ LeaseEnds
    \/ AskToLeave \/ Leave \/ \E g \in Gateways : StopFor(g) \/ Confirm(g)
    \/ \E t \in Ids : Answer(t)
    \/ \E g \in Gateways, t \in Ids : Send(g, t) \/ DeclineHeld(g, t) \/ TellCancel(g, t) \/ Store(g, t)
    \/ \E g \in Gateways :
        \/ Claim(g) \/ DeclineRows(g) \/ StartWrite(g) \/ EndWrite(g) \/ StartDrain(g) \/ Mark(g)
        \/ Tell(g) \/ EndIdle(g) \/ GraceEnds(g) \/ Notice(g) \/ Exit(g) \/ Kill(g) \/ Connect(g)

\* A process that lives goes on, and a worker without a stream connects again.
\* Nothing makes a process drain or die, or an engine read the workers twice.
Fairness ==
    /\ WF_vars(ClaimRun) /\ WF_vars(ReadWorkers) /\ WF_vars(Route) /\ WF_vars(NoWorker)
    /\ WF_vars(Unreachable) /\ WF_vars(Apply) /\ WF_vars(Reroute) /\ WF_vars(EndLost)
    /\ WF_vars(Withdraw) /\ WF_vars(GiveUp) /\ WF_vars(LeaseEnds)
    /\ WF_vars(\E t \in Ids : Answer(t)) /\ WF_vars(\E g \in Gateways : Connect(g))
    /\ \A g \in Gateways :
        /\ WF_vars(Claim(g)) /\ WF_vars(\E t \in Ids : Send(g, t)) /\ WF_vars(DeclineRows(g))
        /\ WF_vars(\E t \in Ids : DeclineHeld(g, t)) /\ WF_vars(\E t \in Ids : TellCancel(g, t))
        /\ WF_vars(\E t \in Ids : Store(g, t)) /\ WF_vars(EndWrite(g))
        /\ WF_vars(Mark(g)) /\ WF_vars(Tell(g)) /\ WF_vars(GraceEnds(g)) /\ WF_vars(Notice(g))
        /\ WF_vars(Exit(g)) /\ WF_vars(StopFor(g)) /\ WF_vars(Confirm(g))
    /\ WF_vars(Leave)

Spec == Init /\ [][Next]_vars /\ Fairness

-------------------------------------------------------------------------------
TypeOK ==
    /\ IsRunState(run) /\ attempt \in 1..MaxAttempts
    /\ cur \in 0..Len(tasks) /\ routes \in 0..MaxRoutes
    /\ seen \in Gateways \cup {NoGateway, Unread}
    /\ \A t \in Ids : tasks[t].st \in TaskStates /\ tasks[t].gw \in Gateways
    /\ \A g \in Gateways : drain[g] \in Phases /\ held[g] \subseteq Ids /\ inbox[g] \subseteq Ids
    /\ stream \in Gateways \cup {NoGateway} /\ row \in Gateways /\ leave \in LeavePhases
    /\ status \in {"active", "draining"} /\ lease \in BOOLEAN /\ working \subseteq Ids

OneOpenTask == Cardinality({t \in Ids : Open(t)}) <= 1

SentOnce ==
    /\ \A t \in Ids : sends[t] <= 1
    /\ \A a \in 1..MaxAttempts :
        Cardinality({t \in Ids : tasks[t].attempt = a /\ sends[t] > 0}) <= 1

TakenBackIsNeverSent ==
    \A t \in Ids : tasks[t].st \in {"declined", "withdrawn"} => sends[t] = 0

\* A gateway that drains sends its worker no new task.
NothingNewInADrain ==
    [][\A g \in Gateways : Draining(g) /\ stream = g => sends' = sends]_vars

\* The worker gets no new task once its shutdown is confirmed.
NothingAfterTheConfirmation == [][Confirmed => sends' = sends]_vars

\* A worker that asks is answered, or its stream ends.
AskIsConfirmed == leave = "asked" ~> leave \in {"confirmed", "over"}

\* A worker that asked leaves, and loses no answer by it.
WorkerLeaves == leave = "asked" ~> leave = "over"

\* An attempt is spent only on a task the worker got. A killed gateway may take a
\* claimed task with it.
NoAttemptSpentUnsent == kills = 0 => ~wasted

\* An answer that reached a draining gateway counts.
AnswerInADrainCounts == ~dropped

\* A cancel that a draining gateway passes on reaches a worker that is there.
CancelReachesTheWorker ==
    [][\A t \in Ids : tasks[t].cancel /\ ~tasks'[t].cancel /\ stream = tasks[t].gw => t \notin working']_vars

RunMovesLegal == [][RunStep(run, run')]_run

\* Every task that was sent finishes or is tried again, and no run is lost: it
\* never runs out of attempts, because a drain costs it one at most.
RunFinishes == <>[](run \in {"completed", "canceled"})

EveryAttemptEnds == run = "running" ~> run # "running"

DrainEnds == \A g \in Gateways : Draining(g) ~> ~up[g]

CancelIsTold ==
    \A g \in Gateways :
        (\E t \in Ids : tasks[t].cancel /\ tasks[t].gw = g) ~>
        (~up[g] \/ ~\E t \in Ids : tasks[t].cancel /\ tasks[t].gw = g)

===============================================================================
