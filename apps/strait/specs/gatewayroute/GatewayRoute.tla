----------------------------- MODULE GatewayRoute -----------------------------
(***************************************************************************)
(* One run that an engine sends to a customer worker whose stream ends in  *)
(* another process, a gateway. They share only the database: the engine    *)
(* writes a task row addressed to a gateway, the gateway claims the row,   *)
(* sends it on the stream and writes the worker's answer back to it.       *)
(*                                                                         *)
(* The worker may lose its stream and connect to the other gateway, the    *)
(* old gateway may not know, a notification may be lost, and an engine     *)
(* and a gateway may be killed at any step.                                *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, RunFSM

CONSTANTS
    Gateways,
    MaxAttempts,
    MaxRoutes,      \* tasks one attempt may write: the first and the re-routes
    MaxConnects,    \* connects of the worker after its first
    MaxGatewayKills,
    MaxEngineKills,
    MaxRefusals,    \* declines of a gateway whose worker has no free slot
    MayCancel,
    Guards          \* the protections of the code that are switched on

ASSUME Guards \subseteq {"claim", "owner", "lease", "poll", "reconcile", "currentAttempt",
                    "handover", "sweepEnded", "keepAttempt", "registration", "giveBack", "currentStream"}

NoGateway == "none"

VARIABLES
    run,        \* runs.state
    attempt,    \* runs.attempt
    owned,      \* a live engine holds the claim of the run
    cur,        \* the task the engine waits for, 0 for none
    routes,     \* tasks written in this attempt
    tasks,      \* the worker_tasks rows of the run, in the order written
    up,         \* the gateway process runs
    believes,   \* the gateway has the worker's stream in its registry
    ending,     \* the registration whose end the gateway has still to write:
                \* "none", "newest" while the worker's row names it, or "older"
    picked,     \* tasks a gateway's claim has read and not locked yet
    held,       \* tasks a gateway claimed and has not sent yet
    unsent,     \* history: tasks of a stream that ended before it sent them,
                \* while the worker has not moved and the gateway lives
    wake,       \* a notification that reached the gateway
    stream,     \* the gateway that holds the worker's newest stream
    row,        \* workers.gateway_id
    lease,      \* workers.stream_lease_expires_at: TRUE while it lasts
    sends,      \* history: how often the worker got each task
    working,    \* tasks the worker has and has not answered
    onNewest,   \* those of them that came on its newest stream. Tracked only
                \* without "currentStream", which alone reads it
    applied,    \* history: results that ended the run
    oldApplied, \* history: a result of an earlier attempt ended the run
    connects, gatewayKills, engineKills, refusals

vars == <<run, attempt, owned, cur, routes, tasks, up, believes, ending, picked, held, unsent, wake,
          stream, row, lease, sends, working, onNewest, applied, oldApplied, connects,
          gatewayKills, engineKills, refusals>>

runVars == <<run, attempt, owned, cur, routes>>
gatewayVars == <<up, believes, ending, picked, held, unsent, wake>>
workerVars == <<stream, row, lease, sends, working, onNewest>>
history == <<applied, oldApplied>>
faults == <<connects, gatewayKills, engineKills, refusals>>

\* "open" is assigned or accepted. The other words are how a row was closed:
\* "result" and "applied" by an answer, "declined" by the gateway before the
\* send, "withdrawn" by the engine before the claim, "lost" when the worker or
\* its gateway went away after the claim, "stopped" by a cancel of the run.
TaskStates == {"open", "result", "applied", "declined", "withdrawn", "lost", "stopped"}

Ids == 1..Len(tasks)
Open(t) == tasks[t].st = "open"

Init ==
    /\ run = "queued" /\ attempt = 1 /\ owned = FALSE /\ cur = 0 /\ routes = 0
    /\ tasks = <<>>
    \* The gateways are alike, so one of them stands for both at the start.
    /\ LET g == CHOOSE h \in Gateways : TRUE IN
        /\ stream = g /\ row = g
        /\ believes = [h \in Gateways |-> h = g]
    /\ up = [g \in Gateways |-> TRUE]
    /\ ending = [g \in Gateways |-> "none"]
    /\ picked = [g \in Gateways |-> {}]
    /\ held = [g \in Gateways |-> {}]
    /\ wake = [g \in Gateways |-> FALSE]
    /\ lease = TRUE
    /\ sends = [t \in 1..(MaxAttempts * MaxRoutes) |-> 0]
    /\ working = {} /\ onNewest = {} /\ unsent = {}
    /\ applied = 0 /\ oldApplied = FALSE
    /\ connects = 0 /\ gatewayKills = 0 /\ engineKills = 0 /\ refusals = 0

-------------------------------------------------------------------------------
(* The engine *)

\* A queue is claimed from only while a live worker serves it.
ClaimRun ==
    /\ run = "queued" /\ lease
    /\ run' = "running" /\ owned' = TRUE /\ cur' = 0
    /\ UNCHANGED <<attempt, routes, tasks, gatewayVars, workerVars, history, faults>>

\* Write the task row, commit, then notify. The notification may be lost. The
\* engine reads the live workers a moment earlier, so once the worker has moved
\* the row may name the gateway it left.
Route ==
    /\ run = "running" /\ owned /\ cur = 0 /\ routes < MaxRoutes /\ lease
    /\ \E g \in (IF connects > 0 THEN Gateways ELSE {row}) :
        /\ tasks' = Append(tasks, [attempt |-> attempt, gw |-> g, st |-> "open",
                                   delivered |-> FALSE, cancel |-> FALSE])
        /\ \E arrives \in BOOLEAN :
            wake' = [wake EXCEPT ![g] = (@ \/ (arrives /\ up[g]))]
    /\ cur' = Len(tasks) + 1
    /\ routes' = routes + 1
    /\ UNCHANGED <<unsent, run, attempt, owned, up, believes, ending, picked, held, workerVars, history, faults>>

\* No live worker: the run goes back to the queue and no attempt is spent. The
\* count of routes stays, which bounds the model.
NoWorker ==
    /\ run = "running" /\ owned /\ cur = 0 /\ ~lease
    /\ run' = "queued" /\ owned' = FALSE
    /\ UNCHANGED <<attempt, cur, routes, tasks, gatewayVars, workerVars, history, faults>>

EndAttempt ==
    /\ owned' = FALSE /\ cur' = 0 /\ routes' = 0
    /\ IF attempt < MaxAttempts
       THEN run' = "queued" /\ attempt' = attempt + 1
       ELSE run' = "failed" /\ attempt' = attempt

\* Every route of the attempt was refused, so no worker got the call: the run goes
\* back to the queue and keeps its attempt. The count of routes stays here too.
Unreachable ==
    /\ run = "running" /\ owned /\ cur = 0 /\ routes = MaxRoutes /\ lease
    /\ IF "keepAttempt" \in Guards
       THEN run' = "queued" /\ owned' = FALSE /\ UNCHANGED <<attempt, cur, routes>>
       ELSE EndAttempt
    /\ UNCHANGED <<tasks, gatewayVars, workerVars, history, faults>>

Waiting == owned /\ cur # 0

Apply ==
    /\ Waiting /\ tasks[cur].st = "result" /\ run = "running"
    /\ run' = "completed" /\ applied' = applied + 1
    /\ tasks' = [tasks EXCEPT ![cur].st = "applied"]
    /\ cur' = 0 /\ owned' = FALSE
    /\ UNCHANGED <<attempt, routes, gatewayVars, workerVars, oldApplied, faults>>

\* Nothing was sent, so the attempt goes on with another route.
Reroute ==
    /\ Waiting /\ tasks[cur].st = "declined"
    /\ cur' = 0
    /\ UNCHANGED <<run, attempt, owned, routes, tasks, gatewayVars, workerVars, history, faults>>

\* The worker may have run the task, so the attempt is spent.
EndLost ==
    /\ Waiting /\ tasks[cur].st = "lost" /\ run = "running"
    /\ EndAttempt
    /\ UNCHANGED <<tasks, gatewayVars, workerVars, history, faults>>

\* The run was ended by another process, such as the sweep of late results.
LetGo ==
    /\ Waiting /\ (run # "running" \/ tasks[cur].st \in {"applied", "stopped"})
    /\ owned' = FALSE /\ cur' = 0
    /\ UNCHANGED <<run, attempt, routes, tasks, gatewayVars, workerVars, history, faults>>

\* Take back a task no gateway claimed. One statement that checks the row, so it
\* and the claim exclude each other. The engine has to when the lease of the
\* worker ended or the worker moved, and may at any other time.
MustWithdraw == ~lease \/ row # tasks[cur].gw
Withdraw ==
    /\ "lease" \in Guards
    /\ Waiting /\ Open(cur) /\ ~tasks[cur].delivered
    /\ tasks' = [tasks EXCEPT ![cur].st = "withdrawn"]
    /\ cur' = 0
    /\ UNCHANGED <<run, attempt, owned, routes, gatewayVars, workerVars, history, faults>>

\* A claimed task whose worker's lease ended will not be answered.
GiveUp ==
    /\ "lease" \in Guards
    /\ Waiting /\ Open(cur) /\ tasks[cur].delivered /\ ~lease
    /\ tasks' = [tasks EXCEPT ![cur].st = "lost"]
    /\ UNCHANGED <<runVars, gatewayVars, workerVars, history, faults>>

\* A cancel of the run closes the row. Only a claimed task needs the gateway to
\* tell the worker, and it is addressed to the gateway the worker is at now.
Cancel ==
    /\ MayCancel /\ run = "running" /\ Waiting
    /\ run' = "canceled" /\ owned' = FALSE /\ cur' = 0
    /\ tasks' = IF ~Open(cur) THEN tasks
                ELSE [tasks EXCEPT ![cur].st = "stopped",
                                   ![cur].cancel = tasks[cur].delivered,
                                   ![cur].gw = row]
    /\ UNCHANGED <<attempt, routes, gatewayVars, workerVars, history, faults>>

\* The run is canceled while its engine is dead. Nobody closes the row.
CancelUnowned ==
    /\ MayCancel /\ run = "running" /\ ~owned
    /\ run' = "canceled"
    /\ UNCHANGED <<attempt, owned, cur, routes, tasks, gatewayVars, workerVars, history, faults>>

KillEngine ==
    /\ engineKills < MaxEngineKills /\ owned /\ run = "running"
    /\ owned' = FALSE /\ cur' = 0
    /\ engineKills' = engineKills + 1
    /\ UNCHANGED <<run, attempt, routes, tasks, gatewayVars, workerVars, history,
                   connects, gatewayKills, refusals>>

\* A row nobody waits for is closed, and a worker that may have the task is told.
CloseUnowned ==
    tasks' = [t \in Ids |->
        IF Open(t)
        THEN [tasks[t] EXCEPT !.st = "lost", !.cancel = tasks[t].delivered,
                              !.gw = IF tasks[t].delivered THEN row ELSE @]
        ELSE tasks[t]]

\* Another process, once the claim of the dead one has run out.
Recover ==
    /\ run = "running" /\ ~owned
    /\ CloseUnowned
    /\ EndAttempt
    /\ UNCHANGED <<gatewayVars, workerVars, history, faults>>

\* The same sweep, for a row whose attempt ended without its engine. A live
\* engine closes its row itself, long before the sweep looks.
SweepEnded ==
    /\ "sweepEnded" \in Guards
    /\ run # "running" /\ ~owned /\ \E t \in Ids : Open(t)
    /\ CloseUnowned
    /\ UNCHANGED <<runVars, gatewayVars, workerVars, history, faults>>

\* The sweep of late results: an answer whose engine did not apply it.
LateResult(t) ==
    /\ run = "running" /\ tasks[t].st = "result"
    /\ "currentAttempt" \in Guards => tasks[t].attempt = attempt
    /\ run' = "completed" /\ applied' = applied + 1
    /\ oldApplied' = (tasks[t].attempt # attempt)
    /\ tasks' = [tasks EXCEPT ![t].st = "applied"]
    /\ UNCHANGED <<attempt, owned, cur, routes, gatewayVars, workerVars, faults>>

-------------------------------------------------------------------------------
(* The gateways *)

\* The claim reads without a lock the rows addressed to this gateway that are open
\* and not delivered, of workers whose row still names this gateway.
Claimable(g, t) ==
    /\ tasks[t].gw = g /\ Open(t) /\ ~tasks[t].delivered /\ t \notin held[g]

PickTasks(g) ==
    /\ up[g] /\ (wake[g] \/ "poll" \in Guards) /\ picked[g] = {}
    /\ "owner" \in Guards => row = g
    /\ \E t \in Ids : Claimable(g, t)
    /\ picked' = [picked EXCEPT ![g] = {t \in Ids : Claimable(g, t)}]
    /\ wake' = [wake EXCEPT ![g] = FALSE]
    /\ UNCHANGED <<unsent, runVars, tasks, up, believes, ending, held, workerVars, history, faults>>

\* Then it locks each of them, looks at it again and marks it delivered. It does
\* not look at the worker's row again. Without "claim" nothing is marked.
ClaimTasks(g) ==
    /\ up[g] /\ picked[g] # {}
    /\ LET mine == {t \in picked[g] : Claimable(g, t)} IN
        /\ held' = [held EXCEPT ![g] = @ \cup mine]
        /\ tasks' = IF "claim" \in Guards
                    THEN [t \in Ids |-> IF t \in mine THEN [tasks[t] EXCEPT !.delivered = TRUE] ELSE tasks[t]]
                    ELSE tasks
    /\ picked' = [picked EXCEPT ![g] = {}]
    /\ UNCHANGED <<runVars, up, believes, ending, unsent, wake, workerVars, history, faults>>

\* A send on a stream the worker has left goes nowhere.
Send(g, t) ==
    /\ up[g] /\ t \in held[g] /\ believes[g]
    /\ held' = [held EXCEPT ![g] = @ \ {t}]
    /\ tasks' = IF "claim" \in Guards THEN tasks ELSE [tasks EXCEPT ![t].delivered = TRUE]
    /\ IF stream = g
       THEN /\ sends' = [sends EXCEPT ![t] = @ + 1] /\ working' = working \cup {t}
            /\ onNewest' = IF "currentStream" \in Guards THEN {} ELSE onNewest \cup {t}
       ELSE UNCHANGED <<sends, working, onNewest>>
    /\ UNCHANGED <<runVars, up, believes, ending, picked, unsent, wake, stream, row, lease, history, faults>>

DeclineRow(t) ==
    tasks' = IF Open(t) THEN [tasks EXCEPT ![t].st = "declined"] ELSE tasks

\* The stream closed before the send.
DeclineClosed(g, t) ==
    /\ up[g] /\ t \in held[g] /\ ~believes[g]
    /\ held' = [held EXCEPT ![g] = @ \ {t}]
    /\ DeclineRow(t)
    /\ UNCHANGED <<runVars, up, believes, ending, picked, unsent, wake, workerVars, history, faults>>

\* The worker has no free slot.
DeclineFull(g, t) ==
    /\ up[g] /\ t \in held[g] /\ refusals < MaxRefusals
    /\ held' = [held EXCEPT ![g] = @ \ {t}]
    /\ DeclineRow(t)
    /\ refusals' = refusals + 1
    /\ UNCHANGED <<runVars, up, believes, ending, picked, unsent, wake, workerVars, history,
                   connects, gatewayKills, engineKills>>

\* The gateway sees that its stream ended, and gives the worker up. What that
\* means is written later, because a flush under way has to finish first, and
\* the worker may have connected again by then.
Notice(g) ==
    /\ up[g] /\ believes[g] /\ stream # g /\ ending[g] = "none"
    /\ believes' = [believes EXCEPT ![g] = FALSE]
    /\ ending' = [ending EXCEPT ![g] = IF row = g THEN "newest" ELSE "older"]
    /\ unsent' = IF row = g THEN unsent \cup held[g] ELSE unsent
    /\ UNCHANGED <<runVars, tasks, up, picked, held, wake, workerVars, history, faults>>

\* The gateway ends the stream itself: it cannot store the registration or an
\* answer. What is queued on the stream is declined by DeclineClosed, before
\* the end is written and before the worker can connect here again. Without
\* "giveBack" the gateway forgets those tasks, and their rows stay open.
GiveUpStream(g) ==
    /\ up[g] /\ believes[g] /\ stream = g /\ ending[g] = "none" /\ connects < MaxConnects
    /\ stream' = NoGateway
    /\ believes' = [believes EXCEPT ![g] = FALSE]
    /\ ending' = [ending EXCEPT ![g] = "newest"]
    /\ unsent' = unsent \cup held[g]
    /\ held' = IF "giveBack" \in Guards THEN held ELSE [held EXCEPT ![g] = {}]
    /\ UNCHANGED <<runVars, tasks, up, picked, wake, row, lease, sends, working, onNewest, history, faults>>

\* The end speaks for its own registration. With a newer one it writes nothing:
\* that one has settled the tasks. Without "registration" it goes by the name of
\* the gateway in the row, which is the same for both.
WriteEnd(g) ==
    /\ up[g] /\ ending[g] # "none" /\ (ending[g] = "newest" => held[g] = {})
    /\ ending' = [ending EXCEPT ![g] = "none"]
    /\ IF row = g /\ ("registration" \in Guards => ending[g] = "newest")
       THEN /\ lease' = FALSE
            /\ tasks' = [t \in Ids |->
                 IF Open(t) /\ tasks[t].delivered /\ t \notin held[g]
                 THEN [tasks[t] EXCEPT !.st = "lost"] ELSE tasks[t]]
       ELSE UNCHANGED <<lease, tasks>>
    /\ UNCHANGED <<runVars, up, believes, picked, held, unsent, wake, stream, row, sends, working, onNewest, history, faults>>

\* The gateway looks up the stream the worker has now. Without "currentStream"
\* it uses the one the task was sent on. A message for a stream the worker has
\* left goes nowhere.
TellCancel(g, t) ==
    /\ up[g] /\ tasks[t].cancel /\ tasks[t].gw = g
    /\ tasks' = [tasks EXCEPT ![t].cancel = FALSE]
    /\ held' = [held EXCEPT ![g] = @ \ {t}]
    /\ working' = IF stream = g /\ ("currentStream" \in Guards \/ t \in onNewest)
                  THEN working \ {t} ELSE working
    /\ UNCHANGED <<onNewest, runVars, up, believes, ending, picked, unsent, wake, stream, row, lease, sends, history, faults>>

KillGateway(g) ==
    /\ up[g] /\ gatewayKills < MaxGatewayKills
    /\ up' = [up EXCEPT ![g] = FALSE]
    /\ believes' = [believes EXCEPT ![g] = FALSE]
    /\ ending' = [ending EXCEPT ![g] = "none"]
    /\ picked' = [picked EXCEPT ![g] = {}]
    /\ held' = [held EXCEPT ![g] = {}]
    /\ wake' = [wake EXCEPT ![g] = FALSE]
    /\ unsent' = {t \in unsent : tasks[t].gw # g}
    /\ stream' = IF stream = g THEN NoGateway ELSE stream
    /\ gatewayKills' = gatewayKills + 1
    /\ UNCHANGED <<runVars, tasks, row, lease, sends, working, onNewest, history,
                   connects, engineKills, refusals>>

\* Nobody renews the lease of a worker whose gateway is dead.
LeaseEnds ==
    /\ lease /\ ~up[row]
    /\ lease' = FALSE
    /\ UNCHANGED <<runVars, tasks, gatewayVars, stream, row, sends, working, onNewest, history, faults>>

-------------------------------------------------------------------------------
(* The worker *)

Break ==
    /\ stream # NoGateway /\ connects < MaxConnects
    /\ stream' = NoGateway
    /\ UNCHANGED <<runVars, tasks, gatewayVars, row, lease, sends, working, onNewest, history, faults>>

\* A new stream, to either gateway. The registration names the gateway in the
\* worker's row and starts its lease. The tasks queued on a stream it replaces in
\* the same gateway are declined, and a claimed task the worker does not report
\* is closed: it was sent on a stream the worker had left. A task no gateway has
\* claimed is declined when it is addressed to another one, under the row's lock,
\* so a claim that read the row before the worker moved finds it closed. A
\* registration waits for the claim of its own gateway. The worker is told to
\* stop what it reports and is closed. What another gateway holds for it unsent
\* looks to this one like a sent task.
Connect(g) ==
    /\ up[g] /\ picked[g] = {} /\ stream # g /\ connects < MaxConnects
    /\ stream' = g /\ row' = g /\ lease' = TRUE
    /\ believes' = [believes EXCEPT ![g] = TRUE]
    /\ ending' = [h \in Gateways |-> IF ending[h] = "newest" THEN "older" ELSE ending[h]]
    /\ held' = [held EXCEPT ![g] = {}]
    /\ tasks' = [t \in Ids |->
         IF ~Open(t) THEN tasks[t]
         ELSE IF t \in held[g] THEN [tasks[t] EXCEPT !.st = "declined"]
         ELSE IF "handover" \in Guards /\ ~tasks[t].delivered /\ tasks[t].gw # g
              THEN [tasks[t] EXCEPT !.st = "declined"]
         ELSE IF "reconcile" \in Guards /\ tasks[t].delivered /\ t \notin working
              THEN [tasks[t] EXCEPT !.st = "lost"]
              ELSE tasks[t]]
    /\ unsent' = {t \in unsent : tasks[t].gw = g}
    /\ working' = {t \in working : Open(t)} /\ onNewest' = {}
    /\ connects' = connects + 1
    /\ UNCHANGED <<runVars, up, picked, wake, sends, history,
                   gatewayKills, engineKills, refusals>>

\* The worker answers on its newest stream. A row that was closed refuses it.
Answer(t) ==
    /\ t \in working /\ stream # NoGateway
    /\ working' = working \ {t}
    /\ tasks' = IF Open(t) THEN [tasks EXCEPT ![t].st = "result"] ELSE tasks
    /\ UNCHANGED <<onNewest, runVars, gatewayVars, stream, row, lease, sends, history, faults>>

-------------------------------------------------------------------------------
Next ==
    \/ ClaimRun \/ Route \/ NoWorker \/ Unreachable \/ Apply \/ Reroute \/ EndLost
    \/ LetGo \/ Withdraw \/ GiveUp \/ Cancel \/ CancelUnowned
    \/ KillEngine \/ Recover \/ SweepEnded
    \/ \E t \in Ids : LateResult(t) \/ Answer(t)
    \/ \E g \in Gateways, t \in Ids :
        Send(g, t) \/ DeclineClosed(g, t) \/ DeclineFull(g, t) \/ TellCancel(g, t)
    \/ \E g \in Gateways : PickTasks(g) \/ ClaimTasks(g) \/ Notice(g) \/ GiveUpStream(g)
                          \/ WriteEnd(g) \/ KillGateway(g) \/ Connect(g)
    \/ LeaseEnds \/ Break

\* A process that lives goes on, and a lease nobody renews ends. Nothing makes a
\* worker connect, a process die, or an engine withdraw a task it need not.
Fairness ==
    /\ WF_vars(Route) /\ WF_vars(NoWorker) /\ WF_vars(Unreachable) /\ WF_vars(Apply)
    /\ WF_vars(Reroute) /\ WF_vars(EndLost) /\ WF_vars(LetGo)
    /\ WF_vars(Withdraw /\ MustWithdraw) /\ WF_vars(GiveUp) /\ WF_vars(Recover) /\ WF_vars(SweepEnded)
    /\ WF_vars(LeaseEnds) /\ WF_vars(\E t \in Ids : Answer(t))
    /\ \A g \in Gateways :
        /\ WF_vars(PickTasks(g)) /\ WF_vars(ClaimTasks(g)) /\ WF_vars(\E t \in Ids : Send(g, t))
        /\ WF_vars(\E t \in Ids : DeclineClosed(g, t)) /\ WF_vars(Notice(g)) /\ WF_vars(WriteEnd(g))
        /\ WF_vars(\E t \in Ids : TellCancel(g, t))

Spec == Init /\ [][Next]_vars /\ Fairness

-------------------------------------------------------------------------------
TypeOK ==
    /\ IsRunState(run) /\ attempt \in 1..MaxAttempts /\ owned \in BOOLEAN
    /\ cur \in 0..Len(tasks) /\ routes \in 0..MaxRoutes
    /\ \A t \in Ids : tasks[t].st \in TaskStates /\ tasks[t].gw \in Gateways
    /\ stream \in Gateways \cup {NoGateway} /\ row \in Gateways /\ lease \in BOOLEAN
    /\ working \subseteq Ids /\ onNewest \subseteq Ids /\ unsent \subseteq Ids
    /\ \A g \in Gateways : ending[g] \in {"none", "newest", "older"}

\* An attempt never has two open tasks, and neither has the run.
OneOpenTask == Cardinality({t \in Ids : Open(t)}) <= 1

\* Nothing that is left of an older stream takes a connected worker out of service.
ConnectedIsInService == (stream # NoGateway /\ row = stream) => lease

\* A worker gets a task at most once, and at most one task of an attempt.
SentOnce ==
    /\ \A t \in Ids : sends[t] <= 1
    /\ \A a \in 1..MaxAttempts :
        Cardinality({t \in Ids : tasks[t].attempt = a /\ sends[t] > 0}) <= 1

\* A task the engine re-routes was never sent and never will be.
TakenBackIsNeverSent ==
    \A t \in Ids : tasks[t].st \in {"declined", "withdrawn"} => sends[t] = 0

ResultAppliedOnce == applied <= 1

ResultIsOfTheAttempt == ~oldApplied

\* A worker that is connected and still has a canceled call is about to be told.
CanceledCallIsStopped ==
    (stream # NoGateway /\ row = stream) =>
        \A t \in working : tasks[t].st = "stopped" => tasks[t].cancel

\* An engine spends an attempt only once a worker may have got its call. A sweep
\* that takes over from a dead engine spends it either way.
OnlyASentCallIsSpent ==
    [][(owned /\ (attempt' # attempt \/ (run' # run /\ run' = "failed"))) =>
       (cur # 0 /\ tasks[cur].st = "lost" /\ cur \notin unsent)]_vars

RunMovesLegal == [][RunStep(run, run')]_run

\* The engine never waits forever, and no run stays running with nobody on it.
EveryAttemptEnds == run = "running" ~> run # "running"

\* A run that is over holds no slot of its worker: no row of it stays open.
SlotIsFreed == run \in {"canceled", "completed", "failed"} ~> \A t \in Ids : ~Open(t)

\* A cancel reaches the gateway it names, unless that gateway died.
CancelIsTold ==
    \A g \in Gateways :
        (\E t \in Ids : tasks[t].cancel /\ tasks[t].gw = g) ~>
        (~up[g] \/ ~\E t \in Ids : tasks[t].cancel /\ tasks[t].gw = g)

===============================================================================
