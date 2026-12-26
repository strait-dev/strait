------------------------------- MODULE Drain -------------------------------
\* The shutdown of one executor process while it claims and runs jobs, and a cancel that arrives
\* between a claim and the call to the customer. README.md says which code each action stands for.
EXTENDS FiniteSets

CONSTANTS
    Runs,      \* the runs the process may claim
    Workflows, \* the runs among them of kind workflow, which the pool hands to the workflow engine
    Guards     \* the conditions of the code; a Broken configuration leaves one out

VARIABLES
    run,        \* what has become of each run, for this process
    loop,       \* the poll loop
    pool,       \* whether the pool accepts work
    sig,        \* SIGTERM arrived
    beats,      \* the heartbeat loop is running
    channel,    \* the lifecycle event channel
    buffered,   \* events in the channel
    dropped,    \* events no subscriber will see
    canceled,   \* a cancel of the run committed
    call,       \* how far the call of a pooled run got
    staleCheck, \* runs that were canceled when the executor last looked before sending
    returned    \* Drain returned, so the process may exit

vars == <<run, loop, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
          returned>>

\* "committed": the claim is in the database and the process has no reply yet.
\* "lost": claimed in the database, and nothing in this process will run it.
RunStates == {"queued", "committed", "held", "pooled", "done", "lost"}
Calls == {"none", "ready", "sent", "skipped"}

TypeOK ==
    /\ run \in [Runs -> RunStates]
    /\ loop \in {"idle", "claiming", "stopped"}
    /\ pool \in {"open", "stopped"}
    /\ sig \in BOOLEAN
    /\ beats \in BOOLEAN
    /\ channel \in {"open", "closed"}
    /\ buffered \subseteq Runs
    /\ dropped \subseteq Runs
    /\ canceled \in [Runs -> BOOLEAN]
    /\ call \in [Runs -> Calls]
    /\ staleCheck \subseteq Runs
    /\ returned \in BOOLEAN

Init ==
    /\ run = [r \in Runs |-> "queued"]
    /\ loop = "idle"
    /\ pool = "open"
    /\ sig = FALSE
    /\ beats = TRUE
    /\ channel = "open"
    /\ buffered = {}
    /\ dropped = {}
    /\ canceled = [r \in Runs |-> FALSE]
    /\ call = [r \in Runs |-> "none"]
    /\ staleCheck = {}
    /\ returned = FALSE

In(state) == {r \in Runs : run[r] = state}

Signal ==
    /\ ~sig
    /\ sig' = TRUE
    /\ UNCHANGED <<run, loop, pool, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

StartPoll ==
    /\ loop = "idle"
    /\ ~sig
    /\ loop' = "claiming"
    /\ UNCHANGED <<run, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

ClaimCommit(r) ==
    /\ loop = "claiming"
    /\ run[r] = "queued"
    /\ run' = [run EXCEPT ![r] = "committed"]
    /\ UNCHANGED <<loop, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

ClaimReply(r) ==
    /\ run[r] = "committed"
    /\ run' = [run EXCEPT ![r] = "held"]
    /\ UNCHANGED <<loop, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

\* SIGTERM reaches the statement that is claiming: the commit stands, the reply is never read.
SignalCutsClaim(r) ==
    /\ "pollOutlivesSignal" \notin Guards
    /\ sig
    /\ run[r] = "committed"
    /\ run' = [run EXCEPT ![r] = "lost"]
    /\ UNCHANGED <<loop, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

\* A later claim of the same poll (another route or project) fails.
LaterClaimFails ==
    /\ "keepPartial" \notin Guards
    /\ loop = "claiming"
    /\ In("held") # {}
    /\ run' = [r \in Runs |-> IF run[r] = "held" THEN "lost" ELSE run[r]]
    /\ UNCHANGED <<loop, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

Submit(r) ==
    /\ run[r] = "held"
    /\ run' = [run EXCEPT ![r] = IF pool = "open" THEN "pooled" ELSE "lost"]
    /\ UNCHANGED <<loop, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

EndPoll ==
    /\ loop = "claiming"
    /\ In("committed") = {}
    /\ In("held") = {}
    /\ loop' = "idle"
    /\ UNCHANGED <<run, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

StopLoop ==
    /\ sig
    /\ loop = "idle"
    /\ loop' = "stopped"
    /\ UNCHANGED <<run, pool, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

StopPool ==
    /\ sig
    /\ pool = "open"
    /\ "claimStopsFirst" \in Guards => loop = "stopped"
    /\ pool' = "stopped"
    /\ UNCHANGED <<run, loop, sig, beats, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

Cancel(r) ==
    /\ ~canceled[r]
    /\ run[r] # "done"
    /\ canceled' = [canceled EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<run, loop, pool, sig, beats, channel, buffered, dropped, call, staleCheck,
                   returned>>

\* The last step before the request is built into a send.
Check(r) ==
    /\ run[r] = "pooled"
    /\ call[r] = "none"
    /\ call' = [call EXCEPT ![r] =
                  IF "checkBeforeSend" \in Guards /\ canceled[r] THEN "skipped" ELSE "ready"]
    /\ staleCheck' = IF canceled[r] THEN staleCheck \cup {r} ELSE staleCheck
    /\ UNCHANGED <<run, loop, pool, sig, beats, channel, buffered, dropped, canceled, returned>>

Send(r) ==
    /\ call[r] = "ready"
    /\ call' = [call EXCEPT ![r] = "sent"]
    /\ UNCHANGED <<run, loop, pool, sig, beats, channel, buffered, dropped, canceled, staleCheck,
                   returned>>

\* A sent run ends with a lifecycle event. A run left alone for its cancel emits none.
Finish(r) ==
    /\ run[r] = "pooled"
    /\ call[r] \in {"sent", "skipped"}
    /\ run' = [run EXCEPT ![r] = "done"]
    /\ buffered' = IF call[r] = "sent" /\ channel = "open" THEN buffered \cup {r} ELSE buffered
    /\ dropped' = IF call[r] = "sent" /\ channel = "closed" THEN dropped \cup {r} ELSE dropped
    /\ UNCHANGED <<loop, pool, sig, beats, channel, canceled, call, staleCheck, returned>>

Deliver(r) ==
    /\ r \in buffered
    /\ buffered' = buffered \ {r}
    /\ UNCHANGED <<run, loop, pool, sig, beats, channel, dropped, canceled, call, staleCheck,
                   returned>>

StopBeats ==
    /\ beats
    /\ IF "beatWhileBusy" \in Guards THEN loop = "stopped" /\ In("pooled") = {} ELSE sig
    /\ beats' = FALSE
    /\ UNCHANGED <<run, loop, pool, sig, channel, buffered, dropped, canceled, call, staleCheck,
                   returned>>

CloseChannel ==
    /\ channel = "open"
    /\ IF "closeAfterIdle" \in Guards THEN ~beats ELSE sig
    /\ channel' = "closed"
    /\ UNCHANGED <<run, loop, pool, sig, beats, buffered, dropped, canceled, call, staleCheck,
                   returned>>

Return ==
    /\ ~returned
    /\ sig
    /\ loop = "stopped"
    /\ pool = "stopped"
    /\ In("pooled") = {}
    /\ channel = "closed"
    /\ buffered = {}
    /\ returned' = TRUE
    /\ UNCHANGED <<run, loop, pool, sig, beats, channel, buffered, dropped, canceled, call,
                   staleCheck>>

Process ==
    \/ EndPoll
    \/ StopLoop
    \/ StopPool
    \/ StopBeats
    \/ CloseChannel
    \/ Return
    \/ \E r \in Runs :
          ClaimReply(r) \/ Submit(r) \/ Check(r) \/ Send(r) \/ Finish(r) \/ Deliver(r)

Next ==
    \/ Process
    \/ Signal
    \/ StartPoll
    \/ LaterClaimFails
    \/ \E r \in Runs : ClaimCommit(r) \/ SignalCutsClaim(r) \/ Cancel(r)

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(EndPoll) /\ WF_vars(StopLoop) /\ WF_vars(StopPool)
    /\ WF_vars(StopBeats) /\ WF_vars(CloseChannel) /\ WF_vars(Return)
    /\ \A r \in Runs :
          WF_vars(ClaimReply(r)) /\ WF_vars(Submit(r)) /\ WF_vars(Check(r))
          /\ WF_vars(Send(r)) /\ WF_vars(Finish(r)) /\ WF_vars(Deliver(r))

---------------------------------------------------------------------------
NoClaimedRunLost == In("lost") = {}

\* A pooled run beats while the loop runs and its claim is registered with it. The executor registers
\* the claim of a job run; a workflow run is handed to the engine before that, so only the guard
\* "beatWorkflow" registers it. The workflow save renews the attempt too, but only on a save.
Beating(r) == beats /\ (r \in Workflows => "beatWorkflow" \in Guards)

BusyRunsBeat == \A r \in In("pooled") : Beating(r)

NoEventDropped == dropped = {}

ReturnedMeansDone ==
    returned => In("committed") = {} /\ In("held") = {} /\ In("pooled") = {} /\ buffered = {}

\* A run that was canceled when the executor looked is not sent.
CanceledNotSent == \A r \in staleCheck : call[r] # "sent"

\* Stronger, and not kept: a cancel can commit between the look and the send.
NeverSendAfterCancel == [][\A r \in Runs : Send(r) => ~canceled[r]]_vars

DrainEnds == sig ~> returned
=============================================================================
