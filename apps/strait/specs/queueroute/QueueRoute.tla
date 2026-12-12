---- MODULE QueueRoute ----
\* Processes that meet a queue route for the first time create it at the same moment:
\* the route row, the PgQue queue, the PgQue consumer and the subscription. Each step
\* of Setup is one statement in its own transaction, so what it writes is visible when
\* it ends. PgQue's create and register functions look and then insert; a second insert
\* of a unique name raises an error, which fails the trigger that asked for the route.

CONSTANTS
  Procs,          \* engine processes, each with an empty route cache
  Queues,         \* queue names; every process uses the same consumer name
  RouteArbiter,   \* "any": ON CONFLICT DO NOTHING. "route_key": only the key is an arbiter
  ConsumerLock    \* "consumer": lock keyed by consumer name. "queue": by queue name. "none"

VARIABLES
  want,      \* want[p]: the queue process p needs
  pc,        \* where p is
  seen,      \* what p's look found
  routes,    \* committed route rows
  queues,    \* committed PgQue queues
  consumer,  \* TRUE when the consumer row is committed
  subs,      \* queues the consumer is subscribed to
  held       \* holders of the consumer lock, as <<key, process>>

vars == <<want, pc, seen, routes, queues, consumer, subs, held>>

Steps == {"routeLook", "routeInsert", "queue", "lock", "consumerLook", "consumerInsert", "done", "failed"}

Init ==
  /\ want \in [Procs -> Queues]
  /\ pc = [p \in Procs |-> "routeLook"]
  /\ seen = [p \in Procs |-> FALSE]
  /\ routes = {}
  /\ queues = {}
  /\ consumer = FALSE
  /\ subs = {}
  /\ held = {}

Go(p, to) == pc' = [pc EXCEPT ![p] = to]

\* The insert of the route row, split where a concurrent insert can slip in: the
\* arbiter index is checked before the row and the other unique index are written.
RouteLook(p) ==
  /\ pc[p] = "routeLook"
  /\ seen' = [seen EXCEPT ![p] = want[p] \in routes]
  /\ Go(p, "routeInsert")
  /\ UNCHANGED <<want, routes, queues, consumer, subs, held>>

RouteInsert(p) ==
  /\ pc[p] = "routeInsert"
  /\ IF seen[p] \/ (want[p] \in routes /\ RouteArbiter = "any")
     THEN Go(p, "queue") /\ UNCHANGED routes
     ELSE IF want[p] \in routes
          THEN Go(p, "failed") /\ UNCHANGED routes
          ELSE routes' = routes \cup {want[p]} /\ Go(p, "queue")
  /\ UNCHANGED <<want, seen, queues, consumer, subs, held>>

\* pgque.create_queue behind its queue-name lock: look and insert as one step.
CreateQueue(p) ==
  /\ pc[p] = "queue"
  /\ queues' = queues \cup {want[p]}
  /\ Go(p, "lock")
  /\ UNCHANGED <<want, seen, routes, consumer, subs, held>>

Key(p) == IF ConsumerLock = "queue" THEN want[p] ELSE "consumer"

Lock(p) ==
  /\ pc[p] = "lock"
  /\ ConsumerLock = "none" \/ \A h \in held : h[1] # Key(p)
  /\ held' = IF ConsumerLock = "none" THEN held ELSE held \cup {<<Key(p), p>>}
  /\ Go(p, "consumerLook")
  /\ UNCHANGED <<want, seen, routes, queues, consumer, subs>>

ConsumerLook(p) ==
  /\ pc[p] = "consumerLook"
  /\ seen' = [seen EXCEPT ![p] = consumer]
  /\ Go(p, "consumerInsert")
  /\ UNCHANGED <<want, routes, queues, consumer, subs, held>>

\* The register statement commits: the consumer if it looked absent, then the
\* subscription. The transaction's end releases the lock either way.
ConsumerInsert(p) ==
  /\ pc[p] = "consumerInsert"
  /\ IF ~seen[p] /\ consumer
     THEN Go(p, "failed") /\ UNCHANGED <<consumer, subs>>
     ELSE consumer' = TRUE /\ subs' = subs \cup {want[p]} /\ Go(p, "done")
  /\ held' = {h \in held : h[2] # p}
  /\ UNCHANGED <<want, seen, routes, queues>>

Next ==
  \/ \E p \in Procs :
       RouteLook(p) \/ RouteInsert(p) \/ CreateQueue(p) \/ Lock(p) \/ ConsumerLook(p) \/ ConsumerInsert(p)
  \/ (\A p \in Procs : pc[p] \in {"done", "failed"}) /\ UNCHANGED vars

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

TypeOK ==
  /\ pc \in [Procs -> Steps]
  /\ routes \subseteq Queues /\ queues \subseteq Queues /\ subs \subseteq Queues
  /\ consumer \in BOOLEAN

NoProcessFails == \A p \in Procs : pc[p] # "failed"

\* A process that finished can send to and read from its queue.
DoneIsUsable ==
  \A p \in Procs : pc[p] = "done" =>
    want[p] \in routes /\ want[p] \in queues /\ consumer /\ want[p] \in subs

AllFinish == <>(\A p \in Procs : pc[p] \in {"done", "failed"})
====
