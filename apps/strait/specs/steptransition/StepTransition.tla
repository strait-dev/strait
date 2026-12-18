--------------------------- MODULE StepTransition ---------------------------
(***************************************************************************)
(* One pipeline run: finishing a step, starting its children, firing the   *)
(* timers it waits on, process kills between transactions, and the retry   *)
(* of a failing transition into the dead letter.                           *)
(*                                                                         *)
(* The pipeline is a diamond whose join also needs the first step, so one   *)
(* parent of the join has a callback and an advance timer:                 *)
(*                                                                         *)
(*     a (job) -> b (sleep)              -> d (job)                        *)
(*             -> c (event with timeout) ->                                *)
(*             ->                        ->                                *)
(*                                                                         *)
(* Every action below is one transaction in the code. README.md names the  *)
(* function behind each one.                                               *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  MaxRetries,        \* retries of a failing event before it is a dead letter
  MaxFailures,       \* transactions that roll back on a failing transition
  MaxCrashes,        \* hard kills of an engine process
  AtomicTransition,  \* TRUE: finishing a step and starting its children commit together
  CountOnce,         \* TRUE: a step's outcome is counted by its dependents only once
  GuardedWake,       \* TRUE: a timer's effect applies only to a step still waiting
  EndLeavesTimer,    \* TRUE: the statement that ends a job run writes an advance timer for its step
  SweepRepairs,      \* TRUE: the repair sweep finds work whose process died
  EnvScoped,         \* TRUE: an event wakes only a wait recorded in the emitter's own environment
  WaitEnv            \* the environment recorded on the event wait "c" when it was created

\* Two environments and "noenv", the environment of a pipeline that spans
\* environments, runs no job, or runs a job in none. An event_emit_key step emits
\* from the environment of the pipeline it belongs to, which is any of the three.
\* The wait records its own environment the same way, and only a step in that
\* same environment resolves it: a wait in noenv is resolved only by a step in
\* noenv, and a step in noenv resolves no wait in a real environment.
NoEnv    == "noenv"
Envs     == {"e1", "e2", NoEnv}

ASSUME WaitEnv \in Envs

Steps    == {"a", "b", "c", "d"}
JobSteps == {"a", "d"}
Waits    == {"b", "c"}                       \* steps that a timer settles
Parents  == [s \in Steps |->
               CASE s = "a" -> {}
                 [] s = "b" -> {"a"}
                 [] s = "c" -> {"a"}
                 [] s = "d" -> {"a", "b", "c"}]
Children(s) == {c \in Steps : s \in Parents[c]}

\* A timer row is <<kind, step>>. "wake" ends a wait; "advance" runs the
\* transition of a step again.
Kinds     == {"wake", "advance"}
TimerKeys == Kinds \X Steps

VARIABLES
  status,     \* pipeline_step_runs.status: "blocked", "started" or "done"
  count,      \* pipeline_step_runs.deps_completed
  counted,    \* pipeline_step_runs.advanced
  job,        \* the job run of a job step: "none", "enqueued" or "finished"
  callbacks,  \* transitions a live process is about to run, lost on a kill
  halfway,    \* children a split transition still has to start, lost on a kill
  timers,     \* rows of the timers table
  dead,       \* rows of the dead letter table
  fails,      \* timers.attempts: recorded failures of each kind and step, 0 without a timer
  starts,     \* ghost: how many times a step was started
  settles,    \* ghost: how many times a step's outcome was written
  effects,    \* ghost: how many times a wake timer's effect was applied
  failures,   \* budget used
  crashes,    \* budget used
  wokenBy     \* ghost: the environment of the emitter that ended the event wait, or "nobody"

vars == <<wokenBy, status, count, counted, job, callbacks, halfway, timers, dead, fails,
          starts, settles, effects, failures, crashes>>

Init ==
  /\ status = [s \in Steps |-> IF Parents[s] = {} THEN "started" ELSE "blocked"]
  /\ count = [s \in Steps |-> 0]
  /\ counted = [s \in Steps |-> FALSE]
  /\ job = [s \in Steps |-> IF s = "a" THEN "enqueued" ELSE "none"]
  /\ callbacks = {}
  /\ halfway = {}
  /\ timers = {}
  /\ dead = {}
  /\ fails = [k \in Kinds |-> [s \in Steps |-> 0]]
  /\ starts = [s \in Steps |-> IF Parents[s] = {} THEN 1 ELSE 0]
  /\ settles = [s \in Steps |-> 0]
  /\ effects = [s \in Steps |-> 0]
  /\ failures = 0
  /\ crashes = 0
  /\ wokenBy = "nobody"

(***************************************************************************)
(* The transition of one finished step.                                    *)
(***************************************************************************)

\* Whether this transaction is the one that counts s for its dependents.
Counts(s) == ~CountOnce \/ ~counted[s]

NewCount(s, c) == IF c \in Children(s) THEN count[c] + 1 ELSE count[c]

\* The children this transition makes ready. Only a child not yet started.
Ready(s) == {c \in Children(s) : status[c] = "blocked" /\ NewCount(s, c) >= Cardinality(Parents[c])}

\* Starting a step writes its job run, or its wait with the wait's timer.
Started(cs, st) == [x \in Steps |-> IF x \in cs THEN "started" ELSE st[x]]
JobsOf(cs)      == [x \in Steps |-> IF x \in cs /\ x \in JobSteps THEN "enqueued" ELSE job[x]]
WakesOf(cs)     == {<<"wake", x>> : x \in cs \cap Waits}
StartsOf(cs)    == [x \in Steps |-> IF x \in cs /\ starts[x] < 2 THEN starts[x] + 1 ELSE starts[x]]

\* The writes of a transition of s. settled is the status map after the step's
\* own outcome; taken is the set of timer rows the same transaction took. The
\* transition that counts a step also takes the advance timer of the step away.
Apply(s, settled, taken) ==
  /\ IF Counts(s)
       THEN /\ count' = [c \in Steps |-> IF NewCount(s, c) > 3 THEN 3 ELSE NewCount(s, c)]
            /\ counted' = [counted EXCEPT ![s] = TRUE]
       ELSE UNCHANGED <<count, counted>>
  /\ LET ready == IF Counts(s) THEN Ready(s) ELSE {}
         drop  == taken \cup IF Counts(s) THEN {<<"advance", s>>} ELSE {}
     IN
       /\ fails' = [k \in Kinds |-> [x \in Steps |-> IF <<k, x>> \in drop THEN 0 ELSE fails[k][x]]]
       /\ IF AtomicTransition
            THEN /\ status' = Started(ready, settled)
                 /\ job' = JobsOf(ready)
                 /\ timers' = (timers \ drop) \cup WakesOf(ready)
                 /\ starts' = StartsOf(ready)
                 /\ UNCHANGED halfway
            ELSE /\ status' = settled
                 /\ halfway' = halfway \cup ready
                 /\ timers' = timers \ drop
                 /\ UNCHANGED <<job, starts>>

Settled(s) == [status EXCEPT ![s] = "done"]
SettleGhost(s) ==
  settles' = IF status[s] = "done" THEN settles
             ELSE [settles EXCEPT ![s] = IF @ < 2 THEN @ + 1 ELSE @]

\* The second statement of a split transition: only the broken model has it.
StartHalfway(c) ==
  /\ c \in halfway
  /\ halfway' = halfway \ {c}
  /\ status' = Started({c}, status)
  /\ job' = JobsOf({c})
  /\ timers' = timers \cup WakesOf({c})
  /\ starts' = StartsOf({c})
  /\ UNCHANGED <<wokenBy, count, counted, callbacks, dead, fails, settles, effects, failures, crashes>>

(***************************************************************************)
(* What finishes a step.                                                   *)
(***************************************************************************)

\* The worker or the API ends a job run, in its own transaction. The statement
\* leaves the step an advance timer for the case that the callback never comes.
FinishJob(s) ==
  /\ job[s] = "enqueued"
  /\ job' = [job EXCEPT ![s] = "finished"]
  /\ callbacks' = callbacks \cup {s}
  /\ timers' = IF EndLeavesTimer /\ <<"advance", s>> \notin dead
                 THEN timers \cup {<<"advance", s>>} ELSE timers
  /\ UNCHANGED <<wokenBy, status, count, counted, halfway, dead, fails, starts, settles,
                 effects, failures, crashes>>

\* An event_emit_key step of a pipeline in environment e finishes, and the wait
\* "c" is the wait the key names: the delivery of the event writes the step's
\* outcome and runs the transition, in one transaction. The timeout of the wait
\* stays and does nothing later. With EnvScoped the wait is resolved only when e is the
\* environment recorded on the wait, noenv included; otherwise the event is
\* dropped and the wait keeps waiting.
\* StepCallback.emitEvent stores the event with the environment, and the delivery compares it.
EventArrives(e) ==
  /\ status["c"] = "started"
  /\ (~EnvScoped \/ e = WaitEnv)
  /\ SettleGhost("c")
  /\ wokenBy' = e
  /\ Apply("c", Settled("c"), {})
  /\ UNCHANGED <<callbacks, dead, effects, failures, crashes>>

\* A live process runs the transition of a step it saw finish.
Callback(s) ==
  /\ s \in callbacks
  /\ callbacks' = callbacks \ {s}
  /\ SettleGhost(s)
  /\ Apply(s, Settled(s), {})
  /\ UNCHANGED <<wokenBy, dead, effects, failures, crashes>>

(***************************************************************************)
(* Timers.                                                                 *)
(***************************************************************************)

\* The leader fires a wake timer: delete the row, write the wait's outcome and
\* run the transition, in one transaction.
FireWake(s) ==
  /\ <<"wake", s>> \in timers
  /\ IF GuardedWake /\ status[s] # "started"
       THEN \* The wait already ended: the row goes and nothing else changes.
            /\ timers' = timers \ {<<"wake", s>>}
            /\ fails' = [fails EXCEPT !["wake"][s] = 0]
            /\ UNCHANGED <<status, count, counted, job, halfway, starts, settles, effects>>
       ELSE /\ effects' = [effects EXCEPT ![s] = IF @ < 2 THEN @ + 1 ELSE @]
            /\ settles' = [settles EXCEPT ![s] = IF @ < 2 THEN @ + 1 ELSE @]  \* writes the outcome
            /\ Apply(s, Settled(s), {<<"wake", s>>})
  /\ UNCHANGED <<wokenBy, callbacks, dead, failures, crashes>>

\* The leader fires an advance timer: the transition of a step whose outcome is
\* in the database, read again from the rows.
FireAdvance(s) ==
  /\ <<"advance", s>> \in timers
  /\ IF job[s] = "finished" \/ status[s] = "done"
       THEN /\ SettleGhost(s)
            /\ Apply(s, Settled(s), {<<"advance", s>>})
       ELSE /\ timers' = timers \ {<<"advance", s>>}
            /\ fails' = [fails EXCEPT !["advance"][s] = 0]
            /\ UNCHANGED <<status, count, counted, job, halfway, starts, settles>>
  /\ UNCHANGED <<wokenBy, callbacks, dead, effects, failures, crashes>>

(***************************************************************************)
(* Failures, kills, repair and replay.                                     *)
(***************************************************************************)

\* The transition of a callback rolls back. A step that has an advance timer
\* keeps it as it is, a dead letter stays dead, and any other step gets a timer
\* with one failure. A kill before the record is CrashAll.
FailCallback(s) ==
  /\ s \in callbacks
  /\ failures < MaxFailures
  /\ failures' = failures + 1
  /\ callbacks' = callbacks \ {s}
  /\ IF <<"advance", s>> \in timers \cup dead
       THEN UNCHANGED <<timers, fails>>
       ELSE /\ timers' = timers \cup {<<"advance", s>>}
            /\ fails' = [fails EXCEPT !["advance"][s] = 1]
  /\ UNCHANGED <<wokenBy, status, count, counted, job, halfway, dead, starts, settles, effects, crashes>>

\* A timer's transaction rolls back: the row stays with one more attempt, or
\* becomes a dead letter.
FailTimer(k) ==
  /\ k \in timers
  /\ failures < MaxFailures
  /\ failures' = failures + 1
  /\ IF fails[k[1]][k[2]] >= MaxRetries
       THEN /\ dead' = dead \cup {k}
            /\ timers' = timers \ {k}
            /\ fails' = [fails EXCEPT ![k[1]][k[2]] = 0]
       ELSE /\ fails' = [fails EXCEPT ![k[1]][k[2]] = @ + 1]
            /\ UNCHANGED <<timers, dead>>
  /\ UNCHANGED <<wokenBy, status, count, counted, job, callbacks, halfway, starts, settles,
                 effects, crashes>>

\* An engine process is killed: what only it knew is gone.
CrashAll ==
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ callbacks' = {}
  /\ halfway' = {}
  /\ UNCHANGED <<wokenBy, status, count, counted, job, timers, dead, fails, starts, settles,
                 effects, failures>>

\* The slow repair sweep. A step whose job run ended, with no timer and no dead
\* letter for it, is reported again. A step with an outcome that no transition
\* counted gets an advance timer; no action of this model leaves one. The grace
\* period is not a promise: a slow process may still run the callback, so a
\* step's transition can run twice.
Sweep(s) ==
  /\ SweepRepairs
  /\ ~counted[s] /\ s \notin callbacks
  /\ <<"advance", s>> \notin timers \cup dead
  /\ \/ /\ status[s] = "done"
        /\ timers' = timers \cup {<<"advance", s>>}
        /\ UNCHANGED callbacks
     \/ /\ status[s] = "started" /\ job[s] = "finished"
        /\ callbacks' = callbacks \cup {s}
        /\ UNCHANGED timers
  /\ UNCHANGED <<wokenBy, status, count, counted, job, halfway, dead, fails, starts,
                 settles, effects, failures, crashes>>

\* An operator replays a dead letter.
Replay(k) ==
  /\ k \in dead
  /\ dead' = dead \ {k}
  /\ timers' = timers \cup {k}
  /\ UNCHANGED <<wokenBy, status, count, counted, job, callbacks, halfway, fails, starts, settles,
                 effects, failures, crashes>>

Next ==
  \/ \E s \in Steps : FinishJob(s) \/ Callback(s) \/ FailCallback(s) \/ Sweep(s) \/ FireAdvance(s)
  \/ \E s \in Waits : FireWake(s)
  \/ \E c \in Steps : StartHalfway(c)
  \/ \E k \in TimerKeys : FailTimer(k) \/ Replay(k)
  \/ \E e \in Envs : EventArrives(e)
  \/ CrashAll

Fairness ==
  /\ \A s \in Steps : WF_vars(FinishJob(s)) /\ WF_vars(Callback(s)) /\ WF_vars(Sweep(s))
                      /\ WF_vars(FireAdvance(s)) /\ WF_vars(StartHalfway(s))
  /\ \A s \in Waits : WF_vars(FireWake(s))
  /\ \A k \in TimerKeys : WF_vars(Replay(k))

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

TypeOK ==
  /\ status \in [Steps -> {"blocked", "started", "done"}]
  /\ count \in [Steps -> 0..3]
  /\ counted \in [Steps -> BOOLEAN]
  /\ job \in [Steps -> {"none", "enqueued", "finished"}]
  /\ callbacks \subseteq Steps
  /\ halfway \subseteq Steps
  /\ timers \subseteq TimerKeys
  /\ dead \subseteq TimerKeys
  /\ fails \in [Kinds -> [Steps -> 0..(MaxRetries + 1)]]
  /\ wokenBy \in Envs \cup {"nobody"}

ChildStartsOnce == \A s \in Steps : starts[s] <= 1

DependenciesFirst ==
  \A s \in Steps : status[s] # "blocked" => \A p \in Parents[s] : status[p] = "done"

OutcomeWrittenOnce == \A s \in Steps : settles[s] <= 1

TimerEffectOnce == \A s \in Steps : effects[s] <= 1

\* An event never ends a wait outside the environment of the step that emitted it.
\* A timer ends a wait without an event, so it leaves wokenBy alone.
EventStaysInEnvironment == wokenBy \in {"nobody", WaitEnv}

\* A key is a timer or a dead letter, never both.
OneHome == timers \cap dead = {}

\* No progression is lost: kills and failures delay the run, never end it short.
EventuallyDone == <>[](\A s \in Steps : status[s] = "done" /\ counted[s])

=============================================================================
