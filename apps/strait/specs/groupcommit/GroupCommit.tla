---------------------------- MODULE GroupCommit -----------------------------
(***************************************************************************)
(* Calls that arrive together are carried out by one statement. No         *)
(* goroutine of its own runs the statements: the first caller of a batch   *)
(* leads it, waits for its turn, runs it, and gives the turn to the batch  *)
(* that has waited longest. A statement can answer, fail, panic or answer  *)
(* too few items.                                                          *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Callers,    \* each adds one item
    MaxBatch,   \* most items of one statement
    Deferred,   \* the turn is passed on also after a panic
    TurnFirst,  \* a batch that has its turn takes no more callers
    OldestNext, \* the batch that has waited longest goes next
    OwnAnswer   \* a caller reads the answer at its own place in the batch

ASSUME {Deferred, TurnFirst, OldestNext, OwnAnswer} \subseteq BOOLEAN /\ MaxBatch > 0

VARIABLES
    at,         \* per caller: "new", "waits", "answered", "failed" or "left"
    batches,    \* every batch made: its items in order, and its state, see States
    waiting,    \* numbers of the batches that wait, in order
    running,    \* Group.running
    got         \* per caller, the item its answer is for

vars == <<at, batches, waiting, running, got>>

None == "none"
\* "turn": the statement may start. "runs": it is under way with the items in sent.
\* "passing": it is over, the turn is not given on yet. "done": its callers have their answers.
States == {"waits", "turn", "runs", "passing", "done", "stuck"}

Init ==
    /\ at = [c \in Callers |-> "new"] /\ got = [c \in Callers |-> None]
    /\ batches = <<>> /\ waiting = <<>> /\ running = FALSE

\* The context of the caller ended before it joined.
Leave(c) ==
    /\ at[c] = "new" /\ at' = [at EXCEPT ![c] = "left"]
    /\ UNCHANGED <<batches, waiting, running, got>>

\* Group.join. Without TurnFirst the batch that runs still takes callers.
Open ==
    IF waiting # <<>> THEN {waiting[Len(waiting)]}
    ELSE IF TurnFirst THEN {} ELSE {i \in 1..Len(batches) : batches[i].state \in {"turn", "runs"}}

Join(c) ==
    /\ at[c] = "new" /\ at' = [at EXCEPT ![c] = "waits"]
    /\ LET room == {i \in Open : Len(batches[i].items) < MaxBatch}
           n == Len(batches) + 1
           new == [items |-> <<c>>, sent |-> <<>>, ok |-> FALSE, state |-> IF running THEN "waits" ELSE "turn"]
       IN IF room # {}
          THEN /\ \E i \in room : batches' = [batches EXCEPT ![i].items = Append(@, c)]
               /\ UNCHANGED <<waiting, running>>
          ELSE /\ batches' = Append(batches, new)
               /\ waiting' = IF running THEN Append(waiting, n) ELSE waiting
               /\ running' = TRUE
    /\ UNCHANGED got

\* Group.run, of the first caller
Start(i) ==
    /\ batches[i].state = "turn"
    /\ batches' = [batches EXCEPT ![i].state = "runs", ![i].sent = batches[i].items]
    /\ UNCHANGED <<at, waiting, running, got>>

\* The statement answers every item, or the batch has no answer: an error, a panic, the time limit, or
\* fewer answers than items.
Return(i) ==
    /\ batches[i].state = "runs"
    /\ \E ok \in BOOLEAN, panic \in BOOLEAN :
        /\ ~(ok /\ panic)
        /\ batches' = [batches EXCEPT ![i].ok = ok, ![i].state = IF panic /\ ~Deferred THEN "stuck" ELSE "passing"]
    /\ UNCHANGED <<at, waiting, running, got>>

\* Group.next, then the end of the batch
Pass(i) ==
    /\ batches[i].state = "passing"
    /\ IF waiting = <<>>
       THEN /\ running' = FALSE /\ UNCHANGED waiting
            /\ batches' = [batches EXCEPT ![i].state = "done"]
       ELSE LET k == IF OldestNext THEN 1 ELSE Len(waiting)
            IN /\ waiting' = SubSeq(waiting, 1, k - 1) \o SubSeq(waiting, k + 1, Len(waiting))
               /\ batches' = [batches EXCEPT ![i].state = "done", ![waiting[k]].state = "turn"]
               /\ UNCHANGED running
    /\ UNCHANGED <<at, got>>

PlaceOf(i, c) == CHOOSE k \in 1..Len(batches[i].items) : batches[i].items[k] = c
In(i, c) == \E k \in 1..Len(batches[i].items) : batches[i].items[k] = c

Answer(c) ==
    /\ at[c] = "waits"
    /\ \E i \in 1..Len(batches) :
        /\ In(i, c) /\ batches[i].state = "done"
        /\ LET place == IF OwnAnswer THEN PlaceOf(i, c) ELSE 1
               has == batches[i].ok /\ place <= Len(batches[i].sent)
           IN /\ at' = [at EXCEPT ![c] = IF has THEN "answered" ELSE "failed"]
              /\ got' = [got EXCEPT ![c] = IF has THEN batches[i].sent[place] ELSE None]
    /\ UNCHANGED <<batches, waiting, running>>

Next ==
    \/ \E c \in Callers : Leave(c) \/ Join(c) \/ Answer(c)
    \/ \E i \in 1..Len(batches) : Start(i) \/ Return(i) \/ Pass(i)

\* The time limit of a statement ends it, so each of these steps comes.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A c \in Callers : WF_vars(Answer(c))
    /\ \A i \in 1..Cardinality(Callers) : WF_vars(i <= Len(batches) /\ (Start(i) \/ Return(i) \/ Pass(i)))

-------------------------------------------------------------------------------
TypeOK ==
    /\ at \in [Callers -> {"new", "waits", "answered", "failed", "left"}]
    /\ running \in BOOLEAN /\ got \in [Callers -> Callers \cup {None}]
    /\ \A i \in 1..Len(batches) : batches[i].state \in States

Count(seq, c) == Cardinality({k \in 1..Len(seq) : seq[k] = c})

\* An item is in one batch, and its statement has it once it starts.
InOneBatch ==
    /\ \A c \in Callers :
        Cardinality({i \in 1..Len(batches) : In(i, c)}) = IF at[c] \in {"new", "left"} THEN 0 ELSE 1
    /\ \A i \in 1..Len(batches) : \A c \in Callers : Count(batches[i].items, c) <= 1
    /\ \A i \in 1..Len(batches) : batches[i].state \notin {"waits", "turn"} => batches[i].sent = batches[i].items

\* An answer is the one of the caller's own item.
AnswerIsOwn == \A c \in Callers : at[c] = "answered" => got[c] = c

OneStatement == Cardinality({i \in 1..Len(batches) : batches[i].state \in {"turn", "runs", "passing"}}) <= 1

BatchIsBounded == \A i \in 1..Len(batches) : Len(batches[i].items) <= MaxBatch

\* Statements run in the order their batches were made.
InOrder ==
    \A i, j \in 1..Len(batches) : i < j /\ batches[j].state # "waits" => batches[i].state # "waits"

\* Nobody waits for ever, also behind a batch that failed.
EveryCallerReturns == \A c \in Callers : at[c] = "waits" ~> at[c] \in {"answered", "failed"}
===============================================================================
