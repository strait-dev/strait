---------------------------- MODULE GroupCommit -----------------------------
(***************************************************************************)
(* Calls that arrive together are carried out by one statement. No         *)
(* goroutine of its own runs the statements: the first caller of a batch   *)
(* leads it, waits for its turn, runs it, and gives the turn to the batch  *)
(* that has waited longest. A statement can answer, fail, panic or answer  *)
(* too few items. An item can also be refused on its own, as the save of a *)
(* step whose claim is gone is, and two callers can send the same item.    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Callers,    \* each adds one item
    MaxBatch,   \* most items of one statement
    Deferred,   \* the turn is passed on also after a panic
    TurnFirst,  \* a batch that has its turn takes no more callers
    OldestNext, \* the batch that has waited longest goes next
    OwnAnswer,  \* a caller reads the answer at its own place in the batch
    Refused,    \* callers whose item the statement refuses
    Twins,      \* callers that send one item twice, after a lost reply
    Faults,     \* TRUE: a statement can fail, panic, or lose its answer after the commit
    RefuseAlone, \* a refusal is an answer of the statement; FALSE: it is an error of the whole statement
    OneCommit,  \* the items of a batch commit together
    ReadSaved,  \* an item that is saved already is answered with the saved row
    MaxSteps,   \* runs.max_steps: the most rows of the journal; every item is a new row of one run
    OneSnapshot \* the code today: each save of a statement is judged against the journal before it

ASSUME {Deferred, TurnFirst, OldestNext, OwnAnswer, Faults, RefuseAlone, OneCommit, ReadSaved} \subseteq BOOLEAN /\ MaxBatch > 0

VARIABLES
    at,         \* per caller: "new", "waits", "answered", "failed" or "left"
    batches,    \* every batch made: its items in order, and its state, see States
    waiting,    \* numbers of the batches that wait, in order
    running,    \* Group.running
    got,        \* per caller, the caller whose item its answer holds, or "refused"
    table,      \* per item, the caller whose row is saved
    over        \* callers refused with too_many_steps

vars == <<at, batches, waiting, running, got, table, over>>
Item(c) == IF c \in Twins THEN "twin" ELSE c
Items == {Item(c) : c \in Callers}

None == "none"
\* "turn": the statement may start. "runs": it is under way with the items in sent.
\* "passing": it is over, the turn is not given on yet. "done": its callers have their answers.
States == {"waits", "turn", "runs", "passing", "done", "stuck"}

Init ==
    /\ at = [c \in Callers |-> "new"] /\ got = [c \in Callers |-> None]
    /\ batches = <<>> /\ waiting = <<>> /\ running = FALSE /\ table = [k \in Items |-> None]
    /\ over = {}

\* The context of the caller ended before it joined.
Leave(c) ==
    /\ at[c] = "new" /\ at' = [at EXCEPT ![c] = "left"]
    /\ UNCHANGED <<batches, waiting, running, got, table, over>>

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
    /\ UNCHANGED <<got, table, over>>

\* Group.run, of the first caller
Start(i) ==
    /\ batches[i].state = "turn"
    /\ batches' = [batches EXCEPT ![i].state = "runs", ![i].sent = batches[i].items]
    /\ UNCHANGED <<at, waiting, running, got, table, over>>

Sent(i) == batches[i].sent
\* workflowSaveSQL, judged: a save with a new row is refused when the journal would pass max_steps. The code
\* counts the journal as it was before the statement for every save in it (OneSnapshot); the fix counts
\* the new rows of the saves before it in the statement too.
Fresh(i, x) == Sent(i)[x] \notin Refused /\ table[Item(Sent(i)[x])] = None
Before == Cardinality({k \in Items : table[k] # None})
Earlier(i, x) == Cardinality({Item(Sent(i)[y]) : y \in {y \in 1..(x - 1) : Fresh(i, y)}} \ {Item(Sent(i)[x])})
Over(i, x) == Fresh(i, x) /\ Before + (IF OneSnapshot THEN 0 ELSE Earlier(i, x)) + 1 > MaxSteps
\* The refusals of the first n items, which commit with them.
OverIn(i, n) == {Sent(i)[x] : x \in {x \in 1..n : Over(i, x)}}

\* The rows after the first n items of the batch commit. The first save of an item stays.
RowsAfter(i, n) ==
    [k \in Items |->
        LET mine == {x \in 1..n : Item(Sent(i)[x]) = k /\ Sent(i)[x] \notin Refused /\ ~Over(i, x)}
        IN IF table[k] # None \/ mine = {} THEN table[k] ELSE Sent(i)[CHOOSE x \in mine : \A y \in mine : x <= y]]

\* The statement answers every item, or the batch has no answer: an error, a panic, the time limit, or
\* fewer answers than items. Without an answer the commit may have happened or not.
Return(i) ==
    /\ batches[i].state = "runs"
    /\ LET whole == RefuseAlone \/ \A x \in 1..Len(Sent(i)) : Sent(i)[x] \notin Refused
           full == Len(Sent(i))
       IN \E ok \in BOOLEAN, panic \in BOOLEAN, n \in 0..full :
        /\ ~(ok /\ panic) /\ (ok => n = full) /\ (OneCommit => n \in {0, full})
        /\ ~Faults => ok = whole /\ ~panic
        /\ ~whole => ~ok /\ n = 0
        /\ table' = RowsAfter(i, n)
        /\ over' = over \cup OverIn(i, n)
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
    /\ UNCHANGED <<at, got, table, over>>

PlaceOf(i, c) == CHOOSE k \in 1..Len(batches[i].items) : batches[i].items[k] = c
In(i, c) == \E k \in 1..Len(batches[i].items) : batches[i].items[k] = c

Answer(c) ==
    /\ at[c] = "waits"
    /\ \E i \in 1..Len(batches) :
        /\ In(i, c) /\ batches[i].state = "done"
        /\ LET place == IF OwnAnswer THEN PlaceOf(i, c) ELSE 1
               has == batches[i].ok /\ place <= Len(batches[i].sent)
           IN /\ at' = [at EXCEPT ![c] = IF has THEN "answered" ELSE "failed"]
              /\ got' = [got EXCEPT ![c] =
                  IF ~has THEN None
                  ELSE IF batches[i].sent[place] \in Refused \cup over THEN "refused"
                  ELSE IF ReadSaved THEN table[Item(batches[i].sent[place])] ELSE batches[i].sent[place]]
    /\ UNCHANGED <<batches, waiting, running, table, over>>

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
    /\ running \in BOOLEAN /\ got \in [Callers -> Callers \cup {None, "refused"}]
    /\ \A i \in 1..Len(batches) : batches[i].state \in States

Count(seq, c) == Cardinality({k \in 1..Len(seq) : seq[k] = c})

\* An item is in one batch, and its statement has it once it starts.
InOneBatch ==
    /\ \A c \in Callers :
        Cardinality({i \in 1..Len(batches) : In(i, c)}) = IF at[c] \in {"new", "left"} THEN 0 ELSE 1
    /\ \A i \in 1..Len(batches) : \A c \in Callers : Count(batches[i].items, c) <= 1
    /\ \A i \in 1..Len(batches) : batches[i].state \notin {"waits", "turn"} => batches[i].sent = batches[i].items

\* An answer is the one of the caller's own item.
AnswerIsOwn == \A c \in Callers : at[c] = "answered" =>
    IF c \in Refused \cup over THEN got[c] = "refused" ELSE got[c] \in Callers /\ Item(got[c]) = Item(c)

\* An answer names the row that is saved, also for an item sent twice.
AnswerIsSaved == \A c \in Callers : at[c] = "answered" /\ c \notin Refused \cup over => got[c] = table[Item(c)]

\* A refused item does not fail the others: with no fault, every caller that joined has an answer.
RefusalIsAlone == ~Faults => \A c \in Callers : at[c] # "failed"

\* A batch saves all of its items that are not refused, or none of them.
AllOrNone == \A i \in 1..Len(batches) :
    LET mine == {c \in Callers : In(i, c) /\ c \notin Refused \cup over}
        saved == {c \in mine : table[Item(c)] # None}
    IN batches[i].state \in {"passing", "done"} => saved = mine \/ (mine \ Twins) \cap saved = {}

OneStatement == Cardinality({i \in 1..Len(batches) : batches[i].state \in {"turn", "runs", "passing"}}) <= 1

\* The journal of a run never holds more than max_steps rows.
StepsBounded == Cardinality({k \in Items : table[k] # None}) <= MaxSteps

BatchIsBounded == \A i \in 1..Len(batches) : Len(batches[i].items) <= MaxBatch

\* Statements run in the order their batches were made.
InOrder ==
    \A i, j \in 1..Len(batches) : i < j /\ batches[j].state # "waits" => batches[i].state # "waits"

\* Nobody waits for ever, also behind a batch that failed.
EveryCallerReturns == \A c \in Callers : at[c] = "waits" ~> at[c] \in {"answered", "failed"}
===============================================================================
