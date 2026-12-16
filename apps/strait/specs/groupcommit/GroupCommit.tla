---------------------------- MODULE GroupCommit -----------------------------
(***************************************************************************)
(* Calls that arrive together are carried out by one statement. No         *)
(* goroutine of its own runs the statements: callers wait in a bounded     *)
(* queue, and the oldest leads the next batch. After a batch of more than  *)
(* one item the leader waits out a short gap, so more saves share the next *)
(* commit, then takes its batch from the queue: the projects take turns,   *)
(* and the batch stops at MaxBatch items or MaxBytes. A statement can      *)
(* answer, fail, panic or answer too few items. An item can also be        *)
(* refused on its own, as the save of a step whose claim is gone is, and   *)
(* two callers can send the same item.                                     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Callers,    \* each adds one item
    MaxBatch,   \* most items of one statement
    Deferred,   \* the turn is passed on also after a panic
    TurnFirst,  \* a batch that has its turn takes no more callers
    OldestNext, \* a batch is formed from the items that have waited longest
    OwnAnswer,  \* a caller reads the answer at its own place in the batch
    Refused,    \* callers whose item the statement refuses
    Twins,      \* callers that send one item twice, after a lost reply
    Faults,     \* TRUE: a statement can fail, panic, or lose its answer after the commit
    RefuseAlone, \* a refusal is an answer of the statement; FALSE: it is an error of the whole statement
    OneCommit,  \* the items of a batch commit together
    ReadSaved,  \* an item that is saved already is answered with the saved row
    MaxSteps,   \* runs.max_steps: the most rows of the journal; every item is a new row of one run
    OneSnapshot, \* the code today: each save of a statement is judged against the journal before it
    Other,      \* callers of a second project; the others are of the first
    Turns,      \* a batch takes its items by turns of the projects; FALSE: oldest first, whatever the project
    Big,        \* callers whose item has 2 bytes; every other item has 1
    MaxBytes,   \* most bytes of a batch of more than one item
    ByBytes,    \* a batch stops before MaxBytes; FALSE: only MaxBatch bounds it
    MaxQueue,   \* most items that wait for a batch
    Bounded,    \* a caller that finds the queue full is answered busy; FALSE: it always waits
    GapAfterGroup, \* only a batch of more than one item is followed by the gap; FALSE: every batch
    MaxShare,   \* most items of one project in the queue (MaxKeyQueue)
    Shares,     \* a project over MaxShare is answered busy; FALSE: only the whole queue is bounded
    GapEnds     \* the gap ends with its time, the context of the leader or a full batch; FALSE: only a full batch ends it

ASSUME {Deferred, TurnFirst, OldestNext, OwnAnswer, Faults, RefuseAlone, OneCommit, ReadSaved, Turns, ByBytes, Bounded,
        GapAfterGroup, GapEnds, Shares} \subseteq BOOLEAN /\ MaxBatch > 0 /\ MaxQueue > 0 /\ MaxShare > 0

VARIABLES
    at,         \* per caller: "new", "waits", "answered", "failed", "left" or "busy"
    queue,      \* Group.queue: the callers that wait for a batch, oldest first
    batches,    \* every batch made, see States
    running,    \* Group.running: a leader forms or runs a statement
    lead,       \* the oldest caller of the queue leads the next batch and has not formed it yet
    gap,        \* "none", or the gap of the leader: "waits" or "over"
    last,       \* Group.lastSize: the items of the batch that started last, 0 before the first
    got,        \* per caller, the caller whose item its answer holds, or "refused"
    table,      \* per item, the caller whose row is saved
    over,       \* callers refused with too_many_steps
    refused     \* each busy answer: the caller, the items of its project and the most of any project in the queue

vars == <<at, queue, batches, running, lead, gap, last, got, table, over, refused>>
Item(c) == IF c \in Twins THEN "twin" ELSE c
Items == {Item(c) : c \in Callers}
Project(c) == IF c \in Other THEN "q" ELSE "p"
Size(c) == IF c \in Big THEN 2 ELSE 1

None == "none"
\* "runs": the statement is under way with the items in sent. "passing": it is over, the turn is not given on yet.
\* "done": its callers have their answers. "stuck": a panic without the deferred pass.
States == {"runs", "passing", "done", "stuck"}

Range(s) == {s[k] : k \in DOMAIN s}
Reverse(s) == [k \in 1..Len(s) |-> s[Len(s) - k + 1]]
PosIn(s, x) == CHOOSE k \in 1..Len(s) : s[k] = x
Count(seq, c) == Cardinality({k \in 1..Len(seq) : seq[k] = c})
CountOf(seq, p) == Cardinality({k \in 1..Len(seq) : Project(seq[k]) = p})
Bytes(seq) == Len(seq) + Cardinality({k \in 1..Len(seq) : seq[k] \in Big})

Init ==
    /\ at = [c \in Callers |-> "new"] /\ got = [c \in Callers |-> None]
    /\ queue = <<>> /\ batches = <<>> /\ running = FALSE /\ lead = FALSE /\ gap = None /\ last = 0
    /\ table = [k \in Items |-> None] /\ over = {} /\ refused = {}

\* Group.lead: the gap follows a batch of more than one item (GapAfterGroup), so a lone save after a quiet moment
\* goes at once.
GapFor(size) == IF GapAfterGroup THEN size > 1 ELSE size > 0

\* The context of the caller ended before it joined.
Leave(c) ==
    /\ at[c] = "new" /\ at' = [at EXCEPT ![c] = "left"]
    /\ UNCHANGED <<refused, queue, batches, running, lead, gap, last, got, table, over>>

\* Group.join, the queue is full: ErrBusy, which the Saver answers rate_limited with a retry delay.
Mine(c) == CountOf(queue, Project(c))
Most == IF queue = <<>> THEN 0 ELSE CHOOSE n \in {CountOf(queue, Project(x)) : x \in Range(queue)} :
    \A x \in Range(queue) : CountOf(queue, Project(x)) <= n
Full(c) == Bounded /\ running /\ (Len(queue) >= MaxQueue \/ (Shares /\ Mine(c) >= MaxShare))

Busy(c) ==
    /\ at[c] = "new" /\ Full(c)
    /\ at' = [at EXCEPT ![c] = "busy"]
    /\ refused' = refused \cup {[who |-> c, mine |-> Mine(c), most |-> Most]}
    /\ UNCHANGED <<queue, batches, running, lead, gap, last, got, table, over>>

\* Group.join: the caller waits in the queue; with no statement under way it leads the next one. Without TurnFirst
\* it may also join the statement under way.
Join(c) ==
    /\ at[c] = "new" /\ ~Full(c)
    /\ at' = [at EXCEPT ![c] = "waits"]
    /\ \/ /\ queue' = Append(queue, c)
          /\ IF running THEN UNCHANGED <<running, lead, gap>>
             ELSE running' = TRUE /\ lead' = TRUE /\ gap' = IF GapFor(last) THEN "waits" ELSE None
          /\ UNCHANGED batches
       \/ /\ ~TurnFirst
          /\ \E i \in 1..Len(batches) :
                /\ batches[i].state = "runs" /\ Len(batches[i].items) < MaxBatch
                /\ batches' = [batches EXCEPT ![i].items = Append(@, c)]
          /\ UNCHANGED <<queue, running, lead, gap>>
    /\ UNCHANGED <<refused, last, got, table, over>>

\* Group.waitGap: the timer, the context of the leader, or a queue that fills a batch ends it. Without GapEnds only a
\* full batch does.
EndGap ==
    /\ lead /\ gap = "waits"
    /\ GapEnds \/ Len(queue) >= MaxBatch \/ (ByBytes /\ Bytes(queue) >= MaxBytes)
    /\ gap' = "over"
    /\ UNCHANGED <<refused, at, queue, batches, running, lead, last, got, table, over>>

\* Group.take. The projects take turns, in the order of their oldest item: the first item of each, then the second
\* of each, and so on. The batch stops at MaxBatch items, and before an item that would pass MaxBytes; its first item
\* always goes, also alone over MaxBytes.
Order == IF OldestNext THEN queue ELSE Reverse(queue)
Rank(x) == Cardinality({k \in 1..(PosIn(Order, x) - 1) : Project(Order[k]) = Project(x)})
Before(y, x) ==
    IF Turns THEN Rank(y) < Rank(x) \/ (Rank(y) = Rank(x) /\ Project(y) = Project(Order[1]) /\ Project(x) # Project(y))
    ELSE PosIn(Order, y) < PosIn(Order, x)
TurnOrder == [k \in 1..Len(Order) |-> CHOOSE x \in Range(Order) : Cardinality({y \in Range(Order) : Before(y, x)}) = k - 1]
Fits(n) == n <= MaxBatch /\ (n = 1 \/ ~ByBytes \/ Bytes(SubSeq(TurnOrder, 1, n)) <= MaxBytes)
Taken == SubSeq(TurnOrder, 1, CHOOSE n \in 1..Len(queue) : Fits(n) /\ (n = Len(queue) \/ ~Fits(n + 1)))

\* Group.form, then Group.run of the leader. The batch takes its items from the queue when its statement starts.
Form ==
    /\ lead /\ gap # "waits" /\ queue # <<>>
    /\ LET b == Taken
       IN /\ batches' = Append(batches, [items |-> b, sent |-> b, ok |-> FALSE, state |-> "runs",
                gapped |-> gap = "over", after |-> last, oldest |-> queue[1], left |-> Range(queue) \ Range(b)])
          /\ queue' = SelectSeq(queue, LAMBDA x : x \notin Range(b))
          /\ last' = Len(b)
    /\ lead' = FALSE /\ gap' = None
    /\ UNCHANGED <<refused, at, running, got, table, over>>

Sent(i) == batches[i].sent
\* workflowSaveSQL, judged: a save with a new row is refused when the journal would pass max_steps. The code
\* counts the journal as it was before the statement for every save in it (OneSnapshot); the fix counts
\* the new rows of the saves before it in the statement too.
Fresh(i, x) == Sent(i)[x] \notin Refused /\ table[Item(Sent(i)[x])] = None
Before0 == Cardinality({k \in Items : table[k] # None})
Earlier(i, x) == Cardinality({Item(Sent(i)[y]) : y \in {y \in 1..(x - 1) : Fresh(i, y)}} \ {Item(Sent(i)[x])})
Over(i, x) == Fresh(i, x) /\ Before0 + (IF OneSnapshot THEN 0 ELSE Earlier(i, x)) + 1 > MaxSteps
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
    /\ UNCHANGED <<refused, at, queue, running, lead, gap, last, got>>

\* Group.next, deferred in Group.lead, then the wake of the callers of the batch: the oldest caller of the queue leads
\* the next batch, after the gap when this batch had more than one item.
Pass(i) ==
    /\ batches[i].state = "passing"
    /\ batches' = [batches EXCEPT ![i].state = "done"]
    /\ IF queue = <<>>
       THEN running' = FALSE /\ UNCHANGED <<lead, gap>>
       ELSE lead' = TRUE /\ gap' = (IF GapFor(last) THEN "waits" ELSE None) /\ UNCHANGED running
    /\ UNCHANGED <<refused, at, queue, last, got, table, over>>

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
    /\ UNCHANGED <<refused, queue, batches, running, lead, gap, last, table, over>>

Next ==
    \/ \E c \in Callers : Leave(c) \/ Busy(c) \/ Join(c) \/ Answer(c)
    \/ EndGap \/ Form
    \/ \E i \in 1..Len(batches) : Return(i) \/ Pass(i)

\* The time limit of a statement ends it, and the timer of the gap fires, so each of these steps comes.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A c \in Callers : WF_vars(Answer(c))
    /\ WF_vars(EndGap) /\ WF_vars(Form)
    /\ \A i \in 1..Cardinality(Callers) : WF_vars(i <= Len(batches) /\ (Return(i) \/ Pass(i)))

-------------------------------------------------------------------------------
TypeOK ==
    /\ at \in [Callers -> {"new", "waits", "answered", "failed", "left", "busy"}]
    /\ running \in BOOLEAN /\ lead \in BOOLEAN /\ gap \in {None, "waits", "over"}
    /\ got \in [Callers -> Callers \cup {None, "refused"}]
    /\ \A i \in 1..Len(batches) : batches[i].state \in States

\* An item is in the queue or in one batch, once, and its statement has it once it starts.
InOneBatch ==
    /\ \A c \in Callers :
        Count(queue, c) + Cardinality({i \in 1..Len(batches) : In(i, c)}) = IF at[c] \in {"new", "left", "busy"} THEN 0 ELSE 1
    /\ \A i \in 1..Len(batches) : \A c \in Callers : Count(batches[i].items, c) <= 1
    /\ \A i \in 1..Len(batches) : batches[i].sent = batches[i].items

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

\* One statement is under way at a time, and no leader forms another meanwhile.
OneStatement ==
    LET under == {i \in 1..Len(batches) : batches[i].state \in {"runs", "passing", "stuck"}}
    IN Cardinality(under) <= 1 /\ (lead => under = {}) /\ (running <=> lead \/ under # {})

\* The journal of a run never holds more than max_steps rows.
StepsBounded == Cardinality({k \in Items : table[k] # None}) <= MaxSteps

BatchIsBounded == \A i \in 1..Len(batches) : Len(batches[i].items) <= MaxBatch

\* A batch of more than one item has at most MaxBytes: one large save does not hold back many small ones.
BytesBounded == \A i \in 1..Len(batches) : Len(batches[i].items) = 1 \/ Bytes(batches[i].items) <= MaxBytes

\* Every batch takes the item that has waited longest, so no item waits behind newer ones for ever.
InOrder == \A i \in 1..Len(batches) : batches[i].oldest \in Range(batches[i].items)

\* One project's saves cannot fill the batch of another: a project with an item left out has at most one item
\* fewer in the batch than any other project.
FairTurns == \A i \in 1..Len(batches) : \A x \in batches[i].left : \A y \in Range(batches[i].items) :
    CountOf(batches[i].items, Project(y)) <= CountOf(batches[i].items, Project(x)) + 1

\* The queue has a limit, and a caller over it is answered busy and saves nothing.
QueueBounded == Len(queue) <= MaxQueue

\* One project cannot starve another: a caller is answered busy only when its own project holds its share of the
\* queue, or when the queue is full and no project in it holds more than its share.
NoStarving == \A r \in refused : r.mine >= MaxShare \/ r.most <= MaxShare

\* A batch waits out the gap only after a batch of more than one item: a lone save after a quiet moment goes at once.
LoneGoesAtOnce == \A i \in 1..Len(batches) : batches[i].gapped => batches[i].after > 1

\* Nobody waits for ever, also behind a batch that failed or a gap.
EveryCallerReturns == \A c \in Callers : at[c] = "waits" ~> at[c] \in {"answered", "failed"}
===============================================================================
