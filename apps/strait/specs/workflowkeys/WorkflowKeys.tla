---------------------------- MODULE WorkflowKeys ----------------------------
\* The keys of the steps of a workflow run with branches inside branches: step.all and step.select
\* groups nested in each other, steps and groups with the same name, and branches that run in any order
\* while calls die and replay. Design model of P5, written before the code. A key is the branch path,
\* the name and the counter of section 4 of the protocol; the hash of them is left out.
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
  Prog,          \* the code of the run: a list of steps and groups, see Nested
  MaxCalls,
  \* The rules. Each Broken configuration turns one off.
  BranchCounters, \* the counters of names live in each branch; FALSE: one counter for the run
  GroupCounter,  \* a segment of the path has the counter of its group in its branch
  ItemLabels     \* the label of a branch is its item; FALSE: the order in which the branches started

Step(n) == [k |-> "step", n |-> n, labels |-> <<>>, body |-> <<>>]
Group(n, labels, body) == [k |-> "group", n |-> n, labels |-> labels, body |-> body]

\* A branch is named by where it is in the code: a list of <<item, label index>>, <<>> for the run.
Parent(c) == SubSeq(c, 1, Len(c) - 1)
ItemOf(c) == c[Len(c)][1]
RECURSIVE Code(_)
Code(b) == IF b = <<>> THEN Prog ELSE Code(Parent(b))[ItemOf(b)].body
GroupsOf(b) == {i \in 1..Len(Code(b)) : Code(b)[i].k = "group"}
Kids(b, i) == {Append(b, <<i, j>>) : j \in 1..Len(Code(b)[i].labels)}
RECURSIVE Under(_)
Under(b) == {b} \cup UNION {Under(c) : c \in UNION {Kids(b, i) : i \in GroupsOf(b)}}
Branches == Under(<<>>)
\* A step or a group of the code is named by its branch and its item.
Items(kind) == UNION {{<<b, i>> : i \in {i \in 1..Len(Code(b)) : Code(b)[i].k = kind}} : b \in Branches}
Steps == Items("step")
Groups == Items("group")
Names == {Code(b)[i].n : <<b, i>> \in Steps \cup Groups}
Counted == {"step", "group"} \X Names
Owner(b) == IF BranchCounters THEN b ELSE <<>>

VARIABLES
  calls, live,
  pc,      \* branch -> its next item; 0: not started; past its end: done
  ctr,     \* owner -> <<kind, name>> -> the next counter
  gnum,    \* group -> its counter in its branch, -1 before the branch reached it
  path,    \* branch -> its path: a list of <<group name, group counter, label>>
  keyOf    \* step -> every key a call ever gave it

vars == <<calls, live, pc, ctr, gnum, path, keyOf>>

Init ==
  /\ calls = 0 /\ live = FALSE /\ pc = [b \in Branches |-> 0]
  /\ ctr = [b \in Branches |-> [c \in Counted |-> 0]] /\ gnum = [g \in Groups |-> -1]
  /\ path = [b \in Branches |-> <<>>] /\ keyOf = [s \in Steps |-> {}]

\* A call starts the code from its beginning. Counters and paths live in the memory of the call.
Call ==
  /\ ~live /\ calls < MaxCalls /\ calls' = calls + 1 /\ live' = TRUE
  /\ pc' = [b \in Branches |-> IF b = <<>> THEN 1 ELSE 0]
  /\ ctr' = [b \in Branches |-> [c \in Counted |-> 0]] /\ gnum' = [g \in Groups |-> -1]
  /\ path' = [b \in Branches |-> <<>>]
  /\ UNCHANGED keyOf

Running(b) == live /\ pc[b] >= 1 /\ pc[b] <= Len(Code(b))
Item(b) == Code(b)[pc[b]]

\* A branch reaches a step: the step gets its key, and the counter of its name moves on.
DoStep(b) ==
  /\ Running(b) /\ Item(b).k = "step"
  /\ LET o == Owner(b)
         c == <<"step", Item(b).n>>
     IN /\ keyOf' = [keyOf EXCEPT ![<<b, pc[b]>>] = @ \cup {<<path[b], Item(b).n, ctr[o][c]>>}]
        /\ ctr' = [ctr EXCEPT ![o][c] = @ + 1]
  /\ pc' = [pc EXCEPT ![b] = @ + 1]
  /\ UNCHANGED <<calls, live, gnum, path>>

\* A branch reaches a group: the group gets its counter, and its branches may start.
Enter(b) ==
  /\ Running(b) /\ Item(b).k = "group" /\ gnum[<<b, pc[b]>>] = -1
  /\ LET o == Owner(b)
         c == <<"group", Item(b).n>>
     IN /\ gnum' = [gnum EXCEPT ![<<b, pc[b]>>] = ctr[o][c]]
        /\ ctr' = [ctr EXCEPT ![o][c] = @ + 1]
  /\ UNCHANGED <<calls, live, pc, path, keyOf>>

\* A branch of a group starts, in any order, with the path of its parent and one segment more.
Start(c) ==
  /\ live /\ c # <<>> /\ pc[c] = 0
  /\ LET b == Parent(c)
         i == ItemOf(c)
         started == Cardinality({s \in Kids(b, i) : pc[s] # 0})
         label == IF ItemLabels THEN Code(b)[i].labels[c[Len(c)][2]] ELSE started
     IN /\ pc[b] = i /\ gnum[<<b, i>>] # -1
        /\ path' = [path EXCEPT ![c] = Append(path[b], <<Code(b)[i].n, IF GroupCounter THEN gnum[<<b, i>>] ELSE 0, label>>)]
  /\ pc' = [pc EXCEPT ![c] = 1]
  /\ UNCHANGED <<calls, live, ctr, gnum, keyOf>>

\* A group returns when each of its branches is done.
Leave(b) ==
  /\ Running(b) /\ Item(b).k = "group" /\ gnum[<<b, pc[b]>>] # -1
  /\ \A c \in Kids(b, pc[b]) : pc[c] = Len(Code(c)) + 1
  /\ pc' = [pc EXCEPT ![b] = @ + 1]
  /\ UNCHANGED <<calls, live, ctr, gnum, path, keyOf>>

\* The call ends or dies at any point. The next one replays from the beginning.
Stop == live /\ live' = FALSE /\ UNCHANGED <<calls, pc, ctr, gnum, path, keyOf>>

Next == Call \/ Stop \/ \E b \in Branches : DoStep(b) \/ Enter(b) \/ Start(b) \/ Leave(b)
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK == calls \in 0..MaxCalls /\ live \in BOOLEAN /\ pc \in [Branches -> Nat]
\* Two steps never share a key.
NoClash == \A s, t \in Steps : s # t => keyOf[s] \cap keyOf[t] = {}
\* A step has the same key in every call, whatever order its branches ran in.
KeyStable == \A s \in Steps : Cardinality(keyOf[s]) <= 1

\* A step "x" in the run, then two groups "g" in a row; inside the first, a step "x" and again a
\* group "g" in each branch.
Nested == <<Step("x"),
            Group("g", <<0, 1>>, <<Step("x"), Group("g", <<0, 1>>, <<Step("x")>>)>>),
            Group("g", <<0, 1>>, <<Step("x")>>)>>
=============================================================================
