------------------------------ MODULE Approval ------------------------------
\* One approval that a run waits for: people who decide at once or twice, the expiry, one escalation, a
\* cancel of the run, an approver who loses the right, lost replies and kills. Checked against
\* internal/approvals and internal/store/approvals*.go of v2 (8fdd35dd9).
EXTENDS Integers, Sequences, FiniteSets, RunFSM, ApprovalFSM

CONSTANTS
  People,
  AutoApprove,     \* the policy of the timeout: TRUE approves (ReasonAutoApprovedOnTimeout), FALSE expires
  EscalateAt, ExpireAt, MaxTime, MaxFaults,
  \* The rules. Each Broken configuration turns one off.
  OneCommit,       \* the decision, its Record entry, its event and the wake of the run are one transaction
  StateCheck,      \* every end is an update of a pending approval only
  ClockCheck,      \* a decision is refused from the expiry time on, also when the timer is late
  RightsInCommit,  \* the right to decide is read in the transaction of the decision
  MarkInRow,       \* the escalation is marked in the row of the approval, in the transaction of its notice
  RepeatAnswers    \* a person who sends a decision again gets the saved one

Decisions == {"approved", "rejected"}
Ends == Decisions \cup {"expired", "canceled"}

VARIABLES
  now, state, by,    \* the approval, and who decided it
  run,
  right,             \* people who may decide now
  page,              \* people whose right was read before their decision (an open page, an old cache)
  record, events,    \* the Record entries and the outbox events of the end, in order
  half,              \* an end whose rest is not written yet; only without OneCommit
  notices, mark,     \* escalation notices sent, and the mark that one was sent
  told,              \* person -> the answers they got
  sent,              \* person -> the decision they sent, or "none"
  wakes, faults, bad

vars == <<now, state, by, run, right, page, record, events, half, notices, mark, told, sent, wakes, faults, bad>>
Nobody == "nobody"

Init ==
  /\ now = 0 /\ state = "pending" /\ by = Nobody /\ run = "waiting" /\ right = People /\ page = People
  /\ record = <<>> /\ events = <<>> /\ half = "none" /\ notices = 0 /\ mark = FALSE
  /\ told = [p \in People |-> {}] /\ sent = [p \in People |-> "none"] /\ wakes = 0 /\ faults = 0 /\ bad = {}

WakeRun == IF run = "waiting" THEN run' = "queued" /\ wakes' = wakes + 1 ELSE UNCHANGED <<run, wakes>>
\* The end of the approval. With one commit its Record entry, event and wake are in it.
EndAs(s) ==
  /\ state' = s
  /\ IF OneCommit THEN record' = Append(record, s) /\ events' = Append(events, s) /\ UNCHANGED half
                  ELSE half' = s /\ UNCHANGED <<record, events>>

Allowed(p) == IF RightsInCommit THEN p \in right ELSE p \in page
CanDecide == (StateCheck => state = "pending") /\ (ClockCheck => now < ExpireAt)

\* A person approves or rejects. The run's row is locked first, then the approval.
Decide(p, d) ==
  /\ sent[p] \in {"none", d} /\ Allowed(p) /\ CanDecide /\ (sent[p] = d => by # p)
  /\ EndAs(d) /\ by' = p /\ sent' = [sent EXCEPT ![p] = d]
  /\ IF OneCommit THEN WakeRun ELSE UNCHANGED <<run, wakes>>
  /\ \/ told' = [told EXCEPT ![p] = @ \cup {d}] /\ UNCHANGED faults
     \/ faults < MaxFaults /\ faults' = faults + 1 /\ UNCHANGED told     \* the reply is lost
  /\ bad' = bad \cup (IF p \notin right THEN {"NoRight"} ELSE {}) \cup (IF now >= ExpireAt THEN {"TooLate"} ELSE {})
  /\ UNCHANGED <<now, right, page, notices, mark>>

\* The same decision again, after a lost reply or a double click, or a decision on an approval that has
\* ended. It writes nothing.
Answer(p) ==
  /\ state # "pending" /\ (sent[p] # "none" \/ p \in right)
  /\ told' = [told EXCEPT ![p] = @ \cup {IF by = p /\ RepeatAnswers THEN state ELSE "already decided"}]
  /\ UNCHANGED <<now, state, by, run, right, page, record, events, half, notices, mark, sent, wakes, faults, bad>>

\* Without one commit: a later transaction writes the rest, or its process dies.
Rest ==
  /\ half # "none" /\ record' = Append(record, half) /\ events' = Append(events, half) /\ half' = "none" /\ WakeRun
  /\ UNCHANGED <<now, state, by, right, page, notices, mark, told, sent, faults, bad>>
RestLost ==
  /\ half # "none" /\ faults < MaxFaults /\ faults' = faults + 1 /\ half' = "none"
  /\ UNCHANGED <<now, state, by, run, right, page, record, events, notices, mark, told, sent, wakes, bad>>

\* The expiry timer, on any leader, at the due time or later: planTimers ends the approval as expired,
\* or as approved when its policy approves on a timeout. Nobody decided it, so by stays Nobody.
Expire ==
  /\ state = "pending" /\ now >= ExpireAt /\ EndAs(IF AutoApprove THEN "approved" ELSE "expired")
  /\ IF OneCommit THEN WakeRun ELSE UNCHANGED <<run, wakes>>
  /\ UNCHANGED <<now, by, right, page, notices, mark, told, sent, faults, bad>>

Escalate ==
  /\ state = "pending" /\ now >= EscalateAt /\ ~mark /\ mark' = TRUE /\ notices' = notices + 1
  /\ UNCHANGED <<now, state, by, run, right, page, record, events, half, told, sent, wakes, faults, bad>>
\* The scheduler restarts. A mark in its memory is gone.
Restart ==
  /\ ~MarkInRow /\ mark /\ faults < MaxFaults /\ faults' = faults + 1 /\ mark' = FALSE
  /\ UNCHANGED <<now, state, by, run, right, page, record, events, half, notices, told, sent, wakes, bad>>

Revoke(p) ==
  /\ p \in right /\ Cardinality(right) > 1 /\ right' = right \ {p}
  /\ UNCHANGED <<now, state, by, run, page, record, events, half, notices, mark, told, sent, wakes, faults, bad>>

\* The run is canceled, and its pending approval with it.
Cancel ==
  /\ run \in {"waiting", "queued"} /\ run' = "canceled"
  /\ IF state = "pending" THEN EndAs("canceled") ELSE UNCHANGED <<state, record, events, half>>
  /\ UNCHANGED <<now, by, right, page, notices, mark, told, sent, wakes, faults, bad>>
\* The run goes on with the answer.
GoOn == run = "queued" /\ run' = "running"
  /\ UNCHANGED <<now, state, by, right, page, record, events, half, notices, mark, told, sent, wakes, faults, bad>>

Tick == now < MaxTime /\ state = "pending" /\ now' = now + 1
  /\ UNCHANGED <<state, by, run, right, page, record, events, half, notices, mark, told, sent, wakes, faults, bad>>

Next ==
  \/ \E p \in People : Answer(p) \/ Revoke(p) \/ \E d \in Decisions : Decide(p, d)
  \/ Rest \/ RestLost \/ Expire \/ Escalate \/ Restart \/ Cancel \/ GoOn \/ Tick
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Expire) /\ WF_vars(Rest) /\ WF_vars(GoOn)

-----------------------------------------------------------------------------
TypeOK == state \in {"pending"} \cup Ends /\ run \in {"waiting", "queued", "running", "canceled"} /\ half \in {"none"} \cup Ends
\* An approval has one end, and it never changes.
OneEnd == [][(state # "pending") => (state' = state /\ by' = by)]_vars
\* The end has its one Record entry and its one event, from the moment it is saved.
RecordWithEnd == IF state = "pending" THEN record = <<>> /\ events = <<>> ELSE record = <<state>> /\ events = <<state>>
\* The run hears of the end once, and never sleeps on an approval that has ended.
RunHears == wakes <= 1 /\ (state # "pending" => run # "waiting")
\* Only a person who may decide at that moment decides.
OnlyApprovers == "NoRight" \notin bad
\* Nobody decides from the expiry time on.
NoLateDecision == "TooLate" \notin bad
\* One escalation, also after a restart.
OneEscalation == notices <= 1
\* A person hears their own decision only if it is the one that counts, and hears the same again.
TrueAnswer == \A p \in People : told[p] # {} => (told[p] \cap Decisions \subseteq {state}) /\ (by = p => told[p] \subseteq {state})
RunMovesLegal == [][RunStep(run, run')]_vars
\* Every move of the approval is one of the table of ApprovalFSM, which is derived from the code.
ApprovalMovesLegal == [][ApprovalStep(state, state')]_vars
Closes == <>(state # "pending" /\ run # "waiting")
=============================================================================
