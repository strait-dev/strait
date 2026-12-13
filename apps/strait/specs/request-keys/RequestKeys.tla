------------------------------ MODULE RequestKeys ------------------------------
(* One Idempotency-Key header used by several API requests, with the same or  *)
(* different bodies. The row of the key holds the hash of the body that      *)
(* claimed it.                                                               *)
EXTENDS Naturals, FiniteSets

CONSTANTS Requests,       \* request ids
          Bodies,         \* distinct request bodies
          Compare         \* FALSE drops the hash comparison

VARIABLES body,           \* the body of each request
          row,            \* the key's row
          step,           \* where each request is
          answer          \* what each request was told

vars == <<body, row, step, answer>>

None == [state |-> "none"]
Rows == {None} \cup [state : {"pending", "completed"}, hash : Bodies, response : Bodies]
Answers == {[kind |-> "none"], [kind |-> "ran"], [kind |-> "failed"],
            [kind |-> "conflict"], [kind |-> "mismatch"]}
           \cup [kind : {"replayed"}, of : Bodies]

TypeOK == /\ body \in [Requests -> Bodies]
          /\ row \in Rows
          /\ step \in [Requests -> {"new", "running", "done"}]
          /\ answer \in [Requests -> Answers]

Init == /\ body \in [Requests -> Bodies]
        /\ row = None
        /\ step = [r \in Requests |-> "new"]
        /\ answer = [r \in Requests |-> [kind |-> "none"]]

Told(r, a) == /\ answer' = [answer EXCEPT ![r] = a]
              /\ step' = [step EXCEPT ![r] = "done"]

\* The claim, under the key's advisory lock: insert, or read the row there.
Claim(r) ==
  /\ step[r] = "new"
  /\ UNCHANGED body
  /\ IF row = None
     THEN /\ row' = [state |-> "pending", hash |-> body[r], response |-> body[r]]
          /\ step' = [step EXCEPT ![r] = "running"]
          /\ UNCHANGED answer
     ELSE /\ UNCHANGED row
          /\ IF Compare /\ row.hash # body[r]
             THEN Told(r, [kind |-> "mismatch"])
             ELSE IF row.state = "pending"
                  THEN Told(r, [kind |-> "conflict"])
                  ELSE Told(r, [kind |-> "replayed", of |-> row.response])

\* A 2xx stores the response on the pending row.
Complete(r) ==
  /\ step[r] = "running"
  /\ row # None /\ row.state = "pending"
  /\ row' = [row EXCEPT !.state = "completed", !.response = body[r]]
  /\ Told(r, [kind |-> "ran"])
  /\ UNCHANGED body

\* An error, a panic or an oversized response releases the key.
Release(r) ==
  /\ step[r] = "running"
  /\ row' = None
  /\ Told(r, [kind |-> "failed"])
  /\ UNCHANGED body

\* The row outlives every request that holds it: the TTL is a day.
Expire ==
  /\ row # None
  /\ \A r \in Requests : step[r] # "running"
  /\ row' = None
  /\ UNCHANGED <<body, step, answer>>

Done == /\ \A r \in Requests : step[r] = "done"
        /\ UNCHANGED vars

Next == Expire \/ Done \/ \E r \in Requests : Claim(r) \/ Complete(r) \/ Release(r)

Spec == Init /\ [][Next]_vars

\* A replayed response was produced by a request with the same body.
ReplayMatchesBody ==
  \A r \in Requests : answer[r].kind = "replayed" => answer[r].of = body[r]

\* One request at a time does the work of a key.
OneRunner == Cardinality({r \in Requests : step[r] = "running"}) <= 1
=============================================================================
