---------------------------- MODULE KeyHint ----------------------------
(***************************************************************************)
(* The guess about the project of an API key. A request reads the lockout,  *)
(* the key entry and the quota of the project it expects the key to belong  *)
(* to in one pipeline. The key row decides the project and whether the key  *)
(* is served; the guess only saves a round trip. Revocation may happen on   *)
(* another node, which this node does not hear of before the request.       *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
  Reqs,           \* requests that carry the key
  Projects,       \* projects whose quota a guess can name
  KeyProject,     \* the one project the key belongs to; it never changes
  CheckProject,   \* the key row's project is compared with the guess
  HintGatesAuth,  \* the guess is trusted instead of reading the key
  WrongHints      \* a hint can name another project (a reused hash, a bug)

None == "none"

VARIABLES
  hint,        \* keyProjectHints entry of the key in this process
  revoked,     \* the key was revoked, on this node or another
  phase,       \* per request: idle, read, done
  guess,       \* the project whose quota the pipeline read, or None
  sawRevoked,  \* whether the key was revoked when the pipeline read the key entry
  applied,     \* the project whose quota the request was counted against
  served       \* the request was authenticated

vars == <<hint, revoked, phase, guess, sawRevoked, applied, served>>

TypeOK ==
  /\ hint \in Projects \cup {None}
  /\ revoked \in BOOLEAN
  /\ phase \in [Reqs -> {"idle", "read", "done"}]
  /\ guess \in [Reqs -> Projects \cup {None}]
  /\ sawRevoked \in [Reqs -> BOOLEAN]
  /\ applied \in [Reqs -> Projects \cup {None}]
  /\ served \in [Reqs -> BOOLEAN]

Init ==
  /\ hint = None
  /\ revoked = FALSE
  /\ phase = [r \in Reqs |-> "idle"]
  /\ guess = [r \in Reqs |-> None]
  /\ sawRevoked = [r \in Reqs |-> FALSE]
  /\ applied = [r \in Reqs |-> None]
  /\ served = [r \in Reqs |-> FALSE]

\* prefetchAuth: one pipeline holds the key entry and the quota of the hinted project.
Read(r) ==
  /\ phase[r] = "idle"
  /\ phase' = [phase EXCEPT ![r] = "read"]
  /\ guess' = [guess EXCEPT ![r] = hint]
  /\ sawRevoked' = [sawRevoked EXCEPT ![r] = revoked]
  /\ UNCHANGED <<hint, revoked, applied, served>>

\* Authenticate, then settle: the key row says whether the request is served and
\* which project it belongs to; the guessed quota is kept only for that project.
Resolve(r) ==
  /\ phase[r] = "read"
  /\ phase' = [phase EXCEPT ![r] = "done"]
  /\ UNCHANGED <<revoked, guess, sawRevoked>>
  /\ IF HintGatesAuth /\ guess[r] # None
       THEN /\ served' = [served EXCEPT ![r] = TRUE]
            /\ applied' = [applied EXCEPT ![r] = guess[r]]
            /\ UNCHANGED hint
       ELSE IF sawRevoked[r]
              THEN /\ UNCHANGED <<served, applied>>
                   /\ hint' = None
              ELSE /\ served' = [served EXCEPT ![r] = TRUE]
                   /\ applied' = [applied EXCEPT ![r] =
                        IF CheckProject
                          THEN KeyProject
                          ELSE IF guess[r] # None THEN guess[r] ELSE KeyProject]
                   /\ hint' = KeyProject

\* A revocation of the key. Another node revokes it without this node forgetting
\* the hint; this node's own revocation forgets it (apiKeyCache.InvalidateWithVersion).
Revoke ==
  /\ ~revoked
  /\ revoked' = TRUE
  /\ hint' \in {hint, None}
  /\ UNCHANGED <<phase, guess, sawRevoked, applied, served>>

\* A hint that does not name the key's project.
Corrupt ==
  /\ WrongHints
  /\ hint' \in Projects
  /\ UNCHANGED <<revoked, phase, guess, sawRevoked, applied, served>>

Next ==
  \/ \E r \in Reqs : Read(r) \/ Resolve(r)
  \/ Revoke
  \/ Corrupt

Spec == Init /\ [][Next]_vars

\* A request is only ever counted against the quota of its key's project.
AppliesOnlyKeyProject ==
  \A r \in Reqs : applied[r] # None => applied[r] = KeyProject

\* A request whose pipeline read the key after its revocation is not served.
NeverServesRevoked ==
  \A r \in Reqs : served[r] => ~sawRevoked[r]

=============================================================================
