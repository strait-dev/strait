----------------------------- MODULE StreamAuth -----------------------------
(***************************************************************************)
(* The API key behind one open worker stream. The key is revoked or        *)
(* rotated at any time, the message that says so can be lost, and the      *)
(* worker refreshes its connection token meanwhile. A refresh reads the    *)
(* key, and the read and the answer are separate steps. Time is counted in *)
(* ticks.                                                                  *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Life,       \* connectionTokenTTL
    Grace,      \* how long a rotated key still works
    KeyLife,    \* when the key expires on its own
    MaxTime,
    Guards      \* the protections of the code that are switched on

ASSUME Guards \subseteq {"refreshReadsKey", "lifeFromRead", "streamEndsWithToken", "signalOnlyShortens"}

Never == MaxTime + Life + KeyLife + Grace + 1

VARIABLES
    clock,
    stream,     \* "open" or "closed"
    revokedAt,  \* when the key was revoked, or Never
    keyEnd,     \* when the key row says the key ends
    rotatedAt,  \* when keyEnd was last set to a rotation grace, or Never
    notice,     \* the revocation message: "none", "sent" or "gone" (lost, or delivered)
    signal,     \* the expiry message: "none", "sent" or "gone"
    signalled,  \* the time the expiry message carries
    knownEnd,   \* the key end the stream's timer is set to
    tokenEnd,   \* when the stream's current connection token ends
    refresh,    \* "idle", "asked" (the key is about to be read) or "read"
    askedAt,    \* when the refresh began
    sawRevoked, \* what the read of the key returned
    sawEnd

vars == <<clock, stream, revokedAt, keyEnd, rotatedAt, notice, signal, signalled,
          knownEnd, tokenEnd, refresh, askedAt, sawRevoked, sawEnd>>
key == <<revokedAt, keyEnd, rotatedAt, notice, signal, signalled>>
reading == <<askedAt, sawRevoked, sawEnd>>

Min(a, b) == IF a < b THEN a ELSE b
Open == stream = "open"
Revoked == revokedAt # Never

\* StreamTasks checked the key at time 0, subscribed to both channels before that, and issued the
\* first token.
Init ==
    /\ clock = 0 /\ stream = "open"
    /\ revokedAt = Never /\ keyEnd = KeyLife /\ rotatedAt = Never
    /\ notice = "none" /\ signal = "none" /\ signalled = 0
    /\ knownEnd = KeyLife /\ tokenEnd = Life
    /\ refresh = "idle" /\ askedAt = 0 /\ sawRevoked = FALSE /\ sawEnd = 0

\* handleRevokeAPIKey commits the revocation and publishes it.
Revoke ==
    /\ ~Revoked
    /\ revokedAt' = clock /\ notice' = "sent"
    /\ UNCHANGED <<clock, stream, keyEnd, rotatedAt, signal, signalled, knownEnd, tokenEnd, refresh, reading>>

\* handleRotateAPIKey gives the old key a grace period and publishes the end of it. The period
\* can be longer than what is left of the key, which then still ends at its own expiry.
Rotate ==
    /\ ~Revoked /\ rotatedAt = Never /\ clock < keyEnd
    /\ rotatedAt' = clock
    /\ keyEnd' = Min(keyEnd, clock + Grace)
    /\ signal' = "sent" /\ signalled' = clock + Grace
    /\ UNCHANGED <<clock, stream, revokedAt, notice, knownEnd, tokenEnd, refresh, reading>>

LoseNotice ==
    /\ notice = "sent" /\ notice' = "gone"
    /\ UNCHANGED <<clock, stream, revokedAt, keyEnd, rotatedAt, signal, signalled, knownEnd, tokenEnd, refresh, reading>>

LoseSignal ==
    /\ signal = "sent" /\ signal' = "gone"
    /\ UNCHANGED <<clock, stream, revokedAt, keyEnd, rotatedAt, notice, signalled, knownEnd, tokenEnd, refresh, reading>>

\* listenForAPIKeyRevocation ends the stream whatever the refresh is doing.
DeliverNotice ==
    /\ notice = "sent" /\ notice' = "gone"
    /\ stream' = "closed"
    /\ UNCHANGED <<clock, revokedAt, keyEnd, rotatedAt, signal, signalled, knownEnd, tokenEnd, refresh, reading>>

DeliverSignal ==
    /\ signal = "sent" /\ signal' = "gone"
    /\ knownEnd' = IF "signalOnlyShortens" \in Guards THEN Min(knownEnd, signalled) ELSE signalled
    /\ UNCHANGED <<clock, stream, revokedAt, keyEnd, rotatedAt, notice, signalled, tokenEnd, refresh, reading>>

\* The worker sends token_refresh.
AskRefresh ==
    /\ Open /\ refresh = "idle"
    /\ refresh' = "asked" /\ askedAt' = clock
    /\ UNCHANGED <<clock, stream, key, knownEnd, tokenEnd, sawRevoked, sawEnd>>

\* checkAPIKey reads the row.
ReadKey ==
    /\ refresh = "asked" /\ refresh' = "read"
    /\ sawRevoked' = Revoked /\ sawEnd' = keyEnd
    /\ UNCHANGED <<clock, stream, key, knownEnd, tokenEnd, askedAt>>

\* The database did not answer: the stream keeps the token it has.
ReadFails ==
    /\ refresh = "asked" /\ refresh' = "idle"
    /\ UNCHANGED <<clock, stream, key, knownEnd, tokenEnd, reading>>

\* refreshToken ends the stream for a key that is over, and otherwise answers with a new token.
Answer ==
    /\ refresh = "read" /\ refresh' = "idle"
    /\ IF "refreshReadsKey" \in Guards /\ (sawRevoked \/ clock >= sawEnd)
         THEN /\ stream' = "closed"
              /\ UNCHANGED <<knownEnd, tokenEnd>>
         ELSE /\ UNCHANGED stream
              /\ knownEnd' = IF "refreshReadsKey" \in Guards THEN Min(knownEnd, sawEnd) ELSE knownEnd
              /\ tokenEnd' = (IF "lifeFromRead" \in Guards THEN askedAt ELSE clock) + Life
    /\ UNCHANGED <<clock, key, reading>>

\* The timers of listenForAPIKeyExpiry.
KeyTimer ==
    /\ Open /\ clock >= knownEnd
    /\ stream' = "closed"
    /\ UNCHANGED <<clock, key, knownEnd, tokenEnd, refresh, reading>>

TokenTimer ==
    /\ Open /\ "streamEndsWithToken" \in Guards /\ clock >= tokenEnd
    /\ stream' = "closed"
    /\ UNCHANGED <<clock, key, knownEnd, tokenEnd, refresh, reading>>

\* Time does not pass a timer that is due.
Tick ==
    /\ clock < MaxTime
    /\ Open => clock < knownEnd
    /\ (Open /\ "streamEndsWithToken" \in Guards) => clock < tokenEnd
    /\ clock' = clock + 1
    /\ UNCHANGED <<stream, key, knownEnd, tokenEnd, refresh, reading>>

Next ==
    \/ Revoke \/ Rotate \/ LoseNotice \/ LoseSignal \/ DeliverNotice \/ DeliverSignal
    \/ AskRefresh \/ ReadKey \/ ReadFails \/ Answer
    \/ KeyTimer \/ TokenTimer \/ Tick

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ clock \in 0..MaxTime
    /\ stream \in {"open", "closed"}
    /\ revokedAt \in 0..Never /\ rotatedAt \in 0..Never
    /\ keyEnd \in 0..Never /\ knownEnd \in 0..Never /\ tokenEnd \in 0..Never
    /\ notice \in {"none", "sent", "gone"} /\ signal \in {"none", "sent", "gone"}
    /\ signalled \in 0..Never
    /\ refresh \in {"idle", "asked", "read"}
    /\ askedAt \in 0..MaxTime /\ sawRevoked \in BOOLEAN /\ sawEnd \in 0..Never

\* A stream does not outlive the revocation of its key by more than one token life, even when the
\* message is lost.
RevocationEndsStream == (Open /\ Revoked) => clock <= revokedAt + Life

\* No refresh gives a revoked key more time than a token issued at the moment of the revocation.
NoTokenAfterRevocation == Revoked => tokenEnd <= revokedAt + Life

\* Nor does a stream outlive the key's own expiry, or by more than one token life a rotation grace
\* it was not told about.
ExpiryEndsStream == Open => clock <= KeyLife
GraceEndsStream == (Open /\ rotatedAt # Never /\ clock > keyEnd) => clock <= rotatedAt + Life

=============================================================================
