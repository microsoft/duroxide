------------------------- MODULE ActivityRenewal -------------------------
\* One awaited activity and two successive lock tokens. The worker's local
\* budget and the provider's lease can disagree after a lost renewal reply.
\* Run TLC with ActivityRenewal.cfg for safety. The witness config is expected
\* to fail: a handler can succeed during grace with a still-valid token.
\* Mode "old" with NoLostWork reproduces the original missing completion.
\* Not modelled: exact milliseconds, user side effects, poison limits, replay.
EXTENDS Naturals
CONSTANT Mode
VARIABLES row, lease, budget, manager, handler, waiting, replies, observed
vars == <<row, lease, budget, manager, handler, waiting, replies, observed>>

\* Fetch may return late, even after the provider's lock expires.
Init == /\ row = "original" /\ lease \in 0..3 /\ budget = 3
        /\ manager = "scheduled" /\ handler = "running"
        /\ waiting = TRUE /\ replies = 0 /\ observed = "none"

Live == row = "original" /\ lease > 0
Active == handler # "stopped"
Cancelled == manager = "cancelled"

Tick == /\ lease > 0 \/ budget > 0
        /\ lease' = IF lease > 0 THEN lease - 1 ELSE 0
        /\ budget' = IF budget > 0 THEN budget - 1 ELSE 0
        /\ UNCHANGED <<row, manager, handler, waiting, replies, observed>>

StartRenewal == /\ Active /\ manager \in {"scheduled", "retry"} /\ budget > 0
                /\ manager' = "pending"
                /\ UNCHANGED <<row, lease, budget, handler, waiting, replies, observed>>

Renew == /\ Active /\ manager = "pending" /\ Live /\ budget > 0
         /\ lease' = 3 /\ budget' \in budget..3 /\ manager' = "scheduled"
         /\ observed' = IF observed = "retry" THEN "recovered" ELSE observed
         /\ UNCHANGED <<row, handler, waiting, replies>>

\* A failure can precede the write or lose its reply. Neither confirms a new deadline.
Retry == /\ Active /\ manager = "pending" /\ budget > 0
         /\ lease' \in (IF Live THEN {lease, 3} ELSE {lease})
         /\ manager' = IF Mode \in {"old", "early"} THEN "cancelled" ELSE "retry"
         /\ observed' = "retry"
         /\ UNCHANGED <<row, budget, handler, waiting, replies>>

\* A permanent rejection can also occur with a live token. A pending call can stall.
Cancel == /\ Active /\ manager \in {"scheduled", "pending", "retry"} /\ (manager = "pending" \/ budget = 0)
          /\ manager' = "cancelled" /\ observed' = "permanentOrExpired"
          /\ UNCHANGED <<row, lease, budget, handler, waiting, replies>>

Finish == /\ handler = "running" /\ handler' \in {"success", "error"}
          /\ UNCHANGED <<row, lease, budget, manager, waiting, replies, observed>>

Abort == /\ handler = "running" /\ Cancelled /\ handler' = "error"
         /\ UNCHANGED <<row, lease, budget, manager, waiting, replies, observed>>

\* The orchestration ends or a different branch wins a select.
Remove == /\ waiting /\ row # "gone" /\ waiting' = FALSE /\ row' = "gone"
          /\ UNCHANGED <<lease, budget, manager, handler, replies, observed>>

Drop == /\ Mode = "old" /\ Cancelled /\ observed = "retry" /\ Live
        /\ handler = "error" /\ row' = "gone" /\ handler' = "stopped"
        /\ UNCHANGED <<lease, budget, manager, waiting, replies, observed>>

Abandon == /\ (Cancelled /\ (handler = "error" \/ (Mode = "discard" /\ handler = "success")))
               \/ handler = "release"
           /\ row' = IF row = "original" THEN "ready" ELSE row
           /\ observed' = IF Live /\ handler = "success" THEN "discarded" ELSE observed
           /\ handler' = "stopped"
           /\ UNCHANGED <<lease, budget, manager, waiting, replies>>

\* A committed ack may lose its reply. The same completion can be offered again.
Ack == /\ handler = "success" \/ (handler = "error" /\ ~Cancelled)
       /\ IF Live \/ Mode = "unfenced"
          THEN /\ row' = "gone" /\ replies' = replies + 1
               /\ handler' \in {handler, "stopped"}
               /\ observed' = IF ~Live THEN "stale"
                               ELSE IF Cancelled /\ handler = "success" THEN "saved"
                               ELSE observed
          ELSE /\ handler' = "stopped"
               /\ observed' = IF row = "peer" THEN "fenced" ELSE observed
               /\ UNCHANGED <<row, replies>>
       /\ UNCHANGED <<lease, budget, manager, waiting>>

\* A rejected ack may require checking for a concurrent Remove. The read
\* cannot change the row. Failure, a stale negative or timeout leads to release.
RejectAck == /\ handler \in {"success", "error"} /\ ~Cancelled
             /\ handler' = "checking"
             /\ manager' = IF Mode = "held" THEN manager
                             ELSE IF manager = "pending" THEN "retiring" ELSE "stopped"
             /\ UNCHANGED <<row, lease, budget, waiting, replies, observed>>

\* Dropping the manager cannot undo a renewal that already reached storage.
LateRenewal == /\ manager = "retiring" /\ Live
               /\ lease' = 3 /\ manager' = "stopped"
               /\ UNCHANGED <<row, budget, handler, waiting, replies, observed>>

CheckCancellation == /\ handler = "checking"
                     /\ handler' \in (IF waiting THEN {"release"} ELSE {"release", "stopped"})
                     /\ UNCHANGED <<row, lease, budget, manager, waiting, replies, observed>>

\* Crash, failed abandon, or failed ack before commit. The row survives for redelivery.
Stop == /\ Active /\ handler' = "stopped"
        /\ UNCHANGED <<row, lease, budget, manager, waiting, replies, observed>>

Reclaim == /\ row = "ready" \/ (row = "original" /\ lease = 0)
           /\ row' = "peer"
           /\ UNCHANGED <<lease, budget, manager, handler, waiting, replies, observed>>

PeerAck == /\ row = "peer" /\ row' = "gone" /\ replies' = replies + 1
           /\ UNCHANGED <<lease, budget, manager, handler, waiting, observed>>

Next == Tick \/ StartRenewal \/ Renew \/ Retry \/ Cancel \/ Finish \/ Abort
        \/ Remove \/ Drop \/ Abandon \/ Ack \/ RejectAck \/ LateRenewal \/ CheckCancellation
        \/ Stop \/ Reclaim \/ PeerAck
        \/ (~Active /\ row = "gone" /\ UNCHANGED vars)

TypeOK == /\ row \in {"original", "ready", "peer", "gone"}
          /\ lease \in 0..3 /\ budget \in 0..3 /\ replies \in 0..2 /\ waiting \in BOOLEAN
          /\ manager \in {"scheduled", "pending", "retry", "cancelled", "retiring", "stopped"}
          /\ handler \in {"running", "success", "error", "checking", "release", "stopped"}
          /\ observed \in {"none", "permanentOrExpired", "retry", "recovered", "discarded", "stale",
                           "saved", "fenced"}

NoLostWork == waiting => (row # "gone" \/ replies > 0)
FencedOnce == observed # "stale" /\ replies <= 1
KeepSuccess == observed # "discarded"
NoEarlyCancel == ~(Cancelled /\ budget > 0 /\ observed = "retry")
NoRenewDuringCheck == handler = "checking" => manager \in {"stopped", "retiring"}

NoRecoveryWitness == ~(observed = "recovered" /\ replies = 1)
NoGraceWitness == observed # "saved"
NoFenceWitness == observed # "fenced"
=============================================================================
