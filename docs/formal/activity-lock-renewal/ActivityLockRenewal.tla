------------------------ MODULE ActivityLockRenewal ------------------------
(*
 * Directed formal model for microsoft/duroxide#56:
 * Worker activity lock renewal retry within the active lease and fenced
 * abandon on cancellation (replacing unsafe ack_work_item(token, None)).
 *
 * One TLA+ action corresponds to one atomic provider call or worker state
 * transition in src/runtime/dispatchers/worker.rs and src/providers/sqlite.rs.
 *
 * Hostile environment modelled:
 * - renew_work_item_lock: commit-ok, commit-with-reply-lost (retryable err
 *   after DB update), retryable error before commit, permanent error (both
 *   when lock is gone/expired and misclassified permanent error on live lock).
 * - ack_work_item (completion): commit-ok, commit-with-reply-lost, retryable
 *   error, permanent error, bounded retries (MAX_ACK_ATTEMPTS).
 * - abandon_work_item: commit-ok (fenced by lock_token), commit-with-reply-lost,
 *   permanent error when row missing/reassigned, retryable error.
 * - Orchestrator lock-stealing cancellation at any step.
 * - Monotonic clock advance causing lock expiry and redelivery to another worker.
 * - Worker crash at any non-idle step.
 *
 * Not modelled:
 * - Multi-activity concurrency on the same worker or session affinity leases.
 * - Fetch-reply latency between DB locked_until assignment and worker-local
 *   lease_acquired_at capture (subsequent renewals anchor on attempt_started_at
 *   before the call; any late first retry fails permanent and falls through to
 *   fenced abandon and redelivery under at-least-once semantics).
 * - Sub-millisecond wall-clock skew between worker host and database server.
 * - Activity admission deferral (ActivityInvocation::Deferred).
 * - Orchestrator turn lock renewal (orchestration.rs).
 *)

EXTENDS Integers, FiniteSets

CONSTANTS
    Workers,          \* e.g. {"w1", "w2"}
    LockTimeout,      \* e.g. 2
    MaxTime,          \* e.g. 4
    MaxRetryDelay,    \* e.g. 2
    MaxAckAttempts,   \* e.g. 2
    MaxAttempts,      \* e.g. 3
    MaxTokens,        \* e.g. 3
    Mode              \* "fix" | "old_ack_none" | "unfenced_abandon"
                      \* | "ack_ok_on_cancel" | "infra_err_on_perm_abandon"

VARIABLES
    \* Durable database state
    now,
    rowExists,
    dbOwner,               \* "none" \cup Workers
    dbLockToken,           \* 0..MaxTokens (0 = unlocked)
    dbLockedUntil,         \* 0..(MaxTime + LockTimeout)
    dbAttemptCount,        \* 0..MaxAttempts
    nextToken,             \* 1..(MaxTokens + 1)
    orchCancelled,         \* BOOLEAN
    orchCompletionQueued,  \* BOOLEAN
    orchCompleted,         \* BOOLEAN
    orchCompletionKind,    \* "none" | "real_ok" | "poison" | "cancel_ok_stub"

    \* Per-worker volatile state
    wState,                \* "idle" | "running" | "cancelling" | "cancel_cleanup" | "acking" | "ack_failed_abandon"
    wToken,                \* 0..MaxTokens
    wLeaseDeadline,        \* 0..(MaxTime + LockTimeout)
    wRetryDelay,           \* 1..MaxRetryDelay
    wRenewInFlight,        \* BOOLEAN
    wAttemptStart,         \* 0..MaxTime
    wHandlerDone,          \* "none" | "real_ok" | "cancel_err" | "cancel_ok_stub" | "aborted"
    wAckAttempts,          \* 0..MaxAckAttempts

    \* Observability and witness state
    infraErrorCount,
    hadRetryableAbandonFault,
    hadAckFailure,
    retryRecovered,        \* TRUE once a worker succeeded on renewal after a retryable error
    falseCancelRedelivered,\* TRUE once a falsely cancelled live item was abandoned and re-fetched
    staleAbandonRejected,  \* TRUE once a stale worker's abandon was fenced off a live owner
    cleanCancelDone        \* TRUE once an orchestrator-cancelled item finished cancel cleanup

vars == <<
    now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
    orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
    wState, wToken, wLeaseDeadline, wRetryDelay, wRenewInFlight, wAttemptStart,
    wHandlerDone, wAckAttempts,
    infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
    retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone
>>

Min(a, b) == IF a < b THEN a ELSE b

ResetWorker(w) ==
    /\ wState' = [wState EXCEPT ![w] = "idle"]
    /\ wToken' = [wToken EXCEPT ![w] = 0]
    /\ wLeaseDeadline' = [wLeaseDeadline EXCEPT ![w] = 0]
    /\ wRetryDelay' = [wRetryDelay EXCEPT ![w] = 1]
    /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
    /\ wAttemptStart' = [wAttemptStart EXCEPT ![w] = 0]
    /\ wHandlerDone' = [wHandlerDone EXCEPT ![w] = "none"]
    /\ wAckAttempts' = [wAckAttempts EXCEPT ![w] = 0]

Init ==
    /\ now = 0
    /\ rowExists = TRUE
    /\ dbOwner = "none"
    /\ dbLockToken = 0
    /\ dbLockedUntil = 0
    /\ dbAttemptCount = 0
    /\ nextToken = 1
    /\ orchCancelled = FALSE
    /\ orchCompletionQueued = FALSE
    /\ orchCompleted = FALSE
    /\ orchCompletionKind = "none"
    /\ wState = [w \in Workers |-> "idle"]
    /\ wToken = [w \in Workers |-> 0]
    /\ wLeaseDeadline = [w \in Workers |-> 0]
    /\ wRetryDelay = [w \in Workers |-> 1]
    /\ wRenewInFlight = [w \in Workers |-> FALSE]
    /\ wAttemptStart = [w \in Workers |-> 0]
    /\ wHandlerDone = [w \in Workers |-> "none"]
    /\ wAckAttempts = [w \in Workers |-> 0]
    /\ infraErrorCount = 0
    /\ hadRetryableAbandonFault = FALSE
    /\ hadAckFailure = FALSE
    /\ retryRecovered = FALSE
    /\ falseCancelRedelivered = FALSE
    /\ staleAbandonRejected = FALSE
    /\ cleanCancelDone = FALSE

\* --------------------------------------------------------------------------
\* 1. Fetch work item (process_next_work_item -> fetch_work_item)
\* --------------------------------------------------------------------------
FetchWorkItem(w) ==
    /\ wState[w] = "idle"
    /\ rowExists
    /\ (dbOwner = "none" \/ dbLockedUntil <= now)
    /\ nextToken <= MaxTokens
    /\ IF dbAttemptCount >= MaxAttempts THEN
           \* Poison message handling (handle_poison_message -> ack_work_item(Some(Poison)))
           /\ rowExists' = FALSE
           /\ dbOwner' = "none"
           /\ dbLockToken' = 0
           /\ dbLockedUntil' = 0
           /\ orchCompletionQueued' = TRUE
           /\ orchCompletionKind' = "poison"
           /\ UNCHANGED <<now, dbAttemptCount, nextToken, orchCancelled, orchCompleted,
                          wState, wToken, wLeaseDeadline, wRetryDelay, wRenewInFlight,
                          wAttemptStart, wHandlerDone, wAckAttempts,
                          infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                          retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>
       ELSE
           /\ dbOwner' = w
           /\ dbLockToken' = nextToken
           /\ dbLockedUntil' = now + LockTimeout
           /\ dbAttemptCount' = dbAttemptCount + 1
           /\ nextToken' = nextToken + 1
           /\ wState' = [wState EXCEPT ![w] = "running"]
           /\ wToken' = [wToken EXCEPT ![w] = nextToken]
           /\ wLeaseDeadline' = [wLeaseDeadline EXCEPT ![w] = now + LockTimeout]
           /\ wRetryDelay' = [wRetryDelay EXCEPT ![w] = 1]
           /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
           /\ wAttemptStart' = [wAttemptStart EXCEPT ![w] = 0]
           /\ wHandlerDone' = [wHandlerDone EXCEPT ![w] = "none"]
           /\ wAckAttempts' = [wAckAttempts EXCEPT ![w] = 0]
           /\ falseCancelRedelivered' = (falseCancelRedelivered \/ (dbAttemptCount > 0 /\ dbOwner = "none"))
           /\ UNCHANGED <<now, rowExists, orchCancelled, orchCompletionQueued, orchCompleted,
                          orchCompletionKind, infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                          retryRecovered, staleAbandonRejected, cleanCancelDone>>

\* --------------------------------------------------------------------------
\* 2. Activity manager lock renewal (spawn_activity_manager)
\* --------------------------------------------------------------------------
RenewStart(w) ==
    /\ wState[w] \in {"running", "acking"}
    /\ ~wRenewInFlight[w]
    /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = TRUE]
    /\ wAttemptStart' = [wAttemptStart EXCEPT ![w] = now]
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wState, wToken, wLeaseDeadline, wRetryDelay, wHandlerDone, wAckAttempts,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

RenewCommitOk(w) ==
    /\ wState[w] \in {"running", "acking"}
    /\ wRenewInFlight[w]
    /\ rowExists /\ dbLockToken = wToken[w] /\ dbLockedUntil > now
    /\ dbLockedUntil' = now + LockTimeout
    /\ wLeaseDeadline' = [wLeaseDeadline EXCEPT ![w] = wAttemptStart[w] + LockTimeout]
    /\ wRetryDelay' = [wRetryDelay EXCEPT ![w] = 1]
    /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
    /\ retryRecovered' = (retryRecovered \/ wRetryDelay[w] > 1)
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wState, wToken, wAttemptStart, wHandlerDone, wAckAttempts,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

\* Helper for worker reaction to a retryable renewal error (either before or after DB commit).
HandleRetryableRenewalError(w) ==
    /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
    /\ IF Mode = "old_ack_none" THEN
           \* Old bug: cancel immediately on any error
           /\ wState' = [wState EXCEPT ![w] = IF wState[w] = "running" THEN "cancelling" ELSE wState[w]]
           /\ UNCHANGED wRetryDelay
       ELSE IF now + wRetryDelay[w] < wLeaseDeadline[w] THEN
           \* Fix: retry within lease deadline with exponential backoff
           /\ wRetryDelay' = [wRetryDelay EXCEPT ![w] = Min(wRetryDelay[w] * 2, MaxRetryDelay)]
           /\ UNCHANGED wState
       ELSE
           \* No safe retry window left before lease_deadline: cancel
           /\ wState' = [wState EXCEPT ![w] = IF wState[w] = "running" THEN "cancelling" ELSE wState[w]]
           /\ UNCHANGED wRetryDelay

RenewCommitReplyLost(w) ==
    /\ wState[w] \in {"running", "acking"}
    /\ wRenewInFlight[w]
    /\ rowExists /\ dbLockToken = wToken[w] /\ dbLockedUntil > now
    /\ dbLockedUntil' = now + LockTimeout
    /\ HandleRetryableRenewalError(w)
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wToken, wLeaseDeadline, wAttemptStart, wHandlerDone, wAckAttempts,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

RenewFailRetryable(w) ==
    /\ wState[w] \in {"running", "acking"}
    /\ wRenewInFlight[w]
    /\ HandleRetryableRenewalError(w)
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wToken, wLeaseDeadline, wAttemptStart, wHandlerDone, wAckAttempts,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

\* Permanent error: either lock genuinely gone/expired, OR a hostile provider
\* misclassified a transient error as permanent while the lock is still valid.
RenewFailPermanent(w) ==
    /\ wState[w] \in {"running", "acking"}
    /\ wRenewInFlight[w]
    /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
    /\ wState' = [wState EXCEPT ![w] = IF wState[w] = "running" THEN "cancelling" ELSE wState[w]]
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wToken, wLeaseDeadline, wRetryDelay, wAttemptStart, wHandlerDone, wAckAttempts,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

\* --------------------------------------------------------------------------
\* 3. Activity handler execution and cancellation grace wait
\* --------------------------------------------------------------------------
HandlerCompleteNormally(w) ==
    /\ wState[w] = "running"
    /\ wState' = [wState EXCEPT ![w] = "acking"]
    /\ wHandlerDone' = [wHandlerDone EXCEPT ![w] = "real_ok"]
    /\ wAckAttempts' = [wAckAttempts EXCEPT ![w] = 0]
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wToken, wLeaseDeadline, wRetryDelay, wRenewInFlight, wAttemptStart,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

HandlerFinishOrAbortOnCancel(w, outcome) ==
    /\ wState[w] = "cancelling"
    /\ outcome \in {"cancel_err", "cancel_ok_stub", "aborted"}
    /\ wState' = [wState EXCEPT ![w] = "cancel_cleanup"]
    /\ wHandlerDone' = [wHandlerDone EXCEPT ![w] = outcome]
    /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wToken, wLeaseDeadline, wRetryDelay, wAttemptStart, wAckAttempts,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

\* --------------------------------------------------------------------------
\* 4. Cancellation cleanup (run_activity_with_cancellation -> abandon_cancelled_activity)
\* --------------------------------------------------------------------------
CancelCleanupOldAckNone(w) ==
    /\ Mode = "old_ack_none"
    /\ wState[w] = "cancel_cleanup"
    /\ IF rowExists /\ dbLockToken = wToken[w] /\ dbLockedUntil > now THEN
           \* BUG (#56): deletes live row and queues no completion
           /\ rowExists' = FALSE
           /\ dbOwner' = "none"
           /\ dbLockToken' = 0
           /\ dbLockedUntil' = 0
           /\ ResetWorker(w)
           /\ UNCHANGED <<now, dbAttemptCount, nextToken, orchCancelled, orchCompletionQueued,
                          orchCompleted, orchCompletionKind, infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                          retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>
       ELSE
           \* Row gone/expired -> ack(None) fails, logs warnings, records infra error
           /\ infraErrorCount' = infraErrorCount + 1
           /\ cleanCancelDone' = (cleanCancelDone \/ orchCancelled)
           /\ ResetWorker(w)
           /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                          orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                          hadRetryableAbandonFault, hadAckFailure, retryRecovered, falseCancelRedelivered, staleAbandonRejected>>

CancelCleanupFaultAckOkStub(w) ==
    /\ Mode = "ack_ok_on_cancel"
    /\ wState[w] = "cancel_cleanup"
    /\ wHandlerDone[w] = "cancel_ok_stub"
    /\ rowExists /\ dbLockToken = wToken[w] /\ dbLockedUntil > now
    /\ rowExists' = FALSE
    /\ dbOwner' = "none"
    /\ dbLockToken' = 0
    /\ dbLockedUntil' = 0
    /\ orchCompletionQueued' = TRUE
    /\ orchCompletionKind' = "cancel_ok_stub"
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, dbAttemptCount, nextToken, orchCancelled, orchCompleted,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

CancelCleanupUnfencedAbandon(w) ==
    /\ Mode = "unfenced_abandon"
    /\ wState[w] = "cancel_cleanup"
    /\ rowExists
    /\ dbOwner' = "none"
    /\ dbLockToken' = 0
    /\ dbLockedUntil' = 0
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, rowExists, dbAttemptCount, nextToken, orchCancelled, orchCompletionQueued,
                   orchCompleted, orchCompletionKind, infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

AbandonOnCancelOk(w) ==
    /\ Mode \in {"fix", "infra_err_on_perm_abandon", "ack_ok_on_cancel"}
    /\ ~(Mode = "ack_ok_on_cancel" /\ wHandlerDone[w] = "cancel_ok_stub")
    /\ wState[w] = "cancel_cleanup"
    /\ rowExists /\ dbLockToken = wToken[w]
    /\ dbOwner' = "none"
    /\ dbLockToken' = 0
    /\ dbLockedUntil' = 0
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, rowExists, dbAttemptCount, nextToken, orchCancelled, orchCompletionQueued,
                   orchCompleted, orchCompletionKind, infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

AbandonOnCancelCommitReplyLost(w) ==
    /\ Mode \in {"fix", "infra_err_on_perm_abandon", "ack_ok_on_cancel"}
    /\ ~(Mode = "ack_ok_on_cancel" /\ wHandlerDone[w] = "cancel_ok_stub")
    /\ wState[w] = "cancel_cleanup"
    /\ rowExists /\ dbLockToken = wToken[w]
    /\ dbOwner' = "none"
    /\ dbLockToken' = 0
    /\ dbLockedUntil' = 0
    /\ infraErrorCount' = infraErrorCount + 1
    /\ hadRetryableAbandonFault' = TRUE
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, rowExists, dbAttemptCount, nextToken, orchCancelled, orchCompletionQueued,
                   orchCompleted, orchCompletionKind, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

AbandonOnCancelPermanentErr(w) ==
    /\ Mode \in {"fix", "infra_err_on_perm_abandon", "ack_ok_on_cancel"}
    /\ wState[w] = "cancel_cleanup"
    /\ (~rowExists \/ dbLockToken /= wToken[w])
    /\ staleAbandonRejected' = (staleAbandonRejected \/ (rowExists /\ dbOwner /= "none" /\ dbOwner /= w))
    /\ cleanCancelDone' = (cleanCancelDone \/ orchCancelled)
    /\ infraErrorCount' = IF Mode = "infra_err_on_perm_abandon" THEN infraErrorCount + 1 ELSE infraErrorCount
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   hadRetryableAbandonFault, hadAckFailure, retryRecovered, falseCancelRedelivered>>

AbandonOnCancelRetryableErr(w) ==
    /\ Mode \in {"fix", "infra_err_on_perm_abandon", "ack_ok_on_cancel"}
    /\ wState[w] = "cancel_cleanup"
    /\ infraErrorCount' = infraErrorCount + 1
    /\ hadRetryableAbandonFault' = TRUE
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

\* --------------------------------------------------------------------------
\* 5. Normal completion acknowledgement (ack_activity_completion_with_retry)
\* --------------------------------------------------------------------------
AckCompletionOk(w) ==
    /\ wState[w] = "acking"
    /\ rowExists /\ dbLockToken = wToken[w] /\ dbLockedUntil > now
    /\ rowExists' = FALSE
    /\ dbOwner' = "none"
    /\ dbLockToken' = 0
    /\ dbLockedUntil' = 0
    /\ orchCompletionQueued' = TRUE
    /\ orchCompletionKind' = "real_ok"
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, dbAttemptCount, nextToken, orchCancelled, orchCompleted,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

AckCompletionCommitReplyLost(w) ==
    /\ wState[w] = "acking"
    /\ rowExists /\ dbLockToken = wToken[w] /\ dbLockedUntil > now
    /\ rowExists' = FALSE
    /\ dbOwner' = "none"
    /\ dbLockToken' = 0
    /\ dbLockedUntil' = 0
    /\ orchCompletionQueued' = TRUE
    /\ orchCompletionKind' = "real_ok"
    /\ IF wAckAttempts[w] + 1 < MaxAckAttempts THEN
           /\ wAckAttempts' = [wAckAttempts EXCEPT ![w] = wAckAttempts[w] + 1]
           /\ UNCHANGED <<wState, wToken, wLeaseDeadline, wRetryDelay, wRenewInFlight, wAttemptStart, wHandlerDone>>
       ELSE
           /\ wState' = [wState EXCEPT ![w] = "ack_failed_abandon"]
           /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
           /\ UNCHANGED <<wToken, wLeaseDeadline, wRetryDelay, wAttemptStart, wHandlerDone, wAckAttempts>>
    /\ UNCHANGED <<now, dbAttemptCount, nextToken, orchCancelled, orchCompleted,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

AckCompletionFailRetryable(w) ==
    /\ wState[w] = "acking"
    /\ IF wAckAttempts[w] + 1 < MaxAckAttempts THEN
           /\ wAckAttempts' = [wAckAttempts EXCEPT ![w] = wAckAttempts[w] + 1]
           /\ UNCHANGED <<wState, wToken, wLeaseDeadline, wRetryDelay, wRenewInFlight, wAttemptStart, wHandlerDone>>
       ELSE
           /\ wState' = [wState EXCEPT ![w] = "ack_failed_abandon"]
           /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
           /\ UNCHANGED <<wToken, wLeaseDeadline, wRetryDelay, wAttemptStart, wHandlerDone, wAckAttempts>>
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

AckCompletionFailPermanent(w) ==
    /\ wState[w] = "acking"
    /\ (~rowExists \/ dbLockToken /= wToken[w] \/ dbLockedUntil <= now)
    /\ IF wAckAttempts[w] > 0 THEN
           \* Uncertain outcome after retry: do not abandon or record infra error
           /\ ResetWorker(w)
           /\ UNCHANGED <<infraErrorCount, hadRetryableAbandonFault, hadAckFailure>>
       ELSE
           /\ wState' = [wState EXCEPT ![w] = "ack_failed_abandon"]
           /\ wRenewInFlight' = [wRenewInFlight EXCEPT ![w] = FALSE]
           /\ UNCHANGED <<wToken, wLeaseDeadline, wRetryDelay, wAttemptStart, wHandlerDone, wAckAttempts,
                          infraErrorCount, hadRetryableAbandonFault, hadAckFailure>>
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

AbandonAfterAckFailure(w) ==
    /\ wState[w] = "ack_failed_abandon"
    /\ IF rowExists /\ dbLockToken = wToken[w] THEN
           /\ dbOwner' = "none"
           /\ dbLockToken' = 0
           /\ dbLockedUntil' = 0
       ELSE
           /\ UNCHANGED <<dbOwner, dbLockToken, dbLockedUntil>>
    /\ infraErrorCount' = infraErrorCount + 1
    /\ hadAckFailure' = TRUE
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, rowExists, dbAttemptCount, nextToken, orchCancelled, orchCompletionQueued,
                   orchCompleted, orchCompletionKind, hadRetryableAbandonFault,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

\* --------------------------------------------------------------------------
\* 6. Orchestrator & Environment transitions
\* --------------------------------------------------------------------------
OrchestratorCancel ==
    /\ ~orchCancelled
    /\ ~orchCompleted
    /\ ~orchCompletionQueued
    /\ orchCancelled' = TRUE
    /\ rowExists' = FALSE
    /\ dbOwner' = "none"
    /\ dbLockToken' = 0
    /\ dbLockedUntil' = 0
    /\ UNCHANGED <<now, dbAttemptCount, nextToken, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wState, wToken, wLeaseDeadline, wRetryDelay, wRenewInFlight, wAttemptStart,
                   wHandlerDone, wAckAttempts, infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

OrchestratorConsumeCompletion ==
    /\ orchCompletionQueued
    /\ ~orchCompleted
    /\ orchCompletionQueued' = FALSE
    /\ orchCompleted' = TRUE
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionKind,
                   wState, wToken, wLeaseDeadline, wRetryDelay, wRenewInFlight, wAttemptStart,
                   wHandlerDone, wAckAttempts, infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

AdvanceClock ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   wState, wToken, wLeaseDeadline, wRetryDelay, wRenewInFlight, wAttemptStart,
                   wHandlerDone, wAckAttempts, infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

WorkerCrash(w) ==
    /\ wState[w] /= "idle"
    /\ ResetWorker(w)
    /\ UNCHANGED <<now, rowExists, dbOwner, dbLockToken, dbLockedUntil, dbAttemptCount, nextToken,
                   orchCancelled, orchCompletionQueued, orchCompleted, orchCompletionKind,
                   infraErrorCount, hadRetryableAbandonFault, hadAckFailure,
                   retryRecovered, falseCancelRedelivered, staleAbandonRejected, cleanCancelDone>>

Next ==
    \/ OrchestratorCancel
    \/ OrchestratorConsumeCompletion
    \/ AdvanceClock
    \/ \E w \in Workers :
        \/ FetchWorkItem(w)
        \/ RenewStart(w)
        \/ RenewCommitOk(w)
        \/ RenewCommitReplyLost(w)
        \/ RenewFailRetryable(w)
        \/ RenewFailPermanent(w)
        \/ HandlerCompleteNormally(w)
        \/ \E outcome \in {"cancel_err", "cancel_ok_stub", "aborted"} :
               HandlerFinishOrAbortOnCancel(w, outcome)
        \/ CancelCleanupOldAckNone(w)
        \/ CancelCleanupFaultAckOkStub(w)
        \/ CancelCleanupUnfencedAbandon(w)
        \/ AbandonOnCancelOk(w)
        \/ AbandonOnCancelCommitReplyLost(w)
        \/ AbandonOnCancelPermanentErr(w)
        \/ AbandonOnCancelRetryableErr(w)
        \/ AckCompletionOk(w)
        \/ AckCompletionCommitReplyLost(w)
        \/ AckCompletionFailRetryable(w)
        \/ AckCompletionFailPermanent(w)
        \/ AbandonAfterAckFailure(w)
        \/ WorkerCrash(w)

Spec == Init /\ [][Next]_vars

\* --------------------------------------------------------------------------
\* Safety Invariants (User promises over durable state predicates)
\* --------------------------------------------------------------------------
TypeOK ==
    /\ now \in 0..MaxTime
    /\ rowExists \in BOOLEAN
    /\ dbOwner \in ({"none"} \cup Workers)
    /\ dbLockToken \in 0..MaxTokens
    /\ dbLockedUntil \in 0..(MaxTime + LockTimeout)
    /\ dbAttemptCount \in 0..MaxAttempts
    /\ nextToken \in 1..(MaxTokens + 1)
    /\ orchCancelled \in BOOLEAN
    /\ orchCompletionQueued \in BOOLEAN
    /\ orchCompleted \in BOOLEAN
    /\ orchCompletionKind \in {"none", "real_ok", "poison", "cancel_ok_stub"}
    /\ \A w \in Workers :
        /\ wState[w] \in {"idle", "running", "cancelling", "cancel_cleanup", "acking", "ack_failed_abandon"}
        /\ wToken[w] \in 0..MaxTokens
        /\ wLeaseDeadline[w] \in 0..(MaxTime + LockTimeout)
        /\ wRetryDelay[w] \in 1..MaxRetryDelay
        /\ wRenewInFlight[w] \in BOOLEAN
        /\ wAttemptStart[w] \in 0..MaxTime
        /\ wHandlerDone[w] \in {"none", "real_ok", "cancel_err", "cancel_ok_stub", "aborted"}
        /\ wAckAttempts[w] \in 0..MaxAckAttempts
    /\ infraErrorCount >= 0
    /\ hadRetryableAbandonFault \in BOOLEAN
    /\ hadAckFailure \in BOOLEAN

\* Promise 1: An uncancelled, incomplete activity is never lost from both queues.
NoLostActivity ==
    (~orchCancelled /\ ~orchCompleted) => (rowExists \/ orchCompletionQueued)

\* Promise 2: While a worker holds an active, unexpired lease on an uncancelled,
\* incomplete activity, no stale worker can release or steal its DB row.
LiveLeaseOwnership ==
    \A w \in Workers :
        (wState[w] \in {"running", "acking"}
         /\ ~orchCancelled
         /\ ~orchCompleted
         /\ ~orchCompletionQueued
         /\ wLeaseDeadline[w] > now)
        => (rowExists /\ dbOwner = w /\ dbLockToken = wToken[w])

\* Promise 3: A post-cancellation handler stub return is never committed as a completion.
NoBogusCancelCompletion ==
    orchCompletionKind /= "cancel_ok_stub"

\* Promise 4: In any run where the orchestration genuinely cancelled the activity
\* and no retryable abandon fault or completion-ack failure occurred, the worker
\* records zero activity infrastructure errors.
NoInfraErrorOnCleanCancel ==
    (orchCancelled /\ ~hadRetryableAbandonFault /\ ~hadAckFailure) => (infraErrorCount = 0)

\* --------------------------------------------------------------------------
\* Non-Vacuity Witness Canaries (negated; TLC must find a counterexample)
\* --------------------------------------------------------------------------
Canary_RetryableRenewalRecovers ==
    ~(retryRecovered /\ orchCompleted /\ dbAttemptCount = 1)

Canary_FalseCancelRedelivers ==
    ~(falseCancelRedelivered /\ orchCompleted /\ dbAttemptCount >= 2 /\ orchCompletionKind = "real_ok")

Canary_StaleAbandonFenced ==
    ~(staleAbandonRejected /\ orchCompleted /\ orchCompletionKind = "real_ok")

Canary_CleanCancelZeroInfraError ==
    ~(cleanCancelDone /\ orchCancelled /\ infraErrorCount = 0)

=============================================================================
