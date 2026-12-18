------------------------ MODULE MissingInstanceFetch ------------------------
(*
 * Finite TLA+ model of Issue #79 Part 1 (Fix 1):
 * Fetching and handling orchestrator-queue messages for an instance that has
 * no persisted history and no StartOrchestration/ContinueAsNew in the batch.
 *
 * Models:
 *   - Two instances: "child" (initially has no history) and "other" (ready start).
 *   - Three message kinds on "child":
 *       1. CancelInstance (may arrive before "child"'s delayed StartOrchestration,
 *          or for a ghost instance that never starts).
 *       2. OtherMsg (any non-start, non-cancel message such as ExternalRaised or
 *          a late SubOrchCompleted reply to a deleted parent).
 *       3. StartOrchestration (may be hidden behind an abandon delay and become
 *          visible later, or never appear).
 *   - Ordered orchestrator_queue selection by lowest visible message id
 *     (matching SQLite's `ORDER BY q.id LIMIT 1`).
 *   - Retry budget `Budget` (3 in finite TLC checks; default 10 in RuntimeOptions).
 *   - Modes:
 *       "fix"        : SQLite hands missing-instance batch to dispatcher;
 *                      dispatcher abandons CancelInstance with delay while
 *                      attempt < Budget, drops at attempt >= Budget with counter,
 *                      and drops OtherMsg immediately.
 *       "old_sqlite" : SQLite rolls back non-QueueMessage missing-instance batch,
 *                      leaving it unclaimed and visible at lowest id (blocks "other").
 *       "old_drop"   : Dispatcher drops missing-instance CancelInstance immediately
 *                      on attempt 1 (losing early cancels before delayed starts).
 *   - Hostile environment:
 *       * Worker crash / lock expiry after fetch (up to Budget + 1 times, so
 *         attempt_count can reach and exceed Budget while the cancel is still
 *         visible; attempt_count stays incremented and saturates at Budget + 1).
 *       * Transient abandon or ack failure (modelled by ChildLockExpires).
 *       * Child start becoming visible at any point, or never (no fairness on
 *         ChildStartBecomesVisible).
 *       * Concurrent non-cancel message arrival.
 *
 * Not modelled:
 *   - Wall-clock backoff arithmetic (1s * 2^(attempt-1) capped at 60s); modelled
 *     as delayed -> visible transitions and verified in Rust tests.
 *   - QueueMessage-only orphan batches (dropped inside provider; covered by
 *     test_orphan_queue_messages_dropped).
 *   - history_error deserialization failures (separate guard before Fix 1).
 *   - Multi-execution ContinueAsNew histories (treated as has_start = TRUE).
 *   - Unbounded infinite crash livelock (lockExpiries is bounded at Budget + 1
 *     for liveness checking).
 *)

EXTENDS Naturals

CONSTANTS
    Mode,              \* "fix", "old_sqlite", or "old_drop"
    Budget,            \* Retry budget for missing-instance CancelInstance (e.g. 3)
    IncludeCancel,     \* TRUE to enqueue a CancelInstance for "child"
    AllowChildStart,   \* TRUE if "child"'s StartOrchestration can become visible
    IncludeOtherMsg    \* TRUE to include an orphan non-cancel message for "child"

MaxLockExpiries == Budget + 1
SaturateInc(n) == IF n <= Budget THEN n + 1 ELSE Budget + 1

VARIABLES
    \* Queue state for "child" (ids 1..3 are lower than "other"'s id 4,
    \* creating the exact head-of-line blocking geometry)
    cancelState,       \* "absent" | "visible" | "delayed" | "locked" | "dropped" | "consumed"
    cancelAttempts,    \* 0..(Budget + 1) (saturated fetch increments on CancelInstance)
    otherMsgState,     \* "absent" | "visible" | "delayed" | "locked" | "dropped" | "consumed"
    startState,        \* "absent" | "hidden" | "visible" | "locked" | "consumed"

    \* Queue & execution state for "other" (id 4, behind "child" in queue order)
    otherStartState,   \* "visible" | "locked" | "consumed"
    otherStatus,       \* "NotFound" | "Completed"

    \* Execution state for "child"
    childHistory,      \* BOOLEAN: TRUE once "child" has persisted OrchestrationStarted
    childStatus,       \* "NotFound" | "Running" | "Cancelled"

    \* Lock holder (at most one active fetch per instance)
    childLocked,       \* BOOLEAN
    childBatchHasStart,\* BOOLEAN: snapshot of whether locked batch had Start
    childBatchHasCancel,\* BOOLEAN: snapshot of whether locked batch had Cancel
    childBatchHasOther,\* BOOLEAN: snapshot of whether locked batch had OtherMsg
    childBatchAttempt, \* 0..(Budget + 1): max attempt_count of locked batch
    otherLocked,       \* BOOLEAN

    \* Hostile-fault counter & observability / promise-tracking state
    lockExpiries,              \* 0..MaxLockExpiries: transient crashes / lock expiries
    droppedCounter,            \* 0..1: duroxide_missing_instance_cancels_dropped_total
    startAppearedBeforeBudget  \* BOOLEAN: child Start became visible while cancelAttempts < Budget

vars == <<
    cancelState, cancelAttempts, otherMsgState, startState,
    otherStartState, otherStatus,
    childHistory, childStatus,
    childLocked, childBatchHasStart, childBatchHasCancel, childBatchHasOther, childBatchAttempt,
    otherLocked,
    lockExpiries, droppedCounter, startAppearedBeforeBudget
>>

\* Lowest-id visible instance rule (SQLite ORDER BY q.id LIMIT 1):
\* "child" messages have ids 1..3; "other" start has id 4.
ChildHasVisible ==
    cancelState = "visible" \/ otherMsgState = "visible" \/ startState = "visible"

OtherHasVisible ==
    otherStartState = "visible"

ChildSelectable ==
    ~childLocked /\ ChildHasVisible

OtherSelectable ==
    ~otherLocked /\ OtherHasVisible /\ ~ChildSelectable

\* Explicit terminal predicate: every queued work item has been settled (or is
\* an optional hidden child start that never arrived) and "other" completed.
Terminal ==
    /\ otherStatus = "Completed"
    /\ ~childLocked /\ ~otherLocked
    /\ cancelState \in {"absent", "dropped", "consumed"}
    /\ otherMsgState \in {"absent", "dropped", "consumed"}
    /\ startState \in {"absent", "hidden", "consumed"}

Init ==
    /\ cancelState = IF IncludeCancel THEN "visible" ELSE "absent"
    /\ cancelAttempts = 0
    /\ otherMsgState = IF IncludeOtherMsg THEN "visible" ELSE "absent"
    /\ startState = IF AllowChildStart THEN "hidden" ELSE "absent"
    /\ otherStartState = "visible"
    /\ otherStatus = "NotFound"
    /\ childHistory = FALSE
    /\ childStatus = "NotFound"
    /\ childLocked = FALSE
    /\ childBatchHasStart = FALSE
    /\ childBatchHasCancel = FALSE
    /\ childBatchHasOther = FALSE
    /\ childBatchAttempt = 0
    /\ otherLocked = FALSE
    /\ lockExpiries = 0
    /\ droppedCounter = 0
    /\ startAppearedBeforeBudget = FALSE

(* ---- Environment transitions ---- *)

\* Delayed rows from an abandoned batch become visible again when visible_at <= now.
DelayExpires ==
    /\ (cancelState = "delayed" \/ otherMsgState = "delayed")
    /\ cancelState' = IF cancelState = "delayed" THEN "visible" ELSE cancelState
    /\ otherMsgState' = IF otherMsgState = "delayed" THEN "visible" ELSE otherMsgState
    /\ UNCHANGED <<
        cancelAttempts, startState,
        otherStartState, otherStatus,
        childHistory, childStatus,
        childLocked, childBatchHasStart, childBatchHasCancel, childBatchHasOther, childBatchAttempt,
        otherLocked,
        lockExpiries, droppedCounter, startAppearedBeforeBudget
       >>

\* Child's hidden StartOrchestration becomes visible (its earlier abandon delay elapsed).
\* Optional environment event (no fairness: a ghost child's start may never appear).
ChildStartBecomesVisible ==
    /\ startState = "hidden"
    /\ startState' = "visible"
    \* Record whether start appeared within the retry budget (before cancel exhausted Budget).
    /\ startAppearedBeforeBudget' =
        IF cancelAttempts < Budget THEN TRUE ELSE startAppearedBeforeBudget
    /\ UNCHANGED <<
        cancelState, cancelAttempts, otherMsgState,
        otherStartState, otherStatus,
        childHistory, childStatus,
        childLocked, childBatchHasStart, childBatchHasCancel, childBatchHasOther, childBatchAttempt,
        otherLocked,
        lockExpiries, droppedCounter
       >>

\* Hostile environment: worker crashes or abandon/ack fails transiently while holding "child" lock.
\* Lock expires; locked messages become visible again while keeping incremented attempt_count.
ChildLockExpires ==
    /\ childLocked
    /\ lockExpiries < MaxLockExpiries
    /\ lockExpiries' = lockExpiries + 1
    /\ childLocked' = FALSE
    /\ cancelState' = IF cancelState = "locked" THEN "visible" ELSE cancelState
    /\ otherMsgState' = IF otherMsgState = "locked" THEN "visible" ELSE otherMsgState
    /\ startState' = IF startState = "locked" THEN "visible" ELSE startState
    /\ childBatchHasStart' = FALSE
    /\ childBatchHasCancel' = FALSE
    /\ childBatchHasOther' = FALSE
    /\ childBatchAttempt' = 0
    /\ UNCHANGED <<
        cancelAttempts, otherStartState, otherStatus,
        childHistory, childStatus, otherLocked,
        droppedCounter, startAppearedBeforeBudget
       >>

(* ---- Provider fetch actions ---- *)

\* ProviderFetchMissing: SQLite fetches a batch for "child" with no history and no Start.
\* Matches real code: SQLite fetches at any attempt_count (no attempt < Budget guard)
\* and increments attempt_count (saturated at Budget + 1 for finite state space).
ProviderFetchMissing ==
    /\ ChildSelectable
    /\ ~childHistory
    /\ startState /= "visible"
    /\ (cancelState = "visible" \/ otherMsgState = "visible")
    /\ IF Mode = "old_sqlite" THEN
           \* Old SQLite bug: rolls back transaction, leaves rows visible at lowest id.
           \* "child" remains selectable forever (unless Start appears), starving "other".
           UNCHANGED vars
       ELSE
           \* Fix (and PostgreSQL): lock visible rows, increment attempt_count, hand to dispatcher.
           /\ childLocked' = TRUE
           /\ childBatchHasStart' = FALSE
           /\ childBatchHasCancel' = (cancelState = "visible")
           /\ childBatchHasOther' = (otherMsgState = "visible")
           /\ cancelState' = IF cancelState = "visible" THEN "locked" ELSE cancelState
           /\ otherMsgState' = IF otherMsgState = "visible" THEN "locked" ELSE otherMsgState
           /\ cancelAttempts' =
               IF cancelState = "visible" THEN SaturateInc(cancelAttempts) ELSE cancelAttempts
           /\ childBatchAttempt' =
               IF cancelState = "visible" THEN SaturateInc(cancelAttempts) ELSE 1
           /\ UNCHANGED <<
                startState, otherStartState, otherStatus,
                childHistory, childStatus, otherLocked,
                lockExpiries, droppedCounter, startAppearedBeforeBudget
              >>

\* ProviderFetchChildExecutable: fetch for "child" when either history exists or Start is visible.
ProviderFetchChildExecutable ==
    /\ ChildSelectable
    /\ (childHistory \/ startState = "visible")
    /\ childLocked' = TRUE
    /\ childBatchHasStart' = (startState = "visible")
    /\ childBatchHasCancel' = (cancelState = "visible")
    /\ childBatchHasOther' = (otherMsgState = "visible")
    /\ startState' = IF startState = "visible" THEN "locked" ELSE startState
    /\ cancelState' = IF cancelState = "visible" THEN "locked" ELSE cancelState
    /\ otherMsgState' = IF otherMsgState = "visible" THEN "locked" ELSE otherMsgState
    /\ cancelAttempts' =
        IF cancelState = "visible" THEN SaturateInc(cancelAttempts) ELSE cancelAttempts
    /\ childBatchAttempt' =
        IF cancelState = "visible" THEN SaturateInc(cancelAttempts) ELSE 1
    /\ UNCHANGED <<
        otherStartState, otherStatus,
        childHistory, childStatus, otherLocked,
        lockExpiries, droppedCounter, startAppearedBeforeBudget
       >>

\* ProviderFetchOther: fetch ready StartOrchestration for "other".
ProviderFetchOther ==
    /\ OtherSelectable
    /\ otherLocked' = TRUE
    /\ otherStartState' = "locked"
    /\ UNCHANGED <<
        cancelState, cancelAttempts, otherMsgState, startState,
        otherStatus, childHistory, childStatus,
        childLocked, childBatchHasStart, childBatchHasCancel, childBatchHasOther, childBatchAttempt,
        lockExpiries, droppedCounter, startAppearedBeforeBudget
       >>

(* ---- Dispatcher actions ---- *)

\* DispatcherRetryCancel + AbandonCancelWithDelay:
\* Missing-instance batch with CancelInstance and attempt < Budget -> abandon with delay.
DispatcherRetryCancel ==
    /\ Mode = "fix"
    /\ childLocked
    /\ ~childHistory
    /\ ~childBatchHasStart
    /\ childBatchHasCancel
    /\ childBatchAttempt < Budget
    /\ childLocked' = FALSE
    /\ cancelState' = "delayed"
    /\ otherMsgState' = IF otherMsgState = "locked" THEN "delayed" ELSE otherMsgState
    /\ childBatchHasStart' = FALSE
    /\ childBatchHasCancel' = FALSE
    /\ childBatchHasOther' = FALSE
    /\ childBatchAttempt' = 0
    /\ UNCHANGED <<
        cancelAttempts, startState,
        otherStartState, otherStatus,
        childHistory, childStatus, otherLocked,
        lockExpiries, droppedCounter, startAppearedBeforeBudget
       >>

\* DispatcherDropCancelAtBudget + AckDropMissing:
\* Missing-instance batch with CancelInstance at attempt >= Budget (or attempt 1 in old_drop)
\* -> ack empty (drop) with warning and increment counter.
DispatcherDropCancelAtBudget ==
    /\ childLocked
    /\ ~childHistory
    /\ ~childBatchHasStart
    /\ childBatchHasCancel
    /\ (Mode = "old_drop" \/ (Mode = "fix" /\ childBatchAttempt >= Budget))
    /\ childLocked' = FALSE
    /\ cancelState' = "dropped"
    /\ otherMsgState' = IF otherMsgState = "locked" THEN "dropped" ELSE otherMsgState
    /\ droppedCounter' = droppedCounter + 1
    /\ childBatchHasStart' = FALSE
    /\ childBatchHasCancel' = FALSE
    /\ childBatchHasOther' = FALSE
    /\ childBatchAttempt' = 0
    /\ UNCHANGED <<
        cancelAttempts, startState,
        otherStartState, otherStatus,
        childHistory, childStatus, otherLocked,
        lockExpiries, startAppearedBeforeBudget
       >>

\* DispatcherDropOtherMissing + AckDropMissing:
\* Missing-instance batch with NO CancelInstance and NO Start -> drop at once with warning.
DispatcherDropOtherMissing ==
    /\ childLocked
    /\ ~childHistory
    /\ ~childBatchHasStart
    /\ ~childBatchHasCancel
    /\ childBatchHasOther
    /\ childLocked' = FALSE
    /\ otherMsgState' = "dropped"
    /\ childBatchHasStart' = FALSE
    /\ childBatchHasCancel' = FALSE
    /\ childBatchHasOther' = FALSE
    /\ childBatchAttempt' = 0
    /\ UNCHANGED <<
        cancelState, cancelAttempts, startState,
        otherStartState, otherStatus,
        childHistory, childStatus, otherLocked,
        lockExpiries, droppedCounter, startAppearedBeforeBudget
       >>

\* DispatcherRunChild: execute "child" turn (start, start+cancel, or cancel running child).
DispatcherRunChild ==
    /\ childLocked
    /\ (childHistory \/ childBatchHasStart)
    /\ childLocked' = FALSE
    /\ childHistory' = TRUE
    /\ startState' = IF startState = "locked" THEN "consumed" ELSE startState
    /\ cancelState' = IF cancelState = "locked" THEN "consumed" ELSE cancelState
    /\ otherMsgState' = IF otherMsgState = "locked" THEN "consumed" ELSE otherMsgState
    /\ childStatus' =
        IF childBatchHasCancel \/ childStatus = "Cancelled" THEN "Cancelled"
        ELSE "Running"
    /\ childBatchHasStart' = FALSE
    /\ childBatchHasCancel' = FALSE
    /\ childBatchHasOther' = FALSE
    /\ childBatchAttempt' = 0
    /\ UNCHANGED <<
        cancelAttempts, otherStartState, otherStatus, otherLocked,
        lockExpiries, droppedCounter, startAppearedBeforeBudget
       >>

\* DispatcherRunOther: execute "other" turn and complete it.
DispatcherRunOther ==
    /\ otherLocked
    /\ otherLocked' = FALSE
    /\ otherStartState' = "consumed"
    /\ otherStatus' = "Completed"
    /\ UNCHANGED <<
        cancelState, cancelAttempts, otherMsgState, startState,
        childHistory, childStatus,
        childLocked, childBatchHasStart, childBatchHasCancel, childBatchHasOther, childBatchAttempt,
        lockExpiries, droppedCounter, startAppearedBeforeBudget
       >>

SystemNext ==
    \/ DelayExpires
    \/ ChildStartBecomesVisible
    \/ ChildLockExpires
    \/ ProviderFetchMissing
    \/ ProviderFetchChildExecutable
    \/ ProviderFetchOther
    \/ DispatcherRetryCancel
    \/ DispatcherDropCancelAtBudget
    \/ DispatcherDropOtherMissing
    \/ DispatcherRunChild
    \/ DispatcherRunOther

\* Explicit terminal self-loop so TLC deadlock checking runs without -deadlock:
\* any non-terminal stuck state (where no SystemNext action is enabled) fails as a deadlock.
Done == Terminal /\ UNCHANGED vars

Next == SystemNext \/ Done

\* Weak fairness on timers, provider fetches, and dispatcher actions.
\* No fairness on ChildStartBecomesVisible (start may never arrive) or ChildLockExpires.
Fairness ==
    /\ WF_vars(DelayExpires)
    /\ WF_vars(ProviderFetchMissing)
    /\ WF_vars(ProviderFetchChildExecutable)
    /\ WF_vars(ProviderFetchOther)
    /\ WF_vars(DispatcherRetryCancel)
    /\ WF_vars(DispatcherDropCancelAtBudget)
    /\ WF_vars(DispatcherDropOtherMissing)
    /\ WF_vars(DispatcherRunChild)
    /\ WF_vars(DispatcherRunOther)

Spec == Init /\ [][Next]_vars /\ Fairness

(* ---- Safety Invariants (User Promises) ---- *)

TypeOK ==
    /\ cancelState \in {"absent", "visible", "delayed", "locked", "dropped", "consumed"}
    /\ cancelAttempts \in 0..(Budget + 1)
    /\ otherMsgState \in {"absent", "visible", "delayed", "locked", "dropped", "consumed"}
    /\ startState \in {"absent", "hidden", "visible", "locked", "consumed"}
    /\ otherStartState \in {"visible", "locked", "consumed"}
    /\ otherStatus \in {"NotFound", "Completed"}
    /\ childHistory \in BOOLEAN
    /\ childStatus \in {"NotFound", "Running", "Cancelled"}
    /\ childLocked \in BOOLEAN
    /\ childBatchAttempt \in 0..(Budget + 1)
    /\ otherLocked \in BOOLEAN
    /\ lockExpiries \in 0..MaxLockExpiries
    /\ droppedCounter \in 0..1
    /\ startAppearedBeforeBudget \in BOOLEAN

\* Promise 2 (safety): A cancel whose child start appeared within the budget is never dropped.
Inv_EarlyCancelDelivers ==
    ~(startAppearedBeforeBudget /\ cancelState = "dropped")

\* Promise 3 (safety): A cancel is dropped only after reaching the retry budget, only when
\* no child start appeared within the budget, and increments the drop counter exactly once.
Inv_DropOnlyAfterBudget ==
    /\ (cancelState = "dropped") =>
        (cancelAttempts >= Budget /\ ~startAppearedBeforeBudget /\ droppedCounter = 1)
    /\ (droppedCounter > 0) => (cancelState = "dropped")

(* ---- Liveness Properties (User Promises under Weak Fairness) ---- *)

\* Promise 1 (liveness): A message for a missing instance never blocks a ready message
\* of another instance — "other" always eventually completes, even if "child" never starts.
Live_NoQueueBlock ==
    <>(otherStatus = "Completed")

\* Promise 2 (liveness): A cancel whose child start appears within the budget eventually
\* cancels that child.
Live_EarlyCancelDelivers ==
    (IncludeCancel /\ startAppearedBeforeBudget) ~> (childStatus = "Cancelled")

(* ---- Non-Vacuity Witness Canaries (negated; TLC must emit a counterexample trace) ---- *)

\* Witness 1: "other" completes while "child"'s cancel is delayed in the queue.
Canary_OtherInstanceRuns ==
    ~(otherStatus = "Completed" /\ cancelState = "delayed")

\* Witness 2: Early cancel arrived before child start, retried, and cancelled the child.
Canary_EarlyCancelDelivers ==
    ~(childStatus = "Cancelled" /\ cancelAttempts >= 2 /\ startAppearedBeforeBudget)

\* Witness 3: Cancel for a ghost instance that never starts is dropped at Budget with counter = 1,
\* after "other" completed.
Canary_CancelDropsAfterBudget ==
    ~(cancelState = "dropped" /\ droppedCounter = 1 /\ cancelAttempts >= Budget /\ otherStatus = "Completed")

\* Witness 4: Non-cancel orphan message for missing instance is dropped at once and "other" completes.
Canary_OtherMsgDropped ==
    ~(otherMsgState = "dropped" /\ droppedCounter = 0 /\ otherStatus = "Completed")

=============================================================================
