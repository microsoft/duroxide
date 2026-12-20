# Durable handles for activities and sub-orchestrations

**Proposal for review** · [Duroxide issue 79](https://github.com/microsoft/duroxide/issues/79) · Baseline: Duroxide 0.3.0

**Implementation:** five stacked pull requests, listed in section 9. This revision adds section 2.5, the provider support record in sections 4.3 and 6, and section 7.1.

## 1. What cannot be expressed today?

An export takes eight minutes. After five minutes, a supervisor should report that the export is slow, start a fresh history and keep waiting. At eight minutes it should return the original export's result, without submitting another export.

Two things make this difficult. The supervisor needs to **stop waiting without stopping the work**. It also needs to **keep the result when the execution that started the work no longer exists**.

| Scenario | What happens today | What we want |
|---|---|---|
| A timer wins a race against an unfinished activity or child passed by value. | Dropping the losing future requests cancellation. | End just this wait. Let the caller decide whether to cancel. |
| The supervisor continues as new while work runs. | Outstanding activities are cancelled. A child may continue, but the successor rejects a reply addressed to the old execution. | Keep the original work and accept its outcome in the new execution. |
| A controller has 12 jobs, a command queue and a deadline. | Joining the jobs waits for all of them. A fixed-arity race cannot directly select from a changing list. | Process one result at a time while remaining responsive to commands and deadlines. |
| Two jobs finish while the supervisor is rolling over. | Passing job names alone cannot recover the unread results. | Preserve both results until the supervisor takes them or gives them up. |

Rust can borrow a future across races with `&mut` inside one execution. That is enough for many soft timeouts. A borrow cannot cross a history boundary. Fire-and-forget starts have the opposite problem: the starter has no result to await.

The proposal makes ownership explicit. Ordinary futures keep their current rules. Applications that need longer lifetimes opt in when they schedule the work.

**Why this matters for a Workflow controller.** The controller described in [issue 79](https://github.com/microsoft/duroxide/issues/79) uses independent helpers. Each helper records a result and sends a wake message. The controller also checks whether the helper died before reporting back.

A handle could replace that wake and the routine status check for tracked work. It would not replace a shared decision record when an approval, deadline or external writer can win. The order of ready handles is not the order of database commits.

## 2. The experience we want

The supervisor detaches the **handle from the future**, not the work from the supervisor. The same orchestration instance owns the operation across executions.

```rust
// Proposed Rust API. Start one export; create as many waits as needed.
let export = ctx.schedule_activity("Export", "42").detach_handle()?;
let ready = ctx.wait_on(&export).await?;
let path = ready.take()?;
```

| Term | Meaning |
|---|---|
| Execution | One history of an orchestration instance. Continue-as-new starts another execution of that instance. |
| Handle | A serializable name for one owned operation. It has no worker connection or live context. |
| Wait | A temporary future. Dropping it does not change the operation or its outcome. |
| Claim | A temporary reference to a ready result. Taking the result releases the handle. |
| Record | The runtime's durable state behind a handle, including any result the caller has not taken. |

### 2.1 Start once, warn once and take the result

The following examples show proposed APIs, not calls available in the released packages. The initial input is `{"job":"42"}`. The successor receives `{"export":{"id":"..."}}`.

```rust
use duroxide::{DurableHandle, Either2, OrchestrationContext};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum State {
    Start { job: String },
    Resume { export: DurableHandle },
}

async fn supervisor(ctx: OrchestrationContext, raw: String) -> Result<String, String> {
    let state: State = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    let export = match state {
        State::Start { job } => ctx.schedule_activity("Export", job).detach_handle()?,
        State::Resume { export } => return Ok(ctx.wait_on(&export).await?.take()?),
    };

    let warning = ctx.schedule_timer(Duration::from_secs(300));
    match ctx.select2(ctx.wait_on(&export), warning).await {
        Either2::First(ready) => Ok(ready?.take()?),
        Either2::Second(()) => {
            ctx.set_custom_status("Export is still running");
            ctx.continue_as_new_typed(&State::Resume { export }).await
        }
    }
}
```

| Time | Application | Runtime |
|---|---|---|
| 0 min | Schedule `Export` and detach its handle. | Commit the marked schedule and one work item together. |
| 5 min | The timer wins. Report progress and pass the handle to the next execution. | Drop the wait. Carry the record. Do not cancel or reissue the export. |
| 6 min | The new execution waits on the same handle. | The original history can be pruned. A replacement worker can still recover the scheduling context. |
| 8 min | Take the result and return it. | Accept the matching reply, then record the release. |

If the export finishes in four minutes, the first execution takes the result. No rollover is necessary. If the export fails, the wait still produces a claim. The take reports the failure.

### 2.2 The same supervisor in Node.js and Python

Detach, take, cancel and release are synchronous. Yield a wait, a timer, a race or a rollover. Never yield a task after detaching it.

```javascript
runtime.registerOrchestration("Supervisor", function* (ctx, state) {
  if (state.export) {
    const ready = yield ctx.waitOn(state.export);
    return ready.takeTyped();
  }
  const handle = ctx.scheduleActivity("Export", state.job).detachHandle();
  const first = yield ctx.race(ctx.waitOn(handle), ctx.scheduleTimer(300_000));
  if (first.index === 0) return first.value.takeTyped();
  ctx.setCustomStatus("Export is still running");
  yield ctx.continueAsNew({ export: handle });
});
```

```python
@runtime.register_orchestration("Supervisor")
def supervisor(ctx, state):
    if "export" in state:
        ready = yield ctx.wait_on(state["export"])
        return ready.take_typed()
    handle = ctx.schedule_activity("Export", state["job"]).detach_handle()
    first = yield ctx.race(ctx.wait_on(handle), ctx.schedule_timer(300_000))
    if first["index"] == 0:
        return first["value"].take_typed()
    ctx.set_custom_status("Export is still running")
    yield ctx.continue_as_new({"export": handle})
```

Use the same pattern for a child: replace the activity schedule with `schedule_sub_orchestration` or `scheduleSubOrchestration`. Only the scheduling call changes.

### 2.3 Wait for any result without cancelling the others

An invoice child and a manifest activity produce two files. The supervisor wants each file as soon as it is ready. It must also read shipping notes without resetting a one-minute deadline.

```javascript
// Generator body. The clock yields Unix milliseconds; timers take a delay.
const deadline = (yield ctx.utcNow()) + 60_000;
const pending = [
  ctx.scheduleSubOrchestration("RenderInvoice", orderId).detachHandle(),
  ctx.scheduleActivity("BuildManifest", orderId).withTag("shipping").detachHandle(),
];
const files = [], notes = [];
while (pending.length) {
  const left = deadline - (yield ctx.utcNow());
  if (left <= 0) throw new Error("Package deadline reached");
  const winner = yield ctx.race(
    ctx.waitOnAny(pending), ctx.dequeueEvent("notes"), ctx.scheduleTimer(left)
  );
  if (winner.index === 2) throw new Error("Package deadline reached");
  if (winner.index === 1) {
    notes.push(winner.value);
    continue;
  }
  const { index, claim } = winner.value;
  files.push(claim.takeTyped());
  pending.splice(index, 1);
}
return { files, notes };
```

The outer index identifies the event. The inner index identifies the operation within the submitted list.

| Time | Event | Outer index | Inner index | Next wait |
|---|---|---:|---:|---|
| 5 s | A note arrives. | 1 | None | Both operations, 55 s left |
| 12 s | The manifest finishes first. | 0 | 1 | Invoice only, 48 s left |
| 20 s | The invoice finishes. | 0 | 0 | Return both files and the note |

If the deadline wins, this example fails the supervisor. Ending the supervisor requests cancellation of outstanding work. Losing a wait did not cause that cancellation.

The proposed list wait accepts handles, not arbitrary futures. In Rust it fits one branch of `select3`. Node.js and Python would accept a third race argument alongside the existing two-argument form.

### 2.4 Why return a claim?

Suppose `join` waits on two handles. The first result arrives at two seconds. At five seconds a timer wins and the caller drops the incomplete join. The second result arrives at twelve seconds.

If the first wait consumed its result, the caller would lose that result inside the discarded join. With claims, the first result remains available. The caller can wait again and take both results.

Multiple waits can observe readiness. Only one take succeeds. A claim is neither a reservation nor a lock.

### 2.5 Futures and tasks

Readers who know Rust async can map the proposal to familiar terms. A `DurableFuture` acts like a future that stops its work when dropped. A handle acts like a `JoinHandle` whose task belongs to the orchestration instance, not to one execution.

| Rust async | Durable handles | Difference |
|---|---|---|
| Drop an unfinished future | Drop an ordinary `DurableFuture` | Unchanged by this proposal. The runtime requests cancellation of the scheduled work. |
| `tokio::spawn(future)` | `future.detach_handle()` | Only a pending schedule converts. The start commits with the turn, so a crash before commit starts nothing. |
| `JoinHandle` | `DurableHandle` | The handle is a serializable name. The application passes it across continue-as-new, and the runtime carries its record. |
| Poll `&mut JoinHandle` in `select!` | `ctx.wait_on(&h)` | A lost race drops only the wait. The work and any result stay. |
| Await the `JoinHandle` for its output | `claim.take()` | The output moves out once. A second take returns `Unknown`. |
| `JoinHandle::abort()` | `ctx.cancel_handle(&h, reason)` | The request is durable. The record keeps the final outcome, which can still be success. |
| Drop a `JoinHandle` and let the task run | No equivalent | Forgetting a handle does not release it. The owner's end cancels the work. |
| Abort the task and ignore its output | `ctx.release_handle(&h)` | The runtime cancels running work and discards a later reply. |
| Shut down the runtime | The owner completes, fails or is cancelled | Outstanding owned work is cancelled. Untaken results are discarded. |

Owned work therefore stays bounded. Its lifetime ends with its owning instance, and section 6 limits what each rollover carries.

The proposal keeps the name handle. The Node.js and Python packages already use task for the descriptor that a schedule call returns.

## 3. Proposed API contract

The public handle contains only an opaque `id`. Only the owning instance can resolve it. Copying the JSON into another orchestration does not transfer ownership.

| Rust | Node.js | Python | Contract |
|---|---|---|---|
| `future.detach_handle()` | `task.detachHandle()` | `task.detach_handle()` | Convert a pending schedule. Return `DurableHandle` immediately. |
| `ctx.wait_on(&h)` | `ctx.waitOn(h)` | `ctx.wait_on(h)` | A `DurableHandleWait` yields a `DurableHandleClaim`. |
| `ctx.wait_on_any(&list)` | `ctx.waitOnAny(list)` | `ctx.wait_on_any(list)` | A `DurableHandleAnyWait` yields `(index, claim)` in Rust and Python, or `{ index, claim }` in Node.js. |
| `claim.take()` | `claim.take()` | `claim.take()` | Return the raw result text or report the operation failure. Release the record in either case. |
| `claim.take_typed::<T>()` | `claim.takeTyped()` | `claim.take_typed()` | Decode and release. A Rust type mismatch leaves the raw result available. |
| `ctx.cancel_handle(&h, reason)` | `ctx.cancelHandle(h, reason)` | `ctx.cancel_handle(h, reason)` | Request cancellation. Keep the record for the final outcome. |
| `ctx.release_handle(&h)` | `ctx.releaseHandle(h)` | `ctx.release_handle(h)` | Give up the outcome. Request cancellation if still running. Remove the record. |

**Eligible work.** Support plain, typed and versioned children with generated ids. Support plain, typed and session-bound activities, including routing tags set before detach. A retry loop is not one schedule. Each explicit retry receives a new handle.

**When to detach.** In Rust, call `detach_handle` before the runtime collects the pending start. Chaining it onto the schedule is the simplest way. An await that returns immediately need not close this window. An await that suspends the orchestration does.

A rejected pending detach removes its pending start without allocating an id. A late Rust call consumes the ordinary future. Its usual drop behaviour applies. A binding rejects reuse of a previously yielded or detached descriptor without changing the operation it already started.

**Selection.** Snapshot ids in caller order. At each poll, validate every member before selecting. Among settled members visible at the first ready poll, choose the lowest zero-based position. Success, failure and cancellation all qualify.

Duplicates are legal. Remove every copy of a consumed or released id before waiting again. A timer or command can win without consuming any handle. Keep the deadline separately if the timer must span executions.

| `DurableHandleError` | When it occurs | What remains |
|---|---|---|
| `Unsupported` | The execution or required provider capability is incompatible. | No new owned work. |
| `NotDetachable(reason)` | Unsupported kind, explicit child id, user transform, closed window or exhausted identity range. | No new handle. A pending refusal starts nothing. |
| `Empty` | The list has no members. | Use the queue or timer alone. |
| `Unknown` | A handle is foreign, absent, released or already taken. | A failed list wait consumes no member, even a ready one. |
| `Failed(details)` | The caller takes a failed result, including a cancellation. | The record is released. Retry only if the operation permits it. |
| `Decode(message)` | Rust cannot construct the requested result type. | Take the raw text or try another type. |

Node.js and Python raise errors with stable codes. Their typed takes decode once to a JSON value, falling back to a string for non-JSON text. They do not validate an application schema. A generator may serialize handles, but not waits or claims.

## 4. High-level design

Keep one durable record per owned operation in the owning orchestration's history. Reconstruct records on replay. Do not create a separate handle service, polling loop or results table.

```mermaid
sequenceDiagram
    participant A as Application
    participant O as Owner runtime
    participant P as Provider
    participant W as Activity worker
    A->>O: Schedule and detach Export
    O-->>A: Handle name
    O->>P: Commit marked schedule and work item
    P->>W: Lease original work item
    A->>O: Timer won, continue as new
    O->>P: Commit rollover with running record
    P->>O: Start new history with carried record
    W->>P: Commit result under valid lease
    P->>O: Deliver reply by handle
    O-->>A: Ready claim
    A->>O: Take result
    O->>P: Commit settlement and release
```

The diagram shows one possible order. A reply can also precede rollover or arrive before the successor starts. The commit rules below cover all three orders.

### 4.1 Two pieces of state cross continue-as-new

The application passes the **name** it wants to use. The runtime carries the **record** that makes the name meaningful. One cannot replace the other.

| State | Example | Who supplies it? |
|---|---|---|
| Application input | `{"export":{"id":"..."}}` | The caller chooses its own format. The runtime does not search this JSON. |
| `carried_handles` | Id, operation kind, original activity schedule id where applicable, and current state | The runtime derives the list from committed history and changes in this commit. |
| Activity work item | Original scheduling metadata, input, session, routing tag and handle | The worker queue retains the original row, independent of the old history. |

If an unread result arrived just before rollover, the id alone cannot reproduce it. If the application forgets an id, the runtime must still clean up the operation. Omission is not release.

### 4.2 What commits together

An instance lease protects one orchestration turn. A successful detach changes the pending start in place. It creates the local record immediately and disables the consumed future's cancellation guard.

| Turn outcome | Commit rule |
|---|---|
| Continue waiting | Record the marked schedule and publish one start atomically. Apply same-turn cancellation after insertion. |
| Continue as new | Also publish new owned starts. Transfer all unreleased records, including unread outcomes, in the rollover message. Do not restart carried work. |
| Complete, fail or cancel | Suppress new starts from this turn. Cancel previously started work that still needs cancellation. Discard untaken results. |
| Crash before commit or stale lease | Publish nothing from that attempt. Rebuild from durable state. An uncommitted handle cannot name published work. |

The next execution installs the list before its first poll. Until the rollover message is available, defer replies rather than treating the gap as a missing owner.

For example, a batch contains both a timer and a completed export. Application code sees the timer first and immediately requests rollover. The commit must carry the completed result even though the code never polled the export again.

### 4.3 History and state transitions

Mark the existing `ActivityScheduled` or `SubOrchestrationScheduled` event with an optional `handle`. Add `HandleSettled`, `HandleCancelRequested` and `HandleReleased`. Store the release reason as `read` or `explicit`. Omit `carried_handles` on `ContinueAsNew` and `OrchestrationStarted` when empty.

| Current state | Trigger | Next state | Effect |
|---|---|---|---|
| Running | Cancel | Cancel requested | Send one cancellation. Repeating the request does nothing. |
| Running or cancel requested | First matching reply | Settled | Keep the outcome, including failure details. |
| Settled | Wait, dropped claim or cancel | Settled | Keep the outcome. A wait returns a claim. |
| Settled | Successful take or take of a failure | Released | Return the outcome once. |
| Any live state | Explicit release | Released | Cancel if needed. Forget the result. |
| Released | Later reply | Released | Discard it. Never recreate the record. |

Release takes precedence over settlement. Settlement takes precedence over a cancellation request. A cancellation request cannot overwrite a result already present in the same batch.

Cleanup uses durable records, including those inherited from earlier executions. It must run on successful completion, failure and cancellation, including a size-limit failure or a poisoned turn with readable history. Never send a cancellation for work whose start did not commit.

**Provider support is part of the execution.** Owned activities need a provider change, described in section 5.2. Each execution records that support when it starts:

| Provider at execution start | `OrchestrationStarted` | Activity detach in this execution |
|---|---|---|
| Supports owned activities | No new field. The history keeps its current shape. | Allowed |
| Lacks owned-activity support | `owned_activities_unsupported: true` | Returns `Unsupported`, also after a provider upgrade |

An activity detach reads the recorded value, never the live provider. Replay therefore gives the same answer after an upgrade.

For example, an execution starts on an older PostgreSQL provider. Its detach returns `Unsupported`, so it schedules an ordinary activity. The provider is upgraded midway. On replay, detach still returns `Unsupported` and the recorded ordinary schedule matches.

Suppose an execution recorded support and the provider later loses it. The runtime then refuses each turn that would start owned activity work or apply an owned activity reply. It does not substitute ordinary cancellation.

## 5. Identity, delivery and replay

The runtime must distinguish two operations even if they use the same event number in different executions. It must also reject an old reply after deletion and reuse of the instance id.

### 5.1 Identity and reply routing

The proposed internal id is `{owner}::{kind}::h{seed}_{execution}_{ordinal}`. For example, `report-42::act::h5f3a61c2d4e5b7a8_1_2` is the second successful detach in execution 1. Applications treat the entire string as opaque.

Draw a seed on the first successful detach if no record was carried. Recover it from the marked schedule or the carried records on replay. Both kinds share the detach counter. Refused calls consume no ordinal.

| Operation | Routing identity | Why |
|---|---|---|
| Child (`sub`) | The handle id also names the generated child instance. Encode the seed and position in two existing parent fields. | A compatible child worker can echo those fields across its own rollover. |
| Activity (`act`) | Keep the original instance, execution and schedule event number. Add the handle id to work and replies. | The worker and provider already use the original numbers for context and cancellation. |

For children, propose `parent_execution_id = seed` and `parent_id = 2^52 + execution * 2^20 + ordinal`. The seed is in `[2^62, 2^63)`. Execution and ordinal start at 1 and stay below `2^32` and `2^20`, respectively.

Reserve that child id format. Reject an out-of-range detach rather than wrapping. Keep ordinary event numbers below `2^52`. Never pass the seed through a floating-point conversion. With independent uniform draws, any particular pair of seeds collides with probability `1 / 2^62`.

Route marked replies **before** ordinary execution and schedule checks. Validate the owner, kind and full handle identity. For activities, also match the original work key. Never retry a mismatched marked reply as ordinary work.

Accept one matching outcome. Ignore duplicates. Count unmatched replies. Warn for a missing or recreated owner; use debug logging for a known release in this execution.

### 5.2 Pruning, redelivery and cancellation

Do not retain an old execution because an activity is still running. Put the scheduling orchestration's name and version in the owned work item. Preserve its real execution id, schedule id, input, session id and routing tag.

For example, the second detach might correspond to schedule event 7. Store `7` in the carried activity record. Ordinal `2` cannot reconstruct that cancellation key. Any later worker must build the original context without reading the pruned execution.

An activity can run more than once. Redelivery keeps its handle. A new lease can move session-bound work to another worker. Applications still need idempotency for external effects.

**The winner is the transaction that removes the matching worker row**, not whichever message the owner reads first.

| First committed change | Later action | Result available to the caller |
|---|---|---|
| A valid worker deletes the row and enqueues success or failure. | Cancel finds no row. It must not manufacture a different reply. | The worker's original result, even if the owner has not read it yet. |
| Explicit cancel deletes the matching row and enqueues a marked cancellation failure. | The stale worker cannot acknowledge the deleted row. | `Failed` with cancellation details. |
| Release or owner cleanup deletes the row. | The outcome is no longer wanted. | No reply required. An already queued reply is discarded. |

Extend the provider's turn acknowledgement with an optional marked cancellation reply. Enqueue it only if the exact owned row was deleted. Roll back the delete if enqueue fails. SQLite needs a transaction change; PostgreSQL needs a procedure migration. No new table or column is proposed.

Lease renewal failure alone is not a user cancellation. Never silently acknowledge live owned work without an outcome. Allow redelivery after expiry. Cancellation does not prove the handler stopped or that an external system reversed a side effect.

### 5.3 Deterministic replay

The runtime needs two views of the same history. The **commit view** includes all replies admitted in the batch, even those the application has not seen. The **code view** exposes each result only when replay reaches it.

Suppose the list is `[invoice, manifest]`. A poll sees the manifest first. The invoice reply follows in the same batch. The first poll must still return index 1. Looking ahead would return index 0. If both results were already carried before the first poll, index 0 would be correct.

| Replay rule | Example |
|---|---|
| Match the marked schedule in its original command position. | Schedule A, then B. Detach B, then A. B gets ordinal 1, but A remains the first schedule. |
| Compare the recorded fields and mark. | Adding or removing a marked start, changing the input or changing an activity tag must fail replay. |
| Match state-changing cancel and release commands. | Compare the handle and release reason. A take is a release for `read`. Do not compare cancellation reason text. |
| Poll after a completion and after matching a complete nonempty command group. | Do not resume a branch midway through binding queue subscriptions emitted by one poll. |
| Do not record waits or claims. | Reordering waits alone has no direct check. A later command difference can still expose it. Version application code when changing wait order. |

The guarantee is repeatability for unchanged code. It is not detection of every source change. Keep application iteration order stable and use orchestration time for deadlines.

## 6. Operational limits and rollout

Bound what survives each rollover. Never truncate an unread outcome to make the list fit.

| Measure | Default warning | Hard limit |
|---|---:|---:|
| Live records | More than 128 | 256 |
| Encoded list, including outcomes and metadata | More than 512 KiB | 1 MiB |

Exceeding either hard limit fails the owner before publishing the rollover and invokes terminal cleanup. Four results of 256 KiB already fill the byte budget before metadata. Return references for large payloads. A single large batch can cross the limit without an earlier warning.

Record carried count, bytes, untaken outcomes and oldest age in executions. Count releases, owner-end cancellations, unmatched replies and limit failures. Log the instance and five oldest handle ids on warnings, not result contents. Do not use ids as metric labels.

**Deletion is not orderly shutdown.** A queued child start can survive a force delete. It may run, but its result must not settle a new owner's record. This proposal does not change delete semantics or fix identity reuse for ordinary children. Unreadable history also limits cleanup.

If a child cancellation arrives before the child's start becomes visible, retry with increasing delays up to the delivery budget. If the budget expires, the child might still run. A missing owner must not block other instances in the queue.

### Deployment order

1. Make missing-instance messages nonblocking. Retry early child cancellations with bounded backoff. Warn and count exhausted attempts.
2. Make size-limit and fallback failure commits send the parent reply and required cleanup.
3. Version the replay poll rule. Preserve the old rule for existing executions.
4. Deploy the handle-aware runtime and provider changes. Each execution records provider support at its start. Only executions that recorded support allow owned activities.
5. Upgrade all eligible activity and orchestration workers, including native binaries in the Node.js and Python packages.
6. Enable application calls only after those prerequisites hold. Drain owned work, records and marked replies before downgrading.

An old execution returns `Unsupported` until a capable successor starts. A compatible older child worker may echo the encoded fields after the prerequisite fixes. An execution pin alone does not protect activity dispatch.

Ordinary operations retain their APIs and normal wire shapes. This is **not** a zero-risk upgrade. The new poll rule, reserved id range, failure-path fixes and provider changes require regression coverage even without handles.

## 7. Questions for reviewers

This proposal covers the handle design and the handle-specific part of list selection in [issue 79](https://github.com/microsoft/duroxide/issues/79). It does not require a general select over arbitrary futures, queue spill, timer cancellation or a new clock API.

| Choice | Proposed default | Trade-off to review |
|---|---|---|
| How to create a handle | Convert one pending schedule. | A late conversion would require a different identity and history protocol. |
| When to consume | Take from a claim. | One extra call protects results inside discarded joins. |
| Whether to record waits | Record mutations only. | Smaller histories, but some changes to waiting order remain invisible. |
| How to isolate reused instance ids | Use a fresh seed in the handle. | Longer ids and a finite collision risk instead of changing deletion. |
| When to poll during replay | Match complete command groups for new executions. | Two replay policies during upgrades. |
| How to identify child replies | Encode two echoed fields. | Avoid requiring a new sender field at the cost of reserved numeric ranges. |
| How to store outcomes | Use a dedicated `HandleSettled` event. | One new event kind avoids interpreting old event numbers in a new history. |
| How to pin provider support | Record it at execution start, and only when support is absent. | Capable providers keep their history shape. An execution that starts on an older provider never gains owned activities. |

### 7.1 Rejected alternative: a result channel

An application can build a channel today. The supervisor starts each job as a separate orchestration with `schedule_orchestration`. Each job ends with an activity that calls `Client::enqueue_event` on the supervisor's queue. The supervisor reads results with `dequeue_event`, and named queues survive continue-as-new.

| Concern | Result channel | Durable handles |
|---|---|---|
| Runtime change | None. It works on Duroxide 0.3.0. | New events, a provider change and a replay rule. |
| Code per job | A wrapper orchestration and a posting activity. | One `detach_handle` call. |
| Correlation | The application tags messages and matches them to jobs. | The runtime routes each reply to its record. |
| Failure and cancellation | The application encodes them in its messages. | `take` returns the result or `Failed` with details. |
| A job that ends before it posts | The supervisor waits until its own status check notices. | The job's failure or cancellation settles the record. |
| The supervisor ends | Jobs keep running. Their messages can reach a missing or recreated supervisor. | The owner's end cancels outstanding work. Old replies cannot settle new records. |
| Cancel one job | The application finds and cancels the job's instance. | `cancel_handle` |

The channel remains the workaround for current releases. The controller in issue 79 uses a version of it. The proposal moves correlation, failure reporting, cancellation and cleanup into the runtime.

## 8. Test plan

The first acceptance test is the eight-minute export from section 1, using a controlled clock. Require one logical schedule, one accepted outcome and no dependence on the original history.

### Design evidence so far

TLC checked bounded models of the proposed behaviour, not an implementation. Reachability cases deliberately negate a target condition to obtain a trace. Fault cases deliberately remove a protection. Neither kind counts as a safety pass.

| Directed model checks | Positive cases passed | Target traces reached | Deliberate faults detected |
|---|---:|---:|---:|
| Full ownership and replay models, including nine historical controls | 40 | 33 | 23 |
| Activity delivery and list selection models | 3 | 9 | 15 |

The full protocol cases used at most two workers, two operation slots and three executions. The replay cases covered selected programs of up to four turns. Seven edits changed a recorded command and triggered nondeterminism. Two unrecorded-only edits did not.

Progress assumes fair processing. A wanted reply that has been produced must become readable or no longer wanted. The model does not promise that a child finishes. It does not verify actual SQL, numeric encoding, SDK code or fleet upgrades.

### Implementation acceptance tests

| Area | Exercise | Required result |
|---|---|---|
| Creation | Refuse an explicit-id child, a mapped future and a late detach. Then detach a valid schedule. | No hidden start or skipped ordinal. A late call leaves ordinary drop semantics intact. |
| Ownership | Crash after detach, before commit. Repeat with lease takeover and a lost commit acknowledgement. | No early start. Only the valid commit publishes work. No duplicate logical start. |
| Rollover | Detach and roll over in one turn. Deliver the reply before, during and after handoff. | Exactly one result remains available. A reused event number never claims it. |
| Pruning | Prune the source execution individually and in bulk. Lose the activity lease and redeliver. | Preserve the original context, tag and cancellation key without reading the old history. |
| Selection | Reverse input order, duplicate ids, include an invalid member, drop a partial join and race a queue. | First visible poll wins. Invalid lists consume nothing. A losing wait cancels nothing. |
| Claims | Race two readers, fail Rust typed decoding, retry raw take and deliver a duplicate. | A decode mismatch retains the result. Only one take consumes it. |
| Provider atomicity | Commit completion and cancel in both orders. Inject failure between row deletion and enqueue. | Exactly one retained outcome. Rollback restores the work. A stale lease cannot publish. |
| Terminal paths | Complete, fail, cancel, exceed a limit or poison a turn. Force a fallback commit. | No new terminal-turn starts. Clean up outstanding work and send required replies when history is readable. |
| Identity | Delete and recreate the owner. Deliver an old reply and a stale cancel. | Neither affects new work. The unmatched reply produces a diagnostic. |
| Bounds | Exercise 128, 129, 256 and 257 records. Repeat at each byte boundary and one byte above. | Warn only above the warning threshold. Fail above the hard limit without publishing a partial carry. |
| Replay and upgrades | Replay old histories, change a mark or tag, and mix compatible and incompatible workers. | Preserve old behaviour, reject mismatches and refuse unsupported work before it starts. |
| SDK parity | Run the same supervisor, mixed race, failure and rollover in Rust, Node.js and Python. | Match the selected index, delivered value, error category and release behaviour. |

Run the shared provider cases against SQLite and PostgreSQL. Add frozen-history fixtures for each replay policy. Compare ordinary workloads before and after the change, including encoded history size and database operations per turn.

## 9. Implementation

The core runtime work is five stacked pull requests. Each one passed formatting, lint, the full test suite, stress tests and the TLC models it adds. Each one also passed an independent review.

| Order | Pull request | Scope |
|---:|---|---|
| 1 | [PR 92](https://github.com/microsoft/duroxide/pull/92), merged | Deployment steps 1 and 2: nonblocking missing-instance messages, retried early child cancels, and replies from size-limit and fallback failures. |
| 2 | [PR 93](https://github.com/microsoft/duroxide/pull/93) | Step 3: the versioned replay poll rule. The crate version becomes 0.4.0. |
| 3 | [PR 94](https://github.com/microsoft/duroxide/pull/94) | Child handles inside one execution. |
| 4 | [PR 95](https://github.com/microsoft/duroxide/pull/95) | Carry across continue-as-new, the owner's end, mixed fleets, metrics and provider validations. |
| 5 | [PR 96](https://github.com/microsoft/duroxide/pull/96) | Owned activities, the provider support record and `wait_on_any`. |

The deployment order tags a fix release after PR 92. PR 93 and later merge after that release. The PostgreSQL provider and the Node.js and Python packages follow a published core release.

## Source references

The links below describe the baseline, not an implementation of this proposal.

| Behaviour | Source |
|---|---|
| Future drop and fixed-arity selection | [Future drop](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/lib.rs#L685-L696) · [Selection](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/lib.rs#L4205-L4225) |
| Rollover and cancellation | [Turn endings](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/runtime/execution.rs#L339-L447) · [Activity cleanup](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/runtime/dispatchers/orchestration.rs#L939-L987) |
| Reply filtering and poll order | [Execution check](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/runtime/replay_engine.rs#L443-L461) · [Replay loop](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/runtime/replay_engine.rs#L636-L722) |
| Worker context and cancellation | [Metadata](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/runtime/dispatchers/worker.rs#L543-L614) · [Cancellation](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/runtime/dispatchers/worker.rs#L657-L702) |
| SQLite transactions | [Cancellation](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/providers/sqlite.rs#L1543-L1572) · [Worker acknowledgement](https://github.com/microsoft/duroxide/blob/6be9da8270d62270640ff76d0fb803dc006e1812/src/providers/sqlite.rs#L1985-L2066) |
