// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Replay engine uses Mutex locks - poison indicates a panic and should propagate
#![allow(clippy::expect_used)]
#![allow(clippy::unwrap_used)]
#![allow(clippy::clone_on_ref_ptr)]

use crate::{
    Action, EmittedCommand, Event, EventKind, HandleOutcome, providers::WorkItem, runtime::OrchestrationHandler,
};
use crate::{CompletionResult, OrchestrationContext};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tracing::{debug, warn};

use super::handles::{
    HANDLE_WIRE_BASE, HandleKind, HandleKindSpec, HandleTable, SettleDisposition, SubOrchestrationKind,
};
use super::task_safety::{UserOperation, dispose_user_payload};

/// This version must not be released without the queue, positional and CAN cutover.
pub(crate) const RACE_CANCELLATION_FIX_SINCE: semver::Version = semver::Version::new(0, 1, 31);

/// This version must not be released without the replay poll-group cutover (rule H30).
pub(crate) const REPLAY_POLL_GROUP_SINCE: semver::Version = semver::Version::new(0, 4, 0);

/// This version must not be released without durable handle support (rule H31).
pub(crate) const DURABLE_HANDLES_SINCE: semver::Version = semver::Version::new(0, 4, 0);

/// Execution-pinned replay poll policy selected from `OrchestrationStarted.duroxide_version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayPollPolicy {
    /// Pre-0.4.0: poll right after each `QueueSubscribed` event, even inside a command group.
    Legacy,
    /// 0.4.0+ (rule H30): poll after each fully matched command group, never inside a group.
    GroupBoundary,
}

/// One explicit handle cancellation emitted by user code in the current turn.
#[derive(Debug, Clone)]
pub(crate) struct PendingHandleCancel {
    pub(crate) handle: String,
    pub(crate) reason: String,
    /// `true` for `cancel_handle` (keep record; activity cancel queues a marked reply if it
    /// deletes the row); `false` for `release_handle` (delete silently without queuing a reply).
    pub(crate) retain_reply: bool,
}

/// Result of executing an orchestration turn
#[derive(Debug)]
pub enum TurnResult {
    /// Turn completed successfully, orchestration continues
    Continue,
    /// Orchestration completed with output
    Completed(String),
    /// Orchestration failed with error details
    Failed(crate::ErrorDetails),
    /// Orchestration requested continue-as-new
    ContinueAsNew {
        input: String,
        version: Option<String>,
        /// New policy carries exact unread positions; None preserves legacy history counting.
        unconsumed_queue_arrivals: Option<Vec<(String, String)>>,
    },
    /// Orchestration was cancelled
    Cancelled(String),
}

/// Replays history and executes one deterministic orchestration evaluation
pub struct ReplayEngine {
    /// Instance identifier
    pub(crate) instance: String,

    /// Current execution ID
    pub(crate) execution_id: u64,
    /// History events generated during this run
    pub(crate) history_delta: Vec<Event>,
    /// Actions to dispatch after persistence
    pub(crate) pending_actions: Vec<crate::Action>,

    /// ActivityScheduled event_ids for activity losers of select/select2.
    /// These should be cancelled via provider lock stealing.
    pub(crate) cancelled_activity_ids: Vec<u64>,

    /// Sub-orchestration instance IDs for sub-orch losers of select/select2.
    /// These should be cancelled via CancelInstance work items.
    pub(crate) cancelled_sub_orchestration_ids: Vec<String>,

    /// Current history at start of run
    pub(crate) baseline_history: Vec<Event>,
    /// Next event_id for new events added this run
    pub(crate) next_event_id: u64,
    /// Unified error collector for system-level errors that abort the turn
    pub(crate) abort_error: Option<crate::ErrorDetails>,

    /// Number of events in baseline_history that were actually persisted (from DB).
    /// Events beyond this index in baseline_history are NEW this turn (not replay).
    /// Used to correctly track is_replaying state.
    persisted_history_len: usize,

    /// KV snapshot loaded from the provider at fetch time.
    /// Seeded into `ctx.inner.kv_state` and `ctx.inner.kv_metadata` before the orchestration turn executes.
    kv_snapshot: std::collections::HashMap<String, crate::providers::KvEntry>,

    /// Scheduling event_id -> (handle_id, (parent_execution_id, parent_id)) for owned sub-orchestrations
    /// detached in this turn.
    owned_start_handles: HashMap<u64, (String, (u64, u64))>,

    /// Scheduling event_id -> handle_id for owned activities detached in this turn.
    owned_activity_handles: HashMap<u64, String>,

    /// Explicit handle cancellations emitted in this turn (`cancel_handle` / `release_handle`).
    handle_cancels: Vec<PendingHandleCancel>,

    /// Number of unmatched child handle replies dropped during `prep_completions` (rule H26).
    unmatched_handle_replies: u64,

    /// Number of unmatched activity handle replies dropped during `prep_completions` (rule H26).
    unmatched_activity_replies: u64,

    /// Total number of commands converted during this turn (including handle commands),
    /// used by `run_quiescence_loop` to detect whether the last poll emitted new work.
    converted_commands_count: usize,
}

impl ReplayEngine {
    /// Create a new replay engine for an instance/execution
    pub fn new(instance: String, execution_id: u64, baseline_history: Vec<Event>) -> Self {
        let next_event_id = baseline_history.last().map(|e| e.event_id() + 1).unwrap_or(1);
        let persisted_len = baseline_history.len(); // Default: assume all are persisted

        Self {
            instance,
            execution_id,
            history_delta: Vec::new(),
            pending_actions: Vec::new(),
            cancelled_activity_ids: Vec::new(),
            cancelled_sub_orchestration_ids: Vec::new(),
            baseline_history,
            next_event_id,
            abort_error: None,
            persisted_history_len: persisted_len,
            kv_snapshot: std::collections::HashMap::new(),
            owned_start_handles: HashMap::new(),
            owned_activity_handles: HashMap::new(),
            handle_cancels: Vec::new(),
            unmatched_handle_replies: 0,
            unmatched_activity_replies: 0,
            converted_commands_count: 0,
        }
    }

    /// Set the number of events in baseline_history that were actually persisted.
    ///
    /// This is used to correctly track the `is_replaying` state.
    /// Events at indices `0..persisted_len` in the working history are replays;
    /// events at indices `persisted_len..` are new this turn.
    ///
    /// This should be set to `history_mgr.original_len()` - the count of events
    /// that came from the database, NOT including newly created events like
    /// OrchestrationStarted on the first turn.
    pub fn with_persisted_history_len(mut self, len: usize) -> Self {
        self.persisted_history_len = len;
        self
    }

    /// Set the KV snapshot to seed into the orchestration context.
    pub fn with_kv_snapshot(mut self, snapshot: std::collections::HashMap<String, crate::providers::KvEntry>) -> Self {
        self.kv_snapshot = snapshot;
        self
    }

    /// Stage 1: Convert completion messages directly to events
    ///
    /// The conversion from WorkItem to Event generates history_delta
    /// which is then processed by the execution path.
    // TLA+: docs/formal/durable-handles/DurableHandles.tla Route, DispAt, SettleRec
    pub fn prep_completions(&mut self, messages: Vec<WorkItem>) {
        debug!(
            instance = %self.instance,
            message_count = messages.len(),
            "converting messages to events"
        );

        let mut routing_view = HandleTable::fold_history(self.baseline_history.iter().chain(self.history_delta.iter()));

        for msg in messages {
            // Owned replies are tested BEFORE execution-id, duplicate, and ordinary schedule-kind
            // checks (03-runtime-design.md §5, rules H25-H27, H39).
            // TLA+: docs/formal/activity-handles/ActivityDetach.tla Deliver, ReceiveOther
            match &msg {
                WorkItem::ActivityCompleted {
                    instance: msg_instance,
                    execution_id: msg_exec,
                    id: msg_id,
                    handle: Some(handle_id),
                    ..
                }
                | WorkItem::ActivityFailed {
                    instance: msg_instance,
                    execution_id: msg_exec,
                    id: msg_id,
                    handle: Some(handle_id),
                    ..
                } => {
                    let handle_id = handle_id.clone();
                    match routing_view.settle_activity_disposition(
                        &self.instance,
                        &handle_id,
                        msg_instance,
                        *msg_exec,
                        *msg_id,
                    ) {
                        SettleDisposition::Settle => {
                            // Rule H11/H40/H41: owned activity failures (including cancellation and
                            // poison) settle as data and never abort the owner turn.
                            let outcome = match msg {
                                WorkItem::ActivityCompleted { result, .. } => HandleOutcome::Completed { result },
                                WorkItem::ActivityFailed { details, .. } => HandleOutcome::Failed { details },
                                _ => unreachable!(),
                            };
                            let event_id = self.next_event_id;
                            self.next_event_id += 1;
                            self.history_delta.push(Event::with_event_id(
                                event_id,
                                &self.instance,
                                self.execution_id,
                                None,
                                EventKind::HandleSettled {
                                    handle: handle_id.clone(),
                                    outcome: outcome.clone(),
                                },
                            ));
                            routing_view.mark_settled(&handle_id, outcome);
                        }
                        SettleDisposition::Duplicate => {
                            debug!(
                                instance = %self.instance,
                                handle = %handle_id,
                                "dropping duplicate owned activity handle reply"
                            );
                        }
                        SettleDisposition::UnmatchedReleased => {
                            debug!(
                                instance = %self.instance,
                                handle = %handle_id,
                                "dropping unmatched activity reply for handle released in this execution"
                            );
                            self.unmatched_activity_replies += 1;
                        }
                        SettleDisposition::UnmatchedMissing => {
                            warn!(
                                instance = %self.instance,
                                handle = %handle_id,
                                "dropping unmatched owned activity handle reply"
                            );
                            self.unmatched_activity_replies += 1;
                        }
                    }
                    continue;
                }
                WorkItem::SubOrchCompleted {
                    parent_execution_id,
                    parent_id,
                    ..
                }
                | WorkItem::SubOrchFailed {
                    parent_execution_id,
                    parent_id,
                    ..
                } if *parent_id >= HANDLE_WIRE_BASE => {
                    let parent_execution_id = *parent_execution_id;
                    let parent_id = *parent_id;
                    match SubOrchestrationKind.decode_reply_wire(&self.instance, parent_execution_id, parent_id) {
                        None => {
                            warn!(
                                instance = %self.instance,
                                parent_execution_id,
                                parent_id,
                                "dropping handle reply with out-of-range wire numbers"
                            );
                            self.unmatched_handle_replies += 1;
                        }
                        Some(handle_id) => {
                            match routing_view.settle_disposition(&handle_id, HandleKind::SubOrchestration) {
                                SettleDisposition::Settle => {
                                    // Rule H11: owned child failures (including system errors) are data,
                                    // never aborting the owner turn.
                                    let outcome = match msg {
                                        WorkItem::SubOrchCompleted { result, .. } => {
                                            HandleOutcome::Completed { result }
                                        }
                                        WorkItem::SubOrchFailed { details, .. } => HandleOutcome::Failed { details },
                                        _ => unreachable!(),
                                    };
                                    let event_id = self.next_event_id;
                                    self.next_event_id += 1;
                                    self.history_delta.push(Event::with_event_id(
                                        event_id,
                                        &self.instance,
                                        self.execution_id,
                                        None,
                                        EventKind::HandleSettled {
                                            handle: handle_id.clone(),
                                            outcome: outcome.clone(),
                                        },
                                    ));
                                    routing_view.mark_settled(&handle_id, outcome);
                                }
                                SettleDisposition::Duplicate => {
                                    debug!(
                                        instance = %self.instance,
                                        handle = %handle_id,
                                        "dropping duplicate handle reply"
                                    );
                                }
                                SettleDisposition::UnmatchedReleased => {
                                    debug!(
                                        instance = %self.instance,
                                        handle = %handle_id,
                                        "dropping unmatched reply for handle released in this execution"
                                    );
                                    self.unmatched_handle_replies += 1;
                                }
                                SettleDisposition::UnmatchedMissing => {
                                    warn!(
                                        instance = %self.instance,
                                        handle = %handle_id,
                                        "dropping unmatched handle reply"
                                    );
                                    self.unmatched_handle_replies += 1;
                                }
                            }
                        }
                    }
                    continue;
                }
                _ => {}
            }

            // Check filtering conditions
            if !self.is_completion_for_current_execution(&msg) {
                if self.has_continue_as_new_in_history() {
                    warn!(instance = %self.instance, "ignoring completion from previous execution");
                } else {
                    warn!(instance = %self.instance, "completion from different execution");
                }
                continue;
            }

            if self.is_completion_already_in_history(&msg) {
                warn!(instance = %self.instance, "ignoring duplicate completion");
                continue;
            }

            // Drop duplicates already staged in this run's history_delta
            let already_in_delta = match &msg {
                WorkItem::ActivityCompleted { id, .. } | WorkItem::ActivityFailed { id, .. } => {
                    self.history_delta.iter().any(|e| {
                        e.source_event_id == Some(*id)
                            && matches!(
                                &e.kind,
                                EventKind::ActivityCompleted { .. } | EventKind::ActivityFailed { .. }
                            )
                    })
                }
                WorkItem::TimerFired { id, .. } => self
                    .history_delta
                    .iter()
                    .any(|e| e.source_event_id == Some(*id) && matches!(&e.kind, EventKind::TimerFired { .. })),
                WorkItem::SubOrchCompleted { parent_id, .. } | WorkItem::SubOrchFailed { parent_id, .. } => {
                    self.history_delta.iter().any(|e| {
                        e.source_event_id == Some(*parent_id)
                            && matches!(
                                &e.kind,
                                EventKind::SubOrchestrationCompleted { .. } | EventKind::SubOrchestrationFailed { .. }
                            )
                    })
                }
                // External events (positional, persistent, v2) are never deduplicated.
                // Multiple events with the same name+data are separate arrivals by design.
                WorkItem::ExternalRaised { .. } => false,
                WorkItem::QueueMessage { .. } => false,
                #[cfg(feature = "replay-version-test")]
                WorkItem::ExternalRaised2 { .. } => false,
                WorkItem::CancelInstance { .. } => false,
                _ => false, // Non-completion work items
            };
            if already_in_delta {
                warn!(instance = %self.instance, "dropping duplicate completion in current run");
                continue;
            }

            // Nondeterminism detection: ensure completion has a matching schedule and kind
            let schedule_kind = |id: &u64| -> Option<&'static str> {
                for e in self.baseline_history.iter().chain(self.history_delta.iter()) {
                    if e.event_id != *id {
                        continue;
                    }
                    match &e.kind {
                        EventKind::ActivityScheduled { .. } => return Some("activity"),
                        EventKind::TimerCreated { .. } => return Some("timer"),
                        EventKind::SubOrchestrationScheduled { .. } => return Some("suborchestration"),
                        _ => {}
                    }
                }
                None
            };
            let mut nd_err: Option<crate::ErrorDetails> = None;
            match &msg {
                WorkItem::ActivityCompleted { id, .. } | WorkItem::ActivityFailed { id, .. } => {
                    // An ordinary (unmarked) reply targeting an owned activity schedule is dropped
                    // rather than failing the owner or completing the handle (03-runtime-design.md §5).
                    let targets_owned_handle = self.baseline_history.iter().chain(self.history_delta.iter()).any(|e| {
                        e.event_id == *id && matches!(&e.kind, EventKind::ActivityScheduled { handle: Some(_), .. })
                    });
                    if targets_owned_handle {
                        warn!(
                            instance = %self.instance,
                            activity_id = *id,
                            "dropping ordinary activity reply targeting owned handle schedule"
                        );
                        continue;
                    }
                    match schedule_kind(id) {
                        Some("activity") => {}
                        Some(other) => {
                            nd_err = Some(crate::ErrorDetails::Configuration {
                                kind: crate::ConfigErrorKind::Nondeterminism,
                                resource: String::new(),
                                message: Some(format!(
                                    "completion kind mismatch for id={id}, expected '{other}', got 'activity'"
                                )),
                            })
                        }
                        None => {
                            nd_err = Some(crate::ErrorDetails::Configuration {
                                kind: crate::ConfigErrorKind::Nondeterminism,
                                resource: String::new(),
                                message: Some(format!("no matching schedule for completion id={id}")),
                            })
                        }
                    }
                }
                WorkItem::TimerFired { id, .. } => match schedule_kind(id) {
                    Some("timer") => {}
                    Some(other) => {
                        nd_err = Some(crate::ErrorDetails::Configuration {
                            kind: crate::ConfigErrorKind::Nondeterminism,
                            resource: String::new(),
                            message: Some(format!(
                                "completion kind mismatch for id={id}, expected '{other}', got 'timer'"
                            )),
                        })
                    }
                    None => {
                        nd_err = Some(crate::ErrorDetails::Configuration {
                            kind: crate::ConfigErrorKind::Nondeterminism,
                            resource: String::new(),
                            message: Some(format!("no matching schedule for timer id={id}")),
                        })
                    }
                },
                WorkItem::SubOrchCompleted { parent_id, .. } | WorkItem::SubOrchFailed { parent_id, .. } => {
                    // An ordinary reply (parent_id < 2^52) pointing at an owned handle's start
                    // is dropped rather than failing the owner or completing the handle (03-runtime-design.md §5).
                    let targets_owned_handle = self.baseline_history.iter().chain(self.history_delta.iter()).any(|e| {
                        e.event_id == *parent_id
                            && matches!(&e.kind, EventKind::SubOrchestrationScheduled { handle: Some(_), .. })
                    });
                    if targets_owned_handle {
                        warn!(
                            instance = %self.instance,
                            parent_id = *parent_id,
                            "dropping ordinary sub-orchestration reply targeting owned handle schedule"
                        );
                        continue;
                    }
                    match schedule_kind(parent_id) {
                        Some("suborchestration") => {}
                        Some(other) => {
                            nd_err = Some(crate::ErrorDetails::Configuration {
                                kind: crate::ConfigErrorKind::Nondeterminism,
                                resource: String::new(),
                                message: Some(format!(
                                    "completion kind mismatch for id={parent_id}, expected '{other}', got 'suborchestration'"
                                )),
                            })
                        }
                        None => {
                            nd_err = Some(crate::ErrorDetails::Configuration {
                                kind: crate::ConfigErrorKind::Nondeterminism,
                                resource: String::new(),
                                message: Some(format!("no matching schedule for sub-orchestration id={parent_id}")),
                            })
                        }
                    }
                }
                WorkItem::ExternalRaised { .. } | WorkItem::QueueMessage { .. } | WorkItem::CancelInstance { .. } => {}
                #[cfg(feature = "replay-version-test")]
                WorkItem::ExternalRaised2 { .. } => {}
                _ => {} // Non-completion work items
            }
            if let Some(err) = nd_err {
                warn!(instance = %self.instance, error = %err.display_message(), "detected nondeterminism in completion batch");
                self.abort_error = Some(err);
                continue;
            }

            // Convert message to event
            let event_opt = match msg {
                WorkItem::ActivityCompleted { id, result, .. } => Some(Event::new(
                    &self.instance,
                    self.execution_id,
                    Some(id),
                    EventKind::ActivityCompleted { result },
                )),
                WorkItem::ActivityFailed { id, details, .. } => {
                    // Always create event in history for audit trail
                    let event = Event::new(
                        &self.instance,
                        self.execution_id,
                        Some(id),
                        EventKind::ActivityFailed {
                            details: details.clone(),
                        },
                    );

                    // Check if system error (abort turn)
                    match &details {
                        crate::ErrorDetails::Configuration { .. }
                        | crate::ErrorDetails::Infrastructure { .. }
                        | crate::ErrorDetails::Poison { .. } => {
                            warn!(
                                instance = %self.instance,
                                activity_id = id,
                                error = %details.display_message(),
                                "System error aborts turn"
                            );
                            if self.abort_error.is_none() {
                                self.abort_error = Some(details.clone());
                            }
                        }
                        crate::ErrorDetails::Application { .. } => {
                            // Normal flow
                        }
                    }

                    Some(event)
                }
                WorkItem::TimerFired { id, fire_at_ms, .. } => Some(Event::new(
                    &self.instance,
                    self.execution_id,
                    Some(id),
                    EventKind::TimerFired { fire_at_ms },
                )),
                WorkItem::ExternalRaised { name, data, .. } => {
                    // Materialize unconditionally. The replay engine's matching algorithm
                    // handles cancelled subscriptions by consuming (and discarding) arrivals,
                    // so stale events don't corrupt delivery to later subscriptions.
                    Some(Event::new(
                        &self.instance,
                        self.execution_id,
                        None, // ExternalEvent doesn't have source_event_id
                        EventKind::ExternalEvent { name, data },
                    ))
                }
                WorkItem::QueueMessage { name, data, .. } => {
                    // Materialize unconditionally. The cap on persistent events per execution
                    // is enforced at CAN carry-forward time, not at materialization time.
                    Some(Event::new(
                        &self.instance,
                        self.execution_id,
                        None,
                        EventKind::QueueEventDelivered { name, data },
                    ))
                }
                #[cfg(feature = "replay-version-test")]
                WorkItem::ExternalRaised2 { name, topic, data, .. } => {
                    // Only materialize ExternalEvent2 if a subscription exists with matching name AND topic
                    let subscribed = self.baseline_history.iter().any(
                        |e| matches!(&e.kind, EventKind::ExternalSubscribed2 { name: n, topic: t } if n == &name && t == &topic),
                    );
                    if subscribed {
                        Some(Event::new(
                            &self.instance,
                            self.execution_id,
                            None,
                            EventKind::ExternalEvent2 { name, topic, data },
                        ))
                    } else {
                        warn!(instance = %self.instance, event_name=%name, topic=%topic, "dropping ExternalRaised2 with no matching subscription in history");
                        None
                    }
                }
                WorkItem::SubOrchCompleted { parent_id, result, .. } => Some(Event::new(
                    &self.instance,
                    self.execution_id,
                    Some(parent_id),
                    EventKind::SubOrchestrationCompleted { result },
                )),
                WorkItem::SubOrchFailed { parent_id, details, .. } => {
                    // Always create event in history for audit trail
                    let event = Event::new(
                        &self.instance,
                        self.execution_id,
                        Some(parent_id),
                        EventKind::SubOrchestrationFailed {
                            details: details.clone(),
                        },
                    );

                    // Check if system error (abort parent turn)
                    match &details {
                        crate::ErrorDetails::Configuration { .. }
                        | crate::ErrorDetails::Infrastructure { .. }
                        | crate::ErrorDetails::Poison { .. } => {
                            warn!(instance = %self.instance, parent_id, ?details, "Child system error aborts parent");
                            if self.abort_error.is_none() {
                                self.abort_error = Some(details);
                            }
                        }
                        crate::ErrorDetails::Application { .. } => {
                            // Normal flow
                        }
                    }

                    Some(event)
                }
                WorkItem::CancelInstance { reason, .. } => {
                    let already_terminated = self.baseline_history.iter().any(|e| {
                        matches!(
                            &e.kind,
                            EventKind::OrchestrationCompleted { .. } | EventKind::OrchestrationFailed { .. }
                        )
                    });
                    let already_cancelled = self
                        .baseline_history
                        .iter()
                        .chain(self.history_delta.iter())
                        .any(|e| matches!(&e.kind, EventKind::OrchestrationCancelRequested { .. }));

                    if !already_terminated && !already_cancelled {
                        Some(Event::new(
                            &self.instance,
                            self.execution_id,
                            None,
                            EventKind::OrchestrationCancelRequested { reason },
                        ))
                    } else {
                        None
                    }
                }
                _ => None, // Non-completion work items
            };

            if let Some(mut event) = event_opt {
                // Assign event_id and add to history_delta
                event.set_event_id(self.next_event_id);
                self.next_event_id += 1;
                self.history_delta.push(event);
            }
        }

        debug!(
            instance = %self.instance,
            event_count = self.history_delta.len(),
            "completion events created"
        );
    }

    /// Get the current execution ID from the baseline history
    fn get_current_execution_id(&self) -> u64 {
        self.execution_id
    }

    /// Check if a completion message belongs to the current execution
    fn is_completion_for_current_execution(&self, msg: &WorkItem) -> bool {
        let current_execution_id = self.get_current_execution_id();
        match msg {
            WorkItem::ActivityCompleted { execution_id, .. } => *execution_id == current_execution_id,
            WorkItem::ActivityFailed { execution_id, .. } => *execution_id == current_execution_id,
            WorkItem::TimerFired { execution_id, .. } => *execution_id == current_execution_id,
            WorkItem::SubOrchCompleted {
                parent_execution_id, ..
            } => *parent_execution_id == current_execution_id,
            WorkItem::SubOrchFailed {
                parent_execution_id, ..
            } => *parent_execution_id == current_execution_id,
            WorkItem::ExternalRaised { .. } => true, // External events don't have execution IDs
            WorkItem::QueueMessage { .. } => true,   // Persistent external events don't have execution IDs
            #[cfg(feature = "replay-version-test")]
            WorkItem::ExternalRaised2 { .. } => true, // V2 external events don't have execution IDs either
            WorkItem::CancelInstance { .. } => true, // Cancellation applies to current execution
            _ => false,                              // Non-completion work items (shouldn't reach here)
        }
    }

    /// Check if a completion is already in the baseline history (duplicate)
    fn is_completion_already_in_history(&self, msg: &WorkItem) -> bool {
        match msg {
            WorkItem::ActivityCompleted { id, .. } => self
                .baseline_history
                .iter()
                .any(|e| e.source_event_id == Some(*id) && matches!(&e.kind, EventKind::ActivityCompleted { .. })),
            WorkItem::TimerFired { id, .. } => self
                .baseline_history
                .iter()
                .any(|e| e.source_event_id == Some(*id) && matches!(&e.kind, EventKind::TimerFired { .. })),
            WorkItem::SubOrchCompleted { parent_id, .. } => self.baseline_history.iter().any(|e| {
                e.source_event_id == Some(*parent_id) && matches!(&e.kind, EventKind::SubOrchestrationCompleted { .. })
            }),
            WorkItem::SubOrchFailed { parent_id, .. } => self.baseline_history.iter().any(|e| {
                e.source_event_id == Some(*parent_id) && matches!(&e.kind, EventKind::SubOrchestrationFailed { .. })
            }),
            // External events (positional, persistent, v2) are never deduplicated.
            // Multiple events with the same name+data are separate arrivals by design.
            WorkItem::ExternalRaised { .. } => false,
            WorkItem::QueueMessage { .. } => false,
            #[cfg(feature = "replay-version-test")]
            WorkItem::ExternalRaised2 { .. } => false,
            _ => false,
        }
    }

    /// Check if this orchestration has used continue_as_new
    fn has_continue_as_new_in_history(&self) -> bool {
        self.baseline_history
            .iter()
            .any(|e| matches!(&e.kind, EventKind::OrchestrationContinuedAsNew { .. }))
    }

    /// Stage 2: Execute one turn of the orchestration using the replay engine
    /// This stage runs the orchestration logic and generates history deltas and actions
    ///
    /// This implementation uses the commands-vs-history model:
    /// 1. Processes history events in order, matching emitted actions
    /// 2. Delivers completions to the results map
    /// 3. Returns new actions beyond history as pending_actions
    pub fn execute_orchestration(
        &mut self,
        handler: Arc<dyn OrchestrationHandler>,
        input: String,
        orchestration_name: String,
        orchestration_version: String,
        worker_id: &str,
    ) -> TurnResult {
        self.execute_orchestration_scoped(
            handler,
            input,
            orchestration_name,
            orchestration_version,
            worker_id,
            Default::default(),
        )
    }

    pub(super) fn execute_orchestration_scoped(
        &mut self,
        handler: Arc<dyn OrchestrationHandler>,
        input: String,
        orchestration_name: String,
        orchestration_version: String,
        worker_id: &str,
        cleanup: super::invocation_scope::CleanupAttachment,
    ) -> TurnResult {
        debug!(instance = %self.instance, "executing orchestration turn");

        if let Some(err) = self.abort_error.clone() {
            return TurnResult::Failed(err);
        }

        let mut working_history = self.baseline_history.clone();
        working_history.extend_from_slice(&self.history_delta);

        if working_history.iter().any(|e| {
            matches!(
                e.kind,
                EventKind::OrchestrationCompleted { .. }
                    | EventKind::OrchestrationFailed { .. }
                    | EventKind::OrchestrationContinuedAsNew { .. }
            )
        }) {
            return TurnResult::Continue;
        }

        if working_history.is_empty() {
            return TurnResult::Failed(crate::ErrorDetails::Configuration {
                kind: crate::ConfigErrorKind::Nondeterminism,
                resource: String::new(),
                message: Some("corrupted history: empty".to_string()),
            });
        }

        if !matches!(working_history[0].kind, EventKind::OrchestrationStarted { .. }) {
            return TurnResult::Failed(crate::ErrorDetails::Configuration {
                kind: crate::ConfigErrorKind::Nondeterminism,
                resource: String::new(),
                message: Some("corrupted history: first event must be OrchestrationStarted".to_string()),
            });
        }

        let ctx = OrchestrationContext::new(
            Vec::new(),
            self.execution_id,
            self.instance.clone(),
            orchestration_name.clone(),
            orchestration_version.clone(),
            Some(worker_id.to_string()),
        )
        .with_invocation_cleanup(cleanup.clone());

        // Both policies are pinned for the whole execution from its start event.
        // Changing either mid-execution can alter recorded race winners or poll points.
        let pinned_version = match semver::Version::parse(&working_history[0].duroxide_version) {
            Ok(version) => Some(version),
            Err(error) => {
                warn!(
                    instance = %self.instance,
                    version = %working_history[0].duroxide_version,
                    %error,
                    "Invalid pinned version; retaining legacy race cancellation semantics (and legacy replay poll policy)"
                );
                None
            }
        };
        let race_cancellation_policy = match &pinned_version {
            Some(version) if *version >= RACE_CANCELLATION_FIX_SINCE => crate::RaceCancellationPolicy::V0131,
            _ => crate::RaceCancellationPolicy::Legacy,
        };
        let replay_poll_policy = match &pinned_version {
            Some(version) if *version >= REPLAY_POLL_GROUP_SINCE => ReplayPollPolicy::GroupBoundary,
            _ => ReplayPollPolicy::Legacy,
        };
        let handles_enabled = matches!(&pinned_version, Some(version) if *version >= DURABLE_HANDLES_SINCE);
        // Rule H42 (03-runtime-design.md §10.1): read owned-activity capability strictly from the
        // execution's OrchestrationStarted event, never from the live provider, so a mid-execution
        // provider upgrade never changes replay behavior.
        // TLA+: docs/formal/activity-handles/ActivityDetach.tla DetachIncapableFallback, ReplayAfterUpgrade
        let recorded_owned_activities_supported = handles_enabled
            && !matches!(
                &working_history[0].kind,
                EventKind::OrchestrationStarted {
                    owned_activities_unsupported: Some(true),
                    ..
                }
            );
        ctx.set_race_cancellation_policy(race_cancellation_policy);
        ctx.set_handles_enabled(handles_enabled);
        ctx.set_owned_activities_enabled(recorded_owned_activities_supported);
        // TLA+: docs/formal/durable-handles/HandleReplay.tla HistorySeed, LoadedSeed
        ctx.set_handle_seed(HandleTable::first_seed_in_history(working_history.iter()));

        // Seed KV state from provider snapshot before orchestration code runs.
        if !self.kv_snapshot.is_empty() {
            let mut inner = ctx.inner.lock().expect("Mutex should not be poisoned");
            for (key, entry) in &self.kv_snapshot {
                inner.kv_state.insert(key.clone(), entry.value.clone());
                inner.kv_metadata.insert(key.clone(), entry.last_updated_at_ms);
            }
        }

        let identity = UserOperation {
            instance: self.instance.clone(),
            execution_id: self.execution_id,
            name: orchestration_name,
            activity_id: None,
        };
        let ctx_for_future = ctx.clone();
        let h = handler.clone();
        let inp = input.clone();
        let fut_result = catch_unwind(AssertUnwindSafe(|| {
            let f: Pin<Box<dyn Future<Output = Result<String, String>> + Send>> =
                Box::pin(async move { h.invoke(ctx_for_future, inp).await });
            f
        }));

        let mut fut = match fut_result {
            Ok(f) => f,
            Err(panic_payload) => {
                let msg = extract_panic_message(panic_payload, &identity, &cleanup);
                return TurnResult::Failed(crate::ErrorDetails::Application {
                    kind: crate::AppErrorKind::Panicked,
                    message: msg,
                    retryable: false,
                });
            }
        };

        let decision = catch_unwind(AssertUnwindSafe(|| {
            let mut open_schedules: HashSet<u64> = HashSet::new();
            let mut schedule_kinds: std::collections::HashMap<u64, ActionKind> = std::collections::HashMap::new();
            let mut emitted_actions: VecDeque<(u64, EmittedCommand)> = VecDeque::new();

            let mut must_poll = true;
            let mut output_opt: Option<Result<String, String>> = None;
            let replay_boundary = self.persisted_history_len;

            if replay_boundary == 0 {
                ctx.set_is_replaying(false);
            }

            // Pre-initialize accumulated_custom_status and carried_handles from OrchestrationStarted
            // before any polling. The loop polls before applying at each iteration, so both must exist
            // in the code view before poll 1 (03-runtime-design.md §6 & §7).
            if let Some(EventKind::OrchestrationStarted {
                initial_custom_status,
                carried_handles,
                ..
            }) = working_history.first().map(|e| &e.kind)
            {
                if let Some(status) = initial_custom_status {
                    ctx.inner
                        .lock()
                        .expect("Mutex should not be poisoned")
                        .accumulated_custom_status = Some(status.clone());
                }
                // TLA+: docs/formal/durable-handles/HandleReplay.tla FoldFrom, LoadedSeed
                if let Some(carried) = carried_handles
                    && !carried.is_empty()
                {
                    ctx.seed_carried_handles(carried);
                }
            }

            // TLA+: docs/formal/durable-handles/HandleReplay.tla Iter
            for (event_index, event) in working_history.iter().enumerate() {
                if event_index >= replay_boundary {
                    ctx.set_is_replaying(false);
                }

                if must_poll {
                    match Self::poll_orchestration_future(&mut fut, &ctx, &mut emitted_actions, &identity) {
                        Ok(Some(result)) => {
                            if handles_enabled
                                && event_index < replay_boundary
                                && let Err(err) = Self::reconcile_early_return(
                                    &working_history[event_index..replay_boundary],
                                    &mut emitted_actions,
                                )
                            {
                                return Ok(err);
                            }
                            output_opt = Some(result);
                            break;
                        }
                        Ok(None) => {}
                        Err(err) => return Ok(err),
                    }
                    must_poll = false;
                }

                if let Err(err) = self.apply_history_event(
                    &ctx,
                    event,
                    &mut emitted_actions,
                    &mut open_schedules,
                    &mut schedule_kinds,
                    &mut must_poll,
                    replay_poll_policy,
                ) {
                    return Ok(err);
                }
            }

            ctx.set_is_replaying(false);

            // TLA+: docs/formal/durable-handles/HandleReplay.tla EndTurn
            if must_poll && output_opt.is_none() {
                match Self::poll_orchestration_future(&mut fut, &ctx, &mut emitted_actions, &identity) {
                    Ok(Some(result)) => output_opt = Some(result),
                    Ok(None) => {}
                    Err(err) => return Ok(err),
                }
            }

            {
                // Legacy turns apply dropped queue cancellation here. In immediate
                // mode these IDs were already marked at drop/bind; repeating is idempotent.
                let cancelled_queue_waits = ctx.get_cancelled_queue_ids();
                for schedule_id in cancelled_queue_waits {
                    ctx.mark_queue_subscription_cancelled(schedule_id);
                }
            }

            // TLA+: docs/formal/durable-handles/HandleReplay.tla Quies, EndTurn
            self.convert_emitted_actions(&ctx, emitted_actions);

            if let Err(err) = self.run_quiescence_loop(&ctx, &mut fut, &mut output_opt, &identity) {
                return Ok(err);
            }

            #[cfg(feature = "test-hooks")]
            cleanup.before_turn_decision();
            let finalized = cleanup.finalize();
            if cleanup.finalization_failed() {
                return Err(());
            }
            if finalized {
                self.convert_emitted_actions(&ctx, ctx.drain_emitted_commands());
            }
            Ok(self.finalize_turn(&ctx, output_opt))
        }));
        // Destruction may emit cancellation bookkeeping; it follows the durable
        // decision, while foreign scheduling is fenced before that snapshot.
        cleanup.finalize();
        let finalization_failed = cleanup.finalization_failed();
        cleanup.destroy_driver(fut, &identity, matches!(&decision, Ok(Ok(_))) && !finalization_failed);
        match decision {
            Ok(Ok(result)) if !finalization_failed => result,
            // This is an engine failure, not a failed application turn: the caller
            // must not acknowledge any newly generated history, actions or starts.
            Ok(_) => std::panic::resume_unwind(Box::new(())),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    fn poll_orchestration_future(
        fut: &mut Pin<Box<dyn Future<Output = Result<String, String>> + Send + '_>>,
        ctx: &OrchestrationContext,
        emitted_actions: &mut VecDeque<(u64, EmittedCommand)>,
        identity: &UserOperation,
    ) -> Result<Option<Result<String, String>>, TurnResult> {
        let poll_result = catch_unwind(AssertUnwindSafe(|| poll_once(fut.as_mut())));
        match poll_result {
            Ok(Poll::Ready(result)) => {
                emitted_actions.extend(ctx.drain_emitted_commands());
                Ok(Some(result))
            }
            Ok(Poll::Pending) => {
                emitted_actions.extend(ctx.drain_emitted_commands());
                Ok(None)
            }
            Err(panic_payload) => {
                let msg = extract_panic_message(panic_payload, identity, &ctx.invocation_cleanup);
                Err(TurnResult::Failed(crate::ErrorDetails::Application {
                    kind: crate::AppErrorKind::Panicked,
                    message: msg,
                    retryable: false,
                }))
            }
        }
    }

    /// Reconcile remaining persisted handle commands when user code returns `Poll::Ready`
    /// before the replay loop reaches `replay_boundary` (rule H29 / 03-runtime-design.md §9.1).
    ///
    /// Called only for `handles_enabled` (`>= 0.4.0`) executions and only when `remaining_persisted`
    /// contains at least one recorded handle command (`SubOrchestrationScheduled { handle: Some(_) }`,
    /// `ActivityScheduled { handle: Some(_) }`, `HandleCancelRequested`, or `HandleReleased`).
    /// Ordinary executions and pre-`0.4.0` executions skip this check completely so their
    /// early-return behavior is unchanged (rule H34 / G10).
    // TLA+: docs/formal/durable-handles/HandleReplay.tla EarlyReconcile, Iter
    fn reconcile_early_return(
        remaining_persisted: &[Event],
        emitted_actions: &mut VecDeque<(u64, EmittedCommand)>,
    ) -> Result<(), TurnResult> {
        let has_handle_command = remaining_persisted.iter().any(|ev| {
            matches!(
                &ev.kind,
                EventKind::SubOrchestrationScheduled { handle: Some(_), .. }
                    | EventKind::ActivityScheduled { handle: Some(_), .. }
                    | EventKind::HandleCancelRequested { .. }
                    | EventKind::HandleReleased { .. }
            )
        });
        if !has_handle_command {
            return Ok(());
        }

        for ev in remaining_persisted {
            match &ev.kind {
                EventKind::SubOrchestrationScheduled { handle: Some(_), .. }
                | EventKind::ActivityScheduled { handle: Some(_), .. }
                | EventKind::HandleCancelRequested { .. }
                | EventKind::HandleReleased { .. } => {
                    let Some((_, cmd)) = emitted_actions.pop_front() else {
                        return Err(TurnResult::Failed(nondeterminism_error(&format!(
                            "orchestration returned early with unmatched handle command in history: {:?}",
                            ev.kind
                        ))));
                    };
                    if !command_matches_event_kind(&cmd, &ev.kind) {
                        return Err(TurnResult::Failed(nondeterminism_error(&format!(
                            "handle command mismatch on early return: command={} vs event={}",
                            format_command_for_mismatch(&cmd),
                            format_event_kind_for_mismatch(&ev.kind)
                        ))));
                    }
                }
                EventKind::KeyValueCleared { key } => {
                    if let Some(index) = emitted_actions
                        .iter()
                        .take_while(|(_, cmd)| {
                            matches!(cmd, EmittedCommand::Action(crate::Action::ClearKeyValue { .. }))
                        })
                        .position(|(_, cmd)| {
                            matches!(cmd, EmittedCommand::Action(crate::Action::ClearKeyValue { key: k }) if k == key)
                        })
                    {
                        emitted_actions.remove(index);
                    }
                }
                EventKind::ActivityScheduled { handle: None, .. }
                | EventKind::TimerCreated { .. }
                | EventKind::ExternalSubscribed { .. }
                | EventKind::QueueSubscribed { .. }
                | EventKind::SubOrchestrationScheduled { handle: None, .. }
                | EventKind::OrchestrationChained { .. }
                | EventKind::CustomStatusUpdated { .. }
                | EventKind::KeyValueSet { .. }
                | EventKind::KeyValuesCleared => {
                    if let Some((_, cmd)) = emitted_actions.front()
                        && command_matches_event_kind(cmd, &ev.kind)
                    {
                        emitted_actions.pop_front();
                    }
                }
                #[cfg(feature = "replay-version-test")]
                EventKind::ExternalSubscribed2 { .. } => {
                    if let Some((_, cmd)) = emitted_actions.front()
                        && command_matches_event_kind(cmd, &ev.kind)
                    {
                        emitted_actions.pop_front();
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    // TLA+: docs/formal/durable-handles/HandleReplay.tla MatchNext, ComplNext
    #[allow(clippy::too_many_arguments)]
    fn apply_history_event(
        &mut self,
        ctx: &OrchestrationContext,
        event: &Event,
        emitted_actions: &mut VecDeque<(u64, EmittedCommand)>,
        open_schedules: &mut HashSet<u64>,
        schedule_kinds: &mut std::collections::HashMap<u64, ActionKind>,
        must_poll: &mut bool,
        replay_poll_policy: ReplayPollPolicy,
    ) -> Result<(), TurnResult> {
        let mut matched_command = false;

        match &event.kind {
            EventKind::OrchestrationStarted {
                initial_custom_status: Some(status),
                ..
            } => {
                ctx.inner
                    .lock()
                    .expect("Mutex should not be poisoned")
                    .accumulated_custom_status = Some(status.clone());
            }
            EventKind::OrchestrationStarted { .. } => {}
            EventKind::CustomStatusUpdated { .. } => {
                // Consume the corresponding UpdateCustomStatus action from emitted_actions.
                // During replay the orchestration re-executes set_custom_status/reset_custom_status
                // which already mutated accumulated_custom_status and emitted an action.
                // We only need to validate action-event consistency.
                if let Some((_, cmd)) = emitted_actions.pop_front() {
                    if !command_matches_event_kind(&cmd, &event.kind) {
                        return Err(TurnResult::Failed(nondeterminism_error(&format!(
                            "custom status mismatch: action={} vs event={}",
                            format_command_for_mismatch(&cmd),
                            format_event_kind_for_mismatch(&event.kind)
                        ))));
                    }
                    matched_command = true;
                }
                // If no action was emitted (e.g., first execution seeded initial_custom_status),
                // that is fine — the event came from OrchestrationStarted carry-forward (`skip` in HandleReplay.tla).
            }

            // KV events: consume the matching action emitted by the orchestration's
            // set_kv_value/clear_kv_value/clear_all_kv_values calls. The orchestration already
            // mutated kv_state directly, so we only need to validate action-event consistency.
            EventKind::KeyValueSet { .. } => {
                if let Some((_, cmd)) = emitted_actions.pop_front() {
                    if !command_matches_event_kind(&cmd, &event.kind) {
                        return Err(TurnResult::Failed(nondeterminism_error(&format!(
                            "kv set mismatch: action={} vs event={}",
                            format_command_for_mismatch(&cmd),
                            format_event_kind_for_mismatch(&event.kind)
                        ))));
                    }
                    matched_command = true;
                }
            }
            EventKind::KeyValueCleared { key } => {
                // Older runtimes recorded a prune's clears in HashMap order. Clears of
                // different keys commute, so match this one anywhere in the leading run.
                if let Some(index) = emitted_actions
                    .iter()
                    .take_while(|(_, cmd)| matches!(cmd, EmittedCommand::Action(crate::Action::ClearKeyValue { .. })))
                    .position(|(_, cmd)| {
                        matches!(cmd, EmittedCommand::Action(crate::Action::ClearKeyValue { key: k }) if k == key)
                    })
                {
                    emitted_actions.remove(index);
                    matched_command = true;
                } else if let Some((_, cmd)) = emitted_actions.pop_front() {
                    if !command_matches_event_kind(&cmd, &event.kind) {
                        return Err(TurnResult::Failed(nondeterminism_error(&format!(
                            "kv clear mismatch: action={} vs event={}",
                            format_command_for_mismatch(&cmd),
                            format_event_kind_for_mismatch(&event.kind)
                        ))));
                    }
                    matched_command = true;
                }
            }
            EventKind::KeyValuesCleared => {
                if let Some((_, cmd)) = emitted_actions.pop_front() {
                    if !command_matches_event_kind(&cmd, &event.kind) {
                        return Err(TurnResult::Failed(nondeterminism_error(&format!(
                            "kv clear_all mismatch: action={} vs event={}",
                            format_command_for_mismatch(&cmd),
                            format_event_kind_for_mismatch(&event.kind)
                        ))));
                    }
                    matched_command = true;
                }
            }

            EventKind::ActivityScheduled {
                name,
                input: inp,
                handle,
                ..
            } => {
                if let Some(handle_id) = handle {
                    // Owned activity: validate exact mark, handle id, name, input, session_id,
                    // and tag without inserting into ordinary `open_schedules` (03-runtime-design.md §9.1).
                    let (token, cmd) = match emitted_actions.pop_front() {
                        Some(a) => a,
                        None => {
                            return Err(TurnResult::Failed(nondeterminism_error(
                                "history schedule but no emitted action",
                            )));
                        }
                    };
                    if !command_matches_event_kind(&cmd, &event.kind) {
                        return Err(TurnResult::Failed(nondeterminism_error(&format!(
                            "schedule mismatch: action={} vs event={}",
                            format_command_for_mismatch(&cmd),
                            format_event_kind_for_mismatch(&event.kind)
                        ))));
                    }
                    ctx.bind_token(token, event.event_id());
                    ctx.set_handle_schedule_id(handle_id, event.event_id());
                    matched_command = true;
                } else {
                    self.match_and_bind_schedule(
                        ctx,
                        emitted_actions,
                        open_schedules,
                        schedule_kinds,
                        event,
                        ActionKind::Activity {
                            name: name.clone(),
                            input: inp.clone(),
                        },
                    )?;
                    matched_command = true;
                }
            }
            EventKind::TimerCreated { fire_at_ms } => {
                self.match_and_bind_schedule(
                    ctx,
                    emitted_actions,
                    open_schedules,
                    schedule_kinds,
                    event,
                    ActionKind::Timer {
                        fire_at_ms: *fire_at_ms,
                    },
                )?;
                matched_command = true;
            }
            EventKind::ExternalSubscribed { name } => {
                self.match_and_bind_schedule(
                    ctx,
                    emitted_actions,
                    open_schedules,
                    schedule_kinds,
                    event,
                    ActionKind::External { name: name.clone() },
                )?;
                ctx.inner
                    .lock()
                    .expect("Mutex should not be poisoned")
                    .bind_external_subscription(event.event_id(), name);
                matched_command = true;
            }
            EventKind::QueueSubscribed { name } => {
                self.match_and_bind_schedule(
                    ctx,
                    emitted_actions,
                    open_schedules,
                    schedule_kinds,
                    event,
                    ActionKind::Persistent { name: name.clone() },
                )?;
                ctx.bind_queue_subscription(event.event_id(), name);
                matched_command = true;
                // TLA+: docs/formal/durable-handles/HandleReplay.tla MatchNext
                if replay_poll_policy == ReplayPollPolicy::Legacy {
                    *must_poll = true;
                }
            }
            #[cfg(feature = "replay-version-test")]
            EventKind::ExternalSubscribed2 { name, topic } => {
                self.match_and_bind_schedule(
                    ctx,
                    emitted_actions,
                    open_schedules,
                    schedule_kinds,
                    event,
                    ActionKind::External2 {
                        name: name.clone(),
                        topic: topic.clone(),
                    },
                )?;
                ctx.inner
                    .lock()
                    .expect("Mutex should not be poisoned")
                    .bind_external_subscription2(event.event_id(), name, topic);
                matched_command = true;
            }
            EventKind::SubOrchestrationScheduled {
                name,
                instance,
                input: inp,
                handle,
            } => {
                if handle.is_some() {
                    // Owned sub-orchestration: validate exact mark, handle id, name, input, and
                    // instance id, without inserting into ordinary `open_schedules`.
                    let (token, cmd) = match emitted_actions.pop_front() {
                        Some(a) => a,
                        None => {
                            return Err(TurnResult::Failed(nondeterminism_error(
                                "history schedule but no emitted action",
                            )));
                        }
                    };
                    if !command_matches_event_kind(&cmd, &event.kind) {
                        return Err(TurnResult::Failed(nondeterminism_error(&format!(
                            "schedule mismatch: action={} vs event={}",
                            format_command_for_mismatch(&cmd),
                            format_event_kind_for_mismatch(&event.kind)
                        ))));
                    }
                    ctx.bind_token(token, event.event_id());
                    matched_command = true;
                } else {
                    let token = self.match_and_bind_schedule(
                        ctx,
                        emitted_actions,
                        open_schedules,
                        schedule_kinds,
                        event,
                        ActionKind::SubOrch {
                            name: name.clone(),
                            instance: instance.clone(),
                            input: inp.clone(),
                        },
                    )?;
                    ctx.bind_sub_orchestration_instance(token, instance.clone());
                    matched_command = true;
                }
            }
            EventKind::OrchestrationChained {
                name,
                instance,
                input: inp,
            } => {
                let (token, cmd) = match emitted_actions.pop_front() {
                    Some(a) => a,
                    None => {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "history OrchestrationChained but no emitted action",
                        )));
                    }
                };
                if !command_matches_event_kind(&cmd, &event.kind) {
                    return Err(TurnResult::Failed(nondeterminism_error(&format!(
                        "schedule mismatch: action={} vs event={}",
                        format_command_for_mismatch(&cmd),
                        format_event_kind_for_mismatch(&event.kind)
                    ))));
                }
                ctx.bind_token(token, event.event_id());
                let _ = (name, instance, inp);
                matched_command = true;
            }
            EventKind::HandleSettled { handle, outcome } => {
                // TLA+: docs/formal/durable-handles/HandleReplay.tla ComplNext
                ctx.apply_handle_settled(handle, outcome.clone());
                *must_poll = true;
            }
            EventKind::HandleCancelRequested { .. } => {
                let (_, cmd) = match emitted_actions.pop_front() {
                    Some(a) => a,
                    None => {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "history HandleCancelRequested but no emitted action",
                        )));
                    }
                };
                if !command_matches_event_kind(&cmd, &event.kind) {
                    return Err(TurnResult::Failed(nondeterminism_error(&format!(
                        "handle cancel mismatch: action={:?} vs event={:?}",
                        cmd, event.kind
                    ))));
                }
                matched_command = true;
            }
            EventKind::HandleReleased { .. } => {
                let (_, cmd) = match emitted_actions.pop_front() {
                    Some(a) => a,
                    None => {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "history HandleReleased but no emitted action",
                        )));
                    }
                };
                if !command_matches_event_kind(&cmd, &event.kind) {
                    return Err(TurnResult::Failed(nondeterminism_error(&format!(
                        "handle release mismatch: action={:?} vs event={:?}",
                        cmd, event.kind
                    ))));
                }
                matched_command = true;
            }
            EventKind::ActivityCompleted { result } => {
                if let Some(source_id) = event.source_event_id {
                    if !open_schedules.contains(&source_id) {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "completion without open schedule",
                        )));
                    }
                    if !matches!(schedule_kinds.get(&source_id), Some(ActionKind::Activity { .. })) {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "completion kind mismatch: expected activity",
                        )));
                    }
                    ctx.deliver_result(source_id, CompletionResult::ActivityOk(result.clone()));
                    open_schedules.remove(&source_id);
                    *must_poll = true;
                }
            }
            EventKind::ActivityFailed { details } => {
                if let Some(source_id) = event.source_event_id {
                    if !open_schedules.contains(&source_id) {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "completion without open schedule",
                        )));
                    }
                    ctx.deliver_result(source_id, CompletionResult::ActivityErr(details.display_message()));
                    open_schedules.remove(&source_id);
                    *must_poll = true;
                }
            }
            EventKind::ActivityCancelRequested { .. } => {}
            EventKind::TimerFired { .. } => {
                if let Some(source_id) = event.source_event_id {
                    if !open_schedules.contains(&source_id) {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "completion without open schedule",
                        )));
                    }
                    ctx.deliver_result(source_id, CompletionResult::TimerFired);
                    open_schedules.remove(&source_id);
                    *must_poll = true;
                }
            }
            EventKind::SubOrchestrationCompleted { result } => {
                if let Some(source_id) = event.source_event_id {
                    if !open_schedules.contains(&source_id) {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "completion without open schedule",
                        )));
                    }
                    ctx.deliver_result(source_id, CompletionResult::SubOrchOk(result.clone()));
                    open_schedules.remove(&source_id);
                    *must_poll = true;
                }
            }
            EventKind::SubOrchestrationFailed { details } => {
                if let Some(source_id) = event.source_event_id {
                    if !open_schedules.contains(&source_id) {
                        return Err(TurnResult::Failed(nondeterminism_error(
                            "completion without open schedule",
                        )));
                    }
                    ctx.deliver_result(source_id, CompletionResult::SubOrchErr(details.display_message()));
                    open_schedules.remove(&source_id);
                    *must_poll = true;
                }
            }
            EventKind::SubOrchestrationCancelRequested { .. } => {}
            EventKind::ExternalSubscribedCancelled { .. } => {
                if let Some(source_id) = event.source_event_id {
                    ctx.mark_external_subscription_cancelled(source_id);
                }
            }
            EventKind::QueueSubscriptionCancelled { .. } => {
                if let Some(source_id) = event.source_event_id {
                    ctx.mark_queue_subscription_cancelled(source_id);
                }
            }
            EventKind::ExternalEvent { name, data } => {
                let inner = ctx.inner.lock().expect("Mutex should not be poisoned");
                if inner.has_pending_subscription_slot(name) {
                    drop(inner);
                    ctx.inner
                        .lock()
                        .expect("Mutex should not be poisoned")
                        .deliver_external_event(name.clone(), data.clone());
                    *must_poll = true;
                } else {
                    drop(inner);
                    warn!(
                        instance = %self.instance,
                        event_name = %name,
                        "skipping ExternalEvent delivery: no pending subscription slot (event remains in history for audit)"
                    );
                }
            }
            EventKind::QueueEventDelivered { name, data } => {
                ctx.inner
                    .lock()
                    .expect("Mutex should not be poisoned")
                    .deliver_queue_message(name.clone(), data.clone());
                *must_poll = true;
            }
            #[cfg(feature = "replay-version-test")]
            EventKind::ExternalEvent2 { name, topic, data } => {
                ctx.inner
                    .lock()
                    .expect("Mutex should not be poisoned")
                    .deliver_external_event2(name.clone(), topic.clone(), data.clone());
                *must_poll = true;
            }
            EventKind::OrchestrationCancelRequested { .. } => {}
            EventKind::OrchestrationCompleted { .. }
            | EventKind::OrchestrationFailed { .. }
            | EventKind::OrchestrationContinuedAsNew { .. } => {}
        }

        // TLA+: docs/formal/durable-handles/HandleReplay.tla MatchNext
        if matched_command && replay_poll_policy == ReplayPollPolicy::GroupBoundary && emitted_actions.is_empty() {
            *must_poll = true;
        }

        Ok(())
    }

    // TLA+: docs/formal/durable-handles/HandleReplay.tla Quies
    fn run_quiescence_loop(
        &mut self,
        ctx: &OrchestrationContext,
        fut: &mut Pin<Box<dyn Future<Output = Result<String, String>> + Send + '_>>,
        output_opt: &mut Option<Result<String, String>>,
        identity: &UserOperation,
    ) -> Result<(), TurnResult> {
        const MAX_QUIESCENCE_ITERATIONS: usize = 100;
        let mut quiescence_iter = 0;
        let mut emitted_actions = VecDeque::new();

        while output_opt.is_none() && self.converted_commands_count > 0 && quiescence_iter < MAX_QUIESCENCE_ITERATIONS {
            quiescence_iter += 1;
            let commands_before = self.converted_commands_count;

            if let Some(res) = Self::poll_orchestration_future(fut, ctx, &mut emitted_actions, identity)? {
                *output_opt = Some(res);
            }
            self.convert_emitted_actions(ctx, emitted_actions.drain(..));

            if self.converted_commands_count == commands_before {
                break;
            }
        }

        if quiescence_iter >= MAX_QUIESCENCE_ITERATIONS {
            return Err(TurnResult::Failed(crate::ErrorDetails::Infrastructure {
                operation: "quiescence_loop".to_string(),
                message: format!(
                    "quiescence loop exceeded {MAX_QUIESCENCE_ITERATIONS} iterations —                      orchestration is emitting unbounded persistent event subscriptions"
                ),
                retryable: false,
            }));
        }

        Ok(())
    }

    fn finalize_turn(&mut self, ctx: &OrchestrationContext, output_opt: Option<Result<String, String>>) -> TurnResult {
        let cancel_event = self
            .baseline_history
            .iter()
            .chain(self.history_delta.iter())
            .find(|e| matches!(&e.kind, EventKind::OrchestrationCancelRequested { .. }));

        if let Some(EventKind::OrchestrationCancelRequested { reason }) = cancel_event.map(|e| &e.kind) {
            return TurnResult::Cancelled(reason.clone());
        }

        for decision in &self.pending_actions {
            if let crate::Action::ContinueAsNew { input, version } = decision {
                return TurnResult::ContinueAsNew {
                    input: input.clone(),
                    version: version.clone(),
                    // New-policy executions carry exactly the unread arrivals; legacy
                    // executions keep counting subscriptions from history.
                    unconsumed_queue_arrivals: ctx
                        .race_cancellation_fix_enabled()
                        .then(|| ctx.unconsumed_queue_arrivals()),
                };
            }
        }

        if let Some(output) = output_opt {
            if let Err(r) = self.collect_cancelled_from_context(ctx) {
                return r;
            }

            return match output {
                Ok(result) => TurnResult::Completed(result),
                Err(error) => TurnResult::Failed(crate::ErrorDetails::Application {
                    kind: crate::AppErrorKind::OrchestrationFailed,
                    message: error,
                    retryable: false,
                }),
            };
        }

        if let Err(r) = self.collect_cancelled_from_context(ctx) {
            return r;
        }

        TurnResult::Continue
    }
    /// Convert emitted actions into `pending_actions` and `history_delta` entries.
    ///
    /// For each `(token, action)` pair:
    /// 1. Assigns a deterministic `event_id`
    /// 2. Binds the token → event_id on the context
    /// 3. Binds sub-orchestration instance mappings (for cancellation routing)
    /// 4. Binds external/persistent subscription indexes (for same-turn FIFO matching)
    /// 5. Converts the action to a history event and appends to `history_delta`
    /// 6. Pushes the action to `pending_actions` for the dispatcher
    fn convert_emitted_actions(
        &mut self,
        ctx: &OrchestrationContext,
        actions: impl IntoIterator<Item = (u64, EmittedCommand)>,
    ) -> Vec<Event> {
        let mut synthetic_events = Vec::new();
        for (token, cmd) in actions {
            self.converted_commands_count += 1;
            let event_id = self.next_event_id;
            self.next_event_id += 1;

            match cmd {
                EmittedCommand::Action(action) => {
                    ctx.bind_token(token, event_id);

                    let updated_action = update_action_event_id(action, self.execution_id, event_id);

                    if let crate::Action::StartSubOrchestration { instance, .. } = &updated_action {
                        ctx.bind_sub_orchestration_instance(token, instance.clone());
                    }

                    // Bind subscriptions so polling can resolve in the same turn
                    // (e.g., persistent event arrived before subscription was created)
                    match &updated_action {
                        crate::Action::WaitExternal { name, .. } => {
                            ctx.bind_external_subscription(event_id, name);
                        }
                        crate::Action::DequeueEvent { name, .. } => {
                            ctx.bind_queue_subscription(event_id, name);
                        }
                        _ => {}
                    }

                    if let Some(event) = action_to_event(&updated_action, &self.instance, self.execution_id, event_id) {
                        synthetic_events.push(event.clone());
                        self.history_delta.push(event);
                    }

                    self.pending_actions.push(updated_action);
                }
                EmittedCommand::OwnedSubOrchestration {
                    action,
                    handle,
                    wire_ids,
                } => {
                    ctx.bind_token(token, event_id);
                    let updated_action = update_action_event_id(action, self.execution_id, event_id);
                    if let crate::Action::StartSubOrchestration {
                        name,
                        instance: sub_instance,
                        input,
                        ..
                    } = &updated_action
                    {
                        let event = Event::with_event_id(
                            event_id,
                            &self.instance,
                            self.execution_id,
                            None,
                            EventKind::SubOrchestrationScheduled {
                                name: name.clone(),
                                instance: sub_instance.clone(),
                                input: input.clone(),
                                handle: Some(handle.clone()),
                            },
                        );
                        synthetic_events.push(event.clone());
                        self.history_delta.push(event);
                    }
                    self.owned_start_handles.insert(event_id, (handle, wire_ids));
                    self.pending_actions.push(updated_action);
                }
                EmittedCommand::OwnedActivity { action, handle } => {
                    ctx.bind_token(token, event_id);
                    ctx.set_handle_schedule_id(&handle, event_id);
                    let updated_action = update_action_event_id(action, self.execution_id, event_id);
                    if let crate::Action::CallActivity {
                        name,
                        input,
                        session_id,
                        tag,
                        ..
                    } = &updated_action
                    {
                        let event = Event::with_event_id(
                            event_id,
                            &self.instance,
                            self.execution_id,
                            None,
                            EventKind::ActivityScheduled {
                                name: name.clone(),
                                input: input.clone(),
                                session_id: session_id.clone(),
                                tag: tag.clone(),
                                handle: Some(handle.clone()),
                            },
                        );
                        synthetic_events.push(event.clone());
                        self.history_delta.push(event);
                    }
                    self.owned_activity_handles.insert(event_id, handle);
                    self.pending_actions.push(updated_action);
                }
                EmittedCommand::CancelHandle { handle, reason } => {
                    let event = Event::with_event_id(
                        event_id,
                        &self.instance,
                        self.execution_id,
                        None,
                        EventKind::HandleCancelRequested {
                            handle: handle.clone(),
                            reason: reason.clone(),
                        },
                    );
                    synthetic_events.push(event.clone());
                    self.history_delta.push(event);
                    self.handle_cancels.push(PendingHandleCancel {
                        handle,
                        reason,
                        retain_reply: true,
                    });
                }
                EmittedCommand::ReleaseHandle {
                    handle,
                    reason,
                    send_cancel,
                } => {
                    let event = Event::with_event_id(
                        event_id,
                        &self.instance,
                        self.execution_id,
                        None,
                        EventKind::HandleReleased {
                            handle: handle.clone(),
                            reason,
                        },
                    );
                    synthetic_events.push(event.clone());
                    self.history_delta.push(event);
                    if send_cancel {
                        self.handle_cancels.push(PendingHandleCancel {
                            handle,
                            reason: "handle released".to_string(),
                            retain_reply: false,
                        });
                    }
                }
            }
        }
        synthetic_events
    }

    /// Collect dropped-future cancellation decisions from the `OrchestrationContext` and reconcile
    /// them against persisted history.
    ///
    /// This function exists because *dropped* durable futures are a real, durable side-effect in
    /// Duroxide:
    ///
    /// - `ctx.schedule_activity(...)` / `ctx.schedule_sub_orchestration(...)` immediately emit a
    ///   schedule action (durable).
    /// - If the returned future is later **dropped** (e.g. it loses a `select2`), we must request
    ///   cancellation of that already-scheduled work.
    ///
    /// There are two outputs:
    ///
    /// 1) **Provider side-channel** cancellation signals (used to actually cancel work):
    ///    - `self.cancelled_activity_ids` (lock-stealing activity cancellation)
    ///    - `self.cancelled_sub_orchestration_ids` (enqueue `CancelInstance`)
    ///
    /// 2) **History breadcrumbs** for replay determinism + observability:
    ///    - `EventKind::ActivityCancelRequested { reason: "dropped_future" }`
    ///    - `EventKind::SubOrchestrationCancelRequested { reason: "dropped_future" }`
    ///
    /// The core problem: when replaying, the runtime must ensure the orchestration makes the
    /// *same* cancellation decisions for schedules that are already in persisted history.
    ///
    /// ---------------------------------------------------------------------------
    /// Algorithm (high level)
    /// ---------------------------------------------------------------------------
    ///
    /// We compute three pieces of information:
    ///
    /// - **Persisted schedules**: schedule IDs that exist in the replayed (persisted) segment.
    /// - **Persisted dropped-future cancel-requests**: the authoritative record of previously
    ///   decided dropped-future cancellations.
    /// - **Context cancellations**: what the current *code* dropped this turn.
    ///
    /// Then we compare the persisted cancel-requests against the code’s cancellations, but only
    /// for schedule IDs that are in the replayed segment.
    ///
    /// Pseudocode of the reconciliation:
    ///
    /// ```text
    /// // 1) Authoritative record from persisted history
    /// let baseline_cancelled = { source_event_id of *CancelRequested(reason="dropped_future") };
    ///
    /// // 2) Which schedule IDs are actually part of the replayed segment
    /// let baseline_schedules = { event_id of *Scheduled events in persisted history };
    ///
    /// // 3) What this run’s code dropped (can include new schedules created this turn)
    /// let ctx_cancelled_all = ctx.get_cancelled_*();
    ///
    /// // 4) Restrict to the replayed segment to avoid false positives
    /// let ctx_cancelled_in_replayed_segment = ctx_cancelled_all ∩ baseline_schedules;
    ///
    /// // 5) If we already have a persisted record of dropped-future cancellations, enforce it
    /// if baseline_cancelled is non-empty {
    ///     assert_eq!(baseline_cancelled, ctx_cancelled_in_replayed_segment);
    /// }
    /// ```
    ///
    /// ---------------------------------------------------------------------------
    /// Why do we intersect with persisted schedules?
    /// ---------------------------------------------------------------------------
    ///
    /// `ctx.get_cancelled_activity_ids()` / `ctx.get_cancelled_sub_orchestration_cancellations()`
    /// report **everything dropped by code in this turn**, including:
    ///
    /// - Drops of futures for schedules created in the replayed (persisted) segment
    /// - Drops of futures for schedules created **this turn** (not yet persisted)
    ///
    /// Only the first category is meaningful for replay determinism checks.
    ///
    /// Without the intersection, we would get false nondeterminism failures whenever replay is
    /// happening *and* the current turn also schedules & drops a new future.
    ///
    /// ---------------------------------------------------------------------------
    /// Why is the enforcement gated on “baseline cancel-requests is non-empty”?
    /// ---------------------------------------------------------------------------
    ///
    /// The first turn that *introduces* a `dropped_future` cancellation request cannot possibly
    /// have that event in persisted history yet.
    ///
    /// Example:
    ///
    /// ```text
    /// // Turn 1 persisted:
    /// //   ActivityScheduled(id=2)
    /// //   TimerCreated(id=3)
    /// // Turn 2 (current): TimerFired arrives, code does select2(timer wins) and drops activity
    /// //   -> we need to emit ActivityCancelRequested(id=2, reason="dropped_future") now
    /// ```
    ///
    /// On that “introduction” turn:
    /// - `baseline_dropped_future_cancel_requests_*` is empty (not persisted yet)
    /// - `ctx_cancelled_*_in_replayed_segment` contains the dropped schedule
    ///
    /// If we enforced equality unconditionally, we’d incorrectly treat every normal first-time
    /// dropped-future cancellation as nondeterminism.
    ///
    /// Once the cancel-request breadcrumb is persisted, subsequent replays can enforce it.
    ///
    /// ---------------------------------------------------------------------------
    /// What kinds of issues does this catch?
    /// ---------------------------------------------------------------------------
    ///
    /// (A) **Removed drop** (code no longer drops a future that history says was dropped)
    ///
    /// - Persisted history has `*CancelRequested(reason="dropped_future", source_event_id=X)`
    /// - Current code no longer drops that future during replay
    /// - Result: set mismatch → nondeterminism
    ///
    /// This is the most common “why did this suddenly start failing?” scenario during refactors.
    ///
    /// (B) **Added drop** for a schedule in the replayed segment
    ///
    /// - If the baseline already contains at least one persisted dropped-future cancel-request
    ///   (anywhere), the enforcement gate is “on” and extra cancellations in the replayed segment
    ///   will be detected as nondeterminism.
    /// - If the baseline contains *zero* dropped-future cancel-requests, adding a drop is treated
    ///   as an “introduction” turn and will not be rejected until the breadcrumb is persisted.
    ///
    /// ---------------------------------------------------------------------------
    /// What kinds of issues does this NOT catch?
    /// ---------------------------------------------------------------------------
    ///
    /// (1) **Timing/order changes** for a drop within the same turn
    ///
    /// The check is set-based (membership), not order-based. If you move a `drop(fut)` to happen
    /// later (e.g., after awaiting something else) but it still happens by the end of the turn,
    /// the same schedule ID will appear in `ctx_cancelled_*` and the sets will still match.
    ///
    /// (2) **Non-"dropped_future" cancellation reasons**
    ///
    /// We only reconcile the `reason == "dropped_future"` stream here. Terminal cleanup
    /// cancellations (e.g. orchestration failed/completed/continued-as-new) are produced outside
    /// the replay engine and may legitimately vary in when/how they’re emitted.
    ///
    /// ---------------------------------------------------------------------------
    /// Side-channel emission policy (important for debugging “why didn’t it cancel again?”)
    /// ---------------------------------------------------------------------------
    ///
    /// We only emit provider side-channel cancellations when we also record a NEW cancellation
    /// request event in history_delta. If the cancellation-request breadcrumb already exists in
    /// persisted history, replay drops do NOT re-send the side-channel every turn.
    ///
    /// This prevents redundant provider operations and makes replay idempotent.
    fn collect_cancelled_from_context(&mut self, ctx: &OrchestrationContext) -> Result<(), TurnResult> {
        // Collect cancellation decisions from the context.
        //
        // NOTE: We only emit provider side-channel cancellations when we also record a NEW
        // cancellation-request event this turn. If the cancellation-request is already present
        // in persisted history, re-sending the side-channel on every replay turn is redundant.
        let cancelled_activities = ctx.get_cancelled_activity_ids();
        let cancelled_sub_orchs = ctx.get_cancelled_sub_orchestration_cancellations();
        let cancelled_external_waits = ctx.get_cancelled_external_wait_ids();
        let cancelled_queue_waits = ctx.get_cancelled_queue_ids();

        // If we're replaying, enforce that dropped-future cancellation decisions match persisted history.
        //
        // We only validate the "dropped_future" reason stream, since other cancellation-request events
        // (e.g., terminal cleanup) may be emitted outside the replay engine.
        if self.persisted_history_len > 0 {
            let baseline_dropped_future_cancel_requests_activity: HashSet<u64> = self.baseline_history
                [..self.persisted_history_len]
                .iter()
                .filter_map(|e| {
                    if let EventKind::ActivityCancelRequested { reason } = &e.kind
                        && reason == "dropped_future"
                    {
                        e.source_event_id
                    } else {
                        None
                    }
                })
                .collect();

            let baseline_dropped_future_cancel_requests_sub_orch: HashSet<u64> = self.baseline_history
                [..self.persisted_history_len]
                .iter()
                .filter_map(|e| {
                    if let EventKind::SubOrchestrationCancelRequested { reason } = &e.kind
                        && reason == "dropped_future"
                    {
                        e.source_event_id
                    } else {
                        None
                    }
                })
                .collect();

            let baseline_dropped_future_cancel_requests_external: HashSet<u64> = self.baseline_history
                [..self.persisted_history_len]
                .iter()
                .filter_map(|e| {
                    if let EventKind::ExternalSubscribedCancelled { reason } = &e.kind
                        && reason == "dropped_future"
                    {
                        e.source_event_id
                    } else {
                        None
                    }
                })
                .collect();

            let baseline_dropped_future_cancel_requests_queue: HashSet<u64> = self.baseline_history
                [..self.persisted_history_len]
                .iter()
                .filter_map(|e| {
                    if let EventKind::QueueSubscriptionCancelled { reason } = &e.kind
                        && reason == "dropped_future"
                    {
                        e.source_event_id
                    } else {
                        None
                    }
                })
                .collect();

            // Only compare cancellation decisions for schedules that are part of the persisted
            // history segment. This avoids false positives when the current turn produces NEW
            // cancellation decisions for schedules created this turn (not yet persisted).
            let baseline_persisted_activity_schedules: HashSet<u64> = self.baseline_history
                [..self.persisted_history_len]
                .iter()
                .filter_map(|e| match &e.kind {
                    EventKind::ActivityScheduled { handle: None, .. } => Some(e.event_id()),
                    _ => None,
                })
                .collect();

            let baseline_persisted_sub_orch_schedules: HashSet<u64> = self.baseline_history
                [..self.persisted_history_len]
                .iter()
                .filter_map(|e| match &e.kind {
                    EventKind::SubOrchestrationScheduled { handle: None, .. } => Some(e.event_id()),
                    _ => None,
                })
                .collect();

            let baseline_persisted_external_schedules: HashSet<u64> = self.baseline_history
                [..self.persisted_history_len]
                .iter()
                .filter_map(|e| match &e.kind {
                    EventKind::ExternalSubscribed { .. } => Some(e.event_id()),
                    _ => None,
                })
                .collect();

            let baseline_persisted_queue_schedules: HashSet<u64> = self.baseline_history[..self.persisted_history_len]
                .iter()
                .filter_map(|e| match &e.kind {
                    EventKind::QueueSubscribed { .. } => Some(e.event_id()),
                    _ => None,
                })
                .collect();

            let ctx_cancelled_activity_schedules_all: HashSet<u64> = cancelled_activities.iter().copied().collect();
            let ctx_cancelled_sub_orch_schedules_all: HashSet<u64> =
                cancelled_sub_orchs.iter().map(|(id, _)| *id).collect();
            let ctx_cancelled_external_schedules_all: HashSet<u64> = cancelled_external_waits.iter().copied().collect();
            let ctx_cancelled_queue_schedules_all: HashSet<u64> = cancelled_queue_waits.iter().copied().collect();

            // Only compare cancellation decisions for schedules that are part of the persisted
            // history segment. This avoids false positives when the current turn produces NEW
            // cancellation decisions for schedules created this turn (not yet persisted).
            let ctx_cancelled_activity_schedules_in_replayed_segment: HashSet<u64> =
                ctx_cancelled_activity_schedules_all
                    .intersection(&baseline_persisted_activity_schedules)
                    .copied()
                    .collect();
            let ctx_cancelled_sub_orch_schedules_in_replayed_segment: HashSet<u64> =
                ctx_cancelled_sub_orch_schedules_all
                    .intersection(&baseline_persisted_sub_orch_schedules)
                    .copied()
                    .collect();
            let ctx_cancelled_external_schedules_in_replayed_segment: HashSet<u64> =
                ctx_cancelled_external_schedules_all
                    .intersection(&baseline_persisted_external_schedules)
                    .copied()
                    .collect();
            let ctx_cancelled_queue_schedules_in_replayed_segment: HashSet<u64> = ctx_cancelled_queue_schedules_all
                .intersection(&baseline_persisted_queue_schedules)
                .copied()
                .collect();

            // Per-type subset enforcement: for each schedule type independently, verify that
            // every persisted cancellation breadcrumb is still reproduced on replay.
            //
            // Uses subset (⊆) instead of equality (==) to allow new cancellation decisions
            // to accumulate across turns. A schedule created in turn N may be dropped for the
            // first time in turn N+2 — the new cancellation is legitimate, not nondeterminism.
            //
            // Each type is gated independently to avoid cross-type pollution: a persisted
            // external-wait cancellation does not activate enforcement for activities.
            if !baseline_dropped_future_cancel_requests_activity.is_empty()
                && !baseline_dropped_future_cancel_requests_activity
                    .is_subset(&ctx_cancelled_activity_schedules_in_replayed_segment)
            {
                return Err(TurnResult::Failed(nondeterminism_error(&format!(
                    "cancellation mismatch (activities): baseline_dropped_future_cancel_requests={baseline_dropped_future_cancel_requests_activity:?} ctx_cancelled_in_replayed_segment={ctx_cancelled_activity_schedules_in_replayed_segment:?}"
                ))));
            }

            if !baseline_dropped_future_cancel_requests_sub_orch.is_empty()
                && !baseline_dropped_future_cancel_requests_sub_orch
                    .is_subset(&ctx_cancelled_sub_orch_schedules_in_replayed_segment)
            {
                return Err(TurnResult::Failed(nondeterminism_error(&format!(
                    "cancellation mismatch (sub-orchestrations): baseline_dropped_future_cancel_requests={baseline_dropped_future_cancel_requests_sub_orch:?} ctx_cancelled_in_replayed_segment={ctx_cancelled_sub_orch_schedules_in_replayed_segment:?}"
                ))));
            }

            if !baseline_dropped_future_cancel_requests_external.is_empty()
                && !baseline_dropped_future_cancel_requests_external
                    .is_subset(&ctx_cancelled_external_schedules_in_replayed_segment)
            {
                return Err(TurnResult::Failed(nondeterminism_error(&format!(
                    "cancellation mismatch (external waits): baseline_dropped_future_cancel_requests={baseline_dropped_future_cancel_requests_external:?} ctx_cancelled_in_replayed_segment={ctx_cancelled_external_schedules_in_replayed_segment:?}"
                ))));
            }

            if !baseline_dropped_future_cancel_requests_queue.is_empty()
                && !baseline_dropped_future_cancel_requests_queue
                    .is_subset(&ctx_cancelled_queue_schedules_in_replayed_segment)
            {
                return Err(TurnResult::Failed(nondeterminism_error(&format!(
                    "cancellation mismatch (persistent waits): baseline_dropped_future_cancel_requests={baseline_dropped_future_cancel_requests_queue:?} ctx_cancelled_in_replayed_segment={ctx_cancelled_queue_schedules_in_replayed_segment:?}"
                ))));
            }
        }

        // Emit history events recording cancellation decisions (requested-only), and emit the
        // provider side-channel ONLY when the cancellation-request is new.
        //
        // These are best-effort: a completion may still arrive after a cancellation request.
        // We avoid emitting duplicates if a cancellation request already exists.
        let mut already_cancelled_activity: HashSet<u64> = HashSet::new();
        let mut already_cancelled_sub_orch: HashSet<u64> = HashSet::new();
        let mut already_cancelled_external: HashSet<u64> = HashSet::new();
        for e in self.baseline_history.iter().chain(self.history_delta.iter()) {
            match &e.kind {
                EventKind::ActivityCancelRequested { .. } => {
                    if let Some(src) = e.source_event_id {
                        already_cancelled_activity.insert(src);
                    }
                }
                EventKind::SubOrchestrationCancelRequested { .. } => {
                    if let Some(src) = e.source_event_id {
                        already_cancelled_sub_orch.insert(src);
                    }
                }
                EventKind::ExternalSubscribedCancelled { .. } => {
                    if let Some(src) = e.source_event_id {
                        already_cancelled_external.insert(src);
                    }
                }
                _ => {}
            }
        }

        for schedule_id in cancelled_activities {
            if already_cancelled_activity.insert(schedule_id) {
                // Side-channel: provider lock-stealing (only once per cancellation-request).
                self.cancelled_activity_ids.push(schedule_id);

                // History breadcrumb: replay determinism + audit trail.
                let event_id = self.next_event_id;
                self.next_event_id += 1;
                self.history_delta.push(Event::with_event_id(
                    event_id,
                    self.instance.clone(),
                    self.execution_id,
                    Some(schedule_id),
                    EventKind::ActivityCancelRequested {
                        reason: "dropped_future".to_string(),
                    },
                ));
            }
        }

        for (schedule_id, child_instance_id) in cancelled_sub_orchs {
            if already_cancelled_sub_orch.insert(schedule_id) {
                // Side-channel: enqueue CancelInstance (only once per cancellation-request).
                self.cancelled_sub_orchestration_ids.push(child_instance_id);

                // History breadcrumb: replay determinism + audit trail.
                let event_id = self.next_event_id;
                self.next_event_id += 1;
                self.history_delta.push(Event::with_event_id(
                    event_id,
                    self.instance.clone(),
                    self.execution_id,
                    Some(schedule_id),
                    EventKind::SubOrchestrationCancelRequested {
                        reason: "dropped_future".to_string(),
                    },
                ));
            }
        }

        for schedule_id in cancelled_external_waits {
            if already_cancelled_external.insert(schedule_id) {
                // No provider side-channel needed (external waits are virtual constructs).

                // History breadcrumb: replay determinism + audit trail.
                let event_id = self.next_event_id;
                self.next_event_id += 1;
                self.history_delta.push(Event::with_event_id(
                    event_id,
                    self.instance.clone(),
                    self.execution_id,
                    Some(schedule_id),
                    EventKind::ExternalSubscribedCancelled {
                        reason: "dropped_future".to_string(),
                    },
                ));
            }
        }

        // Handle persistent wait cancellations (also virtual, no provider side-channel).
        // Persistent subscriptions that are cancelled are simply skipped during FIFO matching,
        // and the history breadcrumb ensures CAN carry-forward correctly excludes them.
        let mut already_cancelled_persistent: HashSet<u64> = HashSet::new();
        for e in self.baseline_history.iter().chain(self.history_delta.iter()) {
            if let (EventKind::QueueSubscriptionCancelled { .. }, Some(src)) = (&e.kind, e.source_event_id) {
                already_cancelled_persistent.insert(src);
            }
        }
        let cancelled_queue_waits = ctx.get_cancelled_queue_ids();
        for schedule_id in cancelled_queue_waits {
            if already_cancelled_persistent.insert(schedule_id) {
                // History breadcrumb: ensures CAN carry-forward can reconstruct
                // which persistent subscriptions were cancelled from history alone.
                let event_id = self.next_event_id;
                self.next_event_id += 1;
                self.history_delta.push(Event::with_event_id(
                    event_id,
                    self.instance.clone(),
                    self.execution_id,
                    Some(schedule_id),
                    EventKind::QueueSubscriptionCancelled {
                        reason: "dropped_future".to_string(),
                    },
                ));
            }
        }

        // Clear the context's cancelled tokens (avoid re-processing if called again)
        ctx.clear_cancelled_tokens();

        Ok(())
    }

    /// Helper to match and bind schedule events.
    /// Returns `Ok(token)` on success, `Err(TurnResult)` on failure.
    fn match_and_bind_schedule(
        &self,
        ctx: &OrchestrationContext,
        emitted_actions: &mut VecDeque<(u64, EmittedCommand)>,
        open_schedules: &mut HashSet<u64>,
        schedule_kinds: &mut std::collections::HashMap<u64, ActionKind>,
        event: &Event,
        expected_kind: ActionKind,
    ) -> Result<u64, TurnResult> {
        let (token, cmd) = match emitted_actions.pop_front() {
            Some(a) => a,
            None => {
                return Err(TurnResult::Failed(nondeterminism_error(
                    "history schedule but no emitted action",
                )));
            }
        };

        // Validate action matches event
        if !command_matches_event_kind(&cmd, &event.kind) {
            return Err(TurnResult::Failed(nondeterminism_error(&format!(
                "schedule mismatch: action={} vs event={}",
                format_command_for_mismatch(&cmd),
                format_event_kind_for_mismatch(&event.kind)
            ))));
        }

        // Bind token to schedule_id
        ctx.bind_token(token, event.event_id());
        open_schedules.insert(event.event_id());
        schedule_kinds.insert(event.event_id(), expected_kind);

        Ok(token)
    }
}

impl ReplayEngine {
    // Getter methods for atomic execution
    pub fn history_delta(&self) -> &[Event] {
        &self.history_delta
    }

    pub fn pending_actions(&self) -> &[crate::Action] {
        &self.pending_actions
    }

    pub fn cancelled_activity_ids(&self) -> &[u64] {
        &self.cancelled_activity_ids
    }

    pub fn cancelled_sub_orchestration_ids(&self) -> &[String] {
        &self.cancelled_sub_orchestration_ids
    }

    /// Number of unmatched child handle replies dropped during `prep_completions` (rule H26).
    pub fn unmatched_handle_replies(&self) -> u64 {
        self.unmatched_handle_replies
    }

    /// Number of unmatched activity handle replies dropped during `prep_completions` (rule H26).
    pub fn unmatched_activity_replies(&self) -> u64 {
        self.unmatched_activity_replies
    }

    /// Wire `(parent_execution_id, parent_id)` if `scheduling_event_id` is an owned sub-orchestration
    /// detached in this turn.
    pub(crate) fn owned_start_wire_ids(&self, scheduling_event_id: u64) -> Option<(u64, u64)> {
        self.owned_start_handles
            .get(&scheduling_event_id)
            .map(|(_, wire)| *wire)
    }

    /// Handle id if `scheduling_event_id` is an owned activity detached in this turn.
    pub(crate) fn owned_activity_handle(&self, scheduling_event_id: u64) -> Option<&str> {
        self.owned_activity_handles
            .get(&scheduling_event_id)
            .map(String::as_str)
    }

    /// Handle cancellations emitted in this turn.
    pub(crate) fn handle_cancels(&self) -> &[PendingHandleCancel] {
        &self.handle_cancels
    }

    /// Check if this run made any progress (added history)
    pub fn made_progress(&self) -> bool {
        !self.history_delta.is_empty()
    }

    /// Get the final history after this run
    pub fn final_history(&self) -> Vec<Event> {
        let mut final_hist = self.baseline_history.clone();
        final_hist.extend_from_slice(&self.history_delta);
        final_hist
    }
}

// === Helper types and functions ===

/// Action kind for tracking schedule types
/// NOTE: Fields are intentionally unused - we only match on variant type, not field values
#[derive(Debug, Clone)]
#[allow(dead_code)]
enum ActionKind {
    Activity {
        name: String,
        input: String,
    },
    Timer {
        fire_at_ms: u64,
    },
    External {
        name: String,
    },
    Persistent {
        name: String,
    },
    #[cfg(feature = "replay-version-test")]
    External2 {
        name: String,
        topic: String,
    },
    SubOrch {
        name: String,
        instance: String,
        input: String,
    },
}

/// Create a nondeterminism error
fn nondeterminism_error(msg: &str) -> crate::ErrorDetails {
    crate::ErrorDetails::Configuration {
        kind: crate::ConfigErrorKind::Nondeterminism,
        resource: String::new(),
        message: Some(msg.to_string()),
    }
}

/// Extract panic message from payload
fn extract_panic_message(
    panic_payload: Box<dyn std::any::Any + Send>,
    identity: &UserOperation,
    cleanup: &super::invocation_scope::CleanupAttachment,
) -> String {
    let message = if let Some(s) = panic_payload.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = panic_payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "orchestration panicked".to_string()
    };
    cleanup.report_cleanup_failures(dispose_user_payload(
        identity,
        "orchestration-panic-payload",
        panic_payload,
    ));
    message
}

/// Convert an Action to an Event for history persistence
fn action_to_event(action: &Action, instance: &str, execution_id: u64, event_id: u64) -> Option<Event> {
    let kind = match action {
        Action::CallActivity {
            name,
            input,
            session_id,
            tag,
            ..
        } => EventKind::ActivityScheduled {
            name: name.clone(),
            input: input.clone(),
            session_id: session_id.clone(),
            tag: tag.clone(),
            handle: None,
        },
        Action::CreateTimer { fire_at_ms, .. } => EventKind::TimerCreated {
            fire_at_ms: *fire_at_ms,
        },
        Action::WaitExternal { name, .. } => EventKind::ExternalSubscribed { name: name.clone() },
        Action::DequeueEvent { name, .. } => EventKind::QueueSubscribed { name: name.clone() },
        #[cfg(feature = "replay-version-test")]
        Action::WaitExternal2 { name, topic, .. } => EventKind::ExternalSubscribed2 {
            name: name.clone(),
            topic: topic.clone(),
        },
        Action::StartSubOrchestration {
            name,
            instance: sub_instance,
            input,
            ..
        } => EventKind::SubOrchestrationScheduled {
            name: name.clone(),
            instance: sub_instance.clone(),
            input: input.clone(),
            handle: None,
        },
        Action::StartOrchestrationDetached {
            name, instance, input, ..
        } => EventKind::OrchestrationChained {
            name: name.clone(),
            instance: instance.clone(),
            input: input.clone(),
        },
        // ContinueAsNew doesn't become a schedule event - it has its own terminal event
        Action::ContinueAsNew { .. } => {
            return None;
        }
        // UpdateCustomStatus becomes a CustomStatusUpdated history event
        Action::UpdateCustomStatus { status } => EventKind::CustomStatusUpdated { status: status.clone() },
        // KV actions become KV events
        Action::SetKeyValue {
            key,
            value,
            last_updated_at_ms,
        } => EventKind::KeyValueSet {
            key: key.clone(),
            value: value.clone(),
            last_updated_at_ms: *last_updated_at_ms,
        },
        Action::ClearKeyValue { key } => EventKind::KeyValueCleared { key: key.clone() },
        Action::ClearKeyValues => EventKind::KeyValuesCleared,
    };

    Some(Event::with_event_id(event_id, instance, execution_id, None, kind))
}

/// Update an action's scheduling_event_id to the correct event_id.
/// Also generates the actual sub-orchestration instance ID from the event_id
/// (unless an explicit instance ID was provided, indicated by not starting with SUB_ORCH_PENDING_PREFIX).
fn update_action_event_id(action: Action, execution_id: u64, event_id: u64) -> Action {
    match action {
        Action::CallActivity {
            name,
            input,
            session_id,
            tag,
            ..
        } => Action::CallActivity {
            scheduling_event_id: event_id,
            name,
            input,
            session_id,
            tag,
        },
        Action::CreateTimer { fire_at_ms, .. } => Action::CreateTimer {
            scheduling_event_id: event_id,
            fire_at_ms,
        },
        Action::WaitExternal { name, .. } => Action::WaitExternal {
            scheduling_event_id: event_id,
            name,
        },
        Action::DequeueEvent { name, .. } => Action::DequeueEvent {
            scheduling_event_id: event_id,
            name,
        },
        #[cfg(feature = "replay-version-test")]
        Action::WaitExternal2 { name, topic, .. } => Action::WaitExternal2 {
            scheduling_event_id: event_id,
            name,
            topic,
        },
        Action::StartSubOrchestration {
            name,
            instance,
            input,
            version,
            ..
        } => {
            // If instance starts with the pending prefix, it's a placeholder that needs to be replaced.
            // Otherwise, it's an explicit instance ID provided by the user.
            let final_instance = if instance.starts_with(crate::SUB_ORCH_PENDING_PREFIX) {
                crate::auto_sub_orch_suffix(execution_id, event_id)
            } else {
                instance
            };
            Action::StartSubOrchestration {
                scheduling_event_id: event_id,
                name,
                instance: final_instance,
                input,
                version,
            }
        }
        Action::StartOrchestrationDetached {
            name,
            version,
            instance,
            input,
            ..
        } => Action::StartOrchestrationDetached {
            scheduling_event_id: event_id,
            name,
            version,
            instance,
            input,
        },
        // ContinueAsNew doesn't have scheduling_event_id
        Action::ContinueAsNew { .. } => action,
        // UpdateCustomStatus doesn't have scheduling_event_id
        Action::UpdateCustomStatus { .. } => action,
        // KV actions don't have scheduling_event_id
        Action::SetKeyValue { .. } | Action::ClearKeyValue { .. } | Action::ClearKeyValues => action,
    }
}

/// Poll a future once
fn poll_once<F: Future + ?Sized>(fut: Pin<&mut F>) -> Poll<F::Output> {
    // Create a no-op waker
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);
    fut.poll(&mut cx)
}

/// Format an emitted command for nondeterminism diagnostics, preserving exact
/// pre-0.4.0 `Action` debug formatting for ordinary commands (rule H34).
fn format_command_for_mismatch(cmd: &EmittedCommand) -> String {
    match cmd {
        EmittedCommand::Action(action) => format!("{action:?}"),
        other => format!("{other:?}"),
    }
}

/// Format an `EventKind` for nondeterminism diagnostics, preserving exact
/// pre-0.4.0 debug formatting when `handle` is `None` (rule H34).
fn format_event_kind_for_mismatch(kind: &EventKind) -> String {
    match kind {
        EventKind::SubOrchestrationScheduled {
            name,
            instance,
            input,
            handle: None,
        } => format!("SubOrchestrationScheduled {{ name: {name:?}, instance: {instance:?}, input: {input:?} }}"),
        EventKind::ActivityScheduled {
            name,
            input,
            session_id,
            tag,
            handle: None,
        } => format!(
            "ActivityScheduled {{ name: {name:?}, input: {input:?}, session_id: {session_id:?}, tag: {tag:?} }}"
        ),
        other => format!("{other:?}"),
    }
}

/// Check if an emitted command matches a recorded history event kind (rule H29, G11).
// TLA+: docs/formal/durable-handles/HandleReplay.tla Matches
fn command_matches_event_kind(cmd: &EmittedCommand, event_kind: &EventKind) -> bool {
    match (cmd, event_kind) {
        (EmittedCommand::Action(action), event_kind) => action_matches_event_kind(action, event_kind),
        (
            EmittedCommand::OwnedSubOrchestration {
                action: Action::StartSubOrchestration {
                    name, instance, input, ..
                },
                handle,
                ..
            },
            EventKind::SubOrchestrationScheduled {
                name: en,
                instance: e_inst,
                input: ei,
                handle: Some(eh),
            },
        ) => name == en && input == ei && instance == e_inst && handle == eh,
        (
            EmittedCommand::OwnedActivity {
                action:
                    Action::CallActivity {
                        name,
                        input,
                        session_id,
                        tag,
                        ..
                    },
                handle,
            },
            EventKind::ActivityScheduled {
                name: en,
                input: ei,
                session_id: es,
                tag: et,
                handle: Some(eh),
            },
        ) => name == en && input == ei && session_id == es && tag == et && handle == eh,
        // Reason text is not compared on HandleCancelRequested (03-runtime-design.md §9.1).
        (EmittedCommand::CancelHandle { handle, .. }, EventKind::HandleCancelRequested { handle: eh, .. }) => {
            handle == eh
        }
        (
            EmittedCommand::ReleaseHandle { handle, reason, .. },
            EventKind::HandleReleased { handle: eh, reason: er },
        ) => handle == eh && reason == er,
        _ => false,
    }
}

/// Check if an action matches an event kind
fn action_matches_event_kind(action: &Action, event_kind: &EventKind) -> bool {
    match (action, event_kind) {
        (
            Action::CallActivity {
                name,
                input,
                session_id,
                tag,
                ..
            },
            EventKind::ActivityScheduled {
                name: en,
                input: ei,
                session_id: es,
                tag: et,
                handle: None,
            },
        ) => name == en && input == ei && session_id == es && tag == et,

        (Action::CreateTimer { fire_at_ms, .. }, EventKind::TimerCreated { fire_at_ms: ef }) => {
            // Allow some tolerance for timer fire_at_ms since it's computed at different times
            // In practice, the replay should use the exact value from history
            let _ = fire_at_ms;
            let _ = ef;
            true // Timers match by position, not by exact fire_at_ms
        }

        (Action::WaitExternal { name, .. }, EventKind::ExternalSubscribed { name: en }) => name == en,

        (Action::DequeueEvent { name, .. }, EventKind::QueueSubscribed { name: en }) => name == en,

        #[cfg(feature = "replay-version-test")]
        (Action::WaitExternal2 { name, topic, .. }, EventKind::ExternalSubscribed2 { name: en, topic: et }) => {
            name == en && topic == et
        }

        (
            Action::StartSubOrchestration { name, input, .. },
            EventKind::SubOrchestrationScheduled {
                name: en,
                input: ei,
                handle: None,
                ..
            },
        ) => name == en && input == ei,

        (
            Action::StartOrchestrationDetached {
                name, instance, input, ..
            },
            EventKind::OrchestrationChained {
                name: en,
                instance: ei,
                input: inp,
            },
        ) => name == en && instance == ei && input == inp,

        // UpdateCustomStatus matches CustomStatusUpdated by kind only (value may differ across code versions)
        (Action::UpdateCustomStatus { .. }, EventKind::CustomStatusUpdated { .. }) => true,

        // KV: validate key and value match, but skip timestamp (non-deterministic wall clock)
        (Action::SetKeyValue { key, value, .. }, EventKind::KeyValueSet { key: ek, value: ev, .. }) => {
            key == ek && value == ev
        }
        (Action::ClearKeyValue { key }, EventKind::KeyValueCleared { key: ek }) => key == ek,
        (Action::ClearKeyValues, EventKind::KeyValuesCleared) => true,

        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Event, EventKind};

    #[test]
    fn test_engine_creation() {
        let engine = ReplayEngine::new(
            "test-instance".to_string(),
            1, // execution_id
            vec![Event::with_event_id(
                0,
                "test-instance",
                1,
                None,
                EventKind::OrchestrationStarted {
                    name: "test-orch".to_string(),
                    version: "1.0.0".to_string(),
                    input: "test-input".to_string(),
                    parent_instance: None,
                    parent_id: None,
                    parent_execution_id: None,
                    carry_forward_events: None,
                    initial_custom_status: None,
                    carried_handles: None,
                    owned_activities_unsupported: None,
                },
            )],
        );

        assert_eq!(engine.instance, "test-instance");
        assert!(engine.history_delta.is_empty());
        assert!(!engine.made_progress());
    }
}

#[cfg(test)]
mod replay_poll_policy_tests {
    use super::*;

    #[test]
    fn current_build_covers_the_replay_poll_group_semantic_threshold() {
        assert!(crate::providers::current_build_version() >= REPLAY_POLL_GROUP_SINCE);
    }
}
