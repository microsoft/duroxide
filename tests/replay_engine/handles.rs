// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Replay engine tests for durable handles (Part p3a: H2, H7, H11, H25-H29, H31).

use super::helpers::*;
use async_trait::async_trait;
use duroxide::providers::WorkItem;
use duroxide::runtime::replay_engine::ReplayEngine;
use duroxide::{
    AppErrorKind, ConfigErrorKind, DurableHandle, DurableHandleError, Either2, ErrorDetails, Event, EventKind,
    HandleOutcome, HandleReleaseReason, NotDetachable, OrchestrationContext, OrchestrationHandler,
};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

const WIRE_BASE: u64 = 1u64 << 52;
const WIRE_LIMIT: u64 = 1u64 << 53;
const EXEC_SHIFT: u32 = 20;
const TEST_SEED: u64 = 0x5f3a_61c2_d4e5_b7a8;

fn started_event_040(event_id: u64, execution_id: u64) -> Event {
    let mut e = Event::with_event_id(
        event_id,
        TEST_INSTANCE,
        execution_id,
        None,
        EventKind::OrchestrationStarted {
            name: TEST_ORCH_NAME.to_string(),
            version: TEST_ORCH_VERSION.to_string(),
            input: "test-input".to_string(),
            parent_instance: None,
            parent_id: None,
            parent_execution_id: None,
            carry_forward_events: None,
            initial_custom_status: None,
            carried_handles: None,
            owned_activities_unsupported: None,
        },
    );
    e.duroxide_version = "0.4.0".into();
    e
}

fn started_event_with_version(event_id: u64, version: &str) -> Event {
    let mut e = started_event_040(event_id, TEST_EXECUTION_ID);
    e.duroxide_version = version.to_string();
    e
}

fn handle_id_for(owner: &str, seed: u64, exec: u64, pos: u64) -> String {
    format!("{owner}::sub::h{seed:016x}_{exec}_{pos}")
}

fn encode_wire(seed: u64, exec: u64, pos: u64) -> (u64, u64) {
    (seed, WIRE_BASE + (exec << EXEC_SHIFT) + pos)
}

fn owned_sub_orch_scheduled(event_id: u64, execution_id: u64, name: &str, input: &str, handle_id: &str) -> Event {
    Event::with_event_id(
        event_id,
        TEST_INSTANCE,
        execution_id,
        None,
        EventKind::SubOrchestrationScheduled {
            name: name.to_string(),
            instance: handle_id.to_string(),
            input: input.to_string(),
            handle: Some(handle_id.to_string()),
        },
    )
}

fn handle_settled_ok(event_id: u64, execution_id: u64, handle_id: &str, result: &str) -> Event {
    Event::with_event_id(
        event_id,
        TEST_INSTANCE,
        execution_id,
        None,
        EventKind::HandleSettled {
            handle: handle_id.to_string(),
            outcome: HandleOutcome::Completed {
                result: result.to_string(),
            },
        },
    )
}

fn handle_cancel_requested(event_id: u64, execution_id: u64, handle_id: &str, reason: &str) -> Event {
    Event::with_event_id(
        event_id,
        TEST_INSTANCE,
        execution_id,
        None,
        EventKind::HandleCancelRequested {
            handle: handle_id.to_string(),
            reason: reason.to_string(),
        },
    )
}

fn handle_released(event_id: u64, execution_id: u64, handle_id: &str, reason: HandleReleaseReason) -> Event {
    Event::with_event_id(
        event_id,
        TEST_INSTANCE,
        execution_id,
        None,
        EventKind::HandleReleased {
            handle: handle_id.to_string(),
            reason,
        },
    )
}

struct FnHandler<F>(F);

#[async_trait]
impl<F, Fut> OrchestrationHandler for FnHandler<F>
where
    F: Fn(OrchestrationContext, String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<String, String>> + Send + 'static,
{
    async fn invoke(&self, ctx: OrchestrationContext, input: String) -> Result<String, String> {
        (self.0)(ctx, input).await
    }
}

fn fn_handler<F, Fut>(f: F) -> Arc<dyn OrchestrationHandler>
where
    F: Fn(OrchestrationContext, String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<String, String>> + Send + 'static,
{
    Arc::new(FnHandler(f))
}

fn foreign_handle(id: &str) -> DurableHandle {
    serde_json::from_str(&format!(r#"{{"id":"{id}"}}"#)).expect("valid handle json")
}

// ============================================================================
// H31: Version gate (< 0.4.0 returns Unsupported, writes no handle events)
// ============================================================================

#[test]
fn detach_in_old_execution_returns_unsupported() {
    for old_ver in ["0.1.31", "0.2.1", "0.3.0", "not-a-semver"] {
        let mut engine = create_engine(vec![started_event_with_version(1, old_ver)]);
        let h = foreign_handle(&handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1));
        let h_clone = h.clone();
        let result = execute(
            &mut engine,
            fn_handler(move |ctx, _| {
                let h = h_clone.clone();
                async move {
                    let detach_err = ctx
                        .schedule_sub_orchestration("Child", "payload")
                        .detach_handle()
                        .expect_err("old execution must reject detach");
                    assert_eq!(detach_err, DurableHandleError::Unsupported);

                    let wait_err = ctx.wait_on(&h).await.expect_err("old execution must reject wait_on");
                    assert_eq!(wait_err, DurableHandleError::Unsupported);

                    let cancel_err = ctx
                        .cancel_handle(&h, "r")
                        .expect_err("old execution must reject cancel_handle");
                    assert_eq!(cancel_err, DurableHandleError::Unsupported);

                    let rel_err = ctx
                        .release_handle(&h)
                        .expect_err("old execution must reject release_handle");
                    assert_eq!(rel_err, DurableHandleError::Unsupported);

                    Ok("unsupported-checked".to_string())
                }
            }),
        );
        assert_completed(&result, "unsupported-checked");
        // Pending start was removed and no handle events were written.
        assert!(
            engine.history_delta().is_empty(),
            "old version {old_ver} must write no history delta; got {:?}",
            engine.history_delta()
        );
        assert!(
            engine.pending_actions().is_empty(),
            "old version {old_ver} must start nothing"
        );
    }
}

#[test]
fn late_detach_in_old_execution_keeps_todays_drop_rule() {
    // Turn 1: schedule child and await a pending timer (child start is drained by runtime).
    // Turn 2 (old 0.3.0 execution): timer fires, user code calls late detach_handle -> Unsupported,
    // and because the future was already started and unfinished, dropping it triggers ordinary cancellation.
    let history = vec![
        started_event_with_version(1, "0.3.0"),
        sub_orch_scheduled(2, "Child", "sub::2", "in"),
        timer_created(3, 1000),
    ];
    let mut engine = create_engine(history);
    engine.prep_completions(vec![timer_fired_msg(3, 1000)]);

    let result = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            let child = ctx.schedule_sub_orchestration("Child", "in");
            ctx.schedule_timer(Duration::from_secs(1)).await;
            let err = child
                .detach_handle()
                .expect_err("old execution must return Unsupported");
            assert_eq!(err, DurableHandleError::Unsupported);
            // Keep turn alive via another timer so dropped-future cancellation commits on Continue.
            ctx.schedule_timer(Duration::from_secs(5)).await;
            Ok("unreachable".to_string())
        }),
    );

    assert_continue(&result);
    assert_eq!(
        engine.cancelled_sub_orchestration_ids(),
        &["sub::2".to_string()],
        "late detach in old execution must preserve ordinary drop cancellation"
    );
    assert!(engine.history_delta().iter().any(
        |e| matches!(&e.kind, EventKind::SubOrchestrationCancelRequested { reason } if reason == "dropped_future")
    ));
    assert!(
        !engine.history_delta().iter().any(|e| matches!(
            e.kind,
            EventKind::HandleSettled { .. }
                | EventKind::HandleCancelRequested { .. }
                | EventKind::HandleReleased { .. }
        )),
        "old execution must never write handle events"
    );
}

#[test]
fn detach_with_execution_id_at_limit_returns_limit_reached() {
    let exec_over_limit = 1u64 << 32;
    let mut engine = ReplayEngine::new(
        TEST_INSTANCE.to_string(),
        exec_over_limit,
        vec![started_event_040(1, exec_over_limit)],
    );
    let result = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            let err = ctx
                .schedule_sub_orchestration("Child", "in")
                .detach_handle()
                .expect_err("exec >= 2^32 must hit LimitReached");
            assert_eq!(err, DurableHandleError::NotDetachable(NotDetachable::LimitReached));
            Ok("limit-ok".to_string())
        }),
    );
    assert_completed(&result, "limit-ok");
    assert!(engine.history_delta().is_empty());
    assert!(engine.pending_actions().is_empty());
}

// ============================================================================
// H25, H26, H27: Reply routing, unmatched drops, and single settle
// ============================================================================

#[test]
fn handles_same_event_id_two_executions_both_outcomes_arrive() {
    // Note: In p3a (before p3b rollover carry), this test constructs an execution-2 history
    // containing both an execution-1 handle and an execution-2 handle plus an ordinary timer
    // at event_id=2 to prove reply routing matches by handle id, never by local event number.
    // Part p3b extends this with end-to-end rollover carry across E1 and E2.
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let h2 = handle_id_for(TEST_INSTANCE, TEST_SEED, 2, 1);
    let history = vec![
        started_event_040(1, 2),
        timer_created(2, 1000),
        owned_sub_orch_scheduled(3, 2, "Work", "one", &h1),
        owned_sub_orch_scheduled(4, 2, "Work", "two", &h2),
    ];

    let mut engine = ReplayEngine::new(TEST_INSTANCE.to_string(), 2, history);
    let (pe1, pid1) = encode_wire(TEST_SEED, 1, 1);
    let (pe2, pid2) = encode_wire(TEST_SEED, 2, 1);
    engine.prep_completions(vec![
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe1,
            parent_id: pid1,
            result: "out-e1".to_string(),
        },
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe2,
            parent_id: pid2,
            result: "out-e2".to_string(),
        },
    ]);

    let settled: Vec<(&str, &str)> = engine
        .history_delta()
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::HandleSettled {
                handle,
                outcome: HandleOutcome::Completed { result },
            } => Some((handle.as_str(), result.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(settled, vec![(h1.as_str(), "out-e1"), (h2.as_str(), "out-e2")]);
    assert_eq!(engine.unmatched_handle_replies(), 0);
}

#[test]
fn handle_reply_and_ordinary_reply_never_cross() {
    // Event 2 is an owned child; event 3 is an ordinary child.
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Owned", "in", &h1),
        sub_orch_scheduled(3, "Ordinary", "sub::3", "in"),
    ];
    let mut engine = create_engine(history);

    // 1. An ordinary reply pointing at event_id=2 (the owned child's start) must be dropped
    // without failing the owner or settling the handle.
    // 2. A handle reply for a non-existent handle at position 3 must be dropped without
    // completing the ordinary child at event_id=3.
    let (pe_unknown, pid_unknown) = encode_wire(TEST_SEED, 1, 3);
    engine.prep_completions(vec![
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: 1,
            parent_id: 2,
            result: "wrong-ordinary-reply".to_string(),
        },
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe_unknown,
            parent_id: pid_unknown,
            result: "wrong-handle-reply".to_string(),
        },
    ]);

    assert!(
        engine.history_delta().is_empty(),
        "neither crossing reply may emit a completion/settle event: {:?}",
        engine.history_delta()
    );
    assert_eq!(engine.unmatched_handle_replies(), 1);

    // Owner must remain healthy (no abort_error / nondeterminism) when executing next turn.
    let result = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            let h = ctx.schedule_sub_orchestration("Owned", "in").detach_handle()?;
            let ord = ctx.schedule_sub_orchestration("Ordinary", "in");
            let _ = ctx.select2(ctx.wait_on(&h), ord).await;
            Ok("done".to_string())
        }),
    );
    assert_continue(&result);
}

#[test]
fn late_reply_of_released_child_never_settles_a_later_child() {
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let h2 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 2);
    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "first", &h1),
        handle_released(3, 1, &h1, HandleReleaseReason::Explicit),
        owned_sub_orch_scheduled(4, 1, "Child", "second", &h2),
    ];
    let mut engine = create_engine(history);

    // Late reply for h1 (pos 1) arrives while h2 (pos 2) is running.
    let (pe1, pid1) = encode_wire(TEST_SEED, 1, 1);
    let (pe2, pid2) = encode_wire(TEST_SEED, 1, 2);
    engine.prep_completions(vec![
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe1,
            parent_id: pid1,
            result: "late-h1".to_string(),
        },
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe2,
            parent_id: pid2,
            result: "real-h2".to_string(),
        },
    ]);

    assert_eq!(engine.unmatched_handle_replies(), 1);
    let settled: Vec<(&str, &str)> = engine
        .history_delta()
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::HandleSettled {
                handle,
                outcome: HandleOutcome::Completed { result },
            } => Some((handle.as_str(), result.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(settled, vec![(h2.as_str(), "real-h2")]);
}

#[test]
fn unmatched_handle_reply_is_dropped_and_counted() {
    use std::sync::Mutex;
    use tracing::{Dispatch, Level, Subscriber, dispatcher};
    use tracing_subscriber::filter::LevelFilter;
    use tracing_subscriber::layer::{Context as LayerContext, Layer};
    use tracing_subscriber::prelude::*;

    struct LogCap(Arc<Mutex<Vec<(Level, String)>>>);
    struct MsgVis(String);
    impl tracing::field::Visit for MsgVis {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if field.name() == "message" {
                self.0 = value.to_string();
            }
        }
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = format!("{value:?}");
            }
        }
    }
    impl<S: Subscriber> Layer<S> for LogCap {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: LayerContext<'_, S>) {
            let mut v = MsgVis(String::new());
            event.record(&mut v);
            self.0.lock().unwrap().push((*event.metadata().level(), v.0));
        }
    }

    let logs = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry()
        .with(LogCap(Arc::clone(&logs)))
        .with(LevelFilter::DEBUG);
    let _guard = dispatcher::set_default(&Dispatch::new(subscriber));

    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
        handle_released(3, 1, &h1, HandleReleaseReason::Explicit),
    ];
    let mut engine = create_engine(history);

    let (pe_rel, pid_rel) = encode_wire(TEST_SEED, 1, 1);
    let (pe_miss, pid_miss) = encode_wire(TEST_SEED, 1, 9);
    engine.prep_completions(vec![
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe_rel,
            parent_id: pid_rel,
            result: "after-release".to_string(),
        },
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe_miss,
            parent_id: pid_miss,
            result: "never-existed".to_string(),
        },
    ]);

    assert!(engine.history_delta().is_empty());
    assert_eq!(engine.unmatched_handle_replies(), 2);

    let captured = logs.lock().unwrap();
    assert!(
        captured
            .iter()
            .any(|(lvl, msg)| *lvl == Level::DEBUG && msg.contains("released in this execution")),
        "released-handle unmatched reply must log at DEBUG: {captured:?}"
    );
    assert!(
        captured
            .iter()
            .any(|(lvl, msg)| *lvl == Level::WARN && msg.contains("dropping unmatched handle reply")),
        "missing-handle unmatched reply must log at WARN: {captured:?}"
    );
    drop(captured);

    // Owner still runs cleanly (rule H26: unmatched reply never fails the owner).
    let result = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
            ctx.release_handle(&h)?;
            Ok("still-alive".to_string())
        }),
    );
    assert_completed(&result, "still-alive");
}

#[test]
fn reply_from_earlier_owner_lifetime_is_dropped() {
    let current_seed = TEST_SEED;
    let old_lifetime_seed = TEST_SEED ^ 0x00ff_00ff_00ff_00ff;
    let h_current = handle_id_for(TEST_INSTANCE, current_seed, 1, 1);
    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "in", &h_current),
    ];
    let mut engine = create_engine(history);

    let (pe_old, pid_old) = encode_wire(old_lifetime_seed, 1, 1);
    engine.prep_completions(vec![WorkItem::SubOrchCompleted {
        parent_instance: TEST_INSTANCE.to_string(),
        parent_execution_id: pe_old,
        parent_id: pid_old,
        result: "from-old-lifetime".to_string(),
    }]);

    assert!(engine.history_delta().is_empty());
    assert_eq!(engine.unmatched_handle_replies(), 1);
}

#[test]
fn handle_reply_in_old_execution_is_dropped() {
    // Execution started on 0.3.0 has no handle records; a handle reply is dropped without failing the owner.
    let history = vec![started_event_with_version(1, "0.3.0"), timer_created(2, 1000)];
    let mut engine = create_engine(history);
    let (pe, pid) = encode_wire(TEST_SEED, 1, 1);
    engine.prep_completions(vec![WorkItem::SubOrchCompleted {
        parent_instance: TEST_INSTANCE.to_string(),
        parent_execution_id: pe,
        parent_id: pid,
        result: "stale-handle".to_string(),
    }]);
    assert!(engine.history_delta().is_empty());
    assert_eq!(engine.unmatched_handle_replies(), 1);

    let result = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            ctx.schedule_timer(Duration::from_secs(1)).await;
            Ok("ok".to_string())
        }),
    );
    assert_continue(&result);
}

#[test]
fn handle_reply_is_tested_before_execution_and_kind() {
    // Even with NO handle records in history and with a parent_execution_id != current execution_id
    // AND with an ordinary activity/timer at event_id=2, a SubOrchCompleted with parent_id >= 2^52
    // is handled as an unmatched handle reply (dropped + counted) and NEVER triggers a schedule-kind
    // nondeterminism error.
    let history = vec![started_event_040(1, 1), activity_scheduled(2, "Act", "in")];
    let mut engine = create_engine(history);
    let (pe, pid) = encode_wire(TEST_SEED, 1, 2);
    engine.prep_completions(vec![WorkItem::SubOrchCompleted {
        parent_instance: TEST_INSTANCE.to_string(),
        parent_execution_id: pe,
        parent_id: pid,
        result: "unmatched".to_string(),
    }]);

    assert!(engine.history_delta().is_empty());
    assert_eq!(engine.unmatched_handle_replies(), 1);

    let result = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            let _ = ctx.schedule_activity("Act", "in").await;
            Ok("ok".to_string())
        }),
    );
    assert_continue(&result);
}

#[test]
fn handle_reply_with_numbers_out_of_range_is_dropped() {
    let history = vec![started_event_040(1, 1), timer_created(2, 1000)];
    let mut engine = create_engine(history);

    let out_of_range = vec![
        // parent_id >= 2^53
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: TEST_SEED,
            parent_id: WIRE_LIMIT,
            result: "a".to_string(),
        },
        // execution == 0
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: TEST_SEED,
            parent_id: WIRE_BASE + 1,
            result: "b".to_string(),
        },
        // position == 0
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: TEST_SEED,
            parent_id: WIRE_BASE + (1u64 << EXEC_SHIFT),
            result: "c".to_string(),
        },
        // seed below 2^62
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: 1,
            parent_id: WIRE_BASE + (1u64 << EXEC_SHIFT) + 1,
            result: "d".to_string(),
        },
        // seed >= 2^63
        WorkItem::SubOrchFailed {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: 1u64 << 63,
            parent_id: WIRE_BASE + (1u64 << EXEC_SHIFT) + 1,
            details: ErrorDetails::Infrastructure {
                operation: "op".to_string(),
                message: "sys".to_string(),
                retryable: false,
            },
        },
    ];

    engine.prep_completions(out_of_range);
    assert!(engine.history_delta().is_empty());
    assert_eq!(engine.unmatched_handle_replies(), 5);

    let result = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            ctx.schedule_timer(Duration::from_secs(1)).await;
            Ok("ok".to_string())
        }),
    );
    assert_continue(&result);
}

#[test]
fn terminal_child_second_reply_overwrites_first_outcome() {
    // Rule H27: first reply wins; a second reply (even with opposite success/failure class)
    // is dropped and never overwrites the first outcome or fails the owner.
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
    ];
    let mut engine = create_engine(history);
    let (pe, pid) = encode_wire(TEST_SEED, 1, 1);

    // Same-batch duplicate: first is Completed("first"), second is Failed.
    engine.prep_completions(vec![
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe,
            parent_id: pid,
            result: "first".to_string(),
        },
        WorkItem::SubOrchFailed {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe,
            parent_id: pid,
            details: ErrorDetails::Application {
                kind: AppErrorKind::OrchestrationFailed,
                message: "second-failure".to_string(),
                retryable: false,
            },
        },
    ]);

    assert_eq!(engine.history_delta().len(), 1);
    assert_eq!(
        engine.history_delta()[0].kind,
        EventKind::HandleSettled {
            handle: h1.clone(),
            outcome: HandleOutcome::Completed {
                result: "first".to_string(),
            },
        }
    );

    // Also test cross-turn duplicate when HandleSettled is already in baseline history.
    let history_with_settled = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
        handle_settled_ok(3, 1, &h1, "first"),
    ];
    let mut engine2 = create_engine(history_with_settled);
    engine2.prep_completions(vec![WorkItem::SubOrchCompleted {
        parent_instance: TEST_INSTANCE.to_string(),
        parent_execution_id: pe,
        parent_id: pid,
        result: "second-different".to_string(),
    }]);
    assert!(engine2.history_delta().is_empty());

    let result = execute(
        &mut engine2,
        fn_handler(|ctx, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
            let out = ctx.wait_on(&h).await?.take()?;
            Ok(out)
        }),
    );
    assert_completed(&result, "first");
}

// ============================================================================
// H28, H29: Replay of handle commands with unchanged and changed code
// ============================================================================

#[test]
fn replay_select_wait_release_returns_same_values() {
    // Rules H8, H28, H30: Branch 1 waits on h; Branch 2 releases h.
    // On both the live turn and a replay turn, Branch 1 observes Err(Unknown) at the same poll.
    let handler = fn_handler(|ctx, _| async move {
        let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
        ctx.schedule_timer(Duration::from_secs(1)).await;
        let waiter = async { ctx.wait_on(&h).await };
        let releaser = async { ctx.release_handle(&h) };
        let (waited, released) = ctx.join2(waiter, releaser).await;
        assert_eq!(released, Ok(()));
        let wait_tag = match waited {
            Err(DurableHandleError::Unknown) => "unknown",
            Ok(_) => "unexpected-claim",
            Err(_) => "other-err",
        };
        // Park on a second timer so we can replay the committed HandleReleased on turn 3.
        ctx.schedule_timer(Duration::from_secs(2)).await;
        Ok(format!("waited={wait_tag}"))
    });

    // Turn 1: detach + timer 1.
    let mut e1 = create_engine(vec![started_event_040(1, 1)]);
    let r1 = execute(&mut e1, handler.clone());
    assert_continue(&r1);
    let h1 = e1.final_history();

    // Turn 2: timer 1 fires -> join2(wait, release) runs live, records HandleReleased + timer 2.
    let mut e2 = create_engine(h1);
    e2.prep_completions(vec![timer_fired_msg(3, 1000)]);
    let r2 = execute(&mut e2, handler.clone());
    assert_continue(&r2);
    assert!(e2.history_delta().iter().any(|e| matches!(
        e.kind,
        EventKind::HandleReleased {
            reason: HandleReleaseReason::Explicit,
            ..
        }
    )));
    let h2 = e2.final_history();

    // Turn 3: timer 2 fires -> replays HandleReleased under GroupBoundary poll rule, gets same value.
    let timer2_id = h2
        .iter()
        .rev()
        .find(|e| matches!(e.kind, EventKind::TimerCreated { .. }))
        .expect("timer 2")
        .event_id();
    let mut e3 = create_engine(h2);
    e3.prep_completions(vec![timer_fired_msg(timer2_id, 2000)]);
    let r3 = execute(&mut e3, handler);
    assert_completed(&r3, "waited=unknown");
}

#[test]
fn removed_release_fails_replay_and_moved_wait_does_not() {
    // Turn 1 + 2: detach h, wait timer 1, wait_on(&h) in a lost select or drop, release_handle(&h), wait timer 2.
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
        timer_created(3, 1000),
        timer_fired(4, 3, 1000),
        handle_released(5, 1, &h1, HandleReleaseReason::Explicit),
        timer_created(6, 2000),
    ];

    // 1. Removing release_handle(&h) fails replay with nondeterminism.
    let mut e_removed = create_engine(history.clone());
    e_removed.prep_completions(vec![timer_fired_msg(6, 2000)]);
    let r_removed = execute(
        &mut e_removed,
        fn_handler(|ctx, _| async move {
            let _h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
            ctx.schedule_timer(Duration::from_secs(1)).await;
            // release_handle removed!
            ctx.schedule_timer(Duration::from_secs(2)).await;
            Ok("should-fail".to_string())
        }),
    );
    assert_nondeterminism(&r_removed);

    // 2. Moving a dropped wait (wait writes no history, rule H29 / RD-3) does NOT fail replay.
    let mut e_moved = create_engine(history);
    e_moved.prep_completions(vec![timer_fired_msg(6, 2000)]);
    let r_moved = execute(
        &mut e_moved,
        fn_handler(|ctx, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
            // Added/moved wait raced with timer 1.
            let _ = ctx
                .select2(ctx.wait_on(&h), ctx.schedule_timer(Duration::from_secs(1)))
                .await;
            // Extra unawaited wait dropped before release.
            let _dropped = ctx.wait_on(&h);
            ctx.release_handle(&h)?;
            ctx.schedule_timer(Duration::from_secs(2)).await;
            Ok("moved-wait-ok".to_string())
        }),
    );
    assert_completed(&r_moved, "moved-wait-ok");
}

#[test]
fn changed_detach_take_or_cancel_fails_replay() {
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let h2 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 2);

    // Case A: Detach removed (history has handle: Some(h1), code schedules ordinary child).
    {
        let history = vec![
            started_event_040(1, 1),
            owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
        ];
        let mut engine = create_engine(history);
        let result = execute(
            &mut engine,
            fn_handler(|ctx, _| async move {
                let _ = ctx.schedule_sub_orchestration("Child", "in").await;
                Ok("bad".to_string())
            }),
        );
        assert_nondeterminism(&result);
    }

    // Case B: Detach added (history has ordinary SubOrchestrationScheduled handle: None, code detaches).
    {
        let history = vec![started_event_040(1, 1), sub_orch_scheduled(2, "Child", "sub::2", "in")];
        let mut engine = create_engine(history);
        let result = execute(
            &mut engine,
            fn_handler(|ctx, _| async move {
                let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
                let _ = ctx.wait_on(&h).await;
                Ok("bad".to_string())
            }),
        );
        assert_nondeterminism(&result);
    }

    // Case C: Cancel changed to name a different handle (h2 instead of h1).
    {
        let history = vec![
            started_event_040(1, 1),
            owned_sub_orch_scheduled(2, 1, "Child", "a", &h1),
            owned_sub_orch_scheduled(3, 1, "Child", "b", &h2),
            handle_cancel_requested(4, 1, &h1, "reason-1"),
        ];
        let mut engine = create_engine(history);
        let result = execute(
            &mut engine,
            fn_handler(|ctx, _| async move {
                let _a = ctx.schedule_sub_orchestration("Child", "a").detach_handle()?;
                let b = ctx.schedule_sub_orchestration("Child", "b").detach_handle()?;
                ctx.cancel_handle(&b, "reason-1")?;
                let _ = ctx.wait_on(&b).await;
                Ok("bad".to_string())
            }),
        );
        assert_nondeterminism(&result);
    }

    // Case D: Take (HandleReleased reason: Read) changed to release_handle (reason: Explicit).
    {
        let history = vec![
            started_event_040(1, 1),
            owned_sub_orch_scheduled(2, 1, "Child", "a", &h1),
            handle_settled_ok(3, 1, &h1, "val"),
            handle_released(4, 1, &h1, HandleReleaseReason::Read),
            timer_created(5, 1000),
        ];
        let mut engine = create_engine(history);
        let result = execute(
            &mut engine,
            fn_handler(|ctx, _| async move {
                let h = ctx.schedule_sub_orchestration("Child", "a").detach_handle()?;
                let _claim = ctx.wait_on(&h).await?;
                // Changed from claim.take() to release_handle(&h)
                ctx.release_handle(&h)?;
                ctx.schedule_timer(Duration::from_secs(1)).await;
                Ok("bad".to_string())
            }),
        );
        assert_nondeterminism(&result);
    }

    // Control: Changing only the cancel reason text is allowed (03-runtime-design.md §9.1).
    {
        let history = vec![
            started_event_040(1, 1),
            owned_sub_orch_scheduled(2, 1, "Child", "a", &h1),
            handle_cancel_requested(3, 1, &h1, "old-reason"),
            timer_created(4, 1000),
        ];
        let mut engine = create_engine(history);
        engine.prep_completions(vec![timer_fired_msg(4, 1000)]);
        let result = execute(
            &mut engine,
            fn_handler(|ctx, _| async move {
                let h = ctx.schedule_sub_orchestration("Child", "a").detach_handle()?;
                ctx.cancel_handle(&h, "different-reason-text")?;
                ctx.schedule_timer(Duration::from_secs(1)).await;
                Ok("reason-ignored-ok".to_string())
            }),
        );
        assert_completed(&result, "reason-ignored-ok");
    }
}

#[test]
fn early_return_with_unmatched_commands_fails_replay() {
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);

    // Case 1: Persisted history has an owned SubOrchestrationScheduled, code returns immediately.
    {
        let history = vec![
            started_event_040(1, 1),
            owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
        ];
        let mut engine = create_engine(history);
        let result = execute(&mut engine, ImmediateHandler::ok("early"));
        assert_nondeterminism(&result);
    }

    // Case 2: Persisted history has HandleReleased after TimerFired, code skips release and returns early.
    {
        let history = vec![
            started_event_040(1, 1),
            owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
            timer_created(3, 1000),
            timer_fired(4, 3, 1000),
            handle_released(5, 1, &h1, HandleReleaseReason::Explicit),
            timer_created(6, 2000),
        ];
        let mut engine = create_engine(history);
        let result = execute(
            &mut engine,
            fn_handler(|ctx, _| async move {
                let _h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
                ctx.schedule_timer(Duration::from_secs(1)).await;
                Ok("returned-before-release".to_string())
            }),
        );
        assert_nondeterminism(&result);
    }

    // Control: Unchanged code that emits HandleReleased(Read) right before returning matches cleanly
    // without nondeterminism and without duplicating HandleReleased in history_delta.
    {
        let history = vec![
            started_event_040(1, 1),
            owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
            handle_settled_ok(3, 1, &h1, "ok-val"),
            handle_released(4, 1, &h1, HandleReleaseReason::Read),
        ];
        let mut engine = create_engine(history);
        let result = execute(
            &mut engine,
            fn_handler(|ctx, _| async move {
                let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
                let val = ctx.wait_on(&h).await?.take()?;
                Ok(val)
            }),
        );
        assert_completed(&result, "ok-val");
        assert!(
            engine.history_delta().is_empty(),
            "matched HandleReleased must not be duplicated in delta: {:?}",
            engine.history_delta()
        );
    }
}

#[test]
fn early_return_ordinary_and_pre_040_keep_todays_behavior() {
    // Rule H34 / G10: early-return handle reconciliation must NEVER alter ordinary or pre-0.4.0
    // executions that have no recorded handle commands.
    for ver in ["0.3.0", "0.4.0"] {
        // 1. Mismatched leftover ordinary activity on early return still completes cleanly (today's behavior).
        let history = vec![started_event_with_version(1, ver), activity_scheduled(2, "A", "x")];
        let mut engine = create_engine(history);
        let result = execute(
            &mut engine,
            fn_handler(|ctx, _| async move {
                drop(ctx.schedule_activity("B", "y"));
                Ok("done".to_string())
            }),
        );
        assert_completed(&result, "done");

        // 2. Matching leftover ordinary activity on early return keeps today's delta (re-emits as base did).
        let history2 = vec![started_event_with_version(1, ver), activity_scheduled(2, "A", "x")];
        let mut engine2 = create_engine(history2);
        let result2 = execute(
            &mut engine2,
            fn_handler(|ctx, _| async move {
                drop(ctx.schedule_activity("A", "x"));
                Ok("done".to_string())
            }),
        );
        assert_completed(&result2, "done");
        assert!(
            engine2
                .history_delta()
                .iter()
                .any(|e| matches!(&e.kind, EventKind::ActivityScheduled { name, .. } if name == "A")),
            "version {ver} ordinary early return must preserve base history_delta"
        );
    }
}

#[test]
fn moved_detach_inside_poll_writes_same_history() {
    // 03-runtime-design.md §9.1: schedule A, schedule B; whether A is detached before B is scheduled
    // or after B is scheduled (inside the same poll), both write the exact same history because
    // detach rewrites the pending action in place at its schedule position.
    let mut e1 = create_engine(vec![started_event_040(1, 1)]);
    let r1 = execute(
        &mut e1,
        fn_handler(|ctx, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "a").detach_handle()?;
            let t = ctx.schedule_timer(Duration::from_secs(1));
            let _ = ctx.select2(ctx.wait_on(&h), t).await;
            Ok("done".to_string())
        }),
    );
    assert_continue(&r1);
    let hist1 = e1.final_history();

    // Replay hist1 with detach moved AFTER schedule_timer (still inside the same poll).
    let mut e2 = create_engine(hist1.clone());
    e2.prep_completions(vec![timer_fired_msg(3, 1000)]);
    let r2 = execute(
        &mut e2,
        fn_handler(|ctx, _| async move {
            let fut = ctx.schedule_sub_orchestration("Child", "a");
            let t = ctx.schedule_timer(Duration::from_secs(1));
            let h = fut.detach_handle()?;
            match ctx.select2(ctx.wait_on(&h), t).await {
                Either2::First(c) => Ok(c?.take()?),
                Either2::Second(()) => Ok("timer-won".to_string()),
            }
        }),
    );
    assert_completed(&r2, "timer-won");
}

#[test]
fn early_wait_sees_no_later_event_of_the_history() {
    // Rule H28 & 03-runtime-design.md §6: Code view applies HandleSettled ONLY when replay
    // reaches it. A non-blocking check (`select2(wait_on(&h), ready(()))`) before HandleSettled
    // MUST still see Running (ready(()) wins), even though HandleSettled exists later in history.
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
        timer_created(3, 1000),
        timer_fired(4, 3, 1000),
        handle_settled_ok(5, 1, &h1, "later-value"),
    ];
    let mut engine = create_engine(history);
    let result = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
            // Non-blocking probe BEFORE HandleSettled (#5) is reached in replay.
            let early_seen = match ctx.select2(ctx.wait_on(&h), std::future::ready(())).await {
                Either2::First(_) => "saw-early",
                Either2::Second(()) => "not-yet",
            };
            ctx.schedule_timer(Duration::from_secs(1)).await;
            // After #5 HandleSettled is applied, wait_on succeeds.
            let val = ctx.wait_on(&h).await?.take()?;
            Ok(format!("{early_seen}:{val}"))
        }),
    );
    assert_completed(&result, "not-yet:later-value");
}

// ============================================================================
// H11: Owned child system error is data, not parent abort
// ============================================================================

#[test]
fn owned_child_system_failure_does_not_end_parked_owner() {
    let h1 = handle_id_for(TEST_INSTANCE, TEST_SEED, 1, 1);
    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "in", &h1),
        timer_created(3, 1000),
    ];
    let mut engine = create_engine(history);
    let (pe, pid) = encode_wire(TEST_SEED, 1, 1);

    // Deliver a Configuration/Nondeterminism system error for the owned child.
    // For an ordinary child this would set abort_error and immediately fail the parked parent.
    let sys_err = ErrorDetails::Configuration {
        kind: ConfigErrorKind::Nondeterminism,
        resource: "Child".to_string(),
        message: Some("child nondeterminism".to_string()),
    };
    engine.prep_completions(vec![WorkItem::SubOrchFailed {
        parent_instance: TEST_INSTANCE.to_string(),
        parent_execution_id: pe,
        parent_id: pid,
        details: sys_err.clone(),
    }]);

    // Parent stays parked on the timer (does NOT abort!).
    let r1 = execute(
        &mut engine,
        fn_handler(|ctx, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
            ctx.schedule_timer(Duration::from_secs(1)).await;
            match ctx.wait_on(&h).await?.take() {
                Ok(v) => Ok(format!("ok:{v}")),
                Err(DurableHandleError::Failed(details)) => Ok(format!("handled:{}", details.display_message())),
                Err(other) => Err(other.into()),
            }
        }),
    );
    assert_continue(&r1);

    // Next turn: timer fires, owner reads the system error as data and completes cleanly!
    let mut engine2 = create_engine(engine.final_history());
    engine2.prep_completions(vec![timer_fired_msg(3, 1000)]);
    let r2 = execute(
        &mut engine2,
        fn_handler(|ctx, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
            ctx.schedule_timer(Duration::from_secs(1)).await;
            match ctx.wait_on(&h).await?.take() {
                Ok(v) => Ok(format!("ok:{v}")),
                Err(DurableHandleError::Failed(details)) => Ok(format!("handled:{}", details.display_message())),
                Err(other) => Err(other.into()),
            }
        }),
    );
    assert_completed(&r2, &format!("handled:{}", sys_err.display_message()));
}

/// Kind isolation + unmatched activity reply rules (H25-H27, H39):
/// - Marked activity reply never settles a child record.
/// - Unmarked activity reply targeting an owned ActivityScheduled is dropped (never settles or fails).
/// - Stale lifetime / wrong schedule_id / wrong owner activity replies are dropped and counted under activity.
#[test]
fn activity_and_child_replies_never_cross() {
    let h_sub = format!("{TEST_INSTANCE}::sub::h{TEST_SEED:016x}_1_1");
    let h_act = format!("{TEST_INSTANCE}::act::h{TEST_SEED:016x}_1_2");
    let h_act_stale_seed = format!("{TEST_INSTANCE}::act::h{:016x}_1_2", TEST_SEED ^ 1);

    let history = vec![
        started_event_040(1, 1),
        owned_sub_orch_scheduled(2, 1, "Child", "c", &h_sub),
        Event::with_event_id(
            3,
            TEST_INSTANCE,
            1,
            None,
            EventKind::ActivityScheduled {
                name: "Export".to_string(),
                input: "a".to_string(),
                session_id: None,
                tag: None,
                handle: Some(h_act.clone()),
            },
        ),
    ];

    let mut engine = create_engine(history);
    engine.prep_completions(vec![
        // 1. Marked activity reply carrying the child's handle id -> unmatched activity reply.
        WorkItem::ActivityCompleted {
            instance: TEST_INSTANCE.to_string(),
            execution_id: 1,
            id: 2,
            result: "wrong-kind".to_string(),
            handle: Some(h_sub.clone()),
        },
        // 2. Unmarked ordinary activity reply targeting owned ActivityScheduled event 3 -> dropped.
        WorkItem::ActivityCompleted {
            instance: TEST_INSTANCE.to_string(),
            execution_id: 1,
            id: 3,
            result: "unmarked".to_string(),
            handle: None,
        },
        // 3. Stale lifetime seed with same (execution_id=1, id=3) -> dropped & counted.
        WorkItem::ActivityCompleted {
            instance: TEST_INSTANCE.to_string(),
            execution_id: 1,
            id: 3,
            result: "stale-seed".to_string(),
            handle: Some(h_act_stale_seed),
        },
        // 4. Right handle id but wrong schedule_id (id=99 instead of 3) -> dropped & counted.
        WorkItem::ActivityCompleted {
            instance: TEST_INSTANCE.to_string(),
            execution_id: 1,
            id: 99,
            result: "wrong-sched".to_string(),
            handle: Some(h_act.clone()),
        },
        // 5. Exact matching activity reply -> settles h_act once.
        WorkItem::ActivityCompleted {
            instance: TEST_INSTANCE.to_string(),
            execution_id: 1,
            id: 3,
            result: "real-act".to_string(),
            handle: Some(h_act.clone()),
        },
        // 6. Duplicate marked reply with different payload -> ignored (first reply wins, H27).
        WorkItem::ActivityCompleted {
            instance: TEST_INSTANCE.to_string(),
            execution_id: 1,
            id: 3,
            result: "duplicate-overwrite".to_string(),
            handle: Some(h_act.clone()),
        },
    ]);

    assert_eq!(engine.unmatched_activity_replies(), 3);
    assert_eq!(engine.unmatched_handle_replies(), 0);
    let settled: Vec<_> = engine
        .history_delta()
        .iter()
        .filter(|e| matches!(e.kind, EventKind::HandleSettled { .. }))
        .collect();
    assert_eq!(settled.len(), 1);
    assert!(matches!(
        &settled[0].kind,
        EventKind::HandleSettled {
            handle,
            outcome: HandleOutcome::Completed { result }
        } if handle == &h_act && result == "real-act"
    ));
}

/// Rule H45 & WaitAnyReplay.tla (AnyWitness / AnyLookahead):
/// Two replies arrive in ONE batch (`S:A` before `S:C`) for input `[C, A, A]`.
/// Because replay delivers one event at a time to the code view without batch lookahead,
/// poll after `S:A` sees only `A` settled and selects index 1 (first occurrence of `A`),
/// NOT index 0 (`C`, which settles later in the same batch). Replaying the full history
/// picks index 1 identically.
#[test]
fn wait_on_any_replays_same_first_poll_winner_with_two_replies_in_one_batch() {
    let h_c = format!("{TEST_INSTANCE}::sub::h{TEST_SEED:016x}_1_1");
    let h_a = format!("{TEST_INSTANCE}::act::h{TEST_SEED:016x}_1_2");

    let mut started = Event::with_event_id(
        1,
        TEST_INSTANCE,
        2,
        None,
        EventKind::OrchestrationStarted {
            name: "TestOrch".to_string(),
            version: "1.0.0".to_string(),
            input: String::new(),
            parent_instance: None,
            parent_id: None,
            parent_execution_id: None,
            carry_forward_events: None,
            initial_custom_status: None,
            carried_handles: Some(vec![
                duroxide::CarriedHandle {
                    id: h_c.clone(),
                    kind: duroxide::HandleKind::SubOrchestration,
                    schedule_id: None,
                    state: duroxide::CarriedState::Running,
                },
                duroxide::CarriedHandle {
                    id: h_a.clone(),
                    kind: duroxide::HandleKind::Activity,
                    schedule_id: Some(7),
                    state: duroxide::CarriedState::Running,
                },
            ]),
            owned_activities_unsupported: None,
        },
    );
    started.duroxide_version = "0.4.0".to_string();

    let make_handler = || {
        let hc: duroxide::DurableHandle = serde_json::from_str(&format!(r#"{{"id":"{h_c}"}}"#)).unwrap();
        let ha: duroxide::DurableHandle = serde_json::from_str(&format!(r#"{{"id":"{h_a}"}}"#)).unwrap();
        fn_handler(move |ctx, _| {
            let hc = hc.clone();
            let ha = ha.clone();
            async move {
                let (idx, claim) = ctx.wait_on_any(&[hc.clone(), ha.clone(), ha.clone()]).await?;
                let taken = claim.take()?;
                Ok(format!("idx={idx}:{taken}"))
            }
        })
    };

    // Turn 1: deliver activity reply FIRST, then child reply SECOND in the SAME batch!
    let mut engine1 =
        duroxide::runtime::replay_engine::ReplayEngine::new(TEST_INSTANCE.to_string(), 2, vec![started.clone()]);
    let (pe, pid) = encode_wire(TEST_SEED, 1, 1);
    engine1.prep_completions(vec![
        WorkItem::ActivityCompleted {
            instance: TEST_INSTANCE.to_string(),
            execution_id: 1,
            id: 7,
            result: "act-first".to_string(),
            handle: Some(h_a.clone()),
        },
        WorkItem::SubOrchCompleted {
            parent_instance: TEST_INSTANCE.to_string(),
            parent_execution_id: pe,
            parent_id: pid,
            result: "child-second".to_string(),
        },
    ]);
    let r1 = execute(&mut engine1, make_handler());
    assert_completed(&r1, "idx=1:act-first");

    // Turn 2: full replay from persisted history must select the exact same winner (index 1)
    // and match `HandleReleased { handle: h_a, reason: Read }` without nondeterminism!
    let mut full_hist = engine1.final_history();
    // Strip terminal event if any (none appended by ReplayEngine directly) and replay from scratch.
    full_hist.retain(|e| !matches!(e.kind, EventKind::OrchestrationCompleted { .. }));
    let mut engine2 = duroxide::runtime::replay_engine::ReplayEngine::new(TEST_INSTANCE.to_string(), 2, full_hist);
    let r2 = execute(&mut engine2, make_handler());
    assert_completed(&r2, "idx=1:act-first");
}

/// Blocker #1 / H29 / HandleReplay.tla EarlyReconcile:
/// Returning early while a persisted marked `ActivityScheduled { handle: Some(_) }` remains
/// unmatched must fail replay with a nondeterminism error (matching child handle behavior).
#[test]
fn early_return_with_unmatched_owned_activity_fails_replay() {
    let h_act = format!("{TEST_INSTANCE}::act::h{TEST_SEED:016x}_1_1");
    let history = vec![
        started_event_040(1, 1),
        Event::with_event_id(
            2,
            TEST_INSTANCE,
            1,
            None,
            EventKind::ActivityScheduled {
                name: "Export".to_string(),
                input: "42".to_string(),
                session_id: None,
                tag: None,
                handle: Some(h_act),
            },
        ),
    ];

    // Changed code returns immediately without emitting the recorded activity detach.
    let mut engine = create_engine(history.clone());
    let r = execute(
        &mut engine,
        fn_handler(|_ctx, _| async move { Ok("early".to_string()) }),
    );
    assert_nondeterminism(&r);

    // Changed code emits an ordinary (non-detached) activity and returns early -> mismatch.
    let mut engine2 = create_engine(history);
    let r2 = execute(
        &mut engine2,
        fn_handler(|ctx, _| async move {
            drop(ctx.schedule_activity("Export", "42"));
            Ok("early-ordinary".to_string())
        }),
    );
    assert_nondeterminism(&r2);
}

/// Rule H29 / 03-runtime-design §9.1:
/// Changing an owned activity's detach mark, name, input, session, or tag on replay fails
/// with a nondeterminism error.
#[test]
fn changed_owned_activity_schedule_fails_replay() {
    let h_act = format!("{TEST_INSTANCE}::act::h{TEST_SEED:016x}_1_1");
    let history = vec![
        started_event_040(1, 1),
        Event::with_event_id(
            2,
            TEST_INSTANCE,
            1,
            None,
            EventKind::ActivityScheduled {
                name: "Export".to_string(),
                input: "42".to_string(),
                session_id: Some("s1".to_string()),
                tag: Some("gpu".to_string()),
                handle: Some(h_act),
            },
        ),
        timer_created(3, 1000),
    ];

    // 1. Removed detach (ordinary schedule instead of owned) -> nondeterminism.
    let mut e1 = create_engine(history.clone());
    let r1 = execute(
        &mut e1,
        fn_handler(|ctx, _| async move {
            let _f = ctx.schedule_activity_on_session("Export", "42", "s1").with_tag("gpu");
            ctx.schedule_timer(Duration::from_secs(1)).await;
            Ok("x".to_string())
        }),
    );
    assert_nondeterminism(&r1);

    // 2. Changed tag -> nondeterminism.
    let mut e2 = create_engine(history.clone());
    let r2 = execute(
        &mut e2,
        fn_handler(|ctx, _| async move {
            let _h = ctx
                .schedule_activity_on_session("Export", "42", "s1")
                .with_tag("cpu")
                .detach_handle()?;
            ctx.schedule_timer(Duration::from_secs(1)).await;
            Ok("x".to_string())
        }),
    );
    assert_nondeterminism(&r2);

    // 3. Changed session -> nondeterminism.
    let mut e3 = create_engine(history.clone());
    let r3 = execute(
        &mut e3,
        fn_handler(|ctx, _| async move {
            let _h = ctx
                .schedule_activity_on_session("Export", "42", "s2")
                .with_tag("gpu")
                .detach_handle()?;
            ctx.schedule_timer(Duration::from_secs(1)).await;
            Ok("x".to_string())
        }),
    );
    assert_nondeterminism(&r3);

    // 4. Changed input -> nondeterminism.
    let mut e4 = create_engine(history.clone());
    let r4 = execute(
        &mut e4,
        fn_handler(|ctx, _| async move {
            let _h = ctx
                .schedule_activity_on_session("Export", "99", "s1")
                .with_tag("gpu")
                .detach_handle()?;
            ctx.schedule_timer(Duration::from_secs(1)).await;
            Ok("x".to_string())
        }),
    );
    assert_nondeterminism(&r4);

    // 5. Unchanged schedule -> replays cleanly and parks on timer.
    let mut e5 = create_engine(history);
    let r5 = execute(
        &mut e5,
        fn_handler(|ctx, _| async move {
            let _h = ctx
                .schedule_activity_on_session("Export", "42", "s1")
                .with_tag("gpu")
                .detach_handle()?;
            ctx.schedule_timer(Duration::from_secs(1)).await;
            Ok("x".to_string())
        }),
    );
    assert_continue(&r5);
}
