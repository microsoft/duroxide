// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Replay poll-group rule (H30) and version-switch regression tests.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

mod common;

use async_trait::async_trait;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::providers::{Provider, WorkItem};
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::replay_engine::{ReplayEngine, TurnResult};
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{
    ActivityContext, Client, Either2, Event, EventKind, OrchestrationContext, OrchestrationHandler,
    OrchestrationRegistry, OrchestrationStatus,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

fn fast_options() -> RuntimeOptions {
    RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        ..Default::default()
    }
}

fn sha256_hex(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

async fn wait_for_history<F>(store: &Arc<dyn Provider>, instance: &str, predicate: F, timeout: Duration) -> bool
where
    F: Fn(&[Event]) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let hist = store.read(instance).await.unwrap_or_default();
        if predicate(&hist) {
            return true;
        }
        if Instant::now() > deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn assert_queues_delivered_before_first_timer_fired(history: &[Event], instance: &str) {
    let first_timer_fired_idx = history
        .iter()
        .position(|e| matches!(e.kind, EventKind::TimerFired { .. }))
        .unwrap_or_else(|| panic!("{instance}: missing precondition — no TimerFired event found in recorded history"));
    let delivered_a_idx = history
        .iter()
        .position(|e| matches!(&e.kind, EventKind::QueueEventDelivered { name, .. } if name == "A"))
        .unwrap_or_else(|| {
            panic!("{instance}: missing precondition — QueueEventDelivered(\"A\") never appeared in recorded history")
        });
    let delivered_b_idx = history
        .iter()
        .position(|e| matches!(&e.kind, EventKind::QueueEventDelivered { name, .. } if name == "B"))
        .unwrap_or_else(|| {
            panic!("{instance}: missing precondition — QueueEventDelivered(\"B\") never appeared in recorded history")
        });
    assert!(
        delivered_a_idx < first_timer_fired_idx && delivered_b_idx < first_timer_fired_idx,
        "{instance}: missing precondition — both QueueEventDelivered(\"A\") (idx={delivered_a_idx}) \
         and QueueEventDelivered(\"B\") (idx={delivered_b_idx}) must precede the first TimerFired \
         (idx={first_timer_fired_idx}) so both queue messages are buffered before dequeue"
    );
}

// ============================================================================
// 1. Two-queue select2 with reversed creation order (port of case1_replay_poll_order_red)
// ============================================================================

async fn run_select2_queue_order(reverse_creation_order: bool, instance: &str) {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let observed_winners: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let winners_for_orch = Arc::clone(&observed_winners);

    let activities = ActivityRegistry::builder()
        .register("GotA", |_ctx: ActivityContext, _input: String| async move {
            Ok("a".to_string())
        })
        .register("GotB", |_ctx: ActivityContext, _input: String| async move {
            Ok("b".to_string())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Case1Orch", move |ctx: OrchestrationContext, _input: String| {
            let winners = Arc::clone(&winners_for_orch);
            async move {
                ctx.schedule_timer(Duration::from_secs(2)).await;
                let which = if reverse_creation_order {
                    let b = ctx.dequeue_event("B");
                    let a = ctx.dequeue_event("A");
                    match ctx.select2(a, b).await {
                        Either2::First(_) => "GotA",
                        Either2::Second(_) => "GotB",
                    }
                } else {
                    let a = ctx.dequeue_event("A");
                    let b = ctx.dequeue_event("B");
                    match ctx.select2(a, b).await {
                        Either2::First(_) => "GotA",
                        Either2::Second(_) => "GotB",
                    }
                };
                winners.lock().unwrap().push(which);
                ctx.schedule_activity(which, "").await
            }
        })
        .build();

    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client.start_orchestration(instance, "Case1Orch", "").await.unwrap();

    assert!(
        wait_for_history(
            &store,
            instance,
            |h| h.iter().any(|e| matches!(e.kind, EventKind::TimerCreated { .. })),
            Duration::from_secs(5),
        )
        .await,
        "{instance}: TimerCreated never appeared"
    );

    client.enqueue_event(instance, "A", "va").await.unwrap();
    client.enqueue_event(instance, "B", "vb").await.unwrap();

    let status = client
        .wait_for_orchestration(instance, Duration::from_secs(15))
        .await
        .unwrap();

    let history = store.read(instance).await.unwrap();
    rt.shutdown(None).await;

    assert_queues_delivered_before_first_timer_fired(&history, instance);

    match status {
        OrchestrationStatus::Completed { output, .. } => {
            assert_eq!(output, "a", "expected Completed(\"a\"), got Completed({output:?})");
        }
        other => panic!("expected Completed(\"a\"), got {other:?}"),
    }

    let winners = observed_winners.lock().unwrap().clone();
    assert!(
        winners.len() >= 2 && winners.iter().all(|&w| w == "GotA"),
        "expected every run (first run + replay) to observe \"GotA\", got {winners:?}"
    );
}

#[tokio::test]
async fn replay_select2_forward_queue_creation_control() {
    run_select2_queue_order(false, "h30-select2-forward-ctrl").await;
}

#[tokio::test]
async fn replay_select2_reverse_queue_creation_keeps_first_run_winner() {
    run_select2_queue_order(true, "h30-select2-reverse-red").await;
}

// ============================================================================
// 2. Silent in-memory flag divergence after queue bind
//    (port of silent_flag_a_first_with_replay_red and its controls)
// ============================================================================

async fn run_silent_flag(input: &str, instance: &str) {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let observed_flags: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
    let flags_for_orch = Arc::clone(&observed_flags);

    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("SilentFlag", move |ctx: OrchestrationContext, input: String| {
            let observed = Arc::clone(&flags_for_orch);
            async move {
                ctx.schedule_timer(Duration::from_secs(2)).await;

                let a_first = input.contains("a_first");
                let (a, b) = if a_first {
                    let a = ctx.dequeue_event("A");
                    let b = ctx.dequeue_event("B");
                    (a, b)
                } else {
                    let b = ctx.dequeue_event("B");
                    let a = ctx.dequeue_event("A");
                    (a, b)
                };

                let flag = Arc::new(AtomicBool::new(false));
                let (f1, f2) = (flag.clone(), flag.clone());

                // Branch 1 is polled first by join2: waits for B, then sets flag.
                // Branch 2 waits for A, then reads flag.
                let (_unit, seen) = ctx
                    .join2(
                        async move {
                            let _ = b.await;
                            f1.store(true, Ordering::SeqCst);
                        },
                        async move {
                            let _ = a.await;
                            f2.load(Ordering::SeqCst)
                        },
                    )
                    .await;

                observed.lock().unwrap().push(seen);

                if input.contains("tail_timer") {
                    ctx.schedule_timer(Duration::from_millis(150)).await;
                }

                Ok(format!("seen={seen}"))
            }
        })
        .build();

    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client.start_orchestration(instance, "SilentFlag", input).await.unwrap();

    assert!(
        wait_for_history(
            &store,
            instance,
            |h| h.iter().any(|e| matches!(e.kind, EventKind::TimerCreated { .. })),
            Duration::from_secs(5),
        )
        .await,
        "{instance}: TimerCreated never appeared"
    );

    client.enqueue_event(instance, "A", "va").await.unwrap();
    client.enqueue_event(instance, "B", "vb").await.unwrap();

    let status = client
        .wait_for_orchestration(instance, Duration::from_secs(15))
        .await
        .unwrap();

    let history = store.read(instance).await.unwrap();
    rt.shutdown(None).await;

    assert_queues_delivered_before_first_timer_fired(&history, instance);

    match status {
        OrchestrationStatus::Completed { output, .. } => {
            assert_eq!(
                output, "seen=true",
                "expected Completed(\"seen=true\"), got Completed({output:?})"
            );
        }
        other => panic!("expected Completed(\"seen=true\"), got {other:?}"),
    }

    let flags = observed_flags.lock().unwrap().clone();
    assert!(
        !flags.is_empty() && flags.iter().all(|&v| v),
        "expected every poll pass to observe seen=true, got {flags:?}"
    );
    if input.contains("tail_timer") {
        assert!(
            flags.len() >= 2,
            "expected at least one replay pass after tail_timer, got {flags:?}"
        );
    }
}

#[tokio::test]
async fn replay_flag_a_first_no_replay_control() {
    run_silent_flag("a_first", "h30-flag-a-no-replay-ctrl").await;
}

#[tokio::test]
async fn replay_flag_b_first_with_replay_control() {
    run_silent_flag("b_first,tail_timer", "h30-flag-b-replay-ctrl").await;
}

#[tokio::test]
async fn replay_flag_read_moves_before_flag_write_after_queue_bind() {
    run_silent_flag("a_first,tail_timer", "h30-flag-a-replay-red").await;
}

// ============================================================================
// 3. In-memory wake between matched actions with NO queue
// ============================================================================

async fn run_inmemory_wake(mode: &str, instance: &str) {
    let store: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let observed_steps: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let steps_for_orch = Arc::clone(&observed_steps);
    let detached_id = format!("{instance}-detached");

    let activities = ActivityRegistry::builder()
        .register("First", |_ctx: ActivityContext, _input: String| async move {
            Ok("first".to_string())
        })
        .register("Woken", |_ctx: ActivityContext, _input: String| async move {
            Ok("woken".to_string())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("EchoChild", |_ctx: OrchestrationContext, input: String| async move {
            Ok(input)
        })
        .register("InMemoryWake", move |ctx: OrchestrationContext, mode: String| {
            let observed = Arc::clone(&steps_for_orch);
            let detached_id = detached_id.clone();
            async move {
                let flag = Arc::new(AtomicBool::new(false));
                let (f1, f2) = (flag.clone(), flag.clone());
                let (c1, c2) = (ctx.clone(), ctx.clone());

                match mode.as_str() {
                    "no_replay_control" => {
                        // Single-turn completion without replay: Branch 2 emits status and sets flag,
                        // quiescence poll wakes Branch 1, join2 completes in one turn.
                        let (woken, set_done) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready("woken")
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.set_custom_status("one-turn");
                                    "set"
                                },
                            )
                            .await;
                        let combined = format!("{set_done}+{woken}");
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "activity_group" => {
                        // Poll 1: Branch 1 pends on flag; Branch 2 sets flag and emits ActivityScheduled("First").
                        // Poll 2 (group boundary): Branch 1 wakes and emits ActivityScheduled("Woken").
                        let (woken, first) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.schedule_activity("First", "").await
                                },
                            )
                            .await;
                        let combined = format!("{}+{}", first?, woken?);
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "status_kv_group" => {
                        // Poll 1: Branch 1 pends on flag; Branch 2 sets flag and emits a 2-command non-schedule
                        // group [CustomStatusUpdated, KeyValueSet] and completes immediately.
                        // Poll 2 (after whole group matches): Branch 1 wakes and schedules Activity("Woken").
                        let (woken, set_done) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.set_custom_status("marked");
                                    c2.set_kv_value("wake_key", "wake_val");
                                    "marked"
                                },
                            )
                            .await;
                        let combined = format!("{set_done}+{}", woken?);
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "timer_group" => {
                        // Poll 1 ends on TimerCreated; Poll 2 wakes Branch 1 to schedule Woken.
                        let (woken, ()) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.schedule_timer(Duration::from_millis(50)).await
                                },
                            )
                            .await;
                        let combined = format!("timer+{}", woken?);
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "external_wait_group" => {
                        // Poll 1 ends on ExternalSubscribed; Poll 2 wakes Branch 1 to schedule Woken.
                        let outcome = ctx
                            .select2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.schedule_wait("wake_ext").await
                                },
                            )
                            .await;
                        let woken = match outcome {
                            Either2::First(res) => res?,
                            Either2::Second(ev) => return Err(format!("unexpected external event {ev}")),
                        };
                        let combined = format!("ext+{woken}");
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "sub_orch_group" => {
                        // Poll 1 ends on SubOrchestrationScheduled; Poll 2 wakes Branch 1 to schedule Woken.
                        let (woken, child) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.schedule_sub_orchestration("EchoChild", "child").await
                                },
                            )
                            .await;
                        let combined = format!("{}+{}", child?, woken?);
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "chained_orch_group" => {
                        // Poll 1 ends on OrchestrationChained; Poll 2 wakes Branch 1 to schedule Woken.
                        let (woken, chained) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.schedule_orchestration("EchoChild", &detached_id, "detached");
                                    "chained"
                                },
                            )
                            .await;
                        let combined = format!("{chained}+{}", woken?);
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "status_only_group" => {
                        // Poll 1 ends on CustomStatusUpdated as the sole/last command; Poll 2 wakes Branch 1.
                        let (woken, status) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.set_custom_status("status-only");
                                    "status"
                                },
                            )
                            .await;
                        let combined = format!("{status}+{}", woken?);
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "kv_clear_group" => {
                        // Seed key in turn 1 so clear_kv_value is the sole/last command of turn 2's group.
                        ctx.set_kv_value("k", "v");
                        let _ = ctx.schedule_activity("First", "").await?;
                        let (woken, cleared) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.clear_kv_value("k");
                                    "cleared"
                                },
                            )
                            .await;
                        let combined = format!("{cleared}+{}", woken?);
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    "kv_clear_all_group" => {
                        // Seed key in turn 1 so clear_all_kv_values is the sole/last command of turn 2's group.
                        ctx.set_kv_value("k", "v");
                        let _ = ctx.schedule_activity("First", "").await?;
                        let (woken, cleared) = ctx
                            .join2(
                                async move {
                                    std::future::poll_fn(|_| {
                                        if f1.load(Ordering::SeqCst) {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    })
                                    .await;
                                    c1.schedule_activity("Woken", "").await
                                },
                                async move {
                                    f2.store(true, Ordering::SeqCst);
                                    c2.clear_all_kv_values();
                                    "cleared_all"
                                },
                            )
                            .await;
                        let combined = format!("{cleared}+{}", woken?);
                        observed.lock().unwrap().push(combined.clone());
                        Ok(combined)
                    }
                    other => Err(format!("unknown mode: {other}")),
                }
            }
        })
        .build();

    let rt = runtime::Runtime::start_with_options(store.clone(), activities, orchestrations, fast_options()).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration(instance, "InMemoryWake", mode)
        .await
        .unwrap();

    let status = client
        .wait_for_orchestration(instance, Duration::from_secs(15))
        .await
        .unwrap();

    rt.shutdown(None).await;

    let expected = match mode {
        "no_replay_control" => "set+woken",
        "activity_group" => "first+woken",
        "status_kv_group" => "marked+woken",
        "timer_group" => "timer+woken",
        "external_wait_group" => "ext+woken",
        "sub_orch_group" => "child+woken",
        "chained_orch_group" => "chained+woken",
        "status_only_group" => "status+woken",
        "kv_clear_group" => "cleared+woken",
        "kv_clear_all_group" => "cleared_all+woken",
        _ => unreachable!(),
    };

    match status {
        OrchestrationStatus::Completed { output, .. } => {
            assert_eq!(output, expected, "mode={mode}: expected {expected:?}, got {output:?}");
        }
        other => panic!("mode={mode}: expected Completed({expected:?}), got {other:?}"),
    }

    let steps = observed_steps.lock().unwrap().clone();
    assert!(
        !steps.is_empty() && steps.iter().all(|s| s == expected),
        "mode={mode}: expected consistent observed values {expected:?}, got {steps:?}"
    );
}

#[tokio::test]
async fn replay_inmemory_wake_no_replay_control() {
    run_inmemory_wake("no_replay_control", "h30-inmem-ctrl").await;
}

#[tokio::test]
async fn replay_inmemory_wake_between_matched_actions() {
    run_inmemory_wake("activity_group", "h30-inmem-activity-red").await;
    run_inmemory_wake("status_kv_group", "h30-inmem-status-kv-red").await;
}

#[tokio::test]
async fn replay_inmemory_wake_every_recorded_command_arm() {
    let modes = [
        ("timer_group", "h30-inmem-timer"),
        ("external_wait_group", "h30-inmem-ext"),
        ("sub_orch_group", "h30-inmem-suborch"),
        ("chained_orch_group", "h30-inmem-chained"),
        ("status_only_group", "h30-inmem-status"),
        ("kv_clear_group", "h30-inmem-kvclear"),
        ("kv_clear_all_group", "h30-inmem-kvclearall"),
    ];
    for (mode, instance) in modes {
        run_inmemory_wake(mode, instance).await;
    }
}

// ============================================================================
// 4. Version switch: pre-0.4.0 executions keep legacy poll points,
//    0.4.0+ executions use rule H30 (real duroxide 0.2.1 recordings + stamp matrix,
//    in the style of tests/queue_race_upgrade.rs)
// ============================================================================

#[derive(Debug, Deserialize)]
struct Recorded021Fixture {
    recorded_by: String,
    recorder_manifest_sha256: String,
    recorder_source_sha256: String,
    silent_flag_history_before_completion: Vec<Event>,
    silent_flag_021_status: String,
    reverse_select2_history_before_activity_completion: Vec<Event>,
    reverse_select2_021_status: String,
}

fn read_021_fixture() -> Recorded021Fixture {
    let fixture: Recorded021Fixture =
        serde_json::from_str(include_str!("fixtures/replay_poll_rule_0_2_1.json")).unwrap();
    assert!(
        fixture.recorded_by.contains("0.2.1"),
        "expected fixture recorded by duroxide 0.2.1, got {:?}",
        fixture.recorded_by
    );
    assert_eq!(
        fixture.recorder_manifest_sha256,
        sha256_hex(include_str!("fixtures/replay-poll-rule-recorder/Cargo.toml")),
        "fixture recorder_manifest_sha256 must match checked-in recorder Cargo.toml"
    );
    assert_eq!(
        fixture.recorder_source_sha256,
        sha256_hex(include_str!("fixtures/replay-poll-rule-recorder/src/main.rs")),
        "fixture recorder_source_sha256 must match checked-in recorder src/main.rs"
    );
    assert!(
        fixture
            .silent_flag_history_before_completion
            .iter()
            .all(|e| e.duroxide_version == "0.2.1"),
        "every SilentFlag recorded event must carry duroxide_version 0.2.1"
    );
    assert!(
        fixture
            .reverse_select2_history_before_activity_completion
            .iter()
            .all(|e| e.duroxide_version == "0.2.1"),
        "every Case1Orch recorded event must carry duroxide_version 0.2.1"
    );
    assert!(fixture.silent_flag_021_status.contains("seen=false"));
    assert!(fixture.reverse_select2_021_status.contains("GotB") && fixture.reverse_select2_021_status.contains("GotA"));
    fixture
}

struct SilentFlagHandler;

#[async_trait]
impl OrchestrationHandler for SilentFlagHandler {
    async fn invoke(&self, ctx: OrchestrationContext, _input: String) -> Result<String, String> {
        ctx.schedule_timer(Duration::from_secs(2)).await;
        let a = ctx.dequeue_event("A");
        let b = ctx.dequeue_event("B");
        let flag = Arc::new(AtomicBool::new(false));
        let (f1, f2) = (flag.clone(), flag.clone());
        let (_unit, seen) = ctx
            .join2(
                async move {
                    let _ = b.await;
                    f1.store(true, Ordering::SeqCst);
                },
                async move {
                    let _ = a.await;
                    f2.load(Ordering::SeqCst)
                },
            )
            .await;
        ctx.schedule_timer(Duration::from_millis(150)).await;
        Ok(format!("seen={seen}"))
    }
}

struct ReverseSelect2Handler;

#[async_trait]
impl OrchestrationHandler for ReverseSelect2Handler {
    async fn invoke(&self, ctx: OrchestrationContext, _input: String) -> Result<String, String> {
        ctx.schedule_timer(Duration::from_secs(2)).await;
        let b = ctx.dequeue_event("B");
        let a = ctx.dequeue_event("A");
        let which = match ctx.select2(a, b).await {
            Either2::First(_) => "GotA",
            Either2::Second(_) => "GotB",
        };
        ctx.schedule_activity(which, "").await
    }
}

fn stamped_start(version: &str, name: &str, initial_custom_status: Option<String>) -> Event {
    let mut ev = Event::with_event_id(
        1,
        "ver-switch-inst",
        1,
        None,
        EventKind::OrchestrationStarted {
            name: name.to_string(),
            version: "1.0.0".to_string(),
            input: String::new(),
            parent_instance: None,
            parent_id: None,
            parent_execution_id: None,
            carry_forward_events: None,
            initial_custom_status,
            carried_handles: None,
            owned_activities_unsupported: None,
        },
    );
    ev.duroxide_version = version.to_string();
    ev
}

#[test]
fn old_execution_keeps_todays_poll_points() {
    let fixture = read_021_fixture();
    let (logs, _guard) = common::tracing_capture::install_tracing_capture();

    let silent_handler: Arc<dyn OrchestrationHandler> = Arc::new(SilentFlagHandler);
    let select_handler: Arc<dyn OrchestrationHandler> = Arc::new(ReverseSelect2Handler);

    // 0. Unmodified real duroxide 0.2.1 recordings replay with the exact legacy 0.2.1 outcomes.
    let silent_inst = fixture.silent_flag_history_before_completion[0].instance_id.clone();
    let mut engine = ReplayEngine::new(silent_inst, 1, fixture.silent_flag_history_before_completion.clone());
    match engine.execute_orchestration(
        silent_handler.clone(),
        String::new(),
        "SilentFlag".into(),
        "1.0.0".into(),
        "test-worker",
    ) {
        TurnResult::Completed(output) => assert_eq!(
            output, "seen=false",
            "unmodified 0.2.1 SilentFlag recording must preserve legacy result"
        ),
        other => panic!("expected Completed(\"seen=false\") for real 0.2.1 recording, got {other:?}"),
    }

    let select_inst = fixture.reverse_select2_history_before_activity_completion[0]
        .instance_id
        .clone();
    let mut engine = ReplayEngine::new(
        select_inst.clone(),
        1,
        fixture.reverse_select2_history_before_activity_completion.clone(),
    );
    engine.prep_completions(vec![WorkItem::ActivityCompleted {
        instance: select_inst,
        execution_id: 1,
        id: 8,
        result: "a".into(),
        handle: None,
    }]);
    match engine.execute_orchestration(
        select_handler.clone(),
        String::new(),
        "Case1Orch".into(),
        "1.0.0".into(),
        "test-worker",
    ) {
        TurnResult::Failed(duroxide::ErrorDetails::Configuration {
            kind: duroxide::ConfigErrorKind::Nondeterminism,
            message: Some(msg),
            ..
        }) => {
            assert!(
                msg.contains("GotB") && msg.contains("GotA"),
                "unmodified 0.2.1 Case1Orch recording must preserve legacy mismatch, got {msg:?}"
            );
        }
        other => panic!("expected legacy Nondeterminism for real 0.2.1 recording, got {other:?}"),
    }

    // Version-stamp boundary matrix applied to the real 0.2.1 recorded group layouts.
    let cases: &[(&str, bool, bool)] = &[
        // (start_version, expect_group_boundary, expect_invalid_warn)
        ("", false, true),
        ("not-semver", false, true),
        ("0.1.30", false, false),
        ("0.1.31", false, false),
        ("0.2.1", false, false),
        ("0.3.0", false, false),
        ("0.3.9", false, false),
        ("0.4.0-rc.1", false, false),
        ("0.4.0", true, false),
        ("0.4.0+build.1", true, false),
        ("0.5.0", true, false),
    ];

    for &(stamp, expect_group_boundary, expect_invalid_warn) in cases {
        logs.lock().unwrap().clear();

        // 1. SilentFlag recorded history: legacy stamps replay "seen=false", 0.4.0+ replay "seen=true".
        let mut silent_hist = fixture.silent_flag_history_before_completion.clone();
        silent_hist[0].duroxide_version = stamp.to_string();
        let silent_inst = silent_hist[0].instance_id.clone();
        let mut engine = ReplayEngine::new(silent_inst, 1, silent_hist);
        let res = engine.execute_orchestration(
            silent_handler.clone(),
            String::new(),
            "SilentFlag".into(),
            "1.0.0".into(),
            "test-worker",
        );
        let expected_flag = if expect_group_boundary {
            "seen=true"
        } else {
            "seen=false"
        };
        match res {
            TurnResult::Completed(output) => {
                assert_eq!(
                    output, expected_flag,
                    "stamp={stamp:?}: expected {expected_flag:?}, got {output:?}"
                );
            }
            other => panic!("stamp={stamp:?}: expected Completed({expected_flag:?}), got {other:?}"),
        }

        let warned = logs.lock().unwrap().iter().any(|ev| {
            ev.level == tracing::Level::WARN
                && ev
                    .message
                    .contains("Invalid pinned version; retaining legacy race cancellation semantics")
        });
        assert_eq!(
            warned, expect_invalid_warn,
            "stamp={stamp:?}: unexpected Invalid pinned version warning state"
        );

        // 2. ReverseSelect2 recorded history with ActivityCompleted(src=8, "a"):
        //    legacy stamps hit the pre-0.4.0 mid-group nondeterminism; 0.4.0+ complete with "a".
        let mut select_hist = fixture.reverse_select2_history_before_activity_completion.clone();
        select_hist[0].duroxide_version = stamp.to_string();
        let select_inst = select_hist[0].instance_id.clone();
        let mut engine = ReplayEngine::new(select_inst.clone(), 1, select_hist);
        engine.prep_completions(vec![WorkItem::ActivityCompleted {
            instance: select_inst,
            execution_id: 1,
            id: 8,
            result: "a".into(),
            handle: None,
        }]);
        let res = engine.execute_orchestration(
            select_handler.clone(),
            String::new(),
            "Case1Orch".into(),
            "1.0.0".into(),
            "test-worker",
        );
        if expect_group_boundary {
            match res {
                TurnResult::Completed(output) => {
                    assert_eq!(
                        output, "a",
                        "stamp={stamp:?}: expected Completed(\"a\"), got {output:?}"
                    );
                }
                other => panic!("stamp={stamp:?}: expected Completed(\"a\"), got {other:?}"),
            }
        } else {
            match res {
                TurnResult::Failed(duroxide::ErrorDetails::Configuration {
                    kind: duroxide::ConfigErrorKind::Nondeterminism,
                    message: Some(msg),
                    ..
                }) => {
                    assert!(
                        msg.contains("GotB") && msg.contains("GotA"),
                        "stamp={stamp:?}: expected GotB vs GotA schedule mismatch, got {msg:?}"
                    );
                }
                other => panic!("stamp={stamp:?}: expected legacy Nondeterminism mismatch, got {other:?}"),
            }
        }
    }
}

/// A carry-forward `CustomStatusUpdated` event with no emitted action (`skip` in HandleReplay.tla)
/// must not trigger a synthetic group-boundary poll.
#[test]
fn skipped_carry_forward_status_does_not_trigger_group_poll() {
    struct CarryStatusHandler {
        polls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl OrchestrationHandler for CarryStatusHandler {
        async fn invoke(&self, ctx: OrchestrationContext, _input: String) -> Result<String, String> {
            let polls = Arc::clone(&self.polls);
            let mut waited = false;
            std::future::poll_fn(|_| {
                polls.fetch_add(1, Ordering::SeqCst);
                if waited {
                    Poll::Ready(())
                } else {
                    waited = true;
                    Poll::Pending
                }
            })
            .await;
            let _ = ctx.schedule_timer(Duration::from_secs(10)).await;
            Ok("done".into())
        }
    }

    let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let handler: Arc<dyn OrchestrationHandler> = Arc::new(CarryStatusHandler {
        polls: Arc::clone(&polls),
    });
    let history = vec![
        stamped_start("0.4.0", "CarryStatus", Some("seed".into())),
        Event::with_event_id(
            2,
            "ver-switch-inst",
            1,
            None,
            EventKind::CustomStatusUpdated {
                status: Some("seed".into()),
            },
        ),
    ];
    let mut engine = ReplayEngine::new("ver-switch-inst".into(), 1, history);
    let res = engine.execute_orchestration(
        handler,
        String::new(),
        "CarryStatus".into(),
        "1.0.0".into(),
        "test-worker",
    );
    assert!(matches!(res, TurnResult::Continue), "expected Continue, got {res:?}");
    assert_eq!(
        polls.load(Ordering::SeqCst),
        1,
        "skipped CustomStatusUpdated must not trigger an extra poll"
    );
}
