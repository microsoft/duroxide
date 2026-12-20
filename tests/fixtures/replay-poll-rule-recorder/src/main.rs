// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Standalone recorder pinning published `duroxide = "=0.2.1"` to reproduce
//! `tests/fixtures/replay_poll_rule_0_2_1.json`.
//!
//! Run from the repository root:
//! ```bash
//! CARGO_TARGET_DIR=/tmp/replay-poll-rule-recorder-target \
//!   cargo run --manifest-path tests/fixtures/replay-poll-rule-recorder/Cargo.toml \
//!   -- tests/fixtures/replay_poll_rule_0_2_1.json
//! ```

use duroxide::providers::Provider;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{
    ActivityContext, Client, Either2, Event, EventKind, OrchestrationContext, OrchestrationRegistry,
    OrchestrationStatus,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[derive(Serialize)]
struct RecordedFixture {
    recorded_by: String,
    recorder_manifest_sha256: String,
    recorder_source_sha256: String,
    silent_flag_history_before_completion: Vec<Event>,
    silent_flag_021_status: String,
    reverse_select2_history_before_activity_completion: Vec<Event>,
    reverse_select2_021_status: String,
}

fn sha256_hex(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

fn fast_options() -> RuntimeOptions {
    RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        ..Default::default()
    }
}

async fn wait_for_history<F>(store: &Arc<dyn Provider>, instance: &str, pred: F)
where
    F: Fn(&[Event]) -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let hist = store.read(instance).await.unwrap_or_default();
        if pred(&hist) {
            return;
        }
        assert!(Instant::now() < deadline, "timeout waiting for history on {instance}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn assert_queues_delivered_before_first_timer_fired(history: &[Event], instance: &str) {
    let timer_idx = history
        .iter()
        .position(|e| matches!(e.kind, EventKind::TimerFired { .. }))
        .expect("missing TimerFired");
    let a_idx = history
        .iter()
        .position(|e| matches!(&e.kind, EventKind::QueueEventDelivered { name, .. } if name == "A"))
        .expect("missing A delivery");
    let b_idx = history
        .iter()
        .position(|e| matches!(&e.kind, EventKind::QueueEventDelivered { name, .. } if name == "B"))
        .expect("missing B delivery");
    assert!(
        a_idx < timer_idx && b_idx < timer_idx,
        "{instance}: expected A ({a_idx}) and B ({b_idx}) before first TimerFired ({timer_idx})"
    );
}

#[tokio::main]
async fn main() {
    let out_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "tests/fixtures/replay_poll_rule_0_2_1.json".to_string());

    // 1. SilentFlag (a_first, tail_timer) on published duroxide 0.2.1
    let store1: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let activities1 = ActivityRegistry::builder().build();
    let orchestrations1 = OrchestrationRegistry::builder()
        .register("SilentFlag", |ctx: OrchestrationContext, _input: String| async move {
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
        })
        .build();

    let rt1 = runtime::Runtime::start_with_options(store1.clone(), activities1, orchestrations1, fast_options()).await;
    let client1 = Client::new(store1.clone());
    client1
        .start_orchestration("rec-021-silent-flag", "SilentFlag", "")
        .await
        .unwrap();
    wait_for_history(&store1, "rec-021-silent-flag", |h| {
        h.iter().any(|e| matches!(e.kind, EventKind::TimerCreated { .. }))
    })
    .await;
    client1.enqueue_event("rec-021-silent-flag", "A", "va").await.unwrap();
    client1.enqueue_event("rec-021-silent-flag", "B", "vb").await.unwrap();
    let status1 = client1
        .wait_for_orchestration("rec-021-silent-flag", Duration::from_secs(15))
        .await
        .unwrap();
    let full1 = store1.read("rec-021-silent-flag").await.unwrap();
    rt1.shutdown(None).await;
    assert_queues_delivered_before_first_timer_fired(&full1, "rec-021-silent-flag");
    assert!(
        matches!(status1, OrchestrationStatus::Completed { ref output, .. } if output == "seen=false"),
        "unexpected 0.2.1 SilentFlag status: {status1:?}"
    );
    let before_comp1: Vec<Event> = full1
        .iter()
        .take_while(|e| !matches!(e.kind, EventKind::OrchestrationCompleted { .. }))
        .cloned()
        .collect();

    // 2. Case1Orch (reverse select2) on published duroxide 0.2.1
    let store2: Arc<dyn Provider> = Arc::new(SqliteProvider::new_in_memory().await.unwrap());
    let activities2 = ActivityRegistry::builder()
        .register("GotA", |_ctx: ActivityContext, _input: String| async move {
            Ok("a".to_string())
        })
        .register("GotB", |_ctx: ActivityContext, _input: String| async move {
            Ok("b".to_string())
        })
        .build();
    let orchestrations2 = OrchestrationRegistry::builder()
        .register("Case1Orch", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_timer(Duration::from_secs(2)).await;
            let b = ctx.dequeue_event("B");
            let a = ctx.dequeue_event("A");
            let which = match ctx.select2(a, b).await {
                Either2::First(_) => "GotA",
                Either2::Second(_) => "GotB",
            };
            ctx.schedule_activity(which, "").await
        })
        .build();

    let rt2 = runtime::Runtime::start_with_options(store2.clone(), activities2, orchestrations2, fast_options()).await;
    let client2 = Client::new(store2.clone());
    client2
        .start_orchestration("rec-021-case1", "Case1Orch", "")
        .await
        .unwrap();
    wait_for_history(&store2, "rec-021-case1", |h| {
        h.iter().any(|e| matches!(e.kind, EventKind::TimerCreated { .. }))
    })
    .await;
    client2.enqueue_event("rec-021-case1", "A", "va").await.unwrap();
    client2.enqueue_event("rec-021-case1", "B", "vb").await.unwrap();
    let status2 = client2
        .wait_for_orchestration("rec-021-case1", Duration::from_secs(15))
        .await
        .unwrap();
    let full2 = store2.read("rec-021-case1").await.unwrap();
    rt2.shutdown(None).await;
    assert_queues_delivered_before_first_timer_fired(&full2, "rec-021-case1");
    assert!(
        matches!(status2, OrchestrationStatus::Failed { .. }),
        "unexpected 0.2.1 Case1Orch status: {status2:?}"
    );
    let before_act2: Vec<Event> = full2
        .iter()
        .take_while(|e| {
            !matches!(
                e.kind,
                EventKind::ActivityCompleted { .. } | EventKind::OrchestrationFailed { .. }
            )
        })
        .cloned()
        .collect();

    let fixture = RecordedFixture {
        recorded_by: "duroxide 0.2.1 (crates.io published release, SqliteProvider)".to_string(),
        recorder_manifest_sha256: sha256_hex(include_str!("../Cargo.toml")),
        recorder_source_sha256: sha256_hex(include_str!("main.rs")),
        silent_flag_history_before_completion: before_comp1,
        silent_flag_021_status: format!("{status1:?}"),
        reverse_select2_history_before_activity_completion: before_act2,
        reverse_select2_021_status: format!("{status2:?}"),
    };
    let json = serde_json::to_string_pretty(&fixture).unwrap() + "\n";
    std::fs::write(&out_path, json).unwrap();
    eprintln!("Wrote {out_path}");
}
