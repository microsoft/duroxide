// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

//! End-to-end integration tests for durable handles inside one execution (Part p3a).

use duroxide::providers::sqlite::SqliteProvider;
use duroxide::providers::{Provider, ProviderAdmin, WorkItem};
use duroxide::runtime::{self, registry::ActivityRegistry};
use duroxide::{
    AppErrorKind, Client, DurableHandle, DurableHandleError, Either2, ErrorDetails, EventKind, HandleReleaseReason,
    NotDetachable, OrchestrationContext, OrchestrationRegistry, OrchestrationStatus,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn foreign_handle(id: &str) -> DurableHandle {
    serde_json::from_str(&format!(r#"{{"id":"{id}"}}"#)).expect("valid handle json")
}

fn completed_output(status: OrchestrationStatus) -> String {
    match status {
        OrchestrationStatus::Completed { output, .. } => output,
        other => panic!("expected Completed, got {other:?}"),
    }
}

#[tokio::test]
async fn export_supervisor_survives_timer_race_reports_status_and_takes_once() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let starts = Arc::new(AtomicUsize::new(0));
    let starts_c = starts.clone();

    let activities = ActivityRegistry::builder()
        .register("RunExport", move |_ctx, job: String| {
            let starts = starts_c.clone();
            async move {
                starts.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(250)).await;
                Ok(format!("s3://exports/{job}.csv"))
            }
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Export", |ctx: OrchestrationContext, job: String| async move {
            ctx.schedule_activity("RunExport", job).await
        })
        .register(
            "ExportSupervisor",
            |ctx: OrchestrationContext, job: String| async move {
                let export = ctx.schedule_sub_orchestration("Export", job).detach_handle()?;
                let timer = ctx.schedule_timer(Duration::from_millis(40));
                let claim = match ctx.select2(ctx.wait_on(&export), timer).await {
                    Either2::First(c) => c?,
                    Either2::Second(()) => {
                        ctx.set_custom_status("Export is still running");
                        ctx.wait_on(&export).await?
                    }
                };
                Ok(claim.take()?)
            },
        )
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("wf-run-42", "ExportSupervisor", "42")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("wf-run-42", Duration::from_secs(5))
        .await
        .expect("wait");
    match status {
        OrchestrationStatus::Completed {
            output, custom_status, ..
        } => {
            assert_eq!(output, "s3://exports/42.csv");
            assert_eq!(custom_status.as_deref(), Some("Export is still running"));
        }
        other => panic!("expected Completed, got {other:?}"),
    }
    assert_eq!(starts.load(Ordering::SeqCst), 1, "export must run once");

    let history = store.read("wf-run-42").await.expect("read");
    assert!(
        !history
            .iter()
            .any(|e| matches!(e.kind, EventKind::SubOrchestrationCancelRequested { .. })),
        "dropped wait must not record SubOrchestrationCancelRequested"
    );
    assert_eq!(
        history
            .iter()
            .filter(|e| matches!(e.kind, EventKind::HandleSettled { .. }))
            .count(),
        1
    );
    assert_eq!(
        history
            .iter()
            .filter(|e| matches!(
                e.kind,
                EventKind::HandleReleased {
                    reason: HandleReleaseReason::Read,
                    ..
                }
            ))
            .count(),
        1
    );

    rt.shutdown(None).await;
}

// ============================================================================
// H1, H6: Detach and waits
// ============================================================================

#[tokio::test]
async fn two_waits_on_new_handle_pend_then_both_finish() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |ctx: OrchestrationContext, input: String| async move {
            ctx.schedule_timer(Duration::from_millis(60)).await;
            Ok(format!("done:{input}"))
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "x").detach_handle()?;
            // Both waits see the newly detached Running record immediately in the same poll.
            let (c1, c2) = ctx.join2(ctx.wait_on(&h), ctx.wait_on(&h)).await;
            let c1 = c1?;
            let c2 = c2?;
            assert_eq!(c1.handle(), &h);
            assert_eq!(c2.handle(), &h);
            let v1 = c1.take()?;
            let err2 = c2.take().expect_err("second take must be Unknown");
            assert_eq!(err2, DurableHandleError::Unknown);
            Ok(v1)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("two-waits", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("two-waits", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "done:x");
    rt.shutdown(None).await;
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
struct Req {
    n: u32,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
struct Resp {
    doubled: u32,
}

#[tokio::test]
async fn detach_works_on_plain_typed_and_versioned_calls() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("PlainChild", |_ctx: OrchestrationContext, input: String| async move {
            Ok(format!("plain:{input}"))
        })
        .register("TypedChild", |_ctx: OrchestrationContext, raw: String| async move {
            let req: Req = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
            serde_json::to_string(&Resp { doubled: req.n * 2 }).map_err(|e| e.to_string())
        })
        .register_versioned(
            "VerChild",
            "1.0.0",
            |_ctx: OrchestrationContext, input: String| async move { Ok(format!("v1:{input}")) },
        )
        .register_versioned(
            "VerChild",
            "2.0.0",
            |_ctx: OrchestrationContext, input: String| async move { Ok(format!("v2:{input}")) },
        )
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h1 = ctx.schedule_sub_orchestration("PlainChild", "a").detach_handle()?;
            let h2 = ctx
                .schedule_sub_orchestration_typed::<Req, Resp>("TypedChild", &Req { n: 21 })
                .detach_handle()?;
            let h3 = ctx
                .schedule_sub_orchestration_versioned("VerChild", Some("1.0.0".to_string()), "b")
                .detach_handle()?;

            let (c1, c2, c3) = ctx.join3(ctx.wait_on(&h1), ctx.wait_on(&h2), ctx.wait_on(&h3)).await;
            let v1 = c1?.take()?;
            let v2: Resp = c2?.take_typed()?;
            let v3 = c3?.take()?;
            Ok(format!("{v1}|{}|{v3}", v2.doubled))
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("all-three-kinds", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("all-three-kinds", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "plain:a|42|v1:b");
    rt.shutdown(None).await;
}

#[tokio::test]
async fn detach_sends_one_start_and_no_cancel() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let child_starts = Arc::new(AtomicUsize::new(0));
    let child_starts_c = child_starts.clone();

    let activities = ActivityRegistry::builder()
        .register("Ping", move |_ctx, input: String| {
            let starts = child_starts_c.clone();
            async move {
                starts.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            }
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |ctx: OrchestrationContext, input: String| async move {
            ctx.schedule_activity("Ping", input).await
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h1 = ctx.schedule_sub_orchestration("Child", "plain").detach_handle()?;
            let h2 = ctx
                .schedule_sub_orchestration_typed::<String, String>("Child", &"typed".to_string())
                .detach_handle()?;
            let v1 = ctx.wait_on(&h1).await?.take()?;
            let v2: String = ctx.wait_on(&h2).await?.take_typed()?;
            Ok(format!("{v1},{v2}"))
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("one-start", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("one-start", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "plain,typed");
    assert_eq!(child_starts.load(Ordering::SeqCst), 2);

    let history = store.read("one-start").await.expect("read");
    assert!(
        !history.iter().any(|e| matches!(
            e.kind,
            EventKind::SubOrchestrationCancelRequested { .. } | EventKind::HandleCancelRequested { .. }
        )),
        "no cancel events may be recorded: {history:?}"
    );
    rt.shutdown(None).await;
}

#[tokio::test]
async fn detach_after_pending_await_returns_already_started() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("SlowChild", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_timer(Duration::from_secs(30)).await;
            Ok("never".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let fut = ctx.schedule_sub_orchestration("SlowChild", "in");
            // Pending await returns control to the runtime, draining emitted_actions.
            ctx.schedule_timer(Duration::from_millis(30)).await;
            let err = fut
                .detach_handle()
                .expect_err("detach after pending await must return AlreadyStarted");
            assert_eq!(err, DurableHandleError::NotDetachable(NotDetachable::AlreadyStarted));
            // Give the turn a continuation so ordinary drop cancellation is recorded.
            ctx.schedule_timer(Duration::from_millis(30)).await;
            Ok("already-started-ok".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("late-detach", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("late-detach", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "already-started-ok");

    let history = store.read("late-detach").await.expect("read");
    assert!(
        history
            .iter()
            .any(|e| matches!(&e.kind, EventKind::SubOrchestrationScheduled { handle: None, .. })),
        "late detach must leave the child as ordinary"
    );
    assert!(
        history.iter().any(
            |e| matches!(&e.kind, EventKind::SubOrchestrationCancelRequested { reason } if reason == "dropped_future")
        ),
        "late detach consumes the ordinary future so its drop rule applies"
    );
    rt.shutdown(None).await;
}

#[tokio::test]
async fn detach_after_ready_await_still_works() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |_ctx: OrchestrationContext, input: String| async move {
            Ok(format!("child:{input}"))
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let fut = ctx.schedule_sub_orchestration("Child", "ok");
            // Awaiting an immediately ready future does NOT return control to the runtime.
            let x = std::future::ready(7u32).await;
            assert_eq!(x, 7);
            let h = fut.detach_handle()?;
            let out = ctx.wait_on(&h).await?.take()?;
            Ok(out)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("ready-await-detach", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("ready-await-detach", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "child:ok");
    rt.shutdown(None).await;
}

#[tokio::test]
async fn detach_refuses_explicit_id_and_unsupported_kind_and_starts_nothing() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activity_calls = Arc::new(AtomicUsize::new(0));
    let activity_calls_c = activity_calls.clone();

    let activities = ActivityRegistry::builder()
        .register("SideEffect", move |_ctx, _| {
            let c = activity_calls_c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok("ran".to_string())
            }
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("ExplicitChild", |_ctx: OrchestrationContext, _| async move {
            Ok("should-not-start".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            // Explicit id (plain, versioned, typed, and invalid leading sub::)
            assert_eq!(
                ctx.schedule_sub_orchestration_with_id("ExplicitChild", "explicit-1", "in")
                    .detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::ExplicitInstanceId))
            );
            assert_eq!(
                ctx.schedule_sub_orchestration_versioned_with_id("ExplicitChild", None, "explicit-2", "in")
                    .detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::ExplicitInstanceId))
            );
            assert_eq!(
                ctx.schedule_sub_orchestration_with_id_typed::<String, String>(
                    "ExplicitChild",
                    "explicit-3",
                    &"in".to_string()
                )
                .detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::ExplicitInstanceId))
            );
            assert_eq!(
                ctx.schedule_sub_orchestration_with_id("ExplicitChild", "sub::bad", "in")
                    .detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::ExplicitInstanceId))
            );

            // Refused activity (user-mapped) and unsupported kinds: timer, external wait, queue dequeue
            assert_eq!(
                ctx.schedule_activity("SideEffect", "in")
                    .map(|r| r.map(|s| s.len()))
                    .detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::Mapped))
            );
            assert_eq!(
                ctx.schedule_timer(Duration::from_secs(10)).detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::KindNotSupported))
            );
            assert_eq!(
                ctx.schedule_wait("evt").detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::KindNotSupported))
            );
            assert_eq!(
                ctx.dequeue_event("q").detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::KindNotSupported))
            );

            // User-mapped child future
            assert_eq!(
                ctx.schedule_sub_orchestration("ExplicitChild", "in")
                    .map(|r| r.map(|s| s.len()))
                    .detach_handle(),
                Err(DurableHandleError::NotDetachable(NotDetachable::Mapped))
            );

            Ok("all-refused".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("refused-detaches", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("refused-detaches", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "all-refused");

    // Verify NOTHING was recorded or started.
    let history = store.read("refused-detaches").await.expect("read");
    assert_eq!(
        history.len(),
        2,
        "only OrchestrationStarted and OrchestrationCompleted should exist: {history:?}"
    );
    assert_eq!(activity_calls.load(Ordering::SeqCst), 0);
    assert!(store.read("explicit-1").await.expect("read").is_empty());
    assert!(store.read("explicit-2").await.expect("read").is_empty());
    assert!(store.read("explicit-3").await.expect("read").is_empty());

    rt.shutdown(None).await;
}

// ============================================================================
// H2: Id seed and handle id across replays and owner lifetimes
// ============================================================================

#[tokio::test]
async fn handle_id_is_fixed_and_differs_per_owner_lifetime() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Child",
            |_ctx: OrchestrationContext, _| async move { Ok("ok".to_string()) },
        )
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "").detach_handle()?;
            let id_before = h.id().to_string();
            // Force a second turn (replay) via a timer, then verify handle id stayed identical.
            ctx.schedule_timer(Duration::from_millis(20)).await;
            let _ = ctx.wait_on(&h).await?.take()?;
            assert_eq!(h.id(), id_before);
            Ok(id_before)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("recreate-me", "Parent", "")
        .await
        .expect("start1");
    let id1 = completed_output(
        client
            .wait_for_orchestration("recreate-me", Duration::from_secs(5))
            .await
            .expect("wait1"),
    );

    // Delete and recreate the same owner instance id.
    store.delete_instance("recreate-me", true).await.expect("delete");
    client
        .start_orchestration("recreate-me", "Parent", "")
        .await
        .expect("start2");
    let id2 = completed_output(
        client
            .wait_for_orchestration("recreate-me", Duration::from_secs(5))
            .await
            .expect("wait2"),
    );

    assert!(id1.starts_with("recreate-me::sub::h"), "unexpected id1: {id1}");
    assert!(id2.starts_with("recreate-me::sub::h"), "unexpected id2: {id2}");
    assert!(id1.ends_with("_1_1"), "unexpected suffix: {id1}");
    assert!(id2.ends_with("_1_1"), "unexpected suffix: {id2}");
    assert_ne!(id1, id2, "recreated owner lifetime must draw a new seed");

    rt.shutdown(None).await;
}

#[tokio::test]
async fn id_seed_is_drawn_at_first_detach_and_read_back() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Child",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            // Turn 1: detach #1, wait for it to finish (forces Turn 2 replay).
            let h1 = ctx.schedule_sub_orchestration("Child", "a").detach_handle()?;
            let _ = ctx.wait_on(&h1).await?.take()?;
            // Turn 2: detach #2 must reuse the EXACT same seed from history with position 2.
            let h2 = ctx.schedule_sub_orchestration("Child", "b").detach_handle()?;
            let _ = ctx.wait_on(&h2).await?.take()?;
            Ok(format!("{}|{}", h1.id(), h2.id()))
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("seed-reuse", "Parent", "")
        .await
        .expect("start");
    let out = completed_output(
        client
            .wait_for_orchestration("seed-reuse", Duration::from_secs(5))
            .await
            .expect("wait"),
    );
    let parts: Vec<&str> = out.split('|').collect();
    assert_eq!(parts.len(), 2);
    let seed1 = parts[0]
        .strip_prefix("seed-reuse::sub::h")
        .and_then(|s| s.strip_suffix("_1_1"))
        .expect("id1 format");
    let seed2 = parts[1]
        .strip_prefix("seed-reuse::sub::h")
        .and_then(|s| s.strip_suffix("_1_2"))
        .expect("id2 format");
    assert_eq!(seed1.len(), 16);
    assert_eq!(seed1, seed2, "second detach in later turn must read back same seed");

    rt.shutdown(None).await;
}

#[tokio::test]
async fn refused_detach_takes_no_seed_and_no_position() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Child",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            // Multiple refused detaches before the first real detach must not consume position 1.
            assert!(ctx.schedule_timer(Duration::from_secs(1)).detach_handle().is_err());
            assert!(
                ctx.schedule_sub_orchestration_with_id("Child", "exp", "x")
                    .detach_handle()
                    .is_err()
            );
            assert!(
                ctx.schedule_sub_orchestration("Child", "x")
                    .map(|r| r)
                    .detach_handle()
                    .is_err()
            );
            let h1 = ctx.schedule_sub_orchestration("Child", "real").detach_handle()?;
            let _ = ctx.wait_on(&h1).await?.take()?;
            Ok(h1.id().to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("refused-no-pos", "Parent", "")
        .await
        .expect("start");
    let id1 = completed_output(
        client
            .wait_for_orchestration("refused-no-pos", Duration::from_secs(5))
            .await
            .expect("wait"),
    );
    assert!(
        id1.ends_with("_1_1"),
        "first successful detach after refused detaches must get position 1: {id1}"
    );

    rt.shutdown(None).await;
}

#[tokio::test]
async fn cancel_and_reply_of_old_lifetime_never_reach_new_child() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |ctx: OrchestrationContext, input: String| async move {
            ctx.schedule_timer(Duration::from_millis(80)).await;
            Ok(format!("child:{input}"))
        })
        .register("Parent", |ctx: OrchestrationContext, input: String| async move {
            let h = ctx.schedule_sub_orchestration("Child", input).detach_handle()?;
            let out = ctx.wait_on(&h).await?.take()?;
            Ok(format!("{}={out}", h.id()))
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    // Lifetime 1
    client
        .start_orchestration("lifetime-owner", "Parent", "old")
        .await
        .expect("start1");
    let out1 = completed_output(
        client
            .wait_for_orchestration("lifetime-owner", Duration::from_secs(5))
            .await
            .expect("wait1"),
    );
    let old_handle_id = out1.split('=').next().expect("old handle id").to_string();
    let old_seed_hex = old_handle_id
        .strip_prefix("lifetime-owner::sub::h")
        .and_then(|s| s.strip_suffix("_1_1"))
        .expect("old seed hex");
    let old_seed = u64::from_str_radix(old_seed_hex, 16).expect("hex");

    // Delete lifetime 1 and start lifetime 2 with the same owner instance id.
    store.delete_instance("lifetime-owner", true).await.expect("delete");
    client
        .start_orchestration("lifetime-owner", "Parent", "new")
        .await
        .expect("start2");

    // Inject BOTH a cancel targeting the old child id AND a late reply from the old child's seed.
    store
        .enqueue_for_orchestrator(
            WorkItem::CancelInstance {
                instance: old_handle_id.clone(),
                reason: "stale-cancel".to_string(),
            },
            None,
        )
        .await
        .expect("enqueue stale cancel");
    store
        .enqueue_for_orchestrator(
            WorkItem::SubOrchCompleted {
                parent_instance: "lifetime-owner".to_string(),
                parent_execution_id: old_seed,
                parent_id: (1u64 << 52) + (1u64 << 20) + 1,
                result: "stale-old-reply".to_string(),
            },
            None,
        )
        .await
        .expect("enqueue stale reply");

    // Lifetime 2's child must complete uncancelled with "new", ignoring the old reply.
    let out2 = completed_output(
        client
            .wait_for_orchestration("lifetime-owner", Duration::from_secs(5))
            .await
            .expect("wait2"),
    );
    assert!(
        out2.ends_with("=child:new"),
        "new lifetime must receive its own child's result, got: {out2}"
    );
    assert_ne!(out2.split('=').next().unwrap(), old_handle_id);

    rt.shutdown(None).await;
}

// ============================================================================
// H3, H4, H5, H16, H17: Start/cancel commit semantics and dropped waits
// ============================================================================

#[tokio::test]
async fn detach_then_rollover_in_one_turn_starts_child_once() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let child_starts = Arc::new(AtomicUsize::new(0));
    let child_starts_c = child_starts.clone();

    let activities = ActivityRegistry::builder()
        .register("MarkStarted", move |_ctx, input: String| {
            let c = child_starts_c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            }
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |ctx: OrchestrationContext, input: String| async move {
            ctx.schedule_activity("MarkStarted", input).await
        })
        .register("Parent", |ctx: OrchestrationContext, input: String| async move {
            if input == "first" {
                let h = ctx
                    .schedule_sub_orchestration("Child", "from-rollover")
                    .detach_handle()?;
                // Roll over in the SAME turn as detach (rule H3).
                return ctx.continue_as_new_typed(&h).await;
            }
            // Execution 2 receives the carried handle, waits on it, and takes the result.
            let h: DurableHandle = serde_json::from_str(&input).map_err(|e| e.to_string())?;
            let result = ctx.wait_on(&h).await?.take()?;
            Ok(format!("{}|{}", h.id(), result))
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("detach-rollover", "Parent", "first")
        .await
        .expect("start");
    let parent_output = completed_output(
        client
            .wait_for_orchestration("detach-rollover", Duration::from_secs(5))
            .await
            .expect("wait"),
    );
    let (child_id, taken_result) = parent_output
        .split_once('|')
        .expect("expected child_id|result output from Parent E2");
    assert_eq!(taken_result, "from-rollover");

    // The child detached in the rollover turn MUST start and complete once!
    let child_status = client
        .wait_for_orchestration(child_id, Duration::from_secs(5))
        .await
        .expect("wait child");
    assert_eq!(completed_output(child_status), "from-rollover");
    assert_eq!(child_starts.load(Ordering::SeqCst), 1);

    rt.shutdown(None).await;
}

#[tokio::test]
async fn detach_release_return_sends_no_start_and_no_cancel() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let child_starts = Arc::new(AtomicUsize::new(0));
    let child_starts_c = child_starts.clone();

    let activities = ActivityRegistry::builder()
        .register("ShouldNotRun", move |_ctx, _| {
            let c = child_starts_c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok("ran".to_string())
            }
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_activity("ShouldNotRun", "").await
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "in").detach_handle()?;
            ctx.release_handle(&h)?;
            Ok(h.id().to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("detach-rel-ret", "Parent", "")
        .await
        .expect("start");
    let child_id = completed_output(
        client
            .wait_for_orchestration("detach-rel-ret", Duration::from_secs(5))
            .await
            .expect("wait"),
    );

    // Allow a brief settle window to verify no StartOrchestration or CancelInstance reached the child.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(child_starts.load(Ordering::SeqCst), 0);
    assert!(
        store.read(&child_id).await.expect("read child").is_empty(),
        "terminal turn must not start a child detached in that turn (H4)"
    );
    let depths = store.get_queue_depths().await.expect("depths");
    assert_eq!(
        depths.orchestrator_queue, 0,
        "no orphan CancelInstance may remain in orchestrator queue (H16)"
    );

    rt.shutdown(None).await;
}

#[tokio::test]
async fn dropped_wait_writes_nothing_and_cancels_nothing() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_timer(Duration::from_millis(120)).await;
            Ok("survived-drops".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "").detach_handle()?;
            // Drop an unpolled wait.
            drop(ctx.wait_on(&h));
            // Drop a wait that loses a race against a short timer.
            match ctx
                .select2(ctx.wait_on(&h), ctx.schedule_timer(Duration::from_millis(30)))
                .await
            {
                Either2::First(c) => return Ok(c?.take()?),
                Either2::Second(()) => {}
            }
            // Drop a wait that loses a race against an immediately ready future.
            match ctx.select2(ctx.wait_on(&h), std::future::ready(())).await {
                Either2::First(c) => return Ok(c?.take()?),
                Either2::Second(()) => {}
            }
            // Final wait takes the result cleanly.
            Ok(ctx.wait_on(&h).await?.take()?)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("dropped-wait", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("dropped-wait", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "survived-drops");

    let history = store.read("dropped-wait").await.expect("read");
    // Expected events: Started, SubOrchScheduled(handle), TimerCreated, TimerFired, HandleSettled, HandleReleased, Completed.
    assert!(
        !history.iter().any(|e| matches!(
            e.kind,
            EventKind::SubOrchestrationCancelRequested { .. } | EventKind::HandleCancelRequested { .. }
        )),
        "dropped waits must never emit cancel events"
    );
    assert_eq!(
        history.len(),
        7,
        "waits must write zero history events; got {history:?}"
    );
    rt.shutdown(None).await;
}

// ============================================================================
// H7, H8, H9, H10, H11, H12, H13: Wait, Claim, Take, Typed Take
// ============================================================================

#[tokio::test]
async fn wait_on_failed_child_yields_claim_and_take_returns_failure() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("FailingChild", |_ctx: OrchestrationContext, _| async move {
            Err("child-boom".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("FailingChild", "").detach_handle()?;
            let claim = ctx.wait_on(&h).await?;
            let err = claim.take().expect_err("failed child take must return Err(Failed)");
            match err {
                DurableHandleError::Failed(ErrorDetails::Application {
                    kind: AppErrorKind::OrchestrationFailed,
                    message,
                    ..
                }) => {
                    assert_eq!(message, "child-boom");
                }
                other => panic!("expected Failed(Application), got {other:?}"),
            }
            // Take released the handle; subsequent wait returns Unknown.
            assert_eq!(ctx.wait_on(&h).await.err(), Some(DurableHandleError::Unknown));
            Ok("handled-failure".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("failed-child", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("failed-child", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "handled-failure");
    rt.shutdown(None).await;
}

#[tokio::test]
async fn wait_fails_unknown_after_release_take_or_foreign_handle() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Child",
            |_ctx: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .register("SlowChild", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_timer(Duration::from_secs(30)).await;
            Ok("never".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            // 1. Foreign / never-detached handle
            let foreign = foreign_handle("other-owner::sub::h5f3a61c2d4e5b7a8_1_1");
            assert_eq!(ctx.wait_on(&foreign).await.err(), Some(DurableHandleError::Unknown));
            assert_eq!(ctx.cancel_handle(&foreign, "r"), Err(DurableHandleError::Unknown));
            assert_eq!(ctx.release_handle(&foreign), Err(DurableHandleError::Unknown));
            assert_eq!(DurableHandleError::Unknown.to_string(), "unknown handle");

            // 2. After take
            let h1 = ctx.schedule_sub_orchestration("Child", "v").detach_handle()?;
            let v = ctx.wait_on(&h1).await?.take()?;
            assert_eq!(v, "v");
            assert_eq!(ctx.wait_on(&h1).await.err(), Some(DurableHandleError::Unknown));

            // 3. Pending wait fails with Unknown when another branch releases the handle
            let h2 = ctx.schedule_sub_orchestration("SlowChild", "").detach_handle()?;
            let (w_res, r_res) = ctx
                .join2(async { ctx.wait_on(&h2).await }, async { ctx.release_handle(&h2) })
                .await;
            assert_eq!(r_res, Ok(()));
            assert_eq!(w_res.err(), Some(DurableHandleError::Unknown));

            // 4. Subsequent wait after release also fails with Unknown
            assert_eq!(ctx.wait_on(&h2).await.err(), Some(DurableHandleError::Unknown));
            Ok("all-unknown".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("unknown-checks", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("unknown-checks", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "all-unknown");
    rt.shutdown(None).await;
}

#[tokio::test]
async fn take_returns_payload_unchanged() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let payload = "  raw:payload\nwith \"quotes\" & unicode \u{1F980}  ";
    let payload_c = payload.to_string();

    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", move |_ctx: OrchestrationContext, _| {
            let p = payload_c.clone();
            async move { Ok(p) }
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "").detach_handle()?;
            let got = ctx.wait_on(&h).await?.take()?;
            Ok(got)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("raw-payload", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("raw-payload", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), payload);
    rt.shutdown(None).await;
}

#[tokio::test]
async fn take_twice_returns_unknown_and_one_release_event() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |_ctx: OrchestrationContext, _| async move {
            Ok("only-once".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("Child", "").detach_handle()?;
            let claim = ctx.wait_on(&h).await?;
            let first = claim.take()?;
            let second = claim.take();
            assert_eq!(second, Err(DurableHandleError::Unknown));
            Ok(first)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("take-twice", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("take-twice", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "only-once");

    let history = store.read("take-twice").await.expect("read");
    let release_events: Vec<&EventKind> = history
        .iter()
        .filter(|e| matches!(e.kind, EventKind::HandleReleased { .. }))
        .map(|e| &e.kind)
        .collect();
    assert_eq!(release_events.len(), 1);
    assert!(matches!(
        release_events[0],
        EventKind::HandleReleased {
            reason: HandleReleaseReason::Read,
            ..
        }
    ));
    rt.shutdown(None).await;
}

#[tokio::test]
async fn typed_take_separates_failed_from_decode() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("FailChild", |_ctx: OrchestrationContext, _| async move {
            Err("app-failure".to_string())
        })
        .register("PlainTextChild", |_ctx: OrchestrationContext, _| async move {
            Ok("not-json-plain-text".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            // Failed child: take_typed returns Err(Failed) and releases the handle.
            let h_fail = ctx.schedule_sub_orchestration("FailChild", "").detach_handle()?;
            let claim_fail = ctx.wait_on(&h_fail).await?;
            match claim_fail.take_typed::<Resp>() {
                Err(DurableHandleError::Failed(details)) => assert_eq!(details.display_message(), "app-failure"),
                other => panic!("expected Failed, got {other:?}"),
            }
            assert_eq!(claim_fail.take(), Err(DurableHandleError::Unknown));

            // Non-JSON text decodes as String under built-in Json codec (02-rust-api.md §4).
            let h_text = ctx.schedule_sub_orchestration("PlainTextChild", "").detach_handle()?;
            let s: String = ctx.wait_on(&h_text).await?.take_typed()?;
            assert_eq!(s, "not-json-plain-text");
            Ok("separated".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("typed-sep", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("typed-sep", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "separated");
    rt.shutdown(None).await;
}

#[tokio::test]
async fn failed_typed_decode_then_raw_take_returns_payload() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("TextChild", |_ctx: OrchestrationContext, _| async move {
            Ok("not-a-number".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("TextChild", "").detach_handle()?;
            let claim = ctx.wait_on(&h).await?;
            match claim.take_typed::<u64>() {
                Err(DurableHandleError::Decode(_)) => {}
                other => panic!("expected Decode error, got {other:?}"),
            }
            // Record must stay settled, so raw take still returns the payload and releases once.
            let raw = claim.take()?;
            assert_eq!(raw, "not-a-number");
            assert_eq!(claim.take(), Err(DurableHandleError::Unknown));
            Ok(raw)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("decode-then-raw", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("decode-then-raw", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "not-a-number");

    let history = store.read("decode-then-raw").await.expect("read");
    assert_eq!(
        history
            .iter()
            .filter(|e| matches!(e.kind, EventKind::HandleReleased { .. }))
            .count(),
        1,
        "decode failure must not emit HandleReleased"
    );
    rt.shutdown(None).await;
}

#[tokio::test]
async fn claim_dropped_in_join_is_carried_with_result() {
    // Rule H13 (in-execution half; rollover carry comes in p3b):
    // h1 finishes quickly (20ms), h2 takes longer (200ms). join2(wait(h1), wait(h2)) races a 60ms timer.
    // The timer wins and drops the join holding h1's claim. Neither result is lost; later waits take both.
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("Fast", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_timer(Duration::from_millis(15)).await;
            Ok("fast-val".to_string())
        })
        .register("Slow", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_timer(Duration::from_millis(200)).await;
            Ok("slow-val".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h1 = ctx.schedule_sub_orchestration("Fast", "").detach_handle()?;
            let h2 = ctx.schedule_sub_orchestration("Slow", "").detach_handle()?;
            let both = ctx.join2(ctx.wait_on(&h1), ctx.wait_on(&h2));
            let limit = ctx.schedule_timer(Duration::from_millis(80));
            match ctx.select2(both, limit).await {
                Either2::First((a, b)) => Ok(format!("{}+{}", a?.take()?, b?.take()?)),
                Either2::Second(()) => {
                    // Join was dropped with h1's claim inside; h1 remains settled!
                    let a = ctx.wait_on(&h1).await?.take()?;
                    let b = ctx.wait_on(&h2).await?.take()?;
                    Ok(format!("recovered:{a}+{b}"))
                }
            }
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("dropped-claim", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("dropped-claim", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "recovered:fast-val+slow-val");
    rt.shutdown(None).await;
}

// ============================================================================
// H14, H15: cancel_handle and release_handle
// ============================================================================

#[tokio::test]
async fn cancel_handle_keeps_record_until_reply() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("LongChild", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_timer(Duration::from_secs(30)).await;
            Ok("never".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("LongChild", "").detach_handle()?;
            // Wait briefly so the child starts, then cancel it.
            ctx.schedule_timer(Duration::from_millis(40)).await;
            ctx.cancel_handle(&h, "time limit")?;
            // Repeated cancel_handle on CancelRequested is a no-op (writes no second event).
            ctx.cancel_handle(&h, "second reason")?;

            // Record stays live; wait yields a claim with the child's Cancelled failure.
            let claim = ctx.wait_on(&h).await?;
            // cancel_handle on Settled is also a no-op.
            ctx.cancel_handle(&h, "after settle")?;

            let err = claim.take().expect_err("cancelled child take must return Err(Failed)");
            assert_eq!(err.to_string(), "canceled: time limit");
            match err {
                DurableHandleError::Failed(ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { reason },
                    ..
                }) => assert_eq!(reason, "time limit"),
                other => panic!("expected Cancelled failure, got {other:?}"),
            }
            Ok("cancelled-ok".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("cancel-keeps", "Parent", "")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("cancel-keeps", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(completed_output(status), "cancelled-ok");

    let history = store.read("cancel-keeps").await.expect("read");
    assert_eq!(
        history
            .iter()
            .filter(|e| matches!(e.kind, EventKind::HandleCancelRequested { .. }))
            .count(),
        1,
        "repeated cancel_handle must write only one HandleCancelRequested event"
    );
    rt.shutdown(None).await;
}

#[tokio::test]
async fn release_handle_cancels_child_and_drops_late_reply() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let activities = ActivityRegistry::builder().build();
    let orchestrations = OrchestrationRegistry::builder()
        .register("LongChild", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_timer(Duration::from_secs(30)).await;
            Ok("never".to_string())
        })
        .register("Parent", |ctx: OrchestrationContext, _| async move {
            let h = ctx.schedule_sub_orchestration("LongChild", "").detach_handle()?;
            // Let child start first.
            ctx.schedule_timer(Duration::from_millis(40)).await;
            ctx.release_handle(&h)?;
            assert_eq!(ctx.wait_on(&h).await.err(), Some(DurableHandleError::Unknown));
            // Wait long enough for the child's Cancelled reply to arrive and be dropped cleanly.
            ctx.schedule_timer(Duration::from_millis(120)).await;
            Ok(h.id().to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("release-cancels", "Parent", "")
        .await
        .expect("start");
    let child_id = completed_output(
        client
            .wait_for_orchestration("release-cancels", Duration::from_secs(5))
            .await
            .expect("wait"),
    );

    // Child must have terminated as Failed(Cancelled).
    let child_status = client
        .wait_for_orchestration(&child_id, Duration::from_secs(5))
        .await
        .expect("wait child");
    assert!(
        matches!(
            child_status,
            OrchestrationStatus::Failed {
                details: ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { .. },
                    ..
                },
                ..
            }
        ),
        "expected cancelled child, got {child_status:?}"
    );

    // Parent history must NOT contain HandleSettled for the released handle.
    let history = store.read("release-cancels").await.expect("read");
    assert!(
        !history
            .iter()
            .any(|e| matches!(e.kind, EventKind::HandleSettled { .. })),
        "late reply after release must be dropped without HandleSettled: {history:?}"
    );
    rt.shutdown(None).await;
}

#[tokio::test]
async fn cancel_after_unseen_reply_keeps_result() {
    // 03-runtime-design.md §6 & 05-plan.md §6 (H14):
    // In a single batch, TimerFired arrives BEFORE the child's SubOrchCompleted reply.
    // User code sees TimerFired first and calls cancel_handle(&h) while its code view still sees Running.
    // Then apply_history_event reaches HandleSettled in the same turn, advancing code view to Settled.
    // The real result is preserved (not overwritten by cancel), and replay succeeds identically.
    use duroxide::runtime::replay_engine::ReplayEngine;

    let handler: Arc<dyn duroxide::OrchestrationHandler> = Arc::new({
        struct H;
        #[async_trait::async_trait]
        impl duroxide::OrchestrationHandler for H {
            async fn invoke(&self, ctx: OrchestrationContext, _: String) -> Result<String, String> {
                let h = ctx.schedule_sub_orchestration("Child", "").detach_handle()?;
                ctx.schedule_timer(Duration::from_millis(10)).await;
                ctx.cancel_handle(&h, "late-cancel")?;
                let out = ctx.wait_on(&h).await?.take()?;
                ctx.schedule_timer(Duration::from_millis(10)).await;
                Ok(out)
            }
        }
        H
    });

    // Turn 1: detach + timer 1.
    let mut started = duroxide::Event::with_event_id(
        1,
        "cancel-unseen",
        1,
        None,
        EventKind::OrchestrationStarted {
            name: "Parent".to_string(),
            version: "1.0.0".to_string(),
            input: String::new(),
            parent_instance: None,
            parent_id: None,
            parent_execution_id: None,
            carry_forward_events: None,
            initial_custom_status: None,
            carried_handles: None,
            owned_activities_unsupported: None,
        },
    );
    started.duroxide_version = "0.4.0".into();

    let mut e1 = ReplayEngine::new("cancel-unseen".to_string(), 1, vec![started]);
    let r1 = e1.execute_orchestration(handler.clone(), String::new(), "Parent".into(), "1.0.0".into(), "w1");
    assert!(matches!(r1, duroxide::runtime::replay_engine::TurnResult::Continue));
    let h1 = e1.final_history();
    let handle_id = h1
        .iter()
        .find_map(|e| match &e.kind {
            EventKind::SubOrchestrationScheduled { handle: Some(h), .. } => Some(h.clone()),
            _ => None,
        })
        .expect("handle scheduled");
    let seed_hex = handle_id
        .strip_prefix("cancel-unseen::sub::h")
        .and_then(|s| s.strip_suffix("_1_1"))
        .expect("seed");
    let seed = u64::from_str_radix(seed_hex, 16).expect("hex");

    // Turn 2: single batch delivers TimerFired (#3) BEFORE SubOrchCompleted(real-result).
    let mut e2 = ReplayEngine::new("cancel-unseen".to_string(), 1, h1);
    e2.prep_completions(vec![
        WorkItem::TimerFired {
            instance: "cancel-unseen".to_string(),
            execution_id: 1,
            id: 3,
            fire_at_ms: 1000,
        },
        WorkItem::SubOrchCompleted {
            parent_instance: "cancel-unseen".to_string(),
            parent_execution_id: seed,
            parent_id: (1u64 << 52) + (1u64 << 20) + 1,
            result: "real-result".to_string(),
        },
    ]);
    let r2 = e2.execute_orchestration(handler.clone(), String::new(), "Parent".into(), "1.0.0".into(), "w1");
    assert!(
        matches!(r2, duroxide::runtime::replay_engine::TurnResult::Continue),
        "expected Continue on timer 2, got {r2:?}"
    );
    let h2 = e2.final_history();

    // Verify HandleSettled, HandleCancelRequested, HandleReleased(Read), and TimerCreated #2 are all present.
    assert!(h2.iter().any(|e| matches!(e.kind, EventKind::HandleSettled { .. })));
    assert!(
        h2.iter()
            .any(|e| matches!(e.kind, EventKind::HandleCancelRequested { .. }))
    );
    assert!(h2.iter().any(|e| matches!(
        e.kind,
        EventKind::HandleReleased {
            reason: HandleReleaseReason::Read,
            ..
        }
    )));

    // Turn 3: timer 2 fires -> replays the whole history including HandleSettled before HandleCancelRequested!
    let timer2_id = h2
        .iter()
        .rev()
        .find(|e| matches!(e.kind, EventKind::TimerCreated { .. }))
        .expect("timer 2")
        .event_id();
    let mut e3 = ReplayEngine::new("cancel-unseen".to_string(), 1, h2);
    e3.prep_completions(vec![WorkItem::TimerFired {
        instance: "cancel-unseen".to_string(),
        execution_id: 1,
        id: timer2_id,
        fire_at_ms: 2000,
    }]);
    let r3 = e3.execute_orchestration(handler, String::new(), "Parent".into(), "1.0.0".into(), "w1");
    match r3 {
        duroxide::runtime::replay_engine::TurnResult::Completed(out) => assert_eq!(out, "real-result"),
        other => panic!("expected Completed(real-result), got {other:?}"),
    }
}
