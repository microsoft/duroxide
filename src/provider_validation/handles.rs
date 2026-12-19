// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Provider validation tests for durable handles (Task 12; rules H3, H15, H18, H22, H26).
//!
//! Every provider implementation registers these tests to verify that handle events,
//! `carried_handles` on `OrchestrationStarted` and `WorkItem::ContinueAsNew`, rollover
//! carry, release cancellation, owner-end cancellation, and unmatched-reply handling
//! work cleanly over real storage transactions.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::provider_validation::ProviderFactory;
use crate::providers::{ExecutionMetadata, Provider, WorkItem};
use crate::runtime::registry::ActivityRegistry;
use crate::runtime::{self, RuntimeOptions};
use crate::{
    AppErrorKind, CarriedHandle, CarriedState, Client, DurableHandle, ErrorDetails, Event, EventKind, HandleKind,
    HandleOutcome, HandleReleaseReason, INITIAL_EXECUTION_ID, OrchestrationContext, OrchestrationRegistry,
    OrchestrationStatus,
};

fn fast_options() -> RuntimeOptions {
    RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        ..Default::default()
    }
}

async fn find_scheduled_handle(store: &Arc<dyn Provider>, instance: &str, exec_id: u64, child_name: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let hist = store.read_with_execution(instance, exec_id).await.unwrap_or_default();
        for e in &hist {
            if let EventKind::SubOrchestrationScheduled {
                name, handle: Some(h), ..
            } = &e.kind
                && name == child_name
            {
                return h.clone();
            }
        }
        assert!(
            Instant::now() <= deadline,
            "timed out finding scheduled handle {child_name} on {instance} exec {exec_id}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

/// Verify that all durable-handle history events and `carried_handles` fields on
/// `EventKind::OrchestrationStarted` and `WorkItem::ContinueAsNew` persist and round-trip
/// through the provider unchanged.
pub async fn test_new_events_and_fields_round_trip<F: ProviderFactory>(factory: &F) {
    let provider = factory.create_provider().await;
    let instance = "pv-handles-round-trip";
    let handle_running = format!("{instance}::sub::h5f3a61c2d4e5b7a8_1_1");
    let handle_cancel = format!("{instance}::sub::h5f3a61c2d4e5b7a8_1_2");
    let handle_settled = format!("{instance}::sub::h5f3a61c2d4e5b7a8_1_3");

    let carried = vec![
        CarriedHandle {
            id: handle_running.clone(),
            kind: HandleKind::SubOrchestration,
            state: CarriedState::Running,
        },
        CarriedHandle {
            id: handle_cancel.clone(),
            kind: HandleKind::SubOrchestration,
            state: CarriedState::CancelRequested,
        },
        CarriedHandle {
            id: handle_settled.clone(),
            kind: HandleKind::SubOrchestration,
            state: CarriedState::Settled(HandleOutcome::Completed {
                result: "carried-ok".to_string(),
            }),
        },
    ];

    provider
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: instance.to_string(),
                orchestration: "RoundTripOrch".to_string(),
                input: "e1".to_string(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: INITIAL_EXECUTION_ID,
            },
            None,
        )
        .await
        .expect("enqueue start");

    let (_item, lock_token, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .expect("fetch e1")
        .expect("e1 item");

    let e1_events = vec![
        Event::with_event_id(
            1,
            instance,
            1,
            None,
            EventKind::OrchestrationStarted {
                name: "RoundTripOrch".to_string(),
                version: "1.0.0".to_string(),
                input: "e1".to_string(),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                carry_forward_events: None,
                initial_custom_status: None,
                carried_handles: None,
            },
        ),
        Event::with_event_id(
            2,
            instance,
            1,
            None,
            EventKind::SubOrchestrationScheduled {
                name: "Child".to_string(),
                instance: handle_running.clone(),
                input: "1".to_string(),
                handle: Some(handle_running.clone()),
            },
        ),
        Event::with_event_id(
            3,
            instance,
            1,
            None,
            EventKind::HandleCancelRequested {
                handle: handle_cancel.clone(),
                reason: "stop".to_string(),
            },
        ),
        Event::with_event_id(
            4,
            instance,
            1,
            None,
            EventKind::HandleSettled {
                handle: handle_settled.clone(),
                outcome: HandleOutcome::Failed {
                    details: ErrorDetails::Application {
                        kind: AppErrorKind::OrchestrationFailed,
                        message: "boom".to_string(),
                        retryable: false,
                    },
                },
            },
        ),
        Event::with_event_id(
            5,
            instance,
            1,
            None,
            EventKind::HandleReleased {
                handle: handle_settled.clone(),
                reason: HandleReleaseReason::Read,
            },
        ),
        Event::with_event_id(
            6,
            instance,
            1,
            None,
            EventKind::OrchestrationContinuedAsNew {
                input: "e2".to_string(),
            },
        ),
    ];

    provider
        .ack_orchestration_item(
            &lock_token,
            1,
            e1_events.clone(),
            vec![],
            vec![WorkItem::ContinueAsNew {
                instance: instance.to_string(),
                orchestration: "RoundTripOrch".to_string(),
                input: "e2".to_string(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                carry_forward_events: vec![],
                initial_custom_status: None,
                carried_handles: Some(carried.clone()),
            }],
            ExecutionMetadata {
                status: Some("ContinuedAsNew".to_string()),
                output: Some("e2".to_string()),
                orchestration_name: Some("RoundTripOrch".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                parent_instance_id: None,
                pinned_duroxide_version: Some(semver::Version::parse(env!("CARGO_PKG_VERSION")).unwrap()),
            },
            vec![],
        )
        .await
        .expect("ack e1");

    // Verify E1 events persisted identically.
    let read_e1 = provider.read_with_execution(instance, 1).await.expect("read e1");
    assert_eq!(read_e1.len(), e1_events.len());
    for (actual, expected) in read_e1.iter().zip(e1_events.iter()) {
        assert_eq!(actual.kind, expected.kind);
    }

    // Fetch E2 ContinueAsNew message and verify `carried_handles` survived the queue round-trip.
    let (item2, lock_token2, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .expect("fetch e2")
        .expect("e2 item");
    let received_carried = item2
        .messages
        .iter()
        .find_map(|m| match m {
            WorkItem::ContinueAsNew { carried_handles, .. } => carried_handles.clone(),
            _ => None,
        })
        .expect("ContinueAsNew must preserve carried_handles through provider queue");
    assert_eq!(received_carried, carried);

    // Persist E2 OrchestrationStarted with carried_handles and read back.
    let e2_started = Event::with_event_id(
        1,
        instance,
        2,
        None,
        EventKind::OrchestrationStarted {
            name: "RoundTripOrch".to_string(),
            version: "1.0.0".to_string(),
            input: "e2".to_string(),
            parent_instance: None,
            parent_id: None,
            parent_execution_id: None,
            carry_forward_events: None,
            initial_custom_status: None,
            carried_handles: Some(carried.clone()),
        },
    );
    let e2_done = Event::with_event_id(
        2,
        instance,
        2,
        None,
        EventKind::OrchestrationCompleted {
            output: "ok".to_string(),
        },
    );
    provider
        .ack_orchestration_item(
            &lock_token2,
            2,
            vec![e2_started.clone(), e2_done],
            vec![],
            vec![],
            ExecutionMetadata {
                status: Some("Completed".to_string()),
                output: Some("ok".to_string()),
                orchestration_name: Some("RoundTripOrch".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                parent_instance_id: None,
                pinned_duroxide_version: Some(semver::Version::parse(env!("CARGO_PKG_VERSION")).unwrap()),
            },
            vec![],
        )
        .await
        .expect("ack e2");

    let read_e2 = provider.read_with_execution(instance, 2).await.expect("read e2");
    assert_eq!(read_e2[0].kind, e2_started.kind);
}

/// Verify end-to-end rollover carry across `continue_as_new` (rules H3, H18).
pub async fn test_handle_result_survives_rollover<F: ProviderFactory>(factory: &F) {
    let provider = factory.create_provider().await;
    let orchestrations = OrchestrationRegistry::builder()
        .register("ExportChild", |ctx: OrchestrationContext, job: String| async move {
            ctx.schedule_wait("finish_export").await;
            Ok(format!("export:{job}"))
        })
        .register("Supervisor", |ctx: OrchestrationContext, input: String| async move {
            if input == "start" {
                let h = ctx.schedule_sub_orchestration("ExportChild", "42").detach_handle()?;
                return ctx.continue_as_new_typed(&h).await;
            }
            let h: DurableHandle = serde_json::from_str(&input).map_err(|e| e.to_string())?;
            Ok(ctx.wait_on(&h).await?.take()?)
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        provider.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(provider.clone());
    client
        .start_orchestration("pv-rollover", "Supervisor", "start")
        .await
        .expect("start");

    let child_id = find_scheduled_handle(&provider, "pv-rollover", 1, "ExportChild").await;
    client
        .raise_event(&child_id, "finish_export", "ok")
        .await
        .expect("raise");

    let status = client
        .wait_for_orchestration("pv-rollover", Duration::from_secs(10))
        .await
        .expect("wait");
    rt.shutdown(None).await;

    match status {
        OrchestrationStatus::Completed { output, .. } => assert_eq!(output, "export:42"),
        other => panic!("expected Completed, got {other:?}"),
    }
}

/// Verify releasing a running handle cancels its child and drops any late reply (rule H15).
pub async fn test_handle_release_cancels_and_drops_late_reply<F: ProviderFactory>(factory: &F) {
    let provider = factory.create_provider().await;
    let orchestrations = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("unreachable".to_string())
        })
        .register("Owner", |ctx: OrchestrationContext, _input: String| async move {
            let h = ctx.schedule_sub_orchestration("WaitChild", "1").detach_handle()?;
            ctx.schedule_timer(Duration::from_millis(40)).await;
            ctx.release_handle(&h)?;
            ctx.schedule_wait("finish_owner").await;
            Ok("owner-ok".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        provider.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(provider.clone());
    client
        .start_orchestration("pv-release", "Owner", "")
        .await
        .expect("start");

    let child_id = find_scheduled_handle(&provider, "pv-release", 1, "WaitChild").await;
    let child_st = client
        .wait_for_orchestration(&child_id, Duration::from_secs(10))
        .await
        .expect("child cancelled");
    assert!(
        matches!(child_st, OrchestrationStatus::Failed { .. }),
        "released child must be cancelled, got {child_st:?}"
    );

    client
        .raise_event("pv-release", "finish_owner", "go")
        .await
        .expect("raise");
    let owner_st = client
        .wait_for_orchestration("pv-release", Duration::from_secs(10))
        .await
        .expect("owner done");
    rt.shutdown(None).await;

    match owner_st {
        OrchestrationStatus::Completed { output, .. } => assert_eq!(output, "owner-ok"),
        other => panic!("expected Completed, got {other:?}"),
    }
}

/// Verify ending an owner cancels carried running owned children (rule H22).
pub async fn test_handle_owner_end_cancels_carried_children<F: ProviderFactory>(factory: &F) {
    let provider = factory.create_provider().await;
    let orchestrations = OrchestrationRegistry::builder()
        .register("WaitChild", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("never").await;
            Ok("unreachable".to_string())
        })
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            if input == "e1" {
                let _h = ctx.schedule_sub_orchestration("WaitChild", "1").detach_handle()?;
                return ctx.continue_as_new("e2").await;
            }
            Ok("done-without-waiting".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        provider.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(provider.clone());
    client
        .start_orchestration("pv-owner-end", "Owner", "e1")
        .await
        .expect("start");

    let owner_st = client
        .wait_for_orchestration("pv-owner-end", Duration::from_secs(10))
        .await
        .expect("owner done");
    assert!(matches!(owner_st, OrchestrationStatus::Completed { .. }));

    let child_id = find_scheduled_handle(&provider, "pv-owner-end", 1, "WaitChild").await;
    let child_st = client
        .wait_for_orchestration(&child_id, Duration::from_secs(10))
        .await
        .expect("carried child cancelled");
    rt.shutdown(None).await;
    assert!(
        matches!(child_st, OrchestrationStatus::Failed { .. }),
        "carried running child must be cancelled when owner ends, got {child_st:?}"
    );
}

/// Verify an unmatched handle reply is dropped without failing the owner (rule H26).
pub async fn test_handle_unmatched_reply_dropped_without_failing_owner<F: ProviderFactory>(factory: &F) {
    let provider = factory.create_provider().await;
    let orchestrations = OrchestrationRegistry::builder()
        .register("Owner", |ctx: OrchestrationContext, _input: String| async move {
            ctx.schedule_wait("finish").await;
            Ok("survived".to_string())
        })
        .build();

    let rt = runtime::Runtime::start_with_options(
        provider.clone(),
        ActivityRegistry::builder().build(),
        orchestrations,
        fast_options(),
    )
    .await;
    let client = Client::new(provider.clone());
    client
        .start_orchestration("pv-unmatched", "Owner", "")
        .await
        .expect("start");

    // Enqueue a reply naming a handle from a non-existent seed.
    provider
        .enqueue_for_orchestrator(
            WorkItem::SubOrchCompleted {
                parent_instance: "pv-unmatched".to_string(),
                parent_execution_id: 0x5f3a_61c2_d4e5_b7a8,
                parent_id: (1u64 << 52) + (1u64 << 20) + 1,
                result: "stray".to_string(),
            },
            None,
        )
        .await
        .expect("enqueue stray reply");

    tokio::time::sleep(Duration::from_millis(80)).await;
    client.raise_event("pv-unmatched", "finish", "ok").await.expect("raise");

    let status = client
        .wait_for_orchestration("pv-unmatched", Duration::from_secs(10))
        .await
        .expect("wait");
    rt.shutdown(None).await;

    match status {
        OrchestrationStatus::Completed { output, .. } => assert_eq!(output, "survived"),
        other => panic!("expected Completed, got {other:?}"),
    }
}
