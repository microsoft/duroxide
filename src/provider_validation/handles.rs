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
            schedule_id: None,
        },
        CarriedHandle {
            id: handle_cancel.clone(),
            kind: HandleKind::SubOrchestration,
            state: CarriedState::CancelRequested,
            schedule_id: None,
        },
        CarriedHandle {
            id: handle_settled.clone(),
            kind: HandleKind::SubOrchestration,
            state: CarriedState::Settled(HandleOutcome::Completed {
                result: "carried-ok".to_string(),
            }),
            schedule_id: None,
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
                owned_activities_unsupported: None,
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
            owned_activities_unsupported: None,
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

/// Verify owned-activity wire fields (`ActivityScheduled.handle`, `ActivityExecute.owned`,
/// marked `ActivityCompleted`/`ActivityFailed`, and `CarriedHandle.schedule_id`) persist
/// across rollover and survive `prune_executions` of `E1` (rules H38, H39).
pub async fn test_owned_activity_round_trip_and_prune<F: ProviderFactory>(factory: &F) {
    use crate::providers::{OwnedActivityMetadata, PruneOptions, TagFilter};

    let provider = factory.create_provider().await;
    assert!(
        provider.supports_owned_activities(),
        "provider registered for owned-activity validation must report supports_owned_activities() == true"
    );

    let instance = "pv-owned-act-prune";
    let handle_id = format!("{instance}::act::h5f3a61c2d4e5b7a8_1_1");

    provider
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: instance.to_string(),
                orchestration: "ActOwner".to_string(),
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

    let (_item, tok1, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .expect("fetch e1")
        .expect("e1 item");

    let carried = vec![CarriedHandle {
        id: handle_id.clone(),
        kind: HandleKind::Activity,
        schedule_id: Some(2),
        state: CarriedState::Running,
    }];

    // Commit E1: schedule owned activity + continue as new carrying schedule_id=2.
    provider
        .ack_orchestration_item_with_owned_cancels(
            &tok1,
            1,
            vec![
                Event::with_event_id(
                    1,
                    instance,
                    1,
                    None,
                    EventKind::OrchestrationStarted {
                        name: "ActOwner".to_string(),
                        version: "1.0.0".to_string(),
                        input: "e1".to_string(),
                        parent_instance: None,
                        parent_id: None,
                        parent_execution_id: None,
                        carry_forward_events: None,
                        initial_custom_status: None,
                        carried_handles: None,
                        owned_activities_unsupported: None,
                    },
                ),
                Event::with_event_id(
                    2,
                    instance,
                    1,
                    None,
                    EventKind::ActivityScheduled {
                        name: "Export".to_string(),
                        input: "job-1".to_string(),
                        session_id: Some("s9".to_string()),
                        tag: Some("gpu".to_string()),
                        handle: Some(handle_id.clone()),
                    },
                ),
                Event::with_event_id(
                    3,
                    instance,
                    1,
                    None,
                    EventKind::OrchestrationContinuedAsNew {
                        input: "e2".to_string(),
                    },
                ),
            ],
            vec![WorkItem::ActivityExecute {
                instance: instance.to_string(),
                execution_id: 1,
                id: 2,
                name: "Export".to_string(),
                input: "job-1".to_string(),
                session_id: Some("s9".to_string()),
                tag: Some("gpu".to_string()),
                owned: Some(OwnedActivityMetadata {
                    handle: handle_id.clone(),
                    orchestration_name: "ActOwner".to_string(),
                    orchestration_version: "1.0.0".to_string(),
                }),
            }],
            vec![WorkItem::ContinueAsNew {
                instance: instance.to_string(),
                orchestration: "ActOwner".to_string(),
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
                orchestration_name: Some("ActOwner".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                ..Default::default()
            },
            vec![],
            vec![],
        )
        .await
        .expect("ack e1");

    // Start E2 carrying the activity record.
    let (item2, tok2, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .expect("fetch e2")
        .expect("e2 item");
    assert!(item2.messages.iter().any(|m| matches!(
        m,
        WorkItem::ContinueAsNew { carried_handles: Some(ch), .. } if ch == &carried
    )));
    provider
        .ack_orchestration_item_with_owned_cancels(
            &tok2,
            2,
            vec![Event::with_event_id(
                1,
                instance,
                2,
                None,
                EventKind::OrchestrationStarted {
                    name: "ActOwner".to_string(),
                    version: "1.0.0".to_string(),
                    input: "e2".to_string(),
                    parent_instance: None,
                    parent_id: None,
                    parent_execution_id: None,
                    carry_forward_events: None,
                    initial_custom_status: None,
                    carried_handles: Some(carried.clone()),
                    owned_activities_unsupported: None,
                },
            )],
            vec![],
            vec![],
            ExecutionMetadata {
                status: Some("Running".to_string()),
                orchestration_name: Some("ActOwner".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                ..Default::default()
            },
            vec![],
            vec![],
        )
        .await
        .expect("ack e2");

    // Prune E1 while the owned activity still sits in worker_queue.
    if let Some(admin) = provider.as_management_capability() {
        let pruned = admin
            .prune_executions(
                instance,
                PruneOptions {
                    keep_last: Some(1),
                    completed_before: None,
                },
            )
            .await
            .expect("prune e1");
        assert_eq!(pruned.executions_deleted, 1);
    }

    // Worker fetches owned activity after E1 is pruned and gets intact metadata + tag + session.
    let (work, wtok, _) = provider
        .fetch_work_item(
            Duration::from_secs(5),
            Duration::ZERO,
            Some(&crate::providers::SessionFetchConfig {
                owner_id: "w1".to_string(),
                lock_timeout: Duration::from_secs(5),
            }),
            &TagFilter::tags(["gpu"]),
        )
        .await
        .expect("fetch work")
        .expect("owned work item");
    assert!(matches!(
        &work,
        WorkItem::ActivityExecute {
            instance: i,
            execution_id: 1,
            id: 2,
            session_id: Some(s),
            tag: Some(t),
            owned: Some(meta),
            ..
        } if i == instance && s == "s9" && t == "gpu" && meta.handle == handle_id && meta.orchestration_name == "ActOwner"
    ));

    // Worker acks with marked completion; E2 receives it intact.
    provider
        .ack_work_item(
            &wtok,
            Some(WorkItem::ActivityCompleted {
                instance: instance.to_string(),
                execution_id: 1,
                id: 2,
                result: "after-prune-ok".to_string(),
                handle: Some(handle_id.clone()),
            }),
        )
        .await
        .expect("ack work");

    let (item3, tok3, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .expect("fetch e2 reply")
        .expect("e2 reply item");
    assert!(item3.messages.iter().any(|m| matches!(
        m,
        WorkItem::ActivityCompleted {
            execution_id: 1,
            id: 2,
            result,
            handle: Some(h),
            ..
        } if result == "after-prune-ok" && h == &handle_id
    )));
    provider
        .abandon_orchestration_item(&tok3, None, true)
        .await
        .expect("abandon");
}

/// Verify atomic cancel-versus-completion race on the worker queue in both winning orders,
/// handle-id matching guard, silent delete (`cancel_reply: None`), and lock-token rollback
/// (rule H40; 03-runtime-design.md §11.1).
pub async fn test_owned_activity_cancel_vs_completion_race<F: ProviderFactory>(factory: &F) {
    use crate::providers::{OwnedActivityCancel, OwnedActivityMetadata, TagFilter};

    let provider = factory.create_provider().await;
    assert!(provider.supports_owned_activities());

    // --- Order 1: Cancel wins before worker ack ---
    let inst1 = "pv-race-cancel-wins";
    let h1 = format!("{inst1}::act::h5f3a61c2d4e5b7a8_1_1");
    provider
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: inst1.to_string(),
                orchestration: "Race".to_string(),
                input: String::new(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: INITIAL_EXECUTION_ID,
            },
            None,
        )
        .await
        .unwrap();
    let (_i, tok1, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    provider
        .ack_orchestration_item_with_owned_cancels(
            &tok1,
            1,
            vec![Event::with_event_id(
                1,
                inst1,
                1,
                None,
                EventKind::OrchestrationStarted {
                    name: "Race".to_string(),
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
            )],
            vec![WorkItem::ActivityExecute {
                instance: inst1.to_string(),
                execution_id: 1,
                id: 7,
                name: "Work".to_string(),
                input: "x".to_string(),
                session_id: None,
                tag: None,
                owned: Some(OwnedActivityMetadata {
                    handle: h1.clone(),
                    orchestration_name: "Race".to_string(),
                    orchestration_version: "1.0.0".to_string(),
                }),
            }],
            vec![WorkItem::ExternalRaised {
                instance: inst1.to_string(),
                name: "trigger-cancel".to_string(),
                data: String::new(),
            }],
            ExecutionMetadata {
                status: Some("Running".to_string()),
                orchestration_name: Some("Race".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                ..Default::default()
            },
            vec![],
            vec![],
        )
        .await
        .unwrap();

    // Worker claims the work item, then owner cancels BEFORE worker acks.
    let (_w, wtok1, _) = provider
        .fetch_work_item(Duration::from_secs(5), Duration::ZERO, None, &TagFilter::Any)
        .await
        .unwrap()
        .unwrap();
    let (_i2, tok2, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();

    // Wrong handle id must NOT delete the row or enqueue a reply!
    let wrong_handle = format!("{inst1}::act::h5f3a61c2d4e5b7a9_1_1");
    let cancel_reply_h1 = WorkItem::ActivityFailed {
        instance: inst1.to_string(),
        execution_id: 1,
        id: 7,
        details: ErrorDetails::Application {
            kind: AppErrorKind::Cancelled {
                reason: "cancelled-by-owner".to_string(),
            },
            message: String::new(),
            retryable: false,
        },
        handle: Some(h1.clone()),
    };
    provider
        .ack_orchestration_item_with_owned_cancels(
            &tok2,
            1,
            vec![],
            vec![],
            vec![],
            ExecutionMetadata::default(),
            vec![],
            vec![
                OwnedActivityCancel {
                    instance: inst1.to_string(),
                    execution_id: 1,
                    activity_id: 7,
                    handle: wrong_handle.clone(),
                    cancel_reply: Some(WorkItem::ActivityFailed {
                        instance: inst1.to_string(),
                        execution_id: 1,
                        id: 7,
                        details: ErrorDetails::Application {
                            kind: AppErrorKind::Cancelled {
                                reason: "wrong".to_string(),
                            },
                            message: String::new(),
                            retryable: false,
                        },
                        handle: Some(wrong_handle),
                    }),
                },
                OwnedActivityCancel {
                    instance: inst1.to_string(),
                    execution_id: 1,
                    activity_id: 7,
                    handle: h1.clone(),
                    cancel_reply: Some(cancel_reply_h1.clone()),
                },
            ],
        )
        .await
        .unwrap();

    // Worker tries to ack completion -> MUST FAIL because cancel already deleted the row!
    assert!(
        provider
            .ack_work_item(
                &wtok1,
                Some(WorkItem::ActivityCompleted {
                    instance: inst1.to_string(),
                    execution_id: 1,
                    id: 7,
                    result: "late-worker".to_string(),
                    handle: Some(h1.clone()),
                }),
            )
            .await
            .is_err()
    );

    // Orchestrator queue must hold ONLY the marked cancellation reply for h1.
    let (item_after_cancel, tok3, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item_after_cancel.messages, vec![cancel_reply_h1]);
    provider
        .ack_orchestration_item(&tok3, 1, vec![], vec![], vec![], ExecutionMetadata::default(), vec![])
        .await
        .unwrap();

    // --- Order 2: Worker completion wins before cancel ---
    let inst2 = "pv-race-worker-wins";
    let h2 = format!("{inst2}::act::h5f3a61c2d4e5b7a8_1_1");
    provider
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: inst2.to_string(),
                orchestration: "Race".to_string(),
                input: String::new(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: INITIAL_EXECUTION_ID,
            },
            None,
        )
        .await
        .unwrap();
    let (_i, tok_a, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    provider
        .ack_orchestration_item_with_owned_cancels(
            &tok_a,
            1,
            vec![Event::with_event_id(
                1,
                inst2,
                1,
                None,
                EventKind::OrchestrationStarted {
                    name: "Race".to_string(),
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
            )],
            vec![WorkItem::ActivityExecute {
                instance: inst2.to_string(),
                execution_id: 1,
                id: 7,
                name: "Work".to_string(),
                input: "x".to_string(),
                session_id: None,
                tag: None,
                owned: Some(OwnedActivityMetadata {
                    handle: h2.clone(),
                    orchestration_name: "Race".to_string(),
                    orchestration_version: "1.0.0".to_string(),
                }),
            }],
            vec![WorkItem::ExternalRaised {
                instance: inst2.to_string(),
                name: "cancel-after-worker".to_string(),
                data: String::new(),
            }],
            ExecutionMetadata {
                status: Some("Running".to_string()),
                orchestration_name: Some("Race".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                ..Default::default()
            },
            vec![],
            vec![],
        )
        .await
        .unwrap();

    // Owner fetches the external trigger BEFORE worker completes; worker then commits completion first!
    let (_w2, wtok2, _) = provider
        .fetch_work_item(Duration::from_secs(5), Duration::ZERO, None, &TagFilter::Any)
        .await
        .unwrap()
        .unwrap();
    let (_i_b, tok_b, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();

    let worker_ok = WorkItem::ActivityCompleted {
        instance: inst2.to_string(),
        execution_id: 1,
        id: 7,
        result: "worker-won".to_string(),
        handle: Some(h2.clone()),
    };
    provider.ack_work_item(&wtok2, Some(worker_ok.clone())).await.unwrap();

    // Now owner commits cancel_handle -> row is already gone, so NO cancellation reply is enqueued!
    provider
        .ack_orchestration_item_with_owned_cancels(
            &tok_b,
            1,
            vec![],
            vec![],
            vec![],
            ExecutionMetadata::default(),
            vec![],
            vec![OwnedActivityCancel {
                instance: inst2.to_string(),
                execution_id: 1,
                activity_id: 7,
                handle: h2.clone(),
                cancel_reply: Some(WorkItem::ActivityFailed {
                    instance: inst2.to_string(),
                    execution_id: 1,
                    id: 7,
                    details: ErrorDetails::Application {
                        kind: AppErrorKind::Cancelled {
                            reason: "should-not-enqueue".to_string(),
                        },
                        message: String::new(),
                        retryable: false,
                    },
                    handle: Some(h2),
                }),
            }],
        )
        .await
        .unwrap();

    // Next fetch for inst2 must hold ONLY worker_ok (zero manufactured cancellation reply)!
    let (item_after_win, tok_c, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item_after_win.messages, vec![worker_ok]);
    provider
        .ack_orchestration_item(&tok_c, 1, vec![], vec![], vec![], ExecutionMetadata::default(), vec![])
        .await
        .unwrap();

    // --- Order 3: Silent delete (`cancel_reply: None`, used by release_handle and owner end) ---
    let inst3 = "pv-race-silent-delete";
    let h3 = format!("{inst3}::act::h5f3a61c2d4e5b7a8_1_1");
    provider
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: inst3.to_string(),
                orchestration: "Race".to_string(),
                input: String::new(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: INITIAL_EXECUTION_ID,
            },
            None,
        )
        .await
        .unwrap();
    let (_i3, tok_s1, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    provider
        .ack_orchestration_item_with_owned_cancels(
            &tok_s1,
            1,
            vec![Event::with_event_id(
                1,
                inst3,
                1,
                None,
                EventKind::OrchestrationStarted {
                    name: "Race".to_string(),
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
            )],
            vec![WorkItem::ActivityExecute {
                instance: inst3.to_string(),
                execution_id: 1,
                id: 7,
                name: "Work".to_string(),
                input: "silent".to_string(),
                session_id: None,
                tag: None,
                owned: Some(OwnedActivityMetadata {
                    handle: h3.clone(),
                    orchestration_name: "Race".to_string(),
                    orchestration_version: "1.0.0".to_string(),
                }),
            }],
            vec![WorkItem::ExternalRaised {
                instance: inst3.to_string(),
                name: "release-now".to_string(),
                data: String::new(),
            }],
            ExecutionMetadata {
                status: Some("Running".to_string()),
                orchestration_name: Some("Race".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                ..Default::default()
            },
            vec![],
            vec![],
        )
        .await
        .unwrap();

    // --- Order 4: Lock-token rollback leaves worker_queue intact and enqueues NO cancel reply ---
    let (_i3_b, tok_s2, _) = provider
        .fetch_orchestration_item(Duration::from_millis(60), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let rollback_err = provider
        .ack_orchestration_item_with_owned_cancels(
            &tok_s2,
            1,
            vec![],
            vec![],
            vec![],
            ExecutionMetadata::default(),
            vec![],
            vec![OwnedActivityCancel {
                instance: inst3.to_string(),
                execution_id: 1,
                activity_id: 7,
                handle: h3.clone(),
                cancel_reply: Some(WorkItem::ActivityFailed {
                    instance: inst3.to_string(),
                    execution_id: 1,
                    id: 7,
                    details: ErrorDetails::Application {
                        kind: AppErrorKind::Cancelled {
                            reason: "must-rollback".to_string(),
                        },
                        message: String::new(),
                        retryable: false,
                    },
                    handle: Some(h3.clone()),
                }),
            }],
        )
        .await;
    assert!(
        rollback_err.is_err(),
        "expired lock token must fail and roll back owned activity cancel transaction"
    );

    // After rollback: worker_queue MUST still hold the exact row (not deleted), and
    // orchestrator_queue holds ONLY the original ExternalRaised message (no cancel reply).
    if let Some(admin) = provider.as_management_capability() {
        let depths = admin.get_queue_depths().await.unwrap();
        assert_eq!(
            depths.worker_queue, 1,
            "rolled-back cancel must leave worker_queue row intact"
        );
    }
    let (survived_work, survived_wtok, _) = provider
        .fetch_work_item(Duration::from_secs(5), Duration::ZERO, None, &TagFilter::Any)
        .await
        .unwrap()
        .expect("rolled-back cancel must leave matching ActivityExecute row in worker_queue");
    assert!(
        matches!(
            &survived_work,
            WorkItem::ActivityExecute {
                instance,
                execution_id: 1,
                id: 7,
                owned: Some(meta),
                ..
            } if instance == inst3 && meta.handle == h3
        ),
        "unexpected surviving work item after rollback: {survived_work:?}"
    );
    provider.abandon_work_item(&survived_wtok, None, true).await.unwrap();

    let (item_after_rb, tok_s3, _) = provider
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !item_after_rb
            .messages
            .iter()
            .any(|m| matches!(m, WorkItem::ActivityFailed { .. })),
        "rolled-back cancel must not enqueue ActivityFailed: {:?}",
        item_after_rb.messages
    );

    // Now commit the silent delete (`cancel_reply: None`) under the valid lock token `tok_s3`.
    provider
        .ack_orchestration_item_with_owned_cancels(
            &tok_s3,
            1,
            vec![],
            vec![],
            vec![],
            ExecutionMetadata::default(),
            vec![],
            vec![OwnedActivityCancel {
                instance: inst3.to_string(),
                execution_id: 1,
                activity_id: 7,
                handle: h3,
                cancel_reply: None,
            }],
        )
        .await
        .unwrap();

    // Both worker_queue (deleted) and orchestrator_queue (silent, no reply) must be empty.
    assert!(
        provider
            .fetch_work_item(Duration::from_secs(5), Duration::ZERO, None, &TagFilter::Any)
            .await
            .unwrap()
            .is_none(),
        "silent delete must remove the matching worker_queue row"
    );
    assert!(
        provider
            .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
            .await
            .unwrap()
            .is_none(),
        "silent delete (cancel_reply: None) must enqueue no reply"
    );
}
