// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::clone_on_ref_ptr)]

//! Serde and wire-compatibility tests for durable handles (rule H34).

use duroxide::providers::Provider;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::runtime::{self, registry::ActivityRegistry};
use duroxide::{
    AppErrorKind, Client, DurableHandle, ErrorDetails, Event, EventKind, HandleOutcome, HandleReleaseReason,
    OrchestrationContext, OrchestrationRegistry,
};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn new_fields_round_trip_with_todays_shapes() {
    // 1. Legacy SubOrchestrationScheduled JSON (no `handle` field) decodes to `handle: None`.
    let legacy_json = r#"{"type":"SubOrchestrationScheduled","name":"Child","instance":"sub::2","input":"hello"}"#;
    let decoded: EventKind = serde_json::from_str(legacy_json).expect("legacy SubOrchestrationScheduled must decode");
    assert_eq!(
        decoded,
        EventKind::SubOrchestrationScheduled {
            name: "Child".to_string(),
            instance: "sub::2".to_string(),
            input: "hello".to_string(),
            handle: None,
        }
    );

    // 2. Ordinary SubOrchestrationScheduled (`handle: None`) omits `"handle"` on the wire.
    let reencoded = serde_json::to_string(&decoded).expect("encode");
    let reencoded_val: serde_json::Value = serde_json::from_str(&reencoded).expect("parse");
    let legacy_val: serde_json::Value = serde_json::from_str(legacy_json).expect("parse");
    assert_eq!(reencoded_val, legacy_val);
    assert!(
        reencoded_val.get("handle").is_none(),
        "ordinary SubOrchestrationScheduled must omit handle field: {reencoded}"
    );

    // 3. Owned SubOrchestrationScheduled (`handle: Some(...)`) round-trips cleanly.
    let handle_id = "wf-run-42::sub::h5f3a61c2d4e5b7a8_1_1".to_string();
    let owned_sched = EventKind::SubOrchestrationScheduled {
        name: "Export".to_string(),
        instance: handle_id.clone(),
        input: "42".to_string(),
        handle: Some(handle_id.clone()),
    };
    let owned_json = serde_json::to_string(&owned_sched).expect("encode owned");
    assert_eq!(
        serde_json::from_str::<EventKind>(&owned_json).expect("decode owned"),
        owned_sched
    );

    // 4. DurableHandle JSON shape is `{"id":"..."}`.
    let handle_json = format!(r#"{{"id":"{handle_id}"}}"#);
    let handle: DurableHandle = serde_json::from_str(&handle_json).expect("decode DurableHandle");
    assert_eq!(handle.id(), handle_id);
    assert_eq!(serde_json::to_string(&handle).expect("encode handle"), handle_json);

    // 5. HandleSettled (Completed + Failed), HandleCancelRequested, HandleReleased (read + explicit).
    let events = vec![
        EventKind::HandleSettled {
            handle: handle_id.clone(),
            outcome: HandleOutcome::Completed {
                result: "ok-42".to_string(),
            },
        },
        EventKind::HandleSettled {
            handle: handle_id.clone(),
            outcome: HandleOutcome::Failed {
                details: ErrorDetails::Application {
                    kind: AppErrorKind::OrchestrationFailed,
                    message: "boom".to_string(),
                    retryable: false,
                },
            },
        },
        EventKind::HandleCancelRequested {
            handle: handle_id.clone(),
            reason: "time limit".to_string(),
        },
        EventKind::HandleReleased {
            handle: handle_id.clone(),
            reason: HandleReleaseReason::Read,
        },
        EventKind::HandleReleased {
            handle: handle_id.clone(),
            reason: HandleReleaseReason::Explicit,
        },
    ];

    for kind in &events {
        let json = serde_json::to_string(kind).expect("encode handle event");
        let round_trip: EventKind = serde_json::from_str(&json).expect("decode handle event");
        assert_eq!(&round_trip, kind);
    }

    // Verify exact snake_case wire values for HandleReleaseReason.
    let read_json = serde_json::to_string(&EventKind::HandleReleased {
        handle: handle_id.clone(),
        reason: HandleReleaseReason::Read,
    })
    .expect("encode read release");
    assert!(read_json.contains(r#""reason":"read""#), "unexpected JSON: {read_json}");

    let explicit_json = serde_json::to_string(&EventKind::HandleReleased {
        handle: handle_id.clone(),
        reason: HandleReleaseReason::Explicit,
    })
    .expect("encode explicit release");
    assert!(
        explicit_json.contains(r#""reason":"explicit""#),
        "unexpected JSON: {explicit_json}"
    );

    // 6. Verify SQLite persists and reads back all new EventKind variants cleanly.
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));
    let instance = "serde-handle-inst";
    store
        .enqueue_for_orchestrator(
            duroxide::providers::WorkItem::StartOrchestration {
                instance: instance.to_string(),
                orchestration: "Test".to_string(),
                input: String::new(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: 1,
            },
            None,
        )
        .await
        .expect("enqueue");
    let (_, lock_token, _) = store
        .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
        .await
        .expect("fetch")
        .expect("item");

    let mut delta = vec![Event::with_event_id(
        1,
        instance,
        1,
        None,
        EventKind::OrchestrationStarted {
            name: "Test".to_string(),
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
    )];
    delta.push(Event::with_event_id(2, instance, 1, None, owned_sched));
    for (idx, kind) in events.into_iter().enumerate() {
        delta.push(Event::with_event_id((idx + 3) as u64, instance, 1, None, kind));
    }
    store
        .ack_orchestration_item(
            &lock_token,
            1,
            delta.clone(),
            vec![],
            vec![],
            duroxide::providers::ExecutionMetadata {
                orchestration_name: Some("Test".to_string()),
                orchestration_version: Some("1.0.0".to_string()),
                ..Default::default()
            },
            vec![],
        )
        .await
        .expect("ack");

    let read_back = store.read(instance).await.expect("read");
    assert_eq!(read_back.len(), delta.len());
    for (got, want) in read_back.iter().zip(delta.iter()) {
        assert_eq!(got.kind, want.kind);
    }
}

#[tokio::test]
async fn orchestration_without_handles_writes_todays_history_and_messages() {
    let store = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite"));

    let activities = ActivityRegistry::builder()
        .register("Echo", |_ctx, input: String| async move { Ok(format!("echo:{input}")) })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Child", |_ctx: OrchestrationContext, input: String| async move {
            Ok(format!("child:{input}"))
        })
        .register("Parent", |ctx: OrchestrationContext, input: String| async move {
            let a = ctx.schedule_activity("Echo", input).await?;
            let c = ctx.schedule_sub_orchestration("Child", a).await?;
            ctx.schedule_timer(Duration::from_millis(5)).await;
            Ok(c)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store.clone());

    client
        .start_orchestration("ordinary-parent-1", "Parent", "hi")
        .await
        .expect("start");
    let status = client
        .wait_for_orchestration("ordinary-parent-1", Duration::from_secs(5))
        .await
        .expect("wait");
    assert_eq!(
        status,
        runtime::OrchestrationStatus::Completed {
            output: "child:echo:hi".to_string(),
            custom_status: None,
            custom_status_version: 0,
        }
    );

    let history = store.read("ordinary-parent-1").await.expect("read history");
    let mut saw_sub_orch = false;
    for event in &history {
        match &event.kind {
            EventKind::HandleSettled { .. }
            | EventKind::HandleCancelRequested { .. }
            | EventKind::HandleReleased { .. } => {
                panic!("ordinary orchestration must not write handle event: {:?}", event.kind);
            }
            EventKind::SubOrchestrationScheduled { handle, .. } => {
                saw_sub_orch = true;
                assert!(handle.is_none(), "ordinary child schedule must have handle: None");
                let json = serde_json::to_string(&event.kind).expect("encode");
                assert!(
                    !json.contains("\"handle\""),
                    "ordinary child schedule JSON must omit handle key: {json}"
                );
            }
            _ => {}
        }
    }
    assert!(saw_sub_orch, "expected SubOrchestrationScheduled in history");

    // Also verify the dispatched WorkItem messages (StartOrchestration and CancelInstance) for
    // ordinary sub-orchestrations keep today's exact wire fields (parent_id = local event_id < 2^52,
    // parent_execution_id = current execution_id = 1, and ordinary CancelInstance on dropped loser).
    let child_history = store
        .read("ordinary-parent-1::sub::4")
        .await
        .expect("read ordinary child history");
    let child_started = child_history
        .iter()
        .find_map(|e| match &e.kind {
            EventKind::OrchestrationStarted {
                parent_instance,
                parent_id,
                parent_execution_id,
                ..
            } => Some((parent_instance.clone(), *parent_id, *parent_execution_id)),
            _ => None,
        })
        .expect("ordinary child must have OrchestrationStarted");
    assert_eq!(child_started.0.as_deref(), Some("ordinary-parent-1"));
    assert_eq!(
        child_started.1,
        Some(4),
        "ordinary StartOrchestration parent_id must equal local scheduling event_id (not >= 2^52)"
    );
    assert_eq!(
        child_started.2,
        Some(1),
        "ordinary StartOrchestration parent_execution_id must equal execution_id 1 (not a seed >= 2^62)"
    );

    rt.shutdown(None).await;

    // Verify ordinary dropped-child future still dispatches ordinary WorkItem::CancelInstance.
    let store2 = Arc::new(SqliteProvider::new_in_memory().await.expect("sqlite2"));
    let orchs2 = OrchestrationRegistry::builder()
        .register("SlowChild", |ctx: OrchestrationContext, _| async move {
            ctx.schedule_timer(Duration::from_secs(30)).await;
            Ok("slow".to_string())
        })
        .register("RaceParent", |ctx: OrchestrationContext, _| async move {
            let child = ctx.schedule_sub_orchestration("SlowChild", "x");
            let timer = ctx.schedule_timer(Duration::from_millis(20));
            let _ = ctx.select2(child, timer).await;
            Ok("timer-won".to_string())
        })
        .build();
    let rt2 = runtime::Runtime::start_with_store(store2.clone(), ActivityRegistry::builder().build(), orchs2).await;
    let client2 = Client::new(store2.clone());
    client2
        .start_orchestration("ordinary-race-parent", "RaceParent", "")
        .await
        .expect("start race");
    let st2 = client2
        .wait_for_orchestration("ordinary-race-parent", Duration::from_secs(5))
        .await
        .expect("wait race");
    assert!(matches!(st2, runtime::OrchestrationStatus::Completed { .. }));
    let child_st = client2
        .wait_for_orchestration("ordinary-race-parent::sub::2", Duration::from_secs(5))
        .await
        .expect("wait cancelled ordinary child");
    assert!(
        matches!(
            child_st,
            runtime::OrchestrationStatus::Failed {
                details: ErrorDetails::Application {
                    kind: AppErrorKind::Cancelled { ref reason },
                    ..
                },
                ..
            } if reason == "parent dropped sub-orchestration future"
        ),
        "ordinary dropped child must receive ordinary CancelInstance, got {child_st:?}"
    );
    rt2.shutdown(None).await;
}

#[test]
fn carried_handles_round_trip_and_omit_when_empty() {
    use duroxide::providers::WorkItem;
    use duroxide::{CarriedHandle, CarriedState, HandleKind};

    // 1. Legacy OrchestrationStarted JSON without carried_handles decodes to None and omits it on encode.
    let legacy_started = r#"{"type":"OrchestrationStarted","name":"Orch","version":"1.0.0","input":"in","parent_instance":null,"parent_id":null}"#;
    let decoded_started: EventKind = serde_json::from_str(legacy_started).expect("legacy OrchestrationStarted");
    assert!(matches!(
        decoded_started,
        EventKind::OrchestrationStarted {
            carried_handles: None,
            ..
        }
    ));
    let reencoded_started = serde_json::to_string(&decoded_started).expect("encode started");
    assert!(
        !reencoded_started.contains("carried_handles"),
        "None carried_handles must be omitted from OrchestrationStarted JSON: {reencoded_started}"
    );

    // 2. Legacy WorkItem::ContinueAsNew JSON without carried_handles decodes to None and omits it on encode.
    let legacy_can = r#"{"ContinueAsNew":{"instance":"i1","orchestration":"Orch","input":"next","version":null,"carry_forward_events":[]}}"#;
    let decoded_can: WorkItem = serde_json::from_str(legacy_can).expect("legacy ContinueAsNew");
    assert!(matches!(
        decoded_can,
        WorkItem::ContinueAsNew {
            carried_handles: None,
            ..
        }
    ));
    let reencoded_can = serde_json::to_string(&decoded_can).expect("encode can");
    assert!(
        !reencoded_can.contains("carried_handles"),
        "None carried_handles must be omitted from ContinueAsNew JSON: {reencoded_can}"
    );

    // 3. Populated carried_handles round-trip on both EventKind::OrchestrationStarted and WorkItem::ContinueAsNew.
    let carried = vec![
        CarriedHandle {
            id: "o::sub::h5f3a61c2d4e5b7a8_1_1".to_string(),
            kind: HandleKind::SubOrchestration,
            state: CarriedState::Running,
            schedule_id: None,
        },
        CarriedHandle {
            id: "o::sub::h5f3a61c2d4e5b7a8_1_2".to_string(),
            kind: HandleKind::SubOrchestration,
            state: CarriedState::CancelRequested,
            schedule_id: None,
        },
        CarriedHandle {
            id: "o::sub::h5f3a61c2d4e5b7a8_1_3".to_string(),
            kind: HandleKind::SubOrchestration,
            state: CarriedState::Settled(HandleOutcome::Completed {
                result: "done".to_string(),
            }),
            schedule_id: None,
        },
    ];
    let carried_json = serde_json::to_string(&carried).expect("encode carried");
    assert!(carried_json.contains(r#""kind":"sub_orchestration""#), "{carried_json}");
    assert!(carried_json.contains(r#""state":"running""#), "{carried_json}");
    assert!(carried_json.contains(r#""state":"cancel_requested""#), "{carried_json}");

    let started_with_carried = EventKind::OrchestrationStarted {
        name: "Orch".to_string(),
        version: "1.0.0".to_string(),
        input: "next".to_string(),
        parent_instance: None,
        parent_id: None,
        parent_execution_id: None,
        carry_forward_events: None,
        initial_custom_status: None,
        carried_handles: Some(carried.clone()),
        owned_activities_unsupported: None,
    };
    let rt_started: EventKind = serde_json::from_str(&serde_json::to_string(&started_with_carried).unwrap()).unwrap();
    assert_eq!(rt_started, started_with_carried);

    let can_with_carried = WorkItem::ContinueAsNew {
        instance: "o".to_string(),
        orchestration: "Orch".to_string(),
        input: "next".to_string(),
        version: None,
        parent_instance: None,
        parent_id: None,
        parent_execution_id: None,
        carry_forward_events: vec![],
        initial_custom_status: None,
        carried_handles: Some(carried),
    };
    let rt_can: WorkItem = serde_json::from_str(&serde_json::to_string(&can_with_carried).unwrap()).unwrap();
    assert_eq!(rt_can, can_with_carried);
}

#[test]
fn activity_handle_fields_round_trip_and_omit_when_none() {
    use duroxide::providers::{OwnedActivityMetadata, WorkItem};
    use duroxide::{AppErrorKind, CarriedHandle, CarriedState, ErrorDetails, HandleKind};

    // 1. Pre-0.4.0 JSON without new fields decodes cleanly to None and re-encodes omitting them (H34).
    let legacy_sched = r#"{"type":"ActivityScheduled","name":"Export","input":"42"}"#;
    let decoded_sched: EventKind = serde_json::from_str(legacy_sched).expect("legacy ActivityScheduled");
    assert!(matches!(
        decoded_sched,
        EventKind::ActivityScheduled {
            handle: None,
            session_id: None,
            tag: None,
            ..
        }
    ));
    let reencoded_sched = serde_json::to_string(&decoded_sched).expect("encode sched");
    assert!(
        !reencoded_sched.contains("handle"),
        "None handle must be omitted from ActivityScheduled JSON: {reencoded_sched}"
    );

    let legacy_exec = r#"{"ActivityExecute":{"instance":"o","execution_id":1,"id":7,"name":"Export","input":"42"}}"#;
    let decoded_exec: WorkItem = serde_json::from_str(legacy_exec).expect("legacy ActivityExecute");
    assert!(matches!(decoded_exec, WorkItem::ActivityExecute { owned: None, .. }));
    let reencoded_exec = serde_json::to_string(&decoded_exec).expect("encode exec");
    assert!(
        !reencoded_exec.contains("owned"),
        "None owned must be omitted from ActivityExecute JSON: {reencoded_exec}"
    );

    let legacy_ok = r#"{"ActivityCompleted":{"instance":"o","execution_id":1,"id":7,"result":"ok"}}"#;
    let decoded_ok: WorkItem = serde_json::from_str(legacy_ok).expect("legacy ActivityCompleted");
    assert!(matches!(decoded_ok, WorkItem::ActivityCompleted { handle: None, .. }));
    assert!(
        !serde_json::to_string(&decoded_ok).unwrap().contains("handle"),
        "None handle must be omitted from ActivityCompleted JSON"
    );

    let legacy_fail = r#"{"ActivityFailed":{"instance":"o","execution_id":1,"id":7,"details":{"Application":{"kind":"ActivityFailed","message":"boom","retryable":false}}}}"#;
    let decoded_fail: WorkItem = serde_json::from_str(legacy_fail).expect("legacy ActivityFailed");
    assert!(matches!(decoded_fail, WorkItem::ActivityFailed { handle: None, .. }));
    assert!(
        !serde_json::to_string(&decoded_fail).unwrap().contains("handle"),
        "None handle must be omitted from ActivityFailed JSON"
    );

    // 2. Populated owned-activity fields round-trip cleanly.
    let handle_id = "wf-run-42::act::h5f3a61c2d4e5b7a8_1_2".to_string();
    let owned_sched = EventKind::ActivityScheduled {
        name: "Export".to_string(),
        input: "job-42".to_string(),
        session_id: Some("s9".to_string()),
        tag: Some("gpu".to_string()),
        handle: Some(handle_id.clone()),
    };
    let rt_sched: EventKind = serde_json::from_str(&serde_json::to_string(&owned_sched).unwrap()).unwrap();
    assert_eq!(rt_sched, owned_sched);

    let owned_exec = WorkItem::ActivityExecute {
        instance: "wf-run-42".to_string(),
        execution_id: 1,
        id: 7,
        name: "Export".to_string(),
        input: "job-42".to_string(),
        session_id: Some("s9".to_string()),
        tag: Some("gpu".to_string()),
        owned: Some(OwnedActivityMetadata {
            handle: handle_id.clone(),
            orchestration_name: "Report".to_string(),
            orchestration_version: "1.0.0".to_string(),
        }),
    };
    let exec_json = serde_json::to_string(&owned_exec).unwrap();
    assert!(exec_json.contains(r#""orchestration_name":"Report""#), "{exec_json}");
    let rt_exec: WorkItem = serde_json::from_str(&exec_json).unwrap();
    assert_eq!(rt_exec, owned_exec);

    let marked_ok = WorkItem::ActivityCompleted {
        instance: "wf-run-42".to_string(),
        execution_id: 1,
        id: 7,
        result: "csv".to_string(),
        handle: Some(handle_id.clone()),
    };
    assert_eq!(
        serde_json::from_str::<WorkItem>(&serde_json::to_string(&marked_ok).unwrap()).unwrap(),
        marked_ok
    );

    let marked_cancel = WorkItem::ActivityFailed {
        instance: "wf-run-42".to_string(),
        execution_id: 1,
        id: 7,
        details: ErrorDetails::Application {
            kind: AppErrorKind::Cancelled {
                reason: "timeout".to_string(),
            },
            message: String::new(),
            retryable: false,
        },
        handle: Some(handle_id.clone()),
    };
    assert_eq!(
        serde_json::from_str::<WorkItem>(&serde_json::to_string(&marked_cancel).unwrap()).unwrap(),
        marked_cancel
    );

    let carried_act = CarriedHandle {
        id: handle_id,
        kind: HandleKind::Activity,
        schedule_id: Some(7),
        state: CarriedState::Running,
    };
    let carried_json = serde_json::to_string(&carried_act).unwrap();
    assert!(carried_json.contains(r#""kind":"activity""#), "{carried_json}");
    assert!(carried_json.contains(r#""schedule_id":7"#), "{carried_json}");
    assert_eq!(
        serde_json::from_str::<CarriedHandle>(&carried_json).unwrap(),
        carried_act
    );

    // Child CarriedHandle omits schedule_id when None.
    let carried_sub = CarriedHandle {
        id: "wf-run-42::sub::h5f3a61c2d4e5b7a8_1_1".to_string(),
        kind: HandleKind::SubOrchestration,
        schedule_id: None,
        state: CarriedState::Running,
    };
    assert!(
        !serde_json::to_string(&carried_sub).unwrap().contains("schedule_id"),
        "None schedule_id must be omitted from child CarriedHandle JSON"
    );

    // 3. OrchestrationStarted.owned_activities_unsupported: omitted when None (capable provider, H34),
    // round-trips when Some(true) (incapable 0.4.0+ provider, H42), and pre-0.4.0 JSON decodes to None.
    let legacy_started = r#"{"type":"OrchestrationStarted","name":"Orch","version":"1.0.0","input":"hi","parent_instance":null,"parent_id":null}"#;
    let dec_started: EventKind = serde_json::from_str(legacy_started).expect("legacy OrchestrationStarted");
    assert!(matches!(
        dec_started,
        EventKind::OrchestrationStarted {
            owned_activities_unsupported: None,
            ..
        }
    ));
    let reenc_started = serde_json::to_string(&dec_started).unwrap();
    assert!(
        !reenc_started.contains("owned_activities_unsupported"),
        "None owned_activities_unsupported must be omitted from OrchestrationStarted JSON: {reenc_started}"
    );
    assert_eq!(reenc_started, legacy_started);

    let pinned_unsupported = EventKind::OrchestrationStarted {
        name: "Orch".to_string(),
        version: "1.0.0".to_string(),
        input: "hi".to_string(),
        parent_instance: None,
        parent_id: None,
        parent_execution_id: None,
        carry_forward_events: None,
        initial_custom_status: None,
        carried_handles: None,
        owned_activities_unsupported: Some(true),
    };
    let pinned_json = serde_json::to_string(&pinned_unsupported).unwrap();
    assert!(
        pinned_json.contains(r#""owned_activities_unsupported":true"#),
        "{pinned_json}"
    );
    assert_eq!(
        serde_json::from_str::<EventKind>(&pinned_json).unwrap(),
        pinned_unsupported
    );
}
