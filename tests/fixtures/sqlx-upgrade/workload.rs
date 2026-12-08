use anyhow::{Context, Result, bail, ensure};
use duroxide::providers::{DispatcherCapabilityFilter, Provider, current_build_version};
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{Runtime, RuntimeOptions, ShutdownOutcome};
use duroxide::{ActivityContext, Client, Event, EventKind, OrchestrationContext, OrchestrationRegistry};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const COMPLETED: &str = "completed-before-upgrade";
const PENDING: &str = "pending-before-upgrade";
const NEW_PIN: &str = "candidate-pinned";
const EXPECTED: &str = "activity-result|durable-value|resume|queued-before-upgrade";
const WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Legacy,
    Candidate,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Seed,
    Resume,
    RejectNew,
    Finish,
}

impl Mode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Seed => "seed",
            Self::Resume => "resume",
            Self::RejectNew => "reject-new",
            Self::Finish => "finish",
        }
    }
}

pub struct Arguments {
    pub mode: Mode,
    pub store: String,
    pub evidence: PathBuf,
}

impl Arguments {
    pub fn parse(role: Role) -> Result<Self> {
        let args: Vec<_> = std::env::args().skip(1).collect();
        ensure!(
            args.len() == 3,
            "usage: <seed|resume|reject-new|finish> <store> <evidence-directory>"
        );
        let (mode, required_role) = match args[0].as_str() {
            "seed" => (Mode::Seed, Role::Legacy),
            "reject-new" => (Mode::RejectNew, Role::Legacy),
            "resume" => (Mode::Resume, Role::Candidate),
            "finish" => (Mode::Finish, Role::Candidate),
            _ => bail!("phase is not valid for this legacy/candidate executable"),
        };
        ensure!(
            role == required_role,
            "phase is not valid for this legacy/candidate executable"
        );
        let version = current_build_version();
        match role {
            Role::Legacy => ensure!(
                version.to_string() == "0.2.1",
                "legacy core is not the pinned registry release"
            ),
            Role::Candidate => ensure!(
                version.major > 0 || version.minor >= 3,
                "candidate must use the new compatibility line"
            ),
        }
        let result = Self {
            mode,
            store: args[1].clone(),
            evidence: PathBuf::from(&args[2]),
        };
        ensure!(result.evidence.is_dir(), "evidence directory must already exist");
        if mode != Mode::Seed {
            let checkpoint: Checkpoint = result.read("legacy.json")?;
            ensure!(
                checkpoint.store == result.store,
                "checkpoint belongs to a different store"
            );
            ensure!(
                checkpoint.core_version == "0.2.1",
                "checkpoint was not produced by legacy core"
            );
        }
        Ok(result)
    }

    pub fn read<T: serde::de::DeserializeOwned>(&self, name: &str) -> Result<T> {
        let bytes = std::fs::read(self.evidence.join(name)).with_context(|| format!("read {name}"))?;
        serde_json::from_slice(&bytes).with_context(|| format!("decode {name}"))
    }

    pub fn write<T: Serialize>(&self, name: &str, value: &T) -> Result<()> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.evidence.join(name))
            .with_context(|| format!("create new evidence file {name}"))?;
        serde_json::to_writer_pretty(file, value)?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    store: String,
    core_version: String,
    completed: Vec<Event>,
    pending: Vec<Event>,
    custom_status: (Option<String>, u64),
    kv: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct CandidateCheckpoint {
    core_version: String,
    history: Vec<Event>,
}

async fn complete(client: &Client, instance: &str, expected: &str) -> Result<()> {
    let status = client.wait_for_orchestration(instance, WAIT).await?;
    match status {
        duroxide::OrchestrationStatus::Completed { output, .. } if output == expected => Ok(()),
        other => bail!("{instance} did not complete as expected: {other:?}"),
    }
}

async fn subscribed(store: &dyn Provider, instance: &str, name: &str) -> Result<()> {
    tokio::time::timeout(WAIT, async {
        loop {
            let history = store.read(instance).await?;
            if history
                .iter()
                .any(|event| matches!(&event.kind, EventKind::ExternalSubscribed { name: actual } if actual == name))
            {
                return Ok::<_, anyhow::Error>(());
            }
            if history
                .iter()
                .any(|event| matches!(&event.kind, EventKind::OrchestrationFailed { .. }))
            {
                bail!("{instance} failed before reaching its durable subscription: {history:?}");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("waiting for durable external-event subscription")?
}

async fn metadata(store: &dyn Provider, checkpoint: &Checkpoint) -> Result<()> {
    ensure!(
        store.get_custom_status(PENDING, 0).await?.as_ref() == Some(&checkpoint.custom_status),
        "custom status or its version changed"
    );
    let values: BTreeMap<_, _> = store.get_kv_all_values(PENDING).await?.into_iter().collect();
    ensure!(values == checkpoint.kv, "durable KV state changed");
    ensure!(
        store.read(COMPLETED).await? == checkpoint.completed,
        "completed history changed"
    );
    Ok(())
}

async fn one_queued_message(client: &Client) -> Result<()> {
    let depths = client.get_queue_depths().await?;
    ensure!(
        depths.orchestrator_queue == 1 && depths.worker_queue == 0 && depths.timer_queue == 0,
        "expected one retained orchestrator message and no other work: {depths:?}"
    );
    Ok(())
}

async fn worker(store: Arc<dyn Provider>, calls: Arc<AtomicUsize>) -> Arc<Runtime> {
    let activities = ActivityRegistry::builder()
        .register("Once", move |_: ActivityContext, input: String| {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            }
        })
        .build();
    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Complete",
            |_: OrchestrationContext, input: String| async move { Ok(input) },
        )
        .register("Upgrade", |ctx: OrchestrationContext, _: String| async move {
            let activity = ctx.schedule_activity("Once", "activity-result").await?;
            ctx.set_kv_value("checkpoint", "durable-value");
            ctx.set_custom_status("before-upgrade");
            let gate = ctx.schedule_wait("continue").await;
            let queued = ctx.dequeue_event("queued").await;
            let value = ctx.get_kv_value("checkpoint").ok_or("durable KV value disappeared")?;
            Ok(format!("{activity}|{value}|{gate}|{queued}"))
        })
        .register("NewPin", |ctx: OrchestrationContext, _: String| async move {
            Ok(ctx.schedule_wait("finish-new").await)
        })
        .build();
    Runtime::start_with_options(
        store,
        activities,
        orchestrations,
        RuntimeOptions {
            orchestration_concurrency: 1,
            worker_concurrency: 1,
            dispatcher_min_poll_interval: Duration::from_millis(10),
            ..Default::default()
        },
    )
    .await
}

pub async fn run(args: &Arguments, store: Arc<dyn Provider>) -> Result<()> {
    let client = Client::new(Arc::clone(&store));
    let checkpoint = if args.mode == Mode::Seed {
        None
    } else {
        let checkpoint: Checkpoint = args.read("legacy.json")?;
        metadata(store.as_ref(), &checkpoint).await?;
        Some(checkpoint)
    };
    if args.mode == Mode::Resume {
        ensure!(
            store.read(PENDING).await? == checkpoint.as_ref().context("missing checkpoint")?.pending,
            "pending history changed before cutover"
        );
        one_queued_message(&client).await?;
    }
    let candidate = if matches!(args.mode, Mode::RejectNew | Mode::Finish) {
        let candidate: CandidateCheckpoint = args.read("candidate.json")?;
        ensure!(
            store.read(NEW_PIN).await? == candidate.history,
            "candidate history changed before recovery"
        );
        ensure!(
            candidate
                .history
                .first()
                .context("missing new execution")?
                .duroxide_version
                == candidate.core_version,
            "new execution was not pinned by the candidate"
        );
        one_queued_message(&client).await?;
        if args.mode == Mode::RejectNew {
            let filter = DispatcherCapabilityFilter::default_for_current_build();
            let claim = store
                .fetch_orchestration_item(WAIT, Duration::ZERO, Some(&filter))
                .await?;
            ensure!(claim.is_none(), "old default replay filter claimed newer-pinned work");
        } else {
            let rejected: String = args.read("old-rejected.json")?;
            ensure!(rejected == "0.2.1", "old-worker rejection control has not completed");
        }
        Some(candidate)
    } else {
        None
    };

    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = worker(Arc::clone(&store), Arc::clone(&calls)).await;
    let progress: Result<()> = async {
        match args.mode {
            Mode::Seed => {
                client
                    .start_orchestration(COMPLETED, "Complete", "legacy-completed")
                    .await?;
                complete(&client, COMPLETED, "legacy-completed").await?;
                client.start_orchestration(PENDING, "Upgrade", "").await?;
                subscribed(store.as_ref(), PENDING, "continue").await?;
            }
            Mode::Resume => {
                client.raise_event(PENDING, "continue", "resume").await?;
                complete(&client, PENDING, EXPECTED).await?;
                client.start_orchestration(NEW_PIN, "NewPin", "").await?;
                subscribed(store.as_ref(), NEW_PIN, "finish-new").await?;
            }
            Mode::RejectNew => {
                client
                    .start_orchestration("old-worker-control", "Complete", "old-worker-ran")
                    .await?;
                complete(&client, "old-worker-control", "old-worker-ran").await?;
            }
            Mode::Finish => complete(&client, NEW_PIN, "new-result").await?,
        }
        Ok(())
    }
    .await;
    let outcome = runtime.shutdown_with_grace(Duration::from_secs(10)).await?;
    ensure!(outcome == ShutdownOutcome::Drained, "fixture did not fully drain");
    progress?;
    let activity_calls = calls.load(Ordering::SeqCst);
    ensure!(
        activity_calls == usize::from(args.mode == Mode::Seed),
        "durably completed activity was repeated or never completed: {activity_calls}"
    );

    match args.mode {
        Mode::Seed => {
            let pending = store.read(PENDING).await?;
            ensure!(
                pending
                    .iter()
                    .filter(|event| matches!(&event.kind, EventKind::ActivityCompleted { .. }))
                    .count()
                    == 1,
                "activity completion was not durable"
            );
            let custom_status = store
                .get_custom_status(PENDING, 0)
                .await?
                .context("missing custom status")?;
            ensure!(
                custom_status.0.as_deref() == Some("before-upgrade") && custom_status.1 > 0,
                "missing status checkpoint"
            );
            let kv: BTreeMap<_, _> = store.get_kv_all_values(PENDING).await?.into_iter().collect();
            ensure!(
                kv.get("checkpoint").map(String::as_str) == Some("durable-value"),
                "missing KV checkpoint"
            );
            client.enqueue_event(PENDING, "queued", "queued-before-upgrade").await?;
            one_queued_message(&client).await?;
            args.write(
                "legacy.json",
                &Checkpoint {
                    store: args.store.clone(),
                    core_version: current_build_version().to_string(),
                    completed: store.read(COMPLETED).await?,
                    pending,
                    custom_status,
                    kv,
                },
            )?;
        }
        Mode::Resume => {
            let checkpoint = checkpoint.as_ref().context("missing checkpoint")?;
            metadata(store.as_ref(), checkpoint).await?;
            ensure!(
                store.read(PENDING).await?.starts_with(&checkpoint.pending),
                "legacy history prefix changed"
            );
            client.raise_event(NEW_PIN, "finish-new", "new-result").await?;
            one_queued_message(&client).await?;
            args.write(
                "candidate.json",
                &CandidateCheckpoint {
                    core_version: current_build_version().to_string(),
                    history: store.read(NEW_PIN).await?,
                },
            )?;
        }
        Mode::RejectNew => {
            ensure!(
                store.read(NEW_PIN).await? == candidate.as_ref().context("missing candidate checkpoint")?.history,
                "old worker progressed newer-pinned work"
            );
            one_queued_message(&client).await?;
            args.write("old-rejected.json", &current_build_version().to_string())?;
        }
        Mode::Finish => {
            ensure!(
                store
                    .read(NEW_PIN)
                    .await?
                    .starts_with(&candidate.as_ref().context("missing candidate checkpoint")?.history),
                "newer-pinned history was rewritten"
            );
            let checkpoint = checkpoint.as_ref().context("missing checkpoint")?;
            metadata(store.as_ref(), checkpoint).await?;
            complete(&client, PENDING, EXPECTED).await?;
            let depths = client.get_queue_depths().await?;
            ensure!(
                depths.orchestrator_queue == 0 && depths.worker_queue == 0 && depths.timer_queue == 0,
                "work remained after completion"
            );
        }
    }
    let receipt = serde_json::json!({
        "phase": args.mode.name(),
        "core_version": current_build_version().to_string(),
        "activity_calls": activity_calls,
        "shutdown": "drained",
    });
    args.write(&format!("{}.json", args.mode.name()), &receipt)?;
    println!("{receipt}");
    Ok(())
}
