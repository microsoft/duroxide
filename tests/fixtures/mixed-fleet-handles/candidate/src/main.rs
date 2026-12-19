use anyhow::{Context, Result, bail, ensure};
use duroxide::providers::Provider;
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{
    Client, DurableHandle, DurableHandleError, EventKind, OrchestrationContext, OrchestrationRegistry,
    OrchestrationStatus,
};
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Serialize, Deserialize)]
struct Handoff {
    owner: String,
    child_id: String,
}

fn fast_options() -> RuntimeOptions {
    RuntimeOptions {
        dispatcher_min_poll_interval: Duration::from_millis(10),
        orchestration_concurrency: 1,
        worker_concurrency: 1,
        ..Default::default()
    }
}

async fn open_store(db_path: &str, create_new: bool) -> Result<Arc<SqliteProvider>> {
    if create_new {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(db_path)
            .context("create fresh fixture SQLite store")?;
    }
    Ok(Arc::new(SqliteProvider::new(&format!("sqlite:{db_path}"), None).await?))
}

async fn close_store(store: Arc<SqliteProvider>) -> Result<()> {
    let cp = store.checkpoint().await;
    store.get_pool().close().await;
    cp?;
    Ok(())
}

async fn wait_for_scheduled_handle(store: &Arc<SqliteProvider>, instance: &str, exec_id: u64) -> Result<String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let hist = store.read_with_execution(instance, exec_id).await.unwrap_or_default();
        for e in &hist {
            if let EventKind::SubOrchestrationScheduled { handle: Some(h), .. } = &e.kind {
                return Ok(h.clone());
            }
        }
        ensure!(Instant::now() <= deadline, "timed out waiting for scheduled handle");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

async fn wait_for_exec_started(store: &Arc<SqliteProvider>, instance: &str, exec_id: u64) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if !store
            .read_with_execution(instance, exec_id)
            .await
            .unwrap_or_default()
            .is_empty()
        {
            return Ok(());
        }
        ensure!(Instant::now() <= deadline, "timed out waiting for exec {exec_id}");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

fn owner_registry_t1() -> OrchestrationRegistry {
    // Registers ONLY Owner (Child runs exclusively on old-030 worker).
    OrchestrationRegistry::builder()
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            if input == "start" {
                let h = ctx.schedule_sub_orchestration("Child", "from-mixed").detach_handle()?;
                return ctx.continue_as_new_typed(&h).await;
            }
            let h: DurableHandle = serde_json::from_str(&input).map_err(|e| e.to_string())?;
            Ok(ctx.wait_on(&h).await?.take()?)
        })
        .build()
}

fn owner_registry_t3() -> OrchestrationRegistry {
    // Registers ONLY Owner (OversizedChild runs exclusively on old-p1 worker).
    OrchestrationRegistry::builder()
        .register("Owner", |ctx: OrchestrationContext, input: String| async move {
            if input == "start" {
                let h = ctx
                    .schedule_sub_orchestration("OversizedChild", "big")
                    .detach_handle()?;
                return ctx.continue_as_new_typed(&h).await;
            }
            let h: DurableHandle = serde_json::from_str(&input).map_err(|e| e.to_string())?;
            match ctx.wait_on(&h).await?.take() {
                Ok(v) => Err(format!("expected child failure, got Ok({v})")),
                Err(DurableHandleError::Failed(details)) => {
                    Ok(format!("settled-failure:{}", details.display_message()))
                }
                Err(other) => Err(format!("unexpected error: {other}")),
            }
        })
        .build()
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(args.len() == 4, "usage: {} <phase> <store.db> <handoff.json>", args[0]);
    let phase = args[1].as_str();
    let db_path = args[2].as_str();
    let handoff_path = args[3].as_str();

    match phase {
        "t1-start" => {
            let store = open_store(db_path, true).await?;
            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                owner_registry_t1(),
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());
            client.start_orchestration("mf-t1", "Owner", "start").await?;
            let child_id = wait_for_scheduled_handle(&store, "mf-t1", 1).await?;
            wait_for_exec_started(&store, "mf-t1", 2).await?;
            // Give E2 one poll to park on wait_on(&h) before shutting down candidate.
            tokio::time::sleep(Duration::from_millis(80)).await;
            rt.shutdown(None).await;

            let handoff = Handoff {
                owner: "mf-t1".to_string(),
                child_id,
            };
            std::fs::write(handoff_path, serde_json::to_string_pretty(&handoff)?)?;
            close_store(store).await?;
            println!("candidate t1-start ok (owner=mf-t1)");
        }
        "t1-finish" => {
            let handoff: Handoff = serde_json::from_str(&std::fs::read_to_string(handoff_path)?)?;
            let store = open_store(db_path, false).await?;
            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                owner_registry_t1(),
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());
            let status = client
                .wait_for_orchestration(&handoff.owner, Duration::from_secs(10))
                .await?;
            rt.shutdown(None).await;
            close_store(store).await?;
            match status {
                OrchestrationStatus::Completed { output, .. } => {
                    ensure!(output == "old-030-ran:from-mixed", "unexpected owner output: {output}");
                    println!("PASS old_worker_runs_owned_child_and_record_settles ({output})");
                }
                other => bail!("expected Completed for {}, got {other:?}", handoff.owner),
            }
        }
        "t2-seed-delete" => {
            let store = open_store(db_path, true).await?;
            let orch = OrchestrationRegistry::builder()
                .register("Owner", |ctx: OrchestrationContext, _input: String| async move {
                    let h = ctx.schedule_sub_orchestration("SlowChild", "life1").detach_handle()?;
                    Ok(ctx.wait_on(&h).await?.take()?)
                })
                .build();
            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                orch,
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());
            client.start_orchestration("mf-t2", "Owner", "").await?;
            let child_id = wait_for_scheduled_handle(&store, "mf-t2", 1).await?;
            rt.shutdown(None).await;

            // Force-delete owner while child_id's StartOrchestration is still queued (no child row yet).
            client.delete_instance("mf-t2", true).await?;
            let handoff = Handoff {
                owner: "mf-t2".to_string(),
                child_id,
            };
            std::fs::write(handoff_path, serde_json::to_string_pretty(&handoff)?)?;
            close_store(store).await?;
            println!("candidate t2-seed-delete ok (owner=mf-t2 deleted)");
        }
        "t3-start" => {
            let store = open_store(db_path, true).await?;
            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                owner_registry_t3(),
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());
            client.start_orchestration("mf-t3", "Owner", "start").await?;
            let child_id = wait_for_scheduled_handle(&store, "mf-t3", 1).await?;
            wait_for_exec_started(&store, "mf-t3", 2).await?;
            tokio::time::sleep(Duration::from_millis(80)).await;
            rt.shutdown(None).await;

            let handoff = Handoff {
                owner: "mf-t3".to_string(),
                child_id,
            };
            std::fs::write(handoff_path, serde_json::to_string_pretty(&handoff)?)?;
            close_store(store).await?;
            println!("candidate t3-start ok (owner=mf-t3)");
        }
        "t3-finish" => {
            let handoff: Handoff = serde_json::from_str(&std::fs::read_to_string(handoff_path)?)?;
            let store = open_store(db_path, false).await?;
            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                owner_registry_t3(),
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());
            let status = client
                .wait_for_orchestration(&handoff.owner, Duration::from_secs(10))
                .await?;
            rt.shutdown(None).await;
            close_store(store).await?;
            match status {
                OrchestrationStatus::Completed { output, .. } => {
                    ensure!(
                        output.contains("Custom status size"),
                        "expected size-limit failure details in owner output, got: {output}"
                    );
                    println!("PASS old_worker_child_size_limit_failure_settles_record ({output})");
                }
                other => bail!("expected Completed for {}, got {other:?}", handoff.owner),
            }
        }
        _ => bail!("unknown candidate phase: {phase}"),
    }

    Ok(())
}
