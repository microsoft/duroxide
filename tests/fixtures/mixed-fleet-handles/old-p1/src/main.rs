use anyhow::{Result, bail, ensure};
use duroxide::providers::sqlite::SqliteProvider;
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{Client, OrchestrationContext, OrchestrationRegistry, OrchestrationStatus};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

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

async fn open_store(db_path: &str) -> Result<Arc<SqliteProvider>> {
    Ok(Arc::new(SqliteProvider::new(&format!("sqlite:{db_path}"), None).await?))
}

async fn close_store(store: Arc<SqliteProvider>) -> Result<()> {
    let cp = store.checkpoint().await;
    store.get_pool().close().await;
    cp?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(args.len() == 4, "usage: {} <phase> <store.db> <handoff.json>", args[0]);
    let phase = args[1].as_str();
    let db_path = args[2].as_str();
    let handoff_path = args[3].as_str();
    let handoff: Handoff = serde_json::from_str(&std::fs::read_to_string(handoff_path)?)?;

    match phase {
        "t3-run-oversized-child" => {
            let store = open_store(db_path).await?;
            let orch = OrchestrationRegistry::builder()
                .register(
                    "OversizedChild",
                    |ctx: OrchestrationContext, _input: String| async move {
                        // Exceed MAX_CUSTOM_STATUS_BYTES (256 KiB) to trigger p1 Fix 2 size-limit SubOrchFailed reply.
                        ctx.set_custom_status("X".repeat(300 * 1024));
                        Ok("unreachable".to_string())
                    },
                )
                .register("Owner", |_ctx: OrchestrationContext, _input: String| async move {
                    Err("old-p1 must never fetch 0.4.0-pinned owner".to_string())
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

            let child_status = client
                .wait_for_orchestration(&handoff.child_id, Duration::from_secs(10))
                .await?;
            ensure!(
                matches!(child_status, OrchestrationStatus::Failed { .. }),
                "expected OversizedChild Failed on old-p1, got {child_status:?}"
            );

            tokio::time::sleep(Duration::from_millis(120)).await;
            let owner_status = client.get_orchestration_status(&handoff.owner).await?;
            ensure!(
                matches!(owner_status, OrchestrationStatus::Running { .. }),
                "old-p1 must leave 0.4.0 owner Running, got {owner_status:?}"
            );

            rt.shutdown(None).await;
            close_store(store).await?;
            println!(
                "old-p1 t3-run-oversized-child ok (child={} failed and replied)",
                handoff.child_id
            );
        }
        _ => bail!("unknown old-p1 phase: {phase}"),
    }

    Ok(())
}
