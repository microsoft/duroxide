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
        "t1-run-child" => {
            let store = open_store(db_path).await?;
            // Register BOTH Child and Owner on old-030: old-030 MUST run Child (unpinned new instance)
            // and MUST NOT fetch mf-t1 (pinned 0.4.0, outside 0.3.0's default version range).
            let orch = OrchestrationRegistry::builder()
                .register("Child", |_ctx: OrchestrationContext, input: String| async move {
                    Ok(format!("old-030-ran:{input}"))
                })
                .register("Owner", |_ctx: OrchestrationContext, _input: String| async move {
                    Err("old-030 must never fetch 0.4.0-pinned owner".to_string())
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
            match child_status {
                OrchestrationStatus::Completed { output, .. } => {
                    ensure!(output == "old-030-ran:from-mixed", "unexpected child output: {output}");
                }
                other => bail!("expected Child Completed on old-030, got {other:?}"),
            }

            // Give old-030 a brief window to prove it skips the 0.4.0-pinned owner.
            tokio::time::sleep(Duration::from_millis(120)).await;
            let owner_status = client.get_orchestration_status(&handoff.owner).await?;
            ensure!(
                matches!(owner_status, OrchestrationStatus::Running { .. }),
                "old-030 must leave 0.4.0 owner Running, got {owner_status:?}"
            );

            rt.shutdown(None).await;
            close_store(store).await?;
            println!(
                "old-030 t1-run-child ok (child={}, owner still Running)",
                handoff.child_id
            );
        }
        "t2-recreate-owner" => {
            let store = open_store(db_path).await?;
            let orch = OrchestrationRegistry::builder()
                .register("SlowChild", |ctx: OrchestrationContext, _input: String| async move {
                    // Brief timer so recreated owner starts first, then old child replies to owner id.
                    ctx.schedule_timer(Duration::from_millis(80)).await;
                    Ok("stale-old-child".to_string())
                })
                .register(
                    "RecreatedOwner",
                    |ctx: OrchestrationContext, _input: String| async move {
                        ctx.schedule_wait("finish").await;
                        Ok("recreated-030-ok".to_string())
                    },
                )
                .build();
            let rt = runtime::Runtime::start_with_options(
                store.clone(),
                ActivityRegistry::builder().build(),
                orch,
                fast_options(),
            )
            .await;
            let client = Client::new(store.clone());

            // Recreate the owner id under old-030 (execution 1, pinned 0.3.0).
            client.start_orchestration(&handoff.owner, "RecreatedOwner", "").await?;

            // Wait for the orphan child from deleted lifetime 1 to complete and deliver its
            // handle-encoded reply (with 62-bit seed in parent_execution_id) to mf-t2.
            let child_status = client
                .wait_for_orchestration(&handoff.child_id, Duration::from_secs(10))
                .await?;
            ensure!(
                matches!(child_status, OrchestrationStatus::Completed { .. }),
                "expected orphan child to run to completion, got {child_status:?}"
            );

            // Allow old-030 to process the late handle reply and drop it safely, then finish owner.
            tokio::time::sleep(Duration::from_millis(120)).await;
            client.raise_event(&handoff.owner, "finish", "ok").await?;
            let owner_status = client
                .wait_for_orchestration(&handoff.owner, Duration::from_secs(10))
                .await?;
            rt.shutdown(None).await;
            close_store(store).await?;

            match owner_status {
                OrchestrationStatus::Completed { output, .. } => {
                    ensure!(
                        output == "recreated-030-ok",
                        "unexpected recreated owner output: {output}"
                    );
                    println!("PASS old_worker_drops_handle_reply_for_recreated_owner ({output})");
                }
                other => bail!("recreated 0.3.0 owner must not fail on stale handle reply, got {other:?}"),
            }
        }
        _ => bail!("unknown old-030 phase: {phase}"),
    }

    Ok(())
}
