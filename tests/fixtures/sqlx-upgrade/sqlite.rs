use crate::workload::{self, Arguments, Mode, Role};
use anyhow::{Context, Result, ensure};
use duroxide::providers::sqlite::SqliteProvider;
use std::fs::OpenOptions;
use std::path::Path;
use std::sync::Arc;

pub async fn run(role: Role) -> Result<()> {
    let args = Arguments::parse(role)?;
    if args.mode == Mode::Seed {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&args.store)
            .context("create a fresh fixture database without replacing an existing store")?;
    } else {
        ensure!(Path::new(&args.store).is_file(), "fixture database is missing");
    }
    let store = Arc::new(SqliteProvider::new(&format!("sqlite:{}", args.store), None).await?);
    let version: String = sqlx::query_scalar("SELECT sqlite_version()")
        .fetch_one(store.get_pool())
        .await?;
    println!(
        "{}",
        serde_json::json!({"phase": args.mode.name(), "linked_sqlite_version": version})
    );
    let result = workload::run(&args, store.clone()).await;
    let checkpoint = store.checkpoint().await;
    store.get_pool().close().await;
    result?;
    checkpoint?;
    Ok(())
}
