use crate::workload::{self, Arguments, Mode, Role};
use anyhow::{Context, Result, ensure};
use duroxide::providers::sqlite::SqliteProvider;
use std::fs::OpenOptions;
use std::path::Path;
use std::sync::Arc;

pub async fn validate_migrations(pool: &sqlx::SqlitePool, migrations: &sqlx::migrate::Migrator) -> Result<()> {
    migrations
        .run(pool)
        .await
        .context("candidate migration validation failed")
}

pub async fn run(role: Role, migrations: Option<&sqlx::migrate::Migrator>) -> Result<()> {
    ensure!(
        (role == Role::Candidate) == migrations.is_some(),
        "migration validation must be enabled only for the candidate fixture"
    );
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
    let result = async {
        if let Some(migrations) = migrations {
            validate_migrations(store.get_pool(), migrations).await?;
        }
        let version: String = sqlx::query_scalar("SELECT sqlite_version()")
            .fetch_one(store.get_pool())
            .await?;
        println!(
            "{}",
            serde_json::json!({
                "phase": args.mode.name(),
                "linked_sqlite_version": version,
                "candidate_migrations_validated": migrations.is_some()
            })
        );
        workload::run(&args, store.clone()).await
    }
    .await;
    let checkpoint = store.checkpoint().await;
    store.get_pool().close().await;
    result?;
    checkpoint?;
    Ok(())
}
