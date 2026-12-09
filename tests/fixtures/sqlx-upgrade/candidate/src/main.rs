#[path = "../../sqlite.rs"]
mod sqlite;
#[path = "../../workload.rs"]
mod workload;

static MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!("../../../../migrations");

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    sqlite::run(workload::Role::Candidate, Some(&MIGRATIONS)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;
    use duroxide::providers::sqlite::SqliteProvider;

    async fn fresh_store() -> anyhow::Result<(tempfile::TempDir, String, SqliteProvider)> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("store.db");
        std::fs::File::create(&path)?;
        let url = format!("sqlite:{}", path.display());
        let store = SqliteProvider::new(&url, None).await?;
        Ok((directory, url, store))
    }

    #[tokio::test]
    async fn accepts_matching_candidate_migrations() -> anyhow::Result<()> {
        let (_directory, _url, store) = fresh_store().await?;
        let result = sqlite::validate_migrations(store.get_pool(), &MIGRATIONS).await;
        let checkpoint = store.checkpoint().await;
        store.get_pool().close().await;
        result?;
        checkpoint?;
        Ok(())
    }

    #[tokio::test]
    async fn rejects_checksum_mismatch_despite_provider_fallback() -> anyhow::Result<()> {
        let (_directory, url, store) = fresh_store().await?;
        let (version, mut checksum): (i64, Vec<u8>) =
            sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations ORDER BY version LIMIT 1")
                .fetch_one(store.get_pool())
                .await?;
        *checksum.first_mut().context("missing migration checksum")? ^= 0xff;
        sqlx::query("UPDATE _sqlx_migrations SET checksum = ? WHERE version = ?")
            .bind(&checksum)
            .bind(version)
            .execute(store.get_pool())
            .await?;
        store.checkpoint().await?;
        store.get_pool().close().await;

        let reopened = SqliteProvider::new(&url, None).await?;
        let result = sqlite::validate_migrations(reopened.get_pool(), &MIGRATIONS).await;
        let retained: Vec<u8> = sqlx::query_scalar("SELECT checksum FROM _sqlx_migrations WHERE version = ?")
            .bind(version)
            .fetch_one(reopened.get_pool())
            .await?;
        let checkpoint = reopened.checkpoint().await;
        reopened.get_pool().close().await;
        checkpoint?;

        let error = result.expect_err("candidate validation must reject the mismatched checksum");
        assert!(
            matches!(
                error.downcast_ref::<sqlx::migrate::MigrateError>(),
                Some(sqlx::migrate::MigrateError::VersionMismatch(rejected)) if *rejected == version
            ),
            "unexpected migration error: {error:#}"
        );
        assert_eq!(retained, checksum, "validation must not rewrite the stored checksum");
        Ok(())
    }
}
