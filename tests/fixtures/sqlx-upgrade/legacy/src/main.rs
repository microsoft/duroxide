#[path = "../../sqlite.rs"]
mod sqlite;
#[path = "../../workload.rs"]
mod workload;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    sqlite::run(workload::Role::Legacy, None).await
}
