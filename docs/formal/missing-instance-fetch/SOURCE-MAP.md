# MissingInstanceFetch Source Map

Maps each `MissingInstanceFetch.tla` action to the corresponding Rust code in `duroxide`.
Exact line numbers are updated to the final commit of `waldemort/issue-79-p1`.

| TLA+ Action | File | Symbol / Guard |
|---|---|---|
| `ProviderFetchMissing` | `src/providers/sqlite.rs` | `SqliteProvider::fetch_orchestration_item` (non-`QueueMessage` missing-instance branch returning `("Unknown", "unknown", 1, Vec::new())`) |
| `AbandonCancelWithDelay` | `src/providers/sqlite.rs` | `SqliteProvider::abandon_orchestration_item` (sets `visible_at` on locked rows and keeps `attempt_count`) |
| `AckDropMissing` | `src/providers/sqlite.rs` | `SqliteProvider::ack_orchestration_item` (deletes locked rows, releases lock, skips phantom `executions` insert when empty ack targets missing instance) |
| `DispatcherRetryCancel` | `src/runtime/dispatchers/orchestration.rs` | `Runtime::process_orchestration_item` (`has_cancel && attempt_count < budget` -> `abandon_orchestration_item(lock_token, Some(backoff), false)`) |
| `DispatcherDropCancelAtBudget` | `src/runtime/dispatchers/orchestration.rs` | `Runtime::process_orchestration_item` (`has_cancel && attempt_count >= budget` -> `warn!`, empty `ack_orchestration_with_changes`, `record_missing_instance_cancel_dropped`) |
| `DispatcherDropOtherMissing` | `src/runtime/dispatchers/orchestration.rs` | `Runtime::process_orchestration_item` (`!has_cancel` -> `warn!`, empty `ack_orchestration_with_changes`) |
