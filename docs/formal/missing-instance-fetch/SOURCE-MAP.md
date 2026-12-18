# MissingInstanceFetch Source Map

Maps each `MissingInstanceFetch.tla` action to the corresponding Rust code in `duroxide` on branch `waldemort/issue-79-p1`.

| TLA+ Action | File and lines | Symbol / Guard |
|---|---|---|
| `ProviderFetchMissing` | `src/providers/sqlite.rs:1110-1121` | `SqliteProvider::fetch_orchestration_item` (non-`QueueMessage` missing-instance branch returning `("Unknown", "unknown", 1, Vec::new())`) |
| `AbandonCancelWithDelay` | `src/providers/sqlite.rs:2258-2269` | `SqliteProvider::abandon_orchestration_item` (sets `visible_at` on locked rows and preserves `attempt_count`) |
| `AckDropMissing` | `src/providers/sqlite.rs:1232-1251` | `SqliteProvider::ack_orchestration_item` (deletes locked rows, releases lock, skips phantom `executions` insert when empty ack targets missing instance) |
| `DispatcherRetryCancel` | `src/runtime/dispatchers/orchestration.rs:646-683` | `Runtime::process_orchestration_item` (`has_cancel && attempt_count < budget` with `budget = missing_instance_cancel_max_attempts.min(max_attempts)` -> `abandon_orchestration_item(lock_token, Some(backoff), false)`) |
| `DispatcherDropCancelAtBudget` | `src/runtime/dispatchers/orchestration.rs:684-708` | `Runtime::process_orchestration_item` (`has_cancel && attempt_count >= budget` -> `warn!`, empty `ack_orchestration_with_changes`, `record_missing_instance_cancel_dropped`) |
| `DispatcherDropOtherMissing` | `src/runtime/dispatchers/orchestration.rs:710-728` | `Runtime::process_orchestration_item` (`!has_cancel` -> `warn!`, empty `ack_orchestration_with_changes`) |
