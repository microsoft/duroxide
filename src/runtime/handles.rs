// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Durable handle identity, wire encoding, kind interface, record state fold,
//! rollover carry, and owner-end cleanup planning.
//!
//! Every owned operation has a handle id of the form:
//! `{owner}::{tag}::h{seed:016x}_{execution}_{position}`
//!
//! Record state is never stored in a separate table: each turn folds the owner's
//! history (including `OrchestrationStarted.carried_handles`) into a monotonic
//! `HandleTable` (`Running < CancelRequested < Settled < Released`).

use std::collections::{HashMap, HashSet};

use crate::HandleKind as PublicHandleKind;
use crate::providers::{OrchestrationItem, OwnedActivityCancel, WorkItem};
use crate::{
    AppErrorKind, CarriedHandle, CarriedState, DurableHandle, ErrorDetails, Event, EventKind, HandleOutcome,
    NotDetachable, ScheduleKind,
};

/// Lower bound for the random handle id seed (`2^62`).
pub(crate) const HANDLE_SEED_MIN: u64 = 1u64 << 62;
/// Upper bound for the random handle id seed (`2^63 - 1`).
pub(crate) const HANDLE_SEED_MAX: u64 = (1u64 << 63) - 1;

/// Lower bound for child wire `parent_id` values belonging to owned handles (`2^52`).
pub(crate) const HANDLE_WIRE_BASE: u64 = 1u64 << 52;
/// Exclusive upper bound for child wire `parent_id` values (`2^53`, exact in IEEE-754 f64).
pub(crate) const HANDLE_WIRE_LIMIT: u64 = 1u64 << 53;

/// Bit shift of the execution number inside the child wire `parent_id` (`2^20`).
pub(crate) const HANDLE_EXEC_SHIFT: u32 = 20;
/// Bit mask and maximum detach position per execution (`2^20 - 1 = 1_048_575`).
pub(crate) const MAX_HANDLE_POSITION: u64 = (1u64 << HANDLE_EXEC_SHIFT) - 1;
/// Maximum execution number supported by handle wire encoding (`2^32 - 1`).
pub(crate) const MAX_HANDLE_EXECUTION: u64 = (1u64 << 32) - 1;

/// Internal kind discriminator for owned operations (includes a test-only kind
/// to prove kind isolation without polluting public [`HandleKind`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum HandleKind {
    SubOrchestration,
    Activity,
    #[cfg(test)]
    TestOther,
}

impl From<PublicHandleKind> for HandleKind {
    fn from(kind: PublicHandleKind) -> Self {
        match kind {
            PublicHandleKind::SubOrchestration => HandleKind::SubOrchestration,
            PublicHandleKind::Activity => HandleKind::Activity,
        }
    }
}

impl HandleKind {
    /// Short tag embedded between `::` delimiters in the handle id.
    pub(crate) const fn tag(self) -> &'static str {
        match self {
            HandleKind::SubOrchestration => "sub",
            HandleKind::Activity => "act",
            #[cfg(test)]
            HandleKind::TestOther => "oth",
        }
    }

    /// Parse a tag embedded in a handle id.
    pub(crate) fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "sub" => Some(HandleKind::SubOrchestration),
            "act" => Some(HandleKind::Activity),
            #[cfg(test)]
            "oth" => Some(HandleKind::TestOther),
            _ => None,
        }
    }

    /// Convert to the public [`HandleKind`] when representable.
    pub(crate) fn to_public(self) -> Option<PublicHandleKind> {
        match self {
            HandleKind::SubOrchestration => Some(PublicHandleKind::SubOrchestration),
            HandleKind::Activity => Some(PublicHandleKind::Activity),
            #[cfg(test)]
            HandleKind::TestOther => None,
        }
    }
}

/// Parsed components of a handle id `{owner}::{tag}::h{seed:016x}_{execution}_{position}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedHandleId {
    pub(crate) owner: String,
    pub(crate) kind: HandleKind,
    pub(crate) seed: u64,
    pub(crate) execution: u64,
    pub(crate) position: u64,
}

/// Decoded wire numbers carried in a child reply (`parent_execution_id`, `parent_id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DecodedChildWire {
    pub(crate) seed: u64,
    pub(crate) execution: u64,
    pub(crate) position: u64,
}

/// Internal interface supplying kind-specific handle operations (03-runtime-design.md §3.3).
///
/// The generic handle lifecycle (state transitions, replay matching, wait/claim/take)
/// interacts with each operation kind solely through this trait.
pub(crate) trait HandleKindSpec {
    /// Which operation kind this implementation represents.
    fn kind(&self) -> HandleKind;

    /// Validate kind-specific detach eligibility for a scheduled future.
    fn check_detach(
        &self,
        schedule_kind: &ScheduleKind,
        explicit_instance_id: bool,
        user_mapped: bool,
    ) -> Result<(), NotDetachable>;

    /// Format a handle id for this kind.
    fn format_handle_id(&self, owner: &str, seed: u64, execution: u64, position: u64) -> String {
        format_handle_id(owner, self.kind(), seed, execution, position)
    }

    /// Encode the wire identity fields for starting an owned operation of this kind.
    fn encode_start_wire(&self, seed: u64, execution: u64, position: u64) -> (u64, u64);

    /// Decode a reply's wire fields back into the handle id for `owner` and this kind.
    fn decode_reply_wire(&self, owner: &str, wire_exec: u64, wire_id: u64) -> Option<String>;

    /// Build the cancellation work item for an owned operation of this kind.
    fn build_cancel_work_item(&self, handle_id: &str, reason: String) -> WorkItem;
}

/// Kind specification for owned sub-orchestrations.
pub(crate) struct SubOrchestrationKind;

impl HandleKindSpec for SubOrchestrationKind {
    fn kind(&self) -> HandleKind {
        HandleKind::SubOrchestration
    }

    fn check_detach(
        &self,
        schedule_kind: &ScheduleKind,
        explicit_instance_id: bool,
        user_mapped: bool,
    ) -> Result<(), NotDetachable> {
        if !matches!(schedule_kind, ScheduleKind::SubOrchestration { .. }) {
            return Err(NotDetachable::KindNotSupported);
        }
        if explicit_instance_id {
            return Err(NotDetachable::ExplicitInstanceId);
        }
        if user_mapped {
            return Err(NotDetachable::Mapped);
        }
        Ok(())
    }

    fn encode_start_wire(&self, seed: u64, execution: u64, position: u64) -> (u64, u64) {
        encode_child_wire_ids(seed, execution, position)
    }

    fn decode_reply_wire(&self, owner: &str, wire_exec: u64, wire_id: u64) -> Option<String> {
        let decoded = decode_child_wire_ids(wire_exec, wire_id)?;
        Some(format_handle_id(
            owner,
            HandleKind::SubOrchestration,
            decoded.seed,
            decoded.execution,
            decoded.position,
        ))
    }

    fn build_cancel_work_item(&self, handle_id: &str, reason: String) -> WorkItem {
        WorkItem::CancelInstance {
            instance: handle_id.to_string(),
            reason,
        }
    }
}

/// Kind specification for owned activities (rules H38-H42; 03-runtime-design.md §3.3).
pub(crate) struct ActivityKind;

impl HandleKindSpec for ActivityKind {
    fn kind(&self) -> HandleKind {
        HandleKind::Activity
    }

    fn check_detach(
        &self,
        schedule_kind: &ScheduleKind,
        _explicit_instance_id: bool,
        user_mapped: bool,
    ) -> Result<(), NotDetachable> {
        if !matches!(schedule_kind, ScheduleKind::Activity { .. }) {
            return Err(NotDetachable::KindNotSupported);
        }
        if user_mapped {
            return Err(NotDetachable::Mapped);
        }
        Ok(())
    }

    fn encode_start_wire(&self, _seed: u64, execution: u64, position: u64) -> (u64, u64) {
        // Activities keep their real (execution_id, scheduling_event_id) on the wire
        // and carry the full handle id in `ActivityExecute.owned`.
        (execution, position)
    }

    fn decode_reply_wire(&self, _owner: &str, _wire_exec: u64, _wire_id: u64) -> Option<String> {
        // Activity replies carry the full handle id explicitly in `handle`.
        None
    }

    fn build_cancel_work_item(&self, _handle_id: &str, _reason: String) -> WorkItem {
        unreachable!("owned activities cancel via OwnedActivityCancel, not CancelInstance")
    }
}

/// Build an [`OwnedActivityCancel`] from a handle id and its original schedule id (rule H40).
///
/// When `cancel_reason` is `Some(reason)`, attaches the marked `WorkItem::ActivityFailed`
/// (`AppErrorKind::Cancelled`) reply to be enqueued atomically if the work row is deleted.
/// When `None`, deletes silently (`release_handle` or owner termination).
// TLA+: docs/formal/activity-handles/ActivityDetach.tla CancelHandle, GiveUp
pub(crate) fn build_owned_activity_cancel(
    owner: &str,
    handle_id: &str,
    schedule_id: u64,
    cancel_reason: Option<String>,
) -> Option<OwnedActivityCancel> {
    let parsed = parse_handle_id(handle_id)?;
    if parsed.kind != HandleKind::Activity || parsed.owner != owner {
        return None;
    }
    let cancel_reply = cancel_reason.map(|reason| WorkItem::ActivityFailed {
        instance: owner.to_string(),
        execution_id: parsed.execution,
        id: schedule_id,
        details: ErrorDetails::Application {
            kind: AppErrorKind::Cancelled { reason },
            message: String::new(),
            retryable: false,
        },
        handle: Some(handle_id.to_string()),
    });
    Some(OwnedActivityCancel {
        instance: owner.to_string(),
        execution_id: parsed.execution,
        activity_id: schedule_id,
        handle: handle_id.to_string(),
        cancel_reply,
    })
}

/// Returns `true` if `history` contains any owned activity schedule or carried activity record.
pub(crate) fn history_requires_owned_activities(history: &[Event]) -> bool {
    history.iter().any(|e| match &e.kind {
        EventKind::ActivityScheduled { handle: Some(_), .. } => true,
        EventKind::OrchestrationStarted {
            carried_handles: Some(carried),
            ..
        } => carried.iter().any(|c| c.kind == PublicHandleKind::Activity),
        _ => false,
    })
}

/// Returns `true` if a fetched orchestration batch requires owned-activity provider support
/// (rule H42; 03-runtime-design.md §10.1).
pub(crate) fn execution_requires_owned_activities(item: &OrchestrationItem) -> bool {
    if history_requires_owned_activities(&item.history) {
        return true;
    }
    item.messages.iter().any(|msg| match msg {
        WorkItem::ActivityCompleted { handle: Some(_), .. } | WorkItem::ActivityFailed { handle: Some(_), .. } => true,
        WorkItem::ContinueAsNew {
            carried_handles: Some(carried),
            ..
        } => carried.iter().any(|c| c.kind == PublicHandleKind::Activity),
        _ => false,
    })
}

/// Draw a uniform random seed in `[2^62, 2^63 - 1]` with 62 independent random bits (rule H2).
///
/// The low 64 bits of `Uuid::new_v4().as_u128()` come from bytes `8..16` (big-endian), where
/// only the top 2 bits of byte 8 hold the RFC 4122 variant (`10`). Masking with `HANDLE_SEED_MIN - 1`
/// discards those 2 variant bits and keeps all 62 uniform random bits in positions `0..62`.
// TLA+: docs/formal/durable-handles/DurableHandles.tla DrawOrReuse
pub(crate) fn draw_handle_seed() -> u64 {
    let raw = uuid::Uuid::new_v4().as_u128() as u64;
    let seed = (raw & (HANDLE_SEED_MIN - 1)) | HANDLE_SEED_MIN;
    debug_assert!((HANDLE_SEED_MIN..=HANDLE_SEED_MAX).contains(&seed));
    seed
}

/// Format a handle id: `{owner}::{tag}::h{seed:016x}_{execution}_{position}`.
pub(crate) fn format_handle_id(owner: &str, kind: HandleKind, seed: u64, execution: u64, position: u64) -> String {
    format!("{owner}::{}::h{seed:016x}_{execution}_{position}", kind.tag())
}

/// Parse the trailing handle suffix `h{seed:016x}_{execution}_{position}`.
pub(crate) fn parse_handle_suffix(suffix: &str) -> Option<(u64, u64, u64)> {
    let rest_suffix = suffix.strip_prefix('h')?;
    let mut parts = rest_suffix.split('_');
    let seed_hex = parts.next()?;
    let exec_str = parts.next()?;
    let pos_str = parts.next()?;
    if parts.next().is_some() {
        return None;
    }

    if seed_hex.len() != 16 || !seed_hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let seed = u64::from_str_radix(seed_hex, 16).ok()?;
    if !(HANDLE_SEED_MIN..=HANDLE_SEED_MAX).contains(&seed) {
        return None;
    }

    if exec_str.is_empty() || exec_str.starts_with('0') {
        return None;
    }
    let execution = exec_str.parse::<u64>().ok()?;
    if !(1..=MAX_HANDLE_EXECUTION).contains(&execution) {
        return None;
    }

    if pos_str.is_empty() || pos_str.starts_with('0') {
        return None;
    }
    let position = pos_str.parse::<u64>().ok()?;
    if !(1..=MAX_HANDLE_POSITION).contains(&position) {
        return None;
    }

    Some((seed, execution, position))
}

/// Parse a handle id back into its owner, kind, seed, execution, and position.
pub(crate) fn parse_handle_id(id: &str) -> Option<ParsedHandleId> {
    let (rest, suffix) = id.rsplit_once("::")?;
    let (owner, tag) = rest.rsplit_once("::")?;
    if owner.is_empty() {
        return None;
    }
    let kind = HandleKind::from_tag(tag)?;
    let (seed, execution, position) = parse_handle_suffix(suffix)?;

    Some(ParsedHandleId {
        owner: owner.to_string(),
        kind,
        seed,
        execution,
        position,
    })
}

/// Returns `true` if `instance` has the reserved handle id form after its last `::sub::`
/// (rule H33, 03-runtime-design.md §3.1).
// TLA+: docs/formal/durable-handles/DurableHandles.tla Route
pub(crate) fn is_reserved_handle_instance_id(instance: &str) -> bool {
    let Some((_prefix, suffix)) = instance.rsplit_once("::sub::") else {
        return false;
    };
    parse_handle_suffix(suffix).is_some()
}

/// Sort key placing handles deterministically in creation / oldest-first order.
fn handle_sort_key(id: &str) -> (u64, u64, &str) {
    match parse_handle_id(id) {
        Some(parsed) => (parsed.execution, parsed.position, id),
        None => (u64::MAX, u64::MAX, id),
    }
}

/// Encode `(seed, execution, position)` into `(parent_execution_id, parent_id)` for child starts.
// TLA+: docs/formal/durable-handles/DurableHandles.tla LinkFields
pub(crate) fn encode_child_wire_ids(seed: u64, execution: u64, position: u64) -> (u64, u64) {
    debug_assert!((HANDLE_SEED_MIN..=HANDLE_SEED_MAX).contains(&seed));
    debug_assert!((1..=MAX_HANDLE_EXECUTION).contains(&execution));
    debug_assert!((1..=MAX_HANDLE_POSITION).contains(&position));
    let parent_id = HANDLE_WIRE_BASE + (execution << HANDLE_EXEC_SHIFT) + position;
    debug_assert!((HANDLE_WIRE_BASE..HANDLE_WIRE_LIMIT).contains(&parent_id));
    (seed, parent_id)
}

/// Decode `(parent_execution_id, parent_id)` from a child reply into handle coordinates.
///
/// Returns `None` if any number is out of range (rule H26).
// TLA+: docs/formal/durable-handles/DurableHandles.tla Decode
pub(crate) fn decode_child_wire_ids(parent_execution_id: u64, parent_id: u64) -> Option<DecodedChildWire> {
    if !(HANDLE_WIRE_BASE..HANDLE_WIRE_LIMIT).contains(&parent_id) {
        return None;
    }
    if !(HANDLE_SEED_MIN..=HANDLE_SEED_MAX).contains(&parent_execution_id) {
        return None;
    }
    let packed = parent_id - HANDLE_WIRE_BASE;
    let execution = packed >> HANDLE_EXEC_SHIFT;
    let position = packed & MAX_HANDLE_POSITION;
    if !(1..=MAX_HANDLE_EXECUTION).contains(&execution) || !(1..=MAX_HANDLE_POSITION).contains(&position) {
        return None;
    }
    Some(DecodedChildWire {
        seed: parent_execution_id,
        execution,
        position,
    })
}

/// Monotonic record state for one owned operation (`Running < CancelRequested < Settled < Released`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HandleRecordState {
    Running,
    CancelRequested,
    Settled(HandleOutcome),
    Released,
}

impl HandleRecordState {
    const fn rank(&self) -> u8 {
        match self {
            HandleRecordState::Running => 0,
            HandleRecordState::CancelRequested => 1,
            HandleRecordState::Settled(_) => 2,
            HandleRecordState::Released => 3,
        }
    }

    fn from_carried(state: &CarriedState) -> Self {
        match state {
            CarriedState::Running => HandleRecordState::Running,
            CarriedState::CancelRequested => HandleRecordState::CancelRequested,
            CarriedState::Settled(outcome) => HandleRecordState::Settled(outcome.clone()),
        }
    }

    fn to_carried(&self) -> Option<CarriedState> {
        match self {
            HandleRecordState::Running => Some(CarriedState::Running),
            HandleRecordState::CancelRequested => Some(CarriedState::CancelRequested),
            HandleRecordState::Settled(outcome) => Some(CarriedState::Settled(outcome.clone())),
            HandleRecordState::Released => None,
        }
    }
}

/// In-memory record of an owned operation, rebuilt by folding history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HandleRecord {
    pub(crate) kind: HandleKind,
    /// Original `ActivityScheduled` event_id for owned activities (`None` for children).
    pub(crate) schedule_id: Option<u64>,
    pub(crate) state: HandleRecordState,
}

/// Result of polling `wait_on_any` against the code-view `HandleTable` (rules H43-H46).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HandleAnyPoll {
    Empty,
    Unknown,
    Pending,
    Ready(usize),
}

/// Outcome of routing a reply against the routing view of `HandleTable`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SettleDisposition {
    /// Record exists, matches the reply's kind, and is `Running` or `CancelRequested`.
    Settle,
    /// Record is already `Settled` (duplicate reply; drop silently at debug).
    Duplicate,
    /// Record was `Released` in this execution (expected unmatched reply; drop at debug + count).
    UnmatchedReleased,
    /// No matching record for this handle id and kind (unexpected unmatched reply; drop at warn + count).
    UnmatchedMissing,
}

/// Folded handle records used for both the routing view (`prep_completions`) and
/// the code view (`OrchestrationContext`).
#[derive(Debug, Default, Clone)]
pub(crate) struct HandleTable {
    records: HashMap<String, HandleRecord>,
    released_in_execution: HashSet<String>,
}

impl HandleTable {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Fold an execution's history into a routing view of handle records (03-runtime-design.md §6).
    // TLA+: docs/formal/durable-handles/HandleReplay.tla FoldEv, FoldFrom
    pub(crate) fn fold_history<'a>(events: impl Iterator<Item = &'a Event>) -> Self {
        let mut table = Self::new();
        for event in events {
            table.apply_event(event);
        }
        table
    }

    /// Fold a carried-handles slice directly into a `HandleTable` (used on poisoned/fallback
    /// first turns of `E2` when only the carried list is present).
    pub(crate) fn from_carried(carried: &[CarriedHandle]) -> Self {
        let mut table = Self::new();
        table.seed_carried_handles(carried);
        table
    }

    /// Extract the id seed from the first handle source in `events` (03-runtime-design.md §3.1):
    /// `OrchestrationStarted.carried_handles` first, then the first marked schedule event.
    // TLA+: docs/formal/durable-handles/HandleReplay.tla HistorySeed
    pub(crate) fn first_seed_in_history<'a>(events: impl Iterator<Item = &'a Event>) -> Option<u64> {
        for event in events {
            match &event.kind {
                EventKind::OrchestrationStarted {
                    carried_handles: Some(carried),
                    ..
                } => {
                    for entry in carried {
                        if let Some(parsed) = parse_handle_id(&entry.id) {
                            return Some(parsed.seed);
                        }
                    }
                }
                EventKind::SubOrchestrationScheduled {
                    handle: Some(handle_id),
                    ..
                }
                | EventKind::ActivityScheduled {
                    handle: Some(handle_id),
                    ..
                } => {
                    if let Some(parsed) = parse_handle_id(handle_id) {
                        return Some(parsed.seed);
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// Monotonically seed carried handle records from `OrchestrationStarted.carried_handles`.
    pub(crate) fn seed_carried_handles(&mut self, carried: &[CarriedHandle]) {
        for entry in carried {
            let incoming = HandleRecordState::from_carried(&entry.state);
            let kind = HandleKind::from(entry.kind);
            match self.records.get_mut(&entry.id) {
                Some(existing) => {
                    if existing.schedule_id.is_none() {
                        existing.schedule_id = entry.schedule_id;
                    }
                    if incoming.rank() > existing.state.rank() {
                        existing.state = incoming;
                    }
                }
                None => {
                    self.records.insert(
                        entry.id.clone(),
                        HandleRecord {
                            kind,
                            schedule_id: entry.schedule_id,
                            state: incoming,
                        },
                    );
                }
            }
        }
    }

    /// Insert a newly detached record as `Running` if not already present.
    pub(crate) fn insert_running(&mut self, handle_id: String, kind: HandleKind) {
        self.insert_running_with_schedule(handle_id, kind, None);
    }

    /// Insert a newly detached record as `Running` with an optional schedule event id.
    pub(crate) fn insert_running_with_schedule(
        &mut self,
        handle_id: String,
        kind: HandleKind,
        schedule_id: Option<u64>,
    ) {
        match self.records.get_mut(&handle_id) {
            Some(existing) => {
                if existing.schedule_id.is_none() && schedule_id.is_some() {
                    existing.schedule_id = schedule_id;
                }
            }
            None => {
                self.records.insert(
                    handle_id,
                    HandleRecord {
                        kind,
                        schedule_id,
                        state: HandleRecordState::Running,
                    },
                );
            }
        }
    }

    /// Attach the assigned `ActivityScheduled` event_id to an existing activity handle record.
    pub(crate) fn set_schedule_id(&mut self, handle_id: &str, schedule_id: u64) {
        if let Some(rec) = self.records.get_mut(handle_id)
            && rec.schedule_id.is_none()
        {
            rec.schedule_id = Some(schedule_id);
        }
    }

    /// Advance an existing record to `CancelRequested` (monotonic; no-op if already `>= CancelRequested`).
    pub(crate) fn mark_cancel_requested(&mut self, handle_id: &str) {
        if let Some(rec) = self.records.get_mut(handle_id)
            && rec.state.rank() < HandleRecordState::CancelRequested.rank()
        {
            rec.state = HandleRecordState::CancelRequested;
        }
    }

    /// Advance an existing record to `Settled(outcome)` (monotonic; first reply wins, never overwrites Settled/Released).
    // TLA+: docs/formal/durable-handles/DurableHandles.tla SettleRec
    pub(crate) fn mark_settled(&mut self, handle_id: &str, outcome: HandleOutcome) {
        if let Some(rec) = self.records.get_mut(handle_id)
            && rec.state.rank() < 2
        {
            rec.state = HandleRecordState::Settled(outcome);
        }
    }

    /// Advance an existing record to `Released` (highest state; never moves back).
    pub(crate) fn mark_released(&mut self, handle_id: &str) {
        self.released_in_execution.insert(handle_id.to_string());
        if let Some(rec) = self.records.get_mut(handle_id) {
            rec.state = HandleRecordState::Released;
        }
    }

    /// Apply one history event to this table using monotonic forward-only transitions.
    pub(crate) fn apply_event(&mut self, event: &Event) {
        match &event.kind {
            EventKind::OrchestrationStarted {
                carried_handles: Some(carried),
                ..
            } => {
                self.seed_carried_handles(carried);
            }
            EventKind::SubOrchestrationScheduled {
                handle: Some(handle_id),
                ..
            } => {
                self.insert_running(handle_id.clone(), HandleKind::SubOrchestration);
            }
            EventKind::ActivityScheduled {
                handle: Some(handle_id),
                ..
            } => {
                self.insert_running_with_schedule(handle_id.clone(), HandleKind::Activity, Some(event.event_id));
            }
            EventKind::HandleCancelRequested { handle, .. } => {
                self.mark_cancel_requested(handle);
            }
            EventKind::HandleSettled { handle, outcome } => {
                self.mark_settled(handle, outcome.clone());
            }
            EventKind::HandleReleased { handle, .. } => {
                self.mark_released(handle);
            }
            _ => {}
        }
    }

    /// Look up a record by handle id.
    pub(crate) fn get(&self, handle_id: &str) -> Option<&HandleRecord> {
        self.records.get(handle_id)
    }

    /// Produce the deterministic oldest-first list of unreleased records to carry across
    /// `continue_as_new` (rules H18, H19, H39; 03-runtime-design.md §7).
    // TLA+: docs/formal/durable-handles/DurableHandles.tla CarryOf
    // TLA+: docs/formal/activity-handles/ActivityDetach.tla Roll
    pub(crate) fn to_carried_handles(&self) -> Vec<CarriedHandle> {
        let mut carried: Vec<CarriedHandle> = self
            .records
            .iter()
            .filter_map(|(id, rec)| {
                let state = rec.state.to_carried()?;
                let kind = rec.kind.to_public()?;
                Some(CarriedHandle {
                    id: id.clone(),
                    kind,
                    schedule_id: rec.schedule_id,
                    state,
                })
            })
            .collect();
        carried.sort_by(|a, b| handle_sort_key(&a.id).cmp(&handle_sort_key(&b.id)));
        carried
    }

    /// Evaluate `wait_on_any` over an ordered slice of handles against this code view
    /// (rules H43-H46; 03-runtime-design.md §9.4).
    ///
    /// Validates the entire list before selecting the lowest zero-based ready index.
    /// Never mutates any record.
    // TLA+: docs/formal/activity-handles/WaitAnyReplay.tla Pick, Legal
    pub(crate) fn select_any(&self, handles: &[DurableHandle]) -> HandleAnyPoll {
        if handles.is_empty() {
            return HandleAnyPoll::Empty;
        }
        let mut winner: Option<usize> = None;
        for (index, handle) in handles.iter().enumerate() {
            match self.records.get(&handle.id) {
                Some(rec) => match &rec.state {
                    HandleRecordState::Running | HandleRecordState::CancelRequested => {}
                    HandleRecordState::Settled(_) => {
                        if winner.is_none() {
                            winner = Some(index);
                        }
                    }
                    HandleRecordState::Released => return HandleAnyPoll::Unknown,
                },
                None => return HandleAnyPoll::Unknown,
            }
        }
        match winner {
            Some(index) => HandleAnyPoll::Ready(index),
            None => HandleAnyPoll::Pending,
        }
    }

    /// Classify an incoming marked activity reply against the routing view
    /// (rules H25-H27, H39; 03-runtime-design.md §5).
    ///
    /// Validates the full handle id, owner instance, kind (`Activity`), original execution id,
    /// and original `schedule_id` before permitting settlement.
    // TLA+: docs/formal/activity-handles/ActivityDetach.tla Deliver, ReceiveOther
    pub(crate) fn settle_activity_disposition(
        &self,
        owner: &str,
        handle_id: &str,
        msg_instance: &str,
        msg_exec: u64,
        msg_id: u64,
    ) -> SettleDisposition {
        if msg_instance != owner {
            return SettleDisposition::UnmatchedMissing;
        }
        let Some(parsed) = parse_handle_id(handle_id) else {
            return SettleDisposition::UnmatchedMissing;
        };
        if parsed.kind != HandleKind::Activity || parsed.owner != owner || parsed.execution != msg_exec {
            return SettleDisposition::UnmatchedMissing;
        }
        match self.records.get(handle_id) {
            Some(rec) if rec.kind == HandleKind::Activity && rec.schedule_id == Some(msg_id) => match rec.state {
                HandleRecordState::Running | HandleRecordState::CancelRequested => SettleDisposition::Settle,
                HandleRecordState::Settled(_) => SettleDisposition::Duplicate,
                HandleRecordState::Released => SettleDisposition::UnmatchedReleased,
            },
            _ => {
                if self.released_in_execution.contains(handle_id) {
                    SettleDisposition::UnmatchedReleased
                } else {
                    SettleDisposition::UnmatchedMissing
                }
            }
        }
    }

    /// Classify an incoming reply for `handle_id` and `expected_kind` against the routing view.
    // TLA+: docs/formal/durable-handles/DurableHandles.tla Route, DispAt
    pub(crate) fn settle_disposition(&self, handle_id: &str, expected_kind: HandleKind) -> SettleDisposition {
        match self.records.get(handle_id) {
            Some(rec) if rec.kind == expected_kind => match rec.state {
                HandleRecordState::Running | HandleRecordState::CancelRequested => SettleDisposition::Settle,
                HandleRecordState::Settled(_) => SettleDisposition::Duplicate,
                HandleRecordState::Released => SettleDisposition::UnmatchedReleased,
            },
            _ => {
                if self.released_in_execution.contains(handle_id) {
                    SettleDisposition::UnmatchedReleased
                } else {
                    SettleDisposition::UnmatchedMissing
                }
            }
        }
    }
}

/// Build the durable pre-turn `HandleTable` for the current execution.
///
/// On a non-first turn (`persisted_history` non-empty), folds `persisted_history`.
/// On a first turn (`persisted_history` empty, such as E2 started by `ContinueAsNew`),
/// folds only the `OrchestrationStarted` event at `delta[0]` (carrying `carried_handles`).
/// Zero-clone pre-turn durable `HandleTable` from a `HistoryManager` whose `persisted_len`
/// prefix has not been mutated.
pub(crate) fn pre_turn_handle_table_from_mgr(
    history_mgr: &crate::runtime::state_helpers::HistoryManager,
    persisted_len: usize,
) -> HandleTable {
    if persisted_len > 0 {
        HandleTable::fold_history(history_mgr.full_history_iter().take(persisted_len))
    } else if let Some(first) = history_mgr.delta().first()
        && matches!(first.kind, EventKind::OrchestrationStarted { .. })
    {
        HandleTable::fold_history(std::iter::once(first))
    } else {
        HandleTable::new()
    }
}

pub(crate) fn pre_turn_handle_table(persisted_history: &[Event], delta: &[Event]) -> HandleTable {
    if !persisted_history.is_empty() {
        HandleTable::fold_history(persisted_history.iter())
    } else if let Some(first) = delta.first()
        && matches!(first.kind, EventKind::OrchestrationStarted { .. })
    {
        HandleTable::fold_history(std::iter::once(first))
    } else {
        HandleTable::new()
    }
}

/// Collect the set of handle ids that received `EventKind::HandleSettled` in `delta`.
pub(crate) fn settled_handles_in_delta(delta: &[Event]) -> HashSet<String> {
    delta
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::HandleSettled { handle, .. } => Some(handle.clone()),
            _ => None,
        })
        .collect()
}

/// Owner-end cancellation and untaken-result plan computed from durable history
/// (rules H22-H24, H37; 03-runtime-design.md §8 & §15).
#[derive(Debug, Default, Clone)]
pub(crate) struct OwnerEndPlan {
    /// Deterministic list of `(handle_id, kind)` that must be cancelled when the owner ends.
    pub(crate) cancels: Vec<(String, PublicHandleKind)>,
    /// Original `ActivityScheduled` event_id per owned activity in `cancels`.
    pub(crate) cancel_schedule_ids: HashMap<String, u64>,
    /// Counts of untaken `Settled` results dropped at owner end, grouped by kind.
    pub(crate) untaken_by_kind: Vec<(PublicHandleKind, u64)>,
    /// Counts of owner-end cancels sent, grouped by kind.
    pub(crate) cancels_by_kind: Vec<(PublicHandleKind, u64)>,
}

impl OwnerEndPlan {
    pub(crate) fn total_untaken(&self) -> u64 {
        self.untaken_by_kind.iter().map(|(_, c)| *c).sum()
    }

    pub(crate) fn total_cancels(&self) -> u64 {
        self.cancels_by_kind.iter().map(|(_, c)| *c).sum()
    }
}

/// Compute owner-end cancels and dropped untaken results (03-runtime-design.md §8):
///
/// A handle gets a cancel iff:
/// 1. An earlier commit sent its start (present in `pre_turn`, including carried records).
/// 2. No `HandleSettled` exists for it in `pre_turn` or `settled_in_delta`.
/// 3. No earlier commit sent it a cancel (`pre_turn` state is `Running`).
///
/// Untaken results are every `Settled` record remaining in `final_table`.
// TLA+: docs/formal/durable-handles/DurableHandles.tla EndCancel, AckPoison
// TLA+: docs/formal/activity-handles/ActivityDetach.tla GiveUp
pub(crate) fn plan_owner_end(
    pre_turn: &HandleTable,
    final_table: &HandleTable,
    settled_in_delta: &HashSet<String>,
) -> OwnerEndPlan {
    let mut cancel_schedule_ids: HashMap<String, u64> = HashMap::new();
    let mut cancels: Vec<(String, PublicHandleKind)> = pre_turn
        .records
        .iter()
        .filter_map(|(id, rec)| {
            if rec.state == HandleRecordState::Running && !settled_in_delta.contains(id) {
                let kind = rec.kind.to_public()?;
                if let Some(schedule_id) = rec.schedule_id {
                    cancel_schedule_ids.insert(id.clone(), schedule_id);
                }
                Some((id.clone(), kind))
            } else {
                None
            }
        })
        .collect();
    cancels.sort_by(|a, b| handle_sort_key(&a.0).cmp(&handle_sort_key(&b.0)));

    let mut cancel_counts: HashMap<PublicHandleKind, u64> = HashMap::new();
    for (_, kind) in &cancels {
        *cancel_counts.entry(*kind).or_insert(0) += 1;
    }

    let mut untaken_counts: HashMap<PublicHandleKind, u64> = HashMap::new();
    for rec in final_table.records.values() {
        if matches!(rec.state, HandleRecordState::Settled(_))
            && let Some(kind) = rec.kind.to_public()
        {
            *untaken_counts.entry(kind).or_insert(0) += 1;
        }
    }

    let mut cancels_by_kind: Vec<(PublicHandleKind, u64)> = cancel_counts.into_iter().collect();
    cancels_by_kind.sort_by_key(|(k, _)| k.as_str());

    let mut untaken_by_kind: Vec<(PublicHandleKind, u64)> = untaken_counts.into_iter().collect();
    untaken_by_kind.sort_by_key(|(k, _)| k.as_str());

    OwnerEndPlan {
        cancels,
        cancel_schedule_ids,
        untaken_by_kind,
        cancels_by_kind,
    }
}

/// Return up to `max_items` oldest handles from `carried` (which is sorted oldest-first)
/// as `(handle_id, age_in_executions)` pairs (03-runtime-design.md §15).
pub(crate) fn oldest_handles(
    carried: &[CarriedHandle],
    current_execution: u64,
    max_items: usize,
) -> Vec<(String, u64)> {
    let mut items: Vec<(String, u64)> = carried
        .iter()
        .map(|ch| {
            let age = parse_handle_id(&ch.id)
                .map(|p| current_execution.saturating_sub(p.execution))
                .unwrap_or(0);
            (ch.id.clone(), age)
        })
        .collect();
    // Highest age first, deterministic handle sort key tie-break.
    items.sort_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| handle_sort_key(&a.0).cmp(&handle_sort_key(&b.0)))
    });
    items.truncate(max_items);
    items
}

/// Format `(handle_id, age)` pairs for structured carry warning/error logs.
pub(crate) fn format_oldest_handles(oldest: &[(String, u64)]) -> String {
    oldest
        .iter()
        .map(|(id, age)| format!("{id}(age={age})"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Rollover carry telemetry collected during turn execution and emitted after ack succeeds.
#[derive(Debug, Default, Clone)]
pub(in crate::runtime) struct CarryTelemetry {
    pub(in crate::runtime) record_count: usize,
    pub(in crate::runtime) bytes: usize,
    pub(in crate::runtime) untaken_count: usize,
    pub(in crate::runtime) oldest_age: u64,
    pub(in crate::runtime) oldest_handles: Vec<(String, u64)>,
    pub(in crate::runtime) cap_exceeded: bool,
}

/// Post-ack handle telemetry for one committed orchestration turn.
#[derive(Debug, Default, Clone)]
pub(in crate::runtime) struct HandleTurnTelemetry {
    pub(in crate::runtime) unmatched_sub_replies: u64,
    pub(in crate::runtime) unmatched_activity_replies: u64,
    pub(in crate::runtime) carry: Option<CarryTelemetry>,
    pub(in crate::runtime) owner_end: Option<OwnerEndPlan>,
}

/// Dispatch all cancels in an [`OwnerEndPlan`] into `orchestrator_items` (children) and
/// `owned_activity_cancels` (activities, silent delete with `cancel_reply: None`).
// TLA+: docs/formal/durable-handles/DurableHandles.tla EndCancel
// TLA+: docs/formal/activity-handles/ActivityDetach.tla GiveUp
pub(in crate::runtime) fn emit_owner_end_cancels(
    owner: &str,
    plan: &OwnerEndPlan,
    default_reason: &str,
    explicit_reasons: Option<&HashMap<&str, &str>>,
    orchestrator_items: &mut Vec<WorkItem>,
    owned_activity_cancels: &mut Vec<OwnedActivityCancel>,
) {
    for (handle_id, kind) in &plan.cancels {
        match kind {
            PublicHandleKind::SubOrchestration => {
                let reason = explicit_reasons
                    .and_then(|m| m.get(handle_id.as_str()).copied())
                    .unwrap_or(default_reason)
                    .to_string();
                orchestrator_items.push(SubOrchestrationKind.build_cancel_work_item(handle_id, reason));
            }
            PublicHandleKind::Activity => match plan.cancel_schedule_ids.get(handle_id).copied() {
                Some(schedule_id) => {
                    if let Some(cancel) = build_owned_activity_cancel(owner, handle_id, schedule_id, None) {
                        owned_activity_cancels.push(cancel);
                    }
                }
                None => {
                    tracing::warn!(
                        target: "duroxide::runtime",
                        instance = %owner,
                        handle = %handle_id,
                        "Owner-end activity handle record is missing schedule_id; cannot cancel work row"
                    );
                    debug_assert!(
                        false,
                        "owned activity handle record {handle_id} missing schedule_id at owner end"
                    );
                }
            },
        }
    }
}

/// Build [`CarryTelemetry`] from a non-empty carried list for `current_execution`.
pub(in crate::runtime) fn build_carry_telemetry(
    carried: &[CarriedHandle],
    bytes: usize,
    current_execution: u64,
    cap_exceeded: bool,
) -> CarryTelemetry {
    let untaken_count = carried
        .iter()
        .filter(|ch| matches!(ch.state, CarriedState::Settled(_)))
        .count();
    let oldest = oldest_handles(carried, current_execution, 5);
    let oldest_age = oldest.first().map(|(_, age)| *age).unwrap_or(0);
    CarryTelemetry {
        record_count: carried.len(),
        bytes,
        untaken_count,
        oldest_age,
        oldest_handles: oldest,
        cap_exceeded,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FakeOtherKind;

    impl HandleKindSpec for FakeOtherKind {
        fn kind(&self) -> HandleKind {
            HandleKind::TestOther
        }

        fn check_detach(
            &self,
            _schedule_kind: &ScheduleKind,
            _explicit_instance_id: bool,
            _user_mapped: bool,
        ) -> Result<(), NotDetachable> {
            Ok(())
        }

        fn encode_start_wire(&self, seed: u64, execution: u64, position: u64) -> (u64, u64) {
            encode_child_wire_ids(seed, execution, position)
        }

        fn decode_reply_wire(&self, owner: &str, wire_exec: u64, wire_id: u64) -> Option<String> {
            let decoded = decode_child_wire_ids(wire_exec, wire_id)?;
            Some(format_handle_id(
                owner,
                HandleKind::TestOther,
                decoded.seed,
                decoded.execution,
                decoded.position,
            ))
        }

        fn build_cancel_work_item(&self, handle_id: &str, reason: String) -> WorkItem {
            WorkItem::CancelInstance {
                instance: handle_id.to_string(),
                reason,
            }
        }
    }

    #[test]
    fn handle_id_and_wire_round_trip() {
        let seed = 0x5f3a_61c2_d4e5_b7a8;
        let id = format_handle_id("wf-run-42", HandleKind::SubOrchestration, seed, 1, 1);
        assert_eq!(id, "wf-run-42::sub::h5f3a61c2d4e5b7a8_1_1");

        let parsed = parse_handle_id(&id).expect("valid handle id");
        assert_eq!(parsed.owner, "wf-run-42");
        assert_eq!(parsed.kind, HandleKind::SubOrchestration);
        assert_eq!(parsed.seed, seed);
        assert_eq!(parsed.execution, 1);
        assert_eq!(parsed.position, 1);

        let (pe, pid) = encode_child_wire_ids(seed, 1, 1);
        assert_eq!(pe, seed);
        assert_eq!(pid, (1u64 << 52) + (1u64 << 20) + 1);
        let decoded = decode_child_wire_ids(pe, pid).expect("valid wire");
        assert_eq!(decoded.seed, seed);
        assert_eq!(decoded.execution, 1);
        assert_eq!(decoded.position, 1);

        // Grandchild owner containing `::sub::` parses cleanly from the right.
        let grand = format_handle_id("root::sub::2", HandleKind::SubOrchestration, seed, 3, 7);
        let parsed_grand = parse_handle_id(&grand).expect("valid grandchild handle id");
        assert_eq!(parsed_grand.owner, "root::sub::2");
        assert_eq!(parsed_grand.execution, 3);
        assert_eq!(parsed_grand.position, 7);
    }

    #[test]
    fn draw_handle_seed_has_62_uniform_random_bits() {
        let mut nibbles_52_55 = HashSet::new();
        let mut or_bits: u64 = 0;
        let mut and_bits: u64 = u64::MAX;
        for _ in 0..512 {
            let seed = draw_handle_seed();
            assert!((HANDLE_SEED_MIN..=HANDLE_SEED_MAX).contains(&seed));
            nibbles_52_55.insert((seed >> 52) & 0xf);
            or_bits |= seed;
            and_bits &= seed;
        }
        // Bits 52..55 must vary across draws (not stuck at UUID v4 version nibble 0x4).
        assert!(
            nibbles_52_55.len() > 8,
            "bits 52..55 should vary uniformly, got {nibbles_52_55:?}"
        );
        // Bit 63 is always 0, bit 62 is always 1, and every bit 0..62 saw both 0 and 1.
        assert_eq!(or_bits >> 62, 0b01);
        assert_eq!(and_bits >> 62, 0b01);
        assert_eq!(or_bits & (HANDLE_SEED_MIN - 1), HANDLE_SEED_MIN - 1);
        assert_eq!(and_bits & (HANDLE_SEED_MIN - 1), 0);
    }

    #[test]
    fn out_of_range_wire_numbers_are_rejected() {
        let seed = 0x5f3a_61c2_d4e5_b7a8;
        // Below 2^52
        assert!(decode_child_wire_ids(seed, HANDLE_WIRE_BASE - 1).is_none());
        // At or above 2^53
        assert!(decode_child_wire_ids(seed, HANDLE_WIRE_LIMIT).is_none());
        // Execution 0
        assert!(decode_child_wire_ids(seed, HANDLE_WIRE_BASE + 1).is_none());
        // Position 0
        assert!(decode_child_wire_ids(seed, HANDLE_WIRE_BASE + (1u64 << HANDLE_EXEC_SHIFT)).is_none());
        // Seed below 2^62
        assert!(decode_child_wire_ids(HANDLE_SEED_MIN - 1, HANDLE_WIRE_BASE + (1u64 << 20) + 1).is_none());
        // Seed above 2^63 - 1
        assert!(decode_child_wire_ids(HANDLE_SEED_MAX + 1, HANDLE_WIRE_BASE + (1u64 << 20) + 1).is_none());
    }

    #[test]
    fn reply_never_settles_a_record_of_another_kind() {
        let owner = "owner-kind-test";
        let seed = 0x5f3a_61c2_d4e5_b7a8;
        let sub_kind = SubOrchestrationKind;
        let other_kind = FakeOtherKind;

        let sub_id = sub_kind.format_handle_id(owner, seed, 1, 1);
        let other_id = other_kind.format_handle_id(owner, seed, 1, 1);
        assert_ne!(sub_id, other_id);

        let mut table = HandleTable::new();
        table.insert_running(sub_id.clone(), HandleKind::SubOrchestration);

        // Same owner, seed, execution, and position, but decoded as another kind: must not settle.
        let (wire_exec, wire_id) = encode_child_wire_ids(seed, 1, 1);
        let other_reply_id = other_kind
            .decode_reply_wire(owner, wire_exec, wire_id)
            .expect("decodes other kind");
        assert_eq!(
            table.settle_disposition(&other_reply_id, HandleKind::TestOther),
            SettleDisposition::UnmatchedMissing
        );

        // Even if the exact sub handle id string is probed with the wrong kind, it must not settle.
        assert_eq!(
            table.settle_disposition(&sub_id, HandleKind::TestOther),
            SettleDisposition::UnmatchedMissing
        );

        // Stale lifetime (different seed) with the right kind must not settle.
        let stale_reply_id = sub_kind
            .decode_reply_wire(owner, seed ^ 1, wire_id)
            .expect("decodes stale seed");
        assert_eq!(
            table.settle_disposition(&stale_reply_id, HandleKind::SubOrchestration),
            SettleDisposition::UnmatchedMissing
        );

        // Matching owner, kind, seed, execution, and position settles.
        let matching_reply_id = sub_kind
            .decode_reply_wire(owner, wire_exec, wire_id)
            .expect("decodes matching");
        assert_eq!(matching_reply_id, sub_id);
        assert_eq!(
            table.settle_disposition(&matching_reply_id, HandleKind::SubOrchestration),
            SettleDisposition::Settle
        );
    }

    #[test]
    fn reserved_handle_instance_id_detection() {
        assert!(is_reserved_handle_instance_id("wf::sub::h5f3a61c2d4e5b7a8_1_1"));
        assert!(is_reserved_handle_instance_id(
            "root::sub::2::sub::h4000000000000000_3_9"
        ));
        assert!(is_reserved_handle_instance_id("::sub::h7fffffffffffffff_1_1"));
        // Ordinary generated ids and non-handle ids are allowed.
        assert!(!is_reserved_handle_instance_id("wf::sub::2"));
        assert!(!is_reserved_handle_instance_id("wf::sub::1_2"));
        assert!(!is_reserved_handle_instance_id("plain-child-id"));
        // Out-of-range seed (< 2^62), uppercase hex, leading zeros, or zero execution/position.
        assert!(!is_reserved_handle_instance_id("wf::sub::h0000000000000001_1_1"));
        assert!(!is_reserved_handle_instance_id("wf::sub::h5F3A61C2D4E5B7A8_1_1"));
        assert!(!is_reserved_handle_instance_id("wf::sub::h5f3a61c2d4e5b7a8_01_1"));
        assert!(!is_reserved_handle_instance_id("wf::sub::h5f3a61c2d4e5b7a8_0_1"));
        assert!(!is_reserved_handle_instance_id("wf::sub::h5f3a61c2d4e5b7a8_1_0"));
    }

    #[test]
    fn carried_handles_order_seed_and_owner_end_plan() {
        let seed = 0x5f3a_61c2_d4e5_b7a8;
        let h1 = format_handle_id("o", HandleKind::SubOrchestration, seed, 1, 1);
        let h2 = format_handle_id("o", HandleKind::SubOrchestration, seed, 1, 2);
        let h3 = format_handle_id("o", HandleKind::SubOrchestration, seed, 2, 1);
        let h4 = format_handle_id("o", HandleKind::SubOrchestration, seed, 2, 2);

        let mut pre = HandleTable::new();
        pre.insert_running(h1.clone(), HandleKind::SubOrchestration);
        pre.insert_running(h2.clone(), HandleKind::SubOrchestration);
        pre.mark_cancel_requested(&h2);
        pre.insert_running(h3.clone(), HandleKind::SubOrchestration);
        pre.mark_settled(&h3, HandleOutcome::Completed { result: "r3".into() });
        pre.insert_running(h4.clone(), HandleKind::SubOrchestration);

        let carried = pre.to_carried_handles();
        assert_eq!(carried.len(), 4);
        assert_eq!(carried[0].id, h1);
        assert_eq!(carried[1].id, h2);
        assert_eq!(carried[2].id, h3);
        assert_eq!(carried[3].id, h4);

        // Seed recovery reads from carried_handles on OrchestrationStarted.
        let started = Event::with_event_id(
            1,
            "o",
            3,
            None,
            EventKind::OrchestrationStarted {
                name: "Owner".into(),
                version: "1.0.0".into(),
                input: String::new(),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                carry_forward_events: None,
                initial_custom_status: None,
                carried_handles: Some(carried.clone()),
                owned_activities_unsupported: None,
            },
        );
        assert_eq!(
            HandleTable::first_seed_in_history(std::iter::once(&started)),
            Some(seed)
        );

        // Suppose h4 settles in delta, and final_table keeps h3 & h4 as Settled.
        let mut final_table = pre.clone();
        final_table.mark_settled(&h4, HandleOutcome::Completed { result: "r4".into() });
        let settled_delta: HashSet<String> = [h4.clone()].into_iter().collect();

        let plan = plan_owner_end(&pre, &final_table, &settled_delta);
        // Only h1 was pre-turn Running and not settled in delta (h2 was CancelRequested, h3/h4 Settled).
        assert_eq!(plan.cancels, vec![(h1.clone(), PublicHandleKind::SubOrchestration)]);
        assert_eq!(plan.total_cancels(), 1);
        assert_eq!(plan.total_untaken(), 2);

        let oldest = oldest_handles(&carried, 4, 2);
        assert_eq!(oldest, vec![(h1, 3), (h2, 3)]);
    }
}
