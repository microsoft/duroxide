// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Durable handle identity, wire encoding, kind interface, and record state fold.
//!
//! Every owned operation has a handle id of the form:
//! `{owner}::{tag}::h{seed:016x}_{execution}_{position}`
//!
//! Record state is never stored in a separate table: each turn folds the owner's
//! history into a monotonic `HandleTable` (`Running < CancelRequested < Settled < Released`).

use std::collections::{HashMap, HashSet};

use crate::providers::WorkItem;
use crate::{Event, EventKind, HandleOutcome, NotDetachable, ScheduleKind};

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

/// Internal kind discriminator for owned operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum HandleKind {
    SubOrchestration,
    #[cfg(test)]
    TestOther,
}

impl HandleKind {
    /// Short tag embedded between `::` delimiters in the handle id.
    pub(crate) const fn tag(self) -> &'static str {
        match self {
            HandleKind::SubOrchestration => "sub",
            #[cfg(test)]
            HandleKind::TestOther => "oth",
        }
    }

    /// Parse a tag embedded in a handle id.
    pub(crate) fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "sub" => Some(HandleKind::SubOrchestration),
            #[cfg(test)]
            "oth" => Some(HandleKind::TestOther),
            _ => None,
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

/// Parse a handle id back into its owner, kind, seed, execution, and position.
pub(crate) fn parse_handle_id(id: &str) -> Option<ParsedHandleId> {
    let (rest, suffix) = id.rsplit_once("::")?;
    let (owner, tag) = rest.rsplit_once("::")?;
    if owner.is_empty() {
        return None;
    }
    let kind = HandleKind::from_tag(tag)?;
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

    Some(ParsedHandleId {
        owner: owner.to_string(),
        kind,
        seed,
        execution,
        position,
    })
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
}

/// In-memory record of an owned operation, rebuilt by folding history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HandleRecord {
    pub(crate) kind: HandleKind,
    pub(crate) state: HandleRecordState,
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

    /// Extract the id seed from the first handle start event in `events` (03-runtime-design.md §3.1).
    // TLA+: docs/formal/durable-handles/HandleReplay.tla HistorySeed
    pub(crate) fn first_seed_in_history<'a>(events: impl Iterator<Item = &'a Event>) -> Option<u64> {
        for event in events {
            if let EventKind::SubOrchestrationScheduled {
                handle: Some(handle_id),
                ..
            } = &event.kind
                && let Some(parsed) = parse_handle_id(handle_id)
            {
                return Some(parsed.seed);
            }
        }
        None
    }

    /// Insert a newly detached record as `Running` if not already present.
    pub(crate) fn insert_running(&mut self, handle_id: String, kind: HandleKind) {
        self.records.entry(handle_id).or_insert(HandleRecord {
            kind,
            state: HandleRecordState::Running,
        });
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
            EventKind::SubOrchestrationScheduled {
                handle: Some(handle_id),
                ..
            } => {
                self.insert_running(handle_id.clone(), HandleKind::SubOrchestration);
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
}
