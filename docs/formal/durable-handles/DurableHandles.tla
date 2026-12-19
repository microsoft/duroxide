---------------------------- MODULE DurableHandles ----------------------------
(***************************************************************************)
(* Duroxide Issue 79: durable child handles that survive select losers and *)
(* rollover (continue-as-new).  Module 1 of 2: the protocol across turns.  *)
(*                                                                         *)
(* Brief: BRIEF.md + ADDENDUM-1 to ADDENDUM-5 (design "Rev 3.4").          *)
(* Revision 2 of the model (review astra-packet.md: A3, A5, B1; the rule   *)
(* R11c for D1).                                                           *)
(* Code facts F1-F21 are pinned at duroxide                                *)
(* 93f522348dfe996d48293c735cae832c6968fabe.  SOURCE-MAP.md maps every     *)
(* action to code lines or to a design rule (R1-R14, Z1-Z5, CB-1..CH-3).   *)
(*                                                                         *)
(*   Mode = "Legacy"   today's code: a child is a future.                  *)
(*   Mode = "Handles"  today's code plus handle children (Rev 3.4).        *)
(*   Mode = "Detach"   opt-in full CHILD protocol, Rev 3.12.             *)
(*                                                                         *)
(* Read the historical notes below as applying to Legacy/Handles. The     *)
(* Detach delta uses the same Init, Core, AckRun, Turn, child dispatch,   *)
(* owner cleanup, safety predicates and fairness. No historical config    *)
(* selects it. There are no state constraints. Kinds bounds author code:  *)
(* spawned = schedule then detach, legacy = schedule and keep/drop (may   *)
(* attempt too late). The spawn* names in Turn denote commit effects ONLY. *)
(* H1-4: worker-local poll actions now interleave with queue, lock and     *)
(* crash actions. H14-27: actual history, carry, wire and cleanup paths.  *)
(* Assumptions: eligible auto-id schedules on pinned parents, reserved    *)
(* ids; old child workers have the three fixes. UnknownDrop=FALSE means   *)
(* start visible within retry budget, not a model of the backoff clock.   *)
(* Schedule groups are bounded by slots and the total schedule budget;    *)
(* replay, claims, activities, mixed-kind ordinals, metrics, malformed     *)
(* bytes and numeric limits are out. See 01-spec sections 6-9 and          *)
(* 03-runtime-design sections 3-8, 10, 11.3. DeleteGap stays real: do NOT  *)
(* combine ordinary id reuse with G4 (01-spec section 8).                *)
(*                                                                         *)
(* One parent id, a few child slots, two orchestration workers.  One       *)
(* action is one provider transaction, or one crash point between two.     *)
(*                                                                         *)
(* Words used below.                                                       *)
(*   slot       one operation of the author: one record and its ghosts.    *)
(*   position   the local schedule position (event id) of an operation in  *)
(*              the execution that created it.  The slots in SamePos have  *)
(*              the same position, so two live operations of two           *)
(*              executions share one event id (review A3).  Every other    *)
(*              slot has a position of its own.                            *)
(*   child id   legacy: (origin execution, position), the same in every    *)
(*              lifetime of the parent id.  Handle child: (incarnation,    *)
(*              origin execution, position) (R12b).                        *)
(*   record     what the parent's durable history says about one slot.     *)
(*   run        ghost: the true lifetime number of the parent id.  It      *)
(*              grows at delete + recreate.  "inc" is the wire value.      *)
(*   author     the person who wrote the orchestration.  TLC plays the     *)
(*              author: in every committed turn it picks one operation     *)
(*              per slot, how the turn ends, and which replies of the      *)
(*              batch user code never saw (F4).  Nothing is durable        *)
(*              before the ack (F1), so the choice is made in the ack.     *)
(*                                                                         *)
(* Not modelled:                                                           *)
(*   - activities, timers as handles, try_result, recorded waits;          *)
(*   - the poll loop inside one turn (HandleReplay.tla); this module       *)
(*     assumes that replay rebuilds user state exactly;                    *)
(*   - more than one parent id, grandchildren, a child that rolls over     *)
(*     (it keeps its parent link, F9);                                     *)
(*   - the 256-record and 1 MiB carry caps, the 100-arrival queue cap;     *)
(*   - version pinning, the gate R13 and mixed fleets (F19), except a      *)
(*     child reply built by a worker that does not name the sender;        *)
(*   - a parent that is itself a child: its reply to its own parent is     *)
(*     the child reply of this model (switch ChildSilentFail = today);     *)
(*   - explicit child ids for legacy children (cold collisions, F12),      *)
(*     except one stranger that takes a handle-shaped id;                  *)
(*   - crash and retry of a child turn after its first turn;               *)
(*   - a cancel fetched together with a completing child turn;             *)
(*   - saved handles restored into another lifetime (R12d).                *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Mode,             \* "Legacy" | "Handles" | "Detach"
    ReadPolicy,       \* R9: "TakeOnRead" | "DropReadAtRollover" | "KeepUntilRelease" | "ReadReleases"
    Slots,            \* child slots (model values): one operation of the author each
    SamePos,          \* the slots that have one and the same local schedule position (event id)
    PosP,             \* that position (a model value); every other slot has its own position
    AuthorParks,      \* TRUE: the author never ends the parent (no return, no rollover, no failure of its own)
    Workers,          \* orchestration workers (model values)
    NoW,              \* "no worker" (model value)
    MaxExec,          \* executions 1..MaxExec
    MaxSpawns,        \* children the author may start in one behaviour
    MaxTicks,         \* timer or queue wake-ups for the parent
    MaxCrash,         \* parent-turn crashes between fetch and ack
    MaxTakeover,      \* lock expiries with takeover
    MaxDup,           \* duplicate deliveries (reply or CancelInstance)
    MaxExtCancel,     \* external CancelInstance for the parent
    MaxRecreate,      \* force delete + recreate of the parent id
    MaxPoison,        \* poison terminations of the parent
    MaxChildCrash,    \* crashes of a child's first turn
    Kinds,            \* kinds the author may start: subset of {"legacy", "spawned"}
    LegacyIntent,     \* "documented": a dropped or rollover-orphaned legacy child is no longer wanted
                      \* "durable":    the author of Issue 79, who still wants it
    FetchSubset,      \* TRUE: a fetch sees any non-empty part of the queue (visibility delays)
    ChildCanFail,     \* a child may end with a system failure
    AckCanFail,       \* the ack of a parent turn may fail; the fallback commit then ends the parent
    \* --- environment switches: known limits and bugs of today's runtime
    DeleteGap,              \* F17 as coded: delete misses a child that has no instance row yet
    UnknownDrop,            \* a CancelInstance fetched before the child exists is dropped (PostgreSQL)
    PoisonScope,            \* "none" | "item" | "any": where poison may hit the parent (F11, F16)
    OldWorkerRunsChild,     \* a child's reply may be built by a worker that does not name the sender
    DiscardedRead,          \* the runtime may return an outcome into a block the author then drops
    UnstampedLegacyChild,   \* F20: a legacy child without the parent-execution stamp
    PoisonTerminalChild,    \* F15: a terminal child sends a second, conflicting reply
    ChildSilentFail,        \* F9: a child ends with no reply
    IncarnationRepeats,     \* the recreated parent may draw an incarnation used before
    ForgedHandleShapedId,   \* a stranger starts an instance at a handle child's id (R12e off)
    UnreadableHistory,      \* U3: the parent may be ended with a history that cannot be read (nothing is sent)
    Witness,                \* "none" | "W1" .. "W16" | "I2"
    \* --- faults: one bug each
    F_CarryForgetsPending, F_CarryFromSeenOnly, F_CarryReleased, F_CarryEveryRolloverSpawn,
    F_WaitDropCancels, F_AdmitAnyStale, F_NoDedup, F_DedupSuccessOnly, F_RestartOnCan,
    F_NoOwnerEndCancel, F_PoisonCleanupFromItemOnly, F_CleanupLostOnLimit, F_SweepFromDelta,
    F_NoCascadeDelete, F_NoLockFence, F_WrongOutcomeOnCancel, F_NoSenderCheck,
    F_IdWithoutIncarnation, F_LegacyIgnoresSender, F_SysErrAborts, F_CanDropsStart,
    F_LegacyDropNoCancel, F_CancelAlways, F_SettleOverwritesRelease, F_CancelOverwritesSettle,
    F_CompareRawSuffix, F_FallbackCommitSilent,
    F_KeyByLocalPosition,          \* A3: a handle record is found by its local position only
    F_LegacyScheduleCheckFirst,    \* D1: today's order: the schedule check of the current execution runs first
    F_HandleSysViaLegacyArm        \* A5: a handle child's system failure takes the legacy abort arm

Protocol == Mode = "Detach"
Engine == IF Protocol THEN "Handles" ELSE Mode

ASSUME /\ Mode \in {"Legacy", "Handles", "Detach"}
       /\ ReadPolicy \in {"TakeOnRead", "DropReadAtRollover", "KeepUntilRelease", "ReadReleases"}
       /\ Kinds \subseteq {"legacy", "spawned"}
       /\ LegacyIntent \in {"documented", "durable"}
       /\ PoisonScope \in {"none", "item", "any"}
       /\ MaxExec >= 1
       /\ SamePos \subseteq Slots /\ PosP \notin Slots /\ AuthorParks \in BOOLEAN

VARIABLES
    run,       \* ghost: true lifetime number of the parent id
    inc,       \* R12a incarnation; Detach: ghost high-water of committed seeds, NEVER a seed source
    par,       \* parent instance: [st, exec, end]
    rec,       \* [Slots -> record]: the history of the current (or just ended) execution, per slot
    can,       \* the rollover item: [on, list]; "list" is ContinueAsNew.carried_operations
    pq,        \* the parent's orchestrator queue: a set of messages
    kids,      \* child instances and child first turns in flight: a set of records, one per id
    cq,        \* messages to children: starts and cancels
    lock,      \* worker that holds the parent's instance lock, or NoW
    wk,        \* [Workers -> parent turn in flight]
    wants,     \* ghost: the author still wants the outcome of the child at this slot
    asked,     \* ghost: the author called cancel on it
    csent,     \* ghost: this lifetime enqueued a CancelInstance for it
    starts,    \* ghost: StartOrchestration messages this lifetime enqueued for it
    wid,       \* ghost: the id of the child the four ghosts above talk about
    gone,      \* ghost: the handle at this slot was released (by the author or by a read)
    hstarted,  \* ghost: ids of handle children whose start this lifetime committed
    stale,     \* ghost: a turn was committed by a worker that did not hold the lock
    gf,        \* ghost flags: [resur, sysH, nd, boundary]
    bud,       \* budgets used
    wit,       \* witness progress (moves only when Witness names a case)
    taint      \* fault runs: the invariant that the active fault must break has failed

vars == <<run, inc, par, rec, can, pq, kids, cq, lock, wk,
          wants, asked, csent, starts, wid, gone, hstarted, stale, gf, bud, wit, taint>>
gvars == <<wants, asked, csent, starts, wid, gone, hstarted>>

-------------------------------------------------------------------------------
\* Shapes

NoRun    == -2
Stranger == -1            \* ghost owner of an instance that another parent started
Runs     == 0..MaxRecreate
\* the local schedule position of the operation in slot s
PosOf(s)  == IF s \in SamePos THEN PosP ELSE s
Positions == {PosOf(s) : s \in Slots}
AtPos(p)  == {s \in Slots : PosOf(s) = p}
NoSlot   == NoW
NoId     == [k |-> "none", w |-> 0, e |-> 0, s |-> NoW]
NoMsg    == [t |-> "none"]
\* In Detach, .s of a handle id is a successful-detach ordinal. Slots and
\* Positions are model values. The abstract high parent_id range is a pair
\* (origin,ordinal), disjoint from all ordinary event numbers. This is the
\* injective packing of runtime design 3.2 modulo renaming, not bit math.
Ordinals == 1..MaxSpawns
Seeds == (MaxExec + 1)..(MaxExec + MaxSpawns + MaxCrash + MaxTakeover + MaxRecreate)
High == [e : 1..MaxExec, n : Ordinals]
ChildIds == IF Protocol
            THEN [k : {"l"}, w : {0}, e : 1..MaxExec, s : Positions]
                 \cup [k : {"h"}, w : Seeds, e : 1..MaxExec, s : Ordinals]
            ELSE [k : {"l", "h"}, w : Runs, e : 1..MaxExec, s : Positions]

\* st      None: the current execution has no schedule and no seed for this slot
\* kind, origin, w: with the slot they give the child id
\* creq    a Cancel command is in history (legacy: the dropped-future breadcrumb)
\* out     the settled outcome
\* rel     a Release event is in history: "explicit" (R8) or "read" (R9, ReadReleases)
\* rd      user code read the outcome in this execution (not a history event)
\* seeded  the record came from the rollover item (R6)
\* cas     the Cancel command follows the settle event in history (CB-2)
\* zs, rs, fs, src: ghosts written by a settle (see SettleRec)
NoRec == [st |-> "None", kind |-> "none", origin |-> 0, w |-> 0, ord |-> 0, creq |-> FALSE, out |-> "none",
          rel |-> "no", rd |-> FALSE, seeded |-> FALSE, cas |-> FALSE,
          zs |-> FALSE, rs |-> FALSE, fs |-> FALSE, src |-> NoRun]

RecType == [st : {"None", "Pending", "Settled"}, kind : {"none", "legacy", "spawned"},
            origin : 0..MaxExec, w : IF Protocol THEN Seeds \cup {0} ELSE Runs,
            ord : 0..MaxSpawns, creq : BOOLEAN,
            out : {"none", "ok", "cancelled", "sys", "collision"},
            rel : {"no", "explicit", "read"}, rd : BOOLEAN, seeded : BOOLEAN, cas : BOOLEAN,
            zs : BOOLEAN, rs : BOOLEAN, fs : BOOLEAN, src : {NoRun} \cup Runs]

NoRecs == [s \in Slots |-> NoRec]
NoCan  == [on |-> FALSE, list |-> NoRecs]

\* messages to the parent
StartMsg(r)   == [t |-> "start", r |-> r]
TickMsg       == [t |-> "tick"]
PCancelMsg(c) == [t |-> "pcancel", c |-> c]
CanMsg        == [t |-> "can"]
\* pe, s    routing: parent execution and schedule event id (a position)
\* gid      the replying child's own id.  It is on the wire only in Handles mode
\*          and only if the worker that built the reply names the sender (R12c).
\* gr       ghost: the lifetime the reply is for
\* p2       a second, conflicting reply of a child that had ended (F15)
ReplyMsg(pe, s, out, gid, gr, stamped, p2) ==
    [t |-> "reply", pe |-> pe, s |-> s, out |-> out, gid |-> gid, gr |-> gr,
     stamped |-> stamped, p2 |-> p2, c |-> 1]

IsPMsg(m) ==
    \/ m \in [t : {"start"}, r : Runs]
    \/ m = TickMsg
    \/ m = CanMsg
    \/ m \in [t : {"pcancel"}, c : 1..MaxExtCancel]
    \/ m \in [t : {"reply"}, pe : IF Protocol THEN (1..MaxExec) \cup Seeds ELSE 1..MaxExec,
              s : IF Protocol THEN Positions \cup High ELSE Positions,
              out : {"ok", "cancelled", "sys", "collision"},
              gid : ChildIds, gr : Runs, stamped : BOOLEAN, p2 : BOOLEAN, c : 1..2]

\* messages to children.  r: ghost sender (a lifetime, or Stranger).
\* gs: ghost: the sender had committed a start for this id when it sent the cancel.
\* parent_execution_id and parent_id, sent once with the actual child start.
LinkFields(id) == IF id.k = "h"
                  THEN [pe |-> id.w, pid |-> [e |-> id.e, n |-> id.s]]
                  ELSE [pe |-> id.e, pid |-> id.s]
StartC(id, r, c) == IF Protocol
                    THEN [t |-> "start", id |-> id, r |-> r, c |-> c, echo |-> LinkFields(id)]
                    ELSE [t |-> "start", id |-> id, r |-> r, c |-> c]
CancelC(id, r, gs, c) == [t |-> "cancel", id |-> id, r |-> r, gs |-> gs, c |-> c]
IsCMsg(m) ==
    \/ IF Protocol THEN m \in [t : {"start"}, id : ChildIds, r : Runs \cup {Stranger}, c : 1..2,
                               echo : [pe : (1..MaxExec) \cup Seeds, pid : Positions \cup High]]
       ELSE m \in [t : {"start"}, id : ChildIds, r : Runs \cup {Stranger}, c : 1..2]
    \/ m \in [t : {"cancel"}, id : ChildIds, r : Runs, gs : BOOLEAN, c : 1..2]

\* a child instance, or (st = "inflight") a child's first turn that was fetched
\* and not yet acked: there is a lock and a batch, but no instance row (F17)
\* own   ghost: who started it;  link: the parent on the wire ("P" or the stranger "Q")
\* ust   F20: its start had no parent-execution stamp
\* rep   ghost: it sent a reply to its parent
IsKid(k) ==
    /\ k.id \in ChildIds
    /\ k.st \in {"inflight", "running", "done"}
    /\ k.out \in {"none", "ok", "cancelled", "sys", "silent"}
    /\ k.own \in Runs \cup {Stranger, NoRun}
    /\ k.link \in {"none", "P", "Q"}
    /\ k.ust \in BOOLEAN /\ k.rep \in BOOLEAN /\ k.p2 \in BOOLEAN
    /\ \A m \in k.fb : IsCMsg(m)

\* The plan is RAM inside the fetched turn, not a second record store.
\* seq is the schedule order within this turn (a ghost for order tests).
Free == [phase |-> "free", seq |-> 0, id |-> NoId, late |-> FALSE]
Blank == [s \in Slots |-> Free]
Idle == IF Protocol THEN [on |-> FALSE, batch |-> {}, r |-> 0, plan |-> Blank]
        ELSE [on |-> FALSE, batch |-> {}, r |-> 0]
Fetched(B) == [Idle EXCEPT !.on = TRUE, !.batch = B, !.r = run]

TypeOK ==
    /\ run \in Runs /\ inc \in (IF Protocol THEN Seeds \cup {0} ELSE Runs)
    /\ par \in [st : {"Absent", "Running", "Gap", "Ended"}, exec : 0..MaxExec,
                end : {"none", "completed", "cancelled", "abort", "limit", "poison", "fallback", "unreadable"}]
    /\ rec \in [Slots -> RecType]
    /\ can \in [on : BOOLEAN, list : [Slots -> RecType]]
    /\ \A m \in pq : IsPMsg(m)
    /\ \A k \in kids : IsKid(k)
    /\ \A k1, k2 \in kids : k1.id = k2.id => k1 = k2
    /\ \A m \in cq : IsCMsg(m)
    /\ lock \in Workers \cup {NoW}
    /\ \A w \in Workers : /\ wk[w].on \in BOOLEAN /\ wk[w].r \in Runs
                         /\ \A m \in wk[w].batch : IsPMsg(m)
    /\ wants \in [Slots -> BOOLEAN] /\ asked \in [Slots -> BOOLEAN] /\ csent \in [Slots -> BOOLEAN]
    /\ starts \in [Slots -> 0..3]
    /\ \A s \in Slots : wid[s] = NoId \/ wid[s] \in ChildIds
    /\ gone \in [Slots -> BOOLEAN]
    /\ hstarted \subseteq ChildIds
    /\ stale \in BOOLEAN
    /\ gf \in [resur : BOOLEAN, sysH : BOOLEAN, nd : BOOLEAN, boundary : BOOLEAN]
    /\ bud \in [tick : 0..MaxTicks, crash : 0..MaxCrash, tko : 0..MaxTakeover, dup : 0..MaxDup,
                xc : 0..MaxExtCancel, del : 0..MaxRecreate, poison : 0..MaxPoison,
                sp : 0..MaxSpawns, ccrash : 0..MaxChildCrash, forge : 0..1]
    /\ wit \in 0..3
    /\ taint \in BOOLEAN
    /\ (can.on <=> CanMsg \in pq)
    /\ (par.st = "Gap" => can.on)

-------------------------------------------------------------------------------
\* PROMISES.  Written before the transition rules.  Each one is a predicate on
\* the state.  None of them uses a guard of the actions below.  Where an action
\* applies a filter, the action uses wire data and the promise uses the ghosts.

ParentAlive == par.st \in {"Running", "Gap"}

\* The id of the child that a record stands for.
RecId(r, s) == [k |-> IF r.kind = "spawned" THEN "h" ELSE "l", w |-> r.w, e |-> r.origin,
                s |-> IF Protocol /\ r.kind = "spawned" THEN r.ord ELSE PosOf(s)]

\* What the parent durably knows about a slot: between two executions it is the
\* rollover item in the queue, otherwise the current execution's history.
Known(s) == IF par.st = "Gap" THEN can.list[s] ELSE rec[s]
Held(s)  == {rec[s], can.list[s]}

\* A wait on the record can still return its outcome.
Live(r) == r.st # "None" /\ r.rel = "no" /\ ~(ReadPolicy = "TakeOnRead" /\ r.rd)
\* A read took the record out of the next rollover (R9).
ReadGone(r) == r.rd /\ ReadPolicy \in {"TakeOnRead", "DropReadAtRollover"}

\* Producer side: the wanted child, started by this lifetime, has ended and has
\* sent a reply.  Consumer side: no such reply is still in the parent's queue
\* (a fetched reply stays in the queue until the ack deletes it).
ChildReplied(s) == \E k \in kids : k.id = wid[s] /\ k.own = run /\ k.st = "done" /\ k.rep
ReplyAcked(s)   == ChildReplied(s) /\ ~\E m \in pq : m.t = "reply" /\ m.gid = wid[s] /\ m.gr = run
HoldsOutcome(s) == Known(s).st = "Settled" /\ Live(Known(s)) /\ RecId(Known(s), s) = wid[s]

\* A child is started at most once, whatever crashes, retries or rollovers happen.
Inv_StartOnce == \A s \in Slots : starts[s] <= 1

\* A child that the author started and still wants has had its start enqueued
\* (Issue item I3; rule R1 for a turn that ends in rollover).
Inv_StartNotLost == \A s \in Slots : wants[s] => starts[s] >= 1

\* The runtime never asks a child to cancel unless the author cancelled or
\* released it, or the parent ended, or (legacy) the author no longer wants it.
\* This holds for a cancel from any lifetime of the parent id.
Inv_NoUnaskedCancel ==
    \A s \in Slots :
        /\ csent[s] => (asked[s] \/ ~wants[s])
        /\ (wants[s] /\ ~asked[s]) => ~\E m \in cq : m.t = "cancel" /\ m.id = wid[s]

\* CB-1: no cancel is enqueued for a handle child unless its start was enqueued
\* earlier or in the same ack.
Inv_NoCancelWithoutStart == \A m \in cq : (m.t = "cancel" /\ m.id.k = "h") => m.gs

\* The same promise for legacy children.  Today's code breaks it.
Inv_LegacyNoCancelWithoutStart == \A m \in cq : (m.t = "cancel" /\ m.id.k = "l") => m.gs

\* A cancel for a handle child never reaches an instance that another parent started.
Inv_NoCancelToStranger ==
    \A m \in cq : (m.t = "cancel" /\ m.id.k = "h") =>
        ~\E k \in kids : k.id = m.id /\ k.own = Stranger

\* If the author still wants the outcome, the parent is alive, the child has
\* ended and its reply is in no queue and in no uncommitted turn, then the
\* parent's durable state holds that outcome.
Inv_NoLostOutcome ==
    \A s \in Slots : (wants[s] /\ ParentAlive /\ ReplyAcked(s)) => HoldsOutcome(s)

\* A child of this parent that has ended has sent a reply (producer side).
Inv_TerminalChildReplies == \A k \in kids : (k.st = "done" /\ k.link = "P") => k.rep

\* An outcome the parent holds equals the first terminal outcome of the child
\* that the record stands for.  A collision outcome says: your start was
\* refused.  It is true only if the instance at that id is not a child that this
\* lifetime started (review carbon-packet.md B2).
Inv_OutcomeTrue ==
    \A s \in Slots : \A r \in Held(s) :
        (r.st = "Settled" /\ r.src = run) =>
            IF r.out = "collision"
            THEN \E k \in kids : k.id = RecId(r, s) /\ k.own # run
            ELSE \E k \in kids : k.id = RecId(r, s) /\ k.own = run /\ k.st = "done" /\ k.out = r.out

\* A record settles at most once and never changes afterwards.
Inv_SettleOnce == \A s \in Slots : \A r \in Held(s) : ~r.rs

\* A reply of this lifetime settles only the live record of the child that sent
\* it: never another child's record, a released record or an empty slot.
Inv_StaleIgnored == \A s \in Slots : \A r \in Held(s) : ~r.zs

\* No stale reply fails the parent.
Inv_StaleNeverFailsParent == ~gf.nd

\* No call returns a result that a child with another id produced, when the
\* reply names its sender (R3(a), R11b).
Inv_NoForeignReply == \A s \in Slots : \A r \in Held(s) : ~r.fs

\* A released or consumed record is never carried.
Inv_NoZombieCarry ==
    par.st = "Gap" =>
        \A s \in Slots : can.list[s].st # "None" =>
            (rec[s].rel = "no" /\ ~ReadGone(rec[s]) /\ can.list[s].rel = "no")

\* A released handle never returns an outcome later.
Inv_NoResurrect == ~gf.resur

\* The carried list is a function of the ended execution's history and seed.
Seed(r)      == [r EXCEPT !.seeded = TRUE, !.rd = FALSE]
HistCarry(r) == IF r.kind = "spawned" /\ r.st # "None" /\ r.rel = "no" THEN Seed(r) ELSE NoRec
Inv_CarryFromHistory == par.st = "Gap" => \A s \in Slots : can.list[s] = HistCarry(rec[s])

\* After the parent has ended, every handle child that this lifetime started and
\* that still runs, or will run, has a CancelInstance waiting in its queue.
RunsOrWillRun(id) ==
    \/ \E k \in kids : k.id = id /\ k.st = "running" /\ k.own = run
    \/ \E m \in cq : m.t = "start" /\ m.id = id /\ m.r = run
OwnerEndClean == \A id \in hstarted : RunsOrWillRun(id) => \E m \in cq : m.t = "cancel" /\ m.id = id
\* U3: on every terminal path that can read the history.
Inv_OwnerEndCleans == (par.st = "Ended" /\ par.end # "unreadable") => OwnerEndClean
\* The unconditional form.  It fails when the history cannot be read (documented limit).
Inv_OwnerEndCleansAlways == par.st = "Ended" => OwnerEndClean

\* After delete and recreate of the parent id, the new parent never holds an
\* outcome that was produced for the old parent.
Inv_NoCrossRunLeak == \A s \in Slots : \A r \in Held(s) : r.st = "Settled" => r.src = run

\* A worker whose lock was taken over never commits a turn.
Inv_NoStaleCommit == ~stale

\* A handle child's failure never ends the parent by itself.  The ghost gf.sysH
\* reads what happened in a committed turn, not a fault flag (review A5): the
\* turn could only end as an abort, the batch applied a handle child's system
\* failure, and no nondeterminism error and no legacy child's failure was there.
Inv_HandleFailureIsData == ~gf.sysH

\* Directed assertion of HANDLES-failure-data-independent: an author who parks
\* for ever, in a world with no other cause of ending, keeps the parent alive.
Inv_ParkedParentAlive == AuthorParks => par.st # "Ended"

-------------------------------------------------------------------------------
\* The turn: what one committed ack does to the parent's durable state.

Class(o)   == IF o = "ok" THEN "ok" ELSE "fail"
\* the sender id as the parent can read it
\* In Detach m.gid, m.gr and stamped are producer ghosts, never routing
\* inputs. Reconstruct solely from both echoed fields (H25, RD-7 A).
Decode(m) == IF m.s \in High /\ m.pe \in Seeds
             THEN [k |-> "h", w |-> m.pe, e |-> m.s.e, s |-> m.s.n]
             ELSE NoId
Snd(md, m) == IF Protocol THEN Decode(m)
              ELSE IF md = "Handles" /\ m.stamped THEN m.gid ELSE NoId
Wire       == IF F_IdWithoutIncarnation THEN 0 ELSE inc

\* R11c (revision 2): where prep_completions takes reply m, given the records
\* R before the batch, in execution c.  Sender first:
\*   (1) a reply that names its sender goes to the live handle record with that
\*       full child id, the seed included (R3);
\*   (2) else to the legacy schedule of the current execution at the reply's
\*       event id, if that schedule's recorded target is the sender (R11b, CB-3);
\*   (3) else it is dropped.  It never fails the parent.
\* A reply with no sender keeps today's rules (F2, F3): the schedule of the
\* current execution at its event id, or a nondeterminism error if there is
\* none.  No rule reads the shape of an id (review B1).
\* Result: [s |-> slot or NoSlot, how |-> "handle" | "legacy" | "stale" | "drop" | "nondet"]
HRec(r)    == r.kind = "spawned" /\ r.st # "None"
LRec(r, c) == r.kind = "legacy" /\ r.st # "None" /\ r.origin = c
PriorRoute(md, R, m, c) ==
    LET snd == Snd(md, m)
        \* two records of one position differ in their origin execution
        newest(S) == CHOOSE s \in S : \A x \in S : R[x].origin <= R[s].origin
        hs == IF md # "Handles" THEN {}
              ELSE IF F_KeyByLocalPosition THEN {s \in AtPos(m.s) : HRec(R[s])}
              ELSE IF F_NoSenderCheck THEN {s \in AtPos(m.s) : HRec(R[s]) /\ R[s].origin = m.pe}
              ELSE {s \in Slots : HRec(R[s]) /\ snd = RecId(R[s], s)}
        ls == {s \in AtPos(m.s) : LRec(R[s], c)}                     \* one at most
        hc == {s \in AtPos(m.s) : HRec(R[s]) /\ R[s].origin = c}     \* one at most
        sok(s) == \/ snd = NoId
                  \/ (~F_CompareRawSuffix /\ snd = RecId(R[s], s))    \* CB-3: full ids
                  \/ F_LegacyIgnoresSender
        lok == {s \in ls : sok(s)}
        none(h) == [s |-> NoSlot, how |-> h]
        \* F2, F3: today's rules
        today == IF m.pe # c THEN none("drop")                                  \* reply of another execution
                 ELSE IF ls = {} THEN none(IF hc # {} THEN "drop" ELSE "nondet")  \* no matching schedule
                 ELSE IF lok = {} THEN none("drop")                              \* R11b
                 ELSE [s |-> newest(lok), how |-> "legacy"]
        base == IF hs # {} THEN [s |-> newest(hs), how |-> "handle"]
                ELSE IF snd = NoId \/ F_LegacyScheduleCheckFirst THEN today
                ELSE IF m.pe = c /\ lok # {} THEN [s |-> newest(lok), how |-> "legacy"]
                ELSE none("drop")
    IN  \* fault: a reply of an earlier execution that would be dropped is applied to the record
        \* at its position (only where one slot has that position)
        IF /\ F_AdmitAnyStale /\ md = "Handles" /\ m.pe < c /\ base.s = NoSlot /\ base.how = "drop"
           /\ Cardinality(AtPos(m.s)) = 1
        THEN [s |-> CHOOSE s \in AtPos(m.s) : TRUE, how |-> "stale"]
        ELSE base

\* High range first, never fall through. Low range: legacy execution/event
\* tests including the hc guard against landing on a marked start. No sender
\* extension is used on either path. F_NoSenderCheck here omits the seed.
Route(md, R, m, c) ==
    IF ~Protocol THEN PriorRoute(md, R, m, c)
    ELSE IF m.s \in Positions THEN PriorRoute("Legacy", R, m, c)
    ELSE LET id == Decode(m)
             hs == {s \in Slots : HRec(R[s]) /\ id # NoId /\ R[s].origin = id.e
                                 /\ R[s].ord = id.s /\ (F_NoSenderCheck \/ R[s].w = id.w)}
         IN IF hs = {} THEN [s |-> NoSlot, how |-> "drop"]
            ELSE [s |-> CHOOSE s \in hs : TRUE, how |-> "handle"]

\* What the reply does to record r of its slot:  "settle" = a settle event for
\* r;  "drop" = no event (stale or duplicate);  "nondet" = the turn aborts with
\* a nondeterminism error.
DispAt(md, r, m, c, how) ==
    LET d == CASE how = "handle" ->
                    IF r.st = "Pending" THEN (IF r.rel = "no" THEN "settle" ELSE "drop")
                    ELSE IF F_NoDedup \/ (F_DedupSuccessOnly /\ Class(m.out) # Class(r.out))
                         THEN "settle" ELSE "drop"
               [] how = "legacy" ->
                    IF r.st = "Pending" THEN "settle"
                    ELSE IF Class(m.out) = Class(r.out) THEN "drop"                  \* F3: duplicate of the same kind
                    ELSE "nondet"                                                    \* F3: completion without open schedule
               [] OTHER -> "drop"                                                    \* "stale"
    IN  IF d = "drop" /\ F_AdmitAnyStale /\ md = "Handles" /\ m.pe < c /\ r.st # "Settled"
        THEN "settle" ELSE d

\* The settle event.  Ghosts:
\*   src  the lifetime the reply was for
\*   zs   a reply of this lifetime settled a record that is not the sender's live record
\*   rs   the record was settled before
\*   fs   the reply named a sender that is not the record's child
SettleRec(md, r, s, m, multi) ==
    LET out  == IF F_WrongOutcomeOnCancel /\ r.creq /\ m.out = "ok" THEN "cancelled" ELSE m.out
        own  == IF r.st = "None" THEN FALSE ELSE m.gid = RecId(r, s)
        base == IF r.st = "None"
                THEN [NoRec EXCEPT !.kind = IF m.gid.k = "h" THEN "spawned" ELSE "legacy",
                                   !.origin = m.pe, !.w = m.gid.w, !.seeded = TRUE]
                ELSE r
    IN  [base EXCEPT !.st = "Settled", !.out = out, !.src = m.gr,
                     !.zs = (r.zs \/ (m.gr = run /\ (~own \/ r.rel # "no"))),
                     !.rs = (r.rs \/ r.st = "Settled" \/ multi),
                     !.fs = (r.fs \/ (Snd(md, m) # NoId /\ ~own))]

\* --- the author's operations ---

NewH == {"spawnH", "spawnRel", "spawnCancel"}
SpawnOps == NewH \cup {"spawnL", "spawnDrop"}
Ops(md) ==
    {"noop"}
    \cup (IF Protocol /\ "spawned" \in Kinds THEN {"spawnCancel"} ELSE {})
    \cup (IF Protocol /\ "legacy" \in Kinds THEN {"spawnDrop"} ELSE {})
    \cup (IF "legacy" \in Kinds THEN {"spawnL", "read", "drop"} ELSE {})
    \cup (IF "legacy" \in Kinds /\ LegacyIntent = "durable" THEN {"dropKeep"} ELSE {})
    \cup (IF md = "Handles" /\ "spawned" \in Kinds
          THEN {"spawnH", "spawnRel", "cancel", "release", "read"} ELSE {})
    \cup (IF md = "Handles" /\ "spawned" \in Kinds /\ DiscardedRead THEN {"readDrop"} ELSE {})
    \cup (IF md = "Handles" /\ "spawned" \in Kinds /\ F_WaitDropCancels THEN {"waitdrop"} ELSE {})

\* continue  user code is blocked; every batch event was applied (F4)
\* can       rollover (execution.rs:339-411)
\* complete  user code returned, with a result or with an error
\*           (execution.rs:264-338).  Both drop every future (F8)
\*           In "can" and "complete" user code may have returned before it saw
\*           a suffix of the batch (F4).  In every ending but the two below it
\*           may have acted before a later event of the batch (CB-2).  Set U
\* abort     the turn fails before user code decides: nondeterminism, a legacy
\*           child's system failure, or a panic.  No user operation is recorded
\* cancelled an external cancel request is in history (F6)
\* limit     the disposition is replaced by Failed after user code ran and the
\*           outbound items are cleared (orchestration.rs:219-247)
\* fallback  the ack fails; the fallback commit writes only a failure event.
\*           Nothing else of the turn is committed (orchestration.rs:1005-1061)
Endings == {"continue", "can", "complete", "abort", "cancelled", "limit", "fallback"}   \* see "ends" in AckRun

\* ru: the record as user code saw it
OpOk(md, op, ru, s, ending) ==
    CASE op = "noop"     -> TRUE
      [] op \in NewH -> md = "Handles" /\ ru.st = "None" /\ ~wants[s]
      [] op \in {"spawnL", "spawnDrop"} -> ru.st = "None" /\ ~wants[s]
      [] op = "cancel"   -> ru.kind = "spawned" /\ ru.st = "Pending" /\ Live(ru) /\ ~ru.creq
      [] op = "release"  -> ru.kind = "spawned" /\ Live(ru)
      [] op = "read"     -> /\ ru.st = "Settled"
                            /\ IF ru.kind = "spawned" THEN Live(ru) ELSE (~ru.creq /\ ~ru.rd)
      [] op = "readDrop" -> ru.kind = "spawned" /\ ru.st = "Settled" /\ Live(ru)
      [] op \in {"drop", "dropKeep"} ->
                            ru.kind = "legacy" /\ ru.st = "Pending" /\ ~ru.creq /\ ending = "continue"
      [] op = "waitdrop" -> /\ ru.kind = "spawned" /\ ru.st = "Pending" /\ Live(ru) /\ ~ru.creq
                            /\ ending \in {"continue", "can"}

\* the events that the operation adds to history (rh: the record by history).
\* early: user code acted before the settle event of this batch was applied to
\* it, so the command event follows the settle event in history (CB-2).  Record
\* states only move forward: a settle on a released record changes nothing, a
\* cancel on a settled record changes nothing.
\* A mark is copied from the exact draft returned to user code. The
\* historical comparison modes still choose the wire id at commit.
Marked(w, s, c) ==
    IF Protocol THEN LET id == wk[w].plan[s].id
                     IN [NoRec EXCEPT !.st = "Pending", !.kind = "spawned",
                                      !.origin = id.e, !.w = id.w, !.ord = id.s]
    ELSE [NoRec EXCEPT !.st = "Pending", !.kind = "spawned", !.origin = c, !.w = Wire]
ApplyOp(op, rh, c, early, w, s) ==
    CASE op = "noop"     -> rh
      [] op = "spawnH"   -> Marked(w, s, c)
      [] op = "spawnRel" -> [Marked(w, s, c) EXCEPT !.rel = "explicit"]
      [] op = "spawnCancel" -> [Marked(w, s, c) EXCEPT !.creq = TRUE]
      [] op = "spawnDrop" -> [NoRec EXCEPT !.st = "Pending", !.kind = "legacy", !.origin = c, !.creq = TRUE]
      [] op = "spawnL"   -> [NoRec EXCEPT !.st = "Pending", !.kind = "legacy", !.origin = c]                \* F9
      [] op = "cancel"   -> [rh EXCEPT !.creq = TRUE, !.cas = (@ \/ early)]                                \* R7
      [] op = "release"  -> IF F_SettleOverwritesRelease /\ early THEN rh
                            ELSE [rh EXCEPT !.rel = "explicit"]                                             \* R8
      \* R9.  A read: the author received the outcome.  KeepUntilRelease: taking
      \* the value emits Release(read).  ReadReleases: the wait itself emits it.
      [] op = "read" ->
            IF rh.kind = "spawned" /\ ReadPolicy \in {"KeepUntilRelease", "ReadReleases"}
            THEN [rh EXCEPT !.rel = "read", !.rd = TRUE]
            ELSE [rh EXCEPT !.rd = TRUE]
      \* The wait returned into a block that the author then dropped.
      [] op = "readDrop" ->
            CASE ReadPolicy = "KeepUntilRelease" -> rh
              [] ReadPolicy = "ReadReleases"     -> [rh EXCEPT !.rel = "read", !.rd = TRUE]
              [] OTHER                           -> [rh EXCEPT !.rd = TRUE]
      [] op \in {"drop", "dropKeep", "waitdrop"} -> [rh EXCEPT !.creq = TRUE]                               \* F8

\* a StartOrchestration leaves with this ack
OpStart(op, ending) ==
    CASE op \in NewH -> ending = "continue" \/ (ending = "can" /\ ~F_CanDropsStart)   \* R1, R10b
      [] op \in {"spawnL", "spawnDrop"} -> ending = "continue"                    \* F9, F10 (I3)
      [] OTHER -> FALSE

\* a CancelInstance leaves with this ack, in a turn that does not end the parent
OpCancel(md, op, ru) ==
    CASE op = "cancel"   -> TRUE                                              \* R7
      [] op = "release"  -> ru.st = "Pending" /\ ~ru.creq                     \* R8
      [] op \in {"spawnRel", "spawnCancel"} -> TRUE                            \* start first, then cancel
      [] op = "spawnDrop" -> ~F_LegacyDropNoCancel
      [] op \in {"drop", "dropKeep"} -> ~(F_LegacyDropNoCancel /\ md = "Handles")   \* F8 (I1)
      [] op = "waitdrop" -> TRUE                                              \* fault only
      [] OTHER -> FALSE

\* a CancelInstance leaves with the ack that ends the parent.
\* Handle children: R10a-c, from durable history (r0: before this turn, rh: with
\* this turn's settle events).  Legacy children: F8 (futures dropped at return)
\* and F14 (the Cancelled arm sweeps the whole history, this turn included).
EndCancel(md, ending, op, r0, rh, ru, re) ==
    IF re.kind = "spawned"
    THEN IF op \in NewH
         THEN F_SweepFromDelta \/ (F_CancelAlways /\ op = "spawnRel")      \* CB-1: no start, so no cancel
         ELSE /\ r0.st = "Pending" /\ ~r0.creq /\ r0.rel = "no" /\ rh.st # "Settled"
              /\ ~(F_NoOwnerEndCancel /\ r0.seeded)
              /\ ~(F_CleanupLostOnLimit /\ ending = "limit")
              /\ ~(F_FallbackCommitSilent /\ ending = "fallback")
    ELSE IF re.kind = "legacy"
    THEN CASE ending = "complete"  -> (IF op = "spawnL" THEN TRUE ELSE ru.st = "Pending") /\ ~re.creq
           [] ending = "cancelled" -> re.st = "Pending" /\ ~re.creq
           [] OTHER -> FALSE
    ELSE FALSE

\* R4, Z5: what the rollover item lists for one slot.  Legacy children are not
\* carried (F7).  re: the record at the end of the execution's history.
CarryOf(md, re, spawnedNow, unseen) ==
    IF md = "Legacy" \/ re.kind # "spawned" \/ re.st = "None" THEN NoRec
    ELSE IF F_CarryEveryRolloverSpawn /\ spawnedNow THEN Seed([re EXCEPT !.rel = "no"])
    ELSE IF re.rel # "no" \/ ReadGone(re) THEN (IF F_CarryReleased THEN Seed(re) ELSE NoRec)
    ELSE IF re.st = "Pending" THEN (IF F_CarryForgetsPending THEN NoRec ELSE Seed(re))
    ELSE IF (F_CarryFromSeenOnly /\ unseen) \/ (F_CancelOverwritesSettle /\ re.cas)
         THEN Seed([re EXCEPT !.st = "Pending", !.out = "none", !.src = NoRun])
    ELSE Seed(re)

-------------------------------------------------------------------------------
\* Actions: the parent's dispatcher

Valid(w) == wk[w].on /\ (lock = w \/ F_NoLockFence)

\* H1-H4. The lock fixes both R0 and B throughout a live attempt. AckRun
\* can therefore compute batch admission at the ack: the new calls only
\* need the schedule domain, origin and seed, never a settlement. Abort
\* and fallback may discard a whole plan. No new wait/replay semantics.
TurnExec == CASE par.st = "Running" -> par.exec
              [] par.st = "Gap" -> par.exec + 1
              [] OTHER -> 1
Before == IF par.st = "Gap" THEN can.list ELSE IF par.st = "Running" THEN rec ELSE NoRecs
Local(w) == /\ wk[w].on /\ lock = w
            /\ par.st = "Running" \/ (par.st = "Absent" /\ StartMsg(run) \in wk[w].batch)
                                  \/ (par.st = "Gap" /\ CanMsg \in wk[w].batch)
Staged(P) == {s \in Slots : P[s].phase # "free"}
Owned(P) == {s \in Slots : P[s].phase \in {"owned", "marked"}}
HistoryH(R) == {s \in Slots : HRec(R[s])}
FromHere(R, c) == {s \in HistoryH(R) : R[s].origin = c}
\* Canonical fresh atoms modulo renaming. This expression is evaluated
\* only by a first successful detach, NOT at parent creation/fetch. Any
\* new draw follows a committed schedule or an abandoned attempt (crash,
\* takeover, delete); these monotonically consume the four finite budgets.
\* A failed terminal ack cannot draw again before delete. No RNG state
\* need be committed. No assumption about order except in the ghost check.
FreshAtom == MaxExec + 1 + bud.sp + bud.crash + bud.tko + bud.del
DrawOrReuse(P) ==
    IF Owned(P) # {} THEN P[CHOOSE x \in Owned(P) : TRUE].id.w
    ELSE IF HistoryH(Before) # {} /\ Witness # "ProtocolRedraw"
         THEN Before[CHOOSE x \in HistoryH(Before) : TRUE].w
    ELSE IF Witness = "ProtocolReuse" THEN MaxExec + 1
    ELSE FreshAtom

\* Local writes have an explicit frame. The negative leak case breaks
\* exactly this frame, putting a real Start in the real child queue.
PlanWrite(w, P, leak) ==
    /\ wk' = [wk EXCEPT ![w].plan = P]
    /\ cq' = IF leak = NoId THEN cq ELSE cq \cup {StartC(leak, run, 1)}
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, lock, gvars, stale, gf, bud, wit>>

Schedule(w, s) ==
    LET P == wk[w].plan
        index == Cardinality(Staged(P)) + 1
    IN /\ Kinds # {} /\ bud.sp + index <= MaxSpawns
       /\ P[s] = Free /\ Before[s].st = "None" /\ ~wants[s]
       /\ \A x \in AtPos(PosOf(s)) : P[x] = Free /\ Before[x].origin # TurnExec
       /\ PlanWrite(w, [P EXCEPT ![s].phase = "pending", ![s].seq = index], NoId)

\* A poll returns control: every unmarked start is now ordinary, though
\* the worker has NOT committed. Author bound: if only spawned is enabled
\* the author always detaches before yielding. Another poll may schedule.
Drain(w) ==
    LET P == wk[w].plan
        finish(d) == CASE d.phase = "pending" -> [d EXCEPT !.phase = "held"]
                       [] d.phase = "owned" -> [d EXCEPT !.phase = "marked"]
                       [] OTHER -> d
    IN /\ \E s \in Slots : P[s].phase \in {"pending", "owned"}
       /\ "legacy" \in Kinds \/ (\A s \in Slots : P[s].phase # "pending")
       /\ PlanWrite(w, [s \in Slots |-> finish(P[s])], NoId)

DetachHandle(w, s) ==
    LET P == wk[w].plan
        late == P[s].phase = "held"
    IN /\ ~P[s].late /\ (late \/ (P[s].phase = "pending" /\ "spawned" \in Kinds))
       /\ IF late /\ Witness # "ProtocolAcceptLate"
          \* Rust consumes the unfinished ordinary future even on AlreadyStarted.
          THEN PlanWrite(w, [P EXCEPT ![s].late = TRUE, ![s].phase = "dropped"], NoId)
          ELSE LET n == Cardinality(FromHere(Before, TurnExec)) + Cardinality(Owned(P)) + 1
                   id == [k |-> "h", w |-> DrawOrReuse(P), e |-> TurnExec,
                          s |-> IF Witness = "ProtocolSlot" THEN P[s].seq ELSE n]
                   next == [P EXCEPT ![s].phase = "owned", ![s].late = late, ![s].id = id]
               IN PlanWrite(w, next, IF Witness = "ProtocolLeak" THEN id ELSE NoId)

\* A refused pending draft is absent from history and from the wire.
\* Keep only a local tombstone so a bounded script cannot loop forever.
RefusePending(w, s) ==
    /\ "legacy" \in Kinds /\ "spawned" \in Kinds
    /\ wk[w].plan[s].phase = "pending"
    /\ PlanWrite(w, [wk[w].plan EXCEPT ![s].phase = "refused"], NoId)

DropFuture(w, s) ==
    /\ wk[w].plan[s].phase = "held"
    /\ PlanWrite(w, [wk[w].plan EXCEPT ![s].phase = "dropped"], NoId)

UserStep(w) == /\ Local(w)
               /\ Drain(w) \/ (\E s \in Slots : Schedule(w, s) \/ DetachHandle(w, s)
                                                 \/ RefusePending(w, s) \/ DropFuture(w, s))

\* No direct path to any schedule in Detach. A historical ordinary future
\* also cannot turn into a handle: no fresh draft can occupy its record.
\* spawnCancel and spawnRel model using a returned handle in this turn.
MatchesPlan(w, ops, ending) ==
    IF ~Protocol \/ ending \in {"abort", "fallback"} THEN TRUE
    ELSE \A s \in Slots :
        CASE wk[w].plan[s].phase = "free" -> ops[s] \notin SpawnOps
          [] wk[w].plan[s].phase = "refused" ->
               ops[s] = (IF Witness = "PublishRefused" THEN "spawnL" ELSE "noop")
          [] wk[w].plan[s].phase = "held" -> ops[s] = "spawnL"
          [] wk[w].plan[s].phase = "dropped" -> ops[s] = "spawnDrop"
          [] wk[w].plan[s].phase = "marked" -> ops[s] \in NewH
          [] OTHER -> FALSE

\* H1, H2. Include released marks of this execution when reconstructing
\* ordinals/seed, but only the carried entries at a successor. inc is a
\* ghost, retained even through delete, to check fresh vs. restored seeds.
Inv_Plan ==
    \A w \in Workers : LET P == wk[w].plan IN
        /\ ~Local(w) => P = Blank
        /\ \A s \in Slots :
            /\ P[s].late \in BOOLEAN /\ P[s].seq \in 0..MaxSpawns
            /\ P[s].phase \in {"free", "pending", "owned", "marked", "held", "dropped", "refused"}
            /\ IF s \in Owned(P) THEN P[s].id \in ChildIds /\ P[s].id.k = "h"
               ELSE P[s].id = NoId
Inv_LateRefused == \A w \in Workers : \A s \in Slots :
    LET d == wk[w].plan[s] IN d.late => (d.phase = "dropped" /\ d.id = NoId)
Inv_NoEarlyPublish ==
    \A w \in Workers : LET P == wk[w].plan IN
        /\ \A s \in Staged(P) : Before[s].st = "None" /\ ~wants[s]
        /\ \A s \in Owned(P) : LET id == P[s].id IN
            /\ id \notin hstarted /\ wid[s] # id
            /\ ~\E m \in cq : m.id = id
            /\ ~\E k \in kids : k.id = id
Inv_Seed ==
    /\ \A R \in {rec, can.list} : \A s \in Slots :
        IF HRec(R[s]) THEN R[s].w = inc /\ inc \in Seeds ELSE R[s].w = 0 /\ R[s].ord = 0
    /\ \A w \in Workers : LET P == wk[w].plan IN
        /\ Cardinality({P[x].id.w : x \in Owned(P)}) <= 1
        /\ \A s \in Owned(P) : IF HistoryH(Before) = {} THEN P[s].id.w > inc ELSE P[s].id.w = inc
Inv_DetachOrdinal ==
    /\ LET H == FromHere(rec, par.exec) IN {rec[x].ord : x \in H} = 1..Cardinality(H)
    /\ \A w \in Workers : LET P == wk[w].plan
                              n == Cardinality(FromHere(Before, TurnExec))
                          IN /\ {P[x].id.s : x \in Owned(P)} = (n+1)..(n+Cardinality(Owned(P)))
                             /\ \A x \in Owned(P) : P[x].id.e = TurnExec
Inv_CommitBoundary == gf.boundary

ForgetPlans == IF Protocol THEN [v \in Workers |-> [wk[v] EXCEPT !.plan = Blank]] ELSE wk
LostMark(w) == IF Protocol THEN Owned(wk[w].plan) # {} ELSE FALSE

\* Tail of every commit by worker w (ack_orchestration_item).  The ghost
\* "stale" is computed from the lock row, not from the guard.
Finish(w) ==
    /\ wk' = [wk EXCEPT ![w] = Idle]
    /\ lock' = IF lock = w THEN NoW ELSE lock
    /\ stale' = (stale \/ lock # w)

\* F1: a fetch locks the instance and takes the visible messages.  F11: the
\* rollover item may be invisible to a fetch.
Batches == IF FetchSubset THEN (SUBSET pq) \ {{}} ELSE {pq, pq \ {CanMsg}} \ {{}}
\* Fix 1: a late reply can also be fetched before recreation. Parent
\* cancels only target live parents in this model; Delete clears pq, so
\* an absent batch without Start consists solely of orphan replies.
FetchOk(B) == (par.st = "Absent" /\ ~Protocol) => StartMsg(run) \in B

Fetch(w, B) ==
    /\ ~wk[w].on /\ lock = NoW
    /\ FetchOk(B)
    /\ wk' = [wk EXCEPT ![w] = Fetched(B)]
    /\ lock' = w
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, cq, gvars, stale, gf, bud, wit>>

\* The lock of another worker expires and this worker takes the instance.
Takeover(w, B) ==
    /\ ~wk[w].on /\ lock \in Workers /\ lock # w
    /\ bud.tko < MaxTakeover
    /\ FetchOk(B)
    \* Keep the old batch and token for rejection, never its draft.
    /\ wk' = [ForgetPlans EXCEPT ![w] = Fetched(B)]
    /\ lock' = w
    /\ bud' = [bud EXCEPT !.tko = @ + 1]
    /\ wit' = IF Witness = "ProtocolTakeover" /\ LostMark(lock) THEN 1 ELSE wit
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, cq, gvars, stale, gf>>

\* A worker dies between fetch and ack.  Nothing is committed (F1).
Crash(w) ==
    /\ wk[w].on
    /\ bud.crash < MaxCrash
    /\ wk' = [wk EXCEPT ![w] = Idle]
    /\ lock' = IF lock = w THEN NoW ELSE lock
    /\ bud' = [bud EXCEPT !.crash = @ + 1]
    /\ wit' = IF Witness = "ProtocolCrash" /\ LostMark(w) THEN 1
              ELSE IF Witness = "W3" /\ wit = 0 /\ lock = w /\ par.st = "Running" THEN 1 ELSE wit
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, cq, gvars, stale, gf>>

\* The ack of a worker that lost the lock is refused (lock token check).
AckRejected(w) ==
    /\ wk[w].on /\ lock # w /\ ~F_NoLockFence
    /\ wk' = [wk EXCEPT ![w] = Idle]
    /\ wit' = IF Witness = "ProtocolTakeover" /\ wit = 1 THEN 2
              ELSE IF Witness = "W8" /\ bud.tko > 0 /\ bud.del = 0 THEN 1 ELSE wit
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, cq, lock, gvars, stale, gf, bud>>

\* F15: a terminal instance acks and drops every message. Also implement
\* the drop with no history (11.3); no schedule or turn runs in that case.
AckTerminal(w) ==
    /\ Valid(w)
    /\ par.st = "Ended" \/ (Protocol /\ par.st = "Absent" /\ StartMsg(run) \notin wk[w].batch)
    /\ pq' = pq \ wk[w].batch
    /\ can' = IF CanMsg \in wk[w].batch THEN NoCan ELSE can
    /\ Finish(w)
    /\ UNCHANGED <<run, inc, par, rec, kids, cq, gvars, gf, bud, wit>>

\* F11: between two executions a batch without the rollover item is abandoned.
AckGapAbandon(w) ==
    /\ Valid(w) /\ par.st = "Gap" /\ CanMsg \notin wk[w].batch
    /\ wk' = [wk EXCEPT ![w] = Idle]
    /\ lock' = IF lock = w THEN NoW ELSE lock
    /\ wit' = IF Witness = "W2"
                 /\ \E m \in wk[w].batch : \E s \in Slots :
                        m.t = "reply" /\ can.list[s].st = "Pending" /\ m.gid = RecId(can.list[s], s)
              THEN 1 ELSE wit
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, cq, gvars, stale, gf, bud>>

\* The durable effect of one committed turn.
\*   R0  records before the turn (history, or the seed for a successor)
\*   RH  R0 plus the settle events of this batch (F2, R3)
\*   U   slots whose settle event user code never saw (F4)
\* Independent ack observation. Check the real outbound queue and history
\* against the plan BEFORE it disappears, not just wants or the action
\* guards. In particular release-at-create still requires a start; end
\* and rollback forbid it. Holding an ordinary future is not a drop.
BoundaryOK(P, ops, ending, after, sent) ==
    LET lost == ending \in {"fallback", "abort"}
        emitted(id, t) == \E m \in sent : m.id = id /\ m.t = t /\ m.r = run
    IN \A s \in Slots :
        LET d == P[s]
            r == after[s]
            h == d.id
        IN /\ (HRec(r) /\ ~HRec(Before[s])) => (d.phase = "marked" /\ RecId(r, s) = h)
           /\ d.phase = "refused" => (r = NoRec /\ ops[s] = "noop")
           /\ IF d.phase \in {"owned", "marked"}
              THEN /\ (emitted(h, "start") <=> ending \in {"continue", "can"})
                   /\ (emitted(h, "cancel") <=> (ending \in {"continue", "can"} /\
                                                  ops[s] \in {"spawnCancel", "spawnRel"}))
                   /\ IF lost THEN r.st = "None" ELSE HRec(r) /\ RecId(r, s) = h
              ELSE IF d.phase \in {"held", "dropped"} /\ ending = "continue"
                   THEN /\ r.kind = "legacy" /\ emitted(RecId(r, s), "start")
                        /\ (emitted(RecId(r, s), "cancel") <=> d.phase = "dropped")
                   ELSE TRUE

Turn(md, w, ops, ending, c, isSucc, B, R0, RH, U, fst, nd, sysH, wx) ==
    LET nonTerm == ending \in {"continue", "can"}
        RU == [s \in Slots |-> IF s \in U THEN R0[s] ELSE RH[s]]
        RE == [s \in Slots |-> ApplyOp(ops[s], RH[s], c, s \in U, w, s)]
        isSp(s)    == ops[s] \in SpawnOps
        nsp        == Cardinality({s \in Slots : isSp(s)})
        st1(s)     == nonTerm /\ OpStart(ops[s], ending)
        restart(s) == /\ F_RestartOnCan /\ isSucc /\ ending # "fallback"
                      /\ R0[s].st = "Pending" /\ R0[s].kind = "spawned" /\ R0[s].rel = "no"
        canc(s)    == IF nonTerm THEN OpCancel(md, ops[s], RU[s]) /\ ~(ops[s] = "spawnDrop" /\ ending = "can")
                      ELSE EndCancel(md, ending, ops[s], R0[s], RH[s], RU[s], RE[s])
        gs(s)      == (IF isSp(s) THEN FALSE ELSE starts[s] >= 1) \/ st1(s)
        cid(s)     == RecId(RE[s], s)
        \* Z5: every start of the turn, then every cancel, one provider ack.
        outbound   == cq \cup {StartC(cid(s), run, 1) : s \in {x \in Slots : st1(x)}}
                         \cup {StartC(RecId(R0[s], s), run, 2) : s \in {x \in Slots : restart(x)}}
                         \cup {CancelC(cid(s), run, gs(s), 1) : s \in {x \in Slots : canc(x)}}
        list       == [s \in Slots |-> CarryOf(md, RE[s], isSp(s), s \in U)]
        \* W17: the author takes the outcome of a handle child while another handle child of
        \* another execution has a record at the same position
        readH(s)   == ops[s] = "read" /\ RU[s].kind = "spawned"
        twin(s, x) == x # s /\ PosOf(x) = PosOf(s) /\ HRec(RE[x]) /\ RE[x].origin # RE[s].origin
        w17a       == \E s \in Slots : readH(s) /\ \E x \in Slots : twin(s, x)
        w17b       == \E s \in Slots : readH(s) /\ \E x \in Slots : twin(s, x) /\ (readH(x) \/ RE[x].rel = "read")
    IN  /\ MatchesPlan(w, ops, ending)
        /\ \A s \in Slots : OpOk(md, ops[s], RU[s], s, ending)
        \* an execution has one operation at most at each position (event id)
        /\ \A s \in Slots : isSp(s) =>
              \A x \in AtPos(PosOf(s)) \ {s} : ~isSp(x) /\ ~(RH[x].st # "None" /\ RH[x].origin = c)
        /\ bud.sp + nsp <= MaxSpawns
        /\ par' = [st   |-> CASE ending = "continue" -> "Running"
                              [] ending = "can"      -> "Gap"
                              [] OTHER               -> "Ended",
                   exec |-> c,
                   end  |-> CASE ending = "complete"  -> "completed"
                              [] ending = "cancelled" -> "cancelled"
                              [] ending = "abort"     -> "abort"
                              [] ending = "limit"     -> "limit"
                              [] ending = "fallback"  -> "fallback"
                              [] OTHER                -> "none"]
        /\ rec' = RE
        /\ inc' = IF Protocol /\ HistoryH(RE) # {} THEN RE[CHOOSE x \in HistoryH(RE) : TRUE].w ELSE inc
        \* F10, R4: the rollover ack ends the execution and enqueues ONE item
        /\ can' = IF ending = "can" THEN [on |-> TRUE, list |-> list] ELSE NoCan
        /\ pq' = (pq \ B) \cup (IF ending = "can" THEN {CanMsg} ELSE {})
        /\ cq' = outbound
        /\ wants' = [s \in Slots |->
                        IF ~nonTerm THEN FALSE
                        ELSE CASE ops[s] \in {"spawnH", "spawnCancel"} -> TRUE
                               [] ops[s] \in {"spawnRel", "spawnDrop"} -> FALSE
                               [] ops[s] = "spawnL"   -> ~(ending = "can" /\ LegacyIntent = "documented")
                               [] ops[s] \in {"release", "read", "drop"} -> FALSE
                               [] OTHER -> IF ending = "can" /\ RE[s].kind = "legacy"
                                              /\ LegacyIntent = "documented"
                                           THEN FALSE ELSE wants[s]]
        /\ asked'  = [s \in Slots |-> IF isSp(s) THEN ops[s] = "spawnCancel" ELSE asked[s] \/ ops[s] = "cancel"]
        /\ csent'  = [s \in Slots |-> (IF isSp(s) THEN FALSE ELSE csent[s]) \/ canc(s)]
        /\ starts' = [s \in Slots |-> (IF isSp(s) THEN 0 ELSE starts[s])
                                        + (IF st1(s) THEN 1 ELSE 0) + (IF restart(s) THEN 1 ELSE 0)]
        /\ wid'    = [s \in Slots |-> IF isSp(s) THEN cid(s) ELSE wid[s]]
        /\ gone'   = [s \in Slots |->
                        IF isSp(s) THEN ops[s] = "spawnRel"
                        ELSE gone[s] \/ ops[s] = "release"
                                     \/ (ops[s] \in {"read", "readDrop"} /\ RE[s].rel = "read")]
        /\ hstarted' = hstarted \cup {cid(s) : s \in {x \in Slots : st1(x) /\ ops[x] \in NewH}}
        /\ gf' = [resur |-> gf.resur \/ \E s \in Slots : ops[s] \in {"read", "readDrop"} /\ gone[s],
                  sysH  |-> gf.sysH \/ sysH,
                  nd    |-> gf.nd \/ nd,
                  boundary |-> IF Protocol THEN gf.boundary /\ BoundaryOK(wk[w].plan, ops, ending, RE, outbound)
                               ELSE TRUE]
        /\ bud' = [bud EXCEPT !.sp = @ + nsp]
        /\ wit' =
             CASE Witness = "W1" /\ ending = "can" /\ U = {}
                    /\ (\E s \in Slots : fst[s] # NoMsg /\ list[s].st = "Settled") -> 1
               [] Witness = "W3" /\ wit = 1 /\ ending = "can" -> 2
               [] Witness = "W5" /\ ending = "can" /\ wit = c - 1 /\ c <= 2
                    /\ (\E s \in Slots : list[s].st = "Settled" /\ list[s].origin = 1) -> c
               [] Witness = "W5" /\ wit = 2 /\ c = 3
                    /\ (\E s \in Slots : ops[s] = "read" /\ RU[s].origin = 1 /\ RU[s].seeded) -> 3
               [] Witness = "W7" /\ wx.dup -> 1
               [] Witness = "W17" /\ wit < 2 /\ w17b -> 2
               [] Witness = "W17" /\ wit = 0 /\ w17a -> 1
               [] Witness = "W18" /\ wx.d1 -> 1
               [] Witness = "W19" /\ ending = "continue"
                    /\ (\E s \in Slots : ops[s] = "read" /\ RU[s].kind = "spawned" /\ RU[s].out = "sys") -> 1
               [] Witness = "W9" /\ isSucc /\ (\E s \in Slots : fst[s] # NoMsg) -> 1
               [] Witness = "W10" /\ (\E s \in Slots : fst[s] # NoMsg /\ c - R0[s].origin >= 2) -> 1
               [] Witness = "W11" /\ ending = "can"
                    /\ (\E s \in U : list[s].st = "Settled") -> 1
               [] Witness = "W12"
                    /\ (\E m \in B : m.t = "reply" /\ m.gr # run /\ m.gid.k = "h" /\ \A s \in Slots : m # fst[s]) -> 1
               [] Witness = "W13" /\ ending = "limit"
                    /\ (\E s \in Slots : ops[s] = "release" /\ canc(s)) -> 1
               [] Witness = "W15" /\ wit = 0 /\ (\E s \in Slots : ops[s] = "readDrop") -> 1
               [] Witness = "W15" /\ wit = 1 /\ ending = "can"
                    /\ (\E s \in Slots : list[s].st = "Settled") -> 2
               [] Witness = "I2" /\ md = "Legacy"
                    /\ (\E m \in B : m.t = "reply" /\ m.pe < c /\ m.gr = run
                                       /\ \E s \in Slots : wants[s] /\ m.gid = wid[s]) -> 1
               [] Witness = "W16" /\ ending = "continue"
                    /\ (\E s \in U : ops[s] = "release" /\ RE[s].rel = "explicit" /\ RE[s].st = "Settled") -> 1
               [] Witness = "ProtocolRecreated" /\ ending = "continue"
                    /\ (\E m \in B : m.t = "reply" /\ m.gr < run /\ m.s \in High
                        /\ \E s \in Slots : HRec(R0[s]) /\ RE[s].st = "Pending" /\ RE[s].rel = "no"
                            /\ m.pe # RE[s].w /\ m.s.e = RE[s].origin /\ m.s.n = RE[s].ord) -> 1
               [] Witness = "ProtocolLate" /\ ending = "continue"
                    /\ (\E s \in Slots : wk[w].plan[s].late /\ ops[s] = "spawnDrop") -> 1
               [] Witness = "ProtocolRefusal" /\ ending = "continue"
                    /\ (\E s, x \in Slots : wk[w].plan[s].phase = "refused"
                        /\ wk[w].plan[s].seq = 1 /\ ops[s] = "noop"
                        /\ ops[x] = "spawnH" /\ wk[w].plan[x].seq = 2
                        /\ wk[w].plan[x].id.s = 1) -> 1
               [] OTHER -> wit
        /\ UNCHANGED <<run, kids>>

\* One committed turn: the first turn of the instance (F9, F12), a turn of a
\* running execution (F1-F8), or the first turn of a successor (F12, R6).
\* TLC chooses, in this order: which admissible reply settles a slot first,
\* how the turn ends, which settle events user code acted before (U), and one
\* operation of the author per slot.
AckRun(md, w) ==
    /\ Valid(w)
    /\ LET B      == wk[w].batch
           isNew  == par.st = "Absent" /\ StartMsg(run) \in B
           isSucc == par.st = "Gap" /\ CanMsg \in B
           isTurn == par.st = "Running"
           c      == IF isTurn THEN par.exec ELSE IF isSucc THEN par.exec + 1 ELSE 1
           R0     == IF isSucc THEN can.list ELSE IF isTurn THEN rec ELSE NoRecs
           \* R11c: each reply of the batch is routed once, on the records before the batch
           RT      == [m \in {x \in B : x.t = "reply"} |-> Route(md, R0, m, c)]
           reps(s) == {m \in DOMAIN RT : RT[m].s = s}
           D(r, m) == DispAt(md, r, m, c, RT[m].how)
           setl(s) == {m \in reps(s) : D(R0[s], m) = "settle"}
           orphNd  == \E m \in DOMAIN RT : RT[m].s = NoSlot /\ RT[m].how = "nondet"
       IN  /\ isNew \/ isSucc \/ isTurn
           \* when two replies of one slot can settle it, either may come first
           /\ \E fst \in [Slots -> B \cup {NoMsg}] :
                /\ \A s \in Slots : IF setl(s) = {} THEN fst[s] = NoMsg ELSE fst[s] \in setl(s)
                /\ LET r1(s)   == SettleRec(md, R0[s], s, fst[s], FALSE)
                       rest(s) == reps(s) \ {fst[s]}
                       \* F2-F4: the batch becomes history events before user code runs
                       RH == [s \in Slots |->
                                IF fst[s] = NoMsg THEN R0[s]
                                ELSE IF \E m \in rest(s) : D(r1(s), m) = "settle"
                                     THEN [r1(s) EXCEPT !.rs = TRUE] ELSE r1(s)]
                       nd == orphNd \/ \E s \in Slots :
                               IF fst[s] = NoMsg
                               THEN \E m \in reps(s) : D(R0[s], m) = "nondet"
                               ELSE \E m \in rest(s) : D(r1(s), m) = "nondet"
                       \* the facts: a system failure of a handle child, of a legacy child, was applied
                       hsys == \E s \in Slots : fst[s] # NoMsg /\ fst[s].out = "sys" /\ RH[s].kind = "spawned"
                       lsys == \E s \in Slots : fst[s] # NoMsg /\ fst[s].out = "sys" /\ RH[s].kind = "legacy"
                       \* a legacy child's system failure aborts the turn (replay_engine.rs:379-395)
                       sysL == lsys \/ (F_HandleSysViaLegacyArm /\ hsys)
                       sysH == F_SysErrAborts /\ hsys
                       pcan == \E m \in B : m.t = "pcancel"
                       \* F6, F14: an abort comes first; then a cancel request; else the author
                       \* decides.  CH-1: the ack of any turn may fail (fallback commit).
                       ends == (IF nd \/ sysL \/ sysH THEN {"abort"}
                                ELSE IF pcan THEN {"cancelled"}
                                ELSE IF AuthorParks THEN {"continue"}
                                ELSE {"continue", "complete", "abort", "limit"}
                                     \cup (IF c < MaxExec THEN {"can"} ELSE {}))
                               \cup (IF AckCanFail THEN {"fallback"} ELSE {})
                       \* A5: the turn could only end as an abort, a handle child's failure was
                       \* applied, and no other cause of an abort was there
                       forcedH == (ends \ {"fallback"}) = {"abort"} /\ hsys /\ ~nd /\ ~lsys
                       \* witness facts of the admission.  dup (W7): a duplicate of a settled record's own
                       \* reply is dropped.  d1 (W18): a legacy schedule is settled by the named reply of
                       \* its own child, and a named reply of an older child at a position of this
                       \* execution is dropped (R11c)
                       wx == [dup |-> \E s \in Slots : \E m \in reps(s) :
                                         /\ m # fst[s] /\ RH[s].st = "Settled" /\ m.gid = RecId(RH[s], s)
                                         /\ D(RH[s], m) = "drop",
                              d1  |-> /\ \E s \in Slots : fst[s] # NoMsg /\ RT[fst[s]].how = "legacy" /\ Snd(md, fst[s]) # NoId
                                      /\ \E m \in DOMAIN RT : /\ RT[m].s = NoSlot /\ RT[m].how = "drop" /\ Snd(md, m) # NoId
                                                              /\ m.pe = c /\ m.gid.e < c]
                       NoOps == [s \in Slots |-> "noop"]
                   IN  \E ending \in ends :
                         \* U: slots where user code acted, or returned, before the settle
                         \* event of this batch was applied to it (F4, CB-2)
                         \E U \in SUBSET {s \in Slots : fst[s] # NoMsg} :
                            /\ (U # {} => ending \notin {"abort", "fallback"})
                            /\ \E ops \in (IF ending \in {"abort", "fallback"} THEN {NoOps}
                                            ELSE [Slots -> Ops(md)]) :
                                 IF ending = "fallback"
                                 THEN Turn(md, w, ops, ending, c, isSucc, B, R0, R0, U, fst, FALSE, FALSE, [dup |-> FALSE, d1 |-> FALSE])
                                 ELSE Turn(md, w, ops, ending, c, isSucc, B, R0, RH, U, fst, nd,
                                           forcedH /\ ending = "abort", wx)
    /\ Finish(w)

\* Poison: the batch was fetched too often.  The parent is committed as Failed
\* and user code does not run (orchestration.rs:551-566, 1281-1500).  The check
\* runs before the gap guard (F11), so it can hit a successor whose rollover
\* item is not in the batch (F16).  R10: the cancels come from durable history.
\* unread (U3): the history cannot be read; the instance is ended and nothing is sent.
AckPoison(w, unread) ==
    /\ Valid(w)
    /\ PoisonScope # "none"
    /\ IF Protocol THEN wk[w].plan = Blank ELSE TRUE   \* poison precedes the first poll
    /\ bud.poison < MaxPoison
    /\ LET B       == wk[w].batch
           inGap   == par.st = "Gap"
           hasItem == CanMsg \in B
           \* the records that own the cleanup: the item, or the ended execution's history
           R       == IF inGap /\ hasItem THEN can.list
                      ELSE IF inGap THEN [s \in Slots |-> HistCarry(rec[s])]
                      ELSE rec
           cc(s)   == /\ R[s].kind = "spawned" /\ R[s].st = "Pending" /\ ~R[s].creq /\ R[s].rel = "no"
                      /\ ~(F_NoOwnerEndCancel /\ R[s].seeded)
                      /\ ~(F_PoisonCleanupFromItemOnly /\ inGap /\ ~hasItem)
       IN  /\ par.st = "Running" \/ (inGap /\ (hasItem \/ PoisonScope = "any"))
           /\ par' = [st |-> "Ended", exec |-> IF inGap THEN par.exec + 1 ELSE par.exec,
                     end |-> IF unread THEN "unreadable" ELSE "poison"]
           /\ rec' = IF inGap /\ ~hasItem THEN NoRecs ELSE R
           /\ can' = IF inGap /\ ~hasItem THEN can ELSE NoCan
           /\ pq' = pq \ B
           /\ cq' = IF unread THEN cq
                    ELSE cq \cup {CancelC(RecId(R[s], s), run, starts[s] >= 1, 1) : s \in {x \in Slots : cc(x)}}
           /\ csent' = [s \in Slots |-> csent[s] \/ (cc(s) /\ ~unread)]
           /\ wit' = IF Witness = "W14" /\ ~unread /\ inGap /\ ~hasItem /\ (\E s \in Slots : cc(s)) THEN 1 ELSE wit
    /\ wants' = [s \in Slots |-> FALSE]
    /\ bud' = [bud EXCEPT !.poison = @ + 1]
    /\ Finish(w)
    /\ UNCHANGED <<run, inc, kids, asked, starts, wid, gone, hstarted, gf>>

-------------------------------------------------------------------------------
\* Actions: children.  One action is one committed child turn.

HasKid(id) == \E k \in kids : k.id = id
CMsgs(id)  == {m \in cq : m.id = id}
CurExec    == IF par.st = "Absent" THEN 1 ELSE par.exec
\* Detach: pin the child side of a case to old-with-fixes or new. Neither
\* sends a sender field. stamped distinguishes worker generations in traces.
StampChoices == IF Protocol THEN {~OldWorkerRunsChild}
                ELSE IF OldWorkerRunsChild THEN BOOLEAN ELSE {TRUE}

\* F9, F20: the reply goes to the scheduling execution; an unstamped legacy
\* child answers to the parent's current execution.
Reply(k, out, stamped, p2) ==
    IF Protocol THEN ReplyMsg(k.echo.pe, k.echo.pid, out, k.id, k.own, stamped, p2)
    ELSE ReplyMsg(IF k.ust THEN CurExec ELSE k.id.e, k.id.s, out, k.id, k.own, stamped, p2)

Inv_Echo ==
    /\ \A m \in cq : m.t = "start" => m.echo = LinkFields(m.id)
    /\ \A k \in kids : k.st # "inflight" => k.echo = LinkFields(k.id)
    /\ \A m \in pq : m.t = "reply" =>
        /\ m.stamped = (~OldWorkerRunsChild)
        /\ IF m.gid.k = "h" THEN Decode(m) = m.gid ELSE m.pe = m.gid.e /\ m.s = m.gid.s

\* A worker fetches the first turn of a child: it locks the id and takes
\* messages, among them a start.  No instance row exists yet (F17).
ChildFetchFirst(id, SB) ==
    /\ ~HasKid(id)
    /\ \E m \in SB : m.t = "start"
    /\ kids' = kids \cup {[id |-> id, st |-> "inflight", out |-> "none", own |-> NoRun, link |-> "none",
                           ust |-> FALSE, rep |-> FALSE, p2 |-> FALSE, fb |-> SB, echo |-> NoMsg]}
    /\ UNCHANGED <<run, inc, par, rec, can, pq, cq, lock, wk, gvars, stale, gf, bud, wit>>

\* The first ack registers the instance.  The reader keeps one start of the
\* batch and ignores the others without a reply (F12).  A CancelInstance in the
\* same batch ends the child as cancelled.
ChildAckFirst(k, m0, ust, stamped) ==
    /\ k.st = "inflight" /\ m0 \in k.fb /\ m0.t = "start"
    /\ LET hasCancel == \E m \in k.fb : m.t = "cancel"
           link == IF m0.r = Stranger THEN "Q" ELSE "P"
           k1   == [k EXCEPT !.st = IF hasCancel THEN "done" ELSE "running",
                             !.out = IF hasCancel THEN "cancelled" ELSE "none",
                             !.own = m0.r, !.link = link, !.ust = ust,
                             !.echo = IF Protocol THEN m0.echo ELSE NoMsg,
                             !.rep = (hasCancel /\ link = "P"), !.fb = {}]
       IN  /\ kids' = (kids \ {k}) \cup {k1}
           /\ cq' = cq \ k.fb
           /\ pq' = IF hasCancel /\ link = "P" THEN pq \cup {Reply(k1, "cancelled", stamped, FALSE)} ELSE pq
    /\ UNCHANGED <<run, inc, par, rec, can, lock, wk, gvars, stale, gf, bud, wit>>

\* The worker of a child's first turn dies, or its lock expires.
ChildCrashFirst(k) ==
    /\ k.st = "inflight"
    /\ bud.ccrash < MaxChildCrash
    /\ kids' = kids \ {k}
    /\ bud' = [bud EXCEPT !.ccrash = @ + 1]
    /\ UNCHANGED <<run, inc, par, rec, can, pq, cq, lock, wk, gvars, stale, gf, wit>>

\* A start reaches an instance that exists.  Same parent link and still
\* running: ignored.  Otherwise the starting parent gets a collision failure
\* (orchestration.rs:1552-1607).
ChildDupStart(k, m, stamped) ==
    /\ k.st \in {"running", "done"}
    /\ m \in cq /\ m.t = "start" /\ m.id = k.id
    /\ cq' = cq \ {m}
    /\ LET mlink == IF m.r = Stranger THEN "Q" ELSE "P"
       IN  pq' = IF mlink = "P" /\ ~(k.st = "running" /\ k.link = "P")
                 THEN pq \cup {IF Protocol THEN ReplyMsg(m.echo.pe, m.echo.pid, "collision", k.id, m.r, stamped, FALSE)
                               ELSE ReplyMsg(k.id.e, k.id.s, "collision", k.id, m.r, stamped, FALSE)}
                 ELSE pq
    /\ UNCHANGED <<run, inc, par, rec, can, kids, lock, wk, gvars, stale, gf, bud, wit>>

\* F9: the terminal event and the reply to the parent are one ack.
ChildEnd(k, out, stamped) ==
    /\ k.st = "running"
    /\ kids' = (kids \ {k}) \cup {[k EXCEPT !.st = "done", !.out = out, !.rep = (k.link = "P")]}
    /\ pq' = IF k.link = "P" THEN pq \cup {Reply(k, out, stamped, FALSE)} ELSE pq
    /\ UNCHANGED <<run, inc, par, rec, can, cq, lock, wk, gvars, stale, gf, bud, wit>>

\* The child handles CancelInstance: it ends as cancelled and reports a failure.
ChildCancelled(k, m, stamped) ==
    /\ k.st = "running"
    /\ m \in cq /\ m.t = "cancel" /\ m.id = k.id
    /\ kids' = (kids \ {k}) \cup {[k EXCEPT !.st = "done", !.out = "cancelled", !.rep = (k.link = "P")]}
    /\ cq' = cq \ {m}
    /\ pq' = IF k.link = "P" THEN pq \cup {Reply(k, "cancelled", stamped, FALSE)} ELSE pq
    /\ UNCHANGED <<run, inc, par, rec, can, lock, wk, gvars, stale, gf, bud, wit>>

\* F15: a terminal child drops a late CancelInstance.
ChildDropCancel(k, m) ==
    /\ k.st = "done"
    /\ m \in cq /\ m.t = "cancel" /\ m.id = k.id
    /\ cq' = cq \ {m}
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, lock, wk, gvars, stale, gf, bud, wit>>

\* F9: a child ends as failed and sends no reply (limit failure and others).
ChildSilent(k) ==
    /\ ChildSilentFail
    /\ k.st = "running"
    /\ kids' = (kids \ {k}) \cup {[k EXCEPT !.st = "done", !.out = "silent"]}
    /\ UNCHANGED <<run, inc, par, rec, can, pq, cq, lock, wk, gvars, stale, gf, bud, wit>>

\* F15: poison runs before the terminal fast path.  A message for a child that
\* has ended can make it send a second, conflicting reply.
ChildPoison2(k, m, stamped) ==
    /\ PoisonTerminalChild
    /\ k.st = "done" /\ ~k.p2 /\ k.out \in {"ok", "cancelled"}
    /\ m \in cq /\ m.id = k.id
    /\ cq' = cq \ {m}
    /\ kids' = (kids \ {k}) \cup {[k EXCEPT !.p2 = TRUE]}
    /\ pq' = IF k.link = "P" THEN pq \cup {Reply(k, "sys", stamped, TRUE)} ELSE pq
    /\ UNCHANGED <<run, inc, par, rec, can, lock, wk, gvars, stale, gf, bud, wit>>

\* duroxide-pg provider.rs:1167-1211 + orchestration.rs:680-759: a
\* CancelInstance fetched for an id with no instance row and no start in the
\* batch is acked and dropped.
ChildEarlyDrop(m) ==
    /\ UnknownDrop
    /\ m \in cq /\ m.t = "cancel" /\ ~HasKid(m.id)
    /\ cq' = cq \ {m}
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, lock, wk, gvars, stale, gf, bud, wit>>

-------------------------------------------------------------------------------
\* Actions: environment

\* A reply is delivered once more.
DupReply(m) ==
    /\ m \in pq /\ m.t = "reply" /\ m.c = 1
    /\ bud.dup < MaxDup
    /\ [m EXCEPT !.c = 2] \notin pq
    /\ pq' = pq \cup {[m EXCEPT !.c = 2]}
    /\ bud' = [bud EXCEPT !.dup = @ + 1]
    /\ UNCHANGED <<run, inc, par, rec, can, kids, cq, lock, wk, gvars, stale, gf, wit>>

\* A CancelInstance is delivered once more.
DupCancel(m) ==
    /\ m \in cq /\ m.t = "cancel" /\ m.c = 1
    /\ bud.dup < MaxDup
    /\ [m EXCEPT !.c = 2] \notin cq
    /\ cq' = cq \cup {[m EXCEPT !.c = 2]}
    /\ bud' = [bud EXCEPT !.dup = @ + 1]
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, lock, wk, gvars, stale, gf, wit>>

\* A timer fires or a queue message arrives: the parent gets a turn.
Tick ==
    /\ ParentAlive
    /\ TickMsg \notin pq
    /\ bud.tick < MaxTicks
    /\ pq' = pq \cup {TickMsg}
    /\ bud' = [bud EXCEPT !.tick = @ + 1]
    /\ UNCHANGED <<run, inc, par, rec, can, kids, cq, lock, wk, gvars, stale, gf, wit>>

\* A client cancels the parent.
ExtCancel ==
    /\ ParentAlive
    /\ bud.xc < MaxExtCancel
    /\ pq' = pq \cup {PCancelMsg(bud.xc + 1)}
    /\ bud' = [bud EXCEPT !.xc = @ + 1]
    /\ UNCHANGED <<run, inc, par, rec, can, kids, cq, lock, wk, gvars, stale, gf, wit>>

\* F17: force delete of the parent tree.  The tree is every instance row found
\* from the root, with its queue rows and its lock.  A child gets its row at its
\* first ack: a child whose start is queued, or whose first turn is in flight,
\* is not in the tree (DeleteGap).  Without DeleteGap the delete is the ideal one.
Delete ==
    /\ par.st # "Absent"
    /\ bud.del < MaxRecreate
    /\ par' = [st |-> "Absent", exec |-> 0, end |-> "none"]
    /\ rec' = NoRecs
    /\ can' = NoCan
    /\ pq' = {}
    /\ lock' = NoW
    /\ LET tree == IF F_NoCascadeDelete THEN {}
                   ELSE {k \in kids : k.link = "P" /\ k.st \in {"running", "done"}}
                        \cup (IF DeleteGap THEN {} ELSE {k \in kids : k.st = "inflight"})
           ids  == {k.id : k \in tree}
       IN  /\ kids' = kids \ tree
           /\ cq' = IF F_NoCascadeDelete THEN cq
                    ELSE IF DeleteGap THEN {m \in cq : m.id \notin ids}
                    ELSE {m \in cq : m.t = "start" /\ m.r = Stranger}
    /\ wants' = [s \in Slots |-> FALSE]
    /\ asked' = [s \in Slots |-> FALSE]
    /\ csent' = [s \in Slots |-> FALSE]
    /\ starts' = [s \in Slots |-> 0]
    /\ wid' = [s \in Slots |-> NoId]
    /\ gone' = [s \in Slots |-> FALSE]
    /\ hstarted' = {}
    /\ bud' = [bud EXCEPT !.del = @ + 1]
    /\ wk' = ForgetPlans
    /\ UNCHANGED <<run, inc, stale, gf, wit>>

\* A client starts a new instance with the same id.  R12a: it draws an
\* incarnation; IncarnationRepeats lets it draw one that was used before.
Recreate(i) ==
    /\ par.st = "Absent"
    /\ run < bud.del
    /\ i \in (IF Protocol THEN {0} ELSE IF IncarnationRepeats THEN 0..(run + 1) ELSE {run + 1})
    /\ run' = run + 1
    /\ inc' = IF Protocol THEN inc ELSE i
    /\ pq' = pq \cup {StartMsg(run + 1)}
    /\ UNCHANGED <<par, rec, can, kids, cq, lock, wk, gvars, stale, gf, bud, wit>>

\* R12e off: another parent starts a legacy child with an explicit id that is
\* the id of one of this parent's handle children.
StrangerStart(s) ==
    /\ ForgedHandleShapedId
    /\ bud.forge = 0
    /\ rec[s].kind = "spawned" /\ rec[s].st # "None"
    /\ cq' = cq \cup {StartC(RecId(rec[s], s), Stranger, 1)}
    /\ bud' = [bud EXCEPT !.forge = 1]
    /\ UNCHANGED <<run, inc, par, rec, can, pq, kids, lock, wk, gvars, stale, gf, wit>>

-------------------------------------------------------------------------------
\* Fault ownership.  OwnHolds is the promise that the active fault flag must
\* break.  "taint" records that it has failed in this or an earlier state of
\* the behaviour.  A tainted state has no successors.  A FAULT-x-others case
\* checks every other promise on the states that are not tainted: no other
\* promise fails before the fault's own promise.

OwnHolds ==
    /\ (F_CarryForgetsPending       => Inv_NoLostOutcome)
    /\ (F_CarryFromSeenOnly         => Inv_NoLostOutcome)
    /\ (F_CarryReleased             => Inv_NoZombieCarry)
    /\ (F_CarryEveryRolloverSpawn   => Inv_NoResurrect)
    /\ (F_WaitDropCancels           => Inv_NoUnaskedCancel)
    /\ (F_AdmitAnyStale             => Inv_StaleIgnored)
    /\ (F_NoDedup                   => Inv_SettleOnce)
    /\ (F_DedupSuccessOnly          => Inv_SettleOnce)
    /\ (F_RestartOnCan              => Inv_StartOnce)
    /\ (F_NoOwnerEndCancel          => Inv_OwnerEndCleans)
    /\ (F_PoisonCleanupFromItemOnly => Inv_OwnerEndCleans)
    /\ (F_CleanupLostOnLimit        => Inv_OwnerEndCleans)
    /\ (F_SweepFromDelta            => Inv_NoCancelWithoutStart)
    /\ (F_CancelAlways              => Inv_NoCancelWithoutStart)
    /\ (F_SettleOverwritesRelease   => Inv_NoResurrect)
    /\ (F_CancelOverwritesSettle    => Inv_NoLostOutcome)
    /\ (F_CompareRawSuffix          => Inv_NoLostOutcome)
    /\ (F_FallbackCommitSilent      => Inv_OwnerEndCleans)
    /\ (F_NoCascadeDelete           => Inv_NoCrossRunLeak)
    /\ (F_NoLockFence               => Inv_NoStaleCommit)
    /\ (F_WrongOutcomeOnCancel      => Inv_OutcomeTrue)
    /\ (F_NoSenderCheck             => (Inv_NoCrossRunLeak /\ Inv_StaleIgnored))
    /\ (F_IdWithoutIncarnation      => Inv_NoUnaskedCancel)
    /\ (F_LegacyIgnoresSender       => Inv_NoForeignReply)
    /\ (F_SysErrAborts              => Inv_HandleFailureIsData)
    /\ (F_CanDropsStart             => Inv_StartNotLost)
    /\ (F_KeyByLocalPosition        => Inv_NoForeignReply)
    /\ (F_LegacyScheduleCheckFirst  => Inv_StaleNeverFailsParent)
    /\ (F_HandleSysViaLegacyArm     => Inv_HandleFailureIsData)

Oth_TypeOK                 == taint \/ TypeOK
Oth_StartOnce              == taint \/ Inv_StartOnce
Oth_StartNotLost           == taint \/ Inv_StartNotLost
Oth_NoUnaskedCancel        == taint \/ Inv_NoUnaskedCancel
Oth_NoCancelToStranger     == taint \/ Inv_NoCancelToStranger
Oth_NoCancelWithoutStart   == taint \/ Inv_NoCancelWithoutStart
Oth_NoLostOutcome          == taint \/ Inv_NoLostOutcome
Oth_TerminalChildReplies   == taint \/ Inv_TerminalChildReplies
Oth_OutcomeTrue            == taint \/ Inv_OutcomeTrue
Oth_SettleOnce             == taint \/ Inv_SettleOnce
Oth_StaleIgnored           == taint \/ Inv_StaleIgnored
Oth_StaleNeverFailsParent  == taint \/ Inv_StaleNeverFailsParent
Oth_NoForeignReply         == taint \/ Inv_NoForeignReply
Oth_NoZombieCarry          == taint \/ Inv_NoZombieCarry
Oth_NoResurrect            == taint \/ Inv_NoResurrect
Oth_CarryFromHistory       == taint \/ Inv_CarryFromHistory
Oth_OwnerEndCleans         == taint \/ Inv_OwnerEndCleans
Oth_NoCrossRunLeak         == taint \/ Inv_NoCrossRunLeak
Oth_NoStaleCommit          == taint \/ Inv_NoStaleCommit
Oth_HandleFailureIsData    == taint \/ Inv_HandleFailureIsData

-------------------------------------------------------------------------------
Init ==
    /\ run = 0 /\ inc = 0
    /\ par = [st |-> "Absent", exec |-> 0, end |-> "none"]
    /\ rec = NoRecs
    /\ can = NoCan
    /\ pq = {StartMsg(0)}
    /\ kids = {}
    /\ cq = {}
    /\ lock = NoW
    /\ wk = [w \in Workers |-> Idle]
    /\ wants = [s \in Slots |-> FALSE]
    /\ asked = [s \in Slots |-> FALSE]
    /\ csent = [s \in Slots |-> FALSE]
    /\ starts = [s \in Slots |-> 0]
    /\ wid = [s \in Slots |-> NoId]
    /\ gone = [s \in Slots |-> FALSE]
    /\ hstarted = {}
    /\ stale = FALSE
    /\ gf = [resur |-> FALSE, sysH |-> FALSE, nd |-> FALSE, boundary |-> TRUE]
    /\ bud = [tick |-> 0, crash |-> 0, tko |-> 0, dup |-> 0, xc |-> 0, del |-> 0, poison |-> 0,
              sp |-> 0, ccrash |-> 0, forge |-> 0]
    /\ wit = 0
    /\ taint = FALSE

AckAny(md, w) ==
    /\ wk[w].on
    /\ (AckRejected(w) \/ AckTerminal(w) \/ AckGapAbandon(w) \/ AckRun(md, w))

ChildFirst ==
    \E id \in {m.id : m \in cq} :
        \E SB \in (IF FetchSubset THEN SUBSET CMsgs(id) ELSE {CMsgs(id)}) : ChildFetchFirst(id, SB)

ChildStep ==
    \E k \in kids :
        \/ \E m0 \in k.fb, ust \in (IF UnstampedLegacyChild /\ k.id.k = "l" THEN BOOLEAN ELSE {FALSE}),
              stamped \in StampChoices : ChildAckFirst(k, m0, ust, stamped)
        \/ \E m \in CMsgs(k.id), stamped \in StampChoices :
              ChildDupStart(k, m, stamped) \/ ChildCancelled(k, m, stamped)
        \/ \E m \in CMsgs(k.id) : ChildDropCancel(k, m)
        \/ \E stamped \in StampChoices :
              ChildEnd(k, "ok", stamped) \/ (ChildCanFail /\ ChildEnd(k, "sys", stamped))

ChildHostile ==
    \/ \E k \in kids : ChildCrashFirst(k) \/ ChildSilent(k)
    \/ \E k \in kids : \E m \in CMsgs(k.id), stamped \in StampChoices : ChildPoison2(k, m, stamped)
    \/ \E m \in cq : ChildEarlyDrop(m)

Core(md) ==
    \/ Protocol /\ (\E w \in Workers : UserStep(w))
    \/ \E w \in Workers : \E B \in Batches : Fetch(w, B) \/ Takeover(w, B)
    \/ \E w \in Workers : Crash(w) \/ AckAny(md, w)
    \/ \E w \in Workers : \E unread \in (IF UnreadableHistory THEN BOOLEAN ELSE {FALSE}) : AckPoison(w, unread)
    \/ ChildFirst \/ ChildStep \/ ChildHostile
    \/ \E m \in pq : DupReply(m)
    \/ \E m \in cq : DupCancel(m)
    \/ Tick \/ ExtCancel \/ Delete
    \/ \E i \in Runs : Recreate(i)
    \/ \E s \in Slots : StrangerStart(s)

\* One step of the model: an action A, with the taint bookkeeping.
Tainted(A)  == ~taint /\ A /\ taint' = (taint \/ ~OwnHolds')
NextFor(md) == Tainted(Core(md))
Next == IF Protocol THEN Core(Engine) /\ UNCHANGED taint ELSE NextFor(Mode)
Spec == Init /\ [][Next]_vars

\* R11: with no handle children, Handles mode makes exactly the transitions
\* Legacy mode makes, and the reverse.  Both are action properties: they
\* compare every transition, with every variable, not state counts.
LegacySame_H2L == [][NextFor("Legacy")]_vars
LegacySame_L2H == [][NextFor("Handles")]_vars

\* Liveness.  Fair: a fetch of the whole queue, every ack, the child's first
\* turn and its message handling.  Not fair: crashes, takeover, duplicates,
\* ticks, cancel, delete, and a child's own end (a child may park for ever).
Fairness ==
    /\ SF_vars(Tainted(pq # {} /\ \E w \in Workers : Fetch(w, pq)))
    /\ WF_vars(Tainted(\E w \in Workers : AckAny(Mode, w)))
    /\ WF_vars(Tainted(ChildFirst))
    /\ WF_vars(Tainted(\E k \in kids : \E m0 \in k.fb : ChildAckFirst(k, m0, FALSE, TRUE)))
\* No taint pruning, no symmetry. Fair whole-queue fetch (even in gap),
\* and weak fairness of completing the finite local phases or ack. A
\* child need not terminate; progress begins at an actual produced reply.
ProtocolFair ==
    /\ SF_vars(pq # {} /\ (\E w \in Workers : Fetch(w, pq)) /\ UNCHANGED taint)
    /\ WF_vars((\E w \in Workers : UserStep(w) \/ AckAny(Engine, w)) /\ UNCHANGED taint)
    /\ WF_vars(ChildFirst /\ UNCHANGED taint)
    /\ WF_vars((\E k \in kids : \E m \in k.fb, b \in StampChoices : ChildAckFirst(k, m, FALSE, b))
                /\ UNCHANGED taint)
LiveSpec == Spec /\ Fairness
ProtocolLiveSpec == Spec /\ ProtocolFair

Readable(s) == /\ par.st = "Running" /\ rec[s].st = "Settled" /\ Live(rec[s])
               /\ RecId(rec[s], s) = wid[s]

\* A wanted outcome whose reply was produced is eventually readable by the
\* parent, or the author stops wanting it (release, read, or the parent ended).
Live_WantedOutcomeArrives ==
    \A s \in Slots : (wants[s] /\ ChildReplied(s)) ~> (Readable(s) \/ ~wants[s])

\* A local promise lasts only for the attempt that holds the lease.
\* On an uninterrupted nonterminal commit it must publish that exact id.
Live_DetachResolves ==
    \A w \in Workers, s \in Slots :
        (Local(w) /\ s \in Owned(wk[w].plan)) ~>
          (~Local(w) \/ s \notin Owned(wk[w].plan))
Wit_LiveTrigger == ~(\E s \in Slots : wants[s] /\ ChildReplied(s) /\ ~Readable(s))
Wit_DetachTrigger == ~(\E w \in Workers : Local(w) /\ Owned(wk[w].plan) # {})
Wit_PRefusal == ~(wit = 1 /\ Witness = "ProtocolRefusal" /\ Cardinality(hstarted) = 1
                  /\ \E s \in Slots : HRec(rec[s]) /\ rec[s].ord = 1 /\ wants[s])

\* slots are interchangeable only within SamePos and within the rest
Sym == Permutations(Workers) \cup {f \in Permutations(Slots) : \A s \in SamePos : f[s] \in SamePos}

-------------------------------------------------------------------------------
\* Witnesses (non-vacuity).  Each is the negation of a reachable situation;
\* TLC must report it violated and print the trace.

Wit_W1  == ~(Witness = "W1" /\ wit = 1)     \* reply in the same batch as the rollover decision
Wit_W2  == ~(Witness = "W2" /\ wit = 1)     \* reply fetched in the gap and abandoned
Wit_W3  == ~(Witness = "W3" /\ wit = 2)     \* crash before the rollover ack, then success
Wit_W4  == ~(Witness = "W4" /\ par.st = "Running"   \* delete and recreate, an old turn still in flight
               /\ \E w \in Workers : wk[w].on /\ wk[w].r < run)
Wit_W5  == ~(Witness = "W5" /\ wit = 3)     \* an outcome carried across two rollovers, then read
Wit_W6  == ~(Witness = "W6"                 \* cancel loses the race to a child that completed
               /\ \E s \in Slots : rec[s].kind = "spawned" /\ rec[s].creq
                                     /\ rec[s].st = "Settled" /\ rec[s].out = "ok")
Wit_W7  == ~(Witness = "W7" /\ wit = 1)     \* a duplicate reply dropped
Wit_W8  == ~(Witness = "W8" /\ wit = 1)     \* takeover: the stale worker's ack refused
Wit_W9  == ~(Witness = "W9" /\ wit = 1)     \* reply admitted in the batch of the rollover item
Wit_W10 == ~(Witness = "W10" /\ wit = 1)    \* reply admitted two executions after its origin
Wit_W11 == ~(Witness = "W11" /\ wit = 1)    \* a settle that user code never saw, carried as settled (F4)
Wit_W12 == ~(Witness = "W12" /\ wit = 1)    \* a handle child that survived a delete replies; the reply is dropped
Wit_W13 == ~(Witness = "W13" /\ wit = 1)    \* limit failure in a turn that recorded a release: cancel still sent
Wit_W14 == ~(Witness = "W14" /\ wit = 1)    \* successor poisoned without its rollover item: cancel still sent
Wit_W15 == ~(Witness = "W15" /\ wit = 2)    \* a discarded read, then a rollover that still carries the outcome
Wit_W16 == ~(Witness = "W16" /\ wit = 1)    \* release at the poll before a same-batch reply: the record stays released
Wit_W17 == ~(Witness = "W17" /\ wit = 2)    \* A3: two handle children of two executions at one position, both taken
Wit_W18 == ~(Witness = "W18" /\ wit = 1)    \* R11c: one batch settles a legacy schedule by its own named reply and drops an older child's
Wit_W19 == ~(Witness = "W19" /\ wit = 1)    \* A5: the author took a handle child's system failure as data; the parent runs on
\* Issue 79 item I2, exact shape: a later execution acked (and dropped) the reply of a
\* child that an earlier execution started and that the author still wants.
Wit_I2  == ~(Witness = "I2" /\ wit = 1 /\ ~Inv_NoLostOutcome)

\* Rev 3.12 diagnostics are negated reachability checks, NOT safety passes.
\* Crash/expiry must interrupt a successful detach; the trace must then
\* include a fresh attempt and a real start. W9 tracks admission in the
\* very first successor batch. The recreate target requires an old reply
\* with IDENTICAL packed parent_id, rejected against a live new record.
Wit_PCrash == ~(Witness = "ProtocolCrash" /\ wit = 1 /\ par.st = "Running"
                /\ \E id \in hstarted : id.w > MaxExec + 1 /\ StartC(id, run, 1) \in cq)
Wit_PTakeover == ~(Witness = "ProtocolTakeover" /\ wit = 2 /\ par.st = "Running"
                   /\ \E id \in hstarted : id.w > MaxExec + 1 /\ StartC(id, run, 1) \in cq)
Wit_PLate == ~(Witness = "ProtocolLate" /\ wit = 1 /\ inc = 0 /\ hstarted = {}
               /\ \E s \in Slots : rec[s].kind = "legacy" /\ ~wants[s] /\ csent[s]
                                  /\ StartC(wid[s], run, 1) \in cq)
Wit_PDrop == ~(\E s, x \in Slots : rec[s].kind = "legacy" /\ rec[s].creq /\ csent[s]
                /\ HRec(rec[x]) /\ wants[x] /\ ~csent[x] /\ starts[s] = 1 /\ starts[x] = 1)
Wit_POrder == ~(\E w \in Workers : \E s \in Owned(wk[w].plan) :
                  wk[w].plan[s].seq = 2 /\ wk[w].plan[s].id.s = 1)
Wit_PCarry == ~(Witness = "W9" /\ wit = 1 /\ OldWorkerRunsChild /\ par.st = "Running"
                /\ \E s \in Slots : rec[s].seeded /\ rec[s].out = "sys" /\ HoldsOutcome(s))
Wit_PSame == ~(\E s, x \in Slots : rec[s].seeded /\ HRec(rec[x]) /\ ~rec[x].seeded
                /\ rec[s].ord = rec[x].ord /\ rec[s].w = rec[x].w /\ rec[x].origin > rec[s].origin
                /\ wants[x] /\ wants[s])
Wit_PEmpty == ~(\E a, b \in hstarted : a.e = 1 /\ b.e = 2 /\ a.w # b.w /\ a.s = b.s)
Wit_PRecreated == ~(Witness = "ProtocolRecreated" /\ wit = 1 /\ run = 1 /\ par.st = "Running")

===============================================================================
