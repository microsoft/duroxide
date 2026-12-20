----------------------------- MODULE HandleReplay -----------------------------
(***************************************************************************)
(* Duroxide Issue 79, module 2: the replay engine's poll loop inside ONE   *)
(* execution (no rollover, no crash).                                      *)
(*                                                                         *)
(* Question: when a later turn replays a committed history, does user code *)
(* see the same state at the same points as in the turn that wrote it?     *)
(*                                                                         *)
(* The engine is the code at duroxide 93f52234 (facts F4, F5, F21):        *)
(*   - a turn applies the history events one by one and polls user code    *)
(*     before an event when must_poll is set (replay_engine.rs:632-700);   *)
(*   - a LIVE turn converts every action emitted so far in one group,      *)
(*     binds all of them, and then polls again while a poll emits new      *)
(*     actions (replay_engine.rs:698-711, 1073-1108);                      *)
(*   - REPLAY matches the same actions one event at a time.  Today it      *)
(*     polls right after a QueueSubscribed event, in the middle of the     *)
(*     group (replay_engine.rs:883-893).  This is PollRule = "Legacy".     *)
(*                                                                         *)
(* Rule under test (R14): PollRule = "GroupBoundary".  Replay polls after  *)
(* each completion event and after every fully matched, non-empty group    *)
(* of emitted actions.  "GroupBoundaryOpt" polls after a group only when   *)
(* the group holds an action that can make a pending future ready.         *)
(*                                                                         *)
(* The program is chosen by TLC: an optional prelude that creates dequeue  *)
(* futures in a chosen order, then join2(B1, B2), then an optional timer.  *)
(* A branch is a sequence of step names from Alphabet.  The batch of each  *)
(* turn is chosen by TLC from the completions that can arrive.             *)
(*                                                                         *)
(* Read rule (RD-2).  ReadPolicy = "KeepUntilRelease" is the rule of Rev   *)
(* 3.4: a wait returns a claim and writes nothing.  Option C: the step     *)
(* "tH" takes the value and emits Release(h, read).  Option B: the author  *)
(* releases with "rH".  "ReadReleases" is option A (the wait releases).    *)
(*                                                                         *)
(* Brief: BRIEF.md + ADDENDUM-1 to ADDENDUM-5.  Revision 2 of the model    *)
(* (review astra-packet.md, items A1, A4, B3).                             *)
(*                                                                         *)
(* Full-detach extension, Rev 3.12: only Pin in DetachPrograms opts in.    *)
(* The old Alphabet (including sp) and named shapes remain Rev 3.4.        *)
(* Same Step, Poll, Quies, MatchNext, Iter, EndTurn and history fold for   *)
(* both. New programs use n = one child, m = one activity, h/g = carried.  *)
(* Runtime design 3.1, 4.1, 9: a pending future owns an emitted schedule,  *)
(* not a second command. Poll return closes the edit window, even when     *)
(* the engine is still holding actions for later conversion/matching.     *)
(* Single owner/execution; finite representatives for ids and fields.     *)
(* One schedule per kind lets wait, settle and release name the unique    *)
(* returned id by slot. The actual id is observed and compared at the     *)
(* schedule; there is no distinct reply-routing or cancellation protocol. *)
(* No wire, worker, lease, crash, carry construction or wait-any here.     *)
(* G11 tests change code only opposite a committed schedule, not arbitrary *)
(* edits, early returns or the boundary between old and new work.          *)
(*                                                                         *)
(* A select that returns emits NO action (combinators.rs:196-211).  Its    *)
(* winner is an observation of user code only.  A dropped dequeue future   *)
(* is written as a breadcrumb event ("X:A" / "X:B") at the END of the      *)
(* turn.  When a replaying turn ends, every breadcrumb of the persisted    *)
(* history must be among the dequeues that user code dropped in this       *)
(* turn; else the turn fails with a nondeterminism error                   *)
(* (replay_engine.rs:1205-1300, 1366-1533, 1622-1652).  A dropped handle   *)
(* wait leaves nothing.                                                    *)
(*                                                                         *)
(* Not modelled:                                                           *)
(*   - rollover, crashes, more than one execution (see DurableHandles);    *)
(*   - the outcome value: a wait or a take returns "a value" or "unknown   *)
(*     handle"; a failed child is not told apart from a successful one,    *)
(*     and two values are not told apart; a typed decode is not modelled;  *)
(*   - breadcrumbs of ordinary activity/child futures (the extension checks *)
(*     drop intent only); position among several subscriptions of one      *)
(*     queue;                                                              *)
(*   - two subscriptions on one queue, more than one message per queue;    *)
(*   - select3; of nested combinators only select2(join2(wait, wait),      *)
(*     dequeue) (step "sjA"); of user futures that wake each other in      *)
(*     memory only a branch that awaits a flag the other branch sets       *)
(*     (step "awF");                                                       *)
(*   - commands added by a finalization callback of a foreign runtime      *)
(*     after the last poll of a turn (FinalizerTail of ADDENDUM-3);        *)
(*   - a poll that panics.                                                 *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    PollRule,           \* "Legacy" | "GroupBoundary" | "GroupBoundaryOpt"
    ReleaseWakes,       \* R8: a pending wait fails with "unknown handle" at the next poll after a release
    ReadPolicy,         \* "TakeOnRead" | "DropReadAtRollover" | "KeepUntilRelease" | "ReadReleases"
    Alphabet,           \* step names the author may use
    Len1, Len2,         \* longest branch 1, longest branch 2
    Heads,              \* what precedes the join: subset of {"none", "timer"} ("timer": await a timer first)
    Pres,               \* preludes TLC may pick: subset of {"none", "A", "B", "AB", "BA"}
    After,              \* "none" | "timer": what the program does after join2 returns
    SeedsH, SeedsG,     \* seed states TLC may pick for handles h and g: "none" | "pend" | "set"
    MaxTurns, MaxBatch,
    Pin,                \* "none", or the name of one fixed program (a named shape from the reviews)
    BatchPin,           \* "none", or the name of one fixed sequence of batches (PinnedBatches)
    QuiesCutoff,        \* passes after which the model's quiescence loop stops (the engine fails at 100)
    Witness,            \* "none" | "R1" .. "R7" | named detach witness/fault
    F_ReleasePollsNow,  \* a matched Release forces a poll at once (the rule of BRIEF section 9)
    F_PollOnlyAfterSchedules,   \* R14 hook only in the schedule matcher: a status or handle command never triggers the poll
    F_PermissiveReleaseMatch,   \* a Release event with no emitted action is skipped (as status and key-value events are today)
    F_ReleaseNoDefer,   \* GroupBoundaryOpt only: a Release does not count as "can make a future ready"
    F_RecordAtBind,     \* the record of a spawned handle exists only once its schedule event is bound
    F_SeedAtEventZero,  \* the seed is applied when event 0 is applied, after the first poll
    F_FoldCancelOverwritesSettle,  \* CB-2: the history fold lets a Cancel command that follows a settle move the record back
    F_TakeDropsClaim,   \* A4: a take removes the branch's claim, so a second take answers "no claim"
    F_TakeNoRecheck     \* A4: a take with a claim does not look at the record: it returns the value and releases again

StepNames ==
    {"sX", "aX",                  \* schedule activity X; await X
     "dA", "dB",                  \* await a dequeue on queue A / B (created here unless the prelude made it)
     "wH", "wG", "wN",            \* wait on handle h / g / n (KeepUntilRelease: the wait returns a claim)
     "tH", "tG",                  \* take the value of a claim that this branch holds (RD-2 option C)
     "rH", "rG", "rN",            \* release
     "cH",                        \* cancel h
     "sp",                        \* spawn handle n
     "st",                        \* set_custom_status: a recorded command that changes no readiness
     "set",                       \* flag := TRUE (user state shared by both branches)
     "rdF",                       \* read the flag (no action is emitted)
     "awF",                       \* await the flag: a user future that the other branch makes ready
     "icsX", "icwH",              \* if the flag is clear: schedule X / wait on h
     "selAB", "selABr",           \* select2(dequeue A, dequeue B); "r": B's future was created first
     "selAH", "selHA",            \* select2(dequeue A, wait h); select2(wait h, dequeue A)
     "sjA"}                       \* select2(join2(wait h, wait g), dequeue A)

\* Directed bytecode, not new transitions. Only the new pins admit these
\* steps: do not silently add malformed programs to the old enumeration.
ScheduleOps == {"schC", "schA", "inputC", "tagA", "explicitC", "mappedA", "unsupportedA"}
DetachSteps == ScheduleOps \cup {"detachC", "detachA", "dropN", "dropM", "selNA", "selMA",
                                "tN", "wM", "tM", "rM", "noop", "retEarly"}
Script(a, b) == [head |-> "none", pre |-> "none", b |-> <<a, b>>]
Solo(a) == Script(a, <<>>)
DetachPrograms ==
    [Pair |-> Solo(<<"schC", "st", "schA", "detachA", "detachC", "dropN", "dropM",
                     "wN", "tN", "tN", "wM", "tM">>),
     Carry |-> Script(<<"schA", "st", "detachA", "wM", "tM">>, <<"wH", "tH">>),
     Delayed |-> Solo(<<"dA", "schC", "detachC", "wN", "tN">>),
     \* Both queues can already have messages at bind. With BA and the
     \* old middle-of-group poll, branch 2 can read the flag too soon.
     QueuesBA |-> [Script(<<"dA", "set">>, <<"schC", "st", "schA", "detachC", "detachA",
                                             "dB", "rdF", "wM", "tM", "wN", "tN">>) EXCEPT !.pre = "BA"],
     RaceC |-> Solo(<<"schC", "detachC", "selNA", "wN", "tN">>),
     RaceA |-> Solo(<<"schA", "detachA", "selMA", "wM", "tM">>),
     ReleaseA |-> Script(<<"schA", "detachA", "wM">>, <<"rM">>),
     Quiet |-> Script(<<"awF">>, <<"schA", "detachA", "dA", "dropM", "set">>),
     \* awF blocks on the first poll, then dA can also cross a turn.
     Late |-> Script(<<"schC", "schA", "awF", "detachA", "dA", "detachC">>, <<"set">>),
     LateIneligible |-> Script(<<"explicitC", "mappedA", "awF", "detachA", "dA", "detachC">>, <<"set">>),
     Refuse |-> Solo(<<"explicitC", "st", "detachC", "mappedA", "detachA">>),
     RefuseThenOwn |-> Solo(<<"unsupportedA", "schC", "detachA", "detachC", "wN", "tN">>),
     AddChild |-> Solo(<<"schC", "noop">>),
     AddActivity |-> Solo(<<"schA", "noop">>),
     RemoveChild |-> Solo(<<"schC", "detachC">>),
     RemoveActivity |-> Solo(<<"schA", "detachA">>),
     ChangeInput |-> Solo(<<"schC", "detachC">>),
     ChangeTag |-> Solo(<<"schA", "detachA">>),
     SwapIds |-> Solo(<<"schC", "schA", "detachA", "detachC">>),
     MoveDetach |-> Solo(<<"schA", "st", "detachA">>),
     WaitOnly |-> Solo(<<"schC", "detachC", "noop">>),
     EarlyReturn |-> Solo(<<"schC", "detachC">>),
     EarlyReturnOrdinary |-> Solo(<<"schC", "noop">>)]

\* Use real steps on the second turn, not a modified history. Each of
\* these programs stays blocked on the same tail timer. noop is local
\* computation, padding the code to preserve the model PC domains.
Edits == [AddChild |-> <<"schC", "detachC">>, AddActivity |-> <<"schA", "detachA">>,
          RemoveChild |-> <<"schC", "noop">>, RemoveActivity |-> <<"schA", "noop">>,
          ChangeInput |-> <<"inputC", "detachC">>, ChangeTag |-> <<"tagA", "detachA">>,
          SwapIds |-> <<"schC", "schA", "detachC", "detachA">>,
          MoveDetach |-> <<"schA", "detachA", "st">>,
          WaitOnly |-> <<"schC", "detachC", "dropN">>,
          EarlyReturn |-> <<"retEarly", "noop">>,
          EarlyReturnOrdinary |-> <<"retEarly", "noop">>]
Extended == Pin \in DOMAIN DetachPrograms
Different == (DOMAIN Edits) \ {"MoveDetach", "WaitOnly", "EarlyReturn", "EarlyReturnOrdinary"}
Fault(nm) == Extended /\ Witness = nm

ASSUME /\ PollRule \in {"Legacy", "GroupBoundary", "GroupBoundaryOpt"}
       /\ ReleaseWakes \in BOOLEAN
       /\ ReadPolicy \in {"TakeOnRead", "DropReadAtRollover", "KeepUntilRelease", "ReadReleases"}
       /\ Alphabet \subseteq StepNames
       /\ Heads \subseteq {"none", "timer"}
       /\ Pres \subseteq {"none", "A", "B", "AB", "BA"}
       /\ After \in {"none", "timer"}
       /\ MaxBatch \in 0..2
       /\ QuiesCutoff \in 1..12

VARIABLES
    prog,    \* the author's program: [head, pre, b]; fixed after Init
    seed,    \* seed state of h and g; fixed after Init
    hist,    \* committed history
    snap,    \* what user code had seen at the end of the turn that wrote hist
    tn,      \* turns committed
    status,  \* "running" | "completed" | "failed"
    ph,      \* "idle" | "loop" | "end"
    work,    \* this turn's working history: hist \o batch events
    i,       \* next event of work to apply
    mp,      \* must_poll
    df,      \* GroupBoundaryOpt: the open group holds an action that can make a future ready
    u,       \* user code and context state of this turn (rebuilt in every turn)
    bnd,     \* queues whose subscription is bound
    qb,      \* queues that hold a delivered message
    dn,      \* activities whose completion was applied
    div,     \* ghost, the worst difference so far between a replay and the live turn it replays:
             \*   "nondet"  the engine failed the replay with a nondeterminism error;
             \*   "val"     a step returned another value than live, or replay passed a step live never passed;
             \*   "state"   at the end of the committed history user code stands elsewhere than live did
    cmp,     \* ghost: what differed
    nchk,    \* ghost: replay boundaries compared so far
    ok,      \* ghost: a replay has applied the whole committed history and stood where snap says
    cut      \* ghost: a quiescence loop reached QuiesCutoff passes

vars == <<prog, seed, hist, snap, tn, status, ph, work, i, mp, df, u, bnd, qb, dn, div, cmp, nchk, ok, cut>>

Slots == {"n", "m"}
Handles == IF Extended THEN {"h", "g", "n", "m"} ELSE {"h", "g", "n"}
Queues  == {"A", "B"}

PreSeq(p) == CASE p = "A"  -> <<"A">>
               [] p = "B"  -> <<"B">>
               [] p = "AB" -> <<"A", "B">>
               [] p = "BA" -> <<"B", "A">>
               [] OTHER    -> <<>>
DeqOf(q)    == IF q = "A" THEN "dA" ELSE "dB"
QOf(a)      == IF a = "dA" THEN "A" ELSE "B"
HOf(nm)     == CASE nm \in {"wH", "tH", "rH", "cH", "icwH", "kH", "S:h"} -> "h"
                 [] nm \in {"wG", "tG", "rG", "kG", "S:g"} -> "g"
                 [] nm \in {"wM", "tM", "rM", "kM", "S:m", "selMA", "schA", "tagA",
                            "mappedA", "unsupportedA", "detachA", "dropM"} -> "m"
                 [] OTHER -> "n"
RelEv(x)    == CASE x = "h" -> "rH" [] x = "g" -> "rG" [] x = "m" -> "rM" [] OTHER -> "rN"
ReadEv(x)   == CASE x = "h" -> "kH" [] x = "g" -> "kG" [] x = "m" -> "kM" [] OTHER -> "kN"
TakeOf(x)   == CASE x = "h" -> "tH" [] x = "g" -> "tG" [] x = "m" -> "tM" [] OTHER -> "tN"
CrumbOf(q)  == IF q = "A" THEN "X:A" ELSE "X:B"                             \* QueueSubscriptionCancelled
SetEv(x)    == CASE x = "h" -> "S:h" [] x = "g" -> "S:g" [] x = "m" -> "S:m" [] OTHER -> "S:n"

\* Keep the original string-valued command stream. Each cell is ONE
\* schedule, not a schedule followed by an id. Rows distinguish kind and
\* compared payload (a different child input or activity tag; other fields
\* fixed). Column 1 = ordinary, then (seed, ordinal) in lexicographic order.
\* A marked child also has instance = mark. Owner and execution are fixed;
\* the mark itself excludes payload. No reliance on string parsing.
Starts == << <<"child",  "sub11",  "sub12",  "sub21",  "sub22",  "sub31",  "sub32">>,
             <<"input",  "sub11i", "sub12i", "sub21i", "sub22i", "sub31i", "sub32i">>,
             <<"act",    "act11",  "act12",  "act21",  "act22",  "act31",  "act32">>,
             <<"tag",    "act11t", "act12t", "act21t", "act22t", "act31t", "act32t">> >>
RowSet(r) == {Starts[r][j] : j \in 1..7}
OpEvents == IF Extended THEN UNION {RowSet(r) : r \in 1..4} ELSE {}
Row(e) == CHOOSE r \in 1..4 : e \in RowSet(r)
Col(e) == CHOOSE j \in 1..7 : Starts[Row(e)][j] = e
OpSlot(e) == IF Row(e) <= 2 THEN "n" ELSE "m"
BaseRow(x) == IF x = "n" THEN 1 ELSE 3
Original(e) == IF e \in OpEvents THEN Starts[Row(e)][1] ELSE e
Marked(e) == e # Original(e)
Owned(e, x) == IF Marked(e) THEN OpSlot(e) = x ELSE FALSE
IdOf(e) == Starts[BaseRow(OpSlot(e))][Col(e)]
SeedIn(e) == Col(e) \div 2
MarkCol(s, p) == 2 * s + p - 1
HandleId(x, s, p) == Starts[BaseRow(x)][MarkCol(s, p)]
NewCommand(nm) == CASE nm = "inputC" -> "input" [] nm = "tagA" -> "tag"
                    [] OTHER -> Starts[BaseRow(HOf(nm))][1]

\* events that an emitted action must match on replay (schedules and commands)
PlainSched  == {"sH", "sX", "sT", "dA", "dB", "sp"} \cup OpEvents
SchedEvents == PlainSched \cup {"cs", "rH", "rG", "rN", "kH", "kG", "kN", "cH"}
               \cup (IF Extended THEN {"rM", "kM"} ELSE {})
HandleCmds  == {e \in OpEvents : Marked(e)} \cup {"rH", "rG", "rN", "kH", "kG", "kN", "cH"}
               \cup (IF Extended THEN {"rM", "kM"} ELSE {})
CrumbEvents == {"X:A", "X:B"}       \* written by the engine at the end of a turn; never matched, never a wake
IsRel(e)    == e \in {"rH", "rG", "rN", "kH", "kG", "kN", "rM", "kM"}
Settles == {SetEv(x) : x \in Handles}
ComplEvents == {"start", "D:H", "D:X", "D:T", "Q:A", "Q:B"} \cup Settles

NoH  == [st |-> "none", rel |-> FALSE, con |-> FALSE, rd |-> FALSE, cq |-> FALSE]
NoHr == [x \in Handles |-> NoH]
SeedRec(s)  == IF s = "none" THEN NoH ELSE [NoH EXCEPT !.st = s]
SeedHr(sd)  == [x \in Handles |-> IF x = "h" THEN SeedRec(sd.h) ELSE IF x = "g" THEN SeedRec(sd.g) ELSE NoH]

\* draw is an unused entropy choice, NOT an allocated seed. Seed 0 means
\* absent, 1/2 distinct possible draws, 3 the seed of any carried entry.
\* Only scanning committed history can recover a previous local draw. Do
\* not consult snap, the new batch, a released record or the old context.
Carried(sd) == sd.h # "none" \/ sd.g # "none"
MarkPlaces == {j \in 1..Len(hist) : Marked(hist[j])}
HistorySeed ==
    IF Carried(seed) THEN 3 ELSE IF MarkPlaces = {} THEN 0
    ELSE SeedIn(hist[CHOOSE j \in MarkPlaces : \A k \in MarkPlaces : j <= k])
LoadedSeed == IF Fault("WrongSeed") /\ HistorySeed # 0 THEN
                  (IF HistorySeed = 1 THEN 2 ELSE 1) ELSE HistorySeed
FreshContext(src, choice) ==
    [src |-> src, draw |-> choice, used |-> src, draws |-> 0,
     pending |-> {}, armed |-> {}, cancelled |-> {},
     check |-> [x \in Slots |-> "ok"], ids |-> [x \in Slots |-> "none"],
     order |-> <<>>, refused |-> {}, late |-> {}, log |-> <<>>,
     invisible |-> {}, spent |-> FALSE]

InitU(sd) ==
    [p |-> <<1, 1>>, sub |-> <<0, 0>>, hd |-> 0, pre |-> FALSE, tl |-> 0, flag |-> FALSE,
     obs |-> << <<>>, <<>> >>, rset |-> {}, qc |-> {}, qt |-> {}, qx |-> {},
     qm |-> {},                                \* dequeues that a breadcrumb event of history marked cancelled
     cl |-> << {}, {} >>,                      \* claims that each branch holds
     jc |-> [x \in {"h", "g"} |-> "none"],     \* outputs that the join of step "sjA" holds
     disc |-> {},                              \* ghost: outcomes that were returned into a dropped join
     ag |-> {},                                \* ghost: handles that the author released or took
     hr |-> IF F_SeedAtEventZero THEN NoHr ELSE SeedHr(sd),
     ext |-> IF Extended THEN FreshContext(IF Carried(sd) THEN 3 ELSE 0, 0) ELSE FALSE,
     live |-> {x \in {"h", "g"} : (IF x = "h" THEN sd.h ELSE sd.g) # "none"},
     bad |-> {}, em |-> <<>>, ready |-> FALSE]

\* What a later replay must reproduce: where each branch stands, every value a
\* step returned, the flag, the handle records (with their read marks), the
\* claims and join outputs held, the dequeues taken and dropped.
Summary(v) == [p |-> v.p, sub |-> v.sub, obs |-> v.obs, flag |-> v.flag, rset |-> v.rset,
               hr |-> v.hr, cl |-> v.cl, jc |-> v.jc, qt |-> v.qt, qx |-> v.qx, hd |-> v.hd, tl |-> v.tl,
               \* Compare results, not entropy or whether the seed was loaded or drawn.
               det |-> IF Extended THEN <<v.ext.ids, v.ext.order, v.ext.armed, v.ext.cancelled>> ELSE <<>>]

SeedOf(x) == IF x = "h" THEN seed.h ELSE IF x = "g" THEN seed.g ELSE "none"

\* CB-2: the state of a record by a fold of the committed history.  States
\* only move forward: running, cancel requested, settled, released.
FoldEv(p, e, x) ==
    CASE e = "sp" /\ x = "n" -> "running"
      [] Owned(e, x) -> "running"
      [] e = SetEv(x) -> IF p \in {"running", "cancelreq"} THEN "settled" ELSE p
      [] e \in {RelEv(x), ReadEv(x)} -> IF p = "none" THEN p ELSE "released"
      [] e = "cH" /\ x = "h" ->
            IF p = "running" \/ (F_FoldCancelOverwritesSettle /\ p = "settled") THEN "cancelreq" ELSE p
      [] OTHER -> p
RECURSIVE FoldFrom(_, _, _)
FoldFrom(p, k, x) == IF k > Len(hist) THEN p ELSE FoldFrom(FoldEv(p, hist[k], x), k + 1, x)
HistPhase(x) == FoldFrom(CASE SeedOf(x) = "pend" -> "running" [] SeedOf(x) = "set" -> "settled" [] OTHER -> "none", 1, x)
\* The same state as user code holds it (the read marks of TakeOnRead and
\* DropReadAtRollover are not history events and are left out).
UserPhase(r) == IF r.st = "none" THEN "none" ELSE IF r.rel THEN "released"
                ELSE IF r.st = "set" THEN "settled" ELSE IF r.cq THEN "cancelreq" ELSE "running"

-------------------------------------------------------------------------------
\* PROMISES (written before the engine rules)

\* No replay of a committed history ends in a nondeterminism error.
Inv_ReplayNeverDiverges == div # "nondet"

\* When a replay has applied the committed history, user code has seen what it
\* saw live: same position and blocked-or-not per branch, same returned values,
\* same select winners, same flag reads, same read set of handle records, and
\* no action left over.
Inv_SameObservation == div \notin {"val", "state"}

\* Weaker: no step returns another value on replay than it returned live.
Inv_SameValues == div # "val"

\* No run ends as completed after a replay gave user code another value while
\* the engine reported nothing.
Inv_NoSilentDivergence == ~(div = "val" /\ status = "completed")

\* A wait on a carried, live record never fails as unknown.
Inv_SeededHandleUsable == u.bad \cap {"h", "g"} = {}

\* A wait on a handle spawned earlier in the same pass never fails as unknown.
Inv_SpawnedHandleUsable == u.bad \cap Slots = {}

\* CH-2: an outcome that the runtime returned into a future which the author
\* then dropped can still be read, unless the author released or took it.
Inv_NoDiscardedOutcome ==
    \A x \in u.disc \ u.ag : u.hr[x].st = "set" /\ ~u.hr[x].rel /\ ~u.hr[x].con

\* CB-2: when a turn ends with user code blocked, every handle record is in
\* user code's state what a fold of the committed history says it is.
Inv_FoldMatchesUser ==
    (ph = "idle" /\ status = "running" /\ tn > 0) =>
        \A x \in Handles : UserPhase(u.hr[x]) = HistPhase(x)

\* E1 (review A4).  These three do not compare a replay with the first run.
\* A step of a branch appends one observation, so obs[b][k] is the result of
\* step prog.b[b][k].
TookVal(v, x) == {bk \in {1, 2} \X (1..(Len1 + Len2)) :
                    /\ bk[2] <= Len(v.obs[bk[1]]) /\ bk[2] <= Len(prog.b[bk[1]])
                    /\ prog.b[bk[1]][bk[2]] = TakeOf(x) /\ v.obs[bk[1]][bk[2]] = "take:val"}
\* A record gives its value to one take only.
Inv_TakeOnce == \A x \in (IF Extended THEN Handles ELSE {"h", "g"}) : Cardinality(TookVal(u, x)) <= 1
\* After a take returned the value to a branch, a later take of that branch on
\* the same handle answers "unknown handle" (the claim stays; the record is rechecked).
Inv_SecondTakeUnknown ==
    \A b \in {1, 2} : \A j, k \in 1..Len(u.obs[b]) :
        (/\ j < k /\ k <= Len(prog.b[b]) /\ prog.b[b][j] \in {"tH", "tG", "tN", "tM"} /\ prog.b[b][k] = prog.b[b][j]
         /\ u.obs[b][j] = "take:val") => u.obs[b][k] = "take:unk"
\* The committed history holds one release of a record at most (explicit or by a read).
Inv_OneReadRelease ==
    \A x \in Handles : Cardinality({k \in 1..Len(hist) : hist[k] \in {RelEv(x), ReadEv(x)}}) <= 1

\* B3 of the review: no explored program drives the quiescence loop to its cutoff.
Inv_QuiescenceBelowCutoff == ~cut

\* Directed assertion of the case REPLAY-marker-only-wake: the program has not
\* created its last timer.
Inv_NoTailTimer == \A k \in 1..Len(hist) : hist[k] # "sT"

-------------------------------------------------------------------------------
\* User code: one poll of join2(B1, B2).  A poll is a function of the user
\* state and of what the context holds (bound queues, messages, completions).

\* log is an append-only oracle for command order BEFORE rewriting; it
\* includes unrelated actions like queue subscriptions and status writes.
Emit(v, a)   == IF Extended THEN [v EXCEPT !.em = Append(@, a), !.ext.log = Append(@, a)]
                ELSE [v EXCEPT !.em = Append(@, a)]
Obs(v, b, o) == [v EXCEPT !.obs[b] = Append(@, o)]

\* lib.rs:3854-3874, 1954-1996: a dequeue is ready when its subscription is
\* bound and its queue holds a message.
DeqReady(v, q, bd) == q \in bd /\ q \in qb /\ q \notin v.qt /\ q \notin v.qx /\ q \notin v.qm

\* R2, R8, R9: one poll of a wait.  first = the wait was never polled before.
WaitRes(v, x, first) ==
    LET r == v.hr[x]
    IN  IF r.st = "none" \/ r.con THEN "unk"
        ELSE IF r.rel THEN (IF first \/ ReleaseWakes THEN "unk" ELSE "block")
        ELSE IF r.st = "set" THEN "val"
        ELSE "block"

\* ghost: the author holds x and has neither released nor taken it
TrulyLive(v, x) == x \in v.live /\ ~v.hr[x].rel /\ ~v.hr[x].con

WaitApply(v, x, res) ==
    IF res = "val"
    THEN LET v1 == [v EXCEPT !.rset = @ \cup {x},
                             !.hr[x].rd = TRUE,
                             !.hr[x].con = (ReadPolicy = "TakeOnRead"),
                             !.hr[x].rel = (@ \/ ReadPolicy = "ReadReleases")]
         IN  IF ReadPolicy = "ReadReleases" THEN Emit(v1, ReadEv(x)) ELSE v1
    ELSE [v EXCEPT !.bad = IF TrulyLive(v, x) THEN @ \cup {x} ELSE @]

\* RD-2 option C: a wait that returns an outcome gives branch b a claim.
Claim(v, b, x, res) == IF res = "val" THEN [v EXCEPT !.cl[b] = @ \cup {x}] ELSE v

SelObs(k, res) ==
    IF k = 1 THEN (CASE res = "msg" -> "sel1:msg" [] res = "val" -> "sel1:val" [] OTHER -> "sel1:unk")
             ELSE (CASE res = "msg" -> "sel2:msg" [] res = "val" -> "sel2:val" [] OTHER -> "sel2:unk")

\* combinators.rs:196-211: select2 polls its first argument, then its second.
SelStep(v, b, nm, bd) ==
    LET first == v.sub[b] = 0
        v1 == IF ~first THEN v
              ELSE CASE nm = "selAB"  -> [Emit(Emit(v, "dA"), "dB") EXCEPT !.qc = @ \cup {"A", "B"}]
                     [] nm = "selABr" -> [Emit(Emit(v, "dB"), "dA") EXCEPT !.qc = @ \cup {"A", "B"}]
                     [] OTHER         -> [Emit(v, "dA") EXCEPT !.qc = @ \cup {"A"}]
        arm1 == CASE nm = "selHA" -> "wH" [] nm = "selNA" -> "wN"
                  [] nm = "selMA" -> "wM" [] OTHER -> "dA"
        arm2 == CASE nm = "selAH" -> "wH" [] nm \in {"selHA", "selNA", "selMA"} -> "dA" [] OTHER -> "dB"
        IsWait(a) == a \in {"wH", "wN", "wM"}
        Res(a) == IF IsWait(a) THEN WaitRes(v1, HOf(a), first)
                  ELSE IF DeqReady(v1, QOf(a), bd) THEN "msg" ELSE "block"
        Won(k, a, res, other) ==
            LET va == IF IsWait(a) THEN Claim(WaitApply(v1, HOf(a), res), b, HOf(a), res)
                      ELSE [v1 EXCEPT !.qt = @ \cup {QOf(a)}]
                vb == IF IsWait(other) THEN va ELSE [va EXCEPT !.qx = @ \cup {QOf(other)}]
            IN  Obs(vb, b, SelObs(k, res))        \* no action: the winner is an observation only
    IN  IF Res(arm1) # "block" THEN [d |-> TRUE, u |-> Won(1, arm1, Res(arm1), arm2)]
        ELSE IF Res(arm2) # "block" THEN [d |-> TRUE, u |-> Won(2, arm2, Res(arm2), arm1)]
        ELSE [d |-> FALSE, u |-> [v1 EXCEPT !.sub[b] = 1]]

WaitStep(v, b, x) ==
    LET res == WaitRes(v, x, v.sub[b] = 0)
    IN  IF res = "block" THEN [d |-> FALSE, u |-> [v EXCEPT !.sub[b] = 1]]
        ELSE [d |-> TRUE, u |-> Obs(Claim(WaitApply(v, x, res), b, x, res), b, res)]

JObs(a, c) == CASE a = "val" /\ c = "val" -> "sj1:val,val"
                [] a = "val"              -> "sj1:val,unk"
                [] c = "val"              -> "sj1:unk,val"
                [] OTHER                  -> "sj1:unk,unk"

\* select2(join2(wait h, wait g), dequeue A).  combinators.rs:86-110: join2
\* polls each wait until it is ready and keeps its output.  When the dequeue
\* wins, the join is dropped with the outputs it holds (CH-2).
SjStep(v, b, bd) ==
    LET first == v.sub[b] = 0
        v0 == IF first THEN [Emit(v, "dA") EXCEPT !.qc = @ \cup {"A"}] ELSE v
        PollW(vv, x) == IF vv.jc[x] # "none" THEN vv
                        ELSE LET res == WaitRes(vv, x, first)
                             IN  IF res = "block" THEN vv
                                 ELSE [WaitApply(vv, x, res) EXCEPT !.jc[x] = res]
        v2 == PollW(PollW(v0, "h"), "g")
        held == {x \in {"h", "g"} : v2.jc[x] = "val"}
    IN  IF v2.jc["h"] # "none" /\ v2.jc["g"] # "none"
        THEN [d |-> TRUE,
              u |-> Obs([v2 EXCEPT !.qx = @ \cup {"A"}, !.cl[b] = @ \cup held],
                        b, JObs(v2.jc["h"], v2.jc["g"]))]
        ELSE IF DeqReady(v2, "A", bd)
        THEN [d |-> TRUE,
              u |-> Obs([v2 EXCEPT !.qt = @ \cup {"A"}, !.disc = @ \cup held], b, "sj2:msg")]
        ELSE [d |-> FALSE, u |-> [v2 EXCEPT !.sub[b] = 1]]

\* Runtime 4.1. Schedule an ordinary future, initially cancellable on drop.
\* Explicit id and user transform stand for failed eligibility checks;
\* unsupportedA is a fixed capability decision, not a fleet model.
Schedule(v, b, nm) ==
    LET x == HOf(nm)
        why == CASE nm = "explicitC" -> "ExplicitId" [] nm = "mappedA" -> "Mapped"
                 [] nm = "unsupportedA" -> "Unsupported" [] OTHER -> "ok"
    IN Obs([Emit(v, NewCommand(nm)) EXCEPT !.ext.pending = @ \cup {x},
                 !.ext.armed = @ \cup {x}, !.ext.check[x] = why], b, "sched")

DropFuture(v, x) ==
    IF x \in v.ext.armed THEN [v EXCEPT !.ext.cancelled = @ \cup {x}, !.ext.armed = @ \ {x}]
    ELSE v
RemoveAt(s, j) == SubSeq(s, 1, j - 1) \o SubSeq(s, j + 1, Len(s))
Belongs(e, x) == IF e \in OpEvents THEN OpSlot(e) = x ELSE FALSE
Allocate(v) == IF v.ext.used # 0 THEN v
               ELSE [v EXCEPT !.ext.used = v.ext.draw, !.ext.draws = @ + 1]

Refused(v, b, x, j) ==
    LET a == IF Fault("DrawOnError") THEN Allocate(v) ELSE v
        r == [a EXCEPT !.em = IF Fault("KeepRefused") THEN @ ELSE RemoveAt(@, j),
                       !.ext.pending = @ \ {x}, !.ext.armed = @ \ {x}, !.ext.refused = @ \cup {x},
                       !.ext.spent = (@ \/ a.ext.draws # v.ext.draws)]
    IN Obs(r, b, v.ext.check[x])

Promote(v, b, x, j) ==
    LET a == Allocate(v)
        p == IF Fault("ScheduleOrdinal") THEN
                 Cardinality({k \in 1..j : v.em[k] \in OpEvents}) ELSE Len(v.ext.order) + 1
        id == HandleId(x, a.ext.used, p)
        event == Starts[Row(a.em[j])][MarkCol(a.ext.used, p)]
        r == [a EXCEPT !.em = IF Fault("AppendMark") THEN Append(RemoveAt(@, j), event)
                               ELSE [@ EXCEPT ![j] = event],
                       !.ext.pending = @ \ {x}, !.ext.ids[x] = id, !.ext.order = Append(@, x),
                       !.ext.armed = IF Fault("KeepDrop") THEN @ ELSE @ \ {x},
                       !.live = @ \cup {x},
                       !.hr[x] = IF F_RecordAtBind THEN @ ELSE SeedRec("pend")]
        \* Ghost probe at return, BEFORE another step or the group bind.
        out == [DropFuture(r, x) EXCEPT
                    !.ext.invisible = IF WaitRes(r, x, TRUE) = "block" THEN @ ELSE @ \cup {x}]
    IN Obs(out, b, id)

Detach(v, b, x) ==
    IF x \notin v.ext.pending
    \* The late call consumes an unfinished ordinary future. Record its
    \* drop intent; the protocol model checks the outbound cancel at commit.
    THEN Obs([DropFuture(v, x) EXCEPT !.ext.late = @ \cup {x}], b,
             IF v.ext.check[x] = "ok" \/ Fault("LateFirst") THEN "AlreadyStarted" ELSE v.ext.check[x])
    ELSE LET j == CHOOSE k \in 1..Len(v.em) : Belongs(v.em[k], x)
         IN IF v.ext.check[x] # "ok" THEN Refused(v, b, x, j) ELSE Promote(v, b, x, j)

\* A local one-poll wait whose pending future (or returned claim) is
\* discarded. Unlike DropFuture it never invokes ordinary cancellation.
DropWait(v, b, x) ==
    LET res == WaitRes(v, x, TRUE)
    IN IF res = "block" THEN Obs(v, b, "drop:pending")
       ELSE LET a == Claim(WaitApply(v, x, res), b, x, res)
            IN IF res = "val" THEN Obs([a EXCEPT !.disc = @ \cup {x}, !.cl[b] = v.cl[b]], b, "drop:claim")
               ELSE Obs(a, b, "drop:unk")

\* One step of branch b.  d = the step completed; u = the new user state.
Step(v, b, nm, bd) ==
    CASE nm = "sX" -> [d |-> TRUE, u |-> Obs(Emit(v, "sX"), b, "sched")]
      [] nm = "aX" -> IF "X" \in dn THEN [d |-> TRUE, u |-> Obs(v, b, "done")] ELSE [d |-> FALSE, u |-> v]
      [] nm \in {"dA", "dB"} ->
           LET q  == QOf(nm)
               v1 == IF q \in v.qc THEN v ELSE [Emit(v, nm) EXCEPT !.qc = @ \cup {q}]
           IN  IF DeqReady(v1, q, bd)
               THEN [d |-> TRUE, u |-> Obs([v1 EXCEPT !.qt = @ \cup {q}], b, "msg")]
               ELSE [d |-> FALSE, u |-> v1]
      [] nm \in ScheduleOps -> [d |-> TRUE, u |-> Schedule(v, b, nm)]
      [] nm \in {"detachC", "detachA"} -> [d |-> TRUE, u |-> Detach(v, b, HOf(nm))]
      [] nm \in {"dropN", "dropM"} -> [d |-> TRUE, u |-> DropWait(v, b, HOf(nm))]
      [] nm = "noop" -> [d |-> TRUE, u |-> Obs(v, b, "noop")]
      [] nm \in {"wH", "wG", "wN", "wM"} -> WaitStep(v, b, HOf(nm))
      [] nm \in {"rH", "rG", "rN", "rM"} ->                                \* R8
           LET x == HOf(nm)
           IN  IF v.hr[x].st # "none" /\ ~v.hr[x].rel /\ ~v.hr[x].con
               THEN [d |-> TRUE, u |-> Obs(Emit([v EXCEPT !.hr[x].rel = TRUE, !.ag = @ \cup {x}], nm), b, "released")]
               ELSE [d |-> TRUE, u |-> Obs(v, b, "norelease")]
      [] nm \in {"tH", "tG", "tN", "tM"} ->                               \* RD-2 option C (ADDENDUM-5 E1)
           LET x == HOf(nm)
               r == v.hr[x]
               \* A4: take(&self) keeps the claim; every take looks at the record again
               keep == IF F_TakeDropsClaim THEN v.cl[b] \ {x} ELSE v.cl[b]
           IN  IF x \notin v.cl[b] THEN [d |-> TRUE, u |-> Obs(v, b, "noclaim")]
               ELSE IF (r.st = "set" /\ ~r.rel /\ ~r.con) \/ F_TakeNoRecheck
               THEN [d |-> TRUE,
                     u |-> Obs(Emit([v EXCEPT !.hr[x].rel = TRUE, !.cl[b] = keep, !.ag = @ \cup {x}],
                                    ReadEv(x)), b, "take:val")]
               ELSE [d |-> TRUE, u |-> Obs([v EXCEPT !.cl[b] = keep], b, "take:unk")]
      [] nm = "sjA" -> SjStep(v, b, bd)
      [] nm = "cH" ->                                                       \* R7
           IF v.hr["h"].st = "pend" /\ ~v.hr["h"].rel /\ ~v.hr["h"].con /\ ~v.hr["h"].cq
           THEN [d |-> TRUE, u |-> Obs(Emit([v EXCEPT !.hr["h"].cq = TRUE], "cH"), b, "cancelled")]
           ELSE [d |-> TRUE, u |-> Obs(v, b, "nocancel")]
      [] nm = "sp" ->                                                       \* R1: the record exists from the call
           [d |-> TRUE,
            u |-> Obs(Emit([v EXCEPT !.live = @ \cup {"n"},
                                     !.hr["n"] = IF F_RecordAtBind THEN @ ELSE [NoH EXCEPT !.st = "pend"]],
                           "sp"), b, "spawned")]
      [] nm = "st" -> [d |-> TRUE, u |-> Obs(Emit(v, "cs"), b, "status")]
      [] nm = "set" -> [d |-> TRUE, u |-> Obs([v EXCEPT !.flag = TRUE], b, "set")]
      [] nm = "rdF" -> [d |-> TRUE, u |-> Obs(v, b, IF v.flag THEN "flag:1" ELSE "flag:0")]
      [] nm = "awF" -> IF v.flag THEN [d |-> TRUE, u |-> Obs(v, b, "flagset")]
                       ELSE [d |-> FALSE, u |-> [v EXCEPT !.sub[b] = 1]]
      [] nm = "icsX" -> IF v.flag THEN [d |-> TRUE, u |-> Obs(v, b, "skip")]
                        ELSE [d |-> TRUE, u |-> Obs(Emit(v, "sX"), b, "clear:sched")]
      [] nm = "icwH" -> IF v.sub[b] = 0 /\ v.flag THEN [d |-> TRUE, u |-> Obs(v, b, "skip")]
                        ELSE WaitStep(v, b, "h")
      [] nm = "retEarly" -> [d |-> TRUE, u |-> [Obs(v, b, "retEarly") EXCEPT !.ready = TRUE]]
      [] OTHER -> SelStep(v, b, nm, bd)

RECURSIVE RunBranch(_, _, _)
RunBranch(v, b, bd) ==
    IF v.ready \/ v.p[b] > Len(prog.b[b]) THEN v
    ELSE LET code == IF b = 1 /\ tn > 0 /\ Pin \in DOMAIN Edits THEN Edits[Pin] ELSE prog.b[b]
             r == Step(v, b, code[v.p[b]], bd)
         IN  IF r.d THEN RunBranch([r.u EXCEPT !.p[b] = @ + 1, !.sub[b] = 0], b, bd) ELSE r.u

PreEmit(v) ==
    LET ps == PreSeq(prog.pre)
        v1 == IF Len(ps) >= 1 THEN Emit(v, DeqOf(ps[1])) ELSE v
        v2 == IF Len(ps) >= 2 THEN Emit(v1, DeqOf(ps[2])) ELSE v1
    IN  [v2 EXCEPT !.pre = TRUE, !.qc = {ps[k] : k \in 1..Len(ps)}]

\* combinators.rs:86-110: join2 polls branch 1, then branch 2, once per poll.
\* The program: [await a timer;] create the prelude dequeues; join2(B1, B2);
\* [await a timer;] return.
PollBody(v, bd) ==
    IF prog.head = "timer" /\ ~(v.hd = 2 \/ (v.hd = 1 /\ "H" \in dn))
    THEN (IF v.hd = 0 THEN [Emit(v, "sH") EXCEPT !.hd = 1] ELSE v)
    ELSE
    LET vh == [v EXCEPT !.hd = 2]
        v0 == IF vh.pre THEN vh ELSE PreEmit(vh)
        v1 == RunBranch(v0, 1, bd)
        v2 == IF v1.ready THEN v1 ELSE RunBranch(v1, 2, bd)
        fin == v2.p[1] > Len(prog.b[1]) /\ v2.p[2] > Len(prog.b[2])
    IN  IF v2.ready \/ ~fin THEN v2
        ELSE IF After = "none" THEN [v2 EXCEPT !.ready = TRUE]
        ELSE LET v3 == IF v2.tl = 0 THEN [Emit(v2, "sT") EXCEPT !.tl = 1] ELSE v2
             IN  IF "T" \in dn THEN [v3 EXCEPT !.tl = 2, !.ready = TRUE] ELSE v3

\* Drain the pending list on *every* return to the engine. em can still
\* hold drained actions. No change here to mp, group membership or wakes.
Poll(v, bd) == IF Extended THEN [PollBody(v, bd) EXCEPT !.ext.pending = {}]
               ELSE PollBody(v, bd)

-------------------------------------------------------------------------------
\* The engine

InH(e) == \E k \in 1..Len(hist) : hist[k] = e
StepsOf(pr) == {pr.b[1][k] : k \in 1..Len(pr.b[1])} \cup {pr.b[2][k] : k \in 1..Len(pr.b[2])}
UsesQ(pr, q) == IF q = "A" THEN StepsOf(pr) \cap {"dA", "selAB", "selABr", "selAH", "selHA", "sjA", "selNA", "selMA"} # {}
                           ELSE StepsOf(pr) \cap {"dB", "selAB", "selABr"} # {}
UsesH(pr, x) == CASE x = "h" -> StepsOf(pr) \cap {"wH", "rH", "cH", "icwH", "selAH", "selHA", "sjA"} # {}
                  [] x = "g" -> StepsOf(pr) \cap {"wG", "rG", "sjA"} # {}
                  [] Extended /\ x \in Slots -> TRUE
                  [] OTHER -> "sp" \in StepsOf(pr)
\* R3(b): a reply settles a record that is live and pending by durable history.
PendingByHistory(x) ==
    /\ IF Extended /\ x \in Slots THEN (\E j \in MarkPlaces : OpSlot(hist[j]) = x)
       ELSE IF x = "n" THEN InH("sp") ELSE SeedOf(x) = "pend"
    /\ ~InH(SetEv(x)) /\ ~InH(RelEv(x)) /\ ~InH(ReadEv(x))

Deliverable ==
    (IF InH("sH") /\ ~InH("D:H") THEN {"D:H"} ELSE {})
    \cup (IF InH("sX") /\ ~InH("D:X") THEN {"D:X"} ELSE {})
    \cup (IF InH("sT") /\ ~InH("D:T") THEN {"D:T"} ELSE {})
    \cup {IF q = "A" THEN "Q:A" ELSE "Q:B" : q \in {y \in Queues : UsesQ(prog, y) /\ ~InH(IF y = "A" THEN "Q:A" ELSE "Q:B")}}
    \cup {SetEv(x) : x \in {y \in Handles : UsesH(prog, y) /\ PendingByHistory(y)}}

Batches ==
    {<<>>} \cup (IF MaxBatch >= 1 THEN {<<a>> : a \in Deliverable} ELSE {})
           \cup (IF MaxBatch >= 2 THEN {s \in Deliverable \X Deliverable : s[1] # s[2]} ELSE {})

\* Named sequences of batches (BatchPin).  With BatchPin = "none" TLC chooses every batch.
PinnedBatches(nm) ==
    CASE nm = "MOW"  -> << <<>>, <<"Q:A">> >>
      [] nm = "MOWC" -> << <<>>, <<"Q:A">>, <<"S:h">> >>
      [] nm = "QuietReplay" -> << <<>>, <<"Q:A">>, <<>> >>
      [] nm = "QuietClaim" -> << <<>>, <<"S:m">>, <<"Q:A">>, <<>> >>
      [] nm = "B3"   -> << <<>>, <<"Q:A", "D:H">>, <<"Q:B">>, <<"D:T">> >>
      [] OTHER       -> <<>>

StartTurn ==
    /\ ph = "idle" /\ status = "running" /\ tn < MaxTurns
    /\ \E bt \in (IF BatchPin = "none" THEN Batches
                   ELSE IF tn < Len(PinnedBatches(BatchPin)) THEN {PinnedBatches(BatchPin)[tn + 1]} ELSE {}) :
          \* a pinned batch holds only what can arrive
          /\ \A k \in 1..Len(bt) : bt[k] \in Deliverable
          /\ work' = (IF tn = 0 THEN <<"start">> ELSE hist) \o bt
    /\ IF Extended THEN
           \E choice \in (IF LoadedSeed = 0 THEN {1, 2} ELSE {0}) :
              u' = [InitU(seed) EXCEPT !.ext = FreshContext(LoadedSeed, choice)]
       ELSE u' = InitU(seed)
    /\ i' = 1 /\ mp' = TRUE /\ df' = FALSE
    /\ bnd' = {} /\ qb' = {} /\ dn' = {}
    /\ ph' = "loop"
    /\ UNCHANGED <<prog, seed, hist, snap, tn, status, div, cmp, nchk, ok, cut>>

\* G11: exact equality includes mark presence, identity, payload row and
\* schedule position (the head of em). The mutation compares only the
\* ordinary fields of activities; it does not bypass the event loop.
Matches(a, e) == IF Fault("IgnoreMark") /\ Belongs(e, "m")
                 THEN Original(a) = Original(e) ELSE a = e

\* Only the old RecordAtBind fault delays creation until actual binding.
BindRecords(v, actions) ==
    IF ~F_RecordAtBind THEN v.hr ELSE
    [x \in Handles |-> IF \E k \in 1..Len(actions) :
                             (x = "n" /\ actions[k] = "sp") \/ Owned(actions[k], x)
                       THEN SeedRec("pend") ELSE v.hr[x]]

\* A schedule or command event pops the next emitted action (replay_engine.rs:1660-1691).
MatchNext(up, e) ==
    LET em1 == Tail(up.em)
        v   == [up EXCEPT !.em = em1, !.hr = BindRecords(up, <<e>>)]
        isq == e \in {"dA", "dB"}
        now == F_ReleasePollsNow /\ IsRel(e)
        d1  == df \/ isq \/ (IsRel(e) /\ ReleaseWakes /\ ~F_ReleaseNoDefer)
    IN  [u   |-> v,
         bnd |-> IF isq THEN bnd \cup {QOf(e)} ELSE bnd,
         qb  |-> qb, dn |-> dn,
         mp  |-> CASE PollRule = "Legacy"        -> (isq \/ now)             \* F21
                   [] PollRule = "GroupBoundary" ->                          \* R14: every recorded command counts
                        (now \/ (em1 = <<>> /\ (~F_PollOnlyAfterSchedules \/ e \in PlainSched)))
                   [] OTHER                      -> (now \/ (d1 /\ em1 = <<>>)),
         df  |-> IF PollRule = "GroupBoundaryOpt" /\ em1 # <<>> THEN d1 ELSE FALSE]

\* A completion event delivers its result and sets must_poll (replay_engine.rs:969-1063).
ComplNext(up, e) ==
    [u   |-> CASE e \in Settles ->
                    IF up.hr[HOf(e)].st = "pend" /\ ~up.hr[HOf(e)].rel
                    THEN [up EXCEPT !.hr[HOf(e)].st = "set"] ELSE up
               \* replay_engine.rs:1027-1031: a breadcrumb marks the subscription cancelled
               [] e \in CrumbEvents -> [up EXCEPT !.qm = @ \cup {IF e = "X:A" THEN "A" ELSE "B"}]
               [] e = "start" /\ F_SeedAtEventZero ->
                    [up EXCEPT !.hr = [x \in Handles |-> IF x \in Slots THEN up.hr[x] ELSE SeedHr(seed)[x]]]
               [] OTHER -> up,
     bnd |-> bnd,
     qb  |-> IF e = "Q:A" THEN qb \cup {"A"} ELSE IF e = "Q:B" THEN qb \cup {"B"} ELSE qb,
     dn  |-> CASE e = "D:X" -> dn \cup {"X"} [] e = "D:T" -> dn \cup {"T"}
               [] e = "D:H" -> dn \cup {"H"} [] OTHER -> dn,
     mp  |-> e \notin ({"start"} \cup CrumbEvents),      \* a breadcrumb is no wake
     df  |-> df]

SameAsSnap(v) == Summary(v) = snap /\ v.em = <<>>
Diff(why, v, e) == [why |-> why, live |-> snap, replay |-> Summary(v), ev |-> e, em |-> v.em]

Rank(d) == CASE d = "none" -> 0 [] d = "state" -> 1 [] d = "val" -> 2 [] OTHER -> 3

\* A step returned another value on replay than at the same step live, or
\* replay passed a step that the live turn never passed.
ValMism(v) ==
    \E b \in {1, 2} :
        IF Len(v.obs[b]) > Len(snap.obs[b]) THEN TRUE
        ELSE \E k \in 1..Len(v.obs[b]) : v.obs[b][k] # snap.obs[b][k]

\* Reconcile remaining persisted handle commands on an early return (H29 / 03-runtime-design §9.1).
\* Only runs for GroupBoundary (0.4.0+) executions when remaining committed history holds at least
\* one handle command; ordinary and Legacy executions keep F4 untouched (H34 / G10).
RECURSIVE EarlyReconcile(_, _)
EarlyReconcile(rem, em) ==
    IF rem = <<>> THEN [ok |-> TRUE, em |-> em]
    ELSE LET ev == Head(rem)
         IN  IF ev \in HandleCmds
             THEN IF em = <<>> \/ ~Matches(Head(em), ev) THEN [ok |-> FALSE, em |-> em]
                  ELSE EarlyReconcile(Tail(rem), Tail(em))
             ELSE IF ev \in SchedEvents
             THEN IF em # <<>> /\ Matches(Head(em), ev)
                  THEN EarlyReconcile(Tail(rem), Tail(em))
                  ELSE EarlyReconcile(Tail(rem), em)
             ELSE EarlyReconcile(Tail(rem), em)

\* One loop iteration: "if must_poll then poll; apply the event" (replay_engine.rs:632-700).
Iter ==
    /\ ph = "loop" /\ i <= Len(work)
    /\ LET up        == IF mp THEN Poll(u, bnd) ELSE u
           e         == work[i]
           inP       == tn > 0 /\ i <= Len(hist) + 1     \* still replaying committed history
           atB       == tn > 0 /\ i = Len(hist) + 1      \* every committed event is applied
           early     == tn > 0 /\ up.ready /\ i <= Len(hist)
           rem       == IF early THEN SubSeq(hist, i, Len(hist)) ELSE <<>>
           hasHandle == \E k \in 1..Len(rem) : rem[k] \in HandleCmds
           earlyChk  == early /\ PollRule = "GroupBoundary" /\ hasHandle /\ ~Fault("IgnoreEarlyReturn")
           earlyRec  == IF earlyChk THEN EarlyReconcile(rem, up.em) ELSE [ok |-> TRUE, em |-> up.em]
           earlyNd   == earlyChk /\ ~earlyRec.ok
           \* replay_engine.rs:785-800: a status event with no emitted action is accepted
           skip  == /\ ~up.ready /\ e \in SchedEvents /\ up.em = <<>>
                    /\ (e = "cs" \/ (F_PermissiveReleaseMatch /\ IsRel(e)))
           nd    == /\ ~up.ready /\ e \in SchedEvents /\ ~skip
                    /\ (IF up.em = <<>> THEN TRUE ELSE ~Matches(Head(up.em), e))
           now   == IF nd \/ earlyNd THEN "nondet"
                    ELSE IF early THEN "val"
                    ELSE IF inP /\ ValMism(up) THEN "val"
                    ELSE IF atB /\ ~SameAsSnap(up) THEN "state"
                    ELSE "none"
       IN  /\ nchk' = IF atB THEN nchk + 1 ELSE nchk
           /\ ok' = (ok \/ (atB /\ now = "none"))
           /\ div' = IF Rank(now) > Rank(div) THEN now ELSE div
           /\ cmp' = IF Rank(now) > Rank(div)
                     THEN Diff(IF early /\ ~earlyNd THEN "replay returned before the end of history" ELSE now, up, e)
                     ELSE cmp
           /\ IF earlyNd
              THEN \* H29: early return left an unmatched persisted handle command
                   /\ u' = up /\ ph' = "idle" /\ status' = "failed" /\ mp' = FALSE
                   /\ UNCHANGED <<i, df, bnd, qb, dn>>
              ELSE IF up.ready
              THEN \* F4: user code returned; the loop breaks and later events stay unapplied
                   /\ u' = [up EXCEPT !.em = earlyRec.em] /\ ph' = "end" /\ mp' = FALSE
                   /\ UNCHANGED <<i, df, bnd, qb, dn, status>>
              ELSE IF nd
              THEN \* "history schedule but no emitted action" or "schedule mismatch"
                   /\ u' = up /\ ph' = "idle" /\ status' = "failed" /\ mp' = FALSE
                   /\ UNCHANGED <<i, df, bnd, qb, dn>>
              ELSE IF skip
              THEN /\ u' = up /\ mp' = FALSE /\ i' = i + 1
                   /\ UNCHANGED <<ph, status, df, bnd, qb, dn>>
              ELSE LET n == IF e \in SchedEvents THEN MatchNext(up, e) ELSE ComplNext(up, e)
                   IN  /\ u' = n.u /\ bnd' = n.bnd /\ qb' = n.qb /\ dn' = n.dn
                       /\ mp' = n.mp /\ df' = n.df
                       /\ i' = i + 1
                       /\ UNCHANGED <<ph, status>>
    /\ UNCHANGED <<prog, seed, hist, snap, tn, work, cut>>

\* After the loop: convert what was emitted (all of it is bound at once), then
\* poll again while a poll adds actions (replay_engine.rs:702-711, 1073-1109).
RECURSIVE Quies(_, _, _, _)
Quies(us, bd, dl, k) ==
    LET em  == us.em
        bd1 == bd \cup {QOf(em[j]) : j \in {x \in 1..Len(em) : em[x] \in {"dA", "dB"}}}
        us1 == [us EXCEPT !.em = <<>>, !.hr = BindRecords(us, em)]
        dl1 == dl \o em
    IN  IF us.ready \/ dl1 = <<>> \/ (k > 0 /\ em = <<>>) \/ k >= QuiesCutoff
        THEN [u |-> us1, bnd |-> bd1, dl |-> dl1, k |-> k]
        ELSE Quies(Poll(us1, bd1), bd1, dl1, k + 1)

EndTurn ==
    /\ ph \in {"loop", "end"}
    /\ ph = "loop" => i > Len(work)
    /\ LET up   == IF ph = "loop" /\ mp THEN Poll(u, bnd) ELSE u
           atB  == ph = "loop" /\ tn > 0 /\ i = Len(hist) + 1    \* a turn with no new event
           now  == IF atB /\ ValMism(up) THEN "val"
                   ELSE IF atB /\ ~SameAsSnap(up) THEN "state"
                   ELSE "none"
           q    == Quies(up, bnd, <<>>, 0)
           full == work \o q.dl
           \* replay_engine.rs:1622-1652: one breadcrumb for each dropped dequeue that has none
           \* yet, in the order of the subscriptions
           need(qq) == qq \in q.u.qx /\ ~\E k \in 1..Len(full) : full[k] = CrumbOf(qq)
           posn(qq) == CHOOSE k \in 1..Len(full) : full[k] = DeqOf(qq)
           crumbs == IF need("A") /\ need("B")
                     THEN (IF posn("A") < posn("B") THEN <<"X:A", "X:B">> ELSE <<"X:B", "X:A">>)
                     ELSE IF need("A") THEN <<"X:A">> ELSE IF need("B") THEN <<"X:B">> ELSE <<>>
           \* replay_engine.rs:1366-1533: when a replaying turn ends, every breadcrumb of the
           \* persisted history must be among the dequeues of the persisted history that user
           \* code dropped in this turn (subset; only when the persisted set is not empty)
           base  == {qq \in Queues : InH(CrumbOf(qq))}
           sched == {qq \in Queues : InH(DeqOf(qq))}
           bad   == tn > 0 /\ base # {} /\ ~(base \subseteq (q.u.qx \cap sched))
       IN  /\ u' = q.u /\ bnd' = q.bnd
           /\ cut' = (cut \/ q.k >= QuiesCutoff)
           /\ IF bad
              THEN \* "cancellation mismatch (persistent waits)": the turn fails
                   /\ status' = "failed" /\ div' = "nondet"
                   /\ cmp' = Diff("cancellation mismatch", q.u, "end")
                   /\ UNCHANGED <<hist, snap, tn, nchk, ok>>
              ELSE /\ hist' = full \o crumbs
                   /\ snap' = Summary(q.u)
                   /\ status' = IF q.u.ready THEN "completed" ELSE "running"
                   /\ div' = IF Rank(now) > Rank(div) THEN now ELSE div
                   /\ cmp' = IF Rank(now) > Rank(div) THEN Diff(now, up, "end") ELSE cmp
                   /\ nchk' = IF atB THEN nchk + 1 ELSE nchk
                   \* a turn that changed nothing keeps the agreement; a new snapshot is not yet compared
                   /\ ok' = (Summary(q.u) = snap /\ (ok \/ (atB /\ now = "none")))
                   /\ tn' = tn + 1
    /\ ph' = "idle" /\ mp' = FALSE
    /\ UNCHANGED <<prog, seed, work, i, df, qb, dn>>

-------------------------------------------------------------------------------
\* Programs

BSeqs(L) == UNION {[1..n -> Alphabet] : n \in 0..L}
Pos(pr)  == {x \in {1, 2} \X (1..(Len1 + Len2)) : x[2] <= Len(pr.b[x[1]])}
Cnt(pr, S) == Cardinality({x \in Pos(pr) : pr.b[x[1]][x[2]] \in S})
Before(pr, x, S) == \E j \in 1..(x[2] - 1) : pr.b[x[1]][j] \in S

WellFormed(pr) ==
    /\ Len(pr.b[1]) + Len(pr.b[2]) >= 1
    \* one subscription per queue; a prelude dequeue is awaited by a plain dequeue step
    /\ Cnt(pr, {"dA", "selAB", "selABr", "selAH", "selHA", "sjA"}) <= 1
    /\ Cnt(pr, {"dB", "selAB", "selABr"}) <= 1
    /\ (pr.pre \in {"A", "AB", "BA"} => "dA" \in StepsOf(pr))
    /\ (pr.pre \in {"B", "AB", "BA"} => "dB" \in StepsOf(pr))
    \* X is scheduled once and awaited after it; n is spawned once and used after it
    /\ Cnt(pr, {"sX", "icsX"}) <= 1
    /\ Cnt(pr, {"sp"}) <= 1
    /\ \A x \in Pos(pr) :
          /\ (pr.b[x[1]][x[2]] = "aX" => Before(pr, x, {"sX", "icsX"}))
          /\ (pr.b[x[1]][x[2]] \in {"wN", "rN"} => Before(pr, x, {"sp"}))
          \* a take follows, in its branch, a step that can give the branch a claim
          /\ (pr.b[x[1]][x[2]] = "tH" => Before(pr, x, {"wH", "icwH", "selAH", "selHA", "sjA"}))
          /\ (pr.b[x[1]][x[2]] = "tG" => Before(pr, x, {"wG", "sjA"}))

\* Named shapes: the programs of the review findings and of FINDINGS.md.  A
\* config with Pin = "none" lets TLC choose the program; a named one fixes it,
\* so that its trace is the same in every run.
Pinned(nm) ==
    CASE nm = "RB1" -> [head |-> "none",  pre |-> "BA",   b |-> << <<"dA", "rH">>, <<"dB", "wH", "sX">> >>]
      [] nm = "RB2" -> [head |-> "none",  pre |-> "BA",   b |-> << <<"dA", "set">>, <<"dB", "icwH">> >>]
      [] nm = "B3"  -> [head |-> "timer", pre |-> "none", b |-> << <<"rG", "selAH">>, <<"rH", "dB">> >>]
      [] nm = "N3"  -> [head |-> "none",  pre |-> "none", b |-> << <<"wH", "sX">>, <<"rH", "wG">> >>]
      [] nm = "DQ"  -> [head |-> "none",  pre |-> "none", b |-> << <<>>, <<"selABr">> >>]
      [] nm = "Z4"  -> [head |-> "timer", pre |-> "A",    b |-> << <<"st", "dA", "sX", "aX">>, <<>> >>]
      [] nm = "RB2M" -> [head |-> "none", pre |-> "BA",   b |-> << <<"dA", "icwH">>, <<"dB", "set", "wG">> >>]
      \* ADDENDUM-4: a discarded join read (CH-2); release or cancel between two events of one batch (CB-2)
      [] nm = "DJR"  -> [head |-> "none", pre |-> "none", b |-> << <<"sjA", "wH">>, <<>> >>]
      [] nm = "CB2"  -> [head |-> "timer", pre |-> "none", b |-> << <<"rH">>, <<"wH", "sX">> >>]
      [] nm = "CB2C" -> [head |-> "timer", pre |-> "none", b |-> << <<"cH">>, <<"wH", "dA", "tH">> >>]
      \* ADDENDUM-5: two claims on one record; a take against an explicit release
      [] nm = "TC2"  -> [head |-> "none", pre |-> "none", b |-> << <<"wH", "dA", "tH">>, <<"wH", "dB", "tH">> >>]
      [] nm = "TR"   -> [head |-> "none", pre |-> "none", b |-> << <<"wH", "dA", "tH">>, <<"dB", "rH">> >>]
      \* FINDINGS.md: today's poll rule with no handle step (FLAG, WAKE), with a wait and a release (WREL)
      [] nm = "FLAG" -> [head |-> "none", pre |-> "AB",   b |-> << <<"dB", "set">>, <<"dA", "rdF">> >>]
      [] nm = "WAKE" -> [head |-> "none", pre |-> "none", b |-> << <<"awF">>, <<"set", "sX">> >>]
      [] nm = "WREL" -> [head |-> "none", pre |-> "BA",   b |-> << <<"dA", "wH">>, <<"dB", "rH">> >>]
      \* a join that returns two claims, then a take of each; a release while the join holds a claim
      [] nm = "JT"   -> [head |-> "none", pre |-> "none", b |-> << <<"sjA", "tH", "tG">>, <<>> >>]
      [] nm = "JR"   -> [head |-> "none", pre |-> "none", b |-> << <<"sjA", "wG">>, <<"rG">> >>]
      \* revision 2 (review astra-packet.md, "Cases to add"): a wake that only a select winner
      \* could drive; two takes on one claim; a join that is dropped, then a wait on g
      [] nm = "MOW"  -> [head |-> "none", pre |-> "none", b |-> << <<"awF">>, <<"selAH", "set">> >>]
      [] nm = "RSC"  -> [head |-> "none", pre |-> "none", b |-> << <<"wH", "tH", "tH">>, <<>> >>]
      [] nm = "DJRG" -> [head |-> "none", pre |-> "none", b |-> << <<"sjA", "wG">>, <<>> >>]

Init ==
    /\ prog \in IF Pin = "none"
               THEN {pr \in [head : Heads, pre : Pres, b : BSeqs(Len1) \X BSeqs(Len2)] : WellFormed(pr)}
               ELSE IF Extended THEN {DetachPrograms[Pin]} ELSE {Pinned(Pin)}
    /\ seed \in [h : SeedsH, g : SeedsG]
    /\ hist = <<>> /\ work = <<>>
    /\ snap = Summary(InitU(seed))
    /\ tn = 0 /\ status = "running" /\ ph = "idle"
    /\ i = 1 /\ mp = FALSE /\ df = FALSE
    /\ u = InitU(seed)
    /\ bnd = {} /\ qb = {} /\ dn = {}
    /\ div = "none"
    /\ cmp = [why |-> "none", live |-> Summary(InitU(seed)), replay |-> Summary(InitU(seed)), ev |-> "none", em |-> <<>>]
    /\ nchk = 0 /\ ok = FALSE /\ cut = FALSE

Next == StartTurn \/ Iter \/ EndTurn
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ prog.head \in {"none", "timer"}
    /\ prog.pre \in {"none", "A", "B", "AB", "BA"}
    /\ \A b \in {1, 2} : \A k \in 1..Len(prog.b[b]) :
          prog.b[b][k] \in (IF Extended THEN StepNames \cup DetachSteps ELSE StepNames)
    /\ \A k \in 1..Len(hist) : hist[k] \in SchedEvents \cup ComplEvents \cup CrumbEvents
    /\ tn \in 0..MaxTurns
    /\ status \in {"running", "completed", "failed"}
    /\ ph \in {"idle", "loop", "end"}
    /\ i \in 1..(Len(work) + 1)
    /\ mp \in BOOLEAN /\ df \in BOOLEAN
    /\ u.p[1] \in 1..(Len(prog.b[1]) + 1) /\ u.p[2] \in 1..(Len(prog.b[2]) + 1)
    /\ \A k \in 1..Len(u.em) : u.em[k] \in SchedEvents
    /\ u.rset \subseteq Handles /\ u.bad \subseteq Handles /\ u.disc \subseteq Handles /\ u.ag \subseteq Handles
    /\ u.cl[1] \subseteq Handles /\ u.cl[2] \subseteq Handles
    /\ bnd \subseteq Queues /\ qb \subseteq Queues /\ dn \subseteq {"H", "X", "T"}
    /\ u.qt \subseteq Queues /\ u.qx \subseteq Queues /\ u.qm \subseteq Queues
    /\ ok \in BOOLEAN /\ cut \in BOOLEAN
    /\ div \in {"none", "state", "val", "nondet"}
    /\ nchk \in 0..MaxTurns

\* Witnesses (non-vacuity): TLC must find these states.  "ok" says that a replay
\* has applied the whole committed history and stood where snap says.  So each
\* witness below is about a snapshot that a replay has reproduced.
\* R1: a history with a handle command and three or more observations, compared by two replays.
Wit_R1 == ~(Witness = "R1" /\ ok /\ nchk >= 2 /\ div = "none"
              /\ Len(snap.obs[1]) + Len(snap.obs[2]) >= 3
              /\ (\E k \in 1..Len(hist) : IsRel(hist[k])))
\* R2: a select was won by its wait arm.
Wit_R2 == ~(Witness = "R2" /\ ok /\ div = "none"
              /\ \E b \in {1, 2} : \E k \in 1..Len(snap.obs[b]) : snap.obs[b][k] \in {"sel1:val", "sel2:val"})
\* R3 (CB-2): user code released h at a poll between two events of one batch; the reply for h
\* came later in that batch.  In history the reply precedes the Release; the record stays pending.
Wit_R3 == ~(Witness = "R3" /\ ok /\ div = "none" /\ snap.hr["h"].st = "pend"
              /\ \E j, k \in 1..Len(hist) : j < k /\ hist[j] = "S:h" /\ hist[k] = "rH")
\* R4 (CB-2): the same with a cancel; the reply still settles the record.
Wit_R4 == ~(Witness = "R4" /\ ok /\ div = "none" /\ snap.hr["h"].st = "set"
              /\ \E j, k \in 1..Len(hist) : j < k /\ hist[j] = "S:h" /\ hist[k] = "cH")
\* R5 (E1): two branches held a claim on one record; one take returned the value, the other "unknown".
Wit_R5 == ~(Witness = "R5" /\ ok /\ div = "none"
              /\ \E b \in {1, 2} :
                    /\ \E k \in 1..Len(snap.obs[b]) : snap.obs[b][k] = "take:val"
                    /\ \E k \in 1..Len(snap.obs[3 - b]) : snap.obs[3 - b][k] = "take:unk")
\* R6 (CH-2): the dequeue won against a join that held the outcome of h, and a later wait ON H
\* returned it.
Wit_R6 == ~(Witness = "R6" /\ ok /\ div = "none" /\ snap.jc["h"] = "val"
              /\ \E b \in {1, 2} : \E j, k \in 1..Len(snap.obs[b]) :
                    /\ j < k /\ snap.obs[b][j] = "sj2:msg" /\ snap.obs[b][k] = "val"
                    /\ k <= Len(prog.b[b]) /\ prog.b[b][k] = "wH")
\* R7 (A4): one branch got a claim, took the value, took again and got "unknown"; history holds
\* one Release(read).  No replay is needed for this one.
Wit_R7 == ~(Witness = "R7" /\ status = "completed"
              /\ (\E b \in {1, 2} : snap.obs[b] = <<"val", "take:val", "take:unk">>)
              /\ Cardinality({k \in 1..Len(hist) : hist[k] = "kH"}) = 1)

-------------------------------------------------------------------------------
\* Rev 3.12 directed checks. Committed tests include final commits, not
\* failed replay states (hist there belongs to the other program).
Committed == ph = "idle" /\ status # "failed" /\ tn > 0
Indices(x) == {j \in 1..Len(hist) : Belongs(hist[j], x)}
Successful == {u.ext.order[j] : j \in 1..Len(u.ext.order)}
Inv_DetachBounds ==
    /\ Extended /\ Len1 >= Len(prog.b[1]) /\ Len2 >= Len(prog.b[2])
    /\ MaxTurns >= 2 /\ After = "timer" /\ ReadPolicy = "KeepUntilRelease"
    /\ Pin \in DOMAIN Edits =>
           /\ Len(Edits[Pin]) = Len(prog.b[1]) /\ MaxBatch = 0 /\ MaxTurns = 2
           /\ \A j \in 1..Len(Edits[Pin]) : Edits[Pin][j] \in StepNames \cup DetachSteps
    /\ u.ext.pending = {} /\ u.ext.armed \subseteq Slots /\ u.ext.cancelled \subseteq Slots
    /\ u.ext.used \in 0..3 /\ u.ext.src \in 0..3 /\ u.ext.draw \in 0..2
    /\ Successful \subseteq Slots /\ Len(u.ext.order) = Cardinality(Successful)
    /\ \A j \in 1..Len(u.ext.log) : u.ext.log[j] \in SchedEvents
    /\ (tn = 1 /\ Committed) => status = "running"
    \* Pinned batches should reach the bound, not get stuck at admission.
    /\ (BatchPin # "none" /\ ph = "idle" /\ tn < MaxTurns) =>
           /\ status = "running" /\ Len(PinnedBatches(BatchPin)) = MaxTurns
           /\ PinnedBatches(BatchPin)[tn + 1] \in Batches

\* H1, H2: check at the poll, not only after the turn. Check replay ids
\* directly against recorded marks, even before the matcher can reject.
Inv_VisibleAtDetach == u.ext.invisible = {}
Inv_NoDropCancel == u.ext.cancelled = u.ext.late /\ u.ext.armed \cap Successful = {}
Inv_SeedDiscipline ==
    /\ (ph = "loop" /\ i = 1) => u.ext.src = HistorySeed
    /\ ~u.ext.spent
    /\ u.ext.draws = (IF u.ext.src = 0 /\ Successful # {} THEN 1 ELSE 0)
    /\ u.ext.used = (IF u.ext.draws = 1 THEN u.ext.draw ELSE u.ext.src)
    /\ Successful # {} => u.ext.used # 0
Inv_Ordinal ==
    /\ Successful = u.live \cap Slots
    /\ \A j \in 1..Len(u.ext.order) :
           LET x == u.ext.order[j] IN u.ext.ids[x] = HandleId(x, u.ext.used, j)
    /\ \A x \in Slots \ Successful : u.ext.ids[x] = "none" /\ u.hr[x] = NoH
Inv_ReplayIdentity ==
    \A k \in MarkPlaces : LET x == OpSlot(hist[k]) IN
        x \in Successful => u.ext.ids[x] = IdOf(hist[k])

\* Erase marks from the committed commands, not from the code-side log.
\* Removing a rejected schedule must be the only change to that log.
Recorded == SelectSeq(hist, LAMBDA e : e \in SchedEvents)
Kept(e) == IF e \in OpEvents THEN OpSlot(e) \notin u.ext.refused ELSE TRUE
Inv_SchedulePlace == Committed =>
    /\ [j \in 1..Len(Recorded) |-> Original(Recorded[j])] = SelectSeq(u.ext.log, Kept)
    /\ Cardinality(MarkPlaces) = Cardinality(Successful)
    /\ \A x \in Successful :
           /\ Cardinality(Indices(x)) = 1
           /\ \A k \in Indices(x) : Marked(hist[k]) /\ IdOf(hist[k]) = u.ext.ids[x]

Inv_Refused ==
    /\ \A x \in u.ext.refused :
           /\ x \notin Successful /\ x \notin u.ext.armed
           /\ \A k \in 1..Len(u.em) : ~Belongs(u.em[k], x)
           /\ Committed => Indices(x) = {}
    /\ (Committed /\ Pin = "Refuse") =>
           /\ u.ext.refused = Slots /\ u.ext.used = 0 /\ Recorded = <<"cs", "sT">>
           /\ u.obs[1] = <<"sched", "status", "ExplicitId", "sched", "Mapped">>
    /\ (Committed /\ Pin = "RefuseThenOwn") =>
           /\ u.ext.refused = {"m"} /\ u.ext.order = <<"n">>
           /\ SubSeq(u.obs[1], 1, 4) = <<"sched", "sched", "Unsupported", u.ext.ids["n"]>>
Inv_LateOrdinary == (Committed /\ Pin = "Late") =>
    /\ u.ext.armed = Slots \ u.ext.late /\ u.ext.used = 0 /\ Successful = {} /\ MarkPlaces = {}
    /\ u.ext.cancelled = u.ext.late
    /\ u.ext.late = (IF InH("Q:A") THEN Slots ELSE {"m"})
    /\ u.obs[1] = <<"sched", "sched", "flagset", "AlreadyStarted">>
                  \o (IF InH("Q:A") THEN <<"msg", "AlreadyStarted">> ELSE <<>>)
    /\ Recorded = <<"child", "act", "dA">> \o (IF InH("Q:A") THEN <<"sT">> ELSE <<>>)

Inv_EligibilityFirst == (Committed /\ Pin = "LateIneligible") =>
    /\ u.ext.used = 0 /\ MarkPlaces = {} /\ u.ext.cancelled = u.ext.late
    /\ u.ext.late = (IF InH("Q:A") THEN Slots ELSE {"m"})
    /\ u.obs[1] = <<"sched","sched","flagset","Mapped">>
                  \o (IF InH("Q:A") THEN <<"msg","ExplicitId">> ELSE <<>>)

\* H5, H7, H8: these directed scripts wait again after loss. Check that
\* the wait actually yielded a claim and that a successful take consumed
\* it logically. No wait event or extra cancellation may be substituted.
Inv_ClaimPath == Committed =>
    /\ \A x \in Successful :
          /\ InH(ReadEv(x)) =>
                /\ InH(SetEv(x)) /\ x \in u.cl[1] \cup u.cl[2] /\ u.hr[x].rel
                /\ Cardinality(TookVal(u, x)) = 1
          /\ ~InH(RelEv(x)) /\ ~InH(ReadEv(x)) => ~u.hr[x].rel /\ ~u.hr[x].con
    /\ Pin \in {"RaceA", "RaceC", "Delayed", "Carry", "RefuseThenOwn"} =>
          \A x \in Successful : InH(SetEv(x)) => InH(ReadEv(x))
    /\ Pin = "ReleaseA" =>
          /\ u.obs[1] = <<"sched", u.ext.ids["m"], "unk">> /\ u.obs[2] = <<"released">>
          /\ Recorded = <<u.ext.ids["m"], "rM", "sT">>
    \* The flag has been set, but dropping the local wait or its claim
    \* produced no command, so branch one did not get another poll.
    /\ (Pin = "Quiet" /\ InH("Q:A")) =>
          /\ u.flag /\ u.obs[1] = <<>> /\ u.cl[2] = {}
          /\ Recorded = <<u.ext.ids["m"], "dA">>
          /\ IF InH("S:m") THEN u.disc = {"m"} /\ u.obs[2][4] = "drop:claim"
             ELSE u.disc = {} /\ u.obs[2][4] = "drop:pending"

\* G11 has a different oracle than G9. The first changed schedule is
\* hist[2] for every mismatching pair. Check the concrete difference on
\* entry to the match, then require that Iter stops there with the actual
\* engine error (not just the ValMism ghost, a later failure or a commit).
EditDelta(old, new) ==
    CASE Pin = "AddChild" -> old = "child" /\ new \in {"sub11", "sub21"}
      [] Pin = "AddActivity" -> old = "act" /\ new \in {"act11", "act21"}
      [] Pin = "RemoveChild" -> old \in {"sub11", "sub21"} /\ new = "child"
      [] Pin = "RemoveActivity" -> old \in {"act11", "act21"} /\ new = "act"
      [] Pin = "ChangeInput" -> <<old, new>> \in {<<"sub11", "sub11i">>, <<"sub21", "sub21i">>}
      [] Pin = "ChangeTag" -> <<old, new>> \in {<<"act11", "act11t">>, <<"act21", "act21t">>}
      [] Pin = "SwapIds" -> <<old, new>> \in {<<"sub12", "sub11">>, <<"sub22", "sub21">>}
      [] OTHER -> FALSE
AtChangedSchedule ==
    /\ tn = 1 /\ i = 2 /\ Len(hist) >= 3 /\ Len(u.em) >= 2 /\ ~u.ready
    /\ EditDelta(hist[2], Head(u.em))
G11Report ==
    /\ AtChangedSchedule /\ ph = "idle" /\ status = "failed" /\ div = "nondet"
    /\ cmp.why = "nondet" /\ cmp.ev = hist[2] /\ cmp.em = u.em /\ nchk = 0
Inv_G11 ==
    /\ Pin \in Different /\ tn <= 1 /\ status # "completed" /\ ph # "end"
    /\ tn = 1 => i <= 2 /\ Len(hist) >= 3 /\ hist[2] \in OpEvents /\ InH("sT")
    /\ (tn = 1 /\ ph = "loop" /\ i = 2) => AtChangedSchedule
    /\ status = "failed" => G11Report

\* These edits differ to the observer but not to the command matcher.
Inv_UnrecordedEdit ==
    /\ Pin \in {"MoveDetach", "WaitOnly"} /\ status = "running" /\ ph # "end"
    /\ tn = 2 =>
         /\ nchk = 1 /\ div = "val" /\ work = hist /\ u.em = <<>>
         /\ IF Pin = "WaitOnly"
            THEN /\ hist = <<"start", u.ext.ids["n"], "sT">>
                 /\ u.obs[1] = <<"sched", u.ext.ids["n"], "drop:pending">>
            ELSE /\ hist = <<"start", u.ext.ids["m"], "cs", "sT">>
                 /\ u.obs[1] = <<"sched", u.ext.ids["m"], "status">>

\* Witness the end of each changed replay, not just its initial state.
Wit_ChangedEndpoint ==
    ~(IF Pin \in Different THEN G11Report
      ELSE Pin \in {"WaitOnly", "MoveDetach"} /\ Committed /\ tn = 2
           /\ nchk = 1 /\ Inv_UnrecordedEdit)

\* Exact negative canaries. For unchanged programs require a later
\* successful empty replay of this snapshot (not merely a first commit).
Reproduced(t) == Committed /\ tn = t /\ nchk = t - 1 /\ ok /\ div = "none"
                 /\ status = "running" /\ work = hist /\ u.ext.draws = 0
Wit_Reverse == ~(Witness = "Reverse" /\ Reproduced(3) /\ u.ext.src = 1
    /\ hist = <<"start", "sub12", "cs", "act11", "S:m", "S:n", "kN", "kM", "sT">>
    /\ u.obs[1] = <<"sched", "status", "sched", "act11", "sub12", "drop:pending", "drop:pending",
                    "val", "take:val", "take:unk", "val", "take:val">>)
Wit_CarrySeed == ~(Witness = "CarrySeed" /\ Reproduced(3) /\ u.ext.src = 3
    /\ hist = <<"start", "act31", "cs", "kH", "S:m", "kM", "sT">>
    /\ u.obs = << <<"sched", "status", "act31", "val", "take:val">>, <<"val", "take:val">> >>)
Wit_DropRetry == ~(Witness = "DropRetry" /\ Reproduced(4) /\ u.ext.cancelled = {}
    /\ hist = <<"start", "act21", "dA", "Q:A", "S:m", "kM", "sT">>
    /\ u.obs[1] = <<"sched", "act21", "sel2:msg", "val", "take:val">>)
Wit_Late == ~(Witness = "Late" /\ Reproduced(3) /\ u.ext.used = 0 /\ u.ext.late = Slots
    /\ u.ext.cancelled = Slots /\ u.ext.armed = {}
    /\ hist = <<"start", "child", "act", "dA", "Q:A", "sT">>
    /\ u.obs[1] = <<"sched", "sched", "flagset", "AlreadyStarted", "msg", "AlreadyStarted">>)
Wit_Eligibility == ~(Witness = "Eligibility" /\ Reproduced(3) /\ u.ext.late = Slots
                     /\ Inv_EligibilityFirst /\ u.ext.armed = {})
Wit_Refuse == ~(Witness = "Refuse" /\ Reproduced(2) /\ u.ext.used = 0 /\ u.ext.refused = Slots
    /\ hist = <<"start", "cs", "sT">> /\ u.obs[1] = <<"sched", "status", "ExplicitId", "sched", "Mapped">>)
Wit_QueueGroup == ~(Witness = "QueueGroup" /\ Reproduced(2)
    /\ hist = <<"start", "Q:A", "Q:B", "dB", "dA", "sub11", "cs", "act12">>
    /\ u.obs[2] = <<"sched", "status", "sched", "sub11", "act12", "msg", "flag:1">>)
Wit_Mismatch == ~(Witness = "Mismatch" /\ G11Report
    /\ hist = <<"start", "act11", "sT">> /\ u.em = <<"act", "sT">>)
Wit_WaitOnly == ~(Witness = "WaitOnly" /\ Committed /\ tn = 2 /\ div = "val" /\ nchk = 1
    /\ work = hist /\ hist = <<"start", "sub21", "sT">>
    /\ u.obs[1] = <<"sched", "sub21", "drop:pending">>)

\* H29 early return with unmatched handle command fails replay with nondeterminism,
\* while an ordinary execution without handle commands preserves F4 (H34 / G10).
Inv_G11EarlyReturn ==
    /\ Pin = "EarlyReturn" /\ tn <= 1 /\ status # "completed" /\ ph # "end"
    /\ status = "failed" => ph = "idle" /\ div = "nondet" /\ u.ready
Wit_EarlyReturn == ~(Witness = "EarlyReturn" /\ Pin = "EarlyReturn"
    /\ tn = 1 /\ ph = "idle" /\ status = "failed" /\ div = "nondet" /\ u.ready)

Inv_OrdinaryEarlyReturn ==
    /\ Pin = "EarlyReturnOrdinary" /\ status # "failed" /\ div # "nondet"
Wit_OrdinaryEarlyReturn == ~(Witness = "OrdinaryEarlyReturn" /\ Pin = "EarlyReturnOrdinary"
    /\ tn = 2 /\ ph = "idle" /\ status = "completed" /\ div = "val")

===============================================================================
