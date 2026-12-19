--------------------------- MODULE ActivityDetach ---------------------------
(* Issue 79, Rev 3.12. Directed extension of the design packet.
   Refines DurableHandles.spawnH into Schedule, DetachHandle, CommitStart.
   A single schedule in E1, event 7, detach ordinal 1. Up to two CANs,
   one prune, two lease generations. Each owner action ending in a commit
   abstracts one fenced transaction. Worker finish and owner delivery are
   separate. A failed transaction stutters; losing its response leaves its
   state committed. Retry of a stale worker is explicit. First-run history
   and CAN message are represented by their durable projection, not input.
   Fair progress assumes eventual fetch, worker outcome and owner delivery;
   expiry can interrupt the first attempt only. No exactly-once effects.
   Not modelled: actual SQL, bytes/caps, many simultaneous schedules,
   session lease transfer, version negotiation, seed collisions, continued
   worker outage, or replay of arbitrary code. See WaitAnyReplay for polls.
*)
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLE x
Origin == <<1, 7, "Report", "v1", "s9", "gpu">>
Key == <<1, 7, "act-seed1-1-1">>
Nil == "none"
Results == {"ok", "failed", "cancelled"}
Live == x.state \in {"pending", "cancel", "settled"}
Waiting == x.state \in {"pending", "cancel"}
Init == x = [phase |-> "new", kind |-> Nil, state |-> Nil, epoch |-> 1,
             meta |-> <<>>, captured |-> <<>>, pruned |-> FALSE,
             row |-> FALSE, lease |-> 0, attempts |-> 0, stale |-> FALSE,
             starts |-> 0, q |-> Nil, first |-> Nil, accepted |-> Nil,
             taken |-> Nil, handoff |-> FALSE, carried |-> <<>>,
             late |-> FALSE, crash |-> FALSE, rejected |-> FALSE,
             badAck |-> FALSE, wrong |-> FALSE, replied |-> 0,
             cancelled |-> FALSE, dropped |-> FALSE, retriedPruned |-> FALSE,
             capPinned |-> "capable", provCap |-> "capable",
             recordedKind |-> Nil, replayedKind |-> Nil, downgraded |-> FALSE]

(* Rule H42: execution starts on an incapable provider and records owned_activities_unsupported. *)
StartIncapable ==
    /\ x.phase = "new" /\ x.capPinned = "capable" /\ ~x.crash
    /\ x' = [x EXCEPT !.capPinned = "incapable", !.provCap = "incapable"]

Schedule ==
    /\ x.phase = "new"
    /\ x' = [x EXCEPT !.phase = "scheduled"]

(* The normal drop guard is replaced while the action is still pending. *)
DetachHandle ==
    /\ x.phase = "scheduled" /\ x.capPinned = "capable"
    /\ x' = [x EXCEPT !.phase = "marked", !.kind = "owned"]
(* Rule H42: detach on an execution pinned incapable returns Unsupported; caller falls back to
   an ordinary schedule, recording ActivityScheduled { handle: None } (`recordedKind = "ordinary"`). *)
DetachIncapableFallback ==
    /\ x.phase = "scheduled" /\ x.capPinned = "incapable"
    /\ x' = [x EXCEPT !.phase = "fallback", !.kind = "ordinary", !.recordedKind = "ordinary"]
ProviderUpgrade ==
    /\ x.provCap = "incapable"
    /\ x' = [x EXCEPT !.provCap = "capable"]
(* Rule H42: replay after a mid-execution provider upgrade re-runs detach_handle using capPinned
   (or live provCap under Fault="liveCap"), producing a replayed schedule kind that must match
   recordedKind to avoid Nondeterminism. *)
ReplayAfterUpgrade ==
    /\ x.phase = "fallback" /\ x.provCap = "capable" /\ x.replayedKind = Nil
    /\ LET effectiveCap == IF Fault = "liveCap" THEN x.provCap ELSE x.capPinned
           replayed == IF effectiveCap = "capable" THEN "owned" ELSE "ordinary"
       IN x' = [x EXCEPT !.phase = "done", !.replayedKind = replayed]
(* Rule H42: provider loses capability on an execution pinned capable; owned-activity turns refuse until restored. *)
ProviderDowngrade ==
    /\ x.capPinned = "capable" /\ x.provCap = "capable" /\ ~x.downgraded
    /\ x.phase \in {"marked", "live"}
    /\ x' = [x EXCEPT !.provCap = "incapable", !.downgraded = TRUE]
DrainOrdinary ==
    /\ x.phase = "scheduled"
    /\ x' = [x EXCEPT !.phase = "drained", !.kind = "ordinary"]
LateDetach ==
    /\ x.phase = "drained"
    /\ x' = [x EXCEPT !.phase = "done", !.late = TRUE,
                      !.kind = IF Fault = "late" THEN "owned" ELSE "ordinary"]
CrashBeforeCommit ==
    /\ x.phase \in {"scheduled","marked"} /\ ~x.crash
    /\ x' = [x EXCEPT !.phase = "new", !.kind = Nil, !.crash = TRUE]
EndBeforeCommit ==
    /\ x.phase = "marked"
    /\ x' = [x EXCEPT !.phase = "done", !.kind = Nil]

(* Start is in the same transaction as the owner's history. Same-commit
   cancel inserts then deletes the row, without making it visible. *)
CommitStart ==
    /\ x.phase = "marked" /\ x.provCap = "capable"
    /\ \E move \in BOOLEAN, op \in {"keep", "cancel", "release"} :
        LET pending == op = "keep"
            stop == op = "cancel"
        IN x' = [x EXCEPT !.phase = "live", !.starts = 1,
              !.row = pending /\ ~(move /\ Fault = "lostStart"),
              !.meta = Origin, !.handoff = move, !.epoch = IF move THEN 2 ELSE 1,
              !.state = CASE pending -> "pending" [] stop -> "cancel" [] OTHER -> "released",
              !.carried = IF move /\ op # "release" THEN Key ELSE <<>>,
              !.cancelled = stop, !.q = IF stop THEN "cancelled" ELSE Nil,
              !.first = IF stop THEN "cancelled" ELSE Nil,
              !.replied = IF stop THEN 1 ELSE 0]

(* The row can be fetched even before the next execution loads its start. *)
Fetch ==
    /\ x.row /\ x.lease = 0 /\ x.attempts < 2
    /\ x' = [x EXCEPT !.attempts = @ + 1, !.lease = x.attempts + 1,
              !.retriedPruned = x.pruned /\ x.attempts = 1,
              !.captured = IF Fault = "lookup" /\ x.pruned THEN <<>> ELSE x.meta]
LoseLease ==
    /\ x.row /\ x.lease = 1
    /\ x' = [x EXCEPT !.lease = 0, !.stale = TRUE, !.row = Fault # "silentAck"]
StaleAck ==
    /\ x.stale /\ ~x.rejected /\ x.attempts = 2
    /\ x' = [x EXCEPT !.rejected = TRUE, !.badAck = Fault = "stale",
              !.q = IF Fault = "stale" THEN "failed" ELSE @]
Finish ==
    /\ x.row /\ x.lease # 0
    /\ \E outcome \in {"ok","failed"} :
         x' = [x EXCEPT !.row = FALSE, !.lease = 0, !.q = outcome,
                   !.replied = @ + 1, !.first = outcome]

OwnerTurn == x.phase = "live" /\ ~x.handoff /\ x.provCap = "capable"
CancelHandle ==
    /\ OwnerTurn /\ x.state = "pending"
    /\ LET hit == x.row /\ (x.epoch = 1 \/ x.carried = Key)
           send == (hit /\ Fault # "noNotice") \/ Fault = "overwrite"
       IN x' = [x EXCEPT !.state = "cancel", !.cancelled = TRUE,
                  !.row = IF hit THEN FALSE ELSE @,
                  !.lease = IF hit THEN 0 ELSE @,
                  !.q = IF send THEN "cancelled" ELSE @,
                  !.first = IF hit THEN "cancelled" ELSE @,
                  !.replied = IF send THEN @ + 1 ELSE @]
Roll ==
    /\ OwnerTurn /\ Live /\ x.epoch < 3
    /\ x' = [x EXCEPT !.epoch = @ + 1, !.handoff = TRUE,
               !.carried = IF Fault = "forget" THEN <<>> ELSE Key,
               !.starts = IF Fault = "reissue" /\ x.row THEN @ + 1 ELSE @,
               !.row = IF Fault = "sweep" THEN FALSE ELSE @]
Resume ==
    /\ x.handoff
    /\ x' = [x EXCEPT !.handoff = FALSE]
Prune ==
    /\ x.epoch > 1 /\ ~x.handoff /\ ~x.pruned
    /\ x' = [x EXCEPT !.pruned = TRUE]
Deliver ==
    /\ OwnerTurn /\ Waiting /\ x.q # Nil
    /\ x' = [x EXCEPT !.q = Nil, !.state = "settled", !.accepted = x.q]
(* A delayed prior-lifetime message uses exactly the same numeric slot.
   A duplicate carries the same handle and cannot overwrite a settlement. *)
ReceiveOther ==
    /\ OwnerTurn /\ Live /\ ~x.wrong
    /\ \E id \in {"act-old-1-1","sub-seed1-1-1","act-seed1-1-1"} :
        LET matches == <<1, 7, id>> = Key
            allowed == IF matches THEN x.state = "settled" ELSE TRUE
            write == (matches \/ Fault = "slotOnly") /\ Waiting
        IN /\ allowed
           /\ x' = [x EXCEPT !.wrong = write, !.accepted = IF write THEN "foreign" ELSE @]
DropWait ==
    /\ OwnerTurn /\ Live /\ ~x.dropped
    /\ x' = [x EXCEPT !.dropped = TRUE, !.row = IF Fault = "drop" THEN FALSE ELSE @]
Take ==
    /\ OwnerTurn /\ x.state = "settled"
    /\ x' = [x EXCEPT !.state = "taken", !.taken = x.accepted]
GiveUp ==
    /\ OwnerTurn /\ Live
    /\ \E how \in {"released","ended"} :
        x' = [x EXCEPT !.state = how, !.row = FALSE, !.lease = 0]
Discard ==
    /\ OwnerTurn /\ ~Live /\ x.q # Nil
    /\ x' = [x EXCEPT !.q = Nil]

Next == StartIncapable \/ Schedule \/ DetachHandle \/ DetachIncapableFallback
        \/ ProviderUpgrade \/ ReplayAfterUpgrade \/ ProviderDowngrade
        \/ DrainOrdinary \/ LateDetach
        \/ CrashBeforeCommit \/ EndBeforeCommit \/ CommitStart
        \/ Fetch \/ LoseLease \/ StaleAck \/ Finish \/ CancelHandle
        \/ Roll \/ Resume \/ Prune \/ Deliver \/ ReceiveOther
        \/ DropWait \/ Take \/ GiveUp \/ Discard
Spec == Init /\ [][Next]_x
Fair == Spec /\ WF_x(Fetch) /\ WF_x(Finish) /\ WF_x(Resume) /\ WF_x(Deliver) /\ WF_x(ProviderUpgrade)
Progress == Waiting ~> (~Waiting)
TypeOK == /\ x.phase \in {"new","scheduled","marked","fallback","drained","live","done"}
          /\ x.kind \in {Nil,"ordinary","owned"}
          /\ x.state \in {Nil,"pending","cancel","settled","released","taken","ended"}
          /\ x.epoch \in 1..3 /\ x.attempts \in 0..2 /\ x.lease \in 0..2
          /\ x.starts \in 0..1 /\ x.replied \in 0..1
          /\ x.meta \in {<<>>, Origin} /\ x.captured \in {<<>>, Origin}
          /\ x.q \in Results \cup {Nil} /\ x.first \in Results \cup {Nil}
          /\ x.taken \in Results \cup {Nil} /\ x.accepted \in Results \cup {Nil}
          /\ x.carried \in {<<>>, Key}
          /\ x.capPinned \in {"capable","incapable"} /\ x.provCap \in {"capable","incapable"}
          /\ x.recordedKind \in {Nil,"ordinary","owned"} /\ x.replayedKind \in {Nil,"ordinary","owned"}
          /\ {x.pruned,x.stale,x.handoff,x.late,x.crash,x.rejected,x.badAck,
               x.wrong,x.cancelled,x.dropped,x.row,x.retriedPruned,x.downgraded} \subseteq BOOLEAN
OnlyPending == x.late => x.kind = "ordinary" /\ x.starts = 0
OneSchedule == IF x.phase = "live" THEN x.starts = 1 ELSE x.starts = 0
ContextIntact == x.attempts > 0 => x.captured = Origin
PruneSafe == (x.epoch > 1 /\ Live) => x.carried = Key
HasOutcomePath == Waiting => ((x.row /\ x.q = Nil) \/ (~x.row /\ x.q \in Results))
WinnerKept == /\ x.replied <= 1 /\ (x.q # Nil => x.q = x.first)
              /\ (x.accepted # Nil => x.accepted = x.first)
              /\ (x.taken # Nil => x.taken = x.first)
NoStaleWrite == ~x.badAck
NoCrossRun == ~x.wrong
NoLeak == ~Live => ~x.row
CapPinStable == x.replayedKind # Nil => x.replayedKind = x.recordedKind
CanaryPrune == ~(x.retriedPruned /\ x.epoch = 3 /\ x.rejected
                /\ x.dropped /\ x.taken = "ok" /\ x.crash)
CanaryWorker == ~(x.cancelled /\ x.first = "ok" /\ x.taken = "ok")
CanaryCancel == ~(x.attempts > 0 /\ x.taken = "cancelled" /\ x.pruned)
CanarySameTurn == ~(x.handoff /\ x.epoch = 2 /\ x.attempts = 0 /\ x.q = "cancelled")
CanaryLate == ~x.late
CanaryCapPin == ~(x.capPinned = "incapable" /\ x.provCap = "capable"
                  /\ x.recordedKind = "ordinary" /\ x.replayedKind = "ordinary")
=============================================================================
