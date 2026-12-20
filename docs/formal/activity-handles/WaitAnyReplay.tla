---------------------------- MODULE WaitAnyReplay ----------------------------
(* Issue 79 H43-H46. Standalone specialization, not an INSTANCE: the frozen
   HandleReplay has neither a vector wait nor tagged outcomes. Correspondence
   below is to that module and ../SOURCE-MAP.md (Core 93f52234), not a claim
   that wait_on_any exists in that code. GroupBoundary, ReleaseWakes=TRUE,
   KeepUntilRelease, option C. The wait, winner, claim and drops are local;
   only a take or explicit release can write a handle command.

   One execution, two carried records C (child), A (activity), installed
   BEFORE poll zero. M = absent; F = foreign, even though its slot looks OK.
   Full identity/ownership reduced to these four tokens. Both kinds use the
   same rules. Outcomes abstract payloads; incoming S:C and S:A specialize to
   cancellation and failure respectively; carried ties span all 3 x 3 tags.
   Released and Consumed distinguish explicit release from Release(read).

   100 scripts (24 pairs + 54 ties + 6 invalid + 16 directed), deterministic
   after Init, not arbitrary programs. 0..3 input positions, one
   primary, at most one fresh re-wait or peer, at most two takes, at most one
   release command. One queue/subscription/message and one timer/fire at most.
   The timer remains owned if its race loses (no dropped timer model). All
   programs park after the script, like a tail future that never completes:
   no outer return, early break, or fabricated tail event. 1..3 live turns,
   0..2 distinct deliveries per batch, <=4 total, <=2 nonempty command groups,
   <=7 history events including start and possible crumb, <=6 outer polls
   per run (gateQ reaches both bounds). At most 2 commands in one group.
   Each live prefix gets a fresh full replay. No fairness/progress claim.
   No rollover protocol, spawn/routing, cancel requests, provider faults,
   crashes, typed decoding, multiple consumers of a queue, nested combinator
   search, legacy/optimized polling, finalizer actions or panic. Only the
   listed author and delivery orders; no physical completion clock.
*)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Selection, Fault
ASSUME Fault \in {"none", "ahead", "across", "last"}

LocalIds == {"C", "A"}
Ids == LocalIds \cup {"M", "F"}
Terminal == {"OK", "Failed", "Cancelled"}
Reply(x) == IF x = "C" THEN "Cancelled" ELSE "Failed"
SetEv(x) == IF x = "C" THEN "S:C" ELSE "S:A"
ReadEv(x) == IF x = "C" THEN "kC" ELSE "kA"
RelEv(x) == IF x = "C" THEN "rC" ELSE "rA"
Commands == {"dA", "sT", "kC", "kA", "rC", "rA"}
Deliveries == {"Q:A", "D:T", "S:C", "S:A"}
Count(s, e) == Cardinality({j \in 1..Len(s) : s[j] = e})

Plain(t) == [tag |-> t, id |-> "-", idx |-> -1, val |-> "-"]
Win(x, n, y) == [tag |-> "Claim", id |-> x, idx |-> n, val |-> y]
Blocked == Plain("Pending")
NoClaim == Plain("None")
Unknown == Plain("Unknown")
EmptyResult == Plain("Empty")

(* goal is an oracle for the FINAL primary observation only. It is never
   consulted by the writer, poller, event delivery or replay matcher. *)
Job(n, s, c, a, mode, post, batches, goal) ==
    [name |-> n, args |-> s, mode |-> mode, post |-> post, batches |-> batches,
     seed |-> [x \in Ids |-> CASE x = "C" -> c [] x = "A" -> a
                               [] x = "M" -> "Missing" [] OTHER -> "OK"],
     goal |-> goal]
CA == <<"C", "A">>
AC == <<"A", "C">>
Orders == {CA, AC, <<"C", "A", "A">>, <<"A", "C", "C">>,
                   <<"C", "C", "A">>, <<"A", "A", "C">>}
P == "Pending"
Idle == << <<>> >>
Both == << <<"S:A", "S:C">> >>

(* 24 permutations: same batch vs split, both arrival orders. The first
   delivery wins, at position 0, 1 or 2. In the 54 carried ties only the
   first input wins. Taking one of two claims invalidates the other. *)
Pair(s, x, split) ==
    LET e == SetEv(x)
        f == IF x = "A" THEN "S:C" ELSE "S:A"
        k == IF s[1] = x THEN 0 ELSE IF s[2] = x THEN 1 ELSE 2
    IN  Job("pair", s, P, P, "plain", "twice",
            IF split THEN << <<e>>, <<f>> >> ELSE << <<e, f>> >>,
            Win(x, k, Reply(x)))
Pairs == {Pair(s, x, split) : s \in Orders, x \in LocalIds, split \in BOOLEAN}
Ties == {Job("carried", s, c, a, "plain", "two", Idle,
             Win(s[1], 0, IF s[1] = "C" THEN c ELSE a)) :
             s \in Orders, c \in Terminal, a \in Terminal}
Invalid == {Job("invalid", s, "OK", "Failed", "plain", "keep", Idle, Unknown) :
              s \in {<<"C", "M">>, <<"M", "C">>, <<"F", "A">>, <<"A", "F">>,
                     <<"A", "A", "M">>, <<"C", "F", "C">>}}

Directed == {
    Job("empty", <<>>, "OK", P, "plain", "keep", Idle, EmptyResult),
    Job("pending", CA, P, P, "plain", "keep", << <<>>, <<>> >>, Blocked),
    Job("single", <<"A">>, P, "Cancelled", "plain", "twice", Idle, Win("A", 0, "Cancelled")),
    Job("tie", AC, "Failed", "OK", "plain", "keep", Idle, Win("A", 0, "OK")),
    Job("batch", <<"C", "A", "A">>, P, P, "plain", "drop", Both, Win("A", 1, "Failed")),
    Job("stale", CA, "OK", "Failed", "plain", "release", Idle, Win("C", 0, "OK")),
    Job("peer", CA, "OK", "Failed", "peer", "keep", Idle, Unknown),
    \* join2(wait, timer -> release A); the next poll is due to either S:C
    \* in the same batch (CB-2), or the matched release group (R8/R14).
    Job("invalidated", CA, P, P, "rel", "keep", << <<>>, <<"D:T", "S:C">> >>, Unknown),
    Job("wake", CA, P, P, "rel", "keep", << <<>>, <<"D:T">>, <<"S:C">> >>, Unknown),
    \* The select loser is dropped. A fresh wait must still be usable.
    Job("queue", CA, P, P, "queue", "keep", << <<"Q:A">>, <<"S:A", "S:C">> >>, Plain("Queue")),
    Job("timer", CA, P, P, "timer", "keep", << <<>>, <<"D:T", "S:A">>, <<"S:C">> >>, Plain("Timer")),
    Job("crumb", CA, P, P, "queue", "keep", << <<"Q:A", "S:C">> >>, Win("C", 0, "Cancelled")),
    Job("timerLate", CA, P, P, "timer", "keep", << <<>>, <<"S:C", "D:T">> >>, Win("C", 0, "Cancelled")),
    \* Both settle before the timer permits the first wait poll. A settled
    \* earlier, yet C wins. In gateQ the buffered message needs dA to bind;
    \* replay must wait for the END of the dA,sT group before polling.
    Job("gateT", CA, P, P, "gateT", "keep", << <<>>, <<"S:A", "S:C">>, <<"D:T">> >>,
        Win("C", 0, "Cancelled")),
    Job("gateQ", CA, P, P, "gateQ", "keep", << <<"Q:A", "S:A">>, <<"S:C", "D:T">> >>,
        Win("A", 1, "Failed")),
    Job("fence", CA, P, P, "timer", "keep", << <<"S:A">>, <<"S:C">> >>, Win("A", 1, "Failed"))}
Programs == Pairs \cup Ties \cup Invalid \cup Directed
Selected == IF Selection = "all" THEN Programs ELSE {p \in Directed : p.name = Selection}
ASSUME Selected # {}

VARIABLES plan, turn, ph, hist, i, mp, u, r
vars == <<plan, turn, ph, hist, i, mp, u, r>>

(* InitU, Summary. u is the continuous writer, r the independent reader.
   log and polls are ghosts. main and again remember returned observations
   even after their claim has been dropped. cl is the original held claim. *)
Fresh(p) ==
    [hr |-> p.seed, src |-> p.args, xs |-> <<>>, stage |-> "new",
     main |-> Blocked, again |-> NoClaim, cl |-> NoClaim, takes |-> <<>>,
     bd |-> FALSE, msg |-> FALSE, qt |-> FALSE, qx |-> FALSE, qm |-> FALSE,
     fired |-> FALSE, em |-> <<>>, log |-> <<>>, polls |-> <<>>, wonAt |-> -1]
Emit(v, e) == [v EXCEPT !.em = Append(@, e)]
UsesQ(p) == p.mode \in {"queue", "gateQ"}
UsesT(p) == p.mode \in {"timer", "gateT", "gateQ", "rel"}
DeqReady(v) == v.bd /\ v.msg /\ ~v.qt /\ ~v.qx /\ ~v.qm

(* WaitRes + Claim, lifted to a vector. Do not filter the list to live ids
   or stop validation at the first settled one. No mutation on ANY result. *)
InvalidId(h, x) == x = "F" \/ h[x] \in {"Missing", "Released", "Consumed"}
Pick(h, s, last) ==
    LET ready == {j \in 1..Len(s) : h[s[j]] \in Terminal}
    IN  IF s = <<>> THEN EmptyResult
        ELSE IF \E j \in 1..Len(s) : InvalidId(h, s[j]) THEN Unknown
        ELSE IF ready = {} THEN Blocked
        ELSE LET k == CHOOSE j \in ready : \A m \in ready : IF last THEN j >= m ELSE j <= m
             IN  Win(s[k], k - 1, h[s[k]])

Settle(h, x) == IF h[x] = P THEN [h EXCEPT ![x] = Reply(x)] ELSE h
Deliver(v, e) ==
    CASE e = "S:C" -> [v EXCEPT !.hr = Settle(@, "C")]
      [] e = "S:A" -> [v EXCEPT !.hr = Settle(@, "A")]
      [] e = "Q:A" -> [v EXCEPT !.msg = TRUE]
      [] e = "D:T" -> [v EXCEPT !.fired = TRUE]
      [] e = "X:A" -> [v EXCEPT !.qm = TRUE]
      [] OTHER -> v                                      \* start

(* Fault controls only. k events have been applied. ahead reads one future
   delivery in the live batch. across skips a still-unmatched command on
   replay to read the next delivery. Neither changes the real record table.
   last instead breaks the tie rule on replay, with no change of commands. *)
ViewAt(v, tape, k, bug) ==
    IF bug = "ahead" THEN
        IF k < Len(tape) THEN Deliver(v, tape[k + 1]).hr ELSE v.hr
    ELSE IF bug = "across" THEN
        IF k + 2 > Len(tape) THEN v.hr
        ELSE IF tape[k + 1] \in Commands THEN Deliver(v, tape[k + 2]).hr ELSE v.hr
    ELSE v.hr

Observe(v, s, role, tape, k, bug) ==
    LET ans == Pick(ViewAt(v, tape, k, bug), s, bug = "last")
        row == [role |-> role, xs |-> s, hr |-> v.hr, ans |-> ans, held |-> v.cl]
    IN  [ans |-> ans, state |-> [v EXCEPT !.log = Append(@, row)]]

(* E1. A take checks the record, not just the retained claim. Commands take
   effect in memory now; replay matches them later, without reapplying. *)
Report(x, y) == [id |-> x, val |-> y]
Take(v, claim) ==
    LET x == claim.id
        y == v.hr[x]
    IN  IF y \in Terminal
        THEN Emit([v EXCEPT !.hr[x] = "Consumed", !.takes = Append(@, Report(x, y))], ReadEv(x))
        ELSE [v EXCEPT !.takes = Append(@, Report(x, "Unknown"))]
Release(v, x) ==
    IF InvalidId(v.hr, x) THEN v
    ELSE Emit([v EXCEPT !.hr[x] = "Released"], RelEv(x))

(* Construct once, then overwrite the caller buffer BEFORE even the first
   poll. A second call uses a fresh copy of the original program literal.
   peer = another branch gets and takes A before the vector is polled. *)
Begin(v, p) ==
    LET w == [v EXCEPT !.xs = v.src, !.src = <<"M">>, !.stage = "wait"]
        q == IF UsesQ(p) THEN Emit(w, "dA") ELSE w
        t == IF UsesT(p) THEN Emit(q, "sT") ELSE q
    IN  IF p.mode # "peer" THEN t
        ELSE LET a == Observe(t, <<"A">>, "peer", <<>>, 0, "none")
             IN  Take(a.state, a.ans)

(* Second call: after losing a select, dropping a claim, taking twice,
   explicit release, or while still holding the first of two claims. *)
Retry(v, p, tape, k, bug) ==
    LET a == Observe(v, p.args, "retry", tape, k, bug)
        w == [a.state EXCEPT !.again = a.ans]
        z == [w EXCEPT !.stage = "done"]
    IN  IF a.ans = Blocked THEN w
        ELSE IF a.ans.tag # "Claim" THEN z
        ELSE IF p.post = "two" THEN Take(Take(z, z.cl), a.ans)
        ELSE Take(z, a.ans)

AfterClaim(v, p, tape, k, bug) ==
    IF p.post = "keep" THEN v
    ELSE LET w == CASE p.post = "drop" -> [v EXCEPT !.cl = NoClaim]
                    [] p.post = "twice" -> Take(Take(v, v.cl), v.cl)
                    [] p.post = "release" -> Take(Release(v, v.cl.id), v.cl)
                    [] OTHER -> v
         IN  Retry([w EXCEPT !.stage = "retry"], p, tape, k, bug)

(* SelStep: select2(any, competitor) polls left first. Losing a pending
   wait just discards that future. Losing the dequeue marks its token. *)
Primary(v, p, tape, k, bug, pos) ==
    LET a == Observe(v, v.xs, "primary", tape, k, bug)
        w == a.state
        ans == IF a.ans # Blocked THEN a.ans
               ELSE IF p.mode = "queue" /\ DeqReady(w) THEN Plain("Queue")
               ELSE IF p.mode = "timer" /\ w.fired THEN Plain("Timer")
               ELSE Blocked
        lost == ans.tag \in {"Queue", "Timer"}
        z == [w EXCEPT !.main = ans, !.wonAt = pos,
                       !.cl = IF ans.tag = "Claim" THEN ans ELSE NoClaim,
                       !.qt = (@ \/ ans.tag = "Queue"), !.qx = (p.mode = "queue" /\ ~lost),
                       !.stage = IF lost THEN "retry" ELSE "done"]
    IN  IF ans = Blocked THEN w
        ELSE IF lost THEN Retry(z, p, tape, k, bug)
        ELSE IF ans.tag = "Claim" THEN AfterClaim(z, p, tape, k, bug)
        ELSE z

(* Poll / RunBranch: drive synchronous steps until blocked. gateT and gateQ
   postpone the first poll of an already constructed wait. rel is branch 2
   of join2, so a release cannot retroactively change this poll. *)
Poll(v, p, tape, k, bug, pos) ==
    LET a == [v EXCEPT !.polls = Append(@, pos)]
        w == IF a.stage = "new" THEN Begin(a, p) ELSE a
        z == CASE w.stage = "done" -> w
               [] w.stage = "retry" -> Retry(w, p, tape, k, bug)
               [] w.stage = "wait" ->
                    IF p.mode = "gateT" /\ ~w.fired THEN w
                    ELSE IF p.mode = "gateQ" /\ ~DeqReady(w) THEN w
                    ELSE Primary([w EXCEPT !.qt = (@ \/ p.mode = "gateQ")], p, tape, k, bug, pos)
    IN  IF p.mode = "rel" /\ z.fired /\ z.hr["A"] = P THEN Release(z, "A") ELSE z

-----------------------------------------------------------------------------
(* Engine. Compress repeated reconstruction on the WRITING path only: keep
   the quiescent continuation across batches. No poll merely for starting a
   later batch (mp already drained). The READING path restarts from Fresh
   every turn and knows only plan inputs and hist, never u or a saved winner.
   Compare at the replay boundary, including the last required poll but
   before any new event, as SameAsSnap in HandleReplay. No group delimiters
   or batch lengths are fed to replay. i is 1-based on the current tape. *)
Batch == plan.batches[turn]
Work == (IF turn = 1 THEN <<"start">> ELSE <<>>) \o Batch
LiveBug == IF Fault = "ahead" THEN Fault ELSE "none"
ReplayBug == IF Fault = "ahead" THEN "none" ELSE Fault
Wakes(e) == e \notin {"start", "X:A"}

Init ==
    /\ plan \in Selected
    /\ ph = "live" /\ turn = 1 /\ hist = <<>> /\ i = 1 /\ mp = TRUE
    /\ u = Fresh(plan) /\ r = Fresh(plan)

\* Iter + ComplNext (replay_engine.rs:632-700,969-1063). Never bulk-deliver.
WriteStep ==
    /\ ph = "live"
    /\ LET up == IF mp THEN Poll(u, plan, Work, i - 1, LiveBug, Len(hist)) ELSE u
       IN  IF i <= Len(Work)
           THEN LET e == Work[i]
                IN  /\ u' = Deliver(up, e) /\ hist' = Append(hist, e)
                    /\ i' = i + 1 /\ mp' = Wakes(e) /\ UNCHANGED ph
           ELSE /\ u' = up /\ ph' = "bind" /\ mp' = FALSE
                /\ UNCHANGED <<hist, i>>
    /\ UNCHANGED <<plan, turn, r>>

\* EndTurn / Quies (698-711,1073-1109): bind ALL outstanding commands,
\* then poll once per nonempty group. Finish with at most one dequeue
\* crumb (1622-1652); mirror qm locally, inert because qx is already true.
BindGroup ==
    /\ ph = "bind" /\ u.em # <<>>
    /\ LET full == hist \o u.em
           w == [u EXCEPT !.em = <<>>, !.bd = (@ \/ Count(u.em, "dA") > 0)]
       IN  /\ hist' = full /\ u' = Poll(w, plan, <<>>, 0, "none", Len(full))
    /\ UNCHANGED <<plan, turn, ph, i, mp, r>>

Commit ==
    /\ ph = "bind" /\ u.em = <<>>
    /\ LET crumb == u.qx /\ Count(hist, "X:A") = 0
       IN  /\ hist' = IF crumb THEN Append(hist, "X:A") ELSE hist
           /\ u' = IF crumb THEN Deliver(u, "X:A") ELSE u
    /\ ph' = "replay" /\ r' = Fresh(plan) /\ i' = 1 /\ mp' = TRUE
    /\ UNCHANGED <<plan, turn>>

\* MatchNext (1660-1691), R14 rather than Legacy. Pop one FIFO action;
\* the emptied list, NOT a particular event type, closes the group.
ReadStep ==
    /\ ph = "replay"
    /\ LET up == IF mp THEN Poll(r, plan, hist, i - 1, ReplayBug, i - 1) ELSE r
       IN  IF i > Len(hist)
           THEN /\ r' = up /\ ph' = "compare" /\ mp' = FALSE /\ UNCHANGED i
           ELSE LET e == hist[i]
                    cmd == e \in Commands
                    bad == IF up.em = <<>> THEN cmd ELSE cmd /\ Head(up.em) # e
                IN  IF bad
                    THEN /\ ph' = "mismatch" /\ r' = up /\ UNCHANGED <<i, mp>>
                    ELSE /\ r' = IF cmd THEN [up EXCEPT !.em = Tail(@), !.bd = (@ \/ e = "dA")]
                                 ELSE Deliver(up, e)
                         /\ mp' = IF cmd THEN Len(up.em) = 1 ELSE Wakes(e)
                         /\ i' = i + 1 /\ UNCHANGED ph
    /\ UNCHANGED <<plan, turn, hist, u>>

Advance ==
    /\ ph = "compare" /\ turn < Len(plan.batches)
    /\ turn' = turn + 1 /\ ph' = "live" /\ i' = 1 /\ mp' = FALSE
    /\ UNCHANGED <<plan, hist, u, r>>

Next == WriteStep \/ BindGroup \/ Commit \/ ReadStep \/ Advance
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Checks. The wait oracle uses the actual pre-poll snapshot, not ViewAt or
   Pick. Validate by a positive domain, and check all earlier input slots.
   Blocked is legal ONLY while every member is valid and pending. *)
Legal(row) ==
    LET s == row.xs
        h == row.hr
        a == row.ans
        valid == \A j \in 1..Len(s) : s[j] \in LocalIds /\ h[s[j]] \in (Terminal \cup {P})
    IN  IF s = <<>> THEN a = EmptyResult
        ELSE IF ~valid THEN a = Unknown
        ELSE IF a = Blocked THEN \A j \in 1..Len(s) : h[s[j]] = P
        ELSE \E j \in 1..Len(s) :
                  /\ a.tag = "Claim" /\ a.idx = j - 1 /\ a.id = s[j]
                  /\ a.val = h[s[j]] /\ a.val \in Terminal
                  /\ \A m \in 1..(j - 1) : h[s[m]] = P

Law(v) ==
    /\ (v.stage = "new" \/ (v.src = <<"M">> /\ v.xs = plan.args))
    /\ \A j \in 1..Len(v.log) :
          LET a == v.log[j]
          IN  /\ a.xs = (IF a.role = "peer" THEN <<"A">> ELSE plan.args)
              /\ Legal(a)
              /\ (a.role = "retry" /\ (plan.post = "drop" \/ v.main.tag \in {"Queue", "Timer"})
                    => a.held = NoClaim)
              /\ (a.ans # Blocked => \A m \in (j + 1)..Len(v.log) : v.log[m].role # a.role)
Inv_FirstReadyPoll == Law(u) /\ Law(r)

\* Batch admission uses history at turn start, not state after an earlier
\* delivery of this batch. A queue message may predate subscription binding.
Admitted(e) ==
    /\ Count(hist, e) = 0 /\ Count(Batch, e) = 1
    /\ CASE e = "D:T" -> Count(hist, "sT") = 1
         [] e = "Q:A" -> UsesQ(plan)
         [] OTHER -> \E x \in LocalIds : e = SetEv(x) /\ u.hr[x] = P

Inv_Bounds ==
    /\ turn \in 1..Len(plan.batches) /\ Len(plan.batches) <= 3 /\ Len(Batch) <= 2
    /\ Len(plan.args) <= 3 /\ Len(hist) <= 7
    /\ Len(u.polls) <= 6 /\ Len(r.polls) <= 6
    /\ Len(u.em) <= 2 /\ Len(r.em) <= 2
    /\ (ph = "live" /\ i = 1 => \A j \in 1..Len(Batch) : Admitted(Batch[j]))
    /\ \A j \in 1..Len(hist) : hist[j] \in (Commands \cup Deliveries \cup {"start", "X:A"})

\* Summary equality here is stronger: includes the complete poll positions,
\* observations, claims, context, record table and ghost poll evidence.
Inv_SameWinner == ph = "compare" => r.main = u.main
Inv_Replay ==
    /\ ph # "mismatch"
    /\ (ph = "compare" =>
           /\ r = u /\ r.em = <<>>
           /\ (Count(hist, "X:A") > 0 => r.qx /\ Count(hist, "dA") = 1))

\* Independent fold at EACH commit. No silent loser/drop mutation, no
\* marker for a wait or select, no second successful take or read release.
Fold(x) ==
    IF Count(hist, ReadEv(x)) > 0 THEN "Consumed"
    ELSE IF Count(hist, RelEv(x)) > 0 THEN "Released"
    ELSE IF Count(hist, SetEv(x)) > 0 THEN Reply(x) ELSE plan.seed[x]
Successes(v, x) == {j \in 1..Len(v.takes) : v.takes[j].id = x /\ v.takes[j].val \in Terminal}
Inv_Effects ==
    ph = "compare" =>
        /\ Count(hist, "start") = 1
        /\ Count(hist, "dA") = (IF UsesQ(plan) THEN 1 ELSE 0)
        /\ Count(hist, "sT") = (IF UsesT(plan) THEN 1 ELSE 0)
        /\ Count(hist, "X:A") = (IF u.qx THEN 1 ELSE 0)
        /\ Len(u.takes) <= 2
        /\ \A x \in LocalIds :
              /\ u.hr[x] = Fold(x)
              /\ Count(hist, ReadEv(x)) = Cardinality(Successes(u, x))
              /\ Count(hist, ReadEv(x)) + Count(hist, RelEv(x)) <= 1
              /\ Count(hist, RelEv(x)) > 0 =>
                    (plan.mode = "rel" /\ x = "A") \/ (plan.post = "release" /\ x = u.main.id)

Final == ph = "compare" /\ turn = Len(plan.batches)
TailOK ==
    LET a == plan.goal
        ok == Report(a.id, a.val)
        gone == Report(a.id, "Unknown")
    IN  CASE a.tag \in {"Timer", "Queue"} ->
                 u.again = Win("A", 1, "Failed") /\ u.takes = <<Report("A", "Failed")>> /\ u.cl = NoClaim
          [] plan.mode = "peer" -> u.takes = <<Report("A", "Failed")>> /\ u.cl = NoClaim
          [] plan.post = "drop" -> u.cl = NoClaim /\ u.again = a /\ u.takes = <<ok>>
          [] plan.post = "twice" -> u.cl = a /\ u.takes = <<ok, gone>> /\ u.again = Unknown
          [] plan.post = "two" -> u.cl = a /\ u.again = a /\ u.takes = <<ok, gone>>
          [] plan.post = "release" -> u.cl = a /\ u.again = Unknown /\ u.takes = <<gone>>
          [] OTHER -> /\ u.takes = <<>> /\ u.again = NoClaim
                      /\ u.cl = (IF a.tag = "Claim" THEN a ELSE NoClaim)

\* Hand-written prefix lengths at outer polls; 0 = before start. In gateQ
\* there must be NO poll at 4. In crumb there is none after X:A. In wake
\* the release, not the later S:C, must have triggered Unknown.
PointsOK ==
    CASE plan.name = "gateQ" -> u.polls = <<0, 2, 3, 5, 6, 7>> /\ u.wonAt = 5
      [] plan.name = "crumb" -> u.polls = <<0, 2, 3, 4>> /\ u.wonAt = 3 /\ u.qx
      [] plan.name \in {"batch", "fence", "pair"} -> u.polls = <<0, 2, 3, 4>> /\ u.wonAt = 2
      [] plan.name = "gateT" -> u.polls = <<0, 2, 3, 4, 5>> /\ u.wonAt = 5
      [] plan.name \in {"queue", "timer"} -> u.polls = <<0, 2, 3, 4, 5, 6>> /\ u.wonAt = 3
      [] plan.name = "timerLate" -> u.polls = <<0, 2, 3, 4>> /\ u.wonAt = 3
      [] plan.name \in {"wake", "invalidated"} -> u.polls = <<0, 2, 3, 4, 5>> /\ u.wonAt = 4
      [] plan.name = "pending" -> u.polls = <<0>> /\ u.wonAt = -1
      [] OTHER -> u.wonAt = 0
Inv_Directed == Final => u.main = plan.goal /\ TailOK /\ PointsOK

(* Negated canaries, deliberately false ONLY on a matching full replay. *)
Reproduced == Final /\ Inv_Replay /\ Inv_Effects /\ Inv_FirstReadyPoll /\ Inv_Directed
Wit_Batch == ~(Reproduced /\ plan.name = "batch" /\ hist = <<"start", "S:A", "S:C", "kA">>
               /\ u.main = Win("A", 1, "Failed") /\ u.again = u.main /\ u.hr["C"] = "Cancelled")
Wit_Drop == ~(Reproduced /\ plan.name = "queue" /\ u.qt /\ ~u.qx /\ u.main = Plain("Queue")
              /\ u.again = Win("A", 1, "Failed") /\ u.hr["A"] = "Consumed")
Wit_Invalid == ~(Reproduced /\ plan.name = "invalidated" /\ u.main = Unknown
                 /\ hist = <<"start", "sT", "D:T", "S:C", "rA">>
                 /\ \E j \in 1..Len(u.log) : u.log[j].ans = Unknown
                       /\ u.log[j].hr["A"] = "Released" /\ u.log[j].hr["C"] = "Cancelled")
Wit_Boundary == ~(Reproduced /\ plan.name = "gateQ" /\ u.qt /\ u.main = Win("A", 1, "Failed")
                  /\ hist = <<"start", "Q:A", "S:A", "dA", "sT", "S:C", "D:T">>)
=============================================================================
