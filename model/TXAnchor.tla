------------------------------- MODULE TXAnchor -------------------------------
EXTENDS Naturals, Sequences

CONSTANT Mode
ASSUME Mode \in {"candidate", "numeric", "strict", "local", "completed"}

VARIABLES scenario, wal, reader, request
vars == <<scenario, wal, reader, request>>

Scenarios ==
    {"steady", "wait", "lossless", "lossy", "stale", "inFlight", "reusedHistory",
     "authorityRace", "policyRace", "backendRace", "roleRace", "clone", "rewind",
     "asyncLoss", "lifecycle"}

None == "none"
Parent == "parent"
Child == "child"
Peer == "peer"
Writers == {Parent, Child, Peer}
Records == {"keep", "tail", "async", "new", "newAfterTail", "peer"}
Original == <<"keep", "tail", "async">>

\* WAL bytes occupy [first, last). Branch identifies the history through that interval.
Spans ==
    [keep         |-> [first |-> 0, last |-> 2, tli |-> 1, branch |-> Parent],
     tail         |-> [first |-> 2, last |-> 4, tli |-> 1, branch |-> Parent],
     async        |-> [first |-> 4, last |-> 6, tli |-> 1, branch |-> Parent],
     new          |-> [first |-> 2, last |-> 5, tli |-> 2, branch |-> Child],
     newAfterTail |-> [first |-> 4, last |-> 7, tli |-> 2, branch |-> Child],
     peer         |-> [first |-> 0, last |-> 5, tli |-> 2, branch |-> Peer]]
Origin == [first |-> 0, last |-> 0, tli |-> 1, branch |-> Parent]

Elements(s) == {s[i] : i \in 1..Len(s)}
Prefix(s, count) == SubSeq(s, 1, count)
IsPrefix(a, b) == Len(a) <= Len(b) /\ a = Prefix(b, Len(a))
Durable(writer) == Prefix(wal.log[writer], wal.flushed[writer])
At(s, index) == IF index = 0 THEN Origin ELSE Spans[s[index]]
LocalLog == Durable(reader.branch)
AuthorityLog == Durable(wal.authority)
Completed == At(LocalLog, reader.completed)
Started == At(LocalLog, reader.started)
Window == request.phase \in {"validated", "snapshot"}
ForkCases == {"lossless", "lossy", "stale", "inFlight", "reusedHistory", "authorityRace"}
ReplayCases == {"wait", "inFlight"}

EmptySlot == [stage |-> "empty", req |-> None]
EmptyRequest ==
    [phase |-> "idle", anchor |-> None, isolation |-> None,
     epoch |-> 0, backend |-> 0, validated |-> <<>>, snapshot |-> <<>>,
     afterWait |-> FALSE, retried |-> FALSE, result |-> None]

Init ==
    /\ scenario \in Scenarios
    /\ wal = [log |-> [w \in Writers |-> <<>>],
              flushed |-> [w \in Writers |-> 0],
              everDurable |-> {}, slot |-> EmptySlot, tokens |-> <<>>,
              discarded |-> {}, aborted |-> FALSE, checkedAgain |-> FALSE,
              fork |-> 0, authority |-> Parent, epoch |-> 0,
              crashed |-> FALSE, ready |-> FALSE]
    /\ reader = [branch |-> Parent, completed |-> 0, visible |-> 0, started |-> 0,
                 direct |-> TRUE, historyKnown |-> TRUE, recovery |-> TRUE, backend |-> 1]
    /\ request = EmptyRequest

\* Capture and durability are separate. A pending result is consumed on retrieval.
Arm(req) ==
    /\ ~wal.ready /\ ~wal.crashed /\ wal.slot = EmptySlot
    /\ IF req = "aborted"
       THEN scenario = "lifecycle" /\ ~wal.aborted
       ELSE LET n == Len(wal.log[Parent]) + 1
            IN n <= (IF scenario = "asyncLoss" THEN 3 ELSE 2) /\ req = Original[n]
    /\ wal' = [wal EXCEPT !.slot = [stage |-> "armed", req |-> req]]

Rollback ==
    /\ wal.slot = [stage |-> "armed", req |-> "aborted"]
    /\ wal' = [wal EXCEPT !.slot = EmptySlot, !.aborted = TRUE]

Commit ==
    /\ wal.slot.stage = "armed" /\ wal.slot.req \in Elements(Original)
    /\ wal' = [wal EXCEPT !.log[Parent] = Append(@, wal.slot.req),
                          !.slot.stage = "committed"]

Flush ==
    /\ wal.slot.stage = "committed" /\ wal.slot.req # "async"
    /\ wal.flushed[Parent] < Len(wal.log[Parent])
    /\ wal' = [wal EXCEPT !.flushed[Parent] = Len(wal.log[Parent]),
                          !.everDurable = @ \cup {wal.slot.req}]

Take(supplied) ==
    /\ wal.slot.stage = "committed" /\ wal.slot.req \in Elements(Durable(Parent))
    /\ supplied = wal.slot.req \/ (scenario = "lifecycle" /\ supplied = "next")
    /\ wal' = [wal EXCEPT !.slot = EmptySlot,
                   !.tokens = IF supplied = wal.slot.req
                              THEN Append(@, [req |-> supplied, record |-> wal.slot.req])
                              ELSE @,
                   !.discarded = IF supplied = wal.slot.req THEN @ ELSE @ \cup {wal.slot.req}]

TakeAgain ==
    /\ scenario = "lifecycle" /\ wal.slot = EmptySlot /\ ~wal.checkedAgain
    /\ Len(wal.tokens) > 0 \/ wal.discarded # {}
    /\ wal' = [wal EXCEPT !.checkedAgain = TRUE]

Crash ==
    /\ scenario = "asyncLoss" /\ wal.slot = [stage |-> "committed", req |-> "async"]
    /\ wal.flushed[Parent] = 2 /\ Len(wal.log[Parent]) = 3
    /\ wal' = [wal EXCEPT !.log[Parent] = Durable(Parent), !.slot = EmptySlot, !.crashed = TRUE]

\* Promotion copies only a durable prefix. Later WAL has its own record identity.
PromoteWriter ==
    /\ scenario \in ForkCases /\ wal.fork = 0
    /\ wal.flushed[Parent] = 2 /\ wal.slot = EmptySlot
    /\ LET cut == IF scenario = "lossless" THEN 2 ELSE 1
       IN wal' = [wal EXCEPT !.fork = cut, !.log[Child] = Prefix(Durable(Parent), cut),
                             !.flushed[Child] = cut]

CommitChild ==
    /\ wal.fork > 0 /\ Len(wal.log[Child]) = wal.fork
    /\ LET rec == IF wal.fork = 2 THEN "newAfterTail" ELSE "new"
       IN wal' = [wal EXCEPT !.log[Child] = Append(@, rec), !.flushed[Child] = @ + 1,
                             !.everDurable = @ \cup {rec},
                             !.tokens = Append(@, [req |-> rec, record |-> rec])]

BuildPeer ==
    /\ scenario = "reusedHistory" /\ wal.log[Peer] = <<>>
    /\ wal' = [wal EXCEPT !.log[Peer] = <<"peer">>, !.flushed[Peer] = 1,
                          !.everDurable = @ \cup {"peer"}]

Setup ==
    /\ \/ \E req \in {"keep", "tail", "async", "aborted"} : Arm(req)
       \/ Rollback \/ Commit \/ Flush
       \/ \E supplied \in {"keep", "tail", "next"} : Take(supplied)
       \/ TakeAgain \/ Crash \/ PromoteWriter \/ CommitChild \/ BuildPeer
    /\ UNCHANGED <<reader, request>>

Ready ==
    /\ ~wal.ready /\ scenario # "lifecycle"
    /\ wal.flushed[Parent] = 2 /\ wal.slot = EmptySlot
    /\ scenario = "asyncLoss" => wal.crashed
    /\ scenario \in ForkCases => wal.fork > 0 /\ Len(wal.log[Child]) = wal.fork + 1
    /\ scenario = "reusedHistory" => wal.flushed[Peer] = 1
    /\ LET chosen == IF scenario \in ForkCases \ {"authorityRace"} THEN Child ELSE Parent
           target == CASE scenario = "reusedHistory" -> Peer
                       [] scenario \in {"lossless", "lossy"} -> Child
                       [] OTHER -> Parent
           replayed == IF scenario \in {"wait", "inFlight", "rewind"} THEN 1 ELSE wal.flushed[target]
       IN /\ wal' = [wal EXCEPT !.ready = TRUE, !.authority = chosen, !.epoch = 1]
          /\ reader' = [reader EXCEPT !.branch = target,
                        !.completed = replayed, !.visible = replayed, !.started = replayed,
                        !.direct = scenario \notin {"clone", "rewind"},
                        !.historyKnown = scenario # "reusedHistory"]
    /\ UNCHANGED request

\* A visible commit can precede publication of its completed replay position.
Replay ==
    /\ wal.ready /\ scenario \in ReplayCases /\ request.phase # "done"
    /\ IF scenario = "wait" THEN request.phase # "idle" ELSE Window
    /\ \/ /\ reader.started = reader.completed /\ reader.started < Len(LocalLog)
          /\ reader' = [reader EXCEPT !.started = @ + 1]
       \/ /\ reader.visible < reader.started
          /\ reader' = [reader EXCEPT !.visible = reader.started]
       \/ /\ reader.completed < reader.visible
          /\ reader' = [reader EXCEPT !.completed = reader.visible]
    /\ UNCHANGED <<wal, request>>

Race ==
    /\ Window
    /\ \/ /\ scenario = "authorityRace" /\ wal.authority = Parent
          /\ wal' = [wal EXCEPT !.authority = Child, !.epoch = @ + 1]
          /\ UNCHANGED reader
       \/ /\ scenario = "policyRace" /\ wal.epoch = 1
          /\ wal' = [wal EXCEPT !.epoch = 2]
          /\ UNCHANGED reader
       \/ /\ scenario = "backendRace" /\ reader.backend = 1
          /\ reader' = [reader EXCEPT !.backend = 2]
          /\ UNCHANGED wal
       \/ /\ scenario = "roleRace" /\ reader.recovery
          /\ reader' = [reader EXCEPT !.recovery = FALSE]
          /\ UNCHANGED wal
    /\ UNCHANGED request

ChosenAnchor ==
    CASE scenario \in {"wait", "lossy", "stale"} -> "tail"
      [] scenario = "reusedHistory" -> "new"
      [] scenario = "asyncLoss" -> "async"
      [] OTHER -> "keep"

Open ==
    /\ wal.ready /\ request.phase = "idle"
    /\ \E isolation \in {"read committed", "repeatable read"} :
          request' = [request EXCEPT !.phase = "preflight", !.anchor = ChosenAnchor,
                                      !.isolation = isolation, !.epoch = wal.epoch,
                                      !.backend = reader.backend]
    /\ UNCHANGED <<wal, reader>>

\* These are the modeled checks over history metadata, interval and replay pairs.
WholeRecord(span) ==
    /\ span.first < span.last
    /\ IF span.branch = Parent
       THEN span.tli = 1 /\ (wal.authority = Parent \/ span.last <= At(AuthorityLog, wal.fork).last)
       ELSE span.branch = wal.authority /\ span.tli = 2 /\
            span.first >= At(AuthorityLog, wal.fork).last

Canonical(point) == point = Origin \/ WholeRecord(point)
Genuine(rec) == \E token \in Elements(wal.tokens) : token.req = rec /\ token.record = rec
SameLease == request.epoch = wal.epoch /\ request.backend = reader.backend /\ reader.recovery
BaselineCovers(span) ==
    /\ Completed.last >= span.last
    /\ CASE Mode = "strict" -> Completed.tli = span.tli
         [] Mode = "local" -> span.branch = Parent \/ span.branch = Completed.branch
         [] OTHER -> TRUE
UseAuthority == Mode \in {"candidate", "completed"}

CheckResult ==
    LET span == Spans[request.anchor] IN
    IF ~reader.direct THEN "UNSUPPORTED"
    ELSE IF ~SameLease THEN "TOPOLOGY_CHANGED"
    ELSE IF UseAuthority /\ ~reader.historyKnown THEN "HISTORY_UNKNOWN"
    ELSE IF ~Genuine(request.anchor) THEN "AUTHORITY_UNKNOWN"
    ELSE IF UseAuthority
         THEN IF ~Canonical(Completed) THEN "TOPOLOGY_CHANGED"
              ELSE IF ~WholeRecord(span)
                   THEN IF span.branch = Parent /\ wal.authority = Child THEN "DIVERGED"
                        ELSE "HISTORY_UNKNOWN"
              ELSE IF Completed.last >= span.last THEN "COVERED" ELSE "BEHIND"
         ELSE IF BaselineCovers(span) THEN "COVERED" ELSE "BEHIND"

Preflight ==
    /\ request.phase = "preflight"
    /\ LET check == CheckResult IN
       request' =
         CASE check = "COVERED" ->
                [request EXCEPT !.phase = "validated", !.validated = Prefix(LocalLog, reader.completed)]
           [] check = "BEHIND" /\ scenario = "wait" /\ ~request.afterWait ->
                [request EXCEPT !.phase = "waiting"]
           [] OTHER -> [request EXCEPT !.phase = "done", !.result = check]
    /\ UNCHANGED <<wal, reader>>

WaitReturned ==
    /\ request.phase = "waiting" /\ reader.completed = Len(LocalLog)
    /\ request' = [request EXCEPT !.phase = "preflight", !.afterWait = TRUE]
    /\ UNCHANGED <<wal, reader>>

Snapshot ==
    /\ request.phase = "validated"
    /\ request' =
          IF SameLease
          THEN [request EXCEPT !.phase = "snapshot", !.snapshot = Prefix(LocalLog, reader.visible)]
          ELSE [request EXCEPT !.phase = "done", !.result = "TOPOLOGY_CHANGED"]
    /\ UNCHANGED <<wal, reader>>

Release ==
    /\ request.phase = "snapshot"
    /\ LET compatible ==
             CASE Mode = "candidate" -> Canonical(Completed) /\ Canonical(Started)
               [] Mode = "completed" -> Canonical(Completed)
               [] OTHER -> BaselineCovers(Spans[request.anchor])
           found == request.anchor \in Elements(request.snapshot)
       IN request' =
           [request EXCEPT !.phase = "done",
                   !.result = IF SameLease /\ compatible /\ (~UseAuthority \/ found)
                              THEN "SATISFIED" ELSE "TOPOLOGY_CHANGED"]
    /\ UNCHANGED <<wal, reader>>

Reconnect ==
    /\ scenario = "backendRace" /\ reader.backend = 2
    /\ request.phase = "done" /\ request.result = "TOPOLOGY_CHANGED" /\ ~request.retried
    /\ request' = [EmptyRequest EXCEPT !.retried = TRUE]
    /\ UNCHANGED <<wal, reader>>

Next ==
    /\ Setup \/ Ready \/ Replay \/ Race \/ Open \/ Preflight \/ WaitReturned \/ Snapshot \/ Release \/ Reconnect
    /\ UNCHANGED scenario

Spec == Init /\ [][Next]_vars

\* The oracles below use actual record sequences and receipts, not the proof predicates.
Bounds ==
    /\ Len(wal.log[Parent]) <= 3 /\ Len(wal.log[Child]) <= 3 /\ Len(wal.log[Peer]) <= 1
    /\ \A writer \in Writers : wal.flushed[writer] <= Len(wal.log[writer])
    /\ reader.completed <= reader.visible /\ reader.visible <= reader.started
    /\ reader.started <= Len(LocalLog) /\ reader.started <= reader.completed + 1
    /\ wal.epoch <= 2 /\ reader.backend \in {1, 2}

OneUse ==
    /\ \A i \in 1..Len(wal.tokens) :
           /\ wal.tokens[i].req = wal.tokens[i].record
           /\ wal.tokens[i].record \in wal.everDurable \ wal.discarded
           /\ \A j \in 1..(i - 1) : wal.tokens[j].req # wal.tokens[i].req
    /\ wal.aborted => "aborted" \notin Elements(wal.log[Parent])

SnapshotSafety ==
    request.result = "SATISFIED" =>
        /\ request.anchor \in Elements(request.validated)
        /\ request.anchor \in Elements(request.snapshot)
        /\ IsPrefix(request.validated, request.snapshot)
        /\ IsPrefix(request.snapshot, AuthorityLog)
        /\ reader.backend = request.backend /\ reader.recovery
        /\ wal.epoch = request.epoch
        /\ scenario \notin {"clone", "rewind", "reusedHistory", "asyncLoss"}

ReleaseEligibility ==
    request.result = "SATISFIED" => IsPrefix(Prefix(LocalLog, reader.started), AuthorityLog)

DivergenceSafety ==
    request.result = "DIVERGED" =>
        /\ request.anchor \in wal.everDurable
        /\ request.anchor \in Elements(wal.log[Parent])
        /\ wal.authority = Child
        /\ request.anchor \notin Elements(AuthorityLog)
        /\ reader.direct /\ reader.historyKnown /\ IsPrefix(Prefix(LocalLog, reader.completed), AuthorityLog)

\* Checking the negated predicates gives concrete reachability witnesses.
NoInheritedRead == ~(scenario = "lossless" /\ request.result = "SATISFIED")
NoWaitRead == ~(scenario = "wait" /\ request.afterWait /\ request.result = "SATISFIED")
NoReconnectRead == ~(request.retried /\ request.result = "SATISFIED")
NoRealDivergence == ~(scenario = "lossy" /\ request.result = "DIVERGED")
NoAsyncRefusal == ~(scenario = "asyncLoss" /\ wal.crashed /\ request.result = "AUTHORITY_UNKNOWN")
NoStrictRejection ==
    ~(scenario = "lossless" /\ reader.completed = Len(AuthorityLog) /\ request.result = "BEHIND")

\* Require an observable incompatible commit, rather than a started record alone.
NoCompletedOnlyCounterexample ==
    ~(scenario = "inFlight" /\ request.result = "SATISFIED" /\
      "tail" \in Elements(request.snapshot) /\ "tail" \notin Elements(AuthorityLog))
NoLifecycleExercise ==
    ~(scenario = "lifecycle" /\ wal.aborted /\ wal.checkedAgain /\
      wal.discarded # {} /\ Len(wal.tokens) = 1)
NoUnsafeSnapshotRelease ==
    ~(scenario = "inFlight" /\ request.result = "TOPOLOGY_CHANGED" /\
      "tail" \in Elements(request.snapshot) /\ reader.completed = 1)
NoNumericLoss ==
    ~(scenario = "lossy" /\ request.result = "SATISFIED" /\
      request.anchor \notin Elements(request.snapshot))
NoStrictCollision ==
    ~(scenario = "reusedHistory" /\ request.result = "SATISFIED" /\
      request.anchor \notin Elements(request.snapshot))
NoLocalStale ==
    ~(scenario = "stale" /\ request.result = "SATISFIED" /\
      request.anchor \in Elements(request.snapshot) /\ request.anchor \notin Elements(AuthorityLog))
=============================================================================
