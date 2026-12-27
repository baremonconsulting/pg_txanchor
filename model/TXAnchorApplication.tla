---------------------- MODULE TXAnchorApplication ----------------------
EXTENDS Naturals, Sequences

CONSTANT Mode
ASSUME Mode \in {"proof", "earlySnapshot", "completedOnly", "numeric", "unbound"}

VARIABLES scenario, world, attempt
vars == <<scenario, world, attempt>>

None == "none"
Absent == <<>>
MaxEnd == 16
Scenarios ==
    {"insert", "update", "delete", "laterUpdate", "laterDelete", "load",
     "wait", "lossless", "lossy", "straddling", "inFlight", "authorityRace", "policyRace",
     "backendRace", "roleRace", "unknownHistory", "untrusted", "unsupported",
     "newBranch", "sibling"}

\* Actual commit identities and intervals belong to the environment. The
\* observed replay pair contains only the end position and timeline.
Span ==
    [i     |-> [first |-> 0, last |-> 2, tli |-> 1],
     u     |-> [first |-> 2, last |-> 4, tli |-> 1],
     d     |-> [first |-> 4, last |-> 6, tli |-> 1],
     other |-> [first |-> 6, last |-> 8, tli |-> 1],
     child |-> [first |-> 2, last |-> 5, tli |-> 2],
     child2|-> [first |-> 4, last |-> 7, tli |-> 2],
     child3|-> [first |-> 3, last |-> 6, tli |-> 2],
     \* The first commit of another promotion from the same record: the same
     \* timeline, fork point and interval as child, and another commit.
     sibling |-> [first |-> 2, last |-> 5, tli |-> 2]]
Origin == [last |-> 0, tli |-> 1]
Elements(s) == {s[n] : n \in 1..Len(s)}
Prefix(s, n) == SubSeq(s, 1, n)
IsPrefix(a, b) == Len(a) <= Len(b) /\ a = Prefix(b, Len(a))
PointAt(s, n) ==
    IF n = 0 THEN Origin
    ELSE [last |-> Span[s[n]].last, tli |-> Span[s[n]].tli]

AnchorRecord(s) ==
    CASE s \in {"update", "wait", "lossless", "lossy", "straddling"} -> "u"
      [] s = "delete" -> "d"
      [] s = "newBranch" -> "child"
      [] s = "sibling" -> "sibling"
      [] OTHER -> "i"

ParentLog(s) ==
    CASE s = "insert" -> <<"i">>
      [] s \in {"delete", "laterDelete"} -> <<"i", "u", "d">>
      [] s = "load" -> <<"i", "u", "d", "other">>
      [] OTHER -> <<"i", "u">>

\* Two promotions from one record. The designated one is the authority and
\* the reader replays it. The other one is excluded and only issues a token.
Promoted == {"newBranch", "sibling"}

InitialAuthority(s) ==
    CASE s = "lossless" -> <<"i", "u", "child2">>
      [] s \in {"lossy", "inFlight"} \cup Promoted -> <<"i", "child">>
      [] s = "straddling" -> <<"i", "child3">>
      [] OTHER -> ParentLog(s)

\* The committed sequence of the writer that issued the token.
IssuingLog(s) ==
    CASE s = "newBranch" -> <<"i", "child">>
      [] s = "sibling" -> <<"i", "sibling">>
      [] OTHER -> ParentLog(s)

Replicated == {"lossless", "lossy", "straddling"} \cup Promoted

InitialLocal(s) ==
    IF s \in Replicated THEN InitialAuthority(s) ELSE ParentLog(s)

InitialTli(s) == IF s \in Replicated \cup {"inFlight"} THEN 2 ELSE 1
InitialFork(s) == IF s = "lossless" THEN 4 ELSE IF s = "straddling" THEN 3
                  ELSE IF s \in {"lossy", "inFlight"} \cup Promoted THEN 2 ELSE 0
LocalTli(s) == IF s \in Replicated THEN 2 ELSE 1
LocalFork(s) == IF s \in Replicated THEN InitialFork(s) ELSE 0
InitialReplay(s) ==
    IF s \in {"wait", "inFlight", "load", "laterUpdate", "laterDelete"} \cup Promoted
    THEN 1 ELSE Len(InitialLocal(s))

\* The lineage incarnation that the operator's declaration supplied for the
\* token's timeline when the token was issued. The parent timeline has one.
\* Each promotion is a branch of its own and received its own, although the
\* two have the same timeline, fork point and ancestry.
Issued(s) ==
    CASE s = "newBranch" -> "designated"
      [] s = "sibling" -> "excluded"
      [] OTHER -> "parent"

\* Trusted delivery is an explicit assumption of this profile. The protocol
\* sees a bounded genuine-origin assertion from its trusted capture adapter.
\* It never searches the actual committed-record sequence for the token.
TokenFor(s) ==
    LET interval == Span[AnchorRecord(s)] IN
       [system |-> 1, database |-> 1, tli |-> interval.tli,
        first |-> interval.first, last |-> interval.last,
        ancestry |-> IF interval.tli = 2 THEN InitialFork(s) ELSE 0,
        trusted |-> s # "untrusted", lineage |-> Issued(s)]

Observe(w) ==
    [system |-> 1, database |-> 1, authorityTli |-> w.authorityTli,
     fork |-> w.fork, localTli |-> w.localTli, localFork |-> w.localFork,
     historyKnown |-> w.historyKnown, direct |-> w.direct,
     recovery |-> w.recovery, backend |-> w.backend, epoch |-> w.epoch,
     completed |-> PointAt(w.local, w.completed),
     started |-> PointAt(w.local, w.started)]

AppValue(s) ==
    CASE "d" \in Elements(s) -> Absent
      [] "child2" \in Elements(s) -> <<4>>
      [] "child3" \in Elements(s) -> <<5>>
      [] "child" \in Elements(s) -> <<3>>
      [] "u" \in Elements(s) -> <<2>>
      [] "i" \in Elements(s) -> <<1>>
      [] OTHER -> Absent

InitialWorld(s) ==
    [parent |-> ParentLog(s), origin |-> IssuingLog(s),
     authority |-> InitialAuthority(s), local |-> InitialLocal(s),
     authorityTli |-> InitialTli(s), fork |-> InitialFork(s),
     localTli |-> LocalTli(s), localFork |-> LocalFork(s),
     completed |-> InitialReplay(s), visible |-> InitialReplay(s), started |-> InitialReplay(s),
     epoch |-> 1, backend |-> 1, recovery |-> TRUE,
     direct |-> s # "unsupported", historyKnown |-> s # "unknownHistory"]

EmptyAttempt(s, w) ==
    [phase |-> "idle", token |-> TokenFor(s), isolation |-> None,
     lease |-> Observe(w), before |-> Observe(w), after |-> Observe(w),
     validated |-> <<>>, snapshot |-> <<>>, held |-> Absent, outcome |-> None,
     released |-> FALSE, returned |-> Absent,
     afterWait |-> FALSE, early |-> FALSE, preflight |-> FALSE]

Init ==
    /\ scenario \in Scenarios
    /\ world = InitialWorld(scenario)
    /\ attempt = EmptyAttempt(scenario, world)

\* Protocol-only predicates: their arguments contain no record sequence,
\* snapshot membership, application row or receipt-oracle result.
KnownBranch(o, t) == t = 1 \/ (t = 2 /\ o.authorityTli = 2)
AuthorityStart(o, t) == IF t = 1 THEN 0 ELSE o.fork
AuthorityEnd(o, t) == IF t = 1 /\ o.authorityTli = 2 THEN o.fork ELSE MaxEnd
LocalBranch(o, t) == t = 1 \/ (t = 2 /\ o.localTli = 2)
LocalStart(o, t) == IF t = 1 THEN 0 ELSE o.localFork
LocalEnd(o, t) == IF t = 1 /\ o.localTli = 2 THEN o.localFork ELSE MaxEnd
SameHistory(o, t) == t = 1 \/ (t = 2 /\ o.fork = o.localFork)
\* The incarnation that the authority supplies for a timeline of its history.
\* It designates one branch of the second timeline and none of a sibling.
Supplied(o, t) ==
    IF t = 1 THEN "parent" ELSE IF t = 2 /\ o.authorityTli = 2 THEN "designated" ELSE None

Compatible(o, point) ==
    /\ o.historyKnown /\ o.direct /\ o.recovery
    /\ KnownBranch(o, point.tli) /\ LocalBranch(o, point.tli)
    /\ SameHistory(o, point.tli)
    /\ LocalStart(o, point.tli) <= point.last /\ point.last <= LocalEnd(o, point.tli)
    /\ AuthorityStart(o, point.tli) <= point.last /\ point.last <= AuthorityEnd(o, point.tli)

SameLease(a, o) ==
    /\ a.epoch = o.epoch /\ a.backend = o.backend /\ o.recovery /\ o.direct
    /\ a.system = o.system /\ a.database = o.database

Coverage(t, o) ==
    IF ~t.trusted THEN "INVALID_TOKEN"
    ELSE IF ~o.direct THEN "UNSUPPORTED"
    \* The issuing lineage is compared before any position of the token is used.
    ELSE IF Mode # "unbound" /\ t.lineage # Supplied(o, t.tli) THEN "AUTHORITY_UNKNOWN"
    ELSE IF ~o.recovery THEN "TOPOLOGY_CHANGED"
    ELSE IF t.system # o.system \/ t.database # o.database THEN "CLUSTER_MISMATCH"
    ELSE IF Mode = "numeric" THEN IF o.completed.last >= t.last THEN "COVERED" ELSE "BEHIND"
    ELSE IF ~o.historyKnown \/ ~KnownBranch(o, t.tli) THEN "HISTORY_UNKNOWN"
    ELSE IF ~Compatible(o, o.completed) THEN "TOPOLOGY_CHANGED"
    ELSE IF t.ancestry # AuthorityStart(o, t.tli) \/
            t.first < AuthorityStart(o, t.tli) \/ t.first >= t.last THEN "INVALID_TOKEN"
    ELSE IF t.last > AuthorityEnd(o, t.tli) THEN "DIVERGED"
    ELSE IF o.completed.last >= t.last THEN "COVERED" ELSE "BEHIND"

ReleaseDecision(t, lease, before, after, preflight) ==
    /\ preflight /\ Coverage(t, before) = "COVERED"
    /\ SameLease(lease, before) /\ SameLease(lease, after)
    /\ Coverage(t, after) = "COVERED"
    /\ (Mode \in {"completedOnly", "numeric"} \/ Compatible(after, after.started))

Open ==
    /\ attempt.phase = "idle"
    /\ \E isolation \in {"read committed", "repeatable read"} :
          attempt' = [attempt EXCEPT !.phase = "preflight", !.isolation = isolation,
                                     !.lease = Observe(world)]
    /\ UNCHANGED <<scenario, world>>

\* Only the mathematical comparison permits a snapshot before preflight.
EarlySnapshot ==
    /\ Mode = "earlySnapshot" /\ attempt.phase = "preflight" /\ ~attempt.early
    /\ LET s == Prefix(world.local, world.visible) IN
          attempt' = [attempt EXCEPT !.early = TRUE, !.snapshot = s, !.held = AppValue(s)]
    /\ UNCHANGED <<scenario, world>>

Preflight ==
    /\ attempt.phase = "preflight"
    /\ LET o == Observe(world)
           verdict == IF ~SameLease(attempt.lease, o) /\ o.direct
                      THEN "TOPOLOGY_CHANGED" ELSE Coverage(attempt.token, o)
       IN attempt' =
          CASE verdict = "COVERED" ->
              [attempt EXCEPT !.phase = "validated", !.before = o, !.preflight = TRUE,
                              !.validated = Prefix(world.local, world.completed)]
            [] verdict = "BEHIND" /\ ~attempt.afterWait ->
              [attempt EXCEPT !.phase = "waiting"]
            [] OTHER -> [attempt EXCEPT !.phase = "done", !.outcome = verdict]
    /\ UNCHANGED <<scenario, world>>

WaitReturned ==
    /\ attempt.phase = "waiting"
    /\ world.completed = Len(world.local) \/ ~SameLease(attempt.lease, Observe(world))
    /\ attempt' = [attempt EXCEPT !.phase = "preflight", !.afterWait = TRUE]
    /\ UNCHANGED <<scenario, world>>

Replay ==
    /\ attempt.phase # "done"
    /\ \/ /\ world.started = world.completed /\ world.started < Len(world.local)
          /\ world' = [world EXCEPT !.started = @ + 1]
       \/ /\ world.visible < world.started
          /\ world' = [world EXCEPT !.visible = world.started]
       \/ /\ world.completed < world.visible
          /\ world' = [world EXCEPT !.completed = world.visible]
    /\ UNCHANGED <<scenario, attempt>>

Race ==
    /\ attempt.phase \notin {"idle", "done"}
    /\ \/ /\ scenario = "authorityRace" /\ world.authorityTli = 1
          /\ world' = [world EXCEPT !.authority = <<"i", "child">>, !.authorityTli = 2,
                                    !.fork = 2, !.epoch = @ + 1]
       \/ /\ scenario = "policyRace" /\ world.epoch = 1
          /\ world' = [world EXCEPT !.epoch = 2]
       \/ /\ scenario = "backendRace" /\ world.backend = 1
          /\ world' = [world EXCEPT !.backend = 2]
       \/ /\ scenario = "roleRace" /\ world.recovery
          /\ world' = [world EXCEPT !.recovery = FALSE]
    /\ UNCHANGED <<scenario, attempt>>

Snapshot ==
    /\ attempt.phase = "validated"
    /\ LET s == IF attempt.early THEN attempt.snapshot ELSE Prefix(world.local, world.visible)
       IN attempt' =
          IF SameLease(attempt.lease, Observe(world))
          THEN [attempt EXCEPT !.phase = "snapshot", !.snapshot = s, !.held = AppValue(s)]
          ELSE [attempt EXCEPT !.phase = "done", !.outcome = "TOPOLOGY_CHANGED"]
    /\ UNCHANGED <<scenario, world>>

Release ==
    /\ attempt.phase = "snapshot"
    /\ LET after == Observe(world)
           allowed == ReleaseDecision(attempt.token, attempt.lease, attempt.before, after, attempt.preflight)
       IN
          attempt' = [attempt EXCEPT !.phase = "done", !.after = after,
                        !.outcome = IF allowed THEN "SATISFIED" ELSE "TOPOLOGY_CHANGED",
                        !.released = allowed, !.returned = IF allowed THEN attempt.held ELSE Absent]
    /\ UNCHANGED <<scenario, world>>

Next == Open \/ EarlySnapshot \/ Preflight \/ WaitReturned \/ Replay \/ Race \/ Snapshot \/ Release
Spec == Init /\ [][Next]_vars

\* Independent oracles use actual record sequences and snapshot membership.
Bounds ==
    /\ Len(world.local) <= 4 /\ Len(world.authority) <= 4
    /\ 0 <= world.completed /\ world.completed <= world.visible
    /\ world.visible <= world.started /\ world.started <= Len(world.local)
    /\ world.started <= world.completed + 1
    /\ world.epoch \in {1, 2} /\ world.backend \in {1, 2}

TrustedOrigin == attempt.token.trusted => AnchorRecord(scenario) \in Elements(world.origin)

SnapshotSafety == attempt.outcome = "SATISFIED" =>
    /\ attempt.token.trusted /\ AnchorRecord(scenario) \in Elements(attempt.validated)
    /\ AnchorRecord(scenario) \in Elements(attempt.snapshot)
    /\ IsPrefix(attempt.validated, attempt.snapshot)
    /\ IsPrefix(attempt.snapshot, world.authority)
    /\ attempt.held = AppValue(attempt.snapshot)
    /\ attempt.returned = AppValue(attempt.snapshot)
    /\ world.backend = attempt.lease.backend /\ world.epoch = attempt.lease.epoch
    /\ world.recovery /\ world.direct /\ world.historyKnown

ReleaseEligibility == attempt.outcome = "SATISFIED" =>
    IsPrefix(Prefix(world.local, world.started), world.authority)

PublicationSafety ==
    /\ (attempt.released <=> (attempt.outcome = "SATISFIED"))
    /\ attempt.returned = (IF attempt.released THEN attempt.held ELSE Absent)

DivergenceSafety == attempt.outcome = "DIVERGED" =>
    /\ attempt.token.trusted /\ AnchorRecord(scenario) \in Elements(world.parent)
    /\ AnchorRecord(scenario) \notin Elements(world.authority)
    /\ IsPrefix(Prefix(world.local, world.completed), world.authority)
    /\ world.authorityTli = 2 /\ world.epoch = attempt.lease.epoch
    /\ world.backend = attempt.lease.backend /\ world.direct /\ world.historyKnown

\* Negated predicates identify reachability witnesses for the checked proof.
NoInsert == ~(scenario = "insert" /\ attempt.released /\ attempt.returned = <<1>>)
NoUpdate == ~(scenario = "update" /\ attempt.released /\ attempt.returned = <<2>>)
NoDelete == ~(scenario = "delete" /\ attempt.released /\ attempt.returned = Absent)
NoLaterUpdate == ~(scenario = "laterUpdate" /\ attempt.released /\ attempt.returned = <<2>>)
NoLaterDelete == ~(scenario = "laterDelete" /\ attempt.released /\ attempt.returned = Absent)
NoWait == ~(scenario = "wait" /\ attempt.afterWait /\ attempt.outcome = "SATISFIED")
NoInherited == ~(scenario = "lossless" /\ attempt.outcome = "SATISFIED")
NoDiverged == ~(scenario = "lossy" /\ attempt.outcome = "DIVERGED")
NoStraddling == ~(scenario = "straddling" /\ attempt.outcome = "DIVERGED")
NoInFlightRefusal == ~(scenario = "inFlight" /\ attempt.outcome = "TOPOLOGY_CHANGED" /\
                       "u" \in Elements(attempt.snapshot) /\ world.completed = 1)
NoRC == ~(attempt.outcome = "SATISFIED" /\ attempt.isolation = "read committed")
NoRR == ~(attempt.outcome = "SATISFIED" /\ attempt.isolation = "repeatable read")
NoEarlyCounterexample == ~(scenario = "wait" /\ attempt.early /\ attempt.outcome = "SATISFIED" /\
                            AnchorRecord(scenario) \notin Elements(attempt.snapshot))
NoCompletedCounterexample == ~(scenario = "inFlight" /\ attempt.outcome = "SATISFIED" /\
                                "u" \in Elements(attempt.snapshot) /\ world.completed = 1)
NoNumericCounterexample == ~(scenario = "lossy" /\ attempt.outcome = "SATISFIED" /\
                              AnchorRecord(scenario) \notin Elements(attempt.snapshot))
NoNewBranch == ~(scenario = "newBranch" /\ attempt.afterWait /\ attempt.outcome = "SATISFIED" /\
                 attempt.returned = <<3>>)
\* The sibling's token is refused although replay has passed its end position.
NoSiblingRefusal == ~(scenario = "sibling" /\ attempt.outcome = "AUTHORITY_UNKNOWN" /\
                      world.completed = Len(world.local))
\* Without the comparison of the issuing lineage the sibling's token is
\* released from a snapshot that does not contain its commit.
NoSiblingCounterexample == ~(scenario = "sibling" /\ attempt.outcome = "SATISFIED" /\
                             AnchorRecord(scenario) \notin Elements(attempt.snapshot))
=============================================================================
