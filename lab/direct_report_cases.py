"""TXA-44 checks of report delivery in the reference client: every eligible
capture returns the exact token of its own transaction.  A role without
arm(text, text) stays with take (T37).  A role without capabilities() keeps
report delivery, because the client negotiates with negotiate()."""

from contextlib import ExitStack
from dataclasses import asdict

from capture_oracle import FLUSH_SQL, INSERT_SQL, Lab, query, require, value
from lineage import parse_exact_token

NO_TOKEN = "UNAVAILABLE:NO_TOKEN"


def events(session, phase):
    return [event for event in session.trace if event["phase"] == phase]


def report(fixture, cycles):
    writer = fixture.init_writer("writer")
    authority = fixture.authority(writer, [])
    fixture.declare(authority, writer, [])
    delivered(fixture, writer, cycles)
    take_only(fixture, writer)
    report_without_capabilities(fixture, writer)


def delivered(fixture, writer, cycles):
    lab = Lab(fixture.evidence, writer.data, writer.port, writer.db)
    attempts = []
    with lab.connect() as oracle, ExitStack() as stack:
        first = value(oracle, INSERT_SQL)
        sessions = [stack.enter_context(fixture.client.open(writer=True)) for _ in range(4)]
        require(len({session._identity[2] for session in sessions}) == 4,
                "writer sessions were not independent")
        for index in range(cycles):
            client = sessions[index % len(sessions)]
            attempt = lab.attempt(client._connection, "TXA44-report-client", f"report-{index:04}")
            answer = client.capture(attempt.request, attempt.operation, delivery="report")
            if answer.outcome != "EXACT":
                fixture.trace("TXA44-report-client-failure", client)
            require(answer.outcome == "EXACT",
                    f"report capture refused {attempt.request}: {answer.outcome}")
            reported = events(client, "reported")[-1]
            require(reported["request"] == attempt.request, "the report belongs to another capture")
            attempt.arm, attempt.write = "ARMED:" + reported["sequence"], "CAPTURED"
            attempt.token, attempt.top = answer.token, parse_exact_token(answer.token).xid
            attempt.flush = value(oracle, FLUSH_SQL)
            attempt.second = value(client._connection,
                                   "SELECT txanchor.take_commit_token(%s)", attempt.request)
            require(attempt.second == NO_TOKEN, "a reported token was also taken")
            fixture.evidence.save("report-client", asdict(attempt))
            attempts.append(attempt)
        for session in sessions:
            negotiated = events(session, "negotiated")
            numbers = [int(event["sequence"]) for event in events(session, "reported")]
            # Every cycle says what its negotiation result offered.
            require(len(negotiated) == len(numbers) and all(event["report"] is True for event in negotiated),
                    f"session negotiated {negotiated}")
            require(not events(session, "before_take"), "a report session fell back to take")
            require(numbers == list(range(numbers[0], numbers[0] + len(numbers))),
                    "sequence numbers of a session are not consecutive")
        lab.verify(oracle, attempts, first, value(oracle, FLUSH_SQL))
    fixture.evidence.status("TXA44-report-client", exact=len(attempts), sessions=len(sessions))


def take_only(fixture, writer):
    """T37: without EXECUTE on arm(text, text) negotiation answers false, and
    the reference client captures with take."""
    with writer.connection() as conn:
        query(conn, "REVOKE EXECUTE ON FUNCTION txanchor.arm(text, text) FROM txanchor_client")
    try:
        with fixture.client.open(writer=True) as session:
            result = session.capture("report-take-only", "op-report-take-only", delivery="report")
            fixture.trace("TXA44-take-only", session)
            negotiated = events(session, "negotiated")
            took = events(session, "before_take")
            reported = events(session, "reported")
    finally:
        with writer.connection() as conn:
            query(conn, "GRANT EXECUTE ON FUNCTION txanchor.arm(text, text) TO txanchor_client")
    require(result.outcome == "EXACT", f"take-only capture refused: {result.outcome}")
    require(len(negotiated) == 1 and negotiated[0]["allowed"] is False and
            negotiated[0]["report"] is False and "token-report" in negotiated[0]["capabilities"],
            f"take-only role negotiated {negotiated}")
    require(len(took) == 1 and not reported, "take-only role did not stay with take")
    fixture.evidence.status("TXA44-take-only", outcome=result.outcome)


def report_without_capabilities(fixture, writer):
    """T37: a role without EXECUTE on capabilities(), as one provisioned before
    0.5.0, still captures with report delivery: the capability word comes from
    the negotiation of the session."""
    with writer.connection() as conn:
        query(conn, "REVOKE EXECUTE ON FUNCTION txanchor.capabilities() FROM txanchor_client")
    try:
        with fixture.client.open(writer=True) as session:
            result = session.capture("report-no-capabilities", "op-report-no-capabilities",
                                     delivery="report")
            fixture.trace("TXA44-no-capabilities", session)
            negotiated = events(session, "negotiated")
            took = events(session, "before_take")
            reported = events(session, "reported")
    finally:
        with writer.connection() as conn:
            query(conn, "GRANT EXECUTE ON FUNCTION txanchor.capabilities() TO txanchor_client")
    require(result.outcome == "EXACT", f"capture without capabilities() refused: {result.outcome}")
    require(len(negotiated) == 1 and negotiated[0]["report"] is True,
            f"role without capabilities() negotiated {negotiated}")
    require(len(reported) == 1 and not took, "role without capabilities() did not keep report delivery")
    fixture.evidence.status("TXA44-no-capabilities", outcome=result.outcome)
