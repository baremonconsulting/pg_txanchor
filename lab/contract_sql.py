"""The statements of the client contract, in one place.

Every function, type and operator names its schema, so no statement depends on search_path.  A
statement whose answer enters a decision returns the document of txanchor.negotiate() with it: the
document names the backend incarnation that gave the answer.  The client reads the document with the
strict parser of negotiation.py; taking single members out of it in SQL would cost more.

None of these statements runs inside an armed transaction except ARM, TRANSACTION_ID and the
workload's write: any other planned statement there makes the transaction ineligible for a token."""

NEGOTIATION_LIMIT = 8192

_REPORT_ARM = ("pg_catalog.has_function_privilege("
               "pg_catalog.to_regprocedure('txanchor.arm(pg_catalog.text, pg_catalog.text)'), 'EXECUTE')")

# The longest WAIT ends by its own timeout before the server's statement_timeout can end it.
MAX_WAIT_MS = 60000
STATEMENT_TIMEOUT_S = 65

# How soon the server notices that the client of a running statement has gone.
CONNECTION_CHECK_MS = 500

# The first statement of a transport session sets the state that the cycles need, because an
# intermediary may drop a startup parameter.  Three settings can only be such parameters, see
# startup_options and the encoding of the connection: psycopg2 would send a statement of its own before
# this one, and a standby may refuse this one.  With pg_catalog alone in the path, the temporary schema
# would come before it for types and relations.  A client that shuts its socket down at a deadline
# leaves its backend running; with the connection check the server ends a statement of such a backend,
# and a lock that it waits for or holds.  A COMMIT that waits for a synchronous standby is not ended by
# it.
SESSION_SQL = f"""
    SELECT pg_catalog.set_config('search_path', 'pg_catalog, pg_temp', false),
           pg_catalog.set_config('statement_timeout', '{STATEMENT_TIMEOUT_S}s', false),
           pg_catalog.set_config('client_min_messages', 'warning', false),
           pg_catalog.set_config('client_connection_check_interval', '{CONNECTION_CHECK_MS}ms', false)
"""


def startup_options(statement_timeout_s, *, isolation):
    """The `options` that a connection starts with, for what a statement would set too late.

    The first statement already has the limits that it sets for the later ones, and so has the statement
    of a connection that only asks for a cancel.  With ISO dates psycopg2 has no reason to send SET
    datestyle before that.  A standby refuses every statement of a login whose default is serializable;
    with `isolation` the session does not take that default.  A writer keeps it, because it is the
    isolation of its own transactions."""
    settings = dict(datestyle="ISO", statement_timeout=f"{statement_timeout_s:g}s",
                    client_connection_check_interval=f"{CONNECTION_CHECK_MS}ms")
    if isolation:
        settings["default_transaction_isolation"] = r"read\ committed"
    return " ".join(f"-c {name}={value}" for name, value in settings.items())


# The first statement of the protocol: alone, outside a transaction block, in the simple query
# protocol.  It also loads the library.  One evaluation of the function, and the bound applies before
# the answer is sent.  Without parameters: psycopg2 sends the text as it is.
NEGOTIATE_SQL = f"""
    WITH answer AS MATERIALIZED (SELECT txanchor.negotiate() AS document)
    SELECT CASE WHEN pg_catalog.octet_length(document) OPERATOR(pg_catalog.<=) {NEGOTIATION_LIMIT}
                THEN document END,
           pg_catalog.octet_length(document),
           session_user::pg_catalog.text, current_user::pg_catalog.text,
           pg_catalog.has_function_privilege('txanchor.validate(pg_catalog.text)', 'EXECUTE'),
           pg_catalog.has_function_privilege('txanchor.arm(pg_catalog.text)', 'EXECUTE'),
           pg_catalog.has_function_privilege('txanchor.take_commit_token(pg_catalog.text)', 'EXECUTE'),
           {_REPORT_ARM}
    FROM answer
"""
# The top-level statement in the simple query protocol that a client sends after the answer
# PROTOCOL_UNPROVED, before it negotiates once more.
REPEAT_SQL = "SELECT 1"

IDENTITY_FIELDS = "system_identifier, database_oid, backend_pid, backend_start, in_recovery"
# Who the backend is, as validate reports it in every observation.
IDENTITY_SQL = f"""
    SELECT txanchor.negotiate(), {IDENTITY_FIELDS} FROM txanchor.validate(NULL::pg_catalog.text)
"""
OBSERVE_SQL = f"""
    SELECT txanchor.negotiate(), {IDENTITY_FIELDS},
           outcome, completed_lsn::pg_catalog.text, completed_timeline,
           started_lsn::pg_catalog.text, started_timeline, history_timeline, history_text
    FROM txanchor.validate(%s::pg_catalog.text)
"""
WAIT_SQL = "WAIT FOR LSN %s WITH (MODE 'standby_replay', TIMEOUT %s, NO_THROW)"
BEGIN_READ = {
    "read committed": "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY",
    "repeatable read": "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
}

BEGIN_SQL = "BEGIN"
ARM_SQL = "SELECT txanchor.arm(%s)"
REPORT_ARM_SQL = "SELECT txanchor.arm(%s, 'report')"
TRANSACTION_ID_SQL = "SELECT pg_catalog.pg_current_xact_id_if_assigned()"
COMMIT_SQL = "COMMIT"
TAKE_SQL = "SELECT txanchor.take_commit_token(%s)"

# The row's backend_start keeps a recycled process ID of another session out of reach.  It is passed as
# text: a driver would write its own, unqualified type name after a timestamp.
CANCEL_SQL = """
    SELECT pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_stat_activity
    WHERE pid OPERATOR(pg_catalog.=) %s AND backend_start OPERATOR(pg_catalog.=) %s::pg_catalog.timestamptz
"""


# Whether the role holds a call of the write protocol.  A function that does not exist is not held.
WRITE_CALL_HELD = " OR ".join(
    f"coalesce(pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('txanchor.{call}'), 'EXECUTE'), false)"
    for call in ("arm(pg_catalog.text)", "arm(pg_catalog.text, pg_catalog.text)",
                 "take_commit_token(pg_catalog.text)",
                 "capture_write(pg_catalog.text, pg_catalog.text, pg_catalog.text)"))
RECEIPT_WRITE_HELD = ("coalesce(pg_catalog.has_function_privilege(pg_catalog.to_regprocedure("
                      "'txanchor.capture_write(pg_catalog.text, pg_catalog.text, pg_catalog.text)'), "
                      "'EXECUTE'), false)")
RECEIPT_READ_HELD = ("coalesce(pg_catalog.has_any_column_privilege("
                     "pg_catalog.to_regclass('txanchor.capture_receipts'), 'SELECT'), false)")


def held_on(table, privileges):
    """An expression over the privileges of a table, for a role that may not even use its schema: the
    server raises an error there, and such a role holds nothing on the table."""
    schema, _, _ = table.partition(".")
    return f"CASE WHEN pg_catalog.has_schema_privilege('{schema}', 'USAGE') THEN {privileges} ELSE false END"


def table_write_held(table):
    """Whether the role may change rows of a table: any one of the listed privileges counts."""
    return held_on(table, f"(pg_catalog.has_any_column_privilege('{table}', 'INSERT, UPDATE') OR "
                          f"pg_catalog.has_table_privilege('{table}', 'DELETE, TRUNCATE'))")


def role_sql(forbidden, needed):
    """What the role of a session holds: the incarnation, the users that ask, any forbidden privilege,
    every needed one."""
    return (f"SELECT txanchor.negotiate(), session_user::pg_catalog.text, current_user::pg_catalog.text, "
            f"({forbidden}), ({needed})")
