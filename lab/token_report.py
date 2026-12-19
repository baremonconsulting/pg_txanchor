"""Client rules of report delivery: the outcome of a transaction armed with
arm(request_id, 'report') arrives as the reported parameter
pg_txanchor.commit_token with the ReadyForQuery that follows its COMMIT."""

import re

PARAMETER = "pg_txanchor.commit_token"
# Rule 1: outside a transaction, before the first use.  The statement also
# loads the library, so the arm that follows is not a late load.
NEGOTIATE_SQL = """
    SELECT txanchor.capabilities(),
           pg_catalog.has_function_privilege(
               pg_catalog.to_regprocedure('txanchor.arm(text, text)'), 'EXECUTE')
"""
ARM_SQL = "SELECT txanchor.arm(%s, 'report')"
ARMED = re.compile(r"ARMED:(0|[1-9][0-9]*)")


def report_supported(capabilities, allowed):
    """Rule 1: use report delivery only with the capability word token-report
    and the privilege to execute arm(text, text); otherwise stay with take."""
    return isinstance(capabilities, str) and "token-report" in capabilities.split() and allowed is True


def negotiation_refused(sqlstate):
    """Rule 1: a negotiation that fails for want of EXECUTE on capabilities()
    (42501) or because the session still runs a library without the function
    (42883) offers no token report either; any other error stays an error."""
    return sqlstate in ("42501", "42883")


def armed_sequence(reply):
    """Rule 2: the sequence number, as the string the server sent, of an arm
    that returned exactly ARMED:<seq>; None means the transaction is not armed."""
    match = ARMED.fullmatch(reply) if isinstance(reply, str) else None
    return match[1] if match else None


def reported_outcome(value, sequence, request):
    """Rule 4: the outcome carried by value R1:<seq>:<request ID>:<outcome> when
    its sequence number and request ID equal the client's own byte for byte, or
    None for no token: an empty value, another arm's value, or none at all.
    The sequence number stays a string; as a float, neighbours above 2^53 would
    be one number."""
    if not isinstance(value, str) or sequence is None:
        return None
    fields = value.split(":", 3)
    if len(fields) != 4 or fields[0] != "R1" or fields[1] != sequence or fields[2] != request:
        return None
    return fields[3]
