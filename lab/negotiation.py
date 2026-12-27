"""Contract negotiation of the laboratory client (experimental).

One statement calls txanchor.negotiate() and returns the server's answer with
the session user, the current user and the privileges of the calls that a
cycle makes.  The client sends it standalone, outside a transaction block and
with the simple query protocol, before the first statement of the protocol.
The statement is also the step that loads the library on the backend.

A result is valid only for the backend incarnation that returned it and for
the session user and the current user that asked.  Everything that the client
does not know fails closed with UNSUPPORTED and a reason; no value of the
server passes through into a result, except a reason of the closed list and
an SQLSTATE.
"""

import json
import re
from dataclasses import dataclass

from direct_authority import Refusal

# The contract identifier and the arming mode that this client implements.
CONTRACT = "txa-physical/1"
ARMING_MODE = "explicit"
READY = "ready"
# The closed list of state reasons of contract major 1.
REASONS = ("SERVER_VERSION_UNQUALIFIED", "BACKEND_INCARNATION_UNAVAILABLE", "PROTOCOL_UNPROVED")
# The states that an answer without an incarnation can have.  The server gives
# null exactly when it could not draw its random value, and it reports
# SERVER_VERSION_UNQUALIFIED before BACKEND_INCARNATION_UNAVAILABLE.
WITHOUT_INCARNATION = frozenset({"SERVER_VERSION_UNQUALIFIED", "BACKEND_INCARNATION_UNAVAILABLE"})
# The longest answer that the client accepts, in bytes.
LIMIT = 8192
# The calls whose privilege a cycle needs.  The identity statement of every
# cycle calls validate.
READ_CALLS = frozenset({"validate"})
WRITE_CALLS = frozenset({"validate", "arm", "take"})
PROCEED = "PROCEED"
REPEAT = "REPEAT"

# One evaluation of the function, and the bound applies before the answer is
# sent.  Without parameters: psycopg2 sends the text as it is.  Every function,
# type and operator names its schema, so the statement means the same under
# any search_path.
NEGOTIATE_SQL = f"""
    WITH answer AS MATERIALIZED (SELECT txanchor.negotiate() AS document)
    SELECT CASE WHEN pg_catalog.octet_length(document) OPERATOR(pg_catalog.<=) {LIMIT}
                THEN document END,
           pg_catalog.octet_length(document),
           session_user::pg_catalog.text, current_user::pg_catalog.text,
           pg_catalog.has_function_privilege('txanchor.validate(pg_catalog.text)', 'EXECUTE'),
           pg_catalog.has_function_privilege('txanchor.arm(pg_catalog.text)', 'EXECUTE'),
           pg_catalog.has_function_privilege('txanchor.take_commit_token(pg_catalog.text)', 'EXECUTE')
    FROM answer
"""
# The top-level statement in the simple query protocol that a client sends
# after the answer PROTOCOL_UNPROVED, before it negotiates once more.
REPEAT_SQL = "SELECT 1"

MALFORMED = "UNSUPPORTED:NEGOTIATION_MALFORMED"
SYSTEM = re.compile(r"0|[1-9][0-9]{0,19}")
RANDOM = re.compile(r"[0-9a-f]{32}")
SQLSTATE = re.compile(r"[0-9A-Z]{5}")


@dataclass(frozen=True)
class Incarnation:
    """One backend process of one database of one cluster."""
    system: int
    database: int
    pid: int
    # Microseconds since 2000-01-01 00:00:00 UTC.
    started_us: int
    random: str


@dataclass(frozen=True)
class Negotiation:
    state: str
    capabilities: frozenset
    modes: frozenset
    incarnation: Incarnation | None
    session_user: str
    current_user: str
    privileges: frozenset

    @property
    def kept(self):
        """Whether later cycles on the same backend may rest on this result."""
        return self.state == READY

    @property
    def key(self):
        """What a kept result is valid for."""
        return self.incarnation, self.session_user, self.current_user


def _unique(pairs):
    members = dict(pairs)
    if len(members) != len(pairs):
        raise ValueError("duplicate member")
    return members


def _not_a_number(name):
    raise ValueError(name)


def _integer(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError("integer outside range")
    return value


def _words(value):
    if type(value) is not list or not all(type(word) is str for word in value):
        raise ValueError("not a list of words")
    return frozenset(value)


def _incarnation(value):
    if type(value) is not dict:
        raise ValueError("incarnation is not an object")
    system, random = value["system_identifier"], value["random"]
    if type(system) is not str or not SYSTEM.fullmatch(system) or int(system) >= 2 ** 64:
        raise ValueError("system identifier")
    if type(random) is not str or not RANDOM.fullmatch(random):
        raise ValueError("random value")
    return Incarnation(int(system), _integer(value["database_oid"], 1, 2 ** 32 - 1),
                       _integer(value["backend_pid"], 1, 2 ** 31 - 1),
                       _integer(value["backend_start_us"], -2 ** 63, 2 ** 63 - 1), random)


def parse(row):
    """The result in one row of NEGOTIATE_SQL, or a refusal.

    Members and capability words that the client does not know are ignored,
    and so are the entries of other contract identifiers and the diagnostics.
    The incarnation is null exactly when the server could not draw its random
    value.  The state is then BACKEND_INCARNATION_UNAVAILABLE, or
    SERVER_VERSION_UNQUALIFIED, which the server reports first.  A null with
    another state, a missing member, a member of another type or a member
    given twice makes the answer malformed.
    """
    try:
        document, octets, session_user, current_user, validate, arm, take = row
    except (TypeError, ValueError):
        raise Refusal(MALFORMED) from None
    if document is None and type(octets) is int and octets > LIMIT:
        raise Refusal("UNSUPPORTED:NEGOTIATION_LIMIT")
    if type(document) is not str:
        raise Refusal(MALFORMED)
    if len(document.encode("utf-8", "surrogatepass")) > LIMIT:
        raise Refusal("UNSUPPORTED:NEGOTIATION_LIMIT")
    try:
        answer = json.loads(document, object_pairs_hook=_unique, parse_constant=_not_a_number)
        if type(answer) is not dict or type(answer["contracts"]) is not dict:
            raise ValueError("no contracts")
        if CONTRACT not in answer["contracts"]:
            raise Refusal("UNSUPPORTED:CONTRACT_UNKNOWN")
        contract = answer["contracts"][CONTRACT]
        if type(contract) is not dict or type(contract["state"]) is not str:
            raise ValueError("no state")
        state = contract["state"]
        capabilities, modes = _words(answer["capabilities"]), _words(answer["arming_modes"])
        incarnation = answer["incarnation"]
        if incarnation is not None or state not in WITHOUT_INCARNATION:
            incarnation = _incarnation(incarnation)
        for user in (session_user, current_user):
            if type(user) is not str or not user:
                raise ValueError("no user")
    except (ValueError, KeyError, RecursionError):
        raise Refusal(MALFORMED) from None
    privileges = frozenset(name for name, held in (("validate", validate), ("arm", arm), ("take", take))
                           if held is True)
    return Negotiation(state, capabilities, modes, incarnation, session_user, current_user, privileges)


def decide(result, *, write, required=(), repeated=False):
    """PROCEED, REPEAT or the refusal of a cycle that would rest on a result.

    REPEAT asks for REPEAT_SQL and one more negotiation; repeated says that
    this answer is the one after it.  PROTOCOL_UNPROVED concerns only a cycle
    that arms.  required names the capability words that the request needs.
    """
    state = result.state
    if state != READY:
        if state not in REASONS:
            return "UNSUPPORTED:STATE_UNKNOWN"
        if state != "PROTOCOL_UNPROVED":
            return "UNSUPPORTED:" + state
        if write:
            return "UNSUPPORTED:" + state if repeated else REPEAT
    if write and ARMING_MODE not in result.modes:
        return "UNSUPPORTED:ARMING_MODE"
    if not result.capabilities.issuperset(required):
        return "UNSUPPORTED:CAPABILITY_MISSING"
    if not result.privileges.issuperset(WRITE_CALLS if write else READ_CALLS):
        return "UNSUPPORTED:PRIVILEGE_MISSING"
    return PROCEED


def error_outcome(sqlstate):
    """The outcome of a negotiation statement that failed with this SQLSTATE.

    A cancel and a lost connection keep the codes that they have in a read
    cycle.  Every other error, such as a missing function, schema, privilege
    or library file, is UNSUPPORTED with the SQLSTATE as the reason.
    """
    if sqlstate is None:
        return "TOPOLOGY_CHANGED"
    if type(sqlstate) is not str or not SQLSTATE.fullmatch(sqlstate):
        return "UNSUPPORTED:SQLSTATE_UNKNOWN"
    if sqlstate == "57014":
        return "CANCELLED"
    if sqlstate.startswith("08") or sqlstate in {"57P01", "57P02", "40001"}:
        return "TOPOLOGY_CHANGED"
    return "UNSUPPORTED:" + sqlstate


def ends_kept_result(reply):
    """Whether a reply of arm or an outcome of validate ends a kept result.

    It does when it refuses with a reason of the closed list.  validate
    refuses on a release that the library is not qualified for with
    UNSUPPORTED and no reason, which counts as well.
    """
    if type(reply) is not str:
        return False
    code, _, reason = reply.partition(":")
    return code == "UNSUPPORTED" and (not reason or reason in REASONS)
