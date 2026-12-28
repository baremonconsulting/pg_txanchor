#!/usr/bin/env python3
"""Run the laboratory client against a server of a release that the build is not qualified for.

lab/verify_unqualified_server.sh starts the server and calls this check twice: with the
library preloaded, and after a restart without preload, where the negotiation statement
itself loads the library.  The first call gives the server a certificate and a client role
with the grants of a writer and of a reader, and declares the server as the writer and as a
reader.  Each call opens one writer session and one reader session.

The check passes when both sessions are refused with UNSUPPORTED:SERVER_VERSION_UNQUALIFIED
and the server logged two statements for each of them: the settings of the session, which call
nothing of the extension, and the negotiation.  A session then reached neither its identity
statement, which calls validate, nor arm.
"""

import argparse
import json
import os
import secrets
import shutil
import subprocess
import time
from pathlib import Path

from capture_boundaries import configure
from capture_oracle import connect, query, require, value
from contract_sql import NEGOTIATE_SQL, SESSION_SQL
from direct_authority import AuthorityFile
from direct_client import DirectClient
from outcomes import Refusal
from protected_cycle import StatementFailed
from request_bounds import Deadline
from statement_log import statements

ROLE = "txa60_client"
HOST = "unqualified.txa60.invalid"
REFUSED = "UNSUPPORTED:SERVER_VERSION_UNQUALIFIED"
SESSION, NEGOTIATE = (" ".join(sql.split()) for sql in (SESSION_SQL, NEGOTIATE_SQL))
SESSION_S = 60


def driver_error(refusal):
    """The driver's error behind a refusal, or None.  The refusal itself keeps only the SQLSTATE."""
    cause = refusal.__cause__
    return cause.__cause__ if isinstance(cause, StatementFailed) else cause


def judge(kind, outcome, sent, cause=None, want=REFUSED):
    """One session: refused by its negotiation, before any other statement of the protocol."""
    require(outcome == want, f"{kind} session: expected {want}, got {outcome}" +
            (f" ({str(cause).strip()})" if cause else ""))
    require(sent == [SESSION, NEGOTIATE],
            f"{kind} session: sent {len(sent)} statement(s), expected its settings and its negotiation")


def prepare(args):
    """Give the server a certificate, the client role and the operator's declaration."""
    openssl = shutil.which("openssl")
    require(openssl is not None, "openssl is required for the server certificate")
    bindir = Path(subprocess.check_output([args.pg_config, "--bindir"], text=True).strip())
    args.root.mkdir(mode=0o700)
    tls, operator = args.root / "tls", args.root / "operator"
    tls.mkdir(mode=0o700)
    operator.mkdir(mode=0o700)
    subprocess.run([openssl, "req", "-new", "-x509", "-nodes", "-days", "2", "-newkey", "ec",
                    "-pkeyopt", "ec_paramgen_curve:prime256v1", "-subj", f"/CN={HOST}",
                    "-addext", f"subjectAltName=DNS:{HOST}", "-keyout", tls / "key.pem",
                    "-out", tls / "cert.pem"], check=True, capture_output=True, timeout=60)
    (tls / "key.pem").chmod(0o600)
    auth = args.data / "pg_hba.conf"
    auth.write_text(f"hostssl all {ROLE} 127.0.0.1/32 scram-sha-256\n"
                    f"hostnossl all {ROLE} 127.0.0.1/32 reject\n" + auth.read_text())
    configure(args.data, ssl="on", ssl_cert_file=str(tls / "cert.pem"), ssl_key_file=str(tls / "key.pem"),
              password_encryption="scram-sha-256")
    subprocess.run([bindir / "pg_ctl", "-D", args.data, "reload"], check=True, capture_output=True, timeout=60)
    passphrase = secrets.token_hex(24)
    with connect(args.port, args.database, "txa60-unqualified") as conn:
        stop = time.monotonic() + 30
        while value(conn, "SHOW ssl") != "on":
            require(time.monotonic() < stop, "the server did not enable TLS")
            time.sleep(0.1)
        query(conn, f"CREATE ROLE {ROLE} LOGIN PASSWORD %s", passphrase)
        query(conn, f"GRANT USAGE ON SCHEMA txanchor TO {ROLE}")
        query(conn, f"""
            GRANT EXECUTE ON FUNCTION txanchor.negotiate(), txanchor.validate(text), txanchor.arm(text),
                txanchor.take_commit_token(text) TO {ROLE}
        """)
        # Only the sessions of the client log their statements.
        query(conn, f"ALTER ROLE {ROLE} SET log_statement = 'all'")
        system = int(value(conn, "SELECT system_identifier FROM pg_catalog.pg_control_system()"))
        database = value(conn, "SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()")
        require(value(conn, "SELECT timeline_id FROM pg_catalog.pg_control_checkpoint()") == 1,
                "the check expects a server on its first timeline")
    endpoint = dict(route="direct", host=HOST, address="127.0.0.1", port=args.port, ca=str(tls / "cert.pem"))
    document = dict(format=1, system=system, database=args.database, database_oid=database, timeline=1,
                    history="", writer="writer", readers=["reader"],
                    endpoints=dict(writer=endpoint, reader=endpoint))
    # The client trusts only a declaration that nobody but its owner can write.
    for path, text in ((operator / "authority.json", json.dumps(document, sort_keys=True) + "\n"),
                       (args.root / "client.passfile", f"*:*:*:{ROLE}:{passphrase}\n")):
        with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w", encoding="utf-8") as stream:
            stream.write(text)


def sessions(args):
    """Open a writer and a reader session; yield how each ended, what the server logged for it,
    and the error behind a refusal."""
    client = DirectClient(AuthorityFile(args.root / "operator" / "authority.json", operator_uid=os.getuid()),
                          user=ROLE, passfile=args.root / "client.passfile")
    for kind, label, writer in (("writer", None, True), ("reader", "reader", False)):
        offset = args.log.stat().st_size
        try:
            with client.open(label, writer=writer, deadline=Deadline(SESSION_S)):
                outcome, cause = None, None
        except Refusal as refusal:
            outcome, cause = refusal.outcome, driver_error(refusal)
        with args.log.open("rb") as log:
            log.seek(offset)
            sent = [sql for _, sql in statements(log.read().decode("utf-8", "replace"))]
        yield kind, outcome, sent, cause


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-config", type=Path, required=True, help="pg_config of the unqualified server")
    parser.add_argument("--data", type=Path, required=True, help="data directory of the running server")
    parser.add_argument("--log", type=Path, required=True, help="log file of the running server")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--database", required=True, help="database with the extension at its default version")
    parser.add_argument("--root", type=Path, required=True, help="directory of this check, made by its first call")
    parser.add_argument("--phase", required=True, help="name of this call in the result")
    args = parser.parse_args()
    require(args.root.is_absolute(), "the directory of the check must be an absolute path")
    if not args.root.exists():
        prepare(args)
    outcomes = []
    for kind, outcome, sent, cause in sessions(args):
        judge(kind, outcome, sent, cause)
        outcomes.append(f"{kind} {outcome}")
        with (args.root / "sessions.jsonl").open("a", encoding="utf-8") as out:
            out.write(json.dumps(dict(phase=args.phase, session=kind, outcome=outcome, statements=sent),
                                 sort_keys=True) + "\n")
    print(f"laboratory client ({args.phase}): {', '.join(outcomes)}; "
          "each session sent its settings and the negotiation statement, and nothing else")


if __name__ == "__main__":
    main()
