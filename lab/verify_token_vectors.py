#!/usr/bin/env python3
"""Check shared TXA v2 vectors with the C formatter and a disposable writer.

All tokens in the fixture use synthetic identities. The writer is used only
for read-only validation and must have a different system identifier.
"""

import argparse
import json
import shlex
import subprocess
from hashlib import sha256
from pathlib import Path

import negotiation
from token_report import report_supported


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "test/data/token_vectors_v2.json"
# What the server advertises in words, for applications that ask it without negotiate().
CAPABILITIES_SQL = """
    SELECT txanchor.capabilities(),
           pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('txanchor.arm(text, text)'), 'EXECUTE')
"""


def load_vectors():
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    if fixture["schema_version"] != 1 or fixture["token_format"] != "TXA v2 exact":
        raise ValueError("unsupported token vector schema")
    return fixture


def negotiation_row(vector):
    """The row of the negotiation statement that a negotiation vector stands for."""
    document, privileges = vector["document"], vector["privileges"]
    if "octets" in vector:
        octets = vector["octets"]
    else:
        octets = None if document is None else len(document.encode("utf-8"))
    return (document, octets, vector.get("session_user", "txa_writer"),
            vector.get("current_user", "txa_writer"),
            privileges["validate"], privileges["arm"], privileges["take"], privileges.get("report", False))


def formatter_initializers(vectors):
    """Translate the canonical fixture fields to constant C test initializers."""
    rows = []
    for vector in vectors:
        if not vector["canonical"]:
            continue
        fields = vector["parsed"]
        rows.append(
            "    { " + json.dumps(vector["name"]) + ",\n"
            f"      UINT64CONST({int(fields['system'])}), {int(fields['database'])}U, "
            f"{int(fields['timeline'])}U, UINT64CONST({int(fields['xid'])}),\n"
            f"      UINT64CONST({int(fields['start'])}), UINT64CONST({int(fields['end'])}), "
            f"INT64CONST({int(fields['commit_time_us'])}),\n"
            f"      {json.dumps(fields['ancestry'])}, {json.dumps(fields['request'])},\n"
            f"      {json.dumps(vector['token'])} }},"
        )
    if not rows:
        raise ValueError("no canonical formatter vectors")
    return "\n".join(rows) + "\n"


def pg_config(config, option):
    return subprocess.check_output([config, option], text=True).strip()


def verify_formatter(config, build_dir, vectors):
    build_dir.mkdir(exist_ok=True)
    (build_dir / "token_format_vectors.inc").write_text(
        formatter_initializers(vectors), encoding="ascii")
    executable = build_dir / "token_vectors"
    command = [
        *shlex.split(pg_config(config, "--cc")),
        *shlex.split(pg_config(config, "--cppflags")),
        *shlex.split(pg_config(config, "--cflags")),
        "-DFRONTEND", f"-I{pg_config(config, '--includedir-server')}",
        f"-I{ROOT / 'src'}", f"-I{build_dir}",
        str(ROOT / "test/token_vectors.c"), "-o", str(executable),
        f"-L{pg_config(config, '--libdir')}",
        *shlex.split(pg_config(config, "--ldflags")),
        *shlex.split(pg_config(config, "--libs")),
    ]
    subprocess.run(command, check=True)
    subprocess.run([executable], check=True)


def verify_validator(root, port, fixture):
    import psycopg2

    connection = psycopg2.connect(host="127.0.0.1", port=port,
                                  dbname="txanchor_lab", connect_timeout=5,
                                  options="-c statement_timeout=5000")
    try:
        connection.set_session(readonly=True)
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT current_setting('data_directory'), pg_is_in_recovery(),
                       current_setting('server_version_num'), system_identifier
                FROM pg_control_system()
            """)
            directory, recovery, version, system = cursor.fetchone()
            if (Path(directory).resolve() != (root / "primary").resolve()
                    or recovery or version != "190000"):
                raise RuntimeError("expected the PostgreSQL 19.0 lab writer")
            system = int(system) % (2**64)

            # Refuse to submit any fixture referring to this server's identity.
            for vector in fixture["tokens"]:
                fields = vector["token"].split(":", 4)
                if len(fields) > 3 and fields[3].isascii() and fields[3].isdigit():
                    if int(fields[3]) == system:
                        raise RuntimeError("fixture identity must be foreign to the lab")

            for vector in fixture["tokens"]:
                cursor.execute("SELECT outcome FROM txanchor.validate(%s)", (vector["token"],))
                outcome, = cursor.fetchone()
                if outcome != vector["validator"]:
                    raise AssertionError(f"{vector['name']}: {outcome}, expected {vector['validator']}")

            current = next(case for case in fixture["capabilities"] if case["name"] == "current")
            cursor.execute(CAPABILITIES_SQL)
            advertised, allowed = cursor.fetchone()
            if (advertised, allowed) != (current["advertised"], current["allowed"]):
                raise AssertionError("current capability negotiation differs from the fixture")
            if report_supported(advertised, allowed) != current["report"]:
                raise AssertionError("current report capability differs from the fixture")

            # The answer of this backend has its own incarnation; the rest is the fixture's.
            current = next(case for case in fixture["negotiation"] if case["name"] == "current")
            expected = negotiation.parse(negotiation_row(current))
            cursor.execute(negotiation.NEGOTIATE_SQL)
            live = negotiation.parse(cursor.fetchone())
            if ((live.state, live.capabilities, live.modes, live.privileges) !=
                    (expected.state, expected.capabilities, expected.modes, expected.privileges) or
                    negotiation.decide(live, write=True) != current["write"]):
                raise AssertionError("current contract negotiation differs from the fixture")
    finally:
        connection.close()

    print(f"PASS: {len(fixture['tokens'])} validator vectors, current capability negotiation "
          "and current contract negotiation")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="existing disposable lab root")
    args = parser.parse_args()
    root = args.root.resolve(strict=True)
    config = dict(line.split("=", 1) for line in (root / "lab.conf").read_text().splitlines())
    fixture = load_vectors()
    print(f"Fixture SHA-256: {sha256(FIXTURE.read_bytes()).hexdigest()}", flush=True)
    verify_formatter(config["pg_config"], root / "token-vectors-build", fixture["tokens"])
    verify_validator(root, int(config["primary_port"]), fixture)


if __name__ == "__main__":
    main()
