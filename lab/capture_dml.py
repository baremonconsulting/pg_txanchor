"""Prove the B4 application DML scope using committed data and decoded WAL."""

import argparse
import io
import os
import re
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass

import psycopg2
from psycopg2 import sql

from capture_matrix import DURABILITY, NO_WRITE, UNSUPPORTED
from capture_oracle import (
    EXACT, FLUSH_SQL, INSERT_SQL, LOW_XID, NO_TOKEN, Evidence, connect, insert_record_end, lsn, main_lab,
    need_oracle, query, require, settle_catalogs, value, xid,
)
from lineage import TokenError, parse_exact_token


@dataclass(frozen=True)
class Effect:
    kind: str
    key: int
    operation: str
    ctid: str


HEAP_EFFECTS = {"INSERT": "insert", "UPDATE": "update", "HOT_UPDATE": "update", "DELETE": "delete"}
SUBXACT_IDS = re.compile(r"; subxacts:((?: [0-9]+)+)")
TUPLE_ID = re.compile(r"\(([0-9]+),([0-9]+)\)")


def wal_blocks(observer, start, end, relation):
    return query(observer, """
        SELECT start_lsn::text, end_lsn::text, xid::text::bigint, record_type,
               relblocknumber, description
        FROM public.pg_get_wal_block_info(%s, %s, false)
        WHERE resource_manager = 'Heap' AND relfilenode = %s
          AND reldatabase = (SELECT oid FROM pg_database WHERE datname=current_database())
          AND relforknumber = 0 AND block_id = 0
    """, start, end, relation)


def prove_effects(lab, observer, attempts, effects, start, end, relation):
    inspected = lab.verify(observer, attempts, start, end)
    commits = {r[2]: r for r in inspected if r[4] == "COMMIT"}
    entries = defaultdict(list)
    for begin, finish, owner, record_type, block, description in wal_blocks(
        observer, start, end, relation,
    ):
        kind = HEAP_EFFECTS.get(record_type.split("+")[0])
        if kind is not None:
            marker = "new_off" if kind == "update" else "off"
            offset = re.search(rf"\b{marker}: ([0-9]+)", description)
            need_oracle(offset is not None, f"unreadable heap offset in {record_type}: {description}")
            entries[owner].append((kind, f"({block},{offset[1]})", begin, finish, owner))

    for attempt in attempts:
        commit = commits[attempt.top & LOW_XID]
        children = SUBXACT_IDS.search(commit[6])
        owners = [commit[2], *(map(int, children[1].split()) if children else ())]
        eligible = [entry for owner in owners for entry in entries.get(owner, ())]
        observed = []
        for effect in effects[attempt.request]:
            hits = [record for record in eligible if record[:2] == (effect.kind, effect.ctid)]
            need_oracle(len(hits) == 1, f"{attempt.request} has {len(hits)} WAL matches for {effect}")
            observed.append(dict(effect=asdict(effect), heap_wal=hits[0]))
        need_oracle(len(eligible) == len(observed), f"{attempt.request} has unmatched heap WAL")
        lab.evidence.save("application-oracle", dict(
            request=attempt.request, xid8=attempt.top, commit_start=commit[0], commit_end=commit[1],
            relation=relation, timeline=lab.timeline, system=lab.system, effects=observed))


def fixture_schema(lab, suffix):
    schema = re.sub(r"[^a-zA-Z0-9_]", "_", f"b4_{lab.run_id}_{suffix}")
    with lab.connect() as control:
        query(control, sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    return schema


def use_schema(conn, schema):
    query(conn, sql.SQL("SET search_path TO {}, pg_catalog, public").format(sql.Identifier(schema)))


def bulk(lab, clients, iterations):
    require(clients >= 32 and clients * iterations >= 10_000,
            "G1-C1 requires at least 32 concurrent sessions and 10,000 eligible commits")
    count = clients * iterations
    ready = threading.Barrier(clients, timeout=60)
    schema = fixture_schema(lab, "bulk")
    with lab.connect() as observer:
        use_schema(observer, schema)
        query(observer, """
            CREATE TABLE txa_application_rows (id integer PRIMARY KEY, op text NOT NULL)
                WITH (autovacuum_enabled = false)
        """)
        query(observer, """
            INSERT INTO txa_application_rows
            SELECT 3 * g + v, CASE v WHEN 1 THEN 'before-' ELSE 'delete-' END || (3 * g + v)
            FROM generate_series(0, %s) AS g CROSS JOIN (VALUES (1), (2)) AS seed(v)
        """, count - 1)
        preimage = {key: (op, tid) for key, op, tid in query(
            observer, "SELECT id, op, ctid::text FROM txa_application_rows",
        )}
        require(len(preimage) == 2 * count, "incorrect application preimage count")
        settle_catalogs(observer)
        relation = value(observer, "SELECT pg_relation_filenode('txa_application_rows')")
        start = value(observer, INSERT_SQL)

        def worker(client):
            completed = []
            with lab.connect(f"txa2-app-{client}") as writer, lab.connect() as flush_observer:
                lab.warm(writer)
                use_schema(writer, schema)
                ready.wait()
                for i in range(iterations):
                    key = (client * iterations + i) * 3
                    a = lab.attempt(writer, "B4-G1-C1", f"app-{key}", receipt=False)
                    inserted = f"insert-{key}"
                    updated = f"update-{key + 1}"
                    lab.begin(writer, a)
                    i_row, = query(writer, """
                        INSERT INTO txa_application_rows VALUES (%s, %s)
                        RETURNING id, op, ctid::text
                    """, key, inserted)
                    query(writer, "SAVEPOINT app_update")
                    u_row, = query(writer, """
                        UPDATE txa_application_rows SET op = %s WHERE id = %s AND op = %s
                        RETURNING id, op, ctid::text
                    """, updated, key + 1, preimage[key + 1][0])
                    query(writer, "RELEASE SAVEPOINT app_update")
                    query(writer, "SAVEPOINT app_delete")
                    d_row, = query(writer, """
                        DELETE FROM txa_application_rows WHERE id = %s RETURNING id, op, ctid::text
                    """, key + 2)
                    query(writer, "RELEASE SAVEPOINT app_delete")
                    require(i_row[:2] == (key, inserted) and u_row[:2] == (key + 1, updated) and
                            d_row == (key + 2, *preimage[key + 2]), f"unexpected DML values: {a}")
                    require(all(TUPLE_ID.fullmatch(row[2]) for row in (i_row, u_row, d_row)),
                            f"unexpected tuple positions: {a}")
                    a.top = xid(writer)
                    query(writer, "COMMIT")
                    lab.take(writer, flush_observer, a)
                    completed.append((a, [Effect("insert", *i_row), Effect("update", *u_row),
                                          Effect("delete", *d_row)]))
            return completed

        with ThreadPoolExecutor(max_workers=clients) as workers:
            completed = [item for group in workers.map(worker, range(clients)) for item in group]
        end = value(observer, FLUSH_SQL)
        attempts = [a for a, _ in completed]
        effects = {a.request: detail for a, detail in completed}
        require(len(attempts) == count and len(effects) == count, "application attempt count differs")
        require(len({a.pid for a in attempts}) == clients, "unexpected application session count")
        require(all(a.top is not None for a in attempts) and len({a.top for a in attempts}) == count,
                "missing or duplicate application full XID")

        expected = {e.key: (e.operation, e.ctid) for entries in effects.values() for e in entries
                    if e.kind != "delete"}
        actual = {key: (op, tid) for key, op, tid in query(
            observer, "SELECT id, op, ctid::text FROM txa_application_rows",
        )}
        require(actual == expected, "committed application data or delete absence differs")
        prove_effects(lab, observer, attempts, effects, start, end, relation)

    with connect(int(os.environ["STANDBY_PORT"]), lab.database, "txa2-app-replay") as standby:
        use_schema(standby, schema)
        deadline = time.monotonic() + 60
        while not value(standby, """
            SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= %s::pg_lsn
        """, end):
            need_oracle(time.monotonic() < deadline, "application standby failed to replay range")
            time.sleep(0.1)
        replayed = {key: (op, tid) for key, op, tid in query(
            standby, "SELECT id, op, ctid::text FROM txa_application_rows",
        )}
        require(replayed == expected, "replayed application rows differ from the oracle")
        lab.evidence.status("B4-streaming-replay", rows=len(replayed), end=end,
                            replay=value(standby, "SELECT pg_last_wal_replay_lsn()"))
    lab.evidence.status("B4-G1-C1-bulk", eligible=count, sessions=clients, exact=count,
                        inserts=count, updates=count, deletes=count, released_savepoints=2 * count,
                        start=start, end=end, independent_preimages=len(preimage))


def flushed_through(observer, target):
    """Flush through the fixed record-end boundary without a checkpoint."""
    end = value(observer, FLUSH_SQL)
    if lsn(end) < lsn(target):
        status = value(observer, "WAIT FOR LSN %s WITH (MODE 'primary_flush', TIMEOUT '45000ms', NO_THROW)",
                       target)
        need_oracle(status == "success", f"application WAL flush wait returned {status}")
        end = value(observer, FLUSH_SQL)
    need_oracle(lsn(end) >= lsn(target), f"application WAL flush {end} did not reach {target}")
    return end


def retained_outcome(token):
    if isinstance(token, str) and re.fullmatch(r"UNAVAILABLE:[A-Z_]{1,64}", token):
        return token
    try:
        parse_exact_token(token)
    except TokenError:
        return "INVALID_TOKEN"
    return EXACT


def retain_failed_capture(lab, observer, attempt, start, bounds, end):
    """Keep the complete independently decoded interval for a failed check."""
    failure = dict(case=attempt.case, request=attempt.request, expected=attempt.want,
                   observed=retained_outcome(attempt.token), xid8=attempt.top,
                   scan_start=start, flush_target=bounds["flush_target"], scan_end=end,
                   insert_bounds=bounds,
                   flush_before_take=attempt.flush)
    lab.evidence.save("capture-failure", failure)
    if end is None or lsn(end) < lsn(start):
        # The complete requested interval was not independently flushed.
        return
    columns = ("start_lsn", "end_lsn", "xid", "resource_manager", "record_type",
               "record_length", "fpi_length", "block_ref")
    records = []
    if lsn(end) > lsn(start):
        records = query(observer, """
            SELECT start_lsn::text, end_lsn::text, xid::text, resource_manager,
                   record_type, record_length, fpi_length, block_ref
            FROM public.pg_get_wal_records_info(%s, %s)
            ORDER BY start_lsn
        """, start, end)
    lab.evidence.save("capture-failure-wal", dict(
        **failure, records=[dict(zip(columns, row, strict=True)) for row in records]))
    relations = query(observer, """
        SELECT n.nspname, c.relname, pg_catalog.pg_relation_filenode(c.oid)::text
        FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'i', 't', 'm')
    """)
    lab.evidence.save("capture-failure-relations", dict(
        case=attempt.case, request=attempt.request,
        relations=[dict(namespace=n, relation=r, filenode=f) for n, r, f in relations if f]))


def capture(lab, writer, observer, case, suffix, perform, want=EXACT, allowed_error=None):
    """Run a case with independent WAL bounds and consume its outcome twice."""
    insert_start = value(observer, INSERT_SQL)
    start = insert_record_end(insert_start, lab.page_size, lab.segment_size)
    attempt = lab.attempt(writer, case, suffix, want, receipt=False, record=None)
    lab.begin(writer, attempt)
    try:
        perform(attempt)
        attempt.top = xid(writer)
        attempt.record = "COMMIT" if attempt.top is not None else None
        query(writer, "COMMIT")
    except psycopg2.Error as error:
        if allowed_error is None or error.pgcode not in allowed_error:
            raise
        attempt.note = f"SQLSTATE={error.pgcode}"
        attempt.record = "ABORT" if attempt.top is not None else None
        # The server has already aborted. The explicit ROLLBACK clears the
        # pending result before the next standalone token request.
        query(writer, "ROLLBACK")
        attempt.want = NO_TOKEN
    lab.take(writer, observer, attempt)
    bounds = dict(insert_start=insert_start, insert_target=None, flush_target=None)
    end = None
    try:
        insert_end = value(observer, INSERT_SQL)
        bounds["insert_target"] = insert_end
        target = insert_record_end(insert_end, lab.page_size, lab.segment_size)
        bounds["flush_target"] = target
        end = flushed_through(observer, target)
        lab.verify(observer, [attempt], start, end, insert_bounds=bounds)
    except Exception:
        try:
            retain_failed_capture(lab, observer, attempt, start, bounds, end)
        except Exception as error:
            # Diagnostic retention must preserve the original failure.
            print(f"Capture failure WAL unavailable ({type(error).__name__})", file=sys.stderr)
        raise
    return attempt, start, end


def positive(lab, writer, observer, suffix):
    def write(attempt):
        require(query(writer, "INSERT INTO control VALUES (%s)", attempt.operation) == 1,
                f"adjacent control failed: {attempt.request}")

    attempt, _, _ = capture(lab, writer, observer, "B4-adjacent-positive", suffix, write)
    require(value(observer, "SELECT op FROM control WHERE op=%s", attempt.operation) ==
            attempt.operation, "independent adjacent control row missing")


def validate_refusals(lab, writer, observer, cases):
    for suffix, statement, errors in cases:
        if suffix == "ddl":
            settle_catalogs(writer)
        def perform(attempt):
            before = f"before-{attempt.operation}"
            require(query(writer, "INSERT INTO control VALUES (%s)", before) == 1, suffix)
            attempt.top = xid(writer)
            if callable(statement):
                statement()
            else:
                query(writer, statement)

        attempt, _, _ = capture(lab, writer, observer, "B4-refused", suffix, perform,
                                UNSUPPORTED, errors)
        if suffix == "ddl":
            settle_catalogs(writer)
        positive(lab, writer, observer, f"after-{suffix}")
        lab.evidence.status("B4-refused", scope=suffix, request=attempt.request,
                            outcome=attempt.token, note=attempt.note, adjacent_positive=True)


def fixture_controls(lab, writer, observer, schema):
    query(writer, """
        CREATE TABLE control(op text PRIMARY KEY);
        INSERT INTO control VALUES ('conflict');
        CREATE TABLE effects(id integer PRIMARY KEY, label text);
        INSERT INTO effects VALUES (1, 'seed'), (2, 'seed');
        CREATE SEQUENCE side_sequence;
        CREATE TABLE sequence_default(id integer GENERATED BY DEFAULT AS IDENTITY, label text);
        CREATE TABLE remote_heap(label text);
        CREATE TABLE redirected(id integer, label text);
        CREATE RULE redirection AS ON INSERT TO redirected DO INSTEAD
            INSERT INTO effects VALUES (NEW.id, NEW.label);
        CREATE VIEW effects_view AS SELECT * FROM effects;
        CREATE TABLE with_trigger(id integer);
        CREATE FUNCTION trigger_only() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RETURN NEW; END $$;
        CREATE TRIGGER before_insert BEFORE INSERT ON with_trigger
            FOR EACH ROW EXECUTE FUNCTION trigger_only();
        CREATE TABLE by_range(id integer) PARTITION BY RANGE (id);
        CREATE TABLE range_child PARTITION OF by_range FOR VALUES FROM (0) TO (100);
        CREATE TABLE legacy_parent(id integer);
        CREATE TABLE legacy_child() INHERITS (legacy_parent);
        CREATE TEMP TABLE tmp_app(id integer);
        CREATE UNLOGGED TABLE unlogged_app(id integer);
        CREATE MATERIALIZED VIEW app_mv AS SELECT id FROM effects;
        CREATE TABLE ddl_target(id integer);
        CREATE TABLE hidden_write(id integer);
        CREATE FUNCTION volatile_write(value text) RETURNS text LANGUAGE sql VOLATILE
            AS $$ INSERT INTO hidden_write VALUES (1); SELECT value $$;
        CREATE TABLE protected_rls(id integer);
        ALTER TABLE protected_rls ENABLE ROW LEVEL SECURITY;
        CREATE POLICY rls_all ON protected_rls USING (true);
        CREATE DOMAIN app_domain AS text CHECK (VALUE <> '');
        CREATE TABLE domain_target(label app_domain);
        CREATE TABLE check_call(id integer CHECK (id > 0));
        CREATE TABLE generated_value(id integer, derived integer GENERATED ALWAYS AS (id + 1) STORED);
        CREATE TABLE application_toast(id integer PRIMARY KEY, payload text);
        ALTER TABLE application_toast ALTER COLUMN payload SET STORAGE EXTERNAL;
    """)
    toast = value(observer, """
        SELECT reltoastrelid::regclass::text FROM pg_class WHERE oid = 'application_toast'::regclass
    """)
    login = value(writer, "SELECT current_user")
    extension_exists = value(writer, "SELECT EXISTS(SELECT FROM pg_extension WHERE extname='postgres_fdw')")
    if not extension_exists:
        query(writer, "CREATE EXTENSION postgres_fdw")
    server = sql.Identifier(f"{schema}_fdw")
    query(writer, sql.SQL("CREATE SERVER {} FOREIGN DATA WRAPPER postgres_fdw "
                          "OPTIONS (host '127.0.0.1', port {}, dbname {})").format(
                              server, sql.Literal(str(lab.port)), sql.Literal(lab.database)))
    query(writer, sql.SQL("CREATE USER MAPPING FOR CURRENT_USER SERVER {} OPTIONS (user {})").format(
                              server, sql.Literal(login)))
    query(writer, sql.SQL("CREATE FOREIGN TABLE foreign_app(label text) SERVER {} "
                          "OPTIONS (schema_name {}, table_name 'remote_heap')").format(
                              server, sql.Literal(schema)))

    settle_catalogs(writer)

    def copy_from():
        with writer.cursor() as cursor:
            cursor.copy_expert("COPY effects FROM STDIN WITH (FORMAT csv)", io.StringIO("7,copy\n"))

    cases = (
        ("conflict-nothing", "INSERT INTO control VALUES ('conflict') ON CONFLICT DO NOTHING", None),
        ("conflict-update", "INSERT INTO control VALUES ('conflict') ON CONFLICT (op) "
                            "DO UPDATE SET op = excluded.op", None),
        ("merge", "MERGE INTO effects t USING (VALUES (5, 'merged')) s(id,label) ON t.id=s.id "
                  "WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.label)", None),
        ("copy", copy_from, None),
        ("truncate", "TRUNCATE ddl_target", None),
        ("ddl", "ALTER TABLE ddl_target ADD COLUMN extra text", None),
        ("sequence-function", "SELECT nextval('side_sequence')", None),
        ("sequence-default", "INSERT INTO sequence_default(label) VALUES ('default')", None),
        ("direct-toast", sql.SQL("DELETE FROM {} WHERE chunk_seq < 0").format(sql.SQL(toast)),
         {"42809"}),
        ("user-trigger", "INSERT INTO with_trigger VALUES (1)", None),
        ("rule-redirect", "INSERT INTO redirected VALUES (8, 'via rule')", None),
        ("view-target", "INSERT INTO effects_view VALUES (9, 'via view')", None),
        ("partitioned", "INSERT INTO by_range VALUES (11)", None),
        ("partition", "INSERT INTO range_child VALUES (12)", None),
        ("inheritance-parent", "INSERT INTO legacy_parent VALUES (12)", None),
        ("inheritance-child", "INSERT INTO legacy_child VALUES (13)", None),
        ("temporary", "INSERT INTO tmp_app VALUES (1)", None),
        ("unlogged", "INSERT INTO unlogged_app VALUES (1)", None),
        ("foreign", "INSERT INTO foreign_app VALUES ('foreign')", None),
        ("materialised-view", "REFRESH MATERIALIZED VIEW app_mv", None),
        ("large-object", "SELECT lo_create(0)", None),
        ("notify-utility", "NOTIFY app_effect", None),
        ("notify-call", "UPDATE effects SET label = pg_notify('app_effect','x')::text WHERE id = 1", None),
        ("volatile-write", "INSERT INTO effects VALUES (15, volatile_write('some text'))", None),
        ("multi-statement", "INSERT INTO effects VALUES (16, 'multi'); SELECT 1", None),
        ("writable-cte", "WITH ins AS (INSERT INTO effects VALUES (17, 'cte') RETURNING 1) SELECT * FROM ins", None),
        ("insert-select", "INSERT INTO effects SELECT 18, 'select'", None),
        ("update-from", "UPDATE effects t SET label = 'from' FROM (VALUES (1)) v(id) WHERE t.id = v.id", None),
        ("delete-using", "DELETE FROM effects t USING (VALUES (2)) v(id) WHERE t.id = v.id", None),
        ("row-security", "INSERT INTO protected_rls VALUES (1)", None),
        ("domain", "INSERT INTO domain_target VALUES ('domain')", None),
    )
    validate_refusals(lab, writer, observer, cases)
    require(value(observer, "SELECT count(*) FROM hidden_write") == 1, "volatile fixture did not write")
    require(value(observer, "SELECT label FROM effects WHERE id=8") == "via rule", "rule did not redirect")
    require(value(observer, "SELECT label FROM remote_heap") == "foreign", "FDW fixture did not write")

    start = value(observer, INSERT_SQL)
    prepared = lab.attempt(writer, "B4-two-phase", "b4-2pc", "UNAVAILABLE:TWO_PHASE",
                           receipt=False, record="COMMIT_PREPARED")
    lab.begin(writer, prepared)
    query(writer, "INSERT INTO control VALUES (%s)", prepared.operation)
    prepared.top = xid(writer)
    query(writer, "PREPARE TRANSACTION %s", prepared.request)
    lab.take(writer, observer, prepared)
    query(writer, "COMMIT PREPARED %s", prepared.request)
    lab.check_step(prepared, value(writer, "SELECT txanchor.take_commit_token(%s)", prepared.request), NO_TOKEN)
    lab.verify(observer, [prepared], start, value(observer, FLUSH_SQL))
    positive(lab, writer, observer, "after-2pc")

    def off(attempt):
        query(writer, "INSERT INTO control VALUES (%s)", attempt.operation)
        query(writer, "SET LOCAL synchronous_commit = off")

    capture(lab, writer, observer, "B4-T06/T29", "app-sync-off", off, DURABILITY)
    positive(lab, writer, observer, "after-sync-off")

    def subabort(attempt):
        query(writer, "INSERT INTO control VALUES (%s)", attempt.operation)
        query(writer, "SAVEPOINT abandoned")
        query(writer, "UPDATE effects SET label = 'subaborted' WHERE id = 1")
        query(writer, "ROLLBACK TO abandoned")

    capture(lab, writer, observer, "B4-T04", "app-subabort", subabort,
            "UNAVAILABLE:SUBXACT_ABORT")
    positive(lab, writer, observer, "after-subabort")

    def recover_after_statement_error(attempt):
        query(writer, "SAVEPOINT failed_statement")
        try:
            query(writer, "INSERT INTO control VALUES (%s)", "conflict")
        except psycopg2.errors.UniqueViolation:
            attempt.note = "SQLSTATE=23505"
        else:
            raise RuntimeError("expected a uniqueness violation in the savepoint")
        query(writer, "ROLLBACK TO failed_statement")
        require(query(writer, "INSERT INTO control VALUES (%s)", attempt.operation) == 1,
                "transaction did not accept a write after rolling back the savepoint")
        query(writer, "RELEASE SAVEPOINT failed_statement")

    attempt, _, _ = capture(lab, writer, observer, "B4-T04-executor-error", "app-error-subabort",
                            recover_after_statement_error, "UNAVAILABLE:SUBXACT_ABORT")
    require(value(observer, "SELECT op FROM control WHERE op=%s", attempt.operation) == attempt.operation,
            "write after the savepoint rollback did not survive commit")
    positive(lab, writer, observer, "after-error-subabort")

    def zero_rows(_attempt):
        require(query(writer, "UPDATE control SET op = 'impossible' WHERE op = 'unseen'") == 0,
                "zero-row fixture unexpectedly modified a row")

    capture(lab, writer, observer, "B4-T03", "app-zero", zero_rows, NO_WRITE)
    positive(lab, writer, observer, "after-zero")
    lab.evidence.status("B4-special-refusals",
                        cases=["2PC", "sync-off", "subabort", "executor-error-subabort", "zero-row"])


def prove_foreign_keys(lab, writer, observer):
    query(writer, """
        CREATE TABLE app_parent(id int PRIMARY KEY);
        INSERT INTO app_parent VALUES (10), (20), (30), (40);
        CREATE TABLE fk_no_action(id int PRIMARY KEY, parent_id int REFERENCES app_parent);
        CREATE TABLE fk_restrict(id int PRIMARY KEY, parent_id int REFERENCES app_parent
                    ON UPDATE RESTRICT ON DELETE RESTRICT);
    """)
    settle_catalogs(writer)
    for mode in ("no_action", "restrict"):
        for kind, statement in (
            ("insert", f"INSERT INTO fk_{mode} VALUES (1, 10)"),
            ("update", f"UPDATE fk_{mode} SET parent_id = 20 WHERE id = 1"),
            ("delete", f"DELETE FROM fk_{mode} WHERE id = 1"),
        ):
            def perform(_attempt):
                require(query(writer, statement) == 1, f"FK {mode} {kind} modified no row")
            capture(lab, writer, observer, "B4-FK-positive", f"fk-{mode}-{kind}", perform)
        require(value(observer, f"SELECT count(*) FROM fk_{mode}") == 0, "FK child row remained")
    capture(lab, writer, observer, "B4-FK-positive", "fk-parent-update",
            lambda _: query(writer, "UPDATE app_parent SET id = 31 WHERE id = 30"))
    capture(lab, writer, observer, "B4-FK-positive", "fk-parent-delete",
            lambda _: query(writer, "DELETE FROM app_parent WHERE id = 40"))
    require(query(observer, "SELECT id FROM app_parent ORDER BY id") == [(10,), (20,), (31,)],
            "unexpected FK parent data")
    lab.evidence.status("B4-FK-positive", outcomes=8, immediate=["NO ACTION", "RESTRICT"])

    for action, suffix in (("CASCADE", "cascade"), ("SET NULL", "null"), ("SET DEFAULT", "default")):
        query(writer, f"""
            CREATE TABLE fk_{suffix}_parent(id int PRIMARY KEY);
            INSERT INTO fk_{suffix}_parent VALUES (1), (2);
            CREATE TABLE fk_{suffix}(id int PRIMARY KEY, parent_id int DEFAULT 2
                REFERENCES fk_{suffix}_parent ON DELETE {action} ON UPDATE {action});
            INSERT INTO fk_{suffix} VALUES (1, 1)
        """)
        settle_catalogs(writer)
        validate_refusals(lab, writer, observer, [
            (f"fk-{suffix}", f"DELETE FROM fk_{suffix}_parent WHERE id=1", None),
        ])
        expected = {"cascade": [], "null": [(None,)], "default": [(2,)]}[suffix]
        require(query(observer, f"SELECT parent_id FROM fk_{suffix}") == expected,
                f"unproved FK action did not run: {action}")

    query(writer, """
        CREATE TABLE deferred_parent(id int PRIMARY KEY);
        INSERT INTO deferred_parent VALUES (1);
        CREATE TABLE deferred_child(id int REFERENCES deferred_parent
                     DEFERRABLE INITIALLY DEFERRED);
    """)
    settle_catalogs(writer)
    validate_refusals(lab, writer, observer, [
        ("fk-deferred", "INSERT INTO deferred_child VALUES (1)", None),
    ])
    require(value(observer, "SELECT id FROM deferred_child") == 1, "deferred FK fixture failed")


def prove_toast(lab, writer, observer):
    toast = value(observer, "SELECT pg_relation_filenode(reltoastrelid) FROM pg_class "
                            "WHERE oid='application_toast'::regclass")
    for kind, statement, payload in (
        ("insert", "INSERT INTO application_toast VALUES (1, %s)", "abc01234" * 2500),
        ("update", "UPDATE application_toast SET payload = %s WHERE id = 1", "xyz98765" * 2500),
        ("delete", "DELETE FROM application_toast WHERE id = 1", None),
    ):
        def perform(_attempt):
            args = [] if payload is None else [payload]
            require(query(writer, statement, *args) == 1, f"TOAST {kind} modified no row")
        attempt, start, end = capture(lab, writer, observer, "B4-TOAST", f"toast-{kind}", perform)
        rows = query(observer, "SELECT payload FROM application_toast WHERE id=1")
        require(rows == ([] if payload is None else [(payload,)]), f"wrong TOAST {kind} contents")
        toast_records = wal_blocks(observer, start, end, toast)
        seen = {record[3].split("+")[0] for record in toast_records if record[2] == (attempt.top & LOW_XID)}
        required = {"insert": {"INSERT"}, "update": {"INSERT", "DELETE"}, "delete": {"DELETE"}}[kind]
        need_oracle(required <= seen, f"missing TOAST {kind} WAL: {seen}")
        lab.evidence.save("toast-oracle", dict(kind=kind, toast_filenode=toast, xid8=attempt.top,
                                               request=attempt.request, records=toast_records))
    lab.evidence.status("B4-TOAST", writes=3, relation=toast)


def verify_wal_cost(lab, writer, observer):
    def records(start, end):
        return query(observer, """
            SELECT resource_manager, record_type, record_length, fpi_length, block_ref
            FROM pg_get_wal_records_info(%s, %s)
            ORDER BY start_lsn
        """, start, end)

    def sample(relation, armed):
        table = sql.Identifier(relation)
        query(writer, sql.SQL("CREATE TABLE {}(id int PRIMARY KEY, op text) "
                              "WITH (autovacuum_enabled=false, fillfactor=60)").format(table))
        query(writer, sql.SQL("INSERT INTO {} VALUES (1, 'base1'), (2, 'base2')").format(table))
        query(writer, sql.SQL("SELECT id FROM {} WHERE id = 1").format(table))
        filenode = value(observer, "SELECT pg_relation_filenode(%s)", table.as_string(observer))
        index = value(observer, "SELECT pg_relation_filenode(indexrelid) FROM pg_index "
                                "WHERE indrelid=%s::regclass", table.as_string(observer))
        settle_catalogs(writer)
        query(observer, "CHECKPOINT")
        start = value(observer, INSERT_SQL)
        query(writer, "BEGIN")
        request = f"{lab.run_id}-wal-cost"
        if armed:
            require(value(writer, "SELECT txanchor.arm(%s)", request) == "ARMED", "WAL control not armed")
        query(writer, sql.SQL("INSERT INTO {} VALUES (3, 'inserted')").format(table))
        query(writer, "SAVEPOINT update_row")
        query(writer, sql.SQL("UPDATE {} SET op='updated' WHERE id=1").format(table))
        query(writer, "RELEASE SAVEPOINT update_row")
        query(writer, sql.SQL("DELETE FROM {} WHERE id=2").format(table))
        full_xid = xid(writer)
        query(writer, "COMMIT")
        end = value(observer, FLUSH_SQL)
        token = value(writer, "SELECT txanchor.take_commit_token(%s)", request) if armed else None
        if armed:
            anchor = parse_exact_token(token)
            require(anchor.xid == full_xid and anchor.request == request,
                    f"armed WAL control did not return its exact anchor: {token}")
            require(value(writer, "SELECT txanchor.take_commit_token(%s)", request) == NO_TOKEN,
                    "armed WAL control leaked a second token")
        expected = [(1, "updated"), (3, "inserted")]
        require(query(observer, sql.SQL("SELECT * FROM {} ORDER BY id").format(table)) == expected,
                "paired WAL fixture data differs")
        observed = records(start, end)
        lab.evidence.save("paired-wal", dict(armed=armed, start=start, end=end, xid8=full_xid,
                                             heap=filenode, index=index, token=token, wal=observed))
        need_oracle(any(record[:2] == ("Transaction", "COMMIT") for record in observed),
                    "paired WAL run is missing its COMMIT")
        aliases = {str(filenode): "heap", str(index): "index"}
        return [(rmgr, kind, size, fpi, re.sub(
            r"(rel [0-9]+/[0-9]+/)([0-9]+)",
            lambda match: match[1] + aliases.get(match[2], match[2]), blocks or "",
        )) for rmgr, kind, size, fpi, blocks in observed]

    unarmed = sample("wal_unarmed", False)
    armed = sample("wal_armed", True)
    require(armed == unarmed, f"paired WAL differs: armed={armed}, unarmed={unarmed}")
    lab.evidence.status("B4-no-extra-WAL", operations=["insert", "update", "delete"],
                        records=len(armed), bytes=sum(record[2] for record in armed),
                        extra_records=0, extra_bytes=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--relcache-fk", action="store_true",
                        help="run the FK controls with cache discarding on the writer")
    arguments = parser.parse_args()
    lab = main_lab(Evidence(os.environ["TXA2_RUN_DIR"]))
    schema = fixture_schema(lab, "relcache" if arguments.relcache_fk else "cases")
    with lab.connect() as writer, lab.connect() as observer:
        lab.warm(writer)
        use_schema(writer, schema)
        use_schema(observer, schema)
        if arguments.relcache_fk:
            # The refusal controls record an adjacent write in this table.
            query(writer, "CREATE TABLE control(op text PRIMARY KEY)")
            settle_catalogs(writer)
            query(writer, "SET debug_discard_caches = 1")
            level = value(writer, "SELECT current_setting('debug_discard_caches')::integer")
            require(level == 1, "FK diagnostic did not enable cache discarding")
            lab.evidence.status("B4-FK-relcache-settings", debug_discard_caches=level)
            prove_foreign_keys(lab, writer, observer)
            lab.evidence.status("B4-FK-relcache-controls", debug_discard_caches=level)
            print(f"Application DML FK controls validated in {lab.evidence.path}")
            return
        fixture_controls(lab, writer, observer, schema)
        prove_foreign_keys(lab, writer, observer)
        prove_toast(lab, writer, observer)
        verify_wal_cost(lab, writer, observer)
    bulk(lab, int(os.environ.get("CLIENTS", "32")),
         int(os.environ.get("TRANSACTIONS_PER_CLIENT", "313")))
    print(f"Application DML matrix validated in {lab.evidence.path}")


if __name__ == "__main__":
    main()
