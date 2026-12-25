-- Application DML capture with BEGIN and COMMIT over the extended protocol,
-- so that a client can pipeline BEGIN with arm() and COMMIT with
-- take_commit_token().  The simple-query path is covered by pg_txanchor_dml.
-- take_commit_token() is a controlled call, so it always stands alone in its
-- statement; its token is checked through \gset or consumed and rechecked.
CREATE EXTENSION pg_txanchor;
SELECT txanchor.probe_version() LIKE 'pg_txanchor/%' AS preloaded;
CREATE TABLE txa_pl(id integer PRIMARY KEY, op text NOT NULL);
-- Earlier tests leave dead catalogue tuples.  Remove them so that arm()'s
-- catalogue lookups cannot prune a page and write WAL before the arm.
VACUUM (DISABLE_PAGE_SKIPPING);

-- 1. Extended BEGIN and arm, extended COMMIT and take: an exact token.
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-extended' \g
INSERT INTO txa_pl VALUES ($1, $2) \bind 1 'extended' \g
COMMIT \bind \g
SELECT txanchor.take_commit_token($1) AS pl_token \bind 'pl-extended' \gset
SELECT split_part(:'pl_token', ':', 2) = 'v2' AND
       split_part(:'pl_token', ':', 3) = 'exact' AS extended_exact;

-- 2. Pipeline segments [BEGIN, arm], [INSERT] and [COMMIT, take], with no
--    sync between COMMIT and take.  The token output is discarded; the
--    second take shows that the pipelined take consumed a pending result.
\startpipeline
BEGIN \bind \sendpipeline
SELECT txanchor.arm($1) \bind 'pl-pipeline' \sendpipeline
\syncpipeline
\getresults
INSERT INTO txa_pl VALUES ($1, $2) \bind 2 'pipeline' \sendpipeline
\syncpipeline
\getresults
COMMIT \bind \sendpipeline
SELECT txanchor.take_commit_token($1) \bind 'pl-pipeline' \sendpipeline
\syncpipeline
\o /dev/null
\endpipeline
\o
SELECT txanchor.take_commit_token('pl-pipeline') AS pipeline_second_take;

-- 3. An unnamed statement with an unproved parameter type parsed before an
--    extended BEGIN that comes from a named statement: the unnamed statement
--    is still unbound after BEGIN, when the Parse of the extended arm removes
--    it, so arm is unproved.
BEGIN \parse pl_begin
SELECT $1::pg_catalog.inet \parse ''
\bind_named pl_begin \g
SELECT txanchor.arm($1) \bind 'pl-unnamed-unproved' \g
INSERT INTO txa_pl VALUES ($1, $2) \bind 3 'unnamed-unproved' \g
COMMIT;
SELECT txanchor.take_commit_token('pl-unnamed-unproved');
\close_prepared pl_begin

-- 4. An unproved Parse no longer blocks an extended BEGIN once the statement
--    is gone: the BEGIN's own Parse replaced it before anything bound it, so
--    no input function of its parameter ran, and every later Bind is
--    classified when its message ends (TXA-33).
SELECT $1::pg_catalog.inet \parse ''
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-after-unproved' \g
ROLLBACK;

-- 5. A simple-protocol statement drops the unnamed statement and clears the
--    condition, so the next extended BEGIN is proved again.
SELECT 1 AS simple_statement;
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-after-simple' \g
INSERT INTO txa_pl VALUES ($1, $2) \bind 5 'after-simple' \g
COMMIT \bind \g
SELECT txanchor.take_commit_token($1) AS simple_token \bind 'pl-after-simple' \gset
SELECT split_part(:'simple_token', ':', 3) = 'exact' AS after_simple_exact;

-- 6. A named statement with an unproved parameter type also blocks the proof
--    of an extended BEGIN, as it blocks a simple BEGIN.  The simple statement
--    after PREPARE clears the unnamed-statement condition, so only the named
--    statement can block the proof here.
PREPARE pl_named_unproved(pg_catalog.inet) AS SELECT $1;
SELECT 1 AS simple_after_prepare;
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-named-unproved' \g
ROLLBACK;
DEALLOCATE pl_named_unproved;

-- 7. A COMMIT that fails on a deferred check in a pipeline aborts the segment
--    before take runs; nothing is committed and no token remains.
CREATE TABLE txa_pl_deferred(id integer PRIMARY KEY,
    parent integer REFERENCES txa_pl DEFERRABLE INITIALLY DEFERRED);
VACUUM (DISABLE_PAGE_SKIPPING);
\startpipeline
BEGIN \bind \sendpipeline
SELECT txanchor.arm($1) \bind 'pl-commit-fails' \sendpipeline
\syncpipeline
\getresults
INSERT INTO txa_pl_deferred VALUES ($1, $2) \bind 7 999 \sendpipeline
\syncpipeline
\getresults
COMMIT \bind \sendpipeline
SELECT txanchor.take_commit_token($1) \bind 'pl-commit-fails' \sendpipeline
\syncpipeline
\endpipeline
SELECT count(*) AS committed_rows FROM txa_pl_deferred;
SELECT txanchor.take_commit_token('pl-commit-fails') AS after_failed_commit;

-- 8. A DO block that rolls back inside a bound portal releases the portal's
--    cached plan.  Its nested statements are not simple-protocol statements,
--    so the unnamed statement with an unproved parameter type survives
--    unbound past the extended BEGIN that follows, and arm is unproved.
SELECT 1 AS simple_before_do;
BEGIN \parse pl_begin_do
DO $$ BEGIN ROLLBACK; PERFORM count(*) FROM pg_catalog.pg_class; END $$ \parse pl_do
SELECT $1::pg_catalog.inet \parse ''
\bind_named pl_do \g
\bind_named pl_begin_do \g
SELECT txanchor.arm($1) \bind 'pl-do-rollback' \g
ROLLBACK;
\close_prepared pl_do
\close_prepared pl_begin_do

-- 8b. The same with a utility statement after the rollback, which reaches
--     the ProcessUtility hook rather than ExecutorStart.
SELECT 1 AS simple_before_do_utility;
BEGIN \parse pl_begin_du
DO $$ BEGIN ROLLBACK; EXECUTE 'RESET work_mem'; END $$ \parse pl_do_utility
SELECT $1::pg_catalog.inet \parse ''
\bind_named pl_do_utility \g
\bind_named pl_begin_du \g
SELECT txanchor.arm($1) \bind 'pl-do-utility' \g
ROLLBACK;
\close_prepared pl_do_utility
\close_prepared pl_begin_du

-- 8c. A procedure that rolls back behaves like the DO block.
CREATE PROCEDURE pl_rollback_proc() LANGUAGE plpgsql AS $$
BEGIN ROLLBACK; PERFORM count(*) FROM pg_catalog.pg_class; END $$;
SELECT 1 AS simple_before_call;
BEGIN \parse pl_begin_call
CALL pl_rollback_proc() \parse pl_call
SELECT $1::pg_catalog.inet \parse ''
\bind_named pl_call \g
\bind_named pl_begin_call \g
SELECT txanchor.arm($1) \bind 'pl-call-rollback' \g
ROLLBACK;
\close_prepared pl_call
\close_prepared pl_begin_call
DROP PROCEDURE pl_rollback_proc();

-- 9. A backend that loads the library through an extended-protocol statement
--    has not observed the Parses before the load, so an extended BEGIN stays
--    unproved until a simple-protocol statement drops the unnamed statement.
--    This shows the lazy load only on an instance without pg_txanchor in
--    shared_preload_libraries, such as the lab.
\c
SELECT $1::pg_catalog.inet \parse ''
SELECT txanchor.probe_version() LIKE 'pg_txanchor/%' AS loaded_by_extended \parse pl_probe
BEGIN \parse pl_begin_lazy
\bind_named pl_probe \g
\bind_named pl_begin_lazy \g
SELECT txanchor.arm($1) \bind 'pl-lazy-load' \g
ROLLBACK;
-- The simple ROLLBACK dropped the unnamed statement, so the proof is available.
-- Without the fix the first attempt arms, and its ROLLBACK leaves a pending
-- result that the next BEGIN would count as an effect before arm.  With the
-- fix this take returns NO_TOKEN and changes nothing.
SELECT txanchor.take_commit_token('pl-lazy-load') AS lazy_load_take;
\bind_named pl_begin_lazy \g
SELECT txanchor.arm($1) \bind 'pl-lazy-simple' \g
ROLLBACK;
\close_prepared pl_probe
\close_prepared pl_begin_lazy

-- 9b. A backend that loads the library with a simple-protocol statement can
--     prove an extended BEGIN straight away.
\c
SELECT txanchor.probe_version() LIKE 'pg_txanchor/%' AS loaded_by_simple;
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-simple-load' \g
ROLLBACK;

-- 10. psql cannot declare parameter types in a Parse, so these cases call
--     libpq from test/libpq_protocol_client.py, each in a new backend.  An
--     empty or comment-only unnamed statement with a declared inet parameter,
--     which PostgreSQL stores without parse analysis, is still present and
--     unbound after an extended BEGIN from a named statement, so arm is
--     unproved.  The extension sees declared types only in a Bind, so an
--     empty Parse without parameters counts too.  Case 11 writes to its
--     own table, because txa_pl is now referenced by a deferred foreign key.
--     The earlier cases left dead catalogue tuples, and a new backend's first
--     catalogue lookups could prune them and write WAL inside the armed
--     transaction, so vacuum first.
CREATE TABLE txa_pl_libpq(id integer PRIMARY KEY, op text NOT NULL);
VACUUM (DISABLE_PAGE_SKIPPING);
\getenv abs_srcdir PG_ABS_SRCDIR
\set pl_client 'python3 ' :abs_srcdir '/libpq_protocol_client.py ' :DBNAME
\set pl_result `:pl_client empty-before-begin`
SELECT :'pl_result' AS empty_before_begin;
\set pl_result `:pl_client comment-before-begin`
SELECT :'pl_result' AS comment_before_begin;
\set pl_result `:pl_client empty-no-parameter-before-begin`
SELECT :'pl_result' AS empty_no_parameter_before_begin;

-- 10b. A simple-protocol statement after the empty Parse drops the unnamed
--      statement, so the extended BEGIN from the named statement is proved.
\set pl_result `:pl_client empty-then-simple`
SELECT :'pl_result' AS empty_then_simple;

-- 10c. The empty Parse, the named BEGIN and arm in one pipeline segment with
--      no Sync between them: the extension checks after every message.
\set pl_result `:pl_client empty-in-pipeline`
SELECT :'pl_result' AS empty_in_pipeline;

-- 11. Inside an armed transaction, an empty statement with a declared inet
--     parameter is parsed and bound with a value, which runs inet_in outside
--     any statement.  The commit must not produce an exact token.  The control
--     runs the same transaction without that Parse and stays exact.
\set pl_result `:pl_client control-in-transaction`
SELECT :'pl_result' AS control_in_transaction;
\set pl_result `:pl_client empty-in-transaction`
SELECT :'pl_result' AS empty_in_transaction;
\set pl_result `:pl_client named-empty-in-transaction`
SELECT :'pl_result' AS named_empty_in_transaction;
SELECT id, op FROM txa_pl_libpq ORDER BY id;

-- 12. Without a Sync, a statement before BEGIN runs in the transaction that
--     BEGIN turns into a block, so arm() must refuse.  The sequence is used
--     once first, so the nextval in the pipeline takes a value logged in
--     advance: it writes no WAL and assigns no XID.  Vacuum first, as in
--     case 10, so that catalogue lookups cannot write WAL before the arm.
CREATE SEQUENCE txa_pl_seq;
SELECT pg_catalog.nextval('txa_pl_seq') AS seq_primed;
VACUUM (DISABLE_PAGE_SKIPPING);
\startpipeline
SELECT pg_catalog.nextval('txa_pl_seq') \bind \sendpipeline
BEGIN \bind \sendpipeline
SELECT txanchor.arm($1) \bind 'pl-pre-begin' \sendpipeline
\endpipeline
ROLLBACK;
SELECT txanchor.take_commit_token('pl-pre-begin') AS pre_begin_take;

-- 12b. The same with a transaction-level advisory lock, an effect that
--      never writes WAL.
\startpipeline
SELECT pg_catalog.pg_advisory_xact_lock(30) \bind \sendpipeline
BEGIN \bind \sendpipeline
SELECT txanchor.arm($1) \bind 'pl-pre-begin-lock' \sendpipeline
\endpipeline
ROLLBACK;
SELECT txanchor.take_commit_token('pl-pre-begin-lock') AS pre_begin_lock_take;

-- 12c. A Sync before BEGIN ends the earlier statement's transaction, so the
--      segment with BEGIN starts a new one and arm() is accepted.
\startpipeline
SELECT pg_catalog.nextval('txa_pl_seq') \bind \sendpipeline
\syncpipeline
\getresults
BEGIN \bind \sendpipeline
SELECT txanchor.arm($1) \bind 'pl-sync-before-begin' \sendpipeline
\endpipeline
ROLLBACK;
SELECT txanchor.take_commit_token('pl-sync-before-begin') AS sync_before_begin_take;

-- 13. libpq cases, each in a new backend.  Extended-protocol messages read
--     with a flush request instead of a Sync leave their transaction open,
--     and a simple-protocol BEGIN that follows joins it, so arm() must
--     refuse.  13 runs nextval; 13b binds an empty statement with a declared
--     inet parameter, which runs inet_in but reaches no hook.  13c is the
--     control with a Sync.  13d puts the same nextval before a BEGIN from a
--     named statement in one pipeline segment.
\set pl_result `:pl_client nextval-before-simple-begin`
SELECT :'pl_result' AS nextval_before_simple_begin;
\set pl_result `:pl_client empty-before-simple-begin`
SELECT :'pl_result' AS empty_before_simple_begin;
\set pl_result `:pl_client synced-before-simple-begin`
SELECT :'pl_result' AS synced_before_simple_begin;
\set pl_result `:pl_client nextval-before-named-begin`
SELECT :'pl_result' AS nextval_before_named_begin;

-- 14. A procedure that commits starts a new transaction during its CALL, and
--     the rest of the procedure runs in it.  Without a Sync, BEGIN turns that
--     transaction into a block, so arm() must refuse.  The procedure runs once
--     first, so that the second call evaluates the advisory lock as a cached
--     simple expression, which reaches no hook.
CREATE PROCEDURE txa_pl_commit_then_lock() LANGUAGE plpgsql AS $$
BEGIN
    COMMIT;
    IF pg_catalog.pg_try_advisory_xact_lock(31) THEN
        NULL;
    END IF;
END $$;
CALL txa_pl_commit_then_lock();
\startpipeline
CALL txa_pl_commit_then_lock() \bind \sendpipeline
BEGIN \bind \sendpipeline
SELECT txanchor.arm($1) \bind 'pl-call-commit' \sendpipeline
\endpipeline
ROLLBACK;
SELECT txanchor.take_commit_token('pl-call-commit') AS call_commit_take;
DROP PROCEDURE txa_pl_commit_then_lock();

-- 15. libpq cases, each in a new backend.  15 sends COMMIT and take of one
--     armed transaction and BEGIN and arm() of the next in one pipeline
--     segment: take runs before BEGIN in the transaction that BEGIN turns into
--     a block, so the second arm() must refuse.  15b sends a Parse of a later
--     statement, without its Bind, ahead of a BEGIN from a named statement in
--     one segment: parse analysis runs in that transaction too.
\set pl_result `:pl_client take-then-begin`
SELECT :'pl_result' AS take_then_begin;
\set pl_result `:pl_client parse-before-named-begin`
SELECT :'pl_result' AS parse_before_named_begin;

-- 15c. A Bind runs the input functions of its parameters before any hook, and
--      a domain CHECK can call a function there.  A named empty statement
--      with a parameter of this domain is bound and closed, and BEGIN and
--      arm() follow in the same segment, so arm() must refuse.  The control
--      sends a Sync before BEGIN.
CREATE DOMAIN txa_pl_lock_d AS integer
    CHECK (pg_catalog.pg_try_advisory_xact_lock(VALUE::bigint));
\set pl_result `:pl_client domain-bind-before-begin`
SELECT :'pl_result' AS domain_bind_before_begin;
\set pl_result `:pl_client domain-bind-synced-control`
SELECT :'pl_result' AS domain_bind_synced_control;
DROP DOMAIN txa_pl_lock_d;

-- 16. ROLLBACK or COMMIT of a failed block runs in the aborted transaction,
--     and no transaction callback follows it.  The next BEGIN starts a new
--     transaction, so arm() must be accepted.  In 16 nothing was armed; in
--     16b the failed block was armed, and its ROLLBACK discarded the result;
--     16c ends the failed block with COMMIT over the extended protocol.
--     Vacuum first, as in case 12.
VACUUM (DISABLE_PAGE_SKIPPING);
BEGIN;
SELECT 1/0;
ROLLBACK;
BEGIN;
SELECT txanchor.arm('pl-after-failed-block');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-after-failed-block') AS after_failed_block_take;
BEGIN;
SELECT txanchor.arm('pl-failed-armed');
SELECT 1/0;
ROLLBACK;
BEGIN;
SELECT txanchor.arm('pl-after-failed-armed');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-after-failed-armed') AS after_failed_armed_take;
BEGIN \bind \g
SELECT 1/0 \bind \g
COMMIT \bind \g
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-after-failed-commit' \g
ROLLBACK;
SELECT txanchor.take_commit_token('pl-after-failed-commit') AS after_failed_commit_take;

-- 17. Control: a COMMIT earlier in the segment ends its transaction, so the
--     BEGIN after it starts a new one and arm() is accepted.
\startpipeline
BEGIN \bind \sendpipeline
SELECT pg_catalog.pg_advisory_xact_lock(32) \bind \sendpipeline
COMMIT \bind \sendpipeline
BEGIN \bind \sendpipeline
SELECT txanchor.arm($1) \bind 'pl-commit-before-begin' \sendpipeline
\endpipeline
ROLLBACK;
SELECT txanchor.take_commit_token('pl-commit-before-begin') AS commit_before_begin_take;

-- 18. A FunctionCall message (the fastpath interface behind libpq's PQfn and
--     its large-object functions) calls one function outside any statement,
--     so no parser, planner, executor or utility hook sees it.  libpq cases,
--     each in a new backend that warms its caches and the sequence first, so
--     that only the call itself can count.  18: nextval after the INSERT of an
--     armed transaction makes the capture unsupported.  Controls: 18b, a call
--     after COMMIT runs in a transaction of its own, whose end discards the
--     result before take; 18c, a call in a transaction of its own before BEGIN
--     does not count.
\set pl_result `:pl_client fastpath-after-arm`
SELECT :'pl_result' AS fastpath_after_arm;
\set pl_result `:pl_client fastpath-pending-result`
SELECT :'pl_result' AS fastpath_pending_result;
\set pl_result `:pl_client fastpath-own-transaction`
SELECT :'pl_result' AS fastpath_own_transaction;

-- 18d. A call in a simple or extended explicit transaction before arm is an
--      effect before arm.  A held portal executed without Sync also leaves an
--      implicit transaction open for the following FunctionCall.  PostgreSQL
--      can end that block at FunctionCall before the next extended BEGIN.
--      The client verifies ReadyForQuery and the backend's virtual-XID lock,
--      then checks the corresponding refusal or activation and rollback.
--      A separate positive control verifies capture of a fresh committed write.
\set pl_result `:pl_client fastpath-before-arm`
SELECT :'pl_result' AS fastpath_before_arm;
\set pl_result `:pl_client fastpath-before-arm-extended`
SELECT :'pl_result' AS fastpath_before_arm_extended;
\set pl_result `:pl_client fastpath-before-extended-begin`
SELECT :'pl_result' AS fastpath_before_extended_begin;
\set pl_result `:pl_client fastpath-before-extended-begin-commit`
SELECT :'pl_result' AS fastpath_before_extended_begin_commit;

-- 18e. The API and the XID probe through PQfn are not controlled calls.  arm
--      refuses and counts as an effect before the next arm, the XID probe
--      makes the capture unsupported, and take finds no result: the call
--      discards it like any other statement.
\set pl_result `:pl_client fastpath-arm-before-arm`
SELECT :'pl_result' AS fastpath_arm_before_arm;
\set pl_result `:pl_client fastpath-xid-probe`
SELECT :'pl_result' AS fastpath_xid_probe;
\set pl_result `:pl_client fastpath-take`
SELECT :'pl_result' AS fastpath_take;

-- 18f. Control: a backend that has not loaded the library has no hook yet,
--      and arm loads the library inside the transaction, so it refuses for
--      that reason.
\set pl_result `:pl_client fastpath-before-load`
SELECT :'pl_result' AS fastpath_before_load;

-- 18g. libpq's large-object functions call the server through FunctionCall
--      messages.  Reading an object inside an armed transaction writes no WAL
--      and must still make the capture unsupported.
SELECT pg_catalog.lo_from_bytea(31031, 'hi') AS pl_large_object;
VACUUM (DISABLE_PAGE_SKIPPING);
\set pl_result `:pl_client lo-read-after-arm`
SELECT :'pl_result' AS lo_read_after_arm;

-- 18h. Controls.  A deferred foreign-key check at the Sync that commits an
--      implicit transaction runs outside any statement and reports its
--      equality function like a FunctionCall; the next transaction still arms
--      and stays exact.  Constant folding runs a statement's functions before
--      its portal exists, in simple-protocol planning and in Bind; both
--      statements stay exact.  Vacuum first, as in case 12.
\set pl_result `:pl_client deferred-sync-control`
SELECT :'pl_result' AS deferred_sync_control;
VACUUM (DISABLE_PAGE_SKIPPING);
BEGIN;
SELECT txanchor.arm('pl-folded-simple');
INSERT INTO txa_pl_libpq VALUES (40 + 1, pg_catalog.upper('folded simple'));
COMMIT;
SELECT txanchor.take_commit_token('pl-folded-simple') AS pl_token \gset
SELECT split_part(:'pl_token', ':', 3) = 'exact' AS folded_simple_exact;
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-folded-extended' \g
INSERT INTO txa_pl_libpq VALUES ($1 + 1, pg_catalog.upper($2)) \bind 41 'folded extended' \g
COMMIT \bind \g
SELECT txanchor.take_commit_token($1) AS pl_token \bind 'pl-folded-extended' \gset
SELECT split_part(:'pl_token', ':', 3) = 'exact' AS folded_extended_exact;
SELECT id, op FROM txa_pl_libpq WHERE id >= 30 ORDER BY id;
SELECT pg_catalog.lo_unlink(31031) AS pl_large_object_removed;

-- 19. TXA-33: without the planner hook, every Bind is classified when its
--     message ends.  libpq cases, each in a new backend.  19: a named empty
--     statement with an inet parameter is bound and closed ahead of BEGIN and
--     arm in one pipeline segment; inet_in reaches no hook and reports no
--     function execution, and the Bind still counts as an effect before arm.
--     19b is the control with a Sync before BEGIN.  19c: a Bind that reuses a
--     generic plan plans nothing; bound without an Execute between BEGIN and
--     arm, it counts as a statement before arm.  A Bind of a utility statement
--     runs nothing until its Execute; bound and closed ahead of an extended
--     BEGIN, it counts as a statement before BEGIN, unless a Sync ends its
--     transaction first (control).  Vacuum first, as in case 12.
VACUUM (DISABLE_PAGE_SKIPPING);
\set pl_result `:pl_client inet-bind-before-begin`
SELECT :'pl_result' AS inet_bind_before_begin;
\set pl_result `:pl_client inet-bind-synced-control`
SELECT :'pl_result' AS inet_bind_synced_control;
\set pl_result `:pl_client generic-bind-before-arm`
SELECT :'pl_result' AS generic_bind_before_arm;
\set pl_result `:pl_client utility-bind-before-begin`
SELECT :'pl_result' AS utility_bind_before_begin;
\set pl_result `:pl_client utility-bind-synced-control`
SELECT :'pl_result' AS utility_bind_synced_control;

-- 19d. An API call whose argument constant folding computes is not a
--      controlled call: before arm it counts as an effect, after arm it makes
--      the capture unsupported, and a take drops the pending result.  This
--      holds for functions inside and outside the D5 allow-list.  19e: a custom
--      plan folds an I/O conversion between proved types of a bound value in
--      an armed DML by calling the output and input functions, which the D5
--      check admits, so the capture stays exact (see also 21d).
VACUUM (DISABLE_PAGE_SKIPPING);
BEGIN;
SELECT txanchor.arm(pg_catalog.upper('pl-folded-arm'));
ROLLBACK;
BEGIN;
SELECT txanchor.arm(pg_catalog.reverse('mra-desrever-lp'));
ROLLBACK;
BEGIN \bind \g
SELECT txanchor.arm(pg_catalog.lower($1)) \bind 'PL-FOLDED-ARM-EXTENDED' \g
ROLLBACK;
BEGIN;
SELECT txanchor.arm('pl-folded-write');
SELECT txanchor.capture_write('pl-folded-write', pg_catalog.upper('op'), 'payload');
COMMIT;
SELECT txanchor.take_commit_token('pl-folded-write') AS folded_write_take;
BEGIN;
SELECT txanchor.arm('pl-folded-take');
COMMIT;
SELECT txanchor.take_commit_token(pg_catalog.reverse('ekat-dedlof-lp')) AS folded_take;
SELECT txanchor.take_commit_token('pl-folded-take') AS folded_take_after;
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-folded-io' \g
INSERT INTO txa_pl_libpq VALUES ($1, ($2::pg_catalog.int4)::pg_catalog.text) \bind 43 44 \g
COMMIT \bind \g
SELECT txanchor.take_commit_token($1) AS pl_token \bind 'pl-folded-io' \gset
SELECT split_part(:'pl_token', ':', 3) = 'exact' AS folded_io_exact;
SELECT id, op FROM txa_pl_libpq WHERE id = 43;

-- 20. TXA-33: arm, not BEGIN, checks the parameter types of the named prepared
--     statements, and keeps a proved verdict until a new named statement
--     appears.  20a: a proved verdict does not hide a statement prepared or
--     parsed after it, and an unproved one is computed again.  20b: a statement
--     closed between BEGIN and arm, never bound, ran nothing and no longer
--     blocks arm.  20c: a simple-protocol BEGIN in a multi-statement string
--     stays unproved; the statement after it also counts as an effect before
--     arm, but PROTOCOL_UNPROVED is checked first.
BEGIN;
SELECT txanchor.arm('pl-cache-first');
ROLLBACK;
PREPARE pl_cache_inet(pg_catalog.inet) AS SELECT $1;
BEGIN;
SELECT txanchor.arm('pl-cache-prepared');
ROLLBACK;
DEALLOCATE pl_cache_inet;
BEGIN;
SELECT txanchor.arm('pl-cache-deallocated');
ROLLBACK;
SELECT $1::pg_catalog.inet \parse pl_cache_parsed
BEGIN;
SELECT txanchor.arm('pl-cache-parsed');
ROLLBACK;
BEGIN;
\close_prepared pl_cache_parsed
SELECT txanchor.arm('pl-cache-closed');
ROLLBACK;
BEGIN\; SET synchronous_commit = on;
SELECT txanchor.arm('pl-multi-begin');
ROLLBACK;

-- 21. A function that constant folding computes while a
--     statement is planned counts unless the D5 expression check admits it,
--     whatever ran earlier in the same message.  21a: a Bind of a named DML
--     that folds reverse() right after an extended arm first drops the arm's
--     unnamed portal, which finishes its executor; 21b is the control after a
--     simple-protocol arm.  21c: reverse() folded in the second statement of a
--     simple-protocol string.  21d: the planner folds an I/O conversion between
--     proved types, which the expression check admits, as calls of the output
--     and input functions; the capture stays exact after a simple-protocol arm
--     and in a second extended DML.  21e: the planner evaluates an immutable
--     SQL function that returns a constant and inlines a stable one; both
--     count as effects before arm (see 24).  21f: libpq cases.  A Bind that fails inside a
--     savepoint before arm, and the rollback of a savepoint before arm without
--     one, count as effects; a released savepoint does not.  An arm call that
--     folds a function after a bound arm call counts as an effect, although
--     creating its portal finishes the executor of the earlier one.  A named
--     empty statement after a proved verdict clears it.
VACUUM (DISABLE_PAGE_SKIPPING);
INSERT INTO txa_pl_libpq VALUES ($1, pg_catalog.reverse($2)) \parse pl_rev_insert
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-fold-after-portal' \g
\bind_named pl_rev_insert 60 'cba' \g
COMMIT \bind \g
SELECT txanchor.take_commit_token($1) AS pl_token \bind 'pl-fold-after-portal' \gset
SELECT CASE WHEN split_part(:'pl_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'pl_token' END AS fold_after_portal;
BEGIN;
SELECT txanchor.arm('pl-fold-after-simple-arm');
\bind_named pl_rev_insert 61 'fed' \g
COMMIT;
SELECT txanchor.take_commit_token('pl-fold-after-simple-arm') AS pl_token \gset
SELECT CASE WHEN split_part(:'pl_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'pl_token' END AS fold_after_simple_arm;
\close_prepared pl_rev_insert
BEGIN;
SELECT txanchor.arm('pl-fold-second-statement');
INSERT INTO txa_pl_libpq VALUES (62, 'first') \; INSERT INTO txa_pl_libpq VALUES (63, pg_catalog.reverse('dnoces'));
COMMIT;
SELECT txanchor.take_commit_token('pl-fold-second-statement') AS pl_token \gset
SELECT CASE WHEN split_part(:'pl_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'pl_token' END AS fold_second_statement;
BEGIN;
SELECT txanchor.arm('pl-folded-io-simple-arm');
INSERT INTO txa_pl_libpq VALUES ($1, ($2::pg_catalog.int4)::pg_catalog.text) \bind 64 65 \g
COMMIT;
SELECT txanchor.take_commit_token('pl-folded-io-simple-arm') AS pl_token \gset
SELECT CASE WHEN split_part(:'pl_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'pl_token' END AS folded_io_simple_arm;
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-folded-io-second' \g
INSERT INTO txa_pl_libpq VALUES ($1, $2) \bind 66 'first' \g
INSERT INTO txa_pl_libpq VALUES ($1, ($2::pg_catalog.int4)::pg_catalog.text) \bind 67 68 \g
COMMIT \bind \g
SELECT txanchor.take_commit_token($1) AS pl_token \bind 'pl-folded-io-second' \gset
SELECT CASE WHEN split_part(:'pl_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'pl_token' END AS folded_io_second;
CREATE FUNCTION pl_evaluated_request() RETURNS text LANGUAGE sql IMMUTABLE
    RETURN 'pl-evaluated-arm';
CREATE FUNCTION pl_inline_request() RETURNS text LANGUAGE sql STABLE
    RETURN 'pl-inline-arm';
SELECT pl_evaluated_request(), pl_inline_request();
BEGIN;
SELECT txanchor.arm(pl_evaluated_request());
ROLLBACK;
BEGIN;
SELECT txanchor.arm(pl_inline_request());
ROLLBACK;
DROP FUNCTION pl_evaluated_request(), pl_inline_request();
SELECT id, op FROM txa_pl_libpq WHERE id BETWEEN 60 AND 68 ORDER BY id;
\set pl_result `:pl_client failed-bind-in-savepoint`
SELECT :'pl_result' AS failed_bind_in_savepoint;
\set pl_result `:pl_client savepoint-rollback-before-arm`
SELECT :'pl_result' AS savepoint_rollback_before_arm;
\set pl_result `:pl_client savepoint-release-control`
SELECT :'pl_result' AS savepoint_release_control;
\set pl_result `:pl_client folded-arm-after-bound-arm`
SELECT :'pl_result' AS folded_arm_after_bound_arm;
\set pl_result `:pl_client named-empty-after-proved`
SELECT :'pl_result' AS named_empty_after_proved;

-- 22. TXA-33 increment 3: no hook sees a Parse, so the parameter types of a
--     statement are known only at its Bind, and every Bind is classified when
--     its message ends.  An unnamed statement parsed after BEGIN and not bound
--     before arm blocks arm, also with a proved parameter type, whether the
--     Parse of an extended arm replaces it, a Close removes it or it is still
--     there when a named arm runs.  A Bind of a named statement with the same
--     text does not prove the unnamed one.  A named statement that a Close
--     removes without a Bind before an extended BEGIN, and a statement parsed
--     after arm and never bound, ran no input function of a parameter and
--     change nothing.  Each spelling of BEGIN that the grammar allows starts
--     a block that arm accepts.
\set pl_result `:pl_client unnamed-parse-before-arm`
SELECT :'pl_result' AS unnamed_parse_before_arm;
\set pl_result `:pl_client unnamed-close-before-arm`
SELECT :'pl_result' AS unnamed_close_before_arm;
\set pl_result `:pl_client unnamed-keep-before-arm`
SELECT :'pl_result' AS unnamed_keep_before_arm;
\set pl_result `:pl_client unnamed-unbound-named-same-text`
SELECT :'pl_result' AS unnamed_unbound_named_same_text;
\set pl_result `:pl_client named-parse-closed-before-begin`
SELECT :'pl_result' AS named_parse_closed_before_begin;
\set pl_result `:pl_client named-parse-after-arm`
SELECT :'pl_result' AS named_parse_after_arm;
\set pl_result `:pl_client unnamed-parse-after-arm`
SELECT :'pl_result' AS unnamed_parse_after_arm;
SELECT id, op FROM txa_pl_libpq WHERE id IN (70, 71) ORDER BY id;
\set pl_result `:pl_client begin-variants`
SELECT :'pl_result' AS begin_variants;

-- 23. A Bind that fails, here on the input of its parameter, leaves the
--     unnamed statement unproved.  The Parse of an extended BEGIN that
--     follows replaces it before BEGIN, so arm qualifies; after a named BEGIN
--     the Parse of the extended arm removes it, so arm is unproved.  In a
--     failed block PostgreSQL binds only a COMMIT or ROLLBACK without
--     parameters, so such a Bind proves the unnamed statement and arm after a
--     named BEGIN that follows the block qualifies.  A
--     PL/pgSQL function saves the plans of its statements with their text,
--     which need not parse as a statement: the message end that finds them
--     inside the implicit transaction must not parse that text.
SELECT $1::pg_catalog.int4 \bind 'x' \g
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'pl-after-failed-bind' \g
ROLLBACK;
BEGIN \parse pl_begin_after_failed
SELECT $1::pg_catalog.int4 \bind 'x' \g
\bind_named pl_begin_after_failed \g
SELECT txanchor.arm($1) \bind 'pl-named-after-failed-bind' \g
ROLLBACK;
BEGIN \bind \g
SELECT 1/0 \bind \g
COMMIT \bind \g
\bind_named pl_begin_after_failed \g
SELECT txanchor.arm($1) \bind 'pl-named-after-failed-block' \g
ROLLBACK;
\close_prepared pl_begin_after_failed
CREATE FUNCTION pl_start_variable() RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    start integer := 1;
    begin_at integer := 2;
BEGIN
    start := start + begin_at;
    RETURN start;
END $$;
SELECT pl_start_variable() AS start_variable \bind \g
DROP FUNCTION pl_start_variable();

-- 24. No hook sees parse analysis or planning, and the plan of
--     an API call shows only the constants they leave, so the call's text must
--     leave them nothing to run.  An argument other than an untyped string
--     literal or a parameter makes the call count as another statement: 24a an
--     old-style SQL function body that the planner inlines, 24b a CASE over a
--     typed literal, 24c GREATEST, 24d a subscript and 24e a cast, in arm; 24f
--     GREATEST in a write after arm and in a take.  24g: a SQL function that
--     the planner inlines around arm counts too.  24h: as before TXA-33,
--     neither a named argument nor NULL qualifies; the planner replaces a
--     strict call with a NULL argument by a constant, so that statement is no
--     call.  A backslash before a quote, here in a comment, does not, because
--     under another backslash_quote parsing such a text again could raise an
--     error; another backslash does.  A take ends each case, so that the next
--     BEGIN does not consume its result.  24i: libpq cases.  A Describe of a
--     prepared statement whose plan an invalidation made stale analyses it
--     again in the segment of an extended BEGIN and arm, and no hook sees that
--     analysis; arm qualifies as after the Describe of a valid statement.  The
--     parse trees that debug_print_parse logs show which Describe analysed.
CREATE FUNCTION pl_old_request() RETURNS text LANGUAGE sql STABLE
    AS $$SELECT 'pl-old-arm'$$;
CREATE FUNCTION pl_wrapped_arm(text) RETURNS text LANGUAGE sql
    RETURN txanchor.arm($1);
VACUUM (DISABLE_PAGE_SKIPPING);
BEGIN;
SELECT txanchor.arm(pl_old_request());
ROLLBACK;
SELECT txanchor.take_commit_token('pl-old-arm') AS old_body_take;
BEGIN;
SELECT txanchor.arm(CASE WHEN '1'::pg_catalog.int4 IS NULL THEN 'pl-case-null'
                         ELSE 'pl-case-arm' END);
ROLLBACK;
SELECT txanchor.take_commit_token('pl-case-arm') AS case_take;
BEGIN;
SELECT txanchor.arm(GREATEST('pl-greatest-arm', 'pl-greatest-a'));
ROLLBACK;
SELECT txanchor.take_commit_token('pl-greatest-arm') AS greatest_arm_take;
BEGIN;
SELECT txanchor.arm(('{pl-subscript-arm}'::pg_catalog.text[])[1]);
ROLLBACK;
SELECT txanchor.take_commit_token('pl-subscript-arm') AS subscript_take;
BEGIN;
SELECT txanchor.arm('pl-cast-arm'::pg_catalog.text);
ROLLBACK;
SELECT txanchor.take_commit_token('pl-cast-arm') AS cast_take;
BEGIN;
SELECT txanchor.arm('pl-greatest-write');
SELECT txanchor.capture_write('pl-greatest-write', GREATEST('op', 'a'), 'payload');
COMMIT;
SELECT txanchor.take_commit_token('pl-greatest-write') AS greatest_write_take;
BEGIN;
SELECT txanchor.arm('pl-greatest-take');
COMMIT;
SELECT txanchor.take_commit_token(GREATEST('pl-greatest-take', 'a')) AS greatest_take;
BEGIN;
SELECT pl_wrapped_arm('pl-wrapped-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-wrapped-arm') AS wrapped_take;
BEGIN;
SELECT txanchor.arm(request_id => 'pl-named-argument');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-named-argument') AS named_argument_take;
BEGIN;
SELECT txanchor.arm(NULL);
SELECT txanchor.arm('pl-null-then-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-null-then-arm') AS null_then_arm_take;
BEGIN;
SELECT txanchor.arm(/* \' */ 'pl-quote-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-quote-arm') AS quote_take;
BEGIN;
SELECT txanchor.arm(/* \ */ 'pl-backslash-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-backslash-arm') AS backslash_take;
DROP FUNCTION pl_old_request(), pl_wrapped_arm(text);
\set pl_result `:pl_client describe-stale-before-begin`
SELECT :'pl_result' AS describe_stale_before_begin;
\set pl_result `:pl_client describe-valid-before-begin`
SELECT :'pl_result' AS describe_valid_before_begin;

-- 25. The call-text rule, libpq cases first.  25a: a parameter declared
--     varchar reaches an API call through a relabel, which a custom plan
--     folds into a text constant and a generic plan keeps.  As before TXA-33
--     the call counts as another statement with either plan: arm through a
--     named statement in seven transactions, the plan cache switching to a
--     generic plan after five custom ones, and arm, capture_write and take
--     through the unnamed statement.  Text and untyped parameters qualify
--     with either plan.  25b: PostgreSQL analyses EXPLAIN, DECLARE, CREATE
--     TABLE AS and CALL at their Parse, and their Bind runs nothing until an
--     Execute.  Bound without an Execute between BEGIN and arm, such a
--     statement counts, and so does the Bind of a named one that an
--     invalidation made stale.  Parsed and never bound, it leaves arm
--     unproved; a SET bound without an Execute counts nowhere.  25c: an API
--     call in a simple query of several statements is judged by its own text,
--     which the statement's location and length cut from the query.  25d:
--     call texts of 1023 to 2000 bytes, each used twice, qualify.  25e: a
--     Describe between BEGIN and arm behaves as one before BEGIN.
VACUUM (DISABLE_PAGE_SKIPPING);
\set pl_result `:pl_client varchar-parameter-arm`
SELECT :'pl_result' AS varchar_parameter_arm;
\set pl_result `:pl_client text-parameter-arm`
SELECT :'pl_result' AS text_parameter_arm;
\set pl_result `:pl_client untyped-parameter-arm`
SELECT :'pl_result' AS untyped_parameter_arm;
\set pl_result `:pl_client varchar-unnamed-arm`
SELECT :'pl_result' AS varchar_unnamed_arm;
\set pl_result `:pl_client varchar-unnamed-write`
SELECT :'pl_result' AS varchar_unnamed_write;
\set pl_result `:pl_client varchar-unnamed-take`
SELECT :'pl_result' AS varchar_unnamed_take;
\set pl_result `:pl_client explain-bind-before-arm`
SELECT :'pl_result' AS explain_bind_before_arm;
\set pl_result `:pl_client declare-bind-before-arm`
SELECT :'pl_result' AS declare_bind_before_arm;
\set pl_result `:pl_client create-table-as-bind-before-arm`
SELECT :'pl_result' AS create_table_as_bind_before_arm;
\set pl_result `:pl_client named-explain-stale-bind-before-arm`
SELECT :'pl_result' AS named_explain_stale_bind_before_arm;
\set pl_result `:pl_client call-bind-before-arm`
SELECT :'pl_result' AS call_bind_before_arm;
\set pl_result `:pl_client explain-parse-before-arm`
SELECT :'pl_result' AS explain_parse_before_arm;
\set pl_result `:pl_client set-bind-before-arm`
SELECT :'pl_result' AS set_bind_before_arm;
\set pl_result `:pl_client multi-statement-write-first`
SELECT :'pl_result' AS multi_statement_write_first;
\set pl_result `:pl_client multi-statement-write-last`
SELECT :'pl_result' AS multi_statement_write_last;
\set pl_result `:pl_client long-call-texts`
SELECT :'pl_result' AS long_call_texts;
\set pl_result `:pl_client describe-stale-in-block`
SELECT :'pl_result' AS describe_stale_in_block;
\set pl_result `:pl_client describe-valid-in-block`
SELECT :'pl_result' AS describe_valid_in_block;

-- 25f. The text of a call with a backslash before a quote is not parsed
--      again, because with backslash_quote off, as here after the Parse, that
--      parse would raise an error.  The write counts as another statement and
--      raises none.
SELECT txanchor.capture_write($1, $2, E'pl\'bq') \parse pl_bq_write
SET backslash_quote = off;
BEGIN;
SELECT txanchor.arm('pl-bq-write');
\bind_named pl_bq_write 'pl-bq-write' 'op' \g
COMMIT;
SELECT txanchor.take_commit_token('pl-bq-write') AS bq_write_take;
RESET backslash_quote;
\close_prepared pl_bq_write

-- 25g. A call text that qualified once is kept, but the plan is checked each
--      time: after a search_path change the same text calls a SQL function
--      arm that the planner inlines around txanchor.arm, which counts.
CREATE SCHEMA pl_shadow;
CREATE FUNCTION pl_shadow.arm(text) RETURNS text LANGUAGE sql
    RETURN txanchor.arm($1);
SET search_path = txanchor, public;
BEGIN;
SELECT arm('pl-shadow-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-shadow-arm') AS shadow_first_take;
SET search_path = pl_shadow, txanchor, public;
BEGIN;
SELECT arm('pl-shadow-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-shadow-arm') AS shadow_second_take;
RESET search_path;
DROP SCHEMA pl_shadow CASCADE;

-- 25h. Literal forms that leave parse analysis nothing to run but the input
--      function of text qualify: parentheses, an escape string without a
--      backslash before a quote, a Unicode escape, dollar quoting and a
--      string continued on the next line.
BEGIN;
SELECT (txanchor.arm('pl-paren-arm'));
ROLLBACK;
SELECT txanchor.take_commit_token('pl-paren-arm') AS paren_take;
BEGIN;
SELECT txanchor.arm(E'pl-escape-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-escape-arm') AS escape_take;
BEGIN;
SELECT txanchor.arm(U&'pl\002Dunicode-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-unicode-arm') AS unicode_take;
BEGIN;
SELECT txanchor.arm($$pl-dollar-arm$$);
ROLLBACK;
SELECT txanchor.take_commit_token('pl-dollar-arm') AS dollar_take;
BEGIN;
SELECT txanchor.arm('pl-continued'
    '-arm');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-continued-arm') AS continued_take;

-- 25i. Statements that a function runs.  arm in a PL/pgSQL loop over a
--      query or in a cursor that OPEN opens, each a portal with a text of its
--      own, is refused, because the call of the function has counted, and so
--      is arm after it.  A variable in the query gives its cursor a parameter
--      list with fetch hooks, which shows no types, so that call counts.  A
--      write in such a loop after arm leaves the capture unsupported.  No text
--      raises an error when it is parsed again.
CREATE FUNCTION pl_loop_arm() RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    r record;
    c refcursor;
    verdict text;
    request text := 'pl-loop-variable-arm';
BEGIN
    FOR r IN SELECT txanchor.arm('pl-loop-arm') AS verdict LOOP
        RAISE NOTICE 'loop arm: %', r.verdict;
    END LOOP;
    OPEN c FOR SELECT txanchor.arm('pl-open-arm');
    FETCH c INTO verdict;
    CLOSE c;
    RAISE NOTICE 'open arm: %', verdict;
    FOR r IN SELECT txanchor.arm(request) AS verdict LOOP
        RAISE NOTICE 'loop arm with a variable: %', r.verdict;
    END LOOP;
END $$;
BEGIN;
SELECT pl_loop_arm();
SELECT txanchor.arm('pl-after-loop');
ROLLBACK;
SELECT txanchor.take_commit_token('pl-loop-arm') AS loop_arm_take;
SELECT txanchor.take_commit_token('pl-after-loop') AS after_loop_take;
BEGIN;
SELECT txanchor.arm('pl-loop-write');
DO $$
DECLARE
    r record;
BEGIN
    FOR r IN SELECT txanchor.capture_write('pl-loop-write', 'op', 'payload') AS verdict LOOP
        RAISE NOTICE 'loop write: %', r.verdict;
    END LOOP;
END $$;
COMMIT;
SELECT txanchor.take_commit_token('pl-loop-write') AS loop_write_take;
DROP FUNCTION pl_loop_arm();

-- 26. TXA-52, C3.  The extension parses again the text of arm, of application
--     DML and of every utility statement in an armed transaction with
--     application DML.  libpq cases P-1 to P-9 record today's tokens and
--     refusals for such texts in many forms, each used twice in a row.  P-7 and
--     P-8 also count the notices about an identifier longer than 63 bytes that
--     every parse of such a text sends.  Each case vacuums the catalogues first.
--     The cases run in a database of their own, so that their tables and
--     catalogue changes leave this database as it was for the later suites.
SET client_min_messages = warning;
DROP DATABASE IF EXISTS regression_txa_c3;
RESET client_min_messages;
CREATE DATABASE regression_txa_c3;
\set c3_home :DBNAME
\c regression_txa_c3
CREATE EXTENSION pg_txanchor;
CREATE TABLE txa_c3(id integer PRIMARY KEY, v text);
INSERT INTO txa_c3 VALUES (1, 'one');
CREATE SCHEMA txa_c3_other;
CREATE TABLE txa_c3_other.txa_c3(id integer PRIMARY KEY, v text);
CREATE TABLE txa_c3_p4(id integer PRIMARY KEY, v text);
CREATE TABLE txa_c3_other.txa_c3_p4(id integer PRIMARY KEY, v text);
CREATE TABLE txa_c3_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx(id integer PRIMARY KEY, v text);
INSERT INTO txa_c3_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx VALUES (1, 'one');
CREATE TABLE txa_c3_rule(id integer, v text);
CREATE RULE txa_c3_rule_update AS ON INSERT TO txa_c3_rule DO INSTEAD
    UPDATE txa_c3 SET v = NEW.v WHERE id = NEW.id;
\set c3_client 'python3 ' :abs_srcdir '/libpq_protocol_client.py ' :DBNAME
\set c3_result `:c3_client c3-arm-texts`
SELECT :'c3_result' AS c3_arm_texts;
\set c3_result `:c3_client c3-dml-texts`
SELECT :'c3_result' AS c3_dml_texts;
\set c3_result `:c3_client c3-commit-texts`
SELECT :'c3_result' AS c3_commit_texts;
\set c3_result `:c3_client c3-search-path`
SELECT :'c3_result' AS c3_search_path;
\set c3_result `:c3_client c3-backslash-quote`
SELECT :'c3_result' AS c3_backslash_quote;
\set c3_result `:c3_client c3-many-texts`
SELECT :'c3_result' AS c3_many_texts;
\set c3_result `:c3_client c3-long-identifier`
SELECT :'c3_result' AS c3_long_identifier;
\set c3_result `:c3_client c3-text-lengths`
SELECT :'c3_result' AS c3_text_lengths;
\set c3_result `:c3_client c3-rule`
SELECT :'c3_result' AS c3_rule;
SELECT id, v FROM txa_c3 ORDER BY id;
\c :c3_home
DROP DATABASE regression_txa_c3 WITH (FORCE);

-- 27. TXA-32: between the end of an armed transaction and take, an idle
--     backend runs transactions of PostgreSQL's own that no hook sees.  It
--     delivers a notification to a listening session, and it accepts
--     invalidation messages when the queue asks it to catch up.  take after
--     them still returns the outcome: the token after COMMIT, ABORTED after
--     ROLLBACK.  Controls: a transaction that a message of the client starts
--     still ends the result when no hook sees it, here an empty query and an
--     Execute of a cursor held from an earlier transaction, committed by its
--     Sync.  A message that fails before it starts a transaction, a Bind of a
--     statement that does not exist, changes neither: a notification after it
--     leaves the outcome, and an empty query after it ends the outcome.  A
--     notification that arrives while the message that ends the armed
--     transaction runs is read just before ReadyForQuery and leaves the
--     outcome too; that message ends the transaction with ROLLBACK.  The
--     catch-up case creates temporary tables in a database of its
--     own, whose invalidation messages reach this backend too, so that their
--     catalogue changes leave this database as it was for the later suites.
\set pl_result `:pl_client notify-before-take`
SELECT :'pl_result' AS notify_before_take;
\set pl_result `:pl_client notify-after-rollback-before-take`
SELECT :'pl_result' AS notify_after_rollback_before_take;
\set pl_result `:pl_client empty-query-before-take`
SELECT :'pl_result' AS empty_query_before_take;
\set pl_result `:pl_client held-execute-before-take`
SELECT :'pl_result' AS held_execute_before_take;
\set pl_result `:pl_client failed-bind-notify-before-take`
SELECT :'pl_result' AS failed_bind_notify_before_take;
\set pl_result `:pl_client failed-bind-empty-query-before-take`
SELECT :'pl_result' AS failed_bind_empty_query_before_take;
\set pl_result `:pl_client notify-before-ready`
SELECT :'pl_result' AS notify_before_ready;
SET client_min_messages = warning;
DROP DATABASE IF EXISTS regression_txa_32;
RESET client_min_messages;
CREATE DATABASE regression_txa_32;
\set pl_result `:pl_client catchup-before-take`
SELECT :'pl_result' AS catchup_before_take;
DROP DATABASE regression_txa_32 WITH (FORCE);
SELECT id, op FROM txa_pl_libpq WHERE id >= 80 ORDER BY id;

SELECT id, op FROM txa_pl ORDER BY id;
DROP TABLE txa_pl_deferred, txa_pl, txa_pl_libpq;
DROP SEQUENCE txa_pl_seq;
DROP EXTENSION pg_txanchor CASCADE;
