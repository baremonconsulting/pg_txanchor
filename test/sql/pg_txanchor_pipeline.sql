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
--    is still present when BEGIN runs, so the protocol is unproved.
BEGIN \parse pl_begin
SELECT $1::pg_catalog.inet \parse ''
\bind_named pl_begin \g
SELECT txanchor.arm($1) \bind 'pl-unnamed-unproved' \g
INSERT INTO txa_pl VALUES ($1, $2) \bind 3 'unnamed-unproved' \g
COMMIT;
SELECT txanchor.take_commit_token('pl-unnamed-unproved');
\close_prepared pl_begin

-- 4. Conservative rule: after an unproved Parse, an extended BEGIN stays
--    unproved even though its own Parse replaced the unnamed statement.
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
--    so the unnamed statement with an unproved parameter type survives and
--    blocks the proof of the extended BEGIN that follows.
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
--     empty or comment-only unnamed statement with a declared inet parameter
--     is stored without parse analysis, so no hook sees its Parse.  It is
--     still present when an extended BEGIN from a named statement runs, so
--     that BEGIN stays unproved.  The extension cannot see the declared types,
--     so an empty Parse without parameters counts too.  Case 11 writes to its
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

SELECT id, op FROM txa_pl ORDER BY id;
DROP TABLE txa_pl_deferred, txa_pl, txa_pl_libpq;
DROP SEQUENCE txa_pl_seq;
DROP EXTENSION pg_txanchor CASCADE;
