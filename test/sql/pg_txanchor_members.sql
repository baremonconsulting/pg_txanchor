-- TXA-52: changes of the extension's members while connections call the API.
-- The extension recognises an API call only when the called function is a
-- member of pg_txanchor in schema txanchor.  ALTER EXTENSION ADD and DROP
-- FUNCTION change only pg_depend.  These cases record how the connection
-- that calls the API sees such changes, made by itself (M-4, M-4b) or by
-- another connection (the members cases of libpq_protocol_client.py), and
-- that a run of captures in one connection stays exact (M-7).  A later change
-- may make these checks cheaper, but it must not change any of the results.
--
-- The suite runs in two databases of its own, one with the default version and one
-- with version 0.2.0, which keeps receipts.  Every case of the client puts the
-- API functions back into schema txanchor and into the extension when it
-- ends, also when it fails, and the suite checks the members of both
-- databases before it drops anything.
SET client_min_messages = warning;
DROP DATABASE IF EXISTS regression_txa_members WITH (FORCE);
DROP DATABASE IF EXISTS regression_txa_members_receipt WITH (FORCE);
RESET client_min_messages;
CREATE DATABASE regression_txa_members;
CREATE DATABASE regression_txa_members_receipt;
\set mb_home :DBNAME
\getenv abs_srcdir PG_ABS_SRCDIR
\set mb_client 'python3 ' :abs_srcdir '/libpq_protocol_client.py regression_txa_members '
\set mb_receipt 'python3 ' :abs_srcdir '/libpq_protocol_client.py regression_txa_members_receipt '
-- After a change of the members, VACUUM of the touched catalogues sets every
-- hint bit and removes the dead tuples, so that no catalogue lookup of a
-- later arm() can write WAL before the arm.  VACUUM also sends invalidation
-- messages, which every connection reads at the start of its next
-- transaction.
\set mb_vacuum 'VACUUM pg_catalog.pg_depend, pg_catalog.pg_proc, pg_catalog.pg_namespace, pg_catalog.pg_extension, pg_catalog.pg_class, pg_catalog.pg_type, pg_catalog.pg_attribute'

\c regression_txa_members_receipt
CREATE EXTENSION pg_txanchor VERSION '0.2.0';
:mb_vacuum;
\c regression_txa_members
CREATE EXTENSION pg_txanchor;
:mb_vacuum;

-- One whole capture warms this new backend's caches, so that no cold
-- catalogue lookup writes WAL in a transaction that a case checks.
\o /dev/null
BEGIN;
SELECT txanchor.arm('mb-warm');
SELECT txanchor.capture_write('mb-warm', 'op', 'payload');
COMMIT;
SELECT txanchor.take_commit_token('mb-warm');
\o

-- An armed transaction that rolls back leaves its outcome for take.  Any
-- other statement discards it and counts as an effect before arm in its own
-- transaction, which for BEGIN is the next block.  So every armed block below
-- that rolls back is followed by take.

-- M-4 a) The connection's own DROP of arm(text) and a call in the same
--    transaction, just after a call of arm(text) in a transaction of its own:
--    the call sees the DROP and refuses as a call of a function outside the
--    extension, not as an arm after an effect.
BEGIN;
SELECT txanchor.arm('m4a-warm') AS m4a_warm;
ROLLBACK;
SELECT txanchor.take_commit_token('m4a-warm') AS m4a_warm_take;
BEGIN;
ALTER EXTENSION pg_txanchor DROP FUNCTION txanchor.arm(text);
SELECT txanchor.arm('m4a') AS m4a_dropped;
ROLLBACK;

-- M-4 b) The same, then a call in the next transaction, where the
--    rolled-back DROP is gone.  The VACUUM after the first call comes before
--    the case, so that the case starts from new invalidation messages.
BEGIN;
SELECT txanchor.arm('m4b-warm') AS m4b_warm;
ROLLBACK;
SELECT txanchor.take_commit_token('m4b-warm') AS m4b_warm_take;
:mb_vacuum;
BEGIN;
ALTER EXTENSION pg_txanchor DROP FUNCTION txanchor.arm(text);
SELECT txanchor.arm('m4b') AS m4b_dropped;
ROLLBACK;
BEGIN;
SELECT txanchor.arm('m4b-next') AS m4b_next;
ROLLBACK;
SELECT txanchor.take_commit_token('m4b-next') AS m4b_next_take;

-- M-4 c) The connection's own committed DROP, a call in the next
--    transaction, ADD, and a whole capture.
BEGIN;
SELECT txanchor.arm('m4c-warm') AS m4c_warm;
ROLLBACK;
SELECT txanchor.take_commit_token('m4c-warm') AS m4c_warm_take;
ALTER EXTENSION pg_txanchor DROP FUNCTION txanchor.arm(text);
BEGIN;
SELECT txanchor.arm('m4c') AS m4c_dropped;
ROLLBACK;
ALTER EXTENSION pg_txanchor ADD FUNCTION txanchor.arm(text);
:mb_vacuum;
BEGIN;
SELECT txanchor.arm('m4c-added') AS m4c_added;
SELECT txanchor.capture_write('m4c-added', 'op', 'payload') AS m4c_write;
COMMIT;
SELECT txanchor.take_commit_token('m4c-added') AS mb_token \gset
SELECT split_part(:'mb_token', ':', 1) || ':' || split_part(:'mb_token', ':', 2) || ':' ||
       split_part(:'mb_token', ':', 3) AS m4c_token;

-- M-4 b, twin) arm(text) is not a member.  The connection's own ADD and a
--    call in the same transaction, then a call in the next transaction, where
--    the rolled-back ADD is gone.
ALTER EXTENSION pg_txanchor DROP FUNCTION txanchor.arm(text);
:mb_vacuum;
BEGIN;
SELECT txanchor.arm('m4t-warm') AS m4t_warm;
ROLLBACK;
:mb_vacuum;
BEGIN;
ALTER EXTENSION pg_txanchor ADD FUNCTION txanchor.arm(text);
SELECT txanchor.arm('m4t') AS m4t_added;
ROLLBACK;
BEGIN;
SELECT txanchor.arm('m4t-next') AS m4t_next;
ROLLBACK;

-- M-4b) The twin with a savepoint between the ADD and the call.
BEGIN;
SELECT txanchor.arm('m4s-warm') AS m4s_warm;
ROLLBACK;
:mb_vacuum;
BEGIN;
ALTER EXTENSION pg_txanchor ADD FUNCTION txanchor.arm(text);
SAVEPOINT s;
SELECT txanchor.arm('m4s') AS m4s_added;
ROLLBACK;
BEGIN;
SELECT txanchor.arm('m4s-next') AS m4s_next;
ROLLBACK;
ALTER EXTENSION pg_txanchor ADD FUNCTION txanchor.arm(text);
:mb_vacuum;

-- M-4b, mirror) arm(text) is a member again.  The connection's own DROP, a
--    savepoint and a call, then a call in the next transaction.
BEGIN;
SELECT txanchor.arm('m4m-warm') AS m4m_warm;
ROLLBACK;
SELECT txanchor.take_commit_token('m4m-warm') AS m4m_warm_take;
:mb_vacuum;
BEGIN;
ALTER EXTENSION pg_txanchor DROP FUNCTION txanchor.arm(text);
SAVEPOINT s;
SELECT txanchor.arm('m4m') AS m4m_dropped;
ROLLBACK;
BEGIN;
SELECT txanchor.arm('m4m-next') AS m4m_next;
ROLLBACK;
SELECT txanchor.take_commit_token('m4m-next') AS m4m_next_take;

-- M-7) Three whole captures in a row in one connection, each with an exact
--    token.
:mb_vacuum;
BEGIN;
SELECT txanchor.arm('m7-1') AS m7_1_arm;
SELECT txanchor.capture_write('m7-1', 'op', 'payload') AS m7_1_write;
COMMIT;
SELECT txanchor.take_commit_token('m7-1') AS mb_token \gset
SELECT split_part(:'mb_token', ':', 1) || ':' || split_part(:'mb_token', ':', 2) || ':' ||
       split_part(:'mb_token', ':', 3) AS m7_1_token;
BEGIN;
SELECT txanchor.arm('m7-2') AS m7_2_arm;
SELECT txanchor.capture_write('m7-2', 'op', 'payload') AS m7_2_write;
COMMIT;
SELECT txanchor.take_commit_token('m7-2') AS mb_token \gset
SELECT split_part(:'mb_token', ':', 1) || ':' || split_part(:'mb_token', ':', 2) || ':' ||
       split_part(:'mb_token', ':', 3) AS m7_2_token;
BEGIN;
SELECT txanchor.arm('m7-3') AS m7_3_arm;
SELECT txanchor.capture_write('m7-3', 'op', 'payload') AS m7_3_write;
COMMIT;
SELECT txanchor.take_commit_token('m7-3') AS mb_token \gset
SELECT split_part(:'mb_token', ':', 1) || ':' || split_part(:'mb_token', ':', 2) || ':' ||
       split_part(:'mb_token', ':', 3) AS m7_3_token;

-- Changes made by a second connection B while connection A calls the API, in
-- the default version.
\set mb_result `:mb_client members-between`
SELECT :'mb_result' AS members_between;
\set mb_result `:mb_client members-bind-execute`
SELECT :'mb_result' AS members_bind_execute;
\set mb_result `:mb_client members-unrelated`
SELECT :'mb_result' AS members_unrelated;
\set mb_result `:mb_client members-moved-arm`
SELECT :'mb_result' AS members_moved_arm;
\set mb_result `:mb_client members-stale-name`
SELECT :'mb_result' AS members_stale_name;
\set mb_result `:mb_client members-moved-bind-execute`
SELECT :'mb_result' AS members_moved_bind_execute;
\set mb_result `:mb_client members-user-function`
SELECT :'mb_result' AS members_user_function;
\set mb_result `:mb_client members-depend-locked`
SELECT :'mb_result' AS members_depend_locked;
\set mb_result `:mb_client members-many-functions`
SELECT :'mb_result' AS members_many_functions;
\set mb_result `:mb_client members-recreate`
SELECT :'mb_result' AS members_recreate;

-- A case that fails after B removed arm(text) still puts it back.
\set mb_result `:mb_client members-failed-case`
SELECT :'mb_result' AS members_failed_case;
SELECT EXISTS (SELECT FROM pg_catalog.pg_depend
               WHERE classid = 'pg_catalog.pg_proc'::pg_catalog.regclass
                 AND objid = 'txanchor.arm(text)'::pg_catalog.regprocedure
                 AND deptype = 'e') AS arm_restored;

-- The same in version 0.2.0, for capture_write with a receipt.
\set mb_result `:mb_receipt members-between-receipt`
SELECT :'mb_result' AS members_between_receipt;
\set mb_result `:mb_receipt members-in-transaction-rc`
SELECT :'mb_result' AS members_in_transaction_rc;
\set mb_result `:mb_receipt members-in-transaction-rr`
SELECT :'mb_result' AS members_in_transaction_rr;
\set mb_result `:mb_receipt members-moved-write`
SELECT :'mb_result' AS members_moved_write;
\set mb_result `:mb_receipt members-prepared`
SELECT :'mb_result' AS members_prepared;
\set mb_result `:mb_receipt members-queue-reset`
SELECT :'mb_result' AS members_queue_reset;

-- Every function of schema txanchor and whether it is a member, then
-- anything a case left behind elsewhere.  Only then the extensions go.
SELECT p.oid::pg_catalog.regprocedure AS function,
       EXISTS (SELECT FROM pg_catalog.pg_depend d
               WHERE d.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass
                 AND d.objid = p.oid AND d.deptype = 'e') AS member
FROM pg_catalog.pg_proc p
WHERE p.pronamespace = 'txanchor'::pg_catalog.regnamespace
ORDER BY p.oid::pg_catalog.regprocedure::text;
SELECT count(*) AS left_behind FROM pg_catalog.pg_proc
WHERE (proname IN ('arm', 'capture_write', 'take_commit_token') AND
       pronamespace <> 'txanchor'::pg_catalog.regnamespace) OR
      proname IN ('m8e_fn') OR proname LIKE 'm12\_f%';
SELECT pg_catalog.to_regnamespace('txanchor_moved') IS NULL AS schema_back;
DROP EXTENSION pg_txanchor CASCADE;
\c regression_txa_members_receipt
SELECT p.oid::pg_catalog.regprocedure AS function,
       EXISTS (SELECT FROM pg_catalog.pg_depend d
               WHERE d.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass
                 AND d.objid = p.oid AND d.deptype = 'e') AS member
FROM pg_catalog.pg_proc p
WHERE p.pronamespace = 'txanchor'::pg_catalog.regnamespace
ORDER BY p.oid::pg_catalog.regprocedure::text;
SELECT count(*) AS left_behind FROM pg_catalog.pg_proc
WHERE proname IN ('arm', 'capture_write', 'take_commit_token') AND
      pronamespace <> 'txanchor'::pg_catalog.regnamespace;
SELECT pg_catalog.to_regnamespace('txanchor_moved') IS NULL AS schema_back;
SELECT count(*) AS prepared_left FROM pg_catalog.pg_prepared_xacts;
DROP EXTENSION pg_txanchor CASCADE;
\c :mb_home
DROP DATABASE regression_txa_members WITH (FORCE);
DROP DATABASE regression_txa_members_receipt WITH (FORCE);
