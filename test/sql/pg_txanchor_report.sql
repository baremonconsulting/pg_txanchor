-- TXA-44: delivery of the commit outcome in the reported parameter
-- pg_txanchor.commit_token (report mode, extension version 0.6.0).

-- T1, T37. Version 0.5.0 reports its own profile, and the negotiation query
-- finds no arm(text, text), so its second column is NULL.
CREATE EXTENSION pg_txanchor VERSION '0.5.0';
SELECT txanchor.capabilities();
SELECT txanchor.capabilities() AS capabilities,
       pg_catalog.has_function_privilege(
         pg_catalog.to_regprocedure('txanchor.arm(text, text)'), 'EXECUTE') AS report_allowed;

-- T2. Privileges granted on 0.5.0 survive the update to 0.6.0, which adds
-- arm(text, text) without granting it to anyone.
CREATE ROLE regress_txa_report_user;
GRANT USAGE ON SCHEMA txanchor TO regress_txa_report_user;
GRANT EXECUTE ON FUNCTION txanchor.capabilities(), txanchor.arm(text),
    txanchor.take_commit_token(text) TO regress_txa_report_user;
SELECT source, path FROM pg_extension_update_paths('pg_txanchor')
WHERE target = '0.6.0' AND source IN ('0.4.0', '0.5.0') ORDER BY source;
ALTER EXTENSION pg_txanchor UPDATE TO '0.6.0';
SELECT txanchor.capabilities();
SELECT has_function_privilege('regress_txa_report_user', 'txanchor.arm(text)', 'EXECUTE') AS kept_arm,
       has_function_privilege('regress_txa_report_user', 'txanchor.capabilities()', 'EXECUTE') AS kept_capabilities,
       has_function_privilege('regress_txa_report_user', 'txanchor.arm(text, text)', 'EXECUTE') AS report_granted,
       has_function_privilege('public', 'txanchor.arm(text, text)', 'EXECUTE') AS public_report;

-- T37. A role that may call arm(text) but not arm(text, text) reads false
-- and stays with take; after the grant it reads true.
SET ROLE regress_txa_report_user;
SELECT txanchor.capabilities() AS capabilities,
       pg_catalog.has_function_privilege(
         pg_catalog.to_regprocedure('txanchor.arm(text, text)'), 'EXECUTE') AS report_allowed;
RESET ROLE;
GRANT EXECUTE ON FUNCTION txanchor.arm(text, text) TO regress_txa_report_user;
SET ROLE regress_txa_report_user;
SELECT pg_catalog.has_function_privilege(
         pg_catalog.to_regprocedure('txanchor.arm(text, text)'), 'EXECUTE') AS report_allowed;
RESET ROLE;

-- T2. The updated catalogue equals a fresh installation of the same
-- version: the extension's members, the attributes of its functions, their
-- privileges for PUBLIC and the owner, and the comments.  Grants to other
-- roles are left out here; they were checked above.  The rest of the suite
-- runs with the objects of 0.6.0, which a database keeps until it is
-- updated; pg_txanchor_negotiate checks the update to the next version.
CREATE TEMP VIEW txa_image AS
SELECT pg_describe_object(d.classid, d.objid, d.objsubid) AS member,
       p.prorettype::regtype::text AS result_type, p.prosrc, p.provolatile,
       p.proparallel, p.proisstrict, p.prosecdef, p.proleakproof,
       p.proconfig::text AS config,
       (SELECT string_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE 'OWNER' END ||
                          '=' || a.privilege_type, ',' ORDER BY 1)
        FROM aclexplode(p.proacl) AS a
        WHERE a.grantee = 0 OR a.grantee = p.proowner) AS privileges,
       pg_catalog.obj_description(d.objid, d.classid::regclass::text) AS description
FROM pg_depend AS d
LEFT JOIN pg_proc AS p ON d.classid = 'pg_proc'::regclass AND p.oid = d.objid
WHERE d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e' AND
      d.refobjid = (SELECT oid FROM pg_extension WHERE extname = 'pg_txanchor');
CREATE TEMP TABLE txa_updated AS SELECT * FROM txa_image;
DROP EXTENSION pg_txanchor;
CREATE EXTENSION pg_txanchor VERSION '0.6.0';
SELECT extversion FROM pg_extension WHERE extname = 'pg_txanchor';
SELECT member FROM txa_image ORDER BY member;
SELECT 'only updated' AS side, * FROM (SELECT * FROM txa_updated EXCEPT SELECT * FROM txa_image) AS u
UNION ALL
SELECT 'only fresh', * FROM (SELECT * FROM txa_image EXCEPT SELECT * FROM txa_updated) AS f;
SELECT member, prosrc, provolatile, proparallel, proisstrict, prosecdef, privileges, description
FROM txa_image WHERE member IN ('function txanchor.arm(text,text)', 'function txanchor.capabilities()')
ORDER BY member;
DROP TABLE txa_updated;
DROP VIEW txa_image;

-- T3. Only the delivery 'report' is accepted.  The request ID is checked
-- first, then the delivery, before any other check: another value refuses
-- even outside a transaction.
SELECT txanchor.arm('rp-outside', 'take');
SELECT txanchor.arm('rp-outside', 'REPORT');
SELECT txanchor.arm('rp-outside', '');
SELECT txanchor.arm('rp bad', 'take');
SELECT txanchor.arm(repeat('a', 65), 'report');
SELECT txanchor.arm('rp-outside', 'report');

-- A refused delivery arms nothing and is no effect before arm, so arm(text)
-- still arms the transaction.
BEGIN;
SELECT txanchor.arm('rp-take', 'take');
SELECT txanchor.arm('rp-take', 'x');
SELECT txanchor.arm('rp-take');
COMMIT;
SELECT txanchor.take_commit_token('rp-take');

-- arm is STRICT: the planner folds a call with a NULL argument into a
-- constant, which counts as another statement, as for arm(NULL).
BEGIN;
SELECT txanchor.arm('rp-null', NULL);
SELECT txanchor.arm('rp-null-then-arm', 'report');
ROLLBACK;

-- A named argument is no controlled call, as for arm(text).
BEGIN;
SELECT txanchor.arm(request_id => 'rp-named', delivery => 'report');
ROLLBACK;

-- T19. The parameter exists once the library is loaded, starts empty, and
-- has a row in neither SHOW ALL nor pg_settings, not even for a superuser.
-- Only a role with the privileges of pg_read_all_settings may examine it.
SHOW pg_txanchor.commit_token;
SELECT count(*) AS settings_rows FROM pg_settings WHERE name LIKE 'pg_txanchor%';
SET ROLE regress_txa_report_user;
SHOW pg_txanchor.commit_token;
SELECT current_setting('pg_txanchor.commit_token');
SELECT current_setting('pg_txanchor.commit_token', true);
SELECT count(*) AS settings_rows FROM pg_settings WHERE name LIKE 'pg_txanchor%';
RESET ROLE;

-- T20. No statement can set the parameter, and the prefix pg_txanchor is
-- reserved.
SET pg_txanchor.commit_token = 'R1:1:forged:TXA1';
RESET pg_txanchor.commit_token;
SELECT set_config('pg_txanchor.commit_token', 'R1:1:forged:TXA1', false);
-- ALTER SYSTEM and ALTER ROLE would keep a value that they accepted, so they
-- run only after set_config has failed as it must.
\if :ERROR
ALTER SYSTEM SET pg_txanchor.commit_token = 'R1:1:forged:TXA1';
ALTER ROLE regress_txa_report_user SET pg_txanchor.commit_token = 'R1:1:forged:TXA1';
\endif
SET pg_txanchor.anything = 'x';
SHOW pg_txanchor.commit_token;

-- T24, T19, T20.  In a new backend that loads the library lazily and never
-- arms with report, the server sends no ParameterStatus for the parameter
-- and SHOW ALL has no row for it.  A value given with -c at connection
-- start is a placeholder until the library loads; the load drops it with a
-- warning, so the parameter starts empty, and it drops any other
-- placeholder under the reserved prefix.
\getenv abs_srcdir PG_ABS_SRCDIR
\set rp_client 'python3 ' :abs_srcdir '/libpq_protocol_client.py ' :DBNAME
\set rp_result `:rp_client report-unreported-take`
SELECT :'rp_result' AS unreported_take;
\set rp_result `:rp_client report-connect-option`
SELECT :'rp_result' AS connect_option;

-- Publication.  The end of the message that ends a transaction armed with
-- report publishes R1:<seq>:<request ID>:<outcome>.  This superuser reads it
-- in its own session with current_setting, in a later statement.  A report
-- arm's reply holds a random sequence number, so every successful arm goes
-- to a variable with \gset and is checked after its transaction.
CREATE TABLE rp_rows(id integer PRIMARY KEY, op text NOT NULL);
CREATE TABLE rp_parent(id integer PRIMARY KEY);
CREATE TABLE rp_child(id integer PRIMARY KEY,
                      parent integer REFERENCES rp_parent DEFERRABLE INITIALLY DEFERRED);
-- Earlier statements leave dead catalogue tuples.  Remove them so that arm()'s
-- catalogue lookups cannot prune a page and write WAL before the arm.
VACUUM (DISABLE_PAGE_SKIPPING);

-- T5. The value pairs the arm's sequence number and request ID with the
-- token that take would return, for this transaction's XID.  The sequence
-- number has no leading zeros, and this first report arm of the backend draws
-- it below 2^52.  On a primary, validate() returns TOPOLOGY_CHANGED for a
-- well-formed token of this cluster and database.
BEGIN;
SELECT txanchor.arm('rp-t05', 'report') AS t05_arm \gset
SELECT txanchor.capture_write('rp-t05', 'op-t05', 'payload');
SELECT pg_current_xact_id_if_assigned() AS t05_xid \gset
COMMIT;
SELECT current_setting('pg_txanchor.commit_token') AS t05 \gset
SELECT :'t05_arm' ~ '^ARMED:(0|[1-9][0-9]*)$' AS armed,
       split_part(:'t05_arm', ':', 2)::numeric < 2::numeric ^ 52 AS below_2_52,
       split_part(:'t05', ':', 1) = 'R1' AS r1,
       split_part(:'t05', ':', 2) = split_part(:'t05_arm', ':', 2) AS same_seq,
       split_part(:'t05', ':', 3) = 'rp-t05' AS same_id,
       substring(:'t05' from '^R1:[0-9]+:rp-t05:(TXA1:v2:exact):') IS NOT NULL AS exact_v2,
       split_part(:'t05', ':', 10) = :'t05_xid' AS same_xid,
       split_part(:'t05', ':', 15) = 'rp-t05' AS token_id,
       (SELECT outcome FROM txanchor.validate(
          substring(:'t05' from '^R1:[0-9]+:rp-t05:(.*)$'))) AS validated;

-- T13. take after the publication finds nothing: the outcome is delivered
-- once, by one channel.
SELECT txanchor.take_commit_token('rp-t05');

-- T7, T4. Each arm with report takes the next sequence number.  A refused
-- arm takes none: outside a block, in a savepoint, after an effect, and in a
-- transaction that is armed already, whichever arm armed it.  take consumes
-- the outcome of the transaction armed with arm(text), since a BEGIN that
-- finds a result pending counts as an effect before the next arm.
BEGIN;
SELECT txanchor.arm('rp-t07a', 'report') AS t07a \gset
ROLLBACK;
SELECT txanchor.arm('rp-t07-outside', 'report');
BEGIN;
SAVEPOINT rp_savepoint;
SELECT txanchor.arm('rp-t07-savepoint', 'report');
ROLLBACK;
BEGIN;
INSERT INTO rp_rows VALUES (7, 'effect');
SELECT txanchor.arm('rp-t07-effect', 'report');
ROLLBACK;
BEGIN;
SELECT txanchor.arm('rp-t07b', 'report') AS t07b \gset
SELECT txanchor.arm('rp-t07-again', 'report');
ROLLBACK;
BEGIN;
SELECT txanchor.arm('rp-t07-take');
SELECT txanchor.arm('rp-t07-again', 'report');
ROLLBACK;
SELECT txanchor.take_commit_token('rp-t07-take');
BEGIN;
SELECT txanchor.arm('rp-t07c', 'report') AS t07c \gset
ROLLBACK;
SELECT :'t07a' ~ '^ARMED:' AND :'t07b' ~ '^ARMED:' AND :'t07c' ~ '^ARMED:' AS armed,
       split_part(:'t07b', ':', 2)::numeric - split_part(:'t07a', ':', 2)::numeric AS step_ab,
       split_part(:'t07c', ':', 2)::numeric - split_part(:'t07b', ':', 2)::numeric AS step_bc;

-- T15. ROLLBACK, an error in the block and a write rolled back to a
-- savepoint each publish the outcome that take returns for the same
-- transaction armed with arm(text).
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t07c', ':', 2) || ':rp-t07c:UNAVAILABLE:ABORTED' AS rollback_published;
BEGIN;
SELECT txanchor.arm('rp-t15-error', 'report') AS t15_error \gset
SELECT 1 / 0;
ROLLBACK;
SELECT :'t15_error' ~ '^ARMED:' AS armed,
       current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t15_error', ':', 2) || ':rp-t15-error:UNAVAILABLE:ABORTED' AS error_published;
BEGIN;
SELECT txanchor.arm('rp-t15-take');
SAVEPOINT rp_savepoint;
SELECT txanchor.capture_write('rp-t15-take', 'op-t15-take', 'payload');
ROLLBACK TO SAVEPOINT rp_savepoint;
COMMIT;
SELECT txanchor.take_commit_token('rp-t15-take') AS t15_take \gset
BEGIN;
SELECT txanchor.arm('rp-t15-report', 'report') AS t15_report \gset
SAVEPOINT rp_savepoint;
SELECT txanchor.capture_write('rp-t15-report', 'op-t15-report', 'payload');
ROLLBACK TO SAVEPOINT rp_savepoint;
COMMIT;
SELECT :'t15_take' AS take_outcome,
       current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t15_report', ':', 2) || ':rp-t15-report:' || :'t15_take' AS same_as_take;

-- T16. PREPARE TRANSACTION publishes TWO_PHASE.  COMMIT AND CHAIN ends the
-- armed transaction with UNSUPPORTED_EFFECT and publishes in the chained
-- transaction; T31: the value is no transactional setting, so a ROLLBACK of
-- that transaction keeps it.
BEGIN;
SELECT txanchor.arm('rp-t16-prepare', 'report') AS t16_prepare \gset
SELECT txanchor.capture_write('rp-t16-prepare', 'op-t16-prepare', 'payload');
PREPARE TRANSACTION 'rp-t16-prepare';
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t16_prepare', ':', 2) || ':rp-t16-prepare:UNAVAILABLE:TWO_PHASE' AS prepare_published;
ROLLBACK PREPARED 'rp-t16-prepare';
BEGIN;
SELECT txanchor.arm('rp-t16-chain', 'report') AS t16_chain \gset
SELECT txanchor.capture_write('rp-t16-chain', 'op-t16-chain', 'payload');
COMMIT AND CHAIN;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t16_chain', ':', 2) || ':rp-t16-chain:UNAVAILABLE:UNSUPPORTED_EFFECT' AS chain_published;
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t16_chain', ':', 2) || ':rp-t16-chain:UNAVAILABLE:UNSUPPORTED_EFFECT' AS kept_after_rollback;

-- T10, T14, T12. A statement after COMMIT in the same simple query clears
-- the outcome, as for take, so nothing is published and the earlier value
-- stays.  take in such a string is no controlled call and consumes it.
SELECT current_setting('pg_txanchor.commit_token') AS before_lost \gset
BEGIN;
SELECT txanchor.arm('rp-t10', 'report') AS t10 \gset
SELECT txanchor.capture_write('rp-t10', 'op-t10', 'payload');
COMMIT \; SELECT 1 AS after_commit;
SELECT :'t10' ~ '^ARMED:' AS armed,
       current_setting('pg_txanchor.commit_token') = :'before_lost' AS t10_unchanged;
BEGIN;
SELECT txanchor.arm('rp-t14', 'report') AS t14 \gset
SELECT txanchor.capture_write('rp-t14', 'op-t14', 'payload');
COMMIT \; CREATE TEMP TABLE rp_t14(i integer);
SELECT :'t14' ~ '^ARMED:' AS armed,
       current_setting('pg_txanchor.commit_token') = :'before_lost' AS t14_unchanged;
BEGIN;
SELECT txanchor.arm('rp-t12', 'report') AS t12 \gset
SELECT txanchor.capture_write('rp-t12', 'op-t12', 'payload');
COMMIT \; SELECT txanchor.take_commit_token('rp-t12') AS take_in_string;
SELECT :'t12' ~ '^ARMED:' AS armed,
       current_setting('pg_txanchor.commit_token') = :'before_lost' AS t12_unchanged;
SELECT txanchor.take_commit_token('rp-t12');

-- T8. The same request ID twice: the second outcome is lost, and the value
-- left over carries the first sequence number, which the second arm's reply
-- does not match.
BEGIN;
SELECT txanchor.arm('rp-t08', 'report') AS t08a \gset
SELECT txanchor.capture_write('rp-t08', 'op-t08', 'payload');
COMMIT;
SELECT current_setting('pg_txanchor.commit_token') AS t08_value \gset
BEGIN;
SELECT txanchor.arm('rp-t08', 'report') AS t08b \gset
COMMIT \; SELECT 1 AS after_commit;
SELECT :'t08a' ~ '^ARMED:' AND :'t08b' ~ '^ARMED:' AS armed,
       current_setting('pg_txanchor.commit_token') = :'t08_value' AS first_value_left,
       split_part(:'t08_value', ':', 3) = 'rp-t08' AS same_request_id,
       split_part(:'t08_value', ':', 2) = split_part(:'t08a', ':', 2) AS first_seq,
       split_part(:'t08_value', ':', 2) <> split_part(:'t08b', ':', 2) AS second_seq_differs;

-- T32. A COMMIT that fails on a deferred foreign key aborts the transaction:
-- the refusal is published, paired with its arm, not lost.
BEGIN;
SELECT txanchor.arm('rp-t32', 'report') AS t32 \gset
INSERT INTO rp_child VALUES (1, 1);
COMMIT;
SELECT :'t32' ~ '^ARMED:' AS armed,
       current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t32', ':', 2) || ':rp-t32:UNAVAILABLE:ABORTED' AS commit_failure_published;

-- T18. A role or session user that the armed transaction sets for good
-- empties the value: the outcome is published for the identity that armed it
-- or not at all.  The changes and the returns to the original identity are
-- functional, so no utility statement runs.  A rolled back report arm before
-- the second case publishes a value for the empty one to replace.
SELECT session_user AS rp_session \gset
BEGIN;
SELECT txanchor.arm('rp-t18-role', 'report') AS t18_role \gset
SELECT txanchor.capture_write('rp-t18-role', 'op-t18-role', 'payload');
SELECT set_config('role', 'regress_txa_report_user', false) IS NOT NULL AS role_set;
COMMIT;
SELECT set_config('role', 'none', false) IS NOT NULL AS role_back;
SELECT :'t18_role' ~ '^ARMED:' AS armed,
       current_setting('pg_txanchor.commit_token') AS after_role;
SELECT txanchor.take_commit_token('rp-t18-role');
BEGIN;
SELECT txanchor.arm('rp-t18-between', 'report') AS t18_between \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t18_between', ':', 2) || ':rp-t18-between:UNAVAILABLE:ABORTED' AS between_published;
BEGIN;
SELECT txanchor.arm('rp-t18-session', 'report') AS t18_session \gset
SELECT txanchor.capture_write('rp-t18-session', 'op-t18-session', 'payload');
SELECT set_config('session_authorization', 'regress_txa_report_user', false) IS NOT NULL AS session_set;
COMMIT;
SELECT set_config('session_authorization', :'rp_session', false) IS NOT NULL AS session_back;
SELECT :'t18_session' ~ '^ARMED:' AS armed,
       current_setting('pg_txanchor.commit_token') AS after_session;

-- T35. A request ID of 64 characters: the value holds it whole, in the
-- pairing field and in the token, and validate() parses the token.
\set t35_id 'rp-t35-01234567890123456789012345678901234567890123456789abcdefg'
BEGIN;
SELECT txanchor.arm(:'t35_id', 'report') AS t35 \gset
SELECT txanchor.capture_write(:'t35_id', 'op-t35', 'payload');
COMMIT;
SELECT current_setting('pg_txanchor.commit_token') AS t35_value \gset
SELECT length(:'t35_id') AS id_length,
       split_part(:'t35_value', ':', 2) = split_part(:'t35', ':', 2) AS same_seq,
       split_part(:'t35_value', ':', 3) = :'t35_id' AS same_id,
       split_part(:'t35_value', ':', 15) = :'t35_id' AS token_id,
       (SELECT outcome FROM txanchor.validate(
          substring(:'t35_value' from '^R1:[0-9]+:[^:]+:(.*)$'))) AS validated;

-- Clearing.  A command that resets the session or sets the role or session
-- user empties the value in ProcessUtility, before it runs, at any level and
-- in any spelling, even if it then fails.  Each case first publishes a value,
-- so the next case also shows that a clear leaves publication working.  In
-- each, the identity at the end of the message is the original one, so the
-- clear at the end of a message (T21) cannot be what empties the value.
-- T22, T31.
BEGIN;
SELECT txanchor.arm('rp-t22-discard', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-discard:UNAVAILABLE:ABORTED' AS published;
DISCARD ALL;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-reset-all', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-reset-all:UNAVAILABLE:ABORTED' AS published;
RESET ALL;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-set-role', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-set-role:UNAVAILABLE:ABORTED' AS published;
SET ROLE regress_txa_report_user \; SELECT set_config('role', 'none', false) IS NOT NULL AS role_back;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-reset-role', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-reset-role:UNAVAILABLE:ABORTED' AS published;
RESET ROLE;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-set-local-role', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-set-local-role:UNAVAILABLE:ABORTED' AS published;
BEGIN \; SET LOCAL ROLE regress_txa_report_user \; COMMIT;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-set-session', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-set-session:UNAVAILABLE:ABORTED' AS published;
SET SESSION AUTHORIZATION regress_txa_report_user \; SELECT set_config('session_authorization', :'rp_session', false) IS NOT NULL AS session_back;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-reset-session', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-reset-session:UNAVAILABLE:ABORTED' AS published;
RESET SESSION AUTHORIZATION;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-failed-discard', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-failed-discard:UNAVAILABLE:ABORTED' AS published;
BEGIN;
DISCARD ALL;
ROLLBACK;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-quoted-set-role', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-quoted-set-role:UNAVAILABLE:ABORTED' AS published;
SET "ROLE" = 'regress_txa_report_user' \; SELECT set_config('role', 'none', false) IS NOT NULL AS role_back;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-quoted-default-role', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-quoted-default-role:UNAVAILABLE:ABORTED' AS published;
SET "Role" TO DEFAULT;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-quoted-reset-role', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-quoted-reset-role:UNAVAILABLE:ABORTED' AS published;
RESET "ROLE";
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-quoted-set-session', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-quoted-set-session:UNAVAILABLE:ABORTED' AS published;
SET "SESSION_AUTHORIZATION" = 'regress_txa_report_user' \; SELECT set_config('session_authorization', :'rp_session', false) IS NOT NULL AS session_back;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-quoted-reset-session', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-quoted-reset-session:UNAVAILABLE:ABORTED' AS published;
RESET "Session_Authorization";
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-nested-role', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-nested-role:UNAVAILABLE:ABORTED' AS published;
DO $$
BEGIN
    EXECUTE 'SET ROLE regress_txa_report_user';
    EXECUTE 'RESET ROLE';
END
$$;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t22-nested-reset-all', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t22-nested-reset-all:UNAVAILABLE:ABORTED' AS published;
DO $$
BEGIN
    RESET ALL;
END
$$;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t31', 'report') AS t22 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t22', ':', 2) || ':rp-t31:UNAVAILABLE:ABORTED' AS published;
BEGIN;
SET ROLE regress_txa_report_user;
ROLLBACK;
SELECT current_user = :'rp_session' AS role_rolled_back,
       current_setting('pg_txanchor.commit_token') AS after_rollback;

-- T21. A role or session user that a function sets after the publication
-- empties the value at the end of the message, so it stays empty after the
-- return to the original identity.
BEGIN;
SELECT txanchor.arm('rp-t21-role', 'report') AS t21 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t21', ':', 2) || ':rp-t21-role:UNAVAILABLE:ABORTED' AS published;
SELECT set_config('role', 'regress_txa_report_user', false) IS NOT NULL AS role_set;
SELECT set_config('role', 'none', false) IS NOT NULL AS role_back;
SHOW pg_txanchor.commit_token;
BEGIN;
SELECT txanchor.arm('rp-t21-session', 'report') AS t21 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t21', ':', 2) || ':rp-t21-session:UNAVAILABLE:ABORTED' AS published;
SELECT set_config('session_authorization', 'regress_txa_report_user', false) IS NOT NULL AS session_set;
SELECT set_config('session_authorization', :'rp_session', false) IS NOT NULL AS session_back;
SHOW pg_txanchor.commit_token;

-- T23. Inside a SECURITY DEFINER function of a role that may read all
-- settings the value is empty; outside it the superuser still sees its own.
CREATE ROLE regress_txa_report_reader;
GRANT pg_read_all_settings TO regress_txa_report_reader;
CREATE FUNCTION rp_definer_show() RETURNS text LANGUAGE sql SECURITY DEFINER
    RETURN current_setting('pg_txanchor.commit_token');
ALTER FUNCTION rp_definer_show() OWNER TO regress_txa_report_reader;
BEGIN;
SELECT txanchor.arm('rp-t23', 'report') AS t23 \gset
ROLLBACK;
SELECT rp_definer_show() AS in_definer,
       current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t23', ':', 2) || ':rp-t23:UNAVAILABLE:ABORTED' AS outside;

-- T33. The show hook compares the session user too.  regress_txa_report_user
-- arms and rolls back as session user and may then read the value.  One
-- statement that sets another session user and then the role back to
-- regress_txa_report_user, both by function, sees an empty value, though the
-- current user is the one that armed.  The extension was installed afresh
-- after T2, so the role needs its grants again.
GRANT USAGE ON SCHEMA txanchor TO regress_txa_report_user;
GRANT EXECUTE ON FUNCTION txanchor.arm(text, text) TO regress_txa_report_user;
GRANT pg_read_all_settings TO regress_txa_report_user;
CREATE ROLE regress_txa_report_other;
GRANT regress_txa_report_user TO regress_txa_report_other;
SET SESSION AUTHORIZATION regress_txa_report_user;
BEGIN;
SELECT txanchor.arm('rp-t33', 'report') AS t33 \gset
ROLLBACK;
SELECT current_setting('pg_txanchor.commit_token') =
       'R1:' || split_part(:'t33', ':', 2) || ':rp-t33:UNAVAILABLE:ABORTED' AS visible_to_owner;
SELECT set_config('session_authorization', 'regress_txa_report_other', false) IS NOT NULL AS session_set,
       set_config('role', 'regress_txa_report_user', false) IS NOT NULL AS role_set,
       current_user = 'regress_txa_report_user' AS same_user,
       current_setting('pg_txanchor.commit_token') AS shown;
-- The role stays set after the session user returns, so reset it as well.
RESET SESSION AUTHORIZATION;
RESET ROLE;
SELECT current_user = :'rp_session' AS back;

-- What the client receives: libpq reads the value from ParameterStatus at
-- ReadyForQuery (T5, T6, T9, T12, T15, T17, T18, T32, T38), a lazy load
-- inside a block refuses (T4), a logical walsender never arms with report
-- (T34), and a clear after COMMIT before the Sync leaves no token (T11, T21).  Vacuum first, as above, since each case runs in a new backend.
VACUUM (DISABLE_PAGE_SKIPPING);
\set rp_result `:rp_client report-simple`
SELECT :'rp_result' AS report_simple;
\set rp_result `:rp_client report-extended`
SELECT :'rp_result' AS report_extended;
\set rp_result `:rp_client report-pipeline`
SELECT :'rp_result' AS report_pipeline;
\set rp_result `:rp_client report-two-before-sync`
SELECT :'rp_result' AS report_two_before_sync;
\set rp_result `:rp_client report-pipeline-take`
SELECT :'rp_result' AS report_pipeline_take;
\set rp_result `:rp_client report-fastpath-arm`
SELECT :'rp_result' AS report_fastpath_arm;
\set rp_result `:rp_client report-fastpath-in-block`
SELECT :'rp_result' AS report_fastpath_in_block;
\set rp_result `:rp_client report-late-load`
SELECT :'rp_result' AS report_late_load;
\set rp_result `:rp_client report-identity-change`
SELECT :'rp_result' AS report_identity_change;
\set rp_result `:rp_client report-commit-failure`
SELECT :'rp_result' AS report_commit_failure;
\set rp_result `:rp_client report-walsender`
SELECT :'rp_result' AS report_walsender;
\set rp_result `:rp_client report-cleared-before-sync`
SELECT :'rp_result' AS report_cleared_before_sync;
\set rp_result `:rp_client report-role-before-sync`
SELECT :'rp_result' AS report_role_before_sync;

DROP FUNCTION rp_definer_show();
DROP TABLE rp_child, rp_parent, rp_rows;
DROP EXTENSION pg_txanchor;
DROP ROLE regress_txa_report_other, regress_txa_report_reader, regress_txa_report_user;
