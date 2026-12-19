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

-- T2. The updated catalogue equals a fresh installation: the extension's
-- members, the attributes of its functions, their privileges for PUBLIC and
-- the owner, and the comments.  Grants to other roles are left out here;
-- they were checked above.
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
CREATE EXTENSION pg_txanchor;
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

DROP EXTENSION pg_txanchor;
DROP ROLE regress_txa_report_user;
