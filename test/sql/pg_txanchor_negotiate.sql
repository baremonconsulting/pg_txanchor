-- TXA-60: contract negotiation with txanchor.negotiate() (extension version
-- 0.7.0).  One call returns one JSON document in a text value: the contract
-- identifiers that the server offers with the effective state of each, the
-- capability words, the accepted arming modes, the backend incarnation and
-- diagnostics.
--
-- The suite runs in two databases of its own and is the last of the schedule,
-- so that no earlier suite sees the catalogue changes it makes.  The cases of
-- a lazy load show that load only on an instance without pg_txanchor in
-- shared_preload_libraries, such as the lab.
SET client_min_messages = warning;
DROP DATABASE IF EXISTS regression_txa_negotiate WITH (FORCE);
DROP DATABASE IF EXISTS regression_txa_negotiate_old WITH (FORCE);
DROP ROLE IF EXISTS regress_txa_negotiate_user;
RESET client_min_messages;
CREATE DATABASE regression_txa_negotiate;
CREATE DATABASE regression_txa_negotiate_old;
CREATE ROLE regress_txa_negotiate_user;
\set ng_home :DBNAME
\getenv abs_srcdir PG_ABS_SRCDIR
\set ng_client 'python3 ' :abs_srcdir '/libpq_protocol_client.py regression_txa_negotiate '
-- The state of the one contract identifier, and the random value of the
-- backend incarnation.
\set ngx_state 'txanchor.negotiate()::pg_catalog.jsonb #>> \'{contracts,txa-physical/1,state}\''
\set ngx_random 'txanchor.negotiate()::pg_catalog.jsonb #>> \'{incarnation,random}\''

-- N1. A database that was not updated keeps the objects of 0.6.0 under the
-- new library: it has no negotiate(), and the existing functions answer as
-- they did.
\c regression_txa_negotiate_old
CREATE EXTENSION pg_txanchor VERSION '0.6.0';
\set VERBOSITY sqlstate
SELECT txanchor.negotiate();
\set VERBOSITY default
SELECT txanchor.capabilities();
SELECT txanchor.probe_version();

-- N2. The update from 0.6.0 adds negotiate() and grants it to nobody.  It
-- keeps the grants that exist, drops nothing and changes no signature.
\c regression_txa_negotiate
CREATE EXTENSION pg_txanchor VERSION '0.6.0';
GRANT USAGE ON SCHEMA txanchor TO regress_txa_negotiate_user;
GRANT EXECUTE ON FUNCTION txanchor.arm(text), txanchor.validate(text)
    TO regress_txa_negotiate_user;
SELECT source, path FROM pg_extension_update_paths('pg_txanchor')
WHERE target = '0.7.0' AND source IN ('0.5.0', '0.6.0') ORDER BY source;
CREATE TEMP TABLE txa_before AS
SELECT p.oid, p.oid::regprocedure::text AS signature, p.prorettype, p.prosrc
FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace
WHERE n.nspname = 'txanchor';
ALTER EXTENSION pg_txanchor UPDATE TO '0.7.0';
SELECT has_function_privilege('regress_txa_negotiate_user', 'txanchor.arm(text)', 'EXECUTE') AS kept_arm,
       has_function_privilege('regress_txa_negotiate_user', 'txanchor.validate(text)', 'EXECUTE') AS kept_validate,
       has_function_privilege('regress_txa_negotiate_user', 'txanchor.negotiate()', 'EXECUTE') AS negotiate_granted,
       has_function_privilege('public', 'txanchor.negotiate()', 'EXECUTE') AS public_negotiate;
-- Every function of 0.6.0 is still the same object with the same signature,
-- result type and C symbol; the one new function is negotiate().
SELECT count(*) AS functions_before,
       count(*) FILTER (WHERE p.oid IS NOT NULL AND p.oid::regprocedure::text = b.signature AND
                              p.prorettype = b.prorettype AND p.prosrc = b.prosrc) AS unchanged
FROM txa_before AS b LEFT JOIN pg_proc AS p ON p.oid = b.oid;
SELECT p.oid::regprocedure AS added
FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace
WHERE n.nspname = 'txanchor' AND p.oid NOT IN (SELECT oid FROM txa_before);
DROP TABLE txa_before;

-- The updated catalogue equals a fresh installation: the extension's members,
-- the attributes of its functions, their privileges for PUBLIC and the owner,
-- and the comments.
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
-- Not IMMUTABLE: stable, parallel restricted, with the caller's privileges.
-- capabilities() and probe_version() keep their symbols.
SELECT member, result_type, prosrc, provolatile, proparallel, proisstrict, prosecdef, privileges
FROM txa_image
WHERE member IN ('function txanchor.negotiate()', 'function txanchor.capabilities()',
                 'function txanchor.probe_version()')
ORDER BY member;
SELECT description FROM txa_image WHERE member = 'function txanchor.negotiate()';
DROP TABLE txa_updated;
DROP VIEW txa_image;
SELECT txanchor.capabilities();
SELECT txanchor.probe_version();

-- N3. EXECUTE is revoked from PUBLIC, and the function runs with the
-- caller's privileges: a role needs the grant, and nothing but the grant.
GRANT USAGE ON SCHEMA txanchor TO regress_txa_negotiate_user;
SET ROLE regress_txa_negotiate_user;
\set VERBOSITY sqlstate
SELECT txanchor.negotiate();
\set VERBOSITY default
RESET ROLE;
GRANT EXECUTE ON FUNCTION txanchor.negotiate() TO regress_txa_negotiate_user;
SET ROLE regress_txa_negotiate_user;
SELECT :ngx_state AS state_for_granted_role,
       txanchor.negotiate()::jsonb -> 'arming_modes' AS arming_modes;
RESET ROLE;

-- N4. The document.  It is ASCII, short, and has these members and no other.
SELECT txanchor.negotiate() AS doc \gset ng_
SELECT pg_typeof(txanchor.negotiate()) AS result_type,
       :'ng_doc' ~ '^[\x20-\x7e]+$' AS ascii,
       octet_length(:'ng_doc') <= 1024 AS bounded;
SELECT key, jsonb_typeof(value) AS type
FROM jsonb_each(:'ng_doc'::jsonb) ORDER BY key;
SELECT :'ng_doc'::jsonb -> 'contracts' AS contracts,
       :'ng_doc'::jsonb -> 'capabilities' AS capabilities,
       :'ng_doc'::jsonb -> 'arming_modes' AS arming_modes;
-- The backend incarnation: the system identifier, the database, the PID and
-- start time of this backend, and a random value of 128 bits.
SELECT key, jsonb_typeof(value) AS type
FROM jsonb_each(:'ng_doc'::jsonb -> 'incarnation') ORDER BY key;
SELECT i ->> 'system_identifier' = (SELECT system_identifier::text FROM pg_control_system())
           AS system_identifier,
       (i ->> 'database_oid')::oid = (SELECT oid FROM pg_database WHERE datname = current_database())
           AS database_oid,
       (i ->> 'backend_pid')::integer = pg_backend_pid() AS backend_pid,
       (i ->> 'backend_start_us')::bigint =
           (SELECT ((extract(epoch FROM backend_start) - 946684800) * 1000000)::bigint
            FROM pg_stat_activity WHERE pid = pg_backend_pid()) AS backend_start,
       i ->> 'random' ~ '^[0-9a-f]{32}$' AS random
FROM (SELECT :'ng_doc'::jsonb -> 'incarnation' AS i) AS d;
-- It is the identity that validate() reports.
SELECT i ->> 'system_identifier' = v.system_identifier AND
       (i ->> 'database_oid')::oid = v.database_oid AND
       (i ->> 'backend_pid')::integer = v.backend_pid AND
       (i ->> 'backend_start_us')::bigint =
           ((extract(epoch FROM v.backend_start) - 946684800) * 1000000)::bigint AS as_validate
FROM (SELECT :'ng_doc'::jsonb -> 'incarnation' AS i) AS d, txanchor.validate(NULL::text) AS v;
-- Diagnostics: the installed extension version, the extension version that
-- the library of this backend was built from, and the server_version_num
-- that the library was built for.
SELECT key, jsonb_typeof(value) AS type
FROM jsonb_each(:'ng_doc'::jsonb -> 'diagnostics') ORDER BY key;
SELECT g ->> 'extension_version' = (SELECT extversion FROM pg_extension WHERE extname = 'pg_txanchor')
           AS extension_version,
       g ->> 'library_version' AS library_version,
       (g -> 'library_server_version_num')::integer = current_setting('server_version_num')::integer
           AS library_server_version_num
FROM (SELECT :'ng_doc'::jsonb -> 'diagnostics' AS g) AS d;
-- No member is null.
SELECT count(*) AS null_members
FROM jsonb_path_query(:'ng_doc'::jsonb, '$.** ? (@ == null)');

-- N5. The random value is drawn once in the life of the backend.  It is not
-- a configuration parameter, and DISCARD ALL, RESET ALL and a change of the
-- session user leave it as it is.
SELECT :ngx_random AS random \gset ng_
DISCARD ALL;
SELECT :ngx_random = :'ng_random' AS after_discard_all;
RESET ALL;
SELECT :ngx_random = :'ng_random' AS after_reset_all;
SET SESSION AUTHORIZATION regress_txa_negotiate_user;
SELECT :ngx_random = :'ng_random' AS after_session_user;
RESET SESSION AUTHORIZATION;
SELECT count(*) AS settings_with_the_value FROM pg_settings WHERE setting = :'ng_random';
SELECT current_setting('pg_txanchor.commit_token') = '' AS reported_parameter_empty;
SELECT (txanchor.negotiate()::jsonb #>> '{incarnation,database_oid}')::oid AS database_oid \gset ng_

-- A new backend draws another value.  Its first call runs in a subtransaction
-- that rolls back, inside a transaction that rolls back: the value stays.
-- The call also loads the library inside that transaction.  The state is
-- still ready, never LATE_LOAD; arm in the same transaction refuses as before.
\c
BEGIN;
SAVEPOINT ng_first;
SELECT :ngx_random AS second \gset ng_
ROLLBACK TO ng_first;
SELECT :ngx_random = :'ng_second' AS after_subtransaction_abort,
       :ngx_state AS state_in_loading_transaction;
SELECT txanchor.arm('ng-late');
ROLLBACK;
SELECT :ngx_random = :'ng_second' AS after_transaction_abort,
       :'ng_second' <> :'ng_random' AS differs_between_backends;

-- The answer is that of the database of the call.
\c regression_txa_negotiate_old
ALTER EXTENSION pg_txanchor UPDATE;
SELECT :ngx_state AS state_after_update,
       (txanchor.negotiate()::jsonb #>> '{incarnation,database_oid}')::oid <> :ng_database_oid
           AS other_database_oid;

-- N6. Tables and catalogues settle before the first arm, so that no lookup
-- of arm() prunes a page and writes WAL before the arm.
\c regression_txa_negotiate
CREATE TABLE ng_t(id integer PRIMARY KEY);
VACUUM (DISABLE_PAGE_SKIPPING);

-- A backend that loads the library with the negotiation statement, sent with
-- the simple protocol, answers ready, and the transaction that follows arms,
-- also when its BEGIN arrives with the extended protocol.
\c
SELECT :ngx_state AS loaded_by_simple;
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'ng-simple-load' \g
ROLLBACK;
SELECT txanchor.take_commit_token('ng-simple-load') AS simple_load_take;

-- A backend that loads the library through the extended protocol cannot prove
-- an extended BEGIN until it has seen one top-level statement in the simple
-- protocol.  A statement in the extended protocol does not end the state.
\c
SELECT :ngx_state AS loaded_by_extended \bind \g
SELECT :ngx_state AS still_unproved \bind \g
SELECT 1 AS simple_statement;
SELECT :ngx_state AS after_simple_statement \bind \g
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'ng-extended-load' \g
ROLLBACK;
SELECT txanchor.take_commit_token('ng-extended-load') AS extended_load_take;

-- A call that loads the library in a portal of its own leaves the backend
-- unproved as well, also inside a statement of the simple protocol: EXECUTE
-- runs the prepared statement in another portal than the one of the EXECUTE
-- statement.  A block with an extended BEGIN is then refused.  The plain
-- statement that follows is a top-level statement of the simple protocol and
-- answers ready, and so does a later EXECUTE.
\c
PREPARE ng_lazy AS SELECT :ngx_state AS state_in_execute;
EXECUTE ng_lazy;
BEGIN \bind \g
SELECT txanchor.arm($1) \bind 'ng-execute-load' \g
ROLLBACK \bind \g
SELECT :ngx_state AS plain_statement;
EXECUTE ng_lazy;

-- The negotiation statement itself, sent with the simple protocol, is such a
-- statement: it answers ready.
\c
SELECT :ngx_state AS loaded_by_extended \bind \g
SELECT :ngx_state AS simple_negotiation;

-- The same after a load at session start (session_preload_libraries).  The
-- first case runs on any server: its first message is the extended
-- negotiation.  The second shows the preload with a block in front: opened
-- with the extended protocol as the first message, it is refused for the
-- protocol, where a backend that loads the library inside the block answers
-- LATE_LOAD.
\set ng_result `:ng_client negotiate-extended-first`
SELECT :'ng_result' AS extended_first;
\set ng_result `:ng_client negotiate-session-preload`
SELECT :'ng_result' AS session_preload;

-- After a load at session start a first block with a simple BEGIN arms.
-- Without the preload, arm loads the library inside the block and refuses.
\set ng_result `:ng_client negotiate-session-preload-arm`
SELECT :'ng_result' AS session_preload_first_block;
\set ng_result `:ng_client negotiate-first-block-arm`
SELECT :'ng_result' AS lazy_first_block;

-- A load in a FunctionCall message, which runs no portal, leaves the backend
-- unproved until one top-level statement in the simple protocol.
\set ng_result `:ng_client negotiate-fastpath-first`
SELECT :'ng_result' AS fastpath_first;

-- The capability word token-report says that this backend can publish the
-- value, and arm(text, 'report') answers accordingly.  A regular backend
-- offers the word and arms with a sequence number: after a lazy load in the
-- simple and in the extended protocol, and after a load at session start.  A
-- logical walsender runs no message watch: it offers no word, and its report
-- arm is refused for the delivery.
\set ng_result `:ng_client negotiate-report-simple`
SELECT :'ng_result' AS report_simple;
\set ng_result `:ng_client negotiate-report-extended`
SELECT :'ng_result' AS report_extended;
\set ng_result `:ng_client negotiate-report-session-preload`
SELECT :'ng_result' AS report_session_preload;
\set ng_result `:ng_client negotiate-report-walsender`
SELECT :'ng_result' AS report_walsender;

-- N7. negotiate() is not one of the calls that capture recognises.
-- a) Inside an armed transaction it is another statement: no token.
BEGIN;
SELECT txanchor.arm('ng-in-armed');
SELECT :ngx_state AS state_in_armed;
INSERT INTO ng_t VALUES (1);
COMMIT;
SELECT txanchor.take_commit_token('ng-in-armed') AS take_after_call_in_armed;
-- b) Between COMMIT and take it clears the pending result.
BEGIN;
SELECT txanchor.arm('ng-before-take');
INSERT INTO ng_t VALUES (2);
COMMIT;
SELECT :ngx_state AS state_before_take;
SELECT txanchor.take_commit_token('ng-before-take') AS take_after_call;
-- c) Between BEGIN and arm it is an effect before arm.
BEGIN;
SELECT :ngx_state AS state_before_arm;
SELECT txanchor.arm('ng-before-arm');
ROLLBACK;
-- d) Control: the same transaction without the call gives an exact token.
--    take is a controlled call and stands alone in its statement.
BEGIN;
SELECT txanchor.arm('ng-control');
INSERT INTO ng_t VALUES (3);
COMMIT;
SELECT txanchor.take_commit_token('ng-control') AS control \gset ng_
SELECT split_part(:'ng_control', ':', 2) = 'v2' AND
       split_part(:'ng_control', ':', 3) = 'exact' AS control_exact;

-- N8. The planner keeps the function in the leader.  A wrapper that is
-- declared parallel safe can still reach a worker; there the function refuses,
-- so that no worker answers with an incarnation of its own.
CREATE FUNCTION ng_wrapper() RETURNS text
LANGUAGE plpgsql STABLE PARALLEL SAFE
AS $$ BEGIN RETURN txanchor.negotiate(); END $$;
SET debug_parallel_query = on;
SELECT (txanchor.negotiate()::jsonb #>> '{incarnation,backend_pid}')::integer = pg_backend_pid()
           AS leader_answers;
\set VERBOSITY sqlstate
SELECT ng_wrapper();
\set VERBOSITY default
RESET debug_parallel_query;
SELECT ng_wrapper() = txanchor.negotiate() AS wrapper_in_leader;
DROP FUNCTION ng_wrapper();

-- N9. The negotiation statement of the laboratory client names the schema of
-- everything it uses.  With an operator <= (integer, integer) of another
-- schema in front of pg_catalog, which an unqualified <= resolves to, it
-- still applies its bound and returns the document of the plain call.  The
-- case rolls back what it creates; it is the last one, so that no arm reads a
-- catalogue page that it left to prune.
\set ng_result `:ng_client negotiate-search-path`
SELECT :'ng_result' AS statement_under_search_path;

DROP EXTENSION pg_txanchor CASCADE;
\c regression_txa_negotiate_old
DROP EXTENSION pg_txanchor CASCADE;
\c :ng_home
DROP DATABASE regression_txa_negotiate WITH (FORCE);
DROP DATABASE regression_txa_negotiate_old WITH (FORCE);
DROP ROLE regress_txa_negotiate_user;
