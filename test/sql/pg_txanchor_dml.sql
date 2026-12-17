CREATE EXTENSION pg_txanchor VERSION '0.2.0';
CREATE EXTENSION pg_walinspect;
CREATE TABLE txa_app(id integer PRIMARY KEY, op text NOT NULL);

BEGIN;
SELECT txanchor.arm('legacy-sql-version');
INSERT INTO txa_app VALUES (0, 'legacy');
COMMIT;
SELECT txanchor.take_commit_token('legacy-sql-version');

ALTER EXTENSION pg_txanchor UPDATE TO '0.3.0';
SELECT extversion FROM pg_extension WHERE extname = 'pg_txanchor';
VACUUM (DISABLE_PAGE_SKIPPING) pg_catalog.pg_depend, pg_catalog.pg_proc, pg_catalog.pg_extension;

BEGIN;
SELECT txanchor.arm('legacy-v1');
INSERT INTO txa_app VALUES (-1, 'v1');
COMMIT;
SELECT txanchor.take_commit_token('legacy-v1') AS v1_token \gset
SELECT split_part(:'v1_token', ':', 2) = 'v1' AS legacy_v1;
DELETE FROM txa_app WHERE id = -1;

ALTER EXTENSION pg_txanchor UPDATE TO '0.4.0';
SELECT extversion FROM pg_extension WHERE extname = 'pg_txanchor';
VACUUM (DISABLE_PAGE_SKIPPING) pg_catalog.pg_depend, pg_catalog.pg_proc, pg_catalog.pg_extension;

SELECT pg_current_wal_insert_lsn() AS app_start \gset
BEGIN;
SELECT txanchor.arm('app-mixed');
INSERT INTO txa_app VALUES ($1, $2) RETURNING op \bind 1 insert-op \g
SAVEPOINT app_update;
UPDATE txa_app SET op = 'update-op' WHERE id = 1 RETURNING op;
RELEASE SAVEPOINT app_update;
DELETE FROM txa_app WHERE id = 0 RETURNING op;
SELECT pg_current_xact_id_if_assigned() AS app_xid \gset
COMMIT;
SELECT txanchor.take_commit_token('app-mixed') AS app_token \gset
SELECT split_part(:'app_token', ':', 4) = (pg_control_system()).system_identifier::text
           AS system_matches,
       split_part(:'app_token', ':', 7) = :'app_xid' AS xid_matches,
       start_lsn = split_part(:'app_token', ':', 8)::pg_lsn AS start_matches,
       end_lsn = split_part(:'app_token', ':', 9)::pg_lsn AS end_matches,
       extract(epoch FROM (split_part(description, ';', 1)::timestamptz -
                           timestamptz '2000-01-01 00:00:00+00')) * 1000000 =
           split_part(:'app_token', ':', 10)::bigint AS commit_time_matches,
       split_part(:'app_token', ':', 11) = 'e3b0c44298fc1c149afbf4c8996fb924' AS root_matches,
       split_part(:'app_token', ':', 2) = 'v2' AND octet_length(:'app_token') <= 232 AS bounded_v2
FROM pg_get_wal_records_info(:'app_start', pg_current_wal_flush_lsn())
WHERE resource_manager = 'Transaction' AND record_type = 'COMMIT'
  AND xid = mod(:'app_xid'::numeric, 4294967296)::text::xid;
SELECT txanchor.take_commit_token('app-mixed');
SELECT id, op FROM txa_app;
SELECT count(*) AS receipts FROM txanchor.capture_receipts;

-- A simple BEGIN establishes the protocol proof before the unnamed Parse.
BEGIN;
SELECT $1::pg_catalog.inet \parse ''
SELECT txanchor.arm('app-wire-unproved');
INSERT INTO txa_app VALUES (6, 'wire-parse');
COMMIT;
SELECT txanchor.take_commit_token('app-wire-unproved');
SELECT op = 'wire-parse' AS unarmed_write FROM txa_app WHERE id = 6;

-- Without a hook on parse analysis the parameter types of the unnamed
-- statement are known only at its Bind, so an unnamed statement parsed after
-- BEGIN and not bound before arm blocks arm even with a proved type.
BEGIN;
SELECT $1::pg_catalog.int4 \parse ''
SELECT txanchor.arm('app-wire-proved');
INSERT INTO txa_app VALUES (7, 'wire-parse');
COMMIT;
SELECT txanchor.take_commit_token('app-wire-proved') AS wire_token \gset
SELECT split_part(:'wire_token', ':', 2) = 'v2' AND
       split_part(:'wire_token', ':', 3) = 'exact' AS wire_exact;

CREATE TABLE txa_rules(id integer, op text);
CREATE RULE txa_redirect AS ON INSERT TO txa_rules DO INSTEAD
    INSERT INTO txa_app VALUES (NEW.id, NEW.op);
BEGIN;
SELECT txanchor.arm('app-rule');
INSERT INTO txa_app VALUES (2, 'positive-before-rule');
INSERT INTO txa_rules VALUES (3, 'redirected');
COMMIT;
SELECT txanchor.take_commit_token('app-rule');
SELECT op FROM txa_app WHERE id = 3;

INSERT INTO txa_app VALUES ($1, $2) RETURNING op
\parse pg_txanchor_cached
BEGIN;
SELECT txanchor.arm('app-cached');
\bind_named pg_txanchor_cached 4 cached
\g
COMMIT;
SELECT txanchor.take_commit_token('app-cached') AS cached_token \gset
SELECT split_part(:'cached_token', ':', 3) = 'exact' AS cached_exact;

DROP RULE txa_redirect ON txa_rules;
CREATE RULE txa_app_also AS ON INSERT TO txa_app DO ALSO
    INSERT INTO txa_rules VALUES (NEW.id + 100, 'from-rule');
BEGIN;
SELECT txanchor.arm('app-cached-invalidated');
\bind_named pg_txanchor_cached 5 cached-after-rule
\g
COMMIT;
SELECT txanchor.take_commit_token('app-cached-invalidated');
SELECT op FROM txa_rules WHERE id = 105;
DROP RULE txa_app_also ON txa_app;
\close_prepared pg_txanchor_cached

CREATE DOMAIN txa_parameter_domain AS text CHECK (VALUE <> '');
PREPARE txa_unproved_parameters(txa_parameter_domain) AS SELECT 1;
BEGIN;
SELECT txanchor.arm('app-unproved-parameter');
COMMIT;
SELECT txanchor.take_commit_token('app-unproved-parameter');
DEALLOCATE txa_unproved_parameters;
DROP DOMAIN txa_parameter_domain;

CREATE TABLE txa_parent(id integer PRIMARY KEY);
CREATE TABLE txa_child(id integer PRIMARY KEY, parent_id integer REFERENCES txa_parent ON DELETE RESTRICT);
INSERT INTO txa_parent VALUES (10), (20);
BEGIN;
SELECT txanchor.arm('app-ri-child');
INSERT INTO txa_child VALUES (1, 10);
UPDATE txa_child SET parent_id = 20 WHERE id = 1;
COMMIT;
SELECT txanchor.take_commit_token('app-ri-child') AS ri_token \gset
SELECT split_part(:'ri_token', ':', 3) = 'exact' AS ri_child_exact;

BEGIN;
SELECT txanchor.arm('app-ri-parent');
DELETE FROM txa_parent WHERE id = 10;
COMMIT;
SELECT txanchor.take_commit_token('app-ri-parent') AS ri_token \gset
SELECT split_part(:'ri_token', ':', 3) = 'exact' AS ri_parent_exact;

-- A tracked write that fails inside a savepoint leaves no tracking state once
-- the savepoint is rolled back: the retried foreign-key writes commit, and the
-- rolled-back subtransaction refuses the token.
BEGIN;
SELECT txanchor.arm('app-ri-savepoint');
SAVEPOINT ri_retry;
INSERT INTO txa_child VALUES (1, 20);
ROLLBACK TO SAVEPOINT ri_retry;
INSERT INTO txa_child VALUES (2, 20);
INSERT INTO txa_child VALUES (3, 20);
COMMIT;
SELECT txanchor.take_commit_token('app-ri-savepoint');
SELECT count(*) AS ri_retried FROM txa_child WHERE id IN (2, 3);

CREATE TABLE txa_deferred(id integer REFERENCES txa_parent DEFERRABLE INITIALLY DEFERRED);
BEGIN;
SELECT txanchor.arm('app-deferred');
INSERT INTO txa_deferred VALUES (20);
COMMIT;
SELECT txanchor.take_commit_token('app-deferred');

DROP TABLE txa_rules, txa_app, txa_child, txa_deferred, txa_parent;
DROP EXTENSION pg_walinspect;
DROP EXTENSION pg_txanchor CASCADE;
