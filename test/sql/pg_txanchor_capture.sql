CREATE EXTENSION pg_txanchor VERSION '0.1.0';
ALTER EXTENSION pg_txanchor UPDATE TO '0.2.0';
CREATE EXTENSION pg_walinspect;
SELECT txanchor.probe_version();

SELECT pg_current_wal_insert_lsn() AS t01_start \gset
BEGIN;
SELECT txanchor.arm('reg-t01');
SELECT txanchor.capture_write($1, $2, $3) \bind 'reg-t01' 'op-t01' 'payload' \g
SELECT pg_current_xact_id_if_assigned() AS t01_xid \gset
COMMIT;
SELECT txanchor.take_commit_token('reg-t01') AS token \gset
SELECT r.full_xid::text = :'t01_xid' AS receipt_xid,
       r.op_id = 'op-t01' AS receipt_operation
FROM txanchor.capture_receipts AS r WHERE request_id = 'reg-t01';
SELECT split_part(:'token', ':', 1) = 'TXA1' AS exact_kind,
       split_part(:'token', ':', 7) = :'t01_xid' AS exact_xid,
       (SELECT end_lsn = split_part(:'token', ':', 8)::pg_lsn
        FROM pg_get_wal_records_info(:'t01_start', pg_current_wal_flush_lsn())
        WHERE resource_manager = 'Transaction' AND record_type = 'COMMIT'
          AND xid = mod(:'t01_xid'::numeric, 4294967296)::text::xid) AS exact_lsn,
       split_part(:'token', ':', 9) = 'reg-t01' AS exact_request;
SELECT txanchor.take_commit_token('reg-t01');

BEGIN;
SELECT txanchor.arm('reg-empty');
COMMIT;
SELECT txanchor.take_commit_token('reg-empty');

BEGIN;
SELECT txanchor.arm('reg-abort');
SELECT txanchor.capture_write('reg-abort', 'op-abort', 'payload');
ROLLBACK;
SELECT txanchor.take_commit_token('reg-abort');

CREATE TEMP TABLE txa_temp(i integer);
BEGIN;
SELECT txanchor.arm('reg-mixed');
SELECT txanchor.capture_write('reg-mixed', 'op-mixed', 'payload');
INSERT INTO txa_temp VALUES (1);
COMMIT;
SELECT txanchor.take_commit_token('reg-mixed');

SELECT pg_current_wal_insert_lsn() AS savepoint_start \gset
BEGIN;
SELECT txanchor.arm('reg-savepoint');
SAVEPOINT s1;
SELECT txanchor.capture_write('reg-savepoint', 'op-savepoint', 'payload');
SELECT pg_current_xact_id_if_assigned() AS savepoint_xid \gset
RELEASE SAVEPOINT s1;
COMMIT;
SELECT txanchor.take_commit_token('reg-savepoint') AS savepoint_token \gset
SELECT split_part(:'savepoint_token', ':', 7) = :'savepoint_xid' AS savepoint_xid,
       (SELECT end_lsn = split_part(:'savepoint_token', ':', 8)::pg_lsn
        FROM pg_get_wal_records_info(:'savepoint_start', pg_current_wal_flush_lsn())
        WHERE resource_manager = 'Transaction' AND record_type = 'COMMIT'
          AND xid = mod(:'savepoint_xid'::numeric, 4294967296)::text::xid) AS savepoint_lsn;

BEGIN;
SELECT txanchor.arm('reg-subabort');
SAVEPOINT s2;
SELECT txanchor.capture_write('reg-subabort', 'op-subabort', 'payload');
ROLLBACK TO SAVEPOINT s2;
COMMIT;
SELECT txanchor.take_commit_token('reg-subabort');

BEGIN;
SELECT txanchor.arm('reg-sync-off');
SELECT txanchor.capture_write('reg-sync-off', 'op-sync-off', 'payload');
SET LOCAL synchronous_commit = off;
COMMIT;
SELECT txanchor.take_commit_token('reg-sync-off');

CREATE UNLOGGED TABLE txa_unlogged(i integer);
BEGIN;
SELECT txanchor.arm('reg-unlogged');
INSERT INTO txa_unlogged VALUES (1);
COMMIT;
SELECT txanchor.take_commit_token('reg-unlogged');

BEGIN;
SELECT txanchor.arm('reg-temp-drop');
CREATE TEMP TABLE txa_drop(i integer) ON COMMIT DROP;
COMMIT;
SELECT txanchor.take_commit_token('reg-temp-drop');

BEGIN;
SELECT txanchor.arm('reg-2pc');
SELECT txanchor.capture_write('reg-2pc', 'op-2pc', 'payload');
PREPARE TRANSACTION 'reg-2pc-gid';
SELECT txanchor.take_commit_token('reg-2pc');
ROLLBACK PREPARED 'reg-2pc-gid';

CREATE SEQUENCE txa_side_effect_seq;
BEGIN;
SELECT txanchor.arm('reg-side-select');
SELECT nextval('txa_side_effect_seq');
SELECT txanchor.capture_write('reg-side-select', 'op-side-select', 'payload');
COMMIT;
SELECT txanchor.take_commit_token('reg-side-select');

BEGIN;
SELECT txanchor.arm('reg-side-arg');
SELECT txanchor.capture_write('reg-side-arg',
       'op-' || nextval('txa_side_effect_seq')::text, 'payload');
COMMIT;
SELECT txanchor.take_commit_token('reg-side-arg');

BEGIN;
SELECT txanchor.arm('reg-multi');
SELECT txanchor.capture_write('reg-multi', 'op-multi-1', 'payload');
SELECT txanchor.capture_write('reg-multi', 'op-multi-2', 'payload');
COMMIT;
SELECT txanchor.take_commit_token('reg-multi');

SELECT txanchor.arm(NULL) IS NULL AS strict_arm;
SELECT txanchor.capture_write(NULL, NULL, NULL) IS NULL AS strict_capture;
SELECT txanchor.take_commit_token(NULL) IS NULL AS strict_take;

BEGIN;
SELECT txanchor.arm('reg-mismatch');
SELECT txanchor.capture_write('reg-mismatch', 'op-mismatch', 'payload');
COMMIT;
SELECT txanchor.take_commit_token('wrong-request');
SELECT txanchor.take_commit_token('reg-mismatch');

SELECT txanchor.arm('implicit-request');

-- TXA-33: an argument that constant folding computed through a function, here one outside
-- the D5 allow-list, makes a call uncontrolled although the plan holds only a constant.
BEGIN;
SELECT txanchor.arm('reg-folded');
SELECT txanchor.capture_write('reg-folded', pg_catalog.reverse('dedlof-po'), 'payload');
COMMIT;
SELECT txanchor.take_commit_token('reg-folded');

DROP EXTENSION pg_txanchor CASCADE;
DROP EXTENSION pg_walinspect;
