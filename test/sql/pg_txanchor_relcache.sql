-- Foreign-key trigger metadata must remain valid while catalogue access can
-- rebuild the relcache entry that owns it.  debug_discard_caches = 1 rebuilds
-- every open relcache entry at each invalidation point.  Builds without that
-- support skip the SET and run the same checks with ordinary invalidation.
CREATE EXTENSION pg_txanchor;
CREATE TABLE txa_rc_parent(id integer PRIMARY KEY);
CREATE TABLE txa_rc_restrict(id integer PRIMARY KEY,
    parent_id integer REFERENCES txa_rc_parent ON UPDATE RESTRICT ON DELETE RESTRICT);
CREATE TABLE txa_rc_no_action(id integer PRIMARY KEY,
    parent_id integer REFERENCES txa_rc_parent);
CREATE TABLE txa_rc_cascade_parent(id integer PRIMARY KEY);
CREATE TABLE txa_rc_cascade(id integer PRIMARY KEY,
    parent_id integer REFERENCES txa_rc_cascade_parent ON DELETE CASCADE);
INSERT INTO txa_rc_parent VALUES (10), (20), (30), (40);
INSERT INTO txa_rc_cascade_parent VALUES (1);
INSERT INTO txa_rc_cascade VALUES (1, 1);
-- Fixture DDL leaves dead catalogue tuples.  Settle them so that incidental
-- pruning cannot add WAL to the armed transactions below.
VACUUM (DISABLE_PAGE_SKIPPING) pg_catalog.pg_depend, pg_catalog.pg_proc,
    pg_catalog.pg_extension, pg_catalog.pg_class, pg_catalog.pg_attribute,
    pg_catalog.pg_constraint, pg_catalog.pg_trigger, pg_catalog.pg_inherits,
    pg_catalog.pg_type, pg_catalog.pg_index;

SELECT max_val::integer > 0 AS discard_supported
FROM pg_settings WHERE name = 'debug_discard_caches' \gset
\if :discard_supported
SET debug_discard_caches = 1;
\endif
SELECT current_setting('debug_discard_caches') =
       CASE WHEN :'discard_supported'::boolean THEN '1' ELSE '0' END AS discard_level_ok;

BEGIN;
SELECT txanchor.arm('rc-restrict-insert');
INSERT INTO txa_rc_restrict VALUES (1, 10);
COMMIT;
SELECT txanchor.take_commit_token('rc-restrict-insert') AS rc_token \gset
SELECT CASE WHEN split_part(:'rc_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'rc_token' END AS restrict_insert;

BEGIN;
SELECT txanchor.arm('rc-restrict-update');
UPDATE txa_rc_restrict SET parent_id = 20 WHERE id = 1;
COMMIT;
SELECT txanchor.take_commit_token('rc-restrict-update') AS rc_token \gset
SELECT CASE WHEN split_part(:'rc_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'rc_token' END AS restrict_update;

BEGIN;
SELECT txanchor.arm('rc-no-action-insert');
INSERT INTO txa_rc_no_action VALUES (1, 20);
COMMIT;
SELECT txanchor.take_commit_token('rc-no-action-insert') AS rc_token \gset
SELECT CASE WHEN split_part(:'rc_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'rc_token' END AS no_action_insert;

BEGIN;
SELECT txanchor.arm('rc-parent-update');
UPDATE txa_rc_parent SET id = 31 WHERE id = 30;
COMMIT;
SELECT txanchor.take_commit_token('rc-parent-update') AS rc_token \gset
SELECT CASE WHEN split_part(:'rc_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'rc_token' END AS parent_update;

BEGIN;
SELECT txanchor.arm('rc-parent-delete');
DELETE FROM txa_rc_parent WHERE id = 40;
COMMIT;
SELECT txanchor.take_commit_token('rc-parent-delete') AS rc_token \gset
SELECT CASE WHEN split_part(:'rc_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'rc_token' END AS parent_delete;

BEGIN;
SELECT txanchor.arm('rc-child-delete');
DELETE FROM txa_rc_restrict WHERE id = 1;
COMMIT;
SELECT txanchor.take_commit_token('rc-child-delete') AS rc_token \gset
SELECT CASE WHEN split_part(:'rc_token', ':', 3) = 'exact' THEN 'exact'
            ELSE :'rc_token' END AS child_delete;

-- An unproved referential action stays refused.
BEGIN;
SELECT txanchor.arm('rc-cascade-delete');
DELETE FROM txa_rc_cascade_parent WHERE id = 1;
COMMIT;
SELECT txanchor.take_commit_token('rc-cascade-delete');

RESET debug_discard_caches;
SELECT id FROM txa_rc_parent ORDER BY id;
SELECT id, parent_id FROM txa_rc_restrict;
SELECT id, parent_id FROM txa_rc_no_action;
SELECT count(*) AS cascade_children FROM txa_rc_cascade;

DROP TABLE txa_rc_cascade, txa_rc_cascade_parent, txa_rc_no_action, txa_rc_restrict,
    txa_rc_parent;
DROP EXTENSION pg_txanchor CASCADE;
