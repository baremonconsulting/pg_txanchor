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
--    of an extended BEGIN, as it blocks a simple BEGIN.
PREPARE pl_named_unproved(pg_catalog.inet) AS SELECT $1;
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

SELECT id, op FROM txa_pl ORDER BY id;
DROP TABLE txa_pl_deferred, txa_pl;
DROP EXTENSION pg_txanchor CASCADE;
