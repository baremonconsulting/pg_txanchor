CREATE EXTENSION pg_txanchor;
SELECT txanchor.probe_version();
SELECT extversion, extrelocatable
FROM pg_extension
WHERE extname = 'pg_txanchor';
DROP EXTENSION pg_txanchor;
