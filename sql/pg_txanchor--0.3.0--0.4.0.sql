CREATE OR REPLACE FUNCTION txanchor.arm(request_id text)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_txanchor_arm_v2'
LANGUAGE C
STRICT
VOLATILE
PARALLEL UNSAFE;

COMMENT ON FUNCTION txanchor.arm(text) IS
    'Arms an explicit top-level transaction for supported v2 exact capture.';
COMMENT ON FUNCTION txanchor.take_commit_token(text) IS
    'Consumes one backend-local v2 exact token or an explicit unavailable outcome.';
