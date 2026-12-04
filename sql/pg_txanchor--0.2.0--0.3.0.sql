CREATE OR REPLACE FUNCTION txanchor.arm(request_id text)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_txanchor_arm_dml'
LANGUAGE C
STRICT
VOLATILE
PARALLEL UNSAFE;

COMMENT ON FUNCTION txanchor.arm(text) IS
    'Arms an explicit top-level transaction for supported exact capture.';
COMMENT ON FUNCTION txanchor.capture_write(text, text, text) IS
    'Writes one optional WAL-logged test receipt in an armed transaction.';
