\echo Use "CREATE EXTENSION pg_txanchor" to load this file. \quit

CREATE SCHEMA txanchor;

CREATE TABLE txanchor.capture_receipts (
    request_id text PRIMARY KEY,
    op_id text NOT NULL,
    payload text NOT NULL,
    committed_at timestamptz NOT NULL,
    full_xid xid8 NOT NULL
);

CREATE FUNCTION txanchor.probe_version()
RETURNS text
AS 'MODULE_PATHNAME', 'pg_txanchor_probe_version'
LANGUAGE C
IMMUTABLE
PARALLEL SAFE;

CREATE FUNCTION txanchor.arm(request_id text)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_txanchor_arm_v2'
LANGUAGE C
STRICT
VOLATILE
PARALLEL UNSAFE;

CREATE FUNCTION txanchor.capture_write(request_id text, op_id text, payload text)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_txanchor_capture_write'
LANGUAGE C
STRICT
SECURITY DEFINER
SET search_path = pg_catalog
VOLATILE
PARALLEL UNSAFE;

CREATE FUNCTION txanchor.take_commit_token(request_id text)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_txanchor_take_commit_token'
LANGUAGE C
STRICT
VOLATILE
PARALLEL UNSAFE;

REVOKE ALL ON SCHEMA txanchor FROM PUBLIC;
REVOKE ALL ON TABLE txanchor.capture_receipts FROM PUBLIC;
REVOKE ALL ON FUNCTION txanchor.probe_version() FROM PUBLIC;
REVOKE ALL ON FUNCTION txanchor.arm(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION txanchor.capture_write(text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION txanchor.take_commit_token(text) FROM PUBLIC;

COMMENT ON FUNCTION txanchor.probe_version() IS
    'Returns the TXAnchor PG19 probe build identity.';
COMMENT ON FUNCTION txanchor.arm(text) IS
    'Arms an explicit top-level transaction for supported v2 exact capture.';
COMMENT ON FUNCTION txanchor.capture_write(text, text, text) IS
    'Writes one optional WAL-logged test receipt in an armed transaction.';
COMMENT ON FUNCTION txanchor.take_commit_token(text) IS
    'Consumes one backend-local v2 exact token or an explicit unavailable outcome.';
