\echo Use "ALTER EXTENSION pg_txanchor UPDATE TO '0.6.0'" to load this file. \quit

CREATE FUNCTION txanchor.arm(request_id pg_catalog.text, delivery pg_catalog.text)
RETURNS pg_catalog.text
AS 'MODULE_PATHNAME', 'pg_txanchor_arm_report'
LANGUAGE C
STRICT
VOLATILE
PARALLEL UNSAFE;

CREATE OR REPLACE FUNCTION txanchor.capabilities()
RETURNS pg_catalog.text
AS 'MODULE_PATHNAME', 'pg_txanchor_capabilities_0_6'
LANGUAGE C
SECURITY INVOKER
IMMUTABLE
PARALLEL SAFE;

REVOKE ALL ON FUNCTION txanchor.arm(pg_catalog.text, pg_catalog.text) FROM PUBLIC;

COMMENT ON FUNCTION txanchor.arm(pg_catalog.text, pg_catalog.text) IS
    'Arms an explicit top-level transaction for supported v2 exact capture; delivery report publishes the outcome in pg_txanchor.commit_token.';
