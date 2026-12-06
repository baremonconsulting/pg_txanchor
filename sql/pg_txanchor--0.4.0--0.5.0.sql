\echo Use "ALTER EXTENSION pg_txanchor UPDATE TO '0.5.0'" to load this file. \quit

CREATE FUNCTION txanchor.validate(
    token pg_catalog.text,
    OUT outcome pg_catalog.text,
    OUT system_identifier pg_catalog.text,
    OUT database_oid pg_catalog.oid,
    OUT backend_pid pg_catalog.int4,
    OUT backend_start pg_catalog.timestamptz,
    OUT in_recovery pg_catalog.bool,
    OUT completed_lsn pg_catalog.pg_lsn,
    OUT completed_timeline pg_catalog.int8,
    OUT started_lsn pg_catalog.pg_lsn,
    OUT started_timeline pg_catalog.int8,
    OUT history_timeline pg_catalog.int8,
    OUT history_text pg_catalog.text
)
AS 'MODULE_PATHNAME', 'pg_txanchor_validate'
LANGUAGE C
SECURITY INVOKER
VOLATILE
PARALLEL UNSAFE;

CREATE FUNCTION txanchor.history(
    OUT outcome pg_catalog.text,
    OUT timeline pg_catalog.int8,
    OUT history_text pg_catalog.text
)
AS 'MODULE_PATHNAME', 'pg_txanchor_history'
LANGUAGE C
SECURITY INVOKER
VOLATILE
PARALLEL UNSAFE;

CREATE FUNCTION txanchor.capabilities()
RETURNS pg_catalog.text
AS 'MODULE_PATHNAME', 'pg_txanchor_capabilities'
LANGUAGE C
SECURITY INVOKER
IMMUTABLE
PARALLEL SAFE;

ALTER FUNCTION txanchor.capture_write(pg_catalog.text, pg_catalog.text, pg_catalog.text)
SET search_path TO pg_catalog, pg_temp;

REVOKE ALL ON FUNCTION txanchor.validate(pg_catalog.text) FROM PUBLIC;
REVOKE ALL ON FUNCTION txanchor.history() FROM PUBLIC;
REVOKE ALL ON FUNCTION txanchor.capabilities() FROM PUBLIC;

COMMENT ON FUNCTION txanchor.validate(pg_catalog.text) IS
    'Checks local TXA v2 history and completed replay. NULL returns a bounded observation.';
COMMENT ON FUNCTION txanchor.history() IS
    'Returns bounded normalized history for the current local timeline.';
COMMENT ON FUNCTION txanchor.capabilities() IS
    'Returns the candidate validator build and supported token and connection profile.';
