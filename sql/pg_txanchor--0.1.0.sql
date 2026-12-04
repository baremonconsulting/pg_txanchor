\echo Use "CREATE EXTENSION pg_txanchor" to load this file. \quit

CREATE SCHEMA txanchor;

CREATE FUNCTION txanchor.probe_version()
RETURNS text
AS 'MODULE_PATHNAME', 'pg_txanchor_probe_version'
LANGUAGE C
IMMUTABLE
PARALLEL SAFE;

REVOKE ALL ON FUNCTION txanchor.probe_version() FROM PUBLIC;
COMMENT ON FUNCTION txanchor.probe_version() IS
    'Returns the TXAnchor PG19 probe build identity.';
