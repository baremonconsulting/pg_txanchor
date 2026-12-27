\echo Use "ALTER EXTENSION pg_txanchor UPDATE TO '0.7.0'" to load this file. \quit

-- The result is one text value that holds a JSON document, so later versions
-- add members without a change of the result type.  A later version that
-- changes the offered identifiers, words, modes or members binds the function
-- to a symbol of its own with CREATE OR REPLACE; the library keeps this one.
CREATE FUNCTION txanchor.negotiate()
RETURNS pg_catalog.text
AS 'MODULE_PATHNAME', 'pg_txanchor_negotiate_0_7'
LANGUAGE C
SECURITY INVOKER
STABLE
PARALLEL RESTRICTED;

REVOKE ALL ON FUNCTION txanchor.negotiate() FROM PUBLIC;

COMMENT ON FUNCTION txanchor.negotiate() IS
    'Returns the offered contract identifiers with their effective state, capability words, accepted arming modes and the backend incarnation as one JSON document. Experimental. Not a capture call: inside an armed transaction or between COMMIT and take_commit_token() it counts as another statement.';
