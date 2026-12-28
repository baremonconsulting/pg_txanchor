# Security policy

## Supported versions

The 0.6.0 experimental preview line on `main` is the only maintained development line. Published source snapshots are listed on [GitHub Releases](https://github.com/baremonconsulting/pg_txanchor/releases). The preview carries no support-period or response-time commitment. Security assessment and fixes are provided on a best-effort basis.

## Reporting a vulnerability

Report suspected security problems privately. When GitHub Private Vulnerability Reporting is available for this repository, use **Security**, **Advisories**, then **Report a vulnerability**. If the option is unavailable, use Baremon's contact page to request a confidential reply. Do not open a public pull request for a suspected vulnerability.
[Security advisories](https://github.com/baremonconsulting/pg_txanchor/security/advisories) · [Baremon contact](https://www.baremon.eu/contact/)

Include the PostgreSQL version and build options, the `pg_txanchor` commit SHA, the operating system and the steps that show the problem. Remove credentials, host names and data values before you share diagnostics.

## What counts as security-relevant

- a read returned as `SATISFIED` although the anchored commit is missing or the target is ineligible;
- a token disclosed to another request or session;
- privilege escalation through the extension's functions or its receipt table;
- a crash or memory error of a server process caused by the extension.

## Current safety boundary

- The extension is a laboratory prototype with C hooks in the server. It is not trusted and not relocatable.
- Its functions are revoked from `PUBLIC`. The lab guide grants the client interface to `txanchor_client`, the functions that a read needs to `txanchor_reader` and the history function to `txanchor_diagnostics`. [Role grants](lab/README.md#direct-read-candidate)
- `txanchor.capture_write` is the only `SECURITY DEFINER` function. Its `search_path` is pinned to `pg_catalog, pg_temp`.
- Tokens are not authenticated. The candidate assumes that they come from trusted service clients.
- Only the [tested PostgreSQL 19.0 build](README.md#scope-and-limitations) is qualified. On a server reporting a different PostgreSQL 19 minor version, the library refuses capture and protected reads if it loads. A different major version rejects the library.
