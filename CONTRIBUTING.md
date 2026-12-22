# Contributing to pg_txanchor

## Project stage

`pg_txanchor` is a laboratory prototype. Version 0.6.0 is an unreleased candidate for an experimental preview on the [tested PostgreSQL 19.0 build](README.md#scope-and-limitations). Jan Suchánek is the sole merge and release authority, and a green CI run does not release anything.

Discuss substantial changes before you implement them. Use the [Baremon contact page](https://www.baremon.eu/contact/).

## Development environment

Build the pinned PostgreSQL 19.0 and start the lab as the [lab guide](lab/README.md) describes. [TESTING.md](TESTING.md) lists the test layers and their commands.

## Pull requests

A pull request should:

- solve one clearly described problem;
- name the PostgreSQL build it was tested on;
- include tests for observable behaviour;
- keep the refusal of unproved cases: a change must not turn an unknown outcome into `SATISFIED`;
- list the commands that were run and their results, and the checks that were not run;
- update the changelog for user-visible changes.

## Evidence and published content

Everything in this repository is public, including pull request descriptions, comments and CI artefacts. Do not include credentials, customer data, host names, IP addresses, account names, e-mail addresses or private paths. Use synthetic data and a neutral root such as `/var/tmp/pg_txanchor/<run-id>` for lab runs. The [lab guide](lab/README.md#evidence) has the rules for evidence files.

## Writing

Use plain British English in documentation, code comments, messages, commits and pull requests. Use spellings such as `behaviour` and `optimise`. Keep the original spelling in official names, identifiers, paths and quoted output.

Start with the result or the action the reader needs to take. Include any condition that changes how the reader should use the result.

## Licence

By contributing, you agree that your contribution is licensed under the PostgreSQL License used by this project, and you confirm that you have the right to submit it. Do not submit proprietary code or confidential information.

## Security

Do not report vulnerabilities publicly. Follow [SECURITY.md](SECURITY.md).
