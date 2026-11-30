# Contributing 🌳

## Prerequisites

- make
- python >= 3.11
- uv >= 0.5.0

## Getting started

`make install` creates the dev environment with:

- a virtualenv in _.venv/_
- git hooks for formatting & linting on git push (these also run in CI)

`. .venv/bin/activate` activates the virtualenv.

The make targets will update the virtualenv when _pyproject.toml_ changes.

## Usage

Run `make` to see the options for running tests, linting, formatting etc.

## Raising a PR

### PR title

PR titles must use [conventional commit](https://www.conventionalcommits.org/en/v1.0.0/) prefixes:

- `feat`: adding an unimplemented feature, including supporting a previously unhandled SQL syntax variant, clause, or argument form on an existing statement (e.g., bare columns in `MERGE ... INSERT ... VALUES`, schema-qualified temporary tables, `VALUES (...)` as a `MERGE USING` source).
- `fix`: fixing incorrect results, crashes, or regressions in already-supported syntax or behaviour.

`release-please` maps `feat` to minor bumps (`Features`) and `fix` to patch bumps (`Bug Fixes`).

Changes to behaviour covered by a test are considered breaking changes and are indicated with an exclamation mark (`!`) in the title.

### PR description

Keep PR descriptions focused on intent rather than implementation details:

- `### Why?`: explain the user problem or intent behind the change, and include `Fixes #<issue>` when applicable.
- `### How?`: summarize the conceptual approach in 1–2 sentences.
- Do not include diff narration, changed-file lists, or a `### Testing` / test-plan section.

### Tests

New features and bug fixes require a minimal test case that mimics the behaviour of Snowflake and passes when verified against a real Snowflake instance (agents can use the `snowflake-check` skill), or documents clearly where it deviates.
