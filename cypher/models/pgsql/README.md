# BloodHound PgSQL Model

This package contains a syntax model for the PostgreSQL SQL dialect. It also contains a translation implementation to
take openCypher input and output valid PostgreSQL SQL. This model is not intended to be a complete implementation of all
available SQL dialect features but rather the subset of the dialect required to perform openCypher to PostgreSQL
translation.

**Expected PostgreSQL SQL dialect version**: `16.X`

## Formatting

The `format` package contains the string rendering logic for the PgSQL syntax model.

## Translation

The `translate` package contains the openCypher translation implementation.

Caller parameters and Cypher variables have independent namespaces. For example,
`MATCH (n:User {name:$n}) RETURN n` binds `$n` without replacing the node variable
`n`. Repeated parameters retain one generated SQL binding even when a later WITH
alias uses the same name. Shared read and mutation fixtures cover these collisions.

## Optimization

The `optimize` package analyzes Cypher query shape before PostgreSQL SQL emission. See
[PostgreSQL Translation](../../../docs/postgresql_translation.md) for optimizer coverage, indexing notes, and
validation workflow.

## Visualization

The `visualization` package contains a PUML digraph formatter for the PgSQL syntax model.

## Test Cases

The `test` package contains the test cases used to validate translation.
