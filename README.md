# DAWGS

**Database Abstraction Wrapper for Graph Schemas**

![A Corgi Treat](logo_small.png)

DAWGS is a Go library for working with property graphs through a shared database
interface. Run graph queries on vanilla PostgreSQL without database plugins, or
use Neo4j's native graph engine. DAWGS provides openCypher parsing, a PostgreSQL
SQL translator, and Go APIs for graph queries, traversal, and batch updates.

## Supported backends

| Backend | Query execution | Requirements |
| --- | --- | --- |
| PostgreSQL | Translates supported openCypher queries to SQL. | PostgreSQL 16 or newer; 18 recommended. No graph extension required. |
| Neo4j | Executes Cypher through the native driver. | Neo4j using the Go v5 driver. |

Cypher support varies by backend. See [syntax support](cypher/Cypher%20Syntax%20Support.md)
and [query compatibility](docs/query-semantics.md) for supported forms and limitations.

## Get started

Install from your Go project:

```bash
go get github.com/specterops/dawgs
```

Use the Go toolchain specified in [go.mod](go.mod). The driver packages are
[`drivers/pg`](drivers/pg) and [`drivers/neo4j`](drivers/neo4j).
See the [PostgreSQL driver guide](docs/postgresql-driver.md) for pool setup and runtime configuration.
PostgreSQL callers can set `dawgs.Config.TraversalStateLimit` and `TraversalByteLimit`
to override traversal admission budgets for their database operations. Zero inherits
the PostgreSQL session setting; see [traversal limits](docs/postgresql-driver.md#traversal-limits)
for units, defaults, and examples.

PostgreSQL automatically uses budgeted compact discovery for qualified directed
`allShortestPaths` queries with property or ID endpoint predicates. Open ranges
need no user-supplied hop limit. Direct endpoint-ID inequalities in the same
`MATCH ... WHERE` can exclude self-pairs while retaining compact search.
Normal Cypher reads and eligible
`FetchAllShortestPaths` builder calls establish their search snapshot automatically;
see [compact all-shortest search](docs/postgresql-driver.md#compact-all-shortest-search)
for supported shapes and transaction behavior.

Driver authors can reuse PostgreSQL connection, metadata, compilation, and
batch services with their own SQL execution lifecycle. See the
[supplied SQL session guide](docs/postgresql-driver.md#supplied-sql-sessions).

To build and run unit tests from a checkout:

```bash
make build
make test
```

Formatting, vet, and explicit test/coverage package selections exclude the generated
`cypher/parser` directory. Tests disable implicit vet; run `make lint` for authored-code vet checks.

Integration tests use a disposable PostgreSQL or Neo4j database selected by
`CONNECTION_STRING`. See [testing](docs/testing.md) for setup and commands.
The [reachability cache](docs/library-and-tools.md#reachability-and-containers) publishes complete intermediates,
bounds repeated expansion after memo eviction, and releases settled in-flight result references.
The [multi-relationship expansion regression checks](docs/testing.md#multi-relationship-expansion)
compare bounded traversals with exhaustive fixed patterns on both backends,
including path multiplicity, mutation state, fan-out timings, and PostgreSQL plans.
PostgreSQL fan-out fixtures refresh planner statistics before preparing their queries.
The [path materialization experiment](docs/testing.md#path-materialization-experiment)
checks complete path values and measures batching, wide properties, memory,
and time to first row, including `LIMIT 1`.
Measured findings and implementation follow-ups are recorded in the
[path materialization study](docs/experiments/path_batch_materialization_v1.md).

## Guides

- [PostgreSQL driver](docs/postgresql-driver.md): connections, caches, schema upgrades, and storage.
- [Query semantics](docs/query-semantics.md): backend behavior and compatibility.
- [Import and export](cmd/retriever/README.md): dump, load, scrub, and archive graphs.
- [Development](docs/development.md): formatting, tests, and contributor workflows.
- [Benchmarking](docs/benchmarking.md): performance captures and traversal qualification.
- [All documentation](docs/README.md): library utilities, architecture, and detailed references.
