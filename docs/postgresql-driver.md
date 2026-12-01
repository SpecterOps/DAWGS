# PostgreSQL driver

Connection pools, kind metadata, schema upgrades, and storage operations for the PostgreSQL backend.

[Documentation index](README.md) · [Project overview](../README.md)

## Supplied SQL sessions

`pg.AcquireSQLSession(ctx, pool, config)` leases a `pg.SQLSession` with the pool's
existing connection hooks. The caller chooses when to call `BeginSQL` and owns
the lease until `Release`. `ExecSQL` and `QuerySQL` preserve SQL inspection, bound
arguments, execution mode, and query result formats. A zero execution mode uses
the pool default. Binary result formats require a describing or caching mode.
Session acquisition validates these defaults before the caller begins SQL work.
`pg.OptionSetQueryExecMode` clears the graph transaction's binary format default
when selecting simple protocol or `QueryExecModeExec`.

`CommitSQL` reports the actual SQL outcome as `pg.CommitSucceeded`,
`pg.CommitRejected`, or `pg.CommitUnknown` alongside any error. The session
closes open streams before completing SQL and retains the first completion
outcome. `FinishSQL` rolls back unfinished work while retaining the lease for
session-affine cleanup. `pg.RetireSQLSession` prevents an active transaction
from committing and marks its physical connection for destruction on release.
Previously recorded commit outcomes stay available. Use the session from one
goroutine.

### Managed pool execution ownership

`pg.BindSQLPool(pool, manager)` binds a quiescent PostgreSQL pool to its own
metadata manager and preserves the configured hooks and caches. After
`ClaimExecution`, use `SQLPool.Acquire` for sessions and `RefreshMetadata` with
an idle supplied session for a forced kind reload. Drain operations before
closing the binding.

The SQL session, metadata, and external SQL consumer smoke tests exercise this
execution surface with temporary tables and session locks.
[Scoped PostgreSQL tests](testing.md#scoped-postgresql-sql-tests)

### Session metadata and compilation

`SchemaManager.BindMetadata` associates a leased SQL session with the shared
kind metadata cache. Bind the session before its first transactional statement
to reuse committed snapshots. Provide a `MutationExecutor` for kind
registration. The session uses its actual SQL outcome to publish committed
registrations, discard rejected changes, or invalidate uncertain state.

`SchemaManager.ParseQuery` returns an owned AST for inspection.
`pg.PrepareQueryAST` copies typed syntax and derives a structural cache identity.
`CompilePreparedQuery` and `CompileTextQuery` accept explicit kind mappers and
return SQL with request-local bindings. External metadata views with unverified
catalog state bypass shared SQL retention. Use the prepared AST for typed
execution and its rendered `Source` for diagnostics.

Supplied-session compilation uses SQL that can run in the caller's existing
transaction. Native PostgreSQL execution establishes the snapshot and budget
needed by automatic compact all-shortest search.
[Compact all-shortest search](#compact-all-shortest-search)

### Graph and batch execution

`pg.NewNodeQuery` and `pg.NewRelationshipQuery` dispatch builder ASTs through
the caller's callback. `pg.NewMutationBatch` shares buffering, bulk SQL, COPY,
and generated ID handling over a caller-owned `BatchExecution`. The caller
supplies graph and kind resolution, execution, and SQL completion.

`pg.ExecuteMultipartQuery` executes mutation stages in the caller's SQL
transaction. Closing its result before commit drops temporary stage relations.
When a community SQL session commits with the result still open, PostgreSQL
drops the relations and a later result close skips the drop. Community SQL
sessions retain stage, scan, and cleanup errors for their commit decision.
Custom executors must close the result and propagate its errors before commit.
`pg.PrepareTraversalBudget` resets accounting for open-range queries in the
current SQL execution unit.

## Graph selection and schema assertion

PostgreSQL `WithGraph` selects an existing graph without creating partitions or
reconciling indexes/constraints. Missing graphs return an error. Explicit schema
assertion creates or reconciles every declared graph, including secondary graphs
and previously cached graphs. Kind registration and mapping inside transactions
use the connection already owned by that transaction. New kind IDs become shared
metadata only after commit, so rollback does not leave cached nonexistent IDs.

## Compilation caches

The PostgreSQL driver bounds repeated work with immutable 256-entry Cypher AST and SQL translation caches. The shared AST
cache is sharded to avoid serializing unrelated query shapes while preserving same-query AST reuse. Translation
entries are keyed by normalized query text, graph ID, a collision-safe parameter-name/type shape, and the effective
versioned traversal-policy identity; they retain SQL
and parameter-source mappings, never request values or defaults, and fail closed when a required source value is absent.
Cached query text is released by LRU eviction or driver close, and diagnostics expose aggregate counters without query
text.

## PostgreSQL connection-local translation cache

The PostgreSQL driver uses connection-local SQL translation caches. Pool construction owns the required connection
lifecycle hooks; callers continue to hand the resulting `*pgxpool.Pool` to `dawgs.Open`:

```go
poolConfig, err := pgxpool.ParseConfig(connectionString)
if err != nil {
	return err
}

pool, err := pg.NewPool(poolConfig)
if err != nil {
	return err
}
database, err := dawgs.Open(ctx, pg.DriverName, dawgs.Config{Pool: pool})
if err != nil {
	return err
}
defer database.Close(ctx)
```

`pg.DefaultRuntimeConfig()` uses 64 retained translation entries per live physical PostgreSQL connection and a 5-50
connection pool. Pass `pg.RuntimeConfig{TranslationCacheEntries: 0}` to `pg.NewPoolWithRuntimeConfig` to disable
connection-local retention, or configure exact bounds with `pg.RuntimeConfig{TranslationCacheEntries: 64,
SharedShortestPathTemplateEntries: 128, Pool: &pg.PoolConfig{MinConnections: 0, MaxConnections: 4}}`. The shared
shortest-path tier retains only immutable SQL templates and fresh bindings are always negotiated per execution; set its
capacity to zero to disable it. Negative cache capacity, negative minimums, zero maximums, and inverted limits are
rejected. The theoretical aggregate entry bound is live physical connections multiplied by this capacity, not a global
bound.

A cache remains with its physical `*pgx.Conn` across pool lease release and reacquisition, and is removed when that
connection closes or the driver closes. `TranslationCacheStats` reports opaque diagnostic connection IDs and aggregate,
query-text-free counters only. Cached entries retain immutable SQL and parameter-source metadata; every hit binds the
current caller values. The driver keeps the parse cache driver-wide, caches neither results nor routing decisions, and advances
its generation after successful schema assertion and kind refresh. Stable-snapshot traversal workspaces are marked ready
only for the current physical connection and schema generation, then reinitialized after reset, closure, or generation
change. For out-of-band schema changes that affect types or generated SQL, reset or recreate the pool before continuing.

PostgreSQL MATCH treats unregistered node labels and relationship types as empty matches without registering them.
Known relationship-type alternatives remain eligible; label conjunctions, negation and OPTIONAL MATCH retain their
normal semantics. Lookup, cancellation and database failures still return errors. Plans that depend on missing kinds
bypass translation retention so later registration is visible; CREATE retains its kind-registration behavior.

PostgreSQL kind metadata uses immutable shared snapshots and small private transaction
maps. Attaching to an existing graph loads the catalog before exposing the first
transaction; concurrent first readers share that load. Schema assertion creates
storage before servicing pending metadata refreshes, including after a failed refresh.
Warm fluent, Cypher and Raw graph reads use cached mappings without catalog
queries or copying the dictionary. Name misses look up only the missing names on
the owned connection; unknown reads never register kinds or retain negative results.
Registrations become shared after their actual commit, including successful
autocommit registration statements used by batches.

An unknown result kind ID keeps the mapping error and signals a full reload at a
later idle query boundary, including before an explicit transaction starts. Result
decoding performs no catalog SQL and does not retry the failed query. Concurrent
reload requests are coalesced; there is no timer, polling or default refresh cadence.
External kind additions become visible through name misses or this result-miss
signal. After externally deleting kind metadata or resetting its catalog, commit
those changes and call `driver.RefreshKinds(ctx)` on every affected driver instance
before continuing. Raw SQL catalog writes are opaque to the driver; cached positive
entries cannot detect their own deletion, so there is no automatic freshness bound.
Explicit refresh replaces both mapping directions and invalidates both translation
layers; automatic reloads also invalidate translations when mappings disappear or
change. `GetKindIDsByKind` continues to return an independently mutable copy.

READ COMMITTED transactions and batch flushes adopt refreshed mappings before
binding kind IDs. After a destructive refresh, repeatable-read and serializable
transactions read the catalog once through their own transaction and retain that
private view. This establishes PostgreSQL's snapshot if no data statement has run
yet, or preserves the catalog visible to an existing snapshot, so mappings match
the rows being read. Unchanged warm queries need no catalog read. Private
registrations remain visible to their owning transaction and cannot republish an
obsolete catalog view.

`TranslationCacheStats().SQLGeneration` reports `KindLookup`, `KindRefresh` and
`KindRegistration` counts and durations for actual metadata work. Their `Dispatch`
field includes reading and closing metadata results. Ordinary cached metadata
checks emit no timing sample and read no clock. See the
[recorded kind-cache performance results](reviews/pg-v2-pr-draft.md#postgresql-warmed-kind-cache-comparison)
for regression coverage, measurements and their limits.

Closed pools are collectable after callers release them.
The pool/runtime registry and runtime's pool reference are weak, so retaining or reusing `Pool.Config()` does not
retain closed original pools. `Driver.Close` still releases its state synchronously.

After schema assertion, applications may opt in to pre-prepare selected hot PostgreSQL statements without executing them:

```go
if err := database.WarmStatements(ctx, "select 1"); err != nil {
	return err
}
```

Warm-up touches each currently idle physical connection and uses pgx's normal `CacheStatement` identity, so the first
regular execution adopts the prepared server statement rather than creating a second one. The driver records only SHA-256
statement identities in its lifecycle state; `TranslationCacheStats` includes aggregate workspace and warm-up counters.
For a persistent, explicitly selected warm set that also applies to new physical connections, use
`database.SetStatementWarmupPolicy(ctx, statements...)`; passing no statements clears the future warm set. Pools supplied
to `pg.NewDriver` must have been created by `pg.NewPool` or `pg.NewPoolWithRuntimeConfig` so those lifecycle hooks are in
place.

## Driver-wide compilation cache

The PostgreSQL driver has a bounded, driver-wide Cypher compilation cache for both text Cypher and programmatic graph
queries. Its default capacity is 256 entries; callers that need a different capacity can use
`pg.NewDriverWithOptions`. Builder identities include a bounded typed AST digest, so ASTs that render the same Cypher
text cannot reuse one another's SQL. Runtime parameter values are rebound on each hit; unsupported fingerprint shapes
compile without cache reuse. The process-wide `pg.SetOptimizedTranslation` switch selects baseline translation for
newly started builder compilations across PostgreSQL drivers. Text Cypher through
`tx.Query` retains its optimizer and connection-local cache independently. See
[PostgreSQL translation](postgresql_translation.md#translation-cache) for the cache contract and rollback controls.

## Compact all-shortest search

Qualified directed `allShortestPaths` queries resolve endpoint predicates once
and search a predecessor DAG. Both property predicates and ID predicates select
this path automatically; an omitted upper bound stays open:

```cypher
MATCH p = allShortestPaths((s)-[*1..]->(t))
WHERE s.name = $source AND t.objectid = $target
RETURN p
```

Discovery completes the first layer containing the target and retains every
relationship-distinct predecessor at that distance. It enumerates the resulting
shortest paths afterward. No matching endpoint yields no paths; multiple
matches evaluate every endpoint pair at its own minimum distance. Endpoint and
pair admission share the search budget, so matching properties need not be unique.
There is no implicit 15- or 64-hop cutoff. Explicit Cypher maxima remain inclusive.

The automatic envelope is one read-only, non-optional directed all-shortest
traversal, minimum depth one, with independently resolvable endpoint filters.
Path-dependent predicates, relationship property predicates, correlated inputs, mutations,
minimum zero, and other unqualified shapes retain their existing execution.
Property type guards, labels, parallel relationship kinds, and complete ordered
path values are preserved.

Direct `id(s) <> id(t)` predicates in the traversal's `MATCH ... WHERE` also
qualify, including reversed operands and parentheses around the comparison or
ID invocations.
They must be conjunctive terms. Endpoint inequalities under OR or NOT, and
other cross-endpoint correlations, retain their existing execution. Equal
endpoint pairs are removed before
pair admission and search, while matching endpoint rows retain their normal
membership charges:

```cypher
MATCH p = allShortestPaths((s)-[*1..]->(t))
WHERE s.name IN $sources AND t.objectid IN $targets AND id(s) <> id(t)
RETURN p
```

An overlapping endpoint set can therefore return paths between distinct nodes,
and a guarded self-only pair returns no paths. Unguarded self-pairs retain their
existing error. An inequality after a later `WITH` stays after the traversal and
does not suppress an earlier self-endpoint error. The driver and compiler use
the same eligibility analysis, including for these pair filters.

Eligible `tx.Relationships().Filter(...).FetchAllShortestPaths(...)` calls use the
same compact search with optimized builder translation enabled. This includes
the `StartID`, `EndID`, and positive `KindIn` filters used by BHE/BHCE pathfinding.
Conjunctive kind filters intersect; pure positive OR groups union their kinds.
The compiler preserves mixed Boolean predicates and other relationship
observations on their existing route. Builder AST identity, parameter rebinding,
and relationship-kind selection remain part of compilation and caching.

Default `tx.Query` and eligible builder calls own a Repeatable Read transaction
through result consumption. Existing Repeatable Read and Serializable
transactions are reused. Caller-owned Read Committed transactions retain the
previous traversal. For builders, earlier node lookups in the enclosing delegate
keep their existing transaction semantics; the snapshot covers the path query,
endpoint resolution, discovery, hydration, and cursor consumption. Closing a
cursor early or canceling it rolls back an owned snapshot before the leased
connection can be reused. Direct users of the new translated SQL must supply a
stable transaction snapshot. Schema assertion installs the new versioned
function and workspace before the compiler is used.

## Traversal limits

Pass traversal budget overrides through the configuration supplied to `dawgs.Open`:

```go
database, err := dawgs.Open(ctx, pg.DriverName, dawgs.Config{
	Pool:                pool,
	TraversalStateLimit: 1_000_000,
	TraversalByteLimit:  256 * 1024 * 1024,
})
if err != nil {
	return err
}
defer database.Close(ctx)
```

| Configuration field | PostgreSQL setting | Unit | SQL fallback when unset |
| --- | --- | --- | --- |
| `TraversalStateLimit` | `dawgs.traversal_state_limit` | Admitted traversal work records | 100,000 |
| `TraversalByteLimit` | `dawgs.traversal_byte_limit` | Cumulative estimated traversal bytes | 67,108,864 (64 MiB) |

Both fields are `int64`. Set either independently to a positive value to override
the corresponding PostgreSQL setting. Zero leaves that setting inherited from
the connection, including role, database, or connection-startup configuration.
An unset or empty inherited setting uses the SQL fallback above. Negative values
cause the PostgreSQL constructor to return an error. Other drivers ignore these
PostgreSQL-specific fields. Increasing a budget permits more work and can increase
execution time and storage use; the example values are illustrative.

Overrides are defaults for each DAWGS operation, applied on its leased connection
before the delegate runs. They cover Cypher and builder queries on both existing
and newly created pooled connections. Explicit transactions use transaction-local
settings. Autocommit operations temporarily change the session settings and restore
the overridden values before returning the connection to the pool, including after
delegate failures or cancellation. If restoration fails, DAWGS logs the error and
closes the connection. Unconfigured settings are left untouched.

Callers may still issue raw SQL settings inside the operation to override its
defaults. Constructor configuration does not alter the pool's startup configuration
or set database-wide defaults. Existing `pg.NewDriver` constructors continue to
inherit their connection settings.

Budgets count admitted traversal work rather than result rows or actual PostgreSQL
process memory. They do not impose a maximum path depth. Accounting remains fresh
per query and shared across its multipart stages; exhausting a budget reports
SQLSTATE `54000`. See [query semantics](query-semantics.md) and the
[open-ended traversal policy](open_ended_traversal_policy.md).

Compact all-shortest searches charge one state for each endpoint, pair, seen node,
current-layer candidate, retained predecessor, enumeration record, and emitted
path. Estimated bytes are 64 per endpoint/pair, 32 per seen node, 64 each for a
candidate and its retained predecessor, and `128 + 8 * relationship_count` per
enumeration/output array. Ordinary open trail admission retains its existing
`128 + 8 * depth` estimate. These cumulative estimates do not measure PostgreSQL
RSS, join/sort memory, or hydrated property payloads. Examining rejected adjacency
edges can still consume CPU; query cancellation remains an independent control.
Exact-limit completion succeeds; the next required admission raises `54000` with
the phase and counters in the error detail. No fallback replenishes the budget.
Compact execution can still need a raised budget on a large graph; defaults are
unchanged.

## Storage maintenance

The PostgreSQL driver requires PostgreSQL 16 or newer; PostgreSQL 18 is recommended. `OptimizeStorage` performs
storage maintenance on the `node` and `edge` tables in the following order:

1. Drops INVALID btree indexes on `node` and `edge` partitions whose names end in `_ccnew[N]` or `_ccold[N]`. These are
   left behind when a `REINDEX CONCURRENTLY` is interrupted. Drops use `DROP INDEX CONCURRENTLY IF EXISTS`.
2. Runs `VACUUM (ANALYZE) node, edge`, which covers every partition.
3. Rebuilds every valid btree index on `node` and `edge` partitions with `REINDEX INDEX CONCURRENTLY`, smallest first,
   so that an early cancellation still completes as many rebuilds as possible. GIN indexes are not rebuilt; `VACUUM`
   already merges their pending lists.

Concurrent drops and rebuilds take `SHARE UPDATE EXCLUSIVE` locks, which do not block reads or writes. A failure on one
statement does not stop the remaining work; every failure is returned together as a joined error. Context cancellation
stops the pass before the next statement and is included in the returned error. A cancelled rebuild may leave an
INVALID `_ccnew` index behind, which the next pass drops in step 1. The pass applies no thresholds and has no time
limit; callers are responsible for scheduling it, for example behind a cooldown.

Use `graph.AsDriver[graph.Wiper](database)` to discover whole-database graph
deletion. `WipeGraph` atomically truncates node and edge partitions and runs the
optional retain callback. An error from the callback rolls back the deletion.

## Indexes and upgrades

PostgreSQL translates exact string property equality with a JSON string type guard and `properties ->>` extraction, so
indexes created on expressions such as `properties ->> 'objectid'` and `properties ->> 'name'` can be used for selective
anchors without matching JSON booleans or numbers. The PostgreSQL edge schema uses four baseline B-tree indexes per
partition: the primary key, a unique `(start_id, kind_id, end_id, graph_id) INCLUDE (id)` index that also covers outbound
traversal, an `(end_id, kind_id) INCLUDE (id, start_id)` inbound traversal index, and a narrow `(kind_id)` index for typed
counts and deletes. Avoiding heap reads during traversal requires topology-only reads and all-visible heap pages;
Cypher relationship counts that validate endpoint existence may still fetch edge rows for endpoint IDs.

Schema assertion replaces the historical edge uniqueness constraints and removes the superseded covering indexes on
existing partitions. This first upgrade takes table locks and rebuilds the affected indexes; schedule it for a suitable
maintenance window on large databases. Subsequent assertions preserve the replacement indexes. See
[indexing notes](postgresql_translation.md#indexing-notes) for the layout and regression coverage.

PostgreSQL property index regression coverage is hard-failing under the `manual_integration` tag. The synthetic plan
test translates Cypher to PgSQL, disables sequential scans for the `EXPLAIN`, and requires explicit node property
indexes to appear in the JSON plan.
