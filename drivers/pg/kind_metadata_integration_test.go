//go:build manual_integration

package pg_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/stretchr/testify/require"
)

const (
	// metadataIntegrationCreateAllowedQuery creates a session-local deferred-constraint target.
	metadataIntegrationCreateAllowedQuery = "create temp table allowed_kind_ids (id smallint primary key)"

	// metadataIntegrationSeedAllowedQuery permits the two committed catalog IDs used by the common cases.
	metadataIntegrationSeedAllowedQuery = "insert into pg_temp.allowed_kind_ids(id) select id from pg_temp.kind"

	// metadataIntegrationAddConstraintQuery forces the next registration to fail at commit, after returning its ID.
	metadataIntegrationAddConstraintQuery = "alter table pg_temp.kind add foreign key (id) references pg_temp.allowed_kind_ids(id) deferrable initially deferred"

	// metadataIntegrationForeignKeyViolationCode identifies the intended deferred SQL rejection.
	metadataIntegrationForeignKeyViolationCode = "23503"

	// metadataIntegrationInvalidIntegerQuery forces client decoding failure without touching graph data.
	metadataIntegrationInvalidIntegerQuery = "select 'invalid integer'::text"
)

// metadataIntegrationTrace counts actual catalog work across public SQL consumers.
type metadataIntegrationTrace struct {
	// catalogs counts complete kind-catalog reads, excluding targeted lookups and registrations.
	catalogs atomic.Int64

	// lookups counts targeted name reads, including repeated negative lookups.
	lookups atomic.Int64

	// registrations counts insert-or-get statements without hiding failed commits.
	registrations atomic.Int64

	// commits counts actual SQL commit attempts, including rejected responses.
	commits atomic.Int64

	// rollbacks counts explicit cleanup of unfinished units.
	rollbacks atomic.Int64
}

// TraceQueryStart records only metadata SQL, including statements carrying diagnostic comments.
func (s *metadataIntegrationTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	statement := strings.ToLower(data.SQL)
	if strings.TrimSpace(statement) == "commit" {
		s.commits.Add(1)
	} else if strings.TrimSpace(statement) == "rollback" {
		s.rollbacks.Add(1)
	} else if strings.Contains(statement, "insert into kind") {
		s.registrations.Add(1)
	} else if strings.Contains(statement, "from kind where name = any") {
		s.lookups.Add(1)
	} else if strings.Contains(statement, "from kind;") {
		s.catalogs.Add(1)
	}

	return ctx
}

// TraceQueryEnd leaves completion and error handling with the SQL unit owner.
func (s *metadataIntegrationTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// runMetadataIntegrationUnit uses either ordinary manager operations or a concrete independent supplied-session owner.
// It touches only the temporary catalog on the fixture's single physical connection.
func runMetadataIntegrationUnit(fixture sqlSessionIntegrationFixture, manager *pg.SchemaManager, supplied bool, work func(pg.KindMapper) error, afterCommit ...func() error) error {
	if !supplied {
		return work(manager)
	}

	if session, err := pg.AcquireSQLSession(fixture.context, fixture.pool, pg.Config{
		Options: pgx.TxOptions{
			IsoLevel:   pgx.ReadCommitted,
			AccessMode: pgx.ReadWrite,
		},
		QueryExecMode: pgx.QueryExecModeExec,
	}); err != nil {
		return err
	} else {
		defer session.Release()
		if err := session.BeginSQL(fixture.context); err != nil {
			return err
		} else if metadata, err := manager.BindMetadata(fixture.context, session, &metadataExternalMutation{}); err != nil {
			return err
		} else {
			defer session.FinishSQL()
			if err := metadata.BeforeQuery(); err != nil {
				return err
			}

			if err := work(metadata); err != nil {
				return err
			}
			_, err := session.CommitSQL(fixture.context)
			if err == nil && len(afterCommit) > 0 {
				return afterCommit[0]()
			}
			return err
		}
	}
}

// TestSessionMetadataPostgresAutomaticDelegateCompletion exercises public delegate cleanup and post-commit errors without a metadata completion protocol.
func TestSessionMetadataPostgresAutomaticDelegateCompletion(t *testing.T) {
	for _, failure := range []string{"delegate", "publication"} {
		t.Run(failure, func(t *testing.T) {
			trace := &metadataIntegrationTrace{}
			fixture := newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{
				QueryExecMode: pgx.QueryExecModeExec,
			}, trace)
			_, err := fixture.session.ExecSQL(fixture.context, metadataIntegrationCreateCatalogQuery)
			require.NoError(t, err)
			fixture.session.Release()
			manager := pg.NewSchemaManager(fixture.pool, 0)
			cause := errors.New("operation failed")
			var (
				view      *pg.SessionMetadata
				kindID    int16
				callbacks int
			)
			err = runMetadataIntegrationUnit(fixture, manager, true, func(mapper pg.KindMapper) error {
				callbacks++
				view = mapper.(*pg.SessionMetadata)
				ids, err := mapper.AssertKinds(fixture.context, graph.Kinds{graph.StringKind("Private")})
				if err != nil {
					return err
				}
				kindID = ids[0]
				require.NotContains(t, manager.GetKindIDsByKind(), kindID)
				if failure == "delegate" {
					return cause
				}
				return nil
			}, func() error {
				require.Equal(t, graph.StringKind("Private"), manager.GetKindIDsByKind()[kindID], "metadata follows SQL success before publication policy")
				return cause
			})
			require.ErrorIs(t, err, cause)
			require.Equal(t, 1, callbacks)
			require.ErrorIs(t, view.BeforeQuery(), pg.ErrMetadataFinished)
			_, published := manager.GetKindIDsByKind()[kindID]
			require.Equal(t, failure == "publication", published)
			var count int64
			require.NoError(t, fixture.pool.QueryRow(fixture.context, metadataIntegrationCountNewQuery, "Private").Scan(&count))
			require.Equal(t, failure == "publication", count == 1)
			require.EqualValues(t, map[string]int64{"delegate": 0, "publication": 1}[failure], trace.commits.Load())
			require.EqualValues(t, map[string]int64{"delegate": 1, "publication": 0}[failure], trace.rollbacks.Load())
			require.Zero(t, fixture.pool.Stat().AcquiredConns())
		})
	}
}

// TestSessionMetadataPostgresAutomaticScanFailure prevents suppressed real pgx decoding errors from publishing a prior registration.
func TestSessionMetadataPostgresAutomaticScanFailure(t *testing.T) {
	trace := &metadataIntegrationTrace{}
	fixture := newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{
		QueryExecMode: pgx.QueryExecModeExec,
	}, trace)
	_, err := fixture.session.ExecSQL(fixture.context, metadataIntegrationCreateCatalogQuery)
	require.NoError(t, err)
	require.NoError(t, fixture.session.BeginSQL(fixture.context))
	manager := pg.NewSchemaManager(fixture.pool, 0)
	metadata, err := manager.BindMetadata(fixture.context, fixture.session, &metadataExternalMutation{})
	require.NoError(t, err)
	ids, err := metadata.AssertKinds(fixture.context, graph.Kinds{graph.StringKind("Private")})
	require.NoError(t, err)
	rows, err := fixture.session.QuerySQL(fixture.context, metadataIntegrationInvalidIntegerQuery)
	require.NoError(t, err)
	require.True(t, rows.Next())
	var number int
	scanErr := rows.Scan(&number)
	require.Error(t, scanErr)
	outcome, err := fixture.session.CommitSQL(fixture.context)
	require.Equal(t, pg.CommitRejected, outcome)
	require.ErrorIs(t, err, scanErr)
	require.ErrorIs(t, metadata.BeforeQuery(), pg.ErrMetadataFinished)
	require.NotContains(t, manager.GetKindIDsByKind(), ids[0])
	require.Zero(t, trace.commits.Load())
	fixture.session.FinishSQL()
	require.EqualValues(t, 1, trace.rollbacks.Load())
}

// TestSessionMetadataPostgresOrdinaryExplicitCommit retains the core delegate workflow after an immediate commit.
func TestSessionMetadataPostgresOrdinaryExplicitCommit(t *testing.T) {
	trace := &metadataIntegrationTrace{}
	fixture := newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{
		QueryExecMode: pgx.QueryExecModeExec,
	}, trace)
	_, err := fixture.session.ExecSQL(fixture.context, metadataIntegrationCreateCatalogQuery)
	require.NoError(t, err)
	fixture.session.Release()
	manager := pg.NewSchemaManager(fixture.pool, 0)
	callbacks := 0
	require.NoError(t, manager.WriteTransaction(fixture.context, func(tx graph.Transaction) error {
		callbacks++
		result := tx.Raw(sqlSessionIntegrationBackendQuery, nil)
		result.Close()
		if err := result.Error(); err != nil {
			return err
		}
		return tx.Commit()
	}))
	require.Equal(t, 1, callbacks)
	require.EqualValues(t, 1, trace.commits.Load())
	require.Zero(t, fixture.pool.Stat().AcquiredConns())
}

// TestSessionMetadataPostgresSharedConsumers qualifies public ordinary and supplied-session catalog operations on temporary state.
func TestSessionMetadataPostgresSharedConsumers(t *testing.T) {
	for _, supplied := range []bool{false, true} {
		t.Run(fmt.Sprintf("supplied=%t", supplied), func(t *testing.T) {
			trace := &metadataIntegrationTrace{}
			fixture := newSQLSessionIntegrationFixtureWithConfig(t, pg.Config{
				QueryExecMode: pgx.QueryExecModeExec,
			}, trace)
			_, err := fixture.session.ExecSQL(fixture.context, metadataIntegrationCreateCatalogQuery)
			require.NoError(t, err)
			_, err = fixture.session.ExecSQL(fixture.context, metadataIntegrationSeedCatalogQuery, "Known")
			require.NoError(t, err)
			fixture.session.Release()

			manager := pg.NewSchemaManager(fixture.pool, 0)
			for _, name := range []string{"Known", "Missing", "Missing"} {
				err := runMetadataIntegrationUnit(fixture, manager, supplied, func(mapper pg.KindMapper) error {
					ids, err := mapper.MapKinds(fixture.context, graph.Kinds{graph.StringKind(name)})
					if err == nil {
						require.Equal(t, []int16{1}, ids)
					}
					return err
				})
				if name == "Known" {
					require.NoError(t, err)
				} else {
					var missing *pgsql.MissingKindsError
					require.ErrorAs(t, err, &missing)
				}
			}
			require.EqualValues(t, 1, trace.catalogs.Load(), "cold initialization is shared by subsequent units")
			require.EqualValues(t, 2, trace.lookups.Load(), "unknown names are looked up without negative caching")

			for _, source := range []string{
				"MATCH (n:Known) WHERE id(n) = $wanted RETURN n",
				"MATCH (n:Known) WHERE id(n) = $wanted SET n.marked = true RETURN n",
			} {
				var first pg.CompiledQuery
				for _, wanted := range []int64{1, 2} {
					require.NoError(t, runMetadataIntegrationUnit(fixture, manager, supplied, func(mapper pg.KindMapper) error {
						compiled, err := manager.CompileTextQuery(fixture.context, source, map[string]any{"wanted": wanted}, metadataTestGraphID, mapper)
						if err != nil {
							return err
						}
						if first.Statement == "" {
							first = compiled
						} else {
							require.Equal(t, first.Statement, compiled.Statement)
							require.NotEqual(t, first.Parameters, compiled.Parameters)
						}
						return nil
					}))
				}
			}
			require.NoError(t, runMetadataIntegrationUnit(fixture, manager, supplied, func(mapper pg.KindMapper) error {
				ids, err := mapper.AssertKinds(fixture.context, graph.Kinds{graph.StringKind("New")})
				if err == nil {
					require.Equal(t, []int16{2}, ids)
				}
				return err
			}))
			require.Equal(t, graph.StringKind("New"), manager.GetKindIDsByKind()[2])

			for _, statement := range []string{metadataIntegrationCreateAllowedQuery, metadataIntegrationSeedAllowedQuery, metadataIntegrationAddConstraintQuery} {
				_, err := fixture.pool.Exec(fixture.context, statement)
				require.NoError(t, err)
			}
			err = runMetadataIntegrationUnit(fixture, manager, supplied, func(mapper pg.KindMapper) error {
				_, err := mapper.AssertKinds(fixture.context, graph.Kinds{graph.StringKind("Rejected")})
				return err
			})
			var rejected *pgconn.PgError
			require.ErrorAs(t, err, &rejected)
			require.Equal(t, metadataIntegrationForeignKeyViolationCode, rejected.Code)
			require.NotContains(t, manager.GetKindIDsByKind(), int16(3), "deferred commit rejection cannot publish its returned ID")
			require.EqualValues(t, 1, trace.catalogs.Load(), "warm units and mutation templates do not reload the full catalog")
			require.EqualValues(t, 2, trace.registrations.Load())
		})
	}
}
