package pg_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/stretchr/testify/require"
)

const (
	// metadataTestGraphID identifies the supplied session's graph in compilation tests.
	metadataTestGraphID int32 = 7

	// metadataTestKnownID is the catalog identifier read inside the supplied scope.
	metadataTestKnownID int16 = 3

	// metadataTestNewID is returned by kind registration inside the mutation scope.
	metadataTestNewID int16 = 4

	// metadataTestCatalogSQL matches the shared metadata catalog query, including its SQL comment.
	metadataTestCatalogSQL = `(?s)select id, name\s+from kind;`

	// metadataTestInsertSQL matches the shared insert-or-get-kind statement.
	metadataTestInsertSQL = `(?s)with\s+existing as .*insert into kind`

	// metadataTestLookupSQL matches a targeted lookup without registration or a full reload.
	metadataTestLookupSQL = `select id, name from kind where name = ANY`
)

// metadataExternalMutation records mutation admission before work and can reject it.
type metadataExternalMutation struct {
	// calls counts guard entries, including rejected attempts.
	calls int

	// err rejects mutation without invoking SQL work when non-nil.
	err error
}

// Mutate models caller-owned mutation admission without any SQL or commit ownership.
func (s *metadataExternalMutation) Mutate(work func() error) error {
	s.calls++
	if s.err != nil {
		return s.err
	}

	return work()
}

// metadataExternalFixture holds independent public components without a pg driver or transaction.
type metadataExternalFixture struct {
	// manager supplies shared compilation and committed metadata publication.
	manager *pg.SchemaManager

	// mock checks SQL statements across separately owned test units.
	mock pgxmock.PgxConnIface

	// units maps each view to its actual completion owner.
	units map[*pg.SessionMetadata]*metadataExternalUnit
}

// newMetadataExternalFixture creates public community components and checks SQL cleanup.
func newMetadataExternalFixture(t *testing.T) metadataExternalFixture {
	t.Helper()

	mock, err := pgxmock.NewConn()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, mock.ExpectationsWereMet()) })

	return metadataExternalFixture{
		manager: pg.NewSchemaManager(nil, 0),
		mock:    mock,
		units:   make(map[*pg.SessionMetadata]*metadataExternalUnit),
	}
}

// metadataExternalUnit owns the real reusable lifecycle over one SQL transaction double.
type metadataExternalUnit struct {
	// session records actual commit/rollback completion for its bound views.
	session pg.SQLSession

	// mock supplies commit and rollback expectations for this unit.
	mock pgxmock.PgxConnIface

	// ended prevents test cleanup from expecting rollback after actual SQL completion.
	ended bool
}

// metadataUnownedSession represents the old query-only seam without a trustworthy SQL completion owner.
type metadataUnownedSession struct {
	// SQLSession supplies unused signatures; binding must reject before invoking them.
	pg.SQLSession
}

// TestSessionMetadataExternalRequiresLifecycle rejects unsupported custom sessions before metadata I/O.
func TestSessionMetadataExternalRequiresLifecycle(t *testing.T) {
	fixture := newMetadataExternalFixture(t)
	metadata, err := fixture.manager.BindMetadata(context.Background(), metadataUnownedSession{}, nil)
	require.ErrorIs(t, err, pg.ErrMetadataLifecycleRequired)
	require.Nil(t, metadata)
}

// rollback finishes unfinished SQL before returning the test lease.
func (s *metadataExternalUnit) rollback() {
	if !s.ended {
		s.mock.ExpectRollback()
		s.session.FinishSQL()
		s.ended = true
	}
}

// end supplies a server response or actual rollback, never a metadata completion outcome.
func (s *metadataExternalUnit) end(t *testing.T, outcome pg.CommitOutcome) {
	t.Helper()

	if outcome == pg.CommitRejected {
		s.rollback()
		return
	}
	if !s.ended {
		expected := s.mock.ExpectCommit()
		if outcome == pg.CommitUnknown {
			expected.WillReturnError(errors.New("connection lost during SQL commit"))
		}
		s.ended = true
	}
	actual, err := s.session.CommitSQL(context.Background())
	require.Equal(t, outcome, actual)
	if outcome == pg.CommitSucceeded {
		require.NoError(t, err)
	} else {
		require.Error(t, err)
	}
}

// open creates a real lifecycle owner without constructing a private graph transaction.
func (s metadataExternalFixture) open(t *testing.T) *metadataExternalUnit {
	t.Helper()

	unit := &metadataExternalUnit{
		session: pg.NewSQLSessionForTest(s.mock),
		mock:    s.mock,
	}
	t.Cleanup(func() { unit.rollback(); unit.session.Release() })
	return unit
}

// bind reads a private catalog through a session with an automatic completion owner.
func (s metadataExternalFixture) bind(t *testing.T, mutation pg.MutationExecutor) *pg.SessionMetadata {
	t.Helper()

	unit := s.open(t)
	s.mock.ExpectQuery(metadataTestCatalogSQL).
		WithArgs(pgx.NamedArgs(nil)).
		WillReturnRows(pgxmock.NewRows([]string{"id", "name"}).AddRow(metadataTestKnownID, "Known")).
		RowsWillBeClosed()
	metadata, err := s.manager.BindMetadata(context.Background(), unit.session, mutation)
	require.NoError(t, err)
	s.units[metadata] = unit
	return metadata
}

// TestSessionMetadataExternalReadView checks isolation from shared kinds and zero-I/O decoding.
func TestSessionMetadataExternalReadView(t *testing.T) {
	fixture := newMetadataExternalFixture(t)
	metadata := fixture.bind(t, nil)
	defer fixture.units[metadata].rollback()
	require.NoError(t, metadata.BeforeQuery())

	ids, err := metadata.MapKinds(context.Background(), graph.Kinds{graph.StringKind("Known")})
	require.NoError(t, err)
	require.Equal(t, []int16{metadataTestKnownID}, ids)
	kind, err := metadata.MapKindID(context.Background(), metadataTestKnownID)
	require.NoError(t, err)
	require.Equal(t, graph.StringKind("Known"), kind)
	require.Empty(t, fixture.manager.GetKindIDsByKind(), "a private SQL view cannot publish before completion")

	fixture.mock.ExpectQuery(metadataTestLookupSQL).
		WithArgs(pgx.NamedArgs{"names": []string{"Missing"}}).
		WillReturnRows(pgxmock.NewRows([]string{"id", "name"})).RowsWillBeClosed()
	_, err = metadata.MapKinds(context.Background(), graph.Kinds{graph.StringKind("Known"), graph.StringKind("Missing")})
	var missing *pgsql.MissingKindsError
	require.ErrorAs(t, err, &missing)
	require.Equal(t, graph.Kinds{graph.StringKind("Missing")}, missing.Kinds)
	require.Equal(t, []int16{metadataTestKnownID}, missing.KindIDs)
	_, err = metadata.MapKindIDs(context.Background(), []int16{metadataTestNewID})
	require.Error(t, err)
	_, err = metadata.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("New")})
	require.ErrorIs(t, err, pg.ErrMetadataReadOnly)
}

// TestSessionMetadataExternalCompletion checks rejection, uncertainty, success, and one-time publication.
func TestSessionMetadataExternalCompletion(t *testing.T) {
	for _, outcome := range []pg.CommitOutcome{pg.CommitSucceeded, pg.CommitRejected, pg.CommitUnknown} {
		t.Run(fmt.Sprint(outcome), func(t *testing.T) {
			fixture := newMetadataExternalFixture(t)
			mutation := &metadataExternalMutation{}
			metadata := fixture.bind(t, mutation)
			fixture.mock.ExpectQuery(metadataTestInsertSQL).
				WithArgs(pgx.NamedArgs{"name": "New"}).
				WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(metadataTestNewID)).RowsWillBeClosed()

			ids, err := metadata.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("New"), graph.StringKind("New")})
			require.NoError(t, err)
			require.Equal(t, []int16{metadataTestNewID, metadataTestNewID}, ids)
			require.Equal(t, 1, mutation.calls)
			require.Empty(t, fixture.manager.GetKindIDsByKind())

			fixture.units[metadata].end(t, outcome)
			fixture.units[metadata].end(t, outcome)
			if outcome == pg.CommitSucceeded {
				require.Equal(t, graph.StringKind("New"), fixture.manager.GetKindIDsByKind()[metadataTestNewID])
			} else {
				require.Empty(t, fixture.manager.GetKindIDsByKind())
			}

			_, err = metadata.MapKind(context.Background(), graph.StringKind("New"))
			require.ErrorIs(t, err, pg.ErrMetadataFinished)
			_, err = metadata.CompileText("MATCH (n) RETURN n", nil, metadataTestGraphID)
			require.ErrorIs(t, err, pg.ErrMetadataFinished)
		})
	}
}

// TestSessionMetadataExternalMutationGuard proves rejected work never reaches registration SQL.
func TestSessionMetadataExternalMutationGuard(t *testing.T) {
	fixture := newMetadataExternalFixture(t)
	guardErr := errors.New("mutation admission rejected")
	mutation := &metadataExternalMutation{
		err: guardErr,
	}
	metadata := fixture.bind(t, mutation)
	defer fixture.units[metadata].rollback()

	_, err := metadata.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("New")})
	require.ErrorIs(t, err, guardErr)
	require.Equal(t, 1, mutation.calls)
}

// TestSessionMetadataExternalCompilation exercises typed ASTs and rebound text with private kinds.
func TestSessionMetadataExternalCompilation(t *testing.T) {
	fixture := newMetadataExternalFixture(t)
	metadata := fixture.bind(t, nil)
	defer fixture.units[metadata].rollback()

	parameters := map[string]any{"wanted": int64(1)}
	first, err := metadata.CompileText("MATCH (n:Known) WHERE id(n) = $wanted RETURN n", parameters, metadataTestGraphID)
	require.NoError(t, err)
	parameters["wanted"] = int64(2)
	second, err := metadata.CompileText("MATCH (n:Known) WHERE id(n) = $wanted RETURN n", parameters, metadataTestGraphID)
	require.NoError(t, err)
	require.Equal(t, first.Statement, second.Statement)
	require.NotEqual(t, first.Parameters, second.Parameters)
	require.Equal(t, map[string]any{"wanted": int64(2)}, parameters)

	builder := query.NewBuilder(nil)
	builder.Apply(query.Where(query.KindIn(query.Node(), graph.StringKind("Known"))), query.Returning(query.Node()))
	syntax, err := builder.Build(false)
	require.NoError(t, err)
	prepared, err := pg.PrepareQueryAST(syntax)
	require.NoError(t, err)
	compiled, err := metadata.CompileAST(prepared, metadataTestGraphID)
	require.NoError(t, err)
	require.Contains(t, compiled.Statement, "select")
	require.Equal(t, prepared.AST(), syntax)

	_, err = fixture.manager.CompileTextQuery(context.Background(), "MATCH (n) RETURN n", nil, metadataTestGraphID, nil)
	require.ErrorIs(t, err, pg.ErrPreparedQueryMapperRequired)
}

// TestSessionMetadataExternalGraphLookup reads graph definitions using only the supplied session.
func TestSessionMetadataExternalGraphLookup(t *testing.T) {
	fixture := newMetadataExternalFixture(t)
	metadata := fixture.bind(t, nil)
	defer fixture.units[metadata].rollback()

	for index, name := range []string{"first", "second"} {
		graphID := metadataTestGraphID + int32(index)
		fixture.mock.ExpectQuery(`(?s)select id\s+from graph`).
			WithArgs(pgx.NamedArgs{"name": name}).
			WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(graphID)).RowsWillBeClosed()
		for _, table := range []string{model.NodePartitionTableName(graphID), model.EdgePartitionTableName(graphID)} {
			fixture.mock.ExpectQuery(`(?s)select indexdef\s+from pg_indexes`).
				WithArgs(pgx.NamedArgs{"tablename": table}).
				WillReturnRows(pgxmock.NewRows([]string{"indexdef"})).RowsWillBeClosed()
		}

		definition, err := metadata.SelectGraph(graph.Graph{
			Name: name,
		})
		require.NoError(t, err)
		require.Equal(t, name, definition.Name)
		require.Equal(t, graphID, definition.ID)
	}
}

// TestSessionMetadataExternalInvalidation fences old publications while preserving their SQL views.
func TestSessionMetadataExternalInvalidation(t *testing.T) {
	fixture := newMetadataExternalFixture(t)
	mutation := &metadataExternalMutation{}
	old := fixture.bind(t, mutation)
	fixture.mock.ExpectQuery(metadataTestInsertSQL).
		WithArgs(pgx.NamedArgs{"name": "New"}).
		WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(metadataTestNewID)).RowsWillBeClosed()
	_, err := old.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("New")})
	require.NoError(t, err)
	uncertain := fixture.bind(t, nil)
	fixture.units[uncertain].end(t, pg.CommitUnknown)

	// A different transaction's uncertainty must not replace an existing SQL snapshot.
	id, err := old.MapKind(context.Background(), graph.StringKind("Known"))
	require.NoError(t, err)
	require.Equal(t, metadataTestKnownID, id)
	fixture.units[old].end(t, pg.CommitSucceeded)
	require.Empty(t, fixture.manager.GetKindIDsByKind(), "a fenced SQL view cannot republish old catalog state")

	fresh := fixture.bind(t, mutation)
	fixture.mock.ExpectQuery(metadataTestInsertSQL).
		WithArgs(pgx.NamedArgs{"name": "New"}).
		WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(metadataTestNewID)).RowsWillBeClosed()
	_, err = fresh.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("New")})
	require.NoError(t, err)
	fixture.units[fresh].end(t, pg.CommitSucceeded)
	require.Equal(t, graph.StringKind("New"), fixture.manager.GetKindIDsByKind()[metadataTestNewID])
	require.NotContains(t, fixture.manager.GetKindIDsByKind(), metadataTestKnownID, "a full private catalog is never republished as a delta")

	// Independent sessions read their own catalog even when shared committed kinds are warm.
	fixture.mock.ExpectQuery(metadataTestCatalogSQL).
		WillReturnRows(pgxmock.NewRows([]string{"id", "name"})).RowsWillBeClosed()
	emptyUnit := fixture.open(t)
	empty, err := fixture.manager.BindMetadata(context.Background(), emptyUnit.session, nil)
	require.NoError(t, err)
	defer emptyUnit.rollback()
	fixture.mock.ExpectQuery(metadataTestLookupSQL).
		WithArgs(pgx.NamedArgs{"names": []string{"New"}}).
		WillReturnRows(pgxmock.NewRows([]string{"id", "name"})).RowsWillBeClosed()
	_, err = empty.MapKind(context.Background(), graph.StringKind("New"))
	var missing *pgsql.MissingKindsError
	require.ErrorAs(t, err, &missing)
}

// TestSessionMetadataExternalErrors closes streams and rejects canceled or expired work.
func TestSessionMetadataExternalErrors(t *testing.T) {
	fixture := newMetadataExternalFixture(t)
	_, err := fixture.manager.BindMetadata(context.Background(), nil, nil)
	require.ErrorIs(t, err, pg.ErrMetadataSessionRequired)
	var absent *pg.SchemaManager
	_, err = absent.BindMetadata(context.Background(), fixture.open(t).session, nil)
	require.ErrorIs(t, err, pg.ErrMetadataSessionRequired)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = fixture.manager.BindMetadata(ctx, fixture.open(t).session, nil)
	require.ErrorIs(t, err, context.Canceled)

	streamErr := errors.New("catalog stream failed")
	fixture.mock.ExpectQuery(metadataTestCatalogSQL).
		WillReturnRows(pgxmock.NewRows([]string{"id", "name"}).AddRow(metadataTestKnownID, "Known").RowError(0, streamErr)).RowsWillBeClosed()
	metadata, err := fixture.manager.BindMetadata(context.Background(), fixture.open(t).session, nil)
	require.ErrorIs(t, err, streamErr)
	require.Nil(t, metadata)
	require.Empty(t, fixture.manager.GetKindIDsByKind())

	metadata = fixture.bind(t, nil)
	_, err = metadata.MapKind(ctx, graph.StringKind("Known"))
	require.ErrorIs(t, err, context.Canceled)
	fixture.units[metadata].rollback()
	require.ErrorIs(t, metadata.BeforeQuery(), pg.ErrMetadataFinished)
	_, err = metadata.SelectGraph(graph.Graph{
		Name: "late",
	})
	require.ErrorIs(t, err, pg.ErrMetadataFinished)
	_, err = metadata.CompileAST(pg.PreparedQuery{}, metadataTestGraphID)
	require.ErrorIs(t, err, pg.ErrMetadataFinished)
	_, err = metadata.AssertKinds(context.Background(), nil)
	require.ErrorIs(t, err, pg.ErrMetadataFinished)
}

// TestSessionMetadataExternalMutationTemplates checks read-only rejection and private registration during compilation.
func TestSessionMetadataExternalMutationTemplates(t *testing.T) {
	for _, source := range []string{
		"MATCH (n:Known) WHERE id(n) = $wanted SET n.marked = true RETURN n",
		"CREATE (n:Known {wanted: $wanted}) RETURN n",
	} {
		t.Run(source, func(t *testing.T) {
			fixture := newMetadataExternalFixture(t)
			mutation := &metadataExternalMutation{}
			metadata := fixture.bind(t, mutation)
			defer fixture.units[metadata].rollback()

			first, err := metadata.CompileText(source, map[string]any{"wanted": int64(1)}, metadataTestGraphID)
			require.NoError(t, err)
			second, err := metadata.CompileText(source, map[string]any{"wanted": int64(2)}, metadataTestGraphID)
			require.NoError(t, err)
			require.Equal(t, first.Statement, second.Statement)
			require.NotEqual(t, first.Parameters, second.Parameters)
			require.Empty(t, fixture.manager.GetKindIDsByKind())
		})
	}

	fixture := newMetadataExternalFixture(t)
	readOnly := fixture.bind(t, nil)
	defer fixture.units[readOnly].rollback()
	_, err := readOnly.CompileText("CREATE (:New)", nil, metadataTestGraphID)
	require.ErrorIs(t, err, pg.ErrMetadataReadOnly)

	mutation := &metadataExternalMutation{}
	writable := fixture.bind(t, mutation)
	fixture.mock.ExpectQuery(metadataTestInsertSQL).
		WithArgs(pgx.NamedArgs{"name": "New"}).
		WillReturnRows(pgxmock.NewRows([]string{"id"}).AddRow(metadataTestNewID)).RowsWillBeClosed()
	_, err = writable.CompileText("CREATE (:New)", nil, metadataTestGraphID)
	require.NoError(t, err)
	require.Equal(t, 1, mutation.calls)
	require.Empty(t, fixture.manager.GetKindIDsByKind())
	fixture.units[writable].rollback()
	require.Empty(t, fixture.manager.GetKindIDsByKind())
}
