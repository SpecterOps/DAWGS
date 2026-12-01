package pg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// sqlSessionCleanupTimeout bounds row draining, rollback, and lease-release cleanup.
	sqlSessionCleanupTimeout = 2 * time.Second
)

var (
	// ErrSQLSessionPoolRequired rejects session acquisition without a PostgreSQL pool.
	ErrSQLSessionPoolRequired = errors.New("SQL session requires a PostgreSQL pool")

	// ErrSQLSessionReleased rejects access after the connection returns to its pool.
	ErrSQLSessionReleased = errors.New("SQL session connection has been released")

	// ErrSQLSessionFinished prevents beginning or committing a completed SQL unit.
	ErrSQLSessionFinished = errors.New("SQL session transaction has finished")

	// ErrSQLTransactionRequired rejects commit without an established SQL transaction.
	ErrSQLTransactionRequired = errors.New("SQL commit requires an active transaction")

	// ErrSQLSessionUncertain prevents further SQL on a connection with uncertain state.
	ErrSQLSessionUncertain = errors.New("SQL session connection state is uncertain")

	// ErrSQLSessionOwnerRequired rejects physical retirement through an unknown SQL owner.
	ErrSQLSessionOwnerRequired = errors.New("SQL session retirement requires a community-owned session")
)

// SQLSession owns one connection lease and at most one explicit SQL transaction.
// Callers control begin, completion, guard release, and connection return. SQL
// execution itself is confined to one goroutine, as required by pgx; row cleanup
// bookkeeping tolerates idempotent Close calls. SQL receipts automatically finish
// metadata bound to community-owned sessions; the metadata algorithm remains separate.
// This contract carries no graph, topology, admission, or publication policy. Trusted callers must
// use lifecycle methods, rather than SQL text, for transaction control.
type SQLSession interface {
	// ExecSQL executes inspected SQL using the active transaction or leased connection.
	ExecSQL(context.Context, string, ...any) (pgconn.CommandTag, error)

	// QuerySQL returns tracked rows using the configured protocol and result formats.
	QuerySQL(context.Context, string, ...any) (pgx.Rows, error)

	// BeginSQL begins once with the acquisition config; an already active begin is harmless.
	BeginSQL(context.Context) error

	// CommitSQL closes outstanding rows and caches the authoritative SQL completion result.
	CommitSQL(context.Context) (CommitOutcome, error)

	// FinishSQL closes rows and rolls back unfinished work without returning the connection.
	FinishSQL()

	// Release finishes SQL, destroys uncertain connections, and returns the lease once.
	Release()
}

// sqlSessionConnection adds lease ownership and destruction to the shared SQL executor.
type sqlSessionConnection interface {
	// driver supplies the inspected connection's ordinary SQL execution surface.
	driver

	// BeginTx starts the caller-configured SQL transaction on this same connection.
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)

	// Release returns the lease after SQL and session-affine guards finish.
	Release()

	// interrupt expires transport I/O without mutating pgx protocol state concurrently.
	interrupt() error

	// discard closes the physical connection so uncertain state cannot be reused.
	discard(context.Context) error
}

// pooledSQLConnection adapts a pool lease without constructing a graph driver.
type pooledSQLConnection struct {
	// Conn supplies SQL execution and lease return on the acquired physical connection.
	*pgxpool.Conn
}

// interrupt wakes a blocked pgx read using net.Conn's concurrent deadline API.
func (s pooledSQLConnection) interrupt() error {
	transport := s.Conn.Conn().PgConn().Conn()
	if err := transport.SetDeadline(time.Now()); err != nil {
		// Closing net.Conn is also safe concurrently and unblocks I/O when a
		// custom transport cannot support deadlines.
		return transport.Close()
	}

	return nil
}

// discard destroys the underlying connection before returning its pool lease.
func (s pooledSQLConnection) discard(ctx context.Context) error {
	return s.Conn.Conn().Close(ctx)
}

// pooledSQLSession keeps SQL completion separate from physical connection release.
type pooledSQLSession struct {
	// pool identifies the lease's catalog ownership domain for validated metadata binding.
	pool *pgxpool.Pool

	// physicalConnection identifies connection-local readiness without exposing the lease.
	physicalConnection *pgx.Conn

	// connection owns the one acquired pool lease.
	connection sqlSessionConnection

	// config retains caller isolation, access mode, execution mode, and owned result formats.
	config Config

	// tx is the explicit SQL transaction, or nil during session-level workspace/guard work.
	tx pgx.Tx

	// transactionSQLIssued prevents a late metadata binding from trusting a newer shared snapshot.
	transactionSQLIssued bool

	// finished prevents another SQL unit from beginning after rollback or completion.
	finished bool

	// released prevents all connection access after lease return.
	released bool

	// discardConnection prevents uncertain state from returning to the idle pool.
	discardConnection bool

	// committed caches whether SQL completion has been attempted for this unit.
	committed bool

	// outcome retains the first authoritative completion classification.
	outcome CommitOutcome

	// commitErr retains the first completion failure for repeated CommitSQL calls.
	commitErr error

	// rowErr latches failures observed inside the SQL transaction before commit.
	rowErr error

	// rowsLock protects pending-row bookkeeping during idempotent row cleanup.
	rowsLock sync.Mutex

	// rows retains only open row streams until exhaustion or explicit cleanup.
	rows map[*sqlSessionRows]struct{}

	// metadata retains bindings until their owning SQL unit commits or is cleaned up.
	metadata []*SessionMetadata
}

// The compile-time assertion checks the reusable SQL lifecycle independently of graph APIs.
var _ SQLSession = (*pooledSQLSession)(nil)

// newSQLSession owns the result-format configuration and starts with no SQL or metadata work.
func newSQLSession(connection sqlSessionConnection, config Config) *pooledSQLSession {
	ownedConfig := config
	ownedConfig.QueryResultFormats = slices.Clone(config.QueryResultFormats)

	return &pooledSQLSession{
		connection: connection,
		config:     ownedConfig,
		rows:       make(map[*sqlSessionRows]struct{}),
	}
}

// AcquireSQLSession leases a connection without beginning SQL or reading graph
// metadata. Pool-configured connection initialization still runs on acquisition.
// The caller owns the returned lease until Release, including after FinishSQL,
// so session-affine locks may be released safely before another borrower serves.
// AcquireSQLSession does not install or select a topology/ownership runtime.
func AcquireSQLSession(ctx context.Context, pool *pgxpool.Pool, config Config) (SQLSession, error) {
	return acquireSQLSession(ctx, pool, config, nil)
}

// acquireSQLSession preserves the concrete SQL owner while checking the pool's execution domain.
func acquireSQLSession(ctx context.Context, pool *pgxpool.Pool, config Config, binding *SQLPool) (SQLSession, error) {
	if connection, err := acquireSQLConnection(ctx, pool, binding); err != nil {
		return nil, err
	} else {
		session := newSQLSession(pooledSQLConnection{
			Conn: connection,
		}, config)
		session.pool = pool
		session.physicalConnection = connection.Conn()
		if err := session.validateQueryOptions(nil); err != nil {
			connection.Release()
			return nil, err
		}
		return session, nil
	}
}

// RetireSQLSession prevents further SQL and destroys the physical connection on
// Release. The caller still owns stream cleanup, guard retirement and lease
// return in that order. Confirmed commit receipts remain unchanged. Call on the
// operation goroutine when connection-local state can no longer be trusted.
func RetireSQLSession(session SQLSession) error {
	if owned, ok := session.(*pooledSQLSession); !ok || owned == nil {
		return ErrSQLSessionOwnerRequired
	} else if owned.released {
		return ErrSQLSessionReleased
	} else {
		owned.discardConnection = true
		return nil
	}
}

// executor selects transaction or connection SQL while excluding unusable leases.
// Session-level guard cleanup remains possible after FinishSQL on healthy leases.
func (s *pooledSQLSession) executor() (driver, error) {
	if s.released {
		return nil, ErrSQLSessionReleased
	}
	if s.discardConnection {
		return nil, ErrSQLSessionUncertain
	}
	if s.tx != nil {
		if s.committed {
			return nil, ErrSQLSessionFinished
		}

		return inspectingDriver{
			upstreamDriver: s.tx,
		}, nil
	}

	return inspectingDriver{
		upstreamDriver: s.connection,
	}, nil
}

// ExecSQL preserves inspection and caller protocol without mutating the argument slice.
func (s *pooledSQLSession) ExecSQL(ctx context.Context, statement string, arguments ...any) (pgconn.CommandTag, error) {
	if executor, err := s.executor(); err != nil {
		return pgconn.CommandTag{}, err
	} else {
		if s.config.QueryExecMode != 0 {
			arguments = append([]any{s.config.QueryExecMode}, arguments...)
		}
		if s.tx != nil {
			s.transactionSQLIssued = true
		}
		if command, err := executor.Exec(ctx, statement, arguments...); err != nil {
			s.recordSQLFailure(err)
			return pgconn.CommandTag{}, err
		} else {
			return command, nil
		}
	}
}

// recordSQLFailure prevents an ignored execution or result error from reaching COMMIT.
func (s *pooledSQLSession) recordSQLFailure(err error) {
	if err != nil && s.tx != nil {
		s.rowErr = errors.Join(s.rowErr, err)
	}
}

// validateQueryOptions examines the same leading options as pgx, where caller
// overrides take precedence over session defaults.
func (s *pooledSQLSession) validateQueryOptions(arguments []any) error {
	mode, formats := s.config.QueryExecMode, s.config.QueryResultFormats
	modeSpecified := mode != 0
	var formatsByOID pgx.QueryResultFormatsByOID

options:
	for _, argument := range arguments {
		switch option := argument.(type) {
		case pgx.QueryExecMode:
			mode, modeSpecified = option, true
		case pgx.QueryResultFormats:
			formats = option
		case pgx.QueryResultFormatsByOID:
			formatsByOID = option
		case pgx.QueryRewriter:
		default:
			break options
		}
	}
	if modeSpecified {
		switch mode {
		case pgx.QueryExecModeCacheStatement, pgx.QueryExecModeCacheDescribe, pgx.QueryExecModeDescribeExec,
			pgx.QueryExecModeExec, pgx.QueryExecModeSimpleProtocol:
		default:
			return fmt.Errorf("unsupported query execution mode %d", mode)
		}
	}

	formatCodes := slices.Values(formats)
	if formatsByOID != nil {
		formatCodes = maps.Values(formatsByOID)
	}
	binary := false
	for code := range formatCodes {
		switch code {
		case pgx.TextFormatCode:
		case pgx.BinaryFormatCode:
			binary = true
		default:
			return fmt.Errorf("unsupported query result format %d", code)
		}
	}
	if binary {
		if !modeSpecified && s.physicalConnection != nil {
			mode = s.physicalConnection.Config().DefaultQueryExecMode
		}
		if mode == pgx.QueryExecModeExec || mode == pgx.QueryExecModeSimpleProtocol {
			return fmt.Errorf("query execution mode %s does not support binary result formats", mode)
		}
	}
	return nil
}

// QuerySQL owns each row stream until it closes, exhausts, or the SQL unit ends.
func (s *pooledSQLSession) QuerySQL(ctx context.Context, statement string, arguments ...any) (pgx.Rows, error) {
	if executor, err := s.executor(); err != nil {
		return nil, err
	} else {
		if err := s.validateQueryOptions(arguments); err != nil {
			s.recordSQLFailure(err)
			return nil, err
		}
		if s.config.QueryExecMode != 0 || s.config.QueryResultFormats != nil {
			options := make([]any, 0, 2+len(arguments))
			if s.config.QueryExecMode != 0 {
				options = append(options, s.config.QueryExecMode)
			}
			if s.config.QueryResultFormats != nil {
				options = append(options, slices.Clone(s.config.QueryResultFormats))
			}
			arguments = append(options, arguments...)
		}

		queryContext, cancel := context.WithCancel(ctx)
		if s.tx != nil {
			s.transactionSQLIssued = true
		}
		if rows, err := executor.Query(queryContext, statement, arguments...); err != nil {
			cancel()
			if rows != nil {
				s.trackRows(rows, cancel).Close()
			}
			s.recordSQLFailure(err)
			return nil, err
		} else {
			return s.trackRows(rows, cancel), nil
		}
	}
}

// trackRows retains a query's cancellation handle until its result is fully closed.
func (s *pooledSQLSession) trackRows(rows pgx.Rows, cancel context.CancelFunc) *sqlSessionRows {
	tracked := &sqlSessionRows{
		Rows:    rows,
		session: s,
		cancel:  cancel,
	}
	s.rowsLock.Lock()
	s.rows[tracked] = struct{}{}
	s.rowsLock.Unlock()

	return tracked
}

// closeStreams drains results under one deadline and waits for interruption to
// finish before a connection can be reused. The deferred result check includes
// cancellation racing with the last close; the callback only touches contexts
// and transport deadlines, never concurrent pgx/session state.
func (s *pooledSQLSession) closeStreams(ctx context.Context, pending []*sqlSessionRows) (drainErr error) {
	if len(pending) == 0 {
		return ctx.Err()
	}

	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		for _, rows := range pending {
			rows.cancel()
		}

		_ = s.connection.interrupt()
		close(interrupted)
	})
	defer func() {
		if !stop() {
			<-interrupted
		}

		if err := ctx.Err(); err != nil {
			s.discardConnection = true
			s.recordSQLFailure(err)
			drainErr = err
		}
	}()

	for _, rows := range pending {
		rows.close()
	}

	return nil
}

// closeRows snapshots pending streams before applying the boundary's deadline.
func (s *pooledSQLSession) closeRows(ctx context.Context) error {
	s.rowsLock.Lock()
	pending := make([]*sqlSessionRows, 0, len(s.rows))
	for rows := range s.rows {
		pending = append(pending, rows)
	}
	s.rowsLock.Unlock()

	return s.closeStreams(ctx, pending)
}

// BeginSQL defers transaction start until the caller's scope has established its guards.
func (s *pooledSQLSession) BeginSQL(ctx context.Context) error {
	if s.released {
		return ErrSQLSessionReleased
	}
	if s.finished || s.committed {
		return ErrSQLSessionFinished
	}
	if s.discardConnection {
		return ErrSQLSessionUncertain
	}
	if s.tx != nil {
		return nil
	}

	if err := s.closeRows(ctx); err != nil {
		return err
	}

	if tx, err := s.connection.BeginTx(ctx, s.config.Options); err != nil {
		s.discardConnection = true
		return err
	} else {
		s.tx = tx
		return nil
	}
}

// CommitSQL never retries SQL completion and never commits past an ignored row failure.
func (s *pooledSQLSession) CommitSQL(ctx context.Context) (CommitOutcome, error) {
	if s.committed {
		return s.outcome, s.commitErr
	}
	if s.released {
		return CommitRejected, ErrSQLSessionReleased
	}
	if s.finished {
		return CommitRejected, ErrSQLSessionFinished
	}
	if s.tx == nil {
		s.completeMetadata(CommitRejected)
		return CommitRejected, ErrSQLTransactionRequired
	}
	defer func() { s.completeMetadata(s.outcome) }()

	s.committed = true
	if s.discardConnection {
		s.outcome, s.commitErr = CommitRejected, errors.Join(ErrSQLSessionUncertain, s.rowErr)
		return s.outcome, s.commitErr
	}
	if drainErr := s.closeRows(ctx); drainErr != nil {
		s.outcome, s.commitErr = CommitRejected, drainErr
		return s.outcome, s.commitErr
	}
	if s.rowErr != nil {
		s.outcome, s.commitErr = CommitRejected, s.rowErr
		return s.outcome, s.commitErr
	}

	s.commitErr = s.tx.Commit(ctx)
	s.tx = nil
	s.outcome = classifySQLCommit(s.commitErr)
	if s.outcome == CommitUnknown {
		s.discardConnection = true
	}
	return s.outcome, s.commitErr
}

// completeMetadata detaches bindings before applying the authoritative SQL receipt.
// It performs no SQL and never owns guard release or physical lease return.
func (s *pooledSQLSession) completeMetadata(outcome CommitOutcome) {
	bindings := s.metadata
	s.metadata = nil
	for _, metadata := range bindings {
		metadata.completeSQL(outcome)
	}
}

// finishSQL applies one budget to row draining and rollback while retaining the lease.
func (s *pooledSQLSession) finishSQL(ctx context.Context) {
	if s.released {
		return
	}
	defer func() {
		outcome := CommitRejected
		if s.committed {
			outcome = s.outcome
		}
		s.completeMetadata(outcome)
	}()

	if err := s.closeRows(ctx); err != nil {
		// No further protocol work is safe after a timed-out drain. Release will
		// destroy this connection after the caller has retired its scope.
		s.finished, s.discardConnection = true, true
		s.tx = nil
		return
	}
	if s.finished {
		return
	}

	s.finished = true
	if s.discardConnection {
		s.tx = nil
		return
	}
	if s.tx != nil {
		if err := s.tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			s.discardConnection = true
		}

		s.tx = nil
	}
}

// FinishSQL starts its cleanup budget before draining rows or rolling back SQL.
func (s *pooledSQLSession) FinishSQL() {
	cleanupContext, cancel := context.WithTimeout(context.Background(), sqlSessionCleanupTimeout)
	defer cancel()

	s.finishSQL(cleanupContext)
}

// Release shares one budget across row cleanup, rollback, and connection destruction.
func (s *pooledSQLSession) Release() {
	if s.released {
		return
	}

	cleanupContext, cancel := context.WithTimeout(context.Background(), sqlSessionCleanupTimeout)
	defer cancel()

	s.finishSQL(cleanupContext)
	if s.discardConnection {
		_ = s.connection.discard(cleanupContext)
	}

	s.released = true
	s.connection.Release()
}

// sqlSessionRows unregisters closed streams and latches late SQL failures before commit.
type sqlSessionRows struct {
	// Rows supplies pgx scanning, descriptions, and result data.
	pgx.Rows

	// session owns this stream's connection and pending-row registry.
	session *pooledSQLSession

	// cancel stops the owned query context after normal drain or when a boundary expires.
	cancel context.CancelFunc

	// readErr preserves client-side scan or decoding failures that pgx may not retain.
	readErr error

	// hasRow permits raw decoding only while a current row is available.
	hasRow bool

	// closeOnce prevents duplicate cleanup when callers and session completion both close rows.
	closeOnce sync.Once
}

// close drains once and unregisters only after pgx has finished using the query context.
func (s *sqlSessionRows) close() {
	s.closeOnce.Do(func() {
		defer s.cancel()

		s.Rows.Close()
		s.hasRow = false
		s.session.rowsLock.Lock()
		defer s.session.rowsLock.Unlock()

		s.session.recordSQLFailure(s.Rows.Err())
		delete(s.session.rows, s)
	})
}

// Close bounds explicit caller cleanup using the same cancellation path as SQL boundaries.
func (s *sqlSessionRows) Close() {
	cleanupContext, cancel := context.WithTimeout(context.Background(), sqlSessionCleanupTimeout)
	defer cancel()

	_ = s.session.closeStreams(cleanupContext, []*sqlSessionRows{s})
}

// Next releases bookkeeping when pgx exhausts or fails the row stream.
func (s *sqlSessionRows) Next() bool {
	s.hasRow = s.Rows.Next()
	if s.hasRow {
		return true
	}

	s.Close()
	return false
}

// Err retains client-side decoding failures alongside the final server stream error.
func (s *sqlSessionRows) Err() error {
	if s.readErr != nil {
		return errors.Join(s.readErr, s.Rows.Err())
	}

	return s.Rows.Err()
}

// Scan releases failed scans immediately so ignored decoding errors cannot reach commit.
func (s *sqlSessionRows) Scan(destinations ...any) error {
	if err := s.scan(destinations...); err != nil {
		s.failDecode(err)
		return err
	}

	return nil
}

// failDecode retains the error even if a custom scanner already closed the stream.
func (s *sqlSessionRows) failDecode(err error) {
	if s.readErr == nil {
		s.readErr = err
		s.session.recordSQLFailure(err)
	}
	s.Close()
}

// scan decodes live pgx rows without letting pgx drain the stream on a decoding error.
// The wrapper closes failed rows under the session's cleanup deadline.
func (s *sqlSessionRows) scan(destinations ...any) error {
	conn := s.Rows.Conn()
	if conn == nil {
		return s.Rows.Scan(destinations...)
	}
	if !s.hasRow {
		return errors.New("rows has no current row")
	}
	if len(destinations) == 1 {
		if scanner, ok := destinations[0].(pgx.RowScanner); ok {
			return scanner.ScanRow(s)
		}
	}
	return pgx.ScanRow(conn.TypeMap(), s.FieldDescriptions(), s.RawValues(), destinations...)
}

// Values captures decoding failures before returning an explicit zero result.
func (s *sqlSessionRows) Values() ([]any, error) {
	if values, err := s.decodeValues(); err != nil {
		s.failDecode(err)
		return nil, err
	} else {
		return values, nil
	}
}

// decodeValues mirrors pgx's decoding, leaving all stream cleanup to the wrapper.
func (s *sqlSessionRows) decodeValues() ([]any, error) {
	conn := s.Rows.Conn()
	if conn == nil {
		return s.Rows.Values()
	}
	if !s.hasRow {
		return nil, errors.New("rows has no current row")
	}

	typeMap := conn.TypeMap()
	fields, rawValues := s.FieldDescriptions(), s.RawValues()
	values := make([]any, len(fields))
	for index, field := range fields {
		raw := rawValues[index]
		if raw == nil {
			continue
		}
		if dataType, ok := typeMap.TypeForOID(field.DataTypeOID); ok {
			value, err := dataType.Codec.DecodeValue(typeMap, field.DataTypeOID, field.Format, raw)
			if err != nil {
				return nil, err
			}
			values[index] = value
		} else {
			switch field.Format {
			case pgx.TextFormatCode:
				values[index] = string(raw)
			case pgx.BinaryFormatCode:
				values[index] = bytes.Clone(raw)
			default:
				return nil, fmt.Errorf("unknown result format %d", field.Format)
			}
		}
	}
	return values, nil
}
