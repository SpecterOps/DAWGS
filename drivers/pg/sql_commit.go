package pg

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	// sqlStateUnknownCompletion explicitly excludes proof of SQL commit rejection.
	sqlStateUnknownCompletion = "40003"

	// sqlStateIntegrityClass identifies server-rejected integrity constraints.
	sqlStateIntegrityClass = "23"

	// sqlStateInvalidTransactionClass identifies rejected transaction states.
	sqlStateInvalidTransactionClass = "25"

	// sqlStateRollbackClass identifies rollback responses except unknown completion.
	sqlStateRollbackClass = "40"
)

// CommitOutcome classifies database completion independently of caller publication.
type CommitOutcome uint8

const (
	// CommitUnknown means the response cannot prove whether the transaction committed.
	CommitUnknown CommitOutcome = iota

	// CommitRejected confirms that the SQL transaction did not commit.
	CommitRejected

	// CommitSucceeded confirms SQL completion without claiming application publication.
	CommitSucceeded
)

// knownCommitRejection recognizes responses that prove the transaction did not commit.
func knownCommitRejection(err error) bool {
	if errors.Is(err, pgx.ErrTxCommitRollback) {
		return true
	}

	var serverError *pgconn.PgError
	if !errors.As(err, &serverError) {
		return false
	}

	// Fatal/session failures and 40003 must remain uncertain.
	code := serverError.Code
	return code != sqlStateUnknownCompletion &&
		(strings.HasPrefix(code, sqlStateIntegrityClass) ||
			strings.HasPrefix(code, sqlStateInvalidTransactionClass) ||
			strings.HasPrefix(code, sqlStateRollbackClass))
}

// classifySQLCommit preserves uncertainty for transport, cancellation, and fatal
// server failures. It classifies only an actual commit response; callers that
// reject work before sending COMMIT already know that their unit was rejected.
func classifySQLCommit(err error) CommitOutcome {
	if err == nil {
		return CommitSucceeded
	}
	if knownCommitRejection(err) {
		return CommitRejected
	}

	return CommitUnknown
}
