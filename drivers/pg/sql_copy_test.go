package pg

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/stretchr/testify/require"
)

// TestCopyFromSQLRequiresOwnedActiveUnit rejects unsupported and completed lifecycles without SQL.
func TestCopyFromSQLRequiresOwnedActiveUnit(t *testing.T) {
	fixture := newSQLSessionFixture(t, Config{})

	for _, session := range []SQLSession{nil, (*pooledSQLSession)(nil)} {
		count, err := CopyFromSQL(context.Background(), session, nil, nil, nil)
		require.Zero(t, count)
		require.ErrorIs(t, err, ErrSQLCopySessionRequired)
	}

	count, err := CopyFromSQL(context.Background(), fixture.session, nil, nil, nil)
	require.Zero(t, count)
	require.ErrorIs(t, err, ErrSQLTransactionRequired)
	fixture.session.FinishSQL()
	_, err = CopyFromSQL(context.Background(), fixture.session, nil, nil, nil)
	require.ErrorIs(t, err, ErrSQLSessionFinished)
	fixture.session.Release()
	_, err = CopyFromSQL(context.Background(), fixture.session, nil, nil, nil)
	require.ErrorIs(t, err, ErrSQLSessionReleased)
}

// TestCopyFromSQLUsesActualReceipt prevents COPY errors from being ignored at SQL commit.
func TestCopyFromSQLUsesActualReceipt(t *testing.T) {
	for _, rejected := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "failure"}[rejected], func(t *testing.T) {
			var (
				fixture = newSQLSessionFixture(t, Config{})
				ctx     = context.Background()
				failure = errors.New("COPY stream failed")
				table   = pgx.Identifier{"staging"}
				columns = []string{"value"}
			)
			fixture.connection.ExpectBegin()
			require.NoError(t, fixture.session.BeginSQL(ctx))
			expectation := fixture.connection.ExpectCopyFrom(table, columns).WithRows(pgxmock.NewCopyRows(columns...).AddRow(int64(7)))
			if rejected {
				expectation.WillReturnError(failure)
			} else {
				expectation.WillReturnResult(1)
			}

			count, err := CopyFromSQL(ctx, fixture.session, table, columns, pgx.CopyFromRows([][]any{{int64(7)}}))
			require.True(t, fixture.session.transactionSQLIssued)
			if rejected {
				require.Zero(t, count)
				require.ErrorIs(t, err, failure)
				outcome, err := fixture.session.CommitSQL(ctx)
				require.Equal(t, CommitRejected, outcome)
				require.ErrorIs(t, err, failure)
				fixture.connection.ExpectRollback()
			} else {
				require.NoError(t, err)
				require.EqualValues(t, 1, count)
				fixture.connection.ExpectCommit()
				outcome, err := fixture.session.CommitSQL(ctx)
				require.NoError(t, err)
				require.Equal(t, CommitSucceeded, outcome)
			}
			_, err = CopyFromSQL(ctx, fixture.session, table, columns, nil)
			require.ErrorIs(t, err, ErrSQLSessionFinished)
		})
	}
}
