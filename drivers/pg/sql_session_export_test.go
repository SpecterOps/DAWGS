package pg

import "github.com/pashagolub/pgxmock/v6"

// NewSQLSessionForTest gives external-package tests the actual SQL lifecycle over
// an already-established transaction double. This constructor exists only in the
// package's test build; production consumers acquire a leased SQL session.
func NewSQLSessionForTest(mock pgxmock.PgxConnIface) SQLSession {
	session := newSQLSession(&sqlSessionTestConnection{
		PgxConnIface: mock,
	}, Config{})
	session.tx = mock
	return session
}
