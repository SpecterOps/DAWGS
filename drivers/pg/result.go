package pg

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/specterops/dawgs/graph"
)

// NewResult decodes supplied SQL rows using the caller's operation-local kind view.
// It borrows the rows and metadata, starts no SQL and owns no transaction or lease.
// The caller closes the result within its enclosing operation and owns late-error
// reporting. The same decoder serves ordinary PostgreSQL and independent consumers.
func NewResult(ctx context.Context, rows pgx.Rows, mapper KindMapper) graph.Result {
	return &queryResult{
		ctx:        ctx,
		rows:       rows,
		kindMapper: mapper,
	}
}

// queryResult adapts pgx rows to graph.Result, caching column names and decoding JSON values for each current row.
type queryResult struct {
	// ctx supplies cancellation and request scope when decoded graph values require kind mapping.
	ctx context.Context

	// rows is the pgx result set being adapted.
	rows pgx.Rows

	// values contains the decoded values for the current row.
	values []any

	// keys caches immutable column names shared by every row in the result set.
	keys []string

	// kindMapper resolves database kind identifiers while scanning graph values.
	kindMapper KindMapper

	// readErr retains a Values failure even when pgx does not preserve it in Err.
	readErr error
}

func (s *queryResult) Values() []any {
	return s.values
}

func (s *queryResult) Keys() []string {
	return s.keys
}

// Next advances to the next row, caching its column names and decoding JSON values before exposing it.
func (s *queryResult) Next() bool {
	if s.rows.Next() {
		fields := s.rows.FieldDescriptions()
		s.cacheKeys(fields)

		// This error check exists just as a guard for a successful return of this function. The expectation is that
		// the pgx type will have error information attached to it which is reflected by the Error receiver function
		// of this type
		if values, err := s.rows.Values(); err == nil {
			s.values = decodeJSONValues(values, fields)
			return true
		} else {
			s.readErr = err
		}
	}

	return false
}

// cacheKeys records immutable column names once for the lifetime of the result set.
func (s *queryResult) cacheKeys(fields []pgconn.FieldDescription) {
	if s.keys != nil {
		return
	}

	// A pgx Rows value represents one result set, whose field descriptions do
	// not change between rows. Retain the names once instead of rebuilding the
	// same slice for every row.
	s.keys = make([]string, len(fields))
	for idx, field := range fields {
		s.keys[idx] = field.Name
	}
}

func (s *queryResult) Mapper() graph.ValueMapper {
	return NewValueMapper(s.ctx, s.kindMapper)
}

func (s *queryResult) Scan(targets ...any) error {
	return graph.ScanNextResult(s, targets...)
}

// Error preserves client decoding failures alongside any terminal row-stream error.
func (s *queryResult) Error() error {
	return errors.Join(s.readErr, s.rows.Err())
}

func (s *queryResult) Close() {
	s.rows.Close()
}

// decodeJSONValues replaces raw JSON and JSONB fields in the caller-owned row slice with decoded Go values.
func decodeJSONValues(values []any, fields []pgconn.FieldDescription) []any {
	// pgx Rows.Values returns a decoded value slice for the current row. The old
	// implementation made a shallow copy before replacing JSON scalars, but its
	// nested values were still shared. Updating this otherwise-unexposed slice
	// in place therefore preserves ownership while avoiding one allocation and
	// copy per row.
	for idx, field := range fields {
		switch field.DataTypeOID {
		case pgtype.JSONOID, pgtype.JSONBOID:
			if decoded, ok := decodeJSONValue(values[idx]); ok {
				values[idx] = decoded
			}
		}
	}

	return values
}

// decodeJSONValue decodes raw JSON bytes. Strings from pgx are already decoded
// JSON string values, even when their contents are valid JSON documents.
func decodeJSONValue(value any) (any, bool) {
	switch typedValue := value.(type) {
	case []byte:
		var decoded any
		if err := unmarshalJSONNumbers(typedValue, &decoded); err == nil {
			return decoded, true
		}
	}

	return nil, false
}
