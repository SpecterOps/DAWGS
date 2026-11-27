package graph

import (
	"context"
	"errors"

	"github.com/specterops/dawgs/util/channels"
)

type KindsResult struct {
	ID    ID
	Kinds Kinds
}

type RelationshipTripleResult struct {
	ID      ID
	StartID ID
	EndID   ID
}

type RelationshipKindsResult struct {
	RelationshipTripleResult
	Kind Kind
}

type DirectionalResult struct {
	Direction    Direction
	Relationship *Relationship
	Node         *Node
}

func NewDirectionalResult(direction Direction, relationship *Relationship, node *Node) DirectionalResult {
	return DirectionalResult{
		Direction:    direction,
		Relationship: relationship,
		Node:         node,
	}
}

// Cursor is an interface that represents an active database operation. Cursors must be closed to prevent resource
// leaks.
type Cursor[T any] interface {
	// Error returns the error reference captured by this Result. When DAWGS database calls fail this value must be
	// populated by the underlying driver.
	Error() error

	// Close releases any active resources bound to this cursor
	Close()

	// Chan returns the type channel backed by this database cursor
	Chan() chan T
}

// ResultMarshaller converts a result's current row into a cursor value.
type ResultMarshaller[T any] func(scanner Result) (T, error)

// ResultIterator delivers decoded result rows through a cancellable cursor.
// Close joins its producer before the enclosing operation releases resources.
type ResultIterator[T any] struct {
	// ctx bounds delivery when the consumer cancels or stops reading.
	ctx context.Context

	// result supplies the row stream and owns its decoding resources.
	result Result

	// cancelFunc stops delivery before the result is closed.
	cancelFunc func()

	// valueC delivers each decoded value to the consumer.
	valueC chan T

	// done closes after the cursor producer stops accessing the result.
	done chan struct{}

	// marshaller converts the current row into the cursor's value type.
	marshaller ResultMarshaller[T]

	// err retains a decoding or delivery failure from the producer.
	err error
}

// NewResultIterator starts a producer for decoded rows; the consumer must close the cursor.
func NewResultIterator[T any](ctx context.Context, result Result, marshaller ResultMarshaller[T]) Cursor[T] {
	var (
		cursorCtx, cancelFunc = context.WithCancel(ctx)
		resultIterator        = &ResultIterator[T]{
			ctx:        cursorCtx,
			cancelFunc: cancelFunc,
			result:     result,
			valueC:     make(chan T),
			done:       make(chan struct{}),
			marshaller: marshaller,
		}
	)

	resultIterator.start()
	return resultIterator
}

// start delivers rows until exhaustion, decoding failure or canceled delivery.
func (s *ResultIterator[T]) start() {
	go func() {
		defer close(s.done)
		defer close(s.valueC)

		for s.result.Next() {
			if nextValue, err := s.marshaller(s.result); err != nil {
				s.err = err
				break
			} else if !channels.Submit(s.ctx, s.valueC, nextValue) {
				s.err = ErrContextTimedOut
				break
			}
		}
	}()
}

// Error returns retained producer and underlying row-stream failures.
func (s *ResultIterator[T]) Error() error {
	if resultErr := s.result.Error(); resultErr != nil {
		if s.err != nil {
			return errors.Join(resultErr, s.err)
		}

		return resultErr
	}

	return s.err
}

// Close cancels delivery, releases the result and joins its cursor producer.
func (s *ResultIterator[T]) Close() {
	s.cancelFunc()
	s.result.Close()
	<-s.done
}

// Chan returns the decoded-value channel, which closes when the producer stops.
func (s *ResultIterator[T]) Chan() chan T {
	return s.valueC
}
