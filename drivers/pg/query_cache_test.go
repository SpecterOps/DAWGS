package pg

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql/optimize"
	"github.com/stretchr/testify/require"
)

// TestCypherParseCacheReusesTrimmedQuery verifies whitespace-equivalent queries share one immutable AST entry.
func TestCypherParseCacheReusesTrimmedQuery(t *testing.T) {
	cache := newCypherParseCache(2)

	first, hit, err := cache.Parse("  MATCH (n) RETURN n  ")
	require.NoError(t, err)
	require.False(t, hit)

	second, hit, err := cache.Parse("MATCH (n) RETURN n")
	require.NoError(t, err)
	require.True(t, hit)
	require.Same(t, first, second)
}

// TestCypherParseCacheEvictsLeastRecentlyUsedQuery verifies capacity pressure removes the coldest completed parse.
func TestCypherParseCacheEvictsLeastRecentlyUsedQuery(t *testing.T) {
	cache := newCypherParseCache(2)

	_, _, err := cache.Parse("MATCH (n) RETURN n")
	require.NoError(t, err)
	second, _, err := cache.Parse("MATCH (n) RETURN id(n)")
	require.NoError(t, err)
	_, hit, err := cache.Parse("MATCH (n) RETURN n")
	require.NoError(t, err)
	require.True(t, hit)
	_, _, err = cache.Parse("MATCH (n) RETURN count(n)")
	require.NoError(t, err)

	reparsed, hit, err := cache.Parse("MATCH (n) RETURN id(n)")
	require.NoError(t, err)
	require.False(t, hit)
	require.NotSame(t, second, reparsed)
}

// TestCypherParseCacheDoesNotRetainErrorsOrOversizedQueries verifies failed and over-limit parses always bypass retention.
func TestCypherParseCacheDoesNotRetainErrorsOrOversizedQueries(t *testing.T) {
	cache := newCypherParseCache(2)

	parsed, hit, err := cache.Parse("MATCH (")
	require.Error(t, err)
	require.Nil(t, parsed)
	require.False(t, hit)
	parsed, hit, err = cache.Parse("MATCH (")
	require.Error(t, err)
	require.Nil(t, parsed)
	require.False(t, hit)
	require.Zero(t, cache.Stats().Entries)

	oversized := "MATCH (n) RETURN n // " + strings.Repeat("x", MaxCachedCypherQueryBytes)
	_, hit, err = cache.Parse(oversized)
	require.NoError(t, err)
	require.False(t, hit)
	require.Zero(t, cache.Stats().Entries)

	padded := strings.Repeat(" ", MaxCachedCypherQueryBytes) + "MATCH (n) RETURN n"
	_, hit, err = cache.Parse(padded)
	require.NoError(t, err)
	require.False(t, hit)
	require.Zero(t, cache.Stats().Entries)
	require.Equal(t, uint64(2), cache.Stats().Bypasses)
}

// TestCypherParseCacheCoalescesConcurrentMissesAndSupportsConcurrentOptimization verifies one parse can safely serve simultaneous callers.
func TestCypherParseCacheCoalescesConcurrentMissesAndSupportsConcurrentOptimization(t *testing.T) {
	cache := newCypherParseCache(2)
	const workers = 32

	queries := make([]any, workers)
	errors := make([]error, workers)
	var waitGroup sync.WaitGroup
	waitGroup.Add(workers)
	for idx := 0; idx < workers; idx++ {
		go func(index int) {
			defer waitGroup.Done()
			query, _, err := cache.Parse("MATCH (n) WHERE id(n) = $id RETURN n")
			if err == nil {
				_, err = optimize.Optimize(query)
			}
			errors[index] = err
			queries[index] = query
		}(idx)
	}
	waitGroup.Wait()

	for _, err := range errors {
		require.NoError(t, err)
	}
	for idx := 1; idx < len(queries); idx++ {
		require.Same(t, queries[0], queries[idx])
	}
	require.Equal(t, 1, cache.Stats().Entries)
	require.Equal(t, uint64(workers-1), cache.Stats().Hits+cache.Stats().CoalescedMisses)
}

// TestCypherParseCacheSupportsConcurrentDifferentKeys verifies independent queries can populate the cache concurrently.
func TestCypherParseCacheSupportsConcurrentDifferentKeys(t *testing.T) {
	cache := newCypherParseCache(64)
	require.Equal(t, 4, cache.Stats().Shards)
	const workers = 32
	var waitGroup sync.WaitGroup
	errors := make([]error, workers)
	waitGroup.Add(workers)
	for idx := 0; idx < workers; idx++ {
		go func(index int) {
			defer waitGroup.Done()
			_, _, errors[index] = cache.Parse("MATCH (n) RETURN n // key " + strings.Repeat("x", index))
		}(idx)
	}
	waitGroup.Wait()
	for _, err := range errors {
		require.NoError(t, err)
	}
	require.Equal(t, uint64(workers), cache.Stats().Misses)
	require.Equal(t, workers, cache.Stats().Entries)
}

// TestCypherParseCachePartitionsUnrelatedShapes verifies that the shared AST
// cache routes different query strings to independently locked shards while
// retaining one shared shard for an identical shape.
func TestCypherParseCachePartitionsUnrelatedShapes(t *testing.T) {
	cache := newCypherParseCache(64)
	first := cache.shardForQuery("MATCH (n) RETURN n")
	require.Same(t, first, cache.shardForQuery("MATCH (n) RETURN n"))

	var second *cypherParseCacheShard
	for index := 0; index < 128; index++ {
		candidate := cache.shardForQuery("MATCH (n) RETURN n // shard " + strings.Repeat("x", index))
		if candidate != first {
			second = candidate
			break
		}
	}
	require.NotNil(t, second)
}

// TestCypherParseCacheStatsAndCloseReleaseEntries verifies snapshots reflect activity and Close releases retained ASTs.
func TestCypherParseCacheStatsAndCloseReleaseEntries(t *testing.T) {
	cache := newCypherParseCache(1)
	_, _, err := cache.Parse("MATCH (n) RETURN n")
	require.NoError(t, err)
	_, hit, err := cache.Parse("MATCH (n) RETURN n")
	require.NoError(t, err)
	require.True(t, hit)
	_, _, err = cache.Parse("MATCH (n) RETURN id(n)")
	require.NoError(t, err)
	require.Equal(t, ParseCacheStats{
		Hits:      1,
		Misses:    2,
		Evictions: 1,
		Entries:   1,
		Shards:    1,
	}, cache.Stats())

	cache.Close()
	require.Zero(t, cache.Stats().Entries)
	require.Zero(t, cache.Stats().Entries)
	_, hit, err = cache.Parse("MATCH (n) RETURN id(n)")
	require.NoError(t, err)
	require.False(t, hit)
	require.Equal(t, uint64(1), cache.Stats().Bypasses)
}

// BenchmarkCypherParseCache measures repeated lookup of a normalized cached query.
func BenchmarkCypherParseCache(b *testing.B) {
	const query = "MATCH (n) WHERE id(n) = $id RETURN n"
	b.Run("uncached", func(b *testing.B) {
		for idx := 0; idx < b.N; idx++ {
			cache := newCypherParseCache(0)
			_, _, err := cache.Parse(query)
			require.NoError(b, err)
		}
	})
	b.Run("cached", func(b *testing.B) {
		cache := newCypherParseCache(1)
		_, _, err := cache.Parse(query)
		require.NoError(b, err)
		b.ResetTimer()
		for idx := 0; idx < b.N; idx++ {
			_, hit, err := cache.Parse(query)
			require.NoError(b, err)
			require.True(b, hit)
		}
	})
}

const (
	// parseCacheWaiterTimeout bounds failure cleanup when a coalesced caller cannot finish.
	parseCacheWaiterTimeout = 5 * time.Second

	// parseCacheWaiterPoll observes a real pending waiter without relying on parser speed.
	parseCacheWaiterPoll = time.Millisecond
)

// parseCacheWaiterOutcome retains the actual coalesced caller's complete return contract.
type parseCacheWaiterOutcome struct {
	// parsed is the immutable syntax returned only for successful completion.
	parsed *cypher.RegularQuery

	// hit identifies successful reuse of an in-flight parse.
	hit bool

	// err retains the owner's actual parse failure.
	err error
}

// TestCypherParseCacheCompletesCoalescedWaitersAfterClose verifies that closure neither strands callers nor hides parse failures.
func TestCypherParseCacheCompletesCoalescedWaitersAfterClose(t *testing.T) {
	parseFailure := errors.New("controlled coalesced parse failure")
	for _, test := range []struct {
		// name identifies the actual owner completion outcome.
		name string

		// parseErr is published by the controlled in-flight parse owner.
		parseErr error
	}{
		{
			name: "successful completion",
		},
		{
			name:     "failed completion",
			parseErr: parseFailure,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			const source = "MATCH (n) WHERE id(n) = $id RETURN n"
			var (
				completion sync.Once

				cache = newCypherParseCache(2)
				shard = cache.shardForQuery(source)
				call  = &cypherParseCall{
					done: make(chan struct{}),
				}
				outcomes = make(chan parseCacheWaiterOutcome, 1)
				finished = make(chan struct{})
			)
			parsed, err := parseCypher(source)
			require.NoError(t, err)

			// A controlled pending receipt makes the real waiter's contract independent of parser scheduling.
			// The existing concurrent-miss test exercises creation and publication by the real parse owner.
			shard.pending[source] = call
			publish := func() {
				completion.Do(func() {
					shard.lock.Lock()
					defer shard.lock.Unlock()

					call.parsed, call.err = parsed, test.parseErr
					delete(shard.pending, source)
					close(call.done)
				})
			}
			go func() {
				defer close(finished)

				actual, hit, err := cache.Parse(source)
				outcomes <- parseCacheWaiterOutcome{
					parsed: actual,
					hit:    hit,
					err:    err,
				}
			}()
			defer func() {
				publish()
				select {
				case <-finished:

				case <-time.After(parseCacheWaiterTimeout):
					t.Error("coalesced parse waiter did not exit")
				}
			}()

			require.Eventually(t, func() bool {
				return cache.Stats().CoalescedMisses == 1
			}, parseCacheWaiterTimeout, parseCacheWaiterPoll)
			cache.Close()
			require.Equal(t, 1, cache.Stats().Pending)
			require.Zero(t, cache.Stats().Entries)
			select {
			case <-outcomes:
				t.Fatal("cache closure completed a parse before its owner")

			default:
			}

			publish()
			select {
			case outcome := <-outcomes:
				if test.parseErr != nil {
					require.ErrorIs(t, outcome.err, test.parseErr)
					require.Nil(t, outcome.parsed)
					require.False(t, outcome.hit)
				} else {
					require.NoError(t, outcome.err)
					require.Same(t, parsed, outcome.parsed)
					require.True(t, outcome.hit)
				}

			case <-time.After(parseCacheWaiterTimeout):
				t.Fatal("owner completion did not release its coalesced waiter")
			}

			fresh, hit, err := cache.Parse(source)
			require.NoError(t, err)
			require.NotSame(t, parsed, fresh)
			require.False(t, hit)
			require.Zero(t, cache.Stats().Pending)
			require.Zero(t, cache.Stats().Entries)
			require.Equal(t, uint64(1), cache.Stats().Bypasses)
			require.Equal(t, uint64(1), cache.Stats().CoalescedMisses)
		})
	}
}

// TestCypherParseCacheNilReceiverParsesWithoutRetention preserves the optional-cache fallback and nil-safe lifecycle.
func TestCypherParseCacheNilReceiverParsesWithoutRetention(t *testing.T) {
	var cache *cypherParseCache

	first, hit, err := cache.Parse("  MATCH (n) RETURN n  ")
	require.NoError(t, err)
	require.NotNil(t, first)
	require.False(t, hit)

	second, hit, err := cache.Parse("MATCH (n) RETURN n")
	require.NoError(t, err)
	require.NotNil(t, second)
	require.NotSame(t, first, second)
	require.False(t, hit)

	_, hit, err = cache.Parse("MATCH (")
	require.Error(t, err)
	require.False(t, hit)
	require.Equal(t, ParseCacheStats{}, cache.Stats())
	cache.Close()
	require.Equal(t, ParseCacheStats{}, cache.Stats())
}
