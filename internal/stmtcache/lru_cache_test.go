package stmtcache

import (
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func newSD(sql string) *pgconn.StatementDescription {
	return &pgconn.StatementDescription{Name: StatementName(sql), SQL: sql}
}

func TestInvalidateQueuesStatementForCleanup(t *testing.T) {
	cache := NewLRUCache(4)
	cache.Put(newSD("select 1"))

	cache.Invalidate("select 1")

	require.Nil(t, cache.Get("select 1"))
	require.Len(t, cache.GetInvalidated(), 1)
}

func TestRemoveDoesNotQueueStatementForCleanup(t *testing.T) {
	cache := NewLRUCache(4)
	cache.Put(newSD("select 1"))
	cache.Put(newSD("select 2"))

	cache.Remove("select 1")

	require.Nil(t, cache.Get("select 1"))
	require.Empty(t, cache.GetInvalidated(), "Remove must not queue a DEALLOCATE")
	require.NotNil(t, cache.Get("select 2"), "unrelated entries must be untouched")
	require.Equal(t, 1, cache.Len())
}

func TestRemoveUnknownSQLIsANoOp(t *testing.T) {
	cache := NewLRUCache(4)
	cache.Put(newSD("select 1"))

	cache.Remove("select missing")

	require.NotNil(t, cache.Get("select 1"))
	require.Empty(t, cache.GetInvalidated())
	require.Equal(t, 1, cache.Len())
}

func TestRemoveThenPutReallowsEntry(t *testing.T) {
	cache := NewLRUCache(4)
	sd := newSD("select 1")
	cache.Put(sd)
	cache.Remove("select 1")

	// Unlike Invalidate, a removed statement was never marked invalid, so Put may cache it again immediately.
	cache.Put(sd)
	require.NotNil(t, cache.Get("select 1"))
	require.Empty(t, cache.GetInvalidated())
}
