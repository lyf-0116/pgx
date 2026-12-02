package pgx

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// A failed describe (unnamed prepare) must invalidate the description cache but only remove (never deallocate) the
// statement cache, because the server never created a named statement.
func TestInternalCacheDescribeFailureSeparatesCaches(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := mustParseConfig(t, os.Getenv("PGX_TEST_DATABASE"))
	config.DefaultQueryExecMode = QueryExecModeCacheDescribe
	conn := mustConnect(t, config)
	defer func() { require.NoError(t, conn.Close(ctx)) }()

	// Seed the statement cache directly with a successfully prepared statement.
	sd, err := conn.Prepare(ctx, "select $1::int", "select $1::int")
	require.NoError(t, err)
	conn.statementCache.Put(sd)

	// A query that fails at parse time must not touch the unrelated statement cache entry...
	_, err = conn.Exec(ctx, "select 1 1")
	require.Error(t, err)

	require.NotNil(t, conn.statementCache.Get("select $1::int"))
	require.Empty(t, conn.statementCache.GetInvalidated(), "statement cache must not queue a DEALLOCATE")
	// ...while the description cache for the failing SQL is invalidated and re-described on next use.
	require.Nil(t, conn.descriptionCache.Get("select 1 1"))

	var n int32
	require.NoError(t, conn.QueryRow(ctx, "select $1::int", 7).Scan(&n))
	require.EqualValues(t, 7, n)
}

// A runtime error on a query that was actually sent invalidates both caches and queues a DEALLOCATE for the
// statement cache entry, since the server holds a prepared statement for it.
func TestInternalRuntimeErrorInvalidatesBothCaches(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := mustParseConfig(t, os.Getenv("PGX_TEST_DATABASE"))
	config.DefaultQueryExecMode = QueryExecModeCacheStatement
	conn := mustConnect(t, config)
	defer func() { require.NoError(t, conn.Close(ctx)) }()

	var n int32
	require.NoError(t, conn.QueryRow(ctx, "select 1 / $1::int", 1).Scan(&n))
	require.NotNil(t, conn.statementCache.Get("select 1 / $1::int"))

	// Divide by zero fails at execution time, after the statement was prepared and sent.
	require.Error(t, conn.QueryRow(ctx, "select 1 / $1::int", 0).Scan(&n))

	require.Nil(t, conn.statementCache.Get("select 1 / $1::int"))
	require.Len(t, conn.statementCache.GetInvalidated(), 1, "runtime error must queue a DEALLOCATE")

	// The queued DEALLOCATE runs before this query and the connection stays usable.
	require.NoError(t, conn.QueryRow(ctx, "select 1 / $1::int", 1).Scan(&n))
	require.EqualValues(t, 1, n)
}

// In CacheDescribe mode only unnamed statements are used, so a failed batch prepare creates nothing named on the
// server. A statement-cache entry for the failing SQL must be removed silently rather than invalidated, because
// invalidating it would queue a DEALLOCATE for a name the server does not know and break the connection.
func TestInternalFailingSQLRemovedNotDeallocatedFromStatementCache(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := mustParseConfig(t, os.Getenv("PGX_TEST_DATABASE"))
	config.DefaultQueryExecMode = QueryExecModeCacheDescribe
	conn := mustConnect(t, config)
	defer func() { require.NoError(t, conn.Close(ctx)) }()

	// Seed the statement cache with a named prepared statement for the SQL that will later fail to describe.
	sql := "select v from repro_tbl"
	_, err := conn.Exec(ctx, "create temporary table repro_tbl(v int)")
	require.NoError(t, err)
	named, err := conn.Prepare(ctx, "repro_stmt", sql)
	require.NoError(t, err)
	conn.statementCache.Put(named)

	// Drop the table so preparing the same SQL now fails before ParseComplete.
	_, err = conn.Exec(ctx, "drop table repro_tbl")
	require.NoError(t, err)
	batch := new(Batch)
	batch.Queue(sql)
	require.Error(t, conn.SendBatch(ctx, batch).Close())

	// The describe attempt used an unnamed statement: no named statement is queued for DEALLOCATE, and the stale
	// statement-cache entry was dropped without one.
	require.Empty(t, conn.statementCache.GetInvalidated())
	require.Nil(t, conn.statementCache.Get(sql))
}

// In CacheStatement mode every distinct query is parsed under a server-side name. When one batch query fails before
// ParseComplete it leaves nothing on the server, so its statement-cache entry is removed without a DEALLOCATE; the
// queries that did parse successfully remain on the server and must be invalidated (DEALLOCATEd).
func TestInternalBatchParseFailureDeallocatesOnlyParsedStatements(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := mustParseConfig(t, os.Getenv("PGX_TEST_DATABASE"))
	config.DefaultQueryExecMode = QueryExecModeCacheStatement
	conn := mustConnect(t, config)
	defer func() { require.NoError(t, conn.Close(ctx)) }()

	batch := new(Batch)
	batch.Queue("select 1")
	batch.Queue("select 1 1") // syntax error: never reaches ParseComplete
	require.Error(t, conn.SendBatch(ctx, batch).Close())

	for _, sd := range conn.statementCache.GetInvalidated() {
		require.NotEqual(t, "select 1 1", sd.SQL, "a statement that never parsed must not be deallocated")
	}
	require.Nil(t, conn.statementCache.Get("select 1 1"))

	// Re-sending the good query after the failure must work once its server-side statement is cleaned up.
	var n int32
	require.NoError(t, conn.QueryRow(ctx, "select 1").Scan(&n))
	require.EqualValues(t, 1, n)
}
