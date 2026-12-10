package pgxpool_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/pgxtest"
	"github.com/stretchr/testify/require"
)

func taskGateTestDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("PGX_TEST_DATABASE")
	if dsn == "" {
		t.Skip("PGX_TEST_DATABASE is not set")
	}
	return dsn
}

func TestTaskGateTryAcquireRejectsAtSaturationImmediately(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := taskGateTestDSN(t)

	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	config.MaxConns = 2
	config.HealthCheckPeriod = time.Hour

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	first, err := pool.Acquire(ctx)
	require.NoError(t, err)
	second, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer first.Release()
	defer second.Release()

	start := time.Now()
	conn, err := pool.TryAcquire(ctx)
	require.Nil(t, conn)
	require.ErrorIs(t, err, pgxpool.ErrPoolBusy)
	require.Less(t, time.Since(start), 100*time.Millisecond)
	require.EqualValues(t, 1, pool.Stat().BusyAcquireCount())

	for range 10 {
		conn, err := pool.TryAcquire(ctx)
		require.Nil(t, conn)
		require.ErrorIs(t, err, pgxpool.ErrPoolBusy)
	}
	require.EqualValues(t, 11, pool.Stat().BusyAcquireCount())
}

func TestTaskGateMaxAcquireWaitReturnsClearTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := taskGateTestDSN(t)

	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	config.MaxConns = 1
	config.MinConns = 1
	config.MaxAcquireWait = 20 * time.Millisecond
	config.HealthCheckPeriod = time.Hour

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	require.Eventually(t, func() bool {
		return pool.Stat().TotalConns() == 1
	}, 5*time.Second, 10*time.Millisecond)

	held, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer held.Release()

	start := time.Now()
	_, err = pool.Exec(context.Background(), "select 1")
	elapsed := time.Since(start)
	require.ErrorIs(t, err, pgxpool.ErrAcquireTimeout)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, elapsed, time.Second)
}

func TestTaskGateTerminatedIdleConnectionIsNotBorrowed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := taskGateTestDSN(t)

	controller, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer controller.Close(ctx)
	pgxtest.SkipCockroachDB(t, controller, "Server does not support pg_terminate_backend()")

	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	config.MaxConns = 3
	config.HealthCheckPeriod = time.Hour

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	conns := make([]*pgxpool.Conn, 0, 3)
	pids := make([]uint32, 0, 3)
	for range 3 {
		conn, err := pool.Acquire(ctx)
		require.NoError(t, err)
		conns = append(conns, conn)
		pids = append(pids, conn.Conn().PgConn().PID())
	}
	for _, conn := range conns {
		conn.Release()
	}

	time.Sleep(100 * time.Millisecond)
	_, err = controller.Exec(ctx, `select pg_terminate_backend(pid) from unnest($1::int[]) pid`, pids)
	require.NoError(t, err)
	time.Sleep(50 * time.Millisecond)

	for range 20 {
		_, err := pool.Exec(ctx, "select 1")
		require.NoError(t, err)
	}
}

func TestTaskGateBatchFailureIsExplicitAtomicAndIdempotentRerun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dsn := taskGateTestDSN(t)

	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	config.MaxConns = 3

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	const table = "task_gate_batch_resilience"
	_, err = pool.Exec(ctx, "drop table if exists "+table)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "create table "+table+" (id bigint primary key)")
	require.NoError(t, err)
	defer pool.Exec(context.Background(), "drop table if exists "+table)

	newFailingBatch := func() *pgx.Batch {
		batch := &pgx.Batch{}
		for i := 0; i < 1000; i++ {
			id := int64(i + 1)
			if i == 500 {
				id = 7
			}
			batch.Queue("insert into "+table+" (id) values ($1)", id)
		}
		return batch
	}

	results := pool.SendBatch(ctx, newFailingBatch())
	err = results.Close()
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "23505", pgErr.Code)

	var count int64
	require.NoError(t, pool.QueryRow(ctx, "select count(*) from "+table).Scan(&count))
	require.EqualValues(t, 0, count)

	results = pool.SendBatch(ctx, newFailingBatch())
	err = results.Close()
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "23505", pgErr.Code)
	require.NoError(t, pool.QueryRow(ctx, "select count(*) from "+table).Scan(&count))
	require.EqualValues(t, 0, count)

	newIdempotentBatch := func() *pgx.Batch {
		batch := &pgx.Batch{}
		for i := 0; i < 200; i++ {
			id := int64(200000 + i)
			batch.Queue("insert into "+table+" (id) values ($1) on conflict (id) do nothing", id)
		}
		return batch
	}

	require.NoError(t, pool.SendBatch(ctx, newIdempotentBatch()).Close())
	require.NoError(t, pool.QueryRow(ctx, "select count(*) from "+table).Scan(&count))
	require.EqualValues(t, 200, count)

	require.NoError(t, pool.SendBatch(ctx, newIdempotentBatch()).Close())
	require.NoError(t, pool.QueryRow(ctx, "select count(*) from "+table).Scan(&count))
	require.EqualValues(t, 200, count)
}

func TestTaskGateSlowQueryTimeoutDoesNotBlockPool(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := taskGateTestDSN(t)

	controller, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer controller.Close(ctx)

	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	config.MaxConns = 2
	config.HealthCheckPeriod = time.Hour

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	slowCtx, slowCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	start := time.Now()
	_, err = pool.Exec(slowCtx, "select pg_sleep(5)")
	slowCancel()
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 2*time.Second)

	require.Eventually(t, func() bool {
		var activeSlowQueries int
		queryErr := controller.QueryRow(ctx, `
			select count(*) from pg_stat_activity
			where datname = current_database()
			  and state = 'active'
			  and pid <> pg_backend_pid()
			  and query = 'select pg_sleep(5)'`).Scan(&activeSlowQueries)
		return queryErr == nil && activeSlowQueries == 0
	}, 3*time.Second, 50*time.Millisecond)

	for range 100 {
		_, err := pool.Exec(ctx, "select 1")
		require.NoError(t, err)
	}
	require.LessOrEqual(t, pool.Stat().TotalConns(), int32(2))
}

func TestTaskGateMaxAcquireWaitParse(t *testing.T) {
	config, err := pgxpool.ParseConfig("pool_max_acquire_wait=25ms")
	require.NoError(t, err)
	require.Equal(t, 25*time.Millisecond, config.MaxAcquireWait)

	_, err = pgxpool.ParseConfig("pool_max_acquire_wait=not-a-duration")
	require.Error(t, err)

	config, err = pgxpool.ParseConfig("")
	require.NoError(t, err)
	require.Zero(t, config.MaxAcquireWait)
}
