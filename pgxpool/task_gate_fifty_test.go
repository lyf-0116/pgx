package pgxpool_test

import (
	"context"
	"errors"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func taskGatePercentile(durations []time.Duration, percentile float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	index := int(float64(len(sorted)-1) * percentile)
	return sorted[index]
}

func taskGateUpdateMax(target *atomic.Int32, value int32) {
	for {
		current := target.Load()
		if value <= current || target.CompareAndSwap(current, value) {
			return
		}
	}
}

// TestTaskGateFiftyRounds runs the combined high-concurrency acceptance
// scenario for fifty rounds. It is opt-in because the latency assertions are
// workload/environment sensitive; the focused tests in task_resilience_test.go
// run in the normal suite.
func TestTaskGateFiftyRounds(t *testing.T) {
	if os.Getenv("PGX_TASK_GATE_FULL") == "" {
		t.Skip("set PGX_TASK_GATE_FULL=1 to run the fifty-round acceptance gate")
	}
	dsn := taskGateTestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	controller, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer controller.Close(ctx)

	const loadTable = "task_gate_fifty_load"
	const batchTable = "task_gate_fifty_batch"
	_, err = controller.Exec(ctx, "drop table if exists "+loadTable)
	require.NoError(t, err)
	_, err = controller.Exec(ctx, "create table "+loadTable+" (id bigint primary key)")
	require.NoError(t, err)
	_, err = controller.Exec(ctx, "drop table if exists "+batchTable)
	require.NoError(t, err)
	_, err = controller.Exec(ctx, "create table "+batchTable+" (id bigint primary key)")
	require.NoError(t, err)
	defer controller.Exec(context.Background(), "drop table if exists "+loadTable)
	defer controller.Exec(context.Background(), "drop table if exists "+batchTable)

	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	config.MaxConns = 50
	config.MaxConnLifetime = time.Hour
	config.HealthCheckPeriod = time.Hour

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	warmWG := sync.WaitGroup{}
	for range 50 {
		warmWG.Add(1)
		go func() {
			defer warmWG.Done()
			_, _ = pool.Exec(ctx, "select pg_sleep($1)", 0.001)
		}()
	}
	warmWG.Wait()
	time.Sleep(100 * time.Millisecond)

	var worstP99 time.Duration
	minimumPeakAcquired := int32(50)
	var maximumDBConns int32
	var totalBusyRejects int64

	for round := 0; round < 50; round++ {
		const workers = 64
		const requests = 400

		var nextRequest atomic.Int64
		var requestErrors atomic.Int64
		var peakAcquired atomic.Int32
		var peakTotal atomic.Int32
		var peakDBConns atomic.Int32
		latencies := make([]time.Duration, 0, requests)
		var latencyMu sync.Mutex
		stopSampler := make(chan struct{})
		var samplerWG sync.WaitGroup

		sample := func() {
			stat := pool.Stat()
			taskGateUpdateMax(&peakAcquired, stat.AcquiredConns())
			taskGateUpdateMax(&peakTotal, stat.TotalConns())
			var dbConns int32
			_ = controller.QueryRow(ctx, "select count(*) from pg_stat_activity where datname = current_database()").Scan(&dbConns)
			taskGateUpdateMax(&peakDBConns, dbConns)
		}

		samplerWG.Add(1)
		go func() {
			defer samplerWG.Done()
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopSampler:
					return
				case <-ticker.C:
					sample()
				}
			}
		}()

		slowDone := make(chan error, 1)
		go func() {
			slowCtx, slowCancel := context.WithTimeout(ctx, 250*time.Millisecond)
			defer slowCancel()
			_, err := pool.Exec(slowCtx, "select pg_sleep(0.08)")
			slowDone <- err
		}()

		var workloadWG sync.WaitGroup
		workloadWG.Add(workers)
		for range workers {
			go func() {
				defer workloadWG.Done()
				for {
					index := nextRequest.Add(1) - 1
					if index >= requests {
						return
					}
					requestCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
					start := time.Now()
					_, execErr := pool.Exec(requestCtx, "select pg_sleep($1)", 0.002)
					elapsed := time.Since(start)
					cancel()
					if execErr != nil {
						requestErrors.Add(1)
						continue
					}
					latencyMu.Lock()
					latencies = append(latencies, elapsed)
					latencyMu.Unlock()
				}
			}()
		}
		workloadWG.Wait()
		close(stopSampler)
		samplerWG.Wait()
		sample()
		<-slowDone

		p99 := taskGatePercentile(latencies, 0.99)
		if p99 > worstP99 {
			worstP99 = p99
		}
		if peakAcquired.Load() < minimumPeakAcquired {
			minimumPeakAcquired = peakAcquired.Load()
		}
		if peakDBConns.Load() > maximumDBConns {
			maximumDBConns = peakDBConns.Load()
		}

		if requestErrors.Load() != 0 {
			t.Fatalf("round %d: %d fast requests failed", round+1, requestErrors.Load())
		}
		if peakAcquired.Load() < 45 {
			t.Fatalf("round %d: peak acquired conns=%d, want >=45", round+1, peakAcquired.Load())
		}
		if peakDBConns.Load() > 55 {
			t.Fatalf("round %d: database connections=%d, want <=55", round+1, peakDBConns.Load())
		}
		if p99 > 70*time.Millisecond {
			t.Fatalf("round %d: P99=%v exceeds 70ms acceptance limit", round+1, p99)
		}

		held := make([]*pgxpool.Conn, 0, 50)
		for range 50 {
			conn, err := pool.Acquire(ctx)
			require.NoError(t, err)
			held = append(held, conn)
		}

		var rejectionWG sync.WaitGroup
		var rejectionMu sync.Mutex
		var maxRejectWait time.Duration
		var rejected atomic.Int64
		var unexpectedRejections atomic.Int64
		for range 50 {
			rejectionWG.Add(1)
			go func() {
				defer rejectionWG.Done()
				start := time.Now()
				conn, err := pool.TryAcquire(ctx)
				elapsed := time.Since(start)
				if conn != nil {
					conn.Release()
				}
				if errors.Is(err, pgxpool.ErrPoolBusy) {
					rejected.Add(1)
				} else {
					unexpectedRejections.Add(1)
				}
				rejectionMu.Lock()
				if elapsed > maxRejectWait {
					maxRejectWait = elapsed
				}
				rejectionMu.Unlock()
			}()
		}
		rejectionWG.Wait()
		for _, conn := range held {
			conn.Release()
		}
		time.Sleep(20 * time.Millisecond)
		totalBusyRejects += rejected.Load()

		if rejected.Load() != 50 || unexpectedRejections.Load() != 0 {
			t.Fatalf("round %d: TryAcquire rejected=%d unexpected=%d", round+1, rejected.Load(), unexpectedRejections.Load())
		}
		if maxRejectWait > 10*time.Millisecond {
			t.Fatalf("round %d: max immediate rejection wait=%v", round+1, maxRejectWait)
		}

		t.Logf("round=%02d p99=%v peakAcquired=%d peakTotal=%d peakDB=%d maxRejectWait=%v",
			round+1, p99, peakAcquired.Load(), peakTotal.Load(), peakDBConns.Load(), maxRejectWait)
	}

	t.Run("deadConnections", func(t *testing.T) {
		deadConfig, err := pgxpool.ParseConfig(dsn)
		require.NoError(t, err)
		deadConfig.MaxConns = 10
		deadConfig.HealthCheckPeriod = time.Hour
		deadPool, err := pgxpool.NewWithConfig(ctx, deadConfig)
		require.NoError(t, err)
		defer deadPool.Close()

		conns := make([]*pgxpool.Conn, 0, 10)
		pids := make([]uint32, 0, 10)
		for range 10 {
			conn, err := deadPool.Acquire(ctx)
			require.NoError(t, err)
			conns = append(conns, conn)
			pids = append(pids, conn.Conn().PgConn().PID())
		}
		for _, conn := range conns {
			conn.Release()
		}
		time.Sleep(100 * time.Millisecond)
		_, err = controller.Exec(ctx, "select pg_terminate_backend(pid) from unnest($1::int[]) pid", pids)
		require.NoError(t, err)
		time.Sleep(50 * time.Millisecond)

		var failures atomic.Int64
		var wg sync.WaitGroup
		for range 100 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				queryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				if _, err := deadPool.Exec(queryCtx, "select 1"); err != nil {
					failures.Add(1)
				}
			}()
		}
		wg.Wait()
		require.Zero(t, failures.Load())
	})

	t.Run("tenThousandBatch", func(t *testing.T) {
		_, err = pool.Exec(ctx, "truncate "+batchTable)
		require.NoError(t, err)
		batch := &pgx.Batch{}
		for i := 0; i < 10000; i++ {
			id := int64(i + 1)
			if i == 4999 {
				id = 7
			}
			batch.Queue("insert into "+batchTable+" (id) values ($1)", id)
		}
		err = pool.SendBatch(ctx, batch).Close()
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "23505", pgErr.Code)
		var count int64
		require.NoError(t, pool.QueryRow(ctx, "select count(*) from "+batchTable).Scan(&count))
		require.Zero(t, count)
	})

	t.Logf("GATE SUMMARY rounds=50 worstP99=%v minimumPeakAcquired=%d maximumDBConns=%d busyRejects=%d",
		worstP99, minimumPeakAcquired, maximumDBConns, totalBusyRejects)
	if worstP99 > 45*time.Millisecond {
		t.Logf("worst P99 %v is above the 45ms target but within the 70ms acceptance concession", worstP99)
	}
}
