package main

import (
	"context"
	"distributed-queue/internal/execution"
	"distributed-queue/pkg/circuitbreaker"
	"distributed-queue/pkg/config"
	"distributed-queue/pkg/redis"
	"distributed-queue/pkg/redis/metrics"
	"distributed-queue/pkg/repository"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	outboxBatchSize         = 100
	recoveryBatchSize       = 100
	readinessReportInterval = 5 * time.Second
)

// startLeaseHeartbeat renews the durable fence and resets Stream PEL idle time.
// Postgres remains the authority: a Redis heartbeat failure never permits a
// stale completion, and a DB lease loss cancels the handler.
func startLeaseHeartbeat(
	parent context.Context,
	delivery redis.Delivery,
	leaseTTL time.Duration,
	renewLease func(context.Context) (bool, error),
	touchDelivery func(context.Context) error,
	reportReady func(context.Context),
) (context.Context, func() bool) {
	processingCtx, cancel := context.WithCancel(parent)
	stop := make(chan struct{})
	done := make(chan struct{})
	var lost atomic.Bool
	interval := leaseTTL / 3
	if interval <= 0 {
		interval = time.Second
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-processingCtx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
				leaseDeadline := time.Now().Add(leaseTTL)
				renewed, err := renewLease(processingCtx)
				if err != nil {
					slog.Warn("lease heartbeat failed", "taskId", delivery.TaskID, "error", err)
					continue
				}
				if !renewed {
					lost.Store(true)
					cancel()
					return
				}
				tickCtx, cancelTick := context.WithDeadline(processingCtx, leaseDeadline)
				touchErr := touchDelivery(tickCtx)
				if touchErr == nil && tickCtx.Err() == nil && time.Now().Before(leaseDeadline) {
					reportReady(tickCtx)
				}
				cancelTick()
				if touchErr != nil {
					slog.Warn("stream heartbeat failed; DB lease remains authoritative", "streamId", delivery.StreamID, "error", touchErr)
					continue
				}
			}
		}
	}()
	return processingCtx, func() bool { close(stop); cancel(); <-done; return lost.Load() }
}

func acknowledge(ctx context.Context, store *redis.RedisStore, queueName string, delivery redis.Delivery) {
	if err := store.AcknowledgeDelivery(ctx, queueName, delivery.StreamID); err != nil {
		slog.Error("failed to acknowledge stream delivery", "streamId", delivery.StreamID, "taskId", delivery.TaskID, "error", err)
	}
}

func processDelivery(ctx context.Context, catalog *execution.Catalog, queueName, consumer string, leaseTTL time.Duration, store *redis.RedisStore, jobs *repository.JobRepository, dbBreaker *circuitbreaker.CircuitBreaker, delivery redis.Delivery, reportReady func(context.Context)) {
	var claim repository.JobClaim
	var claimErr error
	cbErr := dbBreaker.Call(func() error {
		claim, claimErr = jobs.TryStartJob(ctx, queueName, delivery.TaskID, delivery.DeliveryID, delivery.Generation, leaseTTL)
		return claimErr
	})
	if cbErr != nil {
		claimErr = cbErr
	}
	taskID, err := uuid.Parse(delivery.TaskID)
	if err != nil {
		slog.Error("invalid task ID",
			"taskId", delivery.TaskID, "error", err)
		return
	}
	if claimErr != nil {
		switch {
		case errors.Is(claimErr, repository.ErrJobAlreadyOwned),
			errors.Is(claimErr, repository.ErrStaleDelivery),
			errors.Is(claimErr, repository.ErrDuplicateJob),
			errors.Is(claimErr, repository.ErrTerminalJob),
			errors.Is(claimErr, repository.ErrJobNotReady):
			// This Stream entry cannot become the current execution any more.
			acknowledge(ctx, store, queueName, delivery)
			return
		case errors.Is(claimErr, repository.ErrJobNotFound),
			errors.Is(claimErr, repository.ErrRouteMismatch):

			slog.Error("quarantining invalid delivery",
				"taskId", delivery.TaskID,
				"stream", queueName,
				"error", claimErr)

			if err := store.MoveToDeadLetterQueue(ctx, queueName, delivery); err != nil {
				slog.Error("quarantine delivery failed",
					"taskId", delivery.TaskID, "error", err)
				return
			}

			acknowledge(ctx, store, queueName, delivery)
			return
		default:
			// Leave PEL entry unacked. XAUTOCLAIM and the durable DB recovery
			// sweep will retry once the backend is healthy.
			slog.Warn("claim failed; retaining PEL delivery for recovery", "taskId", delivery.TaskID, "error", claimErr)
			return
		}
	}
	stored, err := jobs.GetTask(ctx, taskID)
	if err != nil {
		slog.Warn("load claimed job",
			"taskId", delivery.TaskID, "error", err)
		return
	}
	contract := stored.ExecutionContract

	if contract == nil ||
		contract.TaskType != stored.TaskType ||
		contract.CapabilityStream != queueName {

		slog.Error("job contract does not match delivery",
			"taskId", delivery.TaskID, "stream", queueName)

		if err := store.MoveToDeadLetterQueue(ctx, queueName, delivery); err != nil {
			slog.Error("quarantine delivery failed",
				"taskId", delivery.TaskID, "error", err)
			return
		}

		acknowledge(ctx, store, queueName, delivery)
		return
	}
	processingCtx, stopHeartbeat := startLeaseHeartbeat(ctx, delivery, leaseTTL,
		func(ctx context.Context) (bool, error) {
			return jobs.RenewLease(ctx, queueName, delivery.TaskID, claim.LeaseToken, leaseTTL)
		},
		func(ctx context.Context) error {
			return store.TouchDelivery(ctx, queueName, consumer, delivery.StreamID)
		},
		reportReady,
	)
	started := time.Now()
	handlerCtx, cancelHandler := context.WithTimeout(
		processingCtx, stored.ExecutionContract.HandlerTimeout,
	)
	_, processingErr := catalog.Execute(
		handlerCtx, *stored.ExecutionContract, stored.Payload,
	)
	cancelHandler()
	metrics.ProcessingDuration.WithLabelValues(queueName).Observe(time.Since(started).Seconds())
	if stopHeartbeat() {
		return
	}

	if processingErr == nil {
		var children []string
		var completeErr error
		cbErr := dbBreaker.Call(func() error {
			children, completeErr = jobs.CompleteJobAndScheduleChildren(ctx, queueName, delivery.TaskID, claim.LeaseToken)
			return completeErr
		})
		if cbErr != nil {
			completeErr = cbErr
		}
		if completeErr != nil {
			if errors.Is(completeErr, repository.ErrLeaseLost) {
				return
			}
			slog.Warn("completion failed; retaining PEL delivery for recovery", "taskId", delivery.TaskID, "error", completeErr)
			return
		}
		if len(children) > 0 {
			slog.Info("scheduled ready child deliveries", "taskId", delivery.TaskID, "count", len(children))
		}
		if workflowID, err := jobs.GetWorkflowID(ctx, delivery.TaskID); err == nil {
			if err := jobs.UpdateWorkflowStatus(ctx, workflowID); err != nil {
				slog.Warn("update workflow status", "error", err)
			}
		}
		acknowledge(ctx, store, queueName, delivery)
		return
	}

	metrics.ProcessingFailures.WithLabelValues(queueName).Inc()
	var currentRetry, maxRetry int
	var failureErr error
	cbErr = dbBreaker.Call(func() error {
		currentRetry, maxRetry, failureErr = jobs.RecordFailure(ctx, queueName, delivery.TaskID, claim.LeaseToken, processingErr.Error())
		return failureErr
	})
	if cbErr != nil {
		failureErr = cbErr
	}
	if failureErr != nil {
		if !errors.Is(failureErr, repository.ErrLeaseLost) {
			slog.Warn("record failure failed; retaining PEL delivery", "taskId", delivery.TaskID, "error", failureErr)
		}
		return
	}
	if currentRetry >= maxRetry {
		if err := jobs.MarkAsCancelledCascading(ctx, queueName, delivery.TaskID); err != nil {
			slog.Warn("cascade cancellation failed", "error", err)
		}
		if err := store.MoveToDeadLetterQueue(ctx, queueName, delivery); err != nil {
			slog.Error("move terminal job to DLQ", "error", err)
			return
		}
		if workflowID, err := jobs.GetWorkflowID(ctx, delivery.TaskID); err == nil {
			_ = jobs.UpdateWorkflowStatus(ctx, workflowID)
		}
	}
	// For a non-terminal failure RecordFailure inserted the next durable outbox
	// generation in the same transaction. The old PEL entry is now stale.
	acknowledge(ctx, store, queueName, delivery)
}

type readinessLimiter struct {
	mu          sync.Mutex
	nextAttempt map[string]time.Time
}

// allow answers one questions: May this stream attempt a readiness write now? If yes, the next allowed attempt is scheduled.
func (l *readinessLimiter) allow(stream string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if now.Before(l.nextAttempt[stream]) {
		return false
	}
	l.nextAttempt[stream] = now.Add(readinessReportInterval)
	return true
}

func runWorker(ctx context.Context,
	routes []execution.CatalogEntry,
	consumer string, wg *sync.WaitGroup,
	limiter *readinessLimiter,
	consume func(context.Context, string, string) (redis.Delivery, error),
	report func(context.Context, execution.CatalogEntry) error,
	handle func(context.Context, execution.CatalogEntry, redis.Delivery, func(context.Context)),
) {
	defer wg.Done()
	slog.Info("stream worker started", "consumer", consumer)
	if len(routes) == 0 {
		slog.Warn("no catalog routes; worker will not process any deliveries")
		return
	}
	nextRoute := 0
	for ctx.Err() == nil {
		route := routes[nextRoute]
		nextRoute = (nextRoute + 1) % len(routes)
		delivery, err := consume(ctx, route.CapabilityStream, consumer)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("consume stream delivery", "consumer", consumer, "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		reportReady := func(parent context.Context) {
			if parent.Err() != nil || !limiter.allow(route.CapabilityStream, time.Now()) {
				return
			}
			reportCtx, cancel := context.WithTimeout(parent, time.Second)
			defer cancel()
			if err := report(reportCtx, route); err != nil {
				slog.Warn("report readiness", "stream", route.CapabilityStream, "error", err)
			}
		}
		reportReady(ctx)
		if delivery.StreamID != "" {
			handle(ctx, route, delivery, reportReady)
		}
	}
}

func runOutboxRelay(ctx context.Context, interval, leaseTTL time.Duration, store *redis.RedisStore, jobs *repository.JobRepository, wg *sync.WaitGroup) {
	defer wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			entries, token, err := jobs.ClaimPendingOutbox(ctx, outboxBatchSize, leaseTTL)
			if err != nil {
				slog.Error("claim outbox", "error", err)
				continue
			}
			for _, entry := range entries {
				if err := store.PublishDelivery(ctx, entry.QueueName, entry.TaskID.String(), entry.DeliveryID.String(), entry.Generation); err != nil {
					slog.Warn("publish outbox delivery", "outboxId", entry.OutboxID, "error", err)
					_ = jobs.ReleaseOutboxLease(ctx, entry.OutboxID, token)
					continue
				}
				if err := jobs.MarkOutboxDelivered(ctx, entry.OutboxID, token); err != nil {
					slog.Warn("mark outbox delivery", "outboxId", entry.OutboxID, "error", err)
					continue
				}
				metrics.OutboxRelayed.WithLabelValues(entry.QueueName).Inc()
			}
		}
	}
}

func runJanitor(ctx context.Context, routes []execution.CatalogEntry, interval time.Duration, store *redis.RedisStore, jobs *repository.JobRepository, wg *sync.WaitGroup) {
	defer wg.Done()
	sweep := func() {
		if recovered, err := jobs.RecoverExpiredLeases(ctx, recoveryBatchSize); err != nil {
			slog.Error("recover expired DB leases", "error", err)
		} else if len(recovered) > 0 {
			slog.Warn("scheduled expired job recoveries", "count", len(recovered))
		}
		for _, route := range routes {
			idle, err := store.ClaimIdleDeliveries(ctx, route.CapabilityStream, route.LeaseTTL, recoveryBatchSize)
			if err != nil {
				slog.Error("claim idle PEL deliveries",
					"stream", route.CapabilityStream, "error", err)
				continue
			}
			for _, delivery := range idle {
				action, err := jobs.RecoverIdleDelivery(ctx, route.CapabilityStream, delivery.TaskID, delivery.Generation)
				if err != nil {
					slog.Warn("recover idle delivery", "streamId", delivery.StreamID, "error", err)
					continue
				}
				if action != repository.RecoveryKeepInflight {
					acknowledge(ctx, store, route.CapabilityStream, delivery)
				}
			}
		}
	}
	// A startup sweep reduces downtime recovery latency without recovering a
	// live attempt: every decision still uses the DB lease condition.
	sweep()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweep()
		}
	}
}

func runDepthCollector(ctx context.Context, routes []execution.CatalogEntry, interval time.Duration, store *redis.RedisStore, wg *sync.WaitGroup) {
	defer wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, route := range routes {
				if err := store.CollectDepths(ctx, route.CapabilityStream); err != nil {
					slog.Warn("collect queue depths",
						"stream", route.CapabilityStream, "error", err)
				}
			}
		}
	}
}

func runMetricsServer(ctx context.Context, address string, wg *sync.WaitGroup) {
	defer wg.Done()
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"healthy","service":"distributed-queue"}`))
	})
	server := &http.Server{Addr: address, Handler: mux}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("metrics server", "error", err)
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	cfg, err := config.Load()
	if err != nil {
		slog.Error("load config", "error", err)
		return
	}
	catalog, err := execution.NewCatalog()
	if err != nil {
		slog.Error("load execution catalog", "error", err)
		return
	}
	routes := catalog.Routes()
	store, err := redis.NewRedisStore(ctx, cfg.Redis, cfg.Queue.HoldTTL)
	if err != nil {
		slog.Error("connect Redis", "error", err)
		return
	}
	defer func() { _ = store.Close() }() // Best-effort cleanup on process exit.
	limiter := &readinessLimiter{
		nextAttempt: make(map[string]time.Time),
	}
	if err := repository.RunMigrations(cfg.Postgres.ConnString, cfg.Postgres.MigrationPath); err != nil {
		slog.Error("run migrations", "error", err)
		return
	}
	pool, err := repository.NewPostgresPool(ctx, cfg.Postgres)
	if err != nil {
		slog.Error("connect Postgres", "error", err)
		return
	}
	defer pool.Close()
	for _, route := range routes {
		if err := store.EnsureConsumerGroup(ctx, route.CapabilityStream); err != nil {
			slog.Error("initialize catalog stream group",
				"stream", route.CapabilityStream, "error", err)
			return
		}
	}
	readiness := redis.NewReferenceReadiness(cfg.Redis)
	defer func() { _ = readiness.Close() }()

	jobs := repository.NewJobRepository(pool)
	breaker := circuitbreaker.New(5, 30*time.Second)
	var wg sync.WaitGroup
	workerCount := cfg.Worker.Count
	wg.Add(workerCount + 4)
	for i := 0; i < workerCount; i++ {
		consumer := fmt.Sprintf("worker-%s-%d", uuid.NewString(), i)
		handle := func(ctx context.Context, route execution.CatalogEntry, delivery redis.Delivery, reportReady func(context.Context)) {
			reportReady(ctx)
			processDelivery(ctx, catalog, route.CapabilityStream, consumer, route.LeaseTTL, store, jobs, breaker, delivery, reportReady)
		}
		go runWorker(ctx, routes, consumer, &wg, limiter,
			store.ConsumeDelivery,
			readiness.Report,
			handle,
		)
	}
	go runOutboxRelay(ctx, time.Second, cfg.Queue.HoldTTL, store, jobs, &wg)
	go runJanitor(ctx, routes, cfg.Queue.JanitorInterval, store, jobs, &wg)
	go runDepthCollector(ctx, routes, cfg.Queue.DepthPollEvery, store, &wg)
	go runMetricsServer(ctx, cfg.Metrics.Addr, &wg)
	<-ctx.Done()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(cfg.Worker.ShutdownTimeout):
		slog.Warn("shutdown timeout reached")
	}
}
