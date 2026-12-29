package main

import (
	"context"
	"distributed-queue/internal/execution"
	"distributed-queue/pkg/redis"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestReadinessLimiter(t *testing.T) {
	limiter := &readinessLimiter{nextAttempt: make(map[string]time.Time)}
	now := time.Unix(1000, 0)

	cases := []struct {
		stream string
		after  time.Duration
		want   bool
	}{
		{"a", 0, true},
		{"a", time.Second, false},
		{"a", readinessReportInterval, true},
		{"b", time.Second, true},
		{"b", readinessReportInterval, false},
		{"b", readinessReportInterval + time.Second, true},
	}

	for _, tc := range cases {
		if got := limiter.allow(tc.stream, now.Add(tc.after)); got != tc.want {
			t.Errorf("allow(%q, %v) = %v; want %v", tc.stream, tc.after, got, tc.want)
		}
	}

	start := make(chan struct{})
	results := make(chan bool, 2)
	for range 2 {
		go func() {
			<-start
			results <- limiter.allow("c", time.Now())
		}()
	}
	close(start)

	first, second := <-results, <-results
	if first == second {
		t.Fatalf("concurrent allowance = %t, %t, want exactly one true", first, second)
	}
}

func TestRunWorkerReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		route := execution.CatalogEntry{CapabilityStream: "test:stream"}
		limiter := &readinessLimiter{nextAttempt: make(map[string]time.Time)}
		pollErr := errors.New("poll failed")
		var poll int
		var reports []int
		var handled []string

		consume := func(ctx context.Context, stream, consumer string) (redis.Delivery, error) {
			if stream != route.CapabilityStream || consumer != "test-worker" {
				t.Fatalf("poll got stream %q, consumer %q", stream, consumer)
			}
			poll++
			switch poll {
			case 1, 6:
				return redis.Delivery{}, pollErr
			case 2, 3:
				return redis.Delivery{}, nil
			case 4:
				time.Sleep(readinessReportInterval)
				return redis.Delivery{}, nil
			case 5:
				time.Sleep(readinessReportInterval)
				return redis.Delivery{}, pollErr
			case 7:
				return redis.Delivery{StreamID: "1-0"}, nil
			default:
				cancel()
				return redis.Delivery{}, ctx.Err()
			}
		}

		report := func(ctx context.Context, gotRoute execution.CatalogEntry) error {
			reports = append(reports, poll)
			deadline, ok := ctx.Deadline()
			if gotRoute != route || !ok || time.Until(deadline) != time.Second {
				t.Fatal("report needs the polled route and a one-second deadline")
			}
			if poll == 7 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}

		handle := func(ctx context.Context, _ execution.CatalogEntry, delivery redis.Delivery, reportReady func(context.Context)) {
			if ctx.Err() != nil {
				t.Fatalf("handler context expired: %v", ctx.Err())
			}
			handled = append(handled, delivery.StreamID)
		}
		var wg sync.WaitGroup
		wg.Add(1)
		runWorker(ctx, []execution.CatalogEntry{route}, "test-worker", &wg, limiter, consume, report, handle)

		if want := []int{2, 4, 7}; !slices.Equal(reports, want) {
			t.Errorf("reported after polls %v,want %v", reports, want)
		}
		if want := []string{"1-0"}; !slices.Equal(handled, want) {
			t.Errorf("handled deliveries %v,want %v", handled, want)
		}
	})
}

func TestLeaseHeartbeatReadiness(t *testing.T) {
	for _, tc := range []struct {
		name      string
		leaseLost bool
	}{
		{name: "lease loss", leaseLost: true},
		{name: "cancellation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				const heartbeatInterval = time.Second
				const activeReports = 2
				var renewals, reports int
				processingCtx, stopHeartbeat := startLeaseHeartbeat(ctx, redis.Delivery{}, 3*heartbeatInterval,
					func(context.Context) (bool, error) {
						renewals++
						return !tc.leaseLost || renewals <= activeReports, nil
					},
					func(context.Context) error { return nil },
					func(context.Context) { reports++ },
				)
				handlerReturned := false
				go func() {
					<-processingCtx.Done()
					handlerReturned = true
				}()
				synctest.Wait()

				for want := 1; want <= activeReports; want++ {
					time.Sleep(heartbeatInterval)
					synctest.Wait()
					if handlerReturned {
						t.Fatal("handler returned before cancellation")
					}
					if reports != want {
						t.Fatalf("readiness reports while the handler is blocked = %d, want %d", reports, want)
					}
				}

				if tc.leaseLost {
					time.Sleep(heartbeatInterval)
				} else {
					cancel()
				}
				synctest.Wait()
				if !handlerReturned {
					t.Fatal("handler did not return after cancellation")
				}

				time.Sleep(2 * heartbeatInterval)
				synctest.Wait()
				if reports != activeReports {
					t.Errorf("readiness reports after cancellation = %d, want %d total", reports, activeReports)
				}
				if got := stopHeartbeat(); got != tc.leaseLost {
					t.Errorf("stopHeartbeat() = %t, want %t", got, tc.leaseLost)
				}
			})
		})
	}
}
