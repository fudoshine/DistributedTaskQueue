package redis

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"distributed-queue/internal/execution"
	"distributed-queue/pkg/config"

	redisclient "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

const unusedReadinessAddress = "127.0.0.1:0"

func newTestReadiness(t *testing.T, addr string) *ReferenceReadiness {
	t.Helper()
	readiness := NewReferenceReadiness(config.RedisConfig{Address: addr})
	t.Cleanup(func() {
		if err := readiness.Close(); !errors.Is(err, redisclient.ErrClosed) {
			require.NoError(t, err)
		}
	})
	return readiness
}

func newTestCatalogEntry() execution.CatalogEntry {
	return execution.CatalogEntry{
		TaskType:         "task1",
		HandlerVersion:   "v1",
		RouteRevision:    1,
		CapabilityStream: "stream1",
		ExecutionPool:    "pool1",
	}
}

func requireReadinessKey(t *testing.T, route execution.CatalogEntry) string {
	t.Helper()
	key, err := referenceReadinessKey(route)
	require.NoError(t, err)
	require.NotEmpty(t, key)
	return key
}

type readinessCommandHook func(context.Context, redisclient.Cmder) error

func (readinessCommandHook) DialHook(next redisclient.DialHook) redisclient.DialHook {
	return next
}

func (hook readinessCommandHook) ProcessHook(redisclient.ProcessHook) redisclient.ProcessHook {
	return redisclient.ProcessHook(hook)
}

func (readinessCommandHook) ProcessPipelineHook(redisclient.ProcessPipelineHook) redisclient.ProcessPipelineHook {
	return func(context.Context, []redisclient.Cmder) error {
		return errors.New("unexpected Redis pipeline")
	}
}

func TestReferenceReadinessCommands(t *testing.T) {
	readiness := newTestReadiness(t, unusedReadinessAddress)

	var commands [][]any
	var queryErr error
	exists := int64(1)
	readiness.rdb.AddHook(readinessCommandHook(func(_ context.Context, cmd redisclient.Cmder) error {
		commands = append(commands, cmd.Args())
		if result, ok := cmd.(*redisclient.IntCmd); ok {
			result.SetVal(exists)
			return queryErr
		}
		return nil
	}))
	requireCommand := func(args ...any) {
		t.Helper()
		require.Equal(t, [][]any{args}, commands)
		commands = commands[:0]
	}

	ctx := t.Context()
	entry := newTestCatalogEntry()

	validEntries := make([]execution.CatalogEntry, 6)

	for i := range validEntries {
		validEntries[i] = entry
	}

	validEntries[0].TaskType = "testing1"
	validEntries[1].HandlerVersion = "v2"
	validEntries[2].RouteRevision = 2
	validEntries[3].CapabilityStream = "stream2"
	validEntries[4].ExecutionPool = "pool2"

	keys := make(map[string]struct{})

	for _, route := range validEntries {
		key := requireReadinessKey(t, route)
		require.NotContains(t, keys, key, "duplicate key for route %+v", route)
		keys[key] = struct{}{}

		require.NoError(t, readiness.Report(ctx, route))
		requireCommand("set", key, "1", "ex", int64(30))

		require.NoError(t, readiness.Check(ctx, route))
		requireCommand("exists", key)
	}

	exists = 0
	require.Error(t, readiness.Check(ctx, entry))

	exists = 1
	queryErr = errors.New("Redis query failed")
	require.ErrorIs(t, readiness.Check(ctx, entry), queryErr)
}

// Verify that delimiter-containing fields do not produce collisions.
func TestTaskDiffReference(t *testing.T) {
	entry := newTestCatalogEntry()

	routeA := entry
	routeB := entry

	routeA.TaskType = "a:b"
	routeA.HandlerVersion = "c"

	routeB.TaskType = "a"
	routeB.HandlerVersion = "b:c"

	require.NotEqual(t, requireReadinessKey(t, routeA), requireReadinessKey(t, routeB))
}

// Verify that the same route always generates the same key.
func TestReferenceReadinessKeyDeterministic(t *testing.T) {
	entry := newTestCatalogEntry()

	key := requireReadinessKey(t, entry)
	require.Equal(t, key, requireReadinessKey(t, entry))
}

// Verify that both operations fail when Redis is unavailable.
func TestReferenceReadinessUnavailableRedis(t *testing.T) {
	readiness := newTestReadiness(t, unusedReadinessAddress)
	ctx := t.Context()
	entry := newTestCatalogEntry()

	require.Error(t, readiness.Report(ctx, entry))
	require.Error(t, readiness.Check(ctx, entry))
}

func TestReferenceReadinessClientLifecycle(t *testing.T) {
	readiness := NewReferenceReadiness(config.RedisConfig{Address: unusedReadinessAddress})

	stats := readiness.rdb.PoolStats()
	require.Zero(t, stats.Hits)
	require.Zero(t, stats.Misses)
	require.NoError(t, readiness.Close())

	ctx := t.Context()
	entry := newTestCatalogEntry()

	require.ErrorIs(t, readiness.Report(ctx, entry), redisclient.ErrClosed)
	require.ErrorIs(t, readiness.Check(ctx, entry), redisclient.ErrClosed)
}

// Helper for setting up Redis integration tests.
func setupReadinessIntegration(
	t *testing.T,
) (*ReferenceReadiness, execution.CatalogEntry, string) {
	t.Helper()

	if os.Getenv("RUN_REDIS_INTEGRATION") != "1" {
		t.Skip(
			"set RUN_REDIS_INTEGRATION=1 and " +
				"TEST_REDIS_ADDRESS to run Redis integration tests",
		)
	}

	addr := os.Getenv("TEST_REDIS_ADDRESS")
	require.NotEmpty(t, addr,
		"TEST_REDIS_ADDRESS is required")

	readiness := newTestReadiness(t, addr)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		3*time.Second,
	)
	defer cancel()

	// Confirm that Redis is actually reachable.
	require.NoError(t, readiness.rdb.Ping(ctx).Err())

	entry := newTestCatalogEntry()

	// Generate an isolated route for each integration test.
	entry.TaskType = fmt.Sprintf(
		"test-%s-%d",
		t.Name(),
		time.Now().UnixNano(),
	)

	key := requireReadinessKey(t, entry)

	// Cleanup executes before closing the client because
	// t.Cleanup follows LIFO order.
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(),
			3*time.Second,
		)
		defer cancel()

		require.NoError(
			t,
			readiness.rdb.Del(cleanupCtx, key).Err(),
		)
	})

	return readiness, entry, key
}

// Verify reporting, checking and isolation between routes.
func TestRedisIntegration(t *testing.T) {
	readiness, entry, _ := setupReadinessIntegration(t)

	ctx := t.Context()

	// Before reporting, the route should not be ready.
	require.Error(t, readiness.Check(ctx, entry))

	// Report readiness.
	require.NoError(t, readiness.Report(ctx, entry))

	// After reporting, the route should be ready.
	require.NoError(t, readiness.Check(ctx, entry))

	// A different route should not inherit readiness.
	differentEntry := entry
	differentEntry.HandlerVersion = "v3"

	require.Error(t, readiness.Check(ctx, differentEntry))

	// The original route should remain ready.
	require.NoError(t, readiness.Check(ctx, entry))
}

func TestRedisExpiryAndRefresh(t *testing.T) {
	readiness, entry, key := setupReadinessIntegration(t)
	ctx := t.Context()
	addr := readiness.rdb.Options().Addr
	replicaA := newTestReadiness(t, addr)
	replicaB := newTestReadiness(t, addr)

	requireFreshTTL := func() {
		t.Helper()
		ttl, err := readiness.rdb.PTTL(ctx, key).Result()
		require.NoError(t, err)
		require.GreaterOrEqual(t, ttl, 28*time.Second)
		require.LessOrEqual(t, ttl, 30*time.Second)
	}
	expireIn := func(ttl time.Duration) {
		t.Helper()
		updated, err := readiness.rdb.PExpire(ctx, key, ttl).Result()
		require.NoError(t, err)
		require.True(t, updated)
	}

	require.NoError(t, replicaA.Report(ctx, entry))
	require.NoError(t, replicaB.Report(ctx, entry))
	requireFreshTTL()

	require.NoError(t, replicaA.Close())
	require.NoError(t, readiness.Check(ctx, entry), "closing replica A must leave the shared key intact")

	expireIn(5 * time.Second)
	ttl, err := readiness.rdb.PTTL(ctx, key).Result()
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, 5*time.Second)

	require.NoError(t, replicaB.Report(ctx, entry))
	requireFreshTTL()
	require.NoError(t, readiness.Check(ctx, entry))

	require.NoError(t, replicaB.Close())

	// Shorten the expiry so the test can observe it quickly.
	expireIn(100 * time.Millisecond)

	// Wait until Redis confirms that the key has disappeared.
	require.Eventually(t, func() bool {
		count, err := readiness.rdb.Exists(ctx, key).Result()

		return err == nil && count == 0
	}, 2*time.Second, 20*time.Millisecond)

	// Confirm that the expired route is no longer ready.
	require.Error(t, readiness.Check(ctx, entry))

	// Confirm Redis is still reachable.
	require.NoError(t, readiness.rdb.Ping(ctx).Err())

	// Verify readiness can be restored after expiration.
	require.NoError(t, readiness.Report(ctx, entry))
	require.NoError(t, readiness.Check(ctx, entry))
}
