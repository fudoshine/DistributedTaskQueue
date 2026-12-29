package redis

import (
	"context"
	"crypto/sha256"
	"distributed-queue/internal/execution"
	"distributed-queue/pkg/config"
	"encoding/json"
	"fmt"
	"time"

	redisclient "github.com/redis/go-redis/v9"
)

const (
	referenceReadinessTTL       = 30 * time.Second
	referenceReadinessKeyPrefix = "queue:reference-readiness:"
)

type ReferenceReadiness struct {
	rdb *redisclient.Client
}

func NewReferenceReadiness(cfg config.RedisConfig) *ReferenceReadiness {
	return &ReferenceReadiness{
		rdb: redisclient.NewClient(&redisclient.Options{
			Addr:                  cfg.Address,
			Password:              cfg.Password,
			DB:                    cfg.DB,
			Protocol:              2,
			ContextTimeoutEnabled: true,
		}),
	}
}

type ReferenceEntry struct {
	TaskType         string
	HandlerVersion   string
	RouteRevision    int
	CapabilityStream string
	ExecutionPool    string
}

func referenceReadinessKey(entry execution.CatalogEntry) (string, error) {
	opEntry := &ReferenceEntry{
		TaskType:         entry.TaskType,
		HandlerVersion:   entry.HandlerVersion,
		RouteRevision:    entry.RouteRevision,
		CapabilityStream: entry.CapabilityStream,
		ExecutionPool:    entry.ExecutionPool,
	}
	encoded, err := json.Marshal(opEntry)
	if err != nil {
		return "", fmt.Errorf("encode readiness route: %w", err)
	}
	digest := sha256.Sum256(encoded)
	key := fmt.Sprintf("%s%x", referenceReadinessKeyPrefix, digest)
	return key, nil
}

func (r *ReferenceReadiness) Report(ctx context.Context, entry execution.CatalogEntry) error {
	key, err := referenceReadinessKey(entry)
	if err != nil {
		return fmt.Errorf("Readiness key got %s: %w", key, err)
	}
	err = r.rdb.Set(ctx, key, "1", referenceReadinessTTL).Err()
	if err != nil {
		return fmt.Errorf("set reference readiness: %w", err)
	}
	return nil
}

func (r *ReferenceReadiness) Check(ctx context.Context, entry execution.CatalogEntry) error {
	key, err := referenceReadinessKey(entry)
	if err != nil {
		return fmt.Errorf("Readiness key got %s: %w", key, err)
	}
	count, err := r.rdb.Exists(ctx, key).Result()
	if err != nil {
		return fmt.Errorf("check reference readiness: %w", err)
	}
	if count == 0 {
		return fmt.Errorf("Route has no readiness evidence")
	}
	return nil
}

func (r *ReferenceReadiness) Close() error {
	return r.rdb.Close()
}
