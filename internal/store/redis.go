// internal/store/redis.go
//
// Wraps go-redis and owns the Lua script loading lifecycle.
// All Redis interaction goes through this package — the lease logic
// in internal/lease never touches the Redis client directly.

package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/redis/go-redis/v9"
)

// RedisStore holds the Redis client and pre-loaded Lua script SHAs.
// We use EVALSHA (run by SHA) rather than EVAL (send full script each time)
// to reduce network payload. Redis caches the compiled script on first SCRIPT LOAD.
type RedisStore struct {
	client *redis.Client

	// SHAs returned by SCRIPT LOAD — stable until Redis restart.
	// On Redis restart, SHAs are gone; we reload on first NOSCRIPT error.
	shaCheckAndHold string
	shaCancel       string
	shaMarkSettled  string
}

// NewRedisStore connects to Redis and loads all Lua scripts.
func NewRedisStore(ctx context.Context, addr string) (*RedisStore, error) {
	client := redis.NewClient(&redis.Options{
		Addr: addr,
	})

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping: %w", err)
	}

	s := &RedisStore{client: client}
	if err := s.loadScripts(ctx); err != nil {
		return nil, fmt.Errorf("load lua scripts: %w", err)
	}

	return s, nil
}

// scriptsDir returns the absolute path to the scripts/ directory.
// Uses runtime.Caller so this works regardless of working directory.
func scriptsDir() string {
	_, thisFile, _, _ := runtime.Caller(0)
	// thisFile = .../internal/store/redis.go
	// scripts are at .../scripts/
	return filepath.Join(filepath.Dir(thisFile), "..", "..", "scripts")
}

func (s *RedisStore) loadScripts(ctx context.Context) error {
	dir := scriptsDir()
	scripts := map[string]*string{
		"check_and_hold.lua": &s.shaCheckAndHold,
		"cancel.lua":         &s.shaCancel,
		"mark_settled.lua":   &s.shaMarkSettled,
	}

	for filename, sha := range scripts {
		content, err := os.ReadFile(filepath.Join(dir, filename))
		if err != nil {
			return fmt.Errorf("read %s: %w", filename, err)
		}
		loaded, err := s.client.ScriptLoad(ctx, string(content)).Result()
		if err != nil {
			return fmt.Errorf("SCRIPT LOAD %s: %w", filename, err)
		}
		*sha = loaded
	}
	return nil
}

// evalSHA runs a preloaded script, reloading if Redis lost its script cache
// (e.g. after a restart). This makes the store resilient to Redis restarts
// without requiring a full service restart.
func (s *RedisStore) evalSHA(ctx context.Context, sha string, keys []string, args ...interface{}) (interface{}, error) {
	result, err := s.client.EvalSha(ctx, sha, keys, args...).Result()
	if err != nil && isNOSCRIPT(err) {
		// Redis dropped the script cache (restart). Reload all scripts and retry.
		if reloadErr := s.loadScripts(ctx); reloadErr != nil {
			return nil, fmt.Errorf("reload scripts after NOSCRIPT: %w", reloadErr)
		}
		result, err = s.client.EvalSha(ctx, sha, keys, args...).Result()
	}
	return result, err
}

func isNOSCRIPT(err error) bool {
	var redisErr redis.Error
	if errors.As(err, &redisErr) {
		return false // go-redis wraps differently; check string
	}
	return err != nil && len(err.Error()) > 8 && err.Error()[:8] == "NOSCRIPT"
}

// CheckAndHold atomically tries to acquire a hold on the key.
// Returns "acquired", "held", or "settled".
// ttlSeconds: how long the hold is valid before it auto-expires.
// holderID: caller identity; used in cancel safety check.
func (s *RedisStore) CheckAndHold(ctx context.Context, key string, ttlSeconds int, holderID string) (string, error) {
	result, err := s.evalSHA(ctx, s.shaCheckAndHold, []string{key}, ttlSeconds, holderID)
	if err != nil {
		return "", fmt.Errorf("check_and_hold script: %w", err)
	}
	str, ok := result.(string)
	if !ok {
		return "", fmt.Errorf("unexpected script return type: %T", result)
	}
	return str, nil
}

// Cancel atomically releases a hold, only if holderID matches the current holder.
// Returns "cancelled", "not_holder", "not_held", or "already_settled".
func (s *RedisStore) Cancel(ctx context.Context, key string, holderID string) (string, error) {
	result, err := s.evalSHA(ctx, s.shaCancel, []string{key}, holderID)
	if err != nil {
		return "", fmt.Errorf("cancel script: %w", err)
	}
	str, ok := result.(string)
	if !ok {
		return "", fmt.Errorf("unexpected script return type: %T", result)
	}
	return str, nil
}

// MarkSettled writes the settled marker to Redis AFTER Postgres has been written.
// See mark_settled.lua header and lease/service.go Settle() for ordering rationale.
// settledTTLSeconds: how long to cache the settled marker in Redis.
func (s *RedisStore) MarkSettled(ctx context.Context, key string, holderID string, resultJSON string, settledTTLSeconds int) (string, error) {
	result, err := s.evalSHA(ctx, s.shaMarkSettled, []string{key}, holderID, resultJSON, settledTTLSeconds)
	if err != nil {
		return "", fmt.Errorf("mark_settled script: %w", err)
	}
	str, ok := result.(string)
	if !ok {
		return "", fmt.Errorf("unexpected script return type: %T", result)
	}
	return str, nil
}

// GetSettledFromRedis returns the cached result for a settled key, or ("", nil)
// if not in Redis (caller should fall through to Postgres).
func (s *RedisStore) GetSettledFromRedis(ctx context.Context, key string) (string, error) {
	settledKey := key + ":settled"
	val, err := s.client.Get(ctx, settledKey).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil // not in cache; caller checks Postgres
	}
	if err != nil {
		return "", fmt.Errorf("GET settled key: %w", err)
	}
	return val, nil
}

// IsHeld returns true if the hold key currently exists (hold is active).
func (s *RedisStore) IsHeld(ctx context.Context, key string) (bool, error) {
	n, err := s.client.Exists(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("EXISTS hold key: %w", err)
	}
	return n > 0, nil
}

// Client exposes the underlying client for tests that need direct inspection.
func (s *RedisStore) Client() *redis.Client {
	return s.client
}
