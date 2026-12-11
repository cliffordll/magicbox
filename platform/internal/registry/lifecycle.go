/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package registry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const requestRouteDormantLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then return redis.error_reply('ROUTE_RELEASED') end
if redis.call('HGET', KEYS[1], 'runtime_id') ~= ARGV[2] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
local state = redis.call('HGET', KEYS[1], 'state')
if not state or state == '' or state == 'Bound' then state = 'Active' end
if state == 'Recovering' then state = 'Dormant' end
if state == 'Lost' or state == 'Expired' then state = 'Released' end
if state == 'Released' then
  redis.call('HSET', KEYS[1], 'state', state)
  return redis.error_reply('ROUTE_RELEASED')
end
if state == 'Provisioning' then return redis.error_reply('ROUTE_PROVISIONING') end
redis.call('HSET', KEYS[1], 'state', 'Dormant', 'dormant_at', ARGV[3])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
return redis.call('HGETALL', KEYS[1])
`

// RequestRouteDormant atomically marks a Route non-routable while retaining its Runtime claim.
func (s *RedisStore) RequestRouteDormant(
	ctx context.Context, routeID, runtimeID string, now time.Time,
) (RouteBinding, error) {
	runtimeID, err := s.routeRuntimeID(ctx, routeID, runtimeID)
	if err != nil {
		return RouteBinding{}, err
	}
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return RouteBinding{}, err
	}
	result, err := redis.NewScript(requestRouteDormantLua).Run(ctx, s.client,
		[]string{routeKey, s.keys.pendingDormantRoutes()},
		routeID, runtimeID, now.UnixMilli()).Result()
	if err != nil {
		return RouteBinding{}, mapRouteError(err)
	}
	return bindingFromResult(result)
}

// RequestRouteWake queues the original Runtime identity for access recovery without starting it.
func (s *RedisStore) RequestRouteWake(
	ctx context.Context, routeID, runtimeID string, now time.Time,
) (RouteBinding, error) {
	runtimeID, err := s.routeRuntimeID(ctx, routeID, runtimeID)
	if err != nil {
		return RouteBinding{}, err
	}
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return RouteBinding{}, err
	}
	result, err := redis.NewScript(requestRouteWakeLua).Run(ctx, s.client,
		[]string{routeKey, s.keys.pendingWakeRoutes()},
		routeID, runtimeID, now.UnixMilli()).Result()
	if err != nil {
		return RouteBinding{}, mapRouteError(err)
	}
	return bindingFromResult(result)
}

// ActivateRoute makes a Dormant Route routable after its original Runtime is explicitly running and ready.
func (s *RedisStore) ActivateRoute(
	ctx context.Context, routeID, runtimeID string, now time.Time,
) (RouteBinding, error) {
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return RouteBinding{}, err
	}
	result, err := redis.NewScript(activateRouteLua).Run(ctx, s.client,
		[]string{routeKey, s.keys.pendingWakeRoutes(), s.keys.pendingDormantRoutes()},
		routeID, runtimeID, now.UnixMilli()).Result()
	if err != nil {
		return RouteBinding{}, mapRouteError(err)
	}
	return bindingFromResult(result)
}

// ReleaseRoute retains the Runtime claim as a quarantine and keeps a Released tombstone.
func (s *RedisStore) ReleaseRoute(
	ctx context.Context, routeID, actor string, now time.Time,
) (RouteBinding, error) {
	runtimeID, err := s.routeRuntimeID(ctx, routeID, "")
	if err != nil {
		return RouteBinding{}, err
	}
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return RouteBinding{}, err
	}
	claimKey, err := s.keys.runtimeRouteClaim(runtimeID)
	if err != nil {
		return RouteBinding{}, err
	}
	if actor == "" {
		actor = "platform-controller"
	}
	result, err := redis.NewScript(releaseRouteLua).Run(ctx, s.client,
		[]string{routeKey, claimKey, s.keys.pendingDormantRoutes(), s.keys.pendingWakeRoutes(), s.keys.pendingReleasedRoutes()},
		routeID, runtimeID, now.UnixMilli(), actor).Result()
	if err != nil {
		return RouteBinding{}, mapRouteError(err)
	}
	return bindingFromResult(result)
}

// ReleaseAgentRoutes releases every persistent Route owned by one frozen Agent.
// Full Agent deletion is rare, so SCAN avoids maintaining another mutable route index.
func (s *RedisStore) ReleaseAgentRoutes(
	ctx context.Context, agentID, actor string, now time.Time,
) (int, error) {
	var cursor uint64
	released := 0
	for {
		keys, next, err := s.client.Scan(ctx, cursor, s.keys.prefix+"route:*", 100).Result()
		if err != nil {
			return released, err
		}
		for _, key := range keys {
			fields, err := s.client.HGetAll(ctx, key).Result()
			if err != nil {
				return released, err
			}
			if fields["agent_id"] != agentID {
				continue
			}
			binding, err := routeBindingFromFields(fields)
			if err != nil {
				return released, err
			}
			if binding.State == RouteStateReleased {
				continue
			}
			if _, err := s.releaseAgentRoute(ctx, binding, agentID, actor, now); err != nil && !errors.Is(err, ErrRouteReleased) {
				return released, err
			}
			released++
		}
		cursor = next
		if cursor == 0 {
			return released, nil
		}
	}
}

func (s *RedisStore) releaseAgentRoute(
	ctx context.Context, binding RouteBinding, agentID, actor string, now time.Time,
) (RouteBinding, error) {
	routeKey, err := s.keys.route(binding.RouteID)
	if err != nil {
		return RouteBinding{}, err
	}
	if actor == "" {
		actor = "platform-controller"
	}
	result, err := redis.NewScript(releaseAgentRouteLua).Run(ctx, s.client,
		[]string{routeKey, s.keys.pendingDormantRoutes(), s.keys.pendingWakeRoutes(), s.keys.pendingReleasedRoutes()},
		binding.RouteID, agentID, binding.RuntimeID, now.UnixMilli(), actor).Result()
	if err != nil {
		return RouteBinding{}, mapRouteError(err)
	}
	return bindingFromResult(result)
}

// ReleaseRuntimeRoute releases the Route, if any, that owns a Runtime being explicitly deleted.
func (s *RedisStore) ReleaseRuntimeRoute(
	ctx context.Context, runtimeID, actor string, now time.Time,
) (RouteBinding, bool, error) {
	claimKey, err := s.keys.runtimeRouteClaim(runtimeID)
	if err != nil {
		return RouteBinding{}, false, err
	}
	routeID, err := s.client.Get(ctx, claimKey).Result()
	if errors.Is(err, redis.Nil) {
		return RouteBinding{}, false, nil
	}
	if err != nil {
		return RouteBinding{}, false, err
	}
	binding, err := s.GetRoute(ctx, routeID)
	if err != nil {
		return RouteBinding{}, false, err
	}
	if binding.State != RouteStateReleased {
		binding, err = s.ReleaseRoute(ctx, routeID, actor, now)
		if err != nil {
			return RouteBinding{}, false, err
		}
	}
	if err := s.client.Del(ctx, claimKey).Err(); err != nil {
		return RouteBinding{}, false, err
	}
	return binding, true, nil
}

// GetRoute returns the persistent current Route lifecycle record.
func (s *RedisStore) GetRoute(ctx context.Context, routeID string) (RouteBinding, error) {
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return RouteBinding{}, err
	}
	fields, err := s.client.HGetAll(ctx, routeKey).Result()
	if err != nil {
		return RouteBinding{}, err
	}
	if len(fields) == 0 {
		return RouteBinding{}, ErrRouteReleased
	}
	return routeBindingFromFields(fields)
}

// GetRuntimeRoute returns the persistent Route claim for one Runtime.
func (s *RedisStore) GetRuntimeRoute(
	ctx context.Context, runtimeID string,
) (RouteBinding, bool, error) {
	claimKey, err := s.keys.runtimeRouteClaim(runtimeID)
	if err != nil {
		return RouteBinding{}, false, err
	}
	routeID, err := s.client.Get(ctx, claimKey).Result()
	if errors.Is(err, redis.Nil) {
		return RouteBinding{}, false, nil
	}
	if err != nil {
		return RouteBinding{}, false, err
	}
	binding, err := s.GetRoute(ctx, routeID)
	return binding, err == nil, err
}

// PendingDormantRoutes returns Routes whose retained Runtime must be stopped.
func (s *RedisStore) PendingDormantRoutes(ctx context.Context, limit int64) ([]RouteBinding, error) {
	return s.pendingLifecycleRoutes(ctx, s.keys.pendingDormantRoutes(), RouteStateDormant, limit)
}

// PendingWakeRoutes returns Dormant Routes whose original Runtime must be started.
func (s *RedisStore) PendingWakeRoutes(ctx context.Context, limit int64) ([]RouteBinding, error) {
	return s.pendingLifecycleRoutes(ctx, s.keys.pendingWakeRoutes(), RouteStateDormant, limit)
}

// PendingReleasedRoutes returns explicitly released Routes whose Runtime must be reset.
func (s *RedisStore) PendingReleasedRoutes(ctx context.Context, limit int64) ([]RouteBinding, error) {
	return s.pendingLifecycleRoutes(ctx, s.keys.pendingReleasedRoutes(), RouteStateReleased, limit)
}

// AcknowledgeRouteDormant removes the stop action after Runtime status is Stopped.
func (s *RedisStore) AcknowledgeRouteDormant(ctx context.Context, routeID, runtimeID string) error {
	if _, err := s.routeRuntimeID(ctx, routeID, runtimeID); err != nil {
		return err
	}
	return s.client.ZRem(ctx, s.keys.pendingDormantRoutes(), routeID).Err()
}

// AcknowledgeRouteRelease removes the reset action after Manager reset completes.
func (s *RedisStore) AcknowledgeRouteRelease(ctx context.Context, routeID, runtimeID string) error {
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return err
	}
	fields, err := s.client.HGetAll(ctx, routeKey).Result()
	if err != nil {
		return err
	}
	if len(fields) == 0 {
		return ErrRouteReleased
	}
	if fields["runtime_id"] != runtimeID || normalizeRouteState(fields["state"]) != RouteStateReleased {
		return ErrRouteIdentityConflict
	}
	return s.client.ZRem(ctx, s.keys.pendingReleasedRoutes(), routeID).Err()
}

// MarkIdleRoutes atomically transitions up to limit idle Active Routes to Dormant.
func (s *RedisStore) MarkIdleRoutes(
	ctx context.Context, now time.Time, idleTimeout time.Duration, limit int64,
) (int, error) {
	if idleTimeout <= 0 || limit <= 0 {
		return 0, fmt.Errorf("idle timeout and route scan limit must be positive")
	}
	var cursor uint64
	marked := 0
	for {
		keys, next, err := s.client.Scan(ctx, cursor, s.keys.prefix+"route:*", limit).Result()
		if err != nil {
			return marked, err
		}
		for _, routeKey := range keys {
			if int64(marked) >= limit {
				return marked, nil
			}
			changed, err := redis.NewScript(markIdleRouteLua).Run(ctx, s.client,
				[]string{routeKey, s.keys.pendingDormantRoutes()},
				now.UnixMilli(), now.Add(-idleTimeout).UnixMilli()).Int()
			if err != nil {
				return marked, err
			}
			marked += changed
		}
		cursor = next
		if cursor == 0 {
			return marked, nil
		}
	}
}

func (s *RedisStore) pendingLifecycleRoutes(
	ctx context.Context, queueKey string, state RouteState, limit int64,
) ([]RouteBinding, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("pending Route lifecycle limit must be positive")
	}
	routeIDs, err := s.client.ZRange(ctx, queueKey, 0, limit-1).Result()
	if err != nil {
		return nil, err
	}
	bindings := make([]RouteBinding, 0, len(routeIDs))
	var itemErrors []error
	for _, routeID := range routeIDs {
		routeKey, keyErr := s.keys.route(routeID)
		if keyErr != nil {
			itemErrors = append(itemErrors, keyErr)
			continue
		}
		fields, readErr := s.client.HGetAll(ctx, routeKey).Result()
		if readErr != nil {
			itemErrors = append(itemErrors, readErr)
			continue
		}
		if len(fields) == 0 || normalizeRouteState(fields["state"]) != state {
			if removeErr := s.client.ZRem(ctx, queueKey, routeID).Err(); removeErr != nil {
				itemErrors = append(itemErrors, removeErr)
			}
			continue
		}
		binding, decodeErr := routeBindingFromFields(fields)
		if decodeErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("decode lifecycle Route %q: %w", routeID, decodeErr))
			continue
		}
		bindings = append(bindings, binding)
	}
	return bindings, errors.Join(itemErrors...)
}

func (s *RedisStore) routeRuntimeID(ctx context.Context, routeID, expected string) (string, error) {
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return "", err
	}
	fields, err := s.client.HGetAll(ctx, routeKey).Result()
	if err != nil {
		return "", err
	}
	if len(fields) == 0 {
		return "", ErrRouteReleased
	}
	runtimeID := fields["runtime_id"]
	if runtimeID == "" || expected != "" && expected != runtimeID {
		return "", ErrRouteIdentityConflict
	}
	return runtimeID, nil
}

func normalizeRouteState(value string) RouteState {
	switch RouteState(value) {
	case "", "Bound", RouteStateActive:
		return RouteStateActive
	case "Recovering", RouteStateDormant:
		return RouteStateDormant
	case "Lost", "Expired", RouteStateReleased:
		return RouteStateReleased
	default:
		return RouteState(value)
	}
}

const requestRouteWakeLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then return redis.error_reply('ROUTE_RELEASED') end
if redis.call('HGET', KEYS[1], 'runtime_id') ~= ARGV[2] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
local state = redis.call('HGET', KEYS[1], 'state')
if not state or state == '' or state == 'Bound' then state = 'Active' end
if state == 'Recovering' then state = 'Dormant' end
if state == 'Lost' or state == 'Expired' then state = 'Released' end
redis.call('HSET', KEYS[1], 'state', state)
if state == 'Released' then return redis.error_reply('ROUTE_RELEASED') end
if state == 'Provisioning' then return redis.error_reply('ROUTE_PROVISIONING') end
if state == 'Dormant' then redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1]) end
return redis.call('HGETALL', KEYS[1])
`

const activateRouteLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then return redis.error_reply('ROUTE_RELEASED') end
if redis.call('HGET', KEYS[1], 'runtime_id') ~= ARGV[2] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
local state = redis.call('HGET', KEYS[1], 'state')
if state == 'Released' or state == 'Lost' or state == 'Expired' then return redis.error_reply('ROUTE_RELEASED') end
redis.call('HSET', KEYS[1], 'state', 'Active', 'last_seen_at', ARGV[3], 'route_reactivated_at', ARGV[3])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return redis.call('HGETALL', KEYS[1])
`

const releaseRouteLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then return redis.error_reply('ROUTE_RELEASED') end
if redis.call('HGET', KEYS[1], 'runtime_id') ~= ARGV[2] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
if redis.call('GET', KEYS[2]) ~= ARGV[1] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
redis.call('HSET', KEYS[1], 'state', 'Released', 'released_at', ARGV[3], 'released_by', ARGV[4])
redis.call('HDEL', KEYS[1], 'recovery_runtime_id', 'recovery_started_at', 'recovery_attempt_started_at')
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
redis.call('ZADD', KEYS[5], ARGV[3], ARGV[1])
return redis.call('HGETALL', KEYS[1])
`

// Full Agent deletion already owns every matching Route. A stale or missing
// Runtime claim must not block deletion, and a claim owned by another Route
// must remain untouched.
const releaseAgentRouteLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then return redis.error_reply('ROUTE_RELEASED') end
if redis.call('HGET', KEYS[1], 'route_id') ~= ARGV[1] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
if redis.call('HGET', KEYS[1], 'agent_id') ~= ARGV[2] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
if redis.call('HGET', KEYS[1], 'runtime_id') ~= ARGV[3] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
redis.call('HSET', KEYS[1], 'state', 'Released', 'released_at', ARGV[4], 'released_by', ARGV[5])
redis.call('HDEL', KEYS[1], 'recovery_runtime_id', 'recovery_started_at', 'recovery_attempt_started_at')
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('ZADD', KEYS[4], ARGV[4], ARGV[1])
return redis.call('HGETALL', KEYS[1])
`

const markIdleRouteLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then return 0 end
local state = redis.call('HGET', KEYS[1], 'state')
if not state or state == '' or state == 'Bound' then state = 'Active' end
if state ~= 'Active' then return 0 end
local last_seen = tonumber(redis.call('HGET', KEYS[1], 'last_seen_at')) or 0
if last_seen > tonumber(ARGV[2]) then
  if state ~= redis.call('HGET', KEYS[1], 'state') then redis.call('HSET', KEYS[1], 'state', state) end
  return 0
end
redis.call('HSET', KEYS[1], 'state', 'Dormant', 'dormant_at', ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[1], redis.call('HGET', KEYS[1], 'route_id'))
return 1
`
