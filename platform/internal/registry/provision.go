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
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const requestRouteRuntimeLua = `
if redis.call('EXISTS', KEYS[1]) == 1 then
  if redis.call('HGET', KEYS[1], 'agent_id') ~= ARGV[2] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
  local state = redis.call('HGET', KEYS[1], 'state')
  if not state or state == '' or state == 'Bound' then state = 'Active' end
  if state == 'Recovering' then state = 'Dormant' end
  if state == 'Lost' or state == 'Expired' then state = 'Released' end
  redis.call('HSET', KEYS[1], 'state', state)
  if state == 'Released' then return redis.error_reply('ROUTE_RELEASED') end
  if state == 'Dormant' then return redis.error_reply('ROUTE_DORMANT') end
  return redis.call('HGETALL', KEYS[1])
end
if redis.call('HGET', KEYS[2], 'serving_state') ~= 'Online' or redis.call('HGET', KEYS[2], 'runtime_state') ~= 'Running' then
  return redis.error_reply('AGENT_UNAVAILABLE')
end
if not redis.call('HGET', KEYS[2], ARGV[8]) then return redis.error_reply('AGENT_UNAVAILABLE') end
if not redis.call('SET', KEYS[3], ARGV[1], 'NX') then return redis.error_reply('RUNTIME_UNAVAILABLE') end
redis.call('HSET', KEYS[1], 'route_id', ARGV[1], 'agent_id', ARGV[2], 'revision_id', ARGV[3],
  'version', ARGV[4], 'runtime_id', ARGV[5], 'runtime_claim_key', KEYS[3], 'binding_version', '4',
  'state', 'Provisioning', 'binding_epoch', '1',
  'created_at', ARGV[6], 'last_seen_at', ARGV[6], 'expires_at', ARGV[7], 'absolute_expires_at', ARGV[9])
redis.call('ZADD', KEYS[4], ARGV[6], ARGV[1])
return redis.call('HGETALL', KEYS[1])
`

const acknowledgeRouteRuntimeLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then
  redis.call('ZREM', KEYS[2], ARGV[1])
  return 0
end
if redis.call('HGET', KEYS[1], 'runtime_id') ~= ARGV[2] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
`

const routeRuntimeClaimActiveLua = `
local current_route = redis.call('GET', KEYS[1])
if not current_route then return 0 end
if current_route ~= ARGV[1] then return 1 end
local state = redis.call('HGET', KEYS[2], 'state')
if not state or state == '' or state == 'Bound' then state = 'Active' end
if state == 'Recovering' then state = 'Dormant' end
if state == 'Lost' or state == 'Expired' then state = 'Released' end
local owns_runtime = redis.call('HGET', KEYS[2], 'runtime_id') == ARGV[2]
if redis.call('EXISTS', KEYS[2]) ~= 1 or
   redis.call('HGET', KEYS[2], 'route_id') ~= ARGV[1] or not owns_runtime then
  if redis.call('GET', KEYS[1]) == ARGV[1] then redis.call('DEL', KEYS[1]) end
  return 0
end
if state == 'Released' then return 0 end
return 1
`

// RequestRouteRuntime atomically reserves a unique Runtime ID and queues its creation.
func (s *RedisStore) RequestRouteRuntime(ctx context.Context, routeID, agentID, runtimeID string, now time.Time, policy RoutePolicy) (RouteRuntimeRequest, error) {
	if err := validateRoutePolicy(policy); err != nil {
		return RouteRuntimeRequest{}, err
	}
	routingKey, err := s.keys.agentRouting(agentID)
	if err != nil {
		return RouteRuntimeRequest{}, err
	}
	routing, err := s.client.HGetAll(ctx, routingKey).Result()
	if err != nil {
		return RouteRuntimeRequest{}, err
	}
	revision, err := s.selectRevision(ctx, agentID, routing)
	if err != nil {
		return RouteRuntimeRequest{}, err
	}
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return RouteRuntimeRequest{}, err
	}
	claimKey, err := s.keys.runtimeRouteClaim(runtimeID)
	if err != nil {
		return RouteRuntimeRequest{}, err
	}
	revisionField, err := s.keys.revisionField(revision.RevisionID)
	if err != nil {
		return RouteRuntimeRequest{}, err
	}
	nowMillis := now.UnixMilli()
	expiresAt := routeExpiry(nowMillis, nowMillis, policy)
	absoluteExpiresAt := nowMillis + policy.MaxLifetime.Milliseconds()
	result, err := redis.NewScript(requestRouteRuntimeLua).Run(ctx, s.client,
		[]string{routeKey, routingKey, claimKey, s.keys.pendingRouteRuntimes()},
		routeID, agentID, revision.RevisionID, revision.Version, runtimeID, nowMillis, expiresAt, revisionField, absoluteExpiresAt,
	).Result()
	if err != nil {
		return RouteRuntimeRequest{}, mapRouteError(err)
	}
	return routeRuntimeRequestFromResult(result)
}

// PendingRouteRuntimes returns live requests in creation order and removes stale queue members.
func (s *RedisStore) PendingRouteRuntimes(ctx context.Context, limit int64) ([]RouteRuntimeRequest, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("pending route Runtime limit must be positive")
	}
	queueKey := s.keys.pendingRouteRuntimes()
	routeIDs, err := s.client.ZRange(ctx, queueKey, 0, limit-1).Result()
	if err != nil {
		return nil, err
	}
	requests := make([]RouteRuntimeRequest, 0, len(routeIDs))
	var itemErrors []error
	for _, routeID := range routeIDs {
		routeKey, keyErr := s.keys.route(routeID)
		if keyErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("build pending route key %q: %w", routeID, keyErr))
			continue
		}
		fields, readErr := s.client.HGetAll(ctx, routeKey).Result()
		if readErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("read pending route %q: %w", routeID, readErr))
			continue
		}
		if len(fields) == 0 {
			if removeErr := s.client.ZRem(ctx, queueKey, routeID).Err(); removeErr != nil {
				itemErrors = append(itemErrors, fmt.Errorf("remove stale pending route %q: %w", routeID, removeErr))
			}
			continue
		}
		if fields["state"] != "Provisioning" {
			if removeErr := s.client.ZRem(ctx, queueKey, routeID).Err(); removeErr != nil {
				itemErrors = append(itemErrors, fmt.Errorf("remove completed pending route %q: %w", routeID, removeErr))
			}
			continue
		}
		request, decodeErr := routeRuntimeRequestFromFields(fields)
		if decodeErr != nil {
			itemErrors = append(itemErrors, fmt.Errorf("decode pending route %q: %w", routeID, decodeErr))
			continue
		}
		requests = append(requests, request)
	}
	return requests, errors.Join(itemErrors...)
}

// AcknowledgeRouteRuntime removes a request after its AgentRuntime exists.
func (s *RedisStore) AcknowledgeRouteRuntime(ctx context.Context, routeID, runtimeID string) error {
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return err
	}
	return mapRouteError(redis.NewScript(acknowledgeRouteRuntimeLua).Run(ctx, s.client,
		[]string{routeKey, s.keys.pendingRouteRuntimes()}, routeID, runtimeID).Err())
}

// RouteRuntimeClaimActive reports whether a route still owns the Runtime.
func (s *RedisStore) RouteRuntimeClaimActive(ctx context.Context, runtimeID string) (bool, error) {
	claimKey, err := s.keys.runtimeRouteClaim(runtimeID)
	if err != nil {
		return false, err
	}
	routeID, err := s.client.Get(ctx, claimKey).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return false, err
	}
	active, err := redis.NewScript(routeRuntimeClaimActiveLua).Run(
		ctx, s.client, []string{claimKey, routeKey}, routeID, runtimeID, time.Now().UnixMilli(),
	).Int()
	return active == 1, err
}

func routeRuntimeRequestFromResult(result any) (RouteRuntimeRequest, error) {
	binding, err := bindingFromResult(result)
	if err != nil {
		return RouteRuntimeRequest{}, err
	}
	values := result.([]any)
	fields := make(map[string]string, len(values)/2)
	for index := 0; index < len(values); index += 2 {
		fields[fmt.Sprint(values[index])] = fmt.Sprint(values[index+1])
	}
	expiresAt, err := strconv.ParseInt(fields["expires_at"], 10, 64)
	if err != nil {
		return RouteRuntimeRequest{}, fmt.Errorf("decode route expiry: %w", err)
	}
	return RouteRuntimeRequest{RouteID: binding.RouteID, AgentID: binding.AgentID, RevisionID: binding.RevisionID,
		Version: binding.Version, RuntimeID: binding.RuntimeID, CreatedAt: binding.CreatedAt, ExpiresAt: time.UnixMilli(expiresAt)}, nil
}

func routeRuntimeRequestFromFields(fields map[string]string) (RouteRuntimeRequest, error) {
	createdAt, err := strconv.ParseInt(fields["created_at"], 10, 64)
	if err != nil {
		return RouteRuntimeRequest{}, fmt.Errorf("decode route creation: %w", err)
	}
	expiresAt, err := strconv.ParseInt(fields["expires_at"], 10, 64)
	if err != nil {
		return RouteRuntimeRequest{}, fmt.Errorf("decode route expiry: %w", err)
	}
	return RouteRuntimeRequest{RouteID: fields["route_id"], AgentID: fields["agent_id"], RevisionID: fields["revision_id"],
		Version: fields["version"], RuntimeID: fields["runtime_id"], CreatedAt: time.UnixMilli(createdAt), ExpiresAt: time.UnixMilli(expiresAt)}, nil
}
