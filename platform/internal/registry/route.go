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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	// ErrRouteDormant means the original Runtime is being stopped or restarted.
	ErrRouteDormant = errors.New("route dormant")
	// ErrRouteReleased means a Route was explicitly released or does not exist.
	ErrRouteReleased = errors.New("route released")
	// Deprecated lifecycle aliases preserve source compatibility for old callers.
	ErrRouteExpired = ErrRouteReleased
	// ErrRouteIdentityConflict means a route belongs to another Agent or Revision.
	ErrRouteIdentityConflict = errors.New("route identity conflict")
	// ErrAgentUnavailable means an Agent cannot accept a new route.
	ErrAgentUnavailable = errors.New("agent unavailable")
	// ErrAgentOffline means an Agent is intentionally not accepting traffic.
	ErrAgentOffline = errors.New("agent offline")
	// ErrAgentNotFound means neither an Agent ID nor slug is registered.
	ErrAgentNotFound = errors.New("agent not found")
	// ErrAgentIdentifierConflict means an Agent ID or slug is owned by another Agent.
	ErrAgentIdentifierConflict = errors.New("agent identifier conflict")
	// ErrRuntimeUnavailable means no routable Runtime can serve the route.
	ErrRuntimeUnavailable = errors.New("runtime unavailable")
	// ErrRouteRequired means this Agent uses exclusive route allocation.
	ErrRouteRequired = errors.New("exclusive Agent requires a route")
	// ErrRouteProvisioning means an exclusive Runtime is still being created.
	ErrRouteProvisioning = errors.New("route Runtime provisioning")
	ErrRouteRecovering   = ErrRouteDormant
	ErrRouteLost         = ErrRouteReleased
)

// ResolveAgentRuntime selects one Ready pool Runtime for an Agent configured in shared mode.
// It intentionally creates no Route binding and no exclusive Runtime claim.
func (s *RedisStore) ResolveAgentRuntime(ctx context.Context, agentID string) (RuntimeRecord, error) {
	routingKey, err := s.keys.agentRouting(agentID)
	if err != nil {
		return RuntimeRecord{}, err
	}
	routing, err := s.client.HGetAll(ctx, routingKey).Result()
	if err != nil {
		return RuntimeRecord{}, err
	}
	mode := routing["runtime_allocation_mode"]
	if mode == "" {
		mode = agentAllocationShared
	}
	if mode != agentAllocationShared {
		return RuntimeRecord{}, ErrRouteRequired
	}
	revision, err := s.selectRevision(ctx, agentID, routing)
	if err != nil {
		return RuntimeRecord{}, err
	}
	candidatesKey, err := s.keys.revisionRuntimes(agentID, revision.RevisionID)
	if err != nil {
		return RuntimeRecord{}, err
	}
	candidates, err := s.client.SMembers(ctx, candidatesKey).Result()
	if err != nil {
		return RuntimeRecord{}, err
	}
	if len(candidates) == 0 {
		return RuntimeRecord{}, ErrRuntimeUnavailable
	}
	slices.Sort(candidates)
	sequenceKey, err := s.keys.revisionRuntimeSequence(agentID, revision.RevisionID)
	if err != nil {
		return RuntimeRecord{}, err
	}
	sequence, err := s.client.Incr(ctx, sequenceKey).Result()
	if err != nil {
		return RuntimeRecord{}, err
	}
	start := int((sequence - 1) % int64(len(candidates)))
	for offset := range candidates {
		candidate := candidates[(start+offset)%len(candidates)]
		claimKey, claimErr := s.keys.runtimeRouteClaim(candidate)
		if claimErr != nil {
			return RuntimeRecord{}, claimErr
		}
		claimed, claimErr := s.client.Exists(ctx, claimKey).Result()
		if claimErr != nil {
			return RuntimeRecord{}, claimErr
		}
		if claimed != 0 {
			continue
		}
		resolved, resolveErr := s.ResolveRuntime(ctx, agentID, candidate)
		if resolveErr != nil {
			if errors.Is(resolveErr, ErrRuntimeUnavailable) {
				continue
			}
			return RuntimeRecord{}, resolveErr
		}
		if resolved.RevisionID == revision.RevisionID && resolved.AllocationMode == runtimeAllocationPool {
			claimed, claimErr = s.client.Exists(ctx, claimKey).Result()
			if claimErr != nil {
				return RuntimeRecord{}, claimErr
			}
			if claimed != 0 {
				continue
			}
			return resolved, nil
		}
	}
	return RuntimeRecord{}, ErrRuntimeUnavailable
}

const bindRouteLua = `
if redis.call('EXISTS', KEYS[1]) == 1 then
  local existing_agent = redis.call('HGET', KEYS[1], 'agent_id')
  if existing_agent ~= ARGV[2] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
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
if not redis.call('HGET', KEYS[2], ARGV[9]) then return redis.error_reply('AGENT_UNAVAILABLE') end
if redis.call('SISMEMBER', KEYS[3], ARGV[5]) ~= 1 then return redis.error_reply('RUNTIME_UNAVAILABLE') end
if redis.call('HGET', KEYS[4], 'agent_id') ~= ARGV[2] or redis.call('HGET', KEYS[4], 'revision_id') ~= ARGV[3] then
  return redis.error_reply('RUNTIME_UNAVAILABLE')
end
local allocation_mode = redis.call('HGET', KEYS[4], 'allocation_mode')
if allocation_mode and allocation_mode ~= '' and allocation_mode ~= 'Pool' then
  return redis.error_reply('RUNTIME_UNAVAILABLE')
end
if redis.call('GET', KEYS[5]) ~= 'Running' or not redis.call('GET', KEYS[6]) then
  return redis.error_reply('RUNTIME_UNAVAILABLE')
end
if not redis.call('SET', KEYS[7], ARGV[1], 'NX') then
  return redis.error_reply('RUNTIME_UNAVAILABLE')
end
redis.call('HSET', KEYS[1], 'route_id', ARGV[1], 'agent_id', ARGV[2], 'revision_id', ARGV[3],
  'version', ARGV[4], 'runtime_id', ARGV[5], 'runtime_claim_key', KEYS[7], 'binding_version', '4',
  'state', 'Active', 'binding_epoch', '1',
  'created_at', ARGV[6], 'last_seen_at', ARGV[6], 'expires_at', ARGV[8], 'absolute_expires_at', ARGV[10])
return redis.call('HGETALL', KEYS[1])
`

const resolveRouteLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then return redis.error_reply('ROUTE_RELEASED') end
if redis.call('HGET', KEYS[1], 'agent_id') ~= ARGV[1] then return redis.error_reply('ROUTE_IDENTITY_CONFLICT') end
if redis.call('HGET', KEYS[9], 'serving_state') ~= 'Online' then return redis.error_reply('AGENT_OFFLINE') end
if redis.call('HGET', KEYS[9], 'runtime_state') ~= 'Running' then return redis.error_reply('AGENT_UNAVAILABLE') end
local route_state = redis.call('HGET', KEYS[1], 'state')
if not route_state or route_state == '' or route_state == 'Bound' then route_state = 'Active' end
if route_state == 'Recovering' then route_state = 'Dormant' end
if route_state == 'Lost' or route_state == 'Expired' then route_state = 'Released' end
redis.call('HSET', KEYS[1], 'state', route_state)
if route_state == 'Released' then return redis.error_reply('ROUTE_RELEASED') end
if route_state == 'Dormant' then
  redis.call('ZADD', KEYS[8], ARGV[2], redis.call('HGET', KEYS[1], 'route_id'))
  return redis.error_reply('ROUTE_DORMANT')
end
local claim_key = redis.call('HGET', KEYS[1], 'runtime_claim_key')
if not claim_key or redis.call('GET', claim_key) ~= redis.call('HGET', KEYS[1], 'route_id') then
  redis.call('HSET', KEYS[1], 'state', 'Dormant', 'dormant_at', ARGV[2])
  redis.call('ZADD', KEYS[7], ARGV[2], redis.call('HGET', KEYS[1], 'route_id'))
  redis.call('ZADD', KEYS[8], ARGV[2], redis.call('HGET', KEYS[1], 'route_id'))
  return redis.error_reply('ROUTE_DORMANT')
end
if route_state == 'Provisioning' then
  if redis.call('HGET', KEYS[2], 'agent_id') ~= ARGV[1] or redis.call('HGET', KEYS[2], 'revision_id') ~= redis.call('HGET', KEYS[1], 'revision_id') then
    return redis.error_reply('ROUTE_PROVISIONING')
  end
  if redis.call('GET', KEYS[3]) ~= 'Running' or not redis.call('GET', KEYS[4]) then
    return redis.error_reply('ROUTE_PROVISIONING')
  end
  redis.call('HSET', KEYS[1], 'state', 'Active')
end
local last_seen = tonumber(redis.call('HGET', KEYS[1], 'last_seen_at')) or tonumber(ARGV[2])
if tonumber(ARGV[2]) - last_seen >= tonumber(ARGV[3]) then
  redis.call('HSET', KEYS[1], 'state', 'Dormant', 'dormant_at', ARGV[2])
  redis.call('ZADD', KEYS[7], ARGV[2], redis.call('HGET', KEYS[1], 'route_id'))
  redis.call('ZADD', KEYS[8], ARGV[2], redis.call('HGET', KEYS[1], 'route_id'))
  return redis.error_reply('ROUTE_DORMANT')
end
if redis.call('GET', KEYS[3]) ~= 'Running' or not redis.call('GET', KEYS[4]) then
  redis.call('HSET', KEYS[1], 'state', 'Dormant', 'dormant_at', ARGV[2])
  redis.call('ZADD', KEYS[7], ARGV[2], redis.call('HGET', KEYS[1], 'route_id'))
  redis.call('ZADD', KEYS[8], ARGV[2], redis.call('HGET', KEYS[1], 'route_id'))
  return redis.error_reply('ROUTE_DORMANT')
end
return redis.call('HGETALL', KEYS[1])
`

const renewRouteLua = `
if redis.call('EXISTS', KEYS[1]) ~= 1 then return redis.error_reply('ROUTE_RELEASED') end
if redis.call('HGET', KEYS[1], 'agent_id') ~= ARGV[1] or redis.call('HGET', KEYS[1], 'revision_id') ~= ARGV[2] then
  return redis.error_reply('ROUTE_IDENTITY_CONFLICT')
end
local route_state = redis.call('HGET', KEYS[1], 'state')
if not route_state or route_state == '' or route_state == 'Bound' then route_state = 'Active' end
if route_state == 'Recovering' then route_state = 'Dormant' end
if route_state == 'Lost' or route_state == 'Expired' then route_state = 'Released' end
redis.call('HSET', KEYS[1], 'state', route_state)
if route_state == 'Dormant' then return redis.error_reply('ROUTE_DORMANT') end
if route_state == 'Released' then return redis.error_reply('ROUTE_RELEASED') end
if route_state == 'Provisioning' then return redis.error_reply('ROUTE_PROVISIONING') end
local claim_key = redis.call('HGET', KEYS[1], 'runtime_claim_key')
if not claim_key or redis.call('GET', claim_key) ~= redis.call('HGET', KEYS[1], 'route_id') then
  return redis.error_reply('RUNTIME_UNAVAILABLE')
end
redis.call('HSET', KEYS[1], 'last_seen_at', ARGV[3])
return ARGV[3]
`

// BindRoute chooses shared weighted/round-robin candidates and atomically creates the sticky binding.
func (s *RedisStore) BindRoute(ctx context.Context, routeID, agentID string, now time.Time, policy RoutePolicy) (RouteBinding, error) {
	if err := validateRoutePolicy(policy); err != nil {
		return RouteBinding{}, err
	}
	routingKey, err := s.keys.agentRouting(agentID)
	if err != nil {
		return RouteBinding{}, err
	}
	routing, err := s.client.HGetAll(ctx, routingKey).Result()
	if err != nil {
		return RouteBinding{}, err
	}
	revision, err := s.selectRevision(ctx, agentID, routing)
	if err != nil {
		return RouteBinding{}, err
	}
	candidatesKey, err := s.keys.revisionRuntimes(agentID, revision.RevisionID)
	if err != nil {
		return RouteBinding{}, err
	}
	candidates, err := s.client.SMembers(ctx, candidatesKey).Result()
	if err != nil {
		return RouteBinding{}, err
	}
	if len(candidates) == 0 {
		return RouteBinding{}, ErrRuntimeUnavailable
	}
	slices.Sort(candidates)
	sequenceKey, err := s.keys.revisionRuntimeSequence(agentID, revision.RevisionID)
	if err != nil {
		return RouteBinding{}, err
	}
	sequence, err := s.client.Incr(ctx, sequenceKey).Result()
	if err != nil {
		return RouteBinding{}, err
	}
	start := int((sequence - 1) % int64(len(candidates)))
	for offset := range candidates {
		binding, bindErr := s.tryBindRoute(ctx, routeID, agentID, revision, candidates[(start+offset)%len(candidates)], now, policy, routingKey, candidatesKey)
		if bindErr == nil {
			return binding, nil
		}
		if !errors.Is(bindErr, ErrRuntimeUnavailable) {
			return RouteBinding{}, bindErr
		}
	}
	return RouteBinding{}, ErrRuntimeUnavailable
}

func (s *RedisStore) selectRevision(ctx context.Context, agentID string, routing map[string]string) (RevisionRoute, error) {
	if routing["serving_state"] != agentServingOnline {
		return RevisionRoute{}, ErrAgentOffline
	}
	if routing["runtime_state"] != runtimeStateRunning {
		return RevisionRoute{}, ErrAgentUnavailable
	}
	var revisions []RevisionRoute
	if err := json.Unmarshal([]byte(routing["revisions"]), &revisions); err != nil {
		return RevisionRoute{}, fmt.Errorf("decode Agent routing intent: %w", err)
	}
	eligible := revisions[:0]
	var total int64
	for _, revision := range revisions {
		if revision.Lifecycle == revisionLifecyclePublished && revision.TrafficWeight > 0 {
			eligible = append(eligible, revision)
			total += int64(revision.TrafficWeight)
		}
	}
	if total == 0 {
		return RevisionRoute{}, ErrAgentUnavailable
	}
	slices.SortFunc(eligible, func(left, right RevisionRoute) int {
		return strings.Compare(left.RevisionID, right.RevisionID)
	})
	sequenceKey, err := s.keys.agentRevisionSequence(agentID)
	if err != nil {
		return RevisionRoute{}, err
	}
	sequence, err := s.client.Incr(ctx, sequenceKey).Result()
	if err != nil {
		return RevisionRoute{}, err
	}
	position := (sequence - 1) % total
	for _, revision := range eligible {
		if position < int64(revision.TrafficWeight) {
			return revision, nil
		}
		position -= int64(revision.TrafficWeight)
	}
	return RevisionRoute{}, ErrAgentUnavailable
}

func (s *RedisStore) tryBindRoute(ctx context.Context, routeID, agentID string, revision RevisionRoute, runtimeID string, now time.Time, policy RoutePolicy, routingKey, candidatesKey string) (RouteBinding, error) {
	routeKey, err := s.keys.route(routeID)
	if err != nil {
		return RouteBinding{}, err
	}
	identityKey, err := s.keys.runtime(runtimeID, "identity")
	if err != nil {
		return RouteBinding{}, err
	}
	stateKey, err := s.keys.runtime(runtimeID, "state")
	if err != nil {
		return RouteBinding{}, err
	}
	endpointKey, err := s.keys.runtime(runtimeID, "endpoint")
	if err != nil {
		return RouteBinding{}, err
	}
	revisionField, err := s.keys.revisionField(revision.RevisionID)
	if err != nil {
		return RouteBinding{}, err
	}
	nowMillis := now.UnixMilli()
	expiresAt := routeExpiry(nowMillis, nowMillis, policy)
	absoluteExpiresAt := nowMillis + policy.MaxLifetime.Milliseconds()
	claimKey, err := s.keys.runtimeRouteClaim(runtimeID)
	if err != nil {
		return RouteBinding{}, err
	}
	result, err := redis.NewScript(bindRouteLua).Run(ctx, s.client, []string{routeKey, routingKey, candidatesKey, identityKey, stateKey, endpointKey, claimKey}, routeID, agentID, revision.RevisionID, revision.Version, runtimeID, nowMillis, nowMillis, expiresAt, revisionField, absoluteExpiresAt).Result()
	if err != nil {
		return RouteBinding{}, mapRouteError(err)
	}
	binding, err := bindingFromResult(result)
	if err != nil {
		return RouteBinding{}, err
	}
	if binding.State == RouteStateDormant {
		return binding, ErrRouteDormant
	}
	if binding.State == RouteStateReleased {
		return binding, ErrRouteReleased
	}
	return s.attachRuntimeEndpoint(ctx, binding)
}

// ResolveRoute atomically checks identity and requests wake-up for a Dormant original Runtime.
func (s *RedisStore) ResolveRoute(ctx context.Context, routeID, agentID string, now time.Time, policy RoutePolicy) (RouteBinding, error) {
	if err := validateRoutePolicy(policy); err != nil {
		return RouteBinding{}, err
	}
	key, err := s.keys.route(routeID)
	if err != nil {
		return RouteBinding{}, err
	}
	fields, err := s.client.HGetAll(ctx, key).Result()
	if err != nil {
		return RouteBinding{}, err
	}
	if len(fields) == 0 {
		return RouteBinding{}, ErrRouteReleased
	}
	identityKey, err := s.keys.runtime(fields["runtime_id"], "identity")
	if err != nil {
		return RouteBinding{}, err
	}
	stateKey, _ := s.keys.runtime(fields["runtime_id"], "state")
	endpointKey, _ := s.keys.runtime(fields["runtime_id"], "endpoint")
	claimKey, _ := s.keys.runtimeRouteClaim(fields["runtime_id"])
	routingKey, err := s.keys.agentRouting(agentID)
	if err != nil {
		return RouteBinding{}, err
	}
	result, err := redis.NewScript(resolveRouteLua).Run(ctx, s.client,
		[]string{key, identityKey, stateKey, endpointKey, claimKey, claimKey,
			s.keys.pendingDormantRoutes(), s.keys.pendingWakeRoutes(), routingKey},
		agentID, now.UnixMilli(), policy.IdleTimeout.Milliseconds()).Result()
	if err != nil {
		binding, decodeErr := routeBindingFromFields(fields)
		if decodeErr != nil {
			return RouteBinding{}, mapRouteError(err)
		}
		return binding, mapRouteError(err)
	}
	binding, err := bindingFromResult(result)
	if err != nil {
		return RouteBinding{}, err
	}
	return s.attachRuntimeEndpoint(ctx, binding)
}

// RenewRoute records successful Active Route traffic without applying a Redis TTL.
func (s *RedisStore) RenewRoute(ctx context.Context, routeID, agentID, revisionID string, now time.Time, policy RoutePolicy) error {
	if err := validateRoutePolicy(policy); err != nil {
		return err
	}
	key, err := s.keys.route(routeID)
	if err != nil {
		return err
	}
	fields, err := s.client.HGetAll(ctx, key).Result()
	if err != nil {
		return err
	}
	if len(fields) == 0 {
		return ErrRouteReleased
	}
	claimKey, err := s.keys.runtimeRouteClaim(fields["runtime_id"])
	if err != nil {
		return err
	}
	return mapRouteError(redis.NewScript(renewRouteLua).Run(ctx, s.client,
		[]string{key, claimKey, claimKey},
		agentID, revisionID, now.UnixMilli(), policy.IdleTimeout.Milliseconds(), policy.MaxLifetime.Milliseconds()).Err())
}

func (s *RedisStore) attachRuntimeEndpoint(ctx context.Context, binding RouteBinding) (RouteBinding, error) {
	identityKey, err := s.keys.runtime(binding.RuntimeID, "identity")
	if err != nil {
		return RouteBinding{}, err
	}
	stateKey, err := s.keys.runtime(binding.RuntimeID, "state")
	if err != nil {
		return RouteBinding{}, err
	}
	endpointKey, err := s.keys.runtime(binding.RuntimeID, "endpoint")
	if err != nil {
		return RouteBinding{}, err
	}
	values, err := s.client.MGet(ctx, stateKey, endpointKey).Result()
	if err != nil {
		return RouteBinding{}, err
	}
	identity, err := s.client.HGetAll(ctx, identityKey).Result()
	if err != nil {
		return RouteBinding{}, err
	}
	if identity["agent_id"] != binding.AgentID || identity["revision_id"] != binding.RevisionID || len(values) != 2 || values[0] != "Running" || values[1] == nil {
		return RouteBinding{}, ErrRuntimeUnavailable
	}
	var endpoint struct {
		WorkerPodUID string `json:"worker_pod_uid"`
		URL          string `json:"url"`
	}
	if err := json.Unmarshal(fmt.Append(nil, values[1]), &endpoint); err != nil || endpoint.WorkerPodUID == "" || endpoint.URL == "" {
		return RouteBinding{}, ErrRuntimeUnavailable
	}
	binding.WorkerPodUID = endpoint.WorkerPodUID
	binding.Endpoint = endpoint.URL
	return binding, nil
}

func bindingFromResult(result any) (RouteBinding, error) {
	values, ok := result.([]any)
	if !ok || len(values)%2 != 0 {
		return RouteBinding{}, fmt.Errorf("invalid route binding response")
	}
	fields := make(map[string]string, len(values)/2)
	for i := 0; i < len(values); i += 2 {
		fields[fmt.Sprint(values[i])] = fmt.Sprint(values[i+1])
	}
	return routeBindingFromFields(fields)
}

func validateRoutePolicy(policy RoutePolicy) error {
	if policy.IdleTimeout <= 0 || policy.MaxLifetime <= 0 || policy.IdleTimeout > policy.MaxLifetime {
		return fmt.Errorf("route idle timeout and maximum lifetime must be positive and idle timeout must not exceed maximum lifetime")
	}
	return nil
}

func routeExpiry(createdAt, lastSeenAt int64, policy RoutePolicy) int64 {
	idle := lastSeenAt + policy.IdleTimeout.Milliseconds()
	maximum := createdAt + policy.MaxLifetime.Milliseconds()
	if idle < maximum {
		return idle
	}
	return maximum
}

func mapRouteError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case strings.Contains(err.Error(), "ROUTE_DORMANT"):
		return ErrRouteDormant
	case strings.Contains(err.Error(), "ROUTE_RELEASED"):
		return ErrRouteReleased
	case strings.Contains(err.Error(), "ROUTE_EXPIRED"):
		return ErrRouteReleased
	case strings.Contains(err.Error(), "ROUTE_IDENTITY_CONFLICT"):
		return ErrRouteIdentityConflict
	case strings.Contains(err.Error(), "AGENT_OFFLINE"):
		return ErrAgentOffline
	case strings.Contains(err.Error(), "AGENT_UNAVAILABLE"):
		return ErrAgentUnavailable
	case strings.Contains(err.Error(), "RUNTIME_UNAVAILABLE"):
		return ErrRuntimeUnavailable
	case strings.Contains(err.Error(), "ROUTE_PROVISIONING"):
		return ErrRouteProvisioning
	case strings.Contains(err.Error(), "ROUTE_RECOVERING"):
		return ErrRouteDormant
	case strings.Contains(err.Error(), "ROUTE_LOST"):
		return ErrRouteReleased
	default:
		return err
	}
}
