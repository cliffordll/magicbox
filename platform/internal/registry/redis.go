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
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrIdentityConflict means a Runtime ID is already owned by another Agent or Revision.
var ErrIdentityConflict = errors.New("runtime Registry identity conflict")

// ErrRuntimeDraining means a Runtime no longer accepts new business requests.
var ErrRuntimeDraining = errors.New("runtime is draining")

const (
	runtimeStateRunning        = "Running"
	agentServingOnline         = "Online"
	revisionLifecyclePublished = "Published"
	agentAllocationExclusive   = "exclusive"
	agentAllocationShared      = "shared"
	runtimeAllocationPool      = "Pool"
)

const upsertRuntimeLua = `
local old_agent = redis.call('HGET', KEYS[1], 'agent_id')
local old_revision = redis.call('HGET', KEYS[1], 'revision_id')
if old_agent and (old_agent ~= ARGV[1] or old_revision ~= ARGV[2]) then
  return redis.error_reply('RUNTIME_IDENTITY_CONFLICT')
end
redis.call('HSET', KEYS[1], 'agent_id', ARGV[1], 'revision_id', ARGV[2], 'revision_key', KEYS[5], 'allocation_mode', ARGV[7])
redis.call('SET', KEYS[2], ARGV[3])
redis.call('SET', KEYS[3], ARGV[4])
redis.call('SET', KEYS[4], ARGV[5])
redis.call('SADD', KEYS[5], ARGV[6])
redis.call('HSETNX', KEYS[6], 'accepting', '1')
redis.call('HSETNX', KEYS[6], 'active_requests', '0')
return 1
`

const removeRuntimeLua = `
local agent_id = redis.call('HGET', KEYS[1], 'agent_id')
if agent_id and agent_id ~= ARGV[1] then
  return redis.error_reply('RUNTIME_IDENTITY_CONFLICT')
end
local revision_key = redis.call('HGET', KEYS[1], 'revision_key')
if revision_key then
  redis.call('SREM', revision_key, ARGV[2])
  if redis.call('SCARD', revision_key) == 0 then redis.call('DEL', revision_key) end
end
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5])
return 1
`

const beginRuntimeRequestLua = `
if redis.call('HGET', KEYS[1], 'accepting') ~= '1' then
  return redis.error_reply('RUNTIME_DRAINING')
end
local active = redis.call('HINCRBY', KEYS[1], 'active_requests', 1)
return {'1', tostring(active)}
`

const endRuntimeRequestLua = `
local active = tonumber(redis.call('HGET', KEYS[1], 'active_requests') or '0')
if active > 0 then active = redis.call('HINCRBY', KEYS[1], 'active_requests', -1) end
local accepting = redis.call('HGET', KEYS[1], 'accepting') or '0'
return {accepting, tostring(active)}
`

const beginRuntimeDrainLua = `
local agent_id = redis.call('HGET', KEYS[1], 'agent_id')
if agent_id and agent_id ~= ARGV[1] then
  return redis.error_reply('RUNTIME_IDENTITY_CONFLICT')
end
local revision_key = redis.call('HGET', KEYS[1], 'revision_key')
if revision_key then redis.call('SREM', revision_key, ARGV[2]) end
redis.call('HSET', KEYS[2], 'accepting', '0')
local active = redis.call('HGET', KEYS[2], 'active_requests') or '0'
return {'0', active}
`

// Compare etcd revision strings without Lua's floating-point conversion.
const upsertAgentLua = `
local previous = redis.call('HGET', KEYS[2], 'resource_version')
local incoming = ARGV[3]
if previous and previous ~= '' and (incoming == '' or #previous > #incoming or (#previous == #incoming and previous > incoming)) then
  return 0
end
local old_slug = redis.call('HGET', KEYS[2], 'agent_slug')
if old_slug and old_slug ~= '' and old_slug ~= ARGV[2] then
  return redis.error_reply('AGENT_SLUG_IMMUTABLE')
end
local id_owner = redis.call('HGET', KEYS[1], ARGV[1])
if id_owner and id_owner ~= ARGV[1] then
  return redis.error_reply('AGENT_IDENTIFIER_CONFLICT')
end
if ARGV[2] ~= '' then
  local slug_owner = redis.call('HGET', KEYS[1], ARGV[2])
  if slug_owner and slug_owner ~= ARGV[1] then
    return redis.error_reply('AGENT_IDENTIFIER_CONFLICT')
  end
end
redis.call('DEL', KEYS[2])
redis.call('HSET', KEYS[2], 'resource_version', incoming)
for index = 4, #ARGV, 2 do
  redis.call('HSET', KEYS[2], ARGV[index], ARGV[index + 1])
end
if redis.call('HEXISTS', KEYS[3], ARGV[1]) == 1 then
  redis.call('HSET', KEYS[2], 'serving_state', 'Offline', 'runtime_state', 'Stopped')
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[1])
if ARGV[2] ~= '' then redis.call('HSET', KEYS[1], ARGV[2], ARGV[1]) end
return 1
`

const removeAgentLua = `
local slug = redis.call('HGET', KEYS[2], 'agent_slug')
if redis.call('HGET', KEYS[1], ARGV[1]) == ARGV[1] then redis.call('HDEL', KEYS[1], ARGV[1]) end
if slug and slug ~= '' and redis.call('HGET', KEYS[1], slug) == ARGV[1] then redis.call('HDEL', KEYS[1], slug) end
redis.call('DEL', KEYS[2])
redis.call('HDEL', KEYS[3], ARGV[1])
return 1
`

// RedisStore persists rebuildable Registry facts in Redis.
type RedisStore struct {
	client        redis.UniversalClient
	keys          keyBuilder
	upsertRuntime *redis.Script
	removeRuntime *redis.Script
	beginRequest  *redis.Script
	endRequest    *redis.Script
	beginDrain    *redis.Script
	upsertAgent   *redis.Script
	removeAgent   *redis.Script
}

// Options configures a standalone Redis Registry connection.
type Options struct {
	Address     string
	Password    string
	DB          int
	KeyPrefix   string
	DialTimeout time.Duration
}

// Open creates a standalone Redis client and Registry store.
func Open(options Options) (*RedisStore, error) {
	if options.Address == "" {
		return nil, fmt.Errorf("redis address cannot be empty")
	}
	client := redis.NewClient(&redis.Options{Addr: options.Address, Password: options.Password, DB: options.DB, DialTimeout: options.DialTimeout})
	return NewRedisStore(client, options.KeyPrefix), nil
}

// Close releases Redis connections owned by this store.
func (s *RedisStore) Close() error { return s.client.Close() }

// NewRedisStore creates a Registry backed by an existing Redis client.
func NewRedisStore(client redis.UniversalClient, prefix string) *RedisStore {
	return &RedisStore{
		client: client, keys: newKeyBuilder(prefix),
		upsertRuntime: redis.NewScript(upsertRuntimeLua), removeRuntime: redis.NewScript(removeRuntimeLua),
		beginRequest: redis.NewScript(beginRuntimeRequestLua), endRequest: redis.NewScript(endRuntimeRequestLua),
		beginDrain:  redis.NewScript(beginRuntimeDrainLua),
		upsertAgent: redis.NewScript(upsertAgentLua),
		removeAgent: redis.NewScript(removeAgentLua),
	}
}

// ResolveAgentIdentifier resolves either a stable Agent ID or its public slug.
func (s *RedisStore) ResolveAgentIdentifier(ctx context.Context, identifier string) (string, error) {
	if identifier == "" {
		return "", ErrAgentNotFound
	}
	agentID, err := s.client.HGet(ctx, s.keys.agentIdentifiers(), identifier).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", ErrAgentNotFound
		}
		return "", err
	}
	if agentID == "" {
		return "", ErrAgentNotFound
	}
	return agentID, nil
}

// Ping verifies that the Registry backend is reachable.
func (s *RedisStore) Ping(ctx context.Context) error { return s.client.Ping(ctx).Err() }

// UpsertRuntime atomically publishes a routable Runtime and its candidate-set membership.
func (s *RedisStore) UpsertRuntime(ctx context.Context, record RuntimeRecord) error {
	if record.State != runtimeStateRunning || record.Endpoint == "" || record.WorkerPodUID == "" {
		return fmt.Errorf("only Running Runtime with endpoint and Worker Pod UID can enter Registry")
	}
	identity, err := s.keys.runtime(record.RuntimeID, "identity")
	if err != nil {
		return err
	}
	state, err := s.keys.runtime(record.RuntimeID, "state")
	if err != nil {
		return err
	}
	endpointKey, err := s.keys.runtime(record.RuntimeID, "endpoint")
	if err != nil {
		return err
	}
	locationKey, err := s.keys.runtime(record.RuntimeID, "location")
	if err != nil {
		return err
	}
	revisionKey, err := s.keys.revisionRuntimes(record.AgentID, record.RevisionID)
	if err != nil {
		return err
	}
	activityKey, err := s.keys.runtimeActivity(record.RuntimeID)
	if err != nil {
		return err
	}
	endpoint, err := json.Marshal(struct {
		WorkerPodUID string `json:"worker_pod_uid"`
		URL          string `json:"url"`
	}{record.WorkerPodUID, record.Endpoint})
	if err != nil {
		return err
	}
	location, err := json.Marshal(struct {
		WorkerPoolID  string `json:"worker_pool_id"`
		WorkerPodName string `json:"worker_pod_name"`
		WorkerPodUID  string `json:"worker_pod_uid"`
	}{record.WorkerPoolID, record.WorkerPodName, record.WorkerPodUID})
	if err != nil {
		return err
	}
	_, err = s.upsertRuntime.Run(ctx, s.client, []string{identity, state, endpointKey, locationKey, revisionKey, activityKey}, record.AgentID, record.RevisionID, record.State, endpoint, location, record.RuntimeID, record.AllocationMode).Result()
	if err != nil && containsIdentityConflict(err.Error()) {
		return fmt.Errorf("%w: runtime %q", ErrIdentityConflict, record.RuntimeID)
	}
	return err
}

func containsIdentityConflict(message string) bool {
	return strings.Contains(message, "RUNTIME_IDENTITY_CONFLICT")
}

// RemoveRuntime atomically removes all candidate and endpoint facts for a Runtime.
func (s *RedisStore) RemoveRuntime(ctx context.Context, agentID, runtimeID string) error {
	identity, err := s.keys.runtime(runtimeID, "identity")
	if err != nil {
		return err
	}
	state, err := s.keys.runtime(runtimeID, "state")
	if err != nil {
		return err
	}
	endpoint, err := s.keys.runtime(runtimeID, "endpoint")
	if err != nil {
		return err
	}
	location, err := s.keys.runtime(runtimeID, "location")
	if err != nil {
		return err
	}
	activity, err := s.keys.runtimeActivity(runtimeID)
	if err != nil {
		return err
	}
	err = s.removeRuntime.Run(ctx, s.client, []string{identity, state, endpoint, location, activity}, agentID, runtimeID).Err()
	if err != nil && containsIdentityConflict(err.Error()) {
		return fmt.Errorf("%w: runtime %q does not belong to Agent %q", ErrIdentityConflict, runtimeID, agentID)
	}
	return err
}

// BeginRuntimeRequest atomically admits one business request.
func (s *RedisStore) BeginRuntimeRequest(ctx context.Context, runtimeID string) (RuntimeActivity, error) {
	key, err := s.keys.runtimeActivity(runtimeID)
	if err != nil {
		return RuntimeActivity{}, err
	}
	result, err := s.beginRequest.Run(ctx, s.client, []string{key}).StringSlice()
	if err != nil {
		if strings.Contains(err.Error(), "RUNTIME_DRAINING") {
			return RuntimeActivity{}, ErrRuntimeDraining
		}
		return RuntimeActivity{}, err
	}
	return decodeRuntimeActivity(result)
}

// EndRuntimeRequest releases one in-flight request slot.
func (s *RedisStore) EndRuntimeRequest(ctx context.Context, runtimeID string) (RuntimeActivity, error) {
	key, err := s.keys.runtimeActivity(runtimeID)
	if err != nil {
		return RuntimeActivity{}, err
	}
	result, err := s.endRequest.Run(ctx, s.client, []string{key}).StringSlice()
	if err != nil {
		return RuntimeActivity{}, err
	}
	return decodeRuntimeActivity(result)
}

// BeginRuntimeDrain removes a Runtime from candidate selection and rejects new requests.
func (s *RedisStore) BeginRuntimeDrain(ctx context.Context, agentID, runtimeID string) (RuntimeActivity, error) {
	identity, err := s.keys.runtime(runtimeID, "identity")
	if err != nil {
		return RuntimeActivity{}, err
	}
	activity, err := s.keys.runtimeActivity(runtimeID)
	if err != nil {
		return RuntimeActivity{}, err
	}
	result, err := s.beginDrain.Run(ctx, s.client, []string{identity, activity}, agentID, runtimeID).StringSlice()
	if err != nil {
		if containsIdentityConflict(err.Error()) {
			return RuntimeActivity{}, fmt.Errorf("%w: runtime %q", ErrIdentityConflict, runtimeID)
		}
		return RuntimeActivity{}, err
	}
	return decodeRuntimeActivity(result)
}

// GetRuntimeActivity returns the current admission and request count.
func (s *RedisStore) GetRuntimeActivity(ctx context.Context, runtimeID string) (RuntimeActivity, error) {
	key, err := s.keys.runtimeActivity(runtimeID)
	if err != nil {
		return RuntimeActivity{}, err
	}
	values, err := s.client.HMGet(ctx, key, "accepting", "active_requests").Result()
	if err != nil {
		return RuntimeActivity{}, err
	}
	result := []string{"0", "0"}
	for index, value := range values {
		if value != nil {
			result[index] = fmt.Sprint(value)
		}
	}
	return decodeRuntimeActivity(result)
}

func decodeRuntimeActivity(values []string) (RuntimeActivity, error) {
	if len(values) != 2 {
		return RuntimeActivity{}, fmt.Errorf("invalid Runtime activity response")
	}
	active, err := strconv.ParseInt(values[1], 10, 64)
	if err != nil {
		return RuntimeActivity{}, fmt.Errorf("decode active Runtime requests: %w", err)
	}
	return RuntimeActivity{Accepting: values[0] == "1", ActiveRequests: active}, nil
}

// ResolveRuntime returns one explicitly addressed Running Runtime after checking Agent ownership.
func (s *RedisStore) ResolveRuntime(
	ctx context.Context, agentID, runtimeID string,
) (RuntimeRecord, error) {
	routingKey, err := s.keys.agentRouting(agentID)
	if err != nil {
		return RuntimeRecord{}, err
	}
	routing, err := s.client.HMGet(ctx, routingKey, "serving_state", "runtime_state").Result()
	if err != nil {
		return RuntimeRecord{}, err
	}
	if len(routing) != 2 || routing[0] != agentServingOnline {
		return RuntimeRecord{}, ErrAgentOffline
	}
	if routing[1] != runtimeStateRunning {
		return RuntimeRecord{}, ErrAgentUnavailable
	}
	identityKey, err := s.keys.runtime(runtimeID, "identity")
	if err != nil {
		return RuntimeRecord{}, err
	}
	identityRecord, err := s.client.HGetAll(ctx, identityKey).Result()
	if err != nil {
		return RuntimeRecord{}, err
	}
	if identityRecord["agent_id"] == "" {
		return RuntimeRecord{}, ErrRuntimeUnavailable
	}
	if identityRecord["agent_id"] != agentID {
		return RuntimeRecord{}, fmt.Errorf(
			"%w: runtime %q does not belong to Agent %q",
			ErrIdentityConflict, runtimeID, agentID,
		)
	}
	stateKey, err := s.keys.runtime(runtimeID, "state")
	if err != nil {
		return RuntimeRecord{}, err
	}
	state, err := s.client.Get(ctx, stateKey).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return RuntimeRecord{}, ErrRuntimeUnavailable
		}
		return RuntimeRecord{}, err
	}
	endpointKey, err := s.keys.runtime(runtimeID, "endpoint")
	if err != nil {
		return RuntimeRecord{}, err
	}
	endpointPayload, err := s.client.Get(ctx, endpointKey).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return RuntimeRecord{}, ErrRuntimeUnavailable
		}
		return RuntimeRecord{}, err
	}
	var endpoint struct {
		WorkerPodUID string `json:"worker_pod_uid"`
		URL          string `json:"url"`
	}
	if err := json.Unmarshal(endpointPayload, &endpoint); err != nil {
		return RuntimeRecord{}, fmt.Errorf("decode Runtime endpoint: %w", err)
	}
	if state != runtimeStateRunning || endpoint.URL == "" || endpoint.WorkerPodUID == "" {
		return RuntimeRecord{}, ErrRuntimeUnavailable
	}
	return RuntimeRecord{
		AgentID: agentID, RevisionID: identityRecord["revision_id"], RuntimeID: runtimeID,
		State: state, WorkerPodUID: endpoint.WorkerPodUID, Endpoint: endpoint.URL,
		AllocationMode: identityRecord["allocation_mode"],
	}, nil
}

// UpsertAgent atomically replaces an Agent's routing intent.
func (s *RedisStore) UpsertAgent(ctx context.Context, record AgentRecord) error {
	key, err := s.keys.agentRouting(record.AgentID)
	if err != nil {
		return err
	}
	revisions, err := json.Marshal(record.Revisions)
	if err != nil {
		return err
	}
	allocationMode := record.RuntimeAllocationMode
	if allocationMode == "" {
		allocationMode = agentAllocationShared
	}
	arguments := []any{
		record.AgentID, record.AgentSlug, record.ResourceVersion,
		"agent_id", record.AgentID, "agent_slug", record.AgentSlug,
		"serving_state", record.ServingState, "runtime_state", record.RuntimeState,
		"runtime_allocation_mode", allocationMode, "revisions", revisions,
	}
	for i := range record.Revisions {
		field, err := s.keys.revisionField(record.Revisions[i].RevisionID)
		if err != nil {
			return err
		}
		value, err := json.Marshal(record.Revisions[i])
		if err != nil {
			return err
		}
		arguments = append(arguments, field, value)
	}
	err = s.upsertAgent.Run(ctx, s.client, []string{s.keys.agentIdentifiers(), key, s.keys.prefix + "deletion-barriers"}, arguments...).Err()
	if err != nil && (strings.Contains(err.Error(), "AGENT_IDENTIFIER_CONFLICT") || strings.Contains(err.Error(), "AGENT_SLUG_IMMUTABLE")) {
		return fmt.Errorf("%w: Agent %q slug %q", ErrAgentIdentifierConflict, record.AgentID, record.AgentSlug)
	}
	return err
}

// GetAgentRouting reads the same routing hash used by Dispatcher.
func (s *RedisStore) GetAgentRouting(ctx context.Context, agentID string) (AgentRecord, error) {
	key, err := s.keys.agentRouting(agentID)
	if err != nil {
		return AgentRecord{}, err
	}
	fields, err := s.client.HGetAll(ctx, key).Result()
	if err != nil {
		return AgentRecord{}, err
	}
	record := AgentRecord{
		AgentID: fields["agent_id"], AgentSlug: fields["agent_slug"],
		ServingState: fields["serving_state"], RuntimeState: fields["runtime_state"],
		RuntimeAllocationMode: fields["runtime_allocation_mode"], ResourceVersion: fields["resource_version"],
	}
	if routes := fields["revisions"]; routes != "" {
		if err := json.Unmarshal([]byte(routes), &record.Revisions); err != nil {
			return AgentRecord{}, fmt.Errorf("decode Agent routing revisions: %w", err)
		}
	}
	return record, nil
}

// RemoveAgent removes rebuildable routing intent without touching route bindings.
func (s *RedisStore) RemoveAgent(ctx context.Context, agentID string) error {
	key, err := s.keys.agentRouting(agentID)
	if err != nil {
		return err
	}
	return s.removeAgent.Run(ctx, s.client, []string{s.keys.agentIdentifiers(), key, s.keys.prefix + "deletion-barriers"}, agentID).Err()
}

// UpsertWorkerPool atomically replaces Worker Pod membership and load records.
func (s *RedisStore) UpsertWorkerPool(ctx context.Context, record WorkerPoolRecord) error {
	key, err := s.keys.workerPoolPods(record.WorkerPoolID)
	if err != nil {
		return err
	}
	oldUIDs, err := s.client.SMembers(ctx, key).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	desired := make(map[string]WorkerPodRecord, len(record.Pods))
	for i := range record.Pods {
		if record.Pods[i].UID == "" {
			return fmt.Errorf("worker Pod UID cannot be empty")
		}
		desired[record.Pods[i].UID] = record.Pods[i]
	}
	_, err = s.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Del(ctx, key)
		for _, uid := range oldUIDs {
			if _, found := desired[uid]; !found {
				loadKey, keyErr := s.keys.workerPodLoad(uid)
				if keyErr != nil {
					return keyErr
				}
				pipe.Del(ctx, loadKey)
			}
		}
		for uid, pod := range desired {
			loadKey, keyErr := s.keys.workerPodLoad(uid)
			if keyErr != nil {
				return keyErr
			}
			value, marshalErr := json.Marshal(pod)
			if marshalErr != nil {
				return marshalErr
			}
			pipe.Set(ctx, loadKey, value, 0)
			pipe.SAdd(ctx, key, uid)
		}
		return nil
	})
	return err
}

// RemoveWorkerPool removes membership and load facts for a WorkerPool.
func (s *RedisStore) RemoveWorkerPool(ctx context.Context, poolID string) error {
	key, err := s.keys.workerPoolPods(poolID)
	if err != nil {
		return err
	}
	uids, err := s.client.SMembers(ctx, key).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	_, err = s.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, uid := range uids {
			loadKey, keyErr := s.keys.workerPodLoad(uid)
			if keyErr != nil {
				return keyErr
			}
			pipe.Del(ctx, loadKey)
		}
		pipe.Del(ctx, key)
		return nil
	})
	return err
}

// ConfirmAgentDeletionOffline atomically acknowledges the same Offline field
// Dispatcher already checks. The persistent barrier rejects delayed online
// publications and survives rebuilding derived Registry keys.
func (s *RedisStore) ConfirmAgentDeletionOffline(ctx context.Context, agentID, operationID string) error {
	key, err := s.keys.agentRouting(agentID)
	if err != nil {
		return err
	}
	script := redis.NewScript(`
 redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
 redis.call('HSET', KEYS[2], 'agent_id', ARGV[1], 'serving_state', 'Offline', 'runtime_state', 'Stopped')
 return 1
 `)
	return script.Run(ctx, s.client, []string{s.keys.prefix + "deletion-barriers", key}, agentID, operationID).Err()
}
