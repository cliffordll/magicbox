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
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

const (
	testRegistryAgentID    = "ag-chat"
	testRegistryPodName    = "pod-1"
	testRegistryRevisionID = "rev-chat-v1"
	testRegistryPoolID     = "wp-default"
)

func TestEncodeSegmentIsUnambiguous(t *testing.T) {
	t.Parallel()
	left, err := EncodeSegment("a:b")
	if err != nil {
		t.Fatal(err)
	}
	right, err := EncodeSegment("a/b")
	if err != nil {
		t.Fatal(err)
	}
	if left == right || left == "a:b" {
		t.Fatalf("segments were not safely encoded: %q %q", left, right)
	}
	if _, err := EncodeSegment(""); err == nil {
		t.Fatal("expected empty key segment to fail")
	}
}

func TestAgentRoutingRejectsStaleControllerWrite(t *testing.T) {
	ctx := context.Background()
	store, server := newTestStore(t)
	defer server.Close()
	online := AgentRecord{
		AgentID: "ag-sales", ResourceVersion: "9007199254740993", ServingState: "Online",
		Revisions: []RevisionRoute{{RevisionID: "rev-sales-v3", Version: "V3", TrafficWeight: 100}},
	}
	if err := store.UpsertAgent(ctx, online); err != nil {
		t.Fatal(err)
	}
	stale := AgentRecord{
		AgentID: online.AgentID, ResourceVersion: "9007199254740992", ServingState: "Inactive",
		Revisions: []RevisionRoute{{RevisionID: "rev-sales-v2", Version: "V2", TrafficWeight: 100}},
	}
	if err := store.UpsertAgent(ctx, stale); err != nil {
		t.Fatal(err)
	}
	observed, err := store.GetAgentRouting(ctx, online.AgentID)
	if err != nil || observed.ServingState != "Online" || len(observed.Revisions) != 1 ||
		observed.Revisions[0] != online.Revisions[0] {
		t.Fatalf("observed route = %#v, err = %v", observed, err)
	}
}

func TestAgentIdentifierIndexResolvesIDAndSlugAndRejectsConflicts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, server := newTestStore(t)
	defer server.Close()
	if err := store.UpsertAgent(ctx, AgentRecord{AgentID: "ag-sales", AgentSlug: "sales-assistant"}); err != nil {
		t.Fatal(err)
	}
	for _, identifier := range []string{"ag-sales", "sales-assistant"} {
		resolved, err := store.ResolveAgentIdentifier(ctx, identifier)
		if err != nil || resolved != "ag-sales" {
			t.Fatalf("ResolveAgentIdentifier(%q) = %q, %v", identifier, resolved, err)
		}
	}
	if err := store.UpsertAgent(ctx, AgentRecord{AgentID: "ag-other", AgentSlug: "sales-assistant"}); !errors.Is(err, ErrAgentIdentifierConflict) {
		t.Fatalf("duplicate slug error = %v", err)
	}
	if err := store.UpsertAgent(ctx, AgentRecord{AgentID: "sales-assistant", AgentSlug: "another-agent"}); !errors.Is(err, ErrAgentIdentifierConflict) {
		t.Fatalf("ID/slug collision error = %v", err)
	}
	if err := store.RemoveAgent(ctx, "ag-sales"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveAgentIdentifier(ctx, "sales-assistant"); !errors.Is(err, ErrAgentNotFound) {
		t.Fatalf("removed slug resolution error = %v", err)
	}
}

func TestRuntimeRegistryLifecycleAndConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, server := newTestStore(t)
	defer server.Close()
	record := RuntimeRecord{AgentID: testRegistryAgentID, RevisionID: testRegistryRevisionID, RuntimeID: "rt-one", State: runtimeStateRunning, WorkerPoolID: testRegistryPoolID, WorkerPodName: "wp-default-1", WorkerPodUID: "uid:one", Endpoint: "http://10.0.0.1:8090/api", AllocationMode: runtimeAllocationPool}
	if err := store.UpsertRuntime(ctx, record); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertAgent(ctx, AgentRecord{
		AgentID: record.AgentID, ServingState: agentServingOnline,
		RuntimeState: runtimeStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	resolved, err := store.ResolveRuntime(ctx, record.AgentID, record.RuntimeID)
	if err != nil {
		t.Fatal(err)
	}
	if resolved.RuntimeID != record.RuntimeID || resolved.AgentID != record.AgentID ||
		resolved.Endpoint != record.Endpoint || resolved.WorkerPodUID != record.WorkerPodUID ||
		resolved.AllocationMode != runtimeAllocationPool {
		t.Fatalf("resolved Runtime = %#v", resolved)
	}
	if err := store.UpsertAgent(ctx, AgentRecord{
		AgentID: record.AgentID, ServingState: "Offline", RuntimeState: runtimeStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRuntime(ctx, record.AgentID, record.RuntimeID); !errors.Is(err, ErrAgentOffline) {
		t.Fatalf("offline Agent Runtime resolve error = %v", err)
	}
	if err := store.UpsertAgent(ctx, AgentRecord{
		AgentID: record.AgentID, ServingState: agentServingOnline, RuntimeState: runtimeStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertAgent(ctx, AgentRecord{
		AgentID: "ag-other", ServingState: agentServingOnline,
		RuntimeState: runtimeStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRuntime(ctx, "ag-other", record.RuntimeID); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("expected Runtime ownership conflict, got %v", err)
	}
	revisionKey, _ := store.keys.revisionRuntimes(record.AgentID, record.RevisionID)
	members, err := store.client.SMembers(ctx, revisionKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 1 || members[0] != record.RuntimeID {
		t.Fatalf("unexpected candidates: %#v", members)
	}
	activity, err := store.BeginRuntimeRequest(ctx, record.RuntimeID)
	if err != nil || activity.ActiveRequests != 1 || !activity.Accepting {
		t.Fatalf("begin Runtime request = %#v, %v", activity, err)
	}
	activity, err = store.BeginRuntimeDrain(ctx, record.AgentID, record.RuntimeID)
	if err != nil || activity.ActiveRequests != 1 || activity.Accepting {
		t.Fatalf("begin Runtime drain = %#v, %v", activity, err)
	}
	if _, err := store.BeginRuntimeRequest(ctx, record.RuntimeID); !errors.Is(err, ErrRuntimeDraining) {
		t.Fatalf("request admitted after drain: %v", err)
	}
	activity, err = store.EndRuntimeRequest(ctx, record.RuntimeID)
	if err != nil || activity.ActiveRequests != 0 {
		t.Fatalf("end Runtime request = %#v, %v", activity, err)
	}
	conflict := record
	conflict.RevisionID = "rev-chat-v2"
	if err := store.UpsertRuntime(ctx, conflict); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("expected identity conflict, got %v", err)
	}
	if err := store.RemoveRuntime(ctx, "ag-other", record.RuntimeID); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("expected removal identity conflict, got %v", err)
	}
	if err := store.RemoveRuntime(ctx, record.AgentID, record.RuntimeID); err != nil {
		t.Fatal(err)
	}
	if server.Exists(revisionKey) {
		t.Fatalf("candidate set %q was not removed", revisionKey)
	}
	for _, suffix := range []string{"identity", "state", "endpoint", "location", "activity"} {
		key, _ := store.keys.runtime(record.RuntimeID, suffix)
		if server.Exists(key) {
			t.Fatalf("runtime key %q was not removed", key)
		}
	}
}

func TestRegistryRejectsUnroutableRuntime(t *testing.T) {
	t.Parallel()
	store, server := newTestStore(t)
	defer server.Close()
	if err := store.UpsertRuntime(context.Background(), RuntimeRecord{RuntimeID: "rt-pending", State: "Pending"}); err == nil {
		t.Fatal("expected Pending Runtime to be rejected")
	}
}

func TestAgentAndWorkerPoolFacts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, server := newTestStore(t)
	defer server.Close()
	if err := store.UpsertAgent(ctx, AgentRecord{AgentID: testRegistryAgentID, ServingState: agentServingOnline, RuntimeState: runtimeStateRunning, Revisions: []RevisionRoute{{RevisionID: testRegistryRevisionID, TrafficWeight: 100}}}); err != nil {
		t.Fatal(err)
	}
	agentKey, _ := store.keys.agentRouting(testRegistryAgentID)
	if !server.Exists(agentKey) {
		t.Fatal("Agent routing key missing")
	}
	pool := WorkerPoolRecord{WorkerPoolID: testRegistryPoolID, Pods: []WorkerPodRecord{{Name: testRegistryPodName, UID: "uid-1", State: "Active", AssignedRuntimes: 2}}}
	if err := store.UpsertWorkerPool(ctx, pool); err != nil {
		t.Fatal(err)
	}
	poolKey, _ := store.keys.workerPoolPods(pool.WorkerPoolID)
	if !server.Exists(poolKey) {
		t.Fatal("WorkerPool membership key missing")
	}
	loadKey, _ := store.keys.workerPodLoad("uid-1")
	if !server.Exists(loadKey) {
		t.Fatal("Worker Pod load key missing")
	}
	if err := store.RemoveWorkerPool(ctx, pool.WorkerPoolID); err != nil {
		t.Fatal(err)
	}
	if server.Exists(poolKey) || server.Exists(loadKey) {
		t.Fatal("WorkerPool facts were not removed")
	}
	if err := store.RemoveAgent(ctx, testRegistryAgentID); err != nil {
		t.Fatal(err)
	}
	if server.Exists(agentKey) {
		t.Fatal("Agent routing key was not removed")
	}
}

func newTestStore(t *testing.T) (*RedisStore, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedisStore(client, "mbox:"), server
}

func TestDeletionBarrierBlocksStaleOnlineWrite(t *testing.T) {
	ctx := context.Background()
	store, server := newTestStore(t)
	record := AgentRecord{AgentID: testRegistryAgentID, ServingState: agentServingOnline, RuntimeState: runtimeStateRunning}
	if err := store.UpsertAgent(ctx, record); err != nil {
		t.Fatal(err)
	}
	if err := store.ConfirmAgentDeletionOffline(ctx, record.AgentID, "delete-1"); err != nil {
		t.Fatal(err)
	}
	key, _ := store.keys.agentRouting(record.AgentID)
	if err := store.UpsertAgent(ctx, record); err != nil {
		t.Fatal(err)
	}
	if got := server.HGet(key, "serving_state"); got != "Offline" {
		t.Fatalf("stale state reopened traffic: %s", got)
	}
	if err := store.RemoveAgent(ctx, record.AgentID); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertAgent(ctx, record); err != nil {
		t.Fatal(err)
	}
	if got := server.HGet(key, "serving_state"); got != agentServingOnline {
		t.Fatalf("completed deletion left barrier: %s", got)
	}
}
