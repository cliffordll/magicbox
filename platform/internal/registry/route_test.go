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
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

const (
	testRouteAgentID   = "agent-a"
	testRouteRevisionA = "revision-a"
	testRouteRevisionB = "revision-b"
	testRouteRuntimeB1 = "runtime-b1"
	testRouteStreamID  = "shared-route"
)

func TestStickyRouteUsesRefreshedWorkerEndpoint(t *testing.T) {
	store := newRouteTestStore(t)
	ctx := context.Background()
	seedRouteFacts(t, store)
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: 15 * time.Minute, MaxLifetime: 24 * time.Hour}
	binding, err := store.BindRoute(ctx, "ip-change-route", testRouteAgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RemoveRuntime(ctx, binding.AgentID, binding.RuntimeID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRoute(ctx, binding.RouteID, binding.AgentID, now.Add(time.Second), policy); err == nil {
		t.Fatal("withdrawn Runtime still resolves")
	}
	if err := store.UpsertRuntime(ctx, RuntimeRecord{
		AgentID: binding.AgentID, RevisionID: binding.RevisionID, RuntimeID: binding.RuntimeID,
		State: runtimeStateRunning, WorkerPodUID: binding.WorkerPodUID, Endpoint: "http://10.0.0.99:8090/new",
	}); err != nil {
		t.Fatal(err)
	}
	resolved, err := store.ResolveRoute(ctx, binding.RouteID, binding.AgentID, now.Add(2*time.Second), policy)
	// A request during withdrawal enters the existing dormant/wake lifecycle.
	// Simulate its worker after Runtime recovery; it must retain the identity
	// and resolve the freshly published endpoint, never the original IP.
	if errors.Is(err, ErrRouteDormant) {
		pending, pendingErr := store.PendingWakeRoutes(ctx, 10)
		if pendingErr != nil || len(pending) != 1 || pending[0].RuntimeID != binding.RuntimeID {
			t.Fatalf("route was not queued for automatic wake: %+v, %v", pending, pendingErr)
		}
		if _, err := store.ActivateRoute(ctx, binding.RouteID, binding.RuntimeID, now.Add(2*time.Second)); err != nil {
			t.Fatal(err)
		}
		resolved, err = store.ResolveRoute(ctx, binding.RouteID, binding.AgentID, now.Add(3*time.Second), policy)
	}
	if err != nil {
		t.Fatal(err)
	}
	if resolved.RuntimeID != binding.RuntimeID || resolved.Endpoint != "http://10.0.0.99:8090/new" {
		t.Fatalf("sticky route kept stale endpoint: %+v", resolved)
	}
}

func TestRouteBindingWeightedStickyAndExclusive(t *testing.T) {
	store := newRouteTestStore(t)
	ctx := context.Background()
	seedRouteFacts(t, store)
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: 15 * time.Minute, MaxLifetime: 24 * time.Hour}
	wantedRevisions := []string{testRouteRevisionA, testRouteRevisionB, testRouteRevisionB}
	wantedRuntimes := []string{"runtime-a1", testRouteRuntimeB1, "runtime-b2"}
	for i := range wantedRevisions {
		binding, err := store.BindRoute(ctx, fmt.Sprintf("route-%d", i), testRouteAgentID, now, policy)
		if err != nil {
			t.Fatalf("bind route %d: %v", i, err)
		}
		if binding.RevisionID != wantedRevisions[i] || binding.RuntimeID != wantedRuntimes[i] {
			t.Fatalf("route %d selected %s/%s, want %s/%s", i, binding.RevisionID, binding.RuntimeID, wantedRevisions[i], wantedRuntimes[i])
		}
		resolved, resolveErr := store.ResolveRoute(ctx, binding.RouteID, testRouteAgentID, now.Add(time.Minute), policy)
		if resolveErr != nil || resolved.RevisionID != binding.RevisionID || resolved.RuntimeID != binding.RuntimeID {
			t.Fatalf("sticky resolve mismatch: %#v, %v", resolved, resolveErr)
		}
	}
	if _, err := store.BindRoute(ctx, "route-capacity", testRouteAgentID, now, policy); !errors.Is(err, ErrRuntimeUnavailable) {
		t.Fatalf("exclusive capacity error = %v", err)
	}
}

func TestResolveAgentRuntimeUsesOnlySharedPoolRuntimes(t *testing.T) {
	store := newRouteTestStore(t)
	ctx := context.Background()
	agent := AgentRecord{
		AgentID: testRouteAgentID, ServingState: agentServingOnline,
		RuntimeState: runtimeStateRunning, RuntimeAllocationMode: agentAllocationShared,
		Revisions: []RevisionRoute{{
			RevisionID: testRouteRevisionA, Version: "1",
			Lifecycle: revisionLifecyclePublished, Replicas: 1, TrafficWeight: 100,
		}},
	}
	if err := store.UpsertAgent(ctx, agent); err != nil {
		t.Fatal(err)
	}
	for _, runtime := range []RuntimeRecord{
		{AgentID: testRouteAgentID, RevisionID: testRouteRevisionA, RuntimeID: "route-owned", State: runtimeStateRunning, WorkerPodUID: "pod-route", Endpoint: "http://route", AllocationMode: "Route"},
		{AgentID: testRouteAgentID, RevisionID: testRouteRevisionA, RuntimeID: "pool-owned", State: runtimeStateRunning, WorkerPodUID: "pod-pool", Endpoint: "http://pool", AllocationMode: runtimeAllocationPool},
	} {
		if err := store.UpsertRuntime(ctx, runtime); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		resolved, err := store.ResolveAgentRuntime(ctx, testRouteAgentID)
		if err != nil {
			t.Fatal(err)
		}
		if resolved.RuntimeID != "pool-owned" {
			t.Fatalf("shared selection used %q", resolved.RuntimeID)
		}
	}
	claimKey, err := store.keys.runtimeRouteClaim("pool-owned")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.client.Set(ctx, claimKey, "existing-route", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveAgentRuntime(ctx, testRouteAgentID); !errors.Is(err, ErrRuntimeUnavailable) {
		t.Fatalf("claimed pool Runtime resolve error = %v", err)
	}
	if err := store.UpsertRuntime(ctx, RuntimeRecord{
		AgentID: testRouteAgentID, RevisionID: testRouteRevisionA,
		RuntimeID: "pool-free", State: runtimeStateRunning, WorkerPodUID: "pod-free",
		Endpoint: "http://pool-free", AllocationMode: runtimeAllocationPool,
	}); err != nil {
		t.Fatal(err)
	}
	resolved, err := store.ResolveAgentRuntime(ctx, testRouteAgentID)
	if err != nil || resolved.RuntimeID != "pool-free" {
		t.Fatalf("unclaimed shared Runtime = %#v, %v", resolved, err)
	}
	agent.RuntimeAllocationMode = agentAllocationExclusive
	if err := store.UpsertAgent(ctx, agent); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveAgentRuntime(ctx, testRouteAgentID); !errors.Is(err, ErrRouteRequired) {
		t.Fatalf("exclusive Agent resolve error = %v", err)
	}
}

func TestResolveAgentRuntimeStopsUsingZeroWeightRevision(t *testing.T) {
	store := newRouteTestStore(t)
	ctx := context.Background()
	agent := AgentRecord{
		AgentID: testRouteAgentID, ServingState: agentServingOnline,
		RuntimeState: runtimeStateRunning, RuntimeAllocationMode: agentAllocationShared,
		Revisions: []RevisionRoute{
			{RevisionID: testRouteRevisionA, Version: "1", Lifecycle: revisionLifecyclePublished, Replicas: 1, TrafficWeight: 100},
			{RevisionID: testRouteRevisionB, Version: "2", Lifecycle: revisionLifecyclePublished, Replicas: 1, TrafficWeight: 0},
		},
	}
	if err := store.UpsertAgent(ctx, agent); err != nil {
		t.Fatal(err)
	}
	for _, runtime := range []RuntimeRecord{
		{AgentID: testRouteAgentID, RevisionID: testRouteRevisionA, RuntimeID: "pool-a", State: runtimeStateRunning, WorkerPodUID: "pod-a", Endpoint: "http://pool-a", AllocationMode: runtimeAllocationPool},
		{AgentID: testRouteAgentID, RevisionID: testRouteRevisionB, RuntimeID: "pool-b", State: runtimeStateRunning, WorkerPodUID: "pod-b", Endpoint: "http://pool-b", AllocationMode: runtimeAllocationPool},
	} {
		if err := store.UpsertRuntime(ctx, runtime); err != nil {
			t.Fatal(err)
		}
	}
	before, err := store.ResolveAgentRuntime(ctx, testRouteAgentID)
	if err != nil || before.RevisionID != testRouteRevisionA {
		t.Fatalf("before traffic switch = %#v, %v", before, err)
	}
	agent.Revisions[0].TrafficWeight = 0
	agent.Revisions[1].TrafficWeight = 100
	if err := store.UpsertAgent(ctx, agent); err != nil {
		t.Fatal(err)
	}
	after, err := store.ResolveAgentRuntime(ctx, testRouteAgentID)
	if err != nil || after.RevisionID != testRouteRevisionB {
		t.Fatalf("after traffic switch = %#v, %v", after, err)
	}
}

func TestRouteRenewalDoesNotApplyMaximumLifetimeDeletion(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	created := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: 10 * time.Minute, MaxLifetime: time.Hour}
	binding, err := store.BindRoute(ctx, "route-lease", "agent-a", created, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RenewRoute(ctx, binding.RouteID, binding.AgentID, binding.RevisionID, created.Add(9*time.Minute), policy); err != nil {
		t.Fatalf("renew route: %v", err)
	}
	if _, err := store.ResolveRoute(ctx, binding.RouteID, binding.AgentID, created.Add(18*time.Minute), policy); err != nil {
		t.Fatalf("renewed route expired early: %v", err)
	}
	for minute := 18; minute <= 54; minute += 9 {
		if err := store.RenewRoute(ctx, binding.RouteID, binding.AgentID, binding.RevisionID, created.Add(time.Duration(minute)*time.Minute), policy); err != nil {
			t.Fatalf("periodic renewal at minute %d: %v", minute, err)
		}
	}
	if err := store.RenewRoute(ctx, binding.RouteID, binding.AgentID, binding.RevisionID, created.Add(59*time.Minute), policy); err != nil {
		t.Fatalf("renew near maximum lifetime: %v", err)
	}
	if _, err := store.ResolveRoute(ctx, binding.RouteID, binding.AgentID, created.Add(time.Hour), policy); err != nil {
		t.Fatalf("persistent route at former maximum lifetime error = %v", err)
	}
}

func TestRouteIdentityAndAvailability(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	binding, err := store.BindRoute(ctx, "route-identity", testRouteAgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRoute(ctx, binding.RouteID, "agent-other", now, policy); !errors.Is(err, ErrRouteIdentityConflict) {
		t.Fatalf("identity error = %v", err)
	}
	if err := store.RemoveRuntime(ctx, binding.AgentID, binding.RuntimeID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRoute(ctx, binding.RouteID, binding.AgentID, now, policy); !errors.Is(err, ErrRouteDormant) {
		t.Fatalf("removed Runtime error = %v", err)
	}
}

func TestResolveRouteRejectsNewTrafficWhileAgentOffline(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	binding, err := store.BindRoute(ctx, "route-offline", testRouteAgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertAgent(ctx, AgentRecord{
		AgentID: testRouteAgentID, ServingState: "Offline",
		RuntimeState: runtimeStateRunning, RuntimeAllocationMode: agentAllocationShared,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRoute(ctx, binding.RouteID, binding.AgentID, now.Add(time.Second), policy); !errors.Is(err, ErrAgentOffline) {
		t.Fatalf("offline route resolve error = %v", err)
	}
	if err := store.RenewRoute(ctx, binding.RouteID, binding.AgentID, binding.RevisionID, now.Add(time.Second), policy); err != nil {
		t.Fatalf("graceful in-flight route renewal = %v", err)
	}
}

func TestConcurrentRouteBindingHasOneWinner(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	const clients = 12
	results := make(chan RouteBinding, clients)
	errorsFound := make(chan error, clients)
	var group sync.WaitGroup
	for range clients {
		group.Go(func() {
			binding, err := store.BindRoute(ctx, testRouteStreamID, testRouteAgentID, now, policy)
			if err != nil {
				errorsFound <- err
				return
			}
			results <- binding
		})
	}
	group.Wait()
	close(results)
	close(errorsFound)
	for err := range errorsFound {
		t.Fatalf("concurrent bind: %v", err)
	}
	var winner RouteBinding
	for result := range results {
		if winner.RouteID == "" {
			winner = result
		}
		if result.RevisionID != winner.RevisionID || result.RuntimeID != winner.RuntimeID || !result.CreatedAt.Equal(winner.CreatedAt) {
			t.Fatalf("multiple binding winners: %#v and %#v", winner, result)
		}
	}
}

func TestConcurrentRoutesNeverShareRuntime(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	const clients = 12
	results := make(chan RouteBinding, clients)
	errorsFound := make(chan error, clients)
	var group sync.WaitGroup
	for index := range clients {
		group.Go(func() {
			binding, err := store.BindRoute(ctx, fmt.Sprintf("exclusive-route-%d", index), testRouteAgentID, now, policy)
			if err != nil {
				errorsFound <- err
				return
			}
			results <- binding
		})
	}
	group.Wait()
	close(results)
	close(errorsFound)
	runtimes := map[string]string{}
	for binding := range results {
		if routeID, found := runtimes[binding.RuntimeID]; found {
			t.Fatalf("Runtime %q was shared by routes %q and %q", binding.RuntimeID, routeID, binding.RouteID)
		}
		runtimes[binding.RuntimeID] = binding.RouteID
	}
	if len(runtimes) != 3 {
		t.Fatalf("successful exclusive bindings = %d, want 3", len(runtimes))
	}
	for err := range errorsFound {
		if !errors.Is(err, ErrRuntimeUnavailable) {
			t.Fatalf("concurrent exclusive bind error = %v", err)
		}
	}
}

func TestDormantRouteRetainsRuntimeClaim(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	if err := store.UpsertAgent(ctx, AgentRecord{
		AgentID: testRouteAgentID, ServingState: agentServingOnline, RuntimeState: runtimeStateRunning,
		Revisions: []RevisionRoute{{RevisionID: testRouteRevisionA, Version: "1", Lifecycle: revisionLifecyclePublished, Replicas: 1, TrafficWeight: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	first, err := store.BindRoute(ctx, "route-before-expiry", testRouteAgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRoute(ctx, first.RouteID, first.AgentID, now.Add(time.Hour), policy); !errors.Is(err, ErrRouteDormant) {
		t.Fatalf("resolve idle route error = %v", err)
	}
	active, err := store.RouteRuntimeClaimActive(ctx, first.RuntimeID)
	if err != nil || !active {
		t.Fatalf("Dormant Runtime claim active = %v, %v", active, err)
	}
	if _, err := store.BindRoute(ctx, "route-after-dormancy", testRouteAgentID, now.Add(time.Hour), policy); !errors.Is(err, ErrRuntimeUnavailable) {
		t.Fatalf("exclusive Runtime was reused while Dormant: %v", err)
	}
}

func TestProvisioningRouteBecomesActiveWhenRuntimeIsReady(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	request, err := store.RequestRouteRuntime(ctx, "route-provisioning", testRouteAgentID, "runtime-provisioning", now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRoute(ctx, request.RouteID, request.AgentID, now, policy); !errors.Is(err, ErrRouteProvisioning) {
		t.Fatalf("resolve before Runtime ready error = %v", err)
	}
	if err := store.UpsertRuntime(ctx, RuntimeRecord{AgentID: request.AgentID, RevisionID: request.RevisionID,
		RuntimeID: request.RuntimeID, State: runtimeStateRunning, WorkerPodUID: "pod-provisioning", Endpoint: "http://worker-provisioning"}); err != nil {
		t.Fatal(err)
	}
	binding, err := store.ResolveRoute(ctx, request.RouteID, request.AgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if binding.RuntimeID != request.RuntimeID || binding.Endpoint != "http://worker-provisioning" {
		t.Fatalf("resolved binding = %#v", binding)
	}
}

func newRouteTestStore(t *testing.T) *RedisStore {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedisStore(client, "mbox:")
}

func seedRouteFacts(t *testing.T, store *RedisStore) {
	t.Helper()
	ctx := context.Background()
	agent := AgentRecord{AgentID: testRouteAgentID, ServingState: agentServingOnline, RuntimeState: runtimeStateRunning, Revisions: []RevisionRoute{
		{RevisionID: testRouteRevisionA, Version: "1", Lifecycle: revisionLifecyclePublished, Replicas: 1, TrafficWeight: 1},
		{RevisionID: testRouteRevisionB, Version: "2", Lifecycle: revisionLifecyclePublished, Replicas: 2, TrafficWeight: 3},
	}}
	if err := store.UpsertAgent(ctx, agent); err != nil {
		t.Fatal(err)
	}
	for _, runtime := range []RuntimeRecord{
		{AgentID: testRouteAgentID, RevisionID: testRouteRevisionA, RuntimeID: "runtime-a1", State: runtimeStateRunning, WorkerPodUID: "pod-a", Endpoint: "http://worker-a"},
		{AgentID: testRouteAgentID, RevisionID: testRouteRevisionB, RuntimeID: testRouteRuntimeB1, State: runtimeStateRunning, WorkerPodUID: "pod-b", Endpoint: "http://worker-b"},
		{AgentID: testRouteAgentID, RevisionID: testRouteRevisionB, RuntimeID: "runtime-b2", State: runtimeStateRunning, WorkerPodUID: "pod-c", Endpoint: "http://worker-c"},
	} {
		if err := store.UpsertRuntime(ctx, runtime); err != nil {
			t.Fatal(err)
		}
	}
}
