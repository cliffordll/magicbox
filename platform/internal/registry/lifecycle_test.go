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
	"time"
)

func TestPersistentRouteDormantWakeAndReleaseRetainsRuntimeIdentity(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	bound, err := store.BindRoute(ctx, "route-lifecycle", testRouteAgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}

	dormant, err := store.RequestRouteDormant(ctx, bound.RouteID, bound.RuntimeID, now.Add(time.Minute))
	if err != nil || dormant.State != RouteStateDormant || dormant.RuntimeID != bound.RuntimeID {
		t.Fatalf("Dormant Route = %#v, %v", dormant, err)
	}
	if !dormant.DormantAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("DormantAt = %v", dormant.DormantAt)
	}
	activeClaim, err := store.RouteRuntimeClaimActive(ctx, bound.RuntimeID)
	if err != nil || !activeClaim {
		t.Fatalf("Dormant claim active = %t, %v", activeClaim, err)
	}
	if _, err := store.ResolveRoute(ctx, bound.RouteID, bound.AgentID, now.Add(2*time.Minute), policy); !errors.Is(err, ErrRouteDormant) {
		t.Fatalf("resolve Dormant Route error = %v", err)
	}

	waking, err := store.RequestRouteWake(ctx, bound.RouteID, bound.RuntimeID, now.Add(3*time.Minute))
	if err != nil || waking.RuntimeID != bound.RuntimeID {
		t.Fatalf("wake Route = %#v, %v", waking, err)
	}
	active, err := store.ActivateRoute(ctx, bound.RouteID, bound.RuntimeID, now.Add(4*time.Minute))
	if err != nil || active.State != RouteStateActive || active.RuntimeID != bound.RuntimeID {
		t.Fatalf("Active Route = %#v, %v", active, err)
	}
	if !active.RouteReactivatedAt.Equal(now.Add(4 * time.Minute)) {
		t.Fatalf("RouteReactivatedAt = %v", active.RouteReactivatedAt)
	}

	released, err := store.ReleaseRoute(ctx, bound.RouteID, "admin@example", now.Add(5*time.Minute))
	if err != nil || released.State != RouteStateReleased || released.RuntimeID != bound.RuntimeID {
		t.Fatalf("Released Route = %#v, %v", released, err)
	}
	activeClaim, err = store.RouteRuntimeClaimActive(ctx, bound.RuntimeID)
	if err != nil || activeClaim {
		t.Fatalf("Released claim active = %t, %v", activeClaim, err)
	}
	claimKey, err := store.keys.runtimeRouteClaim(bound.RuntimeID)
	if err != nil {
		t.Fatal(err)
	}
	if routeID := store.client.Get(ctx, claimKey).Val(); routeID != bound.RouteID {
		t.Fatalf("quarantined Runtime claim = %q, want %q", routeID, bound.RouteID)
	}
	next, err := store.BindRoute(ctx, "route-after-release", bound.AgentID, now.Add(6*time.Minute), policy)
	if err != nil {
		t.Fatalf("bind after release error = %v", err)
	}
	if next.RuntimeID == bound.RuntimeID {
		t.Fatalf("released Runtime %q was reused by a new Route", bound.RuntimeID)
	}
	if _, err := store.ResolveRoute(ctx, bound.RouteID, bound.AgentID, now.Add(6*time.Minute), policy); !errors.Is(err, ErrRouteReleased) {
		t.Fatalf("resolve Released Route error = %v", err)
	}
}

func TestDeletingReleasedRuntimeClearsQuarantineClaim(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	bound, err := store.BindRoute(ctx, "route-delete-quarantine", testRouteAgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReleaseRoute(ctx, bound.RouteID, "admin", now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, released, err := store.ReleaseRuntimeRoute(ctx, bound.RuntimeID, "admin", now.Add(2*time.Minute)); err != nil || !released {
		t.Fatalf("ReleaseRuntimeRoute() released = %t, err = %v", released, err)
	}
	claimKey, _ := store.keys.runtimeRouteClaim(bound.RuntimeID)
	if exists := store.client.Exists(ctx, claimKey).Val(); exists != 0 {
		t.Fatalf("Runtime quarantine claim still exists after explicit deletion")
	}
}

func TestReleaseAgentRoutesIgnoresStaleRuntimeClaim(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	bound, err := store.BindRoute(ctx, "route-agent-delete", testRouteAgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	claimKey, err := store.keys.runtimeRouteClaim(bound.RuntimeID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.client.Set(ctx, claimKey, "route-new-owner", 0).Err(); err != nil {
		t.Fatal(err)
	}

	released, err := store.ReleaseAgentRoutes(ctx, bound.AgentID, "admin", now.Add(time.Minute))
	if err != nil || released != 1 {
		t.Fatalf("ReleaseAgentRoutes() = %d, %v", released, err)
	}
	binding, err := store.GetRoute(ctx, bound.RouteID)
	if err != nil || binding.State != RouteStateReleased {
		t.Fatalf("released binding = %#v, %v", binding, err)
	}
	if claim := store.client.Get(ctx, claimKey).Val(); claim != "route-new-owner" {
		t.Fatalf("newer Runtime claim = %q, want route-new-owner", claim)
	}
}

func TestPersistentRouteKeysHaveNoRedisTTLAndLegacyBoundMigratesActive(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	binding, err := store.BindRoute(ctx, "route-no-ttl", testRouteAgentID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	routeKey, _ := store.keys.route(binding.RouteID)
	claimKey, _ := store.keys.runtimeRouteClaim(binding.RuntimeID)
	if ttl := store.client.TTL(ctx, routeKey).Val(); ttl != -1 {
		t.Fatalf("Route TTL = %v, want persistent", ttl)
	}
	if ttl := store.client.TTL(ctx, claimKey).Val(); ttl != -1 {
		t.Fatalf("claim TTL = %v, want persistent", ttl)
	}
	if err := store.client.HSet(ctx, routeKey, "state", "Bound").Err(); err != nil {
		t.Fatal(err)
	}
	migrated, err := store.ResolveRoute(ctx, binding.RouteID, binding.AgentID, now, policy)
	if err != nil || migrated.State != RouteStateActive {
		t.Fatalf("migrated legacy Route = %#v, %v", migrated, err)
	}
}

var _ RouteLifecycleStore = (*RedisStore)(nil)
