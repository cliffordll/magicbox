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

func TestRouteRuntimeProvisionQueueIsExclusiveAndIdempotent(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}

	first, err := store.RequestRouteRuntime(ctx, "route-provision", testRouteAgentID, "runtime-provisioned", now, policy)
	if err != nil {
		t.Fatal(err)
	}
	repeated, err := store.RequestRouteRuntime(ctx, first.RouteID, first.AgentID, first.RuntimeID, now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if repeated.RuntimeID != first.RuntimeID || repeated.RevisionID != first.RevisionID {
		t.Fatalf("idempotent request changed identity: %#v then %#v", first, repeated)
	}
	if _, err := store.RequestRouteRuntime(ctx, "route-conflict", testRouteAgentID, first.RuntimeID, now, policy); !errors.Is(err, ErrRuntimeUnavailable) {
		t.Fatalf("duplicate Runtime claim error = %v", err)
	}
	active, err := store.RouteRuntimeClaimActive(ctx, first.RuntimeID)
	if err != nil || !active {
		t.Fatalf("Runtime claim active = %v, error = %v", active, err)
	}

	pending, err := store.PendingRouteRuntimes(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].RouteID != first.RouteID || pending[0].RuntimeID != first.RuntimeID {
		t.Fatalf("pending requests = %#v", pending)
	}
	if err := store.AcknowledgeRouteRuntime(ctx, first.RouteID, first.RuntimeID); err != nil {
		t.Fatal(err)
	}
	pending, err = store.PendingRouteRuntimes(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("acknowledged requests remain pending: %#v", pending)
	}
}

func TestRouteRuntimeRequestDoesNotRequireWarmReplicaTarget(t *testing.T) {
	store := newRouteTestStore(t)
	ctx := context.Background()
	if err := store.UpsertAgent(ctx, AgentRecord{
		AgentID: testRouteAgentID, ServingState: agentServingOnline, RuntimeState: runtimeStateRunning,
		Revisions: []RevisionRoute{{
			RevisionID: testRouteRevisionA, Version: "1",
			Lifecycle: revisionLifecyclePublished, Replicas: 0, TrafficWeight: 1,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	request, err := store.RequestRouteRuntime(
		ctx, "route-zero-warm-replicas", testRouteAgentID, "runtime-zero-warm-replicas",
		time.Unix(1_800_000_000, 0),
		RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour},
	)
	if err != nil {
		t.Fatal(err)
	}
	if request.RevisionID != testRouteRevisionA || request.RuntimeID != "runtime-zero-warm-replicas" {
		t.Fatalf("request = %#v", request)
	}
}

func TestRouteRuntimeRequestRejectsUnavailableAgentWithoutCreatingIntent(t *testing.T) {
	tests := []struct {
		name         string
		servingState string
		runtimeState string
		wantedError  error
	}{
		{name: "offline", servingState: "Offline", runtimeState: runtimeStateRunning, wantedError: ErrAgentOffline},
		{name: "stopped", servingState: agentServingOnline, runtimeState: "Stopped", wantedError: ErrAgentUnavailable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := newRouteTestStore(t)
			ctx := context.Background()
			if err := store.UpsertAgent(ctx, AgentRecord{
				AgentID: testRouteAgentID, ServingState: test.servingState, RuntimeState: test.runtimeState,
				Revisions: []RevisionRoute{{
					RevisionID: testRouteRevisionA, Version: "1",
					Lifecycle: revisionLifecyclePublished, TrafficWeight: 1,
				}},
			}); err != nil {
				t.Fatal(err)
			}
			_, err := store.RequestRouteRuntime(
				ctx, "route-agent-unavailable", testRouteAgentID, "runtime-agent-unavailable",
				time.Unix(1_800_000_000, 0),
				RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour},
			)
			if !errors.Is(err, test.wantedError) {
				t.Fatalf("request error = %v, want %v", err, test.wantedError)
			}
			pending, pendingErr := store.PendingRouteRuntimes(ctx, 10)
			if pendingErr != nil || len(pending) != 0 {
				t.Fatalf("pending requests = %#v, error = %v", pending, pendingErr)
			}
		})
	}
}

func TestPendingRouteRuntimesRejectsInvalidLimit(t *testing.T) {
	store := newRouteTestStore(t)
	if _, err := store.PendingRouteRuntimes(context.Background(), 0); err == nil {
		t.Fatal("expected invalid limit error")
	}
}

func TestPendingRouteRuntimesReturnsHealthyItemsWithDecodeErrors(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	broken, err := store.RequestRouteRuntime(ctx, "route-broken-pending", testRouteAgentID, "runtime-broken-pending", now, policy)
	if err != nil {
		t.Fatal(err)
	}
	healthy, err := store.RequestRouteRuntime(ctx, "route-healthy-pending", testRouteAgentID, "runtime-healthy-pending", now, policy)
	if err != nil {
		t.Fatal(err)
	}
	brokenKey, err := store.keys.route(broken.RouteID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.client.HSet(ctx, brokenKey, "created_at", "invalid").Err(); err != nil {
		t.Fatal(err)
	}
	pending, pendingErr := store.PendingRouteRuntimes(ctx, 10)
	if pendingErr == nil {
		t.Fatal("expected aggregate decode error")
	}
	if len(pending) != 1 || pending[0].RouteID != healthy.RouteID {
		t.Fatalf("healthy pending requests = %#v, want %q", pending, healthy.RouteID)
	}
}

func TestRouteRuntimeClaimRemovesOrphanedClaim(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	request, err := store.RequestRouteRuntime(ctx, "route-orphaned-claim", testRouteAgentID, "runtime-orphaned-claim", now, policy)
	if err != nil {
		t.Fatal(err)
	}
	routeKey, err := store.keys.route(request.RouteID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.client.Del(ctx, routeKey).Err(); err != nil {
		t.Fatal(err)
	}
	active, err := store.RouteRuntimeClaimActive(ctx, request.RuntimeID)
	if err != nil {
		t.Fatal(err)
	}
	if active {
		t.Fatal("orphaned Runtime claim remained active")
	}
	claimKey, err := store.keys.runtimeRouteClaim(request.RuntimeID)
	if err != nil {
		t.Fatal(err)
	}
	if count, err := store.client.Exists(ctx, claimKey).Result(); err != nil || count != 0 {
		t.Fatalf("orphaned claim count = %d, error = %v", count, err)
	}
}

func TestProvisioningRouteRetainsClaimAndPendingEntryWithoutTTL(t *testing.T) {
	store := newRouteTestStore(t)
	seedRouteFacts(t, store)
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0)
	policy := RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}
	request, err := store.RequestRouteRuntime(ctx, "route-expired-provisioning", testRouteAgentID, "runtime-expired-provisioning", now, policy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ResolveRoute(ctx, request.RouteID, request.AgentID, now.Add(time.Hour), policy); !errors.Is(err, ErrRouteProvisioning) {
		t.Fatalf("resolve persistent provisioning route error = %v", err)
	}
	active, err := store.RouteRuntimeClaimActive(ctx, request.RuntimeID)
	if err != nil || !active {
		t.Fatalf("persistent Runtime claim active = %t, error = %v", active, err)
	}
	pending, err := store.PendingRouteRuntimes(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].RuntimeID != request.RuntimeID {
		t.Fatalf("persistent pending requests = %#v", pending)
	}
}

var _ RouteProvisionStore = (*RedisStore)(nil)
