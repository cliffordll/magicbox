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

package main

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"

	"github.com/cliffordll/magicbox/platform/internal/registry"
)

func TestControllerStartupPreservesCutover(t *testing.T) {
	ctx := context.Background()
	server := miniredis.RunT(t)
	connect := func() *registry.RedisStore {
		t.Helper()
		store, err := connectRedisRegistry(registry.Options{Address: server.Addr()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	leader := connect()
	old := registry.AgentRecord{
		AgentID: "ag-chat", ResourceVersion: "24", ServingState: "Online", RuntimeState: "Running",
		Revisions: []registry.RevisionRoute{{RevisionID: "rev-chat-v2", Version: "V2", Lifecycle: "Published", TrafficWeight: 100}},
	}
	if err := leader.UpsertAgent(ctx, old); err != nil {
		t.Fatal(err)
	}
	delayed, err := leader.GetAgentRouting(ctx, old.AgentID)
	if err != nil {
		t.Fatal(err)
	}
	current := old
	current.ResourceVersion = "25"
	current.Revisions = []registry.RevisionRoute{
		{RevisionID: "rev-chat-v2", Version: "V2", Lifecycle: "Published", TrafficWeight: 0},
		{RevisionID: "rev-chat-v3", Version: "V3", Lifecycle: "Published", TrafficWeight: 100, Replicas: 1},
	}
	runtime := registry.RuntimeRecord{
		AgentID: current.AgentID, RevisionID: "rev-chat-v3", RuntimeID: "rt-chat-v3", State: "Running",
		WorkerPodUID: "v3-worker", Endpoint: "http://worker/v3", AllocationMode: "Pool",
	}
	if err := leader.UpsertAgent(ctx, current); err != nil {
		t.Fatal(err)
	}
	if err := leader.UpsertRuntime(ctx, runtime); err != nil {
		t.Fatal(err)
	}

	assertV3 := func() {
		t.Helper()
		actual, err := leader.ResolveAgentRuntime(ctx, current.AgentID)
		if err != nil || actual.RuntimeID != runtime.RuntimeID {
			t.Fatalf("Dispatcher route = %#v, err = %v; want V3", actual, err)
		}
		route, err := leader.GetAgentRouting(ctx, current.AgentID)
		if err != nil || route.ResourceVersion != "25" || len(route.Revisions) != 2 || route.Revisions[0].TrafficWeight != 0 {
			t.Fatalf("cutover entry changed: %#v, err = %v", route, err)
		}
	}
	assertV3()
	newReplica := connect()
	assertV3()
	if err := newReplica.UpsertAgent(ctx, delayed); err != nil {
		t.Fatal(err)
	}
	assertV3()
}
