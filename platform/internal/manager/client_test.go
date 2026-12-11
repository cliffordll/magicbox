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

package manager

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

const (
	testAgentID     = "ag-example"
	testRuntimeID   = "rt-example-01"
	runtimeResponse = `{
  "runtime_id":"rt-example-01","generation":1,"agent_id":"ag-example",
  "runtime_spec":"python-default","version":"1","state":"running",
  "components":{"agent":{"pid":42,"port":18080,"state":"running","restart_count":0}},
  "current_streams":0,"started_at":null,"last_error":null,"capabilities":{}
}`
)

func TestClientContract(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		switch request.Method + " " + request.URL.RequestURI() {
		case "GET /internal/healthz":
			_, _ = response.Write([]byte(`{"status":"ok"}`))
		case "GET /internal/capacity":
			_, _ = response.Write([]byte(`{"manager_state":"ready","active_runtimes":1,"active_runtime_limit":10,"available_runtime_slots":9,"starts_in_progress":0,"starts_pending":0,"concurrent_start_limit":2,"per_agent_runtime_limit":5,"draining":false,"shutting_down":false}`))
		case "POST /internal/agents/ag-example/runtimes":
			var payload CreateRuntimeRequest
			if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
				t.Errorf("decode create request: %v", err)
			}
			if payload.RuntimeID != testRuntimeID || payload.RuntimeSpec != "python-default" {
				t.Errorf("unexpected create request: %#v", payload)
			}
			response.WriteHeader(http.StatusAccepted)
			_, _ = response.Write([]byte(runtimeResponse))
		case "GET /internal/agents/ag-example/runtimes/rt-example-01":
			_, _ = response.Write([]byte(runtimeResponse))
		case "POST /internal/agents/ag-example/runtimes/rt-example-01/stop":
			_, _ = response.Write([]byte(runtimeResponse))
		case "POST /internal/agents/ag-example/runtimes/rt-example-01/start":
			response.WriteHeader(http.StatusAccepted)
			_, _ = response.Write([]byte(runtimeResponse))
		case "POST /internal/agents/ag-example/runtimes/rt-example-01/reset":
			_, _ = response.Write([]byte(runtimeResponse))
		case "DELETE /internal/agents/ag-example/runtimes/rt-example-01":
			response.WriteHeader(http.StatusNoContent)
		case "GET /internal/agents/ag-example/runtimes/rt-example-01/logs?stream=all&tail=200":
			_, _ = response.Write([]byte(`{"agent_id":"ag-example","runtime_id":"rt-example-01","state":"running","stdout":"ready","stderr":""}`))
		default:
			http.Error(response, request.Method+" "+request.URL.RequestURI(), http.StatusNotFound)
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	ctx := context.Background()
	if err := client.Health(ctx); err != nil {
		t.Fatalf("Health() error = %v", err)
	}
	capacity, err := client.Capacity(ctx)
	if err != nil || capacity.AvailableRuntimeSlots != 9 {
		t.Fatalf("Capacity() = %#v, %v", capacity, err)
	}
	created, err := client.CreateRuntime(ctx, testAgentID, CreateRuntimeRequest{RuntimeID: testRuntimeID, RuntimeSpec: "python-default"})
	if err != nil || created.RuntimeID != testRuntimeID {
		t.Fatalf("CreateRuntime() = %#v, %v", created, err)
	}
	if _, err := client.GetRuntime(ctx, testAgentID, testRuntimeID); err != nil {
		t.Fatalf("GetRuntime() error = %v", err)
	}
	if _, err := client.StopRuntime(ctx, testAgentID, testRuntimeID); err != nil {
		t.Fatalf("StopRuntime() error = %v", err)
	}
	if _, err := client.StartRuntime(ctx, testAgentID, testRuntimeID); err != nil {
		t.Fatalf("StartRuntime() error = %v", err)
	}
	if _, err := client.ResetRuntime(ctx, testAgentID, testRuntimeID); err != nil {
		t.Fatalf("ResetRuntime() error = %v", err)
	}
	if err := client.DeleteRuntime(ctx, testAgentID, testRuntimeID); err != nil {
		t.Fatalf("DeleteRuntime() error = %v", err)
	}
	logs, err := client.RuntimeLogs(ctx, testAgentID, testRuntimeID, LogsOptions{Tail: 200, Stream: LogsAll})
	if err != nil || logs.Stdout != "ready" {
		t.Fatalf("RuntimeLogs() = %#v, %v", logs, err)
	}
}

func TestClientReturnsTypedManagerErrors(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		response.WriteHeader(http.StatusConflict)
		_, _ = response.Write([]byte(`{"detail":"identity conflict"}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	_, err = client.GetRuntime(context.Background(), testAgentID, testRuntimeID)
	if !IsStatus(err, http.StatusConflict) {
		t.Fatalf("GetRuntime() error = %v", err)
	}
}

func TestClientRejectsInvalidIdentityBeforeRequest(t *testing.T) {
	t.Parallel()
	client, err := NewClient("http://127.0.0.1:1", &http.Client{})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	if _, err := client.GetRuntime(context.Background(), "default/ag-example", testRuntimeID); err == nil {
		t.Fatal("GetRuntime() expected invalid agent ID error")
	}
	if _, err := client.CreateRuntime(context.Background(), testAgentID, CreateRuntimeRequest{RuntimeID: testRuntimeID, RuntimeSpec: "bad spec"}); err == nil {
		t.Fatal("CreateRuntime() expected invalid runtime_spec error")
	}
}

func TestClientRejectsMismatchedManagerIdentity(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/json")
		_, _ = response.Write([]byte(`{
          "runtime_id":"rt-other","generation":1,"agent_id":"ag-other",
          "runtime_spec":"python-default","version":"1","state":"running",
          "components":{},"current_streams":0,"capabilities":{}
        }`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	if _, err := client.GetRuntime(context.Background(), testAgentID, testRuntimeID); err == nil {
		t.Fatal("GetRuntime() expected a response identity error")
	}
}

func TestClientListsManagerRuntimeInventory(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/internal/runtimes" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"items":[{"runtime_id":"rt-example-01","agent_id":"ag-example","generation":1,"runtime_spec":"agent-runtime-v1","state":"running"}]}`))
	}))
	defer server.Close()
	c, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	items, err := c.ListRuntimes(context.Background())
	if err != nil || len(items) != 1 || items[0].RuntimeID != testRuntimeID {
		t.Fatalf("inventory: %#v %v", items, err)
	}
}
