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

package workernginx

import "testing"

func TestRuntimeAPIPath(t *testing.T) {
	t.Parallel()
	path, err := RuntimeAPIPath("ag-example", "rt-example-01", "/api/stream")
	if err != nil {
		t.Fatalf("RuntimeAPIPath() error = %v", err)
	}
	want := "/agents/ag-example/runtimes/rt-example-01/api/stream"
	if path != want {
		t.Fatalf("RuntimeAPIPath() = %q, want %q", path, want)
	}
}

func TestRuntimeAPIURL(t *testing.T) {
	t.Parallel()
	target, err := RuntimeAPIURL("http://10.0.0.8:8090", "ag-example", "rt-example-01", "/api/stream")
	if err != nil {
		t.Fatalf("RuntimeAPIURL() error = %v", err)
	}
	if target.String() != "http://10.0.0.8:8090/agents/ag-example/runtimes/rt-example-01/api/stream" {
		t.Fatalf("RuntimeAPIURL() = %q", target)
	}
}

func TestRuntimeAPIURLFromRuntimeEndpoint(t *testing.T) {
	target, err := RuntimeAPIURL(
		"http://10.0.0.8:8090/agents/ag-example/runtimes/rt-example-01/api",
		"ag-example", "rt-example-01", "/api/stream",
	)
	if err != nil {
		t.Fatalf("RuntimeAPIURL() error = %v", err)
	}
	if target.String() != "http://10.0.0.8:8090/agents/ag-example/runtimes/rt-example-01/api/stream" {
		t.Fatalf("RuntimeAPIURL() = %q", target)
	}
}

func TestRuntimeAPIPathAllowsBusinessFamiliesAndRejectsInternalPaths(t *testing.T) {
	for _, path := range []string{"/", "/api/apps/chat-messages", "/apps/upload", "/document/one"} {
		if _, err := RuntimeAPIPath("ag-example", "rt-example-01", path); err != nil {
			t.Fatalf("RuntimeAPIPath(%q) error = %v", path, err)
		}
	}
	for _, path := range []string{"", "//", "/internal", "/internal/healthz", "/api/../internal"} {
		if _, err := RuntimeAPIPath("ag-example", "rt-example-01", path); err == nil {
			t.Fatalf("RuntimeAPIPath(%q) expected error", path)
		}
	}
}

func TestRuntimeAPIPathRejectsInternalAndTraversalPaths(t *testing.T) {
	t.Parallel()
	invalid := []string{
		"/internal/status",
		"/api/../internal/status",
		"/api/%2e%2e/internal/status",
		"/api/stream?admin=true",
		"/api\\internal",
	}
	for _, runtimePath := range invalid {
		t.Run(runtimePath, func(t *testing.T) {
			t.Parallel()
			if _, err := RuntimeAPIPath("ag-example", "rt-example-01", runtimePath); err == nil {
				t.Fatal("RuntimeAPIPath() expected an error")
			}
		})
	}
}
