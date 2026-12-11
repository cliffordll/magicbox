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

package identity

import (
	"bytes"
	"errors"
	"testing"
)

func TestValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		resource Resource
		value    string
		valid    bool
	}{
		{name: "agent", resource: Agent, value: "ag-chat", valid: true},
		{name: "external app ID", resource: Agent, value: "4f8c21a75e934fefa691bf0634c112ab", valid: true},
		{name: "revision", resource: AgentRevision, value: "rev-chat-v1", valid: true},
		{name: "runtime", resource: AgentRuntime, value: "rt-01j00000000000000000000000", valid: true},
		{name: "pool", resource: WorkerPool, value: "wp-default", valid: true},
		{name: "wrong prefix", resource: Agent, value: "agent-chat"},
		{name: "short external app ID", resource: Agent, value: "4f8c21a75e934fefa691bf0634c112a"},
		{name: "uppercase external app ID", resource: Agent, value: "4F8c21a75e934fefa691bf0634c112ab"},
		{name: "uppercase", resource: AgentRevision, value: "rev-Chat"},
		{name: "empty suffix", resource: WorkerPool, value: "wp-"},
		{name: "leading hyphen", resource: AgentRuntime, value: "rt--bad"},
		{name: "unknown resource", resource: Resource("Other"), value: "other-id"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := Validate(test.resource, test.value)
			if test.valid && err != nil {
				t.Fatalf("Validate() error = %v", err)
			}
			if !test.valid && err == nil {
				t.Fatal("Validate() expected an error")
			}
		})
	}
}

func TestValidateAgentSlug(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"sales-assistant", "agent123", "abc"} {
		if err := ValidateAgentSlug(value); err != nil {
			t.Errorf("ValidateAgentSlug(%q) error = %v", value, err)
		}
	}
	for _, value := range []string{"ab", "Sales", "sales--assistant", "sales_1", "1sales"} {
		if err := ValidateAgentSlug(value); err == nil {
			t.Errorf("ValidateAgentSlug(%q) expected an error", value)
		}
	}
}

func TestRuntimeIDUses128BitsAndIsStableAfterPersistence(t *testing.T) {
	t.Parallel()
	id, err := newRuntimeID(bytes.NewReader(make([]byte, runtimeEntropyBytes)))
	if err != nil {
		t.Fatalf("newRuntimeID() error = %v", err)
	}
	if id != "rt-aaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Fatalf("newRuntimeID() = %q", id)
	}
	if err := Validate(AgentRuntime, id); err != nil {
		t.Fatalf("generated ID is invalid: %v", err)
	}

	stable, err := ensureRuntimeID(id, errorReader{})
	if err != nil {
		t.Fatalf("ensureRuntimeID() error = %v", err)
	}
	if stable != id {
		t.Fatalf("ensureRuntimeID() = %q, want %q", stable, id)
	}
}

func TestRuntimeIDEntropyFailure(t *testing.T) {
	t.Parallel()
	if _, err := newRuntimeID(errorReader{}); err == nil {
		t.Fatal("newRuntimeID() expected an entropy error")
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) {
	return 0, errors.New("entropy unavailable")
}
