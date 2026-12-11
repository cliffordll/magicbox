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

// Package identity defines the global IDs shared by Platform, Manager, and Worker Nginx.
package identity

import (
	"crypto/rand"
	"encoding/base32"
	"fmt"
	"io"
	"regexp"
)

// Resource identifies a Platform resource ID namespace.
type Resource string

const (
	// Agent identifies Agent metadata.name values.
	Agent Resource = "Agent"
	// AgentRevision identifies AgentRevision metadata.name values.
	AgentRevision Resource = "AgentRevision"
	// AgentRuntime identifies AgentRuntime metadata.name values.
	AgentRuntime Resource = "AgentRuntime"
	// WorkerPool identifies WorkerPool metadata.name values.
	WorkerPool Resource = "WorkerPool"
)

const runtimeEntropyBytes = 16

var (
	idSuffixPattern        = regexp.MustCompile(`^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$`)
	externalAgentIDPattern = regexp.MustCompile(`^[a-z0-9]{32}$`)
	agentSlugPattern       = regexp.MustCompile(`^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$`)
	idPrefixes             = map[Resource]string{
		Agent:         "ag-",
		AgentRevision: "rev-",
		AgentRuntime:  "rt-",
		WorkerPool:    "wp-",
	}
	runtimeEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)
)

// ValidateAgentSlug verifies the readable, URL-safe public identifier of an Agent.
func ValidateAgentSlug(value string) error {
	if len(value) < 3 || len(value) > 63 || !agentSlugPattern.MatchString(value) {
		return fmt.Errorf("Agent slug must be 3-63 lowercase letters, digits, or single hyphens, starting with a letter")
	}
	return nil
}

// Validate verifies the stable, DNS-safe metadata.name format for a Platform resource.
func Validate(resource Resource, value string) error {
	prefix, ok := idPrefixes[resource]
	if !ok {
		return fmt.Errorf("unknown identity resource %q", resource)
	}
	if len(value) > 63 {
		return fmt.Errorf("%s ID must be at most 63 characters", resource)
	}
	if resource == Agent && externalAgentIDPattern.MatchString(value) {
		return nil
	}
	if len(value) <= len(prefix) || value[:len(prefix)] != prefix {
		if resource == Agent {
			return fmt.Errorf("Agent ID must be a 32-character lowercase alphanumeric app ID or start with %q", prefix)
		}
		return fmt.Errorf("%s ID must start with %q", resource, prefix)
	}
	if !idSuffixPattern.MatchString(value[len(prefix):]) {
		return fmt.Errorf("%s ID suffix must contain lowercase DNS-safe letters, digits, or hyphens", resource)
	}
	return nil
}

// NewRuntimeID returns an AgentRuntime ID with 128 bits of cryptographic entropy.
func NewRuntimeID() (string, error) {
	return newRuntimeID(rand.Reader)
}

// EnsureRuntimeID keeps an already persisted Runtime ID stable across reconcile retries.
// It creates a new ID only before an AgentRuntime has been persisted with metadata.name.
func EnsureRuntimeID(existing string) (string, error) {
	return ensureRuntimeID(existing, rand.Reader)
}

func ensureRuntimeID(existing string, source io.Reader) (string, error) {
	if existing != "" {
		if err := Validate(AgentRuntime, existing); err != nil {
			return "", err
		}
		return existing, nil
	}
	return newRuntimeID(source)
}

func newRuntimeID(source io.Reader) (string, error) {
	entropy := make([]byte, runtimeEntropyBytes)
	if _, err := io.ReadFull(source, entropy); err != nil {
		return "", fmt.Errorf("read AgentRuntime ID entropy: %w", err)
	}
	suffix := runtimeEncoding.EncodeToString(entropy)
	// Base32 emits uppercase characters; Kubernetes names are lowercase DNS labels.
	for i := range suffix {
		if suffix[i] >= 'A' && suffix[i] <= 'Z' {
			encoded := []byte(suffix)
			for j := range encoded {
				if encoded[j] >= 'A' && encoded[j] <= 'Z' {
					encoded[j] += 'a' - 'A'
				}
			}
			suffix = string(encoded)
			break
		}
	}
	return "rt-" + suffix, nil
}
