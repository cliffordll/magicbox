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
	"encoding/base64"
	"fmt"
)

const defaultKeyPrefix = "mbox:"

// EncodeSegment returns an unambiguous Redis key segment.
func EncodeSegment(value string) (string, error) {
	if value == "" {
		return "", fmt.Errorf("redis key segment cannot be empty")
	}
	return base64.RawURLEncoding.EncodeToString([]byte(value)), nil
}

type keyBuilder struct{ prefix string }

func newKeyBuilder(prefix string) keyBuilder {
	if prefix == "" {
		prefix = defaultKeyPrefix
	}
	return keyBuilder{prefix: prefix}
}

func (b keyBuilder) segment(value string) (string, error) { return EncodeSegment(value) }

func (b keyBuilder) agentRouting(agentID string) (string, error) {
	id, err := b.segment(agentID)
	if err != nil {
		return "", err
	}
	return b.prefix + "agent:" + id + ":routing", nil
}

func (b keyBuilder) agentIdentifiers() string { return b.prefix + "agents:identifiers" }

func (b keyBuilder) revisionRuntimes(agentID, revisionID string) (string, error) {
	agent, err := b.segment(agentID)
	if err != nil {
		return "", err
	}
	revision, err := b.segment(revisionID)
	if err != nil {
		return "", err
	}
	return b.prefix + "agent:" + agent + ":revision:" + revision + ":runtimes", nil
}

func (b keyBuilder) agentRevisionSequence(agentID string) (string, error) {
	id, err := b.segment(agentID)
	if err != nil {
		return "", err
	}
	return b.prefix + "agent:" + id + ":revision-sequence", nil
}

func (b keyBuilder) revisionRuntimeSequence(agentID, revisionID string) (string, error) {
	agent, err := b.segment(agentID)
	if err != nil {
		return "", err
	}
	revision, err := b.segment(revisionID)
	if err != nil {
		return "", err
	}
	return b.prefix + "agent:" + agent + ":revision:" + revision + ":runtime-sequence", nil
}

func (b keyBuilder) revisionField(revisionID string) (string, error) {
	id, err := b.segment(revisionID)
	if err != nil {
		return "", err
	}
	return "revision:" + id, nil
}

func (b keyBuilder) route(routeID string) (string, error) {
	id, err := b.segment(routeID)
	if err != nil {
		return "", err
	}
	return b.prefix + "route:" + id, nil
}

func (b keyBuilder) pendingRouteRuntimes() string {
	return b.prefix + "routes:pending-runtimes"
}

func (b keyBuilder) pendingDormantRoutes() string {
	return b.prefix + "routes:pending-dormancy"
}

func (b keyBuilder) pendingWakeRoutes() string {
	return b.prefix + "routes:pending-wakeups"
}

func (b keyBuilder) pendingReleasedRoutes() string {
	return b.prefix + "routes:pending-releases"
}

func (b keyBuilder) runtime(runtimeID, suffix string) (string, error) {
	id, err := b.segment(runtimeID)
	if err != nil {
		return "", err
	}
	return b.prefix + "runtime:" + id + ":" + suffix, nil
}

func (b keyBuilder) runtimeRouteClaim(runtimeID string) (string, error) {
	return b.runtime(runtimeID, "route-claim")
}

func (b keyBuilder) runtimeActivity(runtimeID string) (string, error) {
	return b.runtime(runtimeID, "activity")
}

func (b keyBuilder) workerPoolPods(poolID string) (string, error) {
	id, err := b.segment(poolID)
	if err != nil {
		return "", err
	}
	return b.prefix + "workerpool:" + id + ":pods", nil
}

func (b keyBuilder) workerPodLoad(uid string) (string, error) {
	id, err := b.segment(uid)
	if err != nil {
		return "", err
	}
	return b.prefix + "workerpod:" + id + ":load", nil
}
