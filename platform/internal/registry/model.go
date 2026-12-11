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

// Package registry stores rebuildable routing facts derived from Kubernetes resources.
package registry

import (
	"context"
	"time"
)

// RevisionRoute is the control-plane routing intent for one AgentRevision.
type RevisionRoute struct {
	RevisionID    string `json:"revision_id"`
	Version       string `json:"version"`
	Lifecycle     string `json:"lifecycle"`
	Replicas      int32  `json:"replicas"`
	TrafficWeight int32  `json:"traffic_weight"`
}

// AgentRecord is the rebuildable routing intent for an Agent.
type AgentRecord struct {
	ResourceVersion       string          `json:"-"`
	AgentID               string          `json:"agent_id"`
	AgentSlug             string          `json:"agent_slug,omitempty"`
	ServingState          string          `json:"serving_state"`
	RuntimeState          string          `json:"runtime_state"`
	RuntimeAllocationMode string          `json:"runtime_allocation_mode"`
	Revisions             []RevisionRoute `json:"revisions"`
}

// RuntimeRecord is a routable Runtime endpoint tied to an immutable Worker Pod UID.
type RuntimeRecord struct {
	AgentID        string `json:"agent_id"`
	RevisionID     string `json:"revision_id"`
	RuntimeID      string `json:"runtime_id"`
	State          string `json:"state"`
	WorkerPoolID   string `json:"worker_pool_id"`
	WorkerPodName  string `json:"worker_pod_name"`
	WorkerPodUID   string `json:"worker_pod_uid"`
	Endpoint       string `json:"url"`
	AllocationMode string `json:"allocation_mode"`
}

// RuntimeActivity is the atomic data-plane admission and in-flight request state.
type RuntimeActivity struct {
	Accepting      bool  `json:"accepting"`
	ActiveRequests int64 `json:"active_requests"`
}

// WorkerPodRecord is the scheduling load published for one Worker Pod instance.
type WorkerPodRecord struct {
	Name             string `json:"name"`
	UID              string `json:"uid"`
	State            string `json:"state"`
	AssignedRuntimes int    `json:"assigned_runtimes"`
}

// WorkerPoolRecord is the rebuildable membership and load view of a WorkerPool.
type WorkerPoolRecord struct {
	WorkerPoolID string            `json:"worker_pool_id"`
	Pods         []WorkerPodRecord `json:"pods"`
}

// RouteBinding is the non-rebuildable sticky data-plane binding for one client route.
type RouteBinding struct {
	RouteID            string     `json:"route_id"`
	AgentID            string     `json:"agent_id"`
	RevisionID         string     `json:"revision_id"`
	Version            string     `json:"version"`
	RuntimeID          string     `json:"runtime_id"`
	WorkerPodUID       string     `json:"worker_pod_uid"`
	Endpoint           string     `json:"endpoint"`
	State              RouteState `json:"state"`
	BindingEpoch       int64      `json:"binding_epoch"`
	CreatedAt          time.Time  `json:"created_at"`
	LastSeenAt         time.Time  `json:"last_seen_at"`
	DormantAt          time.Time  `json:"dormant_at,omitempty"`
	RouteReactivatedAt time.Time  `json:"route_reactivated_at,omitempty"`
	ExpiresAt          time.Time  `json:"expires_at"`
	AbsoluteExpiresAt  time.Time  `json:"absolute_expires_at"`
}

// RouteState is the externally observable lifecycle of a sticky Route.
type RouteState string

const (
	RouteStateActive   RouteState = "Active"
	RouteStateDormant  RouteState = "Dormant"
	RouteStateReleased RouteState = "Released"

	// Deprecated aliases keep old callers source-compatible during migration.
	RouteStateBound      RouteState = RouteStateActive
	RouteStateRecovering RouteState = RouteStateDormant
	RouteStateLost       RouteState = RouteStateReleased
	RouteStateExpired    RouteState = RouteStateReleased
)

// RouteRuntimeRequest is a non-rebuildable request to provision one exclusive Runtime.
type RouteRuntimeRequest struct {
	RouteID    string    `json:"route_id"`
	AgentID    string    `json:"agent_id"`
	RevisionID string    `json:"revision_id"`
	Version    string    `json:"version"`
	RuntimeID  string    `json:"runtime_id"`
	CreatedAt  time.Time `json:"created_at"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// RoutePolicy controls when an Active route becomes Dormant.
// MaxLifetime is retained for configuration compatibility and no longer deletes routes.
type RoutePolicy struct {
	IdleTimeout time.Duration
	MaxLifetime time.Duration
}

// RouteStore is the data-plane routing contract used by Dispatcher.
type RouteStore interface {
	BindRoute(context.Context, string, string, time.Time, RoutePolicy) (RouteBinding, error)
	ResolveRoute(context.Context, string, string, time.Time, RoutePolicy) (RouteBinding, error)
	RenewRoute(context.Context, string, string, string, time.Time, RoutePolicy) error
}

// RouteAllocator is the Dispatcher contract for exclusive binding and elastic provisioning.
type RouteAllocator interface {
	RouteStore
	ResolveAgentIdentifier(context.Context, string) (string, error)
	RequestRouteRuntime(context.Context, string, string, string, time.Time, RoutePolicy) (RouteRuntimeRequest, error)
	ResolveRuntime(context.Context, string, string) (RuntimeRecord, error)
	ResolveAgentRuntime(context.Context, string) (RuntimeRecord, error)
	BeginRuntimeRequest(context.Context, string) (RuntimeActivity, error)
	EndRuntimeRequest(context.Context, string) (RuntimeActivity, error)
}

// RouteProvisionStore coordinates route-owned Runtime creation with the control plane.
type RouteProvisionStore interface {
	RequestRouteRuntime(context.Context, string, string, string, time.Time, RoutePolicy) (RouteRuntimeRequest, error)
	PendingRouteRuntimes(context.Context, int64) ([]RouteRuntimeRequest, error)
	AcknowledgeRouteRuntime(context.Context, string, string) error
	RouteRuntimeClaimActive(context.Context, string) (bool, error)
}

// RouteLifecycleStore coordinates persistent Route sleep, wake, and explicit release.
type RouteLifecycleStore interface {
	GetRoute(context.Context, string) (RouteBinding, error)
	GetRuntimeRoute(context.Context, string) (RouteBinding, bool, error)
	PendingDormantRoutes(context.Context, int64) ([]RouteBinding, error)
	PendingWakeRoutes(context.Context, int64) ([]RouteBinding, error)
	PendingReleasedRoutes(context.Context, int64) ([]RouteBinding, error)
	MarkIdleRoutes(context.Context, time.Time, time.Duration, int64) (int, error)
	RequestRouteDormant(context.Context, string, string, time.Time) (RouteBinding, error)
	RequestRouteWake(context.Context, string, string, time.Time) (RouteBinding, error)
	AcknowledgeRouteDormant(context.Context, string, string) error
	ActivateRoute(context.Context, string, string, time.Time) (RouteBinding, error)
	ReleaseRoute(context.Context, string, string, time.Time) (RouteBinding, error)
	ReleaseAgentRoutes(context.Context, string, string, time.Time) (int, error)
	ReleaseRuntimeRoute(context.Context, string, string, time.Time) (RouteBinding, bool, error)
	AcknowledgeRouteRelease(context.Context, string, string) error
}

// RuntimeStore is the subset required by the AgentRuntime controller.
type RuntimeStore interface {
	UpsertRuntime(context.Context, RuntimeRecord) error
	RemoveRuntime(context.Context, string, string) error
}

// RuntimeDrainStore coordinates safe process stop and deletion with Dispatcher.
type RuntimeDrainStore interface {
	BeginRuntimeDrain(context.Context, string, string) (RuntimeActivity, error)
	GetRuntimeActivity(context.Context, string) (RuntimeActivity, error)
}

// AgentRoutingStore reads and writes the routing intent used by Dispatcher.
type AgentRoutingStore interface {
	UpsertAgent(context.Context, AgentRecord) error
	GetAgentRouting(context.Context, string) (AgentRecord, error)
}

// AgentStore is the subset required by the Agent controller.
type AgentStore interface {
	UpsertAgent(context.Context, AgentRecord) error
	RemoveAgent(context.Context, string) error
}

// WorkerPoolStore is the subset required by the WorkerPool controller.
type WorkerPoolStore interface {
	UpsertWorkerPool(context.Context, WorkerPoolRecord) error
	RemoveWorkerPool(context.Context, string) error
}

// Store is the complete rebuildable Registry contract used by the controller manager.
type Store interface {
	RuntimeStore
	RuntimeDrainStore
	AgentStore
	WorkerPoolStore
}

// NoopStore keeps Redis optional for local bootstrap and existing installations.
type NoopStore struct{}

// UpsertRuntime implements RuntimeStore.
func (NoopStore) UpsertRuntime(context.Context, RuntimeRecord) error { return nil }

// RemoveRuntime implements RuntimeStore.
func (NoopStore) RemoveRuntime(context.Context, string, string) error { return nil }

// BeginRuntimeDrain implements RuntimeDrainStore.
func (NoopStore) BeginRuntimeDrain(context.Context, string, string) (RuntimeActivity, error) {
	return RuntimeActivity{}, nil
}

// GetRuntimeActivity implements RuntimeDrainStore.
func (NoopStore) GetRuntimeActivity(context.Context, string) (RuntimeActivity, error) {
	return RuntimeActivity{}, nil
}

// BeginRuntimeRequest implements RouteAllocator.
func (NoopStore) BeginRuntimeRequest(context.Context, string) (RuntimeActivity, error) {
	return RuntimeActivity{Accepting: true, ActiveRequests: 1}, nil
}

// EndRuntimeRequest implements RouteAllocator.
func (NoopStore) EndRuntimeRequest(context.Context, string) (RuntimeActivity, error) {
	return RuntimeActivity{Accepting: true}, nil
}

// ResolveAgentIdentifier implements RouteAllocator for local bootstrap.
func (NoopStore) ResolveAgentIdentifier(_ context.Context, identifier string) (string, error) {
	return identifier, nil
}

// UpsertAgent implements AgentStore.
func (NoopStore) UpsertAgent(context.Context, AgentRecord) error { return nil }

// RemoveAgent implements AgentStore.
func (NoopStore) RemoveAgent(context.Context, string) error { return nil }

// UpsertWorkerPool implements WorkerPoolStore.
func (NoopStore) UpsertWorkerPool(context.Context, WorkerPoolRecord) error { return nil }

// RemoveWorkerPool implements WorkerPoolStore.
func (NoopStore) RemoveWorkerPool(context.Context, string) error { return nil }

// AgentDeletionBarrierStore synchronously disables shared admission before cleanup.
type AgentDeletionBarrierStore interface {
	ConfirmAgentDeletionOffline(context.Context, string, string) error
}
