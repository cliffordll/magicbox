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

package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

type fakePersistentRouteStore struct {
	pending  []registry.RouteRuntimeRequest
	dormant  []registry.RouteBinding
	wake     []registry.RouteBinding
	released []registry.RouteBinding
	active   []string
}

func (f *fakePersistentRouteStore) GetRoute(context.Context, string) (registry.RouteBinding, error) {
	return registry.RouteBinding{}, nil
}
func (f *fakePersistentRouteStore) GetRuntimeRoute(
	context.Context, string,
) (registry.RouteBinding, bool, error) {
	return registry.RouteBinding{}, false, nil
}

func (f *fakePersistentRouteStore) RequestRouteRuntime(
	context.Context, string, string, string, time.Time, registry.RoutePolicy,
) (registry.RouteRuntimeRequest, error) {
	return registry.RouteRuntimeRequest{}, nil
}

func (f *fakePersistentRouteStore) PendingRouteRuntimes(
	context.Context, int64,
) ([]registry.RouteRuntimeRequest, error) {
	return append([]registry.RouteRuntimeRequest(nil), f.pending...), nil
}

func (f *fakePersistentRouteStore) AcknowledgeRouteRuntime(
	context.Context, string, string,
) error {
	return nil
}

func (f *fakePersistentRouteStore) RouteRuntimeClaimActive(context.Context, string) (bool, error) {
	return true, nil
}

func (f *fakePersistentRouteStore) PendingDormantRoutes(
	context.Context, int64,
) ([]registry.RouteBinding, error) {
	return append([]registry.RouteBinding(nil), f.dormant...), nil
}

func (f *fakePersistentRouteStore) PendingWakeRoutes(
	context.Context, int64,
) ([]registry.RouteBinding, error) {
	return append([]registry.RouteBinding(nil), f.wake...), nil
}

func (f *fakePersistentRouteStore) PendingReleasedRoutes(
	context.Context, int64,
) ([]registry.RouteBinding, error) {
	return append([]registry.RouteBinding(nil), f.released...), nil
}

func (f *fakePersistentRouteStore) MarkIdleRoutes(
	context.Context, time.Time, time.Duration, int64,
) (int, error) {
	return 0, nil
}

func (f *fakePersistentRouteStore) RequestRouteDormant(
	context.Context, string, string, time.Time,
) (registry.RouteBinding, error) {
	return registry.RouteBinding{}, nil
}

func (f *fakePersistentRouteStore) RequestRouteWake(
	context.Context, string, string, time.Time,
) (registry.RouteBinding, error) {
	return registry.RouteBinding{}, nil
}

func (f *fakePersistentRouteStore) AcknowledgeRouteDormant(context.Context, string, string) error {
	return nil
}

func (f *fakePersistentRouteStore) ActivateRoute(
	_ context.Context, routeID, runtimeID string, _ time.Time,
) (registry.RouteBinding, error) {
	f.active = append(f.active, routeID+"/"+runtimeID)
	return registry.RouteBinding{RouteID: routeID, RuntimeID: runtimeID, State: registry.RouteStateActive}, nil
}

func (f *fakePersistentRouteStore) ReleaseRoute(
	context.Context, string, string, time.Time,
) (registry.RouteBinding, error) {
	return registry.RouteBinding{}, nil
}

func (f *fakePersistentRouteStore) ReleaseAgentRoutes(
	context.Context, string, string, time.Time,
) (int, error) {
	return 0, nil
}
func (f *fakePersistentRouteStore) ReleaseRuntimeRoute(
	context.Context, string, string, time.Time,
) (registry.RouteBinding, bool, error) {
	return registry.RouteBinding{}, false, nil
}

func (f *fakePersistentRouteStore) AcknowledgeRouteRelease(context.Context, string, string) error {
	return nil
}

var _ registry.RouteProvisionStore = (*fakePersistentRouteStore)(nil)
var _ registry.RouteLifecycleStore = (*fakePersistentRouteStore)(nil)

func TestRouteRuntimeProvisionerCreatesRunningPersistentRuntimeWithoutOwnerReference(t *testing.T) {
	scheme := persistentRouteTestScheme(t)
	agent := &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: "ag-persistent"},
		Spec: platformv1alpha1.AgentSpec{
			WorkerPoolRef:   "wp-persistent",
			PlacementPolicy: platformv1alpha1.PlacementPolicyPackByRevision,
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(agent).Build()
	store := &fakePersistentRouteStore{pending: []registry.RouteRuntimeRequest{{
		RouteID: "route-persistent", AgentID: agent.Name,
		RevisionID: "rev-persistent", RuntimeID: "rt-persistent",
	}}}
	provisioner := &RouteRuntimeProvisioner{
		Client: kubeClient, Store: store, LifecycleStore: store,
	}

	if err := provisioner.Process(context.Background()); err != nil {
		t.Fatalf("Process() error = %v", err)
	}
	created := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-persistent"}, created); err != nil {
		t.Fatalf("get persistent Runtime: %v", err)
	}
	if len(created.OwnerReferences) != 0 {
		t.Fatalf("persistent Runtime ownerReferences = %#v", created.OwnerReferences)
	}
	if created.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
		t.Fatalf("persistent Runtime desiredState = %q", created.Spec.DesiredState)
	}
}

func TestRouteRuntimeProvisionerDormancyDoesNotChangeRuntimeIntent(t *testing.T) {
	scheme := persistentRouteTestScheme(t)
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-dormant"},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AllocationMode: platformv1alpha1.RuntimeAllocationRoute,
			AgentRef:       "ag-persistent", RevisionRef: "rev-persistent",
			DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
		Status: platformv1alpha1.AgentRuntimeStatus{Phase: platformv1alpha1.AgentRuntimePhaseRunning},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}).
		WithObjects(runtimeObject).Build()
	store := &fakePersistentRouteStore{dormant: []registry.RouteBinding{{
		RouteID: "route-dormant", AgentID: runtimeObject.Spec.AgentRef,
		RevisionID: runtimeObject.Spec.RevisionRef, RuntimeID: runtimeObject.Name,
		State: registry.RouteStateDormant,
	}}}
	provisioner := &RouteRuntimeProvisioner{Client: kubeClient, Store: store, LifecycleStore: store}

	if err := provisioner.Process(context.Background()); err != nil {
		t.Fatalf("Process() error = %v", err)
	}
	updated := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: runtimeObject.Name}, updated); err != nil {
		t.Fatalf("get Dormant Runtime: %v", err)
	}
	if updated.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning ||
		updated.Annotations[routeDormantAnnotation] != "" {
		t.Fatalf("Dormant Runtime = %#v", updated)
	}
}

func TestRouteRuntimeProvisionerWakeActivatesOriginalRuntimeID(t *testing.T) {
	scheme := persistentRouteTestScheme(t)
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-original"},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AllocationMode: platformv1alpha1.RuntimeAllocationRoute,
			AgentRef:       "ag-persistent", RevisionRef: "rev-persistent",
			DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
		Status: platformv1alpha1.AgentRuntimeStatus{Phase: platformv1alpha1.AgentRuntimePhaseRunning},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}).
		WithObjects(runtimeObject).Build()
	store := &fakePersistentRouteStore{wake: []registry.RouteBinding{{
		RouteID: "route-wake", AgentID: runtimeObject.Spec.AgentRef,
		RevisionID: runtimeObject.Spec.RevisionRef, RuntimeID: runtimeObject.Name,
		State: registry.RouteStateDormant,
	}}}
	provisioner := &RouteRuntimeProvisioner{Client: kubeClient, Store: store, LifecycleStore: store}

	if err := provisioner.Process(context.Background()); err != nil {
		t.Fatalf("Process() error = %v", err)
	}
	if len(store.active) != 1 || store.active[0] != "route-wake/rt-original" {
		t.Fatalf("activated Routes = %#v", store.active)
	}
}

func TestRouteRuntimeProvisionerWakeDoesNotStartStoppedRuntime(t *testing.T) {
	scheme := persistentRouteTestScheme(t)
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-user-stopped"},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AllocationMode: platformv1alpha1.RuntimeAllocationRoute,
			AgentRef:       "ag-persistent", RevisionRef: "rev-persistent",
			DesiredState: platformv1alpha1.RuntimeStateStopped,
		},
		Status: platformv1alpha1.AgentRuntimeStatus{Phase: platformv1alpha1.AgentRuntimePhaseStopped},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}).
		WithObjects(runtimeObject).Build()
	store := &fakePersistentRouteStore{wake: []registry.RouteBinding{{
		RouteID: "route-stopped", AgentID: runtimeObject.Spec.AgentRef,
		RevisionID: runtimeObject.Spec.RevisionRef, RuntimeID: runtimeObject.Name,
		State: registry.RouteStateDormant,
	}}}
	provisioner := &RouteRuntimeProvisioner{Client: kubeClient, Store: store, LifecycleStore: store}

	if err := provisioner.Process(context.Background()); err != nil {
		t.Fatalf("Process() error = %v", err)
	}
	updated := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: runtimeObject.Name}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped {
		t.Fatalf("stopped Runtime desiredState = %q", updated.Spec.DesiredState)
	}
	if len(store.active) != 0 {
		t.Fatalf("activated Routes = %#v, want none", store.active)
	}
}

func TestRouteRuntimeProvisionerQuarantinesReleasedRuntime(t *testing.T) {
	scheme := persistentRouteTestScheme(t)
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-released"},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AllocationMode: platformv1alpha1.RuntimeAllocationRoute,
			AgentRef:       "ag-persistent", RevisionRef: "rev-persistent",
			DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runtimeObject).Build()
	store := &fakePersistentRouteStore{released: []registry.RouteBinding{{
		RouteID: "route-released", AgentID: runtimeObject.Spec.AgentRef,
		RevisionID: runtimeObject.Spec.RevisionRef, RuntimeID: runtimeObject.Name,
		State: registry.RouteStateReleased,
	}}}
	provisioner := &RouteRuntimeProvisioner{Client: kubeClient, Store: store, LifecycleStore: store}

	if err := provisioner.Process(context.Background()); err != nil {
		t.Fatalf("Process() error = %v", err)
	}
	updated := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: runtimeObject.Name}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Annotations[routeQuarantineAnnotation] != "route-released" {
		t.Fatalf("quarantine annotation = %#v", updated.Annotations)
	}
	if updated.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
		t.Fatalf("released Runtime desiredState = %q", updated.Spec.DesiredState)
	}
}

func persistentRouteTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Platform scheme: %v", err)
	}
	return scheme
}
