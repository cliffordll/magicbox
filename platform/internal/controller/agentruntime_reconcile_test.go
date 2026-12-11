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
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/cleanupresult"
	"github.com/cliffordll/magicbox/platform/internal/manager"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

type fakeRuntimeManager struct {
	deletionFixture bool
	createStatus    manager.RuntimeStatus
	createErr       error
	getStatus       manager.RuntimeStatus
	getErr          error
	startStatus     manager.RuntimeStatus
	startErr        error
	stopStatus      manager.RuntimeStatus
	stopErr         error
	resetStatus     manager.RuntimeStatus
	resetErr        error
	deleteErr       error
	capacityStatus  manager.CapacityStatus
	capacityErr     error
	createIDs       []string
	createRequests  []manager.CreateRuntimeRequest
	startCalls      int
	stopCalls       int
	resetCalls      int
	deleteCalls     int
	order           *[]string
}

func (f *fakeRuntimeManager) Health(context.Context) error { return nil }
func (f *fakeRuntimeManager) Capacity(context.Context) (manager.CapacityStatus, error) {
	return f.capacityStatus, f.capacityErr
}

type fakeManagerFactory map[string]manager.RuntimeClient

func (f fakeManagerFactory) ClientFor(endpoint string) (manager.RuntimeClient, error) {
	managerClient, ok := f[endpoint]
	if !ok {
		return nil, errors.New("Manager endpoint is not registered: " + endpoint)
	}
	return managerClient, nil
}
func (f *fakeRuntimeManager) CreateRuntime(_ context.Context, _ string, request manager.CreateRuntimeRequest) (manager.RuntimeStatus, error) {
	f.createIDs = append(f.createIDs, request.RuntimeID)
	f.createRequests = append(f.createRequests, request)
	return f.createStatus, f.createErr
}
func (f *fakeRuntimeManager) GetRuntime(context.Context, string, string) (manager.RuntimeStatus, error) {
	if f.getErr == nil && f.getStatus.RuntimeID == "" {
		if f.deletionFixture && (f.deleteCalls == 0 || f.deleteErr != nil) {
			return manager.RuntimeStatus{AgentID: testAgentID, RuntimeID: testRuntimeID, State: manager.RuntimeRunning}, nil
		}
		return manager.RuntimeStatus{}, &manager.APIError{StatusCode: http.StatusNotFound, Detail: "not found"}
	}
	return f.getStatus, f.getErr
}
func (f *fakeRuntimeManager) StartRuntime(context.Context, string, string) (manager.RuntimeStatus, error) {
	f.startCalls++
	return f.startStatus, f.startErr
}
func (f *fakeRuntimeManager) StopRuntime(context.Context, string, string) (manager.RuntimeStatus, error) {
	f.stopCalls++
	if f.order != nil {
		*f.order = append(*f.order, "stop")
	}
	return f.stopStatus, f.stopErr
}
func (f *fakeRuntimeManager) ResetRuntime(context.Context, string, string) (manager.RuntimeStatus, error) {
	f.resetCalls++
	return f.resetStatus, f.resetErr
}
func (f *fakeRuntimeManager) DeleteRuntime(context.Context, string, string) error {
	f.deleteCalls++
	if f.order != nil {
		*f.order = append(*f.order, "delete")
	}
	return f.deleteErr
}
func (f *fakeRuntimeManager) RuntimeLogs(context.Context, string, string, manager.LogsOptions) (manager.RuntimeLogs, error) {
	return manager.RuntimeLogs{}, nil
}

type fakeRegistry struct {
	records        []registry.RuntimeRecord
	err            error
	order          *[]string
	activeRequests int64
}

func (f *fakeRegistry) UpsertRuntime(_ context.Context, record registry.RuntimeRecord) error {
	f.records = append(f.records, record)
	if f.order != nil {
		*f.order = append(*f.order, "registry-upsert")
	}
	return f.err
}

func TestWorkerAddressChangeRecoversWithoutOldEndpoint(t *testing.T) {
	for _, state := range []manager.RuntimePhase{manager.RuntimeRunning, manager.RuntimeInterrupted, manager.RuntimeStopped, "missing", "unreachable"} {
		t.Run(string(state), func(t *testing.T) {
			scheme, pool, pod, _ := schedulerObjects(t)
			obj := schedulerRuntime("rt-ip-change", platformv1alpha1.PlacementPolicyPackByRevision)
			obj.Status = platformv1alpha1.AgentRuntimeStatus{
				Phase: platformv1alpha1.AgentRuntimePhaseRunning, WorkerPoolRef: pool.Name,
				WorkerPodName: pod.Name, WorkerPodUID: pod.UID, WorkerPodIP: "10.99.0.1",
				ManagerEndpoint: "http://10.99.0.1:8080", DataEndpoint: "http://10.99.0.1:8090/old",
			}
			revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: obj.Spec.RevisionRef},
				Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: obj.Spec.AgentRef, RuntimeSpecRef: "python-default"}}
			mc := readyCapacityManager()
			mc.getStatus = manager.RuntimeStatus{RuntimeID: obj.Name, AgentID: obj.Spec.AgentRef, State: state}
			if state == "missing" {
				mc.getStatus = manager.RuntimeStatus{}
				mc.createStatus = manager.RuntimeStatus{RuntimeID: obj.Name, State: manager.RuntimeRunning}
			}
			if state == "unreachable" {
				mc.getErr = errors.New("connection refused")
			}
			mc.stopStatus = manager.RuntimeStatus{RuntimeID: obj.Name, State: manager.RuntimeStopped}
			mc.startStatus = manager.RuntimeStatus{RuntimeID: obj.Name, State: manager.RuntimeRunning}
			order := []string{}
			store := &fakeRegistry{order: &order}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
				WithObjects(pool, pod, obj, revision).Build()
			r := &AgentRuntimeReconciler{Client: c, Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
				Registry: store, ManagerFactory: fakeManagerFactory{workerEndpoint(pod.Status.PodIP, 8080): mc}}
			req := ctrl.Request{NamespacedName: types.NamespacedName{Name: obj.Name}}
			if _, err := r.Reconcile(context.Background(), req); err != nil {
				t.Fatal(err)
			}
			latest := &platformv1alpha1.AgentRuntime{}
			if err := c.Get(context.Background(), req.NamespacedName, latest); err != nil {
				t.Fatal(err)
			}
			if latest.Status.WorkerPodIP != pod.Status.PodIP || latest.Status.WorkerPodUID != pod.UID ||
				latest.Status.Phase != platformv1alpha1.AgentRuntimePhasePending || len(store.records) != 0 || len(order) != 1 {
				t.Fatalf("address not safely refreshed: %+v, order=%v", latest.Status, order)
			}
			if _, err := r.Reconcile(context.Background(), req); err != nil {
				t.Fatal(err)
			}
			if state == "unreachable" {
				if len(store.records) != 0 || len(mc.createIDs) != 0 {
					t.Fatal("unreachable Manager must not publish or create")
				}
				return
			}
			if len(store.records) != 1 || store.records[0].Endpoint != latest.Status.DataEndpoint || strings.Contains(store.records[0].Endpoint, "10.99.0.1") {
				t.Fatalf("new route not published: %+v", store.records)
			}
			if state == "missing" {
				if len(mc.createIDs) != 1 || mc.createIDs[0] != obj.Name {
					t.Fatal("missing Runtime must recover the same identity")
				}
			} else if len(mc.createIDs) != 0 {
				t.Fatal("existing Runtime was duplicated")
			}
		})
	}
}

func TestWorkerAddressRefreshGuards(t *testing.T) {
	for _, scenario := range []string{"unchanged", "new-uid", "empty-ip", "registry-error", "stopped"} {
		t.Run(scenario, func(t *testing.T) {
			scheme, pool, pod, _ := schedulerObjects(t)
			obj := schedulerRuntime("rt-address-guard", platformv1alpha1.PlacementPolicyPackByRevision)
			obj.Status = platformv1alpha1.AgentRuntimeStatus{
				Phase: platformv1alpha1.AgentRuntimePhaseRunning, WorkerPoolRef: pool.Name,
				WorkerPodName: pod.Name, WorkerPodUID: pod.UID, WorkerPodIP: "10.99.0.1",
				ManagerEndpoint: "http://10.99.0.1:8080", DataEndpoint: "http://10.99.0.1:8090/old",
			}
			store := &fakeRegistry{}
			switch scenario {
			case "unchanged":
				obj.Status.WorkerPodIP = pod.Status.PodIP
			case "new-uid":
				pod.UID = "replacement-pod"
			case "empty-ip":
				pod.Status.PodIP = ""
			case "registry-error":
				store.err = errors.New("registry unavailable")
			case "stopped":
				obj.Spec.DesiredState = platformv1alpha1.RuntimeStateStopped
			}
			mc := readyCapacityManager()
			mc.stopStatus = manager.RuntimeStatus{RuntimeID: obj.Name, State: manager.RuntimeStopped}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &corev1.Pod{}).
				WithObjects(pool, pod, obj).Build()
			r := &AgentRuntimeReconciler{Client: c, Registry: store, WorkloadNamespace: defaultWorkloadNamespace,
				ManagerFactory: fakeManagerFactory{workerEndpoint(pod.Status.PodIP, 8080): mc}}
			changed, err := r.refreshWorkerAddress(context.Background(), obj)
			if (err != nil) != (scenario == "registry-error") {
				t.Fatalf("unexpected error: %v", err)
			}
			if changed != (scenario != "unchanged" && scenario != "new-uid") {
				t.Fatalf("changed=%v", changed)
			}
			latest := &platformv1alpha1.AgentRuntime{}
			key := types.NamespacedName{Name: obj.Name}
			if err := c.Get(context.Background(), key, latest); err != nil {
				t.Fatal(err)
			}
			if scenario != "stopped" && latest.Status.ManagerEndpoint != obj.Status.ManagerEndpoint {
				t.Fatal("unsafe endpoint change")
			}
			if scenario == "stopped" {
				if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatal(err)
				}
				if mc.stopCalls != 1 || len(mc.createIDs) != 0 {
					t.Fatal("stop did not use refreshed Manager")
				}
			}
		})
	}
}

func (f *fakeRegistry) RemoveRuntime(context.Context, string, string) error {
	if f.order != nil {
		*f.order = append(*f.order, "registry")
	}
	return f.err
}

func (f *fakeRegistry) BeginRuntimeDrain(context.Context, string, string) (registry.RuntimeActivity, error) {
	if f.order != nil {
		*f.order = append(*f.order, "registry-drain")
	}
	return registry.RuntimeActivity{ActiveRequests: f.activeRequests}, f.err
}

func (f *fakeRegistry) GetRuntimeActivity(context.Context, string) (registry.RuntimeActivity, error) {
	return registry.RuntimeActivity{Accepting: true, ActiveRequests: f.activeRequests}, f.err
}

func TestAgentRuntimeReconcileUsesStableIDAndPreservesSpec(t *testing.T) {
	reconciler, runtimeObject, runtimeManager := newRuntimeReconciler(t, nil)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: runtimeObject.Name}}
	originalSpec := runtimeObject.DeepCopy().Spec

	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("add finalizer: %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("start Runtime: %v", err)
	}
	runtimeManager.getStatus = manager.RuntimeStatus{
		RuntimeID: runtimeObject.Name, AgentID: runtimeObject.Spec.AgentRef,
		RuntimeSpec: "python-default", State: manager.RuntimeStopped,
	}
	runtimeManager.startStatus = manager.RuntimeStatus{
		RuntimeID: runtimeObject.Name, AgentID: runtimeObject.Spec.AgentRef,
		RuntimeSpec: "python-default", State: manager.RuntimeRunning,
	}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("restart retained Runtime: %v", err)
	}
	if len(runtimeManager.createRequests) != 1 || !reflect.DeepEqual(runtimeManager.createRequests[0].Parameters, map[string]string{"app_model_config_id": "config-123"}) {
		t.Fatalf("CreateRuntime parameters = %#v, want immutable revision parameters", runtimeManager.createRequests)
	}
	if !reflect.DeepEqual(runtimeManager.createIDs, []string{runtimeObject.Name}) || runtimeManager.startCalls != 1 {
		t.Fatalf("create IDs = %v, start calls = %d; want one create and one same-ID start",
			runtimeManager.createIDs, runtimeManager.startCalls)
	}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := reconciler.Get(context.Background(), request.NamespacedName, latest); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(latest.Spec, originalSpec) {
		t.Fatalf("controller changed spec: %#v", latest.Spec)
	}
	if latest.Status.Phase != platformv1alpha1.AgentRuntimePhaseRunning {
		t.Fatalf("phase = %q, want Running", latest.Status.Phase)
	}
	if latest.Status.DataEndpoint != "http://worker/agents/"+testAgentID+"/runtimes/"+testRuntimeID+"/api" {
		t.Fatalf("data endpoint = %q", latest.Status.DataEndpoint)
	}
}

func TestAgentRuntimeReconcileRecoversFailedRuntimeWithoutResettingHome(t *testing.T) {
	reconciler, runtimeObject, runtimeManager := newRuntimeReconciler(t, []string{agentRuntimeFinalizer})
	runtimeManager.getStatus = manager.RuntimeStatus{
		RuntimeID: runtimeObject.Name, AgentID: runtimeObject.Spec.AgentRef,
		RuntimeSpec: testRuntimeSpecRef, State: manager.RuntimeFailed,
	}
	runtimeManager.stopStatus = manager.RuntimeStatus{
		RuntimeID: runtimeObject.Name, AgentID: runtimeObject.Spec.AgentRef,
		RuntimeSpec: testRuntimeSpecRef, State: manager.RuntimeStopped,
	}
	runtimeManager.startStatus = manager.RuntimeStatus{
		RuntimeID: runtimeObject.Name, AgentID: runtimeObject.Spec.AgentRef,
		RuntimeSpec: testRuntimeSpecRef, State: manager.RuntimeStarting,
	}
	result, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: runtimeObject.Name},
	})
	if err != nil {
		t.Fatal(err)
	}
	if runtimeManager.stopCalls != 1 {
		t.Fatal("failed Runtime was not stopped")
	}
	if runtimeManager.startCalls != 1 {
		t.Fatal("failed Runtime was not restarted")
	}
	if runtimeManager.resetCalls != 0 {
		t.Fatal("failed Runtime Home must not be reset")
	}
	if result.RequeueAfter <= 0 {
		t.Fatal("starting Runtime must be checked again")
	}
}

func TestAgentRuntimeManagerErrors(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		wantReason  string
		wantPhase   platformv1alpha1.AgentRuntimePhase
		wantRequeue bool
	}{
		{"conflict", &manager.APIError{StatusCode: http.StatusConflict, Detail: "conflict"}, "ManagerConflict", platformv1alpha1.AgentRuntimePhaseFailed, false},
		{"invalid", &manager.APIError{StatusCode: http.StatusUnprocessableEntity, Detail: "invalid"}, "InvalidRuntimeSpec", platformv1alpha1.AgentRuntimePhaseFailed, false},
		{"capacity", &manager.APIError{StatusCode: http.StatusTooManyRequests, Detail: "full"}, "ManagerCapacityExceeded", platformv1alpha1.AgentRuntimePhasePending, true},
		{"unavailable", &manager.APIError{StatusCode: http.StatusServiceUnavailable, Detail: "down"}, "ManagerUnavailable", platformv1alpha1.AgentRuntimePhasePending, true},
		{"network", errors.New("network timeout"), "ManagerRequestFailed", platformv1alpha1.AgentRuntimePhasePending, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reconciler, runtimeObject, runtimeManager := newRuntimeReconciler(t, []string{agentRuntimeFinalizer})
			runtimeManager.createErr = test.err
			result, err := reconciler.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: runtimeObject.Name},
			})
			if err != nil {
				t.Fatal(err)
			}
			if (result.RequeueAfter > 0) != test.wantRequeue {
				t.Fatalf("requeueAfter = %v", result.RequeueAfter)
			}
			latest := &platformv1alpha1.AgentRuntime{}
			if err := reconciler.Get(context.Background(), types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
				t.Fatal(err)
			}
			condition := meta.FindStatusCondition(latest.Status.Conditions, conditionReady)
			if condition == nil || condition.Reason != test.wantReason {
				t.Fatalf("condition = %#v, want reason %q", condition, test.wantReason)
			}
			if latest.Status.Phase != test.wantPhase {
				t.Fatalf("phase = %q, want %q", latest.Status.Phase, test.wantPhase)
			}
		})
	}
}

func TestScheduledRuntimeReleasesBindingWhenManagerIsFull(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	runtimeObject := schedulerRuntime("rt-capacity-retry", platformv1alpha1.PlacementPolicyPackByRevision)
	runtimeObject.Status = platformv1alpha1.AgentRuntimeStatus{
		Phase:           platformv1alpha1.AgentRuntimePhaseAssigned,
		WorkerPoolRef:   testWorkerPoolID,
		WorkerPodName:   "worker-full",
		WorkerPodUID:    "worker-full-uid",
		WorkerPodIP:     "10.0.0.10",
		ManagerEndpoint: "http://10.0.0.10:8080",
		DataEndpoint:    "http://10.0.0.10:8090/agents/test/api",
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}).
		WithObjects(runtimeObject).Build()
	reconciler := &AgentRuntimeReconciler{
		Client: kubeClient, APIReader: kubeClient,
		ManagerFactory: fakeManagerFactory{}, RequeueAfter: time.Millisecond,
	}

	result, err := reconciler.handleManagerError(context.Background(), runtimeObject.Name,
		&manager.APIError{StatusCode: http.StatusTooManyRequests, Detail: "full"})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 {
		t.Fatalf("result = %#v, want retry", result)
	}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.WorkerPodUID != "" || latest.Status.WorkerPodName != "" ||
		latest.Status.ManagerEndpoint != "" || latest.Status.DataEndpoint != "" {
		t.Fatalf("full Manager binding was not released: %#v", latest.Status)
	}
	condition := meta.FindStatusCondition(latest.Status.Conditions, conditionReady)
	if latest.Status.Phase != platformv1alpha1.AgentRuntimePhasePending ||
		condition == nil || condition.Reason != "ManagerCapacityExceeded" {
		t.Fatalf("status = %#v, want Pending ManagerCapacityExceeded", latest.Status)
	}
}

func TestAgentRuntimeDeleteRemovesRegistryBeforeManagerDelete(t *testing.T) {
	order := []string{}
	reconciler, runtimeObject, runtimeManager := newRuntimeReconciler(t, []string{agentRuntimeFinalizer})
	runtimeManager.deletionFixture = true
	runtimeManager.order = &order
	reconciler.Registry = &fakeRegistry{order: &order}
	latest := &platformv1alpha1.AgentRuntime{}
	key := types.NamespacedName{Name: runtimeObject.Name}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Delete(context.Background(), latest); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(order, []string{"registry-drain", "registry", "stop", "delete"}) {
		t.Fatalf("cleanup order = %v", order)
	}
}

func TestAgentRuntimeStopWaitsForActiveRequestsToDrain(t *testing.T) {
	reconciler, runtimeObject, runtimeManager := newRuntimeReconciler(
		t, []string{agentRuntimeFinalizer},
	)
	runtimeManager.stopStatus = manager.RuntimeStatus{
		AgentID: testAgentID, RuntimeID: testRuntimeID,
		RuntimeSpec: testRuntimeSpecRef, State: manager.RuntimeStopped,
	}
	registryStore := &fakeRegistry{activeRequests: 1}
	reconciler.Registry = registryStore
	key := types.NamespacedName{Name: runtimeObject.Name}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	latest.Spec.DesiredState = platformv1alpha1.RuntimeStateStopped
	if err := reconciler.Update(context.Background(), latest); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.stopCalls != 0 {
		t.Fatalf("stop calls = %d, want 0 while request is active", runtimeManager.stopCalls)
	}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.Phase != platformv1alpha1.AgentRuntimePhaseDraining ||
		latest.Status.ActiveRequests != 1 || latest.Status.AcceptingRequests {
		t.Fatalf("draining status = %#v", latest.Status)
	}
	registryStore.activeRequests = 0
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.stopCalls != 1 {
		t.Fatalf("stop calls = %d, want 1 after drain", runtimeManager.stopCalls)
	}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.Phase != platformv1alpha1.AgentRuntimePhaseStopped {
		t.Fatalf("phase = %q, want Stopped after drain", latest.Status.Phase)
	}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.stopCalls != 1 {
		t.Fatalf("stop calls = %d, want stopped reconcile to be idempotent", runtimeManager.stopCalls)
	}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.Phase != platformv1alpha1.AgentRuntimePhaseStopped {
		t.Fatalf("phase = %q, want stable Stopped", latest.Status.Phase)
	}
}

func TestAgentRuntimeForceStopDoesNotWaitForActiveRequests(t *testing.T) {
	reconciler, runtimeObject, runtimeManager := newRuntimeReconciler(
		t, []string{agentRuntimeFinalizer},
	)
	runtimeManager.stopStatus = manager.RuntimeStatus{
		AgentID: testAgentID, RuntimeID: testRuntimeID,
		RuntimeSpec: testRuntimeSpecRef, State: manager.RuntimeStopped,
	}
	reconciler.Registry = &fakeRegistry{activeRequests: 2}
	key := types.NamespacedName{Name: runtimeObject.Name}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	latest.Spec.DesiredState = platformv1alpha1.RuntimeStateStopped
	if latest.Annotations == nil {
		latest.Annotations = map[string]string{}
	}
	latest.Annotations["platform.mbox.local/termination-mode"] = "force"
	if err := reconciler.Update(context.Background(), latest); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.stopCalls != 1 {
		t.Fatalf("stop calls = %d, want immediate force stop", runtimeManager.stopCalls)
	}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.Phase != platformv1alpha1.AgentRuntimePhaseStopped {
		t.Fatalf("phase = %q, want Stopped", latest.Status.Phase)
	}
	if runtimeManager.deleteCalls != 0 {
		t.Fatalf("stop deleted the retained Runtime %d time(s)", runtimeManager.deleteCalls)
	}
	if err := reconciler.Get(context.Background(), key, &platformv1alpha1.AgentRuntime{}); err != nil {
		t.Fatalf("stop removed the AgentRuntime object: %v", err)
	}
}

func TestAgentRuntimeDeleteWaitsWhenRegistryRemovalFails(t *testing.T) {
	reconciler, runtimeObject, runtimeManager := newRuntimeReconciler(t, []string{agentRuntimeFinalizer})
	reconciler.Registry = &fakeRegistry{err: errors.New("registry unavailable")}
	latest := &platformv1alpha1.AgentRuntime{}
	key := types.NamespacedName{Name: runtimeObject.Name}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Delete(context.Background(), latest); err != nil {
		t.Fatal(err)
	}
	result, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 {
		t.Fatalf("result = %#v, want scheduled automatic cleanup retry", result)
	}
	if runtimeManager.deleteCalls != 0 {
		t.Fatalf("delete calls = %d, want 0", runtimeManager.deleteCalls)
	}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Annotations[cleanupAttemptsKey] != "1" {
		t.Fatalf("cleanup attempts = %q, want 1", latest.Annotations[cleanupAttemptsKey])
	}
	if latest.Annotations["platform.mbox.local/cleanup-next-at"] == "" {
		t.Fatal("cleanup retry time was not persisted")
	}
}

func TestAgentRuntimeDeleteSkipsStaleManagerWhenWorkerIsGone(t *testing.T) {
	reconciler, runtimeObject, runtimeManager := newScheduledDeleteReconciler(t, nil)
	recorder := record.NewFakeRecorder(10)
	reconciler.Recorder = recorder
	key := types.NamespacedName{Name: runtimeObject.Name}
	deleteRuntime(t, reconciler, key)

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.deleteCalls != 0 {
		t.Fatalf("delete calls = %d, want 0", runtimeManager.deleteCalls)
	}
	if event := <-recorder.Events; !strings.Contains(event, "WorkerGone") {
		t.Fatalf("event = %q, want WorkerGone", event)
	}
	assertRuntimeDeleted(t, reconciler, key)
}

func TestAgentRuntimeDeleteSkipsManagerWhenWorkerUIDChanged(t *testing.T) {
	pod := cleanupWorkerPod("new-worker-uid")
	reconciler, runtimeObject, runtimeManager := newScheduledDeleteReconciler(t, pod)
	key := types.NamespacedName{Name: runtimeObject.Name}
	deleteRuntime(t, reconciler, key)

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.deleteCalls != 0 {
		t.Fatalf("delete calls = %d, want 0", runtimeManager.deleteCalls)
	}
	assertRuntimeDeleted(t, reconciler, key)
}

func TestAgentRuntimeDeleteFailureSurvivesRestartAndRetriesAutomatically(t *testing.T) {
	r, obj, mc := newRuntimeReconciler(t, []string{agentRuntimeFinalizer})
	currentTime := time.Date(2026, time.December, 10, 10, 0, 0, 0, time.UTC)
	r.Now = func() time.Time { return currentTime }
	registryStore := &fakeRegistry{err: errors.New("registry unavailable")}
	r.Registry = registryStore
	key := types.NamespacedName{Name: obj.Name}
	deleteRuntime(t, r, key)
	first, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	if first.RequeueAfter <= 0 {
		t.Fatalf("first cleanup result = %#v, want automatic retry", first)
	}
	current := &platformv1alpha1.AgentRuntime{}
	if err := r.Get(context.Background(), key, current); err != nil {
		t.Fatal(err)
	}
	if len(current.Finalizers) == 0 || current.Status.LastError == "" || current.Annotations["platform.mbox.local/cleanup-next-at"] == "" {
		t.Fatal("missing retained cleanup failure or retry schedule")
	}
	restarted := &AgentRuntimeReconciler{Client: r.Client, Scheme: r.Scheme, Manager: r.Manager,
		Registry: registryStore, Now: r.Now, WorkloadNamespace: r.WorkloadNamespace}
	result, err := restarted.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 || mc.deleteCalls != 0 {
		t.Fatalf("immediate reconcile = %#v, manager deletes = %d; want wait until persisted retry time", result, mc.deleteCalls)
	}
	registryStore.err = nil
	currentTime = currentTime.Add(first.RequeueAfter)
	if _, err := restarted.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	assertRuntimeDeleted(t, r, key)
}

func TestAgentRuntimeDeleteTreatsManagerNotFoundAsDeleted(t *testing.T) {
	pod := cleanupWorkerPod("old-worker-uid")
	reconciler, runtimeObject, runtimeManager := newScheduledDeleteReconciler(t, pod)
	runtimeManager.deleteErr = &manager.APIError{StatusCode: http.StatusNotFound, Detail: "missing"}
	key := types.NamespacedName{Name: runtimeObject.Name}
	deleteRuntime(t, reconciler, key)

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.deleteCalls != 1 {
		t.Fatalf("delete calls = %d, want 1", runtimeManager.deleteCalls)
	}
	assertRuntimeDeleted(t, reconciler, key)
}

func TestAgentRuntimeDeleteLeavesOfflineOwnedFinalizer(t *testing.T) {
	ctx := context.Background()
	r, obj, mc := newScheduledDeleteReconciler(t, cleanupWorkerPod("old-worker-uid"))
	key := types.NamespacedName{Name: obj.Name}
	if err := r.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	obj.Labels = map[string]string{cleanupresult.OfflineOwnerLabel: "op-offline"}
	if err := r.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	deleteRuntime(t, r, key)
	for range 2 {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Get(ctx, key, obj); err != nil || len(obj.Finalizers) == 0 || obj.Annotations[cleanupresult.ConfirmedAnnotation] != "true" || mc.deleteCalls != 1 {
		t.Fatalf("expected a confirmed cleanup retained for the owner; finalizers=%v deleteCalls=%d err=%v", obj.Finalizers, mc.deleteCalls, err)
	}
}

func TestAgentRuntimeDeleteResumesConfirmedCleanupAfterWorkerLoss(t *testing.T) {
	ctx := context.Background()
	pod := cleanupWorkerPod("old-worker-uid")
	reconciler, runtimeObject, runtimeManager := newScheduledDeleteReconciler(t, pod)
	key := types.NamespacedName{Name: runtimeObject.Name}
	deleteRuntime(t, reconciler, key)
	latest := &platformv1alpha1.AgentRuntime{}
	if err := reconciler.Get(ctx, key, latest); err != nil {
		t.Fatal(err)
	}
	latest.Annotations = map[string]string{"platform.mbox.local/cleanup-confirmed": "true"}
	if err := reconciler.Update(ctx, latest); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.deleteCalls != 0 {
		t.Fatal("reissued deletion after Manager confirmation")
	}
	assertRuntimeDeleted(t, reconciler, key)
}

func TestAgentRuntimeDeleteRecoversAfterRegistryFailure(t *testing.T) {
	reconciler, runtimeObject, runtimeManager := newRuntimeReconciler(t, []string{agentRuntimeFinalizer})
	runtimeManager.deletionFixture = true
	currentTime := time.Date(2026, time.December, 10, 10, 0, 0, 0, time.UTC)
	reconciler.Now = func() time.Time { return currentTime }
	registryStore := &fakeRegistry{err: errors.New("registry unavailable")}
	reconciler.Registry = registryStore
	key := types.NamespacedName{Name: runtimeObject.Name}
	deleteRuntime(t, reconciler, key)

	result, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 || runtimeManager.deleteCalls != 0 {
		t.Fatalf("result = %#v, delete calls = %d, want scheduled Registry retry before Manager delete", result, runtimeManager.deleteCalls)
	}
	registryStore.err = nil
	currentTime = currentTime.Add(result.RequeueAfter)
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if runtimeManager.deleteCalls != 1 {
		t.Fatalf("delete calls = %d, want 1", runtimeManager.deleteCalls)
	}
	assertRuntimeDeleted(t, reconciler, key)
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("repeated reconcile after deletion: %v", err)
	}
	if runtimeManager.deleteCalls != 1 {
		t.Fatalf("delete calls after repeated reconcile = %d, want 1", runtimeManager.deleteCalls)
	}
}

func TestAgentRuntimeStateOperationRecordsCompletion(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-operation-result", Annotations: map[string]string{
			operationIDAnnotation:          "op-start",
			operationTargetStateAnnotation: string(platformv1alpha1.RuntimeStateRunning),
			operationResultAnnotation:      "Accepted",
		}},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runtimeObject).Build()
	now := time.Date(2026, 7, 16, 2, 30, 0, 0, time.UTC)
	reconciler := &AgentRuntimeReconciler{Client: kubeClient, Now: func() time.Time { return now }}

	if err := reconciler.markStateOperationResult(
		context.Background(), runtimeObject.Name, "Succeeded",
	); err != nil {
		t.Fatal(err)
	}
	updated := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(
		context.Background(), types.NamespacedName{Name: runtimeObject.Name}, updated,
	); err != nil {
		t.Fatal(err)
	}
	if updated.Annotations[operationResultAnnotation] != "Succeeded" ||
		updated.Annotations[operationCompletedAtAnnotation] != now.Format(time.RFC3339Nano) {
		t.Fatalf("operation annotations = %#v", updated.Annotations)
	}
}

func newScheduledDeleteReconciler(
	t *testing.T,
	pod *corev1.Pod,
) (*AgentRuntimeReconciler, *platformv1alpha1.AgentRuntime, *fakeRuntimeManager) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: testRuntimeID, Finalizers: []string{agentRuntimeFinalizer}},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AgentRef: testAgentID, RevisionRef: testRevisionID, WorkerPoolRef: testWorkerPoolID,
			DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
		Status: platformv1alpha1.AgentRuntimeStatus{
			WorkerPoolRef: testWorkerPoolID, WorkerPodName: "worker-cleanup", WorkerPodUID: "old-worker-uid",
			WorkerPodIP: "10.0.0.60", ManagerEndpoint: "http://10.0.0.60:8080",
		},
	}
	runtimeManager := &fakeRuntimeManager{deletionFixture: true}
	objects := []runtime.Object{runtimeObject}
	managerEndpoint := "http://10.0.0.60:8080"
	if pod != nil {
		objects = append(objects, pod)
		managerEndpoint = workerEndpoint(pod.Status.PodIP, 8080)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &corev1.Pod{}).
		WithRuntimeObjects(objects...).Build()
	return &AgentRuntimeReconciler{
		Client: kubeClient, Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
		ManagerFactory: fakeManagerFactory{managerEndpoint: runtimeManager}, RequeueAfter: time.Millisecond,
	}, runtimeObject, runtimeManager
}

func cleanupWorkerPod(uid types.UID) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: defaultWorkloadNamespace, Name: "worker-cleanup", UID: uid},
		Status:     corev1.PodStatus{PodIP: "10.0.0.61"},
	}
}

func deleteRuntime(t *testing.T, reconciler *AgentRuntimeReconciler, key types.NamespacedName) {
	t.Helper()
	latest := &platformv1alpha1.AgentRuntime{}
	if err := reconciler.Get(context.Background(), key, latest); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Delete(context.Background(), latest); err != nil {
		t.Fatal(err)
	}
}

func assertRuntimeDeleted(t *testing.T, reconciler *AgentRuntimeReconciler, key types.NamespacedName) {
	t.Helper()
	err := reconciler.Get(context.Background(), key, &platformv1alpha1.AgentRuntime{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("get deleted Runtime error = %v, want NotFound", err)
	}
}

func newRuntimeReconciler(t *testing.T, finalizers []string) (*AgentRuntimeReconciler, *platformv1alpha1.AgentRuntime, *fakeRuntimeManager) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: testRuntimeID, Finalizers: finalizers, Generation: 3},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AgentRef: testAgentID, RevisionRef: testRevisionID, WorkerPoolRef: testWorkerPoolID,
			PlacementPolicy: platformv1alpha1.PlacementPolicyPackByRevision,
			DesiredState:    platformv1alpha1.RuntimeStateRunning,
		},
	}
	revision := &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: testRevisionID},
		Spec: platformv1alpha1.AgentRevisionSpec{
			AgentRef: testAgentID, Version: "v1", Image: "example/runtime:v1",
			RuntimeSpecRef: testRuntimeSpecRef, Parameters: map[string]string{"app_model_config_id": "config-123"}, LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
		},
	}
	runtimeManager := &fakeRuntimeManager{createStatus: manager.RuntimeStatus{
		AgentID: testAgentID, RuntimeID: testRuntimeID, RuntimeSpec: testRuntimeSpecRef,
		State: manager.RuntimeRunning,
	}}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.Agent{}, &platformv1alpha1.AgentRevision{}).
		WithObjects(runtimeObject, revision).Build()
	return &AgentRuntimeReconciler{
		Client: kubeClient, Scheme: scheme, Manager: runtimeManager,
		ManagerEndpoint: "http://manager", DataEndpoint: "http://worker",
		RequeueAfter: time.Millisecond,
	}, runtimeObject, runtimeManager
}

func TestReconcilersRestoreRoutingIntoEmptyRedis(t *testing.T) {
	ctx := context.Background()
	server := miniredis.RunT(t)
	store, err := registry.Open(registry.Options{Address: server.Addr()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	runtimeReconciler, runtimeObject, runtimeManager := newRuntimeReconciler(t, []string{agentRuntimeFinalizer})
	runtimeReconciler.Registry = store
	runtimeManager.getStatus = runtimeManager.createStatus
	runtimeObject.Labels = map[string]string{agentLabel: testAgentID, revisionLabel: testRevisionID}
	runtimeObject.Spec.AllocationMode = platformv1alpha1.RuntimeAllocationPool
	if err := runtimeReconciler.Update(ctx, runtimeObject); err != nil {
		t.Fatal(err)
	}
	runtimeObject.Status.WorkerPodUID = "existing-worker"
	if err := runtimeReconciler.Status().Update(ctx, runtimeObject); err != nil {
		t.Fatal(err)
	}
	agent := &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: testAgentID, Finalizers: []string{agentFinalizer}},
		Spec: platformv1alpha1.AgentSpec{
			ServingState: platformv1alpha1.ServingStateOnline, RuntimeState: platformv1alpha1.RuntimeStateRunning,
			Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: testRevisionID, Replicas: 1, TrafficWeight: 100}},
		},
	}
	if err := runtimeReconciler.Create(ctx, agent); err != nil {
		t.Fatal(err)
	}
	agentReconciler := &AgentReconciler{Client: runtimeReconciler.Client, Registry: store}
	if _, err := runtimeReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: runtimeObject.Name}}); err != nil {
		t.Fatal(err)
	}
	if _, err := agentReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: agent.Name}}); err != nil {
		t.Fatal(err)
	}
	route, err := store.ResolveAgentRuntime(ctx, agent.Name)
	if err != nil || route.RuntimeID != runtimeObject.Name {
		t.Fatalf("could not route to the existing Runtime after starting with empty Redis: %#v, %v", route, err)
	}
	if len(runtimeManager.createIDs) != 0 || runtimeManager.startCalls != 0 {
		t.Fatal("restoring Registry facts restarted the existing Runtime")
	}
}

func TestAgentRuntimeDeleteRequiresManagerAbsence(t *testing.T) {
	r, obj, mc := newScheduledDeleteReconciler(t, cleanupWorkerPod("old-worker-uid"))
	mc.getStatus = manager.RuntimeStatus{RuntimeID: obj.Name, State: manager.RuntimeRunning}
	key := types.NamespacedName{Name: obj.Name}
	deleteRuntime(t, r, key)
	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 {
		t.Fatalf("expected cleanup retry before confirmed absence, got %#v", result)
	}
	current := &platformv1alpha1.AgentRuntime{}
	if err := r.Get(context.Background(), key, current); err != nil {
		t.Fatal(err)
	}
	if len(current.Finalizers) == 0 {
		t.Fatal("removed finalizer before confirmed absence")
	}
}

func TestDeletingRuntimeRetainsCapacityUntilConfirmedStopped(t *testing.T) {
	obj := schedulerRuntime("rt-delete-capacity", platformv1alpha1.PlacementPolicyPackByRevision)
	now := metav1.Now()
	obj.DeletionTimestamp = &now
	obj.Status.WorkerPodUID = "worker-uid"
	obj.Status.WorkerPoolRef = obj.Spec.WorkerPoolRef
	obj.Spec.DesiredState = platformv1alpha1.RuntimeStateStopped
	if !runtimeOccupiesWorker(obj) {
		t.Fatal("deletion prematurely freed capacity")
	}
	if assignedRuntimeCounts([]platformv1alpha1.AgentRuntime{*obj}, obj.Spec.WorkerPoolRef)["worker-uid"] != 1 {
		t.Fatal("pool lost occupancy")
	}
	if runningRuntimeDemand([]platformv1alpha1.AgentRuntime{*obj}, obj.Spec.WorkerPoolRef) != 1 {
		t.Fatal("demand lost occupancy")
	}
	obj.Annotations = map[string]string{"platform.mbox.local/cleanup-capacity-released": "true"}
	if runtimeOccupiesWorker(obj) {
		t.Fatal("confirmed stop still occupied")
	}
}

func TestDeleteObservesExistingManagerTaskWithoutRepeatingStop(t *testing.T) {
	r, obj, mc := newScheduledDeleteReconciler(t, cleanupWorkerPod("old-worker-uid"))
	mc.getStatus = manager.RuntimeStatus{RuntimeID: obj.Name, State: manager.RuntimeStopped, CleanupInProgress: true}
	key := types.NamespacedName{Name: obj.Name}
	deleteRuntime(t, r, key)
	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 || mc.stopCalls != 0 || mc.deleteCalls != 0 {
		t.Fatalf("unexpected cleanup: %#v stop=%d delete=%d", result, mc.stopCalls, mc.deleteCalls)
	}
}

func TestDeleteTimeoutObservesCompletionWithoutRepeatingCleanup(t *testing.T) {
	r, obj, mc := newScheduledDeleteReconciler(t, cleanupWorkerPod("old-worker-uid"))
	mc.deleteErr = context.DeadlineExceeded
	key := types.NamespacedName{Name: obj.Name}
	deleteRuntime(t, r, key)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	current := &platformv1alpha1.AgentRuntime{}
	if err := r.Get(context.Background(), key, current); err != nil {
		t.Fatal(err)
	}
	if current.Annotations["platform.mbox.local/cleanup-result-pending"] == "" || current.Annotations["platform.mbox.local/cleanup-last-error"] != "" {
		t.Fatal("timeout was not retained as pending")
	}
	// A restart must only observe the Manager, which now confirms absence.
	mc.deleteErr = nil
	mc.deletionFixture = false
	restarted := &AgentRuntimeReconciler{Client: r.Client, Scheme: r.Scheme, ManagerFactory: r.ManagerFactory, WorkloadNamespace: r.WorkloadNamespace}
	if _, err := restarted.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	assertRuntimeDeleted(t, r, key)
	if mc.stopCalls != 1 || mc.deleteCalls != 1 {
		t.Fatalf("repeated cleanup: stop=%d delete=%d", mc.stopCalls, mc.deleteCalls)
	}
}

func TestDeleteTimeoutKeepsObservingUntilManagerTaskEnds(t *testing.T) {
	r, obj, mc := newScheduledDeleteReconciler(t, cleanupWorkerPod("old-worker-uid"))
	mc.stopErr = context.DeadlineExceeded
	key := types.NamespacedName{Name: obj.Name}
	deleteRuntime(t, r, key)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	mc.getStatus = manager.RuntimeStatus{RuntimeID: obj.Name, State: manager.RuntimeStopped, CleanupInProgress: true}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	current := &platformv1alpha1.AgentRuntime{}
	if err := r.Get(context.Background(), key, current); err != nil {
		t.Fatal(err)
	}
	if current.Annotations["platform.mbox.local/cleanup-last-error"] != "" {
		t.Fatal("in-progress task reported failed")
	}
	mc.getStatus.CleanupInProgress = false
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(context.Background(), key, current); err != nil {
		t.Fatal(err)
	}
	if current.Annotations["platform.mbox.local/cleanup-last-error"] == "" || current.Annotations["platform.mbox.local/cleanup-capacity-released"] != "true" {
		t.Fatal("stopped but incomplete cleanup did not retain failure and release capacity")
	}
	if mc.stopCalls != 1 || mc.deleteCalls != 1 {
		t.Fatal("stop was repeated or file cleanup was not continued")
	}
}

func assertCleanupRetained(t *testing.T, r *AgentRuntimeReconciler, key types.NamespacedName) {
	t.Helper()
	obj := &platformv1alpha1.AgentRuntime{}
	if err := r.Get(context.Background(), key, obj); err != nil {
		t.Fatal(err)
	}
	if len(obj.Finalizers) == 0 || obj.Annotations["platform.mbox.local/cleanup-last-error"] == "" {
		t.Fatal("lost unconfirmed cleanup record")
	}
}
