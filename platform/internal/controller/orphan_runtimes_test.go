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
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/manager"
)

type inventoryManager struct {
	fakeRuntimeManager
	item    manager.RuntimeStatus
	present bool
	listErr error
}

func (m *inventoryManager) ListRuntimes(context.Context) ([]manager.RuntimeStatus, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	if !m.present {
		return nil, nil
	}
	return []manager.RuntimeStatus{m.item}, nil
}
func (m *inventoryManager) GetRuntime(context.Context, string, string) (manager.RuntimeStatus, error) {
	if !m.present {
		return manager.RuntimeStatus{}, &manager.APIError{StatusCode: http.StatusNotFound}
	}
	return m.item, nil
}
func (m *inventoryManager) StopRuntime(context.Context, string, string) (manager.RuntimeStatus, error) {
	m.stopCalls++
	m.item.State = manager.RuntimeStopped
	return m.item, m.stopErr
}
func (m *inventoryManager) DeleteRuntime(context.Context, string, string) error {
	m.deleteCalls++
	if m.deleteErr != nil {
		return m.deleteErr
	}
	m.present = false
	return nil
}
func orphanFixture(t *testing.T) (*OrphanRuntimeScanner, *AgentRuntimeReconciler, *inventoryManager) {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = platformv1alpha1.AddToScheme(scheme)
	pool := &platformv1alpha1.WorkerPool{ObjectMeta: metav1.ObjectMeta{Name: testWorkerPoolID, UID: "pool-uid"}}
	pod := cleanupWorkerPod("worker-uid")
	pod.Labels = map[string]string{workerPoolLabel: pool.Name, "app.kubernetes.io/managed-by": "mboxplatform", "app.kubernetes.io/name": "mbox-worker"}
	yes := true
	pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: platformv1alpha1.GroupVersion.String(), Kind: "WorkerPool", Name: pool.Name, UID: pool.UID, Controller: &yes}}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: testAgentID}, Spec: platformv1alpha1.AgentSpec{WorkerPoolRef: pool.Name}}
	revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: testRevisionID}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agent.Name, RuntimeSpecRef: "agent-runtime-v1", LifecycleState: platformv1alpha1.RevisionLifecyclePublished}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &corev1.Pod{}).WithObjects(pool, pod, agent, revision).Build()
	m := &inventoryManager{present: true, item: manager.RuntimeStatus{AgentID: agent.Name, RuntimeID: testRuntimeID, RuntimeSpec: "agent-runtime-v1", Generation: 1, State: manager.RuntimeRunning}}
	factory := fakeManagerFactory{workerEndpoint(pod.Status.PodIP, 8080): m}
	scanner := &OrphanRuntimeScanner{Client: c, APIReader: c, ManagerFactory: factory, WorkloadNamespace: defaultWorkloadNamespace, ExclusiveRuntimeManagement: true}
	reconciler := &AgentRuntimeReconciler{Client: c, APIReader: c, Scheme: scheme, ManagerFactory: factory, WorkloadNamespace: defaultWorkloadNamespace}
	return scanner, reconciler, m
}

func TestOrphanRuntimeAutomaticallyRecoversAndCleans(t *testing.T) {
	s, r, m := orphanFixture(t)
	ctx := context.Background()
	key := types.NamespacedName{Name: testRuntimeID}
	if err := s.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	recovered := &platformv1alpha1.AgentRuntime{}
	if err := s.Client.Get(ctx, key, recovered); err != nil {
		t.Fatal(err)
	}
	if recovered.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped || recovered.Annotations[orphanBindingAnnotation] == "" {
		t.Fatal("unsafe recovery record")
	}
	if assignedRuntimeCounts([]platformv1alpha1.AgentRuntime{*recovered}, testWorkerPoolID)["worker-uid"] != 1 {
		t.Fatal("restored orphan prematurely freed capacity")
	}
	// Binding restoration survives scanner/controller restart before status write.
	for range 3 {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	if !apierrors.IsNotFound(s.Client.Get(ctx, key, recovered)) || m.present || m.deleteCalls != 1 {
		t.Fatalf("orphan not cleaned: present=%v deletes=%d", m.present, m.deleteCalls)
	}
	if len(m.createIDs) != 0 || m.startCalls != 0 {
		t.Fatal("recovery started a process")
	}
	if err := s.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	if m.deleteCalls != 1 {
		t.Fatal("duplicate cleanup")
	}
}

func TestOrphanRuntimeCleanupFailureRetainsQueryableRecord(t *testing.T) {
	s, r, m := orphanFixture(t)
	m.deleteErr = errors.New("workspace permission denied")
	ctx := context.Background()
	key := types.NamespacedName{Name: testRuntimeID}
	if err := s.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	obj := &platformv1alpha1.AgentRuntime{}
	if err := s.Client.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	if obj.Annotations["platform.mbox.local/cleanup-last-error"] == "" || len(obj.Finalizers) == 0 || runtimeOccupiesWorker(obj) {
		t.Fatal("failure or capacity release not retained")
	}
	if err := s.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if m.deleteCalls != 1 {
		t.Fatal("failed cleanup automatically retried")
	}
}

func TestOrphanScanLeavesUnknownOrUnreachableRuntimesAlone(t *testing.T) {
	for _, scenario := range []string{"unknown-agent", "unknown-template", "unmanaged-worker", "inventory-error", "existing-record", "test-direct-start", "creating"} {
		t.Run(scenario, func(t *testing.T) {
			s, _, m := orphanFixture(t)
			ctx := context.Background()
			switch scenario {
			case "test-direct-start":
				s.ExclusiveRuntimeManagement = false
			case "creating":
				m.item.State = manager.RuntimeStarting
			case "unknown-agent":
				m.item.AgentID = "ag-foreign"
			case "unknown-template":
				m.item.RuntimeSpec = "foreign-template"
			case "inventory-error":
				m.listErr = errors.New("unreachable")
			case "unmanaged-worker":
				pod := &corev1.Pod{}
				key := types.NamespacedName{Namespace: defaultWorkloadNamespace, Name: "worker-cleanup"}
				if err := s.Client.Get(ctx, key, pod); err != nil {
					t.Fatal(err)
				}
				pod.OwnerReferences = nil
				if err := s.Client.Update(ctx, pod); err != nil {
					t.Fatal(err)
				}
			case "existing-record":
				if err := s.Client.Create(ctx, &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: testRuntimeID}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Scan(ctx); err != nil {
				t.Fatal(err)
			}
			obj := &platformv1alpha1.AgentRuntime{}
			err := s.Client.Get(ctx, types.NamespacedName{Name: testRuntimeID}, obj)
			if scenario == "existing-record" {
				if err != nil || obj.Annotations[orphanBindingAnnotation] != "" {
					t.Fatal("modified live record")
				}
			} else if !apierrors.IsNotFound(err) {
				t.Fatalf("unsafe recovery: %v", err)
			}
			if m.deleteCalls != 0 {
				t.Fatal("deleted unconfirmed Runtime")
			}
		})
	}
}

// Deliberately disagreeing readers prove confirmation does not trust a cached miss.
type runtimePresentReader struct{ client.Reader }

func (r runtimePresentReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if runtimeObj, ok := obj.(*platformv1alpha1.AgentRuntime); ok {
		runtimeObj.Name = key.Name
		return nil
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}
func TestOrphanScanConfirmsAbsenceAgainstDirectAPI(t *testing.T) {
	s, _, m := orphanFixture(t)
	s.APIReader = runtimePresentReader{s.APIReader}
	if err := s.Scan(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !apierrors.IsNotFound(s.Client.Get(context.Background(), types.NamespacedName{Name: testRuntimeID}, &platformv1alpha1.AgentRuntime{})) || m.deleteCalls != 0 {
		t.Fatal("ignored direct API existence")
	}
}

func TestStopTimeoutContinuesFileCleanupWithoutAnotherStop(t *testing.T) {
	s, r, m := orphanFixture(t)
	ctx := context.Background()
	m.stopErr = context.DeadlineExceeded
	if err := s.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	key := types.NamespacedName{Name: testRuntimeID}
	for range 3 {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	if m.present || m.stopCalls != 1 || m.deleteCalls != 1 {
		t.Fatalf("stop=%d delete=%d present=%v", m.stopCalls, m.deleteCalls, m.present)
	}
	assertRuntimeDeleted(t, r, key)
}

func TestOrphanScanDoesNotTouchSameAgentsOtherWorker(t *testing.T) {
	s, r, m := orphanFixture(t)
	ctx := context.Background()
	pod := &corev1.Pod{}
	if err := s.Client.Get(ctx, types.NamespacedName{Namespace: defaultWorkloadNamespace, Name: "worker-cleanup"}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Name = "worker-normal"
	pod.UID = "normal-worker-uid"
	pod.ResourceVersion = ""
	pod.Status.PodIP = "10.0.0.62"
	if err := s.Client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	other := &inventoryManager{present: true, item: manager.RuntimeStatus{AgentID: testAgentID, RuntimeID: "rt-normal", RuntimeSpec: "agent-runtime-v1", Generation: 1, State: manager.RuntimeRunning}}
	s.ManagerFactory.(fakeManagerFactory)[workerEndpoint(pod.Status.PodIP, 8080)] = other
	normal := &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-normal"}, Spec: platformv1alpha1.AgentRuntimeSpec{AgentRef: testAgentID, DesiredState: platformv1alpha1.RuntimeStateRunning}, Status: platformv1alpha1.AgentRuntimeStatus{WorkerPodName: pod.Name, WorkerPodUID: pod.UID}}
	if err := s.Client.Create(ctx, normal); err != nil {
		t.Fatal(err)
	}
	if err := s.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: testRuntimeID}}); err != nil {
			t.Fatal(err)
		}
	}
	if m.present || !other.present || other.stopCalls != 0 || other.deleteCalls != 0 {
		t.Fatal("cleanup crossed Worker/Runtime identity")
	}
	if err := s.Client.Get(ctx, types.NamespacedName{Name: "rt-normal"}, normal); err != nil {
		t.Fatal(err)
	}
}
