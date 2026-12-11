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
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/manager"
)

func TestScheduleRuntimeUsesPlacementPolicy(t *testing.T) {
	tests := []struct {
		name       string
		policy     platformv1alpha1.PlacementPolicy
		wantWorker string
	}{
		{name: "pack by revision", policy: platformv1alpha1.PlacementPolicyPackByRevision, wantWorker: "worker-a"},
		{name: "spread", policy: platformv1alpha1.PlacementPolicySpread, wantWorker: "worker-b"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scheme, pool, podA, podB := schedulerObjects(t)
			target := schedulerRuntime("rt-target", test.policy)
			existing := schedulerRuntime("rt-existing", platformv1alpha1.PlacementPolicyPackByRevision)
			existing.Status = platformv1alpha1.AgentRuntimeStatus{
				WorkerPoolRef: pool.Name, WorkerPodName: podA.Name, WorkerPodUID: podA.UID,
			}
			managerA := readyCapacityManager()
			managerB := readyCapacityManager()
			kubeClient := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
				WithObjects(pool, podA, podB, target, existing).Build()
			reconciler := &AgentRuntimeReconciler{
				Client: kubeClient, Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
				ManagerFactory: fakeManagerFactory{
					workerEndpoint(podA.Status.PodIP, 8080): managerA,
					workerEndpoint(podB.Status.PodIP, 8080): managerB,
				},
				RequeueAfter: time.Millisecond,
			}

			result, err := reconciler.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: target.Name},
			})
			if err != nil {
				t.Fatal(err)
			}
			if result.RequeueAfter <= 0 {
				t.Fatalf("result = %#v, want immediate requeue after reservation", result)
			}
			latest := &platformv1alpha1.AgentRuntime{}
			if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: target.Name}, latest); err != nil {
				t.Fatal(err)
			}
			if latest.Status.WorkerPodName != test.wantWorker {
				t.Fatalf("worker = %q, want %q", latest.Status.WorkerPodName, test.wantWorker)
			}
			if latest.Status.WorkerPodUID == "" || latest.Status.ManagerEndpoint == "" || latest.Status.DataEndpoint == "" {
				t.Fatalf("incomplete Worker binding: %#v", latest.Status)
			}
			if latest.Spec.WorkerPoolRef != pool.Name {
				t.Fatalf("controller changed scheduling spec: %#v", latest.Spec)
			}
		})
	}
}

func TestScheduleRuntimeHonorsPoolCapacity(t *testing.T) {
	scheme, pool, podA, podB := schedulerObjects(t)
	pool.Spec.Capacity.MaxRuntimesPerPod = 1
	target := schedulerRuntime("rt-target", platformv1alpha1.PlacementPolicyPackByRevision)
	existing := schedulerRuntime("rt-existing", platformv1alpha1.PlacementPolicyPackByRevision)
	existing.Status.WorkerPodUID = podA.UID
	existing.Status.WorkerPoolRef = pool.Name
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
		WithObjects(pool, podA, podB, target, existing).Build()
	reconciler := &AgentRuntimeReconciler{
		Client: kubeClient, Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
		ManagerFactory: fakeManagerFactory{
			workerEndpoint(podA.Status.PodIP, 8080): readyCapacityManager(),
			workerEndpoint(podB.Status.PodIP, 8080): readyCapacityManager(),
		},
	}

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: target.Name},
	}); err != nil {
		t.Fatal(err)
	}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: target.Name}, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.WorkerPodName != podB.Name {
		t.Fatalf("worker = %q, want non-full worker %q", latest.Status.WorkerPodName, podB.Name)
	}
}

func TestScheduleRuntimeUsesNewPodAfterScaleUpThreshold(t *testing.T) {
	scheme, pool, podA, podB := schedulerObjects(t)
	pool.Spec.Capacity.MaxRuntimesPerPod = 4
	pool.Spec.ScaleUpPolicy.ThresholdPercent = 75
	pool.Spec.ScaleUpPolicy.PlacementTargetPercent = 50
	target := schedulerRuntime("rt-target", platformv1alpha1.PlacementPolicyPackByRevision)
	objects := []runtime.Object{pool, podA, podB, target}
	for index := range 3 {
		existing := schedulerRuntime(fmt.Sprintf("rt-existing-%d", index), platformv1alpha1.PlacementPolicyPackByRevision)
		existing.Status = platformv1alpha1.AgentRuntimeStatus{
			WorkerPoolRef: pool.Name, WorkerPodName: podA.Name, WorkerPodUID: podA.UID,
		}
		objects = append(objects, existing)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
		WithRuntimeObjects(objects...).Build()
	reconciler := &AgentRuntimeReconciler{
		Client: kubeClient, Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
		ManagerFactory: fakeManagerFactory{
			workerEndpoint(podA.Status.PodIP, 8080): readyCapacityManager(),
			workerEndpoint(podB.Status.PodIP, 8080): readyCapacityManager(),
		},
	}

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: target.Name},
	}); err != nil {
		t.Fatal(err)
	}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: target.Name}, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.WorkerPodName != podB.Name {
		t.Fatalf("worker = %q, want lower-utilization worker %q", latest.Status.WorkerPodName, podB.Name)
	}
}

func TestScheduleRuntimePrefersWorkerBelowPlacementTargetBeforeThreshold(t *testing.T) {
	scheme, pool, podA, podB := schedulerObjects(t)
	pool.Spec.Capacity.MaxRuntimesPerPod = 4
	pool.Spec.ScaleUpPolicy.ThresholdPercent = 75
	pool.Spec.ScaleUpPolicy.PlacementTargetPercent = 50
	target := schedulerRuntime("rt-target", platformv1alpha1.PlacementPolicyPackByRevision)
	objects := []runtime.Object{pool, podA, podB, target}
	for index := range 2 {
		existing := schedulerRuntime(fmt.Sprintf("rt-existing-%d", index), platformv1alpha1.PlacementPolicyPackByRevision)
		existing.Status = platformv1alpha1.AgentRuntimeStatus{
			WorkerPoolRef: pool.Name, WorkerPodName: podA.Name, WorkerPodUID: podA.UID,
		}
		objects = append(objects, existing)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
		WithRuntimeObjects(objects...).Build()
	reconciler := &AgentRuntimeReconciler{
		Client: kubeClient, APIReader: kubeClient, Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
		ManagerFactory: fakeManagerFactory{
			workerEndpoint(podA.Status.PodIP, 8080): readyCapacityManager(),
			workerEndpoint(podB.Status.PodIP, 8080): readyCapacityManager(),
		},
	}

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: target.Name},
	}); err != nil {
		t.Fatal(err)
	}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: target.Name}, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.WorkerPodName != podB.Name {
		t.Fatalf("worker = %q, want Worker below placement target %q", latest.Status.WorkerPodName, podB.Name)
	}
}

func TestScheduleRuntimeWaitsForScaleOutAtThreshold(t *testing.T) {
	scheme, pool, podA, _ := schedulerObjects(t)
	pool.Spec.MaxReplicas = 3
	pool.Spec.Capacity.MaxRuntimesPerPod = 4
	pool.Spec.ScaleUpPolicy.ThresholdPercent = 75
	pool.Spec.ScaleUpPolicy.PlacementTargetPercent = 50
	target := schedulerRuntime("rt-target", platformv1alpha1.PlacementPolicyPackByRevision)
	objects := []runtime.Object{pool, podA, target}
	for index := range 3 {
		existing := schedulerRuntime(fmt.Sprintf("rt-existing-%d", index), platformv1alpha1.PlacementPolicyPackByRevision)
		existing.Status = platformv1alpha1.AgentRuntimeStatus{
			WorkerPoolRef: pool.Name, WorkerPodName: podA.Name, WorkerPodUID: podA.UID,
		}
		objects = append(objects, existing)
	}
	reconciler := &AgentRuntimeReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).
			WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
			WithRuntimeObjects(objects...).Build(),
		Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
		ManagerFactory: fakeManagerFactory{
			workerEndpoint(podA.Status.PodIP, 8080): readyCapacityManager(),
		},
	}

	decision, err := reconciler.scheduleRuntime(context.Background(), target, pool)
	if err != nil {
		t.Fatal(err)
	}
	if decision.placement != nil || decision.reason != "PoolScaleUpThreshold" {
		t.Fatalf("decision = %#v, want scale-out wait", decision)
	}
}

func TestScheduleRuntimeReleasesDrainingWorker(t *testing.T) {
	scheme, pool, podA, _ := schedulerObjects(t)
	podA.Annotations[workerStateAnnotation] = workerStateDraining
	target := schedulerRuntime("rt-target", platformv1alpha1.PlacementPolicyPackByRevision)
	target.Status = platformv1alpha1.AgentRuntimeStatus{
		WorkerPoolRef: pool.Name, WorkerPodName: podA.Name, WorkerPodUID: podA.UID,
		WorkerPodIP: podA.Status.PodIP, ManagerEndpoint: workerEndpoint(podA.Status.PodIP, 8080),
	}
	oldManager := readyCapacityManager()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
		WithObjects(pool, podA, target).Build()
	reconciler := &AgentRuntimeReconciler{
		Client: kubeClient, Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
		ManagerFactory: fakeManagerFactory{target.Status.ManagerEndpoint: oldManager},
	}

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: target.Name},
	}); err != nil {
		t.Fatal(err)
	}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: target.Name}, latest); err != nil {
		t.Fatal(err)
	}
	if latest.Status.WorkerPodUID != "" || latest.Status.Phase != platformv1alpha1.AgentRuntimePhaseReassigning {
		t.Fatalf("binding was not released: %#v", latest.Status)
	}
	if oldManager.stopCalls != 1 {
		t.Fatalf("old Manager stop calls = %d, want 1", oldManager.stopCalls)
	}
}

func TestScheduleRuntimeExplainsWhyWorkersAreExcluded(t *testing.T) {
	tests := []struct {
		name       string
		configure  func(*platformv1alpha1.WorkerPool, *corev1.Pod, *corev1.Pod, *platformv1alpha1.AgentRuntime, *fakeRuntimeManager, *fakeRuntimeManager) []runtime.Object
		wantReason string
	}{
		{
			name: "no ready worker",
			configure: func(_ *platformv1alpha1.WorkerPool, podA, podB *corev1.Pod, _ *platformv1alpha1.AgentRuntime, _, _ *fakeRuntimeManager) []runtime.Object {
				podA.Status.Conditions = nil
				podB.Status.Conditions = nil
				return nil
			},
			wantReason: "NoReadyWorker",
		},
		{
			name: "selector mismatch",
			configure: func(_ *platformv1alpha1.WorkerPool, _, _ *corev1.Pod, target *platformv1alpha1.AgentRuntime, _, _ *fakeRuntimeManager) []runtime.Object {
				target.Spec.WorkerSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "missing"}}
				return nil
			},
			wantReason: "WorkerSelectorMismatch",
		},
		{
			name: "Manager capacity unavailable",
			configure: func(_ *platformv1alpha1.WorkerPool, _, _ *corev1.Pod, _ *platformv1alpha1.AgentRuntime, managerA, managerB *fakeRuntimeManager) []runtime.Object {
				managerA.capacityErr = context.DeadlineExceeded
				managerB.capacityErr = context.DeadlineExceeded
				return nil
			},
			wantReason: "ManagerCapacityUnavailable",
		},
		{
			name: "Manager and CR capacity mismatch",
			configure: func(_ *platformv1alpha1.WorkerPool, _, _ *corev1.Pod, _ *platformv1alpha1.AgentRuntime, managerA, managerB *fakeRuntimeManager) []runtime.Object {
				managerA.capacityStatus.AvailableRuntimeSlots = 0
				managerB.capacityStatus.AvailableRuntimeSlots = 0
				return nil
			},
			wantReason: "ManagerCapacityMismatch",
		},
		{
			name: "pool full at max replicas",
			configure: func(pool *platformv1alpha1.WorkerPool, podA, podB *corev1.Pod, _ *platformv1alpha1.AgentRuntime, _, _ *fakeRuntimeManager) []runtime.Object {
				pool.Spec.Capacity.MaxRuntimesPerPod = 1
				pool.Spec.MaxReplicas = 2
				first := schedulerRuntime("rt-full-a", platformv1alpha1.PlacementPolicyPackByRevision)
				first.Status.WorkerPodUID = podA.UID
				second := schedulerRuntime("rt-full-b", platformv1alpha1.PlacementPolicyPackByRevision)
				second.Status.WorkerPodUID = podB.UID
				return []runtime.Object{first, second}
			},
			wantReason: "AtMaxReplicas",
		},
		{
			name: "pool full while scale out is possible",
			configure: func(pool *platformv1alpha1.WorkerPool, podA, podB *corev1.Pod, _ *platformv1alpha1.AgentRuntime, _, _ *fakeRuntimeManager) []runtime.Object {
				pool.Spec.Capacity.MaxRuntimesPerPod = 1
				pool.Spec.MaxReplicas = 3
				first := schedulerRuntime("rt-full-a", platformv1alpha1.PlacementPolicyPackByRevision)
				first.Status.WorkerPodUID = podA.UID
				second := schedulerRuntime("rt-full-b", platformv1alpha1.PlacementPolicyPackByRevision)
				second.Status.WorkerPodUID = podB.UID
				return []runtime.Object{first, second}
			},
			wantReason: "PoolCapacityExhausted",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scheme, pool, podA, podB := schedulerObjects(t)
			target := schedulerRuntime("rt-target", platformv1alpha1.PlacementPolicyPackByRevision)
			managerA := readyCapacityManager()
			managerB := readyCapacityManager()
			extra := test.configure(pool, podA, podB, target, managerA, managerB)
			objects := []runtime.Object{pool, podA, podB, target}
			objects = append(objects, extra...)
			kubeClient := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&platformv1alpha1.AgentRuntime{}, &platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
				WithRuntimeObjects(objects...).Build()
			reconciler := &AgentRuntimeReconciler{
				Client: kubeClient, Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace,
				ManagerFactory: fakeManagerFactory{
					workerEndpoint(podA.Status.PodIP, 8080): managerA,
					workerEndpoint(podB.Status.PodIP, 8080): managerB,
				},
				RequeueAfter: time.Millisecond,
			}

			result, err := reconciler.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: target.Name},
			})
			if err != nil {
				t.Fatal(err)
			}
			if result.RequeueAfter <= 0 {
				t.Fatalf("result = %#v, want retry", result)
			}
			latest := &platformv1alpha1.AgentRuntime{}
			if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: target.Name}, latest); err != nil {
				t.Fatal(err)
			}
			condition := meta.FindStatusCondition(latest.Status.Conditions, conditionReady)
			if condition == nil || condition.Reason != test.wantReason {
				t.Fatalf("condition = %#v, want reason %q", condition, test.wantReason)
			}
			if !strings.Contains(condition.Message, "Evaluated 2 Worker Pods") {
				t.Fatalf("condition message = %q", condition.Message)
			}
		})
	}
}

func schedulerObjects(t *testing.T) (*runtime.Scheme, *platformv1alpha1.WorkerPool, *corev1.Pod, *corev1.Pod) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	pool := &platformv1alpha1.WorkerPool{
		ObjectMeta: metav1.ObjectMeta{Name: testWorkerPoolID, UID: "pool-uid", Generation: 1},
		Spec: platformv1alpha1.WorkerPoolSpec{
			ManagerImage: testManagerImage, NginxImage: testNginxImage,
			MinReplicas: 1, MaxReplicas: 3,
			Capacity: platformv1alpha1.WorkerCapacity{MaxRuntimesPerPod: 4, MaxStreamsPerPod: 32},
		},
	}
	podA := readyWorkerPod(pool, "worker-a", "pod-a", time.Time{})
	podB := readyWorkerPod(pool, "worker-b", "pod-b", time.Time{})
	podA.Status.PodIP = "10.0.0.10"
	podB.Status.PodIP = "10.0.0.11"
	return scheme, pool, podA, podB
}

func schedulerRuntime(name string, policy platformv1alpha1.PlacementPolicy) *platformv1alpha1.AgentRuntime {
	return &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: name, Finalizers: []string{agentRuntimeFinalizer}},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AgentRef: testAgentID, RevisionRef: testRevisionID, WorkerPoolRef: testWorkerPoolID,
			PlacementPolicy: policy, DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
	}
}

func readyCapacityManager() *fakeRuntimeManager {
	return &fakeRuntimeManager{
		capacityStatus: manager.CapacityStatus{
			ManagerState: manager.ManagerReady, ActiveRuntimeLimit: 10, AvailableRuntimeSlots: 10,
		},
	}
}

func TestManagerCapacityMismatch(t *testing.T) {
	tests := []struct {
		name       string
		capacity   manager.CapacityStatus
		assigned   int
		poolLimit  int32
		wantResult bool
	}{
		{
			name: "Manager full below pool reservation limit",
			capacity: manager.CapacityStatus{
				ManagerState: manager.ManagerReady, AvailableRuntimeSlots: 0,
			},
			assigned: 1, poolLimit: 4, wantResult: true,
		},
		{
			name: "both ledgers full",
			capacity: manager.CapacityStatus{
				ManagerState: manager.ManagerReady, AvailableRuntimeSlots: 0,
			},
			assigned: 4, poolLimit: 4, wantResult: false,
		},
		{
			name: "Manager unavailable is reported separately",
			capacity: manager.CapacityStatus{
				ManagerState: manager.ManagerDraining, AvailableRuntimeSlots: 0,
			},
			assigned: 1, poolLimit: 4, wantResult: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := managerCapacityMismatch(test.capacity, test.assigned, test.poolLimit); got != test.wantResult {
				t.Fatalf("managerCapacityMismatch() = %t, want %t", got, test.wantResult)
			}
		})
	}
}
