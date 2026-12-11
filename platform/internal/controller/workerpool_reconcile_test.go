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

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

type fakeWorkerPoolRegistry struct{ records []registry.WorkerPoolRecord }

func (f *fakeWorkerPoolRegistry) UpsertWorkerPool(_ context.Context, record registry.WorkerPoolRecord) error {
	f.records = append(f.records, record)
	return nil
}

func (f *fakeWorkerPoolRegistry) RemoveWorkerPool(context.Context, string) error { return nil }

func TestWorkerPoolBuildsRestrictedDualContainerPod(t *testing.T) {
	reconciler, pool := newWorkerPoolReconciler(t)
	pod, err := reconciler.workerPod(pool)
	if err != nil {
		t.Fatal(err)
	}
	if pod.Namespace != defaultWorkloadNamespace || pod.GenerateName != testWorkerPoolID+"-" {
		t.Fatalf("unexpected Pod identity: namespace=%q generateName=%q", pod.Namespace, pod.GenerateName)
	}
	if pod.Labels[workerPoolLabel] != pool.Name {
		t.Fatalf("worker pool label = %q", pod.Labels[workerPoolLabel])
	}
	if pod.Spec.ServiceAccountName != workerServiceAccount || pod.Spec.AutomountServiceAccountToken == nil ||
		*pod.Spec.AutomountServiceAccountToken {
		t.Fatalf("unexpected ServiceAccount configuration: %#v", pod.Spec)
	}
	if containerImage(pod.Spec.Containers, managerContainerName) != pool.Spec.ManagerImage ||
		containerImage(pod.Spec.Containers, nginxContainerName) != pool.Spec.NginxImage {
		t.Fatalf("unexpected Worker containers: %#v", pod.Spec.Containers)
	}
	manager := workerContainer(pod.Spec.Containers, managerContainerName)
	environment := containerEnvironment(manager.Env)
	if environment["MBOX_MANAGER_MAX_ACTIVE_RUNTIMES"] != "4" ||
		environment["MBOX_MANAGER_MAX_ACTIVE_RUNTIMES_PER_AGENT"] != "4" {
		t.Fatalf("Manager capacity environment = %#v", environment)
	}
	for i := range pod.Spec.Containers {
		container := &pod.Spec.Containers[i]
		if container.SecurityContext == nil || container.SecurityContext.AllowPrivilegeEscalation == nil ||
			*container.SecurityContext.AllowPrivilegeEscalation {
			t.Fatalf("container %q is not restricted", container.Name)
		}
	}
}

func TestWorkerPoolCapacityOverridesPodTemplateManagerEnvironment(t *testing.T) {
	reconciler, pool := newWorkerPoolReconciler(t)
	pool.Spec.PodTemplate = &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: managerContainerName,
		Env: []corev1.EnvVar{
			{Name: "MBOX_MANAGER_MAX_ACTIVE_RUNTIMES", Value: "99"},
			{Name: "MBOX_MANAGER_MAX_ACTIVE_RUNTIMES_PER_AGENT", Value: "98"},
			{Name: "KEEP_ME", Value: "kept"},
		},
	}}}}

	pod, err := reconciler.workerPod(pool)
	if err != nil {
		t.Fatal(err)
	}
	environment := containerEnvironment(workerContainer(pod.Spec.Containers, managerContainerName).Env)
	if environment["MBOX_MANAGER_MAX_ACTIVE_RUNTIMES"] != "4" ||
		environment["MBOX_MANAGER_MAX_ACTIVE_RUNTIMES_PER_AGENT"] != "4" ||
		environment["KEEP_ME"] != "kept" {
		t.Fatalf("Manager capacity environment = %#v", environment)
	}
}

func TestWorkerPoolReconcileCreatesWorkloadNamespace(t *testing.T) {
	reconciler, pool := newWorkerPoolReconciler(t)
	registryStore := &fakeWorkerPoolRegistry{}
	reconciler.Registry = registryStore
	pool.Spec.MinReplicas = 0
	reconciler.Client = fake.NewClientBuilder().WithScheme(reconciler.Scheme).
		WithStatusSubresource(&platformv1alpha1.WorkerPool{}).WithObjects(pool).Build()
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: pool.Name},
	}); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Name: defaultWorkloadNamespace},
		&corev1.Namespace{}); err != nil {
		t.Fatalf("workload Namespace was not created: %v", err)
	}
	if err := reconciler.Get(context.Background(), types.NamespacedName{
		Namespace: defaultWorkloadNamespace, Name: workerServiceAccount,
	}, &corev1.ServiceAccount{}); err != nil {
		t.Fatalf("Worker ServiceAccount was not created: %v", err)
	}
	if len(registryStore.records) != 1 || registryStore.records[0].WorkerPoolID != pool.Name {
		t.Fatalf("unexpected Registry records: %#v", registryStore.records)
	}
}

func TestWorkerPoolReconcileAggregatesActiveWorker(t *testing.T) {
	reconciler, pool := newWorkerPoolReconciler(t)
	pod := readyWorkerPod(pool, "worker-a", "pod-a", time.Time{})
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: testRuntimeID},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AgentRef: testAgentID, RevisionRef: testRevisionID, WorkerPoolRef: pool.Name,
			PlacementPolicy: platformv1alpha1.PlacementPolicyPackByRevision,
			DesiredState:    platformv1alpha1.RuntimeStateRunning,
		},
		Status: platformv1alpha1.AgentRuntimeStatus{WorkerPoolRef: pool.Name, WorkerPodUID: pod.UID},
	}
	reconciler.Client = fake.NewClientBuilder().WithScheme(reconciler.Scheme).
		WithStatusSubresource(&platformv1alpha1.WorkerPool{}, &platformv1alpha1.AgentRuntime{}, &corev1.Pod{}).
		WithObjects(pool, pod, runtimeObject, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: defaultWorkloadNamespace}}).Build()

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: pool.Name}}); err != nil {
		t.Fatal(err)
	}
	latestPool := &platformv1alpha1.WorkerPool{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Name: pool.Name}, latestPool); err != nil {
		t.Fatal(err)
	}
	if latestPool.Status.ReadyPods != 1 || latestPool.Status.ActivePods != 1 || latestPool.Status.IdlePods != 0 {
		t.Fatalf("unexpected status: %#v", latestPool.Status)
	}
	latestPod := &corev1.Pod{}
	if err := reconciler.Get(context.Background(), client.ObjectKeyFromObject(pod), latestPod); err != nil {
		t.Fatal(err)
	}
	if latestPod.Annotations[workerStateAnnotation] != workerStateActive {
		t.Fatalf("worker state = %q", latestPod.Annotations[workerStateAnnotation])
	}
}

func TestWorkerPoolReconcileDeletesExpiredIdleWorker(t *testing.T) {
	now := time.Date(2026, 7, 13, 8, 0, 0, 0, time.UTC)
	reconciler, pool := newWorkerPoolReconciler(t)
	pool.Spec.MinReplicas = 0
	pool.Spec.ScaleDownPolicy.MinIdlePods = 0
	pool.Spec.ScaleDownPolicy.IdleTTLSeconds = 60
	pod := readyWorkerPod(pool, "worker-idle", "pod-idle", now.Add(-2*time.Minute))
	reconciler.Now = func() time.Time { return now }
	reconciler.Client = fake.NewClientBuilder().WithScheme(reconciler.Scheme).
		WithStatusSubresource(&platformv1alpha1.WorkerPool{}, &corev1.Pod{}).
		WithObjects(pool, pod, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: defaultWorkloadNamespace}}).Build()

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: pool.Name}}); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Get(context.Background(), client.ObjectKeyFromObject(pod), &corev1.Pod{}); err == nil {
		t.Fatal("expired idle Worker Pod still exists")
	}
}

func TestWorkerPoolReconcileDrainsOutdatedActiveWorker(t *testing.T) {
	reconciler, pool := newWorkerPoolReconciler(t)
	pod := readyWorkerPod(pool, "worker-old", "pod-old", time.Time{})
	pod.Spec.Containers[0].Image = "example.invalid/manager:old"
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: testRuntimeID},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AgentRef: testAgentID, RevisionRef: testRevisionID, WorkerPoolRef: pool.Name,
			PlacementPolicy: platformv1alpha1.PlacementPolicyPackByRevision,
			DesiredState:    platformv1alpha1.RuntimeStateRunning,
		},
		Status: platformv1alpha1.AgentRuntimeStatus{WorkerPoolRef: pool.Name, WorkerPodUID: pod.UID},
	}
	reconciler.Client = fake.NewClientBuilder().WithScheme(reconciler.Scheme).
		WithStatusSubresource(&platformv1alpha1.WorkerPool{}, &platformv1alpha1.AgentRuntime{}, &corev1.Pod{}).
		WithObjects(pool, pod, runtimeObject, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: defaultWorkloadNamespace}}).Build()

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: pool.Name}}); err != nil {
		t.Fatal(err)
	}
	latest := &corev1.Pod{}
	if err := reconciler.Get(context.Background(), client.ObjectKeyFromObject(pod), latest); err != nil {
		t.Fatal(err)
	}
	if latest.Annotations[workerStateAnnotation] != workerStateDraining {
		t.Fatalf("worker state = %q, want Draining", latest.Annotations[workerStateAnnotation])
	}
}

func TestWorkerPoolDesiredPodsIncludesPendingDemand(t *testing.T) {
	_, pool := newWorkerPoolReconciler(t)
	pool.Spec.MinReplicas = 1
	pool.Spec.MaxReplicas = 5
	pool.Spec.Capacity.MaxRuntimesPerPod = 5
	pool.Spec.ScaleDownPolicy.MinIdlePods = 0
	if desired := desiredWorkerPods(pool, 1, 6); desired != 2 {
		t.Fatalf("desired Pods = %d, want 2 for six Runtime requests", desired)
	}
}

func TestWorkerPoolDesiredPodsUsesScaleUpThreshold(t *testing.T) {
	_, pool := newWorkerPoolReconciler(t)
	pool.Spec.MinReplicas = 1
	pool.Spec.MaxReplicas = 5
	pool.Spec.Capacity.MaxRuntimesPerPod = 32
	pool.Spec.ScaleUpPolicy.ThresholdPercent = 80
	pool.Spec.ScaleDownPolicy.MinIdlePods = 0

	if desired := desiredWorkerPods(pool, 1, 25); desired != 1 {
		t.Fatalf("desired Pods = %d, want 1 below the scale-up threshold", desired)
	}
	if desired := desiredWorkerPods(pool, 1, 26); desired != 2 {
		t.Fatalf("desired Pods = %d, want 2 above the scale-up threshold", desired)
	}
}

func newWorkerPoolReconciler(t *testing.T) (*WorkerPoolReconciler, *platformv1alpha1.WorkerPool) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := networkingv1.AddToScheme(scheme); err != nil {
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
	reconciler := &WorkerPoolReconciler{
		Scheme: scheme, WorkloadNamespace: defaultWorkloadNamespace, RequeueAfter: time.Millisecond,
	}
	return reconciler, pool
}

func readyWorkerPod(pool *platformv1alpha1.WorkerPool, name string, uid types.UID, idleSince time.Time) *corev1.Pod {
	annotations := map[string]string{
		workerStateAnnotation:    workerStateIdle,
		workerSpecHashAnnotation: "1",
	}
	if !idleSince.IsZero() {
		annotations[workerIdleSinceAnnotation] = idleSince.Format(time.RFC3339)
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: defaultWorkloadNamespace, UID: uid,
			Labels: map[string]string{workerPoolLabel: pool.Name}, Annotations: annotations,
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: managerContainerName, Image: pool.Spec.ManagerImage},
			{Name: nginxContainerName, Image: pool.Spec.NginxImage},
		}},
		Status: corev1.PodStatus{
			PodIP:      "10.0.0.10",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func workerContainer(containers []corev1.Container, name string) corev1.Container {
	for i := range containers {
		if containers[i].Name == name {
			return containers[i]
		}
	}
	return corev1.Container{}
}

func containerEnvironment(environment []corev1.EnvVar) map[string]string {
	values := make(map[string]string, len(environment))
	for i := range environment {
		values[environment[i].Name] = environment[i].Value
	}
	return values
}
