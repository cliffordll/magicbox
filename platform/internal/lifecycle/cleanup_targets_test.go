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

package lifecycle

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/cleanupresult"
	"github.com/cliffordll/magicbox/platform/internal/manager"
)

type cleanupTestFactory struct{ client manager.RuntimeClient }

func (f cleanupTestFactory) ClientFor(string) (manager.RuntimeClient, error) { return f.client, nil }

func TestCleanupEvidenceSurvivesOriginalWorkerLoss(t *testing.T) {
	h, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	target := RuntimeCleanupTarget{AgentID: "ag-admin", RuntimeID: "rt-gone", WorkerPodUID: "old-uid", WorkerPodName: "gone", WorkerNamespace: "workers"}
	op := &AgentDeletionOperation{ID: "op-confirmed", AgentID: target.AgentID, Phase: "DeletingRuntimes", RuntimeTargets: []RuntimeCleanupTarget{target}}
	if err := h.saveAgentDeletionOperation(ctx, op, true); err != nil {
		t.Fatal(err)
	}
	if err := cleanupresult.Record(ctx, c, c, cleanupresult.Target{AgentID: target.AgentID, RuntimeID: target.RuntimeID, WorkerPodUID: string(target.WorkerPodUID)}); err != nil {
		t.Fatal(err)
	}
	// Processing the task must not overwrite its independently saved evidence.
	if err := h.saveAgentDeletionOperation(ctx, op, false); err != nil {
		t.Fatal(err)
	}
	if pending, err := confirmMissingCleanupTargets(ctx, c, c, nil, []RuntimeCleanupTarget{target}, op.ID, nil); err != nil || pending {
		t.Fatalf("confirmed cleanup regressed: pending=%v err=%v", pending, err)
	}
	if _, err := confirmMissingCleanupTargets(ctx, c, c, nil, []RuntimeCleanupTarget{target}, "op-other", nil); err == nil {
		t.Fatal("a different operation reused cleanup evidence")
	}
}

func TestDeletionTargetSurvivesMissingKubernetesRecord(t *testing.T) {
	_, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker-a", Namespace: "workers", UID: "worker-a-uid"}, Status: corev1.PodStatus{PodIP: "10.0.0.1"}}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	target := RuntimeCleanupTarget{AgentID: "ag-admin", RuntimeID: "rt-lost", WorkerPodUID: pod.UID, WorkerPodName: pod.Name, WorkerNamespace: pod.Namespace, Spec: platformv1alpha1.AgentRuntimeSpec{AgentRef: "ag-admin", RevisionRef: "rev-admin", WorkerPoolRef: "wp-test"}}
	status := http.StatusOK
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Method != "GET" {
			t.Errorf("confirmation issued %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = w.Write([]byte(`{"agent_id":"ag-admin","runtime_id":"rt-lost","runtime_spec":"agent-runtime-v1","state":"stopped"}`))
		}
	}))
	defer server.Close()
	mc, err := manager.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	factory := cleanupTestFactory{mc}
	lost := target
	lost.RuntimeID = "rt-lost-worker"
	lost.WorkerPodName = "gone-worker"
	waiting, failures, _ := inspectMissingCleanupTargets(ctx, c, c, factory, []RuntimeCleanupTarget{lost, target}, "op-original", nil)
	if failures[lost.RuntimeID] == "" || waiting[target.RuntimeID] == "" {
		t.Fatalf("targets did not progress independently: waiting=%v failures=%v", waiting, failures)
	}

	pending, err := confirmMissingCleanupTargets(ctx, c, c, factory, []RuntimeCleanupTarget{target}, "op-original", nil)
	if err != nil || !pending {
		t.Fatalf("missing CR incorrectly completed: pending=%v err=%v", pending, err)
	}
	restored := &platformv1alpha1.AgentRuntime{}
	if err := c.Get(ctx, types.NamespacedName{Name: target.RuntimeID}, restored); err != nil {
		t.Fatal(err)
	}
	if restored.Annotations["platform.mbox.local/cleanup-operation-id"] != "op-original" || restored.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped || len(restored.Finalizers) == 0 {
		t.Fatal("target not restored for cleanup")
	}
	// A CR visible only to the API reader must block completion on a stale list.
	pending, err = confirmMissingCleanupTargets(ctx, c, c, factory, []RuntimeCleanupTarget{target}, "op-original", nil)
	if err != nil || !pending {
		t.Fatal("stale inventory completed deletion")
	}
	restored.Finalizers = nil
	if err := c.Update(ctx, restored); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, restored); err != nil {
		t.Fatal(err)
	}
	status = http.StatusServiceUnavailable
	if pending, err := confirmMissingCleanupTargets(ctx, c, c, factory, []RuntimeCleanupTarget{target}, "op-original", nil); !pending || err == nil {
		t.Fatal("failed query treated as completion")
	}
	status = http.StatusNotFound
	if pending, err := confirmMissingCleanupTargets(ctx, c, c, factory, []RuntimeCleanupTarget{target}, "op-original", nil); pending || err != nil {
		t.Fatalf("confirmed absence did not complete: %v", err)
	}
	if requests != 3 {
		t.Fatalf("unexpected query count %d", requests)
	}
}

func TestCleanupTargetsCaptureEveryWorkerAndPreserveOriginalBinding(t *testing.T) {
	runtimes := []platformv1alpha1.AgentRuntime{
		{ObjectMeta: metav1.ObjectMeta{Name: "rt-a"}, Spec: platformv1alpha1.AgentRuntimeSpec{AgentRef: "ag-admin"}, Status: platformv1alpha1.AgentRuntimeStatus{WorkerPodName: "worker-a", WorkerPodUID: "uid-a"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "rt-b"}, Spec: platformv1alpha1.AgentRuntimeSpec{AgentRef: "ag-admin"}, Status: platformv1alpha1.AgentRuntimeStatus{WorkerPodName: "worker-b", WorkerPodUID: "uid-b"}},
	}
	targets, changed := captureCleanupTargets(nil, runtimes, "workers")
	if !changed || len(targets) != 2 || targets[0].WorkerPodUID != "uid-a" || targets[1].WorkerPodUID != "uid-b" {
		t.Fatalf("lost Worker targets: %#v", targets)
	}
	runtimes[0].Status.WorkerPodUID = "replacement"
	targets, _ = captureCleanupTargets(targets, runtimes, "workers")
	if targets[0].WorkerPodUID != "uid-a" {
		t.Fatal("lost original Worker identity")
	}
}

func TestDeleteTargetRejectsConcurrentPlacement(t *testing.T) {
	_, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	key := types.NamespacedName{Name: "rt-admin"}
	stale := &platformv1alpha1.AgentRuntime{}
	if err := c.Get(ctx, key, stale); err != nil {
		t.Fatal(err)
	}
	current := stale.DeepCopy()
	current.Annotations = map[string]string{"placement": "changed"}
	if err := c.Update(ctx, current); err != nil {
		t.Fatal(err)
	}
	if err := deleteCleanupTarget(ctx, c, stale); err == nil {
		t.Fatal("deleted a target changed after capture")
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(stale), current); err != nil {
		t.Fatal(err)
	}
}
