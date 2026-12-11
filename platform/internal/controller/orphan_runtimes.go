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
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/manager"
)

const orphanBindingAnnotation = "platform.mbox.local/orphan-cleanup-binding"

type orphanBinding struct {
	PodName string    `json:"pod_name"`
	PodUID  types.UID `json:"pod_uid"`
	PodIP   string    `json:"pod_ip"`
}

// OrphanRuntimeScanner restores cleanup-only records. It never starts a process.
// All existence/ownership checks use the uncached API reader. The existing
// Runtime controller owns cleanup, durable failure state, and explicit retry.
type OrphanRuntimeScanner struct {
	Client                     client.Client
	APIReader                  client.Reader
	ManagerFactory             ManagerClientFactory
	WorkloadNamespace          string
	ExclusiveRuntimeManagement bool
	noticed                    map[string]string
}

func (s *OrphanRuntimeScanner) NeedLeaderElection() bool { return true }
func (s *OrphanRuntimeScanner) Start(ctx context.Context) error {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		if err := s.Scan(ctx); err != nil {
			logf.FromContext(ctx).Error(err, "Could not reconcile Worker Runtime inventories")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (s *OrphanRuntimeScanner) note(ctx context.Context, key, message string, fields ...any) {
	if s.noticed == nil {
		s.noticed = map[string]string{}
	}
	if s.noticed[key] != message {
		logf.FromContext(ctx).Info(message, append([]any{"runtimeWorker", key}, fields...)...)
		s.noticed[key] = message
	}
}

func (s *OrphanRuntimeScanner) Scan(ctx context.Context) error {
	if s.APIReader == nil || s.ManagerFactory == nil {
		return fmt.Errorf("orphan scan requires API reader and Worker Manager factory")
	}
	var pods corev1.PodList
	if err := s.APIReader.List(ctx, &pods, client.InNamespace(s.WorkloadNamespace), client.MatchingLabels{"app.kubernetes.io/managed-by": "mboxplatform", "app.kubernetes.io/name": "mbox-worker"}); err != nil {
		return err
	}
	var runtimes platformv1alpha1.AgentRuntimeList
	if err := s.APIReader.List(ctx, &runtimes); err != nil {
		return err
	}
	known := map[string]platformv1alpha1.AgentRuntime{}
	for _, obj := range runtimes.Items {
		known[obj.Name] = obj
	}
	active := map[string]bool{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !pod.DeletionTimestamp.IsZero() || !podReady(pod) {
			continue
		}
		pool := &platformv1alpha1.WorkerPool{}
		if err := s.APIReader.Get(ctx, types.NamespacedName{Name: pod.Labels[workerPoolLabel]}, pool); err != nil {
			continue
		}
		owner := metav1.GetControllerOf(pod)
		if owner == nil || owner.Kind != "WorkerPool" || owner.APIVersion != platformv1alpha1.GroupVersion.String() || owner.UID != pool.UID || owner.Name != pool.Name {
			continue
		}
		mc, err := s.ManagerFactory.ClientFor(workerEndpoint(pod.Status.PodIP, 8080))
		if err != nil {
			continue
		}
		inventory, ok := mc.(manager.RuntimeInventoryClient)
		if !ok {
			continue
		}
		scanCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		items, err := inventory.ListRuntimes(scanCtx)
		cancel()
		workerKey := string(pod.UID)
		if err != nil {
			active[workerKey] = true
			s.note(ctx, workerKey, "Could not read Worker inventory", "worker", pod.Name, "workerUID", pod.UID, "agent", "", "runtime", "", "operationID", "")
			continue
		}
		for _, item := range items {
			key := workerKey + "/" + item.RuntimeID
			if record, exists := known[item.RuntimeID]; exists {
				if uid := runtimeWorkerUID(&record); uid != "" && uid != pod.UID {
					active[key] = true
					s.note(ctx, key, "Skipped Runtime with a different Kubernetes Worker binding", "agent", item.AgentID, "runtime", item.RuntimeID, "worker", pod.Name, "workerUID", pod.UID, "operationID", cleanupOperationID(&record))
				}
				continue
			}
			active[key] = true
			if s.noticed[key] == "" {
				s.note(ctx, key, "Found Manager Runtime missing from Kubernetes", "agent", item.AgentID, "runtime", item.RuntimeID, "worker", pod.Name, "workerUID", pod.UID, "operationID", "orphan/"+string(pod.UID)+"/"+item.RuntimeID)
			}
			checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := s.confirmAndRestore(checkCtx, pod, pool, mc, item)
			cancel()
			if err != nil {
				s.note(ctx, key, "Skipped unconfirmed Runtime: "+err.Error(), "agent", item.AgentID, "runtime", item.RuntimeID, "worker", pod.Name, "workerUID", pod.UID, "operationID", "orphan/"+string(pod.UID)+"/"+item.RuntimeID)
			} else {
				s.note(ctx, key, "Confirmed orphan Runtime and persisted cleanup record", "agent", item.AgentID, "runtime", item.RuntimeID, "worker", pod.Name, "workerUID", pod.UID, "operationID", "orphan/"+string(pod.UID)+"/"+item.RuntimeID)
			}
		}
	}
	for key := range s.noticed {
		if !active[key] {
			delete(s.noticed, key)
		}
	}
	return nil
}

func (s *OrphanRuntimeScanner) confirmAndRestore(ctx context.Context, pod *corev1.Pod, pool *platformv1alpha1.WorkerPool, mc manager.RuntimeClient, item manager.RuntimeStatus) error {
	if !s.ExclusiveRuntimeManagement {
		return fmt.Errorf("exclusive Controller creation is not enabled; inventory only")
	}
	if item.State == manager.RuntimeStarting || item.State == manager.RuntimeRestarting {
		return fmt.Errorf("Runtime creation or restart is in progress")
	}

	// Re-read the original Pod; a reused IP must never redirect cleanup.
	freshPod := &corev1.Pod{}
	if err := s.APIReader.Get(ctx, client.ObjectKeyFromObject(pod), freshPod); err != nil {
		return err
	}
	if freshPod.UID != pod.UID || freshPod.Status.PodIP != pod.Status.PodIP || !freshPod.DeletionTimestamp.IsZero() {
		return fmt.Errorf("Worker identity changed")
	}
	owner := metav1.GetControllerOf(freshPod)
	if owner == nil || owner.UID != pool.UID || freshPod.Labels[workerPoolLabel] != pool.Name {
		return fmt.Errorf("Worker ownership changed")
	}
	// Legacy Managers lack a per-record owner marker. Only managed Workers with
	// a matching Agent/WorkerPool and a compatible published revision qualify.
	agent := &platformv1alpha1.Agent{}
	if err := s.APIReader.Get(ctx, types.NamespacedName{Name: item.AgentID}, agent); err != nil {
		return err
	}
	if agent.Spec.WorkerPoolRef != pool.Name {
		return fmt.Errorf("Agent does not belong to WorkerPool")
	}
	var revisions platformv1alpha1.AgentRevisionList
	if err := s.APIReader.List(ctx, &revisions); err != nil {
		return err
	}
	revisionName := ""
	for _, revision := range revisions.Items {
		if revision.Spec.AgentRef == item.AgentID && revision.Spec.RuntimeSpecRef == item.RuntimeSpec && revision.Spec.LifecycleState != platformv1alpha1.RevisionLifecycleDraft {
			revisionName = revision.Name
			break
		}
	}
	if revisionName == "" {
		return fmt.Errorf("no matching managed revision")
	}
	observed, err := mc.GetRuntime(ctx, item.AgentID, item.RuntimeID)
	if err != nil {
		return err
	}
	if observed.AgentID != item.AgentID || observed.RuntimeID != item.RuntimeID || observed.RuntimeSpec != item.RuntimeSpec || observed.Generation != item.Generation {
		return fmt.Errorf("Manager Runtime identity changed")
	}
	if observed.State == manager.RuntimeStarting || observed.State == manager.RuntimeRestarting {
		return fmt.Errorf("Runtime creation or restart is in progress")
	}
	existing := &platformv1alpha1.AgentRuntime{}
	if err := s.APIReader.Get(ctx, types.NamespacedName{Name: item.RuntimeID}, existing); !apierrors.IsNotFound(err) {
		if err != nil {
			return err
		}
		return fmt.Errorf("Runtime already has a Kubernetes record")
	}
	binding, _ := json.Marshal(orphanBinding{PodName: pod.Name, PodUID: pod.UID, PodIP: pod.Status.PodIP})
	// Route allocation prevents replica reconciliation from treating the cleanup
	// record as a warm replica. No ownerRef: Agent GC must not erase its evidence.
	restored := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: item.RuntimeID, Finalizers: []string{agentRuntimeFinalizer}, Annotations: map[string]string{orphanBindingAnnotation: string(binding), "platform.mbox.local/cleanup-operation-id": "orphan/" + string(pod.UID) + "/" + item.RuntimeID}},
		Spec:       platformv1alpha1.AgentRuntimeSpec{AgentRef: item.AgentID, RevisionRef: revisionName, WorkerPoolRef: pool.Name, AllocationMode: platformv1alpha1.RuntimeAllocationRoute, PlacementPolicy: platformv1alpha1.PlacementPolicyPackByRevision, DesiredState: platformv1alpha1.RuntimeStateStopped},
	}
	// Create is the final atomic absence check. A concurrent creator wins safely.
	return s.Client.Create(ctx, restored)
}

func (r *AgentRuntimeReconciler) restoreOrphanBinding(ctx context.Context, obj *platformv1alpha1.AgentRuntime) error {
	var binding orphanBinding
	if err := json.Unmarshal([]byte(obj.Annotations[orphanBindingAnnotation]), &binding); err != nil {
		return err
	}
	if binding.PodName == "" || binding.PodUID == "" {
		return fmt.Errorf("incomplete orphan Worker binding")
	}
	if obj.Status.WorkerPodUID != "" {
		if obj.Status.WorkerPodUID != binding.PodUID {
			return fmt.Errorf("orphan Worker binding changed")
		}
		return nil
	}
	base := obj.DeepCopy()
	obj.Status.WorkerPodName = binding.PodName
	obj.Status.WorkerPodUID = binding.PodUID
	obj.Status.WorkerPodIP = binding.PodIP
	obj.Status.WorkerPoolRef = obj.Spec.WorkerPoolRef
	obj.Status.ManagerEndpoint = workerEndpoint(binding.PodIP, 8080)
	obj.Status.Phase = platformv1alpha1.AgentRuntimePhaseDeleting
	return r.Status().Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

// The durable binding also protects capacity during the create -> status ->
// delete transition, before the status subresource has been restored.
func runtimeWorkerUID(obj *platformv1alpha1.AgentRuntime) types.UID {
	if obj.Status.WorkerPodUID != "" {
		return obj.Status.WorkerPodUID
	}
	var binding orphanBinding
	if json.Unmarshal([]byte(obj.Annotations[orphanBindingAnnotation]), &binding) == nil {
		return binding.PodUID
	}
	return ""
}
