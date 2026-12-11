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
	"encoding/json"
	"errors"
	"fmt"
	"github.com/cliffordll/magicbox/platform/internal/cleanupresult"
	"net"
	"net/http"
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

// RuntimeCleanupTarget survives loss of the Runtime CR while a delete is pending.
type RuntimeCleanupTarget struct {
	AgentID         string                            `json:"agent_id"`
	RuntimeID       string                            `json:"runtime_id"`
	WorkerPodUID    types.UID                         `json:"worker_pod_uid"`
	WorkerPodName   string                            `json:"worker_pod_name,omitempty"`
	WorkerNamespace string                            `json:"worker_namespace,omitempty"`
	Spec            platformv1alpha1.AgentRuntimeSpec `json:"spec"`
}

type cleanupIdentityLostError struct{ reason string }

func (e *cleanupIdentityLostError) Error() string { return e.reason }

type cleanupManagerFactory interface {
	ClientFor(string) (manager.RuntimeClient, error)
}

func captureCleanupTargets(existing []RuntimeCleanupTarget, runtimes []platformv1alpha1.AgentRuntime, namespace string) ([]RuntimeCleanupTarget, bool) {
	if namespace == "" {
		namespace = "mboxworker-system"
	}
	changed := false
	for _, obj := range runtimes {
		index := -1
		for i := range existing {
			if existing[i].RuntimeID == obj.Name {
				index = i
				break
			}
		}
		target := RuntimeCleanupTarget{AgentID: obj.Spec.AgentRef, RuntimeID: obj.Name, WorkerPodUID: obj.Status.WorkerPodUID, WorkerPodName: obj.Status.WorkerPodName, WorkerNamespace: namespace, Spec: *obj.Spec.DeepCopy()}
		if index < 0 {
			existing = append(existing, target)
			changed = true
		} else if existing[index].WorkerPodUID == "" && target.WorkerPodUID != "" {
			existing[index] = target
			changed = true
		}
	}
	return existing, changed
}

// A missing CR alone cannot complete an accepted deletion. Confirm absence on the
// original Worker or restore a cleanup-only CR using the persisted target identity.
func confirmMissingCleanupTarget(ctx context.Context, c client.Client, reader client.Reader, factory cleanupManagerFactory, targets []RuntimeCleanupTarget, operationID string, current []platformv1alpha1.AgentRuntime, offlineOwned bool) (bool, error) {
	if reader == nil {
		reader = c
	}
	pending := false
	seen := map[string]bool{}
	for _, obj := range current {
		seen[obj.Name] = true
	}
	for _, target := range targets {
		if seen[target.RuntimeID] {
			continue
		}
		obj := &platformv1alpha1.AgentRuntime{}
		err := reader.Get(ctx, types.NamespacedName{Name: target.RuntimeID}, obj)
		if err == nil {
			pending = true
			continue
		}
		if !apierrors.IsNotFound(err) {
			return true, err
		}
		// Unbound targets have never been sent to Manager. Deletion uses an RV
		// precondition, so a concurrent placement must be captured before deletion.
		if target.WorkerPodUID == "" {
			continue
		}
		evidence := cleanupresult.Target{AgentID: target.AgentID, RuntimeID: target.RuntimeID, WorkerPodUID: string(target.WorkerPodUID)}
		confirmed, err := cleanupresult.Confirmed(ctx, reader, operationID, evidence)
		if err != nil {
			return true, err
		}
		if confirmed {
			continue
		}
		pod := &corev1.Pod{}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: target.WorkerNamespace, Name: target.WorkerPodName}, pod); err != nil {
			if apierrors.IsNotFound(err) {
				return true, &cleanupIdentityLostError{fmt.Sprintf("Original Worker %s/%s (UID %s) no longer exists; cleanup cannot be confirmed", target.WorkerNamespace, target.WorkerPodName, target.WorkerPodUID)}
			}
			return true, err
		}
		if pod.UID != target.WorkerPodUID {
			return true, &cleanupIdentityLostError{fmt.Sprintf("Original Worker %s/%s UID changed from %s to %s; cleanup cannot be confirmed", target.WorkerNamespace, target.WorkerPodName, target.WorkerPodUID, pod.UID)}
		}
		if pod.Status.PodIP == "" {
			return true, fmt.Errorf("original Worker for %s cannot be confirmed", target.RuntimeID)
		}
		endpoint := "http://" + net.JoinHostPort(pod.Status.PodIP, "8080")
		var mc manager.RuntimeClient
		if factory != nil {
			mc, err = factory.ClientFor(endpoint)
		} else {
			mc, err = manager.NewClient(endpoint, &http.Client{Timeout: 10 * time.Second})
		}
		if err != nil {
			return true, err
		}
		queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		status, err := mc.GetRuntime(queryCtx, target.AgentID, target.RuntimeID)
		cancel()
		if manager.IsStatus(err, http.StatusNotFound) {
			if err := cleanupresult.Record(ctx, c, reader, evidence); err != nil {
				return true, err
			}
			continue
		}
		if err != nil {
			return true, err
		}
		if status.AgentID != target.AgentID || status.RuntimeID != target.RuntimeID {
			return true, fmt.Errorf("Manager returned a different Runtime identity")
		}
		binding, _ := json.Marshal(map[string]any{"pod_name": pod.Name, "pod_uid": pod.UID, "pod_ip": pod.Status.PodIP})
		restored := &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: target.RuntimeID, Finalizers: []string{"platform.mbox.local/agentruntime-cleanup"}, Annotations: map[string]string{"platform.mbox.local/orphan-cleanup-binding": string(binding), "platform.mbox.local/cleanup-operation-id": operationID}}, Spec: target.Spec}
		if offlineOwned {
			restored.Labels = map[string]string{cleanupresult.OfflineOwnerLabel: operationID}
		}
		restored.Spec.DesiredState = platformv1alpha1.RuntimeStateStopped
		restored.Spec.AllocationMode = platformv1alpha1.RuntimeAllocationRoute
		if err := c.Create(ctx, restored); err != nil && !apierrors.IsAlreadyExists(err) {
			return true, err
		}
		logf.FromContext(ctx).Info("Restored missing deletion target", "agent", target.AgentID, "runtime", target.RuntimeID, "worker", pod.Name, "workerUID", pod.UID, "operationID", operationID)
		pending = true
	}
	return pending, nil
}

func deleteCleanupTarget(ctx context.Context, c client.Client, obj *platformv1alpha1.AgentRuntime) error {
	return c.Delete(ctx, obj, client.Preconditions{ResourceVersion: &obj.ResourceVersion})
}

// Inspect each original Worker independently; one unavailable Worker must not
// prevent another missing target from being recovered in this pass.
func inspectMissingCleanupTargets(ctx context.Context, c client.Client, reader client.Reader, factory cleanupManagerFactory, targets []RuntimeCleanupTarget, operationID string, current []platformv1alpha1.AgentRuntime, offlineOwned ...bool) (map[string]string, map[string]string, error) {
	pending := map[string]string{}
	failed := map[string]string{}
	var errs []error
	for _, target := range targets {
		waiting, err := confirmMissingCleanupTarget(ctx, c, reader, factory, []RuntimeCleanupTarget{target}, operationID, current, len(offlineOwned) != 0 && offlineOwned[0])
		if err != nil {
			var lost *cleanupIdentityLostError
			if errors.As(err, &lost) {
				failed[target.RuntimeID] = err.Error()
			} else {
				pending[target.RuntimeID] = err.Error()
			}
			errs = append(errs, fmt.Errorf("%s: %w", target.RuntimeID, err))
		} else if waiting {
			pending[target.RuntimeID] = "Waiting for the restored Runtime cleanup result"
		}
	}
	return pending, failed, errors.Join(errs...)
}

func confirmMissingCleanupTargets(ctx context.Context, c client.Client, reader client.Reader, factory cleanupManagerFactory, targets []RuntimeCleanupTarget, operationID string, current []platformv1alpha1.AgentRuntime) (bool, error) {
	pending, failed, err := inspectMissingCleanupTargets(ctx, c, reader, factory, targets, operationID, current)
	return len(pending)+len(failed) > 0, err
}
