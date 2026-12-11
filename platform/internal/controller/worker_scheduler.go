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
	"cmp"
	"context"
	"fmt"
	"net"
	"net/http"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/manager"
	"github.com/cliffordll/magicbox/platform/internal/workernginx"
)

// ManagerClientFactory resolves the Manager client for one scheduled Worker Pod.
type ManagerClientFactory interface {
	ClientFor(string) (manager.RuntimeClient, error)
}

// HTTPManagerClientFactory creates Manager M0 HTTP clients.
type HTTPManagerClientFactory struct {
	HTTPClient *http.Client
}

// ClientFor implements ManagerClientFactory.
func (f *HTTPManagerClientFactory) ClientFor(endpoint string) (manager.RuntimeClient, error) {
	return manager.NewClient(endpoint, f.HTTPClient)
}

type runtimePlacement struct {
	pod             *corev1.Pod
	manager         manager.RuntimeClient
	managerEndpoint string
	dataEndpoint    string
}

type schedulingCandidate struct {
	placement     runtimePlacement
	runtimeCount  int
	revisionCount int
}

type schedulingDecision struct {
	placement *runtimePlacement
	reason    string
	message   string
}

type schedulingDiagnostics struct {
	total              int
	current            int
	ready              int
	notReady           int
	draining           int
	terminating        int
	templateMismatch   int
	selectorMismatch   int
	poolFull           int
	managerUnavailable int
	managerMismatch    int
	scaleUpThreshold   int
}

func (r *AgentRuntimeReconciler) scheduleRuntime(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
	pool *platformv1alpha1.WorkerPool,
) (schedulingDecision, error) {
	reader := r.placementReader()
	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, client.InNamespace(r.workloadNamespace()),
		client.MatchingLabels{workerPoolLabel: pool.Name}); err != nil {
		return schedulingDecision{}, fmt.Errorf("list Worker Pods: %w", err)
	}
	runtimes := &platformv1alpha1.AgentRuntimeList{}
	if err := reader.List(ctx, runtimes); err != nil {
		return schedulingDecision{}, fmt.Errorf("list AgentRuntimes: %w", err)
	}
	reservations, revisions := runtimeReservations(runtimes.Items, runtimeObject.Spec.RevisionRef)
	selector := labels.Everything()
	if runtimeObject.Spec.WorkerSelector != nil {
		var err error
		selector, err = metav1.LabelSelectorAsSelector(runtimeObject.Spec.WorkerSelector)
		if err != nil {
			return schedulingDecision{}, fmt.Errorf("convert Worker selector: %w", err)
		}
	}

	candidates := make([]schedulingCandidate, 0, len(pods.Items))
	thresholdCandidates := make([]schedulingCandidate, 0, len(pods.Items))
	diagnostics := schedulingDiagnostics{total: len(pods.Items)}
	softLimit := workerRuntimeLimit(
		pool.Spec.Capacity.MaxRuntimesPerPod,
		pool.Spec.ScaleUpPolicy.ThresholdPercent,
		100,
	)
	placementTarget := workerRuntimeLimit(
		pool.Spec.Capacity.MaxRuntimesPerPod,
		pool.Spec.ScaleUpPolicy.PlacementTargetPercent,
		100,
	)
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !pod.DeletionTimestamp.IsZero() {
			diagnostics.terminating++
			continue
		}
		diagnostics.current++
		if !workerPodMatchesPool(pod, pool) {
			diagnostics.templateMismatch++
			continue
		}
		if !podReady(pod) {
			diagnostics.notReady++
			continue
		}
		if pod.Annotations[workerStateAnnotation] == workerStateDraining {
			diagnostics.draining++
			continue
		}
		if !selector.Matches(labelsForPod(pod)) {
			diagnostics.selectorMismatch++
			continue
		}
		diagnostics.ready++
		managerEndpoint := workerEndpoint(pod.Status.PodIP, 8080)
		managerClient, err := r.ManagerFactory.ClientFor(managerEndpoint)
		if err != nil {
			diagnostics.managerUnavailable++
			continue
		}
		capacity, err := managerClient.Capacity(ctx)
		if err != nil {
			diagnostics.managerUnavailable++
			continue
		}
		reserved := reservations[pod.UID]
		poolSlots := int(pool.Spec.Capacity.MaxRuntimesPerPod) - reserved
		if capacity.ManagerState != manager.ManagerReady || capacity.Draining || capacity.ShuttingDown {
			diagnostics.managerUnavailable++
			continue
		}
		if poolSlots <= 0 {
			diagnostics.poolFull++
			continue
		}
		if capacity.AvailableRuntimeSlots <= 0 {
			diagnostics.managerMismatch++
			continue
		}
		dataURL, err := workernginx.RuntimeAPIURL(
			workerEndpoint(pod.Status.PodIP, 8090),
			runtimeObject.Spec.AgentRef,
			runtimeObject.Name,
			"/api",
		)
		if err != nil {
			diagnostics.managerUnavailable++
			continue
		}
		candidate := schedulingCandidate{
			placement: runtimePlacement{
				pod: pod.DeepCopy(), manager: managerClient,
				managerEndpoint: managerEndpoint, dataEndpoint: dataURL.String(),
			},
			runtimeCount:  reserved,
			revisionCount: revisions[pod.UID],
		}
		if reserved >= softLimit {
			diagnostics.scaleUpThreshold++
			thresholdCandidates = append(thresholdCandidates, candidate)
			continue
		}
		candidates = append(candidates, candidate)
	}
	if len(candidates) == 0 && len(thresholdCandidates) > 0 &&
		int32(diagnostics.current) >= pool.Spec.MaxReplicas {
		// The soft limit must not reduce the configured hard capacity when the
		// WorkerPool is not allowed to create another Pod.
		candidates = thresholdCandidates
	}
	if len(candidates) > 0 {
		preferred := make([]schedulingCandidate, 0, len(candidates))
		for _, candidate := range candidates {
			if candidate.runtimeCount < placementTarget {
				preferred = append(preferred, candidate)
			}
		}
		if len(preferred) > 0 {
			candidates = preferred
		}
	}
	if len(candidates) == 0 {
		reason := diagnostics.reason(pool.Spec.MaxReplicas)
		return schedulingDecision{reason: reason, message: diagnostics.message()}, nil
	}
	slices.SortFunc(candidates, func(left, right schedulingCandidate) int {
		if runtimeObject.Spec.PlacementPolicy == platformv1alpha1.PlacementPolicyPackByRevision {
			if left.revisionCount != right.revisionCount {
				return cmp.Compare(right.revisionCount, left.revisionCount)
			}
			if left.runtimeCount != right.runtimeCount {
				return cmp.Compare(right.runtimeCount, left.runtimeCount)
			}
		} else if left.runtimeCount != right.runtimeCount {
			return cmp.Compare(left.runtimeCount, right.runtimeCount)
		}
		return cmp.Compare(left.placement.pod.Name, right.placement.pod.Name)
	})
	return schedulingDecision{placement: &candidates[0].placement}, nil
}

func (r *AgentRuntimeReconciler) placementReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (d schedulingDiagnostics) reason(maxReplicas int32) string {
	switch {
	case d.ready == 0 && d.selectorMismatch > 0:
		return "WorkerSelectorMismatch"
	case d.ready == 0:
		return "NoReadyWorker"
	case d.managerUnavailable > 0:
		return "ManagerCapacityUnavailable"
	case d.managerMismatch > 0:
		return "ManagerCapacityMismatch"
	case d.scaleUpThreshold > 0 && int32(d.current) < maxReplicas:
		return "PoolScaleUpThreshold"
	case d.poolFull > 0 && int32(d.current) >= maxReplicas:
		return "AtMaxReplicas"
	case d.poolFull > 0:
		return "PoolCapacityExhausted"
	default:
		return "NoSchedulableWorker"
	}
}

func (d schedulingDiagnostics) message() string {
	return fmt.Sprintf(
		"Evaluated %d Worker Pods: ready=%d notReady=%d draining=%d terminating=%d templateMismatch=%d selectorMismatch=%d poolFull=%d scaleUpThreshold=%d managerUnavailable=%d managerCapacityMismatch=%d",
		d.total, d.ready, d.notReady, d.draining, d.terminating, d.templateMismatch,
		d.selectorMismatch, d.poolFull, d.scaleUpThreshold, d.managerUnavailable, d.managerMismatch,
	)
}

func workerRuntimeLimit(maxRuntimes, percent, defaultPercent int32) int {
	if percent <= 0 {
		percent = defaultPercent
	}
	limit := int(maxRuntimes * percent / 100)
	if limit < 1 {
		return 1
	}
	return limit
}

func runtimeReservations(
	runtimes []platformv1alpha1.AgentRuntime,
	revisionName string,
) (map[types.UID]int, map[types.UID]int) {
	all := map[types.UID]int{}
	revisions := map[types.UID]int{}
	for i := range runtimes {
		runtimeObject := &runtimes[i]
		if runtimeWorkerUID(runtimeObject) == "" ||
			!runtimeOccupiesWorker(runtimeObject) {
			continue
		}
		all[runtimeWorkerUID(runtimeObject)]++
		if runtimeObject.Spec.RevisionRef == revisionName {
			revisions[runtimeWorkerUID(runtimeObject)]++
		}
	}
	return all, revisions
}

func workerEndpoint(ip string, port int) string {
	return "http://" + net.JoinHostPort(ip, fmt.Sprintf("%d", port))
}

func labelsForPod(pod *corev1.Pod) labels.Set { return labels.Set(pod.Labels) }

func runtimeOccupiesWorker(obj *platformv1alpha1.AgentRuntime) bool {
	if !obj.DeletionTimestamp.IsZero() || obj.Annotations[orphanBindingAnnotation] != "" {
		return obj.Annotations["platform.mbox.local/cleanup-capacity-released"] != "true"
	}
	return obj.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped
}
