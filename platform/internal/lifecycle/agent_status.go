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
	"net/http"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
)

type agentStatusResponse struct {
	DesiredReplicas       int32                                       `json:"desired_replicas"`
	ActualReplicas        int                                         `json:"actual_replicas"`
	AvailableReplicas     int                                         `json:"available_replicas"`
	TrafficUpdate         *TrafficUpdate                              `json:"traffic_update,omitempty"`
	AgentID               string                                      `json:"agent_id"`
	AgentSlug             string                                      `json:"agent_slug,omitempty"`
	AgentName             string                                      `json:"agent_name"`
	ServingState          platformv1alpha1.ServingState               `json:"serving_state"`
	RuntimeState          platformv1alpha1.RuntimeState               `json:"runtime_state"`
	RuntimeAllocationMode platformv1alpha1.AgentRuntimeAllocationMode `json:"runtime_allocation_mode"`
	WorkerPoolID          string                                      `json:"worker_pool_id"`
	ReadyReplicas         int32                                       `json:"ready_replicas"`
	LifecycleStatus       platformv1alpha1.AgentLifecycleStatus       `json:"lifecycle_status"`
	ActiveVersion         *string                                     `json:"active_version"`
	RuntimeCount          int                                         `json:"runtime_count"`
	ReadyRuntimeCount     int                                         `json:"ready_runtime_count"`
	ActiveRequestCount    *int64                                      `json:"active_request_count"`
	RecentRequestCount    *int64                                      `json:"recent_request_count"`
	CurrentOperationID    *string                                     `json:"current_operation_id"`
	ObservedAt            time.Time                                   `json:"observed_at"`
	Revisions             []agentRevisionStatus                       `json:"revisions"`
	Runtimes              []agentRuntimeStatus                        `json:"runtimes"`
}

type agentRevisionStatus struct {
	DesiredReplicas   int32                                   `json:"desired_replicas"`
	ActualReplicas    int                                     `json:"actual_replicas"`
	AvailableReplicas int                                     `json:"available_replicas"`
	Version           string                                  `json:"version"`
	Image             string                                  `json:"image"`
	RuntimeSpec       string                                  `json:"runtime_spec"`
	Parameters        map[string]string                       `json:"parameters,omitempty"`
	ConfigRef         *corev1.LocalObjectReference            `json:"config_ref,omitempty"`
	SecretRefs        []corev1.LocalObjectReference           `json:"secret_refs,omitempty"`
	LifecycleState    platformv1alpha1.RevisionLifecycleState `json:"lifecycle_state"`
	ZeroTrafficAction string                                  `json:"zero_traffic_action,omitempty"`
	TrafficWeight     int32                                   `json:"traffic_weight"`
	RuntimeReplicas   int32                                   `json:"runtime_replicas"`
	RuntimeCount      int                                     `json:"runtime_count"`
	ReadyRuntimeCount int                                     `json:"ready_runtime_count"`
	PhaseCounts       map[string]int                          `json:"phase_counts"`
}

type agentRuntimeStatus struct {
	RuntimeID         string                                 `json:"runtime_id"`
	Version           string                                 `json:"version"`
	AllocationMode    platformv1alpha1.RuntimeAllocationMode `json:"allocation_mode"`
	DesiredState      platformv1alpha1.RuntimeState          `json:"desired_state"`
	Phase             platformv1alpha1.AgentRuntimePhase     `json:"phase"`
	WorkerPoolID      string                                 `json:"worker_pool_id"`
	WorkerPod         string                                 `json:"worker_pod,omitempty"`
	WorkerPodIP       string                                 `json:"worker_pod_ip,omitempty"`
	AcceptingRequests bool                                   `json:"accepting_requests"`
	ActiveRequests    int64                                  `json:"active_requests"`
}

func (h *Handler) serveAgentStatus(response http.ResponseWriter, request *http.Request, agentID string) {
	if request.Method != http.MethodGet {
		response.Header().Set("Allow", http.MethodGet)
		writeError(response, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	agent := &platformv1alpha1.Agent{}
	if err := h.Client.Get(request.Context(), types.NamespacedName{Name: agentID}, agent); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	trafficUpdate, err := readTrafficUpdate(agent)
	if err != nil {
		writeError(response, 503, "invalid_traffic_update_state")
		return
	}
	var revisionList platformv1alpha1.AgentRevisionList
	if err := h.Client.List(request.Context(), &revisionList); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	var runtimeList platformv1alpha1.AgentRuntimeList
	if err := h.Client.List(request.Context(), &runtimeList); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	targets := make(map[string]platformv1alpha1.AgentRevisionTarget, len(agent.Spec.Revisions))
	for _, target := range agent.Spec.Revisions {
		targets[target.RevisionRef] = target
	}
	revisionVersions := make(map[string]string, len(revisionList.Items))
	for _, revision := range revisionList.Items {
		if revision.Spec.AgentRef == agentID {
			revisionVersions[revision.Name] = revision.Spec.Version
		}
	}
	runtimesByRevision := make(map[string][]platformv1alpha1.AgentRuntime)
	runtimes := make([]agentRuntimeStatus, 0)
	for _, runtimeObject := range runtimeList.Items {
		if runtimeObject.Spec.AgentRef != agentID {
			continue
		}
		runtimesByRevision[runtimeObject.Spec.RevisionRef] = append(runtimesByRevision[runtimeObject.Spec.RevisionRef], runtimeObject)
		runtimes = append(runtimes, agentRuntimeStatus{
			RuntimeID: runtimeObject.Name, Version: revisionVersions[runtimeObject.Spec.RevisionRef],
			AllocationMode: runtimeObject.Spec.AllocationMode, DesiredState: runtimeObject.Spec.DesiredState,
			Phase: runtimeObject.Status.Phase, WorkerPoolID: runtimeObject.Spec.WorkerPoolRef,
			WorkerPod: runtimeObject.Status.WorkerPodName, WorkerPodIP: runtimeObject.Status.WorkerPodIP,
			AcceptingRequests: runtimeObject.Status.AcceptingRequests, ActiveRequests: runtimeObject.Status.ActiveRequests,
		})
	}
	revisions := make([]agentRevisionStatus, 0, len(targets))
	readyRuntimeCount := 0
	activeVersions := make([]string, 0, len(targets))
	for _, revision := range revisionList.Items {
		if revision.Spec.AgentRef != agentID {
			continue
		}
		target := targets[revision.Name]
		phaseCounts := make(map[string]int)
		ready := 0
		actual := 0
		for _, runtimeObject := range runtimesByRevision[revision.Name] {
			phaseCounts[string(runtimeObject.Status.Phase)]++
			if runtimeObject.DeletionTimestamp.IsZero() {
				actual++
			}
			if runtimeAvailable(runtimeObject) {
				ready++
			}
		}
		revisions = append(revisions, agentRevisionStatus{
			DesiredReplicas: target.Replicas, ActualReplicas: actual, AvailableReplicas: ready,
			Version: revision.Spec.Version, Image: revision.Spec.Image,
			RuntimeSpec: revision.Spec.RuntimeSpecRef, Parameters: cloneStringMap(revision.Spec.Parameters),
			ConfigRef: cloneLocalRef(revision.Spec.ConfigRef), SecretRefs: append([]corev1.LocalObjectReference(nil), revision.Spec.SecretRefs...),
			LifecycleState: revision.Spec.LifecycleState, TrafficWeight: target.TrafficWeight,
			ZeroTrafficAction: strings.ToLower(string(revision.Spec.ZeroTrafficAction)),
			RuntimeReplicas:   target.Replicas, RuntimeCount: len(runtimesByRevision[revision.Name]),
			ReadyRuntimeCount: ready, PhaseCounts: phaseCounts,
		})
		readyRuntimeCount += ready
		if target.TrafficWeight > 0 {
			activeVersions = append(activeVersions, revision.Spec.Version)
		}
	}
	sort.Slice(revisions, func(i, j int) bool {
		return canonicalVersion(revisions[i].Version) < canonicalVersion(revisions[j].Version)
	})
	sort.Slice(runtimes, func(i, j int) bool { return runtimes[i].RuntimeID < runtimes[j].RuntimeID })
	name := agent.Spec.DisplayName
	if name == "" {
		name = agent.Name
	}
	lifecycleStatus := agent.Status.LifecycleStatus
	if lifecycleStatus == "" {
		switch agent.Spec.ServingState {
		case platformv1alpha1.ServingStateOnline:
			lifecycleStatus = platformv1alpha1.AgentLifecycleOnline
		case platformv1alpha1.ServingStateInactive:
			lifecycleStatus = platformv1alpha1.AgentLifecycleInactive
		default:
			lifecycleStatus = platformv1alpha1.AgentLifecycleOffline
		}
	}
	var activeVersion *string
	if len(activeVersions) == 1 {
		value := activeVersions[0]
		activeVersion = &value
	}
	var currentOperationID *string
	operationID := agent.Annotations[agentLifecycleOperationID]
	if operationID == "" {
		operationID = agent.Status.CurrentOperationID
	}
	if operationID != "" {
		currentOperationID = &operationID
	}
	desired, actual, available := int32(0), 0, 0
	for _, target := range agent.Spec.Revisions {
		desired += target.Replicas
	}
	for _, runtime := range runtimeList.Items {
		if runtime.Spec.AgentRef == agentID {
			if runtime.DeletionTimestamp.IsZero() {
				actual++
			}
			if runtimeAvailable(runtime) {
				available++
			}
		}
	}
	writeJSON(response, http.StatusOK, agentStatusResponse{TrafficUpdate: trafficUpdate,
		DesiredReplicas: desired, ActualReplicas: actual, AvailableReplicas: available,
		AgentID: agent.Name, AgentSlug: agent.Spec.AgentSlug, AgentName: name, ServingState: agent.Spec.ServingState,
		RuntimeState: agent.Spec.RuntimeState, RuntimeAllocationMode: agent.Spec.RuntimeAllocationMode,
		WorkerPoolID: agent.Spec.WorkerPoolRef, ReadyReplicas: agent.Status.ReadyReplicas,
		LifecycleStatus: lifecycleStatus, ActiveVersion: activeVersion,
		RuntimeCount: len(runtimes), ReadyRuntimeCount: readyRuntimeCount,
		ActiveRequestCount: nil, RecentRequestCount: nil,
		CurrentOperationID: currentOperationID, ObservedAt: h.now().UTC(),
		Revisions: revisions, Runtimes: runtimes,
	})
}

// A stopped or deleting Runtime never counts as available, even if its status is stale.
func runtimeAvailable(runtime platformv1alpha1.AgentRuntime) bool {
	return runtime.DeletionTimestamp.IsZero() && runtime.Spec.DesiredState == platformv1alpha1.RuntimeStateRunning && runtime.Status.Phase == platformv1alpha1.AgentRuntimePhaseRunning && runtime.Status.AcceptingRequests
}
