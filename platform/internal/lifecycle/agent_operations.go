/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package lifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

const (
	agentLifecycleOperationLabel = "platform.mbox.local/agent-lifecycle-operation"
	agentLifecycleAgentLabel     = "platform.mbox.local/agent-lifecycle-agent"
	agentLifecycleOperationKey   = "operation.json"
	agentLifecycleOperationID    = "platform.mbox.local/lifecycle-operation-id"
	agentLifecycleAdmission      = "platform.mbox.local/lifecycle-admission"
	agentLifecycleOperationType  = "platform.mbox.local/lifecycle-operation-type"
	terminationModeAnnotation    = "platform.mbox.local/termination-mode"
	terminationOperationID       = "platform.mbox.local/termination-operation-id"
)

type agentOfflineRequest struct {
	RetryFailed             bool                                `json:"retry_failed,omitempty"`
	ExpectedRetryGeneration *int                                `json:"expected_retry_generation,omitempty"`
	Mode                    string                              `json:"mode"`
	RuntimeAction           platformv1alpha1.AgentRuntimeAction `json:"runtime_action"`
	DrainTimeoutSeconds     int32                               `json:"drain_timeout_seconds,omitempty"`
	TimeoutAction           string                              `json:"timeout_action,omitempty"`
	Reason                  string                              `json:"reason,omitempty"`
	InventoryFingerprint    string                              `json:"inventory_fingerprint,omitempty"`
}

type agentRestoreRequest struct {
	Reason string `json:"reason,omitempty"`
}

// AgentLifecycleOperation is a restart-safe Agent offline or restore operation.
type AgentLifecycleOperation struct {
	PendingResources     map[string]string                   `json:"pending_resources,omitempty"`
	RuntimeTargets       []RuntimeCleanupTarget              `json:"runtime_targets,omitempty"`
	ID                   string                              `json:"operation_id"`
	AgentID              string                              `json:"agent_id"`
	OperationType        string                              `json:"operation_type"`
	Mode                 string                              `json:"mode,omitempty"`
	RuntimeAction        platformv1alpha1.AgentRuntimeAction `json:"runtime_action,omitempty"`
	DrainTimeoutSeconds  int32                               `json:"drain_timeout_seconds,omitempty"`
	TimeoutAction        string                              `json:"timeout_action,omitempty"`
	Reason               string                              `json:"reason,omitempty"`
	Actor                string                              `json:"actor"`
	IdempotencyKey       string                              `json:"idempotency_key,omitempty"` // Historical records only; never used for admission.
	InventoryFingerprint string                              `json:"inventory_fingerprint,omitempty"`
	Phase                string                              `json:"phase"`
	Message              string                              `json:"message"`
	RuntimeCount         int                                 `json:"runtime_count"`
	ReadyRuntimeCount    int                                 `json:"ready_runtime_count"`
	ActiveRequestCount   *int64                              `json:"active_request_count"`
	FailedResources      map[string]string                   `json:"failed_resources"`
	StartedAt            time.Time                           `json:"started_at"`
	FinishedAt           *time.Time                          `json:"finished_at"`
	DrainStartedAt       *time.Time                          `json:"drain_started_at,omitempty"`
	RetryGeneration      int                                 `json:"retry_generation,omitempty"`
}

type agentOfflinePreview struct {
	AgentID               string                                      `json:"agent_id"`
	AgentSlug             string                                      `json:"agent_slug,omitempty"`
	AgentName             string                                      `json:"agent_name"`
	WorkerPoolID          string                                      `json:"worker_pool_id"`
	RuntimeAllocationMode platformv1alpha1.AgentRuntimeAllocationMode `json:"runtime_allocation_mode"`
	LifecycleStatus       platformv1alpha1.AgentLifecycleStatus       `json:"lifecycle_status"`
	RuntimeCount          int                                         `json:"runtime_count"`
	ReadyRuntimeCount     int                                         `json:"ready_runtime_count"`
	ActiveRequestCount    *int64                                      `json:"active_request_count"`
	RecentRequestCount    *int64                                      `json:"recent_request_count"`
	Revisions             []agentOfflinePreviewRevision               `json:"revisions"`
	Runtimes              []agentRuntimeStatus                        `json:"runtimes"`
	InventoryFingerprint  string                                      `json:"inventory_fingerprint"`
	ObservedAt            time.Time                                   `json:"observed_at"`
	Warning               string                                      `json:"warning"`
}

type agentOfflinePreviewRevision struct {
	Version           string `json:"version"`
	TrafficWeight     int32  `json:"traffic_weight"`
	RuntimeReplicas   int32  `json:"runtime_replicas"`
	RuntimeCount      int    `json:"runtime_count"`
	ReadyRuntimeCount int    `json:"ready_runtime_count"`
}

func (h *Handler) serveAgentLifecycleAPI(
	response http.ResponseWriter, request *http.Request, operationID, actor string,
) bool {
	path := strings.Trim(strings.TrimPrefix(request.URL.Path, "/v1/"), "/")
	parts := strings.Split(path, "/")
	switch {
	case len(parts) == 4 && parts[0] == "agents" && parts[2] == "offline" &&
		parts[3] == "preview" && request.Method == http.MethodPost:
		h.previewAgentOffline(response, request, parts[1])
		return true
	case len(parts) == 3 && parts[0] == "agents" && parts[2] == "offline" &&
		request.Method == http.MethodPost:
		h.createAgentOffline(response, request, parts[1], operationID, actor)
		return true
	case len(parts) == 3 && parts[0] == "agents" && parts[2] == "restore" &&
		request.Method == http.MethodPost:
		h.createAgentRestore(response, request, parts[1], operationID, actor)
		return true
	case len(parts) == 3 && parts[0] == "agents" && parts[2] == "operations" &&
		request.Method == http.MethodGet:
		h.getCurrentAgentLifecycleOperation(response, request, parts[1])
		return true
	default:
		return false
	}
}

func (h *Handler) previewAgentOffline(response http.ResponseWriter, request *http.Request, agentID string) {
	preview, err := h.buildAgentOfflinePreview(request.Context(), agentID)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	writeJSON(response, http.StatusOK, preview)
}

func (h *Handler) createAgentOffline(
	response http.ResponseWriter, request *http.Request, agentID, operationID, actor string,
) {
	var input agentOfflineRequest
	decoder := json.NewDecoder(http.MaxBytesReader(response, request.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	input.Mode = strings.ToLower(strings.TrimSpace(input.Mode))
	input.TimeoutAction = strings.ToLower(strings.TrimSpace(input.TimeoutAction))
	input.Reason = strings.TrimSpace(input.Reason)
	if (input.Mode != "force" && input.Mode != "graceful") ||
		(input.RuntimeAction != platformv1alpha1.AgentRuntimeActionKeep &&
			input.RuntimeAction != platformv1alpha1.AgentRuntimeActionStop &&
			input.RuntimeAction != platformv1alpha1.AgentRuntimeActionDelete) {
		writeError(response, http.StatusBadRequest, "invalid_offline_request")
		return
	}
	if input.Mode == "graceful" &&
		(input.DrainTimeoutSeconds <= 0 || (input.TimeoutAction != "fail" && input.TimeoutAction != "force")) {
		writeError(response, http.StatusBadRequest, "graceful_policy_required")
		return
	}
	if input.ExpectedRetryGeneration != nil && (!input.RetryFailed || *input.ExpectedRetryGeneration < 0) {
		writeError(response, http.StatusBadRequest, "invalid_retry_generation")
		return
	}
	operation := &AgentLifecycleOperation{
		ID: operationID, AgentID: agentID, OperationType: "Offline",
		Mode: input.Mode, RuntimeAction: input.RuntimeAction,
		DrainTimeoutSeconds: input.DrainTimeoutSeconds, TimeoutAction: input.TimeoutAction,
		Reason: input.Reason, Actor: actor,
		InventoryFingerprint: input.InventoryFingerprint, Phase: "Pending",
		FailedResources: map[string]string{},
		StartedAt:       h.now().UTC(),
	}
	h.acceptAgentLifecycleOperation(response, request, operation, input.RetryFailed, input.ExpectedRetryGeneration)
}

func (h *Handler) createAgentRestore(
	response http.ResponseWriter, request *http.Request, agentID, operationID, actor string,
) {
	var input agentRestoreRequest
	decoder := json.NewDecoder(http.MaxBytesReader(response, request.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	agent := &platformv1alpha1.Agent{}
	if err := h.Client.Get(request.Context(), types.NamespacedName{Name: agentID}, agent); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	operation := &AgentLifecycleOperation{
		ID: operationID, AgentID: agentID, OperationType: "Restore",
		Reason: strings.TrimSpace(input.Reason), Actor: actor,
		Phase: "Pending", ActiveRequestCount: nil, FailedResources: map[string]string{},
		StartedAt: h.now().UTC(),
	}
	h.acceptAgentLifecycleOperation(response, request, operation, true, nil)
}

func (h *Handler) acceptAgentLifecycleOperation(
	response http.ResponseWriter, request *http.Request, operation *AgentLifecycleOperation, retryFailed bool, expectedGeneration *int,
) {
	agentState := &platformv1alpha1.Agent{}
	if err := h.agentDeletionReader().Get(request.Context(), types.NamespacedName{Name: operation.AgentID}, agentState); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	existing, err := h.currentAgentLifecycleOperation(request.Context(), operation.AgentID)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if existing != nil {
		same := existing.OperationType == operation.OperationType &&
			existing.Mode == operation.Mode && existing.RuntimeAction == operation.RuntimeAction &&
			existing.DrainTimeoutSeconds == operation.DrainTimeoutSeconds && existing.TimeoutAction == operation.TimeoutAction
		active := agentState.Annotations[agentLifecycleOperationID] != ""
		if active && (!same || agentState.Annotations[agentLifecycleOperationID] != existing.ID) {
			writeError(response, http.StatusConflict, "agent_operation_in_progress")
			return
		}
		if same && (active || existing.Phase == "Failed") {
			if expectedGeneration != nil && *expectedGeneration != existing.RetryGeneration {
				if *expectedGeneration > existing.RetryGeneration {
					writeError(response, http.StatusConflict, "retry_generation_conflict")
				} else {
					writeJSON(response, http.StatusAccepted, existing)
				}
				return
			}
			if existing.Phase == "Failed" && retryFailed {
				if trafficUpdateBlocksAgent(agentState) || !agentState.DeletionTimestamp.IsZero() {
					writeError(response, http.StatusConflict, "agent_operation_in_progress")
					return
				}
				existing.Phase, existing.Message = "Pending", ""
				existing.FailedResources = map[string]string{}
				existing.FinishedAt = nil
				existing.StartedAt = h.now().UTC()
				existing.RetryGeneration++
				if err := h.recordAgentLifecycleAdmission(request.Context(), agentState, existing); err != nil {
					h.writeLifecycleError(response, err)
					return
				}
			}
			writeJSON(response, http.StatusAccepted, existing)
			return
		}
		settled := existing.Phase == "Complete" && same &&
			((operation.OperationType == "Offline" && agentState.Spec.ServingState == platformv1alpha1.ServingStateOffline) ||
				(operation.OperationType == "Restore" && agentState.Spec.ServingState == platformv1alpha1.ServingStateOnline))
		if settled {
			if operation.OperationType == "Restore" {
				store, ok := h.Store.(registry.AgentRoutingStore)
				if !ok || registry.PublishAndConfirmAgentRouting(request.Context(), h.agentDeletionReader(), store, agentState) != nil {
					writeError(response, http.StatusServiceUnavailable, "agent_routing_unconfirmed")
					return
				}
			}
			writeJSON(response, http.StatusAccepted, existing)
			return
		}
	}
	if expectedGeneration != nil {
		writeError(response, http.StatusConflict, "agent_operation_not_found")
		return
	}
	if operation.OperationType == "Offline" {
		preview, err := h.buildAgentOfflinePreview(request.Context(), operation.AgentID)
		if err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		if operation.InventoryFingerprint != "" && operation.InventoryFingerprint != preview.InventoryFingerprint {
			writeError(response, http.StatusConflict, "agent_inventory_changed")
			return
		}
		operation.InventoryFingerprint = preview.InventoryFingerprint
		operation.RuntimeCount = preview.RuntimeCount
		operation.ReadyRuntimeCount = preview.ReadyRuntimeCount
		operation.ActiveRequestCount = preview.ActiveRequestCount
		if operation.RuntimeAction == platformv1alpha1.AgentRuntimeActionDelete {
			runtimes, _, err := h.agentRuntimeInventory(request.Context(), operation.AgentID)
			if err != nil {
				h.writeLifecycleError(response, err)
				return
			}
			operation.RuntimeTargets, _ = captureCleanupTargets(nil, runtimes, h.WorkloadNamespace)
		}
	}
	agent := &platformv1alpha1.Agent{}
	if err := h.Client.Get(request.Context(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if !agent.DeletionTimestamp.IsZero() || agent.Status.LifecycleStatus == platformv1alpha1.AgentLifecycleDeleting {
		writeError(response, http.StatusConflict, "agent_deleting")
		return
	}
	if trafficUpdateBlocksAgent(agent) {
		writeError(response, http.StatusConflict, "traffic_update_in_progress")
		return
	}
	if activeID := agent.Annotations[agentLifecycleOperationID]; activeID != "" {
		writeError(response, http.StatusConflict, "agent_operation_in_progress")
		return
	}
	if err := h.recordAgentLifecycleAdmission(request.Context(), agent, operation); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	writeJSON(response, http.StatusAccepted, operation)
}

func (h *Handler) recordAgentLifecycleAdmission(
	ctx context.Context, agent *platformv1alpha1.Agent, operation *AgentLifecycleOperation,
) error {
	payload, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	base := agent.DeepCopy()
	if agent.Annotations == nil {
		agent.Annotations = map[string]string{}
	}
	delete(agent.Annotations, trafficUpdateAnnotation) // A new lifecycle invalidates historical cutover evidence.
	agent.Annotations[agentLifecycleOperationID] = operation.ID
	agent.Annotations[agentLifecycleOperationType] = operation.OperationType
	agent.Annotations[agentLifecycleAdmission] = string(payload)
	if err := h.Client.Patch(ctx, agent,
		client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	return h.materializeAgentLifecycleAdmission(ctx, operation)
}

// A saved admission can outlive the submitting request and is replayed by the processor.
func (h *Handler) materializeAgentLifecycleAdmission(ctx context.Context, operation *AgentLifecycleOperation) error {
	current, err := h.loadAgentLifecycleOperation(ctx, operation.ID)
	if apierrors.IsNotFound(err) {
		err = h.saveAgentLifecycleOperation(ctx, operation, true)
	} else if err == nil && current.RetryGeneration < operation.RetryGeneration {
		err = h.saveAgentLifecycleOperation(ctx, operation, false)
	}
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// getCurrentAgentLifecycleOperation resolves the current admission first, then
// the latest retained result. Callers need only the Agent identity.
func (h *Handler) getCurrentAgentLifecycleOperation(response http.ResponseWriter, request *http.Request, agentID string) {
	operation, err := h.currentAgentLifecycleOperation(request.Context(), agentID)
	if err != nil {
		h.writeLifecycleError(response, err)
	} else if operation == nil {
		writeError(response, http.StatusNotFound, "agent_operation_not_found")
	} else {
		writeJSON(response, http.StatusOK, operation)
	}
}

func (h *Handler) currentAgentLifecycleOperation(ctx context.Context, agentID string) (*AgentLifecycleOperation, error) {
	agent := &platformv1alpha1.Agent{}
	if err := h.agentDeletionReader().Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		return nil, err
	}
	var current *AgentLifecycleOperation
	if data := agent.Annotations[agentLifecycleAdmission]; data != "" {
		var admission AgentLifecycleOperation
		if err := json.Unmarshal([]byte(data), &admission); err != nil {
			return nil, err
		}
		if admission.AgentID == agentID && admission.ID != "" {
			current = &admission
		}
	}
	var list corev1.ConfigMapList
	if err := h.Client.List(ctx, &list, client.InNamespace(h.operationNamespace()), client.MatchingLabels{
		agentLifecycleOperationLabel: "true", agentLifecycleAgentLabel: agentID,
	}); err != nil {
		return nil, err
	}
	for index := range list.Items {
		if list.Items[index].CreationTimestamp.Before(&agent.CreationTimestamp) {
			continue
		}
		operation, err := decodeAgentLifecycleOperation(&list.Items[index])
		if err != nil {
			return nil, err
		}
		if operation.AgentID != agentID {
			continue
		}
		if current == nil || (operation.ID == current.ID && operation.RetryGeneration >= current.RetryGeneration) ||
			(agent.Annotations[agentLifecycleAdmission] == "" && (operation.StartedAt.After(current.StartedAt) ||
				(operation.StartedAt.Equal(current.StartedAt) && operation.ID > current.ID))) {
			current = operation
		}
	}
	if current == nil {
		return nil, nil
	}
	return current, nil
}

func (h *Handler) buildAgentOfflinePreview(ctx context.Context, agentID string) (*agentOfflinePreview, error) {
	agent := &platformv1alpha1.Agent{}
	if err := h.Client.Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		return nil, err
	}
	var revisions platformv1alpha1.AgentRevisionList
	if err := h.Client.List(ctx, &revisions); err != nil {
		return nil, err
	}
	var runtimes platformv1alpha1.AgentRuntimeList
	if err := h.Client.List(ctx, &runtimes); err != nil {
		return nil, err
	}
	versionByRevision := map[string]string{}
	for index := range revisions.Items {
		if revisions.Items[index].Spec.AgentRef == agentID {
			versionByRevision[revisions.Items[index].Name] = revisions.Items[index].Spec.Version
		}
	}
	runtimeCount := map[string]int{}
	readyCount := map[string]int{}
	runtimeIDs := make([]string, 0)
	resultRuntimes := make([]agentRuntimeStatus, 0)
	totalReady := 0
	var totalActive int64
	for index := range runtimes.Items {
		runtimeObject := &runtimes.Items[index]
		if runtimeObject.Spec.AgentRef != agentID || !runtimeObject.DeletionTimestamp.IsZero() {
			continue
		}
		runtimeIDs = append(runtimeIDs, runtimeObject.Name)
		totalActive += runtimeObject.Status.ActiveRequests
		resultRuntimes = append(resultRuntimes, agentRuntimeStatus{
			RuntimeID: runtimeObject.Name, Version: versionByRevision[runtimeObject.Spec.RevisionRef],
			AllocationMode: runtimeObject.Spec.AllocationMode, DesiredState: runtimeObject.Spec.DesiredState,
			Phase: runtimeObject.Status.Phase, WorkerPoolID: runtimeObject.Spec.WorkerPoolRef,
			WorkerPod: runtimeObject.Status.WorkerPodName, WorkerPodIP: runtimeObject.Status.WorkerPodIP,
			AcceptingRequests: runtimeObject.Status.AcceptingRequests,
			ActiveRequests:    runtimeObject.Status.ActiveRequests,
		})
		runtimeCount[runtimeObject.Spec.RevisionRef]++
		if runtimeObject.Status.Phase == platformv1alpha1.AgentRuntimePhaseRunning &&
			runtimeObject.Status.AcceptingRequests {
			readyCount[runtimeObject.Spec.RevisionRef]++
			totalReady++
		}
	}
	sort.Strings(runtimeIDs)
	sort.Slice(resultRuntimes, func(left, right int) bool {
		return resultRuntimes[left].RuntimeID < resultRuntimes[right].RuntimeID
	})
	resultRevisions := make([]agentOfflinePreviewRevision, 0, len(agent.Spec.Revisions))
	for _, target := range agent.Spec.Revisions {
		resultRevisions = append(resultRevisions, agentOfflinePreviewRevision{
			Version: versionByRevision[target.RevisionRef], TrafficWeight: target.TrafficWeight,
			RuntimeReplicas: target.Replicas, RuntimeCount: runtimeCount[target.RevisionRef],
			ReadyRuntimeCount: readyCount[target.RevisionRef],
		})
	}
	sort.Slice(resultRevisions, func(left, right int) bool {
		return canonicalVersion(resultRevisions[left].Version) < canonicalVersion(resultRevisions[right].Version)
	})
	fingerprintPayload, err := json.Marshal(struct {
		Generation int64
		Revisions  []agentOfflinePreviewRevision
		RuntimeIDs []string
	}{Generation: agent.Generation, Revisions: resultRevisions, RuntimeIDs: runtimeIDs})
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(fingerprintPayload)
	status := agent.Status.LifecycleStatus
	if status == "" {
		switch agent.Spec.ServingState {
		case platformv1alpha1.ServingStateOnline:
			status = platformv1alpha1.AgentLifecycleOnline
		case platformv1alpha1.ServingStateInactive:
			status = platformv1alpha1.AgentLifecycleInactive
		default:
			status = platformv1alpha1.AgentLifecycleOffline
		}
	}
	name := agent.Spec.DisplayName
	if name == "" {
		name = agent.Name
	}
	activeRequestCount := totalActive
	warning := "Force offline may interrupt active requests."
	if totalActive > 0 {
		warning = fmt.Sprintf("%d active request(s) may be interrupted by force offline.", totalActive)
	}
	return &agentOfflinePreview{
		AgentID: agentID, AgentSlug: agent.Spec.AgentSlug, AgentName: name,
		WorkerPoolID: agent.Spec.WorkerPoolRef, RuntimeAllocationMode: agent.Spec.RuntimeAllocationMode,
		LifecycleStatus: status, RuntimeCount: len(runtimeIDs),
		ReadyRuntimeCount: totalReady, ActiveRequestCount: &activeRequestCount, RecentRequestCount: nil,
		Revisions: resultRevisions, Runtimes: resultRuntimes,
		InventoryFingerprint: hex.EncodeToString(sum[:]),
		ObservedAt:           h.now().UTC(),
		Warning:              warning,
	}, nil
}

func (h *Handler) loadAgentLifecycleOperation(
	ctx context.Context, operationID string,
) (*AgentLifecycleOperation, error) {
	configMap := &corev1.ConfigMap{}
	if err := h.Client.Get(ctx, types.NamespacedName{
		Namespace: h.operationNamespace(), Name: agentLifecycleConfigMapName(operationID),
	}, configMap); err != nil {
		return nil, err
	}
	return decodeAgentLifecycleOperation(configMap)
}

func (h *Handler) saveAgentLifecycleOperation(
	ctx context.Context, operation *AgentLifecycleOperation, create bool,
) error {
	payload, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	key := types.NamespacedName{
		Namespace: h.operationNamespace(), Name: agentLifecycleConfigMapName(operation.ID),
	}
	if create {
		return h.Client.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, Labels: map[string]string{
				agentLifecycleOperationLabel: "true", agentLifecycleAgentLabel: operation.AgentID,
			}},
			Data: map[string]string{agentLifecycleOperationKey: string(payload)},
		})
	}
	configMap := &corev1.ConfigMap{}
	if err := h.Client.Get(ctx, key, configMap); err != nil {
		return err
	}
	if operation.Phase == "Pending" && operation.RetryGeneration > 0 {
		current, err := decodeAgentLifecycleOperation(configMap)
		if err != nil {
			return err
		}
		if current.Phase != "Failed" || operation.RetryGeneration != current.RetryGeneration+1 {
			return apierrors.NewConflict(corev1.Resource("configmaps"), key.Name, fmt.Errorf("lifecycle retry already advanced"))
		}
	}
	base := configMap.DeepCopy()
	configMap.Data[agentLifecycleOperationKey] = string(payload)
	return h.Client.Patch(ctx, configMap, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func agentLifecycleConfigMapName(operationID string) string {
	return "agent-lifecycle-" + strings.TrimPrefix(operationID, "op-")
}

func decodeAgentLifecycleOperation(configMap *corev1.ConfigMap) (*AgentLifecycleOperation, error) {
	var operation AgentLifecycleOperation
	if err := json.Unmarshal([]byte(configMap.Data[agentLifecycleOperationKey]), &operation); err != nil {
		return nil, fmt.Errorf("decode Agent lifecycle operation %q: %w", configMap.Name, err)
	}
	return &operation, nil
}

func operationTerminal(phase string) bool {
	return phase == "Complete" || phase == "Failed" || phase == "Superseded"
}
