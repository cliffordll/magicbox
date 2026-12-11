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
	"net/http"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

const (
	deletionOperationLabel   = "platform.mbox.local/runtime-deletion-operation"
	deletionAgentLabel       = "platform.mbox.local/deletion-agent"
	deletionOperationKey     = "operation.json"
	defaultOperationNS       = "mboxplatform-system"
	runtimeDeletionAdmission = "platform.mbox.local/runtime-deletion-admission"
)

type runtimeDeletionRequest struct {
	ConfirmAgentID      string `json:"confirm_agent_id"`
	ConfirmRuntimeCount int    `json:"confirm_runtime_count"`
	Mode                string `json:"mode"`
	ReleaseRoutes       bool   `json:"release_routes"`
	Reason              string `json:"reason,omitempty"`
	IdempotencyKey      string `json:"idempotency_key"`
}

// RuntimeDeletionOperation is a restart-safe explicit administrator operation.
type RuntimeDeletionOperation struct {
	AgentUID         types.UID              `json:"agent_uid,omitempty"`
	Routes           []string               `json:"routes,omitempty"`
	PendingTargets   map[string]string      `json:"pending_targets,omitempty"`
	RuntimeTargets   []RuntimeCleanupTarget `json:"runtime_targets,omitempty"`
	RetryGeneration  int64                  `json:"retry_generation,omitempty"`
	ID               string                 `json:"operation_id"`
	AgentID          string                 `json:"agent_id"`
	Mode             string                 `json:"mode"`
	Actor            string                 `json:"actor"`
	Reason           string                 `json:"reason,omitempty"`
	IdempotencyKey   string                 `json:"idempotency_key"`
	ReleaseRoutes    bool                   `json:"release_routes"`
	Targets          []string               `json:"targets"`
	FailedTargets    map[string]string      `json:"failed_targets,omitempty"`
	Phase            string                 `json:"phase"`
	Total            int                    `json:"total"`
	Pending          int                    `json:"pending"`
	Deleting         int                    `json:"deleting"`
	Succeeded        int                    `json:"succeeded"`
	Failed           int                    `json:"failed"`
	StartedAt        time.Time              `json:"started_at"`
	CompletedAt      time.Time              `json:"completed_at,omitempty"`
	DeleteDurationMS int64                  `json:"delete_duration_ms,omitempty"`
}

func (h *Handler) serveRuntimeDeletionAPI(
	response http.ResponseWriter,
	request *http.Request,
	operationID, actor string,
) {
	path := strings.Trim(strings.TrimPrefix(request.URL.Path, "/v1/"), "/")
	parts := strings.Split(path, "/")
	switch {
	case len(parts) == 5 && parts[0] == "agents" && parts[2] == "runtimes" &&
		parts[3] == "deletions" && parts[4] == "preview" && request.Method == http.MethodPost:
		h.previewRuntimeDeletion(response, request, parts[1])
	case len(parts) == 4 && parts[0] == "agents" && parts[2] == "runtimes" &&
		parts[3] == "deletions" && request.Method == http.MethodPost:
		h.createRuntimeDeletion(response, request, parts[1], operationID, actor)
	case len(parts) == 4 && parts[0] == "agents" && parts[2] == "runtimes" &&
		parts[3] == "deletions" && request.Method == http.MethodGet:
		h.serveCurrentRuntimeDeletion(response, request, parts[1], false)
	case len(parts) == 4 && parts[0] == "agents" && parts[2] == "runtimes" &&
		parts[3] == "deletions:retry" && request.Method == http.MethodPost:
		h.serveCurrentRuntimeDeletion(response, request, parts[1], true)
	default:
		writeError(response, http.StatusNotFound, "not_found")
	}
}

func (h *Handler) previewRuntimeDeletion(
	response http.ResponseWriter, request *http.Request, agentID string,
) {
	runtimes, routes, err := h.agentRuntimeInventory(request.Context(), agentID)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	phaseCounts := map[string]int{}
	workerCounts := map[string]int{}
	poolCount, routeCount := 0, 0
	for i := range runtimes {
		phaseCounts[string(runtimes[i].Status.Phase)]++
		workerCounts[runtimes[i].Status.WorkerPodName]++
		if runtimes[i].Spec.AllocationMode == platformv1alpha1.RuntimeAllocationRoute {
			routeCount++
		} else {
			poolCount++
		}
	}
	writeJSON(response, http.StatusOK, map[string]any{
		"agent_id": agentID, "runtime_count": len(runtimes),
		"pool_runtime_count": poolCount, "route_runtime_count": routeCount,
		"phase_counts": phaseCounts, "worker_counts": workerCounts,
		"active_routes": routes,
	})
}

func (h *Handler) createRuntimeDeletion(
	response http.ResponseWriter,
	request *http.Request,
	agentID, operationID, actor string,
) {
	var input runtimeDeletionRequest
	decoder := json.NewDecoder(http.MaxBytesReader(response, request.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	if input.IdempotencyKey == "" {
		input.IdempotencyKey = request.Header.Get("Idempotency-Key")
	}
	if input.ConfirmAgentID != agentID || input.IdempotencyKey == "" ||
		input.Mode != "permanent" && input.Mode != "rebuild" {
		writeError(response, http.StatusBadRequest, "confirmation_failed")
		return
	}
	admissionAgent := &platformv1alpha1.Agent{}
	if err := h.agentDeletionReader().Get(request.Context(), types.NamespacedName{Name: agentID}, admissionAgent); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if existing, found, err := h.findDeletionByIdempotency(request.Context(), agentID, input.IdempotencyKey); err != nil {
		h.writeLifecycleError(response, err)
		return
	} else if found {
		writeJSON(response, http.StatusAccepted, existing)
		return
	}
	// A failed round must be explicitly retried, not hidden by a new task.
	if current, err := h.currentRuntimeDeletion(request.Context(), agentID); err != nil {
		h.writeLifecycleError(response, err)
		return
	} else if current != nil && current.Phase != "Complete" {
		if err := h.materializeRuntimeDeletion(request.Context(), current); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		writeJSON(response, http.StatusAccepted, current)
		return
	}
	runtimes, routes, err := h.agentRuntimeInventory(request.Context(), agentID)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if input.ConfirmRuntimeCount != len(runtimes) {
		writeError(response, http.StatusConflict, "runtime_count_changed")
		return
	}
	if len(routes) > 0 && !input.ReleaseRoutes {
		writeError(response, http.StatusConflict, "active_routes_require_release")
		return
	}
	targets := make([]string, 0, len(runtimes))
	for i := range runtimes {
		targets = append(targets, runtimes[i].Name)
	}
	operation := RuntimeDeletionOperation{
		ID: operationID, AgentID: agentID, Mode: input.Mode, Actor: actor,
		Reason: input.Reason, IdempotencyKey: input.IdempotencyKey,
		ReleaseRoutes: input.ReleaseRoutes, Targets: targets,
		FailedTargets: map[string]string{}, Phase: "Pending",
		Total: len(targets), Pending: len(targets), StartedAt: h.now().UTC(),
	}
	operation.RuntimeTargets, _ = captureCleanupTargets(nil, runtimes, h.WorkloadNamespace)
	operation.AgentUID = admissionAgent.UID
	for _, route := range routes {
		operation.Routes = append(operation.Routes, route.RouteID)
	}
	base := admissionAgent.DeepCopy()
	if admissionAgent.Annotations == nil {
		admissionAgent.Annotations = map[string]string{}
	}
	payload, _ := json.Marshal(operation)
	admissionAgent.Annotations[runtimeDeletionAdmission] = string(payload)
	if err := h.Client.Patch(request.Context(), admissionAgent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			if existing, lookupErr := h.currentRuntimeDeletion(request.Context(), agentID); lookupErr == nil && existing != nil {
				if persistErr := h.materializeRuntimeDeletion(request.Context(), existing); persistErr != nil {
					h.writeLifecycleError(response, persistErr)
					return
				}
				writeJSON(response, http.StatusAccepted, existing)
				return
			}
		}
		h.writeLifecycleError(response, err)
		return
	}

	if err := h.materializeRuntimeDeletion(request.Context(), &operation); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	logf.FromContext(request.Context()).Info("Created explicit Runtime deletion operation",
		"operationID", operation.ID, "agent", agentID, "runtimeCount", len(targets),
		"mode", input.Mode, "actor", actor)
	writeJSON(response, http.StatusAccepted, operation)
}

func (h *Handler) materializeRuntimeDeletion(ctx context.Context, op *RuntimeDeletionOperation) error {
	err := h.saveDeletionOperation(ctx, op, true)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (h *Handler) currentRuntimeDeletion(ctx context.Context, agentID string) (*RuntimeDeletionOperation, error) {
	agent := &platformv1alpha1.Agent{}
	if err := h.Client.Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		return nil, err
	}
	if data := agent.Annotations[runtimeDeletionAdmission]; data != "" {
		var admitted RuntimeDeletionOperation
		if err := json.Unmarshal([]byte(data), &admitted); err != nil {
			return nil, err
		}
		if admitted.AgentID != agentID || admitted.AgentUID != agent.UID {
			return nil, fmt.Errorf("invalid Runtime deletion admission")
		}
		cm := &corev1.ConfigMap{}
		err := h.agentDeletionReader().Get(ctx, types.NamespacedName{Namespace: h.operationNamespace(), Name: deletionConfigMapName(admitted.ID)}, cm)
		if apierrors.IsNotFound(err) {
			return &admitted, nil
		}
		if err != nil {
			return nil, err
		}
		return decodeDeletionOperation(cm)
	}
	var list corev1.ConfigMapList
	if err := h.Client.List(ctx, &list, client.InNamespace(h.operationNamespace()), client.MatchingLabels{
		deletionOperationLabel: "true", deletionAgentLabel: agentID,
	}); err != nil {
		return nil, err
	}
	var current *RuntimeDeletionOperation
	var unfinished *RuntimeDeletionOperation
	for i := range list.Items {
		cm := &list.Items[i]
		if cm.CreationTimestamp.Before(&agent.CreationTimestamp) {
			continue
		}
		operation, err := decodeDeletionOperation(cm)
		if err != nil {
			return nil, err
		}
		if operation.AgentID != agentID {
			continue
		}
		if operation.Phase != "Complete" {
			if unfinished != nil {
				return nil, apierrors.NewConflict(platformv1alpha1.GroupVersion.WithResource("agents").GroupResource(), agentID,
					fmt.Errorf("multiple unfinished Runtime deletion tasks; cannot select a current task safely"))
			}
			unfinished = operation
		}
		if current == nil || operation.StartedAt.After(current.StartedAt) ||
			(operation.StartedAt.Equal(current.StartedAt) && operation.ID > current.ID) {
			current = operation
		}
	}
	if unfinished != nil {
		return unfinished, nil
	}
	return current, nil
}

func (h *Handler) serveCurrentRuntimeDeletion(response http.ResponseWriter, request *http.Request, agentID string, retry bool) {
	operation, err := h.currentRuntimeDeletion(request.Context(), agentID)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if operation == nil {
		writeError(response, http.StatusNotFound, "runtime_deletion_not_found")
		return
	}
	if retry {
		h.retryRuntimeDeletion(response, request, agentID, operation.ID)
		return
	}
	writeJSON(response, http.StatusOK, operation)
}

func (h *Handler) retryRuntimeDeletion(
	response http.ResponseWriter, request *http.Request, agentID, operationID string,
) {
	operation, err := h.loadDeletionOperation(request.Context(), operationID)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if operation.AgentID != agentID {
		writeError(response, http.StatusNotFound, "runtime_deletion_not_found")
		return
	}
	if operation.Phase != "PartialFailed" || len(operation.FailedTargets) == 0 {
		writeJSON(response, http.StatusAccepted, operation)
		return
	}
	operation.RetryGeneration++
	operation.FailedTargets = map[string]string{}
	operation.Failed = 0
	operation.Phase = "Pending"
	operation.CompletedAt = time.Time{}
	operation.DeleteDurationMS = 0
	if err := h.saveDeletionOperation(request.Context(), operation, false); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	writeJSON(response, http.StatusAccepted, operation)
}

func (h *Handler) agentRuntimeInventory(
	ctx context.Context, agentID string,
) ([]platformv1alpha1.AgentRuntime, []registry.RouteBinding, error) {
	var list platformv1alpha1.AgentRuntimeList
	if err := h.agentDeletionReader().List(ctx, &list); err != nil {
		return nil, nil, err
	}
	runtimes := make([]platformv1alpha1.AgentRuntime, 0)
	routes := make([]registry.RouteBinding, 0)
	for i := range list.Items {
		runtimeObject := &list.Items[i]
		if runtimeObject.Spec.AgentRef != agentID {
			continue
		}
		runtimes = append(runtimes, *runtimeObject.DeepCopy())
		binding, found, err := h.Store.GetRuntimeRoute(ctx, runtimeObject.Name)
		if err != nil {
			return nil, nil, err
		}
		if found && binding.State != registry.RouteStateReleased {
			routes = append(routes, binding)
		}
	}
	return runtimes, routes, nil
}

func (h *Handler) disableAgentRuntimeRebuild(ctx context.Context, agentID string) error {
	agent := &platformv1alpha1.Agent{}
	if err := h.Client.Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		return err
	}
	return h.disableAgentRuntimeRebuildFor(ctx, agent, false)
}

func (h *Handler) disableAgentRuntimeRebuildFor(ctx context.Context, agent *platformv1alpha1.Agent, requireCurrent bool) error {
	base := agent.DeepCopy()
	agent.Spec.ServingState = platformv1alpha1.ServingStateOffline
	agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateStopped
	for i := range agent.Spec.Revisions {
		agent.Spec.Revisions[i].Replicas = 0
		agent.Spec.Revisions[i].TrafficWeight = 0
	}
	if requireCurrent {
		return h.Client.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	}
	return h.Client.Patch(ctx, agent, client.MergeFrom(base))
}

func (h *Handler) findDeletionByIdempotency(
	ctx context.Context, agentID, idempotencyKey string,
) (*RuntimeDeletionOperation, bool, error) {
	var list corev1.ConfigMapList
	if err := h.Client.List(ctx, &list,
		client.InNamespace(h.operationNamespace()),
		client.MatchingLabels{deletionOperationLabel: "true", deletionAgentLabel: agentID},
	); err != nil {
		return nil, false, err
	}
	for i := range list.Items {
		operation, err := decodeDeletionOperation(&list.Items[i])
		if err != nil {
			return nil, false, err
		}
		if operation.IdempotencyKey == idempotencyKey {
			return operation, true, nil
		}
	}
	return nil, false, nil
}

func (h *Handler) loadDeletionOperation(
	ctx context.Context, operationID string,
) (*RuntimeDeletionOperation, error) {
	configMap := &corev1.ConfigMap{}
	key := types.NamespacedName{
		Namespace: h.operationNamespace(),
		Name:      deletionConfigMapName(operationID),
	}
	if err := h.Client.Get(ctx, key, configMap); err != nil {
		return nil, err
	}
	return decodeDeletionOperation(configMap)
}

func (h *Handler) saveDeletionOperation(
	ctx context.Context, operation *RuntimeDeletionOperation, create bool,
) error {
	payload, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	key := types.NamespacedName{
		Namespace: h.operationNamespace(),
		Name:      deletionConfigMapName(operation.ID),
	}
	if create {
		return h.Client.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: key.Namespace,
				Name:      key.Name,
				Labels: map[string]string{
					deletionOperationLabel: "true",
					deletionAgentLabel:     operation.AgentID,
				},
			},
			Data: map[string]string{deletionOperationKey: string(payload)},
		})
	}
	configMap := &corev1.ConfigMap{}
	if err := h.Client.Get(ctx, key, configMap); err != nil {
		return err
	}
	base := configMap.DeepCopy()
	configMap.Data[deletionOperationKey] = string(payload)
	return h.Client.Patch(ctx, configMap, client.MergeFrom(base))
}

func (h *Handler) operationNamespace() string {
	if h.OperationNamespace != "" {
		return h.OperationNamespace
	}
	return defaultOperationNS
}

func deletionConfigMapName(operationID string) string {
	return "runtime-delete-" + strings.TrimPrefix(operationID, "op-")
}

func decodeDeletionOperation(configMap *corev1.ConfigMap) (*RuntimeDeletionOperation, error) {
	var operation RuntimeDeletionOperation
	if err := json.Unmarshal([]byte(configMap.Data[deletionOperationKey]), &operation); err != nil {
		return nil, fmt.Errorf("decode Runtime deletion operation %q: %w", configMap.Name, err)
	}
	return &operation, nil
}

// RuntimeDeletionProcessor resumes explicit batch deletions from ConfigMap operation records.
type RuntimeDeletionProcessor struct {
	Store             registry.RouteLifecycleStore
	APIReader         client.Reader
	ManagerFactory    cleanupManagerFactory
	WorkloadNamespace string
	Client            client.Client
	Namespace         string
	Interval          time.Duration
	Concurrency       int // Deprecated: retained for callers; deletion has no per-pass batch limit.
	Now               func() time.Time
}

// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents;agentruntimes,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch

// NeedLeaderElection serializes operation progress across controller replicas.
func (p *RuntimeDeletionProcessor) NeedLeaderElection() bool { return true }

// Start processes pending operation records until manager shutdown.
func (p *RuntimeDeletionProcessor) Start(ctx context.Context) error {
	if p.Client == nil {
		return fmt.Errorf("Runtime deletion processor client is required")
	}
	interval := p.Interval
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.Process(ctx); err != nil {
			logf.FromContext(ctx).Error(err, "Could not process Runtime deletion operations")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Process performs one restart-safe batch deletion pass.
func (p *RuntimeDeletionProcessor) Process(ctx context.Context) error {
	// Recover admissions interrupted before their ConfigMap was created.
	var agents platformv1alpha1.AgentList
	reader := p.APIReader
	if reader == nil {
		reader = p.Client
	}
	if err := reader.List(ctx, &agents); err != nil {
		return err
	}
	h := &Handler{Client: p.Client, APIReader: p.APIReader, OperationNamespace: p.namespace()}
	for _, agent := range agents.Items {
		data := agent.Annotations[runtimeDeletionAdmission]
		if data == "" {
			continue
		}
		var op RuntimeDeletionOperation
		if err := json.Unmarshal([]byte(data), &op); err != nil {
			return err
		}
		if op.AgentUID != agent.UID || op.AgentID != agent.Name {
			continue
		}
		if err := h.materializeRuntimeDeletion(ctx, &op); err != nil {
			return err
		}
	}
	var list corev1.ConfigMapList
	if err := p.Client.List(ctx, &list,
		client.InNamespace(p.namespace()),
		client.MatchingLabels{deletionOperationLabel: "true"},
	); err != nil {
		return err
	}
	var operationErrors []error
	for i := range list.Items {
		configMap := &list.Items[i]
		operation, err := decodeDeletionOperation(configMap)
		if err != nil {
			operationErrors = append(operationErrors, err)
			continue
		}
		if operation.Phase == "Complete" || operation.Phase == "PartialFailed" {
			continue
		}
		if err := p.processOperation(ctx, configMap, operation); err != nil {
			operationErrors = append(operationErrors,
				fmt.Errorf("process Runtime deletion operation %q: %w", operation.ID, err))
		}
	}
	return errors.Join(operationErrors...)
}

func (p *RuntimeDeletionProcessor) processOperation(
	ctx context.Context,
	configMap *corev1.ConfigMap,
	operation *RuntimeDeletionOperation,
) error {
	if operation.AgentUID != "" {
		agent := &platformv1alpha1.Agent{}
		reader := p.APIReader
		if reader == nil {
			reader = p.Client
		}
		if err := reader.Get(ctx, types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
			return client.IgnoreNotFound(err)
		}
		if agent.UID != operation.AgentUID {
			return nil
		}
	}
	if operation.Phase == "Pending" {
		h := &Handler{Client: p.Client, APIReader: p.APIReader}
		if operation.Mode == "permanent" {
			if err := h.disableAgentRuntimeRebuild(ctx, operation.AgentID); err != nil {
				return err
			}
		}
		for _, routeID := range operation.Routes {
			if p.Store == nil {
				return fmt.Errorf("route store required for Runtime deletion")
			}
			if _, err := p.Store.ReleaseRoute(ctx, routeID, operation.Actor, p.now()); err != nil && !errors.Is(err, registry.ErrRouteReleased) {
				return err
			}
		}
	}
	var current []platformv1alpha1.AgentRuntime
	for _, name := range operation.Targets {
		obj := &platformv1alpha1.AgentRuntime{}
		if err := p.Client.Get(ctx, types.NamespacedName{Name: name}, obj); err == nil {
			current = append(current, *obj)
		} else if !apierrors.IsNotFound(err) {
			return err
		}
	}
	var changed bool
	operation.RuntimeTargets, changed = captureCleanupTargets(operation.RuntimeTargets, current, p.WorkloadNamespace)
	if changed {
		payload, err := json.Marshal(operation)
		if err != nil {
			return err
		}
		base := configMap.DeepCopy()
		configMap.Data[deletionOperationKey] = string(payload)
		if err := p.Client.Patch(ctx, configMap, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}
	operation.Pending = 0
	operation.Deleting = 0
	operation.Succeeded = 0
	operation.Failed = 0
	if operation.FailedTargets == nil {
		operation.FailedTargets = map[string]string{}
	}
	missing := map[string]bool{}
	for _, runtimeID := range operation.Targets {
		runtimeObject := &platformv1alpha1.AgentRuntime{}
		err := p.Client.Get(ctx, types.NamespacedName{Name: runtimeID}, runtimeObject)
		if apierrors.IsNotFound(err) {
			missing[runtimeID] = true
			operation.Succeeded++
			delete(operation.FailedTargets, runtimeID)
			continue
		}
		if err != nil {
			operation.Failed++
			operation.FailedTargets[runtimeID] = err.Error()
			continue
		}
		round := fmt.Sprintf("%s/%d", operation.ID, operation.RetryGeneration)
		if err := claimRuntimeCleanup(ctx, p.Client, runtimeObject, round, operation.RetryGeneration > 0); err != nil {
			operation.Failed++
			operation.FailedTargets[runtimeID] = err.Error()
			continue
		}
		if failure := runtimeObject.Annotations["platform.mbox.local/cleanup-last-error"]; failure != "" {
			operation.Failed++
			operation.FailedTargets[runtimeID] = failure
			continue
		}
		if !runtimeObject.DeletionTimestamp.IsZero() {
			operation.Deleting++
			continue
		}
		base := runtimeObject.DeepCopy()
		setOperationAnnotations(runtimeObject, operation.ID, operation.Actor)
		if err := p.Client.Patch(ctx, runtimeObject, client.MergeFrom(base)); err != nil {
			operation.Failed++
			operation.FailedTargets[runtimeID] = err.Error()
			continue
		}
		if err := deleteCleanupTarget(ctx, p.Client, runtimeObject); err != nil && !apierrors.IsNotFound(err) {
			operation.Failed++
			operation.FailedTargets[runtimeID] = err.Error()
			continue
		}
		operation.Deleting++
		delete(operation.FailedTargets, runtimeID)
	}
	var missingFailures map[string]string
	operation.PendingTargets, missingFailures, _ = inspectMissingCleanupTargets(ctx, p.Client, p.APIReader, p.ManagerFactory, operation.RuntimeTargets, operation.ID, current)
	for id := range operation.PendingTargets {
		if missing[id] {
			operation.Pending++
			operation.Succeeded--
		}
	}
	for id, reason := range missingFailures {
		if missing[id] {
			operation.Succeeded--
			operation.Failed++
		}
		operation.FailedTargets[id] = reason
	}
	switch {
	case operation.Succeeded == operation.Total && len(operation.PendingTargets) == 0 && len(missingFailures) == 0:
		operation.Phase = "Complete"
		operation.CompletedAt = p.now().UTC()
		operation.DeleteDurationMS = operation.CompletedAt.Sub(operation.StartedAt).Milliseconds()
	case operation.Failed > 0 && operation.Pending == 0 && operation.Deleting == 0:
		operation.Phase = "PartialFailed"
		operation.CompletedAt = p.now().UTC()
		operation.DeleteDurationMS = operation.CompletedAt.Sub(operation.StartedAt).Milliseconds()
	default:
		operation.Phase = "Running"
	}
	payload, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	base := configMap.DeepCopy()
	configMap.Data[deletionOperationKey] = string(payload)
	if err := p.Client.Patch(ctx, configMap, client.MergeFrom(base)); err != nil {
		return err
	}
	logf.FromContext(ctx).Info("Updated Runtime deletion operation",
		"operationID", operation.ID, "agent", operation.AgentID, "phase", operation.Phase,
		"total", operation.Total, "pending", operation.Pending, "deleting", operation.Deleting,
		"succeeded", operation.Succeeded, "failed", operation.Failed)
	return nil
}

func (p *RuntimeDeletionProcessor) namespace() string {
	if p.Namespace != "" {
		return p.Namespace
	}
	return defaultOperationNS
}

func (p *RuntimeDeletionProcessor) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}
