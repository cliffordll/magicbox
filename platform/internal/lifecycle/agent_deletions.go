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
	"maps"
	"net/http"
	"slices"
	"strconv"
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
	agentDeletionOperationLabel = "platform.mbox.local/agent-deletion-operation"
	agentDeletionAgentLabel     = "platform.mbox.local/agent-deletion-agent"
	agentDeletionOperationKey   = "operation.json"
	agentDeletionAdmission      = "platform.mbox.local/delete-admission"
)

type agentDeletionRequest struct {
	FailedPublishVersion string `json:"failed_publish_version,omitempty"`
	ConfirmAgentID       string `json:"confirm_agent_id"`
	ReleaseRoutes        bool   `json:"release_routes"`
	Reason               string `json:"reason,omitempty"`
}

// AgentDeletionOperation is a restart-safe full Agent deletion operation.
type AgentDeletionOperation struct {
	PendingResources map[string]string      `json:"pending_resources,omitempty"`
	RuntimeTargets   []RuntimeCleanupTarget `json:"runtime_targets,omitempty"`
	RetryGeneration  int64                  `json:"retry_generation,omitempty"`
	ID               string                 `json:"operation_id"`
	AgentID          string                 `json:"agent_id"`
	AgentUID         types.UID              `json:"agent_uid,omitempty"`
	Actor            string                 `json:"actor"`
	Reason           string                 `json:"reason,omitempty"`
	IdempotencyKey   string                 `json:"idempotency_key,omitempty"` // Historical records only.
	ReleaseRoutes    bool                   `json:"release_routes"`
	Phase            string                 `json:"phase"`
	RuntimeCount     int                    `json:"runtime_count"`
	RevisionCount    int                    `json:"revision_count"`
	FailedResources  map[string]string      `json:"failed_resources,omitempty"`
	StartedAt        time.Time              `json:"started_at"`
	CompletedAt      time.Time              `json:"completed_at,omitempty"`
	DeleteDurationMS int64                  `json:"delete_duration_ms,omitempty"`
}

func (h *Handler) serveAgentDeletionAPI(response http.ResponseWriter, request *http.Request, operationID, actor string) bool {
	path := strings.Trim(strings.TrimPrefix(request.URL.Path, "/v1/"), "/")
	parts := strings.Split(path, "/")
	switch {
	case len(parts) == 2 && parts[0] == "agents" && request.Method == http.MethodDelete:
		h.createAgentDeletion(response, request, parts[1], operationID, actor)
		return true
	case len(parts) == 3 && parts[0] == "agents" && parts[2] == "deletions" && request.Method == http.MethodGet:
		h.serveCurrentAgentDeletion(response, request, parts[1], false)
		return true
	case len(parts) == 3 && parts[0] == "agents" && parts[2] == "deletions:retry" && request.Method == http.MethodPost:
		h.serveCurrentAgentDeletion(response, request, parts[1], true)
		return true
	default:
		return false
	}
}

// registeredDeletion survives a controller exit before its task ConfigMap is created.
func registeredDeletion(agent *platformv1alpha1.Agent) (*AgentDeletionOperation, error) {
	if agent == nil || agent.Annotations[agentLifecycleOperationType] != "delete" {
		return nil, nil
	}
	var op AgentDeletionOperation
	if err := json.Unmarshal([]byte(agent.Annotations[agentDeletionAdmission]), &op); err != nil || op.ID == "" || op.ID != agent.Annotations[agentLifecycleOperationID] || op.AgentID != agent.Name || !op.matchesAgent(agent) {
		return nil, fmt.Errorf("invalid persisted deletion admission for Agent %s", agent.Name)
	}
	op.AgentUID = agent.UID
	return &op, nil
}

func (h *Handler) serveCurrentAgentDeletion(response http.ResponseWriter, request *http.Request, agentID string, retry bool) {
	ctx := request.Context()
	agent := &platformv1alpha1.Agent{}
	if err := h.agentDeletionReader().Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		if !apierrors.IsNotFound(err) {
			h.writeLifecycleError(response, err)
			return
		}
		agent = nil
	}
	operation, err := h.findAgentDeletion(ctx, agentID, "", agent)
	if err == nil && operation == nil {
		operation, err = registeredDeletion(agent)
		if err == nil && operation != nil {
			writeAgentDeletionOperation(response, http.StatusOK, operation)
			return
		}
	}
	if err != nil {
		h.writeLifecycleError(response, err)
	} else if operation == nil && agent == nil {
		response.WriteHeader(http.StatusNoContent)
	} else if operation == nil {
		writeError(response, http.StatusNotFound, "agent_deletion_not_found")
	} else if retry {
		h.retryAgentDeletion(response, request, agentID, operation.ID)
	} else {
		writeAgentDeletionOperation(response, http.StatusOK, operation)
	}
}

func (h *Handler) createAgentDeletion(response http.ResponseWriter, request *http.Request, agentID, operationID, actor string) {
	ctx := request.Context()
	agent := &platformv1alpha1.Agent{}
	if err := h.agentDeletionReader().Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		if !apierrors.IsNotFound(err) {
			h.writeLifecycleError(response, err)
			return
		}
		pending, err := h.findAgentDeletion(ctx, agentID, "", nil)
		if err != nil {
			h.writeLifecycleError(response, err)
		} else if pending != nil {
			writeAgentDeletionOperation(response, http.StatusAccepted, pending)
		} else {
			response.WriteHeader(http.StatusNoContent)
		}
		return
	}
	var input agentDeletionRequest
	decoder := json.NewDecoder(http.MaxBytesReader(response, request.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	if input.ConfirmAgentID != agentID {
		writeError(response, http.StatusBadRequest, "confirmation_failed")
		return
	}
	existing, err := h.findAgentDeletion(ctx, agentID, "", agent)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if !input.ReleaseRoutes {
		writeError(response, http.StatusBadRequest, "route_release_confirmation_required")
		return
	}
	if existing != nil {
		writeAgentDeletionOperation(response, http.StatusAccepted, existing)
		return
	}
	registered, err := registeredDeletion(agent)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if registered != nil {
		h.respondToRegisteredDeletion(ctx, response, registered)
		return
	}
	if reserved := agent.Annotations[pendingPublishVersion]; reserved != "" && canonicalVersion(input.FailedPublishVersion) != reserved {
		// A controller may exit after Redis activates the version but before
		// removing its reservation. Confirm that exact cutover before admission.
		confirmed := false
		if agent.Spec.ServingState == platformv1alpha1.ServingStateOnline {
			store, ok := h.Store.(registry.AgentRoutingStore)
			if !ok {
				writeError(response, http.StatusServiceUnavailable, "agent_routing_unconfirmed")
				return
			}
			route, err := store.GetAgentRouting(ctx, agentID)
			if err != nil {
				h.writeLifecycleError(response, err)
				return
			}
			if route.AgentID == agentID && route.ServingState == string(platformv1alpha1.ServingStateOnline) {
				for _, revision := range route.Revisions {
					if canonicalVersion(revision.Version) == reserved && revision.TrafficWeight == 100 {
						for _, target := range agent.Spec.Revisions {
							if target.RevisionRef == revision.RevisionID && target.TrafficWeight == 100 {
								confirmed = true
								break
							}
						}
					}
				}
			}
		}
		if !confirmed {
			writeError(response, http.StatusConflict, "agent_publish_in_progress")
			return
		}
	}
	runtimes, _, err := h.agentRuntimeInventory(ctx, agentID)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	// Admission ownership serializes full deletion with offline and restore.
	admission := &AgentDeletionOperation{
		ID: operationID, AgentID: agentID, AgentUID: agent.UID, Actor: actor, Reason: input.Reason,
		ReleaseRoutes: input.ReleaseRoutes,
		Phase:         "Pending", StartedAt: h.now().UTC(), FailedResources: map[string]string{},
	}
	admission.RuntimeCount = len(runtimes)
	admission.RuntimeTargets, _ = captureCleanupTargets(nil, runtimes, h.WorkloadNamespace)
	if trafficUpdateBlocksAgent(agent) {
		writeError(response, http.StatusConflict, "traffic_update_in_progress")
		return
	}
	if agent.Annotations[agentLifecycleOperationID] != "" {
		writeError(response, http.StatusConflict, "agent_operation_in_progress")
		return
	}
	payload, err := json.Marshal(admission)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	base := agent.DeepCopy()
	if agent.Annotations == nil {
		agent.Annotations = map[string]string{}
	}
	agent.Annotations[agentLifecycleOperationID] = operationID
	delete(agent.Annotations, pendingPublishVersion) // The accepted delete now owns this Agent.
	agent.Annotations[agentLifecycleOperationType] = "delete"
	agent.Annotations[agentDeletionAdmission] = string(payload)
	agent.Spec.ServingState = platformv1alpha1.ServingStateOffline
	if err := h.Client.Patch(request.Context(), agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	logf.FromContext(ctx).Info("Registered Agent deletion", "agent", agentID, "operationID", admission.ID,
		"agentUID", agent.UID, "runtimeCount", admission.RuntimeCount)
	h.respondToRegisteredDeletion(ctx, response, admission)
}

func (h *Handler) respondToRegisteredDeletion(ctx context.Context, response http.ResponseWriter, admission *AgentDeletionOperation) {
	operation, err := h.ensureDeletionTask(ctx, admission, "request")
	if err != nil {
		// The Agent write is the receipt. The worker can materialize the same
		// task even if this request loses its ConfigMap write or its response.
		logf.FromContext(ctx).Error(err, "Deletion registered; task creation pending", "agent", admission.AgentID, "operation", admission.ID)
		writeAgentDeletionOperation(response, http.StatusAccepted, admission)
		return
	}
	writeAgentDeletionOperation(response, http.StatusAccepted, operation)
}

// The deterministic name and Create's AlreadyExists result arbitrate competing replicas.
func (h *Handler) ensureDeletionTask(ctx context.Context, op *AgentDeletionOperation, source string) (*AgentDeletionOperation, error) {
	if err := h.saveAgentDeletionOperation(ctx, op, true); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return h.loadAgentDeletionOperation(ctx, op.ID)
		}
		return nil, err
	}
	logf.FromContext(ctx).Info("Created Agent deletion task", "agent", op.AgentID, "operationID", op.ID, "source", source)
	return op, nil
}

func (h *Handler) retryAgentDeletion(response http.ResponseWriter, request *http.Request, agentID, operationID string) {
	ctx := request.Context()
	reader := h.agentDeletionReader()
	cm := &corev1.ConfigMap{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: h.operationNamespace(), Name: agentDeletionConfigMapName(operationID)}, cm); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	operation, err := decodeAgentDeletionOperation(cm)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if operation.AgentID != agentID {
		writeError(response, http.StatusNotFound, "agent_deletion_not_found")
		return
	}
	agent := &platformv1alpha1.Agent{}
	if err := reader.Get(ctx, types.NamespacedName{Name: agentID}, agent); err == nil {
		if !operation.matchesAgent(agent) {
			writeError(response, http.StatusConflict, "agent_deletion_target_changed")
			return
		}
		operation.AgentUID = agent.UID
	} else if !apierrors.IsNotFound(err) {
		h.writeLifecycleError(response, err)
		return
	}
	if value := request.URL.Query().Get("expected_retry_generation"); value != "" {
		expected, err := strconv.ParseInt(value, 10, 64)
		if err != nil || expected < 0 || expected > operation.RetryGeneration {
			writeError(response, http.StatusBadRequest, "invalid_retry_generation")
			return
		}
		if expected < operation.RetryGeneration {
			writeAgentDeletionOperation(response, http.StatusAccepted, operation)
			return
		}
	}
	if operation.Phase != "PartialFailed" {
		writeAgentDeletionOperation(response, http.StatusAccepted, operation)
		return
	}
	operation.RetryGeneration++
	operation.Phase = "Pending"
	operation.FailedResources = map[string]string{}
	operation.CompletedAt = time.Time{}
	operation.DeleteDurationMS = 0
	payload, err := json.Marshal(operation)
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	base := cm.DeepCopy()
	cm.Data[agentDeletionOperationKey] = string(payload)
	if err := h.Client.Patch(ctx, cm, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	logf.FromContext(ctx).Info("Accepted Agent deletion retry", "agent", agentID, "operationID", operation.ID, "retryGeneration", operation.RetryGeneration)
	writeAgentDeletionOperation(response, http.StatusAccepted, operation)
}

// A UID-less legacy task belongs to an existing Agent only if that Agent
// still holds its admission lock. A historical completion is never proof.
func (operation *AgentDeletionOperation) matchesAgent(agent *platformv1alpha1.Agent) bool {
	if operation.AgentUID != "" {
		return operation.AgentUID == agent.UID
	}
	return operation.Phase != "Complete" &&
		agent.Annotations[agentLifecycleOperationID] == operation.ID &&
		agent.Annotations[agentLifecycleOperationType] == "delete"
}

func (h *Handler) findAgentDeletion(ctx context.Context, agentID, key string, agent *platformv1alpha1.Agent) (*AgentDeletionOperation, error) {
	var list corev1.ConfigMapList
	if err := h.agentDeletionReader().List(ctx, &list, client.InNamespace(h.operationNamespace()), client.MatchingLabels{
		agentDeletionOperationLabel: "true", agentDeletionAgentLabel: agentID,
	}); err != nil {
		return nil, err
	}
	var latest *AgentDeletionOperation
	for index := range list.Items {
		operation, err := decodeAgentDeletionOperation(&list.Items[index])
		if err != nil {
			return nil, err
		}
		if operation.Phase == "Complete" {
			continue
		}
		if agent != nil {
			if !operation.matchesAgent(agent) {
				continue
			}
			if key != "" && operation.IdempotencyKey == key {
				return operation, nil
			}
		}
		if latest == nil || operation.StartedAt.After(latest.StartedAt) ||
			(operation.StartedAt.Equal(latest.StartedAt) && operation.ID > latest.ID) {
			latest = operation
		}
	}
	return latest, nil
}

func writeAgentDeletionOperation(response http.ResponseWriter, status int, operation *AgentDeletionOperation) {
	public := *operation
	public.AgentUID = ""
	writeJSON(response, status, &public)
}

func (h *Handler) agentDeletionReader() client.Reader {
	if h.APIReader != nil {
		return h.APIReader
	}
	return h.Client
}

func (h *Handler) loadAgentDeletionOperation(ctx context.Context, operationID string) (*AgentDeletionOperation, error) {
	configMap := &corev1.ConfigMap{}
	if err := h.agentDeletionReader().Get(ctx, types.NamespacedName{Namespace: h.operationNamespace(), Name: agentDeletionConfigMapName(operationID)}, configMap); err != nil {
		return nil, err
	}
	return decodeAgentDeletionOperation(configMap)
}

func (h *Handler) saveAgentDeletionOperation(ctx context.Context, operation *AgentDeletionOperation, create bool) error {
	payload, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	key := types.NamespacedName{Namespace: h.operationNamespace(), Name: agentDeletionConfigMapName(operation.ID)}
	if create {
		return h.Client.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, Labels: map[string]string{
			agentDeletionOperationLabel: "true", agentDeletionAgentLabel: operation.AgentID,
		}}, Data: map[string]string{agentDeletionOperationKey: string(payload)}})
	}
	configMap := &corev1.ConfigMap{}
	if err := h.Client.Get(ctx, key, configMap); err != nil {
		return err
	}
	base := configMap.DeepCopy()
	configMap.Data[agentDeletionOperationKey] = string(payload)
	return h.Client.Patch(ctx, configMap, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func agentDeletionConfigMapName(operationID string) string {
	return "agent-delete-" + strings.TrimPrefix(operationID, "op-")
}

func decodeAgentDeletionOperation(configMap *corev1.ConfigMap) (*AgentDeletionOperation, error) {
	var operation AgentDeletionOperation
	if err := json.Unmarshal([]byte(configMap.Data[agentDeletionOperationKey]), &operation); err != nil {
		return nil, fmt.Errorf("decode Agent deletion operation %q: %w", configMap.Name, err)
	}
	return &operation, nil
}

// AgentDeletionProcessor resumes full Agent deletions from ConfigMap operation records.
type AgentDeletionProcessor struct {
	Store             registry.AgentDeletionBarrierStore
	APIReader         client.Reader
	ManagerFactory    cleanupManagerFactory
	WorkloadNamespace string
	Client            client.Client
	Namespace         string
	Interval          time.Duration
	Now               func() time.Time
}

// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents;agentruntimes;agentrevisions,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch

func (p *AgentDeletionProcessor) NeedLeaderElection() bool { return true }

func (p *AgentDeletionProcessor) Start(ctx context.Context) error {
	if p.Client == nil {
		return fmt.Errorf("Agent deletion processor client is required")
	}
	interval := p.Interval
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.Process(ctx); err != nil {
			logf.FromContext(ctx).Error(err, "Could not process Agent deletion operations")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (p *AgentDeletionProcessor) Process(ctx context.Context) error {
	var list corev1.ConfigMapList
	if err := p.Client.List(ctx, &list, client.InNamespace(p.namespace()), client.MatchingLabels{agentDeletionOperationLabel: "true"}); err != nil {
		return err
	}
	var operationErrors []error
	// Recover admissions without a task from durable cluster data, not HTTP retries.
	var agents platformv1alpha1.AgentList
	if err := p.Client.List(ctx, &agents); err != nil {
		operationErrors = append(operationErrors, err)
	} else {
		tasks := make(map[string]bool, len(list.Items))
		for i := range list.Items {
			tasks[list.Items[i].Name] = true
		}
		h := &Handler{Client: p.Client, APIReader: p.APIReader, OperationNamespace: p.namespace()}
		for i := range agents.Items {
			candidate := &agents.Items[i]
			id := candidate.Annotations[agentLifecycleOperationID]
			if candidate.Annotations[agentLifecycleOperationType] != "delete" || tasks[agentDeletionConfigMapName(id)] {
				continue
			}
			current := &platformv1alpha1.Agent{}
			if err := h.agentDeletionReader().Get(ctx, client.ObjectKeyFromObject(candidate), current); err != nil {
				if !apierrors.IsNotFound(err) {
					operationErrors = append(operationErrors, err)
				}
				continue
			}
			op, err := registeredDeletion(current)
			if err == nil && op != nil {
				_, err = h.ensureDeletionTask(ctx, op, "recovery")
			}
			if err != nil {
				operationErrors = append(operationErrors, err)
			}
		}
	}
	for index := range list.Items {
		configMap := &list.Items[index]
		operation, err := decodeAgentDeletionOperation(configMap)
		if err != nil {
			operationErrors = append(operationErrors, err)
			continue
		}
		if operation.Phase == "Complete" {
			if err := client.IgnoreNotFound(p.Client.Delete(ctx, configMap, client.Preconditions{UID: &configMap.UID, ResourceVersion: &configMap.ResourceVersion})); err != nil {
				operationErrors = append(operationErrors, err)
			}
			continue
		}
		if operation.Phase == "PartialFailed" {
			continue
		}
		if err := p.processOperation(ctx, configMap, operation); err != nil {
			operationErrors = append(operationErrors, err)
		}
	}
	return errors.Join(operationErrors...)
}

func (p *AgentDeletionProcessor) processOperation(ctx context.Context, configMap *corev1.ConfigMap, operation *AgentDeletionOperation) error {
	operation.FailedResources = map[string]string{}
	reader := p.APIReader
	if reader == nil {
		reader = p.Client
	}
	agent := &platformv1alpha1.Agent{}
	agentKey := types.NamespacedName{Name: operation.AgentID}
	agentErr := reader.Get(ctx, agentKey, agent)
	if agentErr != nil && !apierrors.IsNotFound(agentErr) {
		return agentErr
	}
	if agentErr == nil && !operation.matchesAgent(agent) {
		return p.failOperation(ctx, configMap, operation, "agent", fmt.Errorf("Agent deletion target changed"))
	}
	if agentErr == nil {
		operation.AgentUID = agent.UID
	}
	if agentErr == nil && agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleDeleting {
		base := agent.DeepCopy()
		agent.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleDeleting
		if err := p.Client.Status().Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}
	if agentErr == nil {
		if p.Store == nil {
			return p.failOperation(ctx, configMap, operation, "registry", fmt.Errorf("Registry offline confirmation is not configured"))
		}
		if err := p.Store.ConfirmAgentDeletionOffline(ctx, operation.AgentID, operation.ID); err != nil {
			return p.failOperation(ctx, configMap, operation, "registry", err)
		}
		if operation.Phase == "Pending" {
			h := &Handler{Client: p.Client}
			if err := h.disableAgentRuntimeRebuildFor(ctx, agent, true); err != nil {
				return err
			}
			if operation.ReleaseRoutes {
				routes, ok := p.Store.(registry.RouteLifecycleStore)
				if !ok {
					return p.failOperation(ctx, configMap, operation, "routes", fmt.Errorf("route release unavailable"))
				}
				if _, err := routes.ReleaseAgentRoutes(ctx, operation.AgentID, operation.Actor, p.now()); err != nil {
					return p.failOperation(ctx, configMap, operation, "routes", err)
				}
			}
		}
	}
	var runtimes platformv1alpha1.AgentRuntimeList
	if err := p.Client.List(ctx, &runtimes); err != nil {
		return err
	}
	var changed bool
	owned := []platformv1alpha1.AgentRuntime{}
	for _, obj := range runtimes.Items {
		if obj.Spec.AgentRef == operation.AgentID {
			owned = append(owned, obj)
		}
	}
	operation.RuntimeTargets, changed = captureCleanupTargets(operation.RuntimeTargets, owned, p.WorkloadNamespace)
	if changed {
		if err := p.persistOperation(ctx, configMap, operation, operation.Phase); err != nil {
			return err
		}
	}
	runtimeCount := 0
	for index := range runtimes.Items {
		runtimeObject := &runtimes.Items[index]
		if runtimeObject.Spec.AgentRef != operation.AgentID {
			continue
		}
		runtimeCount++

		round := fmt.Sprintf("%s/%d", operation.ID, operation.RetryGeneration)
		if err := claimRuntimeCleanup(ctx, p.Client, runtimeObject, round, operation.RetryGeneration > 0); err != nil {
			operation.FailedResources["runtime/"+runtimeObject.Name] = err.Error()
			continue
		}
		if failure := runtimeObject.Annotations["platform.mbox.local/cleanup-last-error"]; failure != "" {
			operation.FailedResources["runtime/"+runtimeObject.Name] = failure
			continue
		}
		if err := deleteCleanupTarget(ctx, p.Client, runtimeObject); err != nil && !apierrors.IsNotFound(err) {
			operation.FailedResources["runtime/"+runtimeObject.Name] = err.Error()
		}
	}
	var missingFailures map[string]string
	operation.PendingResources, missingFailures, _ = inspectMissingCleanupTargets(ctx, p.Client, p.APIReader, p.ManagerFactory, operation.RuntimeTargets, operation.ID, owned)
	for id, reason := range missingFailures {
		operation.FailedResources["runtime/"+id] = reason
	}
	operation.RuntimeCount = runtimeCount
	if len(operation.FailedResources) > 0 {
		return p.persistOperation(ctx, configMap, operation, "PartialFailed")
	}
	if runtimeCount > 0 || len(operation.PendingResources) > 0 {
		return p.persistOperation(ctx, configMap, operation, "DeletingRuntimes")
	}

	agent = &platformv1alpha1.Agent{}
	agentErr = reader.Get(ctx, agentKey, agent)
	if agentErr != nil && !apierrors.IsNotFound(agentErr) {
		return agentErr
	}
	if agentErr == nil && !operation.matchesAgent(agent) {
		return p.failOperation(ctx, configMap, operation, "agent", fmt.Errorf("Agent deletion target changed"))
	}
	if agentErr == nil && len(agent.Spec.Revisions) > 0 {
		base := agent.DeepCopy()
		agent.Spec.Revisions = nil
		if err := p.Client.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return p.failOperation(ctx, configMap, operation, "agent/"+operation.AgentID, err)
		}
	}
	var revisions platformv1alpha1.AgentRevisionList
	if err := p.Client.List(ctx, &revisions); err != nil {
		return err
	}
	revisionCount := 0
	for index := range revisions.Items {
		revision := &revisions.Items[index]
		if revision.Spec.AgentRef != operation.AgentID {
			continue
		}
		revisionCount++
		if err := p.Client.Delete(ctx, revision); err != nil && !apierrors.IsNotFound(err) {
			operation.FailedResources["revision/"+revision.Name] = err.Error()
		}
	}
	operation.RevisionCount = revisionCount
	if len(operation.FailedResources) > 0 {
		return p.persistOperation(ctx, configMap, operation, "PartialFailed")
	}
	if revisionCount > 0 {
		return p.persistOperation(ctx, configMap, operation, "DeletingRevisions")
	}
	if agentErr == nil {
		if err := p.Client.Delete(ctx, agent, client.Preconditions{UID: &agent.UID}); err != nil && !apierrors.IsNotFound(err) {
			return p.failOperation(ctx, configMap, operation, "agent/"+operation.AgentID, err)
		}
		return p.persistOperation(ctx, configMap, operation, "DeletingAgent")
	}
	operation.CompletedAt = p.now().UTC()
	operation.DeleteDurationMS = operation.CompletedAt.Sub(operation.StartedAt).Milliseconds()
	return p.persistOperation(ctx, configMap, operation, "Complete")
}

func (p *AgentDeletionProcessor) failOperation(ctx context.Context, configMap *corev1.ConfigMap, operation *AgentDeletionOperation, resource string, err error) error {
	operation.FailedResources[resource] = err.Error()
	if persistErr := p.persistOperation(ctx, configMap, operation, "PartialFailed"); persistErr != nil {
		return errors.Join(err, persistErr)
	}
	return nil
}

func (p *AgentDeletionProcessor) persistOperation(ctx context.Context, configMap *corev1.ConfigMap, operation *AgentDeletionOperation, phase string) error {
	previous := operation.Phase
	operation.Phase = phase
	payload, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	base := configMap.DeepCopy()
	configMap.Data[agentDeletionOperationKey] = string(payload)
	if operation.Phase == "Complete" {
		delete(configMap.Labels, agentDeletionAgentLabel)
	}
	if err := p.Client.Patch(ctx, configMap, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	if previous != phase {
		logger := logf.FromContext(ctx)
		if len(operation.FailedResources) > 0 {
			failed := slices.Sorted(maps.Keys(operation.FailedResources))
			logger = logger.WithValues("failedResourceSample", failed[:min(len(failed), 5)])
		}
		logger.Info("Agent deletion phase changed", "agent", operation.AgentID, "operationID", operation.ID,
			"from", previous, "phase", phase, "runtimeCount", operation.RuntimeCount, "revisionCount", operation.RevisionCount,
			"failedCount", len(operation.FailedResources), "retryGeneration", operation.RetryGeneration)
	}
	return nil
}

func (p *AgentDeletionProcessor) namespace() string {
	if p.Namespace != "" {
		return p.Namespace
	}
	return defaultOperationNS
}
func (p *AgentDeletionProcessor) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}
