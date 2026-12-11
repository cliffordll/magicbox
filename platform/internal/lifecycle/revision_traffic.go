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
	"fmt"
	"net/http"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/identity"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

// revisionTrafficTarget 描述一个 Revision 的流量、副本目标和零流量处理策略。
// 发布切流时，新版本应先达到 Ready，再确认 Registry 已切到新路由，之后才能把旧版本副本目标设为 0 并触发 Runtime 清理。
// 不要删除或绕过下面的时序说明：AgentReconciler 会独立调谐副本目标，顺序错误可能在旧路由仍生效时缩掉旧 Runtime。
type revisionTrafficTarget struct {
	Version string `json:"version"`
	// TrafficWeight 是该 Revision 接收的新流量百分比；所有在线 Revision 的权重合计必须为 100。
	TrafficWeight int32 `json:"traffic_weight"`
	// RuntimeReplicas 是该 Revision 的共享 Runtime 期望副本数；新目标可先扩容预热，旧目标归零应在切流确认后提交。
	RuntimeReplicas int32 `json:"runtime_replicas"`
	// ZeroTrafficAction 仅在 TrafficWeight 为 0 时生效：keep 保留 Runtime，stop 排空后停止，delete 删除 Runtime。
	ZeroTrafficAction string `json:"zero_traffic_action,omitempty"`
}

type updateRevisionTrafficRequest struct {
	RequireReady bool                    `json:"require_ready,omitempty"`
	Revisions    []revisionTrafficTarget `json:"revisions"`
}

func (h *Handler) updateRevisionTraffic(
	response http.ResponseWriter, request *http.Request, agentID, actor string,
) {
	if request.Method == http.MethodGet {
		h.getRevisionRouting(response, request, agentID)
		return
	}
	if request.Method != http.MethodPut {
		response.Header().Set("Allow", "GET, PUT")
		writeError(response, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	var input updateRevisionTrafficRequest
	decoder := json.NewDecoder(http.MaxBytesReader(response, request.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || identity.Validate(identity.Agent, agentID) != nil {
		writeError(response, http.StatusBadRequest, "invalid_revision_traffic")
		return
	}
	requestedVersions := make(map[string]struct{}, len(input.Revisions))
	var total int32
	for index := range input.Revisions {
		target := &input.Revisions[index]
		target.Version = strings.TrimSpace(target.Version)
		if target.ZeroTrafficAction == "" {
			target.ZeroTrafficAction = "keep"
		}
		if !publishValuePattern.MatchString(target.Version) ||
			target.TrafficWeight < 0 || target.TrafficWeight > 100 ||
			target.RuntimeReplicas < 0 || target.RuntimeReplicas > 10000 ||
			(target.ZeroTrafficAction != "keep" && target.ZeroTrafficAction != "stop" &&
				target.ZeroTrafficAction != "delete") {
			writeError(response, http.StatusBadRequest, "invalid_revision_traffic")
			return
		}
		versionKey := canonicalVersion(target.Version)
		if _, exists := requestedVersions[versionKey]; exists {
			writeError(response, http.StatusBadRequest, "duplicate_version")
			return
		}
		requestedVersions[versionKey] = struct{}{}
		total += target.TrafficWeight
	}
	if len(requestedVersions) == 0 || (total != 0 && total != 100) {
		writeError(response, http.StatusBadRequest, "traffic_weight_total_must_be_0_or_100")
		return
	}
	agent := &platformv1alpha1.Agent{}
	if err := h.agentDeletionReader().Get(request.Context(), types.NamespacedName{Name: agentID}, agent); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	if !agent.DeletionTimestamp.IsZero() || agent.Annotations[agentLifecycleOperationID] != "" {
		writeError(response, http.StatusConflict, "agent_operation_in_progress")
		return
	}
	lifecycleStatus := effectiveAgentLifecycle(agent)
	if lifecycleStatus != platformv1alpha1.AgentLifecycleOnline &&
		lifecycleStatus != platformv1alpha1.AgentLifecycleInactive {
		writeError(response, http.StatusConflict, "agent_lifecycle_conflict")
		return
	}
	if total == 0 && lifecycleStatus == platformv1alpha1.AgentLifecycleOnline {
		writeError(response, http.StatusConflict, "use_agent_offline_operation")
		return
	}
	if agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning {
		writeError(response, http.StatusConflict, "agent_runtime_not_running")
		return
	}
	var revisionList platformv1alpha1.AgentRevisionList
	if err := h.Client.List(request.Context(), &revisionList); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	revisionsByID := make(map[string]*platformv1alpha1.AgentRevision, len(revisionList.Items))
	for index := range revisionList.Items {
		revision := &revisionList.Items[index]
		if revision.Spec.AgentRef == agentID {
			revisionsByID[revision.Name] = revision
		}
	}
	versionToRevisionID := make(map[string]string, len(agent.Spec.Revisions))
	for _, attached := range agent.Spec.Revisions {
		revision := revisionsByID[attached.RevisionRef]
		if revision == nil {
			writeError(response, http.StatusConflict, "revision_not_found")
			return
		}
		versionKey := canonicalVersion(revision.Spec.Version)
		if existing := versionToRevisionID[versionKey]; existing != "" && existing != revision.Name {
			writeError(response, http.StatusConflict, "version_conflict")
			return
		}
		versionToRevisionID[versionKey] = revision.Name
	}
	targets := make(map[string]revisionTrafficTarget, len(input.Revisions))
	for index := range input.Revisions {
		target := input.Revisions[index]
		revisionID := versionToRevisionID[canonicalVersion(target.Version)]
		if revisionID == "" {
			writeError(response, http.StatusBadRequest, "version_not_attached_to_agent")
			return
		}
		if publishVersionReservationConflicts(agent, canonicalVersion(target.Version)) &&
			(target.RuntimeReplicas > 0 || target.TrafficWeight > 0) {
			writeError(response, http.StatusConflict, "different_publish_in_progress")
			return
		}
		target.Version = revisionsByID[revisionID].Spec.Version
		input.Revisions[index] = target
		targets[revisionID] = target
	}
	shared := agent.Spec.RuntimeAllocationMode == "" ||
		agent.Spec.RuntimeAllocationMode == platformv1alpha1.AgentRuntimeAllocationShared
	for _, target := range targets {
		if shared && target.TrafficWeight > 0 && target.RuntimeReplicas < 1 {
			writeError(response, http.StatusBadRequest, "active_shared_revision_requires_replicas")
			return
		}
		if !shared && target.RuntimeReplicas != 0 {
			writeError(response, http.StatusBadRequest, "exclusive_revision_replicas_must_be_zero")
			return
		}
		if target.TrafficWeight == 0 && target.ZeroTrafficAction == "delete" &&
			target.RuntimeReplicas != 0 {
			writeError(response, http.StatusBadRequest, "deleted_revision_replicas_must_be_zero")
			return
		}
		if shared && target.TrafficWeight == 0 && target.ZeroTrafficAction == "stop" &&
			target.RuntimeReplicas < 1 {
			writeError(response, http.StatusBadRequest, "stopped_shared_revision_requires_replicas")
			return
		}
	}
	// Reject attempts to reactivate a Revision after its terminal delete decision.
	for _, attached := range agent.Spec.Revisions {
		target, exists := targets[attached.RevisionRef]
		if !exists {
			target = revisionTrafficTarget{ZeroTrafficAction: "delete"}
		}
		if revisionsByID[attached.RevisionRef].Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionDelete && target.TrafficWeight > 0 {
			writeError(response, http.StatusConflict, "revision_delete_already_requested")
			return
		}
	}
	for revisionID, target := range targets {
		if target.TrafficWeight > 0 && revisionsByID[revisionID].Spec.LifecycleState != platformv1alpha1.RevisionLifecyclePublished {
			writeError(response, http.StatusConflict, "revision_not_routable")
			return
		}
	}
	if err := validateRevisionTrafficActions(agent, revisionsByID, targets); err != nil {
		writeError(response, http.StatusConflict, err.Error())
		return
	}
	h.acceptTrafficUpdate(response, request, agent, input, actor)
}

func validateRevisionTrafficActions(
	agent *platformv1alpha1.Agent,
	revisions map[string]*platformv1alpha1.AgentRevision,
	targets map[string]revisionTrafficTarget,
) error {
	for _, attached := range agent.Spec.Revisions {
		revision := revisions[attached.RevisionRef]
		if revision == nil {
			return fmt.Errorf("revision %s not found", attached.RevisionRef)
		}
		target, exists := targets[revision.Name]
		if !exists {
			target = revisionTrafficTarget{ZeroTrafficAction: "delete"}
		}
		action := platformv1alpha1.AgentRevisionZeroTrafficActionKeep
		if target.TrafficWeight == 0 {
			switch target.ZeroTrafficAction {
			case "keep":
				action = platformv1alpha1.AgentRevisionZeroTrafficActionKeep
			case "stop":
				action = platformv1alpha1.AgentRevisionZeroTrafficActionStop
			case "delete":
				action = platformv1alpha1.AgentRevisionZeroTrafficActionDelete
			default:
				return fmt.Errorf("invalid zero traffic action %q", target.ZeroTrafficAction)
			}
		}
		if revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionDelete &&
			action != platformv1alpha1.AgentRevisionZeroTrafficActionDelete {
			return fmt.Errorf("revision %s already has terminal delete intent", revision.Name)
		}
	}
	return nil
}

func (h *Handler) persistRevisionTrafficActions(
	ctx context.Context,
	agent *platformv1alpha1.Agent,
	revisions map[string]*platformv1alpha1.AgentRevision,
	targets map[string]revisionTrafficTarget,
) error {
	for _, attached := range agent.Spec.Revisions {
		revisionID := attached.RevisionRef
		revision := revisions[revisionID]
		if revision == nil {
			return fmt.Errorf("revision %s not found", revisionID)
		}
		target, exists := targets[revisionID]
		if !exists {
			target = revisionTrafficTarget{ZeroTrafficAction: "delete"}
		}
		var action platformv1alpha1.AgentRevisionZeroTrafficAction
		if target.TrafficWeight > 0 {
			action = platformv1alpha1.AgentRevisionZeroTrafficActionKeep
		} else {
			switch target.ZeroTrafficAction {
			case "keep":
				action = platformv1alpha1.AgentRevisionZeroTrafficActionKeep
			case "stop":
				action = platformv1alpha1.AgentRevisionZeroTrafficActionStop
			case "delete":
				action = platformv1alpha1.AgentRevisionZeroTrafficActionDelete
			default:
				return fmt.Errorf("invalid zero traffic action %q", target.ZeroTrafficAction)
			}
		}
		if revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionDelete && action != platformv1alpha1.AgentRevisionZeroTrafficActionDelete {
			return fmt.Errorf("revision %s already has terminal delete intent", revisionID)
		}
		if revision.Spec.ZeroTrafficAction == action {
			continue
		}
		base := revision.DeepCopy()
		revision.Spec.ZeroTrafficAction = action
		if err := h.Client.Patch(ctx, revision, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}
	return nil
}

func (h *Handler) getRevisionRouting(response http.ResponseWriter, request *http.Request, agentID string) {
	if identity.Validate(identity.Agent, agentID) != nil {
		writeError(response, http.StatusBadRequest, "invalid_agent_id")
		return
	}
	store, ok := h.Store.(registry.AgentRoutingStore)
	if !ok {
		writeError(response, http.StatusServiceUnavailable, "agent_routing_unconfirmed")
		return
	}
	record, err := store.GetAgentRouting(request.Context(), agentID)
	if err != nil {
		writeError(response, http.StatusServiceUnavailable, "agent_routing_unconfirmed")
		return
	}
	if record.AgentID == "" {
		writeError(response, http.StatusNotFound, "agent_routing_not_found")
		return
	}
	writeJSON(response, http.StatusOK, record)
}

func (h *Handler) revisionTargetsReadyForActivation(
	ctx context.Context, agentID string, targets map[string]revisionTrafficTarget,
) (bool, error) {
	runtimes := &platformv1alpha1.AgentRuntimeList{}
	reader := h.APIReader
	if reader == nil {
		reader = h.Client
	}
	if err := reader.List(ctx, runtimes); err != nil {
		return false, err
	}
	ready := make(map[string]int32, len(targets))
	for index := range runtimes.Items {
		runtimeObject := &runtimes.Items[index]
		if runtimeObject.Spec.AgentRef != agentID || !runtimeObject.DeletionTimestamp.IsZero() ||
			(runtimeObject.Spec.AllocationMode != "" &&
				runtimeObject.Spec.AllocationMode != platformv1alpha1.RuntimeAllocationPool) ||
			runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning ||
			runtimeObject.Status.Phase != platformv1alpha1.AgentRuntimePhaseRunning ||
			!runtimeObject.Status.AcceptingRequests {
			continue
		}
		ready[runtimeObject.Spec.RevisionRef]++
	}
	for revisionID, target := range targets {
		if ready[revisionID] < target.RuntimeReplicas {
			return false, nil
		}
	}
	return true, nil
}
