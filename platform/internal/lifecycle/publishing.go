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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/identity"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

var publishValuePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type publishAgentRequest struct {
	AgentName             string                                      `json:"agent_name,omitempty"`
	AgentSlug             string                                      `json:"agent_slug"`
	Version               string                                      `json:"version,omitempty"`
	Image                 string                                      `json:"image,omitempty"`
	RuntimeSpec           string                                      `json:"runtime_spec,omitempty"`
	WorkerPoolID          string                                      `json:"worker_pool_id"`
	RuntimeAllocationMode platformv1alpha1.AgentRuntimeAllocationMode `json:"runtime_allocation_mode,omitempty"`
	RuntimeReplicas       int32                                       `json:"runtime_replicas,omitempty"`
	Parameters            map[string]string                           `json:"parameters,omitempty"`
	ConfigRef             *corev1.LocalObjectReference                `json:"config_ref,omitempty"`
	SecretRefs            []corev1.LocalObjectReference               `json:"secret_refs,omitempty"`
	PrepareOffline        bool                                        `json:"prepare_offline,omitempty"`
}

const pendingPublishVersion = "platform.mbox.local/pending-publish-version"

func publishVersionReservationConflicts(agent *platformv1alpha1.Agent, version string) bool {
	reserved := agent.Annotations[pendingPublishVersion]
	return reserved != "" && reserved != version
}

func hasPublishVersionReservation(agent *platformv1alpha1.Agent) bool {
	return agent.Annotations[pendingPublishVersion] != ""
}

func reservePublishVersion(agent *platformv1alpha1.Agent, version string) {
	if agent.Annotations == nil {
		agent.Annotations = map[string]string{}
	}
	agent.Annotations[pendingPublishVersion] = version
}

func releasePublishVersion(agent *platformv1alpha1.Agent) bool {
	if agent.Annotations[pendingPublishVersion] == "" {
		return false
	}
	delete(agent.Annotations, pendingPublishVersion)
	return true
}

// 智能体发布函数
func (h *Handler) publishAgent(
	response http.ResponseWriter, request *http.Request, agentID, actor string,
) {
	// 仅允许POST方法
	if request.Method != http.MethodPost {
		response.Header().Set("Allow", http.MethodPost)
		writeError(response, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	// 解析请求体
	var input publishAgentRequest
	decoder := json.NewDecoder(http.MaxBytesReader(response, request.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	// 应用默认值，并验证请求
	applyPublishDefaults(&input, agentID)
	if err := validatePublishRequest(agentID, input); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_publish_request")
		return
	}

	// 检查指定的 WorkerPool 是否存在。它负责管理 Runtime 的 Worker 容量。
	pool := &platformv1alpha1.WorkerPool{}
	if err := h.Client.Get(request.Context(), types.NamespacedName{Name: input.WorkerPoolID}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(response, http.StatusNotFound, "worker_pool_not_found")
		} else {
			h.writeLifecycleError(response, err)
		}
		return
	}

	// 检查智能体是否存在
	agent := &platformv1alpha1.Agent{}
	agentExists := true

	// 获取智能体对象，如果不存在则检查是否有删除操作正在进行
	err := h.agentDeletionReader().Get(request.Context(), types.NamespacedName{Name: agentID}, agent)
	if apierrors.IsNotFound(err) {
		agentExists = false
		// The previous Agent may be gone while its deletion is still finalizing.
		// 智能体删除操作正在进行中，返回冲突错误
		deletion, err := h.findAgentDeletion(request.Context(), agentID, "", nil)
		if err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		if deletion != nil {
			writeError(response, http.StatusConflict, "agent_deletion_in_progress")
			return
		}
	} else if err != nil {
		h.writeLifecycleError(response, err)
		return
	} else if agent.Spec.WorkerPoolRef != input.WorkerPoolID {
		writeError(response, http.StatusConflict, "worker_pool_conflict")
		return
	}
	if agentExists && trafficUpdateBlocksAgent(agent) {
		writeError(response, http.StatusConflict, "traffic_update_in_progress")
		return
	}
	if agentExists && agent.Annotations[agentLifecycleOperationID] != "" {
		writeError(response, http.StatusConflict, "agent_operation_in_progress")
		return
	}

	// 智能体存在的话，检查生命周期状态是否允许发布
	if agentExists && !lifecycleAllowsPublish(effectiveAgentLifecycle(agent)) {
		writeError(response, http.StatusConflict, "agent_lifecycle_conflict")
		return
	}
	if agentExists {
		currentMode := agent.Spec.RuntimeAllocationMode
		if currentMode == "" {
			currentMode = platformv1alpha1.AgentRuntimeAllocationShared
		}
		if currentMode != input.RuntimeAllocationMode {
			writeError(response, http.StatusConflict, "runtime_allocation_mode_conflict")
			return
		}
	}

	// 检查是否需要准备离线发布，如果需要则检查智能体是否处于离线状态
	wasOffline := agentExists && effectiveAgentLifecycle(agent) == platformv1alpha1.AgentLifecycleOffline
	prepareOffline := wasOffline && input.PrepareOffline
	if input.PrepareOffline {
		if agentExists && !prepareOffline && effectiveAgentLifecycle(agent) != platformv1alpha1.AgentLifecycleInactive {
			writeError(response, http.StatusConflict, "agent_must_be_offline_before_publish")
			return
		}
		runtimes, _, err := h.agentRuntimeInventory(request.Context(), agentID)
		if err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		if len(runtimes) > 0 {
			writeError(response, http.StatusConflict, "agent_runtimes_not_stopped")
			return
		}
		for _, revision := range agent.Spec.Revisions {
			if revision.TrafficWeight != 0 || revision.Replicas != 0 {
				writeError(response, http.StatusConflict, "agent_runtimes_not_stopped")
				return
			}
		}
	}
	if agentExists && agent.Spec.AgentSlug != "" && agent.Spec.AgentSlug != input.AgentSlug {
		writeError(response, http.StatusConflict, "agent_slug_immutable")
		return
	}
	if err := h.ensureAgentIdentifierAvailable(request.Context(), agentID, input.AgentSlug); err != nil {
		if errors.Is(err, errAgentIdentifierConflict) {
			writeError(response, http.StatusConflict, "agent_slug_conflict")
		} else {
			h.writeLifecycleError(response, err)
		}
		return
	}

	// 检查是否已经存在相同版本的智能体修订，如果存在则检查其规范是否匹配
	revision, err := h.findAgentRevisionByVersion(request.Context(), agentID, input.Version)
	if err != nil {
		if errors.Is(err, errVersionConflict) {
			writeError(response, http.StatusConflict, "version_conflict")
		} else {
			h.writeLifecycleError(response, err)
		}
		return
	}
	versionKey := canonicalVersion(input.Version)
	if publishVersionReservationConflicts(agent, versionKey) {
		writeError(response, http.StatusConflict, "different_publish_in_progress")
		return
	}
	if revision != nil && !revisionSpecMatches(revision, agentID, input) {
		writeError(response, http.StatusConflict, "version_conflict")
		return
	}
	versionAlreadyServing := false
	if agentExists && revision != nil && effectiveAgentLifecycle(agent) == platformv1alpha1.AgentLifecycleOnline {
		for _, target := range agent.Spec.Revisions {
			if target.RevisionRef == revision.Name && target.TrafficWeight > 0 {
				versionAlreadyServing = true
				break
			}
		}
	}
	if prepareOffline || (input.PrepareOffline && agentExists && revision == nil && len(agent.Spec.Revisions) > 0) {
		routing, ok := h.Store.(registry.AgentRoutingStore)
		if !ok {
			writeError(response, http.StatusServiceUnavailable, "agent_routing_unconfirmed")
			return
		}
		route, err := routing.GetAgentRouting(request.Context(), agentID)
		if err != nil || route.AgentID != agentID || (route.ServingState != string(platformv1alpha1.ServingStateOffline) && (prepareOffline || route.ServingState != string(platformv1alpha1.ServingStateInactive))) {
			writeError(response, http.StatusServiceUnavailable, "agent_routing_unconfirmed")
			return
		}
	}
	if agentExists && !versionAlreadyServing && agent.Annotations[pendingPublishVersion] == "" {
		base := agent.DeepCopy()
		reservePublishVersion(agent, versionKey)
		if err := h.Client.Patch(request.Context(), agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
	}
	revisionCreated := false
	if revision == nil {
		revisionID := internalRevisionID(agentID, input.Version)
		revision = &platformv1alpha1.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{
				Name: revisionID,
				Annotations: map[string]string{
					operationActorAnnotation: actor,
				},
			},
			Spec: platformv1alpha1.AgentRevisionSpec{
				AgentRef: agentID, Version: input.Version, Image: input.Image,
				RuntimeSpecRef: input.RuntimeSpec,
				Parameters:     cloneStringMap(input.Parameters), ConfigRef: cloneLocalRef(input.ConfigRef),
				SecretRefs: append([]corev1.LocalObjectReference(nil), input.SecretRefs...),
				BusinessEndpoints: []platformv1alpha1.BusinessEndpoint{{
					Name:         "chat-messages",
					PlatformPath: "/agents/" + input.AgentSlug + "/api/apps/chat-messages",
					RuntimePath:  "/api/apps/chat-messages",
					Methods:      []string{http.MethodPost},
				}},
				LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
			},
		}
		// 通过 Kubernetes API 创建 AgentRevision 版本对象。
		if err := h.Client.Create(request.Context(), revision); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				h.writeLifecycleError(response, err)
				return
			}
			revision = &platformv1alpha1.AgentRevision{}
			// 版本对象已存在时，读取现有对象并在后续校验其配置是否匹配。
			if err := h.Client.Get(request.Context(), types.NamespacedName{Name: revisionID}, revision); err != nil {
				h.writeLifecycleError(response, err)
				return
			}
		} else {
			revisionCreated = true
		}
	}
	if !revisionSpecMatches(revision, agentID, input) {
		writeError(response, http.StatusConflict, "version_conflict")
		return
	}
	switch revision.Spec.LifecycleState {
	case platformv1alpha1.RevisionLifecycleDraft:
		base := revision.DeepCopy()
		revision.Spec.LifecycleState = platformv1alpha1.RevisionLifecyclePublished
		if err := h.Client.Patch(request.Context(), revision, client.MergeFrom(base)); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
	case platformv1alpha1.RevisionLifecyclePublished:
	default:
		writeError(response, http.StatusConflict, "version_conflict")
		return
	}
	revisionID := revision.Name

	agentCreated := false
	// 如果智能体不存在，则创建一个新的智能体对象
	if !agentExists {
		displayName := input.AgentName
		if displayName == "" {
			displayName = agentID
		}
		agent = &platformv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{
				Name:        agentID,
				Annotations: map[string]string{operationActorAnnotation: actor},
			},
			Spec: platformv1alpha1.AgentSpec{
				AgentSlug:             input.AgentSlug,
				DisplayName:           displayName,
				ServingState:          platformv1alpha1.ServingStateInactive,
				RuntimeState:          platformv1alpha1.RuntimeStateRunning,
				RuntimeAllocationMode: input.RuntimeAllocationMode,
				PlacementPolicy:       platformv1alpha1.PlacementPolicyPackByRevision,
				WorkerPoolRef:         input.WorkerPoolID,
				Revisions: []platformv1alpha1.AgentRevisionTarget{{
					RevisionRef: revisionID, Replicas: 0, TrafficWeight: 0,
				}},
			},
		}
		reservePublishVersion(agent, versionKey)
		if err := h.Client.Create(request.Context(), agent); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		agentCreated = true
	} else { // Agent 已存在时，更新其规范以关联新版本。
		base := agent.DeepCopy()
		changed := attachPublishedRevision(agent, revisionID)
		if wasOffline {
			delete(agent.Annotations, trafficUpdateAnnotation)
			agent.Spec.ServingState = platformv1alpha1.ServingStateInactive
			agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateRunning
			changed = true
		}
		if agent.Spec.AgentSlug == "" {
			agent.Spec.AgentSlug = input.AgentSlug
			changed = true
		}
		if input.AgentName != "" && agent.Spec.DisplayName != input.AgentName {
			agent.Spec.DisplayName = input.AgentName
			changed = true
		}
		if changed {
			patch := client.MergeFrom(base)
			if input.PrepareOffline || wasOffline {
				patch = client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
			}
			if err := h.Client.Patch(request.Context(), agent, patch); err != nil {
				h.writeLifecycleError(response, err)
				return
			}
		}
		if wasOffline {
			statusBase := agent.DeepCopy()
			agent.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleInactive
			agent.Status.OfflineSnapshot = nil
			if err := h.Client.Status().Patch(request.Context(), agent,
				client.MergeFromWithOptions(statusBase, client.MergeFromWithOptimisticLock{})); err != nil {
				h.writeLifecycleError(response, err)
				return
			}
		}
	}

	status := http.StatusOK
	if revisionCreated || agentCreated {
		status = http.StatusCreated
		logf.FromContext(request.Context()).Info("Published Agent revision", "agent", agentID,
			"version", revision.Spec.Version, "revision", revisionID, "agentCreated", agentCreated,
			"revisionCreated", revisionCreated, "workerPool", input.WorkerPoolID)
	}
	agentName := agent.Spec.DisplayName
	if agentName == "" {
		agentName = agentID
	}
	var runtimeReplicas, trafficWeight int32
	for index := range agent.Spec.Revisions {
		if agent.Spec.Revisions[index].RevisionRef == revisionID {
			runtimeReplicas = agent.Spec.Revisions[index].Replicas
			trafficWeight = agent.Spec.Revisions[index].TrafficWeight
			break
		}
	}
	writeJSON(response, status, map[string]any{
		"agent_id": agentID, "agent_slug": agent.Spec.AgentSlug, "agent_name": agentName,
		"version": revision.Spec.Version, "runtime_spec": input.RuntimeSpec,
		"parameters": cloneStringMap(input.Parameters), "config_ref": cloneLocalRef(input.ConfigRef),
		"secret_refs":    append([]corev1.LocalObjectReference(nil), input.SecretRefs...),
		"worker_pool_id": input.WorkerPoolID, "published": true,
		"serving_state":           agent.Spec.ServingState,
		"runtime_state":           agent.Spec.RuntimeState,
		"runtime_allocation_mode": agent.Spec.RuntimeAllocationMode,
		"runtime_replicas":        runtimeReplicas,
		"traffic_weight":          trafficWeight,
		"runtime_id":              "", "runtime_created": false,
	})
}

func applyPublishDefaults(input *publishAgentRequest, agentID string) {
	input.AgentName = strings.TrimSpace(input.AgentName)
	input.AgentSlug = strings.TrimSpace(input.AgentSlug)
	input.Version = strings.TrimSpace(input.Version)
	input.Image = strings.TrimSpace(input.Image)
	input.RuntimeSpec = strings.TrimSpace(input.RuntimeSpec)
	input.WorkerPoolID = strings.TrimSpace(input.WorkerPoolID)
	if input.ConfigRef != nil {
		input.ConfigRef.Name = strings.TrimSpace(input.ConfigRef.Name)
	}
	for index := range input.SecretRefs {
		input.SecretRefs[index].Name = strings.TrimSpace(input.SecretRefs[index].Name)
	}
	input.RuntimeAllocationMode = platformv1alpha1.AgentRuntimeAllocationMode(
		strings.ToLower(strings.TrimSpace(string(input.RuntimeAllocationMode))),
	)
	if input.Version == "" {
		input.Version = "V1"
	}
	if input.Image == "" {
		input.Image = "agent-runtime"
	}
	if input.RuntimeSpec == "" {
		input.RuntimeSpec = "agent-runtime-v1"
	}
	if input.RuntimeAllocationMode == "" {
		input.RuntimeAllocationMode = platformv1alpha1.AgentRuntimeAllocationShared
	}
}

func validatePublishRequest(agentID string, input publishAgentRequest) error {
	if input.AgentSlug == agentID {
		return errors.New("agent_slug must differ from agent_id")
	}
	checks := []error{
		identity.Validate(identity.Agent, agentID),
		identity.ValidateAgentSlug(input.AgentSlug),
		identity.Validate(identity.WorkerPool, input.WorkerPoolID),
	}
	for _, err := range checks {
		if err != nil {
			return err
		}
	}
	if !publishValuePattern.MatchString(input.Version) ||
		!publishValuePattern.MatchString(input.RuntimeSpec) || input.Image == "" ||
		len([]rune(input.AgentName)) > 128 {
		return errors.New("version, image, or Runtime Spec is invalid")
	}
	if input.RuntimeAllocationMode != platformv1alpha1.AgentRuntimeAllocationExclusive &&
		input.RuntimeAllocationMode != platformv1alpha1.AgentRuntimeAllocationShared {
		return errors.New("runtime allocation mode must be exclusive or shared")
	}
	if input.RuntimeReplicas != 0 {
		return errors.New("runtime replicas must be configured through revision traffic")
	}
	if err := validateRuntimeConfiguration(input.Parameters, input.ConfigRef, input.SecretRefs); err != nil {
		return err
	}
	return nil
}

var errAgentIdentifierConflict = errors.New("agent identifier already belongs to another Agent")

func (h *Handler) ensureAgentIdentifierAvailable(ctx context.Context, agentID, agentSlug string) error {
	var agents platformv1alpha1.AgentList
	if err := h.Client.List(ctx, &agents); err != nil {
		return fmt.Errorf("list Agents for identifier uniqueness: %w", err)
	}
	for i := range agents.Items {
		other := &agents.Items[i]
		if other.Name == agentID {
			continue
		}
		if other.Name == agentSlug || other.Spec.AgentSlug == agentSlug || other.Spec.AgentSlug == agentID {
			return errAgentIdentifierConflict
		}
	}
	return nil
}

func validateRuntimeConfiguration(parameters map[string]string, configRef *corev1.LocalObjectReference, secretRefs []corev1.LocalObjectReference) error {
	if len(parameters) > 64 {
		return errors.New("parameters must contain at most 64 entries")
	}
	parameterKeyPattern := regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._-]{0,127}$`)
	for key, value := range parameters {
		if !parameterKeyPattern.MatchString(key) || len(value) > 4096 {
			return errors.New("parameter key or value is invalid")
		}
	}
	if configRef != nil && len(utilvalidation.IsDNS1123Subdomain(configRef.Name)) > 0 {
		return errors.New("config_ref name is invalid")
	}
	if len(secretRefs) > 16 {
		return errors.New("secret_refs must contain at most 16 entries")
	}
	seen := make(map[string]struct{}, len(secretRefs))
	for _, ref := range secretRefs {
		if len(utilvalidation.IsDNS1123Subdomain(ref.Name)) > 0 {
			return errors.New("secret_refs contains an invalid name")
		}
		if _, exists := seen[ref.Name]; exists {
			return errors.New("secret_refs contains a duplicate name")
		}
		seen[ref.Name] = struct{}{}
	}
	return nil
}

func cloneStringMap(source map[string]string) map[string]string {
	if source == nil {
		return nil
	}
	result := make(map[string]string, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func cloneLocalRef(source *corev1.LocalObjectReference) *corev1.LocalObjectReference {
	if source == nil {
		return nil
	}
	return &corev1.LocalObjectReference{Name: source.Name}
}

func revisionSpecMatches(
	revision *platformv1alpha1.AgentRevision, agentID string, input publishAgentRequest,
) bool {
	return revision.Spec.AgentRef == agentID && canonicalVersion(revision.Spec.Version) == canonicalVersion(input.Version) &&
		revision.Spec.Image == input.Image && revision.Spec.RuntimeSpecRef == input.RuntimeSpec &&
		runtimeConfigurationMatches(revision.Spec.Parameters, revision.Spec.ConfigRef, revision.Spec.SecretRefs, input)
}

var errVersionConflict = errors.New("multiple Revisions use the same Agent version")

func canonicalVersion(version string) string {
	return strings.ToLower(strings.TrimSpace(version))
}

func internalRevisionID(agentID, version string) string {
	digest := sha256.Sum256([]byte(agentID + "\x00" + canonicalVersion(version)))
	return fmt.Sprintf("rev-%x", digest[:16])
}

func (h *Handler) findAgentRevisionByVersion(
	ctx context.Context, agentID, version string,
) (*platformv1alpha1.AgentRevision, error) {
	var revisions platformv1alpha1.AgentRevisionList
	if err := h.agentDeletionReader().List(ctx, &revisions); err != nil {
		return nil, fmt.Errorf("list AgentRevisions by version: %w", err)
	}
	canonical := canonicalVersion(version)
	var found *platformv1alpha1.AgentRevision
	for index := range revisions.Items {
		revision := &revisions.Items[index]
		if revision.Spec.AgentRef != agentID || canonicalVersion(revision.Spec.Version) != canonical {
			continue
		}
		if found != nil {
			return nil, errVersionConflict
		}
		found = revision.DeepCopy()
	}
	return found, nil
}

func runtimeConfigurationMatches(parameters map[string]string, configRef *corev1.LocalObjectReference, secretRefs []corev1.LocalObjectReference, input publishAgentRequest) bool {
	if len(parameters) != len(input.Parameters) {
		return false
	}
	for key, value := range parameters {
		if input.Parameters[key] != value {
			return false
		}
	}
	if configRef == nil != (input.ConfigRef == nil) || configRef != nil && configRef.Name != input.ConfigRef.Name {
		return false
	}
	if len(secretRefs) != len(input.SecretRefs) {
		return false
	}
	expected := make(map[string]struct{}, len(input.SecretRefs))
	for _, ref := range input.SecretRefs {
		expected[ref.Name] = struct{}{}
	}
	for _, ref := range secretRefs {
		if _, exists := expected[ref.Name]; !exists {
			return false
		}
	}
	return true
}

func attachPublishedRevision(agent *platformv1alpha1.Agent, revisionID string) bool {
	for index := range agent.Spec.Revisions {
		if agent.Spec.Revisions[index].RevisionRef == revisionID {
			return false
		}
	}
	agent.Spec.Revisions = append(agent.Spec.Revisions, platformv1alpha1.AgentRevisionTarget{
		RevisionRef: revisionID, Replicas: 0, TrafficWeight: 0,
	})
	return true
}
