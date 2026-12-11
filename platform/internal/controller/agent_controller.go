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
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/identity"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

const (
	agentFinalizer                    = "platform.mbox.local/agent-cleanup"
	agentConditionReady               = "Ready"
	agentLabel                        = "platform.mbox.local/agent"
	revisionLabel                     = "platform.mbox.local/revision"
	batchStateAnnotation              = "platform.mbox.local/agent-runtime-state"
	batchOperationAnnotation          = "platform.mbox.local/agent-runtime-operation-id"
	operationActorAnnotation          = "platform.mbox.local/operation-actor"
	operationIDAnnotation             = "platform.mbox.local/operation-id"
	operationPreviousStateAnnotation  = "platform.mbox.local/operation-previous-state"
	operationTargetStateAnnotation    = "platform.mbox.local/operation-target-state"
	operationResultAnnotation         = "platform.mbox.local/operation-result"
	operationRequestedAtAnnotation    = "platform.mbox.local/operation-requested-at"
	operationCompletedAtAnnotation    = "platform.mbox.local/operation-completed-at"
	operationIdempotencyKeyAnnotation = "platform.mbox.local/operation-idempotency-key"
	agentProgressingReason            = "Progressing"
)

// AgentReconciler validates revision targets, applies explicit batch operations, and reports Runtime inventory.
type AgentReconciler struct {
	client.Client
	APIReader    client.Reader
	Scheme       *runtime.Scheme
	RequeueAfter time.Duration
	Registry     registry.AgentStore
	RouteStore   registry.RouteLifecycleStore
}

// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents/finalizers,verbs=update
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentrevisions,verbs=get;list;watch
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentrevisions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentruntimes,verbs=get;list;watch;create;update;patch

// Reconcile observes Runtime inventory and reports aggregate readiness.
// Agent Controller 的调谐入口
func (r *AgentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// 先创建一个空的 Agent 对象
	agent := &platformv1alpha1.Agent{}
	// 去 Kubernetes API 查询对应资源，并把查到的字段填进 agent
	if err := r.Get(ctx, req.NamespacedName, agent); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// 如果 Agent 对象被标记为删除，则调用 reconcileAgentDelete 处理删除逻辑
	if !agent.DeletionTimestamp.IsZero() {
		return r.reconcileAgentDelete(ctx, agent)
	}
	// 如果 Agent 对象没有被标记为删除，则确保它有一个 finalizer
	if !slices.Contains(agent.Finalizers, agentFinalizer) {
		base := agent.DeepCopy()
		agent.Finalizers = append(agent.Finalizers, agentFinalizer)
		if err := r.Patch(ctx, agent, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: time.Nanosecond}, nil
	}

	// 获取当前 Agent 的所有 Runtime 列表
	runtimes, err := r.agentRuntimes(ctx, agent.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.syncRevisionRuntimeStatus(ctx, agent, runtimes); err != nil {
		return ctrl.Result{}, err
	}

	// 如果 Agent 正在被删除，或者有一个显式的删除操作正在进行，则将 Agent 的 ServingState 设置为 Offline，并同步到 Registry
	if agent.Status.LifecycleStatus == platformv1alpha1.AgentLifecycleDeleting ||
		(agent.Annotations["platform.mbox.local/lifecycle-operation-type"] == "delete" && agent.Annotations["platform.mbox.local/lifecycle-operation-id"] != "") {
		offline := agent.DeepCopy()
		offline.Spec.ServingState = platformv1alpha1.ServingStateOffline
		return ctrl.Result{}, r.syncAgentRegistry(ctx, offline)
	}

	// 如果 Agent 正在进行离线操作，则只同步最新的 Agent Registry，而不进行任何扩缩容或删除操作
	// During offline admission the lifecycle processor owns Runtime policy.
	// Publish the latest serving state without scaling or deleting any replica here.
	if agent.Annotations["platform.mbox.local/lifecycle-operation-type"] == "Offline" && agent.Annotations["platform.mbox.local/lifecycle-operation-id"] != "" {
		return ctrl.Result{}, r.syncLatestAgentRegistry(ctx, agent.Name)
	}

	// 调用 convergeRuntimes 来确保 Agent 的 Runtime 状态与期望状态一致
	changed, reason, message, err := r.convergeRuntimes(ctx, agent, runtimes)
	if err != nil {
		return ctrl.Result{}, err
	}
	if changed {
		return ctrl.Result{RequeueAfter: r.agentRequeueDuration()}, nil
	}

	if err := r.syncLatestAgentRegistry(ctx, agent.Name); err != nil {
		return ctrl.Result{}, err
	}
	// Publish and confirm the routing intent before repairing lifecycle status.
	if err := r.updateAgentStatus(ctx, agent.Name, runtimes, reason, message); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// syncRevisionRuntimeStatus projects the Agent-rooted Runtime inventory onto
// each attached Revision, retaining Deleted tombstones only for explicit delete intent.
func (r *AgentReconciler) syncRevisionRuntimeStatus(
	ctx context.Context,
	agent *platformv1alpha1.Agent,
	runtimes []platformv1alpha1.AgentRuntime,
) error {
	revisions := &platformv1alpha1.AgentRevisionList{}
	if err := r.List(ctx, revisions); err != nil {
		return fmt.Errorf("list AgentRevisions to sync Runtime inventory for Agent %q: %w", agent.Name, err)
	}
	targets := make(map[string]platformv1alpha1.AgentRevisionTarget, len(agent.Spec.Revisions))
	for _, target := range agent.Spec.Revisions {
		targets[target.RevisionRef] = target
	}
	for i := range revisions.Items {
		revision := &revisions.Items[i]
		if revision.Spec.AgentRef != agent.Name {
			continue
		}
		target := targets[revision.Name]
		previous := make(map[string]platformv1alpha1.AgentRevisionRuntimeStatus, len(revision.Status.Runtimes))
		for _, item := range revision.Status.Runtimes {
			previous[item.RuntimeRef] = item
		}
		current := make(map[string]platformv1alpha1.AgentRevisionRuntimeStatus)
		for i := range runtimes {
			runtimeObject := &runtimes[i]
			if runtimeObject.Spec.AgentRef != agent.Name || runtimeObject.Spec.RevisionRef != revision.Name {
				continue
			}
			phase := platformv1alpha1.AgentRevisionRuntimePhase(runtimeObject.Status.Phase)
			if phase == "" {
				phase = platformv1alpha1.AgentRevisionRuntimePhasePending
			}
			if !runtimeObject.DeletionTimestamp.IsZero() {
				phase = platformv1alpha1.AgentRevisionRuntimePhaseDeleting
			}
			current[runtimeObject.Name] = platformv1alpha1.AgentRevisionRuntimeStatus{
				RuntimeRef: runtimeObject.Name,
				Phase:      phase,
				LastError:  runtimeObject.Status.LastError,
			}
		}
		for runtimeID, old := range previous {
			if _, exists := current[runtimeID]; exists {
				continue
			}
			if revisionRuntimeDeleteRequested(revision, target, runtimeID) {
				old.Phase = platformv1alpha1.AgentRevisionRuntimePhaseDeleted
				old.LastError = ""
				current[runtimeID] = old
			}
		}
		for _, action := range revision.Spec.RuntimeActions {
			if action.Action != platformv1alpha1.AgentRevisionRuntimeActionDelete {
				continue
			}
			if _, exists := current[action.RuntimeRef]; exists {
				continue
			}
			if _, exists := previous[action.RuntimeRef]; exists {
				continue
			}
			current[action.RuntimeRef] = platformv1alpha1.AgentRevisionRuntimeStatus{
				RuntimeRef: action.RuntimeRef,
				Phase:      platformv1alpha1.AgentRevisionRuntimePhaseDeleted,
			}
		}
		updated := make([]platformv1alpha1.AgentRevisionRuntimeStatus, 0, len(current))
		for _, item := range current {
			updated = append(updated, item)
		}
		slices.SortFunc(updated, func(left, right platformv1alpha1.AgentRevisionRuntimeStatus) int {
			return strings.Compare(left.RuntimeRef, right.RuntimeRef)
		})
		if (len(revision.Status.Runtimes) == 0 && len(updated) == 0) ||
			reflect.DeepEqual(revision.Status.Runtimes, updated) {
			continue
		}
		base := revision.DeepCopy()
		revision.Status.Runtimes = updated
		if err := r.Status().Patch(ctx, revision, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("update Runtime inventory for AgentRevision %q: %w", revision.Name, err)
		}
	}
	return nil
}

func revisionRuntimeDeleteRequested(
	revision *platformv1alpha1.AgentRevision,
	target platformv1alpha1.AgentRevisionTarget,
	runtimeID string,
) bool {
	for _, action := range revision.Spec.RuntimeActions {
		if action.RuntimeRef == runtimeID {
			return action.Action == platformv1alpha1.AgentRevisionRuntimeActionDelete
		}
	}
	return target.TrafficWeight == 0 && revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionDelete
}

func (r *AgentReconciler) syncLatestAgentRegistry(ctx context.Context, name string) error {
	latest := &platformv1alpha1.Agent{}
	if err := r.getLatestAgent(ctx, name, latest); err != nil {
		return fmt.Errorf("re-fetch Agent %q for Registry: %w", name, err)
	}
	return r.syncAgentRegistry(ctx, latest)
}

func (r *AgentReconciler) getLatestAgent(ctx context.Context, name string, agent *platformv1alpha1.Agent) error {
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}
	return reader.Get(ctx, types.NamespacedName{Name: name}, agent)
}

func (r *AgentReconciler) syncAgentRegistry(ctx context.Context, agent *platformv1alpha1.Agent) error {
	return r.syncAgentRegistryAllowMissing(ctx, agent, false)
}

func (r *AgentReconciler) syncAgentRegistryAllowMissing(ctx context.Context, agent *platformv1alpha1.Agent, allowMissing bool) error {
	store := r.Registry
	if store == nil {
		store = registry.NoopStore{}
	}
	if !allowMissing && agent.Spec.ServingState == platformv1alpha1.ServingStateOnline {
		if routingStore, ok := store.(registry.AgentRoutingStore); ok {
			return registry.PublishAndConfirmAgentRouting(ctx, r.Client, routingStore, agent)
		}
	}
	record, err := registry.BuildAgentRouting(ctx, r.Client, agent, allowMissing)
	if err != nil {
		return err
	}
	if err := store.UpsertAgent(ctx, record); err != nil {
		return fmt.Errorf("publish Agent to Registry: %w", err)
	}
	if routingStore, ok := store.(registry.AgentRoutingStore); ok && record.ServingState == string(platformv1alpha1.ServingStateOnline) {
		observed, err := routingStore.GetAgentRouting(ctx, agent.Name)
		if err != nil {
			return fmt.Errorf("confirm Agent routing in Registry: %w", err)
		}
		if observed.AgentID != record.AgentID || observed.ServingState != record.ServingState || !slices.Equal(observed.Revisions, record.Revisions) {
			return fmt.Errorf("confirm Agent routing in Registry: observed route does not match Agent %q", agent.Name)
		}
	}
	logf.FromContext(ctx).Info("Published Agent routing intent", "agent", agent.Name,
		"servingState", record.ServingState, "resourceVersion", agent.ResourceVersion)
	return nil
}

func (r *AgentReconciler) convergeRuntimes(ctx context.Context, agent *platformv1alpha1.Agent, runtimes []platformv1alpha1.AgentRuntime) (bool, string, string, error) {
	if changed, err := r.convergeExplicitAgentRuntimeOperation(ctx, agent, runtimes); err != nil {
		return false, "RuntimeBatchUpdateFailed", err.Error(), err
	} else if changed {
		return true, agentProgressingReason, "Explicit Agent Runtime operation is being applied", nil
	}
	allRevisions := &platformv1alpha1.AgentRevisionList{}
	if err := r.List(ctx, allRevisions); err != nil {
		return false, "RevisionUnavailable", "Could not list AgentRevisions", err
	}
	revisions := make(map[string]*platformv1alpha1.AgentRevision, len(agent.Spec.Revisions))
	for i := range allRevisions.Items {
		revision := &allRevisions.Items[i]
		if revision.Spec.AgentRef == agent.Name {
			revisions[revision.Name] = revision
		}
	}
	for i := range agent.Spec.Revisions {
		target := &agent.Spec.Revisions[i]
		revision := revisions[target.RevisionRef]
		if revision == nil {
			return false, "RevisionUnavailable", fmt.Sprintf("Could not get AgentRevision %q", target.RevisionRef), nil
		}
		if revision.Spec.LifecycleState == platformv1alpha1.RevisionLifecycleDraft {
			return false, "RevisionDraft", fmt.Sprintf("AgentRevision %q is still Draft", revision.Name), nil
		}
		revisions[revision.Name] = revision
	}
	if changed, err := r.reconcileRevisionRuntimeActions(ctx, agent, runtimes, revisions); err != nil {
		return false, "RevisionRuntimeActionFailed", err.Error(), err
	} else if changed {
		return true, agentProgressingReason, "AgentRevision Runtime actions are being applied", nil
	}
	if changed, err := r.ensureSharedRuntimeReplicas(ctx, agent, runtimes); err != nil {
		return false, "RuntimeReplicaConvergenceFailed", err.Error(), err
	} else if changed {
		return true, agentProgressingReason, "Shared Runtime replicas are converging", nil
	}
	if agent.Spec.ServingState == platformv1alpha1.ServingStateOffline {
		return false, "AgentOffline", "Agent is offline and cannot receive new routes", nil
	}
	if agent.Spec.ServingState == platformv1alpha1.ServingStateInactive {
		return false, "AgentInactive", "Agent is inactive and cannot receive new routes", nil
	}
	return false, "RuntimeInventoryObserved", "Agent Runtime inventory is controlled by explicit user operations", nil
}

// reconcileRevisionRuntimeActions is the Agent-rooted lifecycle path:
// Agent -> attached AgentRevision intent -> all matching AgentRuntimes.
func (r *AgentReconciler) reconcileRevisionRuntimeActions(
	ctx context.Context,
	agent *platformv1alpha1.Agent,
	runtimes []platformv1alpha1.AgentRuntime,
	revisions map[string]*platformv1alpha1.AgentRevision,
) (bool, error) {
	targets := make(map[string]platformv1alpha1.AgentRevisionTarget, len(agent.Spec.Revisions))
	for _, target := range agent.Spec.Revisions {
		targets[target.RevisionRef] = target
	}
	revisionIDs := make([]string, 0, len(revisions))
	for revisionID := range revisions {
		revisionIDs = append(revisionIDs, revisionID)
	}
	slices.Sort(revisionIDs)
	for _, revisionID := range revisionIDs {
		revision := revisions[revisionID]
		target, attached := targets[revisionID]
		for index := range runtimes {
			runtimeObject := &runtimes[index]
			if runtimeObject.Spec.AgentRef != agent.Name || runtimeObject.Spec.RevisionRef != revision.Name ||
				!runtimeObject.DeletionTimestamp.IsZero() {
				continue
			}
			action := platformv1alpha1.AgentRevisionRuntimeAction("")
			for _, requested := range revision.Spec.RuntimeActions {
				if requested.RuntimeRef == runtimeObject.Name {
					action = requested.Action
					break
				}
			}
			// Revision-wide deletion takes precedence over a retained per-Runtime Stop.
			if (!attached || target.TrafficWeight == 0) && revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionDelete {
				action = platformv1alpha1.AgentRevisionRuntimeActionDelete
			}
			if action == "" && (!attached || target.TrafficWeight == 0) {
				switch revision.Spec.ZeroTrafficAction {
				case platformv1alpha1.AgentRevisionZeroTrafficActionStop:
					action = platformv1alpha1.AgentRevisionRuntimeActionStop
				case platformv1alpha1.AgentRevisionZeroTrafficActionDelete:
					action = platformv1alpha1.AgentRevisionRuntimeActionDelete
				}
			}
			if agent.Spec.RuntimeState == platformv1alpha1.RuntimeStateRunning && action == "" && attached && target.TrafficWeight > 0 &&
				revision.Spec.ZeroTrafficAction != platformv1alpha1.AgentRevisionZeroTrafficActionDelete &&
				runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
				base := runtimeObject.DeepCopy()
				runtimeObject.Spec.DesiredState = platformv1alpha1.RuntimeStateRunning
				if err := r.Patch(ctx, runtimeObject, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
					return false, fmt.Errorf("start Runtime %q for active AgentRevision %q: %w", runtimeObject.Name, revision.Name, err)
				}
				return true, nil
			}
			if agent.Spec.RuntimeState == platformv1alpha1.RuntimeStateRunning && action == "" && attached && target.TrafficWeight == 0 && target.Replicas > 0 &&
				revision.Spec.ZeroTrafficAction != platformv1alpha1.AgentRevisionZeroTrafficActionDelete &&
				runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
				base := runtimeObject.DeepCopy()
				runtimeObject.Spec.DesiredState = platformv1alpha1.RuntimeStateRunning
				if err := r.Patch(ctx, runtimeObject, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
					return false, fmt.Errorf("prewarm Runtime %q for AgentRevision %q: %w", runtimeObject.Name, revision.Name, err)
				}
				return true, nil
			}
			switch action {
			case platformv1alpha1.AgentRevisionRuntimeActionDelete:
				if err := r.Delete(ctx, runtimeObject); err != nil && !apierrors.IsNotFound(err) {
					return false, fmt.Errorf("delete Runtime %q for AgentRevision %q: %w", runtimeObject.Name, revision.Name, err)
				}
				logf.FromContext(ctx).Info("Applied AgentRevision Runtime delete intent",
					"agent", agent.Name, "revision", revision.Name, "runtime", runtimeObject.Name)
				return true, nil
			case platformv1alpha1.AgentRevisionRuntimeActionStop:
				if runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped {
					base := runtimeObject.DeepCopy()
					runtimeObject.Spec.DesiredState = platformv1alpha1.RuntimeStateStopped
					if err := r.Patch(ctx, runtimeObject, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
						return false, fmt.Errorf("stop Runtime %q for AgentRevision %q: %w", runtimeObject.Name, revision.Name, err)
					}
					return true, nil
				}
			}
		}
	}
	return false, nil
}

func (r *AgentReconciler) ensureSharedRuntimeReplicas(
	ctx context.Context,
	agent *platformv1alpha1.Agent,
	runtimes []platformv1alpha1.AgentRuntime,
) (bool, error) {
	allocationMode := agent.Spec.RuntimeAllocationMode
	if allocationMode == "" {
		allocationMode = platformv1alpha1.AgentRuntimeAllocationShared
	}
	if allocationMode != platformv1alpha1.AgentRuntimeAllocationShared {
		return false, nil
	}
	available := map[string][]*platformv1alpha1.AgentRuntime{}
	blockedRevisions := map[string]bool{}
	for i := range agent.Spec.Revisions {
		target := &agent.Spec.Revisions[i]
		revision := &platformv1alpha1.AgentRevision{}
		if err := r.Get(ctx, types.NamespacedName{Name: target.RevisionRef}, revision); err != nil {
			return false, fmt.Errorf("get AgentRevision %q for replica convergence: %w", target.RevisionRef, err)
		}
		if target.TrafficWeight == 0 && (revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionStop ||
			revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionDelete) {
			blockedRevisions[target.RevisionRef] = true
		}
	}
	for i := range runtimes {
		current := &runtimes[i]
		if !current.DeletionTimestamp.IsZero() || !poolAllocatedRuntime(current) {
			continue
		}
		if r.RouteStore != nil {
			_, claimed, err := r.RouteStore.GetRuntimeRoute(ctx, current.Name)
			if err != nil {
				return false, fmt.Errorf("check Runtime %q Route claim: %w", current.Name, err)
			}
			if claimed {
				continue
			}
		}
		available[current.Spec.RevisionRef] = append(available[current.Spec.RevisionRef], current)
	}
	targets := make(map[string]int32, len(agent.Spec.Revisions))
	for i := range agent.Spec.Revisions {
		targets[agent.Spec.Revisions[i].RevisionRef] = agent.Spec.Revisions[i].Replicas
	}
	for revisionID, current := range available {
		if blockedRevisions[revisionID] {
			continue
		}
		if int32(len(current)) <= targets[revisionID] {
			continue
		}
		slices.SortFunc(current, func(left, right *platformv1alpha1.AgentRuntime) int {
			return strings.Compare(right.Name, left.Name)
		})
		if err := r.Delete(ctx, current[0]); err != nil {
			return false, fmt.Errorf("delete excess shared AgentRuntime %q: %w", current[0].Name, err)
		}
		logf.FromContext(ctx).Info("Deleted excess shared AgentRuntime replica",
			"agent", agent.Name, "revision", revisionID, "runtime", current[0].Name)
		return true, nil
	}
	restoreProvisioning := agent.Status.LifecycleStatus == platformv1alpha1.AgentLifecycleRestoring
	inactiveProvisioning := agent.Spec.ServingState == platformv1alpha1.ServingStateInactive
	if agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning ||
		(agent.Spec.ServingState != platformv1alpha1.ServingStateOnline &&
			!restoreProvisioning && !inactiveProvisioning) {
		return false, nil
	}
	for i := range agent.Spec.Revisions {
		target := &agent.Spec.Revisions[i]
		if blockedRevisions[target.RevisionRef] {
			continue
		}
		if int32(len(available[target.RevisionRef])) >= target.Replicas {
			continue
		}
		runtimeID, err := identity.NewRuntimeID()
		if err != nil {
			return false, err
		}
		object := &platformv1alpha1.AgentRuntime{
			ObjectMeta: metav1.ObjectMeta{
				Name: runtimeID,
				Labels: map[string]string{
					agentLabel: agent.Name, revisionLabel: target.RevisionRef,
				},
			},
			Spec: platformv1alpha1.AgentRuntimeSpec{
				AllocationMode: platformv1alpha1.RuntimeAllocationPool,
				AgentRef:       agent.Name, RevisionRef: target.RevisionRef,
				WorkerPoolRef:   agent.Spec.WorkerPoolRef,
				PlacementPolicy: agent.Spec.PlacementPolicy,
				DesiredState:    platformv1alpha1.RuntimeStateRunning,
			},
		}
		if err := r.Create(ctx, object); err != nil {
			return false, fmt.Errorf("create shared AgentRuntime %q: %w", runtimeID, err)
		}
		logf.FromContext(ctx).Info("Created shared AgentRuntime replica",
			"agent", agent.Name, "revision", target.RevisionRef, "runtime", runtimeID)
		return true, nil
	}
	return false, nil
}

func (r *AgentReconciler) convergeExplicitAgentRuntimeOperation(
	ctx context.Context,
	agent *platformv1alpha1.Agent,
	runtimes []platformv1alpha1.AgentRuntime,
) (bool, error) {
	if agent.Annotations == nil {
		return false, nil
	}
	operationID := agent.Annotations[operationIDAnnotation]
	targetState := agent.Annotations[operationTargetStateAnnotation]
	if operationID == "" ||
		targetState != string(agent.Spec.RuntimeState) ||
		agent.Annotations[operationResultAnnotation] != "Accepted" {
		return false, nil
	}
	slices.SortFunc(runtimes, func(left, right platformv1alpha1.AgentRuntime) int {
		if left.Name < right.Name {
			return -1
		}
		if left.Name > right.Name {
			return 1
		}
		return 0
	})
	allConverged := true
	superseded := false
	for i := range runtimes {
		current := &runtimes[i]
		if !current.DeletionTimestamp.IsZero() {
			continue
		}
		operationApplied := current.Annotations != nil &&
			current.Annotations[batchOperationAnnotation] == operationID
		if !operationApplied {
			latest := &platformv1alpha1.AgentRuntime{}
			if err := r.Get(ctx, types.NamespacedName{Name: current.Name}, latest); err != nil {
				return false, client.IgnoreNotFound(err)
			}
			base := latest.DeepCopy()
			previousState := latest.Spec.DesiredState
			latest.Spec.DesiredState = agent.Spec.RuntimeState
			if latest.Annotations == nil {
				latest.Annotations = map[string]string{}
			}
			latest.Annotations[batchStateAnnotation] = string(agent.Spec.RuntimeState)
			annotateAgentRuntimeStateOperation(
				agent, latest, previousState, agent.Spec.RuntimeState,
			)
			if err := r.Patch(ctx, latest, client.MergeFrom(base)); err != nil {
				return false, err
			}
			return true, nil
		}
		if current.Spec.DesiredState != agent.Spec.RuntimeState {
			superseded = true
			continue
		}
		switch agent.Spec.RuntimeState {
		case platformv1alpha1.RuntimeStateRunning:
			allConverged = allConverged &&
				current.Status.Phase == platformv1alpha1.AgentRuntimePhaseRunning
		case platformv1alpha1.RuntimeStateStopped:
			allConverged = allConverged &&
				current.Status.Phase == platformv1alpha1.AgentRuntimePhaseStopped
		}
	}
	result := ""
	switch {
	case superseded:
		result = "Superseded"
	case allConverged:
		result = "Succeeded"
	default:
		return false, nil
	}
	if agent.Annotations[operationResultAnnotation] == result {
		return false, nil
	}
	latest := &platformv1alpha1.Agent{}
	if err := r.Get(ctx, types.NamespacedName{Name: agent.Name}, latest); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if latest.Annotations[operationIDAnnotation] != operationID {
		return false, nil
	}
	base := latest.DeepCopy()
	latest.Annotations[operationResultAnnotation] = result
	latest.Annotations[operationCompletedAtAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
	if err := r.Patch(ctx, latest, client.MergeFrom(base)); err != nil {
		return false, err
	}
	return true, nil
}

func annotateAgentRuntimeStateOperation(
	agent *platformv1alpha1.Agent,
	runtimeObject *platformv1alpha1.AgentRuntime,
	previousState, targetState platformv1alpha1.RuntimeState,
) {
	if runtimeObject.Annotations == nil {
		runtimeObject.Annotations = map[string]string{}
	}
	operationID := ""
	if agent.Annotations != nil &&
		agent.Annotations[operationTargetStateAnnotation] == string(targetState) {
		operationID = agent.Annotations[operationIDAnnotation]
		for _, key := range []string{
			operationIDAnnotation,
			operationActorAnnotation,
			operationPreviousStateAnnotation,
			operationTargetStateAnnotation,
			operationResultAnnotation,
			operationRequestedAtAnnotation,
			operationCompletedAtAnnotation,
			operationIdempotencyKeyAnnotation,
		} {
			if value := agent.Annotations[key]; value != "" {
				runtimeObject.Annotations[key] = value
			} else {
				delete(runtimeObject.Annotations, key)
			}
		}
	}
	if operationID == "" {
		operationID = "agent-rv-" + agent.ResourceVersion
		runtimeObject.Annotations[operationIDAnnotation] = operationID
		runtimeObject.Annotations[operationActorAnnotation] = "kubernetes-api"
		runtimeObject.Annotations[operationPreviousStateAnnotation] = string(previousState)
		runtimeObject.Annotations[operationTargetStateAnnotation] = string(targetState)
		runtimeObject.Annotations[operationResultAnnotation] = "Accepted"
		runtimeObject.Annotations[operationRequestedAtAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
		delete(runtimeObject.Annotations, operationCompletedAtAnnotation)
		delete(runtimeObject.Annotations, operationIdempotencyKeyAnnotation)
	}
	runtimeObject.Annotations[batchOperationAnnotation] = operationID
}

func poolAllocatedRuntime(runtimeObject *platformv1alpha1.AgentRuntime) bool {
	return runtimeObject.Spec.AllocationMode == "" || runtimeObject.Spec.AllocationMode == platformv1alpha1.RuntimeAllocationPool
}

func (r *AgentReconciler) agentRuntimes(ctx context.Context, name string) ([]platformv1alpha1.AgentRuntime, error) {
	list := &platformv1alpha1.AgentRuntimeList{}
	if err := r.List(ctx, list); err != nil {
		return nil, fmt.Errorf("list AgentRuntimes: %w", err)
	}
	result := make([]platformv1alpha1.AgentRuntime, 0, len(list.Items))
	for i := range list.Items {
		if list.Items[i].Spec.AgentRef == name {
			result = append(result, list.Items[i])
		}
	}
	return result, nil
}

func (r *AgentReconciler) updateAgentStatus(ctx context.Context, name string, runtimes []platformv1alpha1.AgentRuntime, reason, message string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.Agent{}
		if err := r.getLatestAgent(ctx, name, latest); err != nil {
			return err
		}
		activeSet := map[string]struct{}{}
		ready := int32(0)
		poolReplicas := int32(0)
		readyPoolReplicas := int32(0)
		for i := range runtimes {
			if !runtimes[i].DeletionTimestamp.IsZero() {
				continue
			}
			activeSet[runtimes[i].Spec.RevisionRef] = struct{}{}
			if runtimes[i].Status.Phase == platformv1alpha1.AgentRuntimePhaseRunning {
				ready++
			}
			if poolAllocatedRuntime(&runtimes[i]) {
				poolReplicas++
				if runtimes[i].Status.Phase == platformv1alpha1.AgentRuntimePhaseRunning {
					readyPoolReplicas++
				}
			}
		}
		active := make([]string, 0, len(activeSet))
		for revision := range activeSet {
			active = append(active, revision)
		}
		slices.Sort(active)
		conditionReason := reason
		conditionMessage := message
		conditionStatus := metav1.ConditionFalse
		if reason == "RuntimeInventoryObserved" {
			conditionStatus = metav1.ConditionTrue
		} else if reason == "RuntimeReplicasReady" { // 智能体revision的状态是Ready
			switch {
			case latest.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning:
				conditionReason = "AgentRuntimeStateNotRunning"
				conditionMessage = "Agent Runtime state is not Running"
			case poolReplicas == 0:
				conditionReason = "NoRuntimeReplicas"
				conditionMessage = "Agent has no Runtime replicas"
			case readyPoolReplicas != poolReplicas:
				conditionReason = "RuntimeReplicasNotReady"
				conditionMessage = "One or more Runtime replicas are not Running"
			default:
				conditionStatus = metav1.ConditionTrue
			}
		}
		latest.Status.ObservedGeneration = latest.Generation
		// 如果 LifecycleStatus 为空，则根据 ServingState 设置 LifecycleStatus
		if latest.Status.LifecycleStatus == "" {
			switch latest.Spec.ServingState {
			case platformv1alpha1.ServingStateOnline:
				latest.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleOnline
			case platformv1alpha1.ServingStateInactive:
				latest.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleInactive
			default:
				latest.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleOffline
			}
		}

		// Repair an interrupted cutover only after the Registry route was confirmed.
		if canRepairAgentLifecycleOnline(latest, runtimes) {
			latest.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleOnline
		}
		latest.Status.ActiveRevisions = active
		latest.Status.ReadyReplicas = ready

		// 更新 Agent 的 Ready 条件
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{Type: agentConditionReady, Status: conditionStatus, ObservedGeneration: latest.Generation, Reason: conditionReason, Message: conditionMessage})
		// 将更新后的 Agent 对象的状态字段写回 Kubernetes API
		return r.Status().Update(ctx, latest)
	})
}

func canRepairAgentLifecycleOnline(agent *platformv1alpha1.Agent, runtimes []platformv1alpha1.AgentRuntime) bool {
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOnline ||
		agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning ||
		agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleInactive ||
		agent.Annotations["platform.mbox.local/lifecycle-operation-id"] != "" {
		return false
	}

	readyPoolByRevision := make(map[string]int32)
	for i := range runtimes {
		runtimeObject := &runtimes[i]
		if runtimeObject.DeletionTimestamp.IsZero() &&
			poolAllocatedRuntime(runtimeObject) &&
			runtimeObject.Spec.DesiredState == platformv1alpha1.RuntimeStateRunning &&
			runtimeObject.Status.Phase == platformv1alpha1.AgentRuntimePhaseRunning &&
			runtimeObject.Status.AcceptingRequests {
			readyPoolByRevision[runtimeObject.Spec.RevisionRef]++
		}
	}

	var totalWeight int64
	activeTargets := 0
	allocationMode := agent.Spec.RuntimeAllocationMode
	if allocationMode == "" {
		allocationMode = platformv1alpha1.AgentRuntimeAllocationShared
	}
	for i := range agent.Spec.Revisions {
		target := &agent.Spec.Revisions[i]
		totalWeight += int64(target.TrafficWeight)
		if target.TrafficWeight == 0 {
			continue
		}
		activeTargets++
		if target.Replicas > 0 && readyPoolByRevision[target.RevisionRef] < target.Replicas {
			return false
		}
		// Shared Agents can only serve traffic through warm Pool Runtimes.
		// Exclusive Agents may provision Route Runtimes on demand when replicas is zero.
		if allocationMode == platformv1alpha1.AgentRuntimeAllocationShared && target.Replicas == 0 {
			return false
		}
	}
	return totalWeight == 100 && activeTargets > 0
}

func (r *AgentReconciler) reconcileAgentDelete(ctx context.Context, agent *platformv1alpha1.Agent) (ctrl.Result, error) {
	if !slices.Contains(agent.Finalizers, agentFinalizer) {
		return ctrl.Result{}, nil
	}
	offline := agent.DeepCopy()
	offline.Spec.ServingState = platformv1alpha1.ServingStateOffline
	if err := r.syncAgentRegistryAllowMissing(ctx, offline, true); err != nil {
		return ctrl.Result{}, fmt.Errorf("mark deleting Agent offline in Registry: %w", err)
	}
	runtimes, err := r.agentRuntimes(ctx, agent.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	if len(runtimes) > 0 {
		logf.FromContext(ctx).Info("Blocked Agent deletion while AgentRuntimes remain",
			"agent", agent.Name, "runtimeCount", len(runtimes))
		return ctrl.Result{RequeueAfter: r.agentRequeueDuration()}, nil
	}
	revisions := &platformv1alpha1.AgentRevisionList{}
	if err := r.List(ctx, revisions); err != nil {
		return ctrl.Result{}, err
	}
	remaining := 0
	for i := range revisions.Items {
		if revisions.Items[i].Spec.AgentRef != agent.Name {
			continue
		}
		remaining++
	}
	if remaining > 0 {
		logf.FromContext(ctx).Info("Blocked Agent deletion while AgentRevisions remain",
			"agent", agent.Name, "revisionCount", remaining)
		return ctrl.Result{RequeueAfter: r.agentRequeueDuration()}, nil
	}
	store := r.Registry
	if store == nil {
		store = registry.NoopStore{}
	}
	if err := store.RemoveAgent(ctx, agent.Name); err != nil {
		return ctrl.Result{}, fmt.Errorf("remove Agent from Registry: %w", err)
	}
	latest := &platformv1alpha1.Agent{}
	if err := r.Get(ctx, types.NamespacedName{Name: agent.Name}, latest); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	base := latest.DeepCopy()
	latest.Finalizers = removeString(latest.Finalizers, agentFinalizer)
	return ctrl.Result{}, r.Patch(ctx, latest, client.MergeFrom(base))
}

func (r *AgentReconciler) agentRequeueDuration() time.Duration {
	if r.RequeueAfter > 0 {
		return r.RequeueAfter
	}
	return defaultRuntimeRequeue
}

// SetupWithManager sets up the controller with Runtime and Revision watches.
// 将 AgentReconciler 注册到 Manager，并让它开始监听 Agent 资源。
func (r *AgentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&platformv1alpha1.Agent{}).
		Watches(&platformv1alpha1.AgentRuntime{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, object client.Object) []reconcile.Request {
			runtimeObject, ok := object.(*platformv1alpha1.AgentRuntime)
			if !ok || runtimeObject.Spec.AgentRef == "" {
				return nil
			}
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: runtimeObject.Spec.AgentRef}}}
		})).
		Watches(&platformv1alpha1.AgentRevision{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, object client.Object) []reconcile.Request {
			revision, ok := object.(*platformv1alpha1.AgentRevision)
			if !ok || revision.Spec.AgentRef == "" {
				return nil
			}
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: revision.Spec.AgentRef}}}
		})).Named("agent").Complete(r)
}
