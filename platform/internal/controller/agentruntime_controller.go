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
	"errors"
	"fmt"
	"github.com/cliffordll/magicbox/platform/internal/cleanupresult"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/manager"
	"github.com/cliffordll/magicbox/platform/internal/registry"
	"github.com/cliffordll/magicbox/platform/internal/workernginx"
)

const (
	agentRuntimeFinalizer = cleanupresult.RuntimeFinalizer
	cleanupAttemptsKey    = "platform.mbox.local/runtime-cleanup-attempts"
	operationActorKey     = "platform.mbox.local/operation-actor"
	conditionReady        = "Ready"
	defaultRuntimeRequeue = 2 * time.Second
	defaultCleanupTimeout = 2 * time.Minute
	defaultCleanupRetry   = 5 * time.Second
	maxCleanupRetry       = 5 * time.Minute
	runtimeStoppedMessage = "Runtime is stopped"
	runtimeStoppedReason  = "RuntimeStopped"
)

// RuntimeRegistry publishes routable facts and coordinates per-Runtime request draining.
type RuntimeRegistry interface {
	registry.RuntimeStore
	registry.RuntimeDrainStore
}

type noopRuntimeRegistry = registry.NoopStore

// AgentRuntimeReconciler reconciles an AgentRuntime object.
type AgentRuntimeReconciler struct {
	client.Client
	APIReader         client.Reader
	Scheme            *runtime.Scheme
	Manager           manager.RuntimeClient
	ManagerFactory    ManagerClientFactory
	Registry          RuntimeRegistry
	RouteLifecycle    registry.RouteLifecycleStore
	ManagerEndpoint   string
	DataEndpoint      string
	WorkloadNamespace string
	RequeueAfter      time.Duration
	CleanupTimeout    time.Duration
	Now               func() time.Time
	Recorder          record.EventRecorder
	schedulingMu      sync.Mutex
}

// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentruntimes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentruntimes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentruntimes/finalizers,verbs=update
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentrevisions,verbs=get;list;watch
// +kubebuilder:rbac:groups=platform.mbox.local,resources=workerpools,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile converges one stable Platform Runtime identity onto the bootstrap Worker.
// agentRuntimeReconciler 的调谐入口
func (r *AgentRuntimeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	runtimeObject := &platformv1alpha1.AgentRuntime{}
	// 查询 AgentRuntime 对象，如果不存在则忽略错误
	if err := r.Get(ctx, req.NamespacedName, runtimeObject); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// 如果 AgentRuntime 对象被标记为删除，则调用 reconcileDelete 方法处理删除逻辑
	if runtimeObject.Annotations[orphanBindingAnnotation] != "" {
		// 如果 AgentRuntime 对象有孤立绑定注解，则尝试恢复孤立绑定
		if err := r.restoreOrphanBinding(ctx, runtimeObject); err != nil {
			return ctrl.Result{}, err
		}
		if runtimeObject.DeletionTimestamp.IsZero() {
			if runtimeObject.Labels[cleanupresult.OfflineOwnerLabel] != "" {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{RequeueAfter: r.requeueDuration()}, client.IgnoreNotFound(r.Delete(ctx, runtimeObject))
		}
	}
	if !runtimeObject.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, runtimeObject)
	}
	if !slices.Contains(runtimeObject.Finalizers, agentRuntimeFinalizer) {
		base := runtimeObject.DeepCopy()
		runtimeObject.Finalizers = append(runtimeObject.Finalizers, agentRuntimeFinalizer)
		if err := r.Patch(ctx, runtimeObject, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, err
		}
		logf.FromContext(ctx).Info("Added AgentRuntime finalizer", "name", runtimeObject.Name)
		return ctrl.Result{RequeueAfter: time.Nanosecond}, nil
	}
	if changed, err := r.refreshWorkerAddress(ctx, runtimeObject); err != nil || changed {
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, err
	}
	if runtimeObject.Spec.DesiredState == platformv1alpha1.RuntimeStateRunning && r.ManagerFactory != nil {
		bound, result, err := r.ensureRuntimePlacement(ctx, runtimeObject)
		if err != nil || !bound {
			return result, err
		}
		if err := r.Get(ctx, req.NamespacedName, runtimeObject); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	if r.ManagerFactory == nil && r.Manager == nil {
		return ctrl.Result{}, r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhasePending, reason: "ManagerNotConfigured",
			message: "Worker scheduling and single Worker Manager endpoint are not configured", hasError: true,
		})
	}

	switch runtimeObject.Spec.DesiredState {
	case platformv1alpha1.RuntimeStateRunning:
		return r.reconcileRunning(ctx, runtimeObject)
	case platformv1alpha1.RuntimeStateStopped:
		return r.reconcileStopped(ctx, runtimeObject)
	case platformv1alpha1.RuntimeStatePaused:
		return ctrl.Result{}, r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhaseFailed, reason: "UnsupportedDesiredState",
			message: "The Manager M0 contract does not support pausing a Runtime", hasError: true,
		})
	default:
		return ctrl.Result{}, r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhaseFailed, reason: "InvalidDesiredState",
			message: fmt.Sprintf("Unsupported desired state %q", runtimeObject.Spec.DesiredState), hasError: true,
		})
	}
}

// 内部函数
func (r *AgentRuntimeReconciler) reconcileRunning(ctx context.Context, runtimeObject *platformv1alpha1.AgentRuntime) (ctrl.Result, error) {
	revision := &platformv1alpha1.AgentRevision{}
	if err := r.Get(ctx, types.NamespacedName{Name: runtimeObject.Spec.RevisionRef}, revision); err != nil {
		message := fmt.Sprintf("Could not get AgentRevision %q: %v", runtimeObject.Spec.RevisionRef, err)
		if statusErr := r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhasePending, reason: "RevisionUnavailable", message: message, hasError: true,
		}); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
		}
		return ctrl.Result{}, err
	}
	if revision.Spec.AgentRef != runtimeObject.Spec.AgentRef {
		return ctrl.Result{}, r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhaseFailed, reason: "RevisionAgentMismatch",
			message: fmt.Sprintf("AgentRevision %q belongs to Agent %q", revision.Name, revision.Spec.AgentRef), hasError: true,
		})
	}
	managerClient, err := r.managerFor(runtimeObject)
	if err != nil {
		return r.handleManagerError(ctx, runtimeObject.Name, err)
	}
	observed, err := managerClient.GetRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
	switch {
	case manager.IsStatus(err, http.StatusNotFound):
		observed, err = managerClient.CreateRuntime(ctx, runtimeObject.Spec.AgentRef, manager.CreateRuntimeRequest{
			RuntimeID: runtimeObject.Name, RuntimeSpec: revision.Spec.RuntimeSpecRef,
			Parameters: cloneRuntimeParameters(revision.Spec.Parameters),
		})
	case err != nil:
		return r.handleManagerError(ctx, runtimeObject.Name, err)
	case observed.State == manager.RuntimeFailed:
		// A failed Manager Runtime cannot be started directly. Stop first to
		// clear the failed process state while preserving the Runtime Home, then
		// retry the same persistent Runtime ID.
		observed, err = managerClient.StopRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
		if err == nil && observed.State == manager.RuntimeStopped {
			observed, err = managerClient.StartRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
		}
	case observed.State == manager.RuntimeInterrupted:
		observed, err = managerClient.StopRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
		if err == nil && observed.State == manager.RuntimeStopped {
			observed, err = managerClient.StartRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
		}
	case observed.State == manager.RuntimeStopped:
		observed, err = managerClient.StartRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
	}
	if err != nil {
		return r.handleManagerError(ctx, runtimeObject.Name, err)
	}
	if err := r.setStatus(ctx, runtimeObject.Name, statusFromManager(observed)); err != nil {
		return ctrl.Result{}, err
	}
	if isTransitionalManagerPhase(observed.State) {
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	if observed.State == manager.RuntimeRunning {
		if err := r.markStateOperationResult(ctx, runtimeObject.Name, "Succeeded"); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.refreshRuntimeActivity(ctx, runtimeObject.Name); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	return ctrl.Result{}, nil
}

// refreshWorkerAddress withdraws stale data-plane routes before changing either
// endpoint. Keep the binding and Runtime identity: normal reconciliation probes
// the new Manager and recovers missing/interrupted processes before republishing.
// Run this before stop too. Deletion already resolves the current Pod IP itself.
// 内部函数
func (r *AgentRuntimeReconciler) refreshWorkerAddress(ctx context.Context, obj *platformv1alpha1.AgentRuntime) (bool, error) {
	if r.ManagerFactory == nil || obj.Status.WorkerPodUID == "" {
		return false, nil
	}
	pod := &corev1.Pod{}
	key := types.NamespacedName{Namespace: r.workloadNamespace(), Name: obj.Status.WorkerPodName}
	if err := r.placementReader().Get(ctx, key, pod); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if pod.UID != obj.Status.WorkerPodUID || pod.Status.PodIP == obj.Status.WorkerPodIP {
		return false, nil
	}
	store := r.Registry
	if store == nil {
		store = noopRuntimeRegistry{}
	}
	if err := store.RemoveRuntime(ctx, obj.Spec.AgentRef, obj.Name); err != nil {
		return true, fmt.Errorf("withdraw Runtime before Worker address change: %w", err)
	}
	if pod.Status.PodIP == "" {
		return true, r.setStatus(ctx, obj.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhasePending, reason: "WorkerAddressUnavailable",
			message: "Bound Worker Pod has no IP address", hasError: true,
		})
	}
	dataURL, err := workernginx.RuntimeAPIURL(workerEndpoint(pod.Status.PodIP, 8090), obj.Spec.AgentRef, obj.Name, "/api")
	if err != nil {
		return true, err
	}
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.AgentRuntime{}
		if err := r.placementReader().Get(ctx, types.NamespacedName{Name: obj.Name}, latest); err != nil {
			return err
		}
		if latest.Status.WorkerPodUID != pod.UID || latest.Status.WorkerPodName != pod.Name {
			return nil
		}
		latest.Status.WorkerPodIP = pod.Status.PodIP
		latest.Status.ManagerEndpoint = workerEndpoint(pod.Status.PodIP, 8080)
		latest.Status.DataEndpoint = dataURL.String()
		latest.Status.Phase = platformv1alpha1.AgentRuntimePhasePending
		latest.Status.AcceptingRequests = false
		latest.Status.ActiveRequests = 0
		latest.Status.LastError = "Worker IP changed; Runtime requires verification"
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type: conditionReady, Status: metav1.ConditionFalse, ObservedGeneration: latest.Generation,
			Reason: "WorkerAddressChanged", Message: latest.Status.LastError,
		})
		return r.Status().Update(ctx, latest)
	})
	return true, err
}

func cloneRuntimeParameters(source map[string]string) map[string]string {
	if source == nil {
		return nil
	}
	result := make(map[string]string, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func (r *AgentRuntimeReconciler) reconcileStopped(ctx context.Context, runtimeObject *platformv1alpha1.AgentRuntime) (ctrl.Result, error) {
	// Stopped is a stable terminal state for an explicit stop. Re-entering the
	// drain path on every status-triggered reconcile would overwrite Stopped
	// with Draining even though neither the desired state nor the Manager
	// process changed.
	if runtimeObject.Status.Phase == platformv1alpha1.AgentRuntimePhaseStopped &&
		runtimeObject.Status.ObservedGeneration == runtimeObject.Generation {
		if err := r.markStateOperationResult(ctx, runtimeObject.Name, "Succeeded"); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}
	drained, err := r.ensureRuntimeDrained(ctx, runtimeObject)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !drained {
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	managerClient, err := r.managerFor(runtimeObject)
	if err != nil {
		if runtimeObject.Status.WorkerPodUID == "" && r.ManagerFactory != nil {
			if lifecycleErr := r.finishStoppedLifecycle(ctx, runtimeObject, nil); lifecycleErr != nil {
				return ctrl.Result{}, lifecycleErr
			}
			if resultErr := r.markStateOperationResult(ctx, runtimeObject.Name, "Succeeded"); resultErr != nil {
				return ctrl.Result{}, resultErr
			}
			return ctrl.Result{}, r.setStatus(ctx, runtimeObject.Name, statusUpdate{
				phase: platformv1alpha1.AgentRuntimePhaseStopped, reason: runtimeStoppedReason, message: runtimeStoppedMessage,
			})
		}
		return r.handleManagerError(ctx, runtimeObject.Name, err)
	}
	observed, err := managerClient.StopRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
	if manager.IsStatus(err, http.StatusNotFound) {
		if lifecycleErr := r.finishStoppedLifecycle(ctx, runtimeObject, nil); lifecycleErr != nil {
			return ctrl.Result{}, lifecycleErr
		}
		if resultErr := r.markStateOperationResult(ctx, runtimeObject.Name, "Succeeded"); resultErr != nil {
			return ctrl.Result{}, resultErr
		}
		return ctrl.Result{}, r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase:  platformv1alpha1.AgentRuntimePhaseStopped,
			reason: runtimeStoppedReason, message: runtimeStoppedMessage,
		})
	}
	if err != nil {
		return r.handleManagerError(ctx, runtimeObject.Name, err)
	}
	if err := r.setStatus(ctx, runtimeObject.Name, statusFromManager(observed)); err != nil {
		return ctrl.Result{}, err
	}
	if observed.State == manager.RuntimeStopping {
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	if err := r.finishStoppedLifecycle(ctx, runtimeObject, managerClient); err != nil {
		return r.handleManagerError(ctx, runtimeObject.Name, err)
	}
	if err := r.markStateOperationResult(ctx, runtimeObject.Name, "Succeeded"); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *AgentRuntimeReconciler) markStateOperationResult(
	ctx context.Context,
	name, result string,
) error {
	latest := &platformv1alpha1.AgentRuntime{}
	if err := r.Get(ctx, types.NamespacedName{Name: name}, latest); err != nil {
		return client.IgnoreNotFound(err)
	}
	if latest.Annotations == nil ||
		latest.Annotations[operationIDAnnotation] == "" ||
		latest.Annotations[operationTargetStateAnnotation] != string(latest.Spec.DesiredState) ||
		latest.Annotations[operationResultAnnotation] == result ||
		latest.Annotations[operationResultAnnotation] == "NoChange" {
		return nil
	}
	base := latest.DeepCopy()
	latest.Annotations[operationResultAnnotation] = result
	latest.Annotations[operationCompletedAtAnnotation] = r.now().UTC().Format(time.RFC3339Nano)
	return r.Patch(ctx, latest, client.MergeFrom(base))
}

func (r *AgentRuntimeReconciler) finishStoppedLifecycle(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
	managerClient manager.RuntimeClient,
) error {
	releaseRoute := runtimeObject.Annotations[routeReleaseAnnotation]
	dormantRoute := runtimeObject.Annotations[routeDormantAnnotation]
	if releaseRoute == "" && dormantRoute == "" {
		return nil
	}
	if releaseRoute != "" && managerClient != nil {
		if _, err := managerClient.ResetRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name); err != nil &&
			!manager.IsStatus(err, http.StatusNotFound) {
			return fmt.Errorf("reset released Runtime: %w", err)
		}
	}
	latest := &platformv1alpha1.AgentRuntime{}
	if err := r.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
		return client.IgnoreNotFound(err)
	}
	base := latest.DeepCopy()
	delete(latest.Annotations, routeDormantAnnotation)
	delete(latest.Annotations, routeReleaseAnnotation)
	if err := r.Patch(ctx, latest, client.MergeFrom(base)); err != nil {
		return err
	}
	if releaseRoute != "" {
		logf.FromContext(ctx).Info("Reset released AgentRuntime",
			"route", releaseRoute, "runtime", runtimeObject.Name)
	} else {
		logf.FromContext(ctx).Info("Stopped Dormant Route AgentRuntime",
			"route", dormantRoute, "runtime", runtimeObject.Name)
	}
	return nil
}

func (r *AgentRuntimeReconciler) reconcileDelete(ctx context.Context, runtimeObject *platformv1alpha1.AgentRuntime) (ctrl.Result, error) {
	if !slices.Contains(runtimeObject.Finalizers, agentRuntimeFinalizer) {
		return ctrl.Result{}, nil
	}
	// Read persisted retry state without the cache: status/Pod events and
	// controller restarts must not bypass the retry budget.
	latest := &platformv1alpha1.AgentRuntime{}
	if err := r.placementReader().Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	runtimeObject = latest
	if latest.Annotations[cleanupresult.ConfirmedAnnotation] == "true" {
		return r.finalizeRuntimeCleanup(ctx, latest, "RuntimeDeleted", "Resuming confirmed Runtime cleanup", corev1.EventTypeNormal)
	}
	if latest.Annotations["platform.mbox.local/cleanup-last-error"] != "" {
		if next := latest.Annotations["platform.mbox.local/cleanup-next-at"]; next != "" {
			if retryAt, err := time.Parse(time.RFC3339Nano, next); err == nil && r.now().Before(retryAt) {
				return ctrl.Result{RequeueAfter: retryAt.Sub(r.now())}, nil
			}
		}
	}

	if pending := latest.Annotations["platform.mbox.local/cleanup-result-pending"]; pending != "" {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		// Admission/registry writes may themselves have timed out. Confirm them
		// before removing the finalizer, including when the original Worker is gone.
		if r.RouteLifecycle != nil {
			if _, _, err := r.RouteLifecycle.ReleaseRuntimeRoute(ctx, runtimeObject.Name, runtimeObject.Annotations["platform.mbox.local/operation-actor"], r.now()); err != nil && !errors.Is(err, registry.ErrRouteReleased) {
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}
		}
		if r.Registry != nil {
			if err := r.Registry.RemoveRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name); err != nil {
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}
		}
		target, err := r.resolveCleanupTarget(ctx, runtimeObject)
		if err != nil {
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		if target.reason == "WorkerGone" || target.reason == "WorkerReplaced" {
			if err := r.markCleanupCapacityReleased(ctx, runtimeObject.Name); err != nil {
				return ctrl.Result{}, err
			}
			return r.finalizeRuntimeCleanup(ctx, runtimeObject, target.reason, target.message, corev1.EventTypeNormal)
		}
		if !target.delete {
			if target.reason != "RuntimeUnbound" {
				if err := r.markCleanupCapacityReleased(ctx, runtimeObject.Name); err != nil {
					return ctrl.Result{}, err
				}
				return r.retryOrFinalizeCleanup(ctx, runtimeObject, "WorkerCleanupUnconfirmed", fmt.Errorf("%s; file cleanup cannot be confirmed", target.message))
			}
			return r.finalizeRuntimeCleanup(ctx, runtimeObject, target.reason, target.message, corev1.EventTypeNormal)
		}
		observed, err := target.manager.GetRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
		if manager.IsStatus(err, http.StatusNotFound) {
			return r.finalizeRuntimeCleanup(ctx, runtimeObject, "RuntimeAlreadyDeleted", "Manager confirmed cleanup after timeout", corev1.EventTypeNormal)
		}
		if err != nil || observed.CleanupInProgress {
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		if observed.State == manager.RuntimeStopped {
			if err := r.markCleanupCapacityReleased(ctx, runtimeObject.Name); err != nil {
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}
		}
		if observed.State == manager.RuntimeStopped && runtimeObject.Annotations["platform.mbox.local/cleanup-step"] == "stop" {
			return r.deleteRuntimeFiles(ctx, runtimeObject, target.manager)
		}
		if observed.State == manager.RuntimeStopping || observed.State == manager.RuntimeStarting {
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		if runtimeObject.Annotations["platform.mbox.local/cleanup-step"] == "" {
			base := runtimeObject.DeepCopy()
			delete(runtimeObject.Annotations, "platform.mbox.local/cleanup-result-pending")
			delete(runtimeObject.Annotations, "platform.mbox.local/cleanup-started-at")
			return ctrl.Result{RequeueAfter: r.requeueDuration()}, r.Patch(ctx, runtimeObject, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
		}
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "ManagerCleanupIncomplete", fmt.Errorf("Manager task is no longer running but Runtime remains: %s; manual retry required", pending))
	}
	started := r.now()
	if value := latest.Annotations["platform.mbox.local/cleanup-started-at"]; value != "" {
		var err error
		started, err = time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return ctrl.Result{}, err
		}
	} else {
		base := latest.DeepCopy()
		if latest.Annotations == nil {
			latest.Annotations = map[string]string{}
		}
		latest.Annotations["platform.mbox.local/cleanup-started-at"] = started.UTC().Format(time.RFC3339Nano)
		if err := r.Patch(ctx, latest, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, err
		}
	}
	remaining := started.Add(r.cleanupTimeout()).Sub(r.now())
	if remaining <= 0 {
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "ManagerCleanupResultUnconfirmed", context.DeadlineExceeded)
	}
	ctx, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()
	// Deletion interrupts work; draining only withdraws admission.
	if runtimeObject.Annotations == nil {
		runtimeObject.Annotations = map[string]string{}
	}
	runtimeObject.Annotations["platform.mbox.local/termination-mode"] = "force"
	drained, err := r.ensureRuntimeDrained(ctx, runtimeObject)
	if err != nil {
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "RuntimeDrainFailed", err)
	}
	if !drained {
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	if r.RouteLifecycle != nil {
		actor := runtimeObject.Annotations[operationActorKey]
		if actor == "" {
			actor = "kubernetes-api"
		}
		if binding, released, err := r.RouteLifecycle.ReleaseRuntimeRoute(
			ctx, runtimeObject.Name, actor, r.now(),
		); err != nil && !errors.Is(err, registry.ErrRouteReleased) {
			return r.retryOrFinalizeCleanup(ctx, runtimeObject, "RouteReleaseFailed", err)
		} else if released {
			logf.FromContext(ctx).Info("Released Route before deleting AgentRuntime",
				"route", binding.RouteID, "runtime", runtimeObject.Name, "actor", actor)
		}
	}
	registryStore := r.Registry
	if registryStore == nil {
		registryStore = noopRuntimeRegistry{}
	}
	if err := registryStore.RemoveRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name); err != nil {
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "RegistryUnavailable", err)
	}
	target, err := r.resolveCleanupTarget(ctx, runtimeObject)
	if err != nil {
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "ManagerUnavailable", err)
	}
	if target.reason == "WorkerGone" || target.reason == "WorkerReplaced" {
		if err := r.markCleanupCapacityReleased(ctx, runtimeObject.Name); err != nil {
			return ctrl.Result{}, err
		}
		return r.finalizeRuntimeCleanup(ctx, runtimeObject, target.reason, target.message, corev1.EventTypeNormal)
	}
	if !target.delete {
		if target.reason != "RuntimeUnbound" {
			if err := r.markCleanupCapacityReleased(ctx, runtimeObject.Name); err != nil {
				return ctrl.Result{}, err
			}
			return r.retryOrFinalizeCleanup(ctx, runtimeObject, "WorkerCleanupUnconfirmed", fmt.Errorf("%s; file cleanup cannot be confirmed", target.message))
		}
		return r.finalizeRuntimeCleanup(ctx, runtimeObject, target.reason, target.message, corev1.EventTypeNormal)
	}
	observed, queryErr := target.manager.GetRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name)
	if queryErr != nil && !manager.IsStatus(queryErr, http.StatusNotFound) {
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "ManagerCleanupResultUnconfirmed", queryErr)
	}
	if manager.IsStatus(queryErr, http.StatusNotFound) {
		return r.finalizeRuntimeCleanup(ctx, runtimeObject, "RuntimeAlreadyDeleted", "Manager confirmed Runtime absence", corev1.EventTypeNormal)
	}
	if queryErr == nil && observed.CleanupInProgress {
		// Observe the previous Manager task; never start a concurrent cleanup.
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	if err := r.setStatus(ctx, runtimeObject.Name, statusUpdate{
		phase: platformv1alpha1.AgentRuntimePhaseStopping, reason: "RuntimeStopping",
		message: "Runtime requests drained; stopping Agent process",
	}); err != nil {
		return ctrl.Result{}, err
	}
	if observed.State != manager.RuntimeStopped {
		if err := r.persistCleanupStep(ctx, runtimeObject.Name, "stop"); err != nil {
			return ctrl.Result{}, err
		}
		if _, err := target.manager.StopRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name); err != nil && !manager.IsStatus(err, http.StatusNotFound) {
			return r.retryOrFinalizeCleanup(ctx, runtimeObject, "ManagerStopFailed", err)
		}
	}
	if err := r.markCleanupCapacityReleased(ctx, runtimeObject.Name); err != nil {
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "CapacityReleasePersistenceFailed", err)
	}
	return r.deleteRuntimeFiles(ctx, runtimeObject, target.manager)
}

func (r *AgentRuntimeReconciler) deleteRuntimeFiles(ctx context.Context, runtimeObject *platformv1alpha1.AgentRuntime, mc manager.RuntimeClient) (ctrl.Result, error) {
	if err := r.persistCleanupStep(ctx, runtimeObject.Name, "files"); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.setStatus(ctx, runtimeObject.Name, statusUpdate{
		phase: platformv1alpha1.AgentRuntimePhaseDeleting, reason: "RuntimeDeleting",
		message: "Runtime process stopped; deleting Runtime record and Home",
	}); err != nil {
		return ctrl.Result{}, err
	}
	if err := mc.DeleteRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name); err != nil {
		if manager.IsStatus(err, http.StatusNotFound) {
			return r.finalizeRuntimeCleanup(ctx, runtimeObject, "RuntimeAlreadyDeleted",
				"Manager no longer has the Runtime", corev1.EventTypeNormal)
		}
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "ManagerDeleteFailed", err)
	}
	if _, err := mc.GetRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name); !manager.IsStatus(err, http.StatusNotFound) {
		if err == nil {
			err = fmt.Errorf("Manager still reports Runtime after deletion")
		}
		return r.retryOrFinalizeCleanup(ctx, runtimeObject, "ManagerDeleteUnconfirmed", err)
	}
	return r.finalizeRuntimeCleanup(ctx, runtimeObject, "RuntimeDeleted",
		"Manager deleted the Runtime after explicit Platform deletion", corev1.EventTypeNormal)
}

func (r *AgentRuntimeReconciler) persistCleanupStep(ctx context.Context, name, step string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		obj := &platformv1alpha1.AgentRuntime{}
		if err := r.placementReader().Get(ctx, types.NamespacedName{Name: name}, obj); err != nil {
			return err
		}
		base := obj.DeepCopy()
		if obj.Annotations == nil {
			obj.Annotations = map[string]string{}
		}
		obj.Annotations["platform.mbox.local/cleanup-step"] = step
		obj.Annotations["platform.mbox.local/cleanup-result-pending"] = "Awaiting Manager " + step + " result"
		return r.Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
}

func (r *AgentRuntimeReconciler) markCleanupCapacityReleased(ctx context.Context, name string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		obj := &platformv1alpha1.AgentRuntime{}
		if err := r.placementReader().Get(ctx, types.NamespacedName{Name: name}, obj); err != nil {
			return err
		}
		base := obj.DeepCopy()
		if obj.Annotations == nil {
			obj.Annotations = map[string]string{}
		}
		obj.Annotations["platform.mbox.local/cleanup-capacity-released"] = "true"
		return r.Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
}

func (r *AgentRuntimeReconciler) ensureRuntimeDrained(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
) (bool, error) {
	registryStore := r.Registry
	if registryStore == nil {
		registryStore = noopRuntimeRegistry{}
	}
	activity, err := registryStore.BeginRuntimeDrain(
		ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name,
	)
	if err != nil {
		return false, fmt.Errorf("begin Runtime drain: %w", err)
	}
	now := metav1.NewTime(r.now().UTC())
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.AgentRuntime{}
		if err := r.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
			return err
		}
		message := fmt.Sprintf("Runtime stopped accepting new requests; %d active request(s) remain", activity.ActiveRequests)
		condition := meta.FindStatusCondition(latest.Status.Conditions, conditionReady)
		if latest.Status.Phase == platformv1alpha1.AgentRuntimePhaseDraining &&
			latest.Status.ActiveRequests == activity.ActiveRequests && !latest.Status.AcceptingRequests &&
			latest.Status.DrainStartedAt != nil && condition != nil &&
			condition.Reason == "RuntimeDraining" && condition.Message == message {
			return nil
		}
		latest.Status.Phase = platformv1alpha1.AgentRuntimePhaseDraining
		latest.Status.AcceptingRequests = false
		latest.Status.ActiveRequests = activity.ActiveRequests
		if latest.Status.DrainStartedAt == nil {
			latest.Status.DrainStartedAt = &now
		}
		latest.Status.ObservedGeneration = latest.Generation
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type: conditionReady, Status: metav1.ConditionFalse, ObservedGeneration: latest.Generation,
			Reason:  "RuntimeDraining",
			Message: message,
		})
		return r.Status().Update(ctx, latest)
	})
	if err != nil {
		return false, err
	}
	force := runtimeObject.Annotations != nil &&
		runtimeObject.Annotations["platform.mbox.local/termination-mode"] == "force"
	return force || activity.ActiveRequests == 0, nil
}

func (r *AgentRuntimeReconciler) refreshRuntimeActivity(ctx context.Context, name string) error {
	registryStore := r.Registry
	if registryStore == nil {
		registryStore = noopRuntimeRegistry{}
	}
	activity, err := registryStore.GetRuntimeActivity(ctx, name)
	if err != nil {
		return fmt.Errorf("get Runtime activity: %w", err)
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.AgentRuntime{}
		if err := r.Get(ctx, types.NamespacedName{Name: name}, latest); err != nil {
			return err
		}
		if latest.Status.AcceptingRequests == activity.Accepting &&
			latest.Status.ActiveRequests == activity.ActiveRequests &&
			(activity.Accepting == (latest.Status.DrainStartedAt == nil)) {
			return nil
		}
		latest.Status.AcceptingRequests = activity.Accepting
		latest.Status.ActiveRequests = activity.ActiveRequests
		if activity.Accepting {
			latest.Status.DrainStartedAt = nil
		}
		return r.Status().Update(ctx, latest)
	})
}

type runtimeCleanupTarget struct {
	manager manager.RuntimeClient
	delete  bool
	reason  string
	message string
}

func (r *AgentRuntimeReconciler) resolveCleanupTarget(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
) (runtimeCleanupTarget, error) {
	if r.ManagerFactory == nil {
		if r.Manager == nil {
			if runtimeObject.Status.WorkerPodUID == "" {
				return runtimeCleanupTarget{reason: "RuntimeUnbound", message: "Runtime has no Worker binding"}, nil
			}
			return runtimeCleanupTarget{}, fmt.Errorf("bootstrap Manager is not configured")
		}
		return runtimeCleanupTarget{manager: r.Manager, delete: true}, nil
	}
	if runtimeObject.Status.WorkerPodUID == "" {
		return runtimeCleanupTarget{reason: "RuntimeUnbound", message: "Runtime has no Worker binding"}, nil
	}
	if runtimeObject.Status.WorkerPodName == "" {
		return runtimeCleanupTarget{}, fmt.Errorf("Worker Pod name is missing for bound Runtime")
	}
	pod := &corev1.Pod{}
	key := types.NamespacedName{Namespace: r.workloadNamespace(), Name: runtimeObject.Status.WorkerPodName}
	if err := r.placementReader().Get(ctx, key, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return runtimeCleanupTarget{
				reason: "WorkerGone", message: "Bound Worker Pod no longer exists; Runtime process is gone",
			}, nil
		}
		return runtimeCleanupTarget{}, fmt.Errorf("get bound Worker Pod: %w", err)
	}
	if pod.UID != runtimeObject.Status.WorkerPodUID {
		return runtimeCleanupTarget{
			reason: "WorkerReplaced", message: "Bound Worker Pod UID was replaced; old Runtime process is gone",
		}, nil
	}
	if pod.Status.PodIP == "" {
		return runtimeCleanupTarget{}, fmt.Errorf("bound Worker Pod has no IP")
	}
	managerClient, err := r.ManagerFactory.ClientFor(workerEndpoint(pod.Status.PodIP, 8080))
	if err != nil {
		return runtimeCleanupTarget{}, fmt.Errorf("create Manager client for bound Worker Pod: %w", err)
	}
	return runtimeCleanupTarget{manager: managerClient, delete: true}, nil
}

func (r *AgentRuntimeReconciler) retryOrFinalizeCleanup(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
	reason string,
	cleanupErr error,
) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var networkError net.Error
	if errors.Is(cleanupErr, context.DeadlineExceeded) || errors.As(cleanupErr, &networkError) || manager.IsStatus(cleanupErr, http.StatusGatewayTimeout) {
		reason = "ManagerCleanupResultUnconfirmed"
		cleanupErr = fmt.Errorf("cleanup result is unconfirmed after timeout; inspect Manager on manual retry: %w", cleanupErr)
	}
	attempts := 0
	var delay time.Duration
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.AgentRuntime{}
		if err := r.placementReader().Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
			return err
		}
		attempts, _ = strconv.Atoi(latest.Annotations[cleanupAttemptsKey])
		attempts++
		base := latest.DeepCopy()
		if latest.Annotations == nil {
			latest.Annotations = map[string]string{}
		}
		latest.Annotations[cleanupAttemptsKey] = strconv.Itoa(attempts)
		latest.Annotations["platform.mbox.local/cleanup-last-error"] = fmt.Sprintf("%s: %.1500s", reason, cleanupErr.Error())
		if reason == "ManagerCleanupResultUnconfirmed" {
			latest.Annotations["platform.mbox.local/cleanup-result-pending"] = latest.Annotations["platform.mbox.local/cleanup-last-error"]
			delete(latest.Annotations, "platform.mbox.local/cleanup-last-error")
		} else {
			delete(latest.Annotations, "platform.mbox.local/cleanup-result-pending")
		}

		delay = cleanupRetryDelay(attempts)
		if reason == "ManagerCleanupResultUnconfirmed" {
			delay = 0
			delete(latest.Annotations, "platform.mbox.local/cleanup-next-at")
		} else {
			latest.Annotations["platform.mbox.local/cleanup-next-at"] = r.now().Add(delay).UTC().Format(time.RFC3339Nano)
		}
		return r.Patch(ctx, latest, client.MergeFrom(base))
	})
	if err != nil {
		return ctrl.Result{}, err
	}
	if reason == "ManagerCleanupResultUnconfirmed" {
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	runtimeCleanupRetries.WithLabelValues(reason).Inc()
	message := fmt.Sprintf("Cleanup attempt %d failed (%s): %.1500s", attempts, reason, cleanupErr.Error())
	message += fmt.Sprintf("; MagicBox will retry automatically in %s", delay.Round(time.Second))
	logf.FromContext(ctx).Error(cleanupErr, "Runtime cleanup failed", "agent", runtimeObject.Spec.AgentRef, "runtime", runtimeObject.Name, "worker", runtimeObject.Status.WorkerPodName, "workerUID", runtimeObject.Status.WorkerPodUID, "operationID", cleanupOperationID(runtimeObject))
	r.recordRuntimeEvent(runtimeObject, corev1.EventTypeWarning, "RuntimeCleanupFailed", message)
	if err := r.setStatus(ctx, runtimeObject.Name, statusUpdate{
		phase: platformv1alpha1.AgentRuntimePhaseDeleting, reason: "RuntimeCleanupFailed",
		message: message, hasError: true,
	}); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: delay}, nil
}

func cleanupRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := defaultCleanupRetry
	for i := 1; i < attempt && delay < maxCleanupRetry; i++ {
		delay *= 2
	}
	if delay > maxCleanupRetry {
		return maxCleanupRetry
	}
	return delay
}

func (r *AgentRuntimeReconciler) finalizeRuntimeCleanup(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
	reason, message, eventType string,
) (ctrl.Result, error) {
	latest := &platformv1alpha1.AgentRuntime{}
	if err := r.placementReader().Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if latest.UID != runtimeObject.UID {
		return ctrl.Result{}, nil
	}
	const confirmedKey = cleanupresult.ConfirmedAnnotation
	if latest.Annotations[confirmedKey] != "true" {
		base := latest.DeepCopy()
		if latest.Annotations == nil {
			latest.Annotations = map[string]string{}
		}
		latest.Annotations[confirmedKey] = "true"
		if err := r.Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{}, err
		}
	}
	offlineOwner := latest.Labels[cleanupresult.OfflineOwnerLabel]
	evidence := cleanupresult.Target{AgentID: latest.Spec.AgentRef, RuntimeID: latest.Name, WorkerPodUID: string(runtimeWorkerUID(latest))}
	if err := cleanupresult.Record(ctx, r.Client, r.placementReader(), evidence, offlineOwner); err != nil {
		return ctrl.Result{}, err
	}
	if offlineOwner != "" {
		// The Agent lifecycle processor owns finalization. If the operation
		// record is not visible yet, return and retry the receipt, not Manager.
		confirmed, err := cleanupresult.Confirmed(ctx, r.placementReader(), offlineOwner, evidence)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !confirmed {
			return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
		}
	}
	attempts, _ := strconv.Atoi(latest.Annotations[cleanupAttemptsKey])
	if !latest.DeletionTimestamp.IsZero() {
		runtimeCleanupDuration.WithLabelValues(reason).Observe(r.now().Sub(latest.DeletionTimestamp.Time).Seconds())
	}
	r.recordRuntimeEvent(latest, eventType, reason, message)
	if offlineOwner != "" {
		return ctrl.Result{}, nil
	}
	base := latest.DeepCopy()
	latest.Finalizers = removeString(latest.Finalizers, agentRuntimeFinalizer)
	if err := r.Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return ctrl.Result{}, err
	}
	logf.FromContext(ctx).Info("Cleaned up AgentRuntime",
		"runtime", runtimeObject.Name, "agent", runtimeObject.Spec.AgentRef,
		"workerPool", runtimeObject.Spec.WorkerPoolRef, "pod", runtimeObject.Status.WorkerPodName,
		"podUID", runtimeObject.Status.WorkerPodUID, "attempts", attempts, "reason", reason, "operationID", cleanupOperationID(latest))
	return ctrl.Result{}, nil
}

func (r *AgentRuntimeReconciler) recordRuntimeEvent(
	runtimeObject *platformv1alpha1.AgentRuntime,
	eventType, reason, message string,
) {
	if r.Recorder != nil {
		r.Recorder.Event(runtimeObject, eventType, reason, message)
	}
}

func (r *AgentRuntimeReconciler) cleanupExpired(runtimeObject *platformv1alpha1.AgentRuntime) bool {
	if runtimeObject.DeletionTimestamp.IsZero() {
		return false
	}
	return !r.now().Before(runtimeObject.DeletionTimestamp.Add(r.cleanupTimeout()))
}

func (r *AgentRuntimeReconciler) cleanupTimeout() time.Duration {
	if r.CleanupTimeout > 0 {
		return r.CleanupTimeout
	}
	return defaultCleanupTimeout
}

func (r *AgentRuntimeReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *AgentRuntimeReconciler) ensureRuntimePlacement(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
) (bool, ctrl.Result, error) {
	pool := &platformv1alpha1.WorkerPool{}
	if err := r.Get(ctx, types.NamespacedName{Name: runtimeObject.Spec.WorkerPoolRef}, pool); err != nil {
		message := fmt.Sprintf("Could not get WorkerPool %q: %v", runtimeObject.Spec.WorkerPoolRef, err)
		if statusErr := r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhasePending, reason: "WorkerPoolUnavailable",
			message: message, hasError: true,
		}); statusErr != nil {
			return false, ctrl.Result{}, statusErr
		}
		if apierrors.IsNotFound(err) {
			return false, ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
		}
		return false, ctrl.Result{}, err
	}

	if runtimeObject.Status.WorkerPodUID != "" {
		valid, stopOld, err := r.runtimeBindingValid(ctx, runtimeObject, pool)
		if err != nil {
			return false, ctrl.Result{}, err
		}
		if valid {
			return true, ctrl.Result{}, nil
		}
		if err := r.releaseRuntimeBinding(ctx, runtimeObject, stopOld); err != nil {
			return false, ctrl.Result{}, err
		}
		runtimeSchedulingFailures.WithLabelValues("WorkerBindingStale").Inc()
		if err := r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhaseReassigning, reason: "WorkerBindingStale",
			message: "Previous Worker binding is no longer schedulable",
		}); err != nil {
			return false, ctrl.Result{}, err
		}
		return false, ctrl.Result{RequeueAfter: time.Nanosecond}, nil
	}

	// Scheduling reads and writes a shared per-Pool reservation ledger. Keep
	// selection and binding in one critical section and use the uncached reader
	// so a burst of Runtime reconciles cannot all select the same stale slot.
	r.schedulingMu.Lock()
	defer r.schedulingMu.Unlock()

	latest := &platformv1alpha1.AgentRuntime{}
	if err := r.placementReader().Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
		return false, ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if latest.Status.WorkerPodUID != "" {
		return false, ctrl.Result{RequeueAfter: time.Nanosecond}, nil
	}
	runtimeObject = latest

	decision, err := r.scheduleRuntime(ctx, runtimeObject, pool)
	if err != nil {
		if statusErr := r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhasePending, reason: "WorkerSchedulingFailed",
			message: err.Error(), hasError: true,
		}); statusErr != nil {
			return false, ctrl.Result{}, statusErr
		}
		return false, ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	if decision.placement == nil {
		runtimeSchedulingFailures.WithLabelValues(decision.reason).Inc()
		if err := r.setStatus(ctx, runtimeObject.Name, statusUpdate{
			phase: platformv1alpha1.AgentRuntimePhasePending, reason: decision.reason,
			message: decision.message,
		}); err != nil {
			return false, ctrl.Result{}, err
		}
		return false, ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	if err := r.bindRuntime(ctx, runtimeObject.Name, pool.Name, decision.placement); err != nil {
		return false, ctrl.Result{}, err
	}
	logf.FromContext(ctx).Info("Assigned AgentRuntime to Worker Pod",
		"runtime", runtimeObject.Name, "namespace", decision.placement.pod.Namespace,
		"pod", decision.placement.pod.Name, "podUID", decision.placement.pod.UID)
	return false, ctrl.Result{RequeueAfter: time.Nanosecond}, nil
}

func (r *AgentRuntimeReconciler) runtimeBindingValid(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
	pool *platformv1alpha1.WorkerPool,
) (bool, bool, error) {
	pod := &corev1.Pod{}
	key := types.NamespacedName{Namespace: r.workloadNamespace(), Name: runtimeObject.Status.WorkerPodName}
	if err := r.Get(ctx, key, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}
		return false, false, fmt.Errorf("get bound Worker Pod: %w", err)
	}
	if pod.UID != runtimeObject.Status.WorkerPodUID {
		return false, false, nil
	}
	selector := labels.Everything()
	if runtimeObject.Spec.WorkerSelector != nil {
		var err error
		selector, err = metav1.LabelSelectorAsSelector(runtimeObject.Spec.WorkerSelector)
		if err != nil {
			return false, false, fmt.Errorf("convert Worker selector: %w", err)
		}
	}
	valid := podReady(pod) && pod.Labels[workerPoolLabel] == pool.Name &&
		pod.Annotations[workerStateAnnotation] != workerStateDraining &&
		workerPodMatchesPool(pod, pool) && selector.Matches(labelsForPod(pod))
	return valid, !valid, nil
}

func (r *AgentRuntimeReconciler) bindRuntime(
	ctx context.Context,
	name, poolName string,
	placement *runtimePlacement,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.AgentRuntime{}
		if err := r.placementReader().Get(ctx, types.NamespacedName{Name: name}, latest); err != nil {
			return err
		}
		latest.Status.Phase = platformv1alpha1.AgentRuntimePhaseAssigned
		latest.Status.WorkerPoolRef = poolName
		latest.Status.WorkerPodName = placement.pod.Name
		latest.Status.WorkerPodUID = placement.pod.UID
		latest.Status.WorkerPodIP = placement.pod.Status.PodIP
		latest.Status.ManagerEndpoint = placement.managerEndpoint
		latest.Status.DataEndpoint = placement.dataEndpoint
		latest.Status.LastError = ""
		latest.Status.ObservedGeneration = latest.Generation
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type: conditionReady, Status: metav1.ConditionFalse, ObservedGeneration: latest.Generation,
			Reason: "RuntimeAssigned", Message: "Runtime is assigned to a ready Worker Pod",
		})
		return r.Status().Update(ctx, latest)
	})
}

func (r *AgentRuntimeReconciler) releaseRuntimeBinding(
	ctx context.Context,
	runtimeObject *platformv1alpha1.AgentRuntime,
	stopOld bool,
) error {
	registryStore := r.Registry
	if registryStore == nil {
		registryStore = noopRuntimeRegistry{}
	}
	if err := registryStore.RemoveRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name); err != nil {
		return fmt.Errorf("remove Runtime from Registry before reassignment: %w", err)
	}
	if stopOld {
		managerClient, err := r.managerFor(runtimeObject)
		if err != nil {
			return fmt.Errorf("resolve previous Manager: %w", err)
		}
		if _, err := managerClient.StopRuntime(ctx, runtimeObject.Spec.AgentRef, runtimeObject.Name); err != nil &&
			!manager.IsStatus(err, http.StatusNotFound) {
			return fmt.Errorf("stop Runtime on previous Worker: %w", err)
		}
	}
	return r.clearRuntimeBinding(ctx, runtimeObject.Name, platformv1alpha1.AgentRuntimePhaseReassigning)
}

func (r *AgentRuntimeReconciler) clearRuntimeBinding(
	ctx context.Context,
	name string,
	phase platformv1alpha1.AgentRuntimePhase,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.AgentRuntime{}
		if err := r.Get(ctx, types.NamespacedName{Name: name}, latest); err != nil {
			return err
		}
		latest.Status.Phase = phase
		latest.Status.WorkerPoolRef = ""
		latest.Status.WorkerPodName = ""
		latest.Status.WorkerPodUID = ""
		latest.Status.WorkerPodIP = ""
		latest.Status.ManagerEndpoint = ""
		latest.Status.DataEndpoint = ""
		latest.Status.ObservedGeneration = latest.Generation
		return r.Status().Update(ctx, latest)
	})
}

func (r *AgentRuntimeReconciler) managerFor(runtimeObject *platformv1alpha1.AgentRuntime) (manager.RuntimeClient, error) {
	if r.ManagerFactory != nil && runtimeObject.Status.ManagerEndpoint != "" {
		return r.ManagerFactory.ClientFor(runtimeObject.Status.ManagerEndpoint)
	}
	if r.Manager != nil {
		return r.Manager, nil
	}
	return nil, fmt.Errorf("manager endpoint is not available")
}

type statusUpdate struct {
	phase        platformv1alpha1.AgentRuntimePhase
	ready        bool
	hasError     bool
	clearBinding bool
	reason       string
	message      string
}

func (r *AgentRuntimeReconciler) setStatus(ctx context.Context, name string, update statusUpdate) error {
	var observed *platformv1alpha1.AgentRuntime
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.AgentRuntime{}
		if err := r.Get(ctx, types.NamespacedName{Name: name}, latest); err != nil {
			return err
		}
		previousStatus := latest.Status.DeepCopy()
		latest.Status.Phase = update.phase
		if update.clearBinding {
			latest.Status.WorkerPoolRef = ""
			latest.Status.WorkerPodName = ""
			latest.Status.WorkerPodUID = ""
			latest.Status.WorkerPodIP = ""
			latest.Status.ManagerEndpoint = ""
			latest.Status.DataEndpoint = ""
		}
		if update.phase != platformv1alpha1.AgentRuntimePhaseRunning {
			latest.Status.AcceptingRequests = false
			latest.Status.ActiveRequests = 0
		}
		if r.ManagerFactory == nil {
			latest.Status.ManagerEndpoint = r.ManagerEndpoint
			latest.Status.DataEndpoint = r.runtimeDataEndpoint(latest)
		}
		latest.Status.ObservedGeneration = latest.Generation
		latest.Status.LastError = ""
		if update.hasError {
			latest.Status.LastError = update.message
		}
		conditionStatus := metav1.ConditionFalse
		if update.ready {
			conditionStatus = metav1.ConditionTrue
			latest.Status.LastError = ""
		}
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type: conditionReady, Status: conditionStatus, ObservedGeneration: latest.Generation,
			Reason: update.reason, Message: update.message,
		})
		if equality.Semantic.DeepEqual(previousStatus, &latest.Status) {
			observed = latest.DeepCopy()
			return nil
		}
		if err := r.Status().Update(ctx, latest); err != nil {
			return err
		}
		observed = latest.DeepCopy()
		return nil
	})
	if err != nil {
		return err
	}
	if !observed.DeletionTimestamp.IsZero() {
		return nil
	}
	registryStore := r.Registry
	if registryStore == nil {
		registryStore = noopRuntimeRegistry{}
	}
	if record, routable := runtimeRegistryRecord(observed); routable {
		if err := registryStore.UpsertRuntime(ctx, record); err != nil {
			return fmt.Errorf("publish Runtime to Registry: %w", err)
		}
		return nil
	}
	if err := registryStore.RemoveRuntime(ctx, observed.Spec.AgentRef, observed.Name); err != nil {
		return fmt.Errorf("remove non-routable Runtime from Registry: %w", err)
	}
	return nil
}

func runtimeRegistryRecord(runtimeObject *platformv1alpha1.AgentRuntime) (registry.RuntimeRecord, bool) {
	if runtimeObject == nil || runtimeObject.Status.Phase != platformv1alpha1.AgentRuntimePhaseRunning ||
		runtimeObject.Status.WorkerPodUID == "" || runtimeObject.Status.DataEndpoint == "" {
		return registry.RuntimeRecord{}, false
	}
	return registry.RuntimeRecord{
		AgentID: runtimeObject.Spec.AgentRef, RevisionID: runtimeObject.Spec.RevisionRef,
		RuntimeID: runtimeObject.Name, State: string(runtimeObject.Status.Phase),
		WorkerPoolID: runtimeObject.Status.WorkerPoolRef, WorkerPodName: runtimeObject.Status.WorkerPodName,
		WorkerPodUID: string(runtimeObject.Status.WorkerPodUID), Endpoint: runtimeObject.Status.DataEndpoint,
		AllocationMode: string(runtimeObject.Spec.AllocationMode),
	}, true
}

func (r *AgentRuntimeReconciler) handleManagerError(ctx context.Context, name string, err error) (ctrl.Result, error) {
	update := statusUpdate{
		phase: platformv1alpha1.AgentRuntimePhasePending, reason: "ManagerRequestFailed",
		message: err.Error(), hasError: true,
	}
	result := ctrl.Result{RequeueAfter: r.requeueDuration()}
	switch {
	case manager.IsStatus(err, http.StatusConflict):
		update.phase, update.reason, result = platformv1alpha1.AgentRuntimePhaseFailed, "ManagerConflict", ctrl.Result{}
	case manager.IsStatus(err, http.StatusUnprocessableEntity):
		update.phase, update.reason, result = platformv1alpha1.AgentRuntimePhaseFailed, "InvalidRuntimeSpec", ctrl.Result{}
	case manager.IsStatus(err, http.StatusTooManyRequests):
		update.reason = "ManagerCapacityExceeded"
		// A scheduled Manager can reject a reservation when its local hard
		// capacity is already full. Release that reservation atomically with
		// the error status so the next reconcile can choose another Worker.
		update.clearBinding = r.ManagerFactory != nil
	case manager.IsStatus(err, http.StatusServiceUnavailable):
		update.reason = "ManagerUnavailable"
	}
	if statusErr := r.setStatus(ctx, name, update); statusErr != nil {
		return ctrl.Result{}, statusErr
	}
	return result, nil
}

func statusFromManager(observed manager.RuntimeStatus) statusUpdate {
	update := statusUpdate{
		phase: platformv1alpha1.AgentRuntimePhasePending, reason: "RuntimeProgressing",
		message: fmt.Sprintf("Manager reported Runtime state %q", observed.State),
	}
	switch observed.State {
	case manager.RuntimeStarting, manager.RuntimeRestarting:
		update.phase = platformv1alpha1.AgentRuntimePhaseStarting
	case manager.RuntimeRunning:
		update.phase, update.ready, update.reason, update.message =
			platformv1alpha1.AgentRuntimePhaseRunning, true, "RuntimeReady", "Runtime is running"
	case manager.RuntimePaused:
		update.phase, update.ready, update.reason, update.message =
			platformv1alpha1.AgentRuntimePhasePaused, true, "RuntimePaused", "Runtime is paused"
	case manager.RuntimeStopping:
		update.phase = platformv1alpha1.AgentRuntimePhaseStopping
	case manager.RuntimeStopped, manager.RuntimeInterrupted:
		update.phase = platformv1alpha1.AgentRuntimePhaseStopped
		if observed.State == manager.RuntimeStopped {
			update.reason, update.message = runtimeStoppedReason, runtimeStoppedMessage
		}
	case manager.RuntimeFailed:
		update.phase, update.reason, update.hasError = platformv1alpha1.AgentRuntimePhaseFailed, "RuntimeFailed", true
		if observed.LastError != nil {
			update.message = *observed.LastError
		}
	}
	return update
}

func isTransitionalManagerPhase(phase manager.RuntimePhase) bool {
	return phase == manager.RuntimeStarting || phase == manager.RuntimeRestarting ||
		phase == manager.RuntimeStopping
}

func (r *AgentRuntimeReconciler) runtimeDataEndpoint(runtimeObject *platformv1alpha1.AgentRuntime) string {
	if r.DataEndpoint == "" {
		return ""
	}
	endpoint, err := workernginx.RuntimeAPIURL(
		r.DataEndpoint, runtimeObject.Spec.AgentRef, runtimeObject.Name, "/api",
	)
	if err != nil {
		return ""
	}
	return endpoint.String()
}

func (r *AgentRuntimeReconciler) requeueDuration() time.Duration {
	if r.RequeueAfter > 0 {
		return r.RequeueAfter
	}
	return defaultRuntimeRequeue
}

func (r *AgentRuntimeReconciler) workloadNamespace() string {
	if r.WorkloadNamespace != "" {
		return r.WorkloadNamespace
	}
	return defaultWorkloadNamespace
}

func removeString(values []string, target string) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value != target {
			result = append(result, value)
		}
	}
	return result
}

// SetupWithManager sets up the controller with the Manager.
// 注册 AgentRuntime 控制器到 Manager，并设置对 Pod 和 WorkerPool 的监听，以便在相关资源发生变化时触发 AgentRuntime 的重调度。
func (r *AgentRuntimeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&platformv1alpha1.AgentRuntime{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToRuntimes)).
		Watches(&platformv1alpha1.WorkerPool{}, handler.EnqueueRequestsFromMapFunc(r.mapPoolToRuntimes)).
		Named("agentruntime").
		Complete(r)
}

func (r *AgentRuntimeReconciler) mapPodToRuntimes(ctx context.Context, object client.Object) []reconcile.Request {
	pod, ok := object.(*corev1.Pod)
	if !ok || pod.Labels[workerPoolLabel] == "" {
		return nil
	}
	return r.runtimeRequestsForPool(ctx, pod.Labels[workerPoolLabel])
}

func (r *AgentRuntimeReconciler) mapPoolToRuntimes(ctx context.Context, object client.Object) []reconcile.Request {
	pool, ok := object.(*platformv1alpha1.WorkerPool)
	if !ok {
		return nil
	}
	return r.runtimeRequestsForPool(ctx, pool.Name)
}

func (r *AgentRuntimeReconciler) runtimeRequestsForPool(ctx context.Context, poolName string) []reconcile.Request {
	runtimes := &platformv1alpha1.AgentRuntimeList{}
	if err := r.List(ctx, runtimes); err != nil {
		logf.FromContext(ctx).Error(err, "Could not list AgentRuntimes for WorkerPool", "workerPool", poolName)
		return nil
	}
	requests := make([]reconcile.Request, 0, len(runtimes.Items))
	for i := range runtimes.Items {
		if runtimes.Items[i].Spec.WorkerPoolRef == poolName {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: runtimes.Items[i].Name}})
		}
	}
	return requests
}

func cleanupOperationID(obj *platformv1alpha1.AgentRuntime) string {
	if id := obj.Annotations["platform.mbox.local/cleanup-operation-id"]; id != "" {
		return id
	}
	return obj.Annotations["platform.mbox.local/cleanup-round"]
}
