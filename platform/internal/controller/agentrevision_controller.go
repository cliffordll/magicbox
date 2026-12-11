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
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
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
)

const (
	agentRevisionFinalizer = "platform.mbox.local/agentrevision-cleanup"
	revisionConditionReady = "Ready"
)

// AgentRevisionReconciler confirms publish readiness and blocks unsafe deletion.
type AgentRevisionReconciler struct {
	client.Client
	Scheme            *runtime.Scheme
	WorkloadNamespace string
	RequeueAfter      time.Duration
}

// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentrevisions,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentrevisions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentrevisions/finalizers,verbs=update
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents;agentruntimes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps;secrets,verbs=get;list;watch

// Reconcile confirms lifecycle state and preserves dependent Runtimes.
// agentRevisionReconciler 的调谐入口
func (r *AgentRevisionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	revision := &platformv1alpha1.AgentRevision{}
	// 查询 AgentRevision 对象，如果不存在则忽略错误
	if err := r.Get(ctx, req.NamespacedName, revision); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !revision.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, revision)
	}

	// 如果 AgentRevision 对象没有被标记为删除，则确保它有一个 finalizer
	if !slices.Contains(revision.Finalizers, agentRevisionFinalizer) {
		base := revision.DeepCopy()
		revision.Finalizers = append(revision.Finalizers, agentRevisionFinalizer)
		if err := r.Patch(ctx, revision, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: time.Nanosecond}, nil
	}

	// 检查 AgentRevision 的就绪状态，并更新其状态字段
	ready, reason, message := r.revisionReadiness(ctx, revision)
	if err := r.updateRevisionStatus(ctx, revision.Name, ready, reason, message); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// 内部函数
func (r *AgentRevisionReconciler) revisionReadiness(
	ctx context.Context,
	revision *platformv1alpha1.AgentRevision,
) (bool, string, string) {
	switch revision.Spec.LifecycleState {
	case platformv1alpha1.RevisionLifecycleDraft:
		return false, "RevisionDraft", "Revision is mutable and not published"
	case platformv1alpha1.RevisionLifecycleDeprecated:
		return false, "RevisionDeprecated", "Revision is deprecated and cannot receive new Runtime replicas"
	}
	agent := &platformv1alpha1.Agent{}
	if err := r.Get(ctx, types.NamespacedName{Name: revision.Spec.AgentRef}, agent); err != nil {
		return false, "AgentUnavailable", fmt.Sprintf("Could not get Agent %q: %v", revision.Spec.AgentRef, err)
	}
	namespace := r.workloadNamespace()
	if revision.Spec.ConfigRef != nil {
		configMap := &corev1.ConfigMap{}
		key := types.NamespacedName{Namespace: namespace, Name: revision.Spec.ConfigRef.Name}
		if err := r.Get(ctx, key, configMap); err != nil {
			return false, "ConfigUnavailable", fmt.Sprintf("Could not get ConfigMap %s/%s: %v", namespace, key.Name, err)
		}
	}
	for i := range revision.Spec.SecretRefs {
		secret := &corev1.Secret{}
		key := types.NamespacedName{Namespace: namespace, Name: revision.Spec.SecretRefs[i].Name}
		if err := r.Get(ctx, key, secret); err != nil {
			return false, "SecretUnavailable", fmt.Sprintf("Could not get Secret %s/%s: %v", namespace, key.Name, err)
		}
	}
	return true, "RevisionPublished", "Revision is published and its configuration is available"
}

// 内部函数
func (r *AgentRevisionReconciler) reconcileDelete(
	ctx context.Context,
	revision *platformv1alpha1.AgentRevision,
) (ctrl.Result, error) {
	if !slices.Contains(revision.Finalizers, agentRevisionFinalizer) {
		return ctrl.Result{}, nil
	}
	runtimes := &platformv1alpha1.AgentRuntimeList{}
	if err := r.List(ctx, runtimes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list AgentRuntimes for AgentRevision deletion: %w", err)
	}
	remaining := 0
	for i := range runtimes.Items {
		runtimeObject := &runtimes.Items[i]
		if runtimeObject.Spec.RevisionRef != revision.Name {
			continue
		}
		remaining++
	}
	if remaining > 0 {
		logf.FromContext(ctx).Info("Blocked AgentRevision deletion while AgentRuntimes remain",
			"agentRevision", revision.Name, "runtimeCount", remaining)
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	latest := &platformv1alpha1.AgentRevision{}
	if err := r.Get(ctx, types.NamespacedName{Name: revision.Name}, latest); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	base := latest.DeepCopy()
	latest.Finalizers = removeString(latest.Finalizers, agentRevisionFinalizer)
	if err := r.Patch(ctx, latest, client.MergeFrom(base)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// 内部函数
func (r *AgentRevisionReconciler) updateRevisionStatus(
	ctx context.Context,
	name string,
	ready bool,
	reason, message string,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.AgentRevision{}
		if err := r.Get(ctx, types.NamespacedName{Name: name}, latest); err != nil {
			return err
		}
		latest.Status.ObservedGeneration = latest.Generation
		status := metav1.ConditionFalse
		if ready {
			status = metav1.ConditionTrue
		}
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type: revisionConditionReady, Status: status, ObservedGeneration: latest.Generation,
			Reason: reason, Message: message,
		})
		return r.Status().Update(ctx, latest)
	})
}

// 内部函数
func (r *AgentRevisionReconciler) workloadNamespace() string {
	if r.WorkloadNamespace != "" {
		return r.WorkloadNamespace
	}
	return defaultWorkloadNamespace
}

// 内部函数
func (r *AgentRevisionReconciler) requeueDuration() time.Duration {
	if r.RequeueAfter > 0 {
		return r.RequeueAfter
	}
	return defaultRuntimeRequeue
}

// SetupWithManager sets up the controller with the Manager.
func (r *AgentRevisionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&platformv1alpha1.AgentRevision{}).
		Watches(&platformv1alpha1.AgentRuntime{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, object client.Object) []reconcile.Request {
				runtimeObject, ok := object.(*platformv1alpha1.AgentRuntime)
				if !ok || runtimeObject.Spec.RevisionRef == "" {
					return nil
				}
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: runtimeObject.Spec.RevisionRef}}}
			},
		)).
		Named("agentrevision").
		Complete(r)
}
