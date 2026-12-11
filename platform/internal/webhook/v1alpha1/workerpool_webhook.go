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

package v1alpha1

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/identity"
)

var workerpoollog = logf.Log.WithName("workerpool-resource")

// SetupWorkerPoolWebhookWithManager registers the webhook for WorkerPool in the manager.
func SetupWorkerPoolWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &platformv1alpha1.WorkerPool{}).
		WithValidator(&WorkerPoolCustomValidator{Client: mgr.GetClient()}).
		WithDefaulter(&WorkerPoolCustomDefaulter{}).
		Complete()
}

// +kubebuilder:webhook:path=/mutate-platform-mbox-local-v1alpha1-workerpool,mutating=true,failurePolicy=fail,sideEffects=None,groups=platform.mbox.local,resources=workerpools,verbs=create;update,versions=v1alpha1,name=mworkerpool-v1alpha1.kb.io,admissionReviewVersions=v1

// WorkerPoolCustomDefaulter applies API defaults.
// +kubebuilder:object:generate=false
type WorkerPoolCustomDefaulter struct{}

// Default implements webhook.CustomDefaulter.
func (d *WorkerPoolCustomDefaulter) Default(_ context.Context, obj *platformv1alpha1.WorkerPool) error {
	workerpoollog.Info("Defaulting WorkerPool", "name", obj.GetName())
	if obj.Spec.MaxReplicas == 0 {
		obj.Spec.MaxReplicas = 10
	}
	if obj.Spec.ScaleUpPolicy.ThresholdPercent == 0 {
		obj.Spec.ScaleUpPolicy.ThresholdPercent = 100
	}
	if obj.Spec.ScaleUpPolicy.PlacementTargetPercent == 0 {
		obj.Spec.ScaleUpPolicy.PlacementTargetPercent = 100
	}
	return nil
}

// +kubebuilder:webhook:path=/validate-platform-mbox-local-v1alpha1-workerpool,mutating=false,failurePolicy=fail,sideEffects=None,groups=platform.mbox.local,resources=workerpools,verbs=create;update;delete,versions=v1alpha1,name=vworkerpool-v1alpha1.kb.io,admissionReviewVersions=v1

// WorkerPoolCustomValidator validates capacity and references.
// +kubebuilder:object:generate=false
type WorkerPoolCustomValidator struct {
	Client client.Client
}

// ValidateCreate implements webhook.CustomValidator.
func (v *WorkerPoolCustomValidator) ValidateCreate(_ context.Context, obj *platformv1alpha1.WorkerPool) (admission.Warnings, error) {
	workerpoollog.Info("Validating WorkerPool creation", "name", obj.GetName())
	return nil, validateWorkerPool(obj)
}

// ValidateUpdate implements webhook.CustomValidator.
func (v *WorkerPoolCustomValidator) ValidateUpdate(_ context.Context, _, newObj *platformv1alpha1.WorkerPool) (admission.Warnings, error) {
	workerpoollog.Info("Validating WorkerPool update", "name", newObj.GetName())
	return nil, validateWorkerPool(newObj)
}

// ValidateDelete implements webhook.CustomValidator.
func (v *WorkerPoolCustomValidator) ValidateDelete(ctx context.Context, obj *platformv1alpha1.WorkerPool) (admission.Warnings, error) {
	workerpoollog.Info("Validating WorkerPool deletion", "name", obj.GetName())
	if v.Client == nil {
		return nil, fmt.Errorf("workerPool validator client is not configured")
	}
	var agents platformv1alpha1.AgentList
	if err := v.Client.List(ctx, &agents); err != nil {
		return nil, fmt.Errorf("list Agents: %w", err)
	}
	for i := range agents.Items {
		if agents.Items[i].Spec.WorkerPoolRef == obj.Name {
			return nil, fmt.Errorf("workerPool %q is still referenced by Agent %q", obj.Name, agents.Items[i].Name)
		}
	}
	var runtimes platformv1alpha1.AgentRuntimeList
	if err := v.Client.List(ctx, &runtimes); err != nil {
		return nil, fmt.Errorf("list AgentRuntimes: %w", err)
	}
	for i := range runtimes.Items {
		if runtimes.Items[i].Spec.WorkerPoolRef == obj.Name {
			return nil, fmt.Errorf("workerPool %q is still referenced by AgentRuntime %q", obj.Name, runtimes.Items[i].Name)
		}
	}
	return nil, nil
}

func validateWorkerPool(obj *platformv1alpha1.WorkerPool) error {
	allErrs := field.ErrorList{}
	if err := identity.Validate(identity.WorkerPool, obj.Name); err != nil {
		allErrs = append(allErrs, field.Invalid(field.NewPath("metadata", "name"), obj.Name, err.Error()))
	}
	if obj.Spec.MinReplicas > obj.Spec.MaxReplicas {
		allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "minReplicas"), obj.Spec.MinReplicas, "must not exceed maxReplicas"))
	}
	if obj.Spec.ScaleDownPolicy.MinIdlePods > obj.Spec.MaxReplicas {
		allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "scaleDownPolicy", "minIdlePods"), obj.Spec.ScaleDownPolicy.MinIdlePods, "must not exceed maxReplicas"))
	}
	if len(allErrs) > 0 {
		return apierrors.NewInvalid(schema.GroupKind{Group: platformv1alpha1.GroupVersion.Group, Kind: "WorkerPool"}, obj.Name, allErrs)
	}
	return nil
}
