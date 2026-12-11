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

var agentruntimelog = logf.Log.WithName("agentruntime-resource")

// SetupAgentRuntimeWebhookWithManager registers the webhook for AgentRuntime in the manager.
func SetupAgentRuntimeWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &platformv1alpha1.AgentRuntime{}).
		WithValidator(&AgentRuntimeCustomValidator{Client: mgr.GetClient()}).
		WithDefaulter(&AgentRuntimeCustomDefaulter{}).
		Complete()
}

// +kubebuilder:webhook:path=/mutate-platform-mbox-local-v1alpha1-agentruntime,mutating=true,failurePolicy=fail,sideEffects=None,groups=platform.mbox.local,resources=agentruntimes,verbs=create;update,versions=v1alpha1,name=magentruntime-v1alpha1.kb.io,admissionReviewVersions=v1

// AgentRuntimeCustomDefaulter applies API defaults.
// +kubebuilder:object:generate=false
type AgentRuntimeCustomDefaulter struct{}

// Default implements webhook.CustomDefaulter.
func (d *AgentRuntimeCustomDefaulter) Default(_ context.Context, obj *platformv1alpha1.AgentRuntime) error {
	agentruntimelog.Info("Defaulting AgentRuntime", "name", obj.GetName())
	if obj.Spec.AllocationMode == "" {
		obj.Spec.AllocationMode = platformv1alpha1.RuntimeAllocationPool
	}
	if obj.Spec.PlacementPolicy == "" {
		obj.Spec.PlacementPolicy = platformv1alpha1.PlacementPolicyPackByRevision
	}
	if obj.Spec.DesiredState == "" {
		obj.Spec.DesiredState = platformv1alpha1.RuntimeStateStopped
	}
	return nil
}

// +kubebuilder:webhook:path=/validate-platform-mbox-local-v1alpha1-agentruntime,mutating=false,failurePolicy=fail,sideEffects=None,groups=platform.mbox.local,resources=agentruntimes,verbs=create;update,versions=v1alpha1,name=vagentruntime-v1alpha1.kb.io,admissionReviewVersions=v1

// AgentRuntimeCustomValidator validates AgentRuntime references.
// +kubebuilder:object:generate=false
type AgentRuntimeCustomValidator struct {
	Client client.Client
}

// ValidateCreate implements webhook.CustomValidator.
func (v *AgentRuntimeCustomValidator) ValidateCreate(ctx context.Context, obj *platformv1alpha1.AgentRuntime) (admission.Warnings, error) {
	agentruntimelog.Info("Validating AgentRuntime creation", "name", obj.GetName())
	return nil, v.validate(ctx, obj)
}

// ValidateUpdate implements webhook.CustomValidator.
func (v *AgentRuntimeCustomValidator) ValidateUpdate(ctx context.Context, oldObj, newObj *platformv1alpha1.AgentRuntime) (admission.Warnings, error) {
	agentruntimelog.Info("Validating AgentRuntime update", "name", newObj.GetName())
	allErrs := field.ErrorList{}
	if oldObj.Spec.AgentRef != newObj.Spec.AgentRef {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("spec", "agentRef"), "Agent reference is immutable"))
	}
	if oldObj.Spec.RevisionRef != newObj.Spec.RevisionRef {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("spec", "revisionRef"), "AgentRevision reference is immutable"))
	}
	if oldObj.Spec.AllocationMode != newObj.Spec.AllocationMode {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("spec", "allocationMode"), "allocation mode is immutable"))
	}
	if len(allErrs) > 0 {
		return nil, apierrors.NewInvalid(schema.GroupKind{Group: platformv1alpha1.GroupVersion.Group, Kind: "AgentRuntime"}, newObj.Name, allErrs)
	}
	return nil, v.validate(ctx, newObj)
}

// ValidateDelete implements webhook.CustomValidator.
func (v *AgentRuntimeCustomValidator) ValidateDelete(_ context.Context, obj *platformv1alpha1.AgentRuntime) (admission.Warnings, error) {
	agentruntimelog.Info("Validating AgentRuntime deletion", "name", obj.GetName())
	return nil, nil
}

func (v *AgentRuntimeCustomValidator) validate(ctx context.Context, obj *platformv1alpha1.AgentRuntime) error {
	if v.Client == nil {
		return fmt.Errorf("agentRuntime validator client is not configured")
	}
	allErrs := field.ErrorList{}
	if err := identity.Validate(identity.AgentRuntime, obj.Name); err != nil {
		allErrs = append(allErrs, field.Invalid(field.NewPath("metadata", "name"), obj.Name, err.Error()))
	}
	agent := &platformv1alpha1.Agent{}
	if err := v.Client.Get(ctx, client.ObjectKey{Name: obj.Spec.AgentRef}, agent); err != nil {
		if apierrors.IsNotFound(err) {
			allErrs = append(allErrs, field.NotFound(field.NewPath("spec", "agentRef"), obj.Spec.AgentRef))
		} else {
			return fmt.Errorf("get Agent %q: %w", obj.Spec.AgentRef, err)
		}
	}
	revision := &platformv1alpha1.AgentRevision{}
	if err := v.Client.Get(ctx, client.ObjectKey{Name: obj.Spec.RevisionRef}, revision); err != nil {
		if apierrors.IsNotFound(err) {
			allErrs = append(allErrs, field.NotFound(field.NewPath("spec", "revisionRef"), obj.Spec.RevisionRef))
		} else {
			return fmt.Errorf("get AgentRevision %q: %w", obj.Spec.RevisionRef, err)
		}
	} else {
		if revision.Spec.AgentRef != obj.Spec.AgentRef {
			allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "revisionRef"), obj.Spec.RevisionRef, "revision belongs to another Agent"))
		}
		if revision.Spec.LifecycleState == platformv1alpha1.RevisionLifecycleDraft {
			allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "revisionRef"), obj.Spec.RevisionRef, "Draft revision cannot run"))
		}
	}
	pool := &platformv1alpha1.WorkerPool{}
	if err := v.Client.Get(ctx, client.ObjectKey{Name: obj.Spec.WorkerPoolRef}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			allErrs = append(allErrs, field.NotFound(field.NewPath("spec", "workerPoolRef"), obj.Spec.WorkerPoolRef))
		} else {
			return fmt.Errorf("get WorkerPool %q: %w", obj.Spec.WorkerPoolRef, err)
		}
	}
	if agent.Name != "" && agent.Spec.WorkerPoolRef != obj.Spec.WorkerPoolRef {
		allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "workerPoolRef"), obj.Spec.WorkerPoolRef, "must match Agent workerPoolRef"))
	}
	if len(allErrs) > 0 {
		return apierrors.NewInvalid(schema.GroupKind{Group: platformv1alpha1.GroupVersion.Group, Kind: "AgentRuntime"}, obj.Name, allErrs)
	}
	return nil
}
