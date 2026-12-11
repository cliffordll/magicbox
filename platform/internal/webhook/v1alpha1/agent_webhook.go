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

var agentlog = logf.Log.WithName("agent-resource")

// SetupAgentWebhookWithManager registers the webhook for Agent in the manager.
func SetupAgentWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &platformv1alpha1.Agent{}).
		WithValidator(&AgentCustomValidator{Client: mgr.GetClient()}).
		WithDefaulter(&AgentCustomDefaulter{}).
		Complete()
}

// +kubebuilder:webhook:path=/mutate-platform-mbox-local-v1alpha1-agent,mutating=true,failurePolicy=fail,sideEffects=None,groups=platform.mbox.local,resources=agents,verbs=create;update,versions=v1alpha1,name=magent-v1alpha1.kb.io,admissionReviewVersions=v1

// AgentCustomDefaulter applies API defaults not handled by older clients.
// +kubebuilder:object:generate=false
type AgentCustomDefaulter struct{}

// Default implements webhook.CustomDefaulter.
func (d *AgentCustomDefaulter) Default(_ context.Context, obj *platformv1alpha1.Agent) error {
	agentlog.Info("Defaulting Agent", "name", obj.GetName())
	if obj.Spec.ServingState == "" {
		obj.Spec.ServingState = platformv1alpha1.ServingStateInactive
	}
	if obj.Spec.RuntimeState == "" {
		obj.Spec.RuntimeState = platformv1alpha1.RuntimeStateStopped
	}
	if obj.Spec.RuntimeAllocationMode == "" {
		obj.Spec.RuntimeAllocationMode = platformv1alpha1.AgentRuntimeAllocationShared
	}
	if obj.Spec.PlacementPolicy == "" {
		obj.Spec.PlacementPolicy = platformv1alpha1.PlacementPolicyPackByRevision
	}
	return nil
}

// +kubebuilder:webhook:path=/validate-platform-mbox-local-v1alpha1-agent,mutating=false,failurePolicy=fail,sideEffects=None,groups=platform.mbox.local,resources=agents,verbs=create;update;delete,versions=v1alpha1,name=vagent-v1alpha1.kb.io,admissionReviewVersions=v1

// AgentCustomValidator validates cross-resource Agent invariants.
// +kubebuilder:object:generate=false
type AgentCustomValidator struct {
	Client client.Client
}

// ValidateCreate implements webhook.CustomValidator.
func (v *AgentCustomValidator) ValidateCreate(ctx context.Context, obj *platformv1alpha1.Agent) (admission.Warnings, error) {
	agentlog.Info("Validating Agent creation", "name", obj.GetName())
	return nil, v.validate(ctx, obj)
}

// ValidateUpdate implements webhook.CustomValidator.
func (v *AgentCustomValidator) ValidateUpdate(ctx context.Context, oldObj, newObj *platformv1alpha1.Agent) (admission.Warnings, error) {
	agentlog.Info("Validating Agent update", "name", newObj.GetName())
	if oldObj.Spec.AgentSlug != "" && oldObj.Spec.AgentSlug != newObj.Spec.AgentSlug {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: platformv1alpha1.GroupVersion.Group, Kind: "Agent"}, newObj.Name,
			field.ErrorList{field.Forbidden(field.NewPath("spec", "agentSlug"), "agentSlug is immutable after assignment")},
		)
	}
	return nil, v.validate(ctx, newObj)
}

// ValidateDelete implements webhook.CustomValidator.
func (v *AgentCustomValidator) ValidateDelete(ctx context.Context, obj *platformv1alpha1.Agent) (admission.Warnings, error) {
	agentlog.Info("Validating Agent deletion", "name", obj.GetName())
	if v.Client == nil {
		return nil, fmt.Errorf("agent validator client is not configured")
	}
	var runtimes platformv1alpha1.AgentRuntimeList
	if err := v.Client.List(ctx, &runtimes); err != nil {
		return nil, fmt.Errorf("list AgentRuntimes: %w", err)
	}
	for i := range runtimes.Items {
		if runtimes.Items[i].Spec.AgentRef == obj.Name {
			return nil, fmt.Errorf("agent %q still owns persistent AgentRuntime %q; delete the Runtime explicitly first",
				obj.Name, runtimes.Items[i].Name)
		}
	}
	var revisions platformv1alpha1.AgentRevisionList
	if err := v.Client.List(ctx, &revisions); err != nil {
		return nil, fmt.Errorf("list AgentRevisions: %w", err)
	}
	for i := range revisions.Items {
		if revisions.Items[i].Spec.AgentRef == obj.Name {
			return nil, fmt.Errorf("agent %q is still referenced by AgentRevision %q; delete the revision explicitly first",
				obj.Name, revisions.Items[i].Name)
		}
	}
	return nil, nil
}

func (v *AgentCustomValidator) validate(ctx context.Context, obj *platformv1alpha1.Agent) error {
	if v.Client == nil {
		return fmt.Errorf("agent validator client is not configured")
	}
	allErrs := field.ErrorList{}
	if err := identity.Validate(identity.Agent, obj.Name); err != nil {
		allErrs = append(allErrs, field.Invalid(field.NewPath("metadata", "name"), obj.Name, err.Error()))
	}
	if obj.Spec.AgentSlug != "" {
		if err := identity.ValidateAgentSlug(obj.Spec.AgentSlug); err != nil {
			allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "agentSlug"), obj.Spec.AgentSlug, err.Error()))
		}
		if obj.Spec.AgentSlug == obj.Name {
			allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "agentSlug"), obj.Spec.AgentSlug, "agentSlug must differ from metadata.name"))
		}
	}
	var agents platformv1alpha1.AgentList
	if err := v.Client.List(ctx, &agents); err != nil {
		return fmt.Errorf("list Agents for identifier uniqueness: %w", err)
	}
	for i := range agents.Items {
		other := &agents.Items[i]
		if other.Name == obj.Name {
			continue
		}
		if obj.Spec.AgentSlug != "" && (other.Name == obj.Spec.AgentSlug || other.Spec.AgentSlug == obj.Spec.AgentSlug) {
			allErrs = append(allErrs, field.Duplicate(field.NewPath("spec", "agentSlug"), obj.Spec.AgentSlug))
		}
		if other.Spec.AgentSlug == obj.Name {
			allErrs = append(allErrs, field.Duplicate(field.NewPath("metadata", "name"), obj.Name))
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

	totalWeight := int32(0)
	for i := range obj.Spec.Revisions {
		target := &obj.Spec.Revisions[i]
		path := field.NewPath("spec", "revisions").Index(i)
		revision := &platformv1alpha1.AgentRevision{}
		if err := v.Client.Get(ctx, client.ObjectKey{Name: target.RevisionRef}, revision); err != nil {
			if apierrors.IsNotFound(err) {
				allErrs = append(allErrs, field.NotFound(path.Child("revisionRef"), target.RevisionRef))
				continue
			}
			return fmt.Errorf("get AgentRevision %q: %w", target.RevisionRef, err)
		}
		if revision.Spec.AgentRef != obj.Name {
			allErrs = append(allErrs, field.Invalid(path.Child("revisionRef"), target.RevisionRef, "revision belongs to another Agent"))
		}
		if revision.Spec.LifecycleState == platformv1alpha1.RevisionLifecycleDraft {
			allErrs = append(allErrs, field.Invalid(path.Child("revisionRef"), target.RevisionRef, "Draft revision cannot be activated"))
		}
		if revision.Spec.LifecycleState == platformv1alpha1.RevisionLifecycleDeprecated && target.TrafficWeight != 0 {
			allErrs = append(allErrs, field.Invalid(path.Child("trafficWeight"), target.TrafficWeight, "Deprecated revision must have zero traffic weight"))
		}
		totalWeight += target.TrafficWeight
	}
	if obj.Spec.ServingState == platformv1alpha1.ServingStateOnline {
		if len(obj.Spec.Revisions) == 0 {
			allErrs = append(allErrs, field.Required(field.NewPath("spec", "revisions"), "Online Agent requires at least one revision"))
		}
		if totalWeight != 100 {
			allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "revisions"), totalWeight, "traffic weights must total 100 while Online"))
		}
	}
	if len(allErrs) > 0 {
		return apierrors.NewInvalid(schema.GroupKind{Group: platformv1alpha1.GroupVersion.Group, Kind: "Agent"}, obj.Name, allErrs)
	}
	return nil
}
