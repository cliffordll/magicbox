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
	"reflect"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"regexp"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/identity"
	"github.com/cliffordll/magicbox/platform/internal/workernginx"
)

var agentrevisionlog = logf.Log.WithName("agentrevision-resource")
var runtimeParameterKeyPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._-]{0,127}$`)

// SetupAgentRevisionWebhookWithManager registers the webhook for AgentRevision in the manager.
func SetupAgentRevisionWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &platformv1alpha1.AgentRevision{}).
		WithValidator(&AgentRevisionCustomValidator{Client: mgr.GetClient()}).
		WithDefaulter(&AgentRevisionCustomDefaulter{}).
		Complete()
}

// +kubebuilder:webhook:path=/mutate-platform-mbox-local-v1alpha1-agentrevision,mutating=true,failurePolicy=fail,sideEffects=None,groups=platform.mbox.local,resources=agentrevisions,verbs=create;update,versions=v1alpha1,name=magentrevision-v1alpha1.kb.io,admissionReviewVersions=v1

// AgentRevisionCustomDefaulter applies API defaults.
// +kubebuilder:object:generate=false
type AgentRevisionCustomDefaulter struct{}

// Default implements webhook.CustomDefaulter.
func (d *AgentRevisionCustomDefaulter) Default(_ context.Context, obj *platformv1alpha1.AgentRevision) error {
	agentrevisionlog.Info("Defaulting AgentRevision", "name", obj.GetName())
	if obj.Spec.LifecycleState == "" {
		obj.Spec.LifecycleState = platformv1alpha1.RevisionLifecycleDraft
	}
	return nil
}

// +kubebuilder:webhook:path=/validate-platform-mbox-local-v1alpha1-agentrevision,mutating=false,failurePolicy=fail,sideEffects=None,groups=platform.mbox.local,resources=agentrevisions,verbs=create;update;delete,versions=v1alpha1,name=vagentrevision-v1alpha1.kb.io,admissionReviewVersions=v1

// AgentRevisionCustomValidator validates references, uniqueness, and immutability.
// +kubebuilder:object:generate=false
type AgentRevisionCustomValidator struct {
	Client client.Client
}

// ValidateCreate implements webhook.CustomValidator.
func (v *AgentRevisionCustomValidator) ValidateCreate(ctx context.Context, obj *platformv1alpha1.AgentRevision) (admission.Warnings, error) {
	agentrevisionlog.Info("Validating AgentRevision creation", "name", obj.GetName())
	return nil, v.validate(ctx, obj)
}

// ValidateUpdate implements webhook.CustomValidator.
func (v *AgentRevisionCustomValidator) ValidateUpdate(ctx context.Context, oldObj, newObj *platformv1alpha1.AgentRevision) (admission.Warnings, error) {
	agentrevisionlog.Info("Validating AgentRevision update", "name", newObj.GetName())
	allErrs := field.ErrorList{}
	if !validRevisionTransition(oldObj.Spec.LifecycleState, newObj.Spec.LifecycleState) {
		allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "lifecycleState"), newObj.Spec.LifecycleState, "invalid lifecycle transition"))
	}
	if oldObj.Spec.LifecycleState != platformv1alpha1.RevisionLifecycleDraft {
		oldBusiness := oldObj.Spec
		newBusiness := newObj.Spec
		oldBusiness.LifecycleState = ""
		newBusiness.LifecycleState = ""
		// Runtime lifecycle intent is mutable operational state, not immutable
		// version content. Keep the published image/configuration immutable while
		// allowing Lifecycle API to persist zero-traffic and per-Runtime actions.
		oldBusiness.ZeroTrafficAction = ""
		newBusiness.ZeroTrafficAction = ""
		oldBusiness.RuntimeActions = nil
		newBusiness.RuntimeActions = nil
		if !reflect.DeepEqual(oldBusiness, newBusiness) {
			allErrs = append(allErrs, field.Forbidden(field.NewPath("spec"), "Published or Deprecated revision business configuration is immutable"))
		}
	}
	if len(allErrs) > 0 {
		return nil, apierrors.NewInvalid(schema.GroupKind{Group: platformv1alpha1.GroupVersion.Group, Kind: "AgentRevision"}, newObj.Name, allErrs)
	}
	return nil, v.validate(ctx, newObj)
}

// ValidateDelete implements webhook.CustomValidator.
func (v *AgentRevisionCustomValidator) ValidateDelete(ctx context.Context, obj *platformv1alpha1.AgentRevision) (admission.Warnings, error) {
	agentrevisionlog.Info("Validating AgentRevision deletion", "name", obj.GetName())
	var agents platformv1alpha1.AgentList
	if err := v.Client.List(ctx, &agents); err != nil {
		return nil, fmt.Errorf("list Agents: %w", err)
	}
	for i := range agents.Items {
		for j := range agents.Items[i].Spec.Revisions {
			if agents.Items[i].Spec.Revisions[j].RevisionRef == obj.Name && agents.Items[i].DeletionTimestamp.IsZero() {
				return nil, fmt.Errorf("agentRevision %q is still referenced by Agent %q", obj.Name, agents.Items[i].Name)
			}
		}
	}
	var runtimes platformv1alpha1.AgentRuntimeList
	if err := v.Client.List(ctx, &runtimes); err != nil {
		return nil, fmt.Errorf("list AgentRuntimes: %w", err)
	}
	for i := range runtimes.Items {
		if runtimes.Items[i].Spec.RevisionRef == obj.Name {
			return nil, fmt.Errorf("agentRevision %q still owns persistent AgentRuntime %q; delete the Runtime explicitly first",
				obj.Name, runtimes.Items[i].Name)
		}
	}
	return nil, nil
}

func (v *AgentRevisionCustomValidator) validate(ctx context.Context, obj *platformv1alpha1.AgentRevision) error {
	if v.Client == nil {
		return fmt.Errorf("agentRevision validator client is not configured")
	}
	allErrs := field.ErrorList{}
	if err := identity.Validate(identity.AgentRevision, obj.Name); err != nil {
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
	var revisions platformv1alpha1.AgentRevisionList
	if err := v.Client.List(ctx, &revisions); err != nil {
		return fmt.Errorf("list AgentRevisions: %w", err)
	}
	for i := range revisions.Items {
		existing := &revisions.Items[i]
		if existing.Name != obj.Name && existing.Spec.AgentRef == obj.Spec.AgentRef && existing.Spec.Version == obj.Spec.Version {
			allErrs = append(allErrs, field.Duplicate(field.NewPath("spec", "version"), obj.Spec.Version))
			break
		}
	}
	parametersPath := field.NewPath("spec", "parameters")
	if len(obj.Spec.Parameters) > 64 {
		allErrs = append(allErrs, field.TooMany(parametersPath, len(obj.Spec.Parameters), 64))
	}
	for key, value := range obj.Spec.Parameters {
		if !runtimeParameterKeyPattern.MatchString(key) {
			allErrs = append(allErrs, field.Invalid(parametersPath.Key(key), key, "must match Runtime parameter key syntax"))
		}
		if len(value) > 4096 {
			allErrs = append(allErrs, field.TooLong(parametersPath.Key(key), value, 4096))
		}
	}
	if obj.Spec.ConfigRef != nil {
		for _, message := range utilvalidation.IsDNS1123Subdomain(obj.Spec.ConfigRef.Name) {
			allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "configRef", "name"), obj.Spec.ConfigRef.Name, message))
		}
	}
	secretRefsPath := field.NewPath("spec", "secretRefs")
	if len(obj.Spec.SecretRefs) > 16 {
		allErrs = append(allErrs, field.TooMany(secretRefsPath, len(obj.Spec.SecretRefs), 16))
	}
	secretNames := make(map[string]struct{}, len(obj.Spec.SecretRefs))
	for index, ref := range obj.Spec.SecretRefs {
		for _, message := range utilvalidation.IsDNS1123Subdomain(ref.Name) {
			allErrs = append(allErrs, field.Invalid(secretRefsPath.Index(index).Child("name"), ref.Name, message))
		}
		if _, exists := secretNames[ref.Name]; exists {
			allErrs = append(allErrs, field.Duplicate(secretRefsPath.Index(index).Child("name"), ref.Name))
		}
		secretNames[ref.Name] = struct{}{}
	}
	for i := range obj.Spec.BusinessEndpoints {
		endpoint := &obj.Spec.BusinessEndpoints[i]
		if err := workernginx.ValidateRuntimePath(endpoint.RuntimePath); err != nil {
			allErrs = append(allErrs, field.Invalid(field.NewPath("spec", "businessEndpoints").Index(i).Child("runtimePath"), endpoint.RuntimePath, err.Error()))
		}
	}
	if len(allErrs) > 0 {
		return apierrors.NewInvalid(schema.GroupKind{Group: platformv1alpha1.GroupVersion.Group, Kind: "AgentRevision"}, obj.Name, allErrs)
	}
	return nil
}

func validRevisionTransition(oldState, newState platformv1alpha1.RevisionLifecycleState) bool {
	if oldState == newState {
		return true
	}
	return oldState == platformv1alpha1.RevisionLifecycleDraft && newState == platformv1alpha1.RevisionLifecyclePublished ||
		oldState == platformv1alpha1.RevisionLifecyclePublished && newState == platformv1alpha1.RevisionLifecycleDeprecated
}
