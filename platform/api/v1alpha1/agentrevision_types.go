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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// AgentRevisionZeroTrafficAction describes the Runtime disposition when a
// Revision receives no traffic. Delete is terminal for the Revision; Stop is
// reversible and keeps the Runtime identity available for later activation.
// +kubebuilder:validation:Enum=Keep;Stop;Delete
type AgentRevisionZeroTrafficAction string

const (
	AgentRevisionZeroTrafficActionKeep   AgentRevisionZeroTrafficAction = "Keep"
	AgentRevisionZeroTrafficActionStop   AgentRevisionZeroTrafficAction = "Stop"
	AgentRevisionZeroTrafficActionDelete AgentRevisionZeroTrafficAction = "Delete"
)

// AgentRevisionRuntimeAction is an explicit operation requested for one
// Runtime. It does not change the lifecycle disposition of sibling Runtimes.
// +kubebuilder:validation:Enum=Stop;Delete
type AgentRevisionRuntimeAction string

const (
	AgentRevisionRuntimeActionStop   AgentRevisionRuntimeAction = "Stop"
	AgentRevisionRuntimeActionDelete AgentRevisionRuntimeAction = "Delete"
)

// AgentRevisionRuntimePhase is the Revision-level observed snapshot of one
// associated Runtime. AgentRuntime remains the authoritative detailed record.
// +kubebuilder:validation:Enum=Pending;Assigned;Starting;Running;Draining;Stopping;Paused;Stopped;Deleting;Deleted;Failed;Reassigning
type AgentRevisionRuntimePhase string

const (
	AgentRevisionRuntimePhasePending     AgentRevisionRuntimePhase = "Pending"
	AgentRevisionRuntimePhaseAssigned    AgentRevisionRuntimePhase = "Assigned"
	AgentRevisionRuntimePhaseStarting    AgentRevisionRuntimePhase = "Starting"
	AgentRevisionRuntimePhaseRunning     AgentRevisionRuntimePhase = "Running"
	AgentRevisionRuntimePhaseDraining    AgentRevisionRuntimePhase = "Draining"
	AgentRevisionRuntimePhaseStopping    AgentRevisionRuntimePhase = "Stopping"
	AgentRevisionRuntimePhasePaused      AgentRevisionRuntimePhase = "Paused"
	AgentRevisionRuntimePhaseStopped     AgentRevisionRuntimePhase = "Stopped"
	AgentRevisionRuntimePhaseDeleting    AgentRevisionRuntimePhase = "Deleting"
	AgentRevisionRuntimePhaseDeleted     AgentRevisionRuntimePhase = "Deleted"
	AgentRevisionRuntimePhaseFailed      AgentRevisionRuntimePhase = "Failed"
	AgentRevisionRuntimePhaseReassigning AgentRevisionRuntimePhase = "Reassigning"
)

// AgentRevisionRuntimeTarget records a requested operation for a specific
// AgentRuntime. RuntimeRef is the AgentRuntime metadata.name.
type AgentRevisionRuntimeTarget struct {
	// runtimeRef is the metadata.name of the AgentRuntime.
	// +kubebuilder:validation:MinLength=1
	RuntimeRef string `json:"runtimeRef"`

	// action is the desired operation for this Runtime.
	Action AgentRevisionRuntimeAction `json:"action"`
}

// AgentRevisionRuntimeStatus is the latest observed state of one associated Runtime.
type AgentRevisionRuntimeStatus struct {
	// runtimeRef is the metadata.name of the AgentRuntime.
	// +kubebuilder:validation:MinLength=1
	RuntimeRef string `json:"runtimeRef"`

	// phase is the latest observed Runtime lifecycle phase, including Deleted
	// after the AgentRuntime object has been removed.
	Phase AgentRevisionRuntimePhase `json:"phase"`

	// lastError is the latest safe-to-display error for this Runtime operation.
	// +optional
	LastError string `json:"lastError,omitempty"`
}

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// AgentRevisionSpec defines the desired state of AgentRevision
type AgentRevisionSpec struct {
	// agentRef is the metadata.name of the owning Agent.
	// +kubebuilder:validation:MinLength=1
	AgentRef string `json:"agentRef"`

	// version is unique among revisions belonging to the same Agent.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?$`
	Version string `json:"version"`

	// image is the Runtime artifact image or image-like artifact identifier.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// runtimeSpecRef identifies a trusted Runtime launch specification.
	// +kubebuilder:validation:MinLength=1
	RuntimeSpecRef string `json:"runtimeSpecRef"`

	// parameters are immutable non-secret Runtime launch parameters interpreted by the trusted Runtime Spec.
	// +kubebuilder:validation:MaxProperties=64
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`

	// configRef references a ConfigMap in the configured workload namespace.
	// +optional
	ConfigRef *corev1.LocalObjectReference `json:"configRef,omitempty"`

	// secretRefs reference Secrets in the configured workload namespace.
	// +listType=map
	// +listMapKey=name
	// +optional
	SecretRefs []corev1.LocalObjectReference `json:"secretRefs,omitempty"`

	// businessEndpoints documents known Runtime business endpoints for clients and tooling.
	// Dispatcher transparently accepts safe business paths even when this list is empty.
	// +listType=map
	// +listMapKey=name
	// +optional
	BusinessEndpoints []BusinessEndpoint `json:"businessEndpoints,omitempty"`

	// lifecycleState is the publication state of this revision.
	// +kubebuilder:default=Draft
	LifecycleState RevisionLifecycleState `json:"lifecycleState"`

	// zeroTrafficAction records the desired Runtime disposition when this
	// Revision has no traffic. Omitted on legacy objects; Delete is terminal.
	// +optional
	ZeroTrafficAction AgentRevisionZeroTrafficAction `json:"zeroTrafficAction,omitempty"`

	// runtimeActions records explicit per-Runtime Stop/Delete requests. The
	// action is scoped to runtimeRef and does not delete the whole Revision.
	// +listType=map
	// +listMapKey=runtimeRef
	// +optional
	RuntimeActions []AgentRevisionRuntimeTarget `json:"runtimeActions,omitempty"`
}

// AgentRevisionStatus defines the observed state of AgentRevision.
type AgentRevisionStatus struct {
	// observedGeneration is the most recent generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// conditions represent the current state of the AgentRevision resource.
	// Each condition has a unique type and reflects the status of a specific aspect of the resource.
	//
	// Standard condition types include:
	// - "Available": the resource is fully functional
	// - "Progressing": the resource is being created or updated
	// - "Degraded": the resource failed to reach or maintain its desired state
	//
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// runtimes records the latest observed phase for Runtime instances associated
	// with this Revision. AgentRuntime remains the detailed source of truth.
	// +listType=map
	// +listMapKey=runtimeRef
	// +optional
	Runtimes []AgentRevisionRuntimeStatus `json:"runtimes,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agentRef`
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.version`
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.spec.lifecycleState`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// AgentRevision is the Schema for the agentrevisions API
type AgentRevision struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of AgentRevision
	// +required
	Spec AgentRevisionSpec `json:"spec"`

	// status defines the observed state of AgentRevision
	// +optional
	Status AgentRevisionStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AgentRevisionList contains a list of AgentRevision
type AgentRevisionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AgentRevision `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &AgentRevision{}, &AgentRevisionList{})
		return nil
	})
}
