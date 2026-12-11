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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// RuntimeAllocationMode identifies who owns an AgentRuntime's replica lifecycle.
// +kubebuilder:validation:Enum=Pool;Route
type RuntimeAllocationMode string

const (
	// RuntimeAllocationPool marks a warm Runtime managed by Agent revision replicas.
	RuntimeAllocationPool RuntimeAllocationMode = "Pool"
	// RuntimeAllocationRoute marks an elastic Runtime owned by one exclusive route.
	RuntimeAllocationRoute RuntimeAllocationMode = "Route"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// AgentRuntimeSpec defines the desired state of AgentRuntime
type AgentRuntimeSpec struct {
	// allocationMode controls whether Agent replicas or an exclusive route owns this Runtime.
	// Route-owned Runtime objects do not count toward Agent revision replicas.
	// +kubebuilder:default=Pool
	AllocationMode RuntimeAllocationMode `json:"allocationMode,omitempty"`

	// agentRef is the metadata.name of the owning Agent.
	// +kubebuilder:validation:MinLength=1
	AgentRef string `json:"agentRef"`

	// revisionRef is the metadata.name of the AgentRevision to run.
	// +kubebuilder:validation:MinLength=1
	RevisionRef string `json:"revisionRef"`

	// workerPoolRef is the metadata.name of the eligible WorkerPool.
	// +kubebuilder:validation:MinLength=1
	WorkerPoolRef string `json:"workerPoolRef"`

	// placementPolicy controls placement of this Runtime.
	// +kubebuilder:default=PackByRevision
	PlacementPolicy PlacementPolicy `json:"placementPolicy"`

	// workerSelector further restricts eligible Worker Pods.
	// +optional
	WorkerSelector *metav1.LabelSelector `json:"workerSelector,omitempty"`

	// desiredState is the desired process state.
	// +kubebuilder:default=Running
	DesiredState RuntimeState `json:"desiredState"`
}

// AgentRuntimeStatus defines the observed state of AgentRuntime.
type AgentRuntimeStatus struct {
	// phase is the observed Runtime lifecycle phase.
	// +optional
	Phase AgentRuntimePhase `json:"phase,omitempty"`

	// acceptingRequests reports whether Dispatcher may start another request on this Runtime.
	// +optional
	AcceptingRequests bool `json:"acceptingRequests,omitempty"`

	// activeRequests is the number of business requests currently being proxied.
	// +optional
	ActiveRequests int64 `json:"activeRequests,omitempty"`

	// drainStartedAt records when this Runtime stopped accepting new requests.
	// +optional
	DrainStartedAt *metav1.Time `json:"drainStartedAt,omitempty"`

	// workerPoolRef is the observed WorkerPool binding.
	// +optional
	WorkerPoolRef string `json:"workerPoolRef,omitempty"`

	// workerPodName is the observed Worker Pod name.
	// +optional
	WorkerPodName string `json:"workerPodName,omitempty"`

	// workerPodUID is the immutable identity of the observed Worker Pod instance.
	// +optional
	WorkerPodUID types.UID `json:"workerPodUID,omitempty"`

	// workerPodIP is the observed Worker Pod IP.
	// +optional
	WorkerPodIP string `json:"workerPodIP,omitempty"`

	// managerEndpoint is the Manager control endpoint for this Runtime.
	// +optional
	ManagerEndpoint string `json:"managerEndpoint,omitempty"`

	// dataEndpoint is the Worker Nginx data endpoint for this Runtime.
	// +optional
	DataEndpoint string `json:"dataEndpoint,omitempty"`

	// lastError is the last reconciliation error safe for status display.
	// +optional
	LastError string `json:"lastError,omitempty"`

	// observedGeneration is the most recent generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// conditions represent the current state of the AgentRuntime resource.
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
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agentRef`
// +kubebuilder:printcolumn:name="Revision",type=string,JSONPath=`.spec.revisionRef`
// +kubebuilder:printcolumn:name="Allocation",type=string,JSONPath=`.spec.allocationMode`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Worker",type=string,JSONPath=`.status.workerPodName`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// AgentRuntime is the Schema for the agentruntimes API
type AgentRuntime struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of AgentRuntime
	// +required
	Spec AgentRuntimeSpec `json:"spec"`

	// status defines the observed state of AgentRuntime
	// +optional
	Status AgentRuntimeStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AgentRuntimeList contains a list of AgentRuntime
type AgentRuntimeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AgentRuntime `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &AgentRuntime{}, &AgentRuntimeList{})
		return nil
	})
}
