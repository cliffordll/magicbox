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
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// AgentSpec defines the desired state of Agent
type AgentSpec struct {
	// agentSlug is the globally unique, readable identifier exposed in public URLs.
	// It is immutable after being assigned. Empty is accepted only for legacy Agents.
	// +optional
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$`
	AgentSlug string `json:"agentSlug,omitempty"`

	// displayName is the human-readable Agent name shown by management clients.
	// +optional
	// +kubebuilder:validation:MaxLength=128
	DisplayName string `json:"displayName,omitempty"`

	// servingState controls whether new routes may be bound to this Agent.
	// +kubebuilder:default=Inactive
	ServingState ServingState `json:"servingState"`

	// runtimeState is the desired aggregate state of this Agent's runtimes.
	// +kubebuilder:default=Stopped
	RuntimeState RuntimeState `json:"runtimeState"`

	// runtimeAllocationMode controls how requests without a Runtime ID are routed.
	// exclusive creates a sticky Route with one exclusively claimed Runtime;
	// shared load-balances requests across Ready pool Runtimes without creating a Route.
	// +optional
	// +kubebuilder:default=shared
	RuntimeAllocationMode AgentRuntimeAllocationMode `json:"runtimeAllocationMode,omitempty"`

	// revisions lists the immutable revisions managed by this Agent.
	// +listType=map
	// +listMapKey=revisionRef
	// +optional
	Revisions []AgentRevisionTarget `json:"revisions,omitempty"`

	// placementPolicy controls placement of this Agent's runtimes.
	// +kubebuilder:default=PackByRevision
	PlacementPolicy PlacementPolicy `json:"placementPolicy"`

	// workerPoolRef is the metadata.name of the WorkerPool used by this Agent.
	// +kubebuilder:validation:MinLength=1
	WorkerPoolRef string `json:"workerPoolRef"`
}

// AgentStatus defines the observed state of Agent.
type AgentStatus struct {
	// observedGeneration is the most recent generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// activeRevisions contains revisions currently retaining runtimes.
	// +listType=set
	// +optional
	ActiveRevisions []string `json:"activeRevisions,omitempty"`

	// readyReplicas is the number of routable runtimes across all revisions.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// lifecycleStatus is the current Agent-level offline, restore, or delete workflow state.
	// +optional
	LifecycleStatus AgentLifecycleStatus `json:"lifecycleStatus,omitempty"`

	// currentOperationID identifies the active Agent lifecycle operation.
	// +optional
	CurrentOperationID string `json:"currentOperationID,omitempty"`

	// offlineSnapshot preserves the last online traffic and replica targets for restore.
	// +optional
	OfflineSnapshot *AgentOfflineSnapshot `json:"offlineSnapshot,omitempty"`

	// conditions represent the current state of the Agent resource.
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

// AgentOfflineRevisionSnapshot preserves one Revision target across an Agent offline operation.
type AgentOfflineRevisionSnapshot struct {
	RevisionRef   string `json:"revisionRef"`
	TrafficWeight int32  `json:"trafficWeight"`
	Replicas      int32  `json:"replicas"`
}

// AgentOfflineSnapshot is the durable restore point captured before an Agent is taken offline.
type AgentOfflineSnapshot struct {
	OperationID   string                         `json:"operationID"`
	RuntimeState  RuntimeState                   `json:"runtimeState"`
	RuntimeAction AgentRuntimeAction             `json:"runtimeAction"`
	Revisions     []AgentOfflineRevisionSnapshot `json:"revisions"`
	CapturedAt    metav1.Time                    `json:"capturedAt"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Slug",type=string,JSONPath=`.spec.agentSlug`
// +kubebuilder:printcolumn:name="Serving",type=string,JSONPath=`.spec.servingState`
// +kubebuilder:printcolumn:name="Runtime",type=string,JSONPath=`.spec.runtimeState`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// Agent is the Schema for the agents API
type Agent struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Agent
	// +required
	Spec AgentSpec `json:"spec"`

	// status defines the observed state of Agent
	// +optional
	Status AgentStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AgentList contains a list of Agent
type AgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Agent `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Agent{}, &AgentList{})
		return nil
	})
}
