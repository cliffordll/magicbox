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

// ServingState controls whether an Agent accepts new route bindings.
// +kubebuilder:validation:Enum=Inactive;Online;Offline
type ServingState string

const (
	ServingStateInactive ServingState = "Inactive"
	ServingStateOnline   ServingState = "Online"
	ServingStateOffline  ServingState = "Offline"
)

// RuntimeState is the desired aggregate process state of an Agent.
// +kubebuilder:validation:Enum=Running;Paused;Stopped
type RuntimeState string

const (
	RuntimeStateRunning RuntimeState = "Running"
	RuntimeStatePaused  RuntimeState = "Paused"
	RuntimeStateStopped RuntimeState = "Stopped"
)

// AgentLifecycleStatus is the externally observable Agent-level workflow state.
// +kubebuilder:validation:Enum=Inactive;Online;Offlining;Offline;Restoring;Failed;Deleting
type AgentLifecycleStatus string

const (
	AgentLifecycleInactive  AgentLifecycleStatus = "Inactive"
	AgentLifecycleOnline    AgentLifecycleStatus = "Online"
	AgentLifecycleOfflining AgentLifecycleStatus = "Offlining"
	AgentLifecycleOffline   AgentLifecycleStatus = "Offline"
	AgentLifecycleRestoring AgentLifecycleStatus = "Restoring"
	AgentLifecycleFailed    AgentLifecycleStatus = "Failed"
	AgentLifecycleDeleting  AgentLifecycleStatus = "Deleting"
)

// AgentRuntimeAction controls what an Agent offline operation does with its Runtimes.
// +kubebuilder:validation:Enum=keep;stop;delete
type AgentRuntimeAction string

const (
	AgentRuntimeActionKeep   AgentRuntimeAction = "keep"
	AgentRuntimeActionStop   AgentRuntimeAction = "stop"
	AgentRuntimeActionDelete AgentRuntimeAction = "delete"
)

// AgentRuntimeAllocationMode controls whether requests receive an exclusive Runtime
// or share a Ready pool Runtime.
// +kubebuilder:validation:Enum=exclusive;shared
type AgentRuntimeAllocationMode string

const (
	AgentRuntimeAllocationExclusive AgentRuntimeAllocationMode = "exclusive"
	AgentRuntimeAllocationShared    AgentRuntimeAllocationMode = "shared"
)

// PlacementPolicy controls how runtimes are placed across Worker Pods.
// +kubebuilder:validation:Enum=PackByRevision;Spread
type PlacementPolicy string

const (
	PlacementPolicyPackByRevision PlacementPolicy = "PackByRevision"
	PlacementPolicySpread         PlacementPolicy = "Spread"
)

// RevisionLifecycleState describes the publication state of an AgentRevision.
// +kubebuilder:validation:Enum=Draft;Published;Deprecated
type RevisionLifecycleState string

const (
	RevisionLifecycleDraft      RevisionLifecycleState = "Draft"
	RevisionLifecyclePublished  RevisionLifecycleState = "Published"
	RevisionLifecycleDeprecated RevisionLifecycleState = "Deprecated"
)

// AgentRuntimePhase describes the observed AgentRuntime lifecycle phase.
// +kubebuilder:validation:Enum=Pending;Assigned;Starting;Running;Draining;Stopping;Paused;Stopped;Deleting;Failed;Reassigning
type AgentRuntimePhase string

const (
	AgentRuntimePhasePending     AgentRuntimePhase = "Pending"
	AgentRuntimePhaseAssigned    AgentRuntimePhase = "Assigned"
	AgentRuntimePhaseStarting    AgentRuntimePhase = "Starting"
	AgentRuntimePhaseRunning     AgentRuntimePhase = "Running"
	AgentRuntimePhaseDraining    AgentRuntimePhase = "Draining"
	AgentRuntimePhaseStopping    AgentRuntimePhase = "Stopping"
	AgentRuntimePhasePaused      AgentRuntimePhase = "Paused"
	AgentRuntimePhaseStopped     AgentRuntimePhase = "Stopped"
	AgentRuntimePhaseDeleting    AgentRuntimePhase = "Deleting"
	AgentRuntimePhaseFailed      AgentRuntimePhase = "Failed"
	AgentRuntimePhaseReassigning AgentRuntimePhase = "Reassigning"
)

// AgentRevisionTarget configures one revision participating in an Agent.
type AgentRevisionTarget struct {
	// revisionRef is the metadata.name of an AgentRevision.
	// +kubebuilder:validation:MinLength=1
	RevisionRef string `json:"revisionRef"`

	// replicas is the declared warm Pool target for explicit provisioning workflows.
	// It does not limit request-driven Route Runtime creation.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10000
	Replicas int32 `json:"replicas"`

	// trafficWeight is the percentage of new routes assigned to this revision.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	TrafficWeight int32 `json:"trafficWeight"`
}

// BusinessEndpoint documents a public platform path and its Runtime business path.
type BusinessEndpoint struct {
	// name is unique within an AgentRevision.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// platformPath is the path exposed by Dispatcher.
	// +kubebuilder:validation:Pattern=`^/[A-Za-z0-9._~!$&'()*+,;=:@%/-]*$`
	PlatformPath string `json:"platformPath"`

	// runtimePath is a non-internal Runtime business path.
	// +kubebuilder:validation:Pattern=`^/[A-Za-z0-9._~!$&'()*+,;=:@%/-]+$`
	RuntimePath string `json:"runtimePath"`

	// methods is the allowlist of HTTP methods.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:items:Enum=GET;HEAD;OPTIONS;POST;PUT;PATCH;DELETE
	Methods []string `json:"methods"`
}

// WorkerCapacity defines scheduling limits for a Worker Pod.
type WorkerCapacity struct {
	// maxRuntimesPerPod is the maximum number of Runtime processes in one Pod.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	MaxRuntimesPerPod int32 `json:"maxRuntimesPerPod"`

	// maxStreamsPerPod is the maximum number of concurrent streams in one Pod.
	// +kubebuilder:validation:Minimum=1
	MaxStreamsPerPod int32 `json:"maxStreamsPerPod"`
}

// ScaleUpPolicy controls proactive Worker Pod creation and Runtime placement.
type ScaleUpPolicy struct {
	// thresholdPercent is the soft per-Pod Runtime utilization that triggers scale-out.
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	ThresholdPercent int32 `json:"thresholdPercent,omitempty"`

	// placementTargetPercent is the preferred utilization for newly selected Worker Pods.
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	PlacementTargetPercent int32 `json:"placementTargetPercent,omitempty"`
}

// ScaleDownPolicy controls idle Worker Pod retention.
type ScaleDownPolicy struct {
	// minIdlePods is the number of warm idle Pods to retain.
	// +kubebuilder:validation:Minimum=0
	MinIdlePods int32 `json:"minIdlePods,omitempty"`

	// idleTTLSeconds is the minimum idle duration before a Pod can be removed.
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=0
	IdleTTLSeconds int32 `json:"idleTTLSeconds,omitempty"`
}
