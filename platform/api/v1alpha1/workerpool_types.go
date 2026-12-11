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

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// WorkerPoolSpec defines the desired state of WorkerPool
type WorkerPoolSpec struct {
	// managerImage is the MagicBox Manager container image.
	// +kubebuilder:validation:MinLength=1
	ManagerImage string `json:"managerImage"`

	// nginxImage is the Worker Nginx container image.
	// +kubebuilder:validation:MinLength=1
	NginxImage string `json:"nginxImage"`

	// minReplicas is the minimum number of Worker Pods.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10000
	MinReplicas int32 `json:"minReplicas"`

	// maxReplicas is the maximum number of Worker Pods.
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	MaxReplicas int32 `json:"maxReplicas"`

	// capacity contains per-Pod scheduling limits.
	Capacity WorkerCapacity `json:"capacity"`

	// scaleUpPolicy controls proactive Worker creation and new Runtime placement.
	// +optional
	ScaleUpPolicy ScaleUpPolicy `json:"scaleUpPolicy,omitempty"`

	// scaleDownPolicy controls idle Worker retention.
	// +optional
	ScaleDownPolicy ScaleDownPolicy `json:"scaleDownPolicy,omitempty"`

	// podTemplate is an optional complete Pod template merged into Worker Pods.
	// When omitted, the Controller builds the Pod from the WorkerPool images.
	// +optional
	PodTemplate *corev1.PodTemplateSpec `json:"podTemplate,omitempty"`
}

// WorkerPoolStatus defines the observed state of WorkerPool.
type WorkerPoolStatus struct {
	// readyPods is the number of Worker Pods ready for scheduling.
	// +optional
	ReadyPods int32 `json:"readyPods,omitempty"`

	// activePods is the number of Worker Pods hosting runtimes.
	// +optional
	ActivePods int32 `json:"activePods,omitempty"`

	// idlePods is the number of empty ready Worker Pods.
	// +optional
	IdlePods int32 `json:"idlePods,omitempty"`

	// drainingPods is the number of Worker Pods excluded from new scheduling.
	// +optional
	DrainingPods int32 `json:"drainingPods,omitempty"`

	// notReadyPods is the number of Worker Pods that are not ready for scheduling.
	// +optional
	NotReadyPods int32 `json:"notReadyPods,omitempty"`

	// configuredRuntimeLimit is the ready Pod count multiplied by the configured per-Pod limit.
	// +optional
	ConfiguredRuntimeLimit int32 `json:"configuredRuntimeLimit,omitempty"`

	// measuredStableRuntimeLimit is populated by administrator capacity validation imports.
	// Zero means no measured result has been imported.
	// +optional
	MeasuredStableRuntimeLimit int32 `json:"measuredStableRuntimeLimit,omitempty"`

	// activeRuntimes is the number of non-Stopped Runtime reservations on Worker Pods.
	// +optional
	ActiveRuntimes int32 `json:"activeRuntimes,omitempty"`

	// availableRuntimeSlots is the sum reported by ready Managers.
	// +optional
	AvailableRuntimeSlots int32 `json:"availableRuntimeSlots,omitempty"`

	// cpuLimitMilli is the aggregate CPU limit of current Worker Pods.
	// +optional
	CPULimitMilli int64 `json:"cpuLimitMilli,omitempty"`

	// memoryLimitBytes is the aggregate memory limit of current Worker Pods.
	// +optional
	MemoryLimitBytes int64 `json:"memoryLimitBytes,omitempty"`

	// managerOverheadBytes is reserved for imported Manager overhead observations.
	// +optional
	ManagerOverheadBytes int64 `json:"managerOverheadBytes,omitempty"`

	// observedGeneration is the most recent generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// conditions represent the current state of the WorkerPool resource.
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
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyPods`
// +kubebuilder:printcolumn:name="Active",type=integer,JSONPath=`.status.activePods`
// +kubebuilder:printcolumn:name="Idle",type=integer,JSONPath=`.status.idlePods`
// +kubebuilder:printcolumn:name="Draining",type=integer,JSONPath=`.status.drainingPods`
// +kubebuilder:printcolumn:name="NotReady",type=integer,JSONPath=`.status.notReadyPods`
// +kubebuilder:printcolumn:name="Min",type=integer,JSONPath=`.spec.minReplicas`
// +kubebuilder:printcolumn:name="Max",type=integer,JSONPath=`.spec.maxReplicas`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// WorkerPool is the Schema for the workerpools API
type WorkerPool struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of WorkerPool
	// +required
	Spec WorkerPoolSpec `json:"spec"`

	// status defines the observed state of WorkerPool
	// +optional
	Status WorkerPoolStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// WorkerPoolList contains a list of WorkerPool
type WorkerPoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []WorkerPool `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &WorkerPool{}, &WorkerPoolList{})
		return nil
	})
}
