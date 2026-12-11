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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
)

func TestCanRepairAgentLifecycleOnline(t *testing.T) {
	readyRuntime := func(name, revision string, allocation platformv1alpha1.RuntimeAllocationMode) platformv1alpha1.AgentRuntime {
		return platformv1alpha1.AgentRuntime{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: platformv1alpha1.AgentRuntimeSpec{
				AllocationMode: allocation,
				RevisionRef:    revision,
				DesiredState:   platformv1alpha1.RuntimeStateRunning,
			},
			Status: platformv1alpha1.AgentRuntimeStatus{
				Phase: platformv1alpha1.AgentRuntimePhaseRunning, AcceptingRequests: true,
			},
		}
	}
	baseAgent := func() *platformv1alpha1.Agent {
		return &platformv1alpha1.Agent{
			Spec: platformv1alpha1.AgentSpec{
				ServingState: platformv1alpha1.ServingStateOnline,
				RuntimeState: platformv1alpha1.RuntimeStateRunning,
				Revisions: []platformv1alpha1.AgentRevisionTarget{{
					RevisionRef: "rev-v2", Replicas: 1, TrafficWeight: 100,
				}},
			},
			Status: platformv1alpha1.AgentStatus{LifecycleStatus: platformv1alpha1.AgentLifecycleInactive},
		}
	}

	tests := []struct {
		name     string
		agent    *platformv1alpha1.Agent
		runtimes []platformv1alpha1.AgentRuntime
		want     bool
	}{
		{
			name:  "single ready pool revision",
			agent: baseAgent(),
			runtimes: []platformv1alpha1.AgentRuntime{
				readyRuntime("rt-v2", "rev-v2", platformv1alpha1.RuntimeAllocationPool),
			},
			want: true,
		},
		{
			name: "split traffic across ready revisions",
			agent: func() *platformv1alpha1.Agent {
				agent := baseAgent()
				agent.Spec.Revisions = []platformv1alpha1.AgentRevisionTarget{
					{RevisionRef: "rev-v2", Replicas: 1, TrafficWeight: 50},
					{RevisionRef: "rev-v3", Replicas: 1, TrafficWeight: 50},
				}
				return agent
			}(),
			runtimes: []platformv1alpha1.AgentRuntime{
				readyRuntime("rt-v2", "rev-v2", platformv1alpha1.RuntimeAllocationPool),
				readyRuntime("rt-v3", "rev-v3", platformv1alpha1.RuntimeAllocationPool),
			},
			want: true,
		},
		{
			name: "exclusive agent may provision runtime on demand",
			agent: func() *platformv1alpha1.Agent {
				agent := baseAgent()
				agent.Spec.RuntimeAllocationMode = platformv1alpha1.AgentRuntimeAllocationExclusive
				agent.Spec.Revisions[0].Replicas = 0
				return agent
			}(),
			want: true,
		},
		{
			name:  "route runtime does not satisfy pool replica target",
			agent: baseAgent(),
			runtimes: []platformv1alpha1.AgentRuntime{
				readyRuntime("rt-v2-route", "rev-v2", platformv1alpha1.RuntimeAllocationRoute),
			},
			want: false,
		},
		{
			name: "shared agent with zero replicas cannot serve",
			agent: func() *platformv1alpha1.Agent {
				agent := baseAgent()
				agent.Spec.Revisions[0].Replicas = 0
				return agent
			}(),
			want: false,
		},
		{
			name: "split traffic requires every target ready",
			agent: func() *platformv1alpha1.Agent {
				agent := baseAgent()
				agent.Spec.Revisions = []platformv1alpha1.AgentRevisionTarget{
					{RevisionRef: "rev-v2", Replicas: 1, TrafficWeight: 50},
					{RevisionRef: "rev-v3", Replicas: 1, TrafficWeight: 50},
				}
				return agent
			}(),
			runtimes: []platformv1alpha1.AgentRuntime{
				readyRuntime("rt-v2", "rev-v2", platformv1alpha1.RuntimeAllocationPool),
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := canRepairAgentLifecycleOnline(tt.agent, tt.runtimes); got != tt.want {
				t.Fatalf("canRepairAgentLifecycleOnline() = %v, want %v", got, tt.want)
			}
		})
	}
}
