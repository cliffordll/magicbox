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

package lifecycle

import platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"

func effectiveAgentLifecycle(agent *platformv1alpha1.Agent) platformv1alpha1.AgentLifecycleStatus {
	if !agent.DeletionTimestamp.IsZero() || agent.Status.LifecycleStatus == platformv1alpha1.AgentLifecycleDeleting {
		return platformv1alpha1.AgentLifecycleDeleting
	}
	if agent.Status.LifecycleStatus != "" {
		return agent.Status.LifecycleStatus
	}
	if agent.Spec.ServingState == platformv1alpha1.ServingStateOnline {
		return platformv1alpha1.AgentLifecycleOnline
	}
	if agent.Spec.ServingState == platformv1alpha1.ServingStateInactive {
		return platformv1alpha1.AgentLifecycleInactive
	}
	return platformv1alpha1.AgentLifecycleOffline
}

func lifecycleAllowsPublish(status platformv1alpha1.AgentLifecycleStatus) bool {
	return status == platformv1alpha1.AgentLifecycleInactive ||
		status == platformv1alpha1.AgentLifecycleOnline || status == platformv1alpha1.AgentLifecycleOffline
}
