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

package registry

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
)

// BuildAgentRouting projects Kubernetes Agent and revision fields into the Dispatcher record.
func BuildAgentRouting(ctx context.Context, reader client.Reader, agent *platformv1alpha1.Agent, allowMissing bool) (AgentRecord, error) {
	allocationMode := agent.Spec.RuntimeAllocationMode
	if allocationMode == "" {
		allocationMode = platformv1alpha1.AgentRuntimeAllocationShared
	}
	record := AgentRecord{ResourceVersion: agent.ResourceVersion, AgentID: agent.Name, AgentSlug: agent.Spec.AgentSlug, ServingState: string(agent.Spec.ServingState), RuntimeState: string(agent.Spec.RuntimeState), RuntimeAllocationMode: string(allocationMode)}
	for i := range agent.Spec.Revisions {
		target := &agent.Spec.Revisions[i]
		revision := &platformv1alpha1.AgentRevision{}
		if err := reader.Get(ctx, types.NamespacedName{Name: target.RevisionRef}, revision); err != nil {
			if allowMissing && apierrors.IsNotFound(err) {
				continue
			}
			return AgentRecord{}, fmt.Errorf("get AgentRevision %q for Registry: %w", target.RevisionRef, err)
		}
		record.Revisions = append(record.Revisions, RevisionRoute{
			RevisionID: revision.Name, Version: revision.Spec.Version,
			Lifecycle: string(revision.Spec.LifecycleState), Replicas: target.Replicas,
			TrafficWeight: target.TrafficWeight,
		})
	}
	return record, nil
}
