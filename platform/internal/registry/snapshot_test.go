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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
)

func TestBuildAgentRoutingIncludesOnlyAttachedRevisions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	agent := &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: testRegistryAgentID, ResourceVersion: "25"},
		Spec: platformv1alpha1.AgentSpec{
			ServingState: platformv1alpha1.ServingStateOnline,
			RuntimeState: platformv1alpha1.RuntimeStateRunning,
			Revisions: []platformv1alpha1.AgentRevisionTarget{
				{RevisionRef: testRegistryRevisionID, Replicas: 1, TrafficWeight: 100},
			},
		},
	}
	revision := &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: testRegistryRevisionID},
		Spec: platformv1alpha1.AgentRevisionSpec{
			AgentRef: agent.Name, Version: "V3", LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
		},
	}
	historical := revision.DeepCopy()
	historical.Name = "rev-chat-v2"
	historical.Spec.Version = "V2"
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(revision, historical).Build()
	record, err := BuildAgentRouting(ctx, reader, agent, false)
	if err != nil {
		t.Fatal(err)
	}
	if record.ResourceVersion != "25" || len(record.Revisions) != 1 ||
		record.Revisions[0].Version != "V3" || record.Revisions[0].TrafficWeight != 100 {
		t.Fatalf("unexpected Agent route: %#v", record)
	}
}
