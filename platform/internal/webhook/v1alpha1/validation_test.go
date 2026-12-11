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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
)

func TestDefaults(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	agent := &platformv1alpha1.Agent{}
	if err := (&AgentCustomDefaulter{}).Default(ctx, agent); err != nil {
		t.Fatalf("default Agent: %v", err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateInactive ||
		agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateStopped ||
		agent.Spec.PlacementPolicy != platformv1alpha1.PlacementPolicyPackByRevision {
		t.Fatalf("unexpected Agent defaults: %#v", agent.Spec)
	}

	revision := &platformv1alpha1.AgentRevision{}
	if err := (&AgentRevisionCustomDefaulter{}).Default(ctx, revision); err != nil {
		t.Fatalf("default AgentRevision: %v", err)
	}
	if revision.Spec.LifecycleState != platformv1alpha1.RevisionLifecycleDraft {
		t.Fatalf("unexpected AgentRevision lifecycle default: %q", revision.Spec.LifecycleState)
	}

	runtimeObj := &platformv1alpha1.AgentRuntime{}
	if err := (&AgentRuntimeCustomDefaulter{}).Default(ctx, runtimeObj); err != nil {
		t.Fatalf("default AgentRuntime: %v", err)
	}
	if runtimeObj.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped ||
		runtimeObj.Spec.PlacementPolicy != platformv1alpha1.PlacementPolicyPackByRevision ||
		runtimeObj.Spec.AllocationMode != platformv1alpha1.RuntimeAllocationPool {
		t.Fatalf("unexpected AgentRuntime defaults: %#v", runtimeObj.Spec)
	}

	pool := &platformv1alpha1.WorkerPool{}
	if err := (&WorkerPoolCustomDefaulter{}).Default(ctx, pool); err != nil {
		t.Fatalf("default WorkerPool: %v", err)
	}
	if pool.Spec.MinReplicas != 0 || pool.Spec.MaxReplicas != 10 || pool.Spec.ScaleDownPolicy.IdleTTLSeconds != 0 ||
		pool.Spec.ScaleUpPolicy.ThresholdPercent != 100 ||
		pool.Spec.ScaleUpPolicy.PlacementTargetPercent != 100 {
		t.Fatalf("unexpected WorkerPool defaults: %#v", pool.Spec)
	}
}

func TestWorkerPoolValidation(t *testing.T) {
	t.Parallel()
	pool := validWorkerPool()
	pool.Spec.MinReplicas = 3
	pool.Spec.MaxReplicas = 2
	if err := validateWorkerPool(pool); err == nil {
		t.Fatal("expected minReplicas greater than maxReplicas to be rejected")
	}

	pool.Spec.MinReplicas = 1
	pool.Spec.ScaleDownPolicy.MinIdlePods = 3
	if err := validateWorkerPool(pool); err == nil {
		t.Fatal("expected minIdlePods greater than maxReplicas to be rejected")
	}
}

func TestAgentRevisionValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	agent := validAgent()
	existing := validRevision()
	c := newFakeClient(t, agent, existing)
	validator := &AgentRevisionCustomValidator{Client: c}

	duplicate := validRevision()
	duplicate.Name = "rev-chat-v1-copy"
	if _, err := validator.ValidateCreate(ctx, duplicate); err == nil {
		t.Fatal("expected duplicate Agent version to be rejected")
	}

	updated := existing.DeepCopy()
	updated.Spec.Image = "example.invalid/chat:v2"
	if _, err := validator.ValidateUpdate(ctx, existing, updated); err == nil {
		t.Fatal("expected Published AgentRevision business fields to be immutable")
	}

	deprecated := existing.DeepCopy()
	deprecated.Spec.LifecycleState = platformv1alpha1.RevisionLifecycleDeprecated
	if _, err := validator.ValidateUpdate(ctx, existing, deprecated); err != nil {
		t.Fatalf("expected Published to Deprecated transition to be accepted: %v", err)
	}
	operational := existing.DeepCopy()
	operational.Spec.ZeroTrafficAction = platformv1alpha1.AgentRevisionZeroTrafficActionDelete
	operational.Spec.RuntimeActions = []platformv1alpha1.AgentRevisionRuntimeTarget{{
		RuntimeRef: "rt-chat-1", Action: platformv1alpha1.AgentRevisionRuntimeActionDelete,
	}}
	if _, err := validator.ValidateUpdate(ctx, existing, operational); err != nil {
		t.Fatalf("expected lifecycle fields on a Published Revision to be mutable: %v", err)
	}
	if _, err := validator.ValidateDelete(ctx, existing); err != nil {
		t.Fatalf("expected unreferenced AgentRevision deletion to be accepted: %v", err)
	}

	invalidRuntimeConfig := validRevision()
	invalidRuntimeConfig.Name = "rev-chat-v3"
	invalidRuntimeConfig.Spec.Version = "v3"
	invalidRuntimeConfig.Spec.Parameters = map[string]string{"1bad": "value"}
	invalidRuntimeConfig.Spec.ConfigRef = &corev1.LocalObjectReference{Name: "INVALID"}
	invalidRuntimeConfig.Spec.SecretRefs = []corev1.LocalObjectReference{{Name: "shared"}, {Name: "shared"}}
	if _, err := validator.ValidateCreate(ctx, invalidRuntimeConfig); err == nil {
		t.Fatal("expected invalid Runtime parameters and references to be rejected")
	}

	unsafePath := validRevision()
	unsafePath.Name = "rev-chat-v2"
	unsafePath.Spec.Version = "v2"
	unsafePath.Spec.BusinessEndpoints = []platformv1alpha1.BusinessEndpoint{{
		Name: "unsafe", PlatformPath: "/unsafe", RuntimePath: "/api/../internal/status", Methods: []string{"GET"},
	}}
	if _, err := validator.ValidateCreate(ctx, unsafePath); err == nil {
		t.Fatal("expected Runtime API traversal path to be rejected")
	}
}

func TestAgentValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := validWorkerPool()
	revision := validRevision()
	c := newFakeClient(t, pool, revision)
	validator := &AgentCustomValidator{Client: c}

	agent := validAgent()
	agent.Spec.ServingState = platformv1alpha1.ServingStateOnline
	agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateRunning
	agent.Spec.Revisions = []platformv1alpha1.AgentRevisionTarget{{
		RevisionRef: revision.Name, Replicas: 1, TrafficWeight: 100,
	}}
	if _, err := validator.ValidateCreate(ctx, agent); err != nil {
		t.Fatalf("expected valid online Agent to be accepted: %v", err)
	}

	agent.Spec.Revisions[0].TrafficWeight = 50
	if _, err := validator.ValidateCreate(ctx, agent); err == nil {
		t.Fatal("expected online Agent weights not totaling 100 to be rejected")
	}

	invalidName := validAgent()
	invalidName.Name = "agent-without-required-prefix"
	if _, err := validator.ValidateCreate(ctx, invalidName); err == nil {
		t.Fatal("expected Agent ID without ag- prefix to be rejected")
	}

	existing := validAgent()
	existing.Spec.AgentSlug = "customer-service"
	uniqueClient := newFakeClient(t, pool, existing)
	uniqueValidator := &AgentCustomValidator{Client: uniqueClient}
	duplicate := validAgent()
	duplicate.Name = "ag-other"
	duplicate.Spec.AgentSlug = "customer-service"
	if _, err := uniqueValidator.ValidateCreate(ctx, duplicate); err == nil {
		t.Fatal("expected duplicate Agent slug to be rejected")
	}
	changed := existing.DeepCopy()
	changed.Spec.AgentSlug = "renamed-agent"
	if _, err := uniqueValidator.ValidateUpdate(ctx, existing, changed); err == nil {
		t.Fatal("expected assigned Agent slug to be immutable")
	}
}

func TestAgentRuntimeValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := validWorkerPool()
	agent := validAgent()
	revision := validRevision()
	c := newFakeClient(t, pool, agent, revision)
	validator := &AgentRuntimeCustomValidator{Client: c}

	runtimeObj := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-chat-1"},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AgentRef: agent.Name, RevisionRef: revision.Name, WorkerPoolRef: pool.Name,
			PlacementPolicy: platformv1alpha1.PlacementPolicyPackByRevision,
			DesiredState:    platformv1alpha1.RuntimeStateRunning,
		},
	}
	if _, err := validator.ValidateCreate(ctx, runtimeObj); err != nil {
		t.Fatalf("expected valid AgentRuntime to be accepted: %v", err)
	}

	changedIdentity := runtimeObj.DeepCopy()
	changedIdentity.Spec.RevisionRef = "rev-other"
	if _, err := validator.ValidateUpdate(ctx, runtimeObj, changedIdentity); err == nil {
		t.Fatal("expected AgentRuntime revisionRef mutation to be rejected")
	}

	changedAllocation := runtimeObj.DeepCopy()
	changedAllocation.Spec.AllocationMode = platformv1alpha1.RuntimeAllocationRoute
	if _, err := validator.ValidateUpdate(ctx, runtimeObj, changedAllocation); err == nil {
		t.Fatal("expected AgentRuntime allocationMode mutation to be rejected")
	}

	runtimeObj.Spec.WorkerPoolRef = "wp-missing"
	if _, err := validator.ValidateCreate(ctx, runtimeObj); err == nil {
		t.Fatal("expected missing WorkerPool to be rejected")
	}
}

func newFakeClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Platform scheme: %v", err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func validWorkerPool() *platformv1alpha1.WorkerPool {
	return &platformv1alpha1.WorkerPool{
		ObjectMeta: metav1.ObjectMeta{Name: "wp-default"},
		Spec: platformv1alpha1.WorkerPoolSpec{
			ManagerImage: "example.invalid/mboxmgr:v1",
			NginxImage:   "example.invalid/worker-nginx:v1",
			MinReplicas:  1,
			MaxReplicas:  2,
			Capacity: platformv1alpha1.WorkerCapacity{
				MaxRuntimesPerPod: 4,
				MaxStreamsPerPod:  32,
			},
		},
	}
}

func validAgent() *platformv1alpha1.Agent {
	return &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: "ag-chat"},
		Spec: platformv1alpha1.AgentSpec{
			ServingState:    platformv1alpha1.ServingStateOffline,
			RuntimeState:    platformv1alpha1.RuntimeStateStopped,
			PlacementPolicy: platformv1alpha1.PlacementPolicyPackByRevision,
			WorkerPoolRef:   "wp-default",
		},
	}
}

func validRevision() *platformv1alpha1.AgentRevision {
	return &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "rev-chat-v1"},
		Spec: platformv1alpha1.AgentRevisionSpec{
			AgentRef:       "ag-chat",
			Version:        "v1",
			Image:          "example.invalid/chat:v1",
			RuntimeSpecRef: "agent-python-v1",
			LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
		},
	}
}
