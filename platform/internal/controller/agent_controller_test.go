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
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

type fakeAgentRegistry struct {
	records []registry.AgentRecord
	removed []string
}

func (f *fakeAgentRegistry) UpsertAgent(_ context.Context, record registry.AgentRecord) error {
	f.records = append(f.records, record)
	return nil
}

func (f *fakeAgentRegistry) RemoveAgent(_ context.Context, agentID string) error {
	f.removed = append(f.removed, agentID)
	return nil
}

var _ = Describe("Agent Controller", func() {
	const (
		agentName    = "ag-phase-five"
		revisionName = "rev-phase-five"
	)
	ctx := context.Background()
	request := reconcile.Request{NamespacedName: types.NamespacedName{Name: agentName}}

	cleanup := func() {
		runtimes := &platformv1alpha1.AgentRuntimeList{}
		Expect(k8sClient.List(ctx, runtimes)).To(Succeed())
		for i := range runtimes.Items {
			if runtimes.Items[i].Spec.AgentRef != agentName {
				continue
			}
			runtimes.Items[i].Finalizers = nil
			Expect(k8sClient.Update(ctx, &runtimes.Items[i])).To(Succeed())
			Expect(clientDeleteIgnoringNotFound(ctx, &runtimes.Items[i])).To(Succeed())
		}
		revision := &platformv1alpha1.AgentRevision{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: revisionName}, revision); err == nil {
			revision.Finalizers = nil
			Expect(k8sClient.Update(ctx, revision)).To(Succeed())
			Expect(clientDeleteIgnoringNotFound(ctx, revision)).To(Succeed())
		}
		agent := &platformv1alpha1.Agent{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: agentName}, agent); err == nil {
			agent.Finalizers = nil
			Expect(k8sClient.Update(ctx, agent)).To(Succeed())
			Expect(clientDeleteIgnoringNotFound(ctx, agent)).To(Succeed())
		}
	}

	AfterEach(cleanup)

	It("creates the declared shared Runtime replicas from Agent revision targets", func() {
		revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: revisionName}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agentName, Version: "v1", Image: testAgentImage, RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: platformv1alpha1.RevisionLifecyclePublished}}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName}, Spec: platformv1alpha1.AgentSpec{ServingState: platformv1alpha1.ServingStateOnline, RuntimeState: platformv1alpha1.RuntimeStateRunning, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID, Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: revision.Name, Replicas: 2}}}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		registryStore := &fakeAgentRegistry{}
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Registry: registryStore}
		for range 4 {
			_, err := reconciler.Reconcile(ctx, request)
			Expect(err).NotTo(HaveOccurred())
		}
		runtimes, err := reconciler.agentRuntimes(ctx, agentName)
		Expect(err).NotTo(HaveOccurred())
		Expect(runtimes).To(HaveLen(2))
		for i := range runtimes {
			Expect(runtimes[i].Spec.AllocationMode).To(Equal(platformv1alpha1.RuntimeAllocationPool))
			Expect(runtimes[i].Spec.RevisionRef).To(Equal(revisionName))
			Expect(runtimes[i].Spec.DesiredState).To(Equal(platformv1alpha1.RuntimeStateRunning))
		}
		Expect(k8sClient.Get(ctx, request.NamespacedName, agent)).To(Succeed())
		Expect(agent.Status.ReadyReplicas).To(Equal(int32(0)))
		Expect(registryStore.records).NotTo(BeEmpty())
		lastRecord := registryStore.records[len(registryStore.records)-1]
		Expect(lastRecord.Revisions).To(HaveLen(1))
		Expect(lastRecord.Revisions[0].RevisionID).To(Equal(revisionName))
	})

	It("prewarms declared shared Runtime replicas while Agent is Inactive", func() {
		revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: revisionName}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agentName, Version: "v1", Image: testAgentImage, RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: platformv1alpha1.RevisionLifecyclePublished}}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName}, Spec: platformv1alpha1.AgentSpec{ServingState: platformv1alpha1.ServingStateInactive, RuntimeState: platformv1alpha1.RuntimeStateRunning, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID, Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: revision.Name, Replicas: 1, TrafficWeight: 100}}}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		for range 3 {
			_, err := reconciler.Reconcile(ctx, request)
			Expect(err).NotTo(HaveOccurred())
		}
		runtimes, err := reconciler.agentRuntimes(ctx, agentName)
		Expect(err).NotTo(HaveOccurred())
		Expect(runtimes).To(HaveLen(1))
		Expect(runtimes[0].Spec.AllocationMode).To(Equal(platformv1alpha1.RuntimeAllocationPool))
		Expect(k8sClient.Get(ctx, request.NamespacedName, agent)).To(Succeed())
		Expect(agent.Spec.ServingState).To(Equal(platformv1alpha1.ServingStateInactive))
		Expect(agent.Status.LifecycleStatus).To(Equal(platformv1alpha1.AgentLifecycleInactive))
	})

	It("does not add replicas to a Deprecated revision", func() {
		revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: revisionName}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agentName, Version: "v1", Image: testAgentImage, RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: platformv1alpha1.RevisionLifecycleDeprecated}}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName, Finalizers: []string{agentFinalizer}}, Spec: platformv1alpha1.AgentSpec{ServingState: platformv1alpha1.ServingStateOffline, RuntimeState: platformv1alpha1.RuntimeStateRunning, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID, Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: revision.Name, Replicas: 3}}}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := reconciler.Reconcile(ctx, request)
		Expect(err).NotTo(HaveOccurred())
		runtimes, err := reconciler.agentRuntimes(ctx, agentName)
		Expect(err).NotTo(HaveOccurred())
		Expect(runtimes).To(BeEmpty())
	})

	It("executes a per-Runtime delete recorded on an Agent-owned detached Revision", func() {
		revision := &platformv1alpha1.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{Name: revisionName},
			Spec: platformv1alpha1.AgentRevisionSpec{
				AgentRef: agentName, Version: "v1", Image: testAgentImage,
				RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
				RuntimeActions: []platformv1alpha1.AgentRevisionRuntimeTarget{{
					RuntimeRef: "rt-explicit-revision-delete", Action: platformv1alpha1.AgentRevisionRuntimeActionDelete,
				}},
			},
		}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: agentName},
			Spec: platformv1alpha1.AgentSpec{
				ServingState:    platformv1alpha1.ServingStateOffline,
				RuntimeState:    platformv1alpha1.RuntimeStateStopped,
				PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID,
				Revisions: nil, // The action is still discoverable through AgentRef ownership.
			},
		}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		runtimeObject := &platformv1alpha1.AgentRuntime{
			ObjectMeta: metav1.ObjectMeta{Name: "rt-explicit-revision-delete"},
			Spec: platformv1alpha1.AgentRuntimeSpec{
				AgentRef: agentName, RevisionRef: revisionName, WorkerPoolRef: testWorkerPoolID, PlacementPolicy: platformv1alpha1.PlacementPolicySpread,
				DesiredState: platformv1alpha1.RuntimeStateRunning,
			},
		}
		Expect(k8sClient.Create(ctx, runtimeObject)).To(Succeed())
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}

		changed, _, _, err := reconciler.convergeRuntimes(ctx, agent, []platformv1alpha1.AgentRuntime{*runtimeObject})
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		err = k8sClient.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, &platformv1alpha1.AgentRuntime{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("records Runtime deletion confirmation in the owning Revision status", func() {
		revision := &platformv1alpha1.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{Name: revisionName},
			Spec: platformv1alpha1.AgentRevisionSpec{
				AgentRef: agentName, Version: "v1", Image: testAgentImage,
				RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
				RuntimeActions: []platformv1alpha1.AgentRevisionRuntimeTarget{{
					RuntimeRef: "rt-revision-status", Action: platformv1alpha1.AgentRevisionRuntimeActionDelete,
				}},
			},
		}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName}, Spec: platformv1alpha1.AgentSpec{
			ServingState: platformv1alpha1.ServingStateOffline, RuntimeState: platformv1alpha1.RuntimeStateStopped,
			PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID,
			Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: revisionName}},
		}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		runtimeObject := &platformv1alpha1.AgentRuntime{
			ObjectMeta: metav1.ObjectMeta{Name: "rt-revision-status", Finalizers: []string{agentRuntimeFinalizer}},
			Spec:       platformv1alpha1.AgentRuntimeSpec{AgentRef: agentName, RevisionRef: revisionName, WorkerPoolRef: testWorkerPoolID, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, DesiredState: platformv1alpha1.RuntimeStateRunning},
		}
		Expect(k8sClient.Create(ctx, runtimeObject)).To(Succeed())
		Expect(k8sClient.Delete(ctx, runtimeObject)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, runtimeObject)).To(Succeed())
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}

		Expect(reconciler.syncRevisionRuntimeStatus(ctx, agent, []platformv1alpha1.AgentRuntime{*runtimeObject})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: revisionName}, revision)).To(Succeed())
		Expect(revision.Status.Runtimes).To(ConsistOf(platformv1alpha1.AgentRevisionRuntimeStatus{
			RuntimeRef: runtimeObject.Name, Phase: platformv1alpha1.AgentRevisionRuntimePhaseDeleting,
		}))

		runtimeObject.Finalizers = nil
		Expect(k8sClient.Update(ctx, runtimeObject)).To(Succeed())
		err := k8sClient.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, runtimeObject)
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
		Expect(reconciler.syncRevisionRuntimeStatus(ctx, agent, nil)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: revisionName}, revision)).To(Succeed())
		Expect(revision.Status.Runtimes).To(ConsistOf(platformv1alpha1.AgentRevisionRuntimeStatus{
			RuntimeRef: runtimeObject.Name, Phase: platformv1alpha1.AgentRevisionRuntimePhaseDeleted,
		}))
	})

	It("keeps cleanup failure visible on the Revision and never reports Deleted", func() {
		revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: revisionName}, Spec: platformv1alpha1.AgentRevisionSpec{
			AgentRef: agentName, Version: "v1", Image: testAgentImage, RuntimeSpecRef: testRuntimeSpecRef,
			LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
			RuntimeActions: []platformv1alpha1.AgentRevisionRuntimeTarget{{RuntimeRef: "rt-cleanup-failed", Action: platformv1alpha1.AgentRevisionRuntimeActionDelete}},
		}}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName}, Spec: platformv1alpha1.AgentSpec{
			ServingState: platformv1alpha1.ServingStateOffline, RuntimeState: platformv1alpha1.RuntimeStateStopped,
			PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID,
		}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		runtimeObject := &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-cleanup-failed", Finalizers: []string{agentRuntimeFinalizer}}, Spec: platformv1alpha1.AgentRuntimeSpec{AgentRef: agentName, RevisionRef: revisionName,
			WorkerPoolRef: testWorkerPoolID, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, DesiredState: platformv1alpha1.RuntimeStateStopped,
		}}
		status := platformv1alpha1.AgentRuntimeStatus{Phase: platformv1alpha1.AgentRuntimePhaseDeleting, LastError: "Manager cleanup timed out"}
		Expect(k8sClient.Create(ctx, runtimeObject)).To(Succeed())
		runtimeObject.Status = status
		Expect(k8sClient.Status().Update(ctx, runtimeObject)).To(Succeed())
		reconciler := &AgentReconciler{Client: k8sClient}
		Expect(reconciler.syncRevisionRuntimeStatus(ctx, agent, []platformv1alpha1.AgentRuntime{*runtimeObject})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: revisionName}, revision)).To(Succeed())
		Expect(revision.Status.Runtimes).To(ConsistOf(platformv1alpha1.AgentRevisionRuntimeStatus{RuntimeRef: runtimeObject.Name, Phase: platformv1alpha1.AgentRevisionRuntimePhaseDeleting, LastError: "Manager cleanup timed out"}))
	})

	It("does not overwrite a single Runtime stop during ordinary reconcile", func() {
		revision := &platformv1alpha1.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{Name: revisionName},
			Spec: platformv1alpha1.AgentRevisionSpec{
				AgentRef: agentName, Version: "v1", Image: testAgentImage,
				RuntimeSpecRef: testRuntimeSpecRef,
				LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
			},
		}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: agentName, Annotations: map[string]string{
				operationIDAnnotation:          "op-agent-start",
				operationTargetStateAnnotation: string(platformv1alpha1.RuntimeStateRunning),
				operationResultAnnotation:      "Accepted",
			}},
			Spec: platformv1alpha1.AgentSpec{
				ServingState:    platformv1alpha1.ServingStateOnline,
				RuntimeState:    platformv1alpha1.RuntimeStateRunning,
				PlacementPolicy: platformv1alpha1.PlacementPolicySpread,
				WorkerPoolRef:   testWorkerPoolID,
				Revisions: []platformv1alpha1.AgentRevisionTarget{{
					RevisionRef: revision.Name, Replicas: 1,
				}},
			},
		}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		runtimeObject := &platformv1alpha1.AgentRuntime{
			ObjectMeta: metav1.ObjectMeta{Name: "rt-user-stopped", Annotations: map[string]string{
				batchStateAnnotation:     string(platformv1alpha1.RuntimeStateRunning),
				batchOperationAnnotation: "op-agent-start",
				operationIDAnnotation:    "op-single-stop",
			}},
			Spec: platformv1alpha1.AgentRuntimeSpec{
				AllocationMode: platformv1alpha1.RuntimeAllocationPool,
				AgentRef:       agentName, RevisionRef: revision.Name,
				WorkerPoolRef:   testWorkerPoolID,
				PlacementPolicy: platformv1alpha1.PlacementPolicySpread,
				DesiredState:    platformv1alpha1.RuntimeStateStopped,
			},
		}
		Expect(k8sClient.Create(ctx, runtimeObject)).To(Succeed())
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}

		changed, _, _, err := reconciler.convergeRuntimes(ctx, agent, []platformv1alpha1.AgentRuntime{*runtimeObject})
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, runtimeObject)).To(Succeed())
		Expect(runtimeObject.Spec.DesiredState).To(Equal(platformv1alpha1.RuntimeStateStopped))
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: agentName}, agent)).To(Succeed())
		Expect(agent.Annotations[operationResultAnnotation]).To(Equal("Superseded"))
	})

	It("applies one explicit Agent batch operation with its audit identity", func() {
		revision := &platformv1alpha1.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{Name: revisionName},
			Spec: platformv1alpha1.AgentRevisionSpec{
				AgentRef: agentName, Version: "v1", Image: testAgentImage,
				RuntimeSpecRef: testRuntimeSpecRef,
				LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
			},
		}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: agentName, Annotations: map[string]string{
				operationIDAnnotation:          "op-agent-stop",
				operationActorAnnotation:       "admin",
				operationTargetStateAnnotation: string(platformv1alpha1.RuntimeStateStopped),
				operationResultAnnotation:      "Accepted",
			}},
			Spec: platformv1alpha1.AgentSpec{
				ServingState:    platformv1alpha1.ServingStateOffline,
				RuntimeState:    platformv1alpha1.RuntimeStateStopped,
				PlacementPolicy: platformv1alpha1.PlacementPolicySpread,
				WorkerPoolRef:   testWorkerPoolID,
				Revisions: []platformv1alpha1.AgentRevisionTarget{{
					RevisionRef: revision.Name, Replicas: 1,
				}},
			},
		}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		runtimeObject := &platformv1alpha1.AgentRuntime{
			ObjectMeta: metav1.ObjectMeta{Name: "rt-agent-batch", Annotations: map[string]string{
				batchStateAnnotation:     string(platformv1alpha1.RuntimeStateRunning),
				batchOperationAnnotation: "op-agent-start",
			}},
			Spec: platformv1alpha1.AgentRuntimeSpec{
				AllocationMode: platformv1alpha1.RuntimeAllocationRoute,
				AgentRef:       agentName, RevisionRef: revision.Name,
				WorkerPoolRef:   testWorkerPoolID,
				PlacementPolicy: platformv1alpha1.PlacementPolicySpread,
				DesiredState:    platformv1alpha1.RuntimeStateRunning,
			},
		}
		Expect(k8sClient.Create(ctx, runtimeObject)).To(Succeed())
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}

		changed, _, _, err := reconciler.convergeRuntimes(ctx, agent, []platformv1alpha1.AgentRuntime{*runtimeObject})
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, runtimeObject)).To(Succeed())
		Expect(runtimeObject.Spec.DesiredState).To(Equal(platformv1alpha1.RuntimeStateStopped))
		Expect(runtimeObject.Annotations[batchOperationAnnotation]).To(Equal("op-agent-stop"))
		Expect(runtimeObject.Annotations[operationActorAnnotation]).To(Equal("admin"))
	})

	It("publishes the latest serving state instead of a stale reconciliation snapshot", func() {
		revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: revisionName}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agentName, Version: "v1", Image: testAgentImage, RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: platformv1alpha1.RevisionLifecyclePublished}}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName}, Spec: platformv1alpha1.AgentSpec{ServingState: platformv1alpha1.ServingStateOnline, RuntimeState: platformv1alpha1.RuntimeStateRunning, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID, Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: revision.Name, Replicas: 1, TrafficWeight: 100}}}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		registryStore := &fakeAgentRegistry{}
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Registry: registryStore}

		Expect(reconciler.syncLatestAgentRegistry(ctx, agentName)).To(Succeed())
		Expect(registryStore.records).To(HaveLen(1))
		Expect(registryStore.records[0].ServingState).To(Equal(string(platformv1alpha1.ServingStateOnline)))
	})

	It("does not count or delete Route Runtimes as pool replicas", func() {
		revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: revisionName}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agentName, Version: "v1", Image: testAgentImage, RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: platformv1alpha1.RevisionLifecyclePublished}}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName, Finalizers: []string{agentFinalizer}}, Spec: platformv1alpha1.AgentSpec{ServingState: platformv1alpha1.ServingStateOnline, RuntimeState: platformv1alpha1.RuntimeStateRunning, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID, Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: revision.Name, Replicas: 1, TrafficWeight: 100}}}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		routeRuntime := &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-route-owned"}, Spec: platformv1alpha1.AgentRuntimeSpec{AllocationMode: platformv1alpha1.RuntimeAllocationRoute, AgentRef: agentName, RevisionRef: revision.Name, WorkerPoolRef: testWorkerPoolID, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, DesiredState: platformv1alpha1.RuntimeStateRunning}}
		Expect(k8sClient.Create(ctx, routeRuntime)).To(Succeed())
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}

		_, err := reconciler.Reconcile(ctx, request)
		Expect(err).NotTo(HaveOccurred())
		runtimes, err := reconciler.agentRuntimes(ctx, agentName)
		Expect(err).NotTo(HaveOccurred())
		Expect(runtimes).To(HaveLen(2))
		poolCount := 0
		for i := range runtimes {
			if poolAllocatedRuntime(&runtimes[i]) {
				poolCount++
			}
		}
		Expect(poolCount).To(Equal(1))

		agent.Spec.Revisions[0].Replicas = 0
		changed, _, _, err := reconciler.convergeRuntimes(ctx, agent, runtimes)
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: routeRuntime.Name}, routeRuntime)).To(Succeed())
		poolRuntime := &platformv1alpha1.AgentRuntime{}
		for i := range runtimes {
			if poolAllocatedRuntime(&runtimes[i]) {
				poolRuntime.Name = runtimes[i].Name
			}
		}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: poolRuntime.Name}, poolRuntime)).ToNot(Succeed())
	})

	It("blocks Agent deletion until persistent Runtimes and revisions are explicitly removed", func() {
		revision := &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: revisionName, Finalizers: []string{agentRevisionFinalizer}}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agentName, Version: "v1", Image: testAgentImage, RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: platformv1alpha1.RevisionLifecycleDeprecated}}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName, Finalizers: []string{agentFinalizer}}, Spec: platformv1alpha1.AgentSpec{ServingState: platformv1alpha1.ServingStateOffline, RuntimeState: platformv1alpha1.RuntimeStateStopped, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, WorkerPoolRef: testWorkerPoolID, Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: revision.Name}}}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		runtimeObject := &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-phase-five-delete", Finalizers: []string{agentRuntimeFinalizer}}, Spec: platformv1alpha1.AgentRuntimeSpec{AgentRef: agentName, RevisionRef: revision.Name, WorkerPoolRef: testWorkerPoolID, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, DesiredState: platformv1alpha1.RuntimeStateStopped}}
		Expect(k8sClient.Create(ctx, runtimeObject)).To(Succeed())
		Expect(k8sClient.Delete(ctx, agent)).To(Succeed())
		registryStore := &fakeAgentRegistry{}
		reconciler := &AgentReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Registry: registryStore}
		_, err := reconciler.Reconcile(ctx, request)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, runtimeObject)).To(Succeed())
		Expect(runtimeObject.DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: revision.Name}, revision)).To(Succeed())
		Expect(revision.DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: agentName}, agent)).To(Succeed())
		Expect(agent.DeletionTimestamp.IsZero()).To(BeFalse())
		Expect(registryStore.removed).To(BeEmpty())
		Expect(registryStore.records).NotTo(BeEmpty())
		Expect(registryStore.records[0].ServingState).To(Equal(string(platformv1alpha1.ServingStateOffline)))
	})
})

func clientDeleteIgnoringNotFound(ctx context.Context, object client.Object) error {
	err := k8sClient.Delete(ctx, object)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
