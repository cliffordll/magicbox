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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
)

var _ = Describe("AgentRevision Controller", func() {
	const (
		agentName    = "ag-revision-status"
		revisionName = "rev-revision-status"
		namespace    = "default"
		configName   = "revision-config"
		secretName   = "revision-secret"
	)
	ctx := context.Background()
	request := reconcile.Request{NamespacedName: types.NamespacedName{Name: revisionName}}

	BeforeEach(func() {
		agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName}, Spec: platformv1alpha1.AgentSpec{ServingState: platformv1alpha1.ServingStateOffline, RuntimeState: platformv1alpha1.RuntimeStateStopped, PlacementPolicy: platformv1alpha1.PlacementPolicyPackByRevision, WorkerPoolRef: testWorkerPoolID}}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
	})
	AfterEach(func() {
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
		for _, key := range []types.NamespacedName{{Name: revisionName}, {Name: agentName}} {
			if key.Name == revisionName {
				object := &platformv1alpha1.AgentRevision{}
				if err := k8sClient.Get(ctx, key, object); err == nil {
					object.Finalizers = nil
					Expect(k8sClient.Update(ctx, object)).To(Succeed())
					Expect(clientDeleteIgnoringNotFound(ctx, object)).To(Succeed())
				}
			} else {
				object := &platformv1alpha1.Agent{}
				if err := k8sClient.Get(ctx, key, object); err == nil {
					object.Finalizers = nil
					Expect(k8sClient.Update(ctx, object)).To(Succeed())
					Expect(clientDeleteIgnoringNotFound(ctx, object)).To(Succeed())
				}
			}
		}
		Expect(clientDeleteIgnoringNotFound(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configName, Namespace: namespace}})).To(Succeed())
		Expect(clientDeleteIgnoringNotFound(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: namespace}})).To(Succeed())
	})

	It("reports Draft revisions as not ready", func() {
		revision := newRevision(revisionName, agentName, platformv1alpha1.RevisionLifecycleDraft)
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		reconciler := &AgentRevisionReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), WorkloadNamespace: namespace}
		for range 2 {
			_, err := reconciler.Reconcile(ctx, request)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Get(ctx, request.NamespacedName, revision)).To(Succeed())
		condition := meta.FindStatusCondition(revision.Status.Conditions, revisionConditionReady)
		Expect(condition).NotTo(BeNil())
		Expect(condition.Status).To(Equal(metav1.ConditionFalse))
		Expect(condition.Reason).To(Equal("RevisionDraft"))
	})

	It("confirms Published revision configuration", func() {
		Expect(k8sClient.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configName, Namespace: namespace}})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: namespace}})).To(Succeed())
		revision := newRevision(revisionName, agentName, platformv1alpha1.RevisionLifecyclePublished)
		revision.Spec.ConfigRef = &corev1.LocalObjectReference{Name: configName}
		revision.Spec.SecretRefs = []corev1.LocalObjectReference{{Name: secretName}}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		reconciler := &AgentRevisionReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), WorkloadNamespace: namespace}
		for range 2 {
			_, err := reconciler.Reconcile(ctx, request)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Get(ctx, request.NamespacedName, revision)).To(Succeed())
		condition := meta.FindStatusCondition(revision.Status.Conditions, revisionConditionReady)
		Expect(condition).NotTo(BeNil())
		Expect(condition.Status).To(Equal(metav1.ConditionTrue))
		Expect(condition.Reason).To(Equal("RevisionPublished"))
	})

	It("blocks deletion while a persistent Runtime still references the revision", func() {
		revision := newRevision(revisionName, agentName, platformv1alpha1.RevisionLifecycleDeprecated)
		revision.Finalizers = []string{agentRevisionFinalizer}
		Expect(k8sClient.Create(ctx, revision)).To(Succeed())
		runtimeObject := &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-revision-delete", Finalizers: []string{agentRuntimeFinalizer}}, Spec: platformv1alpha1.AgentRuntimeSpec{AgentRef: agentName, RevisionRef: revisionName, WorkerPoolRef: testWorkerPoolID, PlacementPolicy: platformv1alpha1.PlacementPolicySpread, DesiredState: platformv1alpha1.RuntimeStateStopped}}
		Expect(k8sClient.Create(ctx, runtimeObject)).To(Succeed())
		Expect(k8sClient.Delete(ctx, revision)).To(Succeed())
		reconciler := &AgentRevisionReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := reconciler.Reconcile(ctx, request)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, runtimeObject)).To(Succeed())
		Expect(runtimeObject.DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(k8sClient.Get(ctx, request.NamespacedName, revision)).To(Succeed())
		Expect(revision.DeletionTimestamp.IsZero()).To(BeFalse())
	})
})

func newRevision(name, agent string, state platformv1alpha1.RevisionLifecycleState) *platformv1alpha1.AgentRevision {
	return &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agent, Version: "v1", Image: testAgentImage, RuntimeSpecRef: testRuntimeSpecRef, LifecycleState: state}}
}
