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
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
)

var _ = Describe("WorkerPool Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName = "wp-test-resource"
		)

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name: resourceName,
		}
		workerpool := &platformv1alpha1.WorkerPool{}

		BeforeEach(func() {
			workloadNamespace := &corev1.Namespace{}
			err := k8sClient.Get(ctx, types.NamespacedName{Name: defaultWorkloadNamespace}, workloadNamespace)
			if errors.IsNotFound(err) {
				Expect(k8sClient.Create(ctx, &corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: defaultWorkloadNamespace},
				})).To(Succeed())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}
			By("creating the custom resource for the Kind WorkerPool")
			err = k8sClient.Get(ctx, typeNamespacedName, workerpool)
			if err != nil && errors.IsNotFound(err) {
				resource := testWorkerPool(resourceName)
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			pods := &corev1.PodList{}
			Expect(k8sClient.List(ctx, pods, client.InNamespace(defaultWorkloadNamespace),
				client.MatchingLabels{workerPoolLabel: resourceName})).To(Succeed())
			for i := range pods.Items {
				Expect(k8sClient.Delete(ctx, &pods.Items[i])).To(Succeed())
			}
			resource := &platformv1alpha1.WorkerPool{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance WorkerPool")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &WorkerPoolReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// TODO(user): Add more specific assertions depending on your controller's reconciliation logic.
			// Example: If you expect a certain status condition after reconciliation, verify it here.
		})
		It("should reject a duplicate cluster-global WorkerPool ID", func() {
			err := k8sClient.Create(ctx, testWorkerPool(resourceName))
			Expect(errors.IsAlreadyExists(err)).To(BeTrue())
		})
	})
})

func testWorkerPool(name string) *platformv1alpha1.WorkerPool {
	return &platformv1alpha1.WorkerPool{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: platformv1alpha1.WorkerPoolSpec{
			ManagerImage: testManagerImage,
			NginxImage:   testNginxImage,
			MinReplicas:  1,
			MaxReplicas:  2,
			Capacity: platformv1alpha1.WorkerCapacity{
				MaxRuntimesPerPod: 4,
				MaxStreamsPerPod:  32,
			},
		},
	}
}
