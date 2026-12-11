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
	"testing"

	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestTrustedWorkerNetworkPolicySpec(t *testing.T) {
	spec := trustedWorkerNetworkPolicySpec("control-plane-test")
	if spec.PodSelector.MatchLabels["app.kubernetes.io/name"] != "mbox-worker" {
		t.Fatalf("Worker selector = %#v", spec.PodSelector)
	}
	if len(spec.PolicyTypes) != 2 || spec.PolicyTypes[0] != networkingv1.PolicyTypeIngress ||
		spec.PolicyTypes[1] != networkingv1.PolicyTypeEgress {
		t.Fatalf("policy types = %#v", spec.PolicyTypes)
	}
	if len(spec.Ingress) != 2 || spec.Ingress[0].Ports[0].Port.IntValue() != 8080 ||
		spec.Ingress[1].Ports[0].Port.IntValue() != 8090 {
		t.Fatalf("ingress rules = %#v", spec.Ingress)
	}
	if got := spec.Ingress[0].From[0].NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"]; got != "control-plane-test" {
		t.Fatalf("Controller namespace = %q", got)
	}
	if got := spec.Ingress[1].From[0].PodSelector.MatchLabels["app.kubernetes.io/component"]; got != "dispatcher" {
		t.Fatalf("Dispatcher selector component = %q", got)
	}
	if len(spec.Egress) != 1 || len(spec.Egress[0].Ports) != 2 ||
		spec.Egress[0].To[0].NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "kube-system" {
		t.Fatalf("DNS egress rule = %#v", spec.Egress)
	}
}

func TestTrustedWorkerNetworkPolicyLifecycle(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := networkingv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	reconciler := &WorkerPoolReconciler{
		Client: kubeClient, TrustedNetworkPolicy: true, ControlPlaneNamespace: "control-plane-test",
	}
	if err := reconciler.ensureTrustedWorkerNetworkPolicy(ctx, "worker-test"); err != nil {
		t.Fatal(err)
	}
	key := types.NamespacedName{Namespace: "worker-test", Name: trustedWorkerNetworkPolicy}
	policy := &networkingv1.NetworkPolicy{}
	if err := kubeClient.Get(ctx, key, policy); err != nil {
		t.Fatal(err)
	}
	if policy.Labels[trustedWorkerNetworkPolicyLabel] != "true" || len(policy.Spec.Ingress) != 2 {
		t.Fatalf("managed NetworkPolicy = %#v", policy)
	}
	reconciler.TrustedNetworkPolicy = false
	if err := reconciler.ensureTrustedWorkerNetworkPolicy(ctx, "worker-test"); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Get(ctx, key, policy); !apierrors.IsNotFound(err) {
		t.Fatalf("disabled NetworkPolicy get error = %v, want NotFound", err)
	}
}
