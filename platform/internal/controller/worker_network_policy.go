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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	trustedWorkerNetworkPolicy      = "mbox-worker-trusted"
	trustedWorkerNetworkPolicyLabel = "platform.mbox.local/trusted-worker-network-policy"
)

func (r *WorkerPoolReconciler) ensureTrustedWorkerNetworkPolicy(ctx context.Context, namespace string) error {
	policy := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{
		Name: trustedWorkerNetworkPolicy, Namespace: namespace,
	}}
	if err := r.Get(ctx, client.ObjectKeyFromObject(policy), policy); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("get trusted Worker NetworkPolicy: %w", err)
	}
	if !r.TrustedNetworkPolicy {
		if policy.ResourceVersion == "" || policy.Labels[trustedWorkerNetworkPolicyLabel] != "true" {
			return nil
		}
		if err := r.Delete(ctx, policy); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete trusted Worker NetworkPolicy: %w", err)
		}
		return nil
	}
	if policy.ResourceVersion != "" && policy.Labels[trustedWorkerNetworkPolicyLabel] != "true" {
		return fmt.Errorf("NetworkPolicy %s/%s already exists and is not managed by MagicBox Platform", namespace, policy.Name)
	}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, policy, func() error {
		if policy.Labels == nil {
			policy.Labels = map[string]string{}
		}
		policy.Labels[trustedWorkerNetworkPolicyLabel] = "true"
		policy.Spec = trustedWorkerNetworkPolicySpec(r.controlPlaneNamespace())
		return nil
	}); err != nil {
		return fmt.Errorf("ensure trusted Worker NetworkPolicy: %w", err)
	}
	return nil
}

func trustedWorkerNetworkPolicySpec(controlPlaneNamespace string) networkingv1.NetworkPolicySpec {
	tcp := protocolTCP
	udp := protocolUDP
	namespace := func(name string) *metav1.LabelSelector {
		return &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": name}}
	}
	return networkingv1.NetworkPolicySpec{
		PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "mbox-worker"}},
		PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
		Ingress: []networkingv1.NetworkPolicyIngressRule{
			{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: namespace(controlPlaneNamespace),
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						"control-plane": "controller-manager",
					}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: intOrStringPointer(8080)}},
			},
			{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: namespace(controlPlaneNamespace),
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						"app.kubernetes.io/name": "mboxplatform", "app.kubernetes.io/component": "dispatcher",
					}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: intOrStringPointer(8090)}},
			},
		},
		Egress: []networkingv1.NetworkPolicyEgressRule{{
			To: []networkingv1.NetworkPolicyPeer{{
				NamespaceSelector: namespace("kube-system"),
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					"k8s-app": "kube-dns",
				}},
			}},
			Ports: []networkingv1.NetworkPolicyPort{
				{Protocol: &udp, Port: intOrStringPointer(53)},
				{Protocol: &tcp, Port: intOrStringPointer(53)},
			},
		}},
	}
}

func (r *WorkerPoolReconciler) controlPlaneNamespace() string {
	if r.ControlPlaneNamespace != "" {
		return r.ControlPlaneNamespace
	}
	return "mboxplatform-system"
}

func intOrStringPointer(value int) *intstr.IntOrString {
	port := intstr.FromInt(value)
	return &port
}

var (
	protocolTCP = corev1.ProtocolTCP
	protocolUDP = corev1.ProtocolUDP
)
