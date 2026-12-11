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
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	controllermetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

const (
	routeDormantAnnotation    = "platform.mbox.local/route-dormant"
	routeReleaseAnnotation    = "platform.mbox.local/route-release"
	routeQuarantineAnnotation = "platform.mbox.local/route-quarantined"
)

var (
	routeRuntimePending = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "mbox_route_runtime_pending",
		Help: "Number of route-owned Runtime requests observed in the latest provisioning pass.",
	})
	routeRuntimeProvisioned = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "mbox_route_runtime_provisioned_total",
		Help: "Total number of persistent route-owned AgentRuntime resources created.",
	})
	routeRuntimeProvisionErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "mbox_route_runtime_provision_errors_total",
		Help: "Total number of failed persistent Route lifecycle passes.",
	})
	routeRuntimeItemErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mbox_route_runtime_item_errors_total",
		Help: "Total number of persistent Route lifecycle item failures by processing stage.",
	}, []string{"stage"})
	routeRuntimePasses = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mbox_route_runtime_passes_total",
		Help: "Total number of persistent Route lifecycle passes by outcome.",
	}, []string{"outcome"})
	routeLifecycleTransitions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mbox_route_lifecycle_transitions_total",
		Help: "Total number of persistent Route lifecycle transitions by state and outcome.",
	}, []string{"state", "outcome"})
)

func init() {
	controllermetrics.Registry.MustRegister(
		routeRuntimePending,
		routeRuntimeProvisioned,
		routeRuntimeProvisionErrors,
		routeRuntimeItemErrors,
		routeRuntimePasses,
		routeLifecycleTransitions,
	)
}

// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents,verbs=get;list;watch
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentruntimes,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// RouteRuntimeProvisioner creates persistent route Runtimes and converges Route state without changing process intent.
type RouteRuntimeProvisioner struct {
	Client         client.Client
	Store          registry.RouteProvisionStore
	LifecycleStore registry.RouteLifecycleStore
	Interval       time.Duration
	BatchSize      int64
	IdleTimeout    time.Duration
	Now            func() time.Time
	Recorder       record.EventRecorder
}

// NeedLeaderElection ensures one controller manager actively drains lifecycle queues.
func (p *RouteRuntimeProvisioner) NeedLeaderElection() bool { return true }

// Start processes persistent Route lifecycle work until the manager stops.
func (p *RouteRuntimeProvisioner) Start(ctx context.Context) error {
	if p.Client == nil || p.Store == nil || p.LifecycleStore == nil {
		return fmt.Errorf("route Runtime provisioner requires client, provisioning store, and lifecycle store")
	}
	interval := p.Interval
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.Process(ctx); err != nil {
			logf.FromContext(ctx).Error(err, "Could not process persistent Route lifecycle")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Process performs one idempotent provisioning and lifecycle pass.
func (p *RouteRuntimeProvisioner) Process(ctx context.Context) error {
	batchSize := p.batchSize()
	var passErrors []error
	requests, pendingErr := p.Store.PendingRouteRuntimes(ctx, batchSize)
	routeRuntimePending.Set(float64(len(requests)))
	if pendingErr != nil {
		passErrors = append(passErrors, fmt.Errorf("list pending route Runtimes: %w", pendingErr))
	}
	for i := range requests {
		request := &requests[i]
		if err := p.ensureRuntime(ctx, request); err != nil {
			routeRuntimeItemErrors.WithLabelValues("ensure").Inc()
			passErrors = append(passErrors, fmt.Errorf("ensure route Runtime %q: %w", request.RuntimeID, err))
			continue
		}
		if err := p.Store.AcknowledgeRouteRuntime(ctx, request.RouteID, request.RuntimeID); err != nil {
			routeRuntimeItemErrors.WithLabelValues("acknowledge").Inc()
			passErrors = append(passErrors, fmt.Errorf("acknowledge route Runtime %q: %w", request.RuntimeID, err))
		}
	}
	if _, err := p.LifecycleStore.MarkIdleRoutes(ctx, p.now(), p.idleTimeout(), batchSize); err != nil {
		passErrors = append(passErrors, fmt.Errorf("mark idle Routes Dormant: %w", err))
	}
	if err := p.processDormant(ctx, batchSize); err != nil {
		passErrors = append(passErrors, err)
	}
	if err := p.processReleased(ctx, batchSize); err != nil {
		passErrors = append(passErrors, err)
	}
	if err := p.processWake(ctx, batchSize); err != nil {
		passErrors = append(passErrors, err)
	}
	if len(passErrors) == 0 {
		routeRuntimePasses.WithLabelValues("success").Inc()
		return nil
	}
	routeRuntimeProvisionErrors.Inc()
	routeRuntimePasses.WithLabelValues("partial").Inc()
	return errors.Join(passErrors...)
}

func (p *RouteRuntimeProvisioner) ensureRuntime(ctx context.Context, request *registry.RouteRuntimeRequest) error {
	existing := &platformv1alpha1.AgentRuntime{}
	if err := p.Client.Get(ctx, types.NamespacedName{Name: request.RuntimeID}, existing); err == nil {
		if existing.Spec.AllocationMode != platformv1alpha1.RuntimeAllocationRoute ||
			existing.Spec.AgentRef != request.AgentID || existing.Spec.RevisionRef != request.RevisionID {
			return fmt.Errorf("route Runtime %q has conflicting identity", request.RuntimeID)
		}
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get route Runtime %q: %w", request.RuntimeID, err)
	}
	agent := &platformv1alpha1.Agent{}
	if err := p.Client.Get(ctx, types.NamespacedName{Name: request.AgentID}, agent); err != nil {
		return fmt.Errorf("get Agent %q for route Runtime: %w", request.AgentID, err)
	}
	object := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{
			Name:   request.RuntimeID,
			Labels: map[string]string{agentLabel: agent.Name, revisionLabel: request.RevisionID},
		},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AllocationMode: platformv1alpha1.RuntimeAllocationRoute,
			AgentRef:       request.AgentID, RevisionRef: request.RevisionID,
			WorkerPoolRef: agent.Spec.WorkerPoolRef, PlacementPolicy: agent.Spec.PlacementPolicy,
			DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
	}
	if err := p.Client.Create(ctx, object); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create persistent route Runtime %q: %w", object.Name, err)
	}
	routeRuntimeProvisioned.Inc()
	logf.FromContext(ctx).Info("Created persistent route AgentRuntime",
		"route", request.RouteID, "agent", request.AgentID, "runtime", request.RuntimeID)
	return nil
}

func (p *RouteRuntimeProvisioner) processDormant(ctx context.Context, limit int64) error {
	bindings, err := p.LifecycleStore.PendingDormantRoutes(ctx, limit)
	if err != nil {
		return fmt.Errorf("list Dormant Routes: %w", err)
	}
	var itemErrors []error
	for i := range bindings {
		binding := &bindings[i]
		runtimeObject, getErr := p.getRouteRuntime(ctx, binding)
		if getErr != nil {
			itemErrors = append(itemErrors, getErr)
			continue
		}
		if ackErr := p.LifecycleStore.AcknowledgeRouteDormant(ctx, binding.RouteID, binding.RuntimeID); ackErr != nil {
			itemErrors = append(itemErrors, ackErr)
			continue
		}
		routeLifecycleTransitions.WithLabelValues("Dormant", "ready").Inc()
		p.recordEvent(runtimeObject, corev1.EventTypeNormal, "RouteDormant",
			fmt.Sprintf("Route %s became Dormant without changing Runtime %s desired state",
				binding.RouteID, binding.RuntimeID))
	}
	return errors.Join(itemErrors...)
}

func (p *RouteRuntimeProvisioner) processWake(ctx context.Context, limit int64) error {
	bindings, err := p.LifecycleStore.PendingWakeRoutes(ctx, limit)
	if err != nil {
		return fmt.Errorf("list Route wake requests: %w", err)
	}
	var itemErrors []error
	for i := range bindings {
		binding := &bindings[i]
		runtimeObject, getErr := p.getRouteRuntime(ctx, binding)
		if getErr != nil {
			itemErrors = append(itemErrors, getErr)
			continue
		}
		if runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
			continue
		}
		if runtimeObject.Status.Phase != platformv1alpha1.AgentRuntimePhaseRunning {
			continue
		}
		if _, activateErr := p.LifecycleStore.ActivateRoute(
			ctx, binding.RouteID, binding.RuntimeID, p.now(),
		); activateErr != nil {
			itemErrors = append(itemErrors, activateErr)
			continue
		}
		routeLifecycleTransitions.WithLabelValues("Active", "ready").Inc()
		p.recordEvent(runtimeObject, corev1.EventTypeNormal, "RouteActive",
			fmt.Sprintf("Route %s resumed access to explicitly running Runtime %s",
				binding.RouteID, binding.RuntimeID))
	}
	return errors.Join(itemErrors...)
}

func (p *RouteRuntimeProvisioner) processReleased(ctx context.Context, limit int64) error {
	bindings, err := p.LifecycleStore.PendingReleasedRoutes(ctx, limit)
	if err != nil {
		return fmt.Errorf("list Released Routes: %w", err)
	}
	var itemErrors []error
	for i := range bindings {
		binding := &bindings[i]
		runtimeObject := &platformv1alpha1.AgentRuntime{}
		getErr := p.Client.Get(ctx, types.NamespacedName{Name: binding.RuntimeID}, runtimeObject)
		if apierrors.IsNotFound(getErr) {
			if ackErr := p.LifecycleStore.AcknowledgeRouteRelease(ctx, binding.RouteID, binding.RuntimeID); ackErr != nil {
				itemErrors = append(itemErrors, ackErr)
			}
			continue
		}
		if getErr != nil {
			itemErrors = append(itemErrors, getErr)
			continue
		}
		if runtimeObject.Annotations == nil ||
			runtimeObject.Annotations[routeQuarantineAnnotation] != binding.RouteID {
			base := runtimeObject.DeepCopy()
			if runtimeObject.Annotations == nil {
				runtimeObject.Annotations = map[string]string{}
			}
			runtimeObject.Annotations[routeQuarantineAnnotation] = binding.RouteID
			if patchErr := p.Client.Patch(ctx, runtimeObject, client.MergeFrom(base)); patchErr != nil {
				itemErrors = append(itemErrors, patchErr)
				continue
			}
		}
		if ackErr := p.LifecycleStore.AcknowledgeRouteRelease(ctx, binding.RouteID, binding.RuntimeID); ackErr != nil {
			itemErrors = append(itemErrors, ackErr)
			continue
		}
		routeLifecycleTransitions.WithLabelValues("Released", "ready").Inc()
		p.recordEvent(runtimeObject, corev1.EventTypeNormal, "RouteReleased",
			fmt.Sprintf("Route %s quarantined Runtime %s without changing desired state",
				binding.RouteID, binding.RuntimeID))
	}
	return errors.Join(itemErrors...)
}

func (p *RouteRuntimeProvisioner) getRouteRuntime(
	ctx context.Context, binding *registry.RouteBinding,
) (*platformv1alpha1.AgentRuntime, error) {
	runtimeObject := &platformv1alpha1.AgentRuntime{}
	if err := p.Client.Get(ctx, types.NamespacedName{Name: binding.RuntimeID}, runtimeObject); err != nil {
		if apierrors.IsNotFound(err) {
			request := &registry.RouteRuntimeRequest{
				RouteID: binding.RouteID, AgentID: binding.AgentID,
				RevisionID: binding.RevisionID, RuntimeID: binding.RuntimeID,
			}
			if createErr := p.ensureRuntime(ctx, request); createErr != nil {
				return nil, createErr
			}
			return nil, fmt.Errorf("persistent route Runtime %q was recreated and is converging", binding.RuntimeID)
		}
		return nil, err
	}
	if runtimeObject.Spec.AgentRef != binding.AgentID ||
		runtimeObject.Spec.RevisionRef != binding.RevisionID {
		return nil, fmt.Errorf("persistent route Runtime %q has conflicting identity", binding.RuntimeID)
	}
	return runtimeObject, nil
}

func (p *RouteRuntimeProvisioner) recordEvent(
	object *platformv1alpha1.AgentRuntime, eventType, reason, message string,
) {
	if p.Recorder != nil {
		p.Recorder.Event(object, eventType, reason, message)
	}
}

func (p *RouteRuntimeProvisioner) batchSize() int64 {
	if p.BatchSize > 0 {
		return p.BatchSize
	}
	return 100
}

func (p *RouteRuntimeProvisioner) idleTimeout() time.Duration {
	if p.IdleTimeout > 0 {
		return p.IdleTimeout
	}
	return 30 * time.Minute
}

func (p *RouteRuntimeProvisioner) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}
