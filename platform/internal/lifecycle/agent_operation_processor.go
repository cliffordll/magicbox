/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/cleanupresult"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

// AgentLifecycleProcessor resumes Agent offline and restore operations from ConfigMap records.
type AgentLifecycleProcessor struct {
	Routing           registry.AgentRoutingStore
	APIReader         client.Reader
	ManagerFactory    cleanupManagerFactory
	WorkloadNamespace string
	Client            client.Client
	Namespace         string
	Interval          time.Duration
	Now               func() time.Time
}

type offlineSafetyError struct{ message string }

func (e *offlineSafetyError) Error() string { return e.message }

// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents;agentruntimes,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agents/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch

func (p *AgentLifecycleProcessor) NeedLeaderElection() bool { return true }

func (p *AgentLifecycleProcessor) Start(ctx context.Context) error {
	if p.Client == nil {
		return fmt.Errorf("Agent lifecycle processor client is required")
	}
	interval := p.Interval
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.Process(ctx); err != nil {
			logf.FromContext(ctx).Error(err, "Could not process Agent lifecycle operations")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (p *AgentLifecycleProcessor) Process(ctx context.Context) error {
	var agents platformv1alpha1.AgentList
	if err := p.Client.List(ctx, &agents); err != nil {
		return err
	}
	active := make(map[string]string)
	h := &Handler{Client: p.Client, OperationNamespace: p.namespace()}
	var operationErrors []error
	if err := p.finalizeOfflineRuntimes(ctx); err != nil {
		operationErrors = append(operationErrors, err)
	}
	for index := range agents.Items {
		agent := &agents.Items[index]
		if id := agent.Annotations[agentLifecycleOperationID]; id != "" {
			active[id] = agent.Name
		}
		if data := agent.Annotations[agentLifecycleAdmission]; data != "" {
			var operation AgentLifecycleOperation
			err := json.Unmarshal([]byte(data), &operation)
			if err == nil && operation.ID == agent.Annotations[agentLifecycleOperationID] {
				err = h.materializeAgentLifecycleAdmission(ctx, &operation)
			}
			if err != nil {
				operationErrors = append(operationErrors, err)
			}
		}
	}
	var list corev1.ConfigMapList
	if err := p.Client.List(ctx, &list, client.InNamespace(p.namespace()),
		client.MatchingLabels{agentLifecycleOperationLabel: "true"}); err != nil {
		return err
	}
	for index := range list.Items {
		configMap := &list.Items[index]
		operation, err := decodeAgentLifecycleOperation(configMap)
		if err != nil {
			operationErrors = append(operationErrors, err)
			continue
		}
		if operationTerminal(operation.Phase) {
			if active[operation.ID] == operation.AgentID {
				if err := p.finalizeAgentOperation(ctx, operation); err != nil {
					operationErrors = append(operationErrors, err)
				}
			}
			continue
		}
		switch operation.OperationType {
		case "Offline":
			err = p.processOffline(ctx, configMap, operation)
		case "Restore":
			err = p.processRestore(ctx, configMap, operation)
		default:
			err = p.fail(ctx, configMap, operation, "operation", fmt.Errorf(
				"unsupported Agent operation type %q", operation.OperationType))
		}
		if err != nil {
			operationErrors = append(operationErrors, err)
		}
	}
	return errors.Join(operationErrors...)
}

func (p *AgentLifecycleProcessor) processOffline(
	ctx context.Context, configMap *corev1.ConfigMap, operation *AgentLifecycleOperation,
) error {
	agent := &platformv1alpha1.Agent{}
	if err := p.authoritativeReader().Get(ctx, types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		if apierrors.IsNotFound(err) {
			return p.finish(ctx, configMap, operation, "Superseded",
				"Agent no longer exists; offline operation is no longer applicable")
		}
		return err
	}
	if !agent.DeletionTimestamp.IsZero() || agent.Annotations[agentLifecycleOperationID] != operation.ID {
		return p.finish(ctx, configMap, operation, "Superseded",
			"Agent no longer owns the offline operation")
	}
	if operation.RuntimeAction == platformv1alpha1.AgentRuntimeActionDelete {
		runtimes, _, _, err := p.runtimeInventory(ctx, operation.AgentID)
		if err != nil {
			return err
		}
		var changed bool
		operation.RuntimeTargets, changed = captureCleanupTargets(operation.RuntimeTargets, runtimes, p.WorkloadNamespace)
		if changed {
			if err := p.persist(ctx, configMap, operation, operation.Phase, operation.Message); err != nil {
				return err
			}
		}

	}
	// Reconcile the Agent's offline intent on every retryable phase, not only
	// when the operation first leaves Pending. This also lets operations created
	// by older controller versions prune safe missing zero/zero Revision refs.
	if operation.Phase == "ReleasingRoutes" || operation.Phase == "Draining" || operation.Phase == "StoppingRuntimes" {
		if err := p.freezeAgentRoutingForOffline(ctx, agent.Name, operation.ID); err != nil {
			var safetyErr *offlineSafetyError
			if errors.As(err, &safetyErr) {
				return p.fail(ctx, configMap, operation, "agent/"+operation.AgentID, err)
			}
			return err
		}
	}
	// Recheck after a leader change, including operations created by older controllers.
	if operation.Phase == "ReleasingRoutes" || operation.Phase == "Draining" || operation.Phase == "StoppingRuntimes" {
		if p.Routing == nil {
			return fmt.Errorf("offline routing store is unavailable")
		}
		route, err := p.Routing.GetAgentRouting(ctx, agent.Name)
		if err != nil {
			return err
		}
		if route.AgentID != agent.Name || route.ServingState != string(platformv1alpha1.ServingStateOffline) {
			return nil
		}
	}
	switch operation.Phase {
	case "Pending":
		snapshot := agent.Status.OfflineSnapshot
		if snapshot == nil {
			revisions := make([]platformv1alpha1.AgentOfflineRevisionSnapshot, 0, len(agent.Spec.Revisions))
			for _, target := range agent.Spec.Revisions {
				revisions = append(revisions, platformv1alpha1.AgentOfflineRevisionSnapshot{
					RevisionRef: target.RevisionRef, TrafficWeight: target.TrafficWeight, Replicas: target.Replicas,
				})
			}
			snapshot = &platformv1alpha1.AgentOfflineSnapshot{
				OperationID: operation.ID, RuntimeState: agent.Spec.RuntimeState,
				RuntimeAction: operation.RuntimeAction, Revisions: revisions,
				CapturedAt: metav1.NewTime(p.now().UTC()),
			}
		}
		if err := p.setAgentLifecycle(ctx, agent.Name, platformv1alpha1.AgentLifecycleOfflining,
			operation.ID, snapshot); err != nil {
			return err
		}
		if err := p.freezeAgentRoutingForOffline(ctx, agent.Name, operation.ID); err != nil {
			var safetyErr *offlineSafetyError
			if errors.As(err, &safetyErr) {
				return p.fail(ctx, configMap, operation, "agent/"+operation.AgentID, err)
			}
			return err
		}
		now := p.now().UTC()
		operation.DrainStartedAt = &now
		return p.persist(ctx, configMap, operation, "ReleasingRoutes",
			"Waiting for Registry to confirm offline routing")
	case "ReleasingRoutes", "Draining":
		runtimes, activeRequests, ready, err := p.runtimeInventory(ctx, operation.AgentID)
		if err != nil {
			return err
		}
		operation.RuntimeCount = len(runtimes)
		operation.ReadyRuntimeCount = ready
		operation.ActiveRequestCount = &activeRequests
		// The Agent-level drain policy applies to Keep, Stop and Delete alike.
		// Do not submit a destructive Runtime action until draining succeeds or
		// the user-selected timeout policy explicitly permits forcing it.
		if operation.Mode == "graceful" && activeRequests > 0 {
			if operation.DrainStartedAt == nil {
				now := p.now().UTC()
				operation.DrainStartedAt = &now
			}
			deadline := operation.DrainStartedAt.Add(time.Duration(operation.DrainTimeoutSeconds) * time.Second)
			if p.now().Before(deadline) {
				return p.persist(ctx, configMap, operation, "Draining",
					fmt.Sprintf("Waiting for %d active request(s)", activeRequests))
			}
			if operation.TimeoutAction == "force" {
				operation.Mode = "force"
			} else {
				return p.fail(ctx, configMap, operation, "active_requests",
					fmt.Errorf("graceful drain timed out with %d active request(s); Agent routing remains offline and Runtime policy was not applied", activeRequests))
			}
		}
		if err := p.prepareAgentOfflineRuntimePolicy(ctx, agent.Name, operation.RuntimeAction); err != nil {
			return err
		}
		if err := p.applyOfflineRuntimePolicy(ctx, operation, runtimes); err != nil {
			return err
		}
		return p.persist(ctx, configMap, operation, "StoppingRuntimes",
			"Runtime policy accepted")
	case "StoppingRuntimes":
		runtimes, activeRequests, ready, err := p.runtimeInventory(ctx, operation.AgentID)
		if err != nil {
			return err
		}
		operation.RuntimeCount = len(runtimes)
		operation.ReadyRuntimeCount = ready
		operation.ActiveRequestCount = &activeRequests
		if err := p.applyOfflineRuntimePolicy(ctx, operation, runtimes); err != nil {
			return err
		}
		switch operation.RuntimeAction {
		case platformv1alpha1.AgentRuntimeActionKeep:
			return p.completeAgentOperation(ctx, configMap, operation,
				"Agent is offline; Runtimes remain running")
		case platformv1alpha1.AgentRuntimeActionStop:
			for index := range runtimes {
				if runtimes[index].Status.Phase != platformv1alpha1.AgentRuntimePhaseStopped {
					return p.persist(ctx, configMap, operation, "StoppingRuntimes",
						"Waiting for all Runtimes to stop")
				}
			}
			return p.completeAgentOperation(ctx, configMap, operation,
				"Agent is offline; Runtimes are stopped")
		case platformv1alpha1.AgentRuntimeActionDelete:
			var missingFailures map[string]string
			operation.PendingResources, missingFailures, _ = inspectMissingCleanupTargets(ctx, p.Client, p.APIReader, p.ManagerFactory, operation.RuntimeTargets, operation.ID, runtimes, true)
			for id, reason := range missingFailures {
				return p.fail(ctx, configMap, operation, "runtime/"+id, fmt.Errorf("%s", reason))
			}
			for _, obj := range runtimes {
				if failure := obj.Annotations["platform.mbox.local/cleanup-last-error"]; failure != "" {
					return p.fail(ctx, configMap, operation, "runtime/"+obj.Name, fmt.Errorf("%s", failure))
				}
			}
			if len(runtimes) > 0 || len(operation.PendingResources) > 0 {
				return p.persist(ctx, configMap, operation, "StoppingRuntimes",
					"Waiting for all Runtimes to be deleted")
			}
			return p.completeAgentOperation(ctx, configMap, operation,
				"Agent is offline; Runtimes are deleted")
		}
	}
	return p.fail(ctx, configMap, operation, "phase", fmt.Errorf(
		"unsupported offline phase %q", operation.Phase))
}

func (p *AgentLifecycleProcessor) processRestore(
	ctx context.Context, configMap *corev1.ConfigMap, operation *AgentLifecycleOperation,
) error {
	agent := &platformv1alpha1.Agent{}
	if err := p.authoritativeReader().Get(ctx, types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		if apierrors.IsNotFound(err) {
			return p.finish(ctx, configMap, operation, "Superseded", "Agent no longer exists; restore operation is no longer applicable")
		}
		return p.retryRestore(ctx, configMap, operation, "agent/"+operation.AgentID, err)
	}
	if !agent.DeletionTimestamp.IsZero() || agent.Annotations[agentLifecycleOperationID] != operation.ID {
		return p.finish(ctx, configMap, operation, "Superseded",
			"Agent no longer owns the restore operation")
	}
	// Clear a previous transient diagnostic only when this pass can observe
	// the owning Agent again. A new failure below records the current reason.
	operation.PendingResources = nil
	switch operation.Phase {
	case "Pending":
		if agent.Spec.ServingState == platformv1alpha1.ServingStateOnline &&
			agent.Status.LifecycleStatus == platformv1alpha1.AgentLifecycleOnline {
			return p.completeAgentOperation(ctx, configMap, operation,
				"Agent is already online")
		}
		snapshot := agent.Status.OfflineSnapshot
		if snapshot == nil {
			return p.fail(ctx, configMap, operation, "agent/"+operation.AgentID,
				fmt.Errorf("Agent has no offline restore snapshot"))
		}
		if err := p.setAgentLifecycle(ctx, agent.Name, platformv1alpha1.AgentLifecycleRestoring,
			operation.ID, snapshot); err != nil {
			return p.retryRestore(ctx, configMap, operation, "agent/"+operation.AgentID, err)
		}
		if err := p.prepareAgentRestore(ctx, agent.Name, snapshot); err != nil {
			return p.retryRestore(ctx, configMap, operation, "agent/"+operation.AgentID, err)
		}
		return p.persist(ctx, configMap, operation, "StartingRuntimes",
			"Restoring Runtime capacity while Agent routing remains offline")
	case "StartingRuntimes", "WaitingReady":
		snapshot := agent.Status.OfflineSnapshot
		if snapshot == nil {
			return p.fail(ctx, configMap, operation, "agent/"+operation.AgentID,
				fmt.Errorf("Agent has no offline restore snapshot"))
		}
		runtimes, activeRequests, ready, err := p.runtimeInventory(ctx, operation.AgentID)
		if err != nil {
			return p.retryRestore(ctx, configMap, operation, "runtimes", err)
		}
		runnable, expected, err := p.restoreRuntimePlan(ctx, snapshot, runtimes)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return p.fail(ctx, configMap, operation, "revisions", err)
			}
			return p.retryRestore(ctx, configMap, operation, "revisions", err)
		}
		ready = 0
		for _, runtime := range runnable {
			if runtimeAvailable(runtime) {
				ready++
			}
		}
		if err := p.startRetainedRuntimes(ctx, operation.ID, runnable); err != nil {
			return p.retryRestore(ctx, configMap, operation, "runtimes", err)
		}
		operation.RuntimeCount = len(runtimes)
		operation.ReadyRuntimeCount = ready
		operation.ActiveRequestCount = &activeRequests
		if int32(len(runnable)) < expected || int32(ready) < expected {
			return p.persist(ctx, configMap, operation, "WaitingReady",
				fmt.Sprintf("Waiting for Runtime readiness: %d/%d", ready, expected))
		}
		if err := p.restoreAgentTraffic(ctx, agent.Name, snapshot); err != nil {
			return p.retryRestore(ctx, configMap, operation, "agent/"+operation.AgentID, err)
		}
		return p.persist(ctx, configMap, operation, "RestoringRoutes",
			"Runtime capacity is ready; Agent routing is being restored")
	case "RestoringRoutes":
		latest := &platformv1alpha1.Agent{}
		if err := p.Client.Get(ctx, types.NamespacedName{Name: agent.Name}, latest); err != nil {
			return p.retryRestore(ctx, configMap, operation, "agent/"+operation.AgentID, err)
		}
		if latest.Spec.ServingState != platformv1alpha1.ServingStateOnline {
			return p.persist(ctx, configMap, operation, "RestoringRoutes",
				"Waiting for Agent routing to become online")
		}
		if err := registry.PublishAndConfirmAgentRouting(ctx, p.authoritativeReader(), p.Routing, latest); err != nil {
			return p.retryRestore(ctx, configMap, operation, "registry", err)
		}
		return p.completeAgentOperation(ctx, configMap, operation,
			"Agent restore completed")
	}
	return p.fail(ctx, configMap, operation, "phase", fmt.Errorf(
		"unsupported restore phase %q", operation.Phase))
}

// retryRestore retains the durable stage for transient/uncertain I/O errors.
// A rejection that cannot recover by retry (permissions or invalid input) is
// still terminal. Runtime disappearance during a pass is re-inventoried next pass.
func (p *AgentLifecycleProcessor) retryRestore(ctx context.Context, configMap *corev1.ConfigMap, operation *AgentLifecycleOperation, resource string, err error) error {
	if apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) || apierrors.IsMethodNotSupported(err) {
		return p.fail(ctx, configMap, operation, resource, err)
	}
	logf.FromContext(ctx).Error(err, "Agent restore will retry", "agent", operation.AgentID, "operationID", operation.ID, "phase", operation.Phase, "resource", resource)
	operation.PendingResources = map[string]string{resource: err.Error()}
	return p.persist(ctx, configMap, operation, operation.Phase, "Restore retry pending: "+err.Error())
}

func (p *AgentLifecycleProcessor) authoritativeReader() client.Reader {
	if p.APIReader != nil {
		return p.APIReader
	}
	return p.Client
}

func (p *AgentLifecycleProcessor) freezeAgentRoutingForOffline(ctx context.Context, name, operationID string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		agent := &platformv1alpha1.Agent{}
		if err := p.authoritativeReader().Get(ctx, types.NamespacedName{Name: name}, agent); err != nil {
			return err
		}
		if agent.Annotations[agentLifecycleOperationID] != operationID {
			return fmt.Errorf("offline operation no longer owns Agent %s", name)
		}
		var revisionList platformv1alpha1.AgentRevisionList
		if err := p.authoritativeReader().List(ctx, &revisionList); err != nil {
			return fmt.Errorf("list AgentRevisions before offline: %w", err)
		}
		revisions := make(map[string]struct{}, len(revisionList.Items))
		for i := range revisionList.Items {
			if revisionList.Items[i].Spec.AgentRef == name {
				revisions[revisionList.Items[i].Name] = struct{}{}
			}
		}
		base := agent.DeepCopy()
		delete(agent.Annotations, pendingPublishVersion)
		agent.Spec.ServingState = platformv1alpha1.ServingStateOffline
		kept := agent.Spec.Revisions[:0]
		for _, target := range agent.Spec.Revisions {
			if _, exists := revisions[target.RevisionRef]; !exists {
				if target.TrafficWeight > 0 || target.Replicas > 0 {
					return &offlineSafetyError{message: fmt.Sprintf("AgentRevision %s is missing but still has traffic_weight=%d and replicas=%d; refusing to offline", target.RevisionRef, target.TrafficWeight, target.Replicas)}
				}
				// A missing zero-traffic, zero-replica target is a stale reference.
				continue
			}
			target.TrafficWeight = 0
			kept = append(kept, target)
		}
		agent.Spec.Revisions = kept
		return p.Client.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
}

func (p *AgentLifecycleProcessor) prepareAgentOfflineRuntimePolicy(
	ctx context.Context, name string, action platformv1alpha1.AgentRuntimeAction,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		agent := &platformv1alpha1.Agent{}
		if err := p.Client.Get(ctx, types.NamespacedName{Name: name}, agent); err != nil {
			return err
		}
		base := agent.DeepCopy()
		if action == platformv1alpha1.AgentRuntimeActionDelete {
			for index := range agent.Spec.Revisions {
				agent.Spec.Revisions[index].Replicas = 0
			}
		}
		if action == platformv1alpha1.AgentRuntimeActionKeep {
			agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateRunning
		} else {
			agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateStopped
		}
		return p.Client.Patch(ctx, agent, client.MergeFrom(base))
	})
}

func (p *AgentLifecycleProcessor) applyOfflineRuntimePolicy(
	ctx context.Context, operation *AgentLifecycleOperation, runtimes []platformv1alpha1.AgentRuntime,
) error {
	if operation.RuntimeAction == platformv1alpha1.AgentRuntimeActionKeep {
		return nil
	}
	var errs []error
	deleting := operation.RuntimeAction == platformv1alpha1.AgentRuntimeActionDelete
	retryable := func(err error) bool { return deleting && (apierrors.IsNotFound(err) || apierrors.IsConflict(err)) }
	for index := range runtimes {
		runtimeObject := &runtimes[index]
		latest := &platformv1alpha1.AgentRuntime{}
		if err := p.authoritativeReader().Get(ctx, types.NamespacedName{Name: runtimeObject.Name}, latest); err != nil {
			if !apierrors.IsNotFound(err) {
				errs = append(errs, err)
			}
			continue
		}
		if latest.UID != runtimeObject.UID {
			continue
		}
		if deleting && !latest.DeletionTimestamp.IsZero() && latest.Annotations["platform.mbox.local/cleanup-last-error"] == "" {
			runtimes[index] = *latest
			continue
		}
		base := latest.DeepCopy()
		if latest.Annotations == nil {
			latest.Annotations = map[string]string{}
		}
		if deleting {
			round := operation.ID + "/" + operation.StartedAt.UTC().Format(time.RFC3339Nano)
			if err := claimRuntimeCleanup(ctx, p.Client, latest, round, false); err != nil {
				if !retryable(err) {
					errs = append(errs, err)
				}
				continue
			}
			// An admitted cleanup owns its existing intent. Only an explicit
			// retry may clear the failure, via claimRuntimeCleanup above.
			if !latest.DeletionTimestamp.IsZero() {
				// Later failure inspection must see the result of the claim.
				runtimes[index] = *latest
				continue
			}
			base = latest.DeepCopy()
			if latest.Labels == nil {
				latest.Labels = map[string]string{}
			}
			latest.Labels[cleanupresult.OfflineOwnerLabel] = operation.ID
			if latest.Status.WorkerPodUID != "" && !slices.Contains(latest.Finalizers, cleanupresult.RuntimeFinalizer) {
				latest.Finalizers = append(latest.Finalizers, cleanupresult.RuntimeFinalizer)
			}
		}

		latest.Annotations[terminationModeAnnotation] = operation.Mode
		latest.Annotations[terminationOperationID] = operation.ID
		if operation.RuntimeAction == platformv1alpha1.AgentRuntimeActionStop {
			latest.Spec.DesiredState = platformv1alpha1.RuntimeStateStopped
		}
		if err := p.Client.Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			if !retryable(err) {
				errs = append(errs, err)
			}
			continue
		}
		if deleting {
			if err := deleteCleanupTarget(ctx, p.Client, latest); err != nil && !retryable(err) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Finish confirmed cleanups even if another target failed or the original
// operation was superseded. Other finalizers remain untouched.
func (p *AgentLifecycleProcessor) finalizeOfflineRuntimes(ctx context.Context) error {
	reader := p.authoritativeReader()
	var runtimes platformv1alpha1.AgentRuntimeList
	if err := reader.List(ctx, &runtimes, client.HasLabels{cleanupresult.OfflineOwnerLabel}); err != nil {
		return err
	}
	var errs []error
	for i := range runtimes.Items {
		obj := &runtimes.Items[i]
		if obj.DeletionTimestamp.IsZero() || obj.Annotations[cleanupresult.ConfirmedAnnotation] != "true" || !slices.Contains(obj.Finalizers, cleanupresult.RuntimeFinalizer) {
			continue
		}
		owner := obj.Labels[cleanupresult.OfflineOwnerLabel]
		if owner == "" {
			continue
		}
		confirmed, err := cleanupresult.Confirmed(ctx, reader, owner, cleanupresult.Target{AgentID: obj.Spec.AgentRef, RuntimeID: obj.Name, WorkerPodUID: string(obj.Status.WorkerPodUID)})
		if err != nil {
			errs = append(errs, err)
		}
		if !confirmed || err != nil {
			continue
		}
		base := obj.DeepCopy()
		obj.Finalizers = slices.DeleteFunc(obj.Finalizers, func(f string) bool { return f == cleanupresult.RuntimeFinalizer })
		if err := p.Client.Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			if !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
				errs = append(errs, err)
			}
			continue
		}
		logf.FromContext(ctx).Info("Finalized confirmed offline Runtime cleanup", "agent", obj.Spec.AgentRef, "runtime", obj.Name, "operationID", owner)
	}
	return errors.Join(errs...)
}

func (p *AgentLifecycleProcessor) prepareAgentRestore(
	ctx context.Context, name string, snapshot *platformv1alpha1.AgentOfflineSnapshot,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		agent := &platformv1alpha1.Agent{}
		if err := p.Client.Get(ctx, types.NamespacedName{Name: name}, agent); err != nil {
			return err
		}
		base := agent.DeepCopy()
		targets := make(map[string]platformv1alpha1.AgentOfflineRevisionSnapshot, len(snapshot.Revisions))
		for _, target := range snapshot.Revisions {
			targets[target.RevisionRef] = target
		}
		for index := range agent.Spec.Revisions {
			target, exists := targets[agent.Spec.Revisions[index].RevisionRef]
			agent.Spec.Revisions[index].TrafficWeight = 0
			if exists {
				agent.Spec.Revisions[index].Replicas = target.Replicas
			}
		}
		agent.Spec.ServingState = platformv1alpha1.ServingStateOffline
		agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateRunning
		return p.Client.Patch(ctx, agent, client.MergeFrom(base))
	})
}

func (p *AgentLifecycleProcessor) restoreRuntimePlan(ctx context.Context, snapshot *platformv1alpha1.AgentOfflineSnapshot, runtimes []platformv1alpha1.AgentRuntime) ([]platformv1alpha1.AgentRuntime, int32, error) {
	allowed := map[string]*platformv1alpha1.AgentRevision{}
	expected := int32(0)
	for _, target := range snapshot.Revisions {
		revision := &platformv1alpha1.AgentRevision{}
		if err := p.authoritativeReader().Get(ctx, types.NamespacedName{Name: target.RevisionRef}, revision); err != nil {
			return nil, 0, err
		}
		if revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionDelete || (target.TrafficWeight == 0 && revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionStop) {
			continue
		}
		allowed[target.RevisionRef] = revision
		expected += target.Replicas
	}
	result := []platformv1alpha1.AgentRuntime{}
	for _, runtime := range runtimes {
		revision := allowed[runtime.Spec.RevisionRef]
		if revision == nil || !runtime.DeletionTimestamp.IsZero() {
			continue
		}
		stopped := false
		for _, action := range revision.Spec.RuntimeActions {
			if action.RuntimeRef == runtime.Name {
				stopped = true
				if action.Action == platformv1alpha1.AgentRevisionRuntimeActionStop && runtime.Spec.AllocationMode != platformv1alpha1.RuntimeAllocationRoute {
					expected--
				}
			}
		}
		if !stopped {
			if runtime.Spec.AllocationMode == platformv1alpha1.RuntimeAllocationRoute {
				expected++
			}
			result = append(result, runtime)
		}
	}
	return result, max(expected, 0), nil
}

func (p *AgentLifecycleProcessor) startRetainedRuntimes(
	ctx context.Context, operationID string, runtimes []platformv1alpha1.AgentRuntime,
) error {
	var errs []error
	for index := range runtimes {
		if runtimes[index].Spec.DesiredState == platformv1alpha1.RuntimeStateRunning {
			continue
		}
		latest := &platformv1alpha1.AgentRuntime{}
		if err := p.Client.Get(ctx, types.NamespacedName{Name: runtimes[index].Name}, latest); err != nil {
			errs = append(errs, err)
			continue
		}
		base := latest.DeepCopy()
		latest.Spec.DesiredState = platformv1alpha1.RuntimeStateRunning
		if latest.Annotations != nil {
			delete(latest.Annotations, terminationModeAnnotation)
			delete(latest.Annotations, terminationOperationID)
		}
		if err := p.Client.Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (p *AgentLifecycleProcessor) restoreAgentTraffic(
	ctx context.Context, name string, snapshot *platformv1alpha1.AgentOfflineSnapshot,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		agent := &platformv1alpha1.Agent{}
		if err := p.Client.Get(ctx, types.NamespacedName{Name: name}, agent); err != nil {
			return err
		}
		base := agent.DeepCopy()
		targets := make(map[string]platformv1alpha1.AgentOfflineRevisionSnapshot, len(snapshot.Revisions))
		for _, target := range snapshot.Revisions {
			targets[target.RevisionRef] = target
		}
		for index := range agent.Spec.Revisions {
			if target, exists := targets[agent.Spec.Revisions[index].RevisionRef]; exists {
				agent.Spec.Revisions[index].Replicas = target.Replicas
				agent.Spec.Revisions[index].TrafficWeight = target.TrafficWeight
			}
		}
		agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateRunning
		agent.Spec.ServingState = platformv1alpha1.ServingStateOnline
		return p.Client.Patch(ctx, agent, client.MergeFrom(base))
	})
}

func (p *AgentLifecycleProcessor) runtimeInventory(
	ctx context.Context, agentID string,
) ([]platformv1alpha1.AgentRuntime, int64, int, error) {
	var list platformv1alpha1.AgentRuntimeList
	if err := p.authoritativeReader().List(ctx, &list); err != nil {
		return nil, 0, 0, err
	}
	result := make([]platformv1alpha1.AgentRuntime, 0)
	var active int64
	ready := 0
	for index := range list.Items {
		runtimeObject := &list.Items[index]
		if runtimeObject.Spec.AgentRef != agentID {
			continue
		}
		result = append(result, *runtimeObject.DeepCopy())
		active += runtimeObject.Status.ActiveRequests
		if runtimeObject.DeletionTimestamp.IsZero() &&
			runtimeObject.Status.Phase == platformv1alpha1.AgentRuntimePhaseRunning &&
			runtimeObject.Status.AcceptingRequests {
			ready++
		}
	}
	return result, active, ready, nil
}

func (p *AgentLifecycleProcessor) setAgentLifecycle(
	ctx context.Context, name string, status platformv1alpha1.AgentLifecycleStatus,
	operationID string, snapshot *platformv1alpha1.AgentOfflineSnapshot,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		agent := &platformv1alpha1.Agent{}
		if err := p.Client.Get(ctx, types.NamespacedName{Name: name}, agent); err != nil {
			return err
		}
		agent.Status.LifecycleStatus = status
		agent.Status.CurrentOperationID = operationID
		if snapshot != nil {
			agent.Status.OfflineSnapshot = snapshot.DeepCopy()
		}
		return p.Client.Status().Update(ctx, agent)
	})
}

func (p *AgentLifecycleProcessor) completeAgentOperation(
	ctx context.Context, configMap *corev1.ConfigMap, operation *AgentLifecycleOperation, message string,
) error {
	if err := p.finish(ctx, configMap, operation, "Complete", message); err != nil {
		return err
	}
	return p.finalizeAgentOperation(ctx, operation)
}

func (p *AgentLifecycleProcessor) finalizeAgentOperation(ctx context.Context, operation *AgentLifecycleOperation) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		agent := &platformv1alpha1.Agent{}
		if err := p.Client.Get(ctx, types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
			return client.IgnoreNotFound(err)
		}
		if agent.Annotations[agentLifecycleOperationID] != operation.ID {
			return nil
		}
		if data := agent.Annotations[agentLifecycleAdmission]; data != "" {
			var admission AgentLifecycleOperation
			if err := json.Unmarshal([]byte(data), &admission); err != nil {
				return err
			}
			if admission.RetryGeneration > operation.RetryGeneration {
				return nil
			}
		}
		if agent.DeletionTimestamp.IsZero() && operation.Phase != "Superseded" {
			switch {
			case operation.Phase == "Failed":
				agent.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleFailed
			case operation.OperationType == "Restore":
				agent.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleOnline
			default:
				agent.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleOffline
			}
			agent.Status.CurrentOperationID = ""
			if err := p.Client.Status().Update(ctx, agent); err != nil {
				return err
			}
		}
		base := agent.DeepCopy()
		delete(agent.Annotations, agentLifecycleOperationID)
		delete(agent.Annotations, agentLifecycleOperationType)
		delete(agent.Annotations, agentLifecycleAdmission)
		return p.Client.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
}

func (p *AgentLifecycleProcessor) fail(
	ctx context.Context, configMap *corev1.ConfigMap, operation *AgentLifecycleOperation,
	resource string, err error,
) error {
	if operation.FailedResources == nil {
		operation.FailedResources = map[string]string{}
	}
	operation.FailedResources[resource] = err.Error()
	if persistErr := p.finish(ctx, configMap, operation, "Failed", err.Error()); persistErr != nil {
		return errors.Join(err, persistErr)
	}
	return p.finalizeAgentOperation(ctx, operation)
}

func (p *AgentLifecycleProcessor) finish(
	ctx context.Context, configMap *corev1.ConfigMap, operation *AgentLifecycleOperation,
	phase, message string,
) error {
	now := p.now().UTC()
	operation.FinishedAt = &now
	return p.persist(ctx, configMap, operation, phase, message)
}

func (p *AgentLifecycleProcessor) persist(
	ctx context.Context, configMap *corev1.ConfigMap, operation *AgentLifecycleOperation,
	phase, message string,
) error {
	operation.Phase = phase
	operation.Message = message
	payload, err := json.Marshal(operation)
	if err != nil {
		return err
	}
	latest := &corev1.ConfigMap{}
	if err := p.Client.Get(ctx, types.NamespacedName{
		Namespace: configMap.Namespace, Name: configMap.Name,
	}, latest); err != nil {
		return err
	}
	current, err := decodeAgentLifecycleOperation(latest)
	if err != nil {
		return err
	}
	if current.RetryGeneration != operation.RetryGeneration || operationTerminal(current.Phase) {
		return apierrors.NewConflict(corev1.Resource("configmaps"), latest.Name,
			fmt.Errorf("Agent lifecycle operation already advanced"))
	}
	base := latest.DeepCopy()
	latest.Data[agentLifecycleOperationKey] = string(payload)
	return p.Client.Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func (p *AgentLifecycleProcessor) namespace() string {
	if p.Namespace != "" {
		return p.Namespace
	}
	return defaultOperationNS
}

func (p *AgentLifecycleProcessor) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}
