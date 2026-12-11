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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/cleanupresult"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

type failOnceAgentReader struct {
	client.Reader
	failed bool
}

func (r *failOnceAgentReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if !r.failed {
		if _, ok := obj.(*platformv1alpha1.Agent); ok {
			r.failed = true
			return errors.New("temporary API read failure")
		}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestAgentOfflineAgentNotFoundBecomesSuperseded(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionKeep, "force",
	)
	if err := kubeClient.Delete(context.Background(), &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: operation.AgentID},
	}); err != nil {
		t.Fatal(err)
	}
	if err := processor.Process(context.Background()); err != nil {
		t.Fatal(err)
	}
	observed := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	if observed.Phase != "Superseded" || observed.FinishedAt == nil {
		t.Fatalf("operation after Agent NotFound = %#v", observed)
	}
}

func TestAgentOfflineTemporaryAgentReadFailureRetries(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionKeep, "force",
	)
	processor.APIReader = &failOnceAgentReader{Reader: kubeClient}
	if err := processor.Process(context.Background()); err == nil {
		t.Fatal("first Agent read unexpectedly succeeded")
	}
	observed := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	if observed.Phase != "Pending" || observed.FinishedAt != nil {
		t.Fatalf("operation failed after temporary read error = %#v", observed)
	}
	processAgentOperation(t, processor, 5)
	observed = loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	if observed.Phase != "Complete" {
		t.Fatalf("operation did not resume after read recovered = %#v", observed)
	}
}

func TestAgentOfflineKeepPreservesRuntimeAndRestoreSnapshot(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionKeep, "force",
	)
	processAgentOperation(t, processor, 4)
	observed := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	if observed.Phase != "Complete" {
		t.Fatalf("operation = %#v", observed)
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOffline ||
		agent.Spec.Revisions[0].TrafficWeight != 0 || agent.Spec.Revisions[0].Replicas != 1 ||
		agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleOffline ||
		agent.Status.OfflineSnapshot == nil ||
		agent.Status.OfflineSnapshot.Revisions[0].TrafficWeight != 100 {
		t.Fatalf("offline Agent = %#v", agent)
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	if runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
		t.Fatalf("kept Runtime = %#v", runtimeObject.Spec)
	}
}

func TestAgentOfflineStopAndRestoreStartsRuntimeBeforeTraffic(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionStop, "force",
	)
	processAgentOperation(t, processor, 2)
	runtimeObject := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	if runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped ||
		runtimeObject.Annotations[terminationModeAnnotation] != "force" {
		t.Fatalf("stopping Runtime = %#v", runtimeObject)
	}
	runtimeObject.Status.Phase = platformv1alpha1.AgentRuntimePhaseStopped
	runtimeObject.Status.AcceptingRequests = false
	if err := kubeClient.Status().Update(context.Background(), runtimeObject); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, processor, 2)
	if observed := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID); observed.Phase != "Complete" {
		t.Fatalf("offline operation = %#v", observed)
	}

	restore := &AgentLifecycleOperation{
		ID: "op-restore", AgentID: operation.AgentID, OperationType: "Restore",
		IdempotencyKey: "restore-1", Phase: "Pending", StartedAt: time.Unix(20, 0).UTC(),
		FailedResources: map[string]string{},
	}
	saveAgentLifecycleOperationForTest(t, kubeClient, restore)
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	base := agent.DeepCopy()
	if agent.Annotations == nil {
		agent.Annotations = map[string]string{}
	}
	agent.Annotations[agentLifecycleOperationID] = restore.ID
	agent.Annotations[agentLifecycleOperationType] = restore.OperationType
	if err := kubeClient.Patch(context.Background(), agent, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, processor, 2)
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	if runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
		t.Fatalf("restoring Runtime = %#v", runtimeObject.Spec)
	}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOffline ||
		agent.Spec.Revisions[0].TrafficWeight != 0 {
		t.Fatalf("traffic opened before Ready: %#v", agent.Spec)
	}
	runtimeObject.Status.Phase = platformv1alpha1.AgentRuntimePhaseRunning
	runtimeObject.Status.AcceptingRequests = true
	if err := kubeClient.Status().Update(context.Background(), runtimeObject); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, processor, 2)
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOnline ||
		agent.Spec.Revisions[0].TrafficWeight != 100 ||
		agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleOnline {
		t.Fatalf("restored Agent = %#v", agent)
	}
}

func TestAgentOfflineDeleteRemovesRuntimeButKeepsAgent(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionDelete, "force",
	)
	processAgentOperation(t, processor, 4)
	runtimeObject := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err == nil {
		t.Fatalf("Runtime still exists: %v", err)
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.Revisions[0].Replicas != 0 ||
		agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleOffline {
		t.Fatalf("Agent after Runtime delete = %#v", agent)
	}
}

func TestOfflineDeleteFinalizesOnlyPersistedCleanupAfterRestart(t *testing.T) {
	c, p, op := newAgentOperationProcessorTest(t, platformv1alpha1.AgentRuntimeActionDelete, "force")
	ctx := context.Background()
	key := types.NamespacedName{Name: "rt-lifecycle"}
	obj := &platformv1alpha1.AgentRuntime{}
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	obj.Finalizers = []string{cleanupresult.RuntimeFinalizer}
	if err := c.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	obj.Status.WorkerPodUID = "gone-worker"
	obj.Status.WorkerPodName = "old-worker"
	if err := c.Status().Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, p, 2)
	if err := c.Get(ctx, key, obj); err != nil || obj.DeletionTimestamp.IsZero() || obj.Labels[cleanupresult.OfflineOwnerLabel] != op.ID {
		t.Fatalf("cleanup was not handed off: %#v, %v", obj, err)
	}
	obj.Annotations[cleanupresult.ConfirmedAnnotation] = "true"
	if err := c.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	restarted := &AgentLifecycleProcessor{Client: c, APIReader: c, Routing: p.Routing, Now: p.Now}
	processAgentOperation(t, restarted, 2)
	if err := c.Get(ctx, key, obj); err != nil || loadAgentLifecycleOperationForTest(t, c, op.ID).Phase != "StoppingRuntimes" {
		t.Fatalf("Runtime finalized without a saved operation result: %v", err)
	}
	if err := cleanupresult.Record(ctx, c, c, cleanupresult.Target{AgentID: op.AgentID, RuntimeID: obj.Name, WorkerPodUID: "gone-worker"}, op.ID); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, restarted, 2)
	if err := c.Get(ctx, key, obj); !apierrors.IsNotFound(err) {
		t.Fatalf("Runtime not removed: %v", err)
	}
	if got := loadAgentLifecycleOperationForTest(t, c, op.ID).Phase; got != "Complete" {
		t.Fatalf("operation = %s, want Complete", got)
	}
}

type offlineVanishingRuntimeClient struct{ client.Client }

func (c offlineVanishingRuntimeClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if rt, ok := obj.(*platformv1alpha1.AgentRuntime); ok && rt.Name == "rt-lifecycle" {
		if err := c.Client.Delete(ctx, rt); err != nil {
			return err
		}
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestOfflineDeleteToleratesRuntimeDisappearingDuringMark(t *testing.T) {
	c, p, op := newAgentOperationProcessorTest(t, platformv1alpha1.AgentRuntimeActionDelete, "force")
	p.Client = offlineVanishingRuntimeClient{c}
	processAgentOperation(t, p, 4)
	if got := loadAgentLifecycleOperationForTest(t, c, op.ID).Phase; got != "Complete" {
		t.Fatalf("operation = %s, want Complete", got)
	}
}

func TestGracefulOfflineTimeoutFailureKeepsRoutingClosedWithoutStoppingRuntime(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionStop, "graceful",
	)
	stored := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	stored.DrainTimeoutSeconds = 5
	stored.TimeoutAction = "fail"
	if err := (&Handler{Client: kubeClient}).saveAgentLifecycleOperation(
		context.Background(), stored, false,
	); err != nil {
		t.Fatal(err)
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	runtimeObject.Status.ActiveRequests = 1
	if err := kubeClient.Status().Update(context.Background(), runtimeObject); err != nil {
		t.Fatal(err)
	}

	processAgentOperation(t, processor, 1)
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOffline ||
		agent.Spec.Revisions[0].TrafficWeight != 0 || agent.Spec.Revisions[0].Replicas != 1 ||
		agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning {
		t.Fatalf("Agent changed Runtime policy before drain: %#v", agent.Spec)
	}
	processor.Now = func() time.Time { return time.Unix(40, 0).UTC() }
	processAgentOperation(t, processor, 1)
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	if runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning ||
		runtimeObject.Annotations[terminationOperationID] != "" {
		t.Fatalf("Runtime was stopped after graceful timeout failure: %#v", runtimeObject)
	}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	observed := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	if observed.Phase != "Failed" || agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleFailed ||
		agent.Spec.ServingState != platformv1alpha1.ServingStateOffline ||
		!strings.Contains(observed.Message, "routing remains offline") {
		t.Fatalf("timed out operation = %#v, Agent = %#v", observed, agent)
	}
}

func TestGracefulOfflineTimeoutForceAppliesRuntimePolicyAfterDeadline(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionStop, "graceful",
	)
	stored := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	stored.DrainTimeoutSeconds = 5
	stored.TimeoutAction = "force"
	if err := (&Handler{Client: kubeClient}).saveAgentLifecycleOperation(
		context.Background(), stored, false,
	); err != nil {
		t.Fatal(err)
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	runtimeObject.Status.ActiveRequests = 1
	if err := kubeClient.Status().Update(context.Background(), runtimeObject); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, processor, 1)
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	if runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
		t.Fatalf("Runtime stopped before graceful deadline: %#v", runtimeObject.Spec)
	}
	processor.Now = func() time.Time { return time.Unix(40, 0).UTC() }
	processAgentOperation(t, processor, 1)
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-lifecycle"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	if runtimeObject.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped ||
		runtimeObject.Annotations[terminationModeAnnotation] != "force" {
		t.Fatalf("Runtime policy not forced after deadline: %#v", runtimeObject)
	}
}

func TestGracefulOfflineDeleteRespectsDrainPolicy(t *testing.T) {
	for _, scenario := range []string{"timeout-fail", "timeout-force", "drained"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			c, processor, operation := newAgentOperationProcessorTest(t, platformv1alpha1.AgentRuntimeActionDelete, "graceful")
			stored := loadAgentLifecycleOperationForTest(t, c, operation.ID)
			stored.DrainTimeoutSeconds = 300
			stored.TimeoutAction = "fail"
			if scenario == "timeout-force" {
				stored.TimeoutAction = "force"
			}
			if err := (&Handler{Client: c}).saveAgentLifecycleOperation(ctx, stored, false); err != nil {
				t.Fatal(err)
			}
			key := types.NamespacedName{Name: "rt-lifecycle"}
			obj := &platformv1alpha1.AgentRuntime{}
			if err := c.Get(ctx, key, obj); err != nil {
				t.Fatal(err)
			}
			// Retain the object after Delete so we can inspect the submitted policy.
			obj.Finalizers = []string{cleanupresult.RuntimeFinalizer}
			if err := c.Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
			obj.Status.ActiveRequests = 1
			if err := c.Status().Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
			processAgentOperation(t, processor, 2)
			if observed := loadAgentLifecycleOperationForTest(t, c, operation.ID); observed.Phase != "Draining" {
				t.Fatalf("delete bypassed Agent draining: %+v", observed)
			}
			// A new processor must resume the saved deadline rather than start over.
			restarted := *processor
			restarted.Now = func() time.Time { return time.Unix(329, 0).UTC() }
			processAgentOperation(t, &restarted, 1)
			if err := c.Get(ctx, key, obj); err != nil {
				t.Fatal(err)
			}
			if !obj.DeletionTimestamp.IsZero() || obj.Annotations[terminationOperationID] != "" ||
				obj.Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
				t.Fatalf("Runtime policy applied before drain deadline: %+v", obj)
			}
			agent := &platformv1alpha1.Agent{}
			if err := c.Get(ctx, types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
				t.Fatal(err)
			}
			if agent.Spec.ServingState != platformv1alpha1.ServingStateOffline || agent.Spec.Revisions[0].Replicas != 1 {
				t.Fatalf("entry was not closed or capacity was removed before drain: %+v", agent.Spec)
			}
			if scenario == "drained" {
				obj.Status.ActiveRequests = 0
				if err := c.Status().Update(ctx, obj); err != nil {
					t.Fatal(err)
				}
			} else {
				restarted.Now = func() time.Time { return time.Unix(330, 0).UTC() }
			}
			processAgentOperation(t, &restarted, 1)
			if err := c.Get(ctx, key, obj); err != nil {
				t.Fatal(err)
			}
			observed := loadAgentLifecycleOperationForTest(t, c, operation.ID)
			if scenario == "timeout-fail" {
				if observed.Phase != "Failed" || !obj.DeletionTimestamp.IsZero() || obj.Annotations[terminationOperationID] != "" {
					t.Fatalf("timeout fail submitted Runtime deletion: operation=%+v runtime=%+v", observed, obj)
				}
				if err := c.Get(ctx, types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
					t.Fatal(err)
				}
				if agent.Spec.ServingState != platformv1alpha1.ServingStateOffline || agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning || agent.Spec.Revisions[0].Replicas != 1 {
					t.Fatalf("timeout fail changed retained Runtime policy: %+v", agent.Spec)
				}
			} else {
				if observed.Phase != "StoppingRuntimes" || obj.DeletionTimestamp.IsZero() {
					t.Fatalf("permitted deletion not submitted: operation=%+v runtime=%+v", observed, obj)
				}
				if scenario == "timeout-force" && obj.Annotations[terminationModeAnnotation] != "force" {
					t.Fatal("timeout force did not propagate forced termination")
				}
			}
		})
	}
}

func TestRestoreAlreadyOnlineIsIdempotentWithoutSnapshot(t *testing.T) {
	kubeClient, processor, offline := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionKeep, "force",
	)
	completed := loadAgentLifecycleOperationForTest(t, kubeClient, offline.ID)
	completed.Phase = "Complete"
	if err := (&Handler{Client: kubeClient}).saveAgentLifecycleOperation(context.Background(), completed, false); err != nil {
		t.Fatal(err)
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: offline.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	base := agent.DeepCopy()
	agent.Annotations[agentLifecycleOperationID] = "op-restore-online"
	agent.Annotations[agentLifecycleOperationType] = "Restore"
	if err := kubeClient.Patch(context.Background(), agent, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	restore := &AgentLifecycleOperation{
		ID: "op-restore-online", AgentID: offline.AgentID, OperationType: "Restore",
		IdempotencyKey: "restore-online", Phase: "Pending", StartedAt: time.Unix(20, 0).UTC(),
		FailedResources: map[string]string{},
	}
	saveAgentLifecycleOperationForTest(t, kubeClient, restore)
	processAgentOperation(t, processor, 1)
	observed := loadAgentLifecycleOperationForTest(t, kubeClient, restore.ID)
	if observed.Phase != "Complete" {
		t.Fatalf("online restore operation = %#v", observed)
	}
}

func newAgentOperationProcessorTest(
	t *testing.T, action platformv1alpha1.AgentRuntimeAction, mode string,
) (client.Client, *AgentLifecycleProcessor, *AgentLifecycleOperation) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	operation := &AgentLifecycleOperation{
		ID: "op-offline", AgentID: "ag-lifecycle", OperationType: "Offline",
		Mode: mode, RuntimeAction: action, IdempotencyKey: "offline-1",
		Phase: "Pending", StartedAt: time.Unix(10, 0).UTC(), FailedResources: map[string]string{},
	}
	agent := &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: operation.AgentID, Annotations: map[string]string{
			agentLifecycleOperationID: operation.ID, agentLifecycleOperationType: operation.OperationType,
		}},
		Spec: platformv1alpha1.AgentSpec{
			ServingState:  platformv1alpha1.ServingStateOnline,
			RuntimeState:  platformv1alpha1.RuntimeStateRunning,
			WorkerPoolRef: "wp-test",
			Revisions: []platformv1alpha1.AgentRevisionTarget{{
				RevisionRef: "rev-lifecycle", TrafficWeight: 100, Replicas: 1,
			}},
		},
		Status: platformv1alpha1.AgentStatus{LifecycleStatus: platformv1alpha1.AgentLifecycleOnline},
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-lifecycle"},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AgentRef: operation.AgentID, RevisionRef: "rev-lifecycle",
			DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
		Status: platformv1alpha1.AgentRuntimeStatus{
			Phase: platformv1alpha1.AgentRuntimePhaseRunning, AcceptingRequests: true,
		},
	}
	revision := &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "rev-lifecycle"},
		Spec:       platformv1alpha1.AgentRevisionSpec{AgentRef: operation.AgentID, Version: "V1"},
	}
	payload, err := json.Marshal(operation)
	if err != nil {
		t.Fatal(err)
	}
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: defaultOperationNS, Name: agentLifecycleConfigMapName(operation.ID),
			Labels: map[string]string{
				agentLifecycleOperationLabel: "true", agentLifecycleAgentLabel: operation.AgentID,
			},
		},
		Data: map[string]string{agentLifecycleOperationKey: string(payload)},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.Agent{}, &platformv1alpha1.AgentRuntime{}).
		WithObjects(agent, revision, runtimeObject, configMap).Build()
	processor := &AgentLifecycleProcessor{
		Routing: &fakeLifecycleStore{routing: registry.AgentRecord{AgentID: operation.AgentID, ServingState: "Offline"}},
		Client:  kubeClient, Now: func() time.Time { return time.Unix(30, 0).UTC() },
	}
	return kubeClient, processor, operation
}

func TestAgentOfflinePrunesMissingZeroTargetAndContinues(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(
		t, platformv1alpha1.AgentRuntimeActionKeep, "force",
	)
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	base := agent.DeepCopy()
	agent.Spec.Revisions = append(agent.Spec.Revisions, platformv1alpha1.AgentRevisionTarget{
		RevisionRef: "rev-missing-zero", TrafficWeight: 0, Replicas: 0,
	})
	if err := kubeClient.Patch(context.Background(), agent, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, processor, 4)
	observed := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	if observed.Phase != "Complete" {
		t.Fatalf("offline operation = %#v", observed)
	}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	for _, target := range agent.Spec.Revisions {
		if target.RevisionRef == "rev-missing-zero" {
			t.Fatalf("stale missing revision reference was not pruned: %#v", agent.Spec.Revisions)
		}
	}
}

func TestAgentOfflineFailsForMissingRevisionWithCapacityOrTraffic(t *testing.T) {
	for _, target := range []platformv1alpha1.AgentRevisionTarget{
		{RevisionRef: "rev-missing-traffic", TrafficWeight: 10, Replicas: 0},
		{RevisionRef: "rev-missing-replicas", TrafficWeight: 0, Replicas: 1},
	} {
		t.Run(target.RevisionRef, func(t *testing.T) {
			kubeClient, processor, operation := newAgentOperationProcessorTest(
				t, platformv1alpha1.AgentRuntimeActionKeep, "force",
			)
			agent := &platformv1alpha1.Agent{}
			if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: operation.AgentID}, agent); err != nil {
				t.Fatal(err)
			}
			base := agent.DeepCopy()
			agent.Spec.Revisions = append(agent.Spec.Revisions, target)
			if err := kubeClient.Patch(context.Background(), agent, client.MergeFrom(base)); err != nil {
				t.Fatal(err)
			}
			if err := processor.Process(context.Background()); err != nil {
				t.Fatal(err)
			}
			observed := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
			if observed.Phase != "Failed" || !strings.Contains(observed.Message, target.RevisionRef) {
				t.Fatalf("offline operation = %#v", observed)
			}
		})
	}
}

func processAgentOperation(t *testing.T, processor *AgentLifecycleProcessor, passes int) {
	t.Helper()
	for range passes {
		if err := processor.Process(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

func loadAgentLifecycleOperationForTest(
	t *testing.T, kubeClient client.Client, operationID string,
) *AgentLifecycleOperation {
	t.Helper()
	configMap := &corev1.ConfigMap{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{
		Namespace: defaultOperationNS, Name: agentLifecycleConfigMapName(operationID),
	}, configMap); err != nil {
		t.Fatal(err)
	}
	operation, err := decodeAgentLifecycleOperation(configMap)
	if err != nil {
		t.Fatal(err)
	}
	return operation
}

func saveAgentLifecycleOperationForTest(
	t *testing.T, kubeClient client.Client, operation *AgentLifecycleOperation,
) {
	t.Helper()
	payload, err := json.Marshal(operation)
	if err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: defaultOperationNS, Name: agentLifecycleConfigMapName(operation.ID),
			Labels: map[string]string{
				agentLifecycleOperationLabel: "true", agentLifecycleAgentLabel: operation.AgentID,
			},
		},
		Data: map[string]string{agentLifecycleOperationKey: string(payload)},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOfflineDeleteReportsCleanupFailureAndRetainsIt(t *testing.T) {
	c, p, op := newAgentOperationProcessorTest(t, platformv1alpha1.AgentRuntimeActionDelete, "force")
	ctx := context.Background()
	obj := &platformv1alpha1.AgentRuntime{}
	key := types.NamespacedName{Name: "rt-lifecycle"}
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	obj.Finalizers = []string{"test/retain"}
	if err := c.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, p, 2)
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	obj.Annotations["platform.mbox.local/cleanup-last-error"] = "Runtime Home cleanup failed"
	if err := c.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, p, 1)
	failed := loadAgentLifecycleOperationForTest(t, c, op.ID)
	if failed.Phase != "Failed" || failed.FailedResources["runtime/rt-lifecycle"] == "" {
		t.Fatalf("operation=%#v", failed)
	}
	processAgentOperation(t, p, 2)
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	if obj.Annotations["platform.mbox.local/cleanup-last-error"] == "" {
		t.Fatal("failure automatically reset")
	}
	// A new explicit operation round unlocks the retained Runtime.
	op.StartedAt = op.StartedAt.Add(time.Second)
	if err := p.applyOfflineRuntimePolicy(ctx, op, []platformv1alpha1.AgentRuntime{*obj}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	if obj.Annotations["platform.mbox.local/cleanup-last-error"] != "" {
		t.Fatal("manual retry did not unlock Runtime")
	}
}

// An accepted operation is recoverable even if the original HTTP handler stopped
// before writing its ConfigMap or after saving its result.
func TestAgentOfflineRecoversAdmissionAndTerminalLock(t *testing.T) {
	kubeClient, processor, operation := newAgentOperationProcessorTest(t, platformv1alpha1.AgentRuntimeActionKeep, "force")
	ctx := context.Background()
	agent := &platformv1alpha1.Agent{}
	key := types.NamespacedName{Name: operation.AgentID}
	if err := kubeClient.Get(ctx, key, agent); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(operation)
	if err != nil {
		t.Fatal(err)
	}
	agent.Annotations[agentLifecycleAdmission] = string(payload)
	if err := kubeClient.Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: processor.namespace(), Name: agentLifecycleConfigMapName(operation.ID),
	}}); err != nil {
		t.Fatal(err)
	}
	handler := &Handler{Client: kubeClient}
	accepted, err := handler.currentAgentLifecycleOperation(ctx, operation.AgentID)
	if err != nil || accepted == nil || accepted.ID != operation.ID {
		t.Fatalf("lookup of admitted operation = %#v, err=%v", accepted, err)
	}
	processAgentOperation(t, processor, 1)
	recovered := loadAgentLifecycleOperationForTest(t, kubeClient, operation.ID)
	if recovered.Phase == "Pending" {
		t.Fatalf("admitted operation did not advance: %#v", recovered)
	}
	recovered.Phase = "Complete"
	if err := handler.saveAgentLifecycleOperation(ctx, recovered, false); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, processor, 1)
	if err := kubeClient.Get(ctx, key, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Annotations[agentLifecycleOperationID] != "" ||
		agent.Annotations[agentLifecycleAdmission] != "" ||
		agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleOffline {
		t.Fatalf("terminal operation was not finalized: %#v", agent)
	}
}

func TestOfflineWaitsForRegistryAcrossProcessorRestart(t *testing.T) {
	c, p, op := newAgentOperationProcessorTest(t, platformv1alpha1.AgentRuntimeActionDelete, "force")
	store := p.Routing.(*fakeLifecycleStore)
	store.routing.ServingState = "Online"
	processAgentOperation(t, p, 2)
	restarted := *p
	processAgentOperation(t, &restarted, 2)
	key := types.NamespacedName{Name: "rt-lifecycle"}
	if err := c.Get(context.Background(), key, &platformv1alpha1.AgentRuntime{}); err != nil {
		t.Fatal(err)
	}
	if got := loadAgentLifecycleOperationForTest(t, c, op.ID); got.Phase != "ReleasingRoutes" {
		t.Fatal(got.Phase)
	}
	// Independent API replica using the same authoritative Kubernetes reader.
	h, _, _ := newLifecycleTestHandler(t)
	pool := &platformv1alpha1.WorkerPool{}
	if err := h.Client.Get(context.Background(), types.NamespacedName{Name: "wp-agent-runtime"}, pool); err != nil {
		t.Fatal(err)
	}
	pool.ResourceVersion = ""
	pool.Name = "wp-test"
	if err := c.Create(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	h.Client = c
	h.APIReader = c
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+op.AgentID+"/publish", strings.NewReader(`{"version":"V3","agent_slug":"test","worker_pool_id":"wp-test","prepare_offline":true}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	h.ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("second replica allowed publish: %d %s", response.Code, response.Body.String())
	}
	store.routing.ServingState = "Offline"
	processAgentOperation(t, &restarted, 1)
	if got := loadAgentLifecycleOperationForTest(t, c, op.ID); got.Phase != "StoppingRuntimes" {
		t.Fatal(got.Phase)
	}
}

func TestReleasingRoutesRetryPrunesMissingZeroTargetBeforeRegistryConfirmation(t *testing.T) {
	c, p, op := newAgentOperationProcessorTest(t, platformv1alpha1.AgentRuntimeActionKeep, "force")
	op.Phase = "ReleasingRoutes"
	cm := &corev1.ConfigMap{}
	cmKey := types.NamespacedName{Namespace: defaultOperationNS, Name: agentLifecycleConfigMapName(op.ID)}
	if err := c.Get(context.Background(), cmKey, cm); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(op)
	if err != nil {
		t.Fatal(err)
	}
	cm.Data[agentLifecycleOperationKey] = string(payload)
	if err := c.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	store := p.Routing.(*fakeLifecycleStore)
	store.routing.ServingState = "Online"
	agent := &platformv1alpha1.Agent{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: op.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	base := agent.DeepCopy()
	agent.Spec.Revisions = append(agent.Spec.Revisions, platformv1alpha1.AgentRevisionTarget{
		RevisionRef: "rev-missing-zero", TrafficWeight: 0, Replicas: 0,
	})
	if err := c.Patch(context.Background(), agent, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, p, 1)
	if got := loadAgentLifecycleOperationForTest(t, c, op.ID); got.Phase != "ReleasingRoutes" {
		t.Fatalf("operation should remain waiting for Registry: %#v", got)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: op.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	for _, target := range agent.Spec.Revisions {
		if target.RevisionRef == "rev-missing-zero" {
			t.Fatalf("stale ref was not pruned while ReleasingRoutes: %#v", agent.Spec.Revisions)
		}
	}
}
